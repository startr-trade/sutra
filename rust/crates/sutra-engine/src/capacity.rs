//! Capacity pools — the production backing for [`sutra_channels::CapacityPoolStore`] and the
//! pools an engine declares.
//!
//! The pools are engine configuration (`sutra.capacity-pools.<name>.*`). Each engine builds its
//! [`DeclaredPools`] once from it and hands them to the deployment planner, which refuses a channel
//! that names an undeclared pool (or one its tenant may not use).
//!
//! [`PersistedCapacityPools`] wraps [`PgCapacitySlotStore`] (the V703 `capacity_pool` /
//! `capacity_slot` tables): acquisition counts under a row lock on the pool's own row, so the
//! count holds across replicas and survives a crash. A persistence-less engine falls back to
//! [`sutra_channels::InMemoryCapacityPools`] (per process only), with a WARN.

use std::collections::BTreeMap;
use std::sync::Arc;

use sqlx::PgPool;
use tracing::warn;
use uuid::Uuid;

use sutra_channels::{
    CallSelector, CapacityPool, CapacityPoolStore, ChannelDefinition, Diagnostic,
    InMemoryCapacityPools, SlotAcquisition, SlotDirection, SlotRequest,
};
use sutra_executor::DeploymentId;
use sutra_persistence::stores::{PgCapacitySlotStore, SlotClaim, SlotGrant, SlotSelection};
use sutra_persistence::DeploymentId as PersistDeploymentId;

/// The pools one engine declares, by name.
pub type DeclaredPools = BTreeMap<String, CapacityPool>;

/// The declared pools of `pools`, from [`crate::EngineConfig::capacity_pools`].
pub fn declared_pools(pools: &[CapacityPool]) -> DeclaredPools {
    pools.iter().map(|p| (p.name.clone(), p.clone())).collect()
}

/// The load-time check of a deployment's `pool:` references: every named pool is declared,
/// and the channel's tenant is on the pool's allow-list.
pub fn validate_pool_references(
    definitions: &[ChannelDefinition],
    deployment: &DeploymentId,
    pools: &DeclaredPools,
) -> Result<(), String> {
    for def in definitions {
        let Some(name) = def.binding.pool.as_deref() else {
            continue;
        };
        let channel = &def.binding.channel_name;
        let Some(pool) = pools.get(name) else {
            return Err(format!(
                "[{}] channel '{channel}' of deployment {} names capacity pool '{name}', which \
                 the engine configuration does not declare (declared: {:?})",
                sutra_channels::codes::CONFIG_CHANNEL_POOL_UNDECLARED,
                deployment.value(),
                pools.keys().collect::<Vec<_>>()
            ));
        };
        let tenant = def.binding.tenant();
        if !pool.allows_tenant(tenant) {
            return Err(format!(
                "[{}] channel '{channel}' of deployment {} (tenant '{tenant}') names capacity \
                 pool '{name}', whose tenants allow-list does not include '{tenant}'",
                sutra_channels::codes::CONFIG_CHANNEL_POOL_TENANT_NOT_ALLOWED,
                deployment.value()
            ));
        }
    }
    Ok(())
}

/// The store an engine's lanes and its outbox dispatcher share (built once per runtime) —
/// `None` when no pool is declared. `holder` is the engine's replica id, recorded on every slot.
pub fn build_capacity_store(
    pools: &DeclaredPools,
    pool: Option<PgPool>,
    holder: &str,
) -> Option<Arc<dyn CapacityPoolStore>> {
    if pools.is_empty() {
        return None;
    }
    let declared: Vec<CapacityPool> = pools.values().cloned().collect();
    Some(match pool {
        Some(pool) => Arc::new(PersistedCapacityPools::new(
            PgCapacitySlotStore::new(pool),
            declared,
            holder.to_string(),
        )),
        None => {
            warn!(
                pools = declared.len(),
                "no engine datasource — capacity pools are counted per process only (not \
                 shared across replicas, not crash-safe)"
            );
            Arc::new(InMemoryCapacityPools::new(declared))
        }
    })
}

/// [`CapacityPoolStore`] backed by the persisted `capacity_pool` / `capacity_slot` tables.
pub struct PersistedCapacityPools {
    store: PgCapacitySlotStore,
    pools: BTreeMap<String, CapacityPool>,
    /// This engine replica's id, recorded on every slot it takes (the sweep's lease).
    holder: String,
}

impl PersistedCapacityPools {
    pub fn new(
        store: PgCapacitySlotStore,
        pools: Vec<CapacityPool>,
        holder: String,
    ) -> PersistedCapacityPools {
        PersistedCapacityPools {
            store,
            pools: pools.into_iter().map(|p| (p.name.clone(), p)).collect(),
            holder,
        }
    }
}

fn persist_dep(deployment: &DeploymentId) -> Result<PersistDeploymentId, Diagnostic> {
    PersistDeploymentId::new(deployment.value()).map_err(|e| {
        Diagnostic::error(
            sutra_channels::codes::RUNTIME_UNEXPECTED,
            format!("capacity pool: deployment id rejected: {e}"),
        )
    })
}

fn holder_uuid(holder: &str) -> Option<Uuid> {
    Uuid::parse_str(holder)
        .map_err(|e| warn!(holder, error = %e, "capacity pool: holder is not a UUID"))
        .ok()
}

#[async_trait::async_trait]
impl CapacityPoolStore for PersistedCapacityPools {
    fn pool(&self, name: &str) -> Option<CapacityPool> {
        self.pools.get(name).cloned()
    }

    async fn acquire(&self, request: &SlotRequest<'_>) -> Result<SlotAcquisition, Diagnostic> {
        let Some(pool) = self.pools.get(request.pool).cloned() else {
            return Ok(SlotAcquisition::UnknownPool);
        };
        let dep = persist_dep(request.deployment)?;
        let instance = Uuid::parse_str(request.holder).map_err(|e| {
            Diagnostic::error(
                sutra_channels::codes::RUNTIME_UNEXPECTED,
                format!(
                    "capacity pool: holder '{}' is not a UUID: {e}",
                    request.holder
                ),
            )
        })?;
        let direction = request.direction;
        let admits = move |inbound: i32, outbound: i32| {
            pool.admits(direction, inbound.max(0) as u32, outbound.max(0) as u32)
        };
        let claim = SlotClaim {
            deployment: &dep,
            pool: request.pool,
            tenant: request.tenant,
            instance,
            call_key: request.call,
            direction: direction.as_str(),
            holder: &self.holder,
            require_live: request.require_live,
        };
        let grant = self.store.acquire(&claim, &admits).await.map_err(|e| {
            Diagnostic::error(
                sutra_channels::codes::RUNTIME_UNEXPECTED,
                format!("capacity pool '{}' acquisition failed: {e}", request.pool),
            )
        })?;
        Ok(match grant {
            SlotGrant::Acquired => SlotAcquisition::Acquired,
            SlotGrant::AlreadyHeld => SlotAcquisition::AlreadyHeld,
            SlotGrant::Exhausted {
                inbound_used,
                outbound_used,
            } => SlotAcquisition::Exhausted {
                inbound_used: inbound_used.max(0) as u32,
                outbound_used: outbound_used.max(0) as u32,
            },
            SlotGrant::InstanceEnded => SlotAcquisition::InstanceEnded,
            SlotGrant::SessionEnded => SlotAcquisition::SessionEnded,
        })
    }

    async fn end_session(
        &self,
        deployment: &DeploymentId,
        holder: &str,
        call: Option<&str>,
    ) -> Vec<SlotDirection> {
        let (Ok(dep), Some(instance)) = (persist_dep(deployment), holder_uuid(holder)) else {
            return Vec::new();
        };
        match self.store.end_session(&dep, instance, call).await {
            Ok(released) => released
                .iter()
                .filter_map(|d| SlotDirection::parse(d))
                .collect(),
            Err(e) => {
                // The slots go back at the latest when the instance ends; until the session end
                // is recorded, a queued request of it may still take a slot.
                warn!(holder, error = %e, "capacity pool session end failed");
                Vec::new()
            }
        }
    }

    async fn session_ended(&self, deployment: &DeploymentId, holder: &str, call: &str) -> bool {
        let (Ok(dep), Some(instance)) = (persist_dep(deployment), holder_uuid(holder)) else {
            return false;
        };
        self.store
            .session_ended(&dep, instance, call)
            .await
            .unwrap_or_else(|e| {
                warn!(holder, error = %e, "capacity pool session-ended read failed");
                false
            })
    }

    async fn rebind(&self, deployment: &DeploymentId, from: &str, to: &str) {
        let (Ok(dep), Some(from_id), Some(to_id)) =
            (persist_dep(deployment), holder_uuid(from), holder_uuid(to))
        else {
            return;
        };
        if let Err(e) = self.store.rebind(&dep, from_id, to_id).await {
            // The slot stays under its admission key: the sweep returns it once the bound
            // passes (the key names no stored instance), so the pool cannot leak it for good.
            warn!(from, to, error = %e, "capacity pool rebind failed");
        }
    }

    async fn release(&self, deployment: &DeploymentId, holder: &str) -> u32 {
        let (Ok(dep), Some(instance)) = (persist_dep(deployment), holder_uuid(holder)) else {
            return 0;
        };
        match self.store.release(&dep, instance).await {
            Ok(released) => released as u32,
            Err(e) => {
                // The sweep returns the slot once the instance is seen finished.
                warn!(holder, error = %e, "capacity pool release failed");
                0
            }
        }
    }

    async fn release_calls(
        &self,
        deployment: &DeploymentId,
        holder: &str,
        selector: CallSelector<'_>,
    ) -> Vec<SlotDirection> {
        let (Ok(dep), Some(instance)) = (persist_dep(deployment), holder_uuid(holder)) else {
            return Vec::new();
        };
        let selection = match selector {
            CallSelector::Call(call) => SlotSelection::Call(call),
            CallSelector::Direction(direction) => SlotSelection::Direction(direction.as_str()),
        };
        match self.store.release_calls(&dep, instance, selection).await {
            Ok(released) => released
                .iter()
                .filter_map(|d| SlotDirection::parse(d))
                .collect(),
            Err(e) => {
                // The call's slot is returned at the latest when the instance ends.
                warn!(holder, error = %e, "capacity pool call release failed");
                Vec::new()
            }
        }
    }

    async fn release_call_if_ended(
        &self,
        deployment: &DeploymentId,
        holder: &str,
        call: &str,
    ) -> u32 {
        let (Ok(dep), Some(instance)) = (persist_dep(deployment), holder_uuid(holder)) else {
            return 0;
        };
        match self.store.release_call_if_over(&dep, instance, call).await {
            Ok(released) => released as u32,
            Err(e) => {
                // The sweep returns the slot of a finished instance on its next tick.
                warn!(holder, error = %e, "capacity pool release of a delivered call failed");
                0
            }
        }
    }

    async fn usage(&self, pool: &str) -> (u32, u32) {
        match self.store.usage(pool).await {
            Ok((inbound, outbound)) => (inbound.max(0) as u32, outbound.max(0) as u32),
            Err(e) => {
                warn!(pool, error = %e, "capacity pool usage read failed");
                (0, 0)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use sutra_channels::load_channel_definitions;

    use super::*;

    fn channels(tenant: &str, pool: &str) -> Vec<ChannelDefinition> {
        let yaml = format!(
            "channels:\n- name: call-start\n  transport: http\n  pool: {pool}\n- name: plain\n  transport: http\n"
        );
        load_channel_definitions(yaml.as_bytes(), tenant, "calls", "1.0.0", "channels.yaml")
            .expect("channels load")
    }

    /// Without a datasource the pools are counted in memory, per process.
    #[test]
    fn a_channel_naming_an_undeclared_or_disallowed_pool_fails_to_load() {
        let dep = DeploymentId::of("dep-0000000000000000000000e1").unwrap();
        let pools = declared_pools(&[
            CapacityPool::new("trunk-main", 30).with_tenants(vec!["default".to_string()]),
            CapacityPool::new("seats", 5),
        ]);
        assert_eq!(pools.len(), 2);

        // Declared, tenant allowed (and a pool with no allow-list admits every tenant).
        validate_pool_references(&channels("default", "trunk-main"), &dep, &pools).expect("loads");
        validate_pool_references(&channels("acme", "seats"), &dep, &pools).expect("loads");

        let undeclared = validate_pool_references(&channels("default", "nowhere"), &dep, &pools)
            .expect_err("undeclared pool");
        assert!(
            undeclared.contains("SUTRA.CONFIG.CHANNEL.POOL_UNDECLARED"),
            "{undeclared}"
        );
        let disallowed = validate_pool_references(&channels("acme", "trunk-main"), &dep, &pools)
            .expect_err("tenant outside the allow-list");
        assert!(
            disallowed.contains("SUTRA.CONFIG.CHANNEL.POOL_TENANT_NOT_ALLOWED"),
            "{disallowed}"
        );

        // No datasource: an in-memory store over the declared pools.
        let store = build_capacity_store(&pools, None, "host-1-1-a").expect("pools are declared");
        assert_eq!(store.pool("seats").map(|p| p.slots), Some(5));

        // No pools declared: no store, and any `pool:` reference fails to load.
        let none = declared_pools(&[]);
        assert!(build_capacity_store(&none, None, "host-1-1-a").is_none());
        assert!(validate_pool_references(&channels("acme", "seats"), &dep, &none).is_err());
    }
}
