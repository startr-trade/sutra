//! Unit tests of the engine configuration loader.

use super::*;

#[test]
fn http_max_body_bytes_defaults_parses_and_clamps() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/d".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.http_max_body_bytes, 2 * 1024 * 1024, "default is 2 MiB");

    let env = |v: &'static str| {
        move |name: &str| (name == "SUTRA_HTTP_MAX_BODY_BYTES").then(|| v.to_string())
    };
    let c = EngineConfig::from_sources(&file, &env("41943040")).unwrap();
    assert_eq!(c.http_max_body_bytes, 41_943_040, "env sets 40 MiB");

    file.insert("sutra.http.max-body-bytes".to_string(), "10".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.http_max_body_bytes, 1024, "below 1 KiB clamps up");

    let c = EngineConfig::from_sources(&file, &env("2147483648")).unwrap();
    assert_eq!(c.http_max_body_bytes, 1 << 30, "above 1 GiB clamps down");

    let err = EngineConfig::from_sources(&file, &env("40MB")).unwrap_err();
    assert!(err.0.contains("sutra.http.max-body-bytes"), "{}", err.0);
}

#[test]
fn precedence_canonical_env_over_file() {
    let mut file = BTreeMap::new();
    file.insert(
        "sutra.deployments.dir".to_string(),
        "/from-file".to_string(),
    );
    file.insert("sutra.http.port".to_string(), "1111".to_string());

    // file only
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.deployments_dir, Some(PathBuf::from("/from-file")));
    assert_eq!(c.http_port, 1111);

    // canonical env beats the file
    let c = EngineConfig::from_sources(&file, &|name| match name {
        "SUTRA_DEPLOYMENTS_DIR" => Some("/canonical".into()),
        "SUTRA_HTTP_PORT" => Some("0".into()),
        "SUTRA_DATASOURCE_URL" => Some("postgresql://db/engine".into()),
        _ => None,
    })
    .unwrap();
    assert_eq!(c.deployments_dir, Some(PathBuf::from("/canonical")));
    assert_eq!(c.http_port, 0);
    assert_eq!(c.datasource_url.as_deref(), Some("postgresql://db/engine"));

    // unset env falls back to the file
    let c = EngineConfig::from_sources(&file, &|name| match name {
        "SUTRA_DEPLOYMENTS_DIR" => Some("/canonical".into()),
        _ => None,
    })
    .unwrap();
    assert_eq!(c.deployments_dir, Some(PathBuf::from("/canonical")));
    assert_eq!(c.http_port, 1111, "unset env falls back to the file");

    // Only the canonical `SUTRA_*` env names are read — any other prefix is ignored,
    // so the file values stand and an unset canonical key stays `None`.
    let c = EngineConfig::from_sources(&file, &|name| match name {
        "APP_HTTP_PORT" => Some("0".into()),
        "APP_DATASOURCE_URL" => Some("postgresql://db/engine".into()),
        _ => None,
    })
    .unwrap();
    assert_eq!(c.deployments_dir, Some(PathBuf::from("/from-file")));
    assert_eq!(c.http_port, 1111);
    assert_eq!(c.datasource_url, None);
}

#[test]
fn deferred_ack_knobs_default_and_parse_from_env_or_file() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Documented defaults: capacity 10 000, timeout PT1H, sweep PT1M.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.deferred_ack, DeferredAckConfig::default());
    assert_eq!(c.deferred_ack.capacity, 10_000);
    assert_eq!(c.deferred_ack.timeout, std::time::Duration::from_secs(3600));
    assert_eq!(
        c.deferred_ack.sweep_interval,
        std::time::Duration::from_secs(60)
    );

    // File values parse (ISO-8601 + bare seconds); a canonical env var beats the file.
    file.insert("sutra.ack.deferred.capacity".to_string(), "500".to_string());
    file.insert("sutra.ack.deferred.timeout".to_string(), "PT2H".to_string());
    file.insert(
        "sutra.ack.deferred.sweep-interval".to_string(),
        "30".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_ACK_DEFERRED_CAPACITY").then(|| "2000".to_string())
    })
    .unwrap();
    assert_eq!(c.deferred_ack.capacity, 2000, "env beats the file");
    assert_eq!(c.deferred_ack.timeout, std::time::Duration::from_secs(7200));
    assert_eq!(
        c.deferred_ack.sweep_interval,
        std::time::Duration::from_secs(30)
    );

    // Invalid values fail closed: zero/garbage capacity, zero sweep interval.
    file.insert("sutra.ack.deferred.capacity".to_string(), "0".to_string());
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
    file.insert(
        "sutra.ack.deferred.capacity".to_string(),
        "many".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
    file.insert("sutra.ack.deferred.capacity".to_string(), "500".to_string());
    file.insert(
        "sutra.ack.deferred.sweep-interval".to_string(),
        "PT0S".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
}

#[test]
fn object_stores_are_declared_by_file_keys_or_the_list_and_fail_closed() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    assert!(EngineConfig::from_sources(&file, &|_| None)
        .unwrap()
        .object_stores
        .is_empty());
    file.insert(
        "sutra.object-stores.recordings.uri".to_string(),
        "s3://call-recordings/calls".to_string(),
    );
    file.insert(
        "sutra.object-stores.recordings.endpoint".to_string(),
        "http://store:9000".to_string(),
    );
    file.insert(
        "sutra.object-stores.recordings.access-key".to_string(),
        "env:STORE_ACCESS".to_string(),
    );
    file.insert(
        "sutra.object-stores.recordings.secret-key".to_string(),
        "env:STORE_SECRET".to_string(),
    );
    file.insert(
        "sutra.object-stores.recordings.kek".to_string(),
        "secret:recordings-kek".to_string(),
    );
    // `scratch` is declared by env alone, through the list key, and stores objects as is.
    let env = |name: &str| match name {
        "SUTRA_OBJECT_STORES" => Some("scratch".to_string()),
        "SUTRA_OBJECT_STORES_SCRATCH_URI" => Some("memory://scratch-media".to_string()),
        "SUTRA_OBJECT_STORES_SCRATCH_ENCRYPTION" => Some("none".to_string()),
        "SUTRA_OBJECT_STORES_RECORDINGS_KEY_ID" => Some("calls-2026".to_string()),
        _ => None,
    };
    let c = EngineConfig::from_sources(&file, &env).unwrap();
    let names: Vec<&str> = c.object_stores.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["recordings", "scratch"]);
    let rec = &c.object_stores[0];
    assert_eq!(rec.endpoint.as_deref(), Some("http://store:9000"));
    assert_eq!(rec.region, "us-east-1");
    assert!(rec.sealed);
    assert_eq!(rec.kek_ref.as_deref(), Some("secret:recordings-kek"));
    assert_eq!(rec.key_id, "calls-2026");
    assert!(!format!("{rec:?}").contains("STORE_ACCESS"));
    let scratch = &c.object_stores[1];
    assert!(!scratch.sealed && scratch.kek_ref.is_none());
    assert_eq!(scratch.key_id, "recordings");

    // Fail closed: no uri, a bad uri, sealed without a kek, s3 without credentials, an
    // unknown encryption.
    for (key, value) in [
        ("sutra.object-stores.other.region", "eu-west-1"),
        ("sutra.object-stores.recordings.uri", "ftp://x"),
        ("sutra.object-stores.recordings.kek", ""),
        ("sutra.object-stores.recordings.secret-key", ""),
        ("sutra.object-stores.recordings.encryption", "rot13"),
    ] {
        let mut broken = file.clone();
        broken.insert(key.to_string(), value.to_string());
        assert!(
            EngineConfig::from_sources(&broken, &|_| None).is_err(),
            "{key}={value}"
        );
    }
}

#[test]
fn capacity_pools_are_declared_by_file_keys_or_the_list_and_env_overrides_each_field() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    // None by default.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert!(c.capacity_pools.is_empty());

    file.insert(
        "sutra.capacity-pools.trunk-main.slots".to_string(),
        "30".to_string(),
    );
    file.insert(
        "sutra.capacity-pools.trunk-main.reserve.inbound".to_string(),
        "6".to_string(),
    );
    file.insert(
        "sutra.capacity-pools.trunk-main.tenants".to_string(),
        "default, acme".to_string(),
    );
    // `seats` is declared by env alone, through the list key.
    let env = |name: &str| match name {
        "SUTRA_CAPACITY_POOLS" => Some("seats".to_string()),
        "SUTRA_CAPACITY_POOLS_SEATS_SLOTS" => Some("5".to_string()),
        "SUTRA_CAPACITY_POOLS_TRUNK_MAIN_RESERVE_OUTBOUND" => Some("2".to_string()),
        _ => None,
    };
    let c = EngineConfig::from_sources(&file, &env).unwrap();
    assert_eq!(
        c.capacity_pools,
        vec![
            sutra_channels::CapacityPool::new("seats", 5),
            sutra_channels::CapacityPool::new("trunk-main", 30)
                .with_reserves(6, 2)
                .with_tenants(vec!["default".to_string(), "acme".to_string()]),
        ]
    );

    // Fail closed: a declared pool without slots, reserves larger than the pool, a bad
    // number, an empty allow-list.
    let mut broken = file.clone();
    broken.insert(
        "sutra.capacity-pools.other.reserve.inbound".to_string(),
        "1".to_string(),
    );
    assert!(EngineConfig::from_sources(&broken, &|_| None).is_err());
    let mut broken = file.clone();
    broken.insert(
        "sutra.capacity-pools.trunk-main.reserve.outbound".to_string(),
        "25".to_string(),
    );
    assert!(EngineConfig::from_sources(&broken, &|_| None).is_err());
    let mut broken = file.clone();
    broken.insert(
        "sutra.capacity-pools.trunk-main.slots".to_string(),
        "many".to_string(),
    );
    assert!(EngineConfig::from_sources(&broken, &|_| None).is_err());
    let mut broken = file.clone();
    broken.insert(
        "sutra.capacity-pools.trunk-main.tenants".to_string(),
        " , ".to_string(),
    );
    assert!(EngineConfig::from_sources(&broken, &|_| None).is_err());
}

#[test]
fn instance_sweep_knobs_default_and_parse_from_env_or_file() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Documented defaults: sweep PT1M, claim timeout PT5M.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(
        c.instance_sweep,
        crate::sweeper::StuckInstanceScannerConfig::default()
    );
    assert_eq!(
        c.instance_sweep.interval,
        std::time::Duration::from_secs(60)
    );
    assert_eq!(
        c.instance_sweep.claim_timeout,
        std::time::Duration::from_secs(300)
    );

    // File values parse (ISO-8601 + bare seconds); a canonical env var beats the file.
    file.insert(
        "sutra.instance.sweep-interval".to_string(),
        "PT10S".to_string(),
    );
    file.insert(
        "sutra.instance.claim-timeout".to_string(),
        "120".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_INSTANCE_CLAIM_TIMEOUT").then(|| "PT30M".to_string())
    })
    .unwrap();
    assert_eq!(
        c.instance_sweep.interval,
        std::time::Duration::from_secs(10)
    );
    assert_eq!(
        c.instance_sweep.claim_timeout,
        std::time::Duration::from_secs(1800),
        "env beats the file"
    );

    // Fail closed: a zero interval hot-loops the scanner; a zero timeout (or one inside a
    // single sweep tick) would reclaim instances out from under a live owner.
    file.insert(
        "sutra.instance.sweep-interval".to_string(),
        "PT0S".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
    file.insert(
        "sutra.instance.sweep-interval".to_string(),
        "PT10S".to_string(),
    );
    file.insert(
        "sutra.instance.claim-timeout".to_string(),
        "PT0S".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
    file.insert(
        "sutra.instance.claim-timeout".to_string(),
        "PT10S".to_string(),
    );
    assert!(
        EngineConfig::from_sources(&file, &|_| None).is_err(),
        "claim-timeout must be strictly greater than the sweep interval"
    );
}

#[test]
fn the_max_pass_duration_defaults_to_an_hour_and_may_be_switched_off() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    let limit = |file: &BTreeMap<String, String>| {
        EngineConfig::from_sources(file, &|_| None).map(|c| c.instance_sweep.max_pass_duration)
    };

    assert_eq!(
        limit(&file).unwrap(),
        Some(std::time::Duration::from_secs(3600))
    );
    file.insert(
        "sutra.instance.max-pass-duration".to_string(),
        "PT0S".to_string(),
    );
    assert_eq!(limit(&file).unwrap(), None, "no limit");
    file.insert(
        "sutra.instance.max-pass-duration".to_string(),
        "PT5M".to_string(),
    );
    assert_eq!(
        limit(&file).unwrap(),
        Some(std::time::Duration::from_secs(300)),
        "the claim timeout itself is accepted"
    );
    file.insert(
        "sutra.instance.max-pass-duration".to_string(),
        "PT4M".to_string(),
    );
    assert!(limit(&file).is_err(), "below the claim timeout");
}

// Phase-2 note (execution scale-out §8): the Phase-1 refusal of `shards > 1`
// (`SUTRA.CONFIG.ENGINE.SHARDS_UNSUPPORTED`) was a DESIGNED interim posture — this
// test's refusal leg is the one planned expectation change of the N-lane landing;
// everything else in it is unchanged.
#[test]
fn engine_shard_knobs_default_parse_and_accept_n_lanes() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Documented defaults: one lane, unbounded queue — byte-identical to the
    // pre-router engine.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.engine_shards, EngineShardConfig::default());
    assert_eq!(c.engine_shards.shards, 1);
    assert_eq!(c.engine_shards.queue_capacity, None);

    // An explicit 1 and a bounded queue both parse; a canonical env var beats the file.
    file.insert("sutra.engine.shards".to_string(), "1".to_string());
    file.insert(
        "sutra.engine.shard-queue-capacity".to_string(),
        "64".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_ENGINE_SHARD_QUEUE_CAPACITY").then(|| "128".to_string())
    })
    .unwrap();
    assert_eq!(c.engine_shards.shards, 1);
    assert_eq!(
        c.engine_shards.queue_capacity,
        Some(128),
        "env beats the file"
    );

    // Fail closed: zero lanes is meaningless, and a zero capacity is "no queue at
    // all" (UNSET is how an unbounded queue is asked for).
    file.insert("sutra.engine.shards".to_string(), "0".to_string());
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
    file.insert("sutra.engine.shards".to_string(), "1".to_string());
    file.insert(
        "sutra.engine.shard-queue-capacity".to_string(),
        "0".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
    file.insert(
        "sutra.engine.shard-queue-capacity".to_string(),
        "64".to_string(),
    );

    // shards > 1 is ACCEPTED (Phase 2 of the execution scale-out: N lanes are live;
    // the Phase-1 SHARDS_UNSUPPORTED refusal is lifted, per the design's plan).
    file.insert("sutra.engine.shards".to_string(), "4".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.engine_shards.shards, 4);
    assert_eq!(
        c.engine_shards.queue_capacity,
        Some(64),
        "the per-lane queue bound rides along unchanged"
    );
}

#[test]
fn instance_retention_defaults_to_a_week_and_accepts_pt0s_as_delete_at_terminal() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Documented defaults: retain P7D, purge hourly.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(
        c.instance_retention,
        crate::sweeper::TerminalRetentionConfig::default()
    );
    assert_eq!(
        c.instance_retention.retention,
        std::time::Duration::from_secs(604_800)
    );
    assert_eq!(
        c.instance_retention.interval,
        std::time::Duration::from_secs(3600)
    );

    // File values parse (day component included); a canonical env var beats the file.
    file.insert("sutra.instance.retention".to_string(), "P30D".to_string());
    file.insert(
        "sutra.instance.retention-sweep-interval".to_string(),
        "PT15M".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_INSTANCE_RETENTION").then(|| "PT36H".to_string())
    })
    .unwrap();
    assert_eq!(
        c.instance_retention.retention,
        std::time::Duration::from_secs(129_600),
        "env beats the file"
    );
    assert_eq!(
        c.instance_retention.interval,
        std::time::Duration::from_secs(900)
    );

    // PT0S is LEGAL for the retention itself — it is the explicit "keep no history, delete at
    // the terminal step" posture, i.e. the engine's behaviour before P1-2.
    file.insert("sutra.instance.retention".to_string(), "PT0S".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.instance_retention.retention, std::time::Duration::ZERO);

    // …but a zero purge cadence is not: it would hot-loop the sweep task.
    file.insert(
        "sutra.instance.retention-sweep-interval".to_string(),
        "PT0S".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
}

#[test]
fn outbox_concurrency_defaults_and_bounds() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_tuning.workers, 32);
    assert_eq!(c.outbox_tuning.destination_concurrency, 32);
    assert_eq!(c.outbox_tuning.max_buffered, 4096);
    assert_eq!(c.outbox_tuning.lag_warn, std::time::Duration::from_secs(10));

    file.insert("sutra.outbox.workers".to_string(), "5000".to_string());
    file.insert(
        "sutra.outbox.max-buffered".to_string(),
        "1000000".to_string(),
    );
    file.insert("sutra.outbox.lag-warn".to_string(), "PT0S".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_tuning.workers, 1024, "capped at 1024");
    assert_eq!(c.outbox_tuning.max_buffered, 100_000, "capped at 100 000");
    assert!(
        c.outbox_tuning.lag_warn.is_zero(),
        "PT0S turns the WARN off"
    );

    file.insert("sutra.outbox.workers".to_string(), "32".to_string());
    file.insert("sutra.outbox.max-buffered".to_string(), "8".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(
        c.outbox_tuning.max_buffered, 32,
        "the buffer holds at least one row per send in flight"
    );

    for (key, bad) in [
        ("sutra.outbox.destination-concurrency", "0"),
        ("sutra.outbox.max-buffered", "none"),
        ("sutra.outbox.lag-warn", "soon"),
    ] {
        let mut f = file.clone();
        f.insert(key.to_string(), bad.to_string());
        assert!(
            EngineConfig::from_sources(&f, &|_| None).is_err(),
            "{key}={bad} is refused"
        );
    }
}

#[test]
fn destination_concurrency_is_clamped_to_workers() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    file.insert("sutra.outbox.workers".to_string(), "4".to_string());
    file.insert(
        "sutra.outbox.destination-concurrency".to_string(),
        "16".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_tuning.destination_concurrency, 4);
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_OUTBOX_DESTINATION_CONCURRENCY").then(|| "2".to_string())
    })
    .unwrap();
    assert_eq!(c.outbox_tuning.destination_concurrency, 2);
}

#[test]
fn outbox_workers_batch_size_and_pools_default_and_parse() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_tuning.workers, DEFAULT_OUTBOX_WORKERS);
    assert_eq!(
        c.outbox_tuning.batch_size, 50,
        "the pre-0.6.5 hardcoded batch"
    );
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_ENGINE_SHARDS").then(|| "32".to_string())
    })
    .unwrap();
    assert_eq!(
        c.outbox_tuning.workers, DEFAULT_OUTBOX_WORKERS,
        "the send bound no longer follows the lane count"
    );
    assert_eq!(
        c.datasource_pools.max_connections, 8,
        "the pre-0.6.5 pool size"
    );
    assert_eq!(c.datasource_pools.dispatch_max_connections, 4);

    file.insert("sutra.outbox.workers".to_string(), "16".to_string());
    file.insert("sutra.outbox.batch-size".to_string(), "200".to_string());
    file.insert(
        "sutra.datasource.max-connections".to_string(),
        "24".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_DATASOURCE_DISPATCH_MAX_CONNECTIONS").then(|| "4".to_string())
    })
    .unwrap();
    assert_eq!(c.outbox_tuning.workers, 16);
    assert_eq!(c.outbox_tuning.batch_size, 200);
    assert_eq!(c.datasource_pools.max_connections, 24);
    assert_eq!(c.datasource_pools.dispatch_max_connections, 4);

    for (key, bad) in [
        ("sutra.outbox.workers", "0"),
        ("sutra.outbox.batch-size", "-1"),
        ("sutra.datasource.max-connections", "many"),
    ] {
        let mut f = file.clone();
        f.insert(key.to_string(), bad.to_string());
        assert!(
            EngineConfig::from_sources(&f, &|_| None).is_err(),
            "{key}={bad}"
        );
    }
}

#[test]
fn outbox_tick_interval_parses_iso8601_and_defaults_to_pt5s() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_tick_interval, std::time::Duration::from_secs(5));

    file.insert(
        "sutra.outbox.tick-interval".to_string(),
        "PT0.2S".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(
        c.outbox_tick_interval,
        std::time::Duration::from_millis(200)
    );

    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_OUTBOX_TICK_INTERVAL").then(|| "PT1M30S".to_string())
    })
    .unwrap();
    assert_eq!(c.outbox_tick_interval, std::time::Duration::from_secs(90));

    file.insert("sutra.outbox.tick-interval".to_string(), "7".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_tick_interval, std::time::Duration::from_secs(7));

    file.insert(
        "sutra.outbox.tick-interval".to_string(),
        "five seconds".to_string(),
    );
    assert!(EngineConfig::from_sources(&file, &|_| None).is_err());
}

#[test]
fn outbox_retry_defaults_match_the_shipped_curve_and_parse_overrides() {
    use std::time::Duration;
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Defaults reproduce RetryPolicy::default() (PT1S / PT5M / jitter on).
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_retry, RetryConfig::default());
    assert_eq!(c.outbox_retry.base_delay, Duration::from_secs(1));
    assert_eq!(c.outbox_retry.max_delay, Duration::from_secs(300));
    assert!(c.outbox_retry.jitter);

    // File overrides (generalized shape).
    file.insert(
        "sutra.outbox.retry.base-delay".to_string(),
        "PT2S".to_string(),
    );
    file.insert(
        "sutra.outbox.retry.max-delay".to_string(),
        "PT30S".to_string(),
    );
    file.insert("sutra.outbox.retry.jitter".to_string(), "false".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_retry.base_delay, Duration::from_secs(2));
    assert_eq!(c.outbox_retry.max_delay, Duration::from_secs(30));
    assert!(!c.outbox_retry.jitter);

    // Canonical env beats the file.
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_OUTBOX_RETRY_BASE_DELAY").then(|| "PT5S".to_string())
    })
    .unwrap();
    assert_eq!(c.outbox_retry.base_delay, Duration::from_secs(5));

    // Fail-closed: max < base.
    let mut bad = BTreeMap::new();
    bad.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    bad.insert(
        "sutra.outbox.retry.base-delay".to_string(),
        "PT10S".to_string(),
    );
    bad.insert(
        "sutra.outbox.retry.max-delay".to_string(),
        "PT1S".to_string(),
    );
    let err = EngineConfig::from_sources(&bad, &|_| None).unwrap_err();
    assert!(err.0.contains("max-delay"), "{}", err.0);

    // Fail-closed: non-boolean jitter.
    bad.insert(
        "sutra.outbox.retry.max-delay".to_string(),
        "PT30S".to_string(),
    );
    bad.insert("sutra.outbox.retry.jitter".to_string(), "maybe".to_string());
    let err = EngineConfig::from_sources(&bad, &|_| None).unwrap_err();
    assert!(err.0.contains("jitter"), "{}", err.0);
}

#[test]
fn outbox_max_attempts_is_absent_by_default_and_parses_a_configured_ceiling() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // ABSENT = retry forever. This is the documented default, not an oversight: a default
    // ceiling would silently convert "the broker was down for an hour" into "the message was
    // dropped", and at-least-once is the outbox's whole contract.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_retry.max_attempts, None);

    file.insert(
        "sutra.outbox.retry.max-attempts".to_string(),
        "7".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.outbox_retry.max_attempts, Some(7));

    // The canonical env twin beats the file, like every other key.
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_OUTBOX_RETRY_MAX_ATTEMPTS").then(|| "3".to_string())
    })
    .unwrap();
    assert_eq!(c.outbox_retry.max_attempts, Some(3));

    // Fail-closed on a value that cannot mean anything: "give up before attempting" is never
    // what was intended, and silently coercing it would stop the outbox delivering at all.
    for raw in ["0", "-1", "lots", "3.5"] {
        let mut bad = file.clone();
        bad.insert(
            "sutra.outbox.retry.max-attempts".to_string(),
            raw.to_string(),
        );
        let err = EngineConfig::from_sources(&bad, &|_| None).unwrap_err();
        assert!(
            err.0.contains("max-attempts"),
            "max-attempts='{raw}' must refuse boot: {}",
            err.0
        );
    }
}

#[test]
fn payload_cap_defaults_to_ten_mebibytes_and_parses_overrides() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Default = the shipped 10 MiB global ceiling.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(
        c.payload_cap_bytes,
        sutra_channels::PayloadCapPolicy::DEFAULT_MAX_PAYLOAD_BYTES
    );
    assert_eq!(c.payload_cap_bytes, 10 * 1024 * 1024);

    // `0` disables the global cap.
    file.insert("sutra.codec.max-payload-bytes".to_string(), "0".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.payload_cap_bytes, 0);

    // Canonical env overrides the file.
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_CODEC_MAX_PAYLOAD_BYTES").then(|| "1048576".to_string())
    })
    .unwrap();
    assert_eq!(c.payload_cap_bytes, 1024 * 1024);

    // A non-numeric / negative value is a fail-closed config error.
    file.insert(
        "sutra.codec.max-payload-bytes".to_string(),
        "-1".to_string(),
    );
    let err = EngineConfig::from_sources(&file, &|_| None).unwrap_err();
    assert!(err.0.contains("max-payload-bytes"), "{}", err.0);
}

#[test]
fn audit_spool_keys_default_parse_and_fail_closed() {
    use std::time::Duration;
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    let s = &c.audit.spool;
    assert_eq!(s.spool.dir, PathBuf::from("/var/lib/sutra/audit-spool"));
    assert_eq!(s.spool.segment_bytes, 67_108_864);
    assert_eq!(s.spool.sync_linger, Duration::from_millis(5));
    assert_eq!(s.spool.max_bytes, 8_589_934_592);
    assert_eq!(s.spool.sync_timeout, Duration::from_secs(30));
    assert_eq!(s.spool.retain, Duration::from_secs(3600));
    assert_eq!(s.shipper.batch_max, 256);
    assert_eq!(s.shipper.batch_linger, Duration::from_millis(5));
    assert_eq!(s.files, None, "the file store is off without a directory");
    assert_eq!(s.default_sink, None);
    assert_eq!(s.shutdown_timeout, Duration::from_secs(10));

    let mut set = file.clone();
    for (k, v) in [
        ("sutra.audit.spool.dir", "/data/spool"),
        ("sutra.audit.spool.sync-linger-ms", "0"),
        ("sutra.audit.spool.sync-timeout", "PT5S"),
        ("sutra.audit.batch-max", "64"),
        ("sutra.audit.batch-linger-ms", "2"),
        ("sutra.audit.jsonl.dir", "/data/audit"),
        ("sutra.audit.jsonl.rotate-interval", "PT10M"),
        ("sutra.audit.jsonl.retention", "P30D"),
        ("sutra.audit.default-sink", "jsonl"),
        ("sutra.audit.shutdown-timeout", "PT2S"),
    ] {
        set.insert(k.to_string(), v.to_string());
    }
    let c = EngineConfig::from_sources(&set, &|name| {
        (name == "SUTRA_AUDIT_SPOOL_MAX_BYTES").then(|| "1024".to_string())
    })
    .unwrap();
    let s = &c.audit.spool;
    assert_eq!(s.spool.dir, PathBuf::from("/data/spool"));
    assert_eq!(s.spool.sync_linger, Duration::ZERO);
    assert_eq!(s.spool.sync_timeout, Duration::from_secs(5));
    assert_eq!(s.spool.max_bytes, 1024);
    assert_eq!(s.shipper.batch_max, 64);
    assert_eq!(s.shipper.batch_linger, Duration::from_millis(2));
    let files = s.files.as_ref().expect("the file store is on");
    assert_eq!(files.dir, PathBuf::from("/data/audit"));
    assert_eq!(files.rotate_interval, Duration::from_secs(600));
    assert_eq!(files.rotate_bytes, 268_435_456);
    assert_eq!(files.retention, Some(Duration::from_secs(30 * 86_400)));
    assert_eq!(files.dedup_window, Duration::from_secs(900));
    assert_eq!(files.retention_sweep_interval, Duration::from_secs(600));
    assert_eq!(s.default_sink.as_deref(), Some("jsonl"));
    assert_eq!(s.shutdown_timeout, Duration::from_secs(2));

    // A bad value is a startup error naming its key.
    for (key, bad) in [
        ("sutra.audit.spool.segment-bytes", "lots"),
        ("sutra.audit.spool.sync-timeout", "soon"),
        ("sutra.audit.batch-max", "0"),
    ] {
        let mut broken = file.clone();
        broken.insert(key.to_string(), bad.to_string());
        let err = EngineConfig::from_sources(&broken, &|_| None).unwrap_err();
        assert!(err.0.contains(key), "{key}: {}", err.0);
    }
    // The deprecated single file and the directory exclude each other.
    let mut both = file.clone();
    both.insert("sutra.audit.jsonl.dir".to_string(), "/a".to_string());
    both.insert("sutra.audit.jsonl.path".to_string(), "/b.jsonl".to_string());
    let err = EngineConfig::from_sources(&both, &|_| None).unwrap_err();
    assert!(err.0.contains("sutra.audit.jsonl.dir"), "{}", err.0);
}

#[test]
fn audit_jsonl_path_is_off_by_default_and_parses_from_env_or_file() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Off by default (no engine-global audit sink — neither JSONL, OTel, nor SQL).
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.audit.jsonl_path, None);
    assert_eq!(c.audit.otel_endpoint, None);
    assert!(!c.audit.sql.enabled());

    // Canonical env activates the JSONL sink.
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_AUDIT_JSONL").then(|| "/var/log/sutra/audit.jsonl".to_string())
    })
    .unwrap();
    assert_eq!(
        c.audit.jsonl_path,
        Some(PathBuf::from("/var/log/sutra/audit.jsonl"))
    );

    // File form.
    file.insert(
        "sutra.audit.jsonl.path".to_string(),
        "/data/audit.jsonl".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.audit.jsonl_path, Some(PathBuf::from("/data/audit.jsonl")));

    // The OTel-log sink activates on a DEDICATED endpoint (`sutra.audit.otel.endpoint`) — its own
    // audit OTLP pipeline, never the engine telemetry stream. `None` when unset/blank.
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_AUDIT_OTEL_ENDPOINT").then(|| "http://audit-otel:4317".to_string())
    })
    .unwrap();
    assert_eq!(
        c.audit.otel_endpoint.as_deref(),
        Some("http://audit-otel:4317")
    );
    // JSONL + OTel compose (both set here).
    assert_eq!(c.audit.jsonl_path, Some(PathBuf::from("/data/audit.jsonl")));

    file.insert(
        "sutra.audit.otel.endpoint".to_string(),
        "http://a:4317".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.audit.otel_endpoint.as_deref(), Some("http://a:4317"));
    // A blank endpoint is treated as unset.
    file.insert("sutra.audit.otel.endpoint".to_string(), "  ".to_string());
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.audit.otel_endpoint, None);

    // The SQL store is on when its database URL is set (`sutra.audit.sql.url`).
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_AUDIT_SQL_URL").then(|| "postgres://audit-db:5432/audit".to_string())
    })
    .unwrap();
    assert!(c.audit.sql.enabled());
    assert_eq!(c.audit.sql.max_connections, 4);
    assert_eq!(c.audit.sql.legacy_flag, None);
    // The deprecated flag set to true alongside a URL is accepted (a warning at startup).
    file.insert("sutra.audit.sql".to_string(), "1".to_string());
    file.insert(
        "sutra.audit.sql.url".to_string(),
        "postgres://audit-db/audit".to_string(),
    );
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert!(c.audit.sql.enabled());
    assert_eq!(c.audit.sql.legacy_flag, Some(true));
}

#[test]
fn the_setting_is_read_from_the_file_and_the_environment() {
    const KEY: &str = "sutra.audit.sql.adopt-unowned";
    let read = |pairs: &[(&str, &str)], env: Option<&str>| {
        EngineConfig::from_sources(&audit_file(pairs), &|name| {
            env.filter(|_| name == "SUTRA_AUDIT_SQL_ADOPT_UNOWNED")
                .map(str::to_string)
        })
    };
    assert!(!read(&[], None).unwrap().audit.sql_adopt_unowned);
    assert!(
        read(&[(KEY, "true")], None)
            .unwrap()
            .audit
            .sql_adopt_unowned
    );
    assert!(read(&[], Some("true")).unwrap().audit.sql_adopt_unowned);
    let err = read(&[(KEY, "once")], None).unwrap_err();
    assert!(err.0.contains(KEY), "{}", err.0);
}

fn audit_file(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    for (k, v) in pairs {
        file.insert((*k).to_string(), (*v).to_string());
    }
    file
}

/// The deprecated flag on its own no longer turns SQL audit on — there is no
/// database to write it to — and refuses startup; `false` with a URL contradicts it.
#[test]
fn sql_true_without_url_refused() {
    let err = EngineConfig::from_sources(&audit_file(&[("sutra.audit.sql", "true")]), &|_| None)
        .unwrap_err();
    assert!(err.0.contains(AUDIT_SQL_URL_REQUIRED), "{}", err.0);
    let err = EngineConfig::from_sources(
        &audit_file(&[
            ("sutra.audit.sql", "false"),
            ("sutra.audit.sql.url", "postgres://audit-db/audit"),
        ]),
        &|_| None,
    )
    .unwrap_err();
    assert!(err.0.contains(AUDIT_SQL_CONFLICT), "{}", err.0);
    // `false` alone is just off.
    let c = EngineConfig::from_sources(&audit_file(&[("sutra.audit.sql", "false")]), &|_| None)
        .unwrap();
    assert!(!c.audit.sql.enabled());
}

/// An audit URL naming the engine's own database refuses startup, whatever the
/// spelling of the database (explicit, or defaulted to the user name).
#[test]
fn audit_url_equal_to_engine_refused() {
    let err = EngineConfig::from_sources(
        &audit_file(&[
            (
                "sutra.datasource.url",
                "postgres://sutra@db.internal:5432/sutra",
            ),
            (
                "sutra.audit.sql.url",
                "postgres://auditor@DB.internal/sutra",
            ),
        ]),
        &|_| None,
    )
    .unwrap_err();
    assert!(err.0.contains(AUDIT_SHARES_ENGINE_DB), "{}", err.0);
    let err = EngineConfig::from_sources(
        &audit_file(&[
            ("sutra.datasource.url", "postgres://sutra@db.internal/"),
            (
                "sutra.audit.sql.url",
                "postgres://sutra@db.internal:5432/sutra",
            ),
        ]),
        &|_| None,
    )
    .unwrap_err();
    assert!(err.0.contains(AUDIT_SHARES_ENGINE_DB), "{}", err.0);
}

/// The same server with another database is allowed (test stacks need it) and is
/// reported as [`AuditDbPlacement::SameServer`], which startup logs as a warning.
#[test]
fn audit_url_same_server_warns() {
    let c = EngineConfig::from_sources(
        &audit_file(&[
            (
                "sutra.datasource.url",
                "postgres://sutra@db.internal:5432/sutra",
            ),
            (
                "sutra.audit.sql.url",
                "postgres://sutra@db.internal:5432/sutra_audit",
            ),
        ]),
        &|_| None,
    )
    .unwrap();
    assert!(c.audit.sql.enabled());
    assert_eq!(
        audit_db_placement(
            c.datasource_url.as_deref(),
            None,
            c.audit.sql.url.as_deref().unwrap(),
            None
        )
        .unwrap(),
        AuditDbPlacement::SameServer
    );
    assert_eq!(
        audit_db_placement(
            Some("postgres://sutra@db.internal:5432/sutra"),
            None,
            "postgres://sutra@audit.internal:5432/sutra",
            None
        )
        .unwrap(),
        AuditDbPlacement::Separate,
        "another host is a separate instance, even with the same database name"
    );
    assert_eq!(
        audit_db_placement(None, None, "postgres://audit/a", None).unwrap(),
        AuditDbPlacement::Separate
    );
}

/// Audit retention is off by default and parses its three keys.
#[test]
fn audit_retention_defaults_and_parses() {
    let c = EngineConfig::from_sources(&audit_file(&[]), &|_| None).unwrap();
    assert_eq!(c.audit.retention, AuditRetentionConfig::default());
    assert_eq!(c.audit.retention.retention, None);
    assert_eq!(c.audit.retention.sweep_interval.as_secs(), 600);
    assert_eq!(c.audit.retention.batch, 10_000);
    let c = EngineConfig::from_sources(
        &audit_file(&[
            ("sutra.audit.retention", "P30D"),
            ("sutra.audit.retention-sweep-interval", "PT1M"),
            ("sutra.audit.retention-batch", "500"),
        ]),
        &|_| None,
    )
    .unwrap();
    assert_eq!(
        c.audit.retention.retention,
        Some(std::time::Duration::from_secs(30 * 86_400))
    );
    assert_eq!(c.audit.retention.sweep_interval.as_secs(), 60);
    assert_eq!(c.audit.retention.batch, 500);
    for (key, bad) in [
        ("sutra.audit.retention-sweep-interval", "PT0S"),
        ("sutra.audit.retention-batch", "0"),
        ("sutra.audit.retention", "soon"),
    ] {
        assert!(
            EngineConfig::from_sources(&audit_file(&[(key, bad)]), &|_| None).is_err(),
            "{key}={bad} is refused"
        );
    }
}

#[test]
fn parse_duration_rejects_malformed_forms() {
    assert!(parse_duration("PT").is_err());
    assert!(parse_duration("PT5").is_err());
    assert!(parse_duration("").is_err());
    assert!(parse_duration("P").is_err());
    // A month is not a duration, and a week is not a unit this engine takes.
    assert!(parse_duration("P1M").is_err());
    assert!(parse_duration("P2W").is_err());
    // Units in the wrong half are rejected rather than silently reinterpreted.
    assert!(parse_duration("P5S").is_err());
    assert!(parse_duration("PT1D").is_err());
    assert_eq!(
        parse_duration("pt2h").unwrap(),
        std::time::Duration::from_secs(7200)
    );
}

#[test]
fn parse_duration_accepts_the_day_component_the_retention_window_is_stated_in() {
    assert_eq!(
        parse_duration("P7D").unwrap(),
        std::time::Duration::from_secs(604_800)
    );
    assert_eq!(
        parse_duration("P1DT12H").unwrap(),
        std::time::Duration::from_secs(129_600)
    );
    assert_eq!(parse_duration("PT0S").unwrap(), std::time::Duration::ZERO);
    // Every pre-existing PT… form is untouched.
    assert_eq!(
        parse_duration("PT1M30S").unwrap(),
        std::time::Duration::from_secs(90)
    );
    assert_eq!(
        parse_duration("PT0.2S").unwrap(),
        std::time::Duration::from_millis(200)
    );
}

#[test]
fn telemetry_keys_resolve_through_the_engine_config() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Defaults: telemetry off, fail-open (no error despite no telemetry keys).
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert!(!c.telemetry.is_active());

    // The k8s IT harness env set (canonical SUTRA_TELEMETRY_* + the standard
    // vendor-neutral temporality env) activates export.
    let c = EngineConfig::from_sources(&file, &|name| match name {
        "SUTRA_TELEMETRY_OTLP_ENDPOINT" => Some("http://otel-collector:4317".into()),
        "OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE" => Some("delta".into()),
        "SUTRA_TELEMETRY_SERVICE_NAME" => Some("demo-svc".into()),
        _ => None,
    })
    .unwrap();
    assert!(c.telemetry.is_active());
    assert_eq!(
        c.telemetry.otlp_endpoint.as_deref(),
        Some("http://otel-collector:4317")
    );
    assert_eq!(c.telemetry.service_name, "demo-svc");
    assert_eq!(
        c.telemetry.metrics_temporality,
        crate::otel::TemporalityPreference::Delta
    );
    assert_eq!(
        c.telemetry.metrics_wiring(),
        Some(vec![
            "tenant".to_string(),
            "module".to_string(),
            "version".to_string()
        ])
    );
}

#[test]
fn deployments_dir_is_required_and_port_validates() {
    let empty = BTreeMap::new();
    let err = EngineConfig::from_sources(&empty, &|_| None).unwrap_err();
    assert!(
        err.0.contains("sutra.deployments.dir"),
        "the deployments source is required: {}",
        err.0
    );

    let err = EngineConfig::from_sources(&empty, &|name| match name {
        "SUTRA_DEPLOYMENTS_DIR" => Some("/r".into()),
        "SUTRA_HTTP_PORT" => Some("not-a-port".into()),
        _ => None,
    })
    .unwrap_err();
    assert!(err.0.contains("not a valid port"));
}

#[test]
fn deployment_source_db_needs_no_dir_and_parses() {
    // `db` source boots from the deployment_archive store — no deployments_dir required.
    let cfg = EngineConfig::from_sources(&BTreeMap::new(), &|name| match name {
        "SUTRA_DEPLOYMENT_SOURCE" => Some("db".into()),
        _ => None,
    })
    .expect("db source needs no deployments_dir");
    assert_eq!(cfg.deployment_source, DeploymentSourceKind::Db);
    assert!(cfg.deployments_dir.is_none());

    // The default stays `dir` (and still requires a dir).
    let cfg = EngineConfig::from_sources(&BTreeMap::new(), &|name| match name {
        "SUTRA_DEPLOYMENTS_DIR" => Some("/r".into()),
        _ => None,
    })
    .unwrap();
    assert_eq!(cfg.deployment_source, DeploymentSourceKind::Dir);

    // A bogus source is rejected.
    let err = EngineConfig::from_sources(&BTreeMap::new(), &|name| match name {
        "SUTRA_DEPLOYMENT_SOURCE" => Some("s3".into()),
        _ => None,
    })
    .unwrap_err();
    assert!(err.0.contains("sutra.deployment.source"), "{}", err.0);
}

#[test]
fn crypto_envelope_and_incident_keys_parse_and_fail_closed() {
    let dir = || {
        let mut f = BTreeMap::new();
        f.insert("sutra.deployments.dir".to_string(), "/r".to_string());
        f
    };

    // Default: envelope disabled, incident_sql off (opt-in like audit.sql).
    let c = EngineConfig::from_sources(&dir(), &|_| None).unwrap();
    assert!(!c.crypto_envelope.enabled);
    assert!(c.crypto_envelope.kek_ref.is_none());
    assert!(!c.incident_sql);

    // Enabled + a KEK ref parses; the kek is captured UNRESOLVED for build-time whole-value
    // resolution (not scheme-resolved at load, like admin.auth.key-ref).
    let mut f = dir();
    f.insert(
        "sutra.crypto.envelope.enabled".to_string(),
        "true".to_string(),
    );
    f.insert(
        "sutra.crypto.envelope.kek".to_string(),
        "secret:kek".to_string(),
    );
    f.insert("sutra.incident.sql".to_string(), "true".to_string());
    let c = EngineConfig::from_sources(&f, &|_| None).unwrap();
    assert!(c.crypto_envelope.enabled);
    assert_eq!(c.crypto_envelope.kek_ref.as_deref(), Some("secret:kek"));
    assert!(c.incident_sql);

    // Fail-closed: envelope enabled without a KEK ref is refused.
    let mut f = dir();
    f.insert(
        "sutra.crypto.envelope.enabled".to_string(),
        "true".to_string(),
    );
    let err = EngineConfig::from_sources(&f, &|_| None).unwrap_err();
    assert!(err.0.contains("sutra.crypto.envelope.kek"), "{}", err.0);

    // Fail-closed: envelope + master-key are mutually exclusive (ambiguous key source).
    let mut f = dir();
    f.insert(
        "sutra.crypto.envelope.enabled".to_string(),
        "true".to_string(),
    );
    f.insert(
        "sutra.crypto.envelope.kek".to_string(),
        "secret:kek".to_string(),
    );
    f.insert("sutra.crypto.master-key".to_string(), "s3cr3t".to_string());
    let err = EngineConfig::from_sources(&f, &|_| None).unwrap_err();
    assert!(err.0.contains("mutually exclusive"), "{}", err.0);
}

#[test]
fn admin_oidc_defaults_are_fail_closed_and_keys_parse() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());

    // Defaults: no OIDC params, NOT dev-disabled → an UNCONFIGURED (503, closed) surface.
    let c = EngineConfig::from_sources(&file, &|_| None).unwrap();
    assert_eq!(c.admin_auth, AdminAuthConfig::default());
    assert!(c.admin_auth.issuer.is_none());
    assert!(c.admin_auth.audience.is_none());
    assert!(c.admin_auth.jwks.is_none());
    assert_eq!(c.admin_auth.role_claim, "roles");
    assert_eq!(c.admin_auth.required_role, "sutra-admin");
    assert!(
        !c.admin_auth.dev_disabled,
        "gating is never dev-disabled by default"
    );

    // Canonical env configures the OIDC gating (issuer/audience/jwks + claim wiring).
    let c = EngineConfig::from_sources(&file, &|name| match name {
        "SUTRA_ADMIN_OIDC_ISSUER" => Some("https://idp.example.com/".into()),
        "SUTRA_ADMIN_OIDC_AUDIENCE" => Some("sutra-admin".into()),
        "SUTRA_ADMIN_OIDC_JWKS" => Some("https://idp.example.com/jwks.json".into()),
        "SUTRA_ADMIN_OIDC_ROLE_CLAIM" => Some("scope".into()),
        "SUTRA_ADMIN_OIDC_REQUIRED_ROLE" => Some("admin".into()),
        _ => None,
    })
    .unwrap();
    assert_eq!(
        c.admin_auth.issuer.as_deref(),
        Some("https://idp.example.com/")
    );
    assert_eq!(c.admin_auth.audience.as_deref(), Some("sutra-admin"));
    assert_eq!(
        c.admin_auth.jwks.as_deref(),
        Some("https://idp.example.com/jwks.json")
    );
    assert_eq!(c.admin_auth.role_claim, "scope");
    assert_eq!(c.admin_auth.required_role, "admin");

    // The dev escape hatch is an explicit, lenient-boolean opt-in.
    let c = EngineConfig::from_sources(&file, &|name| {
        (name == "SUTRA_ADMIN_OIDC_DEV_DISABLED").then(|| "true".to_string())
    })
    .unwrap();
    assert!(c.admin_auth.dev_disabled);
    file.insert(
        "sutra.admin.oidc.dev-disabled".to_string(),
        "nope".to_string(),
    );
    let err = EngineConfig::from_sources(&file, &|_| None).unwrap_err();
    assert!(err.0.contains("dev-disabled"), "{}", err.0);
}

/// What [`warn_unbounded_audit_stores`] logs for the configuration `keys`, one line per store.
fn retention_warnings(keys: &[(&str, &str)]) -> Vec<String> {
    #[derive(Clone, Default)]
    struct Lines(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Lines {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/d".to_string());
    for (key, value) in keys {
        file.insert(key.to_string(), value.to_string());
    }
    let config = EngineConfig::from_sources(&file, &|_| None).unwrap();

    let lines = Lines::default();
    let sink = lines.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || warn_unbounded_audit_stores(&config.audit));
    let text = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
    text.lines().map(str::to_string).collect()
}

#[test]
fn a_store_without_retention_is_named_at_start() {
    let sql = ("sutra.audit.sql.url", "postgres://audit-host/audit");
    let dir = ("sutra.audit.jsonl.dir", "/data/audit");

    for (keys, store, key) in [
        (sql, "store=\"sql\"", "key=\"sutra.audit.retention\""),
        (
            dir,
            "store=\"jsonl\"",
            "key=\"sutra.audit.jsonl.retention\"",
        ),
        (
            ("sutra.audit.jsonl.path", "/data/audit.jsonl"),
            "store=\"jsonl\"",
            "key=\"sutra.audit.jsonl.dir\"",
        ),
    ] {
        let warnings = retention_warnings(&[keys]);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        for part in ["WARN", AUDIT_NO_RETENTION, store, key, "full"] {
            assert!(warnings[0].contains(part), "{part}: {}", warnings[0]);
        }
    }

    // Both stores without a period: one line each.
    assert_eq!(retention_warnings(&[sql, dir]).len(), 2);
    // With the periods set, and with no audit store, nothing is said.
    let bounded = retention_warnings(&[
        sql,
        dir,
        ("sutra.audit.retention", "P90D"),
        ("sutra.audit.jsonl.retention", "P90D"),
    ]);
    assert!(bounded.is_empty(), "{bounded:?}");
    assert!(retention_warnings(&[]).is_empty());
}

fn redaction_file(pairs: &[(&str, &str)]) -> Result<AuditRedactionConfig, ConfigError> {
    EngineConfig::from_sources(&audit_file(pairs), &|_| None).map(|c| c.audit.redaction)
}

fn from_now(ahead: time::Duration) -> String {
    (time::OffsetDateTime::now_utc() + ahead)
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap()
}

#[test]
fn redaction_off_refused_without_until() {
    let err = redaction_file(&[
        ("sutra.audit.redaction", "off"),
        ("sutra.audit.redaction.off-reason", "tracing a fault"),
    ])
    .unwrap_err();
    assert!(err.0.contains(AUDIT_REDACTION_UNTIL_REQUIRED), "{}", err.0);
    for until in ["tomorrow", "2030-01-01T00:00:00"] {
        let err = redaction_file(&[
            ("sutra.audit.redaction", "off"),
            ("sutra.audit.redaction.off-until", until),
            ("sutra.audit.redaction.off-reason", "tracing a fault"),
        ])
        .unwrap_err();
        assert!(err.0.contains(AUDIT_REDACTION_INVALID), "{}", err.0);
    }
    let err = redaction_file(&[("sutra.audit.redaction", "false")]).unwrap_err();
    assert!(err.0.contains(AUDIT_REDACTION_INVALID), "{}", err.0);
}

#[test]
fn redaction_off_refused_without_reason() {
    let until = from_now(time::Duration::hours(1));
    let off = [
        ("sutra.audit.redaction", "off"),
        ("sutra.audit.redaction.off-until", until.as_str()),
    ];
    let err = redaction_file(&off).unwrap_err();
    assert!(err.0.contains(AUDIT_REDACTION_REASON_REQUIRED), "{}", err.0);
    let long = "r".repeat(501);
    let err =
        redaction_file(&[off[0], off[1], ("sutra.audit.redaction.off-reason", &long)]).unwrap_err();
    assert!(err.0.contains(AUDIT_REDACTION_INVALID), "{}", err.0);
    let longest = "r".repeat(500);
    let redaction = redaction_file(&[
        off[0],
        off[1],
        ("sutra.audit.redaction.off-reason", &longest),
        (
            "sutra.audit.redaction.deployments",
            " dep-a, acme/orders/1.0.0 ,",
        ),
    ])
    .unwrap();
    let window = redaction.off.expect("a window");
    assert_eq!(window.reason, longest);
    assert_eq!(
        window.deployments.into_iter().collect::<Vec<_>>(),
        ["acme/orders/1.0.0", "dep-a"]
    );
}

#[test]
fn redaction_off_refused_beyond_seven_days() {
    let pairs = |until: &str| {
        redaction_file(&[
            ("sutra.audit.redaction", "off"),
            ("sutra.audit.redaction.off-until", until),
            ("sutra.audit.redaction.off-reason", "tracing a fault"),
        ])
    };
    let err = pairs(&from_now(
        time::Duration::days(7) + time::Duration::minutes(5),
    ))
    .unwrap_err();
    assert!(err.0.contains(AUDIT_REDACTION_UNTIL_TOO_FAR), "{}", err.0);
    let inside = from_now(time::Duration::days(7) - time::Duration::minutes(5));
    assert!(pairs(&inside).unwrap().off.is_some());
}

#[test]
fn an_expired_window_starts_redacted() {
    let passed = from_now(-time::Duration::minutes(1));
    let redaction = redaction_file(&[
        ("sutra.audit.redaction", "off"),
        ("sutra.audit.redaction.off-until", &passed),
        ("sutra.audit.redaction.off-reason", "tracing a fault"),
    ])
    .unwrap();
    assert_eq!(redaction.off, None);
    assert_eq!(redaction.passed_until.as_deref(), Some(passed.as_str()));

    // Without `off` the other keys do nothing, and are named.
    let redaction = redaction_file(&[("sutra.audit.redaction.off-until", &passed)]).unwrap();
    assert_eq!(redaction.off, None);
    assert_eq!(redaction.ignored_keys, ["sutra.audit.redaction.off-until"]);
    assert_eq!(redaction_file(&[]).unwrap(), Default::default());
}

#[test]
fn message_text_is_off_by_default() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    let audit = EngineConfig::from_sources(&file, &|_| None).unwrap().audit;
    assert!(!audit.message_text.keep);
    assert_eq!(audit.message_text.max_bytes, 262_144);
    assert_eq!(audit.otel_max_record_bytes, 2_097_152);

    let audit = EngineConfig::from_sources(&file, &|name| match name {
        "SUTRA_AUDIT_MESSAGE_TEXT" => Some("on".to_string()),
        "SUTRA_AUDIT_MESSAGE_TEXT_MAX_BYTES" => Some("4194304".to_string()),
        _ => None,
    })
    .unwrap()
    .audit;
    assert!(audit.message_text.keep);
    assert_eq!(audit.message_text.max_bytes, 4_194_304);

    // Outside the bounds, or another word, is a startup error naming the key.
    for (key, bad) in [
        ("sutra.audit.message-text", "true"),
        ("sutra.audit.message-text-max-bytes", "1023"),
        ("sutra.audit.message-text-max-bytes", "4194305"),
        ("sutra.audit.otel.max-record-bytes", "65535"),
        ("sutra.audit.otel.max-record-bytes", "2097153"),
        ("sutra.audit.otel.max-record-bytes", "2MB"),
    ] {
        let mut broken = file.clone();
        broken.insert(key.to_string(), bad.to_string());
        let err = EngineConfig::from_sources(&broken, &|_| None).unwrap_err();
        assert!(err.0.contains(key), "{key}={bad}: {}", err.0);
    }
}

#[test]
fn hand_over_keys_have_defaults_and_bounds() {
    let mut file = BTreeMap::new();
    file.insert("sutra.deployments.dir".to_string(), "/r".to_string());
    let audit = EngineConfig::from_sources(&file, &|_| None).unwrap().audit;
    assert!(audit.hand_over.enabled);
    assert_eq!(audit.hand_over.max_bytes, 1_073_741_824);
    assert_eq!(audit.spool.spool.idle_sync.as_millis(), 100);

    let audit = EngineConfig::from_sources(&file, &|name| match name {
        "SUTRA_AUDIT_HAND_OVER_ENABLED" => Some("false".to_string()),
        "SUTRA_AUDIT_HAND_OVER_MAX_BYTES" => Some("16777216".to_string()),
        "SUTRA_AUDIT_SPOOL_IDLE_SYNC_MS" => Some("1000".to_string()),
        _ => None,
    })
    .unwrap()
    .audit;
    assert!(!audit.hand_over.enabled);
    assert_eq!(audit.hand_over.max_bytes, 16_777_216);
    assert_eq!(audit.spool.spool.idle_sync.as_millis(), 1_000);

    let mut zero = file.clone();
    zero.insert(
        "sutra.audit.spool.idle-sync-ms".to_string(),
        "0".to_string(),
    );
    let audit = EngineConfig::from_sources(&zero, &|_| None).unwrap().audit;
    assert!(audit.spool.spool.idle_sync.is_zero());

    for (key, bad) in [
        ("sutra.audit.hand-over.enabled", "maybe"),
        ("sutra.audit.hand-over.max-bytes", "16777215"),
        ("sutra.audit.hand-over.max-bytes", "1GiB"),
        ("sutra.audit.spool.idle-sync-ms", "1001"),
        ("sutra.audit.spool.idle-sync-ms", "-1"),
    ] {
        let mut broken = file.clone();
        broken.insert(key.to_string(), bad.to_string());
        let err = EngineConfig::from_sources(&broken, &|_| None).unwrap_err();
        assert!(err.0.contains(key), "{key}={bad}: {}", err.0);
    }
}
