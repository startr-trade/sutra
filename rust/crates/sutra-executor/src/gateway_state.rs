//! What a pass of an instance hands to the next one beside its variables and its frontier: the
//! tokens that wait at converging gateways. Stored with the snapshot, so a resume restores them
//! instead of working them out again from the graph with the values of now.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value};

use crate::coverage::CoverageCycle;

/// The version of the text of [`GatewayState`].
const GATEWAY_STATE_VERSION: u64 = 1;

/// The tokens that wait at converging gateways at a quiescent point.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewayState {
    /// Parallel gateway, incoming flow, tokens.
    pub parallel: BTreeMap<String, BTreeMap<String, u32>>,
    /// Inclusive gateways that hold at least one token.
    pub inclusive: BTreeSet<String>,
    /// Complex gateway, tokens arrived.
    pub complex: BTreeMap<String, u32>,
    /// Complex gateways that have opened.
    pub complex_fired: BTreeSet<String>,
}

impl GatewayState {
    /// The stored text: keys sorted, empty members left out. The empty scope key is the process
    /// itself.
    pub fn to_json(&self) -> String {
        let mut scope = Map::new();
        if !self.complex.is_empty() {
            scope.insert("complex".to_string(), count_object(&self.complex));
        }
        if !self.complex_fired.is_empty() {
            scope.insert("fired".to_string(), name_list(&self.complex_fired));
        }
        if !self.inclusive.is_empty() {
            scope.insert("inclusive".to_string(), name_list(&self.inclusive));
        }
        if !self.parallel.is_empty() {
            let parallel: Map<String, Value> = self
                .parallel
                .iter()
                .map(|(gateway, flows)| (gateway.clone(), count_object(flows)))
                .collect();
            scope.insert("parallel".to_string(), Value::Object(parallel));
        }
        let mut scopes = Map::new();
        scopes.insert(String::new(), Value::Object(scope));
        let mut top = Map::new();
        top.insert("scopes".to_string(), Value::Object(scopes));
        top.insert("v".to_string(), Value::from(GATEWAY_STATE_VERSION));
        Value::Object(top).to_string()
    }

    /// Reads [`Self::to_json`]. `None`: another version, or malformed.
    pub fn from_json(text: &str) -> Option<GatewayState> {
        let top: Value = serde_json::from_str(text).ok()?;
        if top.get("v")?.as_u64()? != GATEWAY_STATE_VERSION {
            return None;
        }
        let scope = top.get("scopes")?.as_object()?.get("")?.as_object()?;
        let mut state = GatewayState::default();
        for (member, value) in scope {
            match member.as_str() {
                "parallel" => {
                    for (gateway, flows) in value.as_object()? {
                        state.parallel.insert(gateway.clone(), counts(flows)?);
                    }
                }
                "inclusive" => state.inclusive = names(value)?,
                "complex" => state.complex = counts(value)?,
                "fired" => state.complex_fired = names(value)?,
                _ => return None,
            }
        }
        Some(state)
    }
}

/// What a pass hands to the next one beside the values the snapshot had before.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CarriedState {
    /// `None`: not known, and the resume works the counts out from the completed nodes.
    pub gateways: Option<GatewayState>,
    /// The compliance cycle the instance counts for.
    pub cycle: CoverageCycle,
}

fn count_object(counts: &BTreeMap<String, u32>) -> Value {
    Value::Object(
        counts
            .iter()
            .map(|(name, count)| (name.clone(), Value::from(*count)))
            .collect(),
    )
}

fn name_list(names: &BTreeSet<String>) -> Value {
    Value::Array(names.iter().cloned().map(Value::String).collect())
}

fn counts(value: &Value) -> Option<BTreeMap<String, u32>> {
    value
        .as_object()?
        .iter()
        .map(|(name, count)| Some((name.clone(), u32::try_from(count.as_u64()?).ok()?)))
        .collect()
}

fn names(value: &Value) -> Option<BTreeSet<String>> {
    value
        .as_array()?
        .iter()
        .map(|name| name.as_str().map(str::to_string))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full_state() -> GatewayState {
        let mut state = GatewayState::default();
        for flow in ["f2", "f1"] {
            state
                .parallel
                .entry("J".to_string())
                .or_default()
                .insert(flow.to_string(), 1);
        }
        state.inclusive.insert("L".to_string());
        state.inclusive.insert("K".to_string());
        state.complex.insert("X".to_string(), 2);
        state.complex_fired.insert("Y".to_string());
        state
    }

    #[test]
    fn gateway_state_is_written_the_same_twice() {
        let text = full_state().to_json();
        assert_eq!(
            text,
            r#"{"scopes":{"":{"complex":{"X":2},"fired":["Y"],"inclusive":["K","L"],"parallel":{"J":{"f1":1,"f2":1}}}},"v":1}"#
        );
        let read = GatewayState::from_json(&text).expect("reads its own text");
        assert_eq!(read, full_state());
        assert_eq!(read.to_json(), text);
        let empty = GatewayState::default().to_json();
        assert_eq!(empty, r#"{"scopes":{"":{}},"v":1}"#);
        assert_eq!(
            GatewayState::from_json(&empty),
            Some(GatewayState::default())
        );
    }

    #[test]
    fn an_unknown_version_reads_as_none() {
        assert_eq!(GatewayState::from_json(r#"{"scopes":{"":{}},"v":2}"#), None);
        for malformed in [
            "",
            "{}",
            r#"{"v":1}"#,
            r#"{"scopes":{"":{"complex":{"X":-1}}},"v":1}"#,
            r#"{"scopes":{"":{"inclusive":[1]}},"v":1}"#,
        ] {
            assert_eq!(GatewayState::from_json(malformed), None, "{malformed}");
        }
    }
}
