//! Backend-neutral usage values and their shared serialization contract.

use serde::{Deserialize, Serialize};

use crate::events::{CorrId, ModelCallUsage};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageRecord {
    #[serde(with = "corr_serde")]
    pub corr_id: CorrId,
    pub usage: ModelCallUsage,
}

mod corr_serde {
    use super::CorrId;
    use serde::Deserialize;

    pub(super) fn serialize<S: serde::Serializer>(
        corr: &CorrId,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&corr.to_string())
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<CorrId, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serialization_preserves_usage_record_wire_contract() {
        let record = UsageRecord {
            corr_id: CorrId::new()
                .with_run("run")
                .with_stage("pipeline.agent")
                .with_stage_run_id("execution"),
            usage: serde_json::from_value(serde_json::json!({
                "request_id": "request", "provider": "test", "model": "test",
                "agent_id": "agent", "request_kind": "", "reported": true,
                "completed": true, "raw": {},
                "usage": {"prompt_tokens": 12, "turns": 1}
            }))
            .unwrap(),
        };
        let value = serde_json::to_value(&record).unwrap();
        assert_eq!(value["corr_id"], record.corr_id.to_string());
        assert_eq!(value.as_object().unwrap().len(), 2);
        let restored: UsageRecord = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(restored).unwrap(), value);
    }
}
