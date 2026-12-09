use core::fmt;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use vendaval::SinkLoss;

use crate::KeyRecord;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AckedKey {
    pub producer: u64,
    pub incarnation: u64,
    pub sequence: u64,
    #[serde(rename = "streamSeq", default, skip_serializing_if = "Option::is_none")]
    pub stream_seq: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnsaioLedger {
    pub acked: Vec<AckedKey>,
    pub sinks: BTreeMap<String, Vec<KeyRecord>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub success_ppm: u32,
    pub worst_recovery_s: u32,
    pub bands_held: bool,
    pub data_lost: bool,
    pub anomalies: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sinks: Vec<SinkLoss>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<serde_json::Value>,
}

pub const OBSERVATION_PREFIX: &str = "VENDAVAL_OBSERVATION ";

pub struct ObservationLine<'a>(pub &'a Observation);

impl fmt::Display for ObservationLine<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let json = serde_json::to_string(self.0).map_err(|_| fmt::Error)?;
        write!(f, "{OBSERVATION_PREFIX}{json}")
    }
}

#[must_use]
pub fn success_ppm(acked: u64, missing: u64) -> u32 {
    if acked == 0 {
        return 1_000_000;
    }
    let delivered = u128::from(acked.saturating_sub(missing));
    let ppm = delivered * 1_000_000 / u128::from(acked);
    u32::try_from(ppm).unwrap_or(1_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ensaio_shape_matches_the_contract() {
        let mut l = EnsaioLedger::default();
        l.acked.push(AckedKey { producer: 1, incarnation: 0, sequence: 5, stream_seq: Some(9) });
        l.acked.push(AckedKey { producer: 1, incarnation: 0, sequence: 6, stream_seq: None });
        l.sinks.insert("rx".into(), vec![KeyRecord { producer: 1, incarnation: 0, sequence: 5 }]);
        let v: serde_json::Value = serde_json::to_value(&l).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "acked": [
                    {"producer": 1, "incarnation": 0, "sequence": 5, "streamSeq": 9},
                    {"producer": 1, "incarnation": 0, "sequence": 6}
                ],
                "sinks": {"rx": [{"producer": 1, "incarnation": 0, "sequence": 5}]}
            })
        );
    }

    #[test]
    fn observation_line_has_prefix_and_contract_fields() {
        let o = Observation {
            success_ppm: 999_000,
            worst_recovery_s: 0,
            bands_held: true,
            data_lost: true,
            anomalies: vec![],
            sinks: vec![SinkLoss { sink: "rx".into(), missing: 1, duplicates: 0 }],
            detail: None,
        };
        let line = ObservationLine(&o).to_string();
        let json = line.strip_prefix(OBSERVATION_PREFIX).unwrap();
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(v["sinks"][0]["missing"], 1);
        assert!(v.get("detail").is_none());
        assert!(!line.contains('\n'));
    }

    #[test]
    fn ppm_bounds() {
        assert_eq!(success_ppm(0, 0), 1_000_000);
        assert_eq!(success_ppm(1000, 0), 1_000_000);
        assert_eq!(success_ppm(1000, 1), 999_000);
        assert_eq!(success_ppm(3, 3), 0);
        assert_eq!(success_ppm(3, 9), 0);
        assert_eq!(success_ppm(u64::MAX, 1), 999_999);
    }
}
