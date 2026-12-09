pub mod config;
pub mod sources;

use std::collections::BTreeMap;
use std::time::Duration;

use kakitome::extract::Extracted;
use kakitome::ledger::{Ledger, Outcome};
use kakitome::output::{AckedKey, EnsaioLedger, Observation, success_ppm};
use kakitome::{GapSpec, KeyRecord, RecordKey};
use serde::Serialize;
use vendaval::SinkLoss;
use vendaval::ledger::{AckLedger, Acks, Deliveries, SinkReport, positive_control};

use crate::config::VerifyConfig;

#[derive(Debug, thiserror::Error)]
pub enum VerifyError {
    #[error(transparent)]
    Core(#[from] kakitome::Error),
    #[error("ledger {0} is not sealed: the producer has not finished, so in-flight records would read as lost")]
    Unsealed(String),
    #[error("ledger {0} disagrees with its seal: it changed after the producer finished")]
    SealMismatch(String),
    #[error("ledger {0} ends in a torn line")]
    Torn(String),
    #[error("sink {sink}: {message}")]
    Source { sink: String, message: String },
    #[error("sink {sink}: the positive control failed: {message}")]
    Control { sink: String, message: String },
    #[error("sink {sink}: the planted gap is not reported missing ({reported} of {planted} keys); the sink holds keys that were never sent, or the verifier cannot see a gap")]
    PlantedNotReported {
        sink: String,
        planted: u64,
        reported: u64,
    },
}

#[derive(Debug, Clone, Default)]
pub struct Receipts {
    pub acked: Vec<(RecordKey, Option<u64>)>,
    pub planted: Vec<RecordKey>,
}

pub fn read_receipts(cfg: &VerifyConfig) -> Result<Receipts, VerifyError> {
    let mut r = Receipts::default();
    for path in &cfg.ledgers {
        let l = Ledger::read(path)?;
        let shown = path.display().to_string();
        if cfg.require_sealed {
            if l.sealed.is_none() {
                return Err(VerifyError::Unsealed(shown));
            }
            if !l.seal_agrees() {
                return Err(VerifyError::SealMismatch(shown));
            }
            if l.torn_tail {
                return Err(VerifyError::Torn(shown));
            }
        }
        r.acked
            .extend(l.with(Outcome::Acked).map(|e| (e.key(), e.stream_seq)));
        r.planted.extend(l.with(Outcome::Planted).map(|e| e.key()));
    }
    Ok(r)
}

fn ledger_of(keys: impl Iterator<Item = (RecordKey, Option<u64>)>) -> AckLedger {
    let mut a = Acks::new();
    keys.for_each(|(k, s)| a.push(k, s));
    a.seal()
}

#[derive(Debug, Clone, Serialize)]
pub struct SinkOutcome {
    #[serde(flatten)]
    pub report: SinkReport,
    pub rejected: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Report {
    pub acked: u64,
    pub planted: u64,
    pub positive_control: String,
    pub sinks: Vec<SinkOutcome>,
}

#[derive(Debug, Clone)]
pub struct Verdict {
    pub ensaio: EnsaioLedger,
    pub report: Report,
    pub observation: Observation,
    pub clean: bool,
}

fn planted_reported(r: &SinkReport, planted: &[RecordKey]) -> u64 {
    let count = planted
        .iter()
        .filter(|k| {
            r.missing_keys.iter().any(|run| {
                run.stream() == k.stream() && run.first <= k.sequence && k.sequence <= run.last
            })
        })
        .count();
    u64::try_from(count).unwrap_or(u64::MAX)
}

pub fn judge(
    receipts: &Receipts,
    sinks: Vec<(String, Extracted)>,
    control: GapSpec,
    max_duplicates: u64,
) -> Result<Verdict, VerifyError> {
    let real = ledger_of(receipts.acked.iter().copied());
    let all = ledger_of(
        receipts
            .acked
            .iter()
            .copied()
            .chain(receipts.planted.iter().map(|k| (*k, None))),
    );
    let planted_n = u64::try_from(receipts.planted.len()).unwrap_or(u64::MAX);
    let mut outcomes = Vec::with_capacity(sinks.len());
    let mut delivered = BTreeMap::new();
    for (name, extracted) in sinks {
        let deliveries: Deliveries = extracted.keys.iter().copied().collect();
        positive_control(&real, &name, &deliveries, control.stream, control.range).map_err(|e| {
            VerifyError::Control {
                sink: name.clone(),
                message: e.to_string(),
            }
        })?;
        if planted_n > 0 {
            let reported = planted_reported(&all.check(name.clone(), deliveries.clone()), &receipts.planted);
            if reported != planted_n {
                return Err(VerifyError::PlantedNotReported {
                    sink: name,
                    planted: planted_n,
                    reported,
                });
            }
        }
        let report = real.check(name.clone(), deliveries);
        delivered.insert(name, extracted.keys.iter().copied().map(KeyRecord::from).collect::<Vec<_>>());
        outcomes.push(SinkOutcome {
            report,
            rejected: extracted.rejected,
        });
    }
    let acked = real.records();
    let clean = outcomes
        .iter()
        .all(|o| o.report.missing == 0 && o.report.duplicates <= max_duplicates);
    let observation = Observation {
        success_ppm: outcomes
            .iter()
            .map(|o| success_ppm(real.distinct(), o.report.missing))
            .min()
            .unwrap_or(1_000_000),
        worst_recovery_s: 0,
        bands_held: true,
        data_lost: outcomes.iter().any(|o| o.report.missing > 0),
        anomalies: outcomes
            .iter()
            .filter(|o| o.report.unexpected > 0)
            .map(|o| format!("unexpected_keys(sink={},count={})", o.report.sink, o.report.unexpected))
            .collect(),
        sinks: outcomes.iter().map(|o| o.report.loss()).collect::<Vec<SinkLoss>>(),
        detail: Some(serde_json::json!({
            "acked": acked,
            "planted": planted_n,
            "positive_control": control.to_string(),
            "delivered": outcomes.iter().map(|o| (o.report.sink.clone(), o.report.delivered)).collect::<BTreeMap<_, _>>(),
            "rejected": outcomes.iter().map(|o| (o.report.sink.clone(), o.rejected)).collect::<BTreeMap<_, _>>(),
        })),
    };
    let ensaio = EnsaioLedger {
        acked: receipts
            .acked
            .iter()
            .map(|(k, s)| AckedKey {
                producer: k.producer,
                incarnation: k.incarnation,
                sequence: k.sequence,
                stream_seq: *s,
            })
            .chain(receipts.planted.iter().map(|k| AckedKey {
                producer: k.producer,
                incarnation: k.incarnation,
                sequence: k.sequence,
                stream_seq: None,
            }))
            .collect(),
        sinks: delivered,
    };
    Ok(Verdict {
        ensaio,
        report: Report {
            acked,
            planted: planted_n,
            positive_control: control.to_string(),
            sinks: outcomes,
        },
        observation,
        clean,
    })
}

pub async fn verify(cfg: &VerifyConfig) -> Result<Verdict, VerifyError> {
    let control = cfg
        .positive_control
        .ok_or_else(|| kakitome::Error::ConfigInvalid("positive_control is required".into()))?;
    let receipts = read_receipts(cfg)?;
    let timeout = Duration::from_millis(cfg.timeout_ms);
    let mut sinks = Vec::with_capacity(cfg.sinks.len());
    for s in &cfg.sinks {
        sinks.push((s.name.clone(), sources::fetch(&s.name, &s.source, timeout).await?));
    }
    judge(&receipts, sinks, control, cfg.max_duplicates)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipts(n: u64, planted: std::ops::RangeInclusive<u64>) -> Receipts {
        Receipts {
            acked: (0..n)
                .filter(|s| !planted.contains(s))
                .map(|s| (RecordKey::new(1, 0, s), Some(s + 1)))
                .collect(),
            planted: planted.map(|s| RecordKey::new(1, 0, s)).collect(),
        }
    }

    fn sink(keys: impl IntoIterator<Item = u64>) -> Extracted {
        Extracted {
            keys: keys.into_iter().map(|s| RecordKey::new(1, 0, s)).collect(),
            rejected: 0,
        }
    }

    fn gap(s: &str) -> GapSpec {
        s.parse().unwrap()
    }

    #[test]
    fn clean_delivery_is_clean() {
        let r = receipts(100, 50..=54);
        let delivered = (0..100).filter(|s| !(50..=54).contains(s));
        let v = judge(&r, vec![("rx".into(), sink(delivered))], gap("1/0/10-19"), 0).unwrap();
        assert!(v.clean);
        assert_eq!(v.report.acked, 95);
        assert_eq!(v.report.planted, 5);
        assert_eq!(v.ensaio.acked.len(), 100);
        assert!(!v.observation.data_lost);
        assert_eq!(v.observation.success_ppm, 1_000_000);
    }

    #[test]
    fn loss_reports_exact_missing_keys() {
        let r = receipts(100, 50..=54);
        let delivered = (0..100).filter(|s| !(50..=54).contains(s) && !(70..=72).contains(s) && *s != 90);
        let v = judge(&r, vec![("rx".into(), sink(delivered))], gap("1/0/10-19"), 0).unwrap();
        assert!(!v.clean);
        let rep = &v.report.sinks[0].report;
        assert_eq!(rep.missing, 4);
        let runs: Vec<(u64, u64)> = rep.missing_keys.iter().map(|k| (k.first, k.last)).collect();
        assert_eq!(runs, vec![(70, 72), (90, 90)]);
        assert!(v.observation.data_lost);
        assert_eq!(v.observation.sinks[0].missing, 4);
    }

    #[test]
    fn duplicates_bound_decides_clean() {
        let r = receipts(10, 1..=0);
        let delivered = (0..10).chain([3, 3]);
        let strict = judge(&r, vec![("rx".into(), sink(delivered.clone()))], gap("1/0/1-2"), 0).unwrap();
        assert!(!strict.clean);
        assert_eq!(strict.report.sinks[0].report.duplicates, 2);
        let loose = judge(&r, vec![("rx".into(), sink(delivered))], gap("1/0/1-2"), 2).unwrap();
        assert!(loose.clean);
    }

    #[test]
    fn positive_control_on_an_undelivered_gap_refuses() {
        let r = receipts(10, 1..=0);
        let e = judge(&r, vec![("rx".into(), sink(0..5))], gap("1/0/6-8"), 0).unwrap_err();
        assert!(matches!(e, VerifyError::Control { .. }), "{e}");
    }

    #[test]
    fn a_delivered_planted_key_refuses() {
        let r = receipts(20, 5..=6);
        let e = judge(&r, vec![("rx".into(), sink(0..20))], gap("1/0/10-12"), 0).unwrap_err();
        assert!(matches!(e, VerifyError::PlantedNotReported { reported: 0, planted: 2, .. }), "{e}");
    }

    #[test]
    fn unexpected_keys_are_anomalies() {
        let r = receipts(10, 1..=0);
        let mut s = sink(0..10);
        s.keys.push(RecordKey::new(9, 9, 9));
        let v = judge(&r, vec![("rx".into(), s)], gap("1/0/1-2"), 0).unwrap();
        assert_eq!(v.observation.anomalies, vec!["unexpected_keys(sink=rx,count=1)".to_string()]);
    }

    #[test]
    fn worst_sink_sets_success() {
        let r = receipts(100, 1..=0);
        let v = judge(
            &r,
            vec![("a".into(), sink(0..100)), ("b".into(), sink(0..90))],
            gap("1/0/1-2"),
            0,
        )
        .unwrap();
        assert_eq!(v.observation.success_ppm, 900_000);
        assert_eq!(v.ensaio.sinks.len(), 2);
    }
}
