pub mod config;
pub mod drift;
pub mod sources;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use kakitome::extract::Extracted;
use kakitome::ledger::{Ledger, LedgerEntry, Outcome};
use kakitome::output::{AckedKey, EnsaioLedger, Observation, success_ppm};
use kakitome::{GapSpec, KeyRecord, ReceivedKey, RecordKey};
use serde::Serialize;
use vendaval::SinkLoss;
use vendaval::ledger::{AckLedger, Acks, Deliveries, SinkReport, positive_control};

use crate::config::{VerifyConfig, Window};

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
    #[error("sink {sink}: load_sink `{load_sink}` has no entry in the ledgers")]
    UnknownLoadSink { sink: String, load_sink: String },
    #[error("a window needs an event time on every ledger entry; {0} has none (a ledger written before event times)")]
    NoEventTime(String),
}

#[derive(Debug, Clone, Default)]
pub struct Receipts {
    pub acked: Vec<(RecordKey, Option<u64>)>,
    pub planted: Vec<RecordKey>,
}

pub fn read_entries(cfg: &VerifyConfig) -> Result<Vec<LedgerEntry>, VerifyError> {
    let mut out = Vec::new();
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
        out.extend(l.entries);
    }
    Ok(out)
}

#[must_use]
pub fn receipts_for(entries: &[LedgerEntry], load_sink: Option<&str>) -> Receipts {
    let mut r = Receipts::default();
    let mut acked = HashSet::new();
    let mut planted = HashSet::new();
    for e in entries {
        match e.outcome {
            Outcome::Acked if load_sink.is_none_or(|s| e.sink.as_deref() == Some(s)) => {
                if acked.insert(e.key()) {
                    r.acked.push((e.key(), e.stream_seq));
                }
            }
            Outcome::Planted if planted.insert(e.key()) => r.planted.push(e.key()),
            _ => {}
        }
    }
    r
}

pub fn read_receipts(cfg: &VerifyConfig) -> Result<Receipts, VerifyError> {
    Ok(receipts_for(&read_entries(cfg)?, None))
}

#[must_use]
pub fn event_times(entries: &[LedgerEntry]) -> HashMap<RecordKey, u64> {
    let mut out = HashMap::with_capacity(entries.len());
    for e in entries {
        if let Some(t) = e.event_time_ns {
            out.entry(e.key()).or_insert(t);
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct JudgedWindow {
    pub from_ns: u64,
    pub until_ns: u64,
    pub until_newest_delivered: bool,
}

pub fn windowed(
    receipts: Receipts,
    extracted: Extracted,
    times: &HashMap<RecordKey, u64>,
    window: Window,
) -> Result<(Receipts, Extracted, JudgedWindow), VerifyError> {
    let ns = |s: u64| s.saturating_mul(1_000_000_000);
    if let Some(k) = receipts
        .acked
        .iter()
        .map(|(k, _)| k)
        .chain(&receipts.planted)
        .find(|k| !times.contains_key(*k))
    {
        return Err(VerifyError::NoEventTime(kakitome::MsgId(*k).to_string()));
    }
    let acked: HashSet<RecordKey> = receipts.acked.iter().map(|(k, _)| *k).collect();
    let from_ns = window.from_unix_s.map_or(0, ns);
    let (until_ns, until_newest_delivered) = match window.until_unix_s {
        Some(u) => (ns(u), false),
        None => {
            let newest = extracted
                .keys
                .iter()
                .filter(|k| acked.contains(k))
                .filter_map(|k| times.get(k))
                .max()
                .map_or(from_ns, |t| t.saturating_add(1));
            (newest, true)
        }
    };
    let inside = |k: &RecordKey| times.get(k).is_none_or(|t| (from_ns..until_ns).contains(t));
    let judged = JudgedWindow {
        from_ns,
        until_ns,
        until_newest_delivered,
    };
    let receipts = Receipts {
        acked: receipts.acked.into_iter().filter(|(k, _)| inside(k)).collect(),
        planted: receipts.planted.into_iter().filter(|k| inside(k)).collect(),
    };
    let extracted = Extracted {
        keys: extracted.keys.into_iter().filter(|k| inside(k)).collect(),
        rejected: extracted.rejected,
    };
    Ok((receipts, extracted, judged))
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Minute {
    pub minute_unix_s: u64,
    pub received: u64,
    pub mean_lag_s: f64,
    pub max_lag_s: f64,
}

#[must_use]
pub fn minutes(received: &[ReceivedKey], times: &HashMap<RecordKey, u64>) -> Vec<Minute> {
    let mut seen = HashSet::new();
    let mut buckets: BTreeMap<u64, (u64, f64, f64)> = BTreeMap::new();
    for r in received {
        let k = r.key();
        let Some(et) = times.get(&k) else { continue };
        if !seen.insert(k) {
            continue;
        }
        let lag = (i128::from(r.received_at_ns) - i128::from(*et)) as f64 / 1e9;
        let b = buckets
            .entry(r.received_at_ns / 60_000_000_000 * 60)
            .or_insert((0, 0.0, f64::NEG_INFINITY));
        b.0 += 1;
        b.1 += lag;
        b.2 = b.2.max(lag);
    }
    buckets
        .into_iter()
        .map(|(minute_unix_s, (n, sum, max))| Minute {
            minute_unix_s,
            received: n,
            mean_lag_s: sum / n as f64,
            max_lag_s: max,
        })
        .collect()
}

fn ledger_of(keys: impl Iterator<Item = (RecordKey, Option<u64>)>) -> AckLedger {
    let mut a = Acks::new();
    keys.for_each(|(k, s)| a.push(k, s));
    a.seal()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Absorbed {
    pub upstream_duplicates: u64,
    pub stored_duplicates: u64,
    pub absorbed: u64,
}

#[must_use]
pub fn absorbed(upstream: &[RecordKey], sink: &[RecordKey]) -> Absorbed {
    let count = |keys: &[RecordKey]| {
        let mut m: HashMap<RecordKey, u64> = HashMap::with_capacity(keys.len());
        for k in keys {
            *m.entry(*k).or_insert(0) += 1;
        }
        m
    };
    let up = count(upstream);
    let down = count(sink);
    let mut out = Absorbed {
        upstream_duplicates: 0,
        stored_duplicates: down.values().map(|n| n - 1).sum(),
        absorbed: 0,
    };
    for (k, u) in &up {
        out.upstream_duplicates += u - 1;
        let kept = down.get(k).copied().unwrap_or(0).max(1);
        out.absorbed += u.saturating_sub(kept);
    }
    out
}

#[derive(Debug, Clone, Serialize)]
pub struct SinkOutcome {
    #[serde(flatten)]
    pub report: SinkReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub absorbed: Option<Absorbed>,
    pub rejected: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window: Option<JudgedWindow>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub minutes: Vec<Minute>,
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

#[derive(Debug, Clone)]
pub struct SinkInput {
    pub name: String,
    pub upstream: Option<String>,
    pub receipts: Receipts,
    pub extracted: Extracted,
    pub window: Option<JudgedWindow>,
    pub minutes: Vec<Minute>,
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
    judge_each(
        sinks
            .into_iter()
            .map(|(name, extracted)| SinkInput {
                name,
                upstream: None,
                receipts: receipts.clone(),
                extracted,
                window: None,
                minutes: Vec::new(),
            })
            .collect(),
        control,
        max_duplicates,
    )
}

fn union<T: Copy, K: Eq + core::hash::Hash>(
    items: impl Iterator<Item = T>,
    key: impl Fn(T) -> K,
) -> Vec<T> {
    let mut seen = HashSet::new();
    items.filter(|x| seen.insert(key(*x))).collect()
}

pub fn judge_each(sinks: Vec<SinkInput>, control: GapSpec, max_duplicates: u64) -> Result<Verdict, VerifyError> {
    let acked_all = union(sinks.iter().flat_map(|s| s.receipts.acked.iter().copied()), |(k, _)| k);
    let planted_all = union(sinks.iter().flat_map(|s| s.receipts.planted.iter().copied()), |k| k);
    let planted_total = u64::try_from(planted_all.len()).unwrap_or(u64::MAX);
    let acked = u64::try_from(acked_all.len()).unwrap_or(u64::MAX);
    let mut outcomes = Vec::with_capacity(sinks.len());
    let mut delivered = BTreeMap::new();
    let mut success = Vec::with_capacity(sinks.len());
    for s in sinks {
        let SinkInput {
            name,
            upstream,
            receipts,
            extracted,
            window,
            minutes,
        } = s;
        let real = ledger_of(receipts.acked.iter().copied());
        let deliveries: Deliveries = extracted.keys.iter().copied().collect();
        positive_control(&real, &name, &deliveries, control.stream, control.range).map_err(|e| {
            VerifyError::Control {
                sink: name.clone(),
                message: e.to_string(),
            }
        })?;
        let planted_n = u64::try_from(receipts.planted.len()).unwrap_or(u64::MAX);
        if planted_n > 0 {
            let all = ledger_of(
                receipts
                    .acked
                    .iter()
                    .copied()
                    .chain(receipts.planted.iter().map(|k| (*k, None))),
            );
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
        success.push(success_ppm(real.distinct(), report.missing));
        delivered.insert(name, extracted.keys.iter().copied().map(KeyRecord::from).collect::<Vec<_>>());
        outcomes.push(SinkOutcome {
            report,
            upstream,
            absorbed: None,
            rejected: extracted.rejected,
            window,
            minutes,
        });
    }
    for o in &mut outcomes {
        if let Some(u) = &o.upstream {
            let keys = |n: &str| -> Vec<RecordKey> {
                delivered.get(n).map(|v| v.iter().copied().map(RecordKey::from).collect()).unwrap_or_default()
            };
            o.absorbed = Some(absorbed(&keys(u), &keys(&o.report.sink)));
        }
    }
    let clean = outcomes
        .iter()
        .all(|o| o.report.missing == 0 && o.report.duplicates <= max_duplicates);
    let observation = Observation {
        success_ppm: success.into_iter().min().unwrap_or(1_000_000),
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
            "planted": planted_total,
            "positive_control": control.to_string(),
            "delivered": outcomes.iter().map(|o| (o.report.sink.clone(), o.report.delivered)).collect::<BTreeMap<_, _>>(),
            "rejected": outcomes.iter().map(|o| (o.report.sink.clone(), o.rejected)).collect::<BTreeMap<_, _>>(),
            "distinct": outcomes.iter().map(|o| (o.report.sink.clone(), o.report.distinct)).collect::<BTreeMap<_, _>>(),
            "duplicates_stored": outcomes.iter().map(|o| (o.report.sink.clone(), o.report.duplicates)).collect::<BTreeMap<_, _>>(),
            "duplicates_absorbed": outcomes.iter().filter_map(|o| o.absorbed.map(|a| (o.report.sink.clone(), a.absorbed))).collect::<BTreeMap<_, _>>(),
        })),
    };
    let ensaio = EnsaioLedger {
        acked: acked_all
            .iter()
            .map(|(k, s)| AckedKey {
                producer: k.producer,
                incarnation: k.incarnation,
                sequence: k.sequence,
                stream_seq: *s,
            })
            .chain(planted_all.iter().map(|k| AckedKey {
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
            planted: planted_total,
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
    let entries = read_entries(cfg)?;
    let times = event_times(&entries);
    let timeout = Duration::from_millis(cfg.timeout_ms);
    let mut sinks = Vec::with_capacity(cfg.sinks.len());
    for s in &cfg.sinks {
        if let Some(ls) = &s.load_sink {
            if !entries.iter().any(|e| e.sink.as_ref() == Some(ls)) {
                return Err(VerifyError::UnknownLoadSink {
                    sink: s.name.clone(),
                    load_sink: ls.clone(),
                });
            }
        }
        let fetched = sources::fetch(&s.name, &s.source, timeout).await?;
        let receipts = receipts_for(&entries, s.load_sink.as_deref());
        let minutes = minutes(&fetched.received, &times);
        let (receipts, extracted, window) = match cfg.window {
            Some(w) => {
                let (r, e, j) = windowed(receipts, fetched.extracted, &times, w)?;
                (r, e, Some(j))
            }
            None => (receipts, fetched.extracted, None),
        };
        sinks.push(SinkInput {
            name: s.name.clone(),
            upstream: s.upstream.clone(),
            receipts,
            extracted,
            window,
            minutes,
        });
    }
    judge_each(sinks, control, cfg.max_duplicates)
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

    fn times(n: u64) -> HashMap<RecordKey, u64> {
        (0..n).map(|s| (RecordKey::new(1, 0, s), 1_000_000_000_000 + s * 1_000_000_000)).collect()
    }

    fn judged(r: Receipts, s: Extracted, w: Window, t: &HashMap<RecordKey, u64>) -> Result<Verdict, VerifyError> {
        let (receipts, extracted, window) = windowed(r, s, t, w)?;
        judge_each(
            vec![SinkInput { name: "rx".into(), upstream: None, receipts, extracted, window: Some(window), minutes: Vec::new() }],
            gap("1/0/10-19"),
            0,
        )
    }

    #[test]
    fn a_window_without_an_upper_bound_judges_only_up_to_the_newest_delivered() {
        let r = receipts(100, 1..=0);
        let t = times(100);
        let open = Window { from_unix_s: None, until_unix_s: None };
        let v = judged(r.clone(), sink(0..60), open, &t).unwrap();
        assert!(v.clean, "{:?}", v.report.sinks[0].report.missing_keys);
        assert_eq!(v.report.acked, 60);
        let w = v.report.sinks[0].window.unwrap();
        assert!(w.until_newest_delivered);
        assert_eq!(w.until_ns, t[&RecordKey::new(1, 0, 59)] + 1);
        let holed = judged(r, sink((0..60).filter(|s| *s != 30)), open, &t).unwrap();
        assert_eq!(holed.report.sinks[0].report.missing, 1);
    }

    #[test]
    fn window_bounds_judge_only_events_inside_them() {
        let r = receipts(100, 1..=0);
        let t = times(100);
        let w = Window { from_unix_s: Some(1_005), until_unix_s: Some(1_050) };
        let delivered = (0..100).filter(|s| *s >= 3 && *s != 70);
        let v = judged(r, sink(delivered), w, &t).unwrap();
        assert!(v.clean);
        assert_eq!(v.report.acked, 45);
        assert_eq!(v.report.sinks[0].report.unexpected, 0);
        assert!(!v.report.sinks[0].window.unwrap().until_newest_delivered);
    }

    #[test]
    fn a_window_refuses_entries_without_event_time() {
        let r = receipts(10, 1..=0);
        let mut t = times(10);
        t.remove(&RecordKey::new(1, 0, 4));
        let e = windowed(r, sink(0..10), &t, Window::default()).unwrap_err();
        assert!(matches!(e, VerifyError::NoEventTime(_)), "{e}");
    }

    #[test]
    fn the_positive_control_still_binds_inside_a_window() {
        let r = receipts(100, 1..=0);
        let open = Window { from_unix_s: None, until_unix_s: None };
        let e = judged(r, sink(0..8), open, &times(100)).unwrap_err();
        assert!(matches!(e, VerifyError::Control { .. }), "{e}");
    }

    #[test]
    fn minutes_count_and_lag_by_receive_minute() {
        let t: HashMap<RecordKey, u64> = (0..4).map(|s| (RecordKey::new(1, 0, s), 120_000_000_000)).collect();
        let rx = |s: u64, at_s: u64| ReceivedKey::new(RecordKey::new(1, 0, s), at_s * 1_000_000_000);
        let m = minutes(&[rx(0, 121), rx(1, 125), rx(1, 170), rx(2, 190), rx(9, 191)], &t);
        assert_eq!(m.len(), 2);
        assert_eq!((m[0].minute_unix_s, m[0].received), (120, 2));
        assert!((m[0].mean_lag_s - 3.0).abs() < 1e-9 && (m[0].max_lag_s - 5.0).abs() < 1e-9, "{m:?}");
        assert_eq!((m[1].minute_unix_s, m[1].received), (180, 1));
        assert!((m[1].max_lag_s - 70.0).abs() < 1e-9);
    }

    #[test]
    fn absorbed_counts_upstream_copies_the_sink_kept_once() {
        let k = |s: u64| RecordKey::new(1, 0, s);
        let up = [k(0), k(1), k(1), k(2), k(2), k(2), k(3)];
        let a = absorbed(&up, &[k(0), k(1), k(2), k(3)]);
        assert_eq!(a, Absorbed { upstream_duplicates: 3, stored_duplicates: 0, absorbed: 3 });
        let a = absorbed(&up, &[k(0), k(1), k(1), k(2), k(3)]);
        assert_eq!(a, Absorbed { upstream_duplicates: 3, stored_duplicates: 1, absorbed: 2 });
        let a = absorbed(&up, &[k(0), k(3)]);
        assert_eq!(a, Absorbed { upstream_duplicates: 3, stored_duplicates: 0, absorbed: 3 });
        let a = absorbed(&[k(0)], &[k(0), k(0), k(0)]);
        assert_eq!(a, Absorbed { upstream_duplicates: 0, stored_duplicates: 2, absorbed: 0 });
    }

    #[test]
    fn a_sink_with_an_upstream_reports_what_it_absorbed() {
        let r = receipts(10, 1..=0);
        let stream = sink((0..10).chain([4, 4, 7]));
        let warehouse = sink((0..10).chain([7]));
        let v = judge_each(
            vec![
                SinkInput { name: "stream".into(), upstream: None, receipts: r.clone(), extracted: stream, window: None, minutes: Vec::new() },
                SinkInput { name: "warehouse".into(), upstream: Some("stream".into()), receipts: r, extracted: warehouse, window: None, minutes: Vec::new() },
            ],
            gap("1/0/1-2"),
            3,
        )
        .unwrap();
        assert!(v.report.sinks[0].absorbed.is_none());
        let w = &v.report.sinks[1];
        assert_eq!((w.report.distinct, w.report.duplicates), (10, 1));
        assert_eq!(w.absorbed, Some(Absorbed { upstream_duplicates: 3, stored_duplicates: 1, absorbed: 2 }));
        let detail = v.observation.detail.unwrap();
        assert_eq!(detail["duplicates_absorbed"]["warehouse"], 2);
        assert_eq!(detail["duplicates_stored"]["stream"], 3);
        assert_eq!(detail["distinct"]["warehouse"], 10);
        let json = serde_json::to_value(&v.report).unwrap();
        assert_eq!(json["sinks"][1]["absorbed"]["absorbed"], 2);
        assert_eq!(json["sinks"][1]["upstream"], "stream");
    }

    #[test]
    fn receipts_follow_the_load_sink() {
        let entry = |seq: u64, sink: &str, outcome: Outcome| LedgerEntry {
            producer: 1,
            incarnation: 0,
            sequence: seq,
            outcome,
            published_at: String::new(),
            acked_at: None,
            stream_seq: None,
            error: None,
            event_time_ns: Some(seq),
            sink: Some(sink.into()),
        };
        let entries = vec![
            entry(0, "a", Outcome::Acked),
            entry(0, "b", Outcome::Acked),
            entry(1, "a", Outcome::Acked),
            entry(1, "b", Outcome::Unacked),
        ];
        assert_eq!(receipts_for(&entries, Some("b")).acked.len(), 1);
        assert_eq!(receipts_for(&entries, Some("a")).acked.len(), 2);
        assert_eq!(receipts_for(&entries, None).acked.len(), 2);
    }
}
