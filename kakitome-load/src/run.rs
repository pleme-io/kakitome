use core::num::NonZeroU32;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use kakitome::RecordKey;
use kakitome::bucket::Pacer;
use kakitome::event::{Event, now_rfc3339};
use kakitome::ledger::{LedgerEntry, LedgerWriter, Outcome, Seal};
use serde::Serialize;
use tokio::time::Instant;
use tsunagu::Shutdown;

use crate::LoadError;
use crate::config::{LoadConfig, Stop};
use crate::transport::{Delivery, Transport};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StoppedBy {
    Count,
    Duration,
    Signal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Summary {
    pub producer: u64,
    pub incarnation: u64,
    pub first_sequence: u64,
    pub next_sequence: u64,
    pub stopped_by: StoppedBy,
    pub ledger: Seal,
}

fn entry(key: RecordKey, published_at: String, d: Delivery) -> Result<LedgerEntry, LoadError> {
    let acked_at = if d.acked { Some(now_rfc3339()?) } else { None };
    Ok(LedgerEntry {
        producer: key.producer,
        incarnation: key.incarnation,
        sequence: key.sequence,
        outcome: if d.acked {
            Outcome::Acked
        } else {
            Outcome::Unacked
        },
        published_at,
        acked_at,
        stream_seq: d.stream_seq,
        error: d.error,
    })
}

pub async fn run<T: Transport>(
    cfg: &LoadConfig,
    incarnation: u64,
    transport: &T,
    ledger: &mut LedgerWriter,
    mut shutdown: Shutdown,
) -> Result<Summary, LoadError> {
    let rate = NonZeroU32::new(cfg.rate_per_s)
        .ok_or_else(|| kakitome::Error::ConfigInvalid("rate_per_s must be at least 1".into()))?;
    let mut pacer = Pacer::new(rate, cfg.burst);
    let limit = usize::try_from(cfg.max_in_flight).unwrap_or(usize::MAX);
    let (end_seq, deadline) = match cfg.stop {
        Stop::Count(n) => (cfg.start_sequence.saturating_add(n), None),
        Stop::DurationS(s) => (u64::MAX, Some(Duration::from_secs(s))),
    };
    let start = Instant::now();
    let mut inflight = FuturesUnordered::new();
    let mut seq = cfg.start_sequence;
    let stopped_by = loop {
        if seq >= end_seq {
            break StoppedBy::Count;
        }
        let key = RecordKey::new(cfg.producer, incarnation, seq);
        if cfg.planted_gap.is_some_and(|g| g.contains(seq)) {
            let now = now_rfc3339()?;
            ledger.append(&LedgerEntry {
                producer: key.producer,
                incarnation: key.incarnation,
                sequence: key.sequence,
                outcome: Outcome::Planted,
                published_at: now,
                acked_at: None,
                stream_seq: None,
                error: None,
            })?;
            seq += 1;
            continue;
        }
        let now = start.elapsed();
        let due = start + now + pacer.wait(now);
        if deadline.is_some_and(|d| due.duration_since(start) >= d) {
            break StoppedBy::Duration;
        }
        let mut signalled = false;
        loop {
            let full = inflight.len() >= limit;
            tokio::select! {
                biased;
                () = shutdown.wait_ref() => { signalled = true; break; }
                Some(done) = inflight.next(), if !inflight.is_empty() => {
                    let (k, at, d) = done;
                    ledger.append(&entry(k, at, d)?)?;
                }
                () = tokio::time::sleep_until(due), if !full => break,
            }
        }
        if signalled {
            break StoppedBy::Signal;
        }
        let published_at = now_rfc3339()?;
        let event = Event::new(key, published_at.clone(), cfg.payload_bytes);
        inflight.push(async move { (key, published_at, transport.send(key, event).await) });
        seq += 1;
    };
    while let Some((k, at, d)) = inflight.next().await {
        ledger.append(&entry(k, at, d)?)?;
    }
    ledger.flush()?;
    Ok(Summary {
        producer: cfg.producer,
        incarnation,
        first_sequence: cfg.start_sequence,
        next_sequence: seq,
        stopped_by,
        ledger: ledger.counts(),
    })
}
