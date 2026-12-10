use core::num::NonZeroU32;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use kakitome::RecordKey;
use kakitome::bucket::Pacer;
use kakitome::event::{Event, now_rfc3339, now_unix_ns};
use kakitome::ledger::{LedgerEntry, LedgerWriter, Outcome, Seal};
use serde::Serialize;
use tokio::time::Instant;
use tsunagu::Shutdown;

use crate::LoadError;
use crate::config::{LoadConfig, Stop};
use crate::shape::{Mixer, RateCurve, Shape};
use crate::transport::{Delivery, Sent, Transport};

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

fn entry(e: &Event, sink: Option<&String>, d: &Delivery) -> Result<LedgerEntry, LoadError> {
    let acked_at = if d.acked { Some(now_rfc3339()?) } else { None };
    Ok(LedgerEntry {
        producer: e.producer,
        incarnation: e.incarnation,
        sequence: e.sequence,
        outcome: if d.acked {
            Outcome::Acked
        } else {
            Outcome::Unacked
        },
        published_at: e.sent_at.clone(),
        acked_at,
        stream_seq: d.stream_seq,
        error: d.error.clone(),
        event_time_ns: Some(e.event_time_ns),
        sink: sink.cloned(),
    })
}

fn record(ledger: &mut LedgerWriter, events: &[Event], sent: Vec<Sent>) -> Result<(), LoadError> {
    for s in sent {
        for (i, e) in events.iter().enumerate() {
            let d = s
                .deliveries
                .get(i)
                .cloned()
                .unwrap_or_else(|| Delivery::failed("the transport reported no delivery"));
            ledger.append(&entry(e, s.sink.as_ref(), &d)?)?;
        }
    }
    Ok(())
}

async fn dispatch<T: Transport>(transport: &T, events: Vec<Event>) -> (Vec<Event>, Vec<Sent>) {
    let sent = transport.send(&events).await;
    (events, sent)
}

pub async fn run<T: Transport>(
    cfg: &LoadConfig,
    incarnation: u64,
    transport: &T,
    ledger: &mut LedgerWriter,
    mut shutdown: Shutdown,
) -> Result<Summary, LoadError> {
    let base = cfg.backfill.map_or(cfg.rate_per_s, |b| b.wall_rate_per_s);
    let rate = NonZeroU32::new(base)
        .ok_or_else(|| kakitome::Error::ConfigInvalid("rate_per_s must be at least 1".into()))?;
    let mut pacer = Pacer::new(rate, cfg.burst);
    let mut curve = match cfg.backfill {
        None => cfg.shape.as_ref().and_then(Shape::rate_curve),
        Some(_) => None,
    };
    let mut drawn_through: Option<u64> = None;
    let mut mixer = cfg.shape.as_ref().map(Shape::mixer);
    let batching = transport.batching();
    let limit = usize::try_from(cfg.max_in_flight).unwrap_or(usize::MAX);
    let end_seq = cfg
        .records()
        .map_or(u64::MAX, |n| cfg.start_sequence.saturating_add(n));
    let deadline = match (cfg.backfill, cfg.stop) {
        (None, Stop::DurationS(s)) => Some(Duration::from_secs(s)),
        _ => None,
    };
    let event_time = |seq: u64| {
        cfg.backfill
            .map_or_else(now_unix_ns, |b| b.event_time_ns(seq - cfg.start_sequence))
    };
    let start = Instant::now();
    let mut inflight = FuturesUnordered::new();
    let mut pending: Vec<Event> = Vec::new();
    let mut flush_at: Option<Instant> = None;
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
                event_time_ns: Some(event_time(seq)),
                sink: None,
            })?;
            seq += 1;
            continue;
        }
        let now = start.elapsed();
        if let Some(c) = curve.as_mut() {
            let second = now.as_secs();
            let mut drawn = None;
            while drawn_through.is_none_or(|d| d < second) {
                drawn = Some(c.next_factor());
                drawn_through = Some(drawn_through.map_or(0, |d| d + 1));
            }
            if let Some(f) = drawn {
                pacer.set_rate(NonZeroU32::new(RateCurve::rate(base, f)).unwrap_or(rate));
            }
        }
        let due = start + now + pacer.wait(now);
        if deadline.is_some_and(|d| due.duration_since(start) >= d) {
            break StoppedBy::Duration;
        }
        let mut signalled = false;
        loop {
            let full = inflight.len() >= limit;
            let flush = flush_at.filter(|_| !full);
            tokio::select! {
                biased;
                () = shutdown.wait_ref() => { signalled = true; break; }
                Some(done) = inflight.next(), if !inflight.is_empty() => {
                    let (events, sent): (Vec<Event>, Vec<Sent>) = done;
                    record(ledger, &events, sent)?;
                }
                () = tokio::time::sleep_until(flush.unwrap_or(due)), if flush.is_some() => {
                    flush_at = None;
                    inflight.push(dispatch(transport, std::mem::take(&mut pending)));
                }
                () = tokio::time::sleep_until(due), if !full => break,
            }
        }
        if signalled {
            break StoppedBy::Signal;
        }
        let published_at = now_rfc3339()?;
        let event = match mixer.as_mut().and_then(Mixer::pick) {
            Some(p) => Event::shaped(key, published_at, p.fields.clone(), p.length),
            None => Event::new(key, published_at, cfg.payload_bytes),
        }
        .at(event_time(seq));
        if pending.is_empty() {
            flush_at = Some(Instant::now() + batching.linger);
        }
        pending.push(event);
        if pending.len() >= batching.records {
            flush_at = None;
            inflight.push(dispatch(transport, std::mem::take(&mut pending)));
        }
        seq += 1;
    };
    if !pending.is_empty() {
        inflight.push(dispatch(transport, std::mem::take(&mut pending)));
    }
    while let Some(done) = inflight.next().await {
        let (events, sent): (Vec<Event>, Vec<Sent>) = done;
        record(ledger, &events, sent)?;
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
