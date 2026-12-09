use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use kakitome::extract::keys_in_text;
use kakitome::ledger::{Ledger, LedgerWriter, Outcome};
use kakitome_load::config::{HttpOutput, LoadConfig, Output, PlantedGap, Stop};
use kakitome_load::run::{StoppedBy, run};
use kakitome_load::transport::{Http, Lines};
use tsunagu::ShutdownController;

fn base(ledger: &std::path::Path) -> LoadConfig {
    LoadConfig {
        producer: 7,
        rate_per_s: 5_000,
        burst: 100,
        stop: Stop::Count(200),
        payload_bytes: 128,
        max_in_flight: 8,
        ledger: ledger.to_path_buf(),
        ..LoadConfig::default()
    }
}

#[tokio::test]
async fn lines_mode_acks_every_written_line_and_plants_the_gap() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.planted_gap = Some(PlantedGap { first: 50, last: 59 });
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    let s = run(&cfg, 3, &t, &mut w, ctl.token()).await.unwrap();
    w.seal().unwrap();
    assert_eq!(s.stopped_by, StoppedBy::Count);
    assert_eq!(s.next_sequence, 200);
    let written = t.into_inner();
    let text = String::from_utf8(written).unwrap();
    let keys = keys_in_text(&text);
    assert_eq!(keys.keys.len(), 190);
    assert_eq!(keys.rejected, 0);
    assert!(keys.keys.iter().all(|k| k.producer == 7 && k.incarnation == 3));
    assert!(keys.keys.iter().all(|k| !(50..=59).contains(&k.sequence)));
    assert!(text.lines().all(|l| l.len() == 128));
    let l = Ledger::read(&path).unwrap();
    assert!(l.seal_agrees());
    assert_eq!(l.with(Outcome::Acked).count(), 190);
    let planted: Vec<u64> = l.with(Outcome::Planted).map(|e| e.sequence).collect();
    assert_eq!(planted, (50..=59).collect::<Vec<_>>());
}

#[tokio::test]
async fn rate_is_honoured() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.rate_per_s = 100;
    cfg.burst = 0;
    cfg.stop = Stop::Count(21);
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    let started = std::time::Instant::now();
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(195), "too fast: {took:?}");
    assert!(took < Duration::from_millis(2_000), "too slow: {took:?}");
}

#[tokio::test]
async fn duration_and_signal_stop_and_drain() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.rate_per_s = 200;
    cfg.stop = Stop::DurationS(1);
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    let s = run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    assert_eq!(s.stopped_by, StoppedBy::Duration);
    assert!((150..=215).contains(&s.next_sequence), "{}", s.next_sequence);
    assert_eq!(s.ledger.acked, s.next_sequence);

    let path2 = dir.path().join("ledger2.jsonl");
    let mut cfg2 = base(&path2);
    cfg2.rate_per_s = 50;
    cfg2.stop = Stop::Count(1_000_000);
    let ctl = ShutdownController::manual();
    let tok = ctl.token();
    let t2 = Lines::new(Vec::<u8>::new());
    let mut w2 = LedgerWriter::open(&path2).unwrap();
    let stopper = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        ctl.shutdown();
    };
    let (s2, ()) = tokio::join!(run(&cfg2, 0, &t2, &mut w2, tok), stopper);
    let s2 = s2.unwrap();
    assert_eq!(s2.stopped_by, StoppedBy::Signal);
    assert!(s2.next_sequence < 100);
    assert_eq!(s2.ledger.acked, s2.next_sequence);
}

#[derive(Clone)]
struct Flaky {
    calls: Arc<AtomicU64>,
    seen: Arc<tokio::sync::Mutex<Vec<u64>>>,
}

async fn flaky(State(f): State<Flaky>, body: Bytes) -> StatusCode {
    let n = f.calls.fetch_add(1, Ordering::SeqCst);
    let text = String::from_utf8_lossy(&body).to_string();
    let key = keys_in_text(&text).keys[0];
    if key.sequence == 13 {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    if n % 7 == 3 {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    f.seen.lock().await.push(key.sequence);
    StatusCode::OK
}

#[tokio::test]
async fn http_mode_retries_and_records_what_never_acked() {
    let state = Flaky {
        calls: Arc::new(AtomicU64::new(0)),
        seen: Arc::new(tokio::sync::Mutex::new(Vec::new())),
    };
    let app = Router::new().route("/ingest", post(flaky)).with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.stop = Stop::Count(40);
    cfg.max_in_flight = 1;
    let http = HttpOutput {
        url: format!("http://{addr}/ingest"),
        body_template: kakitome::event::BodyTemplate::default(),
        headers: BTreeMap::from([("X-Test".to_string(), "1".to_string())]),
        secret_headers: BTreeMap::new(),
        timeout_ms: 2_000,
        max_attempts: 3,
    };
    cfg.output = Output::Http(http.clone());
    let t = Http::new(&http).unwrap();
    let ctl = ShutdownController::manual();
    let mut w = LedgerWriter::open(&path).unwrap();
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    w.seal().unwrap();
    let l = Ledger::read(&path).unwrap();
    let unacked: Vec<u64> = l.with(Outcome::Unacked).map(|e| e.sequence).collect();
    assert_eq!(unacked, vec![13]);
    assert!(l.with(Outcome::Unacked).all(|e| e.error.as_deref() == Some("503 Service Unavailable")));
    let mut acked: Vec<u64> = l.with(Outcome::Acked).map(|e| e.sequence).collect();
    acked.sort_unstable();
    let mut seen = state.seen.lock().await.clone();
    seen.sort_unstable();
    assert_eq!(acked, seen);
    assert_eq!(acked.len(), 39);
}

#[tokio::test]
async fn http_header_secret_is_read_from_file() {
    let dir = tempfile::tempdir().unwrap();
    let header_file = dir.path().join("auth");
    std::fs::write(&header_file, "Bearer t\n").unwrap();
    let ok = HttpOutput {
        url: "http://127.0.0.1:1/".into(),
        body_template: kakitome::event::BodyTemplate::default(),
        headers: BTreeMap::new(),
        secret_headers: BTreeMap::from([("Authorization".to_string(), header_file)]),
        timeout_ms: 100,
        max_attempts: 1,
    };
    assert!(Http::new(&ok).is_ok());
    let missing = HttpOutput {
        secret_headers: BTreeMap::from([("Authorization".to_string(), dir.path().join("nope"))]),
        ..ok.clone()
    };
    assert!(Http::new(&missing).is_err());
    let bad = HttpOutput {
        headers: BTreeMap::from([("bad header".to_string(), "v".to_string())]),
        ..ok
    };
    assert!(Http::new(&bad).is_err());
}
