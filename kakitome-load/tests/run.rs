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
use kakitome_load::config::{Backfill, Batch, BatchFormat, HttpOutput, Incarnation, LoadConfig, Output, PlantedGap, Stop};
use kakitome_load::run::{StoppedBy, run};
use kakitome_load::shape::{RateCurve, Shape};
use kakitome_load::transport::{Fanout, Http, Lines};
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
        incarnation: Incarnation::Next,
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
        name: None,
        batch: None,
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
        name: None,
        batch: None,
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

fn shape_of(v: serde_json::Value) -> Shape {
    serde_json::from_value(v).unwrap()
}

#[tokio::test]
async fn shape_mix_reaches_the_wire() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.shape = Some(shape_of(serde_json::json!({
        "seed": 5,
        "length_jitter": 20,
        "variants": [
            {"weight": 1, "length": 300, "fields": {"kind": "a"}},
            {"weight": 1, "length": 500, "fields": {"kind": "b"}}
        ]
    })));
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    let text = String::from_utf8(t.into_inner()).unwrap();
    let mut kinds = BTreeMap::<String, u64>::new();
    let mut lengths = std::collections::BTreeSet::new();
    for line in text.lines() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        let kind = v["kind"].as_str().unwrap().to_owned();
        let target = if kind == "a" { 300 } else { 500 };
        assert!(line.len() + 20 >= target && line.len() <= target + 20, "{kind} {}", line.len());
        lengths.insert(line.len());
        *kinds.entry(kind).or_default() += 1;
    }
    assert_eq!(kinds.values().sum::<u64>(), 200);
    assert!(kinds.values().all(|n| *n > 60), "{kinds:?}");
    assert!(lengths.len() > 10, "{lengths:?}");
}

#[tokio::test]
async fn shape_modulates_the_rate_once_per_second() {
    let shape_for = |seed: u64| {
        shape_of(serde_json::json!({
            "seed": seed,
            "variants": [{"weight": 1, "length": 64}],
            "rate_quantiles": [
                {"q": 0.0, "value": 25},
                {"q": 0.5, "value": 100},
                {"q": 1.0, "value": 400}
            ]
        }))
    };
    let expected = |seed: u64| {
        let mut c = shape_for(seed).rate_curve().unwrap();
        (0..2).map(|_| u64::from(RateCurve::rate(100, c.next_factor()))).sum::<u64>()
    };
    let seed = (1..1_000).find(|s| expected(*s) > 320).unwrap();
    let want = expected(seed);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.rate_per_s = 100;
    cfg.burst = 50;
    cfg.stop = Stop::DurationS(2);
    cfg.shape = Some(shape_for(seed));
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    let s = run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    let sent = s.next_sequence;
    assert!(sent * 4 >= want * 3 && sent * 4 <= want * 5, "sent {sent}, want about {want}");
    assert!(sent > 260, "the unmodulated rate would send about 200, sent {sent}");
}

#[derive(Clone, Default)]
struct Batches {
    bodies: Arc<tokio::sync::Mutex<Vec<String>>>,
}

async fn batch_sink(State(b): State<Batches>, body: Bytes) -> StatusCode {
    let text = String::from_utf8_lossy(&body).to_string();
    let n = {
        let mut bodies = b.bodies.lock().await;
        bodies.push(text.clone());
        bodies.len()
    };
    if keys_in_text(&text).keys.iter().any(|k| k.sequence == 25) {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    if n == 2 {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    StatusCode::OK
}

async fn serve(app: Router) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

fn http_to(url: String) -> HttpOutput {
    HttpOutput {
        name: None,
        url,
        body_template: kakitome::event::BodyTemplate::default(),
        headers: BTreeMap::new(),
        secret_headers: BTreeMap::new(),
        timeout_ms: 2_000,
        max_attempts: 3,
        batch: None,
    }
}

#[tokio::test]
async fn http_batch_acks_per_record_only_on_2xx_and_retries_the_same_records() {
    let state = Batches::default();
    let addr = serve(Router::new().route("/ingest", post(batch_sink)).with_state(state.clone())).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.stop = Stop::Count(40);
    cfg.max_in_flight = 1;
    let http = HttpOutput {
        batch: Some(Batch { records: 10, format: BatchFormat::Ndjson, linger_ms: 1_000 }),
        ..http_to(format!("http://{addr}/ingest"))
    };
    cfg.output = Output::Http(http.clone());
    let t = Http::new(&http).unwrap();
    let ctl = ShutdownController::manual();
    let mut w = LedgerWriter::open(&path).unwrap();
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    w.seal().unwrap();
    let l = Ledger::read(&path).unwrap();
    assert_eq!(l.entries.len(), 40);
    let unacked: Vec<u64> = l.with(Outcome::Unacked).map(|e| e.sequence).collect();
    assert_eq!(unacked, (20..30).collect::<Vec<_>>());
    assert_eq!(l.with(Outcome::Acked).count(), 30);
    let bodies = state.bodies.lock().await.clone();
    assert!(bodies.iter().all(|b| b.lines().count() == 10 && b.ends_with('\n')), "{bodies:?}");
    assert_eq!(bodies[1], bodies[2], "a retry resends the same records");
    assert_eq!(bodies.len(), 4 + 1 + 2);
}

#[test]
fn json_array_batch_body() {
    let http = HttpOutput {
        batch: Some(Batch { records: 3, format: BatchFormat::JsonArray, linger_ms: 10 }),
        ..http_to("http://127.0.0.1:1/".into())
    };
    let t = Http::new(&http).unwrap();
    let events: Vec<_> = (0..3)
        .map(|s| kakitome::event::Event::new(kakitome::RecordKey::new(1, 0, s), "t".into(), 0))
        .collect();
    let body = t.body(&events);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v.as_array().unwrap().len(), 3);
    assert_eq!(keys_in_text(&body).keys.len(), 3);
}

async fn seen(s: &Batches) -> Vec<u64> {
    let mut k: Vec<u64> = s
        .bodies
        .lock()
        .await
        .iter()
        .flat_map(|t| keys_in_text(t).keys)
        .map(|k| k.sequence)
        .collect();
    k.sort_unstable();
    k.dedup();
    k
}

async fn accept(State(b): State<Batches>, body: Bytes) -> StatusCode {
    b.bodies.lock().await.push(String::from_utf8_lossy(&body).to_string());
    StatusCode::OK
}

async fn picky(State(b): State<Batches>, body: Bytes) -> StatusCode {
    let text = String::from_utf8_lossy(&body).to_string();
    b.bodies.lock().await.push(text.clone());
    if keys_in_text(&text).keys.iter().any(|k| k.sequence == 5) {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        StatusCode::OK
    }
}

#[tokio::test]
async fn http_sinks_send_each_record_to_every_sink_with_a_ledger_line_per_sink() {
    let a = Batches::default();
    let b = Batches::default();
    let addr_a = serve(Router::new().route("/a", post(accept)).with_state(a.clone())).await;
    let addr_b = serve(Router::new().route("/b", post(picky)).with_state(b.clone())).await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.stop = Stop::Count(20);
    let sinks = vec![
        HttpOutput { name: Some("a".into()), max_attempts: 1, ..http_to(format!("http://{addr_a}/a")) },
        HttpOutput {
            name: Some("b".into()),
            batch: Some(Batch { records: 4, format: BatchFormat::Ndjson, linger_ms: 50 }),
            ..http_to(format!("http://{addr_b}/b"))
        },
    ];
    cfg.output = Output::HttpSinks(sinks.clone());
    let t = Fanout::new(&sinks).unwrap();
    let ctl = ShutdownController::manual();
    let mut w = LedgerWriter::open(&path).unwrap();
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    w.seal().unwrap();
    let l = Ledger::read(&path).unwrap();
    assert_eq!(l.entries.len(), 40);
    let per = |sink: &str, o: Outcome| -> Vec<u64> {
        let mut v: Vec<u64> = l
            .entries
            .iter()
            .filter(|e| e.sink.as_deref() == Some(sink) && e.outcome == o)
            .map(|e| e.sequence)
            .collect();
        v.sort_unstable();
        v
    };
    assert_eq!(per("a", Outcome::Acked).len(), 20);
    assert_eq!(per("b", Outcome::Unacked), vec![4, 5, 6, 7]);
    assert_eq!(per("b", Outcome::Acked).len(), 16);
    assert_eq!(seen(&a).await, (0..20).collect::<Vec<_>>());
    assert_eq!(seen(&b).await, (0..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn backfill_stamps_event_time_from_its_clock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.backfill = Some(Backfill {
        from_unix_s: 1_700_000_000,
        until_unix_s: 1_700_000_002,
        density_per_s: 50,
        wall_rate_per_s: 5_000,
    });
    cfg.planted_gap = Some(PlantedGap { first: 10, last: 12 });
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    let started = std::time::Instant::now();
    let s = run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    w.seal().unwrap();
    assert!(started.elapsed() < Duration::from_millis(1_500));
    assert_eq!(s.stopped_by, StoppedBy::Count);
    assert_eq!(s.next_sequence, 100);
    let l = Ledger::read(&path).unwrap();
    assert_eq!(l.entries.len(), 100);
    for e in &l.entries {
        assert_eq!(e.event_time_ns, Some(1_700_000_000_000_000_000 + e.sequence * 20_000_000), "{e:?}");
    }
    assert_eq!(l.with(Outcome::Planted).count(), 3);
}

#[tokio::test]
async fn ledger_lines_carry_event_time_in_live_mode() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger.jsonl");
    let mut cfg = base(&path);
    cfg.stop = Stop::Count(20);
    cfg.planted_gap = Some(PlantedGap { first: 3, last: 4 });
    let ctl = ShutdownController::manual();
    let t = Lines::new(Vec::<u8>::new());
    let mut w = LedgerWriter::open(&path).unwrap();
    let before = kakitome::event::now_unix_ns();
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    let after = kakitome::event::now_unix_ns();
    w.seal().unwrap();
    let l = Ledger::read(&path).unwrap();
    assert_eq!(l.entries.len(), 20);
    for e in &l.entries {
        let at = e.event_time_ns.unwrap_or(0);
        assert!((before..=after).contains(&at), "{e:?}");
    }
}
