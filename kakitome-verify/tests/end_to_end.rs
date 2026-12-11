use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

use axum::Router;
use axum::body::Bytes;
use axum::routing::post;
use kakitome::extract::keys_in_text;
use kakitome::ledger::LedgerWriter;
use kakitome::{GapSpec, RecordKey};
use kakitome_load::config::{HttpOutput, LoadConfig, Output, PlantedGap, Stop};
use kakitome_receive::config::{Listen, ReceiveConfig};
use kakitome_verify::VerifyError;
use kakitome_verify::config::{ObjectFormat, SinkConfig, Source, VerifyConfig, Window};
use tsunagu::ShutdownController;

struct Run {
    dir: tempfile::TempDir,
    ledger: PathBuf,
    received: PathBuf,
}

async fn load_through_receiver() -> Run {
    let dir = tempfile::tempdir().unwrap();
    let ledger = dir.path().join("ledger.jsonl");
    let received = dir.path().join("received.jsonl");
    let ctl = ShutdownController::manual();
    let rx = kakitome_receive::start(
        &ReceiveConfig {
            http: Listen { listen: "127.0.0.1:0".into() },
            tcp: None,
            output: received.clone(),
        },
        ctl.token(),
    )
    .await
    .unwrap();
    let cfg = LoadConfig {
        producer: 1,
        rate_per_s: 10_000,
        burst: 100,
        stop: Stop::Count(300),
        max_in_flight: 16,
        payload_bytes: 200,
        ledger: ledger.clone(),
        incarnation: kakitome_load::config::Incarnation::Next,
        planted_gap: Some(PlantedGap { first: 100, last: 109 }),
        output: Output::Http(HttpOutput {
            name: None,
            batch: None,
            url: format!("http://{}/ingest", rx.http),
            body_template: kakitome::event::BodyTemplate::default(),
            headers: BTreeMap::new(),
            secret_headers: BTreeMap::new(),
            timeout_ms: 5_000,
            max_attempts: 3,
        }),
        ..LoadConfig::default()
    };
    let load_ctl = ShutdownController::manual();
    kakitome_load::execute(&cfg, &load_ctl).await.unwrap();
    ctl.shutdown();
    rx.done.await.unwrap().unwrap();
    Run { dir, ledger, received }
}

fn verify_cfg(run: &Run, sinks: Vec<SinkConfig>) -> VerifyConfig {
    VerifyConfig {
        ledgers: vec![run.ledger.clone()],
        positive_control: Some("1/0/10-19".parse().unwrap()),
        sinks,
        ..VerifyConfig::default()
    }
}

fn file_sink(name: &str, path: &Path) -> SinkConfig {
    SinkConfig {
        name: name.into(),
        load_sink: None,
        upstream: None,
        source: Source::ReceiverFile { path: path.to_path_buf() },
    }
}

fn write_yaml(dir: &Path, cfg: &VerifyConfig) -> PathBuf {
    let p = dir.join("verify.yaml");
    std::fs::write(&p, serde_yaml_like(cfg)).unwrap();
    p
}

fn serde_yaml_like(cfg: &VerifyConfig) -> String {
    serde_json::to_string(cfg).unwrap()
}

fn bin(cfg: &Path, emit: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_kakitome-verify"))
        .arg("--config")
        .arg(cfg)
        .arg("--emit")
        .arg(emit)
        .output()
        .unwrap()
}

#[tokio::test]
async fn clean_run_proves_delivery_across_sink_kinds() {
    let run = load_through_receiver().await;
    let lake = run.dir.path().join("lake/day=1");
    std::fs::create_dir_all(&lake).unwrap();
    let text = std::fs::read_to_string(&run.received).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let (a, b) = lines.split_at(lines.len() / 2);
    std::fs::write(lake.join("part-0.ndjson"), a.join("\n")).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b.join("\n").as_bytes()).unwrap();
    std::fs::write(lake.join("part-1.ndjson.gz"), gz.finish().unwrap()).unwrap();

    let cfg = verify_cfg(
        &run,
        vec![
            file_sink("receiver", &run.received),
            SinkConfig {
                name: "lake".into(),
                load_sink: None,
                upstream: None,
                source: Source::ObjectStore {
                    url: format!("file://{}/lake/", run.dir.path().display()),
                    options: BTreeMap::new(),
                    format: ObjectFormat::Auto,
                },
            },
        ],
    );
    let v = kakitome_verify::verify(&cfg).await.unwrap();
    assert!(v.clean, "{:?}", v.report);
    assert_eq!(v.report.acked, 290);
    assert_eq!(v.report.planted, 10);
    for s in &v.report.sinks {
        assert_eq!(s.report.missing, 0, "{}", s.report.sink);
        assert_eq!(s.report.delivered, 290, "{}", s.report.sink);
    }
    assert_eq!(v.ensaio.acked.len(), 300);
    for keys in v.ensaio.sinks.values() {
        assert!(keys.iter().all(|k| !(100..=109).contains(&k.sequence)));
    }

    let cfg_path = write_yaml(run.dir.path(), &cfg);
    let out = bin(&cfg_path, "ensaio");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let acked = json["acked"].as_array().unwrap();
    assert_eq!(acked.len(), 300);
    for k in acked {
        assert!(k["producer"].is_u64() && k["incarnation"].is_u64() && k["sequence"].is_u64(), "{k}");
    }
    assert_eq!(json["sinks"]["receiver"].as_array().unwrap().len(), 290);

    let out = bin(&cfg_path, "observation");
    assert!(out.status.success());
    let line = String::from_utf8(out.stdout).unwrap();
    let obs: serde_json::Value = serde_json::from_str(line.trim().strip_prefix("VENDAVAL_OBSERVATION ").unwrap()).unwrap();
    assert_eq!(obs["data_lost"], false);
    assert_eq!(obs["success_ppm"], 1_000_000);

    let out = bin(&cfg_path, "report");
    assert!(out.status.success());
}

#[tokio::test]
async fn verify_catches_a_gap_and_names_the_exact_missing_keys() {
    let run = load_through_receiver().await;
    let text = std::fs::read_to_string(&run.received).unwrap();
    let kept: Vec<&str> = text
        .lines()
        .filter(|l| {
            let k = keys_in_text(l).keys[0];
            !(200..=204).contains(&k.sequence) && k.sequence != 250
        })
        .collect();
    let damaged = run.dir.path().join("damaged.jsonl");
    std::fs::write(&damaged, kept.join("\n")).unwrap();

    let cfg = verify_cfg(&run, vec![file_sink("intact", &run.received), file_sink("damaged", &damaged)]);
    let v = kakitome_verify::verify(&cfg).await.unwrap();
    assert!(!v.clean);
    let by: BTreeMap<_, _> = v.report.sinks.iter().map(|s| (s.report.sink.as_str(), &s.report)).collect();
    assert_eq!(by["intact"].missing, 0);
    let d = by["damaged"];
    assert_eq!(d.missing, 6);
    let runs: Vec<(u64, u64, u64, u64)> = d.missing_keys.iter().map(|k| (k.producer, k.incarnation, k.first, k.last)).collect();
    assert_eq!(runs, vec![(1, 0, 200, 204), (1, 0, 250, 250)]);
    assert_eq!(v.observation.sinks.iter().find(|s| s.sink == "damaged").unwrap().missing, 6);
    assert!(v.observation.data_lost);

    let cfg_path = write_yaml(run.dir.path(), &cfg);
    let out = bin(&cfg_path, "report");
    assert_eq!(out.status.code(), Some(1));
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let damaged_json = report["sinks"].as_array().unwrap().iter().find(|s| s["sink"] == "damaged").unwrap();
    assert_eq!(damaged_json["missing"], 6);
    assert_eq!(damaged_json["missing_keys"][0]["first"], 200);
    assert_eq!(damaged_json["missing_keys"][0]["last"], 204);

    let out = bin(&cfg_path, "ensaio");
    assert_eq!(out.status.code(), Some(0));
    let json: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(json["sinks"]["damaged"].as_array().unwrap().len(), 284);
}

#[tokio::test]
async fn verify_refuses_what_it_cannot_prove() {
    let run = load_through_receiver().await;

    let mut cfg = verify_cfg(&run, vec![file_sink("receiver", &run.received)]);
    cfg.positive_control = Some("1/0/100-105".parse().unwrap());
    let e = kakitome_verify::verify(&cfg).await.unwrap_err();
    assert!(matches!(e, VerifyError::Control { .. }), "{e}");
    let out = bin(&write_yaml(run.dir.path(), &cfg), "ensaio");
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());

    let leaky = run.dir.path().join("leaky.jsonl");
    let mut text = std::fs::read_to_string(&run.received).unwrap();
    text.push_str("{\"producer\":1,\"incarnation\":0,\"sequence\":104}\n");
    std::fs::write(&leaky, text).unwrap();
    let cfg = verify_cfg(&run, vec![file_sink("leaky", &leaky)]);
    let e = kakitome_verify::verify(&cfg).await.unwrap_err();
    assert!(matches!(e, VerifyError::PlantedNotReported { reported: 9, planted: 10, .. }), "{e}");

    let unsealed = run.dir.path().join("unsealed.jsonl");
    let mut w = LedgerWriter::open(&unsealed).unwrap();
    w.flush().unwrap();
    drop(w);
    let mut cfg = verify_cfg(&run, vec![file_sink("receiver", &run.received)]);
    cfg.ledgers = vec![unsealed];
    assert!(matches!(kakitome_verify::verify(&cfg).await.unwrap_err(), VerifyError::Unsealed(_)));

    let mut appended = std::fs::read_to_string(&run.ledger).unwrap();
    appended.push_str(&appended.lines().next().unwrap().to_string());
    appended.push('\n');
    std::fs::write(&run.ledger, appended).unwrap();
    let cfg = verify_cfg(&run, vec![file_sink("receiver", &run.received)]);
    assert!(matches!(kakitome_verify::verify(&cfg).await.unwrap_err(), VerifyError::SealMismatch(_)));
}

#[tokio::test]
async fn http_sinks_read_final_rows_only() {
    let run = load_through_receiver().await;
    let text = std::fs::read_to_string(&run.received).unwrap();
    let keys: Vec<RecordKey> = keys_in_text(&text).keys;

    let ch_rows: String = keys
        .iter()
        .map(|k| format!("{{\"producer\":{},\"incarnation\":{},\"sequence\":{}}}\n", k.producer, k.incarnation, k.sequence))
        .collect();
    let mut splunk = String::new();
    for k in keys.iter().take(40) {
        splunk.push_str(&format!(
            "{{\"preview\":true,\"result\":{{\"_raw\":\"{{\\\"msg_id\\\":\\\"{}:{}:{}\\\"}}\"}}}}\n",
            k.producer, k.incarnation, k.sequence
        ));
    }
    splunk.push_str("{\"preview\":true,\"result\":{\"_raw\":\"{\\\"msg_id\\\":\\\"9:9:9\\\"}\"}}\n");
    for k in &keys {
        splunk.push_str(&format!(
            "{{\"preview\":false,\"result\":{{\"_raw\":\"{{\\\"msg_id\\\":\\\"{}:{}:{}\\\"}}\"}}}}\n",
            k.producer, k.incarnation, k.sequence
        ));
    }
    let ch_seen = std::sync::Arc::new(tokio::sync::Mutex::new(String::new()));
    let seen = ch_seen.clone();
    let app = Router::new()
        .route(
            "/",
            post(move |body: Bytes| {
                let seen = seen.clone();
                let rows = ch_rows.clone();
                async move {
                    *seen.lock().await = String::from_utf8_lossy(&body).to_string();
                    rows
                }
            }),
        )
        .route(
            "/services/search/v2/jobs/export",
            post(move |headers: axum::http::HeaderMap| {
                let body = splunk.clone();
                async move {
                    if headers.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer tok") {
                        return (axum::http::StatusCode::UNAUTHORIZED, String::new());
                    }
                    (axum::http::StatusCode::OK, body)
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let token = run.dir.path().join("token");
    std::fs::write(&token, "tok\n").unwrap();

    let cfg = verify_cfg(
        &run,
        vec![
            SinkConfig {
                name: "ch".into(),
                load_sink: None,
                upstream: None,
                source: Source::Clickhouse {
                    url: format!("http://{addr}/"),
                    query: "SELECT producer, incarnation, sequence FROM events;".into(),
                    user: Some("reader".into()),
                    password_file: None,
                },
            },
            SinkConfig {
                name: "splunk".into(),
                load_sink: None,
                upstream: None,
                source: Source::Splunk {
                    url: format!("http://{addr}"),
                    search: "search index=load".into(),
                    token_file: token.clone(),
                    earliest: "-1h".into(),
                    latest: "now".into(),
                    export_path: "/services/search/v2/jobs/export".into(),
                    auth_scheme: "Bearer".into(),
                    ca_file: None,
                },
            },
        ],
    );
    let v = kakitome_verify::verify(&cfg).await.unwrap();
    assert!(v.clean, "{:?}", v.report);
    let by: BTreeMap<_, _> = v.report.sinks.iter().map(|s| (s.report.sink.as_str(), &s.report)).collect();
    assert_eq!(by["splunk"].delivered, 290);
    assert_eq!(by["splunk"].duplicates, 0);
    assert_eq!(by["splunk"].unexpected, 0);
    assert_eq!(by["ch"].delivered, 290);
    assert_eq!(
        ch_seen.lock().await.as_str(),
        "SELECT producer, incarnation, sequence FROM events FORMAT JSONEachRow"
    );

    std::fs::write(&token, "wrong\n").unwrap();
    let e = kakitome_verify::verify(&cfg).await.unwrap_err();
    assert!(matches!(&e, VerifyError::Source { sink, .. } if sink == "splunk"), "{e}");
}

#[test]
fn gap_spec_matches_ensaio_grammar() {
    let g: GapSpec = "1/0/42".parse().unwrap();
    assert_eq!(g.to_string(), "1/0/42-42");
    let g: GapSpec = "1/0/100-109".parse().unwrap();
    assert_eq!(g.keys().count(), 10);
}

#[tokio::test]
async fn a_window_judges_by_event_time_and_the_receiver_gives_lag_per_minute() {
    let run = load_through_receiver().await;
    let text = std::fs::read_to_string(&run.received).unwrap();
    let behind: Vec<&str> = text
        .lines()
        .filter(|l| {
            let s = keys_in_text(l).keys[0].sequence;
            s < 200 && s != 29
        })
        .collect();
    let cut = run.dir.path().join("behind.jsonl");
    std::fs::write(&cut, behind.join("\n")).unwrap();
    let mut cfg = verify_cfg(&run, vec![file_sink("receiver", &run.received), file_sink("behind", &cut)]);
    cfg.window = Some(Window::default());
    let v = kakitome_verify::verify(&cfg).await.unwrap();
    let full = &v.report.sinks[0];
    assert!(full.window.unwrap().until_newest_delivered);
    assert_eq!(full.report.missing, 0);
    assert_eq!(full.minutes.iter().map(|m| m.received).sum::<u64>(), 290);
    assert!(full.minutes.iter().all(|m| m.max_lag_s >= m.mean_lag_s && m.max_lag_s < 60.0), "{:?}", full.minutes);
    let behind = &v.report.sinks[1];
    assert!(behind.report.missing_keys.iter().any(|k| k.first <= 29 && 29 <= k.last));
    assert!(behind.report.missing < 5, "{:?}", behind.report.missing_keys);
    assert!(behind.window.unwrap().until_ns < full.window.unwrap().until_ns);

    cfg.window = None;
    let whole = kakitome_verify::verify(&cfg).await.unwrap();
    assert!(whole.report.sinks[1].report.missing > 1);
    assert!(whole.report.sinks[0].window.is_none());
}
