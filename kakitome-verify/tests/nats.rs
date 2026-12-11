use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use kakitome::ledger::{Ledger, Outcome};
use kakitome_load::config::{Incarnation, LoadConfig, NatsOutput, Output, PlantedGap, Stop};
use kakitome_verify::config::{SinkConfig, Source, VerifyConfig};
use tsunagu::ShutdownController;

struct Server {
    child: Child,
    url: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn nats_server_binary() -> Option<PathBuf> {
    let found = std::env::var_os("PATH").and_then(|paths| {
        std::env::split_paths(&paths)
            .map(|d| d.join("nats-server"))
            .find(|p| p.is_file())
    });
    if found.is_none() && std::env::var("KAKITOME_REQUIRE_NATS").as_deref() == Ok("1") {
        panic!("KAKITOME_REQUIRE_NATS=1 and no nats-server on PATH");
    }
    found
}

async fn start(bin: &Path, store: &Path) -> Server {
    start_with(bin, store, &[], None).await
}

async fn start_with(bin: &Path, store: &Path, extra: &[&str], login: Option<(&str, &str)>) -> Server {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let child = Command::new(bin)
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(store)
        .args(extra)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("nats://127.0.0.1:{port}");
    for _ in 0..100 {
        let opts = match login {
            Some((u, p)) => async_nats::ConnectOptions::new().user_and_password(u.into(), p.into()),
            None => async_nats::ConnectOptions::new(),
        };
        if opts.connect(url.as_str()).await.is_ok() {
            return Server { child, url };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("nats-server did not come up at {url}");
}

fn load_cfg(url: &str, ledger: &Path, incarnation: Incarnation, planted: Option<PlantedGap>) -> LoadConfig {
    LoadConfig {
        producer: 4,
        incarnation,
        rate_per_s: 5_000,
        burst: 50,
        stop: Stop::Count(500),
        max_in_flight: 32,
        payload_bytes: 256,
        ledger: ledger.to_path_buf(),
        planted_gap: planted,
        output: Output::Nats(NatsOutput {
            url: url.into(),
            subject: "load.events".into(),
            ack_timeout_ms: 5_000,
            max_attempts: 3,
            creds_file: None,
            user_file: None,
            password_file: None,
            event_id_header: Some("Event-Id".into()),
            event_id_source_header: Some("Event-Id-Source".into()),
        }),
        ..LoadConfig::default()
    }
}

#[tokio::test]
async fn load_to_jetstream_then_verify_catches_a_deleted_message() {
    let Some(bin) = nats_server_binary() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let server = start(&bin, &dir.path().join("js")).await;
    let client = async_nats::connect(server.url.as_str()).await.unwrap();
    let js = async_nats::jetstream::new(client);
    let mut stream = js
        .create_stream(async_nats::jetstream::stream::Config {
            name: "LOAD".into(),
            subjects: vec!["load.>".into()],
            duplicate_window: Duration::from_secs(120),
            ..Default::default()
        })
        .await
        .unwrap();

    let ledger = dir.path().join("ledger.jsonl");
    let ctl = ShutdownController::manual();
    let first = kakitome_load::execute(
        &load_cfg(&server.url, &ledger, Incarnation::Next, Some(PlantedGap { first: 10, last: 14 })),
        &ctl,
    )
    .await
    .unwrap();
    assert_eq!(first.incarnation, 0);
    assert_eq!(first.ledger.acked, 495);
    assert_eq!(first.ledger.planted, 5);

    let second = kakitome_load::execute(&load_cfg(&server.url, &ledger, Incarnation::Next, None), &ctl)
        .await
        .unwrap();
    assert_eq!(second.incarnation, 1);
    assert_eq!(second.ledger.acked, 500);

    let refused = kakitome_load::execute(&load_cfg(&server.url, &ledger, Incarnation::Fixed(1), None), &ctl).await;
    assert!(refused.is_err());

    let l = Ledger::read(&ledger).unwrap();
    assert!(l.seal_agrees());
    let acked: Vec<_> = l.with(Outcome::Acked).collect();
    assert_eq!(acked.len(), 995);
    let mut seqs: Vec<u64> = acked.iter().map(|e| e.stream_seq.unwrap()).collect();
    seqs.sort_unstable();
    seqs.dedup();
    assert_eq!(seqs, (1..=995).collect::<Vec<_>>());
    assert_eq!(stream.info().await.unwrap().state.messages, 995);

    let cfg = VerifyConfig {
        ledgers: vec![ledger.clone()],
        positive_control: Some("4/1/100-199".parse().unwrap()),
        sinks: vec![SinkConfig {
            name: "stream".into(),
            load_sink: None,
            upstream: None,
            source: Source::Jetstream {
                url: server.url.clone(),
                stream: "LOAD".into(),
                first_seq: None,
                last_seq: None,
                creds_file: None,
                user_file: None,
                password_file: None,
            },
        }],
        timeout_ms: 5_000,
        ..VerifyConfig::default()
    };
    let v = kakitome_verify::verify(&cfg).await.unwrap();
    assert!(v.clean, "{:?}", v.report);
    assert_eq!(v.report.sinks[0].report.delivered, 995);
    assert_eq!(v.ensaio.acked.len(), 1000);
    assert!(v.ensaio.acked.iter().filter(|k| k.stream_seq.is_some()).count() == 995);
    let first_msg = stream.get_raw_message(1).await.unwrap();
    let id = first_msg.headers.get("Nats-Msg-Id").map(|v| v.as_str().to_owned());
    assert!(id.is_some());
    assert_eq!(first_msg.headers.get("Event-Id").map(|v| v.as_str().to_owned()), id, "the load sends the event id header");
    assert_eq!(first_msg.headers.get("Event-Id-Source").map(|v| v.as_str().to_owned()).as_deref(), Some("ledger"), "incarnation next declares a repeatable source");

    let victim = acked.iter().find(|e| e.incarnation == 1 && e.sequence == 321).unwrap();
    assert!(stream.delete_message(victim.stream_seq.unwrap()).await.unwrap());
    let v = kakitome_verify::verify(&cfg).await.unwrap();
    assert!(!v.clean);
    let r = &v.report.sinks[0].report;
    assert_eq!(r.missing, 1);
    let k = r.missing_keys[0];
    assert_eq!((k.producer, k.incarnation, k.first, k.last), (4, 1, 321, 321));
    assert_eq!(r.missing_stream.len(), 1);
    assert_eq!(r.missing_stream[0].first, victim.stream_seq.unwrap());
}

#[tokio::test]
async fn republish_with_the_same_msg_id_is_deduplicated() {
    let Some(bin) = nats_server_binary() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let server = start(&bin, &dir.path().join("js")).await;
    let client = async_nats::connect(server.url.as_str()).await.unwrap();
    let js = async_nats::jetstream::new(client);
    js.create_stream(async_nats::jetstream::stream::Config {
        name: "DEDUP".into(),
        subjects: vec!["load.>".into()],
        duplicate_window: Duration::from_secs(120),
        ..Default::default()
    })
    .await
    .unwrap();
    let ledger = dir.path().join("ledger.jsonl");
    let ctl = ShutdownController::manual();
    let mut cfg = load_cfg(&server.url, &ledger, Incarnation::Fixed(0), None);
    cfg.stop = Stop::Count(50);
    kakitome_load::execute(&cfg, &ctl).await.unwrap();
    let other = dir.path().join("other.jsonl");
    cfg.ledger = other;
    kakitome_load::execute(&cfg, &ctl).await.unwrap();
    let mut s = js.get_stream("DEDUP").await.unwrap();
    assert_eq!(s.info().await.unwrap().state.messages, 50);
}

#[tokio::test]
async fn load_and_verify_log_in_with_user_and_password_files() {
    let Some(bin) = nats_server_binary() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let token = format!("t{}", std::process::id());
    let server = start_with(&bin, &dir.path().join("js"), &["--user", "spine", "--pass", &token], Some(("spine", &token))).await;
    let client = async_nats::ConnectOptions::new()
        .user_and_password("spine".into(), token.clone())
        .connect(server.url.as_str())
        .await
        .unwrap();
    async_nats::jetstream::new(client)
        .create_stream(async_nats::jetstream::stream::Config {
            name: "LOAD".into(),
            subjects: vec!["load.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let user = dir.path().join("user");
    let pw_path = dir.path().join("pw");
    std::fs::write(&user, "spine\n").unwrap();
    std::fs::write(&pw_path, format!("{token}\n")).unwrap();
    let ctl = ShutdownController::manual();

    let anonymous = load_cfg(&server.url, &dir.path().join("anon.jsonl"), Incarnation::Next, None);
    assert!(kakitome_load::execute(&anonymous, &ctl).await.is_err());

    let ledger = dir.path().join("ledger.jsonl");
    let mut cfg = load_cfg(&server.url, &ledger, Incarnation::Next, None);
    let Output::Nats(n) = &mut cfg.output else { unreachable!() };
    n.user_file = Some(user.clone());
    n.password_file = Some(pw_path.clone());
    let run = kakitome_load::execute(&cfg, &ctl).await.unwrap();
    assert_eq!(run.ledger.acked, 500);

    let verify = |user_file: Option<PathBuf>, password_file: Option<PathBuf>| VerifyConfig {
        ledgers: vec![ledger.clone()],
        positive_control: Some("4/0/100-199".parse().unwrap()),
        sinks: vec![SinkConfig {
            name: "stream".into(),
            load_sink: None,
            upstream: None,
            source: Source::Jetstream {
                url: server.url.clone(),
                stream: "LOAD".into(),
                first_seq: None,
                last_seq: None,
                creds_file: None,
                user_file,
                password_file,
            },
        }],
        timeout_ms: 5_000,
        ..VerifyConfig::default()
    };
    let v = kakitome_verify::verify(&verify(Some(user), Some(pw_path))).await.unwrap();
    assert!(v.clean, "{:?}", v.report);
    assert_eq!(v.report.sinks[0].report.delivered, 500);
    assert!(kakitome_verify::verify(&verify(None, None)).await.map_or(true, |v| !v.clean));
}
