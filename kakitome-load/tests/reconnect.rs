use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kakitome::event::Event;
use kakitome::ledger::{Ledger, LedgerWriter, Outcome};
use kakitome_load::config::{LoadConfig, NatsClient, NatsOutput, Output, Stop};
use kakitome_load::run::run;
use kakitome_load::transport::{Batching, Nats, Sent, Transport};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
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
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let child = Command::new(bin)
        .args(["-js", "-a", "127.0.0.1", "-p", &port.to_string(), "-sd"])
        .arg(store)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("nats://127.0.0.1:{port}");
    for _ in 0..100 {
        if async_nats::connect(url.as_str()).await.is_ok() {
            return Server { child, url };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("nats-server did not come up at {url}");
}

#[derive(Clone, Default)]
struct VanishingBroker {
    conns: Arc<Mutex<Vec<(tokio::task::AbortHandle, tokio::task::AbortHandle)>>>,
    held: Arc<Mutex<Vec<tokio::net::tcp::OwnedWriteHalf>>>,
}

impl VanishingBroker {
    async fn listen(&self, target: String) -> String {
        let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("nats://{}", ln.local_addr().unwrap());
        let me = self.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = ln.accept().await {
                let Ok(up) = TcpStream::connect(&target).await else {
                    continue;
                };
                let (mut cr, cw) = client.into_split();
                let (mut ur, mut uw) = up.into_split();
                let cw = Arc::new(tokio::sync::Mutex::new(Some(cw)));
                let down = {
                    let cw = cw.clone();
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 64 * 1024];
                        loop {
                            let n = match tokio::io::AsyncReadExt::read(&mut ur, &mut buf).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => n,
                            };
                            let mut g = cw.lock().await;
                            let Some(w) = g.as_mut() else { return };
                            if w.write_all(&buf[..n]).await.is_err() {
                                return;
                            }
                        }
                    })
                };
                let upward = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut cr, &mut uw).await;
                    std::future::pending::<()>().await;
                });
                let held = me.held.clone();
                let cw_hold = cw.clone();
                me.conns
                    .lock()
                    .unwrap()
                    .push((down.abort_handle(), upward.abort_handle()));
                tokio::spawn(async move {
                    let _ = down.await;
                    if let Some(w) = cw_hold.lock().await.take() {
                        held.lock().unwrap().push(w);
                    }
                });
            }
        });
        url
    }

    fn vanish(&self) {
        for (down, up) in self.conns.lock().unwrap().drain(..) {
            down.abort();
            up.abort();
        }
    }
}

struct Timed<T> {
    inner: T,
    acks: Mutex<Vec<Instant>>,
}

impl<T: Transport> Transport for Timed<T> {
    fn batching(&self) -> Batching {
        self.inner.batching()
    }

    async fn send(&self, events: &[Event]) -> Vec<Sent> {
        let sent = self.inner.send(events).await;
        let now = Instant::now();
        let acked = sent
            .iter()
            .flat_map(|s| &s.deliveries)
            .filter(|d| d.acked)
            .count();
        self.acks
            .lock()
            .unwrap()
            .extend(std::iter::repeat_n(now, acked));
        sent
    }
}

#[test]
fn shard_routing_is_stable_and_spreads_producers() {
    let c = NatsClient {
        shards: Some(4),
        ..NatsClient::default()
    };
    assert_eq!(
        c.subject_for("audit.events.s{shard}.lab", 1000),
        c.subject_for("audit.events.s{shard}.lab", 1000)
    );
    let mut seen = std::collections::BTreeSet::new();
    for p in 1000..1064 {
        seen.insert(c.subject_for("audit.events.s{shard}.lab", p));
    }
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert_eq!(
        NatsClient::default().subject_for("audit.events.lab", 7),
        "audit.events.lab"
    );
}

#[test]
fn bad_client_settings_are_refused() {
    use kakitome::config::Validate;
    let base = LoadConfig {
        output: Output::Nats(NatsOutput {
            url: "nats://127.0.0.1:4222".into(),
            subject: "audit.events.s{shard}.lab".into(),
            ack_timeout_ms: 1_000,
            max_attempts: 3,
            creds_file: None,
            user_file: None,
            password_file: None,
            event_id_header: Some("Event-Id".into()),
            event_id_source_header: Some("Event-Id-Source".into()),
        }),
        ..LoadConfig::default()
    };
    assert!(
        base.validate().is_err(),
        "a {{shard}} subject without shards"
    );
    let ok = LoadConfig {
        nats_client: NatsClient {
            shards: Some(2),
            ..NatsClient::default()
        },
        ..base.clone()
    };
    assert!(ok.validate().is_ok());
    for c in [
        NatsClient {
            shards: Some(0),
            ..NatsClient::default()
        },
        NatsClient {
            shards: Some(2),
            max_pings_out: 3,
            ..NatsClient::default()
        },
        NatsClient {
            shards: Some(2),
            ping_interval_ms: 0,
            ..NatsClient::default()
        },
    ] {
        assert!(
            LoadConfig {
                nats_client: c,
                ..base.clone()
            }
            .validate()
            .is_err(),
            "{c:?}"
        );
    }
    assert!(NatsClient::default().detect_within() <= Duration::from_secs(15));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_broker_stalls_pubacks_for_seconds_not_minutes() {
    let Some(bin) = nats_server_binary() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let server = start(&bin, &dir.path().join("js")).await;
    let admin = async_nats::connect(server.url.as_str()).await.unwrap();
    async_nats::jetstream::new(admin)
        .create_stream(async_nats::jetstream::stream::Config {
            name: "LOAD".into(),
            subjects: vec!["load.>".into()],
            duplicate_window: Duration::from_secs(120),
            ..Default::default()
        })
        .await
        .unwrap();

    let broker = VanishingBroker::default();
    let url = broker
        .listen(server.url.trim_start_matches("nats://").to_owned())
        .await;
    let client = NatsClient::default();
    let out = NatsOutput {
        url,
        subject: "load.events".into(),
        ack_timeout_ms: 1_000,
        max_attempts: 25,
        creds_file: None,
        user_file: None,
        password_file: None,
        event_id_header: Some("Event-Id".into()),
        event_id_source_header: Some("Event-Id-Source".into()),
    };
    let t = Timed {
        inner: Nats::connect(&out, &client, 1).await.unwrap(),
        acks: Mutex::new(Vec::new()),
    };
    let path = dir.path().join("ledger.jsonl");
    let cfg = LoadConfig {
        producer: 1,
        rate_per_s: 200,
        burst: 10,
        stop: Stop::DurationS(20),
        max_in_flight: 16,
        payload_bytes: 128,
        ledger: path.clone(),
        output: Output::Nats(out),
        ..LoadConfig::default()
    };
    let ctl = ShutdownController::manual();
    let mut w = LedgerWriter::open(&path).unwrap();
    let vanisher = broker.clone();
    let vanished = Arc::new(Mutex::new(None));
    let at = vanished.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(3)).await;
        *at.lock().unwrap() = Some(Instant::now());
        vanisher.vanish();
    });
    run(&cfg, 0, &t, &mut w, ctl.token()).await.unwrap();
    w.seal().unwrap();

    let vanished = vanished.lock().unwrap().expect("the broker vanished");
    let acks = t.acks.lock().unwrap().clone();
    let bound = client.detect_within() + Duration::from_secs(3);
    let after = acks
        .iter()
        .filter(|a| **a > vanished + Duration::from_millis(500))
        .count();
    let longest = acks
        .windows(2)
        .map(|p| p[1].saturating_duration_since(p[0]))
        .max()
        .unwrap_or_default();
    eprintln!(
        "acks {} after the fault {after}, longest PubAck gap {longest:?}, bound {bound:?}",
        acks.len()
    );
    assert!(
        after > 0,
        "no PubAck after the broker vanished: a dead peer is not detected in seconds"
    );
    assert!(
        longest <= bound,
        "longest PubAck gap {longest:?} over the bound {bound:?}"
    );
    let l = Ledger::read(&path).unwrap();
    assert_eq!(
        l.with(Outcome::Unacked).count(),
        0,
        "records gave up during the stall"
    );
}
