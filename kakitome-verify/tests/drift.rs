use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::jetstream::stream::{Config, DiscardPolicy, RetentionPolicy};
use kakitome_verify::drift::{DeclaredStream, Discard, DriftConfig, Retention, Verdict, run};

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

const ROLES: &str = r#"
accounts {
  SPINE: {
    jetstream: enabled
    users: [
      { user: "producer", password: "p", permissions: { publish: { allow: ["audit.events.>", "$JS.API.INFO", "$JS.API.STREAM.INFO.AUDIT"] }, subscribe: { allow: ["_INBOX.>"] } } }
      { user: "sink", password: "s", permissions: { publish: { allow: ["$JS.API.INFO", "$JS.API.STREAM.INFO.AUDIT", "$JS.API.CONSUMER.INFO.AUDIT.clickhouse", "$JS.API.CONSUMER.MSG.NEXT.AUDIT.clickhouse", "$JS.ACK.AUDIT.clickhouse.>"] }, subscribe: { allow: ["_INBOX.>"] } } }
      { user: "observer", password: "o", permissions: { publish: { allow: ["$JS.API.INFO", "$JS.API.STREAM.INFO.AUDIT"] }, subscribe: { allow: ["_INBOX.>"] } } }
      { user: "admin", password: "a", permissions: { publish: { allow: [">"] }, subscribe: { allow: [">"] } } }
    ]
  }
}
"#;

async fn start(bin: &Path, dir: &Path) -> Server {
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let conf = dir.join("nats.conf");
    std::fs::write(
        &conf,
        format!("listen: 127.0.0.1:{port}\njetstream {{ store_dir: {:?} }}\n{ROLES}", dir.join("js")),
    )
    .unwrap();
    let child = Command::new(bin)
        .arg("-c")
        .arg(&conf)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let url = format!("nats://127.0.0.1:{port}");
    for _ in 0..100 {
        if as_user(&url, "admin", "a").await.is_ok() {
            return Server { child, url };
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("nats-server did not come up at {url}");
}

async fn as_user(url: &str, user: &str, password: &str) -> Result<async_nats::Client, async_nats::ConnectError> {
    async_nats::ConnectOptions::new()
        .user_and_password(user.into(), password.into())
        .request_timeout(Some(Duration::from_secs(2)))
        .connect(url)
        .await
}

const WEEK_NS: u64 = 604_800_000_000_000;

fn declared_config() -> Config {
    Config {
        name: "AUDIT".into(),
        subjects: vec!["audit.events.>".into()],
        retention: RetentionPolicy::Limits,
        discard: DiscardPolicy::Old,
        max_age: Duration::from_nanos(WEEK_NS),
        num_replicas: 1,
        deny_delete: true,
        deny_purge: true,
        ..Config::default()
    }
}

fn drift_cfg(url: &str, dir: &Path, pushgateway: Option<String>) -> DriftConfig {
    std::fs::write(dir.join("user"), "observer\n").unwrap();
    std::fs::write(dir.join("password"), "o\n").unwrap();
    DriftConfig {
        url: url.into(),
        user_file: Some(dir.join("user")),
        password_file: Some(dir.join("password")),
        creds_file: None,
        pushgateway,
        job: "spine-drift".into(),
        timeout_ms: 3_000,
        streams: vec![DeclaredStream {
            name: "AUDIT".into(),
            retention: Some(Retention::Limits),
            discard: Some(Discard::Old),
            max_age: Some(WEEK_NS),
            num_replicas: Some(1),
            deny_delete: Some(true),
            deny_purge: Some(true),
        }],
    }
}

async fn gateway() -> (String, Arc<Mutex<Vec<(String, String)>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let store = seen.clone();
    let app = axum::Router::new().route(
        "/metrics/job/{job}",
        axum::routing::put(move |axum::extract::Path(job): axum::extract::Path<String>, body: String| {
            let store = store.clone();
            async move {
                store.lock().unwrap().push((job, body));
                axum::http::StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), seen)
}

async fn max_age_of(url: &str) -> Duration {
    let js = async_nats::jetstream::new(as_user(url, "admin", "a").await.unwrap());
    js.get_stream("AUDIT").await.unwrap().info().await.unwrap().config.max_age
}

#[tokio::test]
async fn roles_refuse_stream_admin_and_drift_alerts_when_admin_changes_max_age() {
    let Some(bin) = nats_server_binary() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let server = start(&bin, dir.path()).await;
    let admin = async_nats::jetstream::new(as_user(&server.url, "admin", "a").await.unwrap());
    admin.create_stream(declared_config()).await.unwrap();

    let (gw, pushed) = gateway().await;
    let cfg = drift_cfg(&server.url, dir.path(), Some(gw));
    let first = run(&cfg).await;
    assert_eq!(first.outcome, Verdict::InSync, "{first:?}");
    assert_eq!(first.push, None);

    let producer = async_nats::jetstream::new(as_user(&server.url, "producer", "p").await.unwrap());
    producer.publish("audit.events.x", "one".into()).await.unwrap().await.unwrap();
    let shrink = Config { max_age: Duration::from_secs(180), ..declared_config() };
    assert!(producer.update_stream(&shrink).await.is_err(), "a producer shrank max_age");
    assert!(producer.delete_stream("AUDIT").await.is_err(), "a producer deleted the stream");
    let sink = async_nats::jetstream::new(as_user(&server.url, "sink", "s").await.unwrap());
    assert!(sink.update_stream(&shrink).await.is_err(), "a sink shrank max_age");
    assert!(sink.delete_stream("AUDIT").await.is_err(), "a sink deleted the stream");
    let mut audit = admin.get_stream("AUDIT").await.unwrap();
    assert_eq!(audit.info().await.unwrap().state.messages, 1);
    assert_eq!(max_age_of(&server.url).await, Duration::from_nanos(WEEK_NS));
    assert_eq!(run(&cfg).await.outcome, Verdict::InSync);

    admin.update_stream(&shrink).await.unwrap();
    let drifted = run(&cfg).await;
    assert_eq!(drifted.outcome, Verdict::Drifted, "{drifted:?}");
    let fields: Vec<_> = drifted.streams[0].fields.iter().filter(|f| f.drifted).map(|f| f.field).collect();
    assert_eq!(fields, vec!["max_age"]);
    let last = pushed.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last.0, "spine-drift");
    assert!(last.1.contains("kakitome_stream_config_drift{stream=\"AUDIT\",field=\"max_age\"} 1\n"), "{}", last.1);

    admin.update_stream(&declared_config()).await.unwrap();
    assert_eq!(run(&cfg).await.outcome, Verdict::InSync);
    let last = pushed.lock().unwrap().last().cloned().unwrap();
    assert!(last.1.contains("kakitome_stream_config_drift{stream=\"AUDIT\",field=\"max_age\"} 0\n"), "{}", last.1);

    admin.delete_stream("AUDIT").await.unwrap();
    let gone = run(&cfg).await;
    assert_eq!(gone.outcome, Verdict::Drifted);
    assert_eq!(gone.streams[0].fields[0].field, "exists");
}

#[tokio::test]
async fn an_unreachable_server_or_a_refused_read_is_blind_never_in_sync() {
    let Some(bin) = nats_server_binary() else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let server = start(&bin, dir.path()).await;
    let admin = async_nats::jetstream::new(as_user(&server.url, "admin", "a").await.unwrap());
    admin.create_stream(declared_config()).await.unwrap();

    let mut wrong = drift_cfg(&server.url, dir.path(), None);
    std::fs::write(dir.path().join("password"), "not-the-password\n").unwrap();
    let r = run(&wrong).await;
    assert_eq!(r.outcome, Verdict::Blind, "{r:?}");

    wrong = drift_cfg(&server.url, dir.path(), None);
    wrong.streams[0].name = "OTHER".into();
    let r = run(&wrong).await;
    assert_eq!(r.outcome, Verdict::Blind, "an observer that may not read OTHER must be blind, not in sync: {r:?}");

    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let r = run(&drift_cfg(&format!("nats://127.0.0.1:{port}"), dir.path(), None)).await;
    assert_eq!(r.outcome, Verdict::Blind);

    let r = run(&drift_cfg(&server.url, dir.path(), Some(format!("http://127.0.0.1:{port}")))).await;
    assert_eq!(r.outcome, Verdict::Blind, "an unpushed in-sync result is blind to the alert: {r:?}");
    assert!(r.push.is_some());
}
