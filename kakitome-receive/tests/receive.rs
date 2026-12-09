use std::io::Write;
use std::time::Duration;

use kakitome::RecordKey;
use kakitome::extract::keys_in_text;
use kakitome_receive::config::{Listen, ReceiveConfig};
use tokio::io::AsyncWriteExt;
use tsunagu::ShutdownController;

#[tokio::test]
async fn http_and_tcp_records_land_in_the_store_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("rx/received.jsonl");
    let cfg = ReceiveConfig {
        http: Listen { listen: "127.0.0.1:0".into() },
        tcp: Some(Listen { listen: "127.0.0.1:0".into() }),
        output: out.clone(),
    };
    let ctl = ShutdownController::manual();
    let running = kakitome_receive::start(&cfg, ctl.token()).await.unwrap();
    let base = format!("http://{}", running.http);
    let c = reqwest::Client::new();

    let r = c
        .post(format!("{base}/ingest"))
        .body(r#"{"producer":1,"incarnation":0,"sequence":0}"#)
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(body["accepted"], 1);

    let r = c
        .post(format!("{base}/services/collector/event"))
        .body(r#"[{"event":{"msg_id":"1:0:1"}},{"event":{"msg_id":"1:0:2"}},{"nothing":true}]"#)
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(body["accepted"], 2);
    assert_eq!(body["rejected"], 1);

    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b"{\"msg_id\":\"1:0:3\"}\n{\"msg_id\":\"1:0:4\"}\n").unwrap();
    let r = c
        .post(format!("{base}/"))
        .header("Content-Encoding", "gzip")
        .body(gz.finish().unwrap())
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = r.json().await.unwrap();
    assert_eq!(body["accepted"], 2);

    let r = c
        .post(format!("{base}/"))
        .header("Content-Encoding", "gzip")
        .body("not gzip")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    let mut tcp = tokio::net::TcpStream::connect(running.tcp.unwrap()).await.unwrap();
    tcp.write_all(b"<14>1 2026-01-01T00:00:00Z h app - - - {\"producer\":1,\"incarnation\":0,\"sequence\":5}\njunk line\n{\"msg_id\":\"1:0:6\"}\n")
        .await
        .unwrap();
    tcp.shutdown().await.unwrap();

    let mut keys = Vec::new();
    for _ in 0..50 {
        let text = c.get(format!("{base}/keys")).send().await.unwrap().text().await.unwrap();
        keys = keys_in_text(&text).keys;
        if keys.len() == 7 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    keys.sort_unstable();
    assert_eq!(keys, (0..7).map(|s| RecordKey::new(1, 0, s)).collect::<Vec<_>>());

    let m = c.get(format!("{base}/metrics")).send().await.unwrap().text().await.unwrap();
    assert!(m.contains("kakitome_receive_records_total{transport=\"Http\"} 5"), "{m}");
    assert!(m.contains("kakitome_receive_records_total{transport=\"Tcp\"} 2"), "{m}");
    assert!(m.contains("kakitome_receive_rejected_total{transport=\"Http\"} 1"), "{m}");
    assert!(m.contains("kakitome_receive_rejected_total{transport=\"Tcp\"} 1"), "{m}");
    assert!(m.contains("kakitome_receive_http_requests_total 4"), "{m}");
    assert_eq!(c.get(format!("{base}/health")).send().await.unwrap().text().await.unwrap(), "ok");

    ctl.shutdown();
    tokio::time::timeout(Duration::from_secs(5), running.done)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::fs::read_to_string(&out).unwrap();
    assert_eq!(keys_in_text(&text).keys.len(), 7);
}
