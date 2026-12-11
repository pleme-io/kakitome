use std::io::Read;
use std::time::Duration;

use futures::StreamExt;
use kakitome::config::read_secret;
use kakitome::extract::{Extracted, extract_key, keys_in_text};
use kakitome::key::received_in_text;
use kakitome::{MsgId, ReceivedKey, RecordKey};
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::Value;

use crate::VerifyError;
use crate::config::{ObjectFormat, Source};

fn http_client(timeout: Duration, ca_file: Option<&std::path::Path>) -> Result<reqwest::Client, VerifyError> {
    let mut b = reqwest::Client::builder().timeout(timeout);
    if let Some(ca) = ca_file {
        let pem = std::fs::read(ca).map_err(|source| kakitome::Error::Read {
            path: ca.to_path_buf(),
            source,
        })?;
        let cert = reqwest::Certificate::from_pem(&pem).map_err(|e| VerifyError::Source {
            sink: String::new(),
            message: e.to_string(),
        })?;
        b = b.add_root_certificate(cert);
    }
    b.build().map_err(|e| VerifyError::Source {
        sink: String::new(),
        message: e.to_string(),
    })
}

fn fail(sink: &str) -> impl Fn(String) -> VerifyError + '_ {
    move |message| VerifyError::Source {
        sink: sink.to_owned(),
        message,
    }
}

async fn body_of(sink: &str, r: reqwest::Response) -> Result<String, VerifyError> {
    let status = r.status();
    let text = r.text().await.map_err(|e| fail(sink)(e.to_string()))?;
    if status.is_success() {
        Ok(text)
    } else {
        let head: String = text.chars().take(200).collect();
        Err(fail(sink)(format!("HTTP {status}: {head}")))
    }
}

#[must_use]
pub fn splunk_final_rows(text: &str) -> Extracted {
    let mut out = Extracted::default();
    for line in text.lines() {
        let Ok(v) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if v.get("preview").and_then(Value::as_bool) != Some(false) {
            continue;
        }
        let Some(result) = v.get("result") else {
            continue;
        };
        match extract_key(result) {
            Some(k) => out.keys.push(k),
            None => out.rejected = out.rejected.saturating_add(1),
        }
    }
    out
}

fn gunzip(bytes: &[u8]) -> Result<String, String> {
    let mut s = String::new();
    flate2::read::MultiGzDecoder::new(bytes)
        .read_to_string(&mut s)
        .map_err(|e| e.to_string())?;
    Ok(s)
}

pub fn decode_object(name: &str, bytes: &[u8], format: ObjectFormat) -> Result<String, String> {
    let gz = match format {
        ObjectFormat::NdjsonGz => true,
        ObjectFormat::Ndjson => false,
        ObjectFormat::Auto => name.ends_with(".gz") || bytes.starts_with(&[0x1f, 0x8b]),
    };
    if gz {
        gunzip(bytes)
    } else {
        String::from_utf8(bytes.to_vec()).map_err(|e| e.to_string())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Fetched {
    pub extracted: Extracted,
    pub received: Vec<ReceivedKey>,
}

pub async fn fetch(sink: &str, source: &Source, timeout: Duration) -> Result<Fetched, VerifyError> {
    let text = match source {
        Source::ReceiverFile { path } => std::fs::read_to_string(path).map_err(|source| kakitome::Error::Read {
            path: path.clone(),
            source,
        })?,
        Source::ReceiverHttp { url } => {
            let c = http_client(timeout, None)?;
            let u = format!("{}/keys", url.trim_end_matches('/'));
            let r = c.get(u).send().await.map_err(|e| fail(sink)(e.to_string()))?;
            body_of(sink, r).await?
        }
        other => {
            return Ok(Fetched {
                extracted: keys(sink, other, timeout).await?,
                received: Vec::new(),
            });
        }
    };
    Ok(Fetched {
        extracted: keys_in_text(&text),
        received: received_in_text(&text),
    })
}

async fn keys(sink: &str, source: &Source, timeout: Duration) -> Result<Extracted, VerifyError> {
    let f = fail(sink);
    match source {
        Source::ReceiverFile { .. } | Source::ReceiverHttp { .. } => Ok(Extracted::default()),
        Source::Clickhouse {
            url,
            query,
            user,
            password_file,
        } => {
            let c = http_client(timeout, None)?;
            let mut req = c
                .post(url)
                .query(&[("readonly", "1")])
                .body(format!("{} FORMAT JSONEachRow", query.trim_end().trim_end_matches(';')));
            if let Some(u) = user {
                req = req.header("X-ClickHouse-User", u);
            }
            if let Some(p) = password_file {
                req = req.header("X-ClickHouse-Key", read_secret(p)?);
            }
            let r = req.send().await.map_err(|e| f(e.to_string()))?;
            Ok(keys_in_text(&body_of(sink, r).await?))
        }
        Source::Splunk {
            url,
            search,
            token_file,
            earliest,
            latest,
            export_path,
            auth_scheme,
            ca_file,
        } => {
            let c = http_client(timeout, ca_file.as_deref())?;
            let token = read_secret(token_file)?;
            let u = format!("{}{}", url.trim_end_matches('/'), export_path);
            let r = c
                .post(u)
                .header("Authorization", format!("{auth_scheme} {token}"))
                .form(&[
                    ("search", search.as_str()),
                    ("earliest_time", earliest.as_str()),
                    ("latest_time", latest.as_str()),
                    ("output_mode", "json"),
                ])
                .send()
                .await
                .map_err(|e| f(e.to_string()))?;
            Ok(splunk_final_rows(&body_of(sink, r).await?))
        }
        Source::ObjectStore {
            url,
            options,
            format,
        } => {
            let parsed = url::Url::parse(url).map_err(|e| f(e.to_string()))?;
            let (store, prefix) =
                object_store::parse_url_opts(&parsed, options.iter()).map_err(|e| f(e.to_string()))?;
            let mut listing = store.list(Some(&prefix));
            let mut out = Extracted::default();
            while let Some(meta) = listing.next().await {
                let meta = meta.map_err(|e| f(e.to_string()))?;
                let bytes = store
                    .get(&meta.location)
                    .await
                    .map_err(|e| f(e.to_string()))?
                    .bytes()
                    .await
                    .map_err(|e| f(e.to_string()))?;
                let name = meta.location.to_string();
                let text = decode_object(&name, &bytes, *format).map_err(|e| f(format!("{name}: {e}")))?;
                out.merge(keys_in_text(&text));
            }
            Ok(out)
        }
        Source::Jetstream {
            url,
            stream,
            first_seq,
            last_seq,
            creds_file,
            user_file,
            password_file,
        } => {
            let auth = kakitome::config::NatsAuth {
                creds_file: creds_file.as_deref(),
                user_file: user_file.as_deref(),
                password_file: password_file.as_deref(),
            };
            jetstream(sink, url, stream, *first_seq, *last_seq, auth, timeout).await
        }
    }
}

fn key_of_message(m: &async_nats::jetstream::Message) -> Option<RecordKey> {
    m.headers
        .as_ref()
        .and_then(|h| h.get("Nats-Msg-Id"))
        .and_then(|v| v.as_str().parse::<MsgId>().ok())
        .map(|id| id.0)
        .or_else(|| {
            serde_json::from_slice::<Value>(&m.payload)
                .ok()
                .and_then(|v| extract_key(&v))
        })
}

async fn jetstream(
    sink: &str,
    url: &str,
    stream: &str,
    first: Option<u64>,
    last: Option<u64>,
    auth: kakitome::config::NatsAuth<'_>,
    timeout: Duration,
) -> Result<Extracted, VerifyError> {
    use async_nats::jetstream::consumer::DeliverPolicy;
    use async_nats::jetstream::consumer::pull::OrderedConfig;
    let f = fail(sink);
    let mut opts = async_nats::ConnectOptions::new();
    if let Some((user, password)) = auth.user_and_password().map_err(|e| f(e.to_string()))? {
        opts = opts.user_and_password(user, password);
    }
    if let Some(c) = auth.creds_file {
        opts = opts.credentials_file(c).await.map_err(|e| f(e.to_string()))?;
    }
    let client = opts.connect(url).await.map_err(|e| f(e.to_string()))?;
    let js = async_nats::jetstream::new(client);
    let mut s = js.get_stream(stream).await.map_err(|e| f(e.to_string()))?;
    let state = s.info().await.map_err(|e| f(e.to_string()))?.state.clone();
    let lo = first.unwrap_or(state.first_sequence).max(state.first_sequence).max(1);
    let hi = last.unwrap_or(state.last_sequence).min(state.last_sequence);
    let mut out = Extracted::default();
    if state.messages == 0 || lo > hi {
        return Ok(out);
    }
    let consumer = s
        .create_consumer(OrderedConfig {
            deliver_policy: DeliverPolicy::ByStartSequence { start_sequence: lo },
            ..OrderedConfig::default()
        })
        .await
        .map_err(|e| f(e.to_string()))?;
    let mut messages = consumer.messages().await.map_err(|e| f(e.to_string()))?;
    loop {
        let next = tokio::time::timeout(timeout, messages.next())
            .await
            .map_err(|_| f(format!("no message within {timeout:?} before stream sequence {hi}")))?;
        let Some(m) = next else {
            return Err(f(format!("the consumer ended before stream sequence {hi}")));
        };
        let m = m.map_err(|e| f(e.to_string()))?;
        let seq = m.info().map_err(|e| f(e.to_string()))?.stream_sequence;
        if seq > hi {
            break;
        }
        match key_of_message(&m) {
            Some(k) => out.keys.push(k),
            None => out.rejected = out.rejected.saturating_add(1),
        }
        if seq == hi {
            break;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn splunk_preview_rows_are_ignored() {
        let text = [
            r#"{"preview":true,"offset":0,"result":{"_raw":"{\"msg_id\":\"1:0:0\"}"}}"#,
            r#"{"preview":true,"offset":1,"result":{"_raw":"{\"msg_id\":\"1:0:99\"}"}}"#,
            r#"{"preview":false,"offset":0,"result":{"_raw":"{\"msg_id\":\"1:0:0\"}"}}"#,
            r#"{"preview":false,"offset":1,"result":{"producer":"1","_raw":"{\"producer\":1,\"incarnation\":0,\"sequence\":1}"}}"#,
            r#"{"preview":false,"offset":2,"result":{"_raw":"no key here"}}"#,
            r#"{"preview":false,"lastrow":true,"offset":3}"#,
            r#"{"messages":[{"type":"INFO","text":"x"}]}"#,
            r#"{"offset":4,"result":{"_raw":"{\"msg_id\":\"1:0:7\"}"}}"#,
            "",
        ]
        .join("\n");
        let e = splunk_final_rows(&text);
        assert_eq!(e.keys, vec![RecordKey::new(1, 0, 0), RecordKey::new(1, 0, 1)]);
        assert_eq!(e.rejected, 1);
    }

    #[test]
    fn objects_decode_by_name_magic_or_declared_format() {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(b"{\"msg_id\":\"1:0:0\"}\n").unwrap();
        let gz = gz.finish().unwrap();
        assert!(decode_object("a.ndjson", &gz, ObjectFormat::Auto).unwrap().contains("1:0:0"));
        assert!(decode_object("a.gz", &gz, ObjectFormat::NdjsonGz).unwrap().contains("1:0:0"));
        assert!(decode_object("a.ndjson", &gz, ObjectFormat::Ndjson).is_err());
        assert!(decode_object("a.ndjson", b"{}", ObjectFormat::NdjsonGz).is_err());
        assert_eq!(decode_object("a", b"{}", ObjectFormat::Auto).unwrap(), "{}");
    }
}
