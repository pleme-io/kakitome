use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use kakitome::config::read_secret;
use kakitome::event::{BodyTemplate, Event};
use kakitome::{MsgId, RecordKey};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;

use crate::LoadError;
use crate::config::{HttpOutput, NatsOutput};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub acked: bool,
    pub stream_seq: Option<u64>,
    pub error: Option<String>,
}

impl Delivery {
    #[must_use]
    pub const fn acked(stream_seq: Option<u64>) -> Self {
        Self {
            acked: true,
            stream_seq,
            error: None,
        }
    }

    #[must_use]
    pub fn failed(error: impl ToString) -> Self {
        Self {
            acked: false,
            stream_seq: None,
            error: Some(error.to_string()),
        }
    }
}

pub trait Transport {
    fn send(&self, key: RecordKey, event: Event) -> impl Future<Output = Delivery>;
}

pub struct Nats {
    js: async_nats::jetstream::Context,
    subject: String,
    max_attempts: u32,
}

impl Nats {
    pub async fn connect(cfg: &NatsOutput) -> Result<Self, LoadError> {
        let mut opts = async_nats::ConnectOptions::new();
        if let Some(creds) = &cfg.creds_file {
            opts = opts
                .credentials_file(creds)
                .await
                .map_err(|e| LoadError::Connect(e.to_string()))?;
        }
        let client = opts
            .connect(cfg.url.as_str())
            .await
            .map_err(|e| LoadError::Connect(e.to_string()))?;
        let mut js = async_nats::jetstream::new(client);
        js.set_timeout(Duration::from_millis(cfg.ack_timeout_ms));
        Ok(Self {
            js,
            subject: cfg.subject.clone(),
            max_attempts: cfg.max_attempts,
        })
    }
}

impl Transport for Nats {
    async fn send(&self, key: RecordKey, event: Event) -> Delivery {
        let body = match event.to_json() {
            Ok(b) => Bytes::from(b),
            Err(e) => return Delivery::failed(e),
        };
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Msg-Id", MsgId(key).to_string().as_str());
        let mut last = String::new();
        for _ in 0..self.max_attempts {
            let ack = match self
                .js
                .publish_with_headers(self.subject.clone(), headers.clone(), body.clone())
                .await
            {
                Ok(fut) => fut.await,
                Err(e) => {
                    last = e.to_string();
                    continue;
                }
            };
            match ack {
                Ok(a) => return Delivery::acked(Some(a.sequence)),
                Err(e) => last = e.to_string(),
            }
        }
        Delivery::failed(last)
    }
}

pub struct Http {
    client: reqwest::Client,
    url: String,
    template: BodyTemplate,
    max_attempts: u32,
}

impl Http {
    pub fn new(cfg: &HttpOutput) -> Result<Self, LoadError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            reqwest::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let mut put = |name: &str, value: &str| -> Result<(), LoadError> {
            let n = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| LoadError::Header(name.to_owned()))?;
            let mut v =
                HeaderValue::from_str(value).map_err(|_| LoadError::Header(name.to_owned()))?;
            v.set_sensitive(true);
            headers.insert(n, v);
            Ok(())
        };
        for (k, v) in &cfg.headers {
            put(k, v)?;
        }
        for (k, path) in &cfg.secret_headers {
            put(k, &read_secret(path)?)?;
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(Duration::from_millis(cfg.timeout_ms))
            .build()
            .map_err(|e| LoadError::Connect(e.to_string()))?;
        Ok(Self {
            client,
            url: cfg.url.clone(),
            template: cfg.body_template.clone(),
            max_attempts: cfg.max_attempts,
        })
    }
}

impl Transport for Http {
    async fn send(&self, _key: RecordKey, event: Event) -> Delivery {
        let body = self.template.render(&event);
        let mut last = String::new();
        for _ in 0..self.max_attempts {
            match self.client.post(&self.url).body(body.clone()).send().await {
                Ok(r) if r.status().is_success() => return Delivery::acked(None),
                Ok(r) => last = r.status().to_string(),
                Err(e) => last = e.to_string(),
            }
        }
        Delivery::failed(last)
    }
}

pub struct Lines<W> {
    out: Mutex<W>,
}

impl<W> Lines<W> {
    pub fn new(out: W) -> Self {
        Self {
            out: Mutex::new(out),
        }
    }

    pub fn into_inner(self) -> W {
        self.out.into_inner()
    }
}

impl<W: AsyncWrite + Unpin> Transport for Lines<W> {
    async fn send(&self, _key: RecordKey, event: Event) -> Delivery {
        let mut line = match event.to_json() {
            Ok(b) => b,
            Err(e) => return Delivery::failed(e),
        };
        line.push(b'\n');
        let mut out = self.out.lock().await;
        match out.write_all(&line).await {
            Ok(()) => match out.flush().await {
                Ok(()) => Delivery::acked(None),
                Err(e) => Delivery::failed(e),
            },
            Err(e) => Delivery::failed(e),
        }
    }
}
