use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use kakitome::config::read_secret;
use kakitome::event::{BodyTemplate, Event};
use kakitome::MsgId;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::Mutex;

use crate::LoadError;
use crate::config::{BatchFormat, HttpOutput, NatsClient, NatsOutput};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    pub sink: Option<String>,
    pub deliveries: Vec<Delivery>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Batching {
    pub records: usize,
    pub linger: Duration,
}

impl Batching {
    pub const SINGLE: Self = Self {
        records: 1,
        linger: Duration::ZERO,
    };
}

pub trait Transport {
    fn batching(&self) -> Batching {
        Batching::SINGLE
    }

    fn send(&self, events: &[Event]) -> impl Future<Output = Vec<Sent>>;
}

pub struct Nats {
    js: async_nats::jetstream::Context,
    subject: String,
    max_attempts: u32,
    event_id_header: Option<String>,
    source: Option<(String, &'static str)>,
}

impl Nats {
    pub async fn connect(cfg: &NatsOutput, settings: &NatsClient, producer: u64) -> Result<Self, LoadError> {
        let delays = *settings;
        let mut opts = async_nats::ConnectOptions::new()
            .ping_interval(settings.ping_interval())
            .connection_timeout(Duration::from_millis(settings.connect_timeout_ms))
            .client_capacity(settings.reconnect_buffer)
            .max_reconnects(None)
            .reconnect_delay_callback(move |attempt| delays.reconnect_delay(attempt, entropy()));
        if let Some((user, password)) = cfg
            .auth()
            .user_and_password()
            .map_err(|e| LoadError::Connect(e.to_string()))?
        {
            opts = opts.user_and_password(user, password);
        }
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
            subject: settings.subject_for(&cfg.subject, producer),
            max_attempts: cfg.max_attempts,
            event_id_header: cfg.event_id_header.clone(),
            source: None,
        })
    }
}

fn entropy() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()))
}

impl Nats {
    #[must_use]
    pub fn declaring(mut self, cfg: &NatsOutput, incarnation: crate::config::Incarnation) -> Self {
        self.source = cfg.event_id_source_header.clone().map(|h| (h, incarnation.source()));
        self
    }

    #[must_use]
    pub fn subject(&self) -> &str {
        &self.subject
    }
}

impl Transport for Nats {
    async fn send(&self, events: &[Event]) -> Vec<Sent> {
        let mut deliveries = Vec::with_capacity(events.len());
        for e in events {
            deliveries.push(self.publish(e).await);
        }
        vec![Sent {
            sink: None,
            deliveries,
        }]
    }
}

impl Nats {
    async fn publish(&self, event: &Event) -> Delivery {
        let body = match event.to_json() {
            Ok(b) => Bytes::from(b),
            Err(e) => return Delivery::failed(e),
        };
        let mut headers = async_nats::HeaderMap::new();
        let id = MsgId(event.key()).to_string();
        headers.insert("Nats-Msg-Id", id.as_str());
        if let Some(h) = &self.event_id_header {
            headers.insert(h.as_str(), id.as_str());
        }
        if let Some((h, source)) = &self.source {
            headers.insert(h.as_str(), *source);
        }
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
    name: Option<String>,
    url: String,
    template: BodyTemplate,
    max_attempts: u32,
    batch: Option<(usize, BatchFormat)>,
    batching: Batching,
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
        let batch = cfg
            .batch
            .map(|b| (usize::try_from(b.records).unwrap_or(usize::MAX).max(1), b.format));
        let batching = cfg.batch.map_or(Batching::SINGLE, |b| Batching {
            records: batch.map_or(1, |(n, _)| n),
            linger: Duration::from_millis(b.linger_ms),
        });
        Ok(Self {
            client,
            name: cfg.name.clone(),
            url: cfg.url.clone(),
            template: cfg.body_template.clone(),
            max_attempts: cfg.max_attempts,
            batch,
            batching,
        })
    }

    #[must_use]
    pub fn body(&self, events: &[Event]) -> String {
        let rendered = events.iter().map(|e| self.template.render(e));
        match self.batch {
            None => rendered.collect::<Vec<_>>().join("\n"),
            Some((_, BatchFormat::Ndjson)) => rendered.map(|r| r + "\n").collect(),
            Some((_, BatchFormat::JsonArray)) => format!("[{}]", rendered.collect::<Vec<_>>().join(",")),
        }
    }

    async fn post(&self, body: String) -> Delivery {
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

impl Transport for Http {
    fn batching(&self) -> Batching {
        self.batching
    }

    async fn send(&self, events: &[Event]) -> Vec<Sent> {
        let per = self.batch.map_or(1, |(n, _)| n);
        let mut deliveries = Vec::with_capacity(events.len());
        for chunk in events.chunks(per) {
            let d = self.post(self.body(chunk)).await;
            deliveries.extend(std::iter::repeat_n(d, chunk.len()));
        }
        vec![Sent {
            sink: self.name.clone(),
            deliveries,
        }]
    }
}

pub struct Fanout {
    sinks: Vec<Http>,
}

impl Fanout {
    pub fn new(cfgs: &[HttpOutput]) -> Result<Self, LoadError> {
        Ok(Self {
            sinks: cfgs.iter().map(Http::new).collect::<Result<_, _>>()?,
        })
    }
}

impl Transport for Fanout {
    fn batching(&self) -> Batching {
        let records = self.sinks.iter().map(|s| s.batching.records).max().unwrap_or(1);
        let linger = self
            .sinks
            .iter()
            .filter(|s| s.batching.records > 1)
            .map(|s| s.batching.linger)
            .min()
            .unwrap_or(Duration::ZERO);
        Batching { records, linger }
    }

    async fn send(&self, events: &[Event]) -> Vec<Sent> {
        futures::future::join_all(self.sinks.iter().map(|s| s.send(events)))
            .await
            .into_iter()
            .flatten()
            .collect()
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

impl<W: AsyncWrite + Unpin> Lines<W> {
    async fn write(&self, event: &Event) -> Delivery {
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

impl<W: AsyncWrite + Unpin> Transport for Lines<W> {
    async fn send(&self, events: &[Event]) -> Vec<Sent> {
        let mut deliveries = Vec::with_capacity(events.len());
        for e in events {
            deliveries.push(self.write(e).await);
        }
        vec![Sent {
            sink: None,
            deliveries,
        }]
    }
}
