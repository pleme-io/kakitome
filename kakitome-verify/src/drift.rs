use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kakitome::Error;
use kakitome::config::{Validate, read_secret};
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Retention {
    #[default]
    Limits,
    Interest,
    Workqueue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Discard {
    #[default]
    Old,
    New,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclaredStream {
    pub name: String,
    #[serde(default)]
    pub retention: Option<Retention>,
    #[serde(default)]
    pub discard: Option<Discard>,
    #[serde(default)]
    pub max_age: Option<u64>,
    #[serde(default)]
    pub num_replicas: Option<u64>,
    #[serde(default)]
    pub deny_delete: Option<bool>,
    #[serde(default)]
    pub deny_purge: Option<bool>,
}

impl DeclaredStream {
    fn declares_a_field(&self) -> bool {
        self.retention.is_some()
            || self.discard.is_some()
            || self.max_age.is_some()
            || self.num_replicas.is_some()
            || self.deny_delete.is_some()
            || self.deny_purge.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ObservedStream {
    #[serde(default)]
    pub retention: Retention,
    #[serde(default)]
    pub discard: Discard,
    #[serde(default)]
    pub max_age: u64,
    #[serde(default = "one")]
    pub num_replicas: u64,
    #[serde(default)]
    pub deny_delete: bool,
    #[serde(default)]
    pub deny_purge: bool,
}

const fn one() -> u64 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DriftConfig {
    pub url: String,
    pub user_file: Option<PathBuf>,
    pub password_file: Option<PathBuf>,
    pub creds_file: Option<PathBuf>,
    pub pushgateway: Option<String>,
    pub job: String,
    pub timeout_ms: u64,
    pub streams: Vec<DeclaredStream>,
}

impl Default for DriftConfig {
    fn default() -> Self {
        <Self as shikumi::TieredConfig>::prescribed_default()
    }
}

impl shikumi::TieredConfig for DriftConfig {
    fn bare() -> Self {
        Self {
            url: String::new(),
            user_file: None,
            password_file: None,
            creds_file: None,
            pushgateway: None,
            job: String::new(),
            timeout_ms: 10_000,
            streams: Vec::new(),
        }
    }

    fn prescribed_default() -> Self {
        Self {
            url: "nats://127.0.0.1:4222".into(),
            job: "kakitome-stream-drift".into(),
            ..Self::bare()
        }
    }
}

impl Validate for DriftConfig {
    fn validate(&self) -> Result<(), Error> {
        let bad = |m: String| Err(Error::ConfigInvalid(m));
        if self.url.is_empty() {
            return bad("url must name the NATS server".into());
        }
        if self.timeout_ms == 0 {
            return bad("timeout_ms must be at least 1".into());
        }
        if self.user_file.is_some() != self.password_file.is_some() {
            return bad("user_file and password_file go together".into());
        }
        if self.creds_file.is_some() && self.user_file.is_some() {
            return bad("creds_file excludes user_file and password_file".into());
        }
        if self.job.is_empty() || !self.job.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c)) {
            return bad(format!("job `{}` must be letters, digits, '-', '_' or '.'", self.job));
        }
        if let Some(gw) = &self.pushgateway {
            if url::Url::parse(gw).is_err() {
                return bad(format!("pushgateway `{gw}` is not a URL"));
            }
        }
        if self.streams.is_empty() {
            return bad("streams must declare at least one stream".into());
        }
        let mut names = BTreeSet::new();
        for s in &self.streams {
            if s.name.is_empty() || !names.insert(s.name.as_str()) {
                return bad(format!("stream name `{}` is empty or repeated", s.name));
            }
            if s.name.chars().any(|c| c.is_whitespace() || ".*>/\\".contains(c)) {
                return bad(format!("stream name `{}` is not a JetStream stream name", s.name));
            }
            if !s.declares_a_field() {
                return bad(format!("stream {} declares no field to check", s.name));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FieldCheck {
    pub field: &'static str,
    pub declared: String,
    pub observed: String,
    pub drifted: bool,
}

fn check<T: PartialEq + std::fmt::Debug>(field: &'static str, declared: Option<T>, observed: T) -> Option<FieldCheck> {
    declared.map(|d| FieldCheck {
        field,
        drifted: d != observed,
        declared: format!("{d:?}").to_lowercase(),
        observed: format!("{observed:?}").to_lowercase(),
    })
}

#[must_use]
pub fn compare(declared: &DeclaredStream, observed: &ObservedStream) -> Vec<FieldCheck> {
    [
        check("retention", declared.retention, observed.retention),
        check("discard", declared.discard, observed.discard),
        check("max_age", declared.max_age, observed.max_age),
        check("num_replicas", declared.num_replicas, observed.num_replicas),
        check("deny_delete", declared.deny_delete, observed.deny_delete),
        check("deny_purge", declared.deny_purge, observed.deny_purge),
    ]
    .into_iter()
    .flatten()
    .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    InSync,
    Blind,
    Drifted,
}

impl Verdict {
    #[must_use]
    pub const fn exit_code(self) -> u8 {
        match self {
            Self::InSync => 0,
            Self::Drifted => 1,
            Self::Blind => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StreamReport {
    pub stream: String,
    pub outcome: Verdict,
    pub fields: Vec<FieldCheck>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DriftReport {
    pub outcome: Verdict,
    pub checked_at_unix_s: u64,
    pub streams: Vec<StreamReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub push: Option<String>,
}

#[must_use]
pub fn judge(stream: &DeclaredStream, observed: Result<Option<ObservedStream>, String>) -> StreamReport {
    let (outcome, fields, reason) = match observed {
        Err(reason) => (Verdict::Blind, Vec::new(), Some(reason)),
        Ok(None) => (
            Verdict::Drifted,
            vec![FieldCheck {
                field: "exists",
                declared: "true".into(),
                observed: "false".into(),
                drifted: true,
            }],
            None,
        ),
        Ok(Some(o)) => {
            let fields = compare(stream, &o);
            let outcome = if fields.iter().any(|f| f.drifted) {
                Verdict::Drifted
            } else {
                Verdict::InSync
            };
            (outcome, fields, None)
        }
    };
    StreamReport {
        stream: stream.name.clone(),
        outcome,
        fields,
        reason,
    }
}

#[must_use]
pub fn overall(streams: &[StreamReport]) -> Verdict {
    streams.iter().map(|s| s.outcome).max().unwrap_or(Verdict::Blind)
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
struct FieldLabels {
    stream: String,
    field: String,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StreamLabels {
    stream: String,
}

#[must_use]
pub fn metrics_text(report: &DriftReport) -> String {
    let mut registry = Registry::with_prefix("kakitome_stream_config");
    let drift = Family::<FieldLabels, Gauge>::default();
    let observed = Family::<StreamLabels, Gauge>::default();
    let checked = Family::<StreamLabels, Gauge>::default();
    registry.register("drift", "1 when the live stream field differs from its declaration", drift.clone());
    registry.register("observed", "1 when the stream configuration was read", observed.clone());
    registry.register("check_timestamp_seconds", "Unix time of the last drift check", checked.clone());
    let at = i64::try_from(report.checked_at_unix_s).unwrap_or(i64::MAX);
    for s in &report.streams {
        let stream = StreamLabels { stream: s.stream.clone() };
        observed.get_or_create(&stream).set(i64::from(s.outcome != Verdict::Blind));
        checked.get_or_create(&stream).set(at);
        for f in &s.fields {
            drift
                .get_or_create(&FieldLabels {
                    stream: s.stream.clone(),
                    field: f.field.into(),
                })
                .set(i64::from(f.drifted));
        }
    }
    let mut out = String::new();
    if encode(&mut out, &registry).is_err() {
        return String::new();
    }
    out.lines()
        .filter(|l| *l != "# EOF")
        .map(|l| format!("{l}\n"))
        .collect()
}

#[derive(Debug, Deserialize)]
struct ApiError {
    #[serde(default)]
    code: u16,
    #[serde(default)]
    err_code: u32,
    #[serde(default)]
    description: String,
}

#[derive(Debug, Deserialize)]
struct InfoResponse {
    #[serde(default)]
    config: Option<ObservedStream>,
    #[serde(default)]
    error: Option<ApiError>,
}

const STREAM_NOT_FOUND: u32 = 10059;

pub fn read_info(body: &[u8]) -> Result<Option<ObservedStream>, String> {
    let r: InfoResponse = serde_json::from_slice(body).map_err(|e| format!("STREAM.INFO reply is not JSON: {e}"))?;
    match (r.config, r.error) {
        (_, Some(e)) if e.err_code == STREAM_NOT_FOUND => Ok(None),
        (_, Some(e)) => Err(format!("STREAM.INFO refused: {} ({}, {})", e.description, e.code, e.err_code)),
        (Some(c), None) => Ok(Some(c)),
        (None, None) => Err("STREAM.INFO reply carries no config".into()),
    }
}

async fn connect(cfg: &DriftConfig) -> Result<async_nats::Client, String> {
    let timeout = Duration::from_millis(cfg.timeout_ms);
    let mut opts = async_nats::ConnectOptions::new().connection_timeout(timeout);
    if let (Some(u), Some(p)) = (&cfg.user_file, &cfg.password_file) {
        let user = read_secret(u).map_err(|e| e.to_string())?;
        opts = opts.user_and_password(user, read_secret(p).map_err(|e| e.to_string())?);
    }
    if let Some(c) = &cfg.creds_file {
        opts = opts.credentials_file(c).await.map_err(|e| e.to_string())?;
    }
    opts.connect(cfg.url.as_str()).await.map_err(|e| e.to_string())
}

async fn observe(client: &async_nats::Client, stream: &str, timeout: Duration) -> Result<Option<ObservedStream>, String> {
    let subject = format!("$JS.API.STREAM.INFO.{stream}");
    let reply = tokio::time::timeout(timeout, client.request(subject, bytes::Bytes::new()))
        .await
        .map_err(|_| format!("STREAM.INFO {stream}: no reply within {}ms", timeout.as_millis()))?
        .map_err(|e| format!("STREAM.INFO {stream}: {e}"))?;
    read_info(&reply.payload)
}

fn now_unix_s() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub async fn run(cfg: &DriftConfig) -> DriftReport {
    let timeout = Duration::from_millis(cfg.timeout_ms);
    let streams = match connect(cfg).await {
        Err(reason) => cfg
            .streams
            .iter()
            .map(|s| judge(s, Err(format!("connect {}: {reason}", cfg.url))))
            .collect(),
        Ok(client) => {
            let mut out = Vec::with_capacity(cfg.streams.len());
            for s in &cfg.streams {
                out.push(judge(s, observe(&client, &s.name, timeout).await));
            }
            out
        }
    };
    let mut report = DriftReport {
        outcome: overall(&streams),
        checked_at_unix_s: now_unix_s(),
        streams,
        push: None,
    };
    if let Some(gw) = &cfg.pushgateway {
        report.push = push(gw, &cfg.job, &metrics_text(&report), timeout).await.err();
        if report.push.is_some() && report.outcome == Verdict::InSync {
            report.outcome = Verdict::Blind;
        }
    }
    report
}

async fn push(gateway: &str, job: &str, body: &str, timeout: Duration) -> Result<(), String> {
    let url = format!("{}/metrics/job/{job}", gateway.trim_end_matches('/'));
    let resp = reqwest::Client::new()
        .put(&url)
        .timeout(timeout)
        .header("content-type", "text/plain; version=0.0.4")
        .body(body.to_owned())
        .send()
        .await
        .map_err(|e| format!("push to {url}: {e}"))?;
    if resp.status().is_success() {
        Ok(())
    } else {
        Err(format!("push to {url}: HTTP {}", resp.status()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kakitome::config::parse;
    use std::path::Path;

    fn declared() -> DeclaredStream {
        DeclaredStream {
            name: "AUDIT".into(),
            retention: Some(Retention::Limits),
            discard: Some(Discard::Old),
            max_age: Some(604_800_000_000_000),
            num_replicas: Some(3),
            deny_delete: Some(true),
            deny_purge: Some(true),
        }
    }

    fn live() -> ObservedStream {
        ObservedStream {
            retention: Retention::Limits,
            discard: Discard::Old,
            max_age: 604_800_000_000_000,
            num_replicas: 3,
            deny_delete: true,
            deny_purge: true,
        }
    }

    #[test]
    fn a_matching_stream_is_in_sync() {
        let r = judge(&declared(), Ok(Some(live())));
        assert_eq!(r.outcome, Verdict::InSync);
        assert_eq!(r.fields.len(), 6);
        assert!(r.fields.iter().all(|f| !f.drifted));
    }

    #[test]
    fn each_field_drifts_alone() {
        let cases: [(&str, fn(&mut ObservedStream)); 6] = [
            ("retention", |o| o.retention = Retention::Workqueue),
            ("discard", |o| o.discard = Discard::New),
            ("max_age", |o| o.max_age = 180_000_000_000),
            ("num_replicas", |o| o.num_replicas = 1),
            ("deny_delete", |o| o.deny_delete = false),
            ("deny_purge", |o| o.deny_purge = false),
        ];
        for (field, mutate) in cases {
            let mut o = live();
            mutate(&mut o);
            let r = judge(&declared(), Ok(Some(o)));
            assert_eq!(r.outcome, Verdict::Drifted, "{field}");
            let drifted: Vec<_> = r.fields.iter().filter(|f| f.drifted).map(|f| f.field).collect();
            assert_eq!(drifted, vec![field]);
        }
    }

    #[test]
    fn an_undeclared_field_is_not_judged() {
        let d = DeclaredStream {
            name: "AUDIT".into(),
            retention: None,
            discard: None,
            max_age: Some(604_800_000_000_000),
            num_replicas: None,
            deny_delete: None,
            deny_purge: None,
        };
        let mut o = live();
        o.num_replicas = 1;
        let r = judge(&d, Ok(Some(o)));
        assert_eq!(r.outcome, Verdict::InSync);
        assert_eq!(r.fields.len(), 1);
    }

    #[test]
    fn a_missing_stream_is_drift_and_an_unread_one_is_blind() {
        let gone = judge(&declared(), Ok(None));
        assert_eq!(gone.outcome, Verdict::Drifted);
        assert_eq!(gone.fields[0].field, "exists");
        let blind = judge(&declared(), Err("no reply".into()));
        assert_eq!(blind.outcome, Verdict::Blind);
        assert_eq!(overall(&[gone.clone(), blind.clone()]), Verdict::Drifted);
        assert_eq!(overall(&[judge(&declared(), Ok(Some(live()))), blind]), Verdict::Blind);
        assert_eq!(overall(&[]), Verdict::Blind);
        assert_eq!((Verdict::InSync.exit_code(), Verdict::Drifted.exit_code(), Verdict::Blind.exit_code()), (0, 1, 2));
    }

    #[test]
    fn the_wire_reply_is_read_with_server_defaults() {
        let ok = br#"{"type":"io.nats.jetstream.api.v1.stream_info_response","config":{"name":"AUDIT","retention":"limits","discard":"old","max_age":604800000000000,"num_replicas":3,"deny_delete":true,"deny_purge":true,"storage":"file"}}"#;
        assert_eq!(read_info(ok), Ok(Some(live())));
        let sparse = br#"{"config":{"name":"AUDIT","retention":"workqueue","num_replicas":1}}"#;
        let o = read_info(sparse).unwrap().unwrap();
        assert_eq!((o.retention, o.discard, o.max_age, o.deny_delete), (Retention::Workqueue, Discard::Old, 0, false));
        let missing = br#"{"error":{"code":404,"err_code":10059,"description":"stream not found"}}"#;
        assert_eq!(read_info(missing), Ok(None));
        let refused = br#"{"error":{"code":503,"err_code":10039,"description":"jetstream not enabled for account"}}"#;
        assert!(read_info(refused).unwrap_err().contains("jetstream not enabled"));
        assert!(read_info(b"nope").is_err());
    }

    #[test]
    fn metrics_name_each_field_and_reset_the_in_sync_ones() {
        let mut o = live();
        o.max_age = 180_000_000_000;
        let report = DriftReport {
            outcome: Verdict::Drifted,
            checked_at_unix_s: 1_765_400_000,
            streams: vec![judge(&declared(), Ok(Some(o))), judge(&DeclaredStream { name: "OTHER".into(), ..declared() }, Err("x".into()))],
            push: None,
        };
        let text = metrics_text(&report);
        assert!(text.contains("kakitome_stream_config_drift{stream=\"AUDIT\",field=\"max_age\"} 1\n"), "{text}");
        assert!(text.contains("kakitome_stream_config_drift{stream=\"AUDIT\",field=\"retention\"} 0\n"), "{text}");
        assert!(text.contains("kakitome_stream_config_observed{stream=\"AUDIT\"} 1\n"), "{text}");
        assert!(text.contains("kakitome_stream_config_observed{stream=\"OTHER\"} 0\n"), "{text}");
        assert!(text.contains("kakitome_stream_config_check_timestamp_seconds{stream=\"AUDIT\"} 1765400000\n"), "{text}");
        assert!(!text.contains("# EOF"));
    }

    fn p(y: &str) -> Result<DriftConfig, Error> {
        parse(Path::new("d.yaml"), y)
    }

    #[test]
    fn config_parses_the_stream_json_field_names() {
        let c = p("url: nats://n:4222\nuser_file: /a/user\npassword_file: /a/password\npushgateway: http://gw:9091\nstreams: [{name: AUDIT, retention: limits, discard: old, max_age: 604800000000000, num_replicas: 3, deny_delete: true, deny_purge: true}]").unwrap();
        assert_eq!(c.streams[0], declared());
        assert_eq!(c.job, "kakitome-stream-drift");
        assert_eq!(c.timeout_ms, 10_000);
    }

    #[test]
    fn config_refusals() {
        for bad in [
            "streams: []",
            "streams: [{name: AUDIT}]",
            "streams: [{name: A.B, max_age: 1}]",
            "streams: [{name: A, max_age: 1}, {name: A, max_age: 2}]",
            "streams: [{name: A, max_age: 1, storage: file}]",
            "user_file: /u\nstreams: [{name: A, max_age: 1}]",
            "creds_file: /c\nuser_file: /u\npassword_file: /p\nstreams: [{name: A, max_age: 1}]",
            "pushgateway: nope\nstreams: [{name: A, max_age: 1}]",
            "job: 'a/b'\nstreams: [{name: A, max_age: 1}]",
            "timeout_ms: 0\nstreams: [{name: A, max_age: 1}]",
            "streams: [{name: A, retention: forever}]",
        ] {
            assert!(p(bad).is_err(), "accepted {bad}");
        }
    }
}
