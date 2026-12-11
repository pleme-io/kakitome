use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use kakitome::config::Validate;
use kakitome::{Error, GapSpec};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectFormat {
    #[default]
    Auto,
    Ndjson,
    NdjsonGz,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    ReceiverFile {
        path: PathBuf,
    },
    ReceiverHttp {
        url: String,
    },
    Clickhouse {
        url: String,
        query: String,
        #[serde(default)]
        user: Option<String>,
        #[serde(default)]
        password_file: Option<PathBuf>,
    },
    ObjectStore {
        url: String,
        #[serde(default)]
        options: BTreeMap<String, String>,
        #[serde(default)]
        format: ObjectFormat,
    },
    Jetstream {
        url: String,
        stream: String,
        #[serde(default)]
        first_seq: Option<u64>,
        #[serde(default)]
        last_seq: Option<u64>,
        #[serde(default)]
        creds_file: Option<PathBuf>,
        #[serde(default)]
        user_file: Option<PathBuf>,
        #[serde(default)]
        password_file: Option<PathBuf>,
    },
    Splunk {
        url: String,
        search: String,
        token_file: PathBuf,
        earliest: String,
        #[serde(default = "defaults::latest")]
        latest: String,
        #[serde(default = "defaults::export_path")]
        export_path: String,
        #[serde(default = "defaults::auth_scheme")]
        auth_scheme: String,
        #[serde(default)]
        ca_file: Option<PathBuf>,
    },
}

mod defaults {
    pub fn latest() -> String {
        "now".into()
    }
    pub fn export_path() -> String {
        "/services/search/v2/jobs/export".into()
    }
    pub fn auth_scheme() -> String {
        "Bearer".into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkConfig {
    pub name: String,
    pub source: Source,
    #[serde(default)]
    pub load_sink: Option<String>,
    #[serde(default)]
    pub upstream: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    #[serde(default)]
    pub from_unix_s: Option<u64>,
    #[serde(default)]
    pub until_unix_s: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct VerifyConfig {
    pub ledgers: Vec<PathBuf>,
    pub require_sealed: bool,
    pub positive_control: Option<GapSpec>,
    pub max_duplicates: u64,
    pub timeout_ms: u64,
    pub sinks: Vec<SinkConfig>,
    pub window: Option<Window>,
}

impl Default for VerifyConfig {
    fn default() -> Self {
        <Self as shikumi::TieredConfig>::prescribed_default()
    }
}

impl shikumi::TieredConfig for VerifyConfig {
    fn bare() -> Self {
        Self {
            ledgers: Vec::new(),
            require_sealed: true,
            positive_control: None,
            max_duplicates: 0,
            timeout_ms: 30_000,
            sinks: Vec::new(),
            window: None,
        }
    }

    fn prescribed_default() -> Self {
        Self {
            ledgers: vec![PathBuf::from("ledger.jsonl")],
            ..Self::bare()
        }
    }
}

fn starts_with_word(q: &str, words: &[&str]) -> bool {
    let head = q.trim_start().to_ascii_lowercase();
    words.iter().any(|w| head.starts_with(w))
}

impl Validate for VerifyConfig {
    fn validate(&self) -> Result<(), Error> {
        let bad = |m: String| Err(Error::ConfigInvalid(m));
        if self.ledgers.is_empty() {
            return bad("ledgers must name at least one ledger file".into());
        }
        if self.positive_control.is_none() {
            return bad("positive_control is required: a verifier that cannot show a planted gap proves nothing by reporting zero".into());
        }
        if self.sinks.is_empty() {
            return bad("sinks must name at least one sink".into());
        }
        if self.timeout_ms == 0 {
            return bad("timeout_ms must be at least 1".into());
        }
        if let Some(w) = self.window {
            if let (Some(a), Some(b)) = (w.from_unix_s, w.until_unix_s) {
                if a >= b {
                    return bad("window.from_unix_s must be before until_unix_s".into());
                }
            }
            if [w.from_unix_s, w.until_unix_s]
                .iter()
                .flatten()
                .any(|s| s.checked_mul(1_000_000_000).is_none())
            {
                return bad("window bounds are out of range".into());
            }
        }
        let mut names = BTreeSet::new();
        for s in &self.sinks {
            if s.name.is_empty() || !names.insert(s.name.as_str()) {
                return bad(format!("sink name `{}` is empty or repeated", s.name));
            }
            if s.load_sink.as_deref().is_some_and(str::is_empty) {
                return bad(format!("sink {}: load_sink is empty", s.name));
            }
            match &s.source {
                Source::Clickhouse { url, query, .. } => {
                    if url::Url::parse(url).is_err() {
                        return bad(format!("sink {}: url is not a URL", s.name));
                    }
                    if !starts_with_word(query, &["select", "with"]) {
                        return bad(format!("sink {}: query must be a SELECT", s.name));
                    }
                    if query.to_ascii_lowercase().contains(" format ") {
                        return bad(format!("sink {}: query must not set FORMAT (JSONEachRow is appended)", s.name));
                    }
                }
                Source::Splunk { url, search, .. } => {
                    if url::Url::parse(url).is_err() {
                        return bad(format!("sink {}: url is not a URL", s.name));
                    }
                    if !starts_with_word(search, &["search ", "|"]) {
                        return bad(format!("sink {}: search must start with `search ` or `|`", s.name));
                    }
                }
                Source::ReceiverHttp { url } | Source::ObjectStore { url, .. } => {
                    if url::Url::parse(url).is_err() {
                        return bad(format!("sink {}: url is not a URL", s.name));
                    }
                }
                Source::Jetstream {
                    stream,
                    first_seq,
                    last_seq,
                    creds_file,
                    user_file,
                    password_file,
                    ..
                } => {
                    if stream.is_empty() {
                        return bad(format!("sink {}: stream is empty", s.name));
                    }
                    kakitome::config::NatsAuth {
                        creds_file: creds_file.as_deref(),
                        user_file: user_file.as_deref(),
                        password_file: password_file.as_deref(),
                    }
                    .check(&format!("sink {}", s.name))?;
                    if let (Some(a), Some(b)) = (first_seq, last_seq) {
                        if a > b {
                            return bad(format!("sink {}: first_seq exceeds last_seq", s.name));
                        }
                    }
                }
                Source::ReceiverFile { .. } => {}
            }
        }
        for s in &self.sinks {
            if let Some(u) = &s.upstream {
                if u == &s.name || !names.contains(u.as_str()) {
                    return bad(format!("sink {}: upstream `{u}` must name another sink", s.name));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kakitome::config::parse;
    use std::path::Path;

    fn p(y: &str) -> Result<VerifyConfig, Error> {
        parse(Path::new("v.yaml"), y)
    }

    const BASE: &str = "positive_control: 1/0/10-19\nsinks:\n";

    #[test]
    fn every_source_parses() {
        let c = p(&format!(
            "{BASE}  - {{name: f, source: {{receiver_file: {{path: /d/rx.jsonl}}}}}}
  - {{name: h, source: {{receiver_http: {{url: 'http://rx:8080'}}}}}}
  - {{name: c, source: {{clickhouse: {{url: 'http://ch:8123', query: 'SELECT producer, incarnation, sequence FROM t'}}}}}}
  - {{name: o, source: {{object_store: {{url: 's3://b/p/', options: {{region: r}}}}}}}}
  - {{name: j, source: {{jetstream: {{url: 'nats://n:4222', stream: S, first_seq: 1}}}}}}
  - {{name: s, source: {{splunk: {{url: 'https://sp:8089', search: 'search index=x', token_file: /t, earliest: '-1h'}}}}}}
"
        ))
        .unwrap();
        assert_eq!(c.sinks.len(), 6);
        assert!(c.require_sealed);
        let Source::Splunk { export_path, latest, .. } = &c.sinks[5].source else {
            panic!("not splunk")
        };
        assert_eq!(export_path, "/services/search/v2/jobs/export");
        assert_eq!(latest, "now");
    }

    #[test]
    fn positive_control_is_required() {
        let e = p("sinks: [{name: f, source: {receiver_file: {path: x}}}]").unwrap_err();
        assert!(e.to_string().contains("positive_control"));
    }

    #[test]
    fn refusals() {
        for sinks in [
            "[]",
            "[{name: a, source: {receiver_file: {path: x}}}, {name: a, source: {receiver_file: {path: y}}}]",
            "[{name: '', source: {receiver_file: {path: x}}}]",
            "[{name: c, source: {clickhouse: {url: 'http://c', query: 'DROP TABLE t'}}}]",
            "[{name: c, source: {clickhouse: {url: 'http://c', query: 'SELECT 1 FORMAT CSV'}}}]",
            "[{name: s, source: {splunk: {url: 'https://s', search: 'index=x', token_file: t, earliest: '-1h'}}}]",
            "[{name: j, source: {jetstream: {url: u, stream: S, first_seq: 9, last_seq: 2}}}]",
            "[{name: h, source: {receiver_http: {url: 'nope'}}}]",
            "[{name: x, source: {mystery: {}}}]",
        ] {
            assert!(p(&format!("positive_control: 1/0/1\nsinks: {sinks}")).is_err(), "accepted {sinks}");
        }
        assert!(p("positive_control: 1/0/1\nwindow: {from_unix_s: 9, until_unix_s: 9}\nsinks: [{name: f, source: {receiver_file: {path: x}}}]").is_err());
        assert!(p("positive_control: 1/0/1\nwindow: {from: 9}\nsinks: [{name: f, source: {receiver_file: {path: x}}}]").is_err());
        assert!(p("positive_control: 1/0/1\nsinks: [{name: f, load_sink: '', source: {receiver_file: {path: x}}}]").is_err());
        assert!(p("positive_control: 1/0/1\nsinks: [{name: f, upstream: f, source: {receiver_file: {path: x}}}]").is_err());
        assert!(p("positive_control: 1/0/1\nsinks: [{name: f, upstream: g, source: {receiver_file: {path: x}}}]").is_err());
        let u = p("positive_control: 1/0/1\nsinks: [{name: g, source: {receiver_file: {path: y}}}, {name: f, upstream: g, source: {receiver_file: {path: x}}}]").unwrap();
        assert_eq!(u.sinks[1].upstream.as_deref(), Some("g"));
        let w = p("positive_control: 1/0/1\nwindow: {from_unix_s: 9}\nsinks: [{name: f, load_sink: a, source: {receiver_file: {path: x}}}]").unwrap();
        assert_eq!(w.window, Some(Window { from_unix_s: Some(9), until_unix_s: None }));
        assert_eq!(w.sinks[0].load_sink.as_deref(), Some("a"));
        assert!(p("positive_control: 1/0/1\nledgers: []\nsinks: [{name: f, source: {receiver_file: {path: x}}}]").is_err());
        assert!(p("positive_control: 1/0/9-1\nsinks: [{name: f, source: {receiver_file: {path: x}}}]").is_err());
    }
}
