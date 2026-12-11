use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use kakitome::config::Validate;
use kakitome::event::BodyTemplate;
use kakitome::ledger::Ledger;
use kakitome::{Error, SeqRange};
use serde::{Deserialize, Serialize};

use crate::shape::Shape;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Incarnation {
    Next,
    Fixed(u64),
    Clock,
}

impl Incarnation {
    #[must_use]
    pub const fn source(self) -> &'static str {
        match self {
            Self::Clock => "process",
            Self::Next => "ledger",
            Self::Fixed(_) => "fixed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Stop {
    Count(u64),
    DurationS(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlantedGap {
    pub first: u64,
    pub last: u64,
}

impl PlantedGap {
    #[must_use]
    pub const fn contains(&self, sequence: u64) -> bool {
        self.first <= sequence && sequence <= self.last
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NatsOutput {
    pub url: String,
    pub subject: String,
    #[serde(default = "defaults::ack_timeout_ms")]
    pub ack_timeout_ms: u64,
    #[serde(default = "defaults::max_attempts")]
    pub max_attempts: u32,
    #[serde(default)]
    pub creds_file: Option<PathBuf>,
    #[serde(default)]
    pub user_file: Option<PathBuf>,
    #[serde(default)]
    pub password_file: Option<PathBuf>,
    #[serde(default = "defaults::event_id_header")]
    pub event_id_header: Option<String>,
    #[serde(default = "defaults::event_id_source_header")]
    pub event_id_source_header: Option<String>,
}

impl NatsOutput {
    #[must_use]
    pub fn auth(&self) -> kakitome::config::NatsAuth<'_> {
        kakitome::config::NatsAuth {
            creds_file: self.creds_file.as_deref(),
            user_file: self.user_file.as_deref(),
            password_file: self.password_file.as_deref(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NatsClient {
    pub ping_interval_ms: u64,
    pub max_pings_out: u32,
    pub reconnect_wait_ms: u64,
    pub reconnect_jitter_ms: u64,
    pub reconnect_buffer: usize,
    pub connect_timeout_ms: u64,
    pub shards: Option<u32>,
}

pub const ASYNC_NATS_MAX_PINGS_OUT: u32 = 2;
pub const SHARD_PLACEHOLDER: &str = "{shard}";

impl Default for NatsClient {
    fn default() -> Self {
        Self {
            ping_interval_ms: 5_000,
            max_pings_out: ASYNC_NATS_MAX_PINGS_OUT,
            reconnect_wait_ms: 500,
            reconnect_jitter_ms: 500,
            reconnect_buffer: 65_536,
            connect_timeout_ms: 2_000,
            shards: None,
        }
    }
}

impl NatsClient {
    #[must_use]
    pub const fn ping_interval(&self) -> Duration {
        Duration::from_millis(self.ping_interval_ms)
    }

    #[must_use]
    pub fn detect_within(&self) -> Duration {
        Duration::from_millis(
            self.ping_interval_ms
                .saturating_mul(u64::from(self.max_pings_out) + 1),
        )
    }

    #[must_use]
    pub fn reconnect_delay(&self, attempt: usize, entropy: u64) -> Duration {
        if attempt == 0 {
            return Duration::ZERO;
        }
        let jitter = if self.reconnect_jitter_ms == 0 {
            0
        } else {
            entropy % (self.reconnect_jitter_ms + 1)
        };
        Duration::from_millis(self.reconnect_wait_ms.saturating_add(jitter))
    }

    #[must_use]
    pub fn shard_of(&self, producer: u64) -> Option<u32> {
        let n = self.shards?;
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for b in producer.to_string().bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        u32::try_from(h % u64::from(n)).ok()
    }

    #[must_use]
    pub fn subject_for(&self, subject: &str, producer: u64) -> String {
        match self.shard_of(producer) {
            Some(k) => subject.replace(SHARD_PLACEHOLDER, &k.to_string()),
            None => subject.to_owned(),
        }
    }

    fn validate(&self, subject: Option<&str>) -> Result<(), Error> {
        let bad = |m: String| Err(Error::ConfigInvalid(m));
        if self.ping_interval_ms == 0
            || self.reconnect_wait_ms == 0
            || self.connect_timeout_ms == 0
            || self.reconnect_buffer == 0
        {
            return bad("nats_client ping_interval_ms, reconnect_wait_ms, connect_timeout_ms and reconnect_buffer must be at least 1".into());
        }
        if self.max_pings_out != ASYNC_NATS_MAX_PINGS_OUT {
            return bad(format!(
                "nats_client.max_pings_out {} is refused: async-nats fixes outstanding pings at {ASYNC_NATS_MAX_PINGS_OUT}",
                self.max_pings_out
            ));
        }
        let placeholder = subject.is_some_and(|s| s.contains(SHARD_PLACEHOLDER));
        match (self.shards, placeholder) {
            (Some(0), _) => bad("nats_client.shards must be at least 1".into()),
            (Some(_), false) => bad(format!(
                "nats_client.shards needs output.nats.subject to carry {SHARD_PLACEHOLDER}"
            )),
            (None, true) => bad(format!(
                "output.nats.subject carries {SHARD_PLACEHOLDER} but nats_client.shards is not set"
            )),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchFormat {
    #[default]
    Ndjson,
    JsonArray,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub records: u32,
    #[serde(default)]
    pub format: BatchFormat,
    #[serde(default = "defaults::linger_ms")]
    pub linger_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backfill {
    pub from_unix_s: u64,
    pub until_unix_s: u64,
    pub density_per_s: u32,
    pub wall_rate_per_s: u32,
}

impl Backfill {
    #[must_use]
    pub fn records(&self) -> Option<u64> {
        self.until_unix_s
            .checked_sub(self.from_unix_s)?
            .checked_mul(u64::from(self.density_per_s))
    }

    #[must_use]
    pub fn event_time_ns(&self, index: u64) -> u64 {
        let base = u128::from(self.from_unix_s) * 1_000_000_000;
        let step = u128::from(index) * 1_000_000_000 / u128::from(self.density_per_s.max(1));
        u64::try_from(base + step).unwrap_or(u64::MAX)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpOutput {
    #[serde(default)]
    pub name: Option<String>,
    pub url: String,
    #[serde(default)]
    pub body_template: BodyTemplate,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub secret_headers: BTreeMap<String, PathBuf>,
    #[serde(default = "defaults::timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "defaults::max_attempts")]
    pub max_attempts: u32,
    #[serde(default)]
    pub batch: Option<Batch>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Output {
    Nats(NatsOutput),
    Http(HttpOutput),
    HttpSinks(Vec<HttpOutput>),
    Stdout,
}

mod defaults {
    pub const fn ack_timeout_ms() -> u64 {
        5_000
    }
    pub const fn timeout_ms() -> u64 {
        5_000
    }
    pub const fn max_attempts() -> u32 {
        3
    }
    pub const fn linger_ms() -> u64 {
        200
    }
    pub fn event_id_header() -> Option<String> {
        Some("Event-Id".into())
    }
    pub fn event_id_source_header() -> Option<String> {
        Some("Event-Id-Source".into())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoadConfig {
    pub producer: u64,
    pub incarnation: Incarnation,
    pub start_sequence: u64,
    pub rate_per_s: u32,
    pub burst: u32,
    pub stop: Stop,
    pub payload_bytes: usize,
    pub max_in_flight: u32,
    pub ledger: PathBuf,
    pub planted_gap: Option<PlantedGap>,
    pub output: Output,
    pub linger_s: u64,
    pub shape: Option<Shape>,
    pub backfill: Option<Backfill>,
    pub nats_client: NatsClient,
}

impl Default for LoadConfig {
    fn default() -> Self {
        <Self as shikumi::TieredConfig>::prescribed_default()
    }
}

impl shikumi::TieredConfig for LoadConfig {
    fn bare() -> Self {
        Self {
            producer: 0,
            incarnation: Incarnation::Clock,
            start_sequence: 0,
            rate_per_s: 1,
            burst: 0,
            stop: Stop::Count(1),
            payload_bytes: 0,
            max_in_flight: 1,
            ledger: PathBuf::from("ledger.jsonl"),
            planted_gap: None,
            output: Output::Stdout,
            linger_s: 0,
            shape: None,
            backfill: None,
            nats_client: NatsClient::default(),
        }
    }

    fn prescribed_default() -> Self {
        Self {
            rate_per_s: 100,
            burst: 10,
            stop: Stop::Count(1_000),
            payload_bytes: 256,
            max_in_flight: 64,
            ..Self::bare()
        }
    }
}

const MAX_PAYLOAD: usize = 8 * 1024 * 1024;
const MAX_BATCH: u32 = 100_000;

impl LoadConfig {
    #[must_use]
    pub fn records(&self) -> Option<u64> {
        match (self.backfill, self.stop) {
            (Some(b), _) => b.records(),
            (None, Stop::Count(n)) => Some(n),
            (None, Stop::DurationS(_)) => None,
        }
    }

    fn validate_http(&self, h: &HttpOutput) -> Result<(), Error> {
        let bad = |m: String| Err(Error::ConfigInvalid(m));
        if url::Url::parse(&h.url).is_err() {
            return bad("output.http.url is not a URL".into());
        }
        if h.max_attempts == 0 || h.timeout_ms == 0 {
            return bad("output.http max_attempts and timeout_ms must be at least 1".into());
        }
        if let Some(b) = h.batch {
            if b.records == 0 || b.records > MAX_BATCH {
                return bad(format!("output.http.batch.records must be 1..={MAX_BATCH}"));
            }
        }
        let wanted = h.body_template.fields();
        if wanted.is_empty() {
            return Ok(());
        }
        let Some(shape) = &self.shape else {
            return bad("body_template uses {{field.*}} but no shape is set".into());
        };
        for (i, v) in shape.variants.iter().enumerate() {
            if let Some(f) = wanted.iter().find(|f| !v.fields.contains_key(*f)) {
                return bad(format!("body_template uses {{{{field.{f}}}}} but shape.variants[{i}] has no `{f}`"));
            }
            h.body_template
                .check_with(&v.fields)
                .map_err(|e| Error::ConfigInvalid(format!("shape.variants[{i}]: {e}")))?;
        }
        Ok(())
    }
}

impl Validate for LoadConfig {
    fn validate(&self) -> Result<(), Error> {
        let bad = |m: &str| Err(Error::ConfigInvalid(m.to_owned()));
        if self.rate_per_s == 0 {
            return bad("rate_per_s must be at least 1");
        }
        if self.max_in_flight == 0 {
            return bad("max_in_flight must be at least 1");
        }
        if self.payload_bytes > MAX_PAYLOAD {
            return bad("payload_bytes must be at most 8 MiB");
        }
        match self.stop {
            Stop::Count(0) => return bad("stop.count must be at least 1"),
            Stop::DurationS(0) => return bad("stop.duration_s must be at least 1"),
            Stop::Count(n) if self.start_sequence.checked_add(n).is_none() => {
                return bad("start_sequence + stop.count overflows");
            }
            _ => {}
        }
        if let Some(b) = self.backfill {
            if b.density_per_s == 0 || b.wall_rate_per_s == 0 {
                return bad("backfill density_per_s and wall_rate_per_s must be at least 1");
            }
            match b.records() {
                Some(0) | None => return bad("backfill.until_unix_s must be after from_unix_s"),
                Some(n) if self.start_sequence.checked_add(n).is_none() => {
                    return bad("start_sequence + backfill records overflows");
                }
                Some(_) => {}
            }
            if b.until_unix_s.checked_mul(1_000_000_000).is_none() {
                return bad("backfill.until_unix_s is out of range");
            }
        }
        if let Some(shape) = &self.shape {
            shape.validate(MAX_PAYLOAD)?;
        }
        if let Some(g) = self.planted_gap {
            if SeqRange::new(g.first, g.last).is_none() {
                return bad("planted_gap.first must not exceed planted_gap.last");
            }
            if g.first < self.start_sequence {
                return bad("planted_gap starts before start_sequence");
            }
            if let Some(n) = self.records() {
                if g.last >= self.start_sequence.saturating_add(n) {
                    return bad("planted_gap ends after the last sequence the run sends");
                }
            }
        }
        let nats_subject = match &self.output {
            Output::Nats(n) => Some(n.subject.as_str()),
            _ => None,
        };
        self.nats_client.validate(nats_subject)?;
        match &self.output {
            Output::Nats(n) => {
                if n.subject.is_empty() || n.url.is_empty() {
                    return bad("output.nats needs url and subject");
                }
                if n.max_attempts == 0 || n.ack_timeout_ms == 0 {
                    return bad("output.nats max_attempts and ack_timeout_ms must be at least 1");
                }
                n.auth().check("output.nats")?;
                if [n.event_id_header.as_deref(), n.event_id_source_header.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(|h| h.is_empty() || !h.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'))
                {
                    return bad("output.nats event_id_header and event_id_source_header must be header names [A-Za-z0-9_-]+, or null for none");
                }
            }
            Output::Http(h) => self.validate_http(h)?,
            Output::HttpSinks(hs) => {
                if hs.is_empty() {
                    return bad("output.http_sinks must name at least one sink");
                }
                let mut names = std::collections::BTreeSet::new();
                for h in hs {
                    match h.name.as_deref() {
                        Some(n) if !n.is_empty() && names.insert(n) => {}
                        _ => return bad("every output.http_sinks entry needs a unique, non-empty name"),
                    }
                    self.validate_http(h)?;
                }
            }
            Output::Stdout => {}
        }
        Ok(())
    }
}

impl LoadConfig {
    pub fn resolve_incarnation(&self, existing: Option<&Ledger>) -> Result<u64, Error> {
        let seen = existing.and_then(|l| l.max_incarnation(self.producer));
        match (self.incarnation, seen) {
            (Incarnation::Next, None) => Ok(0),
            (Incarnation::Next, Some(m)) => m
                .checked_add(1)
                .ok_or_else(|| Error::ConfigInvalid("incarnation overflows".into())),
            (Incarnation::Fixed(n), Some(m))
                if existing.is_some_and(|l| {
                    l.entries
                        .iter()
                        .any(|e| e.producer == self.producer && e.incarnation == n)
                }) =>
            {
                Err(Error::ConfigInvalid(format!(
                    "incarnation {n} of producer {} is already in the ledger (highest {m}); a restart needs a new incarnation (incarnation: next)",
                    self.producer
                )))
            }
            (Incarnation::Fixed(n), _) => Ok(n),
            (Incarnation::Clock, _) => {
                let n = kakitome::event::now_unix_ns();
                if existing.is_some_and(|l| l.entries.iter().any(|e| e.producer == self.producer && e.incarnation >= n)) {
                    return Err(Error::ConfigInvalid(format!(
                        "incarnation clock {n} is not above every incarnation of producer {} in the ledger; the clock went back",
                        self.producer
                    )));
                }
                Ok(n)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kakitome::config::parse;
    use kakitome::ledger::{LedgerEntry, Outcome};
    use std::path::Path;

    fn p(yaml: &str) -> Result<LoadConfig, Error> {
        parse(Path::new("load.yaml"), yaml)
    }

    #[test]
    fn empty_overlay_is_the_prescribed_default() {
        let c = p("{}").unwrap();
        assert_eq!(c, LoadConfig::default());
        assert_eq!(c.output, Output::Stdout);
    }

    #[test]
    fn full_nats_config_parses() {
        let c = p(r"
producer: 3
incarnation: {fixed: 2}
rate_per_s: 500
stop: {duration_s: 30}
ledger: /data/ledger.jsonl
planted_gap: {first: 10, last: 19}
output:
  nats:
    url: nats://127.0.0.1:4222
    subject: load.events
").unwrap();
        assert_eq!(c.incarnation, Incarnation::Fixed(2));
        assert_eq!(c.stop, Stop::DurationS(30));
        let Output::Nats(n) = c.output else { panic!("not nats") };
        assert_eq!(n.max_attempts, 3);
    }

    #[test]
    fn nats_user_and_password_files_go_together() {
        let base = "output: {nats: {url: 'nats://h:4222', subject: s";
        assert!(p(&format!("{base}, user_file: /u, password_file: /p}}}}")).is_ok());
        assert!(p(&format!("{base}, user_file: /u}}}}")).is_err());
        assert!(p(&format!("{base}, creds_file: /c, user_file: /u, password_file: /p}}}}")).is_err());
    }

    #[test]
    fn http_template_is_checked_at_load() {
        assert!(p("output: {http: {url: 'http://x/', body_template: '{\"a\":1}'}}").is_err());
        assert!(p("output: {http: {url: 'http://x/', body_template: '{\"m\":\"{{msg_id}}\",\"msg_id\":\"{{msg_id}}\"}'}}").is_ok());
        assert!(p("output: {http: {url: 'not a url'}}").is_err());
    }

    #[test]
    fn shape_batch_backfill_and_sinks_parse() {
        let c = p(r#"
shape:
  seed: 3
  length_jitter: 20
  variants:
    - {weight: 9, length: 600, fields: {action: read, status: '200'}}
    - {weight: 1, length: 800, fields: {action: write, status: '500'}}
  rate_quantiles: [{q: 0.0, value: 5}, {q: 0.5, value: 10}, {q: 1.0, value: 20}]
backfill: {from_unix_s: 1700000000, until_unix_s: 1700000060, density_per_s: 100, wall_rate_per_s: 5000}
output:
  http_sinks:
    - name: a
      url: 'http://a/'
      body_template: '{"msg_id":"{{msg_id}}","action":"{{field.action}}","status":{{field.status}},"time":"{{event_time_rfc3339_nanos}}"}'
      batch: {records: 50}
    - name: b
      url: 'http://b/'
      batch: {records: 10, format: json_array, linger_ms: 5}
"#).unwrap();
        assert_eq!(c.records(), Some(6_000));
        assert_eq!(c.backfill.unwrap().event_time_ns(150), 1_700_000_001_500_000_000);
        let Output::HttpSinks(hs) = &c.output else { panic!("not sinks") };
        assert_eq!(hs[0].batch, Some(Batch { records: 50, format: BatchFormat::Ndjson, linger_ms: 200 }));
        assert_eq!(hs[1].batch.unwrap().format, BatchFormat::JsonArray);
        assert_eq!(c.shape.unwrap().variants.len(), 2);
    }

    #[test]
    fn shape_batch_backfill_and_sinks_refusals() {
        let variants = "shape: {variants: [{weight: 1, length: 10, fields: {action: read}}]}\n";
        for y in [
            "output: {http: {url: 'http://x/', body_template: '{\"msg_id\":\"{{msg_id}}\",\"a\":\"{{field.action}}\"}'}}".to_owned(),
            format!("{variants}output: {{http: {{url: 'http://x/', body_template: '{{\"msg_id\":\"{{{{msg_id}}}}\",\"a\":\"{{{{field.other}}}}\"}}'}}}}"),
            "shape: {variants: [{weight: 1, length: 10, fields: {n: 'x'}}]}\noutput: {http: {url: 'http://x/', body_template: '{\"msg_id\":\"{{msg_id}}\",\"n\":{{field.n}}}'}}".to_owned(),
            "output: {http: {url: 'http://x/', batch: {records: 0}}}".to_owned(),
            "output: {http_sinks: []}".to_owned(),
            "output: {http_sinks: [{url: 'http://a/'}]}".to_owned(),
            "output: {http_sinks: [{name: a, url: 'http://a/'}, {name: a, url: 'http://b/'}]}".to_owned(),
            "backfill: {from_unix_s: 10, until_unix_s: 10, density_per_s: 1, wall_rate_per_s: 1}".to_owned(),
            "backfill: {from_unix_s: 10, until_unix_s: 20, density_per_s: 0, wall_rate_per_s: 1}".to_owned(),
            "backfill: {from_unix_s: 0, until_unix_s: 10, density_per_s: 1, wall_rate_per_s: 1}\nplanted_gap: {first: 5, last: 10}".to_owned(),
            "shape: {variants: [], extra: 1}".to_owned(),
        ] {
            assert!(p(&y).is_err(), "accepted: {y}");
        }
        assert!(p(&format!("{variants}output: {{http: {{url: 'http://x/', body_template: '{{\"msg_id\":\"{{{{msg_id}}}}\",\"a\":\"{{{{field.action}}}}\"}}'}}}}")).is_ok());
    }

    #[test]
    fn invalid_values_are_refused() {
        for y in [
            "rate_per_s: 0",
            "max_in_flight: 0",
            "stop: {count: 0}",
            "stop: {duration_s: 0}",
            "planted_gap: {first: 5, last: 4}",
            "stop: {count: 10}\nplanted_gap: {first: 5, last: 10}",
            "start_sequence: 5\nplanted_gap: {first: 1, last: 6}",
            "start_sequence: 18446744073709551615\nstop: {count: 2}",
            "payload_bytes: 99999999",
            "output: {nats: {url: '', subject: s}}",
            "output: {nats: {url: u, subject: s, max_attempts: 0}}",
            "outputs: stdout",
        ] {
            assert!(p(y).is_err(), "accepted: {y}");
        }
    }

    fn ledger_with(producer: u64, incarnation: u64) -> Ledger {
        let mut l = Ledger::default();
        l.entries.push(LedgerEntry {
            producer,
            incarnation,
            sequence: 0,
            outcome: Outcome::Acked,
            published_at: String::new(),
            acked_at: None,
            stream_seq: None,
            error: None,
            event_time_ns: None,
            sink: None,
        });
        l
    }

    #[test]
    fn incarnation_next_follows_the_ledger() {
        let c = p("producer: 1\nincarnation: next").unwrap();
        assert_eq!(c.resolve_incarnation(None).unwrap(), 0);
        assert_eq!(c.resolve_incarnation(Some(&ledger_with(1, 4))).unwrap(), 5);
        assert_eq!(c.resolve_incarnation(Some(&ledger_with(2, 4))).unwrap(), 0);
    }

    #[test]
    fn clock_incarnation_is_new_per_start_whatever_the_ledger() {
        let c = p("producer: 1\nincarnation: clock").unwrap();
        let a = c.resolve_incarnation(None).unwrap();
        let b = c.resolve_incarnation(Some(&ledger_with(1, a))).unwrap();
        assert!(b > a && a > 1_700_000_000_000_000_000, "{a} {b}");
        assert!(c.resolve_incarnation(Some(&ledger_with(1, u64::MAX))).is_err());
        assert!(c.resolve_incarnation(Some(&ledger_with(2, u64::MAX))).is_ok());
        let next = p("producer: 1\nincarnation: next").unwrap();
        assert_eq!(next.resolve_incarnation(None).unwrap(), 0, "a fresh ledger restarts next at 0: the P6 reuse");
        assert_eq!(p("producer: 1").unwrap().incarnation, Incarnation::Clock, "the default never reuses an id");
        assert_eq!((Incarnation::Clock.source(), Incarnation::Next.source(), Incarnation::Fixed(1).source()), ("process", "ledger", "fixed"));
    }

    #[test]
    fn fixed_incarnation_refuses_reuse() {
        let c = p("producer: 1\nincarnation: {fixed: 4}").unwrap();
        assert!(c.resolve_incarnation(Some(&ledger_with(1, 4))).is_err());
        assert_eq!(c.resolve_incarnation(Some(&ledger_with(1, 3))).unwrap(), 4);
        assert_eq!(c.resolve_incarnation(None).unwrap(), 4);
    }
}
