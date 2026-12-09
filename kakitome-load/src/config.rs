use std::collections::BTreeMap;
use std::path::PathBuf;

use kakitome::config::Validate;
use kakitome::event::BodyTemplate;
use kakitome::ledger::Ledger;
use kakitome::{Error, SeqRange};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Incarnation {
    Next,
    Fixed(u64),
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpOutput {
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Output {
    Nats(NatsOutput),
    Http(HttpOutput),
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
            incarnation: Incarnation::Next,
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
        if let Some(g) = self.planted_gap {
            if SeqRange::new(g.first, g.last).is_none() {
                return bad("planted_gap.first must not exceed planted_gap.last");
            }
            if g.first < self.start_sequence {
                return bad("planted_gap starts before start_sequence");
            }
            if let Stop::Count(n) = self.stop {
                if g.last >= self.start_sequence.saturating_add(n) {
                    return bad("planted_gap ends after the last sequence the run sends");
                }
            }
        }
        match &self.output {
            Output::Nats(n) => {
                if n.subject.is_empty() || n.url.is_empty() {
                    return bad("output.nats needs url and subject");
                }
                if n.max_attempts == 0 || n.ack_timeout_ms == 0 {
                    return bad("output.nats max_attempts and ack_timeout_ms must be at least 1");
                }
            }
            Output::Http(h) => {
                if url::Url::parse(&h.url).is_err() {
                    return bad("output.http.url is not a URL");
                }
                if h.max_attempts == 0 || h.timeout_ms == 0 {
                    return bad("output.http max_attempts and timeout_ms must be at least 1");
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
    fn http_template_is_checked_at_load() {
        assert!(p("output: {http: {url: 'http://x/', body_template: '{\"a\":1}'}}").is_err());
        assert!(p("output: {http: {url: 'http://x/', body_template: '{\"m\":\"{{msg_id}}\",\"msg_id\":\"{{msg_id}}\"}'}}").is_ok());
        assert!(p("output: {http: {url: 'not a url'}}").is_err());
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
    fn fixed_incarnation_refuses_reuse() {
        let c = p("producer: 1\nincarnation: {fixed: 4}").unwrap();
        assert!(c.resolve_incarnation(Some(&ledger_with(1, 4))).is_err());
        assert_eq!(c.resolve_incarnation(Some(&ledger_with(1, 3))).unwrap(), 4);
        assert_eq!(c.resolve_incarnation(None).unwrap(), 4);
    }
}
