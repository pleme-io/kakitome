use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use vendaval::ledger::RecordKey;

use crate::extract::extract_key;
use crate::{Error, MsgId};

pub fn now_rfc3339() -> Result<String, Error> {
    Ok(OffsetDateTime::now_utc().format(&Rfc3339)?)
}

#[must_use]
pub fn now_unix_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

#[must_use]
pub fn rfc3339_nanos(unix_ns: u64) -> String {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(unix_ns)).map_or_else(
        |_| String::new(),
        |t| {
            format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
                t.year(),
                u8::from(t.month()),
                t.day(),
                t.hour(),
                t.minute(),
                t.second(),
                t.nanosecond()
            )
        },
    )
}

pub const RESERVED_FIELDS: [&str; 6] = ["producer", "incarnation", "sequence", "msg_id", "sent_at", "pad"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub producer: u64,
    pub incarnation: u64,
    pub sequence: u64,
    pub msg_id: String,
    pub sent_at: String,
    #[serde(flatten)]
    pub fields: BTreeMap<String, String>,
    pub pad: String,
    #[serde(skip)]
    pub event_time_ns: u64,
}

impl Event {
    #[must_use]
    pub fn new(key: RecordKey, sent_at: String, payload_bytes: usize) -> Self {
        Self::shaped(key, sent_at, BTreeMap::new(), payload_bytes)
    }

    #[must_use]
    pub fn shaped(
        key: RecordKey,
        sent_at: String,
        fields: BTreeMap<String, String>,
        payload_bytes: usize,
    ) -> Self {
        let mut e = Self {
            producer: key.producer,
            incarnation: key.incarnation,
            sequence: key.sequence,
            msg_id: MsgId(key).to_string(),
            sent_at,
            fields,
            pad: String::new(),
            event_time_ns: 0,
        };
        let base = serde_json::to_vec(&e).map_or(0, |v| v.len());
        e.pad = "x".repeat(payload_bytes.saturating_sub(base));
        e
    }

    #[must_use]
    pub const fn at(mut self, event_time_ns: u64) -> Self {
        self.event_time_ns = event_time_ns;
        self
    }

    #[must_use]
    pub const fn key(&self) -> RecordKey {
        RecordKey::new(self.producer, self.incarnation, self.sequence)
    }

    pub fn to_json(&self) -> Result<Vec<u8>, Error> {
        Ok(serde_json::to_vec(self)?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BodyTemplate(String);

const PROBE: RecordKey = RecordKey::new(11, 22, 33);

const FIELD_OPEN: &str = "{{field.";

impl BodyTemplate {
    pub fn new(text: impl Into<String>) -> Result<Self, Error> {
        let t = Self(text.into());
        let neutral = t.fields().into_iter().map(|f| (f, "0".to_owned())).collect();
        t.check_with(&neutral)?;
        Ok(t)
    }

    #[must_use]
    pub fn fields(&self) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let mut rest = self.0.as_str();
        while let Some(at) = rest.find(FIELD_OPEN) {
            rest = &rest[at + FIELD_OPEN.len()..];
            if let Some(end) = rest.find("}}") {
                out.insert(rest[..end].to_owned());
                rest = &rest[end + 2..];
            }
        }
        out
    }

    pub fn check_with(&self, fields: &BTreeMap<String, String>) -> Result<(), Error> {
        let probe = Event::shaped(PROBE, "2026-01-01T00:00:00Z".into(), fields.clone(), 0);
        let v: serde_json::Value =
            serde_json::from_str(&self.render(&probe)).map_err(|e| Error::Template(e.to_string()))?;
        match extract_key(&v) {
            Some(k) if k == PROBE => Ok(()),
            Some(_) => Err(Error::Template("the rendered key is not the event's key".into())),
            None => Err(Error::Template("no producer/incarnation/sequence or msg_id in the rendered body".into())),
        }
    }

    #[must_use]
    pub fn render(&self, e: &Event) -> String {
        let mut out = self
            .0
            .replace("{{producer}}", &e.producer.to_string())
            .replace("{{incarnation}}", &e.incarnation.to_string())
            .replace("{{sequence}}", &e.sequence.to_string())
            .replace("{{msg_id}}", &e.msg_id)
            .replace("{{sent_at}}", &e.sent_at)
            .replace("{{pad}}", &e.pad)
            .replace("{{event_time_unix_nanos}}", &e.event_time_ns.to_string())
            .replace("{{event_time_rfc3339_nanos}}", &rfc3339_nanos(e.event_time_ns));
        for (name, value) in &e.fields {
            out = out.replace(&format!("{FIELD_OPEN}{name}}}}}"), value);
        }
        out
    }
}

impl Default for BodyTemplate {
    fn default() -> Self {
        Self("{\"producer\":{{producer}},\"incarnation\":{{incarnation}},\"sequence\":{{sequence}},\"msg_id\":\"{{msg_id}}\",\"sent_at\":\"{{sent_at}}\",\"pad\":\"{{pad}}\"}".into())
    }
}

impl TryFrom<String> for BodyTemplate {
    type Error = Error;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::new(s)
    }
}

impl From<BodyTemplate> for String {
    fn from(t: BodyTemplate) -> Self {
        t.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_pads_to_size() {
        let e = Event::new(RecordKey::new(1, 2, 3), "t".into(), 512);
        assert_eq!(e.to_json().unwrap().len(), 512);
        assert_eq!(e.msg_id, "1:2:3");
        let small = Event::new(RecordKey::new(1, 2, 3), "t".into(), 1);
        assert!(small.pad.is_empty());
    }

    #[test]
    fn event_carries_its_key() {
        let e = Event::new(RecordKey::new(5, 6, 7), "t".into(), 64);
        let v: serde_json::Value = serde_json::from_slice(&e.to_json().unwrap()).unwrap();
        assert_eq!(extract_key(&v), Some(RecordKey::new(5, 6, 7)));
    }

    #[test]
    fn default_template_is_valid() {
        let t = BodyTemplate::new(String::from(BodyTemplate::default())).unwrap();
        let e = Event::new(RecordKey::new(1, 0, 9), "t".into(), 0);
        let v: serde_json::Value = serde_json::from_str(&t.render(&e)).unwrap();
        assert_eq!(extract_key(&v), Some(RecordKey::new(1, 0, 9)));
    }

    #[test]
    fn nested_template_is_valid() {
        let t = BodyTemplate::new("{\"event\":{\"id\":\"{{msg_id}}\",\"msg_id\":\"{{msg_id}}\"},\"sourcetype\":\"load\"}").unwrap();
        let e = Event::new(RecordKey::new(2, 0, 4), "t".into(), 0);
        assert!(t.render(&e).contains("2:0:4"));
    }

    #[test]
    fn shaped_event_carries_fields_and_pads_to_target() {
        let fields = BTreeMap::from([("action".to_owned(), "read".to_owned())]);
        let e = Event::shaped(RecordKey::new(1, 0, 3), "t".into(), fields, 300).at(7);
        let json = e.to_json().unwrap();
        assert_eq!(json.len(), 300);
        let v: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(v["action"], "read");
        assert!(v.get("event_time_ns").is_none());
        assert_eq!(e.event_time_ns, 7);
    }

    #[test]
    fn template_renders_fields_and_event_time() {
        let t = BodyTemplate::new(
            "{\"msg_id\":\"{{msg_id}}\",\"a\":\"{{field.action}}\",\"s\":{{field.status}},\"t\":\"{{event_time_rfc3339_nanos}}\",\"n\":{{event_time_unix_nanos}}}",
        )
        .unwrap();
        assert_eq!(
            t.fields(),
            BTreeSet::from(["action".to_owned(), "status".to_owned()])
        );
        let fields = BTreeMap::from([
            ("action".to_owned(), "read".to_owned()),
            ("status".to_owned(), "404".to_owned()),
        ]);
        let e = Event::shaped(RecordKey::new(1, 0, 3), "t".into(), fields, 0).at(1_700_000_000_000_000_042);
        let v: serde_json::Value = serde_json::from_str(&t.render(&e)).unwrap();
        assert_eq!(v["a"], "read");
        assert_eq!(v["s"], 404);
        assert_eq!(v["t"], "2023-11-14T22:13:20.000000042Z");
        assert_eq!(v["n"], 1_700_000_000_000_000_042u64);
        let broken = BTreeMap::from([("action".to_owned(), "\"".to_owned()), ("status".to_owned(), "1".to_owned())]);
        assert!(t.check_with(&broken).is_err());
    }

    #[test]
    fn templates_without_key_or_json_are_refused() {
        assert!(BodyTemplate::new("{\"hello\":1}").is_err());
        assert!(BodyTemplate::new("not json {{msg_id}}").is_err());
        assert!(BodyTemplate::new("{\"producer\":1,\"incarnation\":1,\"sequence\":{{sequence}}}").is_err());
        assert!(serde_json::from_str::<BodyTemplate>("\"{}\"").is_err());
    }
}
