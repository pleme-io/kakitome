use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use vendaval::ledger::RecordKey;

use crate::extract::extract_key;
use crate::{Error, MsgId};

pub fn now_rfc3339() -> Result<String, Error> {
    Ok(OffsetDateTime::now_utc().format(&Rfc3339)?)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub producer: u64,
    pub incarnation: u64,
    pub sequence: u64,
    pub msg_id: String,
    pub sent_at: String,
    pub pad: String,
}

impl Event {
    #[must_use]
    pub fn new(key: RecordKey, sent_at: String, payload_bytes: usize) -> Self {
        let mut e = Self {
            producer: key.producer,
            incarnation: key.incarnation,
            sequence: key.sequence,
            msg_id: MsgId(key).to_string(),
            sent_at,
            pad: String::new(),
        };
        let base = serde_json::to_vec(&e).map_or(0, |v| v.len());
        e.pad = "x".repeat(payload_bytes.saturating_sub(base));
        e
    }

    pub fn to_json(&self) -> Result<Vec<u8>, Error> {
        Ok(serde_json::to_vec(self)?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BodyTemplate(String);

const PROBE: RecordKey = RecordKey::new(11, 22, 33);

impl BodyTemplate {
    pub fn new(text: impl Into<String>) -> Result<Self, Error> {
        let t = Self(text.into());
        let probe = t.render(&Event::new(PROBE, "2026-01-01T00:00:00Z".into(), 0));
        let v: serde_json::Value =
            serde_json::from_str(&probe).map_err(|e| Error::Template(e.to_string()))?;
        match extract_key(&v) {
            Some(k) if k == PROBE => Ok(t),
            Some(_) => Err(Error::Template("the rendered key is not the event's key".into())),
            None => Err(Error::Template("no producer/incarnation/sequence or msg_id in the rendered body".into())),
        }
    }

    #[must_use]
    pub fn render(&self, e: &Event) -> String {
        self.0
            .replace("{{producer}}", &e.producer.to_string())
            .replace("{{incarnation}}", &e.incarnation.to_string())
            .replace("{{sequence}}", &e.sequence.to_string())
            .replace("{{msg_id}}", &e.msg_id)
            .replace("{{sent_at}}", &e.sent_at)
            .replace("{{pad}}", &e.pad)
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
    fn templates_without_key_or_json_are_refused() {
        assert!(BodyTemplate::new("{\"hello\":1}").is_err());
        assert!(BodyTemplate::new("not json {{msg_id}}").is_err());
        assert!(BodyTemplate::new("{\"producer\":1,\"incarnation\":1,\"sequence\":{{sequence}}}").is_err());
        assert!(serde_json::from_str::<BodyTemplate>("\"{}\"").is_err());
    }
}
