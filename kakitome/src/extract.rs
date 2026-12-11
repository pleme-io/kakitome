use serde_json::Value;
use vendaval::ledger::RecordKey;

use crate::MsgId;

const MAX_DEPTH: usize = 16;

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Extracted {
    pub keys: Vec<RecordKey>,
    pub rejected: u64,
}

impl Extracted {
    pub fn merge(&mut self, other: Extracted) {
        self.keys.extend(other.keys);
        self.rejected = self.rejected.saturating_add(other.rejected);
    }

    fn take(&mut self, v: &Value) {
        match extract_key(v) {
            Some(k) => self.keys.push(k),
            None => self.rejected = self.rejected.saturating_add(1),
        }
    }
}

#[must_use]
pub fn extract_key(v: &Value) -> Option<RecordKey> {
    walk(v, 0)
}

fn direct(m: &serde_json::Map<String, Value>) -> Option<RecordKey> {
    let n = |f: &str| m.get(f).and_then(Value::as_u64);
    if let (Some(p), Some(i), Some(s)) = (n("producer"), n("incarnation"), n("sequence")) {
        return Some(RecordKey::new(p, i, s));
    }
    ["event_id", "msg_id"]
        .iter()
        .find_map(|f| m.get(*f).and_then(Value::as_str).and_then(|s| s.parse::<MsgId>().ok()))
        .map(|id| id.0)
}

fn embedded(s: &str, depth: usize) -> Option<RecordKey> {
    let start = s.find('{')?;
    let v: Value = serde_json::from_str(s.get(start..)?.trim_end()).ok()?;
    walk(&v, depth + 1)
}

fn walk(v: &Value, depth: usize) -> Option<RecordKey> {
    if depth > MAX_DEPTH {
        return None;
    }
    match v {
        Value::Object(m) => direct(m).or_else(|| m.values().find_map(|x| walk(x, depth + 1))),
        Value::String(s) => embedded(s, depth),
        _ => None,
    }
}

#[must_use]
pub fn keys_in_line(line: &str) -> Extracted {
    let mut out = Extracted::default();
    let line = line.trim();
    if line.is_empty() {
        return out;
    }
    match serde_json::from_str::<Value>(line) {
        Ok(Value::Array(items)) => items.iter().for_each(|v| out.take(v)),
        Ok(v) => out.take(&v),
        Err(_) => match embedded(line, 0) {
            Some(k) => out.keys.push(k),
            None => out.rejected = 1,
        },
    }
    out
}

#[must_use]
pub fn keys_in_text(text: &str) -> Extracted {
    let trimmed = text.trim();
    if trimmed.starts_with('[') || trimmed.starts_with('{') {
        if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
            let mut out = Extracted::default();
            match v {
                Value::Array(items) => items.iter().for_each(|x| out.take(x)),
                other => out.take(&other),
            }
            return out;
        }
    }
    let mut out = Extracted::default();
    for line in text.lines() {
        out.merge(keys_in_line(line));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn direct_fields() {
        let v = json!({"producer": 1, "incarnation": 2, "sequence": 3, "pad": "x"});
        assert_eq!(extract_key(&v), Some(RecordKey::new(1, 2, 3)));
    }

    #[test]
    fn msg_id_field() {
        let v = json!({"msg_id": "4:5:6"});
        assert_eq!(extract_key(&v), Some(RecordKey::new(4, 5, 6)));
        let v = json!({"event_id": "7:8:9", "msg_id": "4:5:6"});
        assert_eq!(extract_key(&v), Some(RecordKey::new(7, 8, 9)));
        let v = json!({"event_id": "not-a-key", "msg_id": "4:5:6"});
        assert_eq!(extract_key(&v), Some(RecordKey::new(4, 5, 6)));
    }

    #[test]
    fn nested_object_and_string_wrapped_json() {
        let v = json!({"result": {"_raw": "{\"producer\":9,\"incarnation\":0,\"sequence\":11}"}});
        assert_eq!(extract_key(&v), Some(RecordKey::new(9, 0, 11)));
        let v = json!({"log": {"message": "2026-01-01T00:00:00Z host app: {\"msg_id\":\"1:1:1\"}"}});
        assert_eq!(extract_key(&v), Some(RecordKey::new(1, 1, 1)));
    }

    #[test]
    fn partial_fields_fall_through() {
        let v = json!({"producer": 1, "sequence": 3});
        assert_eq!(extract_key(&v), None);
        let v = json!({"producer": -1, "incarnation": 0, "sequence": 3});
        assert_eq!(extract_key(&v), None);
    }

    #[test]
    fn depth_is_bounded() {
        let mut v = json!({"producer": 1, "incarnation": 1, "sequence": 1});
        for _ in 0..40 {
            v = json!({ "x": v });
        }
        assert_eq!(extract_key(&v), None);
    }

    #[test]
    fn text_forms() {
        let ndjson = "{\"msg_id\":\"1:0:1\"}\n\n{\"msg_id\":\"1:0:2\"}\nnot json\n";
        let e = keys_in_text(ndjson);
        assert_eq!(e.keys, vec![RecordKey::new(1, 0, 1), RecordKey::new(1, 0, 2)]);
        assert_eq!(e.rejected, 1);

        let arr = "[{\"msg_id\":\"1:0:1\"},{\"msg_id\":\"1:0:1\"},{\"nope\":1}]";
        let e = keys_in_text(arr);
        assert_eq!(e.keys.len(), 2);
        assert_eq!(e.rejected, 1);

        let syslog = "<14>1 2026-01-01T00:00:00Z h app - - - {\"producer\":2,\"incarnation\":3,\"sequence\":4}";
        assert_eq!(keys_in_line(syslog).keys, vec![RecordKey::new(2, 3, 4)]);
    }
}
