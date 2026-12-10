use core::fmt;
use core::str::FromStr;

use serde::{Deserialize, Serialize};
use vendaval::ledger::{RecordKey, SeqRange, StreamId};

use crate::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyRecord {
    pub producer: u64,
    pub incarnation: u64,
    pub sequence: u64,
}

impl From<RecordKey> for KeyRecord {
    fn from(k: RecordKey) -> Self {
        Self {
            producer: k.producer,
            incarnation: k.incarnation,
            sequence: k.sequence,
        }
    }
}

impl From<KeyRecord> for RecordKey {
    fn from(k: KeyRecord) -> Self {
        RecordKey::new(k.producer, k.incarnation, k.sequence)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceivedKey {
    pub producer: u64,
    pub incarnation: u64,
    pub sequence: u64,
    pub received_at_ns: u64,
}

impl ReceivedKey {
    #[must_use]
    pub const fn new(k: RecordKey, received_at_ns: u64) -> Self {
        Self {
            producer: k.producer,
            incarnation: k.incarnation,
            sequence: k.sequence,
            received_at_ns,
        }
    }

    #[must_use]
    pub const fn key(&self) -> RecordKey {
        RecordKey::new(self.producer, self.incarnation, self.sequence)
    }
}

#[must_use]
pub fn received_in_text(text: &str) -> Vec<ReceivedKey> {
    text.lines()
        .filter_map(|l| serde_json::from_str::<ReceivedKey>(l.trim()).ok())
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MsgId(pub RecordKey);

impl fmt::Display for MsgId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:{}",
            self.0.producer, self.0.incarnation, self.0.sequence
        )
    }
}

fn numbers<const N: usize>(s: &str, sep: char) -> Option<[u64; N]> {
    let mut out = [0u64; N];
    let mut parts = s.split(sep);
    for slot in &mut out {
        let p = parts.next()?;
        if p.is_empty() || !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *slot = p.parse().ok()?;
    }
    parts.next().is_none().then_some(out)
}

impl FromStr for MsgId {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        numbers::<3>(s, ':')
            .map(|[p, i, q]| MsgId(RecordKey::new(p, i, q)))
            .ok_or_else(|| Error::MsgId(s.to_owned()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GapSpec {
    pub stream: StreamId,
    pub range: SeqRange,
}

impl GapSpec {
    #[must_use]
    pub fn contains(&self, k: RecordKey) -> bool {
        k.stream() == self.stream && self.range.first <= k.sequence && k.sequence <= self.range.last
    }

    pub fn keys(&self) -> impl Iterator<Item = RecordKey> + '_ {
        (self.range.first..=self.range.last)
            .map(|s| RecordKey::new(self.stream.producer, self.stream.incarnation, s))
    }
}

impl fmt::Display for GapSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{}/{}-{}",
            self.stream.producer, self.stream.incarnation, self.range.first, self.range.last
        )
    }
}

impl FromStr for GapSpec {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || Error::Gap(s.to_owned());
        let (head, tail) = s.rsplit_once('/').ok_or_else(bad)?;
        let [producer, incarnation] = numbers::<2>(head, '/').ok_or_else(bad)?;
        let (first, last) = match tail.split_once('-') {
            Some((a, b)) => (
                numbers::<1>(a, '-').ok_or_else(bad)?[0],
                numbers::<1>(b, '-').ok_or_else(bad)?[0],
            ),
            None => {
                let [n] = numbers::<1>(tail, '-').ok_or_else(bad)?;
                (n, n)
            }
        };
        let range = SeqRange::new(first, last).ok_or_else(bad)?;
        Ok(GapSpec {
            stream: StreamId::new(producer, incarnation),
            range,
        })
    }
}

impl Serialize for GapSpec {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for GapSpec {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn msg_id_round_trips() {
        let id = MsgId(RecordKey::new(7, 2, 9001));
        assert_eq!(id.to_string(), "7:2:9001");
        assert_eq!("7:2:9001".parse::<MsgId>().unwrap(), id);
    }

    #[test]
    fn msg_id_refuses_malformed() {
        for bad in ["", "1:2", "1:2:3:4", "a:2:3", "1::3", "-1:2:3", "1:2:+3", " 1:2:3"] {
            assert!(bad.parse::<MsgId>().is_err(), "{bad} parsed");
        }
    }

    #[test]
    fn gap_parses_single_and_range() {
        let g: GapSpec = "1/0/42".parse().unwrap();
        assert_eq!(g.range, SeqRange::single(42));
        let g: GapSpec = "3/4/10-19".parse().unwrap();
        assert_eq!(g.stream, StreamId::new(3, 4));
        assert_eq!(g.range.len(), 10);
        assert_eq!(g.keys().count(), 10);
        assert_eq!(g.to_string(), "3/4/10-19");
    }

    #[test]
    fn gap_refuses_inverted_and_malformed() {
        for bad in ["1/0/9-3", "1/0", "1/0/x", "1/0/1-", "1/0/0/1", "/0/1"] {
            assert!(bad.parse::<GapSpec>().is_err(), "{bad} parsed");
        }
    }

    #[test]
    fn gap_contains_is_inclusive() {
        let g: GapSpec = "1/0/5-7".parse().unwrap();
        assert!(!g.contains(RecordKey::new(1, 0, 4)));
        assert!(g.contains(RecordKey::new(1, 0, 5)));
        assert!(g.contains(RecordKey::new(1, 0, 7)));
        assert!(!g.contains(RecordKey::new(1, 0, 8)));
        assert!(!g.contains(RecordKey::new(1, 1, 6)));
        assert!(!g.contains(RecordKey::new(2, 0, 6)));
    }

    #[test]
    fn received_lines_carry_their_receive_time() {
        let text = "{\"producer\":1,\"incarnation\":0,\"sequence\":2,\"received_at_ns\":9}\n{\"producer\":1,\"incarnation\":0,\"sequence\":3}\n";
        let r = received_in_text(text);
        assert_eq!(r, vec![ReceivedKey::new(RecordKey::new(1, 0, 2), 9)]);
        assert_eq!(r[0].key(), RecordKey::new(1, 0, 2));
    }

    #[test]
    fn gap_serde_is_text() {
        let g: GapSpec = serde_json::from_str("\"2/1/3-4\"").unwrap();
        assert_eq!(serde_json::to_string(&g).unwrap(), "\"2/1/3-4\"");
    }
}
