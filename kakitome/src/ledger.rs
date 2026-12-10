use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use vendaval::ledger::RecordKey;

use crate::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Acked,
    Unacked,
    Planted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerEntry {
    pub producer: u64,
    pub incarnation: u64,
    pub sequence: u64,
    pub outcome: Outcome,
    pub published_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acked_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_time_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink: Option<String>,
}

impl LedgerEntry {
    #[must_use]
    pub const fn key(&self) -> RecordKey {
        RecordKey::new(self.producer, self.incarnation, self.sequence)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seal {
    pub acked: u64,
    pub unacked: u64,
    pub planted: u64,
}

impl Seal {
    pub fn count(&mut self, o: Outcome) {
        let slot = match o {
            Outcome::Acked => &mut self.acked,
            Outcome::Unacked => &mut self.unacked,
            Outcome::Planted => &mut self.planted,
        };
        *slot = slot.saturating_add(1);
    }
}

#[must_use]
pub fn seal_path(ledger: &Path) -> PathBuf {
    let mut s = ledger.as_os_str().to_owned();
    s.push(".sealed");
    PathBuf::from(s)
}

pub struct LedgerWriter {
    path: PathBuf,
    out: BufWriter<File>,
    seal: Seal,
}

impl LedgerWriter {
    pub fn open(path: &Path) -> Result<Self, Error> {
        let werr = |source| Error::Write {
            path: path.to_path_buf(),
            source,
        };
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(werr)?;
        }
        match std::fs::remove_file(seal_path(path)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(werr(e)),
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(werr)?;
        Ok(Self {
            path: path.to_path_buf(),
            out: BufWriter::new(file),
            seal: Seal::default(),
        })
    }

    pub fn append(&mut self, e: &LedgerEntry) -> Result<(), Error> {
        let werr = |source| Error::Write {
            path: self.path.clone(),
            source,
        };
        serde_json::to_writer(&mut self.out, e)?;
        self.out.write_all(b"\n").map_err(werr)?;
        self.seal.count(e.outcome);
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), Error> {
        self.out.flush().map_err(|source| Error::Write {
            path: self.path.clone(),
            source,
        })
    }

    #[must_use]
    pub const fn counts(&self) -> Seal {
        self.seal
    }

    pub fn seal(mut self) -> Result<Seal, Error> {
        self.flush()?;
        let werr = |source| Error::Write {
            path: self.path.clone(),
            source,
        };
        self.out.get_ref().sync_all().map_err(werr)?;
        let whole = Ledger::read(&self.path)?.counts();
        let marker = seal_path(&self.path);
        let body = serde_json::to_vec(&whole)?;
        std::fs::write(&marker, body).map_err(|source| Error::Write {
            path: marker.clone(),
            source,
        })?;
        Ok(whole)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Ledger {
    pub entries: Vec<LedgerEntry>,
    pub torn_tail: bool,
    pub sealed: Option<Seal>,
}

impl Ledger {
    pub fn read(path: &Path) -> Result<Self, Error> {
        let text = std::fs::read_to_string(path).map_err(|source| Error::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let mut ledger = Self::parse(path, &text)?;
        let marker = seal_path(path);
        ledger.sealed = match std::fs::read(&marker) {
            Ok(bytes) => Some(serde_json::from_slice(&bytes).map_err(|source| {
                Error::LedgerLine {
                    path: marker.clone(),
                    line: 1,
                    source,
                }
            })?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(source) => {
                return Err(Error::Read {
                    path: marker,
                    source,
                });
            }
        };
        Ok(ledger)
    }

    pub fn parse(path: &Path, text: &str) -> Result<Self, Error> {
        let complete = text.ends_with('\n') || text.is_empty();
        let lines: Vec<&str> = text.lines().collect();
        let last = lines.len();
        let mut entries = Vec::with_capacity(last);
        let mut torn_tail = false;
        for (n, line) in lines.iter().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            match serde_json::from_str::<LedgerEntry>(line) {
                Ok(e) => entries.push(e),
                Err(_) if !complete && n + 1 == last => torn_tail = true,
                Err(source) => {
                    return Err(Error::LedgerLine {
                        path: path.to_path_buf(),
                        line: n + 1,
                        source,
                    });
                }
            }
        }
        Ok(Self {
            entries,
            torn_tail,
            sealed: None,
        })
    }

    pub fn with(&self, o: Outcome) -> impl Iterator<Item = &LedgerEntry> {
        self.entries.iter().filter(move |e| e.outcome == o)
    }

    #[must_use]
    pub fn max_incarnation(&self, producer: u64) -> Option<u64> {
        self.entries
            .iter()
            .filter(|e| e.producer == producer)
            .map(|e| e.incarnation)
            .max()
    }

    #[must_use]
    pub fn counts(&self) -> Seal {
        let mut s = Seal::default();
        self.entries.iter().for_each(|e| s.count(e.outcome));
        s
    }

    #[must_use]
    pub fn seal_agrees(&self) -> bool {
        self.sealed.is_some_and(|s| s == self.counts())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(seq: u64, outcome: Outcome) -> LedgerEntry {
        LedgerEntry {
            producer: 1,
            incarnation: 0,
            sequence: seq,
            outcome,
            published_at: "2026-01-01T00:00:00Z".into(),
            acked_at: None,
            stream_seq: Some(seq + 100),
            error: None,
            event_time_ns: None,
            sink: None,
        }
    }

    #[test]
    fn event_time_and_sink_round_trip_and_old_lines_still_parse() {
        let mut e = entry(4, Outcome::Acked);
        e.event_time_ns = Some(1_700_000_000_000_000_001);
        e.sink = Some("a".into());
        let line = serde_json::to_string(&e).unwrap();
        assert!(line.contains("\"event_time_ns\":1700000000000000001"), "{line}");
        let l = Ledger::parse(Path::new("x"), &format!("{line}\n")).unwrap();
        assert_eq!(l.entries[0], e);
        let old = "{\"producer\":1,\"incarnation\":0,\"sequence\":1,\"outcome\":\"acked\",\"published_at\":\"t\"}\n";
        assert_eq!(Ledger::parse(Path::new("x"), old).unwrap().entries[0].event_time_ns, None);
    }

    #[test]
    fn write_seal_read() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("sub/ledger.jsonl");
        let mut w = LedgerWriter::open(&p).unwrap();
        w.append(&entry(0, Outcome::Acked)).unwrap();
        w.append(&entry(1, Outcome::Planted)).unwrap();
        w.append(&entry(2, Outcome::Unacked)).unwrap();
        let seal = w.seal().unwrap();
        assert_eq!(seal, Seal { acked: 1, unacked: 1, planted: 1 });
        let l = Ledger::read(&p).unwrap();
        assert_eq!(l.entries.len(), 3);
        assert_eq!(l.sealed, Some(seal));
        assert!(l.seal_agrees());
        assert_eq!(l.with(Outcome::Acked).count(), 1);
        assert_eq!(l.max_incarnation(1), Some(0));
        assert_eq!(l.max_incarnation(2), None);
    }

    #[test]
    fn the_seal_counts_the_whole_file_across_runs() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("l.jsonl");
        let mut w = LedgerWriter::open(&p).unwrap();
        w.append(&entry(0, Outcome::Acked)).unwrap();
        w.seal().unwrap();
        let mut w = LedgerWriter::open(&p).unwrap();
        w.append(&entry(1, Outcome::Acked)).unwrap();
        assert_eq!(w.counts().acked, 1);
        assert_eq!(w.seal().unwrap().acked, 2);
        assert!(Ledger::read(&p).unwrap().seal_agrees());
    }

    #[test]
    fn reopening_unseals() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("l.jsonl");
        LedgerWriter::open(&p).unwrap().seal().unwrap();
        assert!(seal_path(&p).exists());
        let w = LedgerWriter::open(&p).unwrap();
        assert!(!seal_path(&p).exists());
        drop(w);
        assert_eq!(Ledger::read(&p).unwrap().sealed, None);
    }

    #[test]
    fn torn_tail_is_tolerated_only_at_the_end() {
        let p = Path::new("x");
        let good = serde_json::to_string(&entry(0, Outcome::Acked)).unwrap();
        let torn = format!("{good}\n{{\"producer\":1,\"inc");
        let l = Ledger::parse(p, &torn).unwrap();
        assert!(l.torn_tail);
        assert_eq!(l.entries.len(), 1);
        let middle = format!("{{\"producer\":1\n{good}\n");
        assert!(matches!(
            Ledger::parse(p, &middle),
            Err(Error::LedgerLine { line: 1, .. })
        ));
    }

    #[test]
    fn seal_disagreement_is_visible() {
        let mut l = Ledger::parse(Path::new("x"), "").unwrap();
        l.entries.push(entry(0, Outcome::Acked));
        l.sealed = Some(Seal::default());
        assert!(!l.seal_agrees());
    }
}
