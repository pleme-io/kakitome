use std::path::{Path, PathBuf};

use kakitome::event::now_unix_ns;
use kakitome::{ReceivedKey, RecordKey};
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::ReceiveError;

enum Op {
    Append(Vec<RecordKey>, oneshot::Sender<Result<(), String>>),
    Snapshot(oneshot::Sender<Result<Vec<u8>, String>>),
}

#[derive(Clone)]
pub struct Store {
    tx: mpsc::Sender<Op>,
}

fn encode(keys: &[RecordKey], received_at_ns: u64) -> Result<Vec<u8>, serde_json::Error> {
    let mut out = Vec::with_capacity(keys.len() * 80);
    for k in keys {
        serde_json::to_writer(&mut out, &ReceivedKey::new(*k, received_at_ns))?;
        out.push(b'\n');
    }
    Ok(out)
}

async fn write(file: &mut File, keys: &[RecordKey]) -> Result<(), String> {
    let bytes = encode(keys, now_unix_ns()).map_err(|e| e.to_string())?;
    file.write_all(&bytes).await.map_err(|e| e.to_string())?;
    file.flush().await.map_err(|e| e.to_string())
}

async fn writer(path: PathBuf, mut file: File, mut rx: mpsc::Receiver<Op>) -> Result<(), ReceiveError> {
    while let Some(op) = rx.recv().await {
        match op {
            Op::Append(keys, done) => {
                let _ = done.send(write(&mut file, &keys).await);
            }
            Op::Snapshot(done) => {
                let _ = done.send(tokio::fs::read(&path).await.map_err(|e| e.to_string()));
            }
        }
    }
    file.sync_all().await.map_err(|source| {
        ReceiveError::Core(kakitome::Error::Write {
            path: path.clone(),
            source,
        })
    })
}

impl Store {
    pub fn open(path: &Path) -> Result<(Self, JoinHandle<Result<(), ReceiveError>>), ReceiveError> {
        let werr = |source| {
            ReceiveError::Core(kakitome::Error::Write {
                path: path.to_path_buf(),
                source,
            })
        };
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(werr)?;
        }
        let std_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(werr)?;
        let file = File::from_std(std_file);
        let (tx, rx) = mpsc::channel(1024);
        let handle = tokio::spawn(writer(path.to_path_buf(), file, rx));
        Ok((Self { tx }, handle))
    }

    pub async fn append(&self, keys: Vec<RecordKey>) -> Result<(), ReceiveError> {
        if keys.is_empty() {
            return Ok(());
        }
        let (done, wait) = oneshot::channel();
        self.tx
            .send(Op::Append(keys, done))
            .await
            .map_err(|_| ReceiveError::StoreClosed)?;
        wait.await
            .map_err(|_| ReceiveError::StoreClosed)?
            .map_err(|e| ReceiveError::Serve(std::io::Error::other(e)))
    }

    pub async fn snapshot(&self) -> Result<Vec<u8>, ReceiveError> {
        let (done, wait) = oneshot::channel();
        self.tx
            .send(Op::Snapshot(done))
            .await
            .map_err(|_| ReceiveError::StoreClosed)?;
        wait.await
            .map_err(|_| ReceiveError::StoreClosed)?
            .map_err(|e| ReceiveError::Serve(std::io::Error::other(e)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kakitome::extract::keys_in_text;

    #[tokio::test]
    async fn appends_survive_and_snapshot_reads_them() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("rx/received.jsonl");
        let (s, h) = Store::open(&p).unwrap();
        s.append(vec![RecordKey::new(1, 0, 0), RecordKey::new(1, 0, 1)]).await.unwrap();
        s.append(vec![]).await.unwrap();
        s.append(vec![RecordKey::new(1, 0, 1)]).await.unwrap();
        let snap = s.snapshot().await.unwrap();
        let e = keys_in_text(std::str::from_utf8(&snap).unwrap());
        assert_eq!(e.keys.len(), 3);
        assert_eq!(e.rejected, 0);
        let r = kakitome::key::received_in_text(std::str::from_utf8(&snap).unwrap());
        assert_eq!(r.len(), 3);
        assert!(r.iter().all(|k| k.received_at_ns > 1_600_000_000_000_000_000));
        drop(s);
        h.await.unwrap().unwrap();
        let (s2, h2) = Store::open(&p).unwrap();
        s2.append(vec![RecordKey::new(2, 0, 0)]).await.unwrap();
        drop(s2);
        h2.await.unwrap().unwrap();
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(keys_in_text(&text).keys.len(), 4);
    }
}
