use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("`{0}` is not a message id (producer:incarnation:sequence)")]
    MsgId(String),
    #[error("`{0}` is not a gap (producer/incarnation/sequence or producer/incarnation/first-last)")]
    Gap(String),
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("{path}:{line}: not a ledger entry: {source}")]
    LedgerLine {
        path: PathBuf,
        line: usize,
        source: serde_json::Error,
    },
    #[error("config {path} is malformed: {source}")]
    ConfigMalformed {
        path: PathBuf,
        source: serde_yaml::Error,
    },
    #[error("config {path} does not fit the schema: {source}")]
    ConfigShape {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("config is invalid: {0}")]
    ConfigInvalid(String),
    #[error("body template does not render to JSON carrying the record key: {0}")]
    Template(String),
    #[error("cannot encode JSON: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("clock cannot be formatted: {0}")]
    Clock(#[from] time::error::Format),
}
