pub mod config;
pub mod run;
pub mod shape;
pub mod transport;

use std::path::Path;
use std::time::Duration;

use kakitome::ledger::{Ledger, LedgerWriter};
use tsunagu::ShutdownController;

use crate::config::{LoadConfig, Output};
use crate::run::Summary;

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error(transparent)]
    Core(#[from] kakitome::Error),
    #[error("cannot connect: {0}")]
    Connect(String),
    #[error("header `{0}` is not a valid HTTP header")]
    Header(String),
}

pub fn existing_ledger(path: &Path) -> Result<Option<Ledger>, LoadError> {
    if path.exists() {
        Ok(Some(Ledger::read(path)?))
    } else {
        Ok(None)
    }
}

pub async fn execute(cfg: &LoadConfig, shutdown: &ShutdownController) -> Result<Summary, LoadError> {
    let incarnation = cfg.resolve_incarnation(existing_ledger(&cfg.ledger)?.as_ref())?;
    let mut ledger = LedgerWriter::open(&cfg.ledger)?;
    let summary = match &cfg.output {
        Output::Nats(n) => {
            let t = transport::Nats::connect(n, &cfg.nats_client, cfg.producer).await?.declaring(n, cfg.incarnation);
            run::run(cfg, incarnation, &t, &mut ledger, shutdown.token()).await?
        }
        Output::Http(h) => {
            let t = transport::Http::new(h)?;
            run::run(cfg, incarnation, &t, &mut ledger, shutdown.token()).await?
        }
        Output::HttpSinks(hs) => {
            let t = transport::Fanout::new(hs)?;
            run::run(cfg, incarnation, &t, &mut ledger, shutdown.token()).await?
        }
        Output::Stdout => {
            let t = transport::Lines::new(tokio::io::stdout());
            run::run(cfg, incarnation, &t, &mut ledger, shutdown.token()).await?
        }
    };
    ledger.seal()?;
    Ok(summary)
}

pub async fn linger(cfg: &LoadConfig, shutdown: &ShutdownController) {
    if cfg.linger_s == 0 {
        return;
    }
    let mut token = shutdown.token();
    tokio::select! {
        () = token.wait_ref() => {}
        () = tokio::time::sleep(Duration::from_secs(cfg.linger_s)) => {}
    }
}
