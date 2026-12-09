use std::path::PathBuf;

use kakitome::Error;
use kakitome::config::Validate;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listen {
    pub listen: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReceiveConfig {
    pub http: Listen,
    pub tcp: Option<Listen>,
    pub output: PathBuf,
}

impl Default for ReceiveConfig {
    fn default() -> Self {
        <Self as shikumi::TieredConfig>::prescribed_default()
    }
}

impl shikumi::TieredConfig for ReceiveConfig {
    fn bare() -> Self {
        Self {
            http: Listen {
                listen: "127.0.0.1:0".into(),
            },
            tcp: None,
            output: PathBuf::from("received.jsonl"),
        }
    }

    fn prescribed_default() -> Self {
        Self {
            http: Listen {
                listen: "0.0.0.0:8080".into(),
            },
            ..Self::bare()
        }
    }
}

impl Validate for ReceiveConfig {
    fn validate(&self) -> Result<(), Error> {
        let addr_ok = |s: &str| s.parse::<std::net::SocketAddr>().is_ok();
        if !addr_ok(&self.http.listen) {
            return Err(Error::ConfigInvalid("http.listen is not host:port".into()));
        }
        if self.tcp.as_ref().is_some_and(|t| !addr_ok(&t.listen)) {
            return Err(Error::ConfigInvalid("tcp.listen is not host:port".into()));
        }
        if self.output.as_os_str().is_empty() {
            return Err(Error::ConfigInvalid("output must name a file".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kakitome::config::parse;
    use std::path::Path;

    fn p(y: &str) -> Result<ReceiveConfig, Error> {
        parse(Path::new("r.yaml"), y)
    }

    #[test]
    fn defaults_and_overlay() {
        assert_eq!(p("{}").unwrap(), ReceiveConfig::default());
        let c = p("tcp: {listen: '0.0.0.0:5514'}\noutput: /data/rx.jsonl").unwrap();
        assert_eq!(c.tcp.unwrap().listen, "0.0.0.0:5514");
    }

    #[test]
    fn refusals() {
        for y in ["http: {listen: nope}", "tcp: {listen: ':x'}", "output: ''", "extra: 1"] {
            assert!(p(y).is_err(), "accepted {y}");
        }
    }
}
