use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use shikumi::TieredConfig;

use crate::Error;

pub trait Validate {
    fn validate(&self) -> Result<(), Error>;
}

pub fn parse<T>(path: &Path, text: &str) -> Result<T, Error>
where
    T: TieredConfig + DeserializeOwned + Validate,
{
    let tree: serde_json::Value =
        serde_yaml::from_str(text).map_err(|source| Error::ConfigMalformed {
            path: path.to_path_buf(),
            source,
        })?;
    let overlay = T::deserialize(tree).map_err(|source| Error::ConfigShape {
        path: path.to_path_buf(),
        source,
    })?;
    let folded = overlay.extend(&T::prescribed_default());
    folded.validate()?;
    Ok(folded)
}

pub fn load<T>(path: &Path) -> Result<T, Error>
where
    T: TieredConfig + DeserializeOwned + Validate,
{
    let text = std::fs::read_to_string(path).map_err(|source| Error::Read {
        path: path.to_path_buf(),
        source,
    })?;
    parse(path, &text)
}

pub fn read_secret(path: &Path) -> Result<String, Error> {
    std::fs::read_to_string(path)
        .map(|s| s.trim_end_matches(['\n', '\r']).to_owned())
        .map_err(|source| Error::Read {
            path: PathBuf::from(path),
            source,
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(default, deny_unknown_fields)]
    struct Probe {
        rate: u32,
        name: String,
    }

    impl Default for Probe {
        fn default() -> Self {
            Self::prescribed_default()
        }
    }

    impl TieredConfig for Probe {
        fn bare() -> Self {
            Self { rate: 1, name: "bare".into() }
        }
        fn prescribed_default() -> Self {
            Self { rate: 10, name: "default".into() }
        }
    }

    impl Validate for Probe {
        fn validate(&self) -> Result<(), Error> {
            if self.rate == 0 {
                return Err(Error::ConfigInvalid("rate must be positive".into()));
            }
            Ok(())
        }
    }

    #[test]
    fn partial_overlay_folds_onto_default() {
        let p: Probe = parse(Path::new("p"), "rate: 3\n").unwrap();
        assert_eq!(p, Probe { rate: 3, name: "default".into() });
    }

    #[test]
    fn unknown_fields_are_refused() {
        assert!(matches!(
            parse::<Probe>(Path::new("p"), "rat: 3\n"),
            Err(Error::ConfigShape { .. })
        ));
    }

    #[test]
    fn validation_runs() {
        assert!(matches!(
            parse::<Probe>(Path::new("p"), "rate: 0\n"),
            Err(Error::ConfigInvalid(_))
        ));
    }

    #[test]
    fn secrets_lose_trailing_newline_only() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("s");
        std::fs::write(&p, " tok en \n").unwrap();
        assert_eq!(read_secret(&p).unwrap(), " tok en ");
        assert!(read_secret(&dir.path().join("missing")).is_err());
    }
}
