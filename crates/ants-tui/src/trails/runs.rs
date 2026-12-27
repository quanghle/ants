//! Shared trail run grammar.
use std::str::FromStr;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pick(String);

impl Pick {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn starts(&self, run: &ants_proto::RunId) -> bool {
        run.as_str().starts_with(&self.0)
    }
}

impl FromStr for Pick {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.to_ascii_lowercase();
        if s.is_empty() || s.len() > 36 || !s.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            return Err("a run's id, or a unique start of one, is hex digits and '-'".to_owned());
        }
        Ok(Self(s))
    }
}

impl std::fmt::Display for Pick {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
