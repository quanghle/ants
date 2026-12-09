use std::{collections::BTreeMap, os::unix::ffi::OsStrExt, path::Path, time::Duration};

use anyhow::{Context, Result, anyhow, ensure};
use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use serde::Deserialize;

pub const PATH: &str = ".anthub/ci.toml";
pub const MAX_SIZE: usize = 64 << 10;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CiConfig {
    pub check: BTreeMap<String, Check>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub run: String,
    #[serde(default = "default_label")]
    pub runner: String,
    #[serde(default)]
    pub when: Event,
    #[serde(default = "one")]
    pub shards: u8,
    #[serde(default = "default_timeout", deserialize_with = "read_timeout")]
    pub timeout: Duration,
    pub skip_if_only: Option<Vec<String>>,
    pub secrets: Option<Vec<String>>,
}

impl Check {
    pub fn skip_globs(&self) -> Result<GlobSet> {
        let mut builder = GlobSetBuilder::new();
        for pattern in self.skip_if_only.iter().flatten() {
            builder.add(GlobBuilder::new(pattern).literal_separator(true).build()?);
        }
        Ok(builder.build()?)
    }
}

pub fn skips(globs: &GlobSet, paths: &[Vec<u8>]) -> bool {
    !globs.is_empty()
        && paths.iter().all(|path| {
            path != b".anthub"
                && !path.starts_with(b".anthub/")
                && globs.is_match(Path::new(std::ffi::OsStr::from_bytes(path)))
        })
}

pub fn secret_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !name.starts_with("ANTHUB_")
        && !matches!(name, "CI" | "PATH" | "HOME" | "LANG" | "TMPDIR" | "DOCKER_HOST" | "XDG_RUNTIME_DIR")
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Event {
    #[default]
    Pull,
    Main,
}

impl CiConfig {
    pub fn parse(text: &[u8]) -> Result<Self> {
        ensure!(text.len() <= MAX_SIZE, "{PATH} exceeds {MAX_SIZE} bytes");
        let config: Self = toml::from_str(std::str::from_utf8(text)?)?;
        for (name, check) in &config.check {
            ensure!(check_name(name), "invalid check name {name:?}");
            ensure!(!check.run.trim().is_empty() && !check.run.contains('\0'), "{name}: run must be a shell command");
            ensure!(valid_label(&check.runner), "{name}: invalid runner label");
            ensure!((1..=16).contains(&check.shards), "{name}: shards must be 1 to 16");
            ensure!(
                check.when == Event::Pull || check.skip_if_only.is_none(),
                "{name}: skip_if_only needs when = \"pull\""
            );
            ensure!(check.when == Event::Main || check.secrets.is_none(), "{name}: secrets needs when = \"main\"");
            check.skip_globs().with_context(|| format!("{name}: invalid skip_if_only"))?;
            ensure!(check.secrets.iter().flatten().all(|name| secret_name(name)), "{name}: invalid secret name");
        }
        Ok(config)
    }
}

pub fn check_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub fn valid_label(label: &str) -> bool {
    !label.is_empty() && label.len() <= 128 && !label.chars().any(|c| c.is_control() || c.is_whitespace())
}

fn default_label() -> String {
    "default".into()
}

fn one() -> u8 {
    1
}

fn default_timeout() -> Duration {
    Duration::from_mins(30)
}

fn read_timeout<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let text = String::deserialize(d)?;
    parse_timeout(&text).map_err(serde::de::Error::custom)
}

fn parse_timeout(text: &str) -> Result<Duration> {
    let at = text.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = text.split_at(at);
    let unit = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        _ => return Err(anyhow!("timeout needs a number and a unit (ms, s, m or h)")),
    };
    let ms = number.parse::<u64>()?.checked_mul(unit).context("timeout is too large")?;
    ensure!((1..=21_600_000).contains(&ms), "timeout must be positive and at most 6h");
    Ok(Duration::from_millis(ms))
}
