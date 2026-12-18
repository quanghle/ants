//! `ants milestone` against the canonical milestone fixtures of ants-proto (`crates/ants-proto/tests/fixtures/
//! milestones/`): the helpers its tests share, a parser for its arguments and the snapshots its output is compared to.

use std::path::PathBuf;

use clap::Parser;
use serde::de::DeserializeOwned;

use super::{MilestoneArgs, MilestoneCommand};

mod args;
mod example;
mod keeper;
mod parity;
mod render;

pub(super) const SNAPSHOT: &str =
    include_str!("../../../../ants-proto/tests/fixtures/milestones/1-milestone-snapshot.json");
pub(super) const PREVIEW: &str =
    include_str!("../../../../ants-proto/tests/fixtures/milestones/2-removal-preview.json");
pub(super) const INVALIDATED: &str =
    include_str!("../../../../ants-proto/tests/fixtures/milestones/2b-removal-preview-invalidated.json");
pub(super) const EXPOSURE: &str =
    include_str!("../../../../ants-proto/tests/fixtures/milestones/2c-removal-exposure.json");
pub(super) const WHY: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/3-task-why.json");
pub(super) const LIST: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/5-milestone-list.json");
pub(super) const HISTORY: &str =
    include_str!("../../../../ants-proto/tests/fixtures/milestones/7-milestone-history.json");
pub(super) const REQUESTS: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/requests.json");

/// `ants milestone` as its own command, for the tests to parse.
#[derive(Parser, Debug)]
#[command(name = "milestone")]
pub(super) struct Cli {
    #[command(flatten)]
    pub args: MilestoneArgs,
}

/// The arguments `argv` parse to, after `ants milestone`.
pub(super) fn parse(argv: &[&str]) -> Result<MilestoneArgs, clap::Error> {
    Cli::try_parse_from(std::iter::once("milestone").chain(argv.iter().copied())).map(|cli| cli.args)
}

pub(super) fn command(argv: &[&str]) -> MilestoneCommand {
    parse(argv).unwrap_or_else(|e| panic!("{argv:?}: {e}")).command
}

pub(super) fn read<T: DeserializeOwned>(fixture: &str) -> T {
    serde_json::from_str(fixture).unwrap()
}

/// Compare `lines` with the snapshot `name` (`tests/snapshots/NAME.txt`); `ANTS_BLESS=1` writes it instead.
pub(super) fn snapshot(name: &str, lines: &[String]) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("src/cmd/milestone/tests/snapshots/{name}.txt"));
    let mut text = lines.join("\n");
    text.push('\n');
    if std::env::var_os("ANTS_BLESS").is_some() {
        std::fs::write(&path, &text).unwrap();
        return;
    }
    let expected =
        std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}; ANTS_BLESS=1 writes it", path.display()));
    assert_eq!(text, expected, "{name} differs from {}; ANTS_BLESS=1 rewrites it", path.display());
}

/// Whether `text` is safe on a terminal: nothing but printable characters and line breaks.
pub(super) fn terminal_safe(text: &str) -> bool {
    text.chars().all(|c| c == '\n' || ants_proto::shown(c))
}
