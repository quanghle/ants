//! Shared trail grammar.
pub mod control;
pub mod map;
pub mod ratings;
pub mod runs;
pub mod saved;
pub mod start;
pub mod tips;
use ants_proto::*;
use anyhow::{Result, bail};
use std::str::FromStr;
/// What a run may spend, each limit at most its maximum ([`TrailLimits::MAX`]).
#[derive(clap::Args, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LimitArgs {
    /// Steps the run sends in all (50 by default, at most 500).
    #[arg(long, value_name = "N")]
    pub steps: Option<u32>,
    /// Steps waiting on an answer at once (4 by default, at most 16).
    #[arg(long, value_name = "N")]
    pub at_once: Option<u32>,
    /// Turns the run's steps spend in all, as ants' messages spend them (500 by default, at most 2000).
    #[arg(long, value_name = "N")]
    pub turns: Option<u32>,
    /// Time from the run's start to its end, stopped time included, such as 2h or 3d (24h by default, at most 7d).
    #[arg(long, value_name = "DUR", value_parser = ants_proto::duration::parse)]
    pub wall: Option<std::time::Duration>,
    /// Moves of the run's navigator to places no credited edge of the trail map leads to from where the run is (2 by
    /// default, at most 10; 0 allows none).
    #[arg(long, value_name = "N")]
    pub explore: Option<u32>,
    /// Whether the run takes a strong edge of the trail map at a fork without its navigator's turn: on (the default)
    /// or off.
    #[arg(long, value_name = "on|off", value_parser = clap::builder::BoolishValueParser::new())]
    pub autopilot: Option<bool>,
}
/// `ants trail tips`.
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct TipsArgs {
    /// The trail's name.
    pub name: TrailName,
    /// Only the tips under this tip key, the `tips=` of the steps they were left on.
    #[arg(long, value_name = "KEY")]
    pub key: Option<String>,
    /// The retired tips too, after the live ones.
    #[arg(long)]
    pub all: bool,
    /// Retire the tip ID instead, which steps carry and searches find no more. Needs a human's credentials.
    #[arg(long, value_name = "ID", conflicts_with_all = ["key", "all"])]
    pub retire: Option<TipId>,
    /// With --retire, the tip's writer: needed only when tips of different writers share the id.
    #[arg(long, value_name = "ANT", requires = "retire")]
    pub writer: Option<UserId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Shown {
    Trail(TrailName),
    Run(RunId),
    Pick(runs::Pick),
}

impl FromStr for Shown {
    type Err = ants_proto::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if Uuid::try_parse(s).is_ok() {
            return s.to_ascii_lowercase().parse().map(Self::Run);
        }
        s.parse().map(Self::Trail).or_else(|e| s.parse().map(Self::Pick).map_err(|_| e))
    }
}
impl LimitArgs {
    pub fn given(&self) -> bool {
        self.steps.is_some()
            || self.at_once.is_some()
            || self.turns.is_some()
            || self.wall.is_some()
            || self.explore.is_some()
            || self.autopilot.is_some()
    }

    /// `base` with the limits given instead: refused when one is 0 or over its maximum.
    pub fn over(&self, base: TrailLimits) -> Result<TrailLimits> {
        let max = TrailLimits::MAX;
        let wall = self.wall.map(|wall| wall.as_secs());
        let given = [
            ("--steps", self.steps.map(u64::from), u64::from(max.steps), max.steps.to_string()),
            ("--at-once", self.at_once.map(u64::from), u64::from(max.concurrency), max.concurrency.to_string()),
            ("--turns", self.turns.map(u64::from), u64::from(max.turns), max.turns.to_string()),
            ("--wall", wall, max.wall_secs, ants_proto::duration::format(max.wall_time())),
        ];
        for (flag, value, most, shown) in given {
            match value {
                Some(0) => bail!("{flag} must be more than 0"),
                Some(value) if value > most => bail!("{flag} is over the most a run may take, {shown}"),
                _ => {}
            }
        }
        if self.explore.is_some_and(|explore| explore > max.explore) {
            bail!("--explore is over the most a run may take, {}", max.explore);
        }
        Ok(TrailLimits {
            steps: self.steps.unwrap_or(base.steps),
            concurrency: self.at_once.unwrap_or(base.concurrency),
            turns: self.turns.unwrap_or(base.turns),
            wall_secs: wall.unwrap_or(base.wall_secs),
            explore: self.explore.unwrap_or(base.explore),
            autopilot: self.autopilot.unwrap_or(base.autopilot),
            ..base
        })
    }
}
