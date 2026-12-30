//! Shared trail grammar for start.
pub fn limits_line(limits: &ants_proto::TrailLimits) -> String {
    let mut line = format!(
        "{} steps, {} at once, {} turns, {} of wall time",
        limits.steps,
        limits.concurrency,
        limits.turns,
        ants_proto::duration::format(limits.wall_time())
    );
    if limits.explore != ants_proto::TrailLimits::DEFAULT.explore {
        let _ = write!(line, ", {} explorations", limits.explore);
    }
    if !limits.autopilot {
        line.push_str(", autopilot off");
    }
    line
}

pub fn json_args(s: &str) -> Result<Value, String> {
    serde_json::from_str(s).map_err(|e| format!("not JSON: {e}"))
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Start {
    pub source: TrailSource,
    pub args: Value,
    pub conductor: UserId,
    pub thread: ThreadId,
    pub limits: TrailLimits,
}

impl Start {
    pub fn started(&self, run: &ants_proto::RunId) -> String {
        format!("started run {run} on {}, reporting on thread {}", self.conductor, self.thread)
    }
}
use ants_proto::{ThreadId, TrailLimits, TrailSource, UserId};
use serde_json::Value;

use crate::text::one_line;
use std::fmt::Write as _;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub name: String,
    /// Where the trail comes from, in words.
    pub from: String,
    pub description: String,
    pub phases: Vec<String>,
    pub source: TrailSource,
}

pub fn goal_plan(goal: &str) -> anyhow::Result<Plan> {
    let goal = ants_proto::check_goal(goal).map_err(|e| anyhow::anyhow!("--goal: {e}"))?;
    Ok(Plan {
        name: String::new(),
        from: "its first place chosen by its navigator, as the trail map ranks places for it".to_owned(),
        description: goal.clone(),
        phases: Vec::new(),
        source: TrailSource::Goal(goal),
    })
}

pub fn summary(plan: &Plan, conductor: &UserId, thread: Option<&ThreadId>, limits: &TrailLimits) -> String {
    let mut out = match &plan.source {
        TrailSource::Goal(goal) => format!("goal: {}\n  {}\n", one_line(goal, usize::MAX), plan.from),
        _ => format!("trail {}, {}\n", plan.name, plan.from),
    };
    if !plan.description.is_empty() && !matches!(plan.source, TrailSource::Goal(_)) {
        let _ = writeln!(out, "  {}", one_line(&plan.description, usize::MAX));
    }
    if !plan.phases.is_empty() {
        let _ = writeln!(out, "  phases: {}", one_line(&plan.phases.join(", "), usize::MAX));
    }
    let _ = match thread {
        Some(thread) => writeln!(out, "conductor {conductor}, reporting on thread {thread}"),
        None => writeln!(out, "conductor {conductor}, reporting on a new thread"),
    };
    let _ = write!(
        out,
        "the run may spend at most:\n  \
         steps:      {}, each also counted against the spending caps of the ant answering it\n  \
         at once:    {} steps\n  \
         turns:      {}\n  \
         wall time:  {}, stopped time included\n  \
         compute:    {} per resume of the script\n  \
         explore:    {} moves of its navigator to places no credited edge of the trail map leads to\n  \
         autopilot:  {}, strong edges of the trail map taken at forks without a navigator's turn\n",
        limits.steps,
        limits.concurrency,
        limits.turns,
        ants_proto::duration::format(limits.wall_time()),
        ants_proto::duration::format(limits.compute()),
        limits.explore,
        on_off(limits.autopilot),
    );
    out
}

fn on_off(on: bool) -> &'static str {
    if on { "on" } else { "off" }
}
