//! Shared CLI value types used by chat and the operator.
use ants_proto::UserId;
use std::{path::PathBuf, time::Duration};
pub mod add;
pub mod assistant;
pub mod board;
pub mod channel;
pub mod clone;

fn env_pair(value: &str) -> Result<(String, String), String> {
    let (name, value) = value.split_once('=').ok_or_else(|| "expected NAME=VALUE".to_owned())?;
    if name.is_empty() || name.contains('\0') || value.contains('\0') {
        return Err("invalid environment variable".to_owned());
    }
    Ok((name.to_owned(), value.to_owned()))
}
pub mod colony;
pub mod milestone;
pub mod task;

pub fn colony_name(s: &str) -> Result<String, String> {
    ants_proto::check_colony_name(s).map(|()| s.to_owned())
}
pub fn parse_channel(s: &str) -> Result<ants_proto::ChannelId, ants_proto::Error> {
    s.trim_prefix('#').parse()
}
pub fn parse_ant(s: &str) -> Result<ants_proto::UserId, String> {
    s.trim_prefix('@').parse().map_err(|e: ants_proto::Error| e.to_string())
}
pub fn trail_rule() -> impl clap::builder::TypedValueParser<Value = ants_proto::TrailRule> {
    use clap::builder::TypedValueParser as _;
    clap::builder::PossibleValuesParser::new(["required", "optional"])
        .map(|rule| rule.parse().expect("a possible value"))
}
pub fn navigator_setting(s: &str) -> Result<colony::NavigatorSetting, String> {
    if s.trim() == "none" {
        Ok(colony::NavigatorSetting(None))
    } else {
        s.trim()
            .parse()
            .map(|x| colony::NavigatorSetting(Some(x)))
            .map_err(|e: ants_proto::Error| format!("{e}: name an ant, or none"))
    }
}

#[derive(clap::Args, Debug, Default)]
pub struct AntOptions {
    /// Directory the harness works in (default: the current directory).
    #[arg(long)]
    pub workdir: Option<PathBuf>,
    /// The ant's own files (default: ~/.ants/agents/<ant>).
    #[arg(long)]
    pub home: Option<PathBuf>,
    /// Role instructions shared in the colony and prepended to every prompt.
    #[arg(long)]
    pub whoami: Option<String>,
    /// Instructions for the memory tool available through the harness; prepended to every prompt.
    #[arg(long)]
    pub memory: Option<String>,
    /// Instructions for the task tool available through the harness; prepended to every prompt.
    #[arg(long)]
    pub tasks: Option<String>,
    /// Add NAME=VALUE to the harness environment (repeatable); overrides the file's entry for NAME.
    #[arg(long = "env", value_name = "NAME=VALUE", value_parser = env_pair)]
    pub env: Vec<(String, String)>,
    /// Agent harness: built in (`copilot`, `claude`, `codex`, `antigravity`) or a name the config file defines under
    /// `[harnesses.NAME]` (default: the config file's top-level `harness`; with none, required).
    #[arg(long)]
    pub harness: Option<String>,
    /// Default human of the ant, who gets the escalations and tool requests of threads with no owner (default: the
    /// config file's top-level `human`; with none, required).
    #[arg(long, value_name = "NAME")]
    pub human: Option<UserId>,
    /// Model ID advertised by the harness. Omitted: keep the harness default.
    #[arg(long)]
    pub model: Option<String>,
    /// Reasoning effort value advertised by the selected model.
    #[arg(long)]
    pub reasoning_effort: Option<String>,
    /// Provider-native context: Copilot default/long_context, Claude default/1m.
    #[arg(long)]
    pub context: Option<String>,
    /// Let the harness run tool requests matching RULE without asking: `*`, a tool kind such as `read`, or
    /// `<kind>:<pattern>` such as `execute:cargo test*` or `edit:src/*`. Repeatable, added to the file's `allow`.
    /// Other requests go to the human.
    #[arg(long = "allow", value_name = "RULE")]
    pub allow: Vec<String>,
    /// Allow every tool request (same as `--allow '*'`). Only for trusted, sandboxed workdirs.
    #[arg(long)]
    pub allow_tools: bool,
    /// How long a tool request outside the allowlist waits for the human's decision before it is rejected (a
    /// duration such as 90s, 10m or 1h; default: 5m).
    #[arg(long, value_name = "DURATION", value_parser = ants_proto::duration::parse)]
    pub approval_timeout: Option<Duration>,
    /// Most harness processes alive at once, one per active thread (default: 4).
    #[arg(long)]
    pub max_harnesses: Option<usize>,
    /// Give each thread its own git worktree of the workdir's repository, under the ant's home, so threads running
    /// at once do not share a checkout. A workdir outside a git repository stays shared. Default: on for a git
    /// workdir with max_harnesses above 1.
    #[arg(long)]
    pub worktrees: bool,
    /// Have all threads share the workdir, also a git workdir with max_harnesses above 1.
    #[arg(long, conflicts_with = "worktrees")]
    pub no_worktrees: bool,
    /// How long a thread's harness stays without a message before it stops; its session resumes on the next message
    /// (a duration such as 90s, 10m or 1h; default: 10m).
    #[arg(long, value_name = "DURATION", value_parser = ants_proto::duration::parse)]
    pub idle_timeout: Option<Duration>,
    /// How long a prompt may run, tool requests waiting for the human included, before it is cancelled and the thread
    /// goes to the human (a duration such as 90s, 10m or 1h; 0 for no limit; default: 30m).
    #[arg(long, value_name = "DURATION", value_parser = ants_proto::duration::parse)]
    pub prompt_timeout: Option<Duration>,
    /// How long a prompt may show no progress (no tool call starting or changing status, no text) before the thread's
    /// chain is told, the prompt going on (a duration such as 90s, 10m or 1h; 0 for never; default: 10m).
    #[arg(long, value_name = "DURATION", value_parser = ants_proto::duration::parse)]
    pub stall_report: Option<Duration>,
    /// How long a prompt may show no progress before it is cancelled (a duration such as 90s, 10m or 1h; 0 for never;
    /// default: 20m).
    #[arg(long, value_name = "DURATION", value_parser = ants_proto::duration::parse)]
    pub stall_cancel: Option<Duration>,
    /// Tool calls a prompt may start before it is cancelled and the thread goes to the human; 0 for no limit
    /// (default: 300).
    #[arg(long)]
    pub max_tool_calls: Option<usize>,
    /// Tokens a thread may spend between messages from the human, as the harness reports them (default: no cap).
    #[arg(long)]
    pub max_thread_tokens: Option<u64>,
    /// Cost a thread may spend between messages from the human, in the harness's unit such as USD (default: no cap).
    #[arg(long)]
    pub max_thread_cost: Option<f64>,
    /// Tokens the ant may spend in a UTC day (default: no cap).
    #[arg(long)]
    pub max_daily_tokens: Option<u64>,
    /// Cost the ant may spend in a UTC day (default: no cap).
    #[arg(long)]
    pub max_daily_cost: Option<f64>,
    /// Percent of a spend cap past which the thread's owner, else the default human, is warned once (default: 80;
    /// 0 for never).
    #[arg(long, value_name = "PERCENT")]
    pub spend_warn_percent: Option<u8>,
    /// Tag the ant is good for, listed in its colony entry for routing (repeatable, or comma-separated). Replaces
    /// the file's `capabilities`.
    #[arg(long = "capability", value_name = "TAG", value_delimiter = ',')]
    pub capabilities: Vec<String>,
}

impl AntOptions {
    pub fn sets_any(&self) -> bool {
        self.workdir.is_some()
            || self.home.is_some()
            || self.whoami.is_some()
            || self.memory.is_some()
            || self.tasks.is_some()
            || !self.env.is_empty()
            || self.harness.is_some()
            || self.human.is_some()
            || self.model.is_some()
            || self.reasoning_effort.is_some()
            || self.context.is_some()
            || !self.allow.is_empty()
            || self.allow_tools
            || self.approval_timeout.is_some()
            || self.max_harnesses.is_some()
            || self.worktrees
            || self.no_worktrees
            || self.idle_timeout.is_some()
            || self.prompt_timeout.is_some()
            || self.stall_report.is_some()
            || self.stall_cancel.is_some()
            || self.max_tool_calls.is_some()
            || self.max_thread_tokens.is_some()
            || self.max_thread_cost.is_some()
            || self.max_daily_tokens.is_some()
            || self.max_daily_cost.is_some()
            || self.spend_warn_percent.is_some()
            || !self.capabilities.is_empty()
    }

    pub fn settings(&self) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
        use ants_proto::ant_defaults as d;
        let mut out = serde_json::Map::new();
        if let Some(v) = &self.workdir {
            let v = v.to_str().ok_or_else(|| anyhow::anyhow!("workdir {} is no UTF-8", v.display()))?;
            out.insert("workdir".into(), v.to_owned().into());
        }
        if let Some(v) = &self.home {
            let v = v.to_str().ok_or_else(|| anyhow::anyhow!("home {} is no UTF-8", v.display()))?;
            out.insert("home".into(), v.to_owned().into());
        }
        if let Some(v) = &self.harness {
            out.insert("harness".into(), v.clone().into());
        }
        if let Some(v) = &self.human {
            out.insert("human".into(), v.to_string().into());
        }
        if let Some(v) = &self.model {
            out.insert("model".into(), v.clone().into());
        }
        if let Some(v) = &self.whoami {
            out.insert("whoami".into(), v.clone().into());
        }
        if let Some(v) = &self.memory {
            out.insert("memory".into(), v.clone().into());
        }
        if let Some(v) = &self.tasks {
            out.insert("tasks".into(), v.clone().into());
        }
        if let Some(v) = &self.reasoning_effort {
            out.insert("reasoning_effort".into(), v.clone().into());
        }
        if let Some(v) = &self.context {
            out.insert("context".into(), v.clone().into());
        }
        if let Some(v) = self.max_harnesses.filter(|v| *v != d::MAX_HARNESSES) {
            out.insert("max_harnesses".into(), v.into());
        }
        if let Some(v) = self.idle_timeout.filter(|v| *v != d::IDLE_TIMEOUT) {
            out.insert("idle_timeout".into(), ants_proto::duration::format(v).into());
        }
        if let Some(v) = self.prompt_timeout.filter(|v| *v != d::PROMPT_TIMEOUT) {
            out.insert("prompt_timeout".into(), ants_proto::duration::format(v).into());
        }
        if let Some(v) = self.approval_timeout.filter(|v| *v != d::APPROVAL_TIMEOUT) {
            out.insert("approval_timeout".into(), ants_proto::duration::format(v).into());
        }
        if let Some(v) = self.stall_report.filter(|v| *v != d::STALL_REPORT) {
            out.insert("stall_report".into(), ants_proto::duration::format(v).into());
        }
        if let Some(v) = self.stall_cancel.filter(|v| *v != d::STALL_CANCEL) {
            out.insert("stall_cancel".into(), ants_proto::duration::format(v).into());
        }
        if let Some(v) = self.max_tool_calls.filter(|v| *v != d::MAX_TOOL_CALLS) {
            out.insert("max_tool_calls".into(), v.into());
        }
        if let Some(v) = self.max_thread_tokens {
            out.insert("max_thread_tokens".into(), v.into());
        }
        if let Some(v) = self.max_thread_cost {
            out.insert("max_thread_cost".into(), v.into());
        }
        if let Some(v) = self.max_daily_tokens {
            out.insert("max_daily_tokens".into(), v.into());
        }
        if let Some(v) = self.max_daily_cost {
            out.insert("max_daily_cost".into(), v.into());
        }
        if let Some(v) = self.spend_warn_percent.filter(|v| *v != d::SPEND_WARN_PERCENT) {
            out.insert("spend_warn_percent".into(), v.into());
        }
        if !self.capabilities.is_empty() {
            out.insert("capabilities".into(), self.capabilities.clone().into());
        }
        if self.worktrees {
            out.insert("worktrees".into(), true.into());
        }
        if self.no_worktrees {
            out.insert("worktrees".into(), false.into());
        }
        if !self.allow.is_empty() {
            out.insert("allow".into(), self.allow.clone().into());
        }
        if self.allow_tools {
            out.insert("allow_tools".into(), true.into());
        }
        if !self.env.is_empty() {
            out.insert(
                "env".into(),
                serde_json::to_value(self.env.iter().cloned().collect::<std::collections::BTreeMap<_, _>>())?,
            );
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Flags {
        #[command(flatten)]
        options: AntOptions,
    }

    #[test]
    fn ant_options_keep_config_durations_allow_rules_and_every_flag() {
        let flags = Flags::parse_from([
            "ant",
            "--workdir",
            "src",
            "--home",
            "home",
            "--whoami",
            "role",
            "--memory",
            "mem",
            "--tasks",
            "tasks",
            "--env",
            "A=1",
            "--harness",
            "codex",
            "--human",
            "alice",
            "--model",
            "gpt",
            "--reasoning-effort",
            "high",
            "--context",
            "long_context",
            "--allow",
            "read",
            "--allow-tools",
            "--approval-timeout",
            "20m",
            "--max-harnesses",
            "7",
            "--worktrees",
            "--idle-timeout",
            "20m",
            "--prompt-timeout",
            "0",
            "--stall-report",
            "20m",
            "--stall-cancel",
            "21m",
            "--max-tool-calls",
            "7",
            "--max-thread-tokens",
            "11",
            "--max-thread-cost",
            "1.5",
            "--max-daily-tokens",
            "12",
            "--max-daily-cost",
            "2.5",
            "--spend-warn-percent",
            "60",
            "--capability",
            "rust,docs",
        ])
        .options
        .settings()
        .unwrap();
        assert_eq!(flags["workdir"], "src");
        assert_eq!(flags["home"], "home");
        for (key, value) in [
            ("whoami", "role"),
            ("memory", "mem"),
            ("tasks", "tasks"),
            ("harness", "codex"),
            ("human", "alice"),
            ("model", "gpt"),
            ("reasoning_effort", "high"),
            ("context", "long_context"),
        ] {
            assert_eq!(flags[key], value);
        }
        assert_eq!(flags["env"], serde_json::json!({"A":"1"}));
        assert_eq!(flags["allow"], serde_json::json!(["read"]));
        assert_eq!(flags["allow_tools"], true);
        assert_eq!(flags["worktrees"], true);
        for key in ["approval_timeout", "idle_timeout", "stall_report"] {
            assert_eq!(flags[key], "20m");
        }
        assert_eq!(flags["stall_cancel"], "21m");
        assert_eq!(flags["prompt_timeout"], "0");
        for (key, value) in [
            ("max_harnesses", 7),
            ("max_tool_calls", 7),
            ("max_thread_tokens", 11),
            ("max_daily_tokens", 12),
            ("spend_warn_percent", 60),
        ] {
            assert_eq!(flags[key], value);
        }
        assert_eq!(flags["max_thread_cost"], 1.5);
        assert_eq!(flags["max_daily_cost"], 2.5);
        assert_eq!(flags["capabilities"], serde_json::json!(["rust", "docs"]));
        assert!(Flags::parse_from(["ant", "--no-worktrees"]).options.settings().unwrap()["worktrees"] == false);
        assert!(Flags::parse_from(["ant", "--max-harnesses", "4"]).options.settings().unwrap().is_empty());
        assert!(Flags::parse_from(["ant", "--max-harnesses", "4"]).options.sets_any());
    }

    #[test]
    fn values_reject_repeated_sigils_invalid_names_and_environment() {
        assert!(parse_ant("@bob").is_ok());
        assert!(parse_ant("@@bob").is_err());
        assert!(parse_channel("#ops").is_ok());
        assert!(parse_channel("##ops").is_err());
        assert!(crate::team::parse_name("@bob").is_ok());
        assert!(crate::team::parse_name("@@bob").is_err());
        assert!(colony_name("_x").is_err());
        assert!(colony_name(&"x".repeat(63)).is_ok());
        assert!(colony_name(&"x".repeat(64)).is_err());
        assert!(colony_name(&"x".repeat(80)).is_err());
        assert!(colony_name("x_1").is_ok());
        assert!(env_pair("=value").is_err());
        assert!(env_pair("A=\0").is_err());
        assert!(env_pair("A\0=B").is_err());
    }
}
