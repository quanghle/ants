//! One `[[ant]]` entry of the config file ([`Ant`]): its keys and their defaults, the checks of its own settings, and
//! the daemon config it becomes ([`Ant::into_config`]); also the built-in ants a file serves: the messenger unless told
//! otherwise ([`builtin_messenger`]), and the sage while an ant names it ([`builtin_sage`]).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use ants_proto::{BuiltinAnt, JsDomain, TrailRule, UserId};
use anyhow::{Context as _, Result, bail};
use serde::Deserialize;

use super::sage::Sage;
use super::{
    DEFAULT_APPROVAL_TIMEOUT, DEFAULT_ESCALATE_AFTER, DEFAULT_ESCALATION_REMINDER, DEFAULT_IDLE_TIMEOUT,
    DEFAULT_MAX_HARNESSES, DEFAULT_MAX_TOOL_CALLS, DEFAULT_PROMPT_TIMEOUT, DEFAULT_SPEND_WARN_PERCENT,
    DEFAULT_STALL_CANCEL, DEFAULT_STALL_REPORT, Dirs, home_dir,
};
use crate::daemon::{
    Config, Connection, Dispatch, HarnessSettings, Policy, Pooling, Presence, Spending, Storage, WorktreeSettings,
};
use crate::escalation::Chain;
use crate::harness::{self, Harness, Harnesses, ModelSettings, PromptLimits, Reported, Tools};
use crate::limits::caps::{Caps, Pool};
use crate::limits::fallback::{self, Fallback};
use crate::limits::pressure;
use crate::monitoring::storage;
use crate::provider::Setting;
use crate::publish::Publish;
use crate::worktrees::Base;

/// One ant the daemon serves, as the config file (or the command line) describes it.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ant {
    pub name: UserId,
    /// NATS server; the file's top-level `nats`, then `--nats`, when absent.
    pub nats: Option<String>,
    pub creds: Option<PathBuf>,
    /// JetStream domain of the hub; the file's top-level `js_domain`, then `--js-domain`, when absent.
    pub js_domain: Option<JsDomain>,
    /// The default human, who gets what is meant for the owner of a thread that has none: escalations, dead-letter
    /// notices. The file's top-level `human` when absent; one of the two is required.
    pub human: Option<UserId>,
    /// Required, except of an ant added from a template, whose default is the template's first workdir.
    #[serde(default)]
    pub workdir: PathBuf,
    /// The `[[ant_template]]` the ant was added from, which bounds its settings and gives those it leaves out.
    pub template: Option<String>,
    /// The manager ant that added it from its template.
    pub added_by: Option<UserId>,
    /// The template's named sets of tool rules it has, besides the template's `allow`.
    #[serde(default)]
    pub allow_sets: Vec<String>,
    /// Default: `~/.ants/agents/<name>`.
    pub home: Option<PathBuf>,
    /// Role instructions shared in the colony and prepended to every prompt.
    pub whoami: Option<String>,
    /// Memory and task instructions prepended to every prompt. Tools are provided by the harness.
    pub memory: Option<String>,
    pub tasks: Option<String>,
    /// Added to the harness's inherited environment.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// A harness name ([`Harnesses`]); the file's top-level `harness` when absent, which one of them must set.
    pub harness: Option<String>,
    /// How the tools of its harness and fallbacks are approved, over their definitions' `tools`
    /// ([`Harness::with_tools`]).
    pub tools: Option<Tools>,
    /// The provider it is served with ([`Setting::named`]); the file's top-level `provider` when absent.
    pub provider: Option<String>,
    pub model: Option<String>,
    pub reasoning_effort: Option<String>,
    pub fusion_tier: Option<harness::FusionTier>,
    /// The template's virtual-model policy for this worker, kept across shared model changes.
    #[doc(hidden)]
    #[serde(skip)]
    pub template_model_policy: Option<crate::profile::template::ModelPolicy>,
    pub context: Option<String>,
    /// Bytes of the thread's history a rebuilt session is seeded with, over the harness's and its context's.
    pub history_budget: Option<usize>,
    /// Harnesses and models tried in order while the ant's own harness cannot serve (`crate::limits::fallback`):
    /// `<harness>`, `<harness>:<model>` or `:<model>` for another model of its own harness. Of an ant added from a
    /// template, the template's, less any naming the ant's own harness and model (`fallback::inherit`).
    #[serde(default)]
    pub fallback: Vec<String>,
    /// Same as `allow = ["*"]`.
    #[serde(default)]
    pub allow_tools: bool,
    /// Tool allowlist; see [`crate::permission`].
    #[serde(default)]
    pub allow: Vec<String>,
    /// How long a tool request outside the allowlist waits for the human.
    #[serde(default = "default_approval_timeout", deserialize_with = "ants_proto::duration::deserialize")]
    pub approval_timeout: Duration,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default = "default_max_harnesses")]
    pub max_harnesses: usize,
    /// Give each thread its own git worktree of the workdir's repository under the home; unset, see
    /// [`crate::worktrees::per_thread`].
    pub worktrees: Option<bool>,
    #[serde(default = "default_idle_timeout", deserialize_with = "ants_proto::duration::deserialize")]
    pub idle_timeout: Duration,
    /// How long a prompt may run before it is cancelled; 0 for no limit.
    #[serde(default = "default_prompt_timeout", deserialize_with = "ants_proto::duration::deserialize")]
    pub prompt_timeout: Duration,
    /// How long a prompt may show no progress (no tool call starting or changing status, no text) before the ant's
    /// escalation chain is told it stalled; 0 for never.
    #[serde(default = "default_stall_report", deserialize_with = "ants_proto::duration::deserialize")]
    pub stall_report: Duration,
    /// How long a prompt may show no progress before it is cancelled; 0 for never.
    #[serde(default = "default_stall_cancel", deserialize_with = "ants_proto::duration::deserialize")]
    pub stall_cancel: Duration,
    /// Tool calls a prompt may start before it is cancelled; 0 for no limit.
    #[serde(default = "default_max_tool_calls")]
    pub max_tool_calls: usize,
    /// Tokens a thread may spend between messages from a human.
    pub max_thread_tokens: Option<u64>,
    /// Cost a thread may spend between messages from a human, in the harness's unit.
    pub max_thread_cost: Option<f64>,
    /// Tokens the ant may spend in a UTC day.
    pub max_daily_tokens: Option<u64>,
    /// Cost the ant may spend in a UTC day.
    pub max_daily_cost: Option<f64>,
    /// The share of a spend cap, in percent, past which a human is warned once; 0 for never.
    #[serde(default = "default_spend_warn_percent")]
    pub spend_warn_percent: u8,
    /// Ants the ant's escalations go to before any human, the first one leading, a team standing for its lead;
    /// published in the colony.
    #[serde(default)]
    pub escalate_to: Vec<UserId>,
    /// Turns a thread gets from a human's message, a webhook's or schedule's, and a leader's answer to an
    /// escalation; unset: the top-level `turn_budget`, else [`ants_proto::DEFAULT_TURN_BUDGET`].
    pub turn_budget: Option<u32>,
    /// Chain levels an escalation climbs before it goes to the thread's owner.
    #[serde(default = "default_max_escalation_hops")]
    pub max_escalation_hops: u32,
    /// How long an escalation waits for its leader's answer before going one level higher; 0 waits for good.
    #[serde(default = "default_escalate_after", deserialize_with = "ants_proto::duration::deserialize")]
    pub escalate_after: Duration,
    /// How long an escalation that reached a human waits for a human's message on the thread before a reminder, sent
    /// daily after that; 0 never reminds.
    #[serde(default = "default_escalation_reminder", deserialize_with = "ants_proto::duration::deserialize")]
    pub escalation_reminder: Duration,
    /// The human who also gets the ant's escalations and tool requests while the human they are for is away, in place
    /// of that human's own stand-in.
    pub stand_in: Option<UserId>,
    /// Where a thread's new worktree branch starts.
    #[serde(default)]
    pub worktree_base: Base,
    /// Bytes the ant's worktrees may take on disk before the idlest clean ones go: the key reads bytes or a size such as
    /// `100GB` ([`storage::parse_size`]). More than 0.
    #[serde(default = "default_worktree_cap", deserialize_with = "storage::deserialize_size")]
    pub worktree_cap: u64,
    /// What becomes of a thread's worktree branch holding new commits.
    #[serde(default)]
    pub publish: Publish,
    /// The ant reviewing it ([`Sage`]); the file's top-level `sage` when absent ([`Ant::reviewed_by`]).
    pub sage: Option<Sage>,
    /// Paused: the daemon takes no new message and starts no new prompt for the ant, its messages waiting queued,
    /// until this is unset again (`ants ant resume`). Changing it alone restarts no harness.
    #[serde(default)]
    pub paused: bool,
    /// Whether the daemon starts the ant's tasks by itself as they become due ([`crate::tasks::dispatch`]); false
    /// leaves the ant to messages, its team's pool to the other ants.
    #[serde(default = "super::yes")]
    pub dispatch: bool,
    /// Whether the ant's task attempts need a trail: `optional` exempts them, as the colony's own setting does
    /// ([`crate::colony::settings::exemption`]).
    #[serde(default)]
    pub trails: TrailRule,
    /// Tasks the ant builds at once, each its attempt running; its fired waits are taken up beside them.
    #[serde(default = "default_max_building")]
    pub max_building: usize,
    /// Tasks parked on review at which the ant starts no new one.
    #[serde(default = "default_max_parked_on_review")]
    pub max_parked_on_review: usize,
    /// Tasks the ant holds, not closed and on whatever wait, at which it starts no new one; the template's, else the
    /// file's top-level `max_held` where it sets none, else no cap.
    pub max_held: Option<u32>,
    /// The built-in messenger or sage, served only while no other daemon lists an ant of its name in the colony.
    #[serde(skip)]
    pub builtin: Option<BuiltinAnt>,
    /// The file's top-level `sage`.
    #[serde(skip)]
    pub file_sage: Sage,
    /// Whether another ant of the file names it as its sage (`super::sage::settle`), so it has none of its own.
    #[serde(skip)]
    pub is_sage: bool,
    /// The daily caps it shares with the other ants added from its template, if the template has any.
    #[serde(skip)]
    pub pool: Option<Pool>,
    /// Redact secrets from what it publishes: the file's top-level `redact`.
    #[serde(skip, default = "super::yes")]
    pub redact: bool,
    /// The machine its colony entry names: the file's top-level `machine`; the host name when absent.
    #[serde(skip)]
    pub machine: Option<String>,
    /// The file's `[storage]` table.
    #[serde(skip)]
    pub storage: storage::Settings,
    /// The file's `[memory_pressure]` table.
    #[serde(skip)]
    pub memory_pressure: pressure::Settings,
    /// The file's `[trails] workers`.
    #[serde(skip)]
    pub trail_workers: usize,
    /// The file's `[waits]` table.
    #[serde(skip)]
    pub waits: crate::tasks::waits::Deadlines,
    /// The file's `[clocks]` table.
    #[serde(skip)]
    pub clocks: crate::tasks::leads::Clocks,
    /// The file's `[worktree_sweep]` table.
    #[serde(skip)]
    pub worktree_sweep: crate::worktrees::sweep::Settings,
    /// The file's `[admin] remote`: false refuses humans' reads of the ant's memories too
    /// ([`ants_proto::MemoriesRequest`]).
    #[serde(skip, default = "super::yes")]
    pub remote_admin: bool,
    /// What `provider` names among the file's providers; sense while it names none.
    #[serde(skip)]
    pub provider_setting: Setting,
    /// The file's top-level `timezone`.
    #[serde(skip)]
    pub timezone: Option<jiff::tz::TimeZone>,
}

fn default_max_harnesses() -> usize {
    DEFAULT_MAX_HARNESSES
}

fn default_max_building() -> usize {
    crate::tasks::dispatch::DEFAULT_MAX_BUILDING
}

fn default_max_parked_on_review() -> usize {
    crate::tasks::dispatch::DEFAULT_MAX_PARKED_ON_REVIEW
}

fn default_worktree_cap() -> u64 {
    crate::worktrees::DEFAULT_WORKTREE_CAP
}

fn default_idle_timeout() -> Duration {
    DEFAULT_IDLE_TIMEOUT
}

fn default_approval_timeout() -> Duration {
    DEFAULT_APPROVAL_TIMEOUT
}

fn default_prompt_timeout() -> Duration {
    DEFAULT_PROMPT_TIMEOUT
}

fn default_stall_report() -> Duration {
    DEFAULT_STALL_REPORT
}

fn default_stall_cancel() -> Duration {
    DEFAULT_STALL_CANCEL
}

fn default_max_tool_calls() -> usize {
    DEFAULT_MAX_TOOL_CALLS
}

fn default_spend_warn_percent() -> u8 {
    DEFAULT_SPEND_WARN_PERCENT
}

fn default_max_escalation_hops() -> u32 {
    ants_proto::DEFAULT_MAX_ESCALATION_HOPS
}

fn default_escalate_after() -> Duration {
    DEFAULT_ESCALATE_AFTER
}

fn default_escalation_reminder() -> Duration {
    DEFAULT_ESCALATION_REMINDER
}

impl Ant {
    /// An ant with default settings.
    pub fn new(name: UserId, workdir: PathBuf) -> Self {
        Self {
            name,
            nats: None,
            creds: None,
            js_domain: None,
            human: None,
            workdir,
            template: None,
            added_by: None,
            allow_sets: Vec::new(),
            home: None,
            whoami: None,
            memory: None,
            tasks: None,
            env: BTreeMap::new(),
            harness: None,
            tools: None,
            provider: None,
            model: None,
            reasoning_effort: None,
            fusion_tier: None,
            template_model_policy: None,
            context: None,
            history_budget: None,
            fallback: Vec::new(),
            allow_tools: false,
            allow: Vec::new(),
            approval_timeout: DEFAULT_APPROVAL_TIMEOUT,
            capabilities: Vec::new(),
            max_harnesses: DEFAULT_MAX_HARNESSES,
            worktrees: None,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            prompt_timeout: DEFAULT_PROMPT_TIMEOUT,
            stall_report: DEFAULT_STALL_REPORT,
            stall_cancel: DEFAULT_STALL_CANCEL,
            max_tool_calls: DEFAULT_MAX_TOOL_CALLS,
            max_thread_tokens: None,
            max_thread_cost: None,
            max_daily_tokens: None,
            max_daily_cost: None,
            spend_warn_percent: DEFAULT_SPEND_WARN_PERCENT,
            escalate_to: Vec::new(),
            turn_budget: None,
            max_escalation_hops: ants_proto::DEFAULT_MAX_ESCALATION_HOPS,
            escalate_after: DEFAULT_ESCALATE_AFTER,
            escalation_reminder: DEFAULT_ESCALATION_REMINDER,
            stand_in: None,
            worktree_base: Base::Upstream,
            worktree_cap: crate::worktrees::DEFAULT_WORKTREE_CAP,
            publish: Publish::Off,
            sage: None,
            paused: false,
            dispatch: true,
            trails: TrailRule::Required,
            max_building: crate::tasks::dispatch::DEFAULT_MAX_BUILDING,
            max_parked_on_review: crate::tasks::dispatch::DEFAULT_MAX_PARKED_ON_REVIEW,
            max_held: None,
            builtin: None,
            file_sage: Sage::default(),
            is_sage: false,
            pool: None,
            redact: true,
            machine: None,
            storage: storage::Settings::default(),
            memory_pressure: pressure::Settings::default(),
            trail_workers: crate::trail::DEFAULT_WORKERS,
            waits: crate::tasks::waits::Deadlines::default(),
            clocks: crate::tasks::leads::Clocks::default(),
            worktree_sweep: crate::worktrees::sweep::Settings::default(),
            remote_admin: true,
            provider_setting: Setting::Sense,
            timezone: None,
        }
    }

    /// The limits every prompt of the ant runs under; a setting of 0 is no limit.
    fn prompt_limits(&self) -> PromptLimits {
        let some = |t: Duration| Some(t).filter(|t| !t.is_zero());
        PromptLimits {
            timeout: some(self.prompt_timeout),
            max_tool_calls: Some(self.max_tool_calls).filter(|n| *n > 0),
            stall_report: some(self.stall_report),
            stall_cancel: some(self.stall_cancel),
        }
    }

    /// The effective model settings, including a template's exact Fusion grant for virtual models and SDK switches.
    fn model_settings(&self, harness: &Harness) -> Result<ModelSettings> {
        let fusion_tier = if self.template_model_policy.is_some() && self.model.is_none() {
            None
        } else {
            self.fusion_tier.or_else(|| {
                let policy = self.template_model_policy.as_ref()?;
                if self.model.is_some() && harness.protocol() == crate::harness::Protocol::CopilotSdk {
                    policy.tier()
                } else {
                    policy.tier_for(self.model.as_deref())
                }
            })
        };
        let settings = ModelSettings {
            model: self.model.clone(),
            reasoning_effort: self.reasoning_effort.clone(),
            fusion_tier,
            context: self.context.clone(),
            history_budget: self.history_budget,
        };
        if let Some(policy) = &self.template_model_policy {
            policy
                .check(settings.model.as_deref(), settings.reasoning_effort.as_deref())
                .with_context(|| format!("ant {}", self.name))?;
        }
        settings.validate(harness).with_context(|| format!("ant {}", self.name))?;
        Ok(settings)
    }

    /// The daemon config, with `default_nats` as the server when none is set and the harness from `harnesses`.
    pub fn into_config(self, default_nats: &str, harnesses: &Harnesses) -> Result<Config> {
        let limits = self.prompt_limits();
        harness::validate_env(&self.env)?;
        self.validate()?;
        let instructions = self.prompt_instructions();
        let core = crate::admin::memories::core_memories(&self);
        let caps = self.caps();
        let worktrees = self.worktree_settings();
        let turn_budget = self.effective_turn_budget();
        let sage = self.reviewed_by();
        let named = harnesses.named(self.harness.as_deref()).with_context(|| format!("ant {}", self.name))?;
        let harness = Arc::new(named.with_tools(self.tools).with_context(|| format!("ant {}", self.name))?);
        let model_settings = self.model_settings(&harness)?;
        let fallbacks =
            fallbacks(self.template.is_some(), &self.fallback, &named, &model_settings, harnesses, self.tools)
                .with_context(|| format!("ant {}", self.name))?;
        if self.builtin.is_some() {
            std::fs::create_dir_all(&self.workdir)
                .with_context(|| format!("ant {}: creating workdir {}", self.name, self.workdir.display()))?;
        }
        let workdir = self
            .workdir
            .canonicalize()
            .with_context(|| format!("ant {}: workdir {}", self.name, self.workdir.display()))?;
        let home = match self.home {
            Some(home) => home,
            None => super::default_home(&home_dir()?, self.name.as_str()),
        };
        let nats_url = self.nats.unwrap_or_else(|| default_nats.to_owned());
        crate::bus::check_url(&nats_url).with_context(|| format!("ant {}", self.name))?;
        let human = self.human.with_context(|| {
            format!("ant {}: no default human: name one with the config's top-level `human`", self.name)
        })?;
        Ok(Config {
            ant: self.name,
            connection: Connection { nats_url, creds: self.creds, js_domain: self.js_domain },
            presence: Presence {
                whoami: self.whoami,
                capabilities: self.capabilities,
                machine: self.machine,
                builtin: self.builtin,
                template: self.template,
            },
            harness: HarnessSettings {
                harness,
                model_settings,
                fallbacks,
                workdir,
                env: self.env,
                instructions,
                core,
                limits,
            },
            pooling: Pooling {
                max_harnesses: self.max_harnesses,
                idle_timeout: self.idle_timeout,
                memory_pressure: self.memory_pressure,
                trail_workers: self.trail_workers,
            },
            worktrees,
            policy: Policy {
                human,
                allow: if self.allow_tools { [self.allow, vec!["*".to_owned()]].concat() } else { self.allow },
                approval_timeout: self.approval_timeout,
                escalation: Chain {
                    escalate_to: self.escalate_to,
                    max_hops: self.max_escalation_hops,
                    turn_budget,
                    after: Some(self.escalate_after).filter(|t| !t.is_zero()),
                    remind: Some(self.escalation_reminder).filter(|t| !t.is_zero()),
                    stand_in: self.stand_in,
                },
                redact: self.redact,
                sage,
                remote_admin: self.remote_admin,
            },
            spending: Spending { caps, warn_percent: self.spend_warn_percent, pool: self.pool },
            storage: Storage { home, jetstream: self.storage },
            provider: self.provider_setting,
            requester: crate::mcp::Requester::default(),
            pause: crate::pause::Pause::new(self.paused),
            dispatch: Dispatch {
                on: self.dispatch,
                trails: self.trails,
                max_building: self.max_building,
                max_parked_on_review: self.max_parked_on_review,
                max_held: self.max_held,
                deadlines: self.waits,
                clocks: self.clocks,
            },
            drift: crate::profile::shared::Drift::default(),
            timezone: self.timezone,
        })
    }

    fn worktree_settings(&self) -> WorktreeSettings {
        WorktreeSettings {
            per_thread: self.worktrees,
            base: self.worktree_base,
            cap: self.worktree_cap,
            sweep: self.worktree_sweep,
            publish: self.publish,
        }
    }

    /// The turns a thread gets from a human's message to it ([`Chain::turn_budget`]): its own `turn_budget` or its
    /// template's, else, once loaded with its config file, the top-level one, else [`ants_proto::DEFAULT_TURN_BUDGET`].
    pub fn effective_turn_budget(&self) -> u32 {
        self.turn_budget.unwrap_or(ants_proto::DEFAULT_TURN_BUDGET)
    }

    /// Its spend caps.
    pub fn caps(&self) -> Caps {
        Caps {
            thread_tokens: self.max_thread_tokens,
            thread_cost: self.max_thread_cost,
            daily_tokens: self.max_daily_tokens,
            daily_cost: self.max_daily_cost,
        }
    }

    /// Why its caps, its own and its template's pool's, never trip on its harness or a fallback of it, with the harness
    /// ([`crate::limits::caps::uncounted`]); none where these do not resolve.
    pub fn uncounted_caps(&self, harnesses: &Harnesses) -> Vec<(String, Arc<Harness>)> {
        let Some(ran) = self.ran(harnesses) else { return Vec::new() };
        let uncounted = crate::limits::caps::uncounted(&self.caps(), self.pool.as_ref(), ran.iter().map(|h| &**h));
        uncounted.into_iter().map(|(why, harness)| (why, Arc::new(harness.clone()))).collect()
    }

    /// Why caps kept outside the ant on what it spends, `counted` by config key with what each counts (such as `[cli]`
    /// `summary_daily_tokens`), never trip on its harness or a fallback of it, with the harness
    /// ([`Harness::uncounted`]); none where these do not resolve.
    pub fn unreported(&self, harnesses: &Harnesses, counted: &[(&str, Reported)]) -> Vec<(String, Arc<Harness>)> {
        let Some(ran) = self.ran(harnesses) else { return Vec::new() };
        let mut seen = BTreeSet::new();
        ran.into_iter()
            .filter(|harness| seen.insert(harness.name().to_owned()))
            .filter_map(|harness| harness.uncounted(counted).map(|why| (why, harness)))
            .collect()
    }

    /// The ant's primary and fallback harnesses that cannot enforce the trail gate, each with whether it is the primary:
    /// a trail-required attempt stalls on the primary, while a fallback is passed over for it.
    pub fn without_trail_gate(&self, harnesses: &Harnesses) -> Vec<(Arc<Harness>, bool)> {
        let Some(ran) = self.ran(harnesses) else { return Vec::new() };
        let mut seen = BTreeSet::new();
        ran.into_iter()
            .enumerate()
            .filter(|(_, harness)| !harness.enforces_trail_gate() && seen.insert(harness.name().to_owned()))
            .map(|(i, harness)| (harness, i == 0))
            .collect()
    }

    /// Its harness and then its fallbacks' as they resolve in `harnesses`; None where its own does not.
    fn ran(&self, harnesses: &Harnesses) -> Option<Vec<Arc<Harness>>> {
        let own = harnesses.named(self.harness.as_deref()).ok()?;
        let settings = ModelSettings { model: self.model.clone(), ..ModelSettings::default() };
        let fallbacks = fallbacks(self.template.is_some(), &self.fallback, &own, &settings, harnesses, None);
        let mut ran = vec![own];
        ran.extend(fallbacks.unwrap_or_default().into_iter().map(|fallback| fallback.harness));
        Some(ran)
    }

    /// The escalation chain names other ants, each once, the stand-in is not the ant, and the spend warning comes short
    /// of the caps.
    pub(super) fn validate(&self) -> Result<()> {
        if BuiltinAnt::from_id(self.name.as_str()) != self.builtin {
            bail!("ant {}: reserved for a built-in ant", self.name);
        }
        if self.spend_warn_percent >= 100 {
            bail!("ant {}: spend_warn_percent must be below 100 (0 for no warning)", self.name);
        }
        if self.worktree_cap == 0 {
            bail!("ant {}: worktree_cap must be more than 0", self.name);
        }
        if self.turn_budget == Some(0) {
            bail!("ant {}: turn_budget must be at least 1", self.name);
        }
        if self.max_held == Some(0) {
            bail!("ant {}: max_held must be at least 1", self.name);
        }
        if self.stand_in.as_ref() == Some(&self.name) {
            bail!("ant {}: stand_in names the ant itself, not a human", self.name);
        }
        let mut seen = BTreeSet::new();
        for member in &self.escalate_to {
            if *member == self.name {
                bail!("ant {}: escalate_to names the ant itself", self.name);
            }
            if !seen.insert(member) {
                bail!("ant {}: escalate_to lists {member} twice", self.name);
            }
        }
        Ok(())
    }

    /// The ant reviewing this one: its `sage` setting, else the file's top-level one; none where that is none or
    /// names the ant itself, for a sage, which has none of its own: a built-in ant, or one another ant of the file
    /// names as its sage, and for an ant whose provider is not sense, which never dreams.
    pub fn reviewed_by(&self) -> Option<UserId> {
        if self.builtin.is_some() || self.is_sage || !super::sage::dreams(self) {
            return None;
        }
        match self.sage.as_ref().unwrap_or(&self.file_sage) {
            Sage::Ant(sage) if *sage != self.name => Some(sage.clone()),
            _ => None,
        }
    }

    pub(super) fn prompt_instructions(&self) -> String {
        [
            (format!("role {}", self.name), self.whoami.as_deref()),
            ("memory".to_owned(), self.memory.as_deref()),
            ("tasks".to_owned(), self.tasks.as_deref()),
        ]
        .into_iter()
        .filter_map(|(role, text)| {
            text.filter(|text| !text.trim().is_empty()).map(|text| format!("[ants {role}]\n{text}"))
        })
        .collect::<Vec<_>>()
        .join("\n\n")
    }
}

/// The ant a file serves unless it sets `messenger = false`: the file's `harness`, with its default model, reasoning
/// effort and context, and otherwise the settings of an ant that sets nothing. Its home and workdir are
/// `system-messenger` in the homes directory (`~/.ants/agents`), created when it starts, and its credentials
/// `system-messenger.creds` in the auth directory (`~/.config/ants/auth`, from `ants auth builtin messenger`) if that
/// file exists, both as `dirs` has them; on a server taking credentials, a machine without that file leaves it to
/// another ([`super::builtins`]).
pub fn builtin_messenger(harness: Option<&str>, dirs: &Dirs) -> Ant {
    builtin(BuiltinAnt::Messenger, harness, dirs)
}

/// The ant a file serves while one of its ants names `system-sage` as its sage (`super::sage::settle`); set up,
/// and left to another machine, as the built-in messenger is ([`builtin_messenger`]), with its own home and
/// credentials. Its shared settings, such as its model and reasoning effort, change as any ant's.
pub fn builtin_sage(harness: Option<&str>, dirs: &Dirs) -> Ant {
    builtin(BuiltinAnt::Sage, harness, dirs)
}

fn builtin(kind: BuiltinAnt, harness: Option<&str>, dirs: &Dirs) -> Ant {
    let name = kind.id();
    let dir = dirs.home_of(name.as_str());
    let creds = dirs.creds_of(name.as_str());
    Ant {
        harness: harness.map(str::to_owned),
        home: Some(dir.clone()),
        creds: creds.is_file().then_some(creds),
        builtin: Some(kind),
        ..Ant::new(name, dir)
    }
}

/// The fallbacks `entries` name for an ant whose own harness is `own` with `settings`: as [`fallback::resolve`] has
/// them, or, of an ant added from a template (`templated`), as [`fallback::inherit`] does; their harnesses approve
/// tools as the ant's `tools` says.
pub(super) fn fallbacks(
    templated: bool,
    entries: &[String],
    own: &Arc<Harness>,
    settings: &ModelSettings,
    harnesses: &Harnesses,
    tools: Option<Tools>,
) -> Result<Vec<Fallback>> {
    let resolve = if templated { fallback::inherit } else { fallback::resolve };
    let mut fallbacks = resolve(entries, own, settings, harnesses)?;
    for fallback in &mut fallbacks {
        let name = fallback.name();
        fallback.harness = Arc::new(fallback.harness.with_tools(tools).with_context(|| format!("fallback {name:?}"))?);
    }
    Ok(fallbacks)
}
