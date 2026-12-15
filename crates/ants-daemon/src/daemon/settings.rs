//! The settings an ant is served with ([`super::Config`]).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use ants_proto::{BuiltinAnt, JsDomain, UserId};

use crate::escalation::Chain;
use crate::harness::{Harness, ModelSettings, PromptLimits};
use crate::limits::caps::Caps;
use crate::publish::Publish;

/// The settings an ant is served with, grouped by what uses them.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub ant: UserId,
    /// How the daemon reaches the bus.
    pub connection: Connection,
    /// What the ant's colony entry shows of it, and how the daemon holds that entry.
    pub presence: Presence,
    /// What the ant's harnesses run, where and with what.
    pub harness: HarnessSettings,
    /// How many harnesses run at once, and for how long.
    pub pooling: Pooling,
    /// Whether each thread works in its own git worktree, and what becomes of its branch.
    pub worktrees: WorktreeSettings,
    /// Who the ant answers to and what it may do unasked.
    pub policy: Policy,
    /// What the ant may spend.
    pub spending: Spending,
    /// Where the ant keeps its files, and when the bus's storage filling up is told.
    pub storage: Storage,
    /// What serves the ant's identity, memories and work.
    pub provider: crate::provider::Setting,
    /// For a manager ant of an `[[ant_template]]`, what adds the ants its `request_ant` tool asks for.
    pub requester: crate::mcp::Requester,
    /// Whether the ant is paused, and since when and by whom; equal to any other, so that pausing or resuming alone
    /// restarts no harness ([`crate::pause::Pause::replace`]).
    pub pause: crate::pause::Pause,
    /// How the daemon starts the ant's tasks by itself.
    pub dispatch: Dispatch,
    /// The ant's settings this machine's config sets otherwise than its shared settings, which the ant runs with
    /// ([`crate::profile::shared`]), as its colony entry reports them; equal to any other, so that a change of drift alone
    /// restarts no harness ([`crate::profile::shared::Drift::replace`]).
    pub drift: crate::profile::shared::Drift,
    /// The zone the times of day of the ant's sense reminders are read in: the config file's `timezone`; UTC when
    /// None.
    pub timezone: Option<jiff::tz::TimeZone>,
}

/// How the daemon starts the ant's tasks by itself ([`crate::tasks::dispatch`]): the ant's `dispatch`, `trails`,
/// `max_building`, `max_parked_on_review` and `max_held` keys; and how long their waits last naming no deadline, the file's `[waits]`; and the clocks of the tasks of the boards the ant leads, the file's
/// `[clocks]` ([`crate::tasks::leads`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Dispatch {
    pub on: bool,
    /// Whether the ant's task attempts need a trail, as far as the ant's own key says
    /// ([`crate::colony::settings::TrailSwitches`]).
    pub trails: ants_proto::TrailRule,
    pub max_building: usize,
    pub max_parked_on_review: usize,
    pub max_held: Option<u32>,
    pub deadlines: crate::tasks::waits::Deadlines,
    pub clocks: crate::tasks::leads::Clocks,
}

impl Config {
    /// What the dispatcher of the ant starts by ([`crate::tasks::dispatch::Settings`]).
    pub fn dispatching(&self) -> crate::tasks::dispatch::Settings {
        crate::tasks::dispatch::Settings {
            on: self.dispatch.on,
            max_harnesses: self.pooling.max_harnesses,
            max_building: self.dispatch.max_building,
            max_parked_on_review: self.dispatch.max_parked_on_review,
            max_held: self.dispatch.max_held.map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
            capabilities: self.presence.capabilities.clone(),
        }
    }
}

/// How the daemon reaches the bus.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
    pub nats_url: String,
    /// Credentials file of the ant, when the server requires them.
    pub creds: Option<PathBuf>,
    /// JetStream domain of the hub, if it has one.
    pub js_domain: Option<JsDomain>,
}

/// What the ant's colony entry shows of it, besides its harness and chain, and how the daemon holds that entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Presence {
    /// The ant's role instructions, shared in the colony.
    pub whoami: Option<String>,
    /// Capabilities the ant advertises in the colony.
    pub capabilities: Vec<String>,
    /// The machine the ant's colony entry and notices name; the host name when None.
    pub machine: Option<String>,
    /// Built-in ants serve only while holding their colony entry ([`crate::colony::hold`]).
    pub builtin: Option<BuiltinAnt>,
    /// The `[[ant_template]]` the ant was added from, whose `ants signer` renews its credentials while it lives.
    pub template: Option<String>,
}

/// What the ant's harnesses run, where and with what.
#[derive(Debug, Clone, PartialEq)]
pub struct HarnessSettings {
    pub harness: std::sync::Arc<Harness>,
    pub model_settings: ModelSettings,
    /// Harnesses and models tried in order while the ant's own harness cannot serve.
    pub fallbacks: Vec<crate::limits::fallback::Fallback>,
    /// Directory the harness works in.
    pub workdir: PathBuf,
    pub env: BTreeMap<String, String>,
    /// Role, memory and task instructions prepended to every prompt.
    pub instructions: String,
    /// The role, memory and task instructions as set, which a human's read of the ant's memories shows
    /// ([`ants_proto::MemoriesRequest`]).
    pub core: ants_proto::CoreMemories,
    /// Limits on every prompt.
    pub limits: PromptLimits,
}

/// How many harnesses run at once, and for how long.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Pooling {
    /// Most harness processes alive at once; the least recently used idle one stops to make room.
    pub max_harnesses: usize,
    /// A thread's harness stops after this long without a message, and resumes its session on the next one.
    pub idle_timeout: Duration,
    /// When memory is low, and the harnesses run at most while it is ([`crate::limits::pressure`]).
    pub(crate) memory_pressure: crate::limits::pressure::Settings,
    /// Trail workers computing at once across the process's runs ([`crate::trail::Conducting::workers`]).
    pub trail_workers: usize,
}

/// Whether each thread works in its own git worktree, and what becomes of its branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorktreeSettings {
    /// Each thread works in its own git worktree of the workdir's repository, under the home ([`crate::worktrees::Worktrees`]); unset,
    /// [`crate::worktrees::per_thread`] decides at start.
    pub per_thread: Option<bool>,
    /// Where a thread's new worktree branch starts ([`crate::worktrees::Worktrees::with_base`]).
    pub base: crate::worktrees::Base,
    /// Bytes the ant's worktrees may take on disk: the ant's `worktree_cap`.
    pub cap: u64,
    /// The file's `[worktree_sweep]` table: the floor of the worktrees' disk and when build outputs go for room.
    pub sweep: crate::worktrees::sweep::Settings,
    /// What becomes of a thread's worktree branch holding new commits ([`crate::publish`]).
    pub(crate) publish: Publish,
}

/// Who the ant answers to and what it may do unasked.
#[derive(Debug, Clone, PartialEq)]
pub struct Policy {
    /// The default human, who gets escalations and notices of threads with no owner.
    pub human: UserId,
    /// Tool requests the harness may run without asking (see [`crate::permission`] for the rules). Every other one
    /// goes to the human on `ants.approvals.<ant>`.
    pub allow: Vec<String>,
    /// How long a tool request waits for the human before it is rejected.
    pub approval_timeout: Duration,
    /// The ant's escalation chain, published in the colony, and its limits.
    pub escalation: Chain,
    /// Redact secrets from what the ant publishes ([`crate::secrets::redact`]).
    pub redact: bool,
    /// The ant reviewing this one, its sage ([`crate::config::Ant::reviewed_by`]), published in its colony entry; none
    /// for a sage, which has none of its own, or where reviews are off.
    pub sage: Option<UserId>,
    /// The config's `[admin] remote`: false refuses humans' reads of the ant's memories, as the machine refuses every
    /// admin order.
    pub remote_admin: bool,
}

/// What the ant may spend.
#[derive(Debug, Clone, PartialEq)]
pub struct Spending {
    /// Token and cost caps of each thread and of the ant.
    pub caps: Caps,
    /// The share of a cap, in percent, past which a human is warned once; 0 for never.
    pub warn_percent: u8,
    /// The daily caps the ant shares with the other ants added from its template, if any.
    pub pool: Option<crate::limits::caps::Pool>,
}

/// Where the ant keeps its files, and when the bus's storage filling up is told.
#[derive(Debug, Clone, PartialEq)]
pub struct Storage {
    /// The ant's own files (usually `~/.ants/agents/<ant>`).
    pub home: PathBuf,
    /// When to warn a human of JetStream storage filling up.
    pub jetstream: crate::monitoring::storage::Settings,
}

impl Config {
    /// What the ant's inbox takes of its settings.
    pub(super) fn inbox(&self) -> super::InboxSettings<'_> {
        super::InboxSettings {
            builtin: self.presence.builtin,
            pause: &self.pause,
            drift: &self.drift,
            limits: self.harness.limits,
            home: &self.storage.home,
        }
    }
}
