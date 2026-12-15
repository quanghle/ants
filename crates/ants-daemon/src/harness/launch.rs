//! How to start a harness and open sessions in it, for an ant and the thread its sessions serve.

#[cfg(test)]
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agent_client_protocol::v1::schema::McpServer;
use agent_client_protocol::{Agent, Channel, Client, ConnectTo, ConnectionDriver, DynConnectTo};
use ants_proto::ThreadId;

#[cfg(test)]
use super::Protocol;
use super::mcp_sign_in::Report;
use super::native::Runs;
use super::own_turn::OwnTurnReport;
use super::{Harness, McpSignIns, ModelSettings, OwnTurns, Skills, skills};
use crate::monitoring::metrics::Processes;
use crate::permission::PermissionPolicy;
use crate::tasks::gate::AttemptGate;

/// Makes the transport to a fresh harness: a process, or an in-process agent in tests.
pub(crate) type Connector = Arc<dyn Fn() -> DynConnectTo<Client> + Send + Sync>;

/// The MCP servers a session gets.
pub type McpServers = Arc<dyn Fn(&McpSession<'_>) -> Vec<McpServer> + Send + Sync>;

/// A session MCP servers are made for.
#[derive(Debug, Clone, Copy)]
pub struct McpSession<'a> {
    pub thread: &'a ThreadId,
    /// The directory the session works in.
    pub dir: &'a Path,
    /// The harness running it, by its name in the config.
    pub harness: &'a str,
    /// The model the config sets for it, if any.
    pub model: Option<&'a str>,
    /// Whether the harness takes HTTP MCP servers.
    pub http: bool,
}

impl<'a> McpSession<'a> {
    /// A session of `thread` working in `dir`, of a harness taking HTTP MCP servers when `http`.
    #[cfg(test)]
    pub(crate) fn test(thread: &'a ThreadId, dir: &'a Path, http: bool) -> Self {
        Self { thread, dir, harness: "test", model: None, http }
    }
}

/// How to start a harness and open sessions in it.
#[derive(Clone)]
pub struct Launch {
    pub(super) harness: Arc<Harness>,
    pub(super) settings: ModelSettings,
    pub(super) connect: Connector,
    pub(super) cwd: PathBuf,
    pub(super) policy: PermissionPolicy,
    /// The thread the sessions serve, so a permission request can be escalated on it.
    pub(super) thread: Option<ThreadId>,
    pub(super) mcp: Option<McpServers>,
    /// Where the sign-ins to MCP servers of the thread's sessions go.
    pub(super) mcp_sign_ins: Option<McpSignIns>,
    /// Where the turns of their own the thread's sessions start go.
    pub(super) own_turns: Option<OwnTurns>,
    processes: Option<Arc<Processes>>,
    /// The runs of the harness's processes, for a launch of a thread's sessions: what they run in the background can be
    /// read of it.
    pub(super) runs: Option<Runs>,
    pub(super) instructions: String,
    /// The environment the harness process gets over the daemon's, to find its executable; None for an in-process
    /// agent.
    pub(super) process_env: Option<Vec<(String, String)>>,
    /// The ant's confirmed sense skills, offered to the harness once their directory holds one ([`skills`]).
    pub(super) skills: Option<Skills>,
    trail_gate: Option<Arc<AttemptGate>>,
}

impl Launch {
    /// `harness` working in `cwd`, with its own environment and then `env` added to the daemon's.
    pub fn new(
        harness: Arc<Harness>,
        cwd: PathBuf,
        env: Vec<(String, String)>,
        policy: PermissionPolicy,
        settings: ModelSettings,
    ) -> Self {
        let connect = connector(&harness, &settings, env.clone(), Reports::default(), None);
        let process_env = Some(env);
        Self {
            harness,
            settings,
            connect,
            cwd,
            policy,
            thread: None,
            mcp: None,
            mcp_sign_ins: None,
            own_turns: None,
            processes: None,
            runs: None,
            instructions: String::new(),
            process_env,
            skills: None,
            trail_gate: None,
        }
    }

    /// The same launch, running `fallback` instead of the ant's own harness and model.
    #[must_use]
    pub fn with_fallback(&self, fallback: &crate::limits::fallback::Fallback) -> Self {
        let env = self.process_env.clone().unwrap_or_default();
        let connect = connector(&fallback.harness, &fallback.settings, env, self.reports(), self.skills.clone());
        Self { harness: fallback.harness.clone(), settings: fallback.settings.clone(), connect, ..self.clone() }
    }

    /// The name of the harness it starts.
    pub fn harness_name(&self) -> &str {
        &self.harness.name
    }

    /// Whether the harness it starts runs its tools without asking ([`Harness::bypasses_permissions`]).
    pub fn bypasses_permissions(&self) -> bool {
        self.harness.bypasses_permissions()
    }

    pub(crate) fn enforces_trail_gate(&self) -> bool {
        self.harness.enforces_trail_gate()
    }

    /// What to change for its harness to serve task attempts that need a trail before development.
    pub(crate) fn gate_fix(&self) -> String {
        self.harness.gate_fix()
    }

    /// The same launch, for the sessions of a task attempt that needs a trail before development: on the harness's
    /// gating variant ([`Harness::gating`]), whose translator, for a native protocol, checks each tool call against
    /// `trail_gate`; for protocol acp, its sessions ask about each tool call that edits or runs, answered through the
    /// gate ([`PermissionPolicy::for_gate`]). A review's sessions, held to read-only tools already, keep their harness
    /// and rules.
    pub(crate) fn with_trail_gate(self, trail_gate: Option<Arc<AttemptGate>>) -> Self {
        let Some(gate) = trail_gate else { return self };
        let mut launch = Self { trail_gate: Some(gate.clone()), ..self };
        if launch.harness.protocol() == super::native::Protocol::Acp
            && !launch.policy.is_review()
            && let Some(gating) = launch.harness.gating()
        {
            launch.policy = launch.policy.for_gate(gate, launch.harness.bypasses_permissions());
            launch.harness = Arc::new(gating);
        }
        launch.reporting()
    }

    /// The same launch, for sessions reviewing for a sage: on the harness's review variant ([`Harness::reviewing`]),
    /// answering permission requests held to [`ants_proto::REVIEW_ALLOW`] ([`PermissionPolicy::for_review`]). None
    /// when the harness runs its tools unasked and sets no review.
    pub(crate) fn for_review(&self) -> Option<Self> {
        let harness = Arc::new(self.harness.reviewing()?);
        let policy = self.policy.for_review(self.harness.bypasses_permissions());
        Some(Self { harness, policy, ..self.clone() }.reporting())
    }

    /// Why a review is declined on the harness it starts ([`Harness::unheld_review`]).
    pub fn unheld_review(&self) -> Option<String> {
        self.harness.unheld_review()
    }

    /// The same launch, for sessions serving `thread`.
    #[must_use]
    pub fn for_thread(&self, thread: &ThreadId) -> Self {
        Self { thread: Some(thread.clone()), runs: Some(Runs::default()), ..self.clone() }.reporting()
    }

    /// The directory its sessions work in.
    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    /// The same launch, with sessions working in `cwd`.
    #[must_use]
    pub fn in_dir(self, cwd: PathBuf) -> Self {
        Self { cwd, ..self }
    }

    /// The same launch, offering `mcp` to the sessions of each thread.
    #[must_use]
    pub fn with_mcp(self, mcp: McpServers) -> Self {
        Self { mcp: Some(mcp), ..self }
    }

    /// The same launch, sending the sign-ins to MCP servers its sessions serving a thread make to `sign_ins`.
    #[must_use]
    pub fn with_mcp_sign_ins(self, sign_ins: McpSignIns) -> Self {
        Self { mcp_sign_ins: Some(sign_ins), ..self }.reporting()
    }

    /// The same launch, sending the turns of their own its sessions serving a thread start to `own_turns`.
    #[must_use]
    pub fn with_own_turns(self, own_turns: OwnTurns) -> Self {
        Self { own_turns: Some(own_turns), ..self }.reporting()
    }

    pub(crate) fn measuring(self, processes: Option<Arc<Processes>>) -> Self {
        if processes.is_none() {
            return self;
        }
        Self { processes, ..self }.reporting()
    }

    /// Where the sign-ins to MCP servers and the turns of their own of the thread's sessions go, once the thread and
    /// where each goes are known: sessions of no thread, such as the probes of a harness, report none.
    fn reports(&self) -> Reports {
        let thread = self.thread.as_ref();
        Reports {
            sign_ins: thread.zip(self.mcp_sign_ins.clone()).map(|(thread, sink)| Report::new(thread.clone(), sink)),
            own_turns: thread
                .zip(self.own_turns.clone())
                .map(|(thread, sink)| OwnTurnReport::new(thread.clone(), sink)),
            processes: self.processes.clone(),
            runs: self.runs.clone(),
            trail_gate: self.trail_gate.clone(),
        }
    }

    /// The same launch, its harness processes reporting what their sessions do ([`Self::reports`]).
    fn reporting(self) -> Self {
        let Some(env) = self.process_env.clone() else { return self };
        Self { connect: connector(&self.harness, &self.settings, env, self.reports(), self.skills.clone()), ..self }
    }

    /// The same launch, offering its harness `skills` through the harness's own skills mechanism.
    #[must_use]
    pub fn with_skills(self, skills: Skills) -> Self {
        Self { skills: Some(skills), ..self }.reporting()
    }

    /// The skills to offer a session opening now: None until their directory holds one.
    pub(super) fn skills(&self) -> Option<&Skills> {
        skills::offered(self.skills.as_ref()?)
    }

    /// Prepend the ant's instructions to every prompt, including after session/load.
    #[must_use]
    pub fn with_instructions(self, instructions: String) -> Self {
        Self { instructions, ..self }
    }

    pub(super) fn mcp_servers(&self, http: bool) -> Vec<McpServer> {
        match (&self.mcp, &self.thread) {
            (Some(mcp), Some(thread)) => mcp(&McpSession {
                thread,
                dir: &self.cwd,
                harness: &self.harness.name,
                model: self.settings.model.as_deref(),
                http,
            }),
            _ => Vec::new(),
        }
    }

    /// What answers the permission requests of the harness's sessions; its clones share narrowed threads.
    pub(crate) fn policy(&self) -> &PermissionPolicy {
        &self.policy
    }

    /// The same launch, answering permission requests with `policy`.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_policy(self, policy: PermissionPolicy) -> Self {
        Self { policy, ..self }
    }

    #[cfg(test)]
    pub(crate) fn with_transport(connect: Connector, cwd: PathBuf, policy: PermissionPolicy) -> Self {
        let harness = Harness {
            name: "test".to_owned(),
            file: None,
            command: "test".into(),
            protocol: Protocol::Acp,
            args: Vec::new(),
            env: BTreeMap::new(),
            mode: None,
            bypass_permissions: false,
            review: None,
            tools: Default::default(),
            ask: None,
            gate: None,
            context: BTreeMap::new(),
            sign_in: None,
            entra_client_id: None,
            mcp_sign_in: Vec::new(),
            mcp_servers: Vec::new(),
            rate_limited: Vec::new(),
            quota_exhausted: Vec::new(),
            model_unavailable: Vec::new(),
            context_overflow: Vec::new(),
            window: None,
            history_budget: None,
            memory_files: None,
            reports: None,
        };
        Self {
            harness: Arc::new(harness),
            settings: ModelSettings::default(),
            connect,
            cwd,
            policy,
            thread: None,
            mcp: None,
            mcp_sign_ins: None,
            own_turns: None,
            processes: None,
            runs: None,
            instructions: String::new(),
            process_env: None,
            skills: None,
            trail_gate: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_harness(self, harness: Arc<Harness>) -> Self {
        Self { harness, ..self }
    }

    /// The same launch, its harness named `name`.
    #[cfg(test)]
    pub(crate) fn named(self, name: &str) -> Self {
        let harness = Arc::new(Harness { name: name.to_owned(), ..(*self.harness).clone() });
        self.with_harness(harness)
    }

    /// The transport to a fresh harness, its process started in the blocking pool: the fork and exec of a harness, as
    /// of any program, hold the calling thread for the time of the system call, which in a burst of sessions would
    /// hold the runtime's one thread.
    pub(super) async fn transport(&self) -> Started {
        let connect = self.connect.clone();
        match tokio::task::spawn_blocking(super::session::with_cleanup(move || {
            ConnectTo::<Client>::into_channel_and_future(connect())
        }))
        .await
        {
            Ok((channel, driver)) => Started(channel, driver),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => {
                let (channel, peer) = Channel::duplex();
                let error = agent_client_protocol::Error::internal_error().data(format!("starting the harness: {e}"));
                Started(
                    channel,
                    Some(ConnectionDriver::new(async move {
                        drop(peer);
                        Err(error)
                    })),
                )
            }
        }
    }
}

/// A harness's transport whose process, if it has one, is already started ([`Launch::transport`]): the channel to it
/// and the work driving it, as the transport gave them, so a finished connection still closes the harness's stdin and
/// waits for it to exit.
pub(super) struct Started(Channel, Option<ConnectionDriver>);

impl ConnectTo<Client> for Started {
    async fn connect_to(self, client: impl ConnectTo<Agent>) -> agent_client_protocol::Result<()> {
        let Self(channel, driver) = self;
        let relay = ConnectTo::<Client>::connect_to(channel, client);
        match driver {
            Some(driver) => futures::try_join!(relay, driver).map(drop),
            None => relay.await,
        }
    }

    fn into_channel_and_future(self) -> (Channel, Option<ConnectionDriver>) {
        (self.0, self.1)
    }
}

impl fmt::Debug for Launch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Launch")
            .field("harness", &self.harness.name)
            .field("settings", &self.settings)
            .field("cwd", &self.cwd)
            .field("policy", &self.policy)
            .field("thread", &self.thread)
            .finish()
    }
}

/// Where a harness's sessions serving a thread report what they do.
#[derive(Debug, Clone, Default)]
pub(crate) struct Reports {
    /// Their sign-ins to MCP servers.
    pub(crate) sign_ins: Option<Report>,
    /// The turns of their own they start.
    pub(crate) own_turns: Option<OwnTurnReport>,
    pub(crate) processes: Option<Arc<Processes>>,
    /// The runs of their processes.
    pub(crate) runs: Option<Runs>,
    pub(crate) trail_gate: Option<Arc<AttemptGate>>,
}

/// A connector starting `harness` with the ant's `env` and `settings`, its sessions reporting to `reports`, and
/// offering `skills` when it starts.
fn connector(
    harness: &Arc<Harness>,
    settings: &ModelSettings,
    env: Vec<(String, String)>,
    reports: Reports,
    skills: Option<Skills>,
) -> Connector {
    #[cfg(test)]
    if let Some(fake) = fakes::of(&harness.name) {
        return fake;
    }
    let (harness, settings) = (harness.clone(), settings.clone());
    Arc::new(move || {
        let offered = skills.as_ref().and_then(skills::offered);
        match offered.and_then(|offered| skills::env(&harness, &env, &offered.dir)) {
            Some(skills) => harness.agent(&[env.as_slice(), &[skills]].concat(), &settings, reports.clone()),
            None => harness.agent(&env, &settings, reports.clone()),
        }
    })
}

/// In-process harnesses that tests start in place of the processes of the harnesses they name, so a daemon run whole
/// ([`crate::daemon::run_until`]) prompts them.
#[cfg(test)]
pub(crate) mod fakes {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{LazyLock, Mutex};

    use super::Connector;
    use crate::sync::MutexExt as _;

    static FAKES: LazyLock<Mutex<HashMap<String, Connector>>> = LazyLock::new(Mutex::default);
    static INSTALLS: AtomicUsize = AtomicUsize::new(0);

    /// Start `connect` for a harness with a name of its own, `base` and a number no other install has, until the
    /// guard drops: tests running in parallel never share a fake, whatever they call theirs.
    pub(crate) fn install(base: &str, connect: Connector) -> Installed {
        let name = format!("{base}-{}", INSTALLS.fetch_add(1, Ordering::Relaxed));
        let other = FAKES.locked().insert(name.clone(), connect);
        assert!(other.is_none(), "a fake harness {name} is installed already");
        Installed(name)
    }

    pub(super) fn of(name: &str) -> Option<Connector> {
        FAKES.locked().get(name).cloned()
    }

    pub(crate) struct Installed(String);

    impl Installed {
        /// The harness name to configure, which starts the fake.
        pub(crate) fn name(&self) -> &str {
            &self.0
        }
    }

    impl Drop for Installed {
        fn drop(&mut self) {
            FAKES.locked().remove(&self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    //! Fake harnesses installed under one name by tests running in parallel.

    use std::sync::Arc;

    use super::{Connector, fakes};

    #[test]
    fn fakes_installed_under_one_name_coexist_and_each_guard_removes_only_its_own() {
        let connector = || -> Connector { Arc::new(|| unreachable!("never started")) };
        let (first, second) = (connector(), connector());
        let one = fakes::install("same", first.clone());
        let two = fakes::install("same", second.clone());
        assert_ne!(one.name(), two.name());
        assert!(one.name().starts_with("same-") && two.name().starts_with("same-"));
        assert!(fakes::of("same").is_none(), "only the names of the guards start a fake");
        assert!(Arc::ptr_eq(&fakes::of(one.name()).unwrap(), &first));
        assert!(Arc::ptr_eq(&fakes::of(two.name()).unwrap(), &second));

        let dropped = one.name().to_owned();
        drop(one);
        assert!(fakes::of(&dropped).is_none());
        assert!(Arc::ptr_eq(&fakes::of(two.name()).unwrap(), &second), "the other fake stays");
    }
}
