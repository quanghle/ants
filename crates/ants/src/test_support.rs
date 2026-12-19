//! Test helpers shared by the test suites of this crate that need its own code: a nats-server trusting a fresh team,
//! a hub for leaf nodes and uplink credentials. Those needing none of it are in `ants_test_support`.
//! Its submodules hold the fixtures the tests of several modules share.

pub(crate) mod colony;
pub(crate) mod github;
pub(crate) mod hostile;
pub(crate) mod live;
pub(crate) mod orders;
pub(crate) mod presence;
pub(crate) mod render;
pub(crate) mod webhook;
pub(crate) mod worktrees;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ants_daemon::bus;
use ants_proto::{
    ApprovalDecision, ApprovalRequest, JsDomain, Machine, Permissions, Role, UserId, Verdict, inbox_prefix,
};
use ants_test_support::NatsServer;
pub(crate) use ants_test_support::eventually;
use anyhow::Result;
use async_nats::{Client, Event, jetstream};
use chrono::{DateTime, Utc};
use tokio::sync::mpsc;

use crate::auth::{Issue, SERVER_CONF, init, issue_leaf, members};
use crate::credentials::issued::Kind;
use crate::node::members::EnrollApprover;
use crate::tools;

/// How long a patient connection waits for a JetStream answer.
pub(crate) const PATIENT: Duration = Duration::from_secs(30);

/// How long a connection used across a restart of its server waits for a JetStream answer: the restart drops the
/// requests in flight, unanswered, so it waits as long as a connection of async-nats' defaults, as a daemon's does.
pub(crate) const ACROSS_RESTARTS: Duration = Duration::from_secs(5);

/// How long a JetStream request is given to be denied: one denied only goes unanswered.
pub(crate) const DENIAL: Duration = Duration::from_secs(1);

/// Whether `request` fails or goes unanswered within [`DENIAL`], as a denied JetStream request does: a patient
/// connection's requests wait longer, so that a slow answer to an allowed one fails nothing.
pub(crate) async fn denied<T, E>(request: impl Future<Output = Result<T, E>>) -> bool {
    tokio::time::timeout(DENIAL, request).await.map_or(true, |answer| answer.is_err())
}

/// A nats-server trusting a fresh team, whose keys are in its directory.
pub(crate) struct Server(NatsServer);

impl std::ops::Deref for Server {
    type Target = NatsServer;
    fn deref(&self) -> &NatsServer {
        &self.0
    }
}

impl std::ops::DerefMut for Server {
    fn deref_mut(&mut self) -> &mut NatsServer {
        &mut self.0
    }
}

impl Server {
    /// None when nats-server is not installed.
    pub(crate) fn start() -> Option<Self> {
        Self::start_with("", "")
    }

    /// A server trusting a fresh team, with `jetstream` added to its JetStream block and `extra` to its
    /// configuration.
    pub(crate) fn start_with(jetstream: &str, extra: &str) -> Option<Self> {
        NatsServer::spawn_with(|dir| team_conf(dir, jetstream, extra)).map(Self)
    }

    /// A server trusting a fresh team, without `js_ack_fc_v2`, as a hub whose own `feature_flags` block, coming after
    /// the include of its server.conf and so replacing that one's, leaves the flag out: it acks with v1 subjects, which
    /// no credentials of ants allow.
    pub(crate) fn start_v1_acks() -> Option<Self> {
        Self::start_with("", "feature_flags { js_ack_fc_v2: false, js_api_reply_v2: true }\n")
    }

    /// A server trusting a fresh team, with `flags`, a `feature_flags` block of the hub's own, before the include of
    /// its server.conf, whose block then replaces it.
    pub(crate) fn start_flags_before_include(flags: &str) -> Option<Self> {
        NatsServer::spawn_with(|dir| format!("{flags}\n{}", team_conf(dir, "", ""))).map(Self)
    }

    /// A server trusting a fresh team and keeping the accounts pushed to it ([`NatsServer`] with a `full` resolver in
    /// its `jwt` directory), as a host of colonies does.
    pub(crate) fn start_full_resolver() -> Option<Self> {
        NatsServer::spawn_with(|dir| {
            let jwt = dir.join("jwt");
            std::fs::create_dir_all(&jwt).unwrap();
            team_conf(dir, "", &format!("resolver {{ type: full, dir: {jwt:?} }}\n"))
        })
        .map(Self)
    }

    /// A server trusting a fresh team on a port of its own, which a client connected to it reconnects to after a
    /// [`NatsServer::stop`] and [`NatsServer::start_again`].
    pub(crate) fn start_restartable() -> Option<Self> {
        NatsServer::spawn_on(ants_test_support::free_port(), |dir| team_conf(dir, "", "")).map(Self)
    }

    /// Restart it, logging from then on to the file returned, which names each violation of credentials.
    pub(crate) fn restart_logging(&mut self) -> PathBuf {
        self.stop();
        let (conf, log) = (self.dir().join("nats.conf"), self.dir().join("server.log"));
        let with_log = format!("{}\nlog_file: {log:?}\n", std::fs::read_to_string(&conf).unwrap());
        ants_test_support::write_conf(&conf, &with_log);
        self.start_again();
        log
    }

    /// A server trusting a misconfigured `server.conf` whose bus account holds JetStream itself
    /// ([`crate::auth::write_server_conf_team_jetstream`]).
    pub(crate) fn start_with_team_jetstream() -> Option<Self> {
        NatsServer::spawn_with(|dir| {
            init(&dir.join("auth")).unwrap();
            crate::auth::write_server_conf_team_jetstream(&dir.join("auth")).unwrap();
            format!("jetstream {{ store_dir: {:?} }}\ninclude \"auth/{SERVER_CONF}\"\n", dir.join("js"))
        })
        .map(Self)
    }

    pub(crate) fn creds(&self, user: &UserId) -> PathBuf {
        self.creds_in(user, None)
    }

    /// Credentials of `user` issued for `domain`, as `ants auth user` without `--human` does.
    pub(crate) fn creds_in(&self, user: &UserId, domain: Option<&JsDomain>) -> PathBuf {
        let suffix = domain.map_or_default(|d| format!("-{d}"));
        let out = self.dir().join(format!("{user}{suffix}.creds"));
        issue(&self.dir().join("auth"), user, role_of(user), domain, &out).unwrap();
        out
    }

    pub(crate) async fn connect(&self, user: &UserId) -> (Client, jetstream::Context) {
        self.connect_as(user, role_of(user)).await
    }

    /// A connection whose JetStream requests and acks wait as long as a loaded runner may take to answer, for a user
    /// no JetStream request of the test is denied (a human's, say) and for tests asserting no denial by timeout:
    /// [`Server::connect`]'s wait is as short as a denied request's.
    pub(crate) async fn connect_patient(&self, user: &UserId) -> (Client, jetstream::Context) {
        self.connect_patient_as(user, role_of(user)).await
    }

    /// [`Server::connect_patient`] with credentials of `user` issued in `role`: assert a denial on it with [`denied`].
    pub(crate) async fn connect_patient_as(&self, user: &UserId, role: Role) -> (Client, jetstream::Context) {
        let (client, mut js) = self.connect_as(user, role).await;
        js.set_timeout(PATIENT);
        (client, js)
    }

    /// Credentials of `user` issued in `role`.
    pub(crate) fn creds_as(&self, user: &UserId, role: Role) -> PathBuf {
        let creds = self.dir().join(format!("{user}-{role:?}.creds"));
        issue(&self.dir().join("auth"), user, role, None, &creds).unwrap();
        creds
    }

    /// A connection with credentials of `user` issued in `role`.
    pub(crate) async fn connect_as(&self, user: &UserId, role: Role) -> (Client, jetstream::Context) {
        let creds = self.creds_as(user, role);
        let (client, mut js) = bus::connect(&self.url, Some(&creds), None, user, "test").await.unwrap();
        // Denied JetStream requests only time out.
        js.set_timeout(DENIAL);
        (client, js)
    }

    /// A connection that reports the server errors it gets, such as permission violations.
    pub(crate) async fn watched(&self, user: &UserId) -> (Client, mpsc::UnboundedReceiver<String>) {
        self.watched_with(user, &self.creds(user)).await
    }

    /// A connection with `creds` that reports the server errors it gets.
    pub(crate) async fn watched_with(&self, user: &UserId, creds: &Path) -> (Client, mpsc::UnboundedReceiver<String>) {
        self.watched_prefix(&inbox_prefix(user), creds).await
    }

    /// Watch a connection using a role-specific reply prefix.
    pub(crate) async fn watched_prefix(&self, prefix: &str, creds: &Path) -> (Client, mpsc::UnboundedReceiver<String>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let client = async_nats::ConnectOptions::with_credentials_file(creds)
            .await
            .unwrap()
            .custom_inbox_prefix(prefix)
            .event_callback(move |event| {
                let tx = tx.clone();
                async move {
                    if let Event::ServerError(e) = event {
                        let _ = tx.send(e.to_string());
                    }
                }
            })
            .connect(&self.url)
            .await
            .unwrap();
        (client, rx)
    }
}

/// A hub with the JetStream domain `hub` trusting a fresh team, taking leaf nodes on `leaf_port` (see
/// [`ants_test_support::free_port`]), with `extra` added to its configuration.
/// The configuration of a server trusting a fresh team set up in `dir`, with `jetstream` added to its JetStream block
/// and `extra` to it.
fn team_conf(dir: &Path, jetstream: &str, extra: &str) -> String {
    init(&dir.join("auth")).unwrap();
    let store = dir.join("js");
    format!("jetstream {{ store_dir: {store:?}\n{jetstream} }}\ninclude \"auth/{SERVER_CONF}\"\n{extra}")
}

pub(crate) fn spawn_hub(leaf_port: u16, extra: &str) -> Option<NatsServer> {
    NatsServer::spawn_with(|dir| {
        init(&dir.join("auth")).unwrap();
        format!(
            "jetstream {{ store_dir: {:?}, domain: hub }}\ninclude \"auth/{}\"\n\
                 leafnodes {{ listen: \"127.0.0.1:{leaf_port}\", no_advertise: true }}\n{extra}\n",
            dir.join("js"),
            SERVER_CONF
        )
    })
}

/// Issue `out`, uplink credentials of `machine` for the hub's `domain`, for as many ants as they may carry; returns
/// the ants and the error refusing one more.
pub(crate) fn uplink_for_most_ants(
    team: &Path,
    machine: &Machine,
    domain: Option<&JsDomain>,
    out: &Path,
) -> (Vec<UserId>, String) {
    let mut ants = Vec::new();
    loop {
        ants.push(format!("dev-{}", ants.len()).parse().unwrap());
        if let Err(e) = issue_leaf(team, machine, &members(&ants, &[]), &[], EnrollApprover::Without, domain, out) {
            ants.pop();
            return (ants, e.to_string());
        }
    }
}

/// Issue a new NATS user for `user`, an ant or a human, in `role`, for the hub's JetStream domain if it has one, and
/// write its `.creds` file to `out`. Earlier credentials stay valid.
/// The role the tests give `user`: a human's for [`ants_test_support::human`], else an ant's.
pub(crate) fn role_of(user: &UserId) -> Role {
    if *user == ants_test_support::human() { Role::Human } else { Role::Ant }
}

pub(crate) fn issue(dir: &Path, user: &UserId, role: Role, js_domain: Option<&JsDomain>, out: &Path) -> Result<()> {
    issue_with(dir, user, role.into(), Permissions::for_user(user, role).with_js_domain(js_domain), out)
}

/// Issue a new NATS user for `user`, of `kind`, with `permissions`, write its `.creds` file to `out` and record its
/// key ([`crate::credentials::issued::record`]). A human's are for a new device ([`Issue`]).
pub(crate) fn issue_with(dir: &Path, user: &UserId, kind: Kind, permissions: Permissions, out: &Path) -> Result<()> {
    Issue::new(dir, user, kind, permissions).into_file(out).map(drop)
}

/// Add a team `team`, of no member, to the team directory with `js`, a human's, creating `ants_teams` when missing.
pub(crate) async fn put_team(js: &jetstream::Context, team: &str) {
    if js.get_stream(ants_proto::subject::kv_stream(ants_proto::TEAMS_BUCKET)).await.is_err() {
        js.create_stream(ants_daemon::hub::teams_config()).await.unwrap();
    }
    let kv = ants_daemon::teams::open(js, None).await.unwrap();
    let (mut directory, last) = ants_daemon::teams::read_checked(&kv).await.unwrap();
    let team = ants_proto::Team::unled(team.parse().unwrap(), ants_test_support::human());
    directory.create(team, None).unwrap();
    assert!(ants_daemon::teams::write(&kv, &directory, last).await.unwrap());
}

/// How reads of a bucket fail.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Unread {
    /// The next one gets no answer in time.
    Silent,
    /// No stream answers for the bucket for a second, as while the hub starts.
    NoStream,
}

/// Have direct gets of `bucket` fail as `unread` says, from now on.
pub(crate) async fn fail_reads(server: &Server, bucket: &str, unread: Unread) {
    let creds = server.dir().join(format!("all-{bucket}.creds"));
    let all = Permissions { publish: vec![">".to_owned()], subscribe: vec![">".to_owned()] };
    issue_with(&server.dir().join("auth"), &ants_test_support::human(), Kind::Human, all, &creds).unwrap();
    let options = async_nats::ConnectOptions::with_credentials_file(&creds).await.unwrap();
    let js = jetstream::new(options.connect(&server.url).await.unwrap());
    let stream = ants_proto::subject::kv_stream(bucket);
    let mut config = js.get_stream(&stream).await.unwrap().cached_info().config.clone();
    config.allow_direct = false;
    js.update_stream(&config).await.unwrap();
    let mut reads = js.client().subscribe(format!("$JS.API.DIRECT.GET.{stream}")).await.unwrap();
    if unread == Unread::NoStream {
        reads.unsubscribe().await.unwrap();
    }
    js.client().flush().await.unwrap();
    tokio::spawn(async move {
        match unread {
            Unread::Silent => drop(futures::StreamExt::next(&mut reads).await),
            Unread::NoStream => tokio::time::sleep(Duration::from_secs(1)).await,
        }
        config.allow_direct = true;
        js.update_stream(&config).await.unwrap();
    });
}

/// Answer the pending tool request `id` picks (see [`tools::find`]) as the human, and wait until JetStream has stored
/// the decision ([`tools::answer_request`]).
pub(crate) async fn answer(
    js: &jetstream::Context,
    stream: &jetstream::stream::Stream,
    id: &str,
    verdict: Verdict,
    now: DateTime<Utc>,
) -> Result<ApprovalDecision> {
    let (seq, request) = tools::find(stream, id).await?;
    let answer = tools::Answer { seq, request: &request, verdict, by: &ants_test_support::human(), now };
    tools::answer_request(js, stream, &answer).await
}

/// The next approval request on `stream` that no one decided, once there is one.
pub(crate) async fn undecided_request(stream: &jetstream::stream::Stream) -> ApprovalRequest {
    let mut asked = None;
    eventually("an approval request waits for a decision", async || {
        let mut pending = Vec::new();
        for (_, request) in tools::requests(stream).await.unwrap() {
            if tools::decision(stream, &request).await.unwrap().is_none() {
                pending.push(request);
            }
        }
        asked = pending.pop();
        asked.is_some()
    })
    .await;
    asked.unwrap()
}

/// What is logged while the guard of [`Logged::capture`] lives on this thread, as fmt writes it.
#[derive(Clone, Default)]
pub(crate) struct Logged(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Logged {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Logged {
    /// Log from now on, up to INFO, into the returned record; until the guard is dropped.
    pub(crate) fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let logged = Self::default();
        let writer = logged.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .with_max_level(tracing::Level::INFO)
            .finish();
        (logged, tracing::subscriber::set_default(subscriber))
    }

    /// The lines at `level` naming `what`.
    pub(crate) fn lines(&self, level: &str, what: &str) -> Vec<String> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        text.lines().filter(|l| l.contains(level) && l.contains(what)).map(str::to_owned).collect()
    }
}
