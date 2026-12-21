//! Ants added by manager ants, signed on the machine holding the account key: a manager asks for an ant from a
//! template over NATS ([`ask`], behind its `request_ant` tool), and `ants signer` there ([`serve`]) signs its
//! credentials when the request keeps within the signer's own copy of the template's policy, asks the humans through
//! the approvals path otherwise, and refuses what it can never sign. A manager retires an ant it added the same way
//! ([`retire`], behind its `retire_ant` tool): the signer revokes the ant's keys ([`revoke_added`]) and pushes the
//! account to the hub, so the name and its place under the template's `max_ants` are free again.
//!
//! Requests are core NATS messages and stored nowhere, as enrollment requests are ([`crate::credentials::enroll`]): the manager's
//! machine repeats its request every [`ENROLL_REPEAT`] until an answer comes or it stops waiting
//! ([`AntRequest::expires_at`]), and the signer answers each repeat of a request it decided the same way, renewing only the
//! uplink credentials anew when they changed since.
//!
//! The signer answers ants' reactions requests as well ([`reactions::serve`]): an ant's credentials neither read nor
//! write the reactions bucket, so the signer lists the reactions to a message for the ant, and adds or removes the
//! ant's own, once it found the ant reads the message, and ants' trail saves ([`keeper::serve`]): an ant's credentials
//! write no saved trail, whose key names no saver, so the signer saves a trail for the ant as its own, and replaces or
//! removes only one the ant saved, and ants' team changes ([`teams::keeper::serve`]): no ant writes the team
//! directory, one entry for every team, so the signer changes for a lead only the teams it manages. It also registers humans' devices after a GitHub sign-in, and
//! renews the credentials such registrations granted ([`crate::signing::registrar`]), and answers the enrollment requests a
//! machine's daemon sends carrying an admin's order to add or retire an ant there ([`ordered`]). Each time it connects,
//! it records its machine as the one holding the account key ([`AccountHolder`]), for `ants chat` and `ants machines`
//! elsewhere to name it. While connected, it creates the buckets held in memory again when a restart of
//! nats-server dropped them, as no ant's daemon or web page may create a bucket.
//!
//! The signer trusts only what it can check itself: the request is signed by the manager's credentials of the team's
//! account, and its template is read from the signer's own config file ([`config::signer_templates`]), never taken
//! from the manager's machine. How many ants a template has is counted from the keys the bus issued
//! ([`issued::Issued::template`]), live ones only.

use ants_daemon::bus::{self, relayed};
use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ants_daemon::colony;
use ants_daemon::config;
use ants_daemon::monitoring::metrics;
use ants_daemon::profile::template::{AntTemplate, Request};
use ants_daemon::records::direct_kv::DirectKv;
use ants_daemon::records::reactions;
use ants_daemon::teams;
use ants_daemon::trail::keeper;
use ants_proto::{
    ACCOUNT_HOLDER_KEY, ANTS_VERSION, AccountHolder, AntReply, AntRequest, ApprovalDecision, ApprovalRequest,
    DEVICES_BUCKET, ENROLL_REPEAT, EnrollLeaf, JsDomain, MACHINES_BUCKET, Permissions, STREAM, ThreadId, ToolCall,
    UserId, Verdict, subject,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream::stream::DirectGetErrorKind;
use chrono::{DateTime, Utc};
use futures::StreamExt as _;

use crate::auth;
use crate::credentials::approver::Approver;
use crate::credentials::issued;
use crate::credentials::revoke;
use crate::node::{members, outbox};
use crate::signing::registrar::{self, Registrar};

mod asking;
mod feedback;
mod ordered;
mod renewing;

pub use asking::{Requester, Retired, ask, retire};

/// Most requests of one manager waiting for a human at once; more are refused.
const MAX_WAITING: usize = 3;
/// How often the signer looks for the humans' decisions on the requests it asked them about.
pub const TICK: Duration = Duration::from_secs(1);
/// Least time a request must have left for a human to be asked about it.
const LEAST_ASKING: Duration = Duration::from_secs(10);
/// Every how many ticks the signer creates the buckets held in memory that a restart of nats-server dropped
/// ([`ants_daemon::hub::IN_MEMORY`]): at [`TICK`], twice per heartbeat of a presence
/// ([`ants_proto::PRESENCE_HEARTBEAT`]), so a web page's is stored again at its next heartbeat or the one after.
const BUCKET_TICKS: u32 = 5;

/// How `ants signer` runs.
pub struct Options<'a> {
    /// The config file whose `[[ant_template]]` tables are the policy.
    pub config: &'a Path,
    /// How long a human has to decide on a request outside the policy, at most until the manager stops waiting, or on
    /// a registration outside the registration policy, at most until its request expires.
    pub approval_timeout: Duration,
    /// How long it stays connected with one set of the credentials it issues itself ([`crate::credentials::approver::AUTO_RECONNECT`]).
    pub reconnect: Duration,
    /// How often it looks for decisions ([`TICK`]); every few ticks, it creates the buckets held in memory found
    /// missing.
    pub tick: Duration,
    /// Serve health and human reply feedback metrics on this address, if given.
    pub metrics: Option<SocketAddr>,
}

/// What the signer did with a request.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// Signed, within the policy (`human: false`) or on a human's approval.
    Approved { human: bool },
    /// Refused, and why.
    Refused(String),
    /// Asked the humans with approval request `id`, as the request is outside the policy for the reason given.
    Asked { id: ants_proto::Uuid, why: String },
    /// Retired, revoking `revoked` keys, the push of the account to the hub failing with `push_error` if it did.
    Retired { revoked: usize, push_error: Option<String> },
}

/// What approved a request the signer signs: the template's policy, a human, or either of them before, when the ant's
/// user JWT was signed.
#[derive(PartialEq, Eq)]
enum ApprovedBy {
    Policy,
    Human,
    Earlier(String),
}

/// Print what the signer did with `request`.
pub fn print(request: &AntRequest, event: &Event) {
    if request.retire {
        let asked = format!(
            "{} retiring {} (key {}, host {})",
            request.manager, request.name, request.public_key, request.host
        );
        match event {
            Event::Retired { revoked, push_error: None } => println!("retired for {asked}: {revoked} keys revoked"),
            Event::Retired { revoked, push_error: Some(e) } => println!(
                "retired for {asked}: {revoked} keys revoked, but recording or enforcing the revocations failed ({e}): `ants auth push`"
            ),
            Event::Refused(reason) => println!("refused {asked}: {reason}"),
            other => println!("{asked}: {other:?}"),
        }
        return;
    }
    let asked = format!(
        "{} for {} from template {} (key {}, host {})",
        request.manager, request.name, request.template, request.public_key, request.host
    );
    match event {
        Event::Approved { human: false } => println!("signed {asked}: within the template's policy"),
        Event::Approved { human: true } => println!("signed {asked}: a human approved"),
        Event::Refused(reason) => println!("refused {asked}: {reason}"),
        Event::Asked { id, why } => {
            println!("asked the humans about {asked}, as {why}: `ants tools approve|reject {}/{id}`", request.manager);
        }
        Event::Retired { .. } => println!("retired {asked}"),
    }
}

/// What [`Signer::judge`] makes of a request.
enum Judgement {
    Approve,
    Ask(String),
    Refuse(String),
}

/// A request a human is asked about, and the approval request asking.
struct Waiting {
    request: AntRequest,
    approval: ApprovalRequest,
}

/// `ants signer`: answer the ant requests of manager ants ([`AntRequest`]) over the server at `url`, signing with the
/// account key in the auth directory `dir`, ants' reactions requests ([`reactions::serve`]), trail saves
/// ([`keeper::serve`]), team changes ([`teams::keeper::serve`]) and task changes
/// ([`ants_daemon::tasks::keeper::serve`]), until `stop` completes. Each run connects afresh every
/// [`Options::reconnect`], with credentials it issues itself, and reads the revocations again; the templates are read
/// for each request. Calls `report` with what it did with each request.
pub async fn serve(
    url: &str,
    dir: &Path,
    js_domain: Option<&JsDomain>,
    options: &Options<'_>,
    mut report: impl FnMut(&AntRequest, &Event),
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let (_metrics, feedback) = if let Some(addr) = options.metrics {
        let feedback = Arc::new(feedback::Feedback::default());
        (Some(metrics::start(addr, feedback.clone()).await?), Some(feedback))
    } else {
        (None, None)
    };
    let mut signer =
        Signer { url, dir, options, answered: HashMap::new(), renewals: HashMap::new(), waiting: Vec::new() };
    let mut registrar = Registrar::new(url, dir, options.config, js_domain, options.approval_timeout, registrar::print);
    let http_registrations = registrar::http::Registrations::new(dir, options.config, js_domain)?;
    let mut ordered = ordered::Ordered::default();
    let holder = holder(options.config).await;
    tokio::pin!(stop);
    loop {
        let approver = Approver::connect_signer(url, dir, js_domain, crate::credentials::approver::LISTEN).await?;
        let _feedback = feedback.as_ref().map(|feedback| feedback.start(&approver));
        record_holder(&approver, js_domain, &holder).await;
        let mut requests = relayed::subscribe(&approver.client, subject::ALL_ANT_REQUESTS).await?;
        let mut logins = relayed::subscribe(&approver.client, subject::ALL_LOGIN_REQUESTS).await?;
        let mut renewals = relayed::subscribe(&approver.client, subject::ALL_RENEW_REQUESTS).await?;
        let mut registrations = relayed::subscribe(&approver.client, subject::REGISTRATION_API).await?;
        let mut enrollments = relayed::subscribe(&approver.client, subject::ALL_ENROLL_REQUESTS).await?;
        let _services = signer_services(&approver, js_domain).await?;
        let _buckets = AbortOnDrop(tokio::spawn(keep_in_memory(approver.hub().clone(), options.tick * BUCKET_TICKS)));
        approver.client.flush().await?;
        let until = tokio::time::sleep(options.reconnect);
        let mut ticks = tokio::time::interval(options.tick);
        tokio::pin!(until);
        loop {
            tokio::select! {
                msg = requests.next() => {
                    let msg = msg.context("the NATS connection closed")?;
                    unanswered(signer.heard(&approver, &msg, &mut report).await)?;
                }
                msg = logins.next() => {
                    let msg = msg.context("the NATS connection closed")?;
                    registrar.heard(&approver, &msg).await?;
                }
                msg = renewals.next() => {
                    let msg = msg.context("the NATS connection closed")?;
                    registrar.renewal(&approver, &msg).await?;
                    signer.renewal(&approver, &msg).await?;
                }
                msg = registrations.next() => {
                    let msg = msg.context("the NATS connection closed")?;
                    registration_relay(&approver, &http_registrations, &msg).await?;
                }
                msg = enrollments.next() => {
                    let msg = msg.context("the NATS connection closed")?;
                    unanswered(ordered.heard(&approver, url, &msg).await)?;
                }
                update = registrar.next() => registrar.progressed(&approver, update).await?,
                _ = ticks.tick() => {
                    registrar.expire();
                    registrar.sweep();
                    registrar.look(&approver).await?;
                    signer.look(&approver, &mut report).await?;
                }
                () = &mut until => break,
                () = &mut stop => return Ok(()),
            }
        }
    }
}

async fn signer_services(approver: &Approver, js_domain: Option<&JsDomain>) -> Result<Vec<AbortOnDrop>> {
    let client = approver.client.clone();
    let hub = approver.hub().clone();
    let answering =
        reactions::serve(client.clone(), hub.clone(), js_domain.cloned(), reactions::Answering::ListsAndChanges);
    let keeping = keeper::serve(client.clone(), hub.clone(), js_domain.cloned());
    let teams = teams::keeper::serve(client.clone(), hub.clone(), js_domain.cloned());
    let admins = ants_daemon::tasks::keeper::AdminVerifier {
        accounts: vec![approver.account.clone()],
        devices: DirectKv::new(approver.hub(), js_domain, DEVICES_BUCKET).await?,
    };
    let tasks = ants_daemon::tasks::keeper::serve(client, hub, js_domain.cloned(), Some(admins));
    Ok(vec![
        AbortOnDrop(tokio::spawn(async move {
            if let Err(e) = answering.await {
                tracing::warn!("answering reactions requests until the next reconnect: {e:#}");
            }
        })),
        AbortOnDrop(tokio::spawn(async move {
            if let Err(e) = keeping.await {
                tracing::warn!("answering trail saves until the next reconnect: {e:#}");
            }
        })),
        AbortOnDrop(tokio::spawn(async move {
            if let Err(e) = teams.await {
                tracing::warn!("answering team changes until the next reconnect: {e:#}");
            }
        })),
        AbortOnDrop(tokio::spawn(async move {
            if let Err(e) = tasks.await {
                tracing::warn!("answering task changes until the next reconnect: {e:#}");
            }
        })),
    ])
}

async fn registration_relay(
    approver: &Approver,
    registrations: &registrar::http::Registrations,
    message: &async_nats::Message,
) -> Result<()> {
    let Some(reply) = message.reply.as_ref() else { return Ok(()) };
    let (prefix, id) = reply.rsplit_once('.').context("invalid HTTP registration reply subject")?;
    if prefix != "ants.registration.api.reply" || uuid::Uuid::parse_str(id).is_err() {
        return Ok(());
    }
    let call = match serde_json::from_slice(&message.payload) {
        Ok(call) => call,
        Err(error) => {
            tracing::warn!(%error, "invalid HTTP registration relay");
            return Ok(());
        }
    };
    let answer = registrations.call(&call).await;
    approver.client.publish(reply.clone(), serde_json::to_vec(&answer)?.into()).await?;
    approver.client.flush().await?;
    Ok(())
}

/// How long the credentials of an ant added from `template` are valid, as the signer's own config file says: the
/// default when the file does not load or lacks the template, as with the request a human approved though no template
/// of the signer's allows it.
pub(crate) fn template_ttl(config: &Path, template: &str) -> Duration {
    config::signer_templates(config)
        .ok()
        .and_then(|templates| templates.into_iter().find(|t| t.name == template))
        .map_or(ants_daemon::profile::template::DEFAULT_TTL, |t| t.ttl)
}

/// What came of a request heard: one failing with an error that may pass ([`bus::passing`]) is neither answered nor
/// remembered, and the machine asks again.
fn unanswered(heard: Result<()>) -> Result<()> {
    heard.or_else(|e| {
        if !bus::passing(&e) {
            return Err(e);
        }
        #[cfg(test)]
        let _ = tests::UNANSWERED.try_with(|signal| signal.notify_one());
        tracing::warn!(error = format!("{e:#}"), "leaving a request unanswered until it is sent again");
        Ok(())
    })
}

/// The record of this machine holding the account key: its name as the `[host]` table of the config file at `config`
/// names it, else as its top-level `machine` does if that is a machine name, else the first label of its host name.
async fn holder(config: &Path) -> AccountHolder {
    let hostname = colony::machine().await;
    let host = config::Summary::load(config).map_or_else(|_| config::HostSettings::default(), |summary| summary.host);
    AccountHolder {
        machine: host.machine_or(&hostname),
        hostname,
        version: ANTS_VERSION.to_owned(),
        updated_at: Utc::now(),
    }
}

/// Put `holder` in [`MACHINES_BUCKET`], as of now, for machines without the account key to name this one; a failure is
/// only warned about, as answering requests goes on without it.
async fn record_holder(approver: &Approver, js_domain: Option<&JsDomain>, holder: &AccountHolder) {
    let holder = AccountHolder { updated_at: Utc::now(), ..holder.clone() };
    let put = async {
        let kv = DirectKv::new(approver.hub(), js_domain, MACHINES_BUCKET).await?;
        kv.put(ACCOUNT_HOLDER_KEY, serde_json::to_vec(&holder)?).await
    };
    if let Err(e) = put.await {
        tracing::warn!(
            error = format!("{e:#}"),
            "recording where the account key is failed; `ants init` creates the {MACHINES_BUCKET} bucket"
        );
    }
}

/// Create the buckets held in memory that are missing ([`ants_daemon::hub::ensure_in_memory`]) now and again every
/// `every`, for the heartbeats of daemons and web pages, whose credentials create no bucket, to be stored again after a
/// restart of nats-server. Its own task, so that a hub slow to answer holds up no request.
async fn keep_in_memory(hub: async_nats::jetstream::Context, every: Duration) {
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        if let Err(e) = Box::pin(ants_daemon::hub::ensure_in_memory(&hub)).await {
            tracing::debug!(error = format!("{e:#}"), "creating the buckets held in memory");
        }
    }
}

pub(crate) struct AbortOnDrop(pub(crate) tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Signer<'a> {
    url: &'a str,
    dir: &'a Path,
    options: &'a Options<'a>,
    /// The answer to each manager, ant, key and whether to retire it, with the leaf node and its uplink credentials the
    /// request carried: a machine that missed it asks again and gets the same.
    answered: HashMap<Key, (AntReply, DateTime<Utc>, Option<EnrollLeaf>)>,
    /// The answer to each renewal of an added ant's credentials, by name and new key, since when: a holder that missed
    /// it asks again and gets the same, rather than a second key in the registry.
    renewals: HashMap<(String, String), (tokio::time::Instant, ants_proto::RenewReply)>,
    waiting: Vec<Waiting>,
}

type Key = (UserId, UserId, String, bool);

fn key(request: &AntRequest) -> Key {
    (request.manager.clone(), request.name.clone(), request.public_key.clone(), request.retire)
}

impl Signer<'_> {
    async fn heard(
        &mut self,
        approver: &Approver,
        msg: &async_nats::Message,
        report: &mut impl FnMut(&AntRequest, &Event),
    ) -> Result<()> {
        let request = match serde_json::from_slice::<AntRequest>(&msg.payload) {
            Ok(request) => request,
            Err(e) => {
                tracing::warn!(subject = %msg.subject, error = %e, "ignoring a malformed ant request");
                return Ok(());
            }
        };
        if let Err(e) =
            request.check_subject(&msg.subject).map_err(anyhow::Error::from).and_then(|()| check(approver, &request))
        {
            tracing::warn!(manager = %request.manager, ant = %request.name, "ignoring an ant request: {e:#}");
            return Ok(());
        }
        if let Some((reply, _, asked)) = self.answered.get(&key(&request)) {
            let changed = asked.as_ref().zip(request.leaf.as_ref());
            let changed = changed.is_some_and(|(asked, now)| asked.machine == now.machine && asked.jwt != now.jwt);
            match reply {
                // Only the uplink is renewed again, for the ant signed already.
                AntReply::Approved { jwt, .. } if changed => {
                    let by = ApprovedBy::Earlier(jwt.clone());
                    return self.sign(approver, &request, by, report).await;
                }
                AntReply::Retired { .. } if changed => {}
                _ => return answer(approver, reply).await,
            }
        }
        if self.waiting.iter().any(|w| key(&w.request) == key(&request)) {
            return Ok(());
        }
        if request.retire {
            return self.retire(approver, &request, report).await;
        }
        let free = crate::teams::check_no_team_read(approver.hub(), approver.js_domain(), &request.name).await;
        let judgement = match free.and_then(|()| self.judge(&request)) {
            Ok(judgement) => judgement,
            Err(e) if bus::passing(&e) => return Err(e.context(format!("{}'s request", request.manager))),
            Err(e) => Judgement::Refuse(format!("{e:#}")),
        };
        match judgement {
            Judgement::Approve => self.sign(approver, &request, ApprovedBy::Policy, report).await,
            Judgement::Refuse(reason) => self.refuse(approver, &request, reason, report).await,
            Judgement::Ask(why) => self.ask_humans(approver, request, why, report).await,
        }
    }

    /// Whether `request`, proven the manager's ([`check`]), may be signed: never when its name is no ant's to take,
    /// at once when it keeps within the policy, else on a human's approval, saying why.
    fn judge(&self, request: &AntRequest) -> Result<Judgement> {
        let (manager, name) = (&request.manager, &request.name);
        let refuse = |why: String| Ok(Judgement::Refuse(why));
        if *name == *manager {
            return refuse(format!("{name} cannot be an ant added by {manager}"));
        }
        if let Err(e) = auth::check_not_reserved(name) {
            return refuse(format!("{e:#}"));
        }
        let asked: Request = match serde_json::from_str(&request.request) {
            Ok(asked) => asked,
            Err(e) => return refuse(format!("the settings asked for do not read as a template request: {e}")),
        };
        // Before a human is asked: no approval makes room on an uplink the hub would refuse.
        if let Err(e) = self.uplink(request) {
            return refuse(format!("{e:#}"));
        }
        let issued = live(self.dir)?;
        if issued.iter().any(|i| i.name == manager.as_str() && i.template.is_some()) {
            return refuse(format!("{manager} was added from a template, and added ants never add ants"));
        }
        if let Some(other) = issued.iter().find(|i| i.name == name.as_str() && i.key != request.public_key) {
            return refuse(format!("the bus holds credentials named {name} already (key {})", other.key));
        }
        let waiting = self.waiting.iter().filter(|w| w.request.manager == *manager).count();
        let templates = match config::signer_templates(self.options.config) {
            Ok(templates) => templates,
            Err(e) => return self.ask_or_refuse(waiting, format!("the signer's templates do not load: {e:#}")),
        };
        match policy(&templates, &issued, request, &asked) {
            Ok(()) => Ok(Judgement::Approve),
            Err(why) => self.ask_or_refuse(waiting, why),
        }
    }

    fn ask_or_refuse(&self, waiting: usize, why: String) -> Result<Judgement> {
        if waiting >= MAX_WAITING {
            return Ok(Judgement::Refuse(format!(
                "{why}, and {waiting} requests of the manager wait for a human already"
            )));
        }
        Ok(Judgement::Ask(why))
    }

    /// Sign the credentials `request` asks for, renew the uplink of the leaf node it came through to carry the ant,
    /// and answer.
    async fn sign(
        &mut self,
        approver: &Approver,
        request: &AntRequest,
        by: ApprovedBy,
        report: &mut impl FnMut(&AntRequest, &Event),
    ) -> Result<()> {
        let signed = self.signed(approver, request, &by).await;
        let (manager, name, public_key) = (request.manager.clone(), request.name.clone(), request.public_key.clone());
        let reply = match signed {
            Ok((jwt, leaf_jwt)) => {
                if !matches!(by, ApprovedBy::Earlier(_)) {
                    report(request, &Event::Approved { human: by == ApprovedBy::Human });
                }
                AntReply::Approved { manager, name, public_key, jwt, leaf_jwt }
            }
            Err(e) if bus::passing(&e) => return Err(e.context(format!("{manager}'s request"))),
            Err(e) => {
                let reason = format!("signing failed: {e:#}");
                report(request, &Event::Refused(reason.clone()));
                AntReply::Refused { manager, name, public_key, reason }
            }
        };
        answer(approver, &reply).await?;
        self.answered.insert(key(request), (reply, request.expires_at, request.leaf.clone()));
        Ok(())
    }

    /// The uplink JWT of the leaf node `request` came through, renewed to carry the ant too; refused when the hub
    /// would not take it.
    fn uplink(&self, request: &AntRequest) -> Result<Option<String>> {
        let Some(leaf) = &request.leaf else { return Ok(None) };
        let domain = ants_daemon::secrets::creds::Finding::from_jwt(&request.credentials)?.js_domain;
        let name = &request.name;
        let more = Permissions::for_leaf(&leaf.machine, [(name, ants_proto::Role::Ant)])
            .with_uplink_js_domain(domain.as_ref());
        auth::extend_leaf(self.dir, &leaf.jwt, &leaf.machine, more)
            .map(Some)
            .with_context(|| format!("the uplink of the leaf node {} cannot carry {name}", leaf.machine))
    }

    async fn signed(
        &self,
        approver: &Approver,
        request: &AntRequest,
        by: &ApprovedBy,
    ) -> Result<(String, Option<String>)> {
        // The ant runs where its manager does, so it reaches JetStream the same way.
        let manager = ants_daemon::secrets::creds::Finding::from_jwt(&request.credentials)?;
        let (name, domain) = (&request.name, manager.js_domain.as_ref());
        // First, as it records nothing: an uplink the hub would refuse leaves no ant signed.
        let renewed = self.uplink(request)?;
        let key = &request.public_key;
        let jwt = match by {
            ApprovedBy::Earlier(jwt) if live(self.dir)?.iter().any(|i| i.key == *key) => jwt.clone(),
            ApprovedBy::Earlier(_) => bail!("the key {key} of {name} was revoked"),
            _ => {
                let ttl = template_ttl(self.options.config, &request.template);
                auth::sign_added(self.dir, name, domain, key, &request.template, &request.manager, ttl)?
            }
        };
        let (Some(leaf), Some(renewed)) = (&request.leaf, renewed) else {
            return Ok((jwt, None));
        };
        members::enrolled(self.dir, &leaf.machine, name)
            .with_context(|| format!("keeping {name} among the members of {}", leaf.machine))?;
        outbox::admit_ant(approver.hub(), &leaf.machine, name)
            .await
            .with_context(|| format!("admitting {name} from the outbox of {}", leaf.machine))?;
        Ok((jwt, Some(renewed)))
    }

    /// Retire the ant `request` names, if its manager added it: revoke its live keys, push the account to the hub when
    /// any were, take it off its team, clearing the team's lead when it led it ([`crate::teams::drop_ant`]), drop it
    /// from the leaf node the request came through ([`ordered::drop_from_leaf`]), and answer.
    async fn retire(
        &mut self,
        approver: &Approver,
        request: &AntRequest,
        report: &mut impl FnMut(&AntRequest, &Event),
    ) -> Result<()> {
        let (name, public_key) = (&request.name, Some(request.public_key.as_str()));
        let revoked = match revoke_added(self.dir, name, Some(&request.manager), public_key) {
            Ok(revoked) => revoked,
            Err(e) => return self.refuse(approver, request, format!("{e:#}"), report).await,
        };
        let push_error = if revoked.is_empty() {
            None
        } else {
            crate::credentials::push::push_revocations(self.url, approver.js_domain(), self.dir)
                .await
                .err()
                .map(|e| format!("{e:#}"))
        };
        if push_error.is_none() {
            super::retire::clean_consumers(self.url, approver.js_domain(), self.dir, name).await;
        }
        report(request, &Event::Retired { revoked: revoked.len(), push_error: push_error.clone() });
        let left = async {
            leave_team(approver, name).await?;
            let Some(leaf) = &request.leaf else { return Ok(None) };
            ordered::drop_from_leaf(approver, &leaf.jwt, &leaf.machine, name, ants_proto::LeafRole::Ant).await
        };
        let (leaf_jwt, leaf_error) = match left.await {
            Ok(jwt) => (jwt, None),
            Err(e) => (None, Some(format!("{e:#}"))),
        };
        let (manager, name, public_key) = (request.manager.clone(), request.name.clone(), request.public_key.clone());
        let revoked = revoked.into_iter().map(|r| r.key).collect();
        let reply = AntReply::Retired { manager, name, public_key, revoked, push_error, leaf_jwt, leaf_error };
        answer(approver, &reply).await?;
        self.answered.insert(key(request), (reply, request.expires_at, request.leaf.clone()));
        Ok(())
    }

    async fn refuse(
        &mut self,
        approver: &Approver,
        request: &AntRequest,
        reason: String,
        report: &mut impl FnMut(&AntRequest, &Event),
    ) -> Result<()> {
        report(request, &Event::Refused(reason.clone()));
        let (manager, name, public_key) = (request.manager.clone(), request.name.clone(), request.public_key.clone());
        let reply = AntReply::Refused { manager, name, public_key, reason };
        answer(approver, &reply).await?;
        self.answered.insert(key(request), (reply, request.expires_at, request.leaf.clone()));
        Ok(())
    }

    /// Ask the humans about `request` with an approval request of its manager, on the manager's thread, until a
    /// human decides or it expires: [`Options::approval_timeout`] at most, and never past the manager's wait.
    async fn ask_humans(
        &mut self,
        approver: &Approver,
        request: AntRequest,
        why: String,
        report: &mut impl FnMut(&AntRequest, &Event),
    ) -> Result<()> {
        let left = (request.expires_at - Utc::now()).to_std().unwrap_or_default().saturating_sub(ENROLL_REPEAT);
        let timeout = self.options.approval_timeout.min(left);
        if timeout < LEAST_ASKING {
            let reason = format!("{why}, and too little time is left to ask a human");
            return self.refuse(approver, &request, reason, report).await;
        }
        let approval = approval_request(&request, &why, timeout);
        approver
            .hub()
            .publish(approval.subject(), serde_json::to_vec(&approval)?.into())
            .await
            .context("publishing the approval request")?
            .await
            .context("waiting for JetStream to store the approval request")?;
        report(&request, &Event::Asked { id: approval.id, why });
        self.waiting.push(Waiting { request, approval });
        Ok(())
    }

    /// Act on the humans' decisions stored on the requests asked about, and drop answers no machine waits for.
    async fn look(&mut self, approver: &Approver, report: &mut impl FnMut(&AntRequest, &Event)) -> Result<()> {
        let now = Utc::now();
        self.answered.retain(|_, (_, expires_at, _)| *expires_at > now);
        if self.waiting.is_empty() {
            return Ok(());
        }
        let stream = approver.hub().get_stream_no_info(STREAM).await.context("opening the ANTS stream")?;
        for waiting in std::mem::take(&mut self.waiting) {
            let decision = match stream.direct_get_last_for_subject(waiting.approval.decision_subject()).await {
                Ok(msg) if relayed::stored_relayed(Some(&msg.headers), &msg.payload, relayed::Read::DirectGet) => {
                    tracing::warn!(request = %waiting.approval.id, "ignoring a decision a stream relayed");
                    None
                }
                Ok(msg) => serde_json::from_slice::<ApprovalDecision>(&msg.payload)
                    .ok()
                    .filter(|d| d.request_id == waiting.approval.id && d.ant == waiting.approval.ant),
                Err(e) if e.kind() == DirectGetErrorKind::NotFound => None,
                Err(e) => {
                    tracing::warn!(request = %waiting.approval.id, error = %e, "reading the decision");
                    None
                }
            };
            match decision.map(|d| waiting.approval.decide(d.verdict).verdict) {
                Some(Verdict::AllowOnce | Verdict::AllowAlways) => {
                    let signed = self.sign(approver, &waiting.request, ApprovedBy::Human, report).await;
                    // Decided already: signed at a later look.
                    if signed.as_ref().is_err_and(bus::passing) && waiting.request.expires_at > now {
                        self.waiting.push(waiting);
                    }
                    unanswered(signed)?;
                }
                Some(Verdict::Reject) => {
                    self.refuse(approver, &waiting.request, "a human rejected the request".to_owned(), report).await?;
                }
                None if waiting.approval.is_expired(now) => {
                    let reason = "no human decided on the request in time".to_owned();
                    self.refuse(approver, &waiting.request, reason, report).await?;
                }
                None => self.waiting.push(waiting),
            }
        }
        Ok(())
    }
}

/// Check that `request` is its manager's: signed by the manager's credentials of the bus's account, unexpired and
/// unrevoked, for a well-formed key, still waited for, and if it names a leaf node, signed by the leaf's uplink
/// credentials too.
fn check(approver: &Approver, request: &AntRequest) -> Result<()> {
    auth::check_user_key(&request.public_key)?;
    if request.expires_at <= Utc::now() {
        bail!("the manager stopped waiting at {}", request.expires_at);
    }
    let signed = request.signed();
    let manager = &request.manager;
    let claims = auth::verified(&request.credentials).context("the manager's credentials")?;
    if claims.iss != approver.account {
        bail!("credentials issued by {}, not by the bus's account", claims.iss);
    }
    if claims.name != manager.as_str() {
        bail!("credentials of {}, not of {manager}", claims.name);
    }
    if claims.exp.is_some_and(|exp| exp <= auth::now().unwrap_or(u64::MAX)) {
        bail!("expired credentials of {manager}");
    }
    if approver.revoked.contains(&claims.sub) {
        bail!("revoked credentials of {manager}");
    }
    auth::check_signature(&claims.sub, &signed, &request.signature).context("the manager's credentials")?;
    if let Some(leaf) = &request.leaf {
        let uplink = auth::check_leaf(&approver.account, &leaf.jwt, &leaf.machine)
            .with_context(|| format!("the uplink credentials of {}", leaf.machine))?;
        if approver.revoked.contains(&uplink.sub) {
            bail!("revoked uplink credentials of {}", leaf.machine);
        }
        auth::check_signature(&uplink.sub, &signed, &leaf.signature)
            .with_context(|| format!("the uplink credentials of {}", leaf.machine))?;
    }
    Ok(())
}

/// Revoke the live keys of ant `name`, added from a template (by `manager` when given), and write `server.conf`
/// again ([`revoke::revoke`]); returns the keys revoked, none when none is live. Given the `key` of the ant's
/// credentials, only it and the keys issued before it go (those it renewed): keys issued after it, for the ant added
/// again, stay. Fails, revoking nothing, when the bus never issued `key` (or with none, any key of `name`) for an ant
/// added so, or holds live keys of `name` issued otherwise.
pub fn revoke_added(
    dir: &Path,
    name: &UserId,
    manager: Option<&UserId>,
    key: Option<&str>,
) -> Result<Vec<revoke::Revoked>> {
    let added = |i: &issued::Issued| {
        i.name == name.as_str() && i.template.is_some() && manager.is_none_or(|m| i.added_by.as_ref() == Some(m))
    };
    let by = manager.map_or_default(|m| format!(" by {m}"));
    let issued = issued::issued(dir)?;
    let before = match key {
        Some(key) => issued
            .iter()
            .filter(|i| i.key == key && added(i))
            .map(|i| i.issued_at)
            .max()
            .with_context(|| format!("the bus issued no key {key} of {name} as an ant added from a template{by}"))?,
        None if issued.iter().any(added) => u64::MAX,
        None => bail!("the bus issued no credentials of {name} as an ant added from a template{by}"),
    };
    let mut live = live_with(dir, name, before)?;
    if let Some(key) = key {
        let renewals = renewed_after(&issued, key);
        let later = self::live(dir)?.into_iter().filter(|i| renewals.contains(i.key.as_str()));
        live.extend(later.filter(|i| !live.iter().any(|l| l.key == i.key)).collect::<Vec<_>>());
    }
    // A key signed on an order beside one of the added ant's is of a move.
    let moving = live.iter().any(added);
    if let Some(other) = live.iter().find(|i| !added(i) && !(moving && i.order.is_some())) {
        bail!("the bus holds credentials of {name} not issued for an ant added{by} (key {})", other.key);
    }
    if live.is_empty() {
        return Ok(Vec::new());
    }
    let keys: Vec<String> = live.into_iter().map(|i| i.key).collect();
    revoke::revoke(dir, None, &keys)
}

/// The keys `key` was renewed into in `issued`, and those in turn: a renewal that signed a key after the one a
/// retirement names was made for the same ant, which the retirement takes along.
fn renewed_after<'a>(issued: &'a [issued::Issued], key: &str) -> BTreeSet<&'a str> {
    let mut found: BTreeSet<&str> = BTreeSet::new();
    let mut from: Vec<&str> = vec![key];
    while let Some(from_key) = from.pop() {
        for next in issued.iter().filter(|i| i.renewed_from.as_deref() == Some(from_key)) {
            if found.insert(next.key.as_str()) {
                from.push(next.key.as_str());
            }
        }
    }
    found
}

/// The keys the bus issued that are neither revoked nor expired.
pub(crate) fn live(dir: &Path) -> Result<Vec<issued::Issued>> {
    let revoked: BTreeSet<String> = revoke::revoked(dir)?.into_iter().map(|r| r.key).collect();
    let now = auth::now()?;
    let issued = issued::issued(dir)?;
    Ok(issued.into_iter().filter(|i| !revoked.contains(&i.key) && i.expires_at.is_none_or(|exp| exp > now)).collect())
}

/// Take `ant`, its keys revoked, off its team ([`crate::teams::drop_ant`]). Fails when it holds a live key, as when it
/// was added again and the request to retire it is heard again: it keeps its team and its leaf node.
async fn leave_team(approver: &Approver, ant: &UserId) -> Result<()> {
    if let Some(other) = live(&approver.dir)?.iter().find(|i| i.name == ant.as_str()) {
        bail!("{ant} holds a live key issued since ({})", other.key);
    }
    if let Some(line) = crate::teams::drop_ant_or_say(approver.hub(), approver.js_domain(), ant).await {
        tracing::info!(%ant, "{line}");
    }
    Ok(())
}

/// The live keys of `ant` to revoke with its key issued at `at` when it is retired: those issued no later and, while one
/// of them lives, a later one signed on an order. Only an order moving the ant signs a key while another lives, so that
/// is the key of a move under way, or of one that failed.
fn live_with(dir: &Path, ant: &UserId, at: u64) -> Result<Vec<issued::Issued>> {
    let mut keys = live(dir)?;
    keys.retain(|i| i.name == ant.as_str());
    let serving = keys.iter().any(|i| i.issued_at <= at);
    keys.retain(|i| i.issued_at <= at || serving && i.order.is_some());
    Ok(keys)
}

/// Whether `request`, asking for `asked`, keeps within the policy of `templates`: its template lists the manager, has
/// room under its `max_ants` among the live keys `issued`, and bounds what is asked; else why not.
pub(crate) fn policy(
    templates: &[AntTemplate],
    issued: &[issued::Issued],
    request: &AntRequest,
    asked: &Request,
) -> Result<(), String> {
    let (manager, name, template) = (&request.manager, &request.name, request.template.as_str());
    let t = templates
        .iter()
        .find(|t| t.name == template)
        .ok_or_else(|| format!("the signer's config has no ant template {template}"))?;
    if !t.managers.contains(manager) {
        return Err(format!("{manager} is not among the managers of template {template} in the signer's config"));
    }
    let added: BTreeSet<&str> = issued
        .iter()
        .filter(|i| i.template.as_deref() == Some(template) && i.name != name.as_str())
        .map(|i| i.name.as_str())
        .collect();
    if added.len() >= t.max_ants {
        return Err(format!("template {template} has {} ants already, its max_ants", added.len()));
    }
    let canonical = |dir: &Path| Ok(dir.canonicalize().unwrap_or_else(|_| dir.to_owned()));
    t.resolve_with(manager, name, asked, canonical).map(drop).map_err(|e| format!("{e:#}"))
}

/// The approval request asking the humans about `request`, outside the policy for `why`, for `timeout`: one of its
/// manager's, on the manager's thread, offering to allow once or reject.
pub(crate) fn approval_request(request: &AntRequest, why: &str, timeout: Duration) -> ApprovalRequest {
    let title = format!("request_ant: add ant {} from template {} ({why})", request.name, request.template);
    let input = serde_json::json!({
        "name": request.name,
        "template": request.template,
        "reason": request.reason,
        "overrides": serde_json::from_str::<serde_json::Value>(&request.request).unwrap_or_default(),
        "host": request.host,
        "leaf": request.leaf.as_ref().map(|l| &l.machine),
    });
    let tool = ToolCall { kind: "other".to_owned(), title, locations: Vec::new(), input: Some(input.to_string()) };
    let thread: ThreadId = request.thread_id.clone();
    ApprovalRequest::new(request.manager.clone(), thread, tool, vec![Verdict::AllowOnce], timeout)
}

async fn answer(approver: &Approver, reply: &AntReply) -> Result<()> {
    approver.client.publish(reply.subject(), serde_json::to_vec(reply)?.into()).await?;
    approver.client.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::path::PathBuf;

    use ants_daemon::bus;
    use ants_proto::Role;
    use ants_test_support::user as p;
    use nkeys::KeyPair;
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::asking::Signed;
    use super::*;
    use crate::credentials::enroll::Leaf;
    use crate::test_support::{Server, denied};

    const WAIT: Duration = Duration::from_secs(20);
    const REPEAT: Duration = Duration::from_millis(200);

    /// The key signed for a move of an added ant that did not finish goes with the ant's own; after one that did, the
    /// ant is no longer its manager's to retire.
    #[test]
    fn retiring_an_added_ant_revokes_the_key_of_an_unfinished_move() {
        let dir = ants_test_support::scratch_dir("retire-moving");
        let team = dir.join("auth");
        auth::init(&team).unwrap();
        let (ant, lead) = (p("dev-a"), p("lead"));
        let [own, next, moved] = std::array::from_fn(|_| KeyPair::new_user().public_key());
        let order = ants_proto::Uuid::now_v7;
        auth::sign_added(&team, &ant, None, &own, "worker", &lead, ants_daemon::profile::template::DEFAULT_TTL)
            .unwrap();
        auth::sign_ordered(&team, &ant, None, &next, order(), None).unwrap();
        let revoked = revoke_added(&team, &ant, Some(&lead), Some(&own)).unwrap();
        assert_eq!(revoked.into_iter().map(|r| r.key).collect::<Vec<_>>(), [own.clone(), next]);

        auth::sign_ordered(&team, &ant, None, &moved, order(), None).unwrap();
        revoke_added(&team, &ant, Some(&lead), Some(&own)).ok();
        assert!(live(&team).unwrap().iter().any(|i| i.key == moved));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Retiring the key an ant was asked about takes the keys renewed from it with it, even ones signed after the
    /// request was made.
    #[test]
    fn retiring_an_added_ant_revokes_the_keys_renewed_from_its_key() {
        let dir = ants_test_support::scratch_dir("retire-renewed");
        let team = dir.join("auth");
        auth::init(&team).unwrap();
        let (ant, lead) = (p("dev-a"), p("lead"));
        let ttl = ants_daemon::profile::template::DEFAULT_TTL;
        let first = KeyPair::new_user();
        let jwt = auth::sign_added(&team, &ant, None, &first.public_key(), "worker", &lead, ttl).unwrap();
        let (second, third) = (KeyPair::new_user(), KeyPair::new_user());
        let renewed = auth::renew_templated(&team, &jwt, &second.public_key(), ttl).unwrap();
        auth::renew_templated(&team, &renewed.jwt, &third.public_key(), ttl).unwrap();
        let mut revoked: Vec<String> = revoke_added(&team, &ant, Some(&lead), Some(&first.public_key()))
            .unwrap()
            .into_iter()
            .map(|r| r.key)
            .collect();
        revoked.sort();
        let mut all = vec![first.public_key(), second.public_key(), third.public_key()];
        all.sort();
        assert_eq!(revoked, all);
        assert!(live(&team).unwrap().is_empty());

        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The signer renews the credentials of an added ant for the template's ttl while its config lists the manager,
    /// answers a repeat with the same credentials, and refuses without revoking once the manager is gone.
    #[tokio::test]
    async fn the_signer_renews_an_added_ant_s_credentials_while_its_template_lists_the_manager() {
        let Some(server) = Server::start() else { return };
        let team = server.dir().join("auth");
        let config = templates(&server, 1);
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, text + "ttl = \"7d\"\n").unwrap();
        let (own, lead) = (KeyPair::new_user(), p("lead"));
        let ant = p("lead-a");
        let jwt =
            auth::sign_added(&team, &ant, None, &own.public_key(), "worker", &lead, Duration::from_secs(3600)).unwrap();
        let path = server.dir().join("lead-a.creds");
        auth::write_creds(&path, &jwt, &own).unwrap();

        let asking = async {
            let renewing = async |path: &Path| {
                let user = KeyPair::new_user();
                let renewal = crate::credentials::renew::Renewal { creds: path, user: &user, xkey: None };
                let renewed =
                    crate::credentials::renew::request(&server.url, path, renewal, keystore_os(), REPEAT, pending())
                        .await;
                (user, renewed)
            };
            let (key, renewed) = renewing(&path).await;
            let renewed = renewed.unwrap();
            let exp = auth::verified(&renewed).unwrap().exp.unwrap();
            let week = Duration::from_hours(7 * 24).as_secs();
            assert!(exp.abs_diff(auth::now().unwrap() + week) <= 5, "the template's ttl, not the hour it had: {exp}");
            let issued = issued::issued(&team).unwrap();
            let line = issued.iter().find(|i| i.key == key.public_key()).unwrap();
            assert_eq!(
                (line.template.as_deref(), line.renewed_from.as_deref()),
                (Some("worker"), Some(own.public_key().as_str()))
            );
            assert!(!revoke::revoked(&team).unwrap().iter().any(|r| r.key == own.public_key()));

            let approver =
                crate::credentials::approver::Approver::connect(&server.url, &team, None, REPEAT).await.unwrap();
            let err = approver.renewal(&renewal_msg(&path)).unwrap_err().to_string();
            assert!(err.contains("ants signer"), "`ants enroll renew` leaves it to the signer: {err}");

            std::fs::write(&config, std::fs::read_to_string(&config).unwrap().replace("\"lead\"", "\"boss\"")).unwrap();
            let renewed_path = server.dir().join("lead-a-renewed.creds");
            auth::write_creds(&renewed_path, &renewed, &key).unwrap();
            let err = format!("{:#}", renewing(&renewed_path).await.1.unwrap_err());
            assert!(err.contains("no longer among the managers of template worker"), "{err}");
            assert!(revoke::revoked(&team).unwrap().is_empty(), "a refusal revokes nothing");
        };
        Box::pin(signing(&server, &config, asking)).await;
    }

    fn renewal_msg(path: &Path) -> async_nats::Message {
        let (jwt, key) = auth::read_creds(path).unwrap();
        let mut request =
            ants_proto::RenewRequest::new(&auth::verified(&jwt).unwrap().name, KeyPair::new_user().public_key(), "h");
        request.current = jwt;
        request.signature = auth::sign(&key, &request.signed()).unwrap();
        let payload = hyper::body::Bytes::from(serde_json::to_vec(&request).unwrap());
        let (subject, length) = (request.subject().into(), payload.len());
        async_nats::Message { subject, reply: None, payload, headers: None, status: None, description: None, length }
    }

    fn keystore_os() -> &'static dyn ants_daemon::secrets::keystore::Store {
        ants_daemon::secrets::keystore::os()
    }

    fn asked(name: &str, template: &str, request: &str, reason: &str) -> ants_proto::AskedAnt {
        let (template, request, reason) = (template.to_owned(), request.to_owned(), reason.to_owned());
        ants_proto::AskedAnt { name: p(name), template, request, reason }
    }

    /// A config file on the signer's machine with template `worker` for manager `lead`, of at most `max_ants`.
    fn templates(server: &Server, max_ants: usize) -> PathBuf {
        let src = server.dir().join("src");
        std::fs::create_dir_all(&src).unwrap();
        let path = server.dir().join("config.toml");
        let text = format!(
            "[[ant_template]]\nname = \"worker\"\nmanagers = [\"lead\"]\nmax_ants = {max_ants}\nworkdirs = [{src:?}]\n\
             models = {{ \"gpt-5\" = \"high\" }}\n"
        );
        std::fs::write(&path, text).unwrap();
        path
    }

    /// Run `asking` while `ants signer` answers over `server` with the templates of `config`, and return its output
    /// with what the signer did.
    async fn signing<T>(server: &Server, config: &Path, asking: impl Future<Output = T>) -> (T, Vec<(UserId, Event)>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let options = Options { config, approval_timeout: WAIT, reconnect: WAIT * 3, tick: REPEAT, metrics: None };
        let report = move |r: &AntRequest, e: &Event| drop(tx.send((r.name.clone(), e.clone())));
        let team = server.dir().join("auth");
        let serving = Box::pin(serve(&server.url, &team, None, &options, report, pending()));
        let out = timeout(WAIT * 2, async {
            tokio::select! {
                r = serving => panic!("the signer stopped: {r:?}"),
                out = asking => out,
            }
        })
        .await
        .unwrap();
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
        (out, events)
    }

    struct Manager {
        creds: PathBuf,
        client: async_nats::Client,
    }

    impl Manager {
        async fn new(server: &Server) -> Self {
            let lead = p("lead");
            let creds = server.creds_as(&lead, Role::Ant);
            let (client, _) = bus::connect(&server.url, Some(&creds), None, &lead, "test").await.unwrap();
            Self { creds, client }
        }

        async fn ask(&self, name: &str, request: &str, user: &KeyPair) -> Result<Signed> {
            self.ask_for(name, request, user, WAIT).await
        }

        /// Like [`Self::ask`], the manager waiting `wait` for the answer.
        async fn ask_for(&self, name: &str, request: &str, user: &KeyPair, wait: Duration) -> Result<Signed> {
            let until = Utc::now() + wait;
            let thread = ThreadId::generate();
            let (jwt, key) = auth::read_creds(&self.creds).unwrap();
            let (template, reason) = ("worker", "more hands");
            let requester = Requester { client: &self.client, jwt: &jwt, key: &key, leaf: None, repeat: REPEAT, until };
            ask(&requester, asked(name, template, request, reason), &thread, user).await
        }
    }

    #[tokio::test]
    async fn a_request_within_the_policy_is_signed_at_once_and_counted() {
        let Some(server) = Server::start() else { return };
        let (team, config) = (server.dir().join("auth"), templates(&server, 1));
        let lead = Manager::new(&server).await;
        let user = KeyPair::new_user();

        let (signed, events) = signing(&server, &config, lead.ask("lead-a", r#"{"model":"gpt-5"}"#, &user)).await;
        let signed = signed.unwrap();
        assert_eq!(events, [(p("lead-a"), Event::Approved { human: false })]);
        assert_eq!(signed.leaf_jwt, None);
        let issued = issued::issued(&team).unwrap();
        let record = issued.iter().find(|i| i.name == "lead-a").unwrap();
        assert_eq!((record.key.as_str(), record.template.as_deref()), (user.public_key().as_str(), Some("worker")));
        assert_eq!(record.added_by, Some(p("lead")));
        let out = server.dir().join("lead-a.creds");
        auth::write_creds(&out, &signed.jwt, &user).unwrap();
        let (client, _) = bus::connect(&server.url, Some(&out), None, &p("lead-a"), "test").await.unwrap();
        client.flush().await.unwrap();

        // The same request again, as from a machine that missed the answer, gets the same credentials.
        let (again, events) = signing(&server, &config, lead.ask("lead-a", r#"{"model":"gpt-5"}"#, &user)).await;
        assert_eq!(auth::verified(&again.unwrap().jwt).unwrap().sub, user.public_key());
        assert_eq!(events, [(p("lead-a"), Event::Approved { human: false })], "signed anew by a new signer");

        let other = KeyPair::new_user();
        let (taken, _) = signing(&server, &config, lead.ask("lead-a", "{}", &other)).await;
        let err = format!("{:#}", taken.unwrap_err());
        assert!(err.contains("the signer refused lead-a") && err.contains("holds credentials named lead-a"), "{err}");

        // Nor under the name of a team.
        let (_, h_js) = server.connect_as(&ants_test_support::human(), Role::Human).await;
        crate::test_support::put_team(&h_js, "crew").await;
        let (named, _) = signing(&server, &config, lead.ask("crew", "{}", &KeyPair::new_user())).await;
        let err = format!("{:#}", named.unwrap_err());
        assert!(err.contains("the name crew is taken by a team"), "{err}");

        // Nor while the teams cannot be read.
        crate::test_support::fail_reads(&server, ants_proto::TEAMS_BUCKET, crate::test_support::Unread::Silent).await;
        let (named, _) = signing(&server, &config, lead.ask("crew", "{}", &KeyPair::new_user())).await;
        let err = format!("{:#}", named.unwrap_err());
        assert!(err.contains("the name crew is taken by a team"), "{err}");

        // An ant added from a template never adds ants, whatever the signer's templates say.
        auth::sign_added(
            &team,
            &p("lead"),
            None,
            &KeyPair::new_user().public_key(),
            "worker",
            &p("boss"),
            ants_daemon::profile::template::DEFAULT_TTL,
        )
        .unwrap();
        let (added, _) = signing(&server, &config, lead.ask("lead-b", "{}", &KeyPair::new_user())).await;
        let err = format!("{:#}", added.unwrap_err());
        assert!(err.contains("added ants never add ants"), "{err}");
    }

    #[tokio::test]
    async fn the_signer_records_its_machine_as_holding_the_account_key_for_humans_to_read() {
        let Some(server) = Server::start() else { return };
        let config = server.dir().join("config.toml");
        std::fs::write(&config, "[host]\nmachine = \"keybox\"\n").unwrap();
        let (_, h_js) = server.connect_as(&p("alice"), Role::Human).await;
        h_js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
        let (recorded, _) = signing(&server, &config, async {
            let mut holder = None;
            crate::test_support::eventually("the signer records its machine", async || {
                holder = crate::ants::machines::holder(&h_js).await.unwrap();
                holder.is_some()
            })
            .await;
            holder.unwrap()
        })
        .await;
        assert_eq!(recorded.machine, "keybox".parse::<ants_proto::Machine>().unwrap());
        assert_eq!((recorded.hostname, recorded.version), (colony::machine().await, ANTS_VERSION.to_owned()));
        assert_eq!(crate::ants::machines::list(&h_js).await.unwrap(), [], "the record is no machine's");
        let as_human = DirectKv::new(&h_js, None, MACHINES_BUCKET).await.unwrap();
        assert!(denied(as_human.put(ACCOUNT_HOLDER_KEY, b"{}".to_vec())).await, "a human only reads it");
    }

    /// The buckets held in memory, which a restart of nats-server drops, the signer creates again: a web page, whose
    /// credentials create no bucket, has its presence stored once the server is back, and daemons their colony
    /// entries.
    #[tokio::test]
    async fn the_signer_creates_the_buckets_a_restart_of_the_server_dropped() {
        use ants_proto::{Following, PRESENCE_BUCKET, presence_key};
        let Some(mut server) = Server::start_restartable() else { return };
        let config = server.dir().join("config.toml");
        std::fs::write(&config, "").unwrap();
        let alice = p("alice");
        let (mut page, device) = crate::test_support::presence::page(&server, &alice).await;
        page.set_timeout(crate::test_support::ACROSS_RESTARTS);
        let subject = format!("$KV.{PRESENCE_BUCKET}.{}", presence_key(&alice, &device, Following::Inbox));
        let put = async || match page.publish(subject.clone(), "{}".into()).await {
            Ok(ack) => ack.await.is_ok(),
            Err(_) => false,
        };
        assert!(!put().await, "no bucket, and a page creates none");

        let options =
            Options { config: &config, approval_timeout: WAIT, reconnect: WAIT * 3, tick: REPEAT, metrics: None };
        let (url, team) = (server.url.clone(), server.dir().join("auth"));
        let serving = Box::pin(serve(&url, &team, None, &options, |_, _| {}, pending()));
        let check = async {
            crate::test_support::eventually("the page's presence stored", put).await;
            server.stop();
            server.start_again();
            let restarted = "the page's presence stored after the restart";
            ants_test_support::eventually_within(WAIT, restarted, put).await;
            let (_, h_js) = server.connect_as(&alice, Role::Human).await;
            let colony = h_js.get_key_value(ants_proto::COLONY_BUCKET).await;
            assert!(colony.is_ok(), "the colony bucket is back: {:?}", colony.err());
        };
        tokio::select! {
            r = serving => panic!("the signer stopped: {r:?}"),
            () = check => {}
        }
    }

    #[tokio::test]
    async fn the_signer_changes_and_lists_the_reactions_of_ants_to_the_messages_they_read() {
        use ants_proto::{Envelope, ReactionChange, ReactionsOutcome, ReactionsRequest};
        let Some(server) = Server::start() else { return };
        let config = templates(&server, 1);
        let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
        let (_, h_js) = server.connect_as(&human, Role::Human).await;
        bus::ensure_stream(&h_js).await.unwrap();
        h_js.create_stream(ants_daemon::hub::reactions_config()).await.unwrap();
        let to_a = Envelope::new(human, dev_a.clone(), "for dev-a");
        bus::publish(&h_js, &to_a).await.unwrap();
        let (a_client, _) = server.connect_as(&dev_a, Role::Ant).await;

        let change = ReactionChange::new("eyes".parse().unwrap(), false);
        let (outcomes, _) = signing(&server, &config, async {
            let changed =
                reactions::request(&a_client, &ReactionsRequest::change(dev_a.clone(), to_a.id, change)).await;
            (changed.unwrap(), reactions::ask(&a_client, &dev_a, to_a.id).await.unwrap())
        })
        .await;
        assert_eq!(outcomes.0, Some(ReactionsOutcome::Applied { changed: true }));
        let reacted = ants_proto::Reacted::new("eyes".parse().unwrap(), vec![dev_a]);
        assert_eq!(outcomes.1, Some(ReactionsOutcome::Listed { reactions: vec![reacted] }));
    }

    #[tokio::test]
    async fn outside_the_policy_a_human_approves_or_rejects() {
        let Some(server) = Server::start() else { return };
        let (team, config) = (server.dir().join("auth"), templates(&server, 1));
        let human = p("alice");
        let (_, js) = server.connect_as(&human, Role::Human).await;
        let stream = bus::ensure_stream(&js).await.unwrap();
        let lead = Manager::new(&server).await;
        // The template's one ant, from an earlier request.
        auth::sign_added(
            &team,
            &p("lead-x"),
            None,
            &KeyPair::new_user().public_key(),
            "worker",
            &p("lead"),
            ants_daemon::profile::template::DEFAULT_TTL,
        )
        .unwrap();

        let decide = async |verdict| {
            let asked = crate::test_support::undecided_request(&stream).await;
            assert_eq!(asked.ant, p("lead"));
            assert!(asked.tool.title.contains("max_ants"), "{}", asked.tool.title);
            crate::test_support::answer(&js, &stream, &asked.id.to_string(), verdict, Utc::now()).await.unwrap();
        };

        let user = KeyPair::new_user();
        let asking = async { tokio::join!(lead.ask("lead-a", "{}", &user), decide(Verdict::AllowOnce)).0 };
        let (signed, events) = signing(&server, &config, Box::pin(asking)).await;
        assert_eq!(auth::verified(&signed.unwrap().jwt).unwrap().sub, user.public_key());
        assert!(matches!(&events[..], [(_, Event::Asked { .. }), (_, Event::Approved { human: true })]), "{events:?}");

        let other = KeyPair::new_user();
        let asking = async { tokio::join!(lead.ask("lead-b", "{}", &other), decide(Verdict::Reject)).0 };
        let (rejected, events) = signing(&server, &config, Box::pin(asking)).await;
        let err = format!("{:#}", rejected.unwrap_err());
        assert!(err.contains("a human rejected the request"), "{err}");
        assert!(matches!(&events[..], [(_, Event::Asked { .. }), (_, Event::Refused(_))]), "{events:?}");
        assert!(!issued::issued(&team).unwrap().iter().any(|i| i.name == "lead-b"), "a rejected ant is not signed");
    }

    tokio::task_local! {
        pub(super) static UNANSWERED: Arc<tokio::sync::Notify>;
    }

    /// A hub not taking the approval request, as while it starts, neither refuses the manager nor stops the signer.
    /// The manager waits long enough for a loaded machine to take its time before the hub has its stream: the signer
    /// refuses a request with less than [`LEAST_ASKING`] left once [`ENROLL_REPEAT`] is deducted.
    #[tokio::test]
    async fn the_humans_are_asked_once_the_hub_takes_the_approval_request() {
        let Some(server) = Server::start() else { return };
        let config = templates(&server, 1);
        auth::sign_added(
            &server.dir().join("auth"),
            &p("lead-x"),
            None,
            &KeyPair::new_user().public_key(),
            "worker",
            &p("lead"),
            ants_daemon::profile::template::DEFAULT_TTL,
        )
        .unwrap();
        let (_, js) = server.connect_as(&p("alice"), Role::Human).await;
        let lead = Manager::new(&server).await;
        let unanswered = Arc::new(tokio::sync::Notify::new());
        let asked = async {
            // Wait for the signer to handle the failed publish before bringing the hub up.
            unanswered.notified().await;
            let stream = bus::ensure_stream(&js).await.unwrap();
            crate::test_support::undecided_request(&stream).await;
        };
        let user = KeyPair::new_user();
        let asking = async {
            tokio::select! {
                answer = lead.ask_for("lead-a", "{}", &user, WAIT * 3) => panic!("answered: {answer:?}"),
                () = asked => {}
            }
        };
        let ((), events) = UNANSWERED.scope(unanswered.clone(), signing(&server, &config, Box::pin(asking))).await;
        assert!(matches!(&events[..], [(_, Event::Asked { .. })]), "{events:?}");
    }

    /// Behind a leaf node whose uplink the hub would refuse with one more ant, a request is refused at once, before
    /// any human is asked, with the reason; nothing is signed or kept for the ant.
    #[tokio::test]
    async fn an_ant_the_uplink_has_no_room_for_is_refused_before_a_human_is_asked() {
        let Some(server) = Server::start() else { return };
        let (team, config) = (server.dir().join("auth"), templates(&server, 1));
        // Outside the policy: the template's one ant is there already, so only a human could approve.
        auth::sign_added(
            &team,
            &p("lead-x"),
            None,
            &KeyPair::new_user().public_key(),
            "worker",
            &p("lead"),
            ants_daemon::profile::template::DEFAULT_TTL,
        )
        .unwrap();
        let m1: ants_proto::Machine = "m1".parse().unwrap();
        let uplink = server.dir().join("leaf-m1.creds");
        crate::test_support::uplink_for_most_ants(&team, &m1, None, &uplink);
        let before = std::fs::read_to_string(&uplink).unwrap();
        let lead = Manager::new(&server).await;
        let leaf = Leaf { machine: m1, creds: uplink.clone() };

        let asking = async {
            let (jwt, key) = auth::read_creds(&lead.creds).unwrap();
            let (thread, until) = (ThreadId::generate(), Utc::now() + WAIT);
            let user = KeyPair::new_user();
            let leaf = Some(&leaf);
            let requester = Requester { client: &lead.client, jwt: &jwt, key: &key, leaf, repeat: REPEAT, until };
            ask(&requester, asked("lead-a", "worker", "{}", "more hands"), &thread, &user).await
        };
        let (refused, events) = signing(&server, &config, asking).await;
        let err = format!("{:#}", refused.unwrap_err());
        assert!(err.contains("the signer refused lead-a: the uplink of the leaf node m1 cannot carry lead-a"), "{err}");
        assert!(err.contains("would take") && err.contains("another leaf node"), "{err}");
        assert!(matches!(&events[..], [(_, Event::Refused(_))]), "no human asked: {events:?}");
        assert!(!issued::issued(&team).unwrap().iter().any(|i| i.name == "lead-a"), "nothing signed");
        assert_eq!(std::fs::read_to_string(&uplink).unwrap(), before);
    }

    /// A manager asking again because the uplink credentials changed has only them renewed: the ant's credentials are
    /// those signed before, its template no more judged, unless they were revoked; and a retirement takes nothing from
    /// the ant added again.
    #[tokio::test]
    async fn a_request_asked_again_for_a_changed_uplink_renews_only_the_uplink() {
        let Some(server) = Server::start() else { return };
        let (team, config) = (server.dir().join("auth"), templates(&server, 1));
        let (_, js) = server.connect_as(&p("alice"), Role::Human).await;
        bus::ensure_stream(&js).await.unwrap();
        let devices = ants_daemon::hub::ensure_bucket(&js, ants_daemon::hub::Object::Devices).await.unwrap();
        let m1: ants_proto::Machine = "m1".parse().unwrap();
        let leaf = Leaf { machine: m1.clone(), creds: server.dir().join("leaf-m1.creds") };
        let renew_uplink = || {
            let on_m1 = auth::members(&[p("lead")], &[]);
            auth::issue_leaf(&team, &m1, &on_m1, &[], members::EnrollApprover::Without, None, &leaf.creds).unwrap();
            auth::read_creds(&leaf.creds).unwrap().1.public_key()
        };
        renew_uplink();
        let lead = Manager::new(&server).await;
        let (jwt, key) = auth::read_creds(&lead.creds).unwrap();
        let thread = ThreadId::generate();
        let requester = || Requester {
            client: &lead.client,
            jwt: &jwt,
            key: &key,
            leaf: Some(&leaf),
            repeat: REPEAT,
            until: Utc::now() + WAIT,
        };
        let add = async |user: &KeyPair, template: &str| {
            ask(&requester(), asked("lead-a", template, r#"{"model":"gpt-5"}"#, "more hands"), &thread, user).await
        };
        let retire = async |user: &KeyPair| {
            retire(&requester(), "worker", &thread, &p("lead-a"), &user.public_key()).await.unwrap()
        };
        let sub = |jwt: &Option<String>| auth::verified(jwt.as_deref().unwrap()).unwrap().sub;

        let (user, next) = (KeyPair::new_user(), KeyPair::new_user());
        let asking = async {
            let first = add(&user, "worker").await.unwrap();
            let policy = std::fs::read(&config).unwrap();
            std::fs::write(&config, "").unwrap();
            let uplink = renew_uplink();
            let again = add(&user, "other").await.unwrap();
            assert_eq!((&again.jwt, sub(&again.leaf_jwt)), (&first.jwt, uplink));
            assert_eq!(members::issued(&team, &m1).unwrap().unwrap().ants, [p("lead"), p("lead-a")]);
            std::fs::write(&config, policy).unwrap();

            let retired = retire(&user).await;
            assert_eq!(retired.revoked, [user.public_key()]);
            assert!(retired.push_error.is_none(), "{retired:?}");
            assert!(devices.get(ants_proto::revoked_device_key(&user.public_key())).await.unwrap().is_some());
            renew_uplink();
            let refused = format!("{:#}", add(&user, "worker").await.unwrap_err());
            assert!(refused.contains(&format!("the key {} of lead-a was revoked", user.public_key())), "{refused}");

            add(&next, "worker").await.unwrap();
            renew_uplink();
            let again = retire(&user).await;
            assert!(again.revoked.is_empty() && again.leaf_jwt.is_none(), "{again:?}");
            assert!(again.leaf_error.unwrap().contains("lead-a holds a live key issued since"));
            assert!(live(&team).unwrap().iter().any(|i| i.key == next.public_key()));
        };
        let ((), events) = signing(&server, &config, Box::pin(asking)).await;
        let signed = events.iter().filter(|(_, event)| matches!(event, Event::Approved { .. })).count();
        assert_eq!(signed, 2, "{events:?}");
    }
}
