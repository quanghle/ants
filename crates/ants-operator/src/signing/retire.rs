//! Retiring an ant added from a template, by the manager that added it (its `retire_ant` tool, [`crate::signing::manager`]) or
//! by a human (`ants retire`): its `[[ant]]` entry leaves the config file, the daemon stops it as on any reload (its
//! prompts in flight end first), its credentials are revoked where the account key is and their file removed. Its
//! home stays, so a later `request_ant` of the same name from the same template brings it back with its memory,
//! task database and worktrees. The home is marked retired first ([`ants_daemon::provider::events::mark_retired`]): the
//! daemon tells the ant's provider of the retirement once the ant stopped, and of its revival once served again.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::profile::template::SigningKeyCommands;
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_daemon::secrets::creds::Finding;
use ants_daemon::secrets::keystore;
use ants_daemon::{bus, colony, config};
use ants_proto::{
    COLONY_BUCKET, ColonyEntry, ENROLL_INBOX, Envelope, JsDomain, LeafRole, Machine, RunState, TRAIL_RUNS_BUCKET,
    TrailRun, TrailRunIndex, UserId, trail_run_key, trail_runs_index_key,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream::Context;

use crate::auth;
use crate::credentials::enroll;
use crate::credentials::issued::{self, Kind};
use crate::node::{members, natsd, outbox};
use crate::service::{Action, Outcome};

/// How long a retirement waits for the daemon to stop the ant, its prompts in flight ending, before revoking its
/// credentials, which cuts off what still runs.
pub const STOP_WAIT: Duration = Duration::from_mins(5);
const STOP_POLL: Duration = Duration::from_secs(1);
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Clean up after an ant left with no live key, retired or revoked whole: take it out of its channels, each change
/// announced in the channel; and once the colony shows no daemon serving it, delete the consumers its daemon could
/// not clean up at shutdown and end the trail runs it left unfinished. Call after applying the revocation, with the
/// team key; an ant holding another live key is left alone. Returns a line per channel it was taken out of.
pub(crate) async fn clean_consumers(url: &str, domain: Option<&JsDomain>, dir: &Path, ant: &UserId) -> Vec<String> {
    let mut lines = Vec::new();
    let cleanup = async {
        if crate::signing::signer::live(dir)?.iter().any(|key| key.name == ant.as_str()) {
            return Ok(());
        }
        bus::check_url(url)?;
        let creds = auth::retired_consumer_creds(dir, domain, ant)?;
        let connect = async_nats::ConnectOptions::with_credentials(&creds)?
            .name("ants-retired-consumers")
            .custom_inbox_prefix(ENROLL_INBOX)
            .connection_timeout(CLEANUP_TIMEOUT)
            .connect(url);
        let client = tokio::time::timeout(CLEANUP_TIMEOUT, connect).await.context("no answer from the hub")??;
        let mut js = bus::jetstream(client, domain);
        js.set_timeout(CLEANUP_TIMEOUT);
        match crate::channel::drop_retired(&js, domain, ant).await {
            Ok(dropped) => {
                for line in &dropped {
                    tracing::info!(%ant, "{line}");
                }
                lines = dropped;
            }
            Err(e) => tracing::warn!(
                %ant, error = format!("{e:#}"),
                "taking the retired ant out of its channels; retry the same key revocation on the hub"
            ),
        }
        let colony = DirectKv::new(&js, domain, COLONY_BUCKET).await?;
        if let Some(value) = colony.get(ant.as_str()).await? {
            let entry: ColonyEntry = serde_json::from_slice(&value).context("reading the colony entry")?;
            entry.check_key(ant.as_str())?;
            if colony::is_live(&entry, chrono::Utc::now()) {
                return Ok(());
            }
        }
        crate::people::devices::forget_heard(url, domain, dir, ant).await?;
        bus::forget_retired(&js, ant).await?;
        if let Err(e) = end_runs(&js, domain, ant).await {
            tracing::warn!(
                %ant, error = format!("{e:#}"),
                "ending the trail runs of the retired ant; retry the same key revocation on the hub"
            );
        }
        Ok::<(), anyhow::Error>(())
    };
    if let Err(e) = cleanup.await {
        tracing::warn!(
            %ant, error = format!("{e:#}"),
            "deleting consumers of the retired ant; retry the same key revocation on the hub once no daemon serves it"
        );
    }
    lines
}

/// End the trail runs `ant` conducted that are left unfinished, no daemon conducting them any more: each fails, its
/// owner told why on its thread as its daemon would have, and the conductor's index of unfinished runs empties.
async fn end_runs(js: &Context, domain: Option<&JsDomain>, ant: &UserId) -> Result<()> {
    let kv = DirectKv::new(js, domain, TRAIL_RUNS_BUCKET).await?;
    let index: TrailRunIndex = match kv.lookup(trail_runs_index_key(ant)).await? {
        Lookup::Value(index) => serde_json::from_slice(&index).context("reading the index of the runs")?,
        Lookup::NoValue | Lookup::NoBucket => return Ok(()),
    };
    if index.runs.is_empty() {
        return Ok(());
    }
    let why = format!("its conductor {ant} was retired or revoked, so no daemon conducts it any more");
    for id in &index.runs {
        let Some(run) = kv.get(trail_run_key(ant, id)).await? else { continue };
        let mut run: TrailRun = serde_json::from_slice(&run).with_context(|| format!("reading run {id}"))?;
        if run.finished() {
            continue;
        }
        let now = chrono::Utc::now();
        run.state = RunState::Failed { error: why.clone(), limit: None, stopped: None };
        (run.ended_at, run.updated_at) = (Some(now), now);
        kv.put(trail_run_key(ant, &run.run), serde_json::to_vec(&run)?).await?;
        tracing::info!(%ant, run = %run.run, "ended a trail run of the retired conductor");
        if let (None, Some(owner)) = (&run.parent, &run.owner) {
            let name = match run.first_trail() {
                Some(trail) => format!("Run {} of trail {trail}", run.run),
                None => format!("Run {} of an inline script", run.run),
            };
            let text = format!("{name} failed ({} steps, {} turns): {why}", run.steps, run.turns);
            let told =
                Envelope::on_thread(run.thread.clone(), ant.clone(), owner.clone(), text).with_owner(run.owner.clone());
            bus::publish(js, &told).await?;
        }
    }
    kv.put(trail_runs_index_key(ant), serde_json::to_vec(&TrailRunIndex::default())?).await?;
    Ok(())
}

/// An ant whose entry left the config file.
pub struct Unlisted {
    pub env: std::collections::BTreeMap<String, String>,
    pub template: String,
    /// The manager that added it.
    pub added_by: Option<UserId>,
    pub workdir: PathBuf,
    /// Its template's commands retiring its commit signing key, none when the file has the template no more.
    pub signing_key: SigningKeyCommands,
    /// Its credentials file, as the entry named it.
    pub creds: Option<PathBuf>,
    /// The public key of those credentials, when the file reads.
    pub key: Option<String>,
    /// Where its memory, task database and worktrees stay.
    pub home: PathBuf,
}

/// Remove the `[[ant]]` entry of `name` from the config file at `path`, after checking that it was added from a
/// template, by `manager` when given. The daemon serving the file stops the ant on its next reload. An ant whose entry
/// names no home has the default one under `user_home`.
pub fn unlist(path: &Path, name: &UserId, manager: Option<&UserId>, user_home: &Path) -> Result<Unlisted> {
    let loaded = config::load(path)?;
    let ant = loaded
        .ants
        .iter()
        .find(|a| a.name == *name)
        .with_context(|| format!("config {} lists no ant {name}", path.display()))?;
    let template = match (&ant.template, &ant.added_by, manager) {
        (Some(template), Some(by), Some(manager)) if by == manager => template.clone(),
        (Some(_), _, Some(manager)) => {
            bail!("{name} was not added by {manager}; a manager retires only the ants it added")
        }
        (Some(template), _, None) => template.clone(),
        (None, _, Some(manager)) => {
            bail!("{name} was not added by {manager}; a manager retires only the ants it added")
        }
        (None, _, None) => bail!(
            "{name} was not added from a template: remove its [[ant]] entry from {} by hand and revoke its \
             credentials with `ants-server auth revoke {name}` where the account key is",
            path.display()
        ),
    };
    let key = ant.creds.as_deref().and_then(|creds| key_of(creds).ok());
    let home = match &ant.home {
        Some(home) => home.clone(),
        None => ants_daemon::config::default_home(user_home, name.as_str()),
    };
    ants_daemon::provider::events::mark_retired(&home)?;
    if let Err(e) = config::without_ant(path, name).and_then(|text| config::write(path, &text)) {
        ants_daemon::provider::events::unmark_retired(&home);
        return Err(e);
    }
    let signing_key =
        loaded.templates.iter().find(|t| t.name == template).map_or_else(Default::default, |t| t.signing_key.clone());
    Ok(Unlisted {
        env: ant.env.clone(),
        template,
        added_by: ant.added_by.clone(),
        workdir: ant.workdir.clone(),
        signing_key,
        creds: ant.creds.clone(),
        key,
        home,
    })
}

/// The public key of the credentials at `path`.
pub fn key_of(path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading credentials {}", path.display()))?;
    Ok(Finding::from_creds(&text).with_context(|| format!("credentials {}", path.display()))?.key)
}

/// Wait up to `wait` for `name` to leave the colony, as the daemon stopping it removes its entry; whether it did.
pub async fn stopped(js: &async_nats::jetstream::Context, name: &UserId, wait: Duration) -> bool {
    let lookup = ants_daemon::mcp::jetstream_lookup(js.clone());
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match lookup(name.clone()).await {
            Ok(None) => return true,
            Ok(Some(_)) => {}
            Err(e) => tracing::warn!(ant = %name, error = format!("{e:#}"), "reading the colony"),
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(STOP_POLL).await;
    }
}

/// Delete the credentials file `path` of a retired ant, and the seed it keeps in the OS credential store.
pub fn forget(path: &Path) -> Result<()> {
    if path.exists() {
        crate::credentials::keys::remove(path, keystore::os())?;
    }
    Ok(())
}

/// What `ants retire` and `retire_ant` say of the ant's stop.
pub fn stop_note(name: &UserId, stopped: bool) -> String {
    if stopped {
        format!("{name} stopped, its prompts in flight ended.")
    } else {
        format!(
            "{name} was still in the colony after {}m, so its prompts in flight, if any, are cut off by the \
             revocation.",
            STOP_WAIT.as_secs() / 60
        )
    }
}

/// What `ants retire` and `retire_ant` say of the home left.
pub fn home_note(name: &UserId, template: &str, home: &Path) -> String {
    format!(
        "Its home {} stays, its worktrees removed but for those kept: a request_ant of {name} from template \
         {template} brings it back with its memory, task database and the worktrees kept.",
        home.display()
    )
}

/// Remove the worktrees nothing would be lost by removing from the home of `ant`, retired, and say what stays, a line
/// each: [`ants_daemon::worktrees::retire`]. Where `stopped` is not `Some(true)`, the ant not known to have stopped, all
/// stay. The tasks the worktrees are of are read through `colony`, with the credentials it is connected with, whose
/// pull requests merged count as proof; unread when it is none or cannot read them.
pub async fn clean_worktrees(
    colony: Option<&Context>,
    js_domain: Option<&JsDomain>,
    ant: &UserId,
    home: &Path,
    env: Option<&std::collections::BTreeMap<String, String>>,
    stopped: Option<bool>,
) -> Vec<String> {
    let cleaned = match stopped {
        Some(true) => {
            let tasks = match colony {
                Some(js) => match ants_daemon::tasks::Stores::open(js, js_domain).await {
                    Ok(stores) => ants_daemon::worktrees::retire::read_tasks(&stores, home).await,
                    Err(e) => {
                        tracing::warn!(%ant, error = format!("{e:#}"), "reading the tasks of a retired ant's worktrees");
                        Default::default()
                    }
                },
                None => Default::default(),
            };
            ants_daemon::worktrees::retire::clean_home(ant, home, &tasks, env).await
        }
        Some(false) => ants_daemon::worktrees::retire::keep_all(home, "ant had not finished stopping").await,
        None => ants_daemon::worktrees::retire::keep_all(home, "ant not known to have stopped").await,
    };
    cleaned.lines()
}

/// Drop `ant`, whose keys `ants retire` or `ants-server auth revoke` revoked in the auth directory `dir`, from the leaf nodes
/// whose members the registry keeps it among ([`members::behind`]), as a retire order does. For this machine's leaf
/// node (the active colony’s leaf config): renew its uplink credentials for the same key without what they allowed only for
/// the ant ([`auth::shrink_leaf`]), have the node reconnect its uplink with them ([`crate::node::leaf::uplink::shrink_and_reconnect`]), and
/// once they are written drop the ant from the leaf's members ([`members::retired`]) and from what the hub, `hub` when
/// connected, takes from the machine's outbox ([`outbox::drop_ant`]). For a leaf node whose uplink credentials are on
/// another machine, it names what to run. What came of it, a line each; none when the ant is behind no leaf node.
pub async fn leave_leaves(dir: &Path, ant: &UserId, hub: Option<&Context>, config: Option<&Path>) -> Vec<String> {
    let local = || {
        let config = config.or_else(|| crate::defaults::active().and_then(|active| active.config.as_deref()));
        let Some(config) = config else { return crate::node::leaf::uplink::leaf_node(None) };
        let summary = ants_daemon::config::Summary::load_required(config)?;
        let Some(conf) = crate::node::leaf::implicit_path(summary)? else { return Ok(None) };
        if !conf.exists() {
            return Ok(None);
        }
        crate::node::leaf::uplink::leaf_node(Some(&conf))
    };
    leave_leaves_with(dir, ant, hub, local, natsd::apply).await
}

/// [`leave_leaves`], `local` reading this machine's leaf node configuration, and `apply` reloading the node.
async fn leave_leaves_with(
    dir: &Path,
    ant: &UserId,
    hub: Option<&Context>,
    local: impl FnOnce() -> Result<Option<(PathBuf, enroll::Leaf)>>,
    apply: impl FnOnce(&Path, Action) -> Outcome + Send + 'static,
) -> Vec<String> {
    let machines = match members::behind(dir, ant) {
        Ok(machines) => machines,
        Err(e) => {
            return vec![format!(
                "reading the leaf nodes {ant} is behind from {} failed ({e:#}): `ants-server auth leaf M --remove-ant {ant}` \
                 and `ants-node leaf outbox M --remove-ant {ant}` drop it from the leaf node of M",
                dir.display()
            )];
        }
    };
    if machines.is_empty() {
        return Vec::new();
    }
    let mut said = Vec::new();
    let local = local().unwrap_or_else(|e| {
        said.push(format!("reading this machine's leaf node configuration failed: {e:#}"));
        None
    });
    let remedy = |machine: &Machine| {
        format!(
            "until a human runs `ants-server auth leaf {machine} --remove-ant {ant}` where the account key is and `ants-node leaf \
             outbox {machine} --remove-ant {ant}`, they keep {ant}'s rights"
        )
    };
    let here = local.filter(|(_, leaf)| machines.contains(&leaf.machine));
    for machine in machines.iter().filter(|m| here.as_ref().is_none_or(|(_, leaf)| leaf.machine != **m)) {
        let remedy = remedy(machine);
        said.push(format!(
            "{ant} is behind the leaf node {machine}, whose uplink credentials are on another machine: {remedy}"
        ));
    }
    if let Some((conf, leaf)) = here {
        let remedy = remedy(&leaf.machine);
        said.push(leave_here(dir, ant, hub, &conf, &leaf, apply, &remedy).await);
    }
    said
}

/// [`leave_leaves`] for `leaf`, this machine's leaf node, configured at `conf`.
async fn leave_here(
    dir: &Path,
    ant: &UserId,
    hub: Option<&Context>,
    conf: &Path,
    leaf: &enroll::Leaf,
    apply: impl FnOnce(&Path, Action) -> Outcome + Send + 'static,
    remedy: &str,
) -> String {
    let machine = &leaf.machine;
    let left = |e: anyhow::Error| {
        format!("the uplink credentials of the leaf node {machine} were left as they are ({e:#}): {remedy}")
    };
    let jwt = match auth::read_creds(&leaf.creds) {
        Ok((jwt, _)) => jwt,
        Err(e) => return left(e),
    };
    let assistant_of = match issued::issued(dir) {
        Ok(issued) => issued
            .into_iter()
            .rfind(|i| i.name == ant.as_str() && matches!(i.kind, Kind::Ant | Kind::Assistant))
            .and_then(|i| i.assistant_of),
        Err(e) => return left(e),
    };
    let role = assistant_of.as_ref().map_or(LeafRole::Ant, LeafRole::AssistantOf);
    let renewed = match auth::shrink_leaf(dir, &jwt, machine, ant, role) {
        Ok(None) => format!("the uplink credentials of the leaf node {machine} allowed nothing only for {ant}"),
        Ok(Some(shrunk)) => {
            let conf = conf.to_owned();
            let write = move || {
                crate::node::leaf::uplink::shrink_and_apply(&conf, Some(&jwt), &shrunk, |action| apply(&conf, action))
            };
            match tokio::task::spawn_blocking(write).await.map_err(anyhow::Error::from).and_then(|r| r) {
                Ok(Some(reconnected)) => {
                    format!("the uplink credentials of the leaf node {machine} renewed without {ant}: {reconnected}")
                }
                Ok(None) => {
                    return format!(
                        "the uplink credentials of {machine} changed meanwhile and were left as they are: {remedy}"
                    );
                }
                Err(e) => {
                    return format!(
                        "renewing the uplink credentials of {machine} without {ant} failed ({e:#}): {remedy}"
                    );
                }
            }
        }
        Err(e) => return left(e),
    };
    let mut said = vec![renewed];
    if let Err(e) = members::retired(dir, machine, ant) {
        said.push(format!(
            "dropping {ant} from the members of {machine} in {} failed ({e:#}): a later `ants-server auth leaf {machine}` \
             without `--remove-ant {ant}` gives the uplink {ant}'s rights back",
            dir.display()
        ));
    }
    let outbox = match hub {
        Some(hub) => outbox::drop_ant(hub, machine, ant).await,
        None => Err(anyhow::anyhow!("not connected to the hub")),
    };
    match outbox {
        Ok(true) => said.push(format!("the hub no longer takes {ant}'s messages from the outbox of {machine}")),
        Ok(false) => {}
        Err(e) => said.push(format!(
            "dropping {ant} from what the hub takes from the outbox of {machine} failed ({e:#}): `ants-node leaf outbox \
             {machine}` on {machine} drops it, if the hub takes from that outbox"
        )),
    }
    said.join("; ")
}

/// `ants retire`.
#[derive(Debug, clap::Args)]
pub struct RetireArgs {
    /// The ant to retire.
    pub name: UserId,
    /// Config file listing the ant (default: ~/.ants/config.toml).
    #[arg(long, env = "ANTS_CONFIG")]
    pub config: Option<PathBuf>,
    /// Auth directory holding the account key, where the ant's credentials are revoked (default:
    /// ~/.config/ants/auth). Without the account key there, the revocation to run where it is gets printed.
    #[arg(long, env = "ANTS_AUTH_DIR")]
    pub dir: Option<PathBuf>,
    /// Only record the revocation and write server.conf; push later with `ants-server auth push`.
    #[arg(long)]
    pub no_push: bool,
    /// The https:// endpoint of the NATS host of a colony on a shared cluster, which closes the connections of the
    /// revoked keys (default: `revocation_url` of host.toml in the auth directory, else $ANTS_REVOCATION_URL).
    #[arg(long, value_name = "URL")]
    pub revocation_url: Option<String>,
}

/// What `ants retire` says of the worktrees in the home of `name`, retired, and of what stays of the home: where
/// `unlisted` says, else the default home under `user_home`. The ant is not known to have stopped when `stopped` is none.
async fn home_lines(
    colony: Option<&Context>,
    js_domain: Option<&JsDomain>,
    name: &UserId,
    unlisted: Option<&Unlisted>,
    user_home: &Path,
    stopped: Option<bool>,
) -> Vec<String> {
    let home = unlisted.map_or_else(|| config::default_home(user_home, name.as_str()), |u| u.home.clone());
    let mut lines = clean_worktrees(colony, js_domain, name, &home, unlisted.map(|u| &u.env), stopped).await;
    lines.extend(unlisted.map(|u| home_note(name, &u.template, &u.home)));
    lines
}

/// Retire the commit signing key of `name`, unlisted as `unlisted`, if any: [`crate::signing::commit_key::retire`].
async fn retire_commit_key(name: &UserId, unlisted: Option<&Unlisted>, user_home: &Path) -> Option<String> {
    let u = unlisted?;
    let at = chrono::Utc::now();
    crate::signing::commit_key::retire(name, u.added_by.as_ref(), &u.env, &u.signing_key, &u.workdir, user_home, at)
        .await
}

/// Retire the ant `args` names, as a human: any ant added from a template, whichever manager added it, unless it leads
/// a team. `colony`, the connection to read the colony and the teams through, if any, waits up to `wait` for the
/// daemon to stop the ant, and takes the ant off its team; `url` is where to
/// push the revocation, and `js_domain` the hub's JetStream domain, if it has one. An ant with no home of its own in
/// the config file has the default one under `user_home`.
pub async fn retire(
    args: &RetireArgs,
    user_home: &Path,
    colony: Option<&async_nats::jetstream::Context>,
    wait: Duration,
    url: &str,
    js_domain: Option<&ants_proto::JsDomain>,
) -> Result<()> {
    let name = &args.name;
    let path = match &args.config {
        Some(path) => path.clone(),
        None => crate::defaults::config_file()?,
    };
    let left = crate::auth::default_dir()?.join(format!("{name}.creds"));
    let listed = config::load(&path)?.ants.iter().any(|a| a.name == *name);
    let (unlisted, creds) = match listed {
        true => {
            let unlisted = unlist(&path, name, None, user_home)?;
            println!(
                "unlisted {name} from {}: the daemon serving it stops it, its prompts in flight ending first",
                path.display()
            );
            let creds = unlisted.creds.clone().unwrap_or(left);
            (Some(unlisted), creds)
        }
        false if left.exists() => (None, left),
        false => bail!("config {} lists no ant {name}", path.display()),
    };
    let key = match unlisted.as_ref().and_then(|u| u.key.clone()) {
        Some(key) => Some(key),
        None => key_of(&creds).ok(),
    };
    let stopped = match colony {
        Some(js) => {
            println!("waiting up to {}m for {name} to stop", wait.as_secs().div_ceil(60));
            let stopped = stopped(js, name, wait).await;
            println!("{}", stop_note(name, stopped));
            Some(stopped)
        }
        None => None,
    };
    let dir = crate::auth::team_dir(args.dir.clone())?;
    // Before the revocation, as the retire command may sign in with the ant's credentials.
    retire_commit_key(name, unlisted.as_ref(), user_home).await.inspect(|said| println!("{said}"));
    let revoked = match crate::auth::account_key(&dir) {
        Ok(_) => {
            let revoked = crate::signing::signer::revoke_added(&dir, name, None, key.as_deref())?;
            for r in &revoked {
                println!("revoked {} ({name})", r.key);
            }
            if revoked.is_empty() {
                println!("no live credentials of {name} to revoke");
            }
            for line in leave_leaves(&dir, name, colony, Some(&path)).await {
                println!("{line}");
            }
            Some(revoked)
        }
        Err(_) if unlisted.is_none() => bail!(
            "config {} lists no ant {name}, and with no account key in {} its credentials {} cannot be checked as \
             those of an added ant",
            path.display(),
            dir.display(),
            creds.display()
        ),
        Err(_) => {
            let revoke = match &key {
                Some(key) => format!("ants-server auth revoke --key {key} --earlier"),
                None => format!("ants-server auth revoke {name}"),
            };
            println!(
                "no account key in {}: revoke the credentials of {name} where it is, with `{revoke}`, which also \
                 drops {name} from a leaf node's uplink once no key of {name} is live",
                dir.display()
            );
            None
        }
    };
    forget(&creds)?;
    println!("{} removed", creds.display());
    if let Some(line) = match colony {
        Some(js) => crate::teams::drop_ant_or_say(js, js_domain, name).await,
        None => Some(format!("`ants team remove TEAM {name}` takes {name} off its team, if any")),
    } {
        println!("{line}");
    }
    for line in home_lines(colony, js_domain, name, unlisted.as_ref(), user_home, stopped).await {
        println!("{line}");
    }
    if let Some(revoked) = revoked {
        if args.no_push {
            if !revoked.is_empty() {
                println!("push the revocation to the hub with `ants-server auth push --nats URL`");
            }
        } else {
            if !revoked.is_empty() {
                let say = &mut crate::text::Say::Print;
                crate::credentials::push::push_and_report_to(url, js_domain, &dir, args.revocation_url.as_deref(), say)
                    .await?;
            }
            for line in clean_consumers(url, js_domain, &dir, name).await {
                println!("{line}");
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use ants_proto::{Permissions, Role};
    use ants_test_support::user as p;

    use super::*;
    use crate::node::members::EnrollApprover;

    fn leaf_conf(path: &Path, machine: &Machine, creds: &Path) {
        std::fs::write(path, format!("server_name: \"{machine}\"\ncredentials: {creds:?}\n")).unwrap();
    }

    /// The worktrees of a retired ant with nothing to lose go, once it stopped; the others stay, each named; an ant not
    /// known to have stopped keeps all.
    #[tokio::test]
    async fn the_worktrees_of_a_retired_ant_go_but_for_those_with_work_to_lose() {
        let dir = ants_test_support::scratch_dir("retire-worktrees").canonicalize().unwrap();
        let ant = p("dev-w");
        let home = dir.join("home");
        if !crate::test_support::worktrees::make_worktrees(&dir, &home, &ant).await {
            return;
        }
        std::fs::write(home.join("memory"), "kept").unwrap();
        let kept = clean_worktrees(None, None, &ant, &home, Some(&Default::default()), None).await;
        assert_eq!(kept.len(), 5, "{kept:?}");
        assert_eq!(kept[0], "Removed no worktree.");
        assert!(kept[2..].iter().all(|line| line.contains("ant not known to have stopped")), "{kept:?}");
        let running = clean_worktrees(None, None, &ant, &home, Some(&Default::default()), Some(false)).await;
        assert!(running[2..].iter().all(|line| line.contains("ant had not finished stopping")), "{running:?}");
        assert!(home.join("worktrees/clean/.git").is_file(), "nothing removed yet");

        let lines = clean_worktrees(None, None, &ant, &home, Some(&Default::default()), Some(true)).await;
        assert_eq!(lines[..2], ["Removed 1 worktree with nothing to lose.", "Kept 2 worktrees:"], "{lines:?}");
        assert_eq!(lines.len(), 4, "{lines:?}");
        assert!(lines[2].contains("ahead") && lines[2].contains("1 commit on branch ants/dev-w/ahead"), "{lines:?}");
        assert!(lines[3].contains("dirty") && lines[3].contains("1 uncommitted change"), "{lines:?}");
        assert!(lines[3].ends_with(&home.join("worktrees/dirty").display().to_string()), "{lines:?}");
        crate::test_support::worktrees::assert_only_unsaved_stay(&home);
        assert!(home.join("worktrees.json").is_file());
        assert_eq!(std::fs::read_to_string(home.join("memory")).unwrap(), "kept", "the rest of the home stays");
        assert!(clean_worktrees(None, None, &ant, &dir.join("no-home"), None, Some(true)).await.is_empty());
    }

    /// `ants retire` with no connection to the colony does not know the ant stopped: every worktree stays, named, and the
    /// home note follows, the rest of the home untouched.
    #[tokio::test]
    async fn an_ant_retired_with_no_connection_to_the_colony_keeps_every_worktree_and_the_rest_of_its_home() {
        let dir = ants_test_support::scratch_dir("retire-offline").canonicalize().unwrap();
        let (ant, user_home) = (p("dev-o"), dir.join("user"));
        let home = config::default_home(&user_home, "dev-o");
        if !crate::test_support::worktrees::make_worktrees(&dir, &home, &ant).await {
            return;
        }
        for kept in ["memory", "tasks.db"] {
            std::fs::write(home.join(kept), kept).unwrap();
        }
        let unlisted = Unlisted {
            env: Default::default(),
            template: "worker".to_owned(),
            added_by: None,
            workdir: dir.clone(),
            signing_key: Default::default(),
            creds: None,
            key: None,
            home: home.clone(),
        };
        let lines = home_lines(None, None, &ant, Some(&unlisted), &user_home, None).await;
        assert_eq!(lines.len(), 6, "{lines:?}");
        assert_eq!(lines[..2], ["Removed no worktree.", "Kept 3 worktrees:"], "{lines:?}");
        for (line, thread) in lines[2..5].iter().zip(["ahead", "clean", "dirty"]) {
            assert!(line.contains(thread) && line.contains("ant not known to have stopped"), "{lines:?}");
        }
        assert_eq!(lines[5], home_note(&ant, "worker", &home));
        assert!(lines[5].contains("worktrees removed but for those kept"), "{lines:?}");
        for thread in ["ahead", "clean", "dirty"] {
            assert!(home.join("worktrees").join(thread).join("file").is_file(), "{thread} stays");
        }
        for kept in ["memory", "tasks.db"] {
            assert_eq!(std::fs::read_to_string(home.join(kept)).unwrap(), kept, "the rest of the home stays");
        }
        let unknown = home_lines(None, None, &p("dev-x"), None, &user_home, Some(true)).await;
        assert!(unknown.is_empty(), "no home, nothing to say: {unknown:?}");
    }

    /// An ant retired behind this machine's leaf node leaves its uplink, renewed for the same key and reconnected, and
    /// its members; for another machine's leaf node, or when the uplink credentials do not read, what to run is said
    /// and the members stay.
    #[tokio::test]
    async fn a_retired_ant_leaves_the_uplink_of_this_machine_s_leaf_node() {
        let dir = ants_test_support::scratch_dir("leave-leaves");
        let team = dir.join("auth");
        auth::init(&team).unwrap();
        let (m1, m2): (Machine, Machine) = ("m1".parse().unwrap(), "m2".parse().unwrap());
        for ant in [p("dev-a"), p("dev-c")] {
            let permissions = Permissions::for_user(&ant, Role::Ant);
            auth::Issue::new(&team, &ant, Role::Ant.into(), permissions)
                .into_file(&dir.join(format!("{ant}.creds")))
                .unwrap();
        }
        let (m1_uplink, m2_uplink) = (dir.join("leaf-m1.creds"), dir.join("leaf-m2.creds"));
        let on_m1 = auth::members(&[p("dev-a"), p("dev-c")], &[]);
        auth::issue_leaf(&team, &m1, &on_m1, &[], EnrollApprover::Without, None, &m1_uplink).unwrap();
        let on_m2 = auth::members(&[p("dev-a")], &[]);
        auth::issue_leaf(&team, &m2, &on_m2, &[], EnrollApprover::Without, None, &m2_uplink).unwrap();
        let conf = dir.join("leaf.conf");
        leaf_conf(&conf, &m1, &m1_uplink);
        let local = |conf: &Path, machine: &Machine, creds: &Path| {
            let (conf, leaf) = (conf.to_owned(), enroll::Leaf { machine: machine.clone(), creds: creds.to_owned() });
            move || Ok(Some((conf, leaf)))
        };
        let reload = |_: &Path, action| {
            assert_eq!(action, Action::Reload);
            Outcome::Done("kill -HUP".to_owned())
        };
        let (old, key) = auth::read_creds(&m1_uplink).unwrap();
        crate::credentials::revoke::revoke(&team, Some("dev-c"), &[]).unwrap();

        let said = leave_leaves_with(&team, &p("dev-c"), None, local(&conf, &m1, &m1_uplink), reload).await;
        let [said] = said.as_slice() else { panic!("{said:?}") };
        assert!(said.contains("renewed without dev-c: the leaf node reloaded"), "{said}");
        assert!(said.contains("not connected to the hub): `ants-node leaf outbox m1` on m1 drops it"), "{said}");
        let (shrunk, shrunk_key) = auth::read_creds(&m1_uplink).unwrap();
        assert_eq!(shrunk_key.public_key(), key.public_key());
        assert!(auth::allows_all(&old, &shrunk).unwrap() && !auth::allows_all(&shrunk, &old).unwrap());
        assert_eq!(members::uplink(&conf, &m1).unwrap().ants, [p("dev-a")]);
        assert_eq!(members::issued(&team, &m1).unwrap().unwrap().ants, [p("dev-a")]);
        let again = leave_leaves_with(&team, &p("dev-c"), None, local(&conf, &m1, &m1_uplink), reload).await;
        assert!(again.is_empty(), "behind no leaf node any more: {again:?}");

        let missing = dir.join("missing.creds");
        let said = leave_leaves_with(&team, &p("dev-a"), None, local(&conf, &m2, &missing), reload).await;
        let [elsewhere, here] = said.as_slice() else { panic!("{said:?}") };
        assert!(elsewhere.starts_with("dev-a is behind the leaf node m1, whose uplink credentials are on another"));
        assert!(elsewhere.contains("`ants-server auth leaf m1 --remove-ant dev-a`"), "{elsewhere}");
        assert!(here.starts_with("the uplink credentials of the leaf node m2 were left as they are"), "{here}");
        assert!(here.contains("`ants-node leaf outbox m2 --remove-ant dev-a`"), "{here}");
        assert_eq!(members::issued(&team, &m1).unwrap().unwrap().ants, [p("dev-a")]);
        assert_eq!(members::issued(&team, &m2).unwrap().unwrap().ants, [p("dev-a")]);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
