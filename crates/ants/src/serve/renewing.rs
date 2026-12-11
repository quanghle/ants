//! Renewing the credentials of the ants served that a manager added from a template, while they live: each has a task
//! that asks `ants signer` ([`crate::signing::signer`]) for new credentials once half of their lifetime has passed,
//! writes them where the earlier ones were, and tells [`super::run`] to serve the ant again with them, which drains the
//! prompts in flight and reconnects that ant only.
//!
//! An attempt is bounded and the ant is never stopped for a refusal or a signer that does not answer: the task waits
//! and asks again, with the same new key until one is answered, so that answers lost on the way hit the signer's cache
//! rather than make keys no one holds. Credentials without an expiry, those of an ant added before templates had a
//! `ttl`, are left alone until `ants renew` renews them onto the template's.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ants_daemon::Config;
use ants_daemon::secrets::keystore;
use ants_proto::{ENROLL_REPEAT, UserId};
use anyhow::{Context as _, Result};
use nkeys::KeyPair;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tracing::Instrument as _;

use super::creds_snapshot;
use crate::credentials::keys;
use crate::credentials::renew::{self, Renewal};

/// How long one attempt asks before it gives up and waits.
const ATTEMPT: Duration = Duration::from_secs(15);
/// The wait after the first failed attempt, doubling to [`RETRY_MAX`] with each.
const RETRY: Duration = Duration::from_mins(5);
const RETRY_MAX: Duration = Duration::from_mins(15);
/// The longest sleep, after which the clock is read again, as a sleeping machine's timers stand still.
const SLEEP_MAX: Duration = Duration::from_hours(1);

/// The renewal tasks of the ants served, one for each ant added from a template with credentials.
pub(super) struct Renewals {
    tasks: HashMap<UserId, Task>,
    renewed: mpsc::UnboundedSender<UserId>,
}

struct Task {
    nats: String,
    creds: PathBuf,
    /// The contents of its credentials file when it started ([`creds_snapshot`]).
    snapshot: Option<Vec<u8>>,
    task: JoinHandle<()>,
}

impl Renewals {
    /// No tasks, and the receiver of the ants whose credentials a task renewed.
    pub(super) fn new() -> (Self, mpsc::UnboundedReceiver<UserId>) {
        let (renewed, receiver) = mpsc::unbounded_channel();
        (Self { tasks: HashMap::new(), renewed }, receiver)
    }

    /// Keep one task for each of `configs` that is an ant added from a template with credentials: a task of an ant no
    /// longer listed stops, one whose credentials file or connection changed, or which ended, starts again.
    pub(super) fn reconcile(&mut self, configs: &[Config]) {
        let wanted: HashMap<&UserId, &Config> = configs
            .iter()
            .filter(|c| c.presence.template.is_some() && c.connection.creds.is_some())
            .map(|c| (&c.ant, c))
            .collect();
        self.tasks.retain(|ant, task| {
            let keep = wanted.contains_key(ant);
            if !keep {
                task.task.abort();
            }
            keep
        });
        for (ant, config) in wanted {
            let creds = config.connection.creds.clone().unwrap_or_default();
            let snapshot = creds_snapshot(Some(&creds));
            let nats = config.connection.nats_url.clone();
            if let Some(task) = self.tasks.get(ant)
                && task.nats == nats
                && task.creds == creds
                && task.snapshot == snapshot
                && !task.task.is_finished()
            {
                continue;
            }
            let home = config.storage.home.clone();
            let (name, tx) = (ant.clone(), self.renewed.clone());
            let span = tracing::info_span!("renewing", ant = %ant);
            let handle = tokio::spawn(keep(name, nats.clone(), creds.clone(), home, tx).instrument(span));
            if let Some(old) = self.tasks.insert(ant.clone(), Task { nats, creds, snapshot, task: handle }) {
                old.task.abort();
            }
        }
    }
}

impl Drop for Renewals {
    fn drop(&mut self) {
        for task in self.tasks.values() {
            task.task.abort();
        }
    }
}

/// When credentials issued at `iat` and expiring at `exp` are renewed: half of their lifetime in.
fn renew_at(iat: u64, exp: u64) -> u64 {
    iat + exp.saturating_sub(iat) / 2
}

/// The seconds since the epoch.
fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// The issue and expiry times of the credentials at `path`, if they expire.
fn lifetime(path: &Path) -> Result<Option<(u64, u64)>> {
    let (jwt, _) = crate::auth::read_creds(path)?;
    let (claims, body) = ants_proto::verified_jwt(&jwt)?;
    Ok(claims.exp.map(|exp| (body["iat"].as_u64().unwrap_or(exp), exp)))
}

/// Renew the credentials at `creds` of `ant`, served over `nats`, each time half of their lifetime has passed, telling
/// `renewed` after each, until they have no expiry, expired, or the ant is retired.
async fn keep(ant: UserId, nats: String, creds: PathBuf, home: PathBuf, renewed: mpsc::UnboundedSender<UserId>) {
    let mut pending: Option<(String, KeyPair)> = None;
    let mut wait = RETRY;
    loop {
        let (iat, exp) = match lifetime(&creds) {
            Ok(Some(lifetime)) => lifetime,
            Ok(None) => return,
            Err(e) => {
                tracing::warn!(error = format!("{e:#}"), "reading the credentials to renew; trying again later");
                tokio::time::sleep(RETRY).await;
                continue;
            }
        };
        let at = renew_at(iat, exp);
        let left = at.saturating_sub(now());
        if left > 0 {
            tokio::time::sleep(Duration::from_secs(left).min(SLEEP_MAX)).await;
            continue;
        }
        if exp <= now() {
            tracing::error!(
                "the credentials expired; retire the ant and have its manager request it again ({})",
                creds.display()
            );
            return;
        }
        if ants_daemon::provider::events::retirement(&home).await.is_some() {
            return;
        }
        match attempt(&nats, &creds, &mut pending).await {
            Ok(()) => {
                tracing::info!("renewed the credentials; serving the ant again with them");
                pending = None;
                wait = RETRY;
                if renewed.send(ant.clone()).is_err() {
                    return;
                }
                // The file now holds new credentials, which `lifetime` reads next.
            }
            Err(e) => {
                tracing::warn!(
                    error = format!("{e:#}"),
                    retry_in = ants_proto::duration::format(wait),
                    "renewing the credentials failed; the ant goes on with them until they expire"
                );
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(RETRY_MAX);
            }
        }
    }
}

/// Ask for the credentials at `creds` renewed for the key `pending` holds, made first if none, and write the answer in
/// their place.
async fn attempt(nats: &str, creds: &Path, pending: &mut Option<(String, KeyPair)>) -> Result<()> {
    let current = crate::auth::read_creds(creds)?.0;
    if pending.as_ref().is_some_and(|(earlier, _)| *earlier != current) {
        *pending = None;
    }
    let (_, user) = pending.get_or_insert_with(|| (current, KeyPair::new_user()));
    let store = keystore::os();
    let renewal = Renewal { creds, user, xkey: None };
    let stop = tokio::time::sleep(ATTEMPT);
    let jwt = renew::request(nats, creds, renewal, store, ENROLL_REPEAT, stop).await?;
    keys::replace(creds, &jwt, user, None, store, nats).await.context("writing the renewed credentials")
}

#[cfg(test)]
mod tests {
    use ants_daemon::Harnesses;
    use ants_daemon::config::Ant;

    use super::*;

    fn config(name: &str, creds: Option<&Path>, template: Option<&str>) -> Config {
        let mut ant = Ant::new(name.parse().unwrap(), PathBuf::from(env!("CARGO_MANIFEST_DIR")));
        ant.nats = Some("nats://cli:4222".to_owned());
        ant.creds = creds.map(Path::to_path_buf);
        ant.harness = Some("copilot".to_owned());
        ant.human = Some(ants_test_support::human());
        ant.template = template.map(str::to_owned);
        super::super::configs(vec![ant], &Harnesses::builtin(), "nats://cli:4222", None, None).unwrap().remove(0)
    }

    #[test]
    fn credentials_are_renewed_half_way_through_their_lifetime() {
        assert_eq!(renew_at(1000, 1000 + 30 * 86_400), 1000 + 15 * 86_400);
        assert_eq!(renew_at(1000, 1001), 1000);
        assert_eq!(renew_at(2000, 1000), 2000, "no lifetime, renewed at once");
    }

    #[tokio::test]
    async fn only_ants_added_from_a_template_with_credentials_have_a_task_and_it_stops_with_the_ant() {
        let dir = ants_test_support::scratch_dir("renewing-tasks");
        let creds = dir.join("lead-a.creds");
        std::fs::write(&creds, "not credentials").unwrap();
        let (mut renewals, _renewed) = Renewals::new();
        let templated = config("lead-a", Some(&creds), Some("worker"));
        let plain = config("dev-b", Some(&creds), None);
        let bare = config("lead-c", None, Some("worker"));
        renewals.reconcile(&[templated.clone(), plain, bare]);
        assert_eq!(renewals.tasks.keys().map(ToString::to_string).collect::<Vec<_>>(), ["lead-a"]);
        let first = renewals.tasks[&templated.ant].task.id();
        renewals.reconcile(std::slice::from_ref(&templated));
        assert_eq!(renewals.tasks[&templated.ant].task.id(), first, "left running while nothing changed");
        std::fs::write(&creds, "renewed").unwrap();
        renewals.reconcile(std::slice::from_ref(&templated));
        assert_ne!(renewals.tasks[&templated.ant].task.id(), first, "started again with the new credentials");
        renewals.reconcile(&[]);
        assert!(renewals.tasks.is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
