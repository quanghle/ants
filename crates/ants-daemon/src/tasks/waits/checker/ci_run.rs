//! The wait on a CI run (requirement ants-r0ilb.43): the saved trail `ci-run` (contrib/skills/ants-pr-watch) run as a
//! watcher runs it, given the wait's reference, its reads in the ant's workdir under the ant's allow rules (unasked on
//! a harness running its tools so, but for a task of untrusted origin), every [`CI_EVERY`](super::CI_EVERY), then
//! every [`CI_SLOWER`](super::CI_SLOWER) once [`CI_UNCHANGED`](super::CI_UNCHANGED) checks found the run running. The
//! daemon knows no CI host: which references the trail reads, and how, is the trail's.
//!
//! The trail takes `{"run": the wait's reference, "token_env": "FORGEJO_TOKEN"}`, `token_env` naming
//! [`TOKEN_ENV`] only when the ant's `env` or the daemon's environment sets it, and returns:
//!
//! - `{"done": false, "output": str}` while the run is queued or running;
//! - `{"done": true, "conclusion": str, "output": str}` once it ended, `conclusion` as the host words it (`success`,
//!   `failure`, `cancelled`, ...), at most [`MAX_CONCLUSION`] characters: the wait fires, its output
//!   (`conclusion: <conclusion>`, then the trail's output) going with the firing to the ant's wake;
//! - `{"unknown": true, "output": why}` for a reference that names no run the trail can read: the wait can never fire,
//!   the reason going with it.
//!
//! A run of the colony's bus forge (anthub, `https://HOST/ACCOUNT/REPO/runs/ID`, see [`bus`]) is not checked here: the task
//! keeper judges its wait from the forge's state in the bus store, so the daemon's checker looks at its deadline alone,
//! runs no trail and polls nothing.
//!
//! A check that fails (the trail raising, `gh` signed out, the server unreachable, a result of another shape) fires
//! nothing, as a watcher's; the deadline still does. A daemon that runs no trails, or a colony with no trail `ci-run`
//! saved, can never fire it (nor can a blank reference, which the keeper refuses already).

use ants_proto::WaitOutcome;
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::{Checker, Look, Memory, Pass, TOKEN_ENV, Watched, fit, next_check};

/// The saved trail a wait on a CI run runs.
pub const TRAIL: &str = "ci-run";
/// The most characters of a run's conclusion.
pub const MAX_CONCLUSION: usize = 64;

/// A run of the colony's bus forge, as `https://HOST/ACCOUNT/REPO/runs/ID` names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRef {
    /// `scheme://HOST`, the host lowercased.
    pub origin: String,
    pub account: String,
    /// The plain `REPO`, which the state key `run.REPO.ID` names, the account's own bus holding no other account's.
    pub repo: String,
    pub run_id: String,
}

/// The bus forge's run that `on` names: `http` or `https`, a host other than GitHub's, then exactly `ACCOUNT/REPO/runs/ID`,
/// `ACCOUNT` and `REPO` of lowercase letters, digits, `-` and `_`, `ID` of letters, digits,
/// `-` and `_`. A GitHub or Forgejo Actions URL has `actions` between the repository and `runs`, so none of them is
/// one.
pub fn bus(on: &str) -> Option<RunRef> {
    let (scheme, rest) = on.trim().split_once("://")?;
    if !matches!(scheme, "https" | "http") {
        return None;
    }
    let (host, path) = rest.split_once('/')?;
    let host = super::pull_request::bus_host(host)?;
    let (repo, run) = path.rsplit_once("/runs/")?;
    let id_ok = !run.is_empty() && run.chars().all(|c| c.is_ascii_alphanumeric() || "-_".contains(c));
    let (account, repo) = super::pull_request::bus_repo(repo)?;
    id_ok.then(|| RunRef {
        origin: format!("{scheme}://{host}"),
        account: account.to_owned(),
        repo: repo.to_owned(),
        run_id: run.to_owned(),
    })
}

/// One check's result, as the trail tells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Seen {
    /// The run is queued or running.
    Running,
    /// The run ended so, the trail saying `output` of it.
    Ended { conclusion: String, output: String },
    /// The reference names no run the trail can read, for this reason.
    Unknown(String),
}

impl Seen {
    /// The trail's result, as the module's documentation gives it.
    pub fn read(result: &Value) -> Result<Self> {
        let Some(output) = result.get("output").and_then(Value::as_str) else {
            bail!("the trail returned no output");
        };
        let output = output.trim_end().to_owned();
        if result.get("unknown").and_then(Value::as_bool) == Some(true) {
            return Ok(Self::Unknown(output));
        }
        match result.get("done") {
            Some(Value::Bool(false)) => Ok(Self::Running),
            Some(Value::Bool(true)) => {
                let conclusion = match result.get("conclusion").and_then(Value::as_str).map(str::trim) {
                    Some(c)
                        if !c.is_empty() && c.chars().count() <= MAX_CONCLUSION && !c.contains(char::is_control) =>
                    {
                        c.to_owned()
                    }
                    Some(other) => bail!("the trail told the conclusion {other:?}"),
                    None => bail!("the trail told a run done with no conclusion"),
                };
                Ok(Self::Ended { conclusion, output })
            }
            _ => bail!("the trail told no done"),
        }
    }
}

/// The output a firing on a run ended with `conclusion` carries: the conclusion, then what the trail said.
pub fn told(conclusion: &str, output: &str) -> String {
    if output.is_empty() { format!("conclusion: {conclusion}") } else { format!("conclusion: {conclusion}\n{output}") }
}

/// The trail's args for the reference `run`, naming [`TOKEN_ENV`] when `token`.
pub fn args(run: &str, token: bool) -> Value {
    if token { json!({"run": run, "token_env": TOKEN_ENV}) } else { json!({"run": run}) }
}

impl Checker<'_> {
    /// A wait on the CI run `on`, checked when its time comes.
    pub(super) async fn on_ci_run(
        &self,
        wait: &Watched,
        on: &str,
        now: DateTime<Utc>,
        memory: &mut Memory,
        pass: &mut Pass,
    ) -> Result<Look> {
        let on = on.trim();
        if on.is_empty() {
            return Ok(Look::Tell(WaitOutcome::CannotFire, "the wait names no CI run".to_owned()));
        }
        if bus(on).is_some() {
            // The bus forge's: the task keeper judges it from the bus store, so only the deadline is looked at here.
            return Ok(Look::Waits);
        }
        let Some(trails) = self.remote.trails.as_deref() else {
            let why = "this daemon runs no trails, and a CI run is checked by the trail ci-run".to_owned();
            return Ok(Look::Tell(WaitOutcome::CannotFire, why));
        };
        let (_, next, _) = Self::probe(wait, now, memory);
        if *next > now {
            pass.at(*next);
            return Ok(Look::Waits);
        }
        let Some(task) = self.attempts.stores.last(&wait.task).await? else { return Ok(Look::Waits) };
        let redactor = &self.remote.redactor;
        let mut running = false;
        match self.trail(trails, TRAIL, args(on, self.token()), task.untrusted, now).await {
            Ok(result) => match Seen::read(&result) {
                Ok(Seen::Ended { conclusion, output }) => {
                    return Ok(Look::Tell(WaitOutcome::Fired, fit(&told(&conclusion, &output), redactor)));
                }
                Ok(Seen::Unknown(why)) => return Ok(Look::Tell(WaitOutcome::CannotFire, fit(&why, redactor))),
                Ok(Seen::Running) => running = true,
                Err(e) => tracing::debug!(task = %wait.task, run = on, error = format!("{e:#}"), "checking a CI run"),
            },
            Err(e) => {
                if trails.saved(TRAIL).await == Ok(false) {
                    let why = "no trail ci-run is saved in the colony, and a CI run is checked by it: see the skill \
                               ants-pr-watch"
                        .to_owned();
                    return Ok(Look::Tell(WaitOutcome::CannotFire, why));
                }
                tracing::debug!(task = %wait.task, run = on, error = format!("{e:#}"), "checking a CI run");
            }
        }
        let (_, next, unchanged) = Self::probe(wait, now, memory);
        if running {
            *unchanged = unchanged.saturating_add(1);
        }
        *next = next_check(now, *unchanged);
        pass.at(*next);
        Ok(Look::Waits)
    }
}

#[cfg(test)]
mod tests;
