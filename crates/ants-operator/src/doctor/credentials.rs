//! The credentials checks: the CLI's own, their keys in the keystore, and the backup of the account keys.

use std::path::Path;

use ants_daemon::secrets::creds::{self, Expiry, Kind, Seed, VersionStatus};
use ants_daemon::secrets::keystore::{self, Store};
use ants_proto::PERMISSIONS_VERSION;

use super::{Check, Identity, Setup, Status};
use crate::auth;
use crate::credentials::{backup, revoke};
use crate::people::humans::{Me, Rights};

pub(super) fn check_cli_creds(setup: &Setup, now: u64, checks: &mut Vec<Check>) -> Option<Identity> {
    let check = "credentials";
    let Some(path) = &setup.creds else {
        checks.push(Check::skip(check, "none set (--creds, ANTS_CREDS or `creds` in [cli]): connecting as no one"));
        let me = Me::from_creds(None, setup.human.as_ref()).ok()?;
        return Some(Identity { me, rights: Rights::from_creds(None).ok()?, finding: None });
    };
    let read = creds::check(path).and_then(|finding| {
        Ok(Identity {
            me: Me::from_creds(Some(path), None)?,
            rights: Rights::from_creds(Some(path))?,
            finding: Some(finding),
        })
    });
    match read {
        Ok(identity) => {
            let finding = identity.finding.as_ref()?;
            checks.push(check_creds(check, path, finding, now));
            if finding.web {
                checks.push(web_creds(check, path, finding, &setup.config));
            }
            checks.extend(check_key("credentials key", path, finding.renew(), keystore::os()));
            checks.extend(check_xkey("credentials xkey", path, finding, keystore::os()));
            Some(identity)
        }
        Err(e) => {
            let fix = format!(
                "ants-server auth user HUMAN --human on the machine holding the account keys, then name the file in \
                 `creds` of [cli] in {}",
                setup.config.display()
            );
            checks.push(Check::fail(check, format!("{e:#}"), vec![fix]));
            None
        }
    }
}

/// The warning of the CLI's credentials at `path` being a web device's, `finding`: other commands refuse them
/// ([`crate::connection::web_refused`]), and the checks needing more than they allow are skipped.
fn web_creds(check: &str, path: &Path, finding: &creds::Finding, config: &Path) -> Check {
    let detail = format!(
        "{} ({}): web credentials, for a page of the web client, allowing only what its views do: ants commands but \
         `ants doctor` and `ants renew` refuse them, and the checks needing more are skipped",
        finding.holder(),
        path.display()
    );
    let fix = format!(
        "`ants login --server URL` here, or `ants-server auth user {} --human` on the machine holding the account keys, then \
         name the file in `creds` of [cli] in {}",
        finding.name,
        config.display()
    );
    Check::warn(check, detail, vec![fix])
}

/// The check of credentials at `path`: their holder, permissions version and expiry ([`creds::Finding`]), failing
/// when incompatible or expired, with the commands renewing them.
pub(super) fn check_creds(check: &str, path: &Path, finding: &creds::Finding, now: u64) -> Check {
    let version = format!("permissions version {}", finding.version);
    let at = |exp: Option<u64>| exp.map_or_default(creds::time);
    let mut problems = Vec::new();
    match finding.version_status() {
        VersionStatus::Current => {}
        VersionStatus::Outdated => problems.push(format!("{version}, older than the required {PERMISSIONS_VERSION}")),
        VersionStatus::Newer => {
            let detail = format!("{version}, newer than version {PERMISSIONS_VERSION} of this ants");
            return Check::fail(
                check,
                format!("{} ({}): {detail}", finding.holder(), path.display()),
                vec!["upgrade ants".to_owned()],
            );
        }
    }
    let expiry = finding.expiry(now);
    match expiry {
        Expiry::Expired => problems.push(format!("expired at {}", at(finding.expires_at))),
        Expiry::Soon if !matches!(finding.kind, Kind::Enrollment { .. }) => {
            problems.push(format!("expire at {}", at(finding.expires_at)));
        }
        _ => {}
    }
    let holder = format!("{} ({})", finding.holder(), path.display());
    if problems.is_empty() {
        let expires = match finding.expires_at {
            Some(exp) => format!("expiring at {}", creds::time(exp)),
            None => "never expiring".to_owned(),
        };
        return Check::ok(check, format!("{holder}: {version}, {expires}"));
    }
    let status = if expiry == Expiry::Expired || finding.version_status() == VersionStatus::Outdated {
        Status::Fail
    } else {
        Status::Warn
    };
    if finding.renewable(now) {
        let detail = format!(
            "{holder}: {}; renew them over NATS, approved on the machine holding the account key",
            problems.join("; ")
        );
        return Check::new(check, status, detail, finding.renew_over_nats(path));
    }
    let detail = format!("{holder}: {}; renew them on the machine holding the account keys", problems.join("; "));
    Check::new(check, status, detail, finding.renew())
}

/// The check of the seed that the credentials at `path` keep in `store` in their place, when they name a stored key:
/// that the store answers, holds it, and that it is the key of their user JWT. `issue` has them issued again. Never
/// shows the seed.
pub(super) fn check_key(check: &str, path: &Path, issue: Vec<String>, store: &dyn Store) -> Option<Check> {
    let text = std::fs::read_to_string(path).ok()?;
    let Some(Seed::Stored(key)) = creds::seed_of(&text) else { return None };
    Some(match creds::load(path, store) {
        Ok(_) => Check::ok(check, format!("{key} ({}): its seed is in the OS credential store", path.display())),
        Err(e) => unloaded(check, &e, issue),
    })
}

/// The check of the encryption key of a human's credentials at `path`, of `finding`: a user JWT binding none warns,
/// with `ants renew` to add one; a seed missing, unreadable or of another key than the JWT binds fails, as in
/// [`check_key`]. None for others' credentials. Never shows the seed.
pub(super) fn check_xkey(check: &str, path: &Path, finding: &creds::Finding, store: &dyn Store) -> Option<Check> {
    if finding.kind != Kind::Human {
        return None;
    }
    let Some(bound) = &finding.xkey else {
        let detail = format!(
            "{} ({}) bind no encryption key, so no message can be sealed for this device",
            finding.holder(),
            path.display()
        );
        return Some(Check::warn(check, detail, finding.renew_over_nats(path)));
    };
    let stored = std::fs::read_to_string(path).is_ok_and(|text| matches!(creds::xkey_of(&text), Some(Seed::Stored(_))));
    let held = if stored { "the OS credential store" } else { "the file" };
    Some(match creds::load_xkey(path, store) {
        Ok(_) => Check::ok(check, format!("{bound} ({}): its seed is in {held}", path.display())),
        Err(e) => unloaded(check, &e, finding.renew()),
    })
}

/// A failed check of a seed that did not load: unlocking the OS credential store when it did not answer, else
/// restoring the seed or `issue` again.
fn unloaded(check: &str, e: &anyhow::Error, issue: Vec<String>) -> Check {
    if keystore::is_unavailable(e) {
        let fix = "unlock the OS credential store (log in), then check again; services started before then wait for it";
        return Check::fail(check, format!("{e:#}"), vec![fix.to_owned()]);
    }
    let restore = "restore the seed from a backup of the OS credential store, or issue the credentials again:";
    Check::fail(check, format!("{e:#}"), std::iter::once(restore.to_owned()).chain(issue).collect())
}

/// The most revocations an account carries before its JWT nears the 1 MiB NATS accepts in an update (about 93 bytes
/// each on top of the account's exports): a push or a host's revocation request is refused from there on.
pub(super) const REVOCATION_CAP: usize = 8_000;
/// The revocations from which `account revocations` warns: 80% of [`REVOCATION_CAP`].
const REVOCATION_WARN: usize = REVOCATION_CAP / 5 * 4;

/// How many revocations of credentials still valid at `now` the bus's account and the store account of `team` carry,
/// each against [`REVOCATION_CAP`]: a warning from [`REVOCATION_WARN`], a failure at the cap; none without account
/// keys.
pub(super) fn check_revocations(team: &Path, now: u64) -> Vec<Check> {
    if !auth::holds_colony(team) {
        return Vec::new();
    }
    let check = "account revocations";
    let counts = match revoke::active(team, now) {
        Ok(counts) => counts,
        Err(e) => return vec![Check::warn(check, format!("{e:#}"), Vec::new())],
    };
    let fix = || {
        vec![
            "expired revocations leave with the next `ants-server auth revoke` or `ants-server auth push`; for the rest, issue the \
             live credentials that never expire again and rotate to a new colony account"
                .to_owned(),
        ]
    };
    ["bus", "store"]
        .into_iter()
        .zip(counts)
        .map(|(account, count)| {
            let detail = format!(
                "the {account} account carries {count} of {REVOCATION_CAP} revocations ({}%)",
                count * 100 / REVOCATION_CAP
            );
            if count >= REVOCATION_CAP {
                let detail = format!("{detail}: a push of its JWT and a host's revocation request are refused");
                Check::fail(check, detail, fix())
            } else if count >= REVOCATION_WARN {
                let detail = format!("{detail}: its JWT nears what NATS accepts in an update");
                Check::warn(check, detail, fix())
            } else {
                Check::ok(check, detail)
            }
        })
        .collect()
}

/// Whether a backup of `ants-server auth backup` holds the account keys of `team` and every key issued and revoked since
/// ([`backup::state`]); none without account keys.
pub(super) fn check_backup(team: &Path) -> Option<Check> {
    if !auth::holds_colony(team) {
        return None;
    }
    let check = "account keys backup";
    let dir = match auth::default_dir() {
        Ok(default) if default == team => String::new(),
        _ => format!(" --dir {}", team.display()),
    };
    let fix = vec![format!("ants-server auth backup FILE{dir}, then keep FILE off this machine")];
    let last = |record: &backup::Record| format!("{} ({})", creds::time(record.at), record.file.display());
    Some(match backup::state(team) {
        Err(e) => Check::warn(check, format!("{e:#}"), fix),
        Ok(backup::State::None) => Check::warn(
            check,
            format!(
                "no backup of the account keys in {}: without them no credentials can be issued, renewed or revoked \
                 again",
                team.display()
            ),
            fix,
        ),
        Ok(backup::State::Current(record)) => Check::ok(check, format!("backed up {}", last(&record))),
        Ok(backup::State::Behind { record, issued, revoked }) => {
            let mut since = Vec::new();
            match issued {
                0 => {}
                1 => since.push("1 issued.jsonl entry (a key issued, renewed or relabelled)".to_owned()),
                2.. => since.push(format!("{issued} issued.jsonl entries (keys issued, renewed or relabelled)")),
                _ => since.push("issued.jsonl changes".to_owned()),
            }
            if revoked {
                since.push("revocations".to_owned());
            }
            Check::warn(check, format!("the last backup, {}, predates {}", last(&record), since.join(" and ")), fix)
        }
    })
}

/// Whether the keeper (`ants keeper`), which holds no account key, runs as a user that reads none, on the machine
/// holding the colony's keys in `team`: with a keeper service installed for this user (`keeper_installed`), which it
/// runs as, or the keeper's credentials (`keeper.creds`) beside the keys, which `ants keeper` run by hand or with no
/// service reads as this user, warned when this user reads `account.nk` or `store.nk`, as one compromised keeper could
/// then sign any credentials. Nothing where the keys are not.
pub(super) fn check_keeper_isolation(team: &Path, keeper_installed: bool) -> Option<Check> {
    let check = "keeper key isolation";
    if !crate::auth::holds_colony(team) {
        return None;
    }
    let creds = team.join("keeper.creds");
    let creds_here = creds.exists();
    if !keeper_installed && !creds_here {
        return Some(Check::skip(check, "no keeper service installed here for this user, nor keeper.creds"));
    }
    let readable: Vec<String> = [crate::auth::ACCOUNT_SEED, crate::auth::STORE_SEED]
        .into_iter()
        .filter(|seed| std::fs::File::open(team.join(seed)).is_ok())
        .map(|seed| team.join(seed).display().to_string())
        .collect();
    if readable.is_empty() {
        return Some(Check::ok(check, format!("the keeper's user reads no account key in {}", team.display())));
    }
    let runs = if keeper_installed {
        "the keeper service runs as this user".to_owned()
    } else {
        format!("the keeper's credentials, {}, lie beside the keys of this user", creds.display())
    };
    Some(Check::warn(
        check,
        format!("{runs}, who reads {}: a compromised keeper could sign any credentials", readable.join(" and ")),
        vec![keeper_isolation_fix_for_config(team, None)],
    ))
}

/// The key-isolation check with the configuration that may leave tasks to the HTTP service.
pub(super) fn check_keeper_isolation_for_config(
    team: &Path,
    keeper_installed: bool,
    config: Option<&Path>,
) -> Option<Check> {
    let mut check = check_keeper_isolation(team, keeper_installed)?;
    if check.status == Status::Warn {
        check.fix = vec![keeper_isolation_fix_for_config(team, config)];
    }
    Some(check)
}

/// The command installing a keeper that cannot read the account keys in `team`.
pub(super) fn keeper_isolation_fix_for_config(team: &Path, config: Option<&Path>) -> String {
    let no_tasks = config.is_some_and(|path| crate::keeper::service_tasks(path).is_ok_and(|tasks| tasks));
    format!(
        "run the keeper as an OS user that cannot read {}: copy its credentials there and run \
         scripts/install-units.sh --no-daemon --no-nats --keeper CREDS{} as that user, then remove this user's \
         keeper service and keeper.creds here",
        team.display(),
        if no_tasks { " --no-tasks" } else { "" }
    )
}
