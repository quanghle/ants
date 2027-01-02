//! Operator updates and the daemon's automatic release policy.

use std::cmp::Ordering;
use std::path::Path;
use std::time::Duration;

use ants_daemon::config::AutoUpdate;
pub(crate) use ants_release::{Scratch, Version, prepare, resolve, unpack, verify};
use anyhow::{Context as _, Result};

use crate::service::{Action, Service, Services};

pub(crate) use ants_release::UpdateArgs;
use ants_release::{executable, install};

/// The interval between release polls, plus or minus half the jitter.
const POLL_EVERY: Duration = Duration::from_hours(24);
const POLL_JITTER: Duration = Duration::from_hours(2);
/// The first poll is random within ten minutes of start.
const FIRST_POLL: Duration = Duration::from_mins(10);
/// Failed polls retry at this interval, doubling up to a day.
const RETRY_AFTER: Duration = Duration::from_hours(1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Decision {
    Nothing,
    Warn,
    Install(Version),
    BusUnknown,
}

/// What to do with `latest`, given the running and bus versions: never downgrade or pass a bus's version.
pub(crate) fn decide(mode: AutoUpdate, running: &Version, latest: &Version, bus: Option<&Version>) -> Decision {
    match (mode, bus) {
        (AutoUpdate::Off, _) => Decision::Nothing,
        _ if latest <= running => Decision::Nothing,
        (AutoUpdate::Check, _) => Decision::Warn,
        (AutoUpdate::Install, None) => Decision::BusUnknown,
        (AutoUpdate::Install, Some(bus)) if bus <= running => Decision::Nothing,
        (AutoUpdate::Install, Some(bus)) => Decision::Install(latest.min(bus).clone()),
    }
}

fn apart(running: &Version, bus: &Version) -> Option<String> {
    match running.cmp(bus) {
        Ordering::Less => Some(format!(
            "this machine runs ants {running}, behind the bus's {bus} (the version `ants-server signer` runs)"
        )),
        Ordering::Greater => Some(format!(
            "this machine runs ants {running}, ahead of the bus's {bus} (the version `ants-server signer` runs): a release before 1.0 may change the wire, so update the hub first"
        )),
        Ordering::Equal => None,
    }
}

fn random_below(bound: Duration) -> Duration {
    use std::hash::BuildHasher as _;
    let random = std::collections::hash_map::RandomState::new().hash_one(std::time::Instant::now());
    let bound = u64::try_from(bound.as_millis()).unwrap_or(u64::MAX).max(1);
    Duration::from_millis(random % bound)
}

fn backoff(retry: Duration) -> Duration {
    retry.saturating_mul(2).min(POLL_EVERY)
}

/// Poll for stable releases while automatic updates are enabled.
pub(crate) async fn auto(mode: AutoUpdate, upgrade_check: Duration) {
    if mode == AutoUpdate::Off {
        return std::future::pending().await;
    }
    let mut wait = random_below(FIRST_POLL);
    let mut retry = RETRY_AFTER;
    loop {
        tokio::time::sleep(wait).await;
        match poll(mode, upgrade_check).await {
            Ok(true) => return std::future::pending().await,
            Ok(false) => {
                retry = RETRY_AFTER;
                wait = POLL_EVERY - POLL_JITTER / 2 + random_below(POLL_JITTER);
            }
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), retry_in = ?retry, "checking for a newer release of ants");
                (wait, retry) = (retry, backoff(retry));
            }
        }
    }
}

/// Poll once and report whether an install completed; a failed poll is retried by `auto`.
async fn poll(mode: AutoUpdate, upgrade_check: Duration) -> Result<bool> {
    let latest = resolve(None, false).await?;
    let version = latest.version().with_context(|| format!("release tag {} is not a version", latest.tag_name))?;
    let running = Version::running();
    let bus = ants_daemon::host::bus_version().and_then(|v| Version::parse(&v));
    if let Some(note) = bus.as_ref().and_then(|bus| apart(&running, bus)) {
        tracing::warn!("{note}");
    }
    match decide(mode, &running, &version, bus.as_ref()) {
        Decision::Nothing => {
            tracing::debug!(%running, latest = %version, bus = ?bus.map(|b| b.to_string()), "nothing to install");
            Ok(false)
        }
        Decision::Warn => {
            tracing::warn!(
                "ants {version} is available (running {running}); `ants-node update` installs it, or auto_update = \"install\" in the config file"
            );
            Ok(false)
        }
        Decision::BusUnknown => {
            tracing::warn!(
                "ants {version} is available (running {running}), but auto_update = \"install\" installs nothing while the bus version is unknown: the daemon reads it with the host credentials from `ants-server auth host`, from the record the signer puts in `ants_machines`"
            );
            Ok(false)
        }
        Decision::Install(target) => {
            let release = if target == version { latest } else { resolve(Some(&target.to_string()), false).await? };
            let exe = executable()?;
            let nats = install(&release, &exe).await?;
            tracing::info!(executable = %exe.display(), "installed ants {target} (was {running})");
            if let Some(nats) = nats {
                tracing::info!("installed {nats}");
            }
            if upgrade_check.is_zero() {
                tracing::warn!("--upgrade-check is 0: the daemon runs ants {running} until restarted");
            }
            Ok(true)
        }
    }
}

pub(crate) async fn run(args: UpdateArgs) -> Result<()> {
    let (nats, available, installed) = ants_release::run(args).await?;
    if available {
        std::process::exit(ants_release::AVAILABLE_EXIT_CODE);
    }
    if installed {
        for line in services_note(&mut Services::local(), nats.as_deref()) {
            println!("{line}");
        }
    }
    Ok(())
}

fn services_note(services: &mut Services, nats_server: Option<&Path>) -> Vec<String> {
    let mut lines = vec!["services restart onto their new binary within --upgrade-check (30s by default); restart any started by hand or with --upgrade-check 0".to_owned()];
    for service in [Service::Daemon, Service::Webhook, Service::Bridge, Service::BridgeServe, Service::Server] {
        let Some(unit) = services.unit(service) else { continue };
        let every = unit.flag("--upgrade-check").or_else(|| unit.env("ANTS_UPGRADE_CHECK"));
        if every.and_then(|e| ants_proto::duration::parse(e).ok()).is_some_and(|d| d.is_zero())
            && let Some(restart) = services.by_hand(service, Action::Restart)
        {
            lines.push(format!("an installed service checks for no upgrade; restart it: {restart}"));
        }
    }
    if let Some(nats) = nats_server
        && services.unit(Service::Nats).is_some_and(|unit| {
            unit.args.first().is_some_and(|program| crate::doctor::same_file(Path::new(program), nats))
        })
        && let Some(restart) = services.by_hand(Service::Nats, Action::Restart)
    {
        lines.push(format!("the nats-server service runs the old nats-server until restarted: {restart}"));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(text: &str) -> Version {
        Version::parse(text).unwrap()
    }

    #[test]
    fn auto_update_acts_on_a_newer_release_only_and_backs_off() {
        let (running, newer, older) = (v("v0.2.0"), v("v0.3.0"), v("v0.1.0"));
        assert_eq!(decide(AutoUpdate::Off, &running, &newer, Some(&newer)), Decision::Nothing);
        assert_eq!(decide(AutoUpdate::Check, &running, &newer, None), Decision::Warn);
        assert_eq!(decide(AutoUpdate::Install, &running, &newer, Some(&newer)), Decision::Install(newer.clone()));
        for mode in [AutoUpdate::Off, AutoUpdate::Check, AutoUpdate::Install] {
            let bus = Some(&newer);
            assert_eq!(decide(mode, &running, &running, bus), Decision::Nothing, "{mode:?}");
            assert_eq!(decide(mode, &running, &older, bus), Decision::Nothing, "{mode:?} never downgrades");
        }
        let mut retry = RETRY_AFTER;
        let waits: Vec<_> = (0..7)
            .map(|_| {
                let wait = retry;
                retry = backoff(retry);
                wait.as_secs() / 3600
            })
            .collect();
        assert_eq!(waits, [1, 2, 4, 8, 16, 24, 24]);
        assert!(random_below(FIRST_POLL) < FIRST_POLL);
    }

    #[test]
    fn install_goes_up_to_the_version_the_bus_runs_and_check_says_where_the_machine_stands() {
        let (v3, v4, v5) = (v("v0.3.0"), v("v0.4.0"), v("v0.5.0"));
        assert_eq!(decide(AutoUpdate::Install, &v4, &v5, Some(&v4)), Decision::Nothing, "the bus runs 0.4.0");
        assert_eq!(decide(AutoUpdate::Install, &v4, &v5, Some(&v5)), Decision::Install(v5.clone()), "then 0.5.0");
        assert_eq!(decide(AutoUpdate::Install, &v3, &v5, Some(&v4)), Decision::Install(v4.clone()), "up to the bus");
        assert_eq!(decide(AutoUpdate::Install, &v5, &v5, Some(&v4)), Decision::Nothing, "ahead of the bus");
        assert_eq!(decide(AutoUpdate::Install, &v4, &v5, None), Decision::BusUnknown);
        assert_eq!(decide(AutoUpdate::Check, &v4, &v5, Some(&v4)), Decision::Warn);
        assert_eq!(apart(&v4, &v4), None);
        assert!(apart(&v3, &v4).unwrap().contains("ants v0.3.0, behind the bus's v0.4.0"), "{:?}", apart(&v3, &v4));
        assert!(apart(&v5, &v4).unwrap().contains("ants v0.5.0, ahead of the bus's v0.4.0"), "{:?}", apart(&v5, &v4));
    }
}
