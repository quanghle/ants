//! The ant's entry in the colony, kept alive by heartbeats.

mod pick;
mod registration;
pub mod settings;
mod workload;

use ants_proto::{ANTS_VERSION, Activity, AntModel, ColonyEntry, PERMISSIONS_VERSION};
use chrono::Utc;

use crate::daemon::Config;

pub(crate) use pick::pick;
pub use pick::{STALE_AFTER, entry_in, has_capability, is_live, list_entries, naming_as_sage};
pub use registration::{
    Beats, LOOK_AGAIN, Recreate, Registration, hold, leave_unserved, may_start, register, stand_unserved, wait_for_turn,
};
pub use workload::{Working, Workload};

/// The colony entry of the ant of `config` on this machine, started now, naming the machine as `config` does, else by
/// its host name.
pub async fn entry(config: &Config) -> ColonyEntry {
    let now = Utc::now();
    let (presence, harness) = (&config.presence, &config.harness);
    let machine = match &presence.machine {
        Some(machine) => machine.clone(),
        None => machine().await,
    };
    ColonyEntry {
        ant: config.ant.clone(),
        machine,
        instance: uuid::Uuid::new_v4().to_string(),
        harness: harness.harness.to_string(),
        agent: None,
        capabilities: presence.capabilities.clone(),
        whoami: presence.whoami.clone(),
        profile: None,
        sense_unkept: None,
        workdir: Some(harness.workdir.display().to_string()),
        started_at: now,
        heartbeat_at: now,
        activity: Activity::Idle,
        handling: 0,
        harnesses: 0,
        escalate_to: config.policy.escalation.escalate_to.clone(),
        turn_budget: config.policy.escalation.turn_budget,
        sage: config.policy.sage.clone(),
        version: ANTS_VERSION.to_owned(),
        perms: PERMISSIONS_VERSION,
        signed_out: None,
        limited: None,
        spend_cap: None,
        failing: None,
        unserved: None,
        accepting: None,
        silent: None,
        stopping: None,
        refusing_since: None,
        fallback: None,
        memory_low: None,
        paused: config.pause.get(),
        drift: config.drift.get(),
        mcp: harness.harness.reports_mcp(),
        wake_telemetry: None,
        max_held: config.dispatch.max_held,
        dispatch: (!config.dispatch.on).then_some(false),
        model: AntModel::of(
            harness.model_settings.model.clone(),
            harness.model_settings.reasoning_effort.clone(),
            harness.model_settings.context.clone(),
        ),
    }
}

/// Host name of this machine, as `hostname` prints it.
pub async fn machine() -> String {
    printed(crate::process::output(tokio::process::Command::new("hostname")).await)
        .or_else(|| std::env::var("HOSTNAME").or_else(|_| std::env::var("COMPUTERNAME")).ok())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// The host name a run of `hostname` printed, if it succeeded and printed one.
pub(crate) fn printed(output: std::io::Result<std::process::Output>) -> Option<String> {
    let out = output.ok().filter(|out| out.status.success())?;
    Some(String::from_utf8_lossy(&out.stdout).trim().to_owned()).filter(|name| !name.is_empty())
}

#[cfg(test)]
mod tests {
    use ants_proto::UserId;

    use super::*;

    pub(super) fn entry(ant: &str, capabilities: &[&str]) -> ColonyEntry {
        entry_on(ant, "m", capabilities)
    }

    pub(super) fn entry_on(ant: &str, machine: &str, capabilities: &[&str]) -> ColonyEntry {
        ColonyEntry {
            instance: format!("{ant}@{machine}"),
            capabilities: capabilities.iter().map(|c| (*c).to_owned()).collect(),
            ..ants_test_support::colony_entry(ant, machine)
        }
    }

    #[tokio::test]
    async fn disabled_task_dispatch_is_published_without_disabling_messages() {
        let harnesses = crate::harness::Harnesses::builtin();
        let mut ant = crate::config::Ant::new("dev-a".parse().unwrap(), "/".into());
        ant.harness = Some("copilot".to_owned());
        ant.human = Some(ants_test_support::human());
        let mut config = ant.into_config("nats://unused", &harnesses).unwrap();
        assert!(super::entry(&config).await.dispatches());
        config.dispatch.on = false;
        let entry = super::entry(&config).await;
        assert!(!entry.dispatches());
        assert_eq!(entry.dispatch, Some(false));
        assert_eq!(entry.accepting, None);
    }

    #[tokio::test]
    async fn the_entry_names_the_sage_the_ant_s_config_and_shared_settings_resolve() {
        use crate::config::{Ant, Sage};
        use crate::profile::shared::Roles;

        let harnesses = crate::harness::Harnesses::builtin();
        let sage_of = async |ant: Ant| super::entry(&ant.into_config("nats://unused", &harnesses).unwrap()).await.sage;
        let mut dev_a = Ant::new("dev-a".parse().unwrap(), "/".into());
        dev_a.harness = Some("copilot".to_owned());
        dev_a.human = Some(ants_test_support::human());
        dev_a.machine = Some("m1".to_owned());
        assert_eq!(sage_of(dev_a.clone()).await, Some(UserId::sage()), "the default");
        let shared = Roles { sage: Some(Sage::Ant("lead".parse().unwrap())), ..Roles::default() };
        assert_eq!(sage_of(shared.overlay(dev_a.clone())).await, Some("lead".parse().unwrap()), "shared settings'");
        dev_a.sage = Some(Sage::None);
        assert_eq!(sage_of(dev_a.clone()).await, None, "reviews off");
        dev_a.sage = None;
        dev_a.is_sage = true;
        assert_eq!(sage_of(dev_a).await, None, "a sage has none");
    }
}
