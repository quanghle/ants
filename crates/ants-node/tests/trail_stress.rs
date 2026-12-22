//! The trail map under load: conductors ([`ants_daemon::trail`]) against a throwaway nats-server, each on a
//! current-thread runtime of its own as a daemon is, run many runs of saved trails at once over a map seeded with
//! many moves and credits of other conductors' runs, while the test kills and restarts them at random moments. The
//! ants answering the runs' steps and the runs' navigators are played by the test: each message is delivered again
//! until a conductor takes it, as a stream redelivers what a daemon did not ack. A run forks at a place declaring
//! outcomes; autopilot takes a pinned or proven edge from there, the navigator chooses where the others go, some by a
//! detour first. Credits of each run race from two connections as it ends.
//!
//! Once every run ended, the audit holds: each fork woke its navigator exactly once (the same message, by its id,
//! when a restart sent it again) or was taken by autopilot; each run ended exactly once; each leg of a run, its
//! detours' child runs included, that is at a place has exactly one move on the map, the one its route tells; the
//! strongest credit of each run stands; no step's reply was lost or taken twice; and the map folds the edges leaving
//! the fork's place from the seeded runs and the runs of the test alone. The latency of a navigator's wake, counted
//! from the reply that made the run fork, and of `find_trails` from a place over MCP, and the test process's peak
//! private memory are printed and held to the budgets below.
//!
//! [`conductors_navigating_their_runs`] has each conductor navigate its own runs; [`a_colony_navigator`] has one
//! colony navigator (`ColonySettings.navigator`) navigate every run, one turn at a time, and measures how the forks'
//! waits on it queue up.
//!
//! By default 1,000 seeded records, 20 runs on 3 conductors, which runs in under a minute. `ANTS_STRESS=N` seeds
//! 10,000×N records and runs 20×N runs on 2+N conductors.

#![cfg_attr(
    target_os = "macos",
    allow(linker_messages, reason = "a test binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]
#![cfg(unix)]

use std::sync::Mutex;

use ants_test_support::NatsServer;

#[path = "trail_stress/audit.rs"]
mod audit;
#[path = "trail_stress/measure.rs"]
mod measure;
#[path = "trail_stress/seed.rs"]
mod seed;
#[path = "trail_stress/world.rs"]
mod world;

use world::{Navigation, Scale};

/// Set in the process a case runs in, which the test starts: each case has a process of its own, whose memory is
/// measured.
const CHILD: &str = "ANTS_TRAIL_STRESS_CHILD";
/// One case at a time, so that cases do not share the machine.
static SERIAL: Mutex<()> = Mutex::new(());

/// How much to load: `ANTS_STRESS`, 0 by default.
fn stress() -> usize {
    std::env::var("ANTS_STRESS").ok().and_then(|n| n.parse().ok()).unwrap_or(0)
}

#[test]
fn conductors_navigating_their_runs() {
    run_case("conductors_navigating_their_runs", Navigation::Conductors);
}

#[test]
fn a_colony_navigator() {
    run_case("a_colony_navigator", Navigation::Colony);
}

/// Run the case navigated by `navigation`, the test `name`, in a process of its own: the test binary again, running
/// that test alone.
fn run_case(name: &str, navigation: Navigation) {
    if std::env::var_os(CHILD).is_some() {
        return case(navigation);
    }
    let _serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let told =
        |bytes: &[u8]| String::from_utf8_lossy(bytes).lines().filter(|l| !l.is_empty()).collect::<Vec<_>>().join("\n");
    println!("{}", told(&out.stdout));
    assert!(out.status.success(), "the case {name} failed: {}\n{}", out.status, told(&out.stderr));
}

fn case(navigation: Navigation) {
    let Some(server) = NatsServer::start() else { return };
    let scale = Scale::of(stress());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let report = runtime.block_on(world::run(&server, scale, navigation));
    let budgets = audit::Budgets::at(scale);
    report.print(&budgets);
    report.hold(&budgets);
}
