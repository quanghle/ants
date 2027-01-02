//! End to end against a real nats-server: `ants ask --wait` -> `ants daemon` -> harness over ACP -> reply.
//!
//! The harness is this test binary itself: started through a `copilot` symlink on the daemon's PATH, or a
//! `stub-adapter` one a config file defines as a harness, it serves ACP on stdio and answers every prompt with
//! `stub: <prompt>`.

#![cfg_attr(
    target_os = "macos",
    allow(linker_messages, reason = "a test binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]
#![expect(clippy::disallowed_methods, reason = "tests read and hear as they please")]

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use agent_client_protocol::v1::schema::{
    AgentCapabilities, ContentBlock, ContentChunk, InitializeRequest, InitializeResponse, NewSessionRequest,
    NewSessionResponse, PromptRequest, PromptResponse, SessionConfigKind, SessionConfigOption,
    SessionConfigSelectOption, SessionNotification, SessionUpdate, SetSessionConfigOptionRequest,
    SetSessionConfigOptionResponse, StopReason, TextContent,
};
use agent_client_protocol::{Agent, Stdio as AcpStdio};
use ants_daemon::profile::identity::Identity;
use ants_daemon::sync::MutexExt as _;
use ants_proto::{SenseId, UserId};
use ants_test_support::{NatsServer, ants_command, free_port, scratch_dir, wait_until};

const ANTS: &str = env!("CARGO_BIN_EXE_ants-node");
const WAIT: Duration = Duration::from_secs(60);
/// How often a wait looks again.
const POLL: Duration = Duration::from_millis(100);
static SERVICE_BUILD: OnceLock<Result<(), String>> = OnceLock::new();

#[path = "e2e/churn.rs"]
mod churn;
#[path = "e2e/colonies.rs"]
mod colonies;
#[path = "e2e/flood.rs"]
mod flood;
#[path = "e2e/full.rs"]
mod full;
#[path = "e2e/junk.rs"]
mod junk;
#[path = "e2e/leaf.rs"]
mod leaf;
#[path = "e2e/lifecycle_burst.rs"]
mod lifecycle_burst;
#[path = "e2e/many.rs"]
mod many;
#[path = "e2e/milestones.rs"]
mod milestones;
#[path = "e2e/moves.rs"]
mod moves;
#[path = "e2e/restart.rs"]
mod restart;
#[path = "e2e/shared_hub.rs"]
mod shared_hub;
#[path = "e2e/soak.rs"]
mod soak;
#[path = "e2e/storm.rs"]
mod storm;
#[path = "e2e/tasks.rs"]
mod tasks;
#[path = "e2e/worktrees.rs"]
mod worktrees;

fn main() {
    let me = std::env::args().next().unwrap_or_default();
    if fixture_mode(&me) {
        return;
    }
    let filters: Vec<String> = std::env::args().skip(1).filter(|a| !a.starts_with('-')).collect();
    if filters == ["soak"] {
        return soak::run_probe();
    }
    if special(&filters) {
        return;
    }
    let tests: [(&str, fn()); _] = [
        ("the_service_fixture_is_beside_the_node_binary", the_service_fixture_is_beside_the_node_binary),
        ("the_service_fixture_checks_an_existing_binary_once", the_service_fixture_checks_an_existing_binary_once),
        ("service_fixture_requires_existing_binary", service_fixture_requires_existing_binary),
        ("the_service_fixture_uses_the_prepared_toolchain", the_service_fixture_uses_the_prepared_toolchain),
        ("ask_gets_the_reply_of_a_daemon_harness", ask_gets_the_reply_of_a_daemon_harness),
        ("a_daemon_exits_once_its_executable_was_replaced", a_daemon_exits_once_its_executable_was_replaced),
        (
            "a_daemon_gives_up_draining_for_an_upgrade_after_the_drain_limit",
            a_daemon_gives_up_draining_for_an_upgrade_after_the_drain_limit,
        ),
        ("custom_whoami_and_tools_reach_the_harness", custom_whoami_and_tools_reach_the_harness),
        ("channels_are_managed_posted_to_and_read", channels_are_managed_posted_to_and_read),
        ("files_are_attached_listed_and_saved", files_are_attached_listed_and_saved),
        (
            "the_builtin_messenger_has_a_standby_and_the_short_name_is_ordinary",
            the_builtin_messenger_has_a_standby_and_the_short_name_is_ordinary,
        ),
        (
            "the_last_messenger_drains_when_its_credentials_are_removed",
            the_last_messenger_drains_when_its_credentials_are_removed,
        ),
        (
            "a_configured_adapter_serves_ants_the_messenger_and_the_cli",
            a_configured_adapter_serves_ants_the_messenger_and_the_cli,
        ),
        (
            "setup_brings_a_machine_up_once_and_completions_name_its_ants_channels_and_threads",
            setup_brings_a_machine_up_once_and_completions_name_its_ants_channels_and_threads,
        ),
        (
            "a_trail_run_steps_through_a_served_ant_and_tells_its_owner_on_its_thread",
            a_trail_run_steps_through_a_served_ant_and_tells_its_owner_on_its_thread,
        ),
        ("a_flood_of_messages_is_answered_once_each", flood::a_flood_of_messages_is_answered_once_each),
        ("queue_and_prompts_survive_repeated_reload", queue_and_prompts_survive_repeated_reload),
        ("reloads_under_traffic_lose_no_message", churn::reloads_under_traffic_lose_no_message),
        (
            "two_colonies_on_a_machine_share_no_file_or_socket",
            colonies::two_colonies_on_a_machine_share_no_file_or_socket,
        ),
        (
            "credentials_of_another_colony_or_half_written_are_refused_and_the_ants_stay",
            colonies::credentials_of_another_colony_or_half_written_are_refused_and_the_ants_stay,
        ),
        (
            "two_colonies_on_a_shared_hub_each_served_by_its_own_daemon",
            shared_hub::two_colonies_on_a_shared_hub_each_served_by_its_own_daemon,
        ),
        ("a_flapping_uplink_loses_no_message", leaf::a_flapping_uplink_loses_no_message),
        ("a_restarted_server_is_asked_for_nothing_denied", restart::a_restarted_server_is_asked_for_nothing_denied),
        ("lost_consumers_are_created_again", restart::lost_consumers_are_created_again),
        (
            "consumers_lost_behind_a_leaf_node_are_created_again",
            restart::consumers_lost_behind_a_leaf_node_are_created_again,
        ),
        (
            "junk_on_the_subjects_is_dead_lettered_once_and_the_ant_answers_on",
            junk::junk_on_the_subjects_is_dead_lettered_once_and_the_ant_answers_on,
        ),
        ("a_full_hub_answers_once_space_returns", full::a_full_hub_answers_once_space_returns),
        ("a_channel_storm_ends_at_the_turn_budget", storm::a_channel_storm_ends_at_the_turn_budget),
        ("many_ants_in_worktrees_answer_once_and_clean_up", many::many_ants_in_worktrees_answer_once_and_clean_up),
        ("ants_move_between_machines_and_back", moves::ants_move_between_machines_and_back),
        ("an_ant_moves_between_leaf_machines_and_back", moves::leaf::an_ant_moves_between_leaf_machines_and_back),
        ("a_loaded_task_board_closes_each_task_once", tasks::a_loaded_task_board_closes_each_task_once),
        (
            "a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart",
            milestones::a_shared_milestone_orders_dispatch_across_three_boards_and_survives_restart,
        ),
        (
            "worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest",
            worktrees::worktrees_go_when_nothing_is_lost_and_doctor_names_the_rest,
        ),
    ];
    // As libtest takes them, for scripts/test-shard.sh: `--list` names every case, `--exact` matches whole names.
    let flag = |f: &str| std::env::args().any(|a| a == f);
    if flag("--list") {
        for (name, _) in tests {
            println!("{name}: test");
        }
        return;
    }
    let exact = flag("--exact");
    for (name, test) in tests {
        if filters.is_empty() || filters.iter().any(|f| if exact { name == f } else { name.contains(f.as_str()) }) {
            test();
            println!("test {name} ... ok");
        }
    }
}

fn fixture_mode(me: &str) -> bool {
    match Path::new(me).file_stem().and_then(|name| name.to_str()) {
        Some("copilot" | "stub-adapter") => stub_harness(),
        Some("ants-server") => {
            if let Err(error) = ants_operator::service() {
                eprintln!("Error: {error:#}");
                std::process::exit(1);
            }
        }
        _ => return false,
    }
    true
}

fn special(filters: &[String]) -> bool {
    match filters {
        [mode, config] if mode == "service-for-test" => service_for_test(Path::new(config)),
        [probe] if probe == "lifecycle_burst" => lifecycle_burst::measure(),
        [mode, log] if mode == "lifecycle-probe-provider" => lifecycle_burst::provider(Path::new(log)),
        _ => return false,
    }
    true
}

fn service_for_test(config: &Path) {
    let status = service_command(config).status().unwrap();
    if !status.success() {
        std::process::exit(status.code().unwrap_or(1));
    }
}

/// The real service executable beside the test profile, without a production or test dependency on the service crate.
fn service_command(config: &Path) -> Command {
    let node = Path::new(ANTS);
    let profile = node.parent().unwrap();
    let existing = std::env::var_os("ANTS_E2E_SERVICE_BINARY").as_deref() == Some(std::ffi::OsStr::new("1"));
    let binary = ensure_service_binary(node, &SERVICE_BUILD, existing, || {
        let target = profile
            .ancestors()
            .find(|path| path.join("CACHEDIR.TAG").is_file())
            .unwrap_or_else(|| profile.parent().unwrap());
        let mut cargo = service_cargo(
            Path::new(env!("CARGO")),
            std::env::var_os("ANTS_E2E_SERVICE_HOST").as_deref() == Some(std::ffi::OsStr::new("1")),
        )?;
        cargo
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
            .args(["--locked", "-p", "ants-server", "--bin", "ants-server", "--target-dir"])
            .arg(target);
        if let Some(cross_target) = profile.parent().filter(|parent| *parent != target) {
            cargo.arg("--target").arg(cross_target.file_name().unwrap());
        }
        if profile.file_name().is_some_and(|name| name == "release") {
            cargo.arg("--release");
        }
        let status =
            cargo.status().map_err(|error| format!("building ants-server for the node E2E fixture: {error}"))?;
        if status.success() { Ok(()) } else { Err(format!("building ants-server for the node E2E fixture: {status}")) }
    })
    .unwrap_or_else(|error| panic!("{error}"));
    let mut command = Command::new(binary);
    command.arg("serve").arg("--config").arg(config);
    command
}

fn service_cargo(cargo: &Path, host: bool) -> Result<Command, String> {
    let mut cargo = cargo.to_path_buf();
    let bin = cargo.parent().unwrap();
    if bin.parent().and_then(Path::parent).and_then(Path::file_name).is_none_or(|name| name != "toolchains")
        && bin.join(format!("rustup{}", std::env::consts::EXE_SUFFIX)).is_file()
    {
        let output = Command::new(bin.join(format!("rustup{}", std::env::consts::EXE_SUFFIX)))
            .args(["which", "cargo"])
            .output()
            .map_err(|error| format!("locating the prepared Cargo for the node E2E fixture: {error}"))?;
        if !output.status.success() {
            return Err(format!(
                "locating the prepared Cargo for the node E2E fixture: {}",
                String::from_utf8_lossy(&output.stderr)
            ));
        }
        cargo = PathBuf::from(String::from_utf8(output.stdout).map_err(|error| error.to_string())?.trim());
    }
    let bin = cargo.parent().unwrap();
    let mut command = Command::new(&cargo);
    command.arg("build");
    if let Some(toolchain) = bin
        .parent()
        .filter(|path| path.parent().and_then(Path::file_name) == Some(std::ffi::OsStr::new("toolchains")))
        .and_then(Path::file_name)
    {
        command.env("RUSTUP_TOOLCHAIN", toolchain);
    }
    for (name, env) in [("rustc", "RUSTC"), ("rustdoc", "RUSTDOC")] {
        let path = bin.join(format!("{name}{}", std::env::consts::EXE_SUFFIX));
        if path.is_file() {
            command.env(env, path);
        }
    }
    if let Some(path) = std::env::var_os("PATH") {
        let mut paths = vec![bin.to_path_buf()];
        paths.extend(std::env::split_paths(&path));
        command.env("PATH", std::env::join_paths(paths).map_err(|error| error.to_string())?);
    }
    if host {
        command.args(["--features", "ants-server/host"]);
    }
    Ok(command)
}

fn ensure_service_binary(
    node: &Path,
    checked: &OnceLock<Result<(), String>>,
    existing: bool,
    build: impl FnOnce() -> Result<(), String>,
) -> Result<PathBuf, String> {
    let binary = node.with_file_name(format!("ants-server{}", std::env::consts::EXE_SUFFIX));
    if existing {
        return if binary.is_file() {
            Ok(binary)
        } else {
            Err(format!("the workspace-built node E2E service is missing at {}", binary.display()))
        };
    }
    checked.get_or_init(build).as_ref().map_err(Clone::clone)?;
    if binary.is_file() {
        Ok(binary)
    } else {
        Err(format!("Cargo did not produce the node E2E service at {}", binary.display()))
    }
}

fn the_service_fixture_is_beside_the_node_binary() {
    let config = Path::new("service.toml");
    let command = service_command(config);
    assert_eq!(
        command.get_program(),
        Path::new(ANTS).with_file_name(format!("ants-server{}", std::env::consts::EXE_SUFFIX))
    );
}

fn the_service_fixture_checks_an_existing_binary_once() {
    let dir = scratch_dir("node-service-fixture");
    let node = dir.join("ants-node");
    let service = node.with_file_name(format!("ants-server{}", std::env::consts::EXE_SUFFIX));
    std::fs::write(&service, "").unwrap();
    let checked = OnceLock::new();
    let calls = std::cell::Cell::new(0);
    assert_eq!(
        ensure_service_binary(&node, &checked, false, || {
            calls.set(calls.get() + 1);
            Ok(())
        }),
        Ok(service.clone())
    );
    assert_eq!(ensure_service_binary(&node, &checked, false, || panic!("rechecked a fresh service")), Ok(service));
    assert_eq!(calls.get(), 1);

    let failed = OnceLock::new();
    assert_eq!(
        ensure_service_binary(&node, &failed, false, || Err("build failed".to_owned())),
        Err("build failed".to_owned())
    );
    assert_eq!(
        ensure_service_binary(&node, &failed, false, || panic!("retried a failed build")),
        Err("build failed".to_owned())
    );
    ants_test_support::remove_scratch(&dir);
}

fn service_fixture_requires_existing_binary() {
    let dir = scratch_dir("node-service-existing");
    let node = dir.join("ants-node");
    let service = node.with_file_name(format!("ants-server{}", std::env::consts::EXE_SUFFIX));
    let checked = OnceLock::new();
    assert_eq!(
        ensure_service_binary(&node, &checked, true, || panic!("built a missing required service")),
        Err(format!("the workspace-built node E2E service is missing at {}", service.display()))
    );
    std::fs::write(&service, "").unwrap();
    assert_eq!(
        ensure_service_binary(&node, &checked, true, || panic!("rebuilt an existing required service")),
        Ok(service)
    );
    ants_test_support::remove_scratch(&dir);
}

fn the_service_fixture_uses_the_prepared_toolchain() {
    let dir = scratch_dir("node-service-toolchain");
    let bin = dir.join("toolchains/prepared-test/bin");
    std::fs::create_dir_all(&bin).unwrap();
    for name in ["cargo", "rustc", "rustdoc"] {
        std::fs::write(bin.join(format!("{name}{}", std::env::consts::EXE_SUFFIX)), "").unwrap();
    }
    let cargo = bin.join(format!("cargo{}", std::env::consts::EXE_SUFFIX));
    let command = service_cargo(&cargo, true).unwrap();
    assert_eq!(command.get_program(), cargo);
    assert_eq!(command.get_args().collect::<Vec<_>>(), ["build", "--features", "ants-server/host"]);
    let env = command.get_envs().collect::<HashMap<_, _>>();
    assert_eq!(env.get(std::ffi::OsStr::new("RUSTUP_TOOLCHAIN")), Some(&Some(std::ffi::OsStr::new("prepared-test"))));
    assert_eq!(
        env.get(std::ffi::OsStr::new("RUSTC")),
        Some(&Some(bin.join(format!("rustc{}", std::env::consts::EXE_SUFFIX)).as_os_str()))
    );
    assert_eq!(
        env.get(std::ffi::OsStr::new("RUSTDOC")),
        Some(&Some(bin.join(format!("rustdoc{}", std::env::consts::EXE_SUFFIX)).as_os_str()))
    );
    if let Some(Some(path)) = env.get(std::ffi::OsStr::new("PATH")) {
        assert_eq!(std::env::split_paths(path).next(), Some(bin));
    }
    assert_eq!(service_cargo(&cargo, false).unwrap().get_args().collect::<Vec<_>>(), ["build"]);
    ants_test_support::remove_scratch(&dir);
}

/// Make this test binary, the stub harness, available as `name` in `bin`.
fn link_self(bin: &Path, name: &str) {
    let exe = std::env::current_exe().unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(exe, bin.join(name)).unwrap();
    #[cfg(not(unix))]
    std::fs::copy(exe, bin.join(name).with_extension(std::env::consts::EXE_EXTENSION)).unwrap();
}

fn ask_gets_the_reply_of_a_daemon_harness() {
    exercise_daemon(false);
}

fn custom_whoami_and_tools_reach_the_harness() {
    exercise_daemon(true);
}

#[expect(clippy::too_many_lines, reason = "one scenario against one server, each step building on the ones before")]
fn exercise_daemon(custom_tools: bool) {
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("e2e", &server, "copilot");
    let dir = &fixture.dir;
    let ants = |args: &[&str]| fixture.ants(args);
    let init = run(ants(&["init"]));
    assert!(init.status.success(), "ants init: {}", String::from_utf8_lossy(&init.stderr));

    let home = dir.join("home");
    let metrics = format!("127.0.0.1:{}", free_port());
    let mut command = ants(&["daemon"]);
    if custom_tools {
        let config = dir.join("config.toml");
        std::fs::write(
            &config,
            format!(
                "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\nmetrics = {metrics:?}\n\
                 [[ant]]\nname = \"dev-a\"\nworkdir = {dir:?}\nhome = {home:?}\n\
                 whoami = \"Maintain the Rust backend.\"\n\
                 model = \"stub-model\"\nreasoning_effort = \"high\"\ncontext = \"long_context\"\n\
                 memory = \"Use the notes tool.\"\ntasks = \"Use the ticket tool.\"\n\
                 env = {{ ANTS_TEST_TOOL_DB = \"custom.db\", BD_DB = \"unmanaged.db\", BD_REMOTE = \"\" }}\n"
            ),
        )
        .unwrap();
        command.arg("--config").arg(config);
    } else {
        command.env("ANTS_ANT", "dev-a").arg("--home").arg(&home).arg("--workdir").arg(dir);
        command.arg("--harness").arg("copilot").arg("--human").arg("human");
        command.arg("--metrics").arg(&metrics);
    }
    command.env("PATH", &fixture.bin).env_remove("BD_DB").env_remove("BD_REMOTE").env("RUST_LOG", "info");
    let daemon = fixture.spawn_daemon(&mut command, "daemon.log");
    let daemon_log = || daemon.log();

    let ask = run(ants(&["ask", "--wait", "@dev-a", "hello", "there"]));
    let stdout = String::from_utf8_lossy(&ask.stdout);
    assert!(ask.status.success(), "ants ask: {}\ndaemon log:\n{}", String::from_utf8_lossy(&ask.stderr), daemon_log());
    let mut said = stdout.lines();
    let thread = said.next().and_then(|l| l.strip_prefix("thread ")).expect(&stdout).to_owned();
    let message = said.next().and_then(|l| l.strip_prefix("message ")).expect(&stdout).to_owned();
    // The sense brief, naming the ant's sense id and today, comes between the instructions and the message, which opens
    // with a header naming its sender.
    let expected = if custom_tools {
        [
            "dev-a: stub: [ants role dev-a]\nMaintain the Rust backend.\n\n\
             [ants memory]\nUse the notes tool.\n\n[ants tasks]\nUse the ticket tool.\n\n\
             [ants brief from sense]\n## Identity\ndev-a (sense identity ",
            "- sense_brief: show this brief again, with the other threads in flight now.\n\n\
             [ants message from human]\nhello there\ncustom.db; BD_DB=unmanaged.db; BD_REMOTE=\n\
             model=stub-model; effort=high; context=long_context\n",
        ]
    } else {
        [
            "dev-a: stub: [ants brief from sense]\n## Identity\ndev-a (sense identity ",
            "- sense_brief: show this brief again, with the other threads in flight now.\n\n[ants message from human]\nhello there\n",
        ]
    };
    let [start, end] = expected;
    let found = stdout.find(start).is_some_and(|at| stdout[at + start.len()..].contains(end));
    assert!(found, "{stdout}\ndaemon log:\n{}", daemon_log());
    assert!(!home.join(".bd").exists(), "ants must not initialize a tool workspace");

    let colony = run(ants(&["colony", "--json"]));
    assert!(colony.status.success(), "ants colony: {}", String::from_utf8_lossy(&colony.stderr));
    let lines: Vec<serde_json::Value> = colony
        .stdout
        .split(|b| *b == b'\n')
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_slice(l).unwrap())
        .collect();
    assert_eq!(lines[0]["settings"]["trails"], "required", "the colony's settings first, at their defaults");
    let entry = &lines[1];
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert_eq!(entry["ant"], "dev-a");
    if custom_tools {
        assert_eq!(entry["whoami"], "Maintain the Rust backend.");
        assert!(!String::from_utf8_lossy(&colony.stdout).contains("Use the notes tool."));
    } else {
        assert!(entry.get("whoami").is_none());
    }

    // Without the admin role, here on a server without credentials or a host connection, the daemon serving the ant
    // shows its core and provider memories, and no memory files or bd memories, which only an admin order reads.
    let memories = run(ants(&["ant", "memories", "dev-a", "--json"]));
    let stderr = String::from_utf8_lossy(&memories.stderr);
    assert!(memories.status.success(), "ants ant memories: {stderr}\ndaemon log:\n{}", daemon_log());
    let memories: serde_json::Value = serde_json::from_slice(&memories.stdout).unwrap();
    if custom_tools {
        assert_eq!(memories["core"]["whoami"], "Maintain the Rust backend.", "{memories}");
        assert_eq!(memories["core"]["tasks"], "Use the ticket tool.", "{memories}");
    }
    let provider = &memories["provider"];
    assert!(provider["provider"].is_string(), "the provider's view: {memories}");
    assert!(!provider["error"].as_str().unwrap_or_default().contains("no identity"), "{memories}");
    assert!(memories.get("files").is_none() && memories.get("bd").is_none(), "{memories}");
    assert_eq!(memories["skipped"][0]["what"], "memory files and bd memories", "{memories}");

    // The identity record names the sense id the home keeps: an ant served alone (`--ant`) keeps one too, sense
    // linking on its own.
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let record = runtime.block_on(async {
        let (_, js) =
            ants_daemon::bus::connect(&server.url, None, None, &ants_test_support::human(), "e2e").await.unwrap();
        let dev_a = "dev-a".parse().unwrap();
        Identity::new(&js, None, &dev_a).await.unwrap().read().await.unwrap().expect("the daemon created it")
    });
    let kept = std::fs::read_to_string(home.join(".sense/id")).ok();
    assert_eq!(record.sense.as_ref().map(SenseId::as_str), kept.as_deref().map(str::trim), "{record:?}");
    assert!(kept.is_some(), "an ant with built-in sense keeps a sense id");

    // ask --wait returns on the reply, which comes before the daemon acks the message: its queue empties soon after.
    let text = wait_until(WAIT, POLL, || {
        let text = String::from_utf8_lossy(&run(ants(&["ant", "show", "dev-a"])).stdout).into_owned();
        if text.contains("no messages waiting") {
            return Ok(text);
        }
        Err(format!("the queue did not empty:\n{text}\ndaemon log:\n{}", daemon_log()))
    });
    // The ant's face goes before its name.
    let first = text.lines().next().unwrap_or_default();
    assert!(first.contains(" dev-a: live") && text.contains("holds:\n  none"), "{text}");
    assert!(text.contains("no messages waiting") && text.contains(&thread[..8]), "{text}");
    let shown = run(ants(&["ant", "show", "dev-a", "--json"]));
    assert!(shown.status.success(), "ants ant show: {}", String::from_utf8_lossy(&shown.stderr));
    let shown: serde_json::Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown["colony"]["ant"], "dev-a", "{shown}");
    assert_eq!(shown["queue"], serde_json::json!([]), "{shown}");
    assert_eq!(shown["threads"][0]["thread_id"], thread.as_str(), "{shown}");
    if custom_tools {
        let model = serde_json::json!({"model": "stub-model", "reasoning_effort": "high", "context": "long_context"});
        assert_eq!(shown["colony"]["model"], model, "{shown}");
    }

    // dev-a answered the human's thread, and ask --wait read the answer: nothing waits on the human.
    let status = run(ants(&["status", "--json"]));
    assert!(status.status.success(), "ants status: {}", String::from_utf8_lossy(&status.stderr));
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(
        status["home"],
        serde_json::json!({"approve": 0, "question": 0, "stuck": 0, "task": 0, "message": 0, "mention": 0, "finished": 0})
    );
    assert!(status["working"].is_array() && status["spend_today"].is_number(), "{status}");
    let tmux = run(ants(&["status", "--tmux"]));
    let tmux = String::from_utf8_lossy(&tmux.stdout);
    assert!(tmux.starts_with("⚑0 ◐") && tmux.contains(" $"), "{tmux}");

    // A reaction is no message: it wakes no ant.
    let react = |args: &[&str]| {
        let out = run(ants(&[&["react"], args].concat()));
        assert!(out.status.success(), "ants react: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    assert_eq!(react(&[&message, "eyes"]), format!("reacted eyes to message {message}\n"));
    assert_eq!(react(&[&message, "eyes"]), format!("already reacted eyes to message {message}\n"));
    react(&[&message, "check"]);
    assert_eq!(react(&[&message, "--remove", "check"]), format!("removed check from message {message}\n"));
    let shown = run(ants(&["thread", "show", &thread]));
    let shown = String::from_utf8_lossy(&shown.stdout);
    assert!(shown.contains(&format!(" · message {message}\n  hello there\n  reacted eyes: human\n")), "{shown}");

    let (status, health) = get(&metrics, "/healthz");
    assert_eq!((status, health.as_str()), (200, "ok\n"), "daemon log:\n{}", daemon_log());
    // A prompt leaves the in-flight gauge as it ends, which may be after its answer was read.
    let exposition = wait_until(WAIT, POLL, || {
        let (status, exposition) = get(&metrics, "/metrics");
        assert_eq!(status, 200);
        let settled = ["ants_prompts_total{ant=\"dev-a\"} 1", "ants_prompts_in_flight{ant=\"dev-a\"} 0"]
            .iter()
            .all(|line| exposition.lines().any(|l| l == *line));
        if settled { Ok(exposition) } else { Err(exposition) }
    });
    for line in [
        "# TYPE ants_nats_connected gauge",
        "ants_nats_connected{ant=\"dev-a\"} 1",
        "# TYPE ants_prompts_total counter",
        "ants_prompts_total{ant=\"dev-a\"} 1",
        "ants_prompts_in_flight{ant=\"dev-a\"} 0",
        "ants_prompt_outcomes_total{ant=\"dev-a\",outcome=\"succeeded\"} 1",
        "ants_prompt_duration_seconds_count{ant=\"dev-a\"} 1",
        "ants_prompt_first_output_seconds_count{ant=\"dev-a\"} 1",
    ] {
        assert!(exposition.lines().any(|l| l == line), "{line} in:\n{exposition}");
    }
    if cfg!(any(target_os = "linux", target_os = "macos", windows)) {
        let value =
            |prefix| exposition.lines().find_map(|line| line.strip_prefix(prefix)).unwrap().parse::<f64>().unwrap();
        assert!(value("ants_daemon_rss_bytes ") > 0.0);
        assert!(value("ants_harness_rss_bytes{ant=\"dev-a\"} ") > 0.0);
        assert!(value("ants_daemon_cpu_seconds_total ") >= 0.0);
        assert!(value("ants_harness_cpu_seconds_total{ant=\"dev-a\"} ") >= 0.0);
    }
    assert_eq!(get(&metrics, "/nothing").0, 404);

    if !custom_tools {
        // A reply with no prompt running is an ordinary message on the thread.
        let ask = run(ants(&["ask", "--wait", "--thread", &thread, "@dev-a", "go", "left"]));
        let stdout = String::from_utf8_lossy(&ask.stdout);
        assert!(ask.status.success(), "ants ask: {}", String::from_utf8_lossy(&ask.stderr));
        assert!(stdout.starts_with(&format!("thread {thread}\n")), "{stdout}");
        assert!(stdout.contains("dev-a: stub: go left\n"), "{stdout}\ndaemon log:\n{}", daemon_log());

        // A message from a file, or written in an editor, keeps its lines.
        let file = dir.join("message.md");
        std::fs::write(&file, "first line\n\n  indented\nlast\n").unwrap();
        let ask = run(ants(&["ask", "--wait", "@dev-a", "--file", file.to_str().unwrap()]));
        let stdout = unbriefed(&String::from_utf8_lossy(&ask.stdout));
        assert!(stdout.contains("dev-a: stub: first line\n\n  indented\nlast\n"), "{stdout}\n{}", daemon_log());
        #[cfg(unix)]
        {
            let editor = dir.join("editor");
            ants_test_support::executable(&editor, "#!/bin/sh\nprintf 'from the\\n  editor\\n' > \"$1\"\n");
            let mut edit = ants(&["ask", "--wait", "--edit", "@dev-a"]);
            edit.env_remove("VISUAL").env("EDITOR", &editor);
            let ask = run(edit);
            let stdout = unbriefed(&String::from_utf8_lossy(&ask.stdout));
            assert!(stdout.contains("dev-a: stub: from the\n  editor\n"), "{stdout}\n{}", daemon_log());
            let mut cancel = ants(&["ask", "--edit", "@dev-a"]);
            cancel.env("VISUAL", "true");
            let cancelled = run(cancel);
            assert!(!cancelled.status.success() && cancelled.stdout.is_empty(), "{cancelled:?}");
            assert!(String::from_utf8_lossy(&cancelled.stderr).contains("the message is empty: nothing sent"));
        }
    }

    let inbox = run(ants(&["inbox"]));
    assert!(inbox.status.success(), "ants inbox: {}", String::from_utf8_lossy(&inbox.stderr));
    assert!(!String::from_utf8_lossy(&inbox.stdout).contains("stub:"), "ask --wait marked the reply read");
    let unread = run(ants(&["inbox", "--unread", "last"]));
    assert!(String::from_utf8_lossy(&unread.stdout).contains("marked 1 message to"), "{unread:?}");
    let inbox = run(ants(&["inbox"]));
    assert!(String::from_utf8_lossy(&inbox.stdout).contains("stub:"), "the latest reply is unread again: {inbox:?}");

    // Service managers stop it with SIGTERM: a clean stop, as on Ctrl-C.
    daemon.signal("-TERM");
    let status = daemon.wait_exit();
    assert!(status.success(), "daemon after SIGTERM: {status}\ndaemon log:\n{}", daemon_log());
    assert!(daemon_log().contains("stopped"), "daemon log:\n{}", daemon_log());

    drop(daemon);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

#[expect(clippy::too_many_lines, reason = "one scenario against one server, each step building on the ones before")]
fn channels_are_managed_posted_to_and_read() {
    use std::io::BufRead as _;

    let Some(server) = NatsServer::start() else { return };
    let ants = |args: &[&str]| ants_at(&server.url, args);
    let ok = |args: &[&str]| {
        let out = run(ants(args));
        let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success(), "ants {args:?}: {stderr}");
        (stdout.into_owned(), stderr.into_owned())
    };
    ok(&["init"]);

    let (created, warned) = ok(&["channel", "create", "#ops", "--member", "dev-a,dev-b", "--messenger", "triage"]);
    assert_eq!(created, "created #ops: members dev-a,dev-b; messenger triage\n");
    assert!(warned.contains("dev-a is not in the colony"), "{warned}");
    let again = run(ants(&["channel", "create", "ops"]));
    assert!(!again.status.success(), "a channel is created once");
    assert!(String::from_utf8_lossy(&again.stderr).contains("exists"));
    ok(&["channel", "create", "dev"]);
    assert_eq!(
        ok(&["channel", "add", "ops", "@dev-c", "dev-a"]).0,
        "#ops: members dev-a,dev-b,dev-c; messenger triage\n"
    );
    assert_eq!(ok(&["channel", "remove", "ops", "dev-a"]).0, "#ops: members dev-b,dev-c; messenger triage\n");
    assert_eq!(
        ok(&["channel", "set", "ops", "--default-messenger"]).0,
        "#ops: members dev-b,dev-c; messenger system-messenger (default)\n"
    );
    assert!(!run(ants(&["channel", "add", "qa", "dev-a"])).status.success(), "no such channel");
    assert_eq!(
        ok(&["channel", "set", "ops", "--owner", "lead"]).0,
        "#ops: members dev-b,dev-c; messenger system-messenger (default); owner lead\n"
    );
    assert!(!run(ants(&["channel", "set", "ops", "--owner", "human"])).status.success(), "no human owner");
    let rows: Vec<Vec<String>> =
        ok(&["channel", "list"]).0.lines().map(|l| l.split_whitespace().map(str::to_owned).collect()).collect();
    assert_eq!(
        rows,
        [
            vec!["CHANNEL", "MEMBERS", "MESSENGER", "OWNER"],
            vec!["#dev", "-", "system-messenger", "(default)", "-"],
            vec!["#ops", "dev-b,dev-c", "system-messenger", "(default)", "lead"]
        ]
    );
    // A human member of a channel sees its unread posts, its own counting as read.
    ok(&["channel", "add", "dev", "human"]);
    ok(&["post", "dev", "hello"]);
    let rows: Vec<Vec<String>> =
        ok(&["channel", "list"]).0.lines().map(|l| l.split_whitespace().map(str::to_owned).collect()).collect();
    assert_eq!(rows[0].last().map(String::as_str), Some("UNREAD"));
    assert_eq!(rows[1], ["#dev", "human", "system-messenger", "(default)", "-", "0"]);
    assert_eq!(rows[2].last().map(String::as_str), Some("-"), "not a member of #ops");

    let (posted, warned) = ok(&["post", "#ops", "@dev-c", "and", "@dev-z,", "look"]);
    let thread = posted.lines().next().and_then(|t| t.strip_prefix("thread ")).expect(&posted).to_owned();
    assert!(warned.contains("@dev-z is no member of #ops"), "{warned}");
    assert!(!warned.contains("@dev-c"), "{warned}");

    // `--follow` prints the posts on the thread as they come.
    let mut waiting = ants(&["post", "--follow", "--timeout", "30s", "ops", "anyone?"]);
    let mut waiting = Killed(waiting.stdout(Stdio::piped()).stderr(Stdio::null()).spawn().unwrap());
    let mut lines = std::io::BufReader::new(waiting.0.stdout.take().unwrap()).lines();
    let waited = lines.next().unwrap().unwrap().strip_prefix("thread ").unwrap().to_owned();
    assert!(lines.next().unwrap().unwrap().starts_with("message "));
    ok(&["post", "--thread", &waited, "ops", "still", "here"]);
    assert_eq!(lines.next().unwrap().unwrap(), "human: still here");
    drop(waiting);

    ok(&["post", "ops", "--thread", &thread, "any", "news?"]);
    let read = ok(&["channel", "read", "ops"]).0;
    let expected = [
        format!("thread {thread}"),
        "human: @dev-c and @dev-z, look".to_owned(),
        "    ".to_owned(),
        "human: any news?".to_owned(),
        String::new(),
        format!("thread {waited}"),
        "human: anyone?".to_owned(),
        "    ".to_owned(),
        "human: still here".to_owned(),
    ];
    let mut at = 0;
    for part in &expected {
        let found = read[at..].find(part.as_str()).unwrap_or_else(|| panic!("{part:?} after {at} in:\n{read}"));
        at += found + part.len();
    }
    let one = ok(&["channel", "read", "#ops", "--thread", &thread]).0;
    assert!(one.contains("any news?") && !one.contains("anyone?"), "{one}");
    let last = ok(&["channel", "read", "ops", "--limit", "1"]).0;
    assert!(last.contains("anyone?") && !last.contains("any news?"), "{last}");

    // A post from stdin keeps its lines.
    let mut piped =
        Killed(ants(&["post", "ops", "--file", "-"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap());
    piped.0.stdin.take().unwrap().write_all(b"@dev-b first\n  second\n").unwrap();
    let mut posted = String::new();
    piped.0.stdout.take().unwrap().read_to_string(&mut posted).unwrap();
    assert!(piped.0.wait().unwrap().success(), "{posted}");
    let multiline = posted.lines().next().and_then(|t| t.strip_prefix("thread ")).expect(&posted).to_owned();
    let read = ok(&["channel", "read", "ops", "--thread", &multiline]).0;
    // Indented under its first line.
    assert!(read.contains("human: @dev-b first\n      second\n"), "{read}");

    // Nobody serves the messenger: a `--wait` gives up at the timeout, with an error, a reaction meanwhile being no
    // reply.
    let mut asking = ants(&["ask", "--wait", "--timeout", "3s", "anyone", "there?"]);
    let mut asking = Killed(asking.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap());
    let mut said = std::io::BufReader::new(asking.0.stdout.take().unwrap()).lines();
    let thread = said.next().unwrap().unwrap().strip_prefix("thread ").unwrap().to_owned();
    let message = said.next().unwrap().unwrap().strip_prefix("message ").unwrap().to_owned();
    ok(&["react", &message, "eyes"]);
    let mut stderr = String::new();
    asking.0.stderr.take().unwrap().read_to_string(&mut stderr).unwrap();
    assert_eq!(asking.0.wait().unwrap().code(), Some(1), "{stderr}");
    assert!(stderr.contains(&format!("no reply on thread {thread} within 3s")), "{stderr}");
    assert!(stderr.contains("system-messenger is not in the colony, which lists no ant: no daemon beats"), "{stderr}");
    assert!(stderr.contains("--wait may not end until one does"), "{stderr}");

    assert_eq!(ok(&["channel", "delete", "dev"]).0, "deleted #dev; the posts to #dev stay in the stream\n");
    assert!(!ok(&["channel", "list"]).0.contains("#dev"));
    drop(server);
}

/// `--attach` stores files before the message carrying them, `ants thread show`, `ants channel read` and `ants notes` list
/// them with their handles, and `ants attachment get` saves one as stored, once.
fn files_are_attached_listed_and_saved() {
    let Some(server) = NatsServer::start() else { return };
    let dir = scratch_dir("attach");
    let ants = |args: &[&str]| {
        let mut command = ants_at(&server.url, args);
        command.current_dir(&dir);
        command
    };
    let ok = |args: &[&str]| {
        let out = run(ants(args));
        let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(out.status.success(), "ants {args:?}: {stderr}");
        stdout.into_owned()
    };
    let failed = |args: &[&str]| {
        let out = run(ants(args));
        assert!(!out.status.success(), "ants {args:?} succeeded");
        assert!(out.stdout.is_empty(), "nothing sent: {}", String::from_utf8_lossy(&out.stdout));
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    ok(&["init"]);
    let shot: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    std::fs::write(dir.join("shot.png"), &shot).unwrap();
    std::fs::write(dir.join("notes.txt"), b"line\n").unwrap();

    let asked = ok(&["ask", "@dev-a", "--attach", "shot.png", "--attach", "notes.txt", "look"]);
    let said: Vec<&str> = asked.lines().collect();
    let thread = said[0].strip_prefix("thread ").expect(&asked);
    let handles: Vec<&str> = said[2..].iter().map(|l| l.strip_prefix("attachment ").expect(&asked)).collect();
    assert_eq!(handles.len(), 2, "{asked}");
    assert!(handles.iter().all(|h| h.starts_with("human.inbox.dev-a.")), "{asked}");
    let shown = ok(&["thread", "show", thread]);
    assert!(shown.contains(&format!("\n  📎 shot.png (293 KiB) {}\n", handles[0])), "{shown}");
    assert!(shown.contains(&format!("\n  📎 notes.txt (5 B) {}\n", handles[1])), "{shown}");
    let json: serde_json::Value = serde_json::from_str(ok(&["thread", "show", thread, "--json"]).trim()).unwrap();
    let listed = &json["attachments"][0];
    assert_eq!(
        (&listed["handle"], &listed["mime"], &listed["size"]),
        (&handles[0].into(), &"image/png".into(), &300_000.into())
    );

    let missing = failed(&["ask", "@dev-a", "--attach", "notes.txt", "--attach", "missing.png", "lost"]);
    assert!(missing.contains("missing.png"), "{missing}");
    let nine: Vec<&str> = ["--attach", "notes.txt"].repeat(9);
    let many = failed(&[&["ask", "@dev-a"], &nine[..], &["too many"]].concat());
    assert!(many.contains("9 files to attach: a message carries at most 8"), "{many}");
    assert!(failed(&["notes", thread, "--attach", "notes.txt"]).contains("give TEXT"));

    std::fs::create_dir(dir.join("out")).unwrap();
    let saved = ok(&["attachment", "get", handles[0], "-o", "out"]);
    assert_eq!(saved, "saved shot.png (293 KiB, image/png) to out/shot.png\n");
    assert_eq!(std::fs::read(dir.join("out/shot.png")).unwrap(), shot);
    let again = failed(&["attachment", "get", handles[0], "-o", "out"]);
    assert!(again.contains("out/shot.png exists: not overwriting it"), "{again}");
    let mut here = ants(&["attachment", "get", handles[1]]);
    std::fs::create_dir(dir.join("here")).unwrap();
    here.current_dir(dir.join("here"));
    assert!(run(here).status.success());
    assert_eq!(std::fs::read(dir.join("here/notes.txt")).unwrap(), b"line\n");

    let posted = ok(&["post", "ops", "--attach", "notes.txt", "see", "the", "notes"]);
    let posted = posted.lines().find_map(|l| l.strip_prefix("attachment ")).expect(&posted).to_owned();
    assert!(posted.starts_with("human.chan.ops."), "{posted}");
    let read = ok(&["channel", "read", "ops"]);
    assert!(read.contains(&format!("    📎 notes.txt (5 B) {posted}\n")), "{read}");
    let noted = ok(&["notes", thread, "--attach", "shot.png", "the", "plan"]);
    let noted = noted.lines().find_map(|l| l.strip_prefix("attachment ")).expect(&noted).to_owned();
    assert!(noted.starts_with(&format!("human.notes.{thread}.")), "{noted}");
    let notes = ok(&["notes", thread]);
    assert!(notes.contains(&format!("the plan\n  📎 shot.png (293 KiB) {noted}\n")), "{notes}");
    ok(&["attachment", "get", &noted, "-o", "out/plan.png"]);
    assert_eq!(std::fs::read(dir.join("out/plan.png")).unwrap(), shot);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `cargo install` renames the new executable over the old one: the daemon stops as on SIGTERM and exits with status
/// 75, which the service units restart on.
fn a_daemon_exits_once_its_executable_was_replaced() {
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("upgrade", &server, "copilot");
    let (dir, bin) = (&fixture.dir, &fixture.bin);
    let installed = bin.join("ants");
    std::fs::copy(ANTS, &installed).unwrap();
    let mut daemon = ants_command(&installed);
    daemon
        .args([
            "--nats",
            &server.url,
            "daemon",
            "--ant",
            "dev-a",
            "--harness",
            "copilot",
            "--human",
            "human",
            "--upgrade-check",
            "1s",
        ])
        .arg("--workdir")
        .arg(dir)
        .arg("--home")
        .arg(dir.join("home"))
        .env("PATH", bin)
        .env("RUST_LOG", "info");
    let daemon = fixture.spawn_daemon(&mut daemon, "daemon.log");
    daemon.wait_log("serving inbox", 1);
    // A real wait: the daemon checks its executable every second (--upgrade-check 1s), so a window past one check is
    // what shows it staying while unreplaced.
    ants_test_support::quiet_for_blocking(
        Duration::from_millis(1500),
        "a check of the executable, which finds it unreplaced",
    );
    assert!(daemon.running(), "exited unreplaced\ndaemon log:\n{}", daemon.log());

    let staged = bin.join(".ants-new");
    std::fs::copy(ANTS, &staged).unwrap();
    std::fs::rename(&staged, &installed).unwrap();
    let status = daemon.wait_exit();
    assert_eq!(status.code(), Some(75), "daemon log:\n{}", daemon.log());
    let log = daemon.log();
    assert!(log.contains("the executable was replaced") && log.contains("stopped"), "{log}");
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

fn queue_and_prompts_survive_repeated_reload() {
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("reload-queue", &server, "copilot");
    assert!(run(fixture.ants(&["init"])).status.success());
    let dir = &fixture.dir;
    let config = dir.join("config.toml");
    let gate = dir.join("gate");
    let metrics = format!("127.0.0.1:{}", free_port());
    let write =
        |max_harnesses: usize| {
            std::fs::write(&config, format!(
            "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\nmetrics = {metrics:?}\n\
             [[ant]]\nname = \"dev-a\"\nworkdir = {dir:?}\nhome = {dir:?}\nmax_harnesses = {max_harnesses}\n"
        )).unwrap();
        };
    write(1);
    let mut command = fixture.ants(&["daemon", "--config"]);
    command
        .arg(&config)
        .env("PATH", &fixture.bin)
        .env("ANTS_TEST_PROMPT_GATE", &gate)
        .env("NO_COLOR", "1")
        .env("RUST_LOG", "info");
    let daemon = fixture.spawn_daemon(&mut command, "daemon.log");
    daemon.wait_log("serving inbox", 1);
    let ask = fixture.ants(&["ask", "--wait", "@dev-a", "before reload"]);
    let reply = std::thread::spawn(move || run(ask));
    wait_until(WAIT, POLL, || gate.is_file().then_some(()).ok_or_else(|| daemon.log()));
    for (reload, max_harnesses) in [2, 3].into_iter().enumerate() {
        write(max_harnesses);
        daemon.signal("-HUP");
        daemon.wait_log("config reloaded on=\"SIGHUP\"", reload + 1);
        daemon.wait_log("finishing prompts in flight", 1);
        assert_eq!(get(&metrics, "/healthz").0, 200);
        wait_until(WAIT, POLL, || {
            let (_, body) = get(&metrics, "/metrics");
            body.contains("ants_held{ant=\"dev-a\",hold=\"draining\"} 1").then_some(()).ok_or(body)
        });
        let queue = run(fixture.ants(&["queue", "dev-a", "--json"]));
        assert!(queue.status.success(), "{queue:?}\n{}", daemon.log());
        assert_eq!(daemon.log().matches("serving inbox").count(), 1);
    }
    std::fs::write(gate.with_extension("release"), "").unwrap();
    assert!(reply.join().unwrap().status.success(), "{}", daemon.log());
    daemon.wait_log("serving inbox", 2);
    let log = daemon.log();
    let latest = log.lines().rfind(|line| line.contains("serving inbox")).unwrap();
    assert!(latest.contains("max_harnesses=3 "), "{log}");
    let queue = run(fixture.ants(&["queue", "dev-a", "--json"]));
    assert!(queue.status.success() && queue.stdout.is_empty(), "{queue:?}");
    let fresh = run(fixture.ants(&["ask", "--wait", "@dev-a", "after reload"]));
    let text = String::from_utf8_lossy(&fresh.stdout);
    assert!(fresh.status.success() && text.contains("after reload"), "{fresh:?}");
    assert_eq!(daemon.log().matches("serving inbox").count(), 2);
    drop(daemon);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

/// A prompt that never finishes does not keep a daemon whose executable was replaced off the bus: once
/// `--upgrade-drain` passed it stops mid-prompt and exits with status 75.
fn a_daemon_gives_up_draining_for_an_upgrade_after_the_drain_limit() {
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("upgrade-drain", &server, "copilot");
    let (dir, bin) = (&fixture.dir, &fixture.bin);
    let installed = bin.join("ants");
    std::fs::copy(ANTS, &installed).unwrap();
    assert!(run(fixture.ants(&["init"])).status.success());
    let gate = dir.join("gate");
    let mut daemon = ants_command(&installed);
    daemon
        .args(["--nats", &server.url, "daemon", "--ant", "dev-a", "--harness", "copilot", "--human", "human"])
        .args(["--upgrade-check", "1s", "--upgrade-drain", "2s"])
        .arg("--workdir")
        .arg(dir)
        .arg("--home")
        .arg(dir.join("home"))
        .env("ANTS_TEST_PROMPT_GATE", &gate)
        .env("PATH", bin)
        .env("RUST_LOG", "info");
    let mut command = daemon;
    let daemon = fixture.spawn_daemon(&mut command, "daemon.log");
    daemon.wait_log("serving inbox", 1);
    let ask = fixture.ants(&["ask", "--wait", "@dev-a", "never", "finishes"]);
    // JetStream can take a full 60s after the last progress ack to redeliver. Allow time for the reply too.
    let reply = std::thread::spawn(move || run_with_timeout(ask, Duration::from_secs(120)));
    let pid = wait_until(WAIT, POLL, || {
        std::fs::read_to_string(&gate)
            .ok()
            .and_then(|pid| pid.parse::<u32>().ok())
            .ok_or_else(|| format!("no prompt in flight\ndaemon log:\n{}", daemon.log()))
    });

    let staged = bin.join(".ants-new");
    std::fs::copy(ANTS, &staged).unwrap();
    std::fs::rename(&staged, &installed).unwrap();
    let replaced = Instant::now();
    let status = daemon.wait_exit();
    assert_eq!(status.code(), Some(75), "daemon log:\n{}", daemon.log());
    let log = daemon.log();
    assert!(log.contains("finishing prompts in flight"), "{log}");
    assert!(log.contains("outlasted the upgrade drain"), "{log}");
    assert!(replaced.elapsed() < Duration::from_secs(30), "{log}");
    #[cfg(unix)]
    assert!(
        !Command::new("kill").args(["-0", &pid.to_string()]).output().unwrap().status.success(),
        "harness {pid} survived exit"
    );
    #[cfg(not(unix))]
    let _ = pid;
    command.env_remove("ANTS_TEST_PROMPT_GATE");
    let replacement = fixture.spawn_daemon(&mut command, "replacement.log");
    let reply = reply.join().unwrap();
    let stdout = String::from_utf8_lossy(&reply.stdout);
    assert!(
        reply.status.success() && stdout.contains("never finishes"),
        "ask exited with {}\nstdout:\n{stdout}\nstderr:\n{}\nreplacement log:\n{}",
        reply.status,
        String::from_utf8_lossy(&reply.stderr),
        replacement.log()
    );
    drop(replacement);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

fn the_builtin_messenger_has_a_standby_and_the_short_name_is_ordinary() {
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("handover", &server, "copilot");
    let dir = &fixture.dir;
    let ants = |args: &[&str]| fixture.ants(args);
    assert!(run(ants(&["init"])).status.success());
    let log = |name: &str| read_log(&dir.join(format!("{name}.log")));
    let logs = || format!("primary log:\n{}\nstandby log:\n{}", log("primary"), log("standby"));
    let daemon = |name: &str, config: &str| {
        let (path, home) = (dir.join(format!("{name}.toml")), dir.join(name));
        std::fs::write(&path, config).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let mut command = ants(&["daemon", "--config"]);
        command.arg(path).env("HOME", home).env("PATH", &fixture.bin).env("RUST_LOG", "info");
        fixture.spawn_daemon(&mut command, &format!("{name}.log"))
    };
    let served_from = || {
        let colony = run(ants(&["colony", "--json"]));
        let stdout = String::from_utf8_lossy(&colony.stdout);
        let entry = stdout
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .find(|entry| entry["ant"] == "system-messenger")
            .unwrap_or_else(|| panic!("{stdout}\n{}", logs()));
        entry["workdir"].as_str().unwrap().to_owned()
    };
    let ask = |text: &str| {
        let ask = run(ants(&["ask", "--wait", text]));
        let stdout = String::from_utf8_lossy(&ask.stdout);
        assert!(
            stdout.contains("system-messenger: stub:")
                && stdout.contains("[ants] Route this request")
                && stdout.contains(text),
            "{stdout}\n{}",
            logs()
        );
    };

    let primary = daemon(
        "primary",
        &format!(
            "harness = \"copilot\"\nhuman = \"human\"\nsage = \"none\"\n[[ant]]\nname = \"messenger\"\nworkdir = {dir:?}\n"
        ),
    );
    primary.wait_log("serving inbox", 2);
    let standby = daemon("standby", "harness = \"copilot\"\nhuman = \"human\"\n");
    assert!(served_from().ends_with("primary/.ants/agents/system-messenger"), "{}", logs());
    ask("first");
    let ordinary = run(ants(&["ask", "--wait", "@messenger", "ordinary request"]));
    let stdout = unbriefed(&String::from_utf8_lossy(&ordinary.stdout));
    assert!(stdout.contains("messenger: stub: ordinary request") && !stdout.contains("[ants] Route"), "{stdout}");

    primary.signal("-TERM");
    primary.wait_exit();
    standby.wait_log("serving inbox", 1);
    assert!(served_from().ends_with("standby/.ants/agents/system-messenger"), "{}", logs());
    ask("second");
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

fn the_last_messenger_drains_when_its_credentials_are_removed() {
    let ants = |home: &Path, args: &[&str]| {
        let mut command = routed(args);
        command.args(args).env("HOME", home);
        command
    };
    let ok = |command| {
        let output = run(command);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    };
    let Some(server) = NatsServer::start_with(|dir| {
        ok(ants(dir, &["auth", "init"]));
        "include \".config/ants/auth/server.conf\"".to_owned()
    }) else {
        return;
    };
    let home = server.dir();
    let auth = home.join(".config/ants/auth");
    ok(ants(home, &["auth", "builtin", "messenger"]));
    ok(ants(home, &["auth", "host", "reload"]));
    ok(ants(home, &["auth", "user", "human", "--human"]));
    let human = auth.join("human.creds");
    let human_on_bus = |args: &[&str]| {
        let mut command = routed(args);
        command.args(["--nats", &server.url, "--creds", human.to_str().unwrap()]).env("HOME", home);
        command.args(args);
        command
    };
    ok(human_on_bus(&["init"]));

    link_self(home, "stub-adapter");
    let (config, gate) = (home.join("config.toml"), home.join("prompt.started"));
    std::fs::write(
        &config,
        format!(
            "harness = \"stubby\"\nhuman = \"human\"\n[host]\ncreds = \"~/.config/ants/auth/host-reload.creds\"\n\
             [harnesses.stubby]\ncommand = \"./stub-adapter\"\nenv = {{ ANTS_TEST_PROMPT_GATE = {gate:?} }}\n"
        ),
    )
    .unwrap();
    let daemon = || ants(home, &["--nats", &server.url, "daemon", "--config", config.to_str().unwrap()]);
    let serving = Daemon::spawn(daemon().env("RUST_LOG", "info"), home.join("daemon.log"));
    let log = || serving.log();
    serving.wait_log("serving inbox", 1);
    let ask = human_on_bus(&["ask", "--wait", "finish this request"]);
    let reply = std::thread::spawn(move || run(ask));
    wait_until(WAIT, POLL, || {
        gate.is_file().then_some(()).ok_or_else(|| format!("prompt is not in flight\ndaemon log:\n{}", log()))
    });

    std::fs::remove_file(auth.join("system-messenger.creds")).unwrap();
    serving.wait_log("the credentials of a built-in ant or the host changed", 1);
    serving.wait_log("stopping the ant no longer listed", 1);
    assert!(serving.running(), "exited with a prompt still in flight:\n{}", log());
    std::fs::write(gate.with_extension("release"), "").unwrap();

    let status = serving.wait_exit();
    assert!(status.success(), "{}", log());
    let reply = reply.join().unwrap();
    let stdout = String::from_utf8_lossy(&reply.stdout);
    assert!(
        reply.status.success() && stdout.contains("system-messenger: stub:") && stdout.contains("finish this request"),
        "{stdout}\n{}\ndaemon log:\n{}",
        String::from_utf8_lossy(&reply.stderr),
        log()
    );

    let startup = run(daemon());
    let stderr = String::from_utf8_lossy(&startup.stderr);
    assert!(!startup.status.success() && stderr.contains("nothing to serve on this machine"), "{stderr}");
}

fn a_configured_adapter_serves_ants_the_messenger_and_the_cli() {
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("adapter", &server, "stub-adapter");
    let dir = &fixture.dir;
    let (user_home, home) = (dir.join("user"), dir.join("dev-a"));
    std::fs::create_dir_all(&user_home).unwrap();
    let config = dir.join("config.toml");
    let original = format!(
        "harness = \"stubby\"\nhuman = \"human\"\nsage = \"none\"\n\
         [harnesses.stubby]\ncommand = \"bin/stub-adapter\"\nargs = [\"--flag\", \"two words\"]\n\
         env = {{ ANTS_TEST_ADAPTER = \"1\", OVERRIDDEN = \"definition\" }}\n\
         [harnesses.strict]\ncommand = \"bin/stub-adapter\"\nmode = \"default\"\n\
         [[ant]]\nname = \"dev-a\"\nworkdir = {dir:?}\nhome = {home:?}\nenv = {{ OVERRIDDEN = \"ant\" }}\n"
    );
    std::fs::write(&config, &original).unwrap();
    // Neither the daemon nor the CLI finds the adapter on PATH: the definition's path, relative to the file, does.
    let ants = |args: &[&str]| {
        let mut command = fixture.ants(args);
        command.env("HOME", &user_home).env("PATH", "/usr/bin:/bin");
        command
    };
    let stdout = |output: &Output| String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = |output: &Output| String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(run(ants(&["init"])).status.success());

    let check = run(ants(&["harness", "check", "--config", config.to_str().unwrap()]));
    assert!(check.status.success(), "ants harness check: {}", stderr(&check));
    assert!(stdout(&check).starts_with("stubby: "), "{}", stdout(&check));
    let prompt = run(ants(&["harness", "prompt", "--config", config.to_str().unwrap(), "hi"]));
    assert!(prompt.status.success(), "ants harness prompt: {}", stderr(&prompt));
    assert!(stdout(&prompt).contains("stub: hi\nargs=--flag two words; OVERRIDDEN=definition"), "{}", stdout(&prompt));
    let strict = run(ants(&["harness", "prompt", "--config", config.to_str().unwrap(), "--harness", "strict", "hi"]));
    assert!(!strict.status.success());
    assert!(stderr(&strict).contains("does not offer session mode default"), "{}", stderr(&strict));
    let unknown = run(ants(&["harness", "check", "--config", config.to_str().unwrap(), "--harness", "nope"]));
    assert!(!unknown.status.success());
    assert!(stderr(&unknown).contains("unknown harness \"nope\""), "{}", stderr(&unknown));

    let mut command = ants(&["daemon", "--config", config.to_str().unwrap()]);
    let daemon = fixture.spawn_daemon(command.env("RUST_LOG", "info"), "daemon.log");
    let daemon_log = || daemon.log();
    let ask = |args: &[&str], expected: &str| {
        let ask = run(ants(&[&["ask", "--wait"], args].concat()));
        let said = unbriefed(&stdout(&ask));
        assert!(said.contains(expected), "{}{}\ndaemon log:\n{}", stdout(&ask), stderr(&ask), daemon_log());
    };
    ask(&["@dev-a", "hello"], "dev-a: stub: hello\nargs=--flag two words; OVERRIDDEN=ant");
    ask(&["hello"], "system-messenger: stub: [ants] Route this request");

    let workdir = dir.to_str().unwrap();
    let add = |harness: &str| {
        let out = dir.join("dev-b.creds");
        let mut command = ants(&["add", "dev-b", "--config", config.to_str().unwrap(), "--workdir", workdir]);
        command.arg("--harness").arg(harness).arg("--out").arg(out);
        run(command)
    };
    let unknown = add("nope");
    assert!(!unknown.status.success());
    assert!(stderr(&unknown).contains("unknown harness \"nope\""), "{}", stderr(&unknown));
    let added = add("stubby");
    assert!(added.status.success(), "ants add: {}", stderr(&added));
    let text = std::fs::read_to_string(&config).unwrap();
    let dev_b = text.split("name = \"dev-b\"").nth(1).unwrap_or_default();
    assert!(dev_b.contains("harness = \"stubby\"\n"), "{text}");

    // SIGHUP reloads the file: dev-c newly listed starts, dev-a changed restarts, the messenger carries on.
    let wait_for = |text: &str, times: usize| daemon.wait_log(text, times);
    let hangup = || daemon.signal("-HUP");
    let listed = |text: &str| {
        let changed = original.replace("OVERRIDDEN = \"ant\"", "OVERRIDDEN = \"changed\"");
        std::fs::write(&config, format!("{changed}{text}")).unwrap();
    };
    wait_for("serving inbox", 2);
    listed(&format!("[[ant]]\nname = \"dev-c\"\nworkdir = {dir:?}\n"));
    hangup();
    wait_for("config reloaded", 1);
    ask(&["@dev-c", "hi"], "dev-c: stub: hi\nargs=--flag two words; OVERRIDDEN=definition");
    wait_for("serving inbox", 4);
    ask(&["@dev-a", "hi"], "dev-a: stub: hi\nargs=--flag two words; OVERRIDDEN=changed");
    let restarts: Vec<_> =
        daemon_log().lines().filter(|l| l.contains("restarting the ant")).map(str::to_owned).collect();
    assert!(restarts.len() == 1 && restarts[0].contains("dev-a"), "{}", daemon_log());
    assert_eq!(daemon_log().matches("serving inbox").count(), 4, "{}", daemon_log());

    // A file that does not parse leaves the ants served as they are.
    std::fs::write(&config, "[[ant]\n").unwrap();
    hangup();
    wait_for("reload failed", 1);
    ask(&["@dev-c", "again"], "dev-c: stub: again");

    // An ant no longer listed stops and leaves the colony.
    listed("");
    hangup();
    wait_for("config reloaded", 2);
    wait_for("stopping the ant no longer listed", 1);
    wait_until(WAIT, POLL, || {
        let left = !stdout(&run(ants(&["colony", "--json"]))).contains("\"dev-c\"");
        left.then_some(()).ok_or_else(|| format!("dev-c still in the colony\ndaemon log:\n{}", daemon_log()))
    });
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

fn assert_setup_shell_completions(home: &Path, available: bool) {
    for script in [
        ".local/share/bash-completion/completions/ants",
        ".local/share/zsh/site-functions/_ants",
        ".config/fish/completions/ants.fish",
    ] {
        assert_eq!(home.join(script).exists(), available && script.contains("bash-completion"), "{script}");
    }
}

fn independent_cli(path: &Path) -> bool {
    let Ok(output) = Command::new(path).arg("--help").env_remove("ANTS_COMPLETE").output() else { return false };
    if !output.status.success() {
        return false;
    }
    let help = String::from_utf8_lossy(&output.stdout);
    help.contains("--server") && !help.contains("--nats")
}

fn setup_completion_paths(home: &Path) -> (std::ffi::OsString, std::ffi::OsString) {
    let bin = home.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    std::fs::write(bin.join(if cfg!(windows) { "codex-acp.exe" } else { "codex-acp" }), "").unwrap();
    let path = std::env::var_os("PATH").unwrap_or_default();
    let builtins = ["copilot", "claude-agent-acp", "codex-acp", "agy"];
    let others: Vec<_> = std::env::split_paths(&path)
        .filter(|dir| {
            !builtins.iter().any(|command| ants_daemon::harness::on_path(command.as_ref(), dir.as_os_str()).is_some())
        })
        .collect();
    let none = std::env::join_paths(&others).unwrap();
    let codex = std::env::join_paths(std::iter::once(bin).chain(others)).unwrap();
    (none, codex)
}

/// `ants setup` against a running server, in a scratch home and without services, twice: the second run keeps what
/// the first wrote and leaves shell registration to the independent CLI. Legacy node completions still read the written config.
fn setup_brings_a_machine_up_once_and_completions_name_its_ants_channels_and_threads() {
    let Some(server) = NatsServer::start() else { return };
    let home = scratch_dir("setup");
    let workdir = home.join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let (none, codex) = setup_completion_paths(&home);
    let cli = Path::new(ANTS).parent().unwrap().join(if cfg!(windows) { "ants.exe" } else { "ants" });
    let available = independent_cli(&cli)
        || independent_cli(&home.join(".ants/bin").join(if cfg!(windows) { "ants.exe" } else { "ants" }))
        || ants_daemon::harness::on_path(std::ffi::OsStr::new("ants"), &codex)
            .is_some_and(|path| independent_cli(&path));
    let ants_on = |path: &std::ffi::OsStr, args: &[&str]| {
        let mut command = ants_command(ANTS);
        command.args(args).env("HOME", &home).env("PATH", path).env("SHELL", "/bin/bash").current_dir(&home);
        command.env_remove("XDG_DATA_HOME").env_remove("XDG_CONFIG_HOME");
        command
    };
    let ants = |args: &[&str]| ants_on(&codex, args);

    let other = home.join("other.toml");
    let out =
        run(ants_on(&none, &["--nats", &server.url, "setup", "--no-services", "--config", other.to_str().unwrap()]));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!out.status.success() && !other.exists(), "{stdout}");
    assert!(stdout.starts_with("fail   harness choice: no built-in harness is installed here"), "{stdout}");
    assert!(stdout.contains("npm install -g @agentclientprotocol/codex-acp; sign in: codex-acp login"), "{stdout}");

    let setup = |ant: &str| {
        let workdir = workdir.to_str().unwrap();
        let args =
            ["--nats", &server.url, "setup", "--no-services", "--no-harness", "--ant", ant, "--workdir", workdir];
        let out = run(ants(&args));
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        assert!(out.status.success(), "{stdout}{}", String::from_utf8_lossy(&out.stderr));
        stdout
    };

    let first = setup("dev");
    let config = home.join(".ants/config.toml");
    for line in [
        "done   harness choice: codex, the only built-in harness installed here",
        "done   nats-server config",
        "done   ants-server init",
        "done   config",
        "ok    config",
    ] {
        assert!(first.contains(line), "{line:?} in:\n{first}");
    }
    assert!(first.contains(if available { "done   completions:" } else { "skip   completions:" }), "{first}");
    let written = std::fs::read_to_string(&config).unwrap();
    assert!(written.contains("\nharness = \"codex\"\n"), "{written}");
    assert!(written.contains(&format!("nats = \"{}\"", server.url)), "{written}");
    assert!(written.contains("messenger = true\n") && written.contains("name = \"dev\""), "{written}");
    assert!(std::fs::read_to_string(home.join(".config/ants/nats.conf")).unwrap().contains("jetstream {"));
    assert_setup_shell_completions(&home, available);

    let again = setup("dev");
    for line in ["exists nats-server config", "exists config"] {
        assert!(again.contains(line), "{line:?} in:\n{again}");
    }
    assert!(again.contains(if available { "exists completions:" } else { "skip   completions:" }), "{again}");
    assert_setup_shell_completions(&home, available);
    assert_eq!(std::fs::read_to_string(&config).unwrap(), written, "a re-run keeps the config file");
    assert!(setup("qa").contains("done   config"), "a new ant is added");
    assert!(std::fs::read_to_string(&config).unwrap().starts_with(&written));

    let out = run(ants(&["--nats", &server.url, "channel", "create", "ops"]));
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let out = run(ants(&["--nats", &server.url, "ask", "@dev", "hello", "there"]));
    let asked = String::from_utf8_lossy(&out.stdout);
    let thread = asked.lines().next().and_then(|t| t.strip_prefix("thread ")).expect(&asked).to_owned();
    let message = asked.lines().nth(1).and_then(|m| m.strip_prefix("message ")).expect(&asked).to_owned();

    let complete = |words: &[&str]| {
        let mut command = ants(&["--"]);
        command.args(words).env("ANTS_COMPLETE", "bash").env("_CLAP_IFS", "\n");
        command.env("_CLAP_COMPLETE_INDEX", (words.len() - 1).to_string());
        let out = run(command);
        assert!(out.stderr.is_empty(), "{}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).lines().map(str::to_owned).collect::<Vec<_>>()
    };
    let output = run(ants(&["completions", "bash"]));
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let script = String::from_utf8(output.stdout).unwrap();
    assert!(script.contains("ANTS_COMPLETE") && script.contains("ants-node"), "{script}");
    assert_eq!(complete(&["ants", "post", "o"]), ["ops"]);
    assert_eq!(complete(&["ants", "ask", "@"]), ["@dev", "@qa", "@system-messenger"]);
    assert_eq!(complete(&["ants", "thread", "show", &thread[..8]]), [thread.as_str()]);
    assert_eq!(complete(&["ants", "thread", "show", "la"]), ["last"]);
    assert_eq!(complete(&["ants", "react", &thread, "e"]), ["eyes"]);
    assert_eq!(complete(&["ants", "react", &message[..8]]), [message.as_str()]);
    let out = run(ants(&["--nats", &server.url, "react", &message[..13], "eyes"]));
    let (reacted, error) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert_eq!(reacted.trim(), format!("reacted eyes to message {message}"), "{error}");
    drop(server);
    assert!(complete(&["ants", "post", "o"]).is_empty(), "no server, no candidates");
    let _ = std::fs::remove_dir_all(&home);
}

/// A run conducted by dev-a sends its step to dev-b, both served by one daemon: dev-b's reply comes back through
/// dev-a's inbox to the run, not to dev-a's harness, the run's thread shows its notes and its end, and the end wakes
/// dev-a once, to rate the run.
fn a_trail_run_steps_through_a_served_ant_and_tells_its_owner_on_its_thread() {
    use ants_proto::{
        ThreadId, TrailAction, TrailLimits, TrailOutcome, TrailReply, TrailRequest, TrailSource, subject,
    };
    use futures::StreamExt as _;

    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("trail", &server, "copilot");
    let dir = &fixture.dir;
    let ants = |args: &[&str]| fixture.ants(args);
    assert!(run(ants(&["init"])).status.success());
    let metrics = format!("127.0.0.1:{}", free_port());
    let mut config = format!(
        "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\nmetrics = {metrics:?}\n"
    );
    for name in ["dev-a", "dev-b"] {
        let (workdir, home) = (dir.join(name), dir.join(format!("{name}-home")));
        std::fs::create_dir_all(&workdir).unwrap();
        let _ = write!(config, "[[ant]]\nname = {name:?}\nworkdir = {workdir:?}\nhome = {home:?}\n");
    }
    std::fs::write(dir.join("config.toml"), config).unwrap();
    let mut daemon = ants(&["daemon", "--config"]);
    daemon.arg(dir.join("config.toml")).env("HOME", dir).env("PATH", &fixture.bin).env("RUST_LOG", "info");
    let daemon = fixture.spawn_daemon(&mut daemon, "daemon.log");
    let log = || daemon.log();
    daemon.wait_log("serving inbox", 2);

    let script = "meta = {\"name\": \"e2e\", \"description\": \"one step\", \"phases\": [\"asking\"]}\n\
                  phase(\"asking\")\nlog(\"to dev-b\")\nawait agent(\"say hi\", ant=\"dev-b\")\n";
    let thread = ThreadId::generate();
    let (dev_a, human) = ("dev-a".parse::<UserId>().unwrap(), ants_test_support::human());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let outcome = runtime.block_on(async {
        let (client, _) = ants_daemon::bus::connect(&server.url, None, None, &human, "e2e").await.unwrap();
        let mut answers = client.subscribe(subject::trailed(&dev_a)).await.unwrap();
        let action = TrailAction::Start {
            trail: TrailSource::Script(script.to_owned()),
            args: serde_json::Value::Null,
            thread: thread.clone(),
            limits: TrailLimits::default(),
        };
        let request = TrailRequest::new(dev_a.clone(), human.clone(), action);
        client.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap();
        let answer = tokio::time::timeout(WAIT, answers.next()).await.expect("an answer").unwrap();
        serde_json::from_slice::<TrailReply>(&answer.payload).unwrap().outcome
    });
    let TrailOutcome::Started { run: started } = outcome else { panic!("not started: {outcome:?}\n{}", log()) };

    let show = || String::from_utf8_lossy(&run(ants(&["thread", "show", thread.as_str()])).stdout).into_owned();
    let shown = wait_until(WAIT, 2 * POLL, || {
        let shown = show();
        if shown.contains(" is done (") {
            return Ok(shown);
        }
        Err(format!("the run did not end:\n{shown}\ndaemon log:\n{}", log()))
    });
    let done = format!("Run {started} of an inline script is done (1 steps, 1 turns):");
    assert!(shown.contains("dev-a -> notes") && shown.contains("phase: asking\n  log: to dev-b"), "{shown}");
    assert!(shown.contains("dev-a -> human") && shown.contains(&done) && shown.contains("stub: "), "{shown}");
    // The invitation to rate the run, then the stub's answer to it, which goes to the run's owner.
    let invited = format!("rate_trail(run: \"{started}\"");
    wait_until(WAIT, 2 * POLL, || {
        let shown = show();
        if shown.contains("dev-a -> dev-a") && shown.matches(&invited).count() >= 2 {
            return Ok(());
        }
        Err(format!("dev-a was not invited to rate the run:\n{shown}\ndaemon log:\n{}", log()))
    });
    // A prompt is counted as it ends, which may be after its reply arrived.
    let prompted = |ant: &str, n: u32| format!("ants_prompts_total{{ant=\"{ant}\"}} {n}");
    let exposition = wait_until(WAIT, POLL, || {
        let (_, exposition) = get(&metrics, "/metrics");
        let both = ["dev-b", "dev-a"].iter().all(|ant| exposition.lines().any(|l| l == prompted(ant, 1)));
        if both { Ok(exposition) } else { Err(exposition) }
    });
    assert!(
        !exposition.contains(&prompted("dev-a", 2)),
        "dev-a was prompted by more than the invitation: {exposition}"
    );
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

/// `ants --nats URL ARGS…`, with no `ANTS_*` variable of the calling shell.
fn ants_at(url: &str, args: &[&str]) -> Command {
    let mut command = routed(args);
    command.args(["--nats", url]).args(args);
    command
}

/// The shared service command implementation, run as its own process without adding a service dependency to the node.
fn routed(args: &[&str]) -> Command {
    let mut args = args.iter().copied();
    let command = loop {
        match args.next() {
            Some("--nats" | "--creds" | "--js-domain" | "--colony") => {
                args.next();
            }
            Some(arg)
                if ["--nats=", "--creds=", "--js-domain=", "--colony="].iter().any(|flag| arg.starts_with(flag)) => {}
            command => break command,
        }
    };
    if matches!(command, Some("init" | "auth" | "signer" | "enroll" | "bridge" | "webhook" | "serve" | "keeper" | "db"))
        || (command == Some("channel") && args.next() == Some("serve"))
    {
        static SERVICE: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
        let dir = SERVICE.get_or_init(|| {
            let dir = scratch_dir("node-service-command");
            link_self(&dir, "ants-server");
            dir
        });
        let mut name = std::ffi::OsString::from("ants-server");
        if !std::env::consts::EXE_SUFFIX.is_empty() {
            name.push(std::env::consts::EXE_SUFFIX);
        }
        ants_command(dir.join(name))
    } else {
        ants_command(ANTS)
    }
}

/// A scenario's scratch directory, the stub harness linked in its `bin`, and its server.
#[derive(Clone)]
struct Fixture {
    dir: PathBuf,
    bin: PathBuf,
    url: String,
}

impl Fixture {
    /// A scratch directory named after `name`, the stub harness as `stub` in its `bin`. The scenario removes it.
    fn new(name: &str, server: &NatsServer, stub: &str) -> Self {
        let dir = scratch_dir(name);
        let bin = dir.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        link_self(&bin, stub);
        Self { dir, bin, url: server.url.clone() }
    }

    /// `ants ARGS…` against the scenario's server (see [`ants_at`]).
    fn ants(&self, args: &[&str]) -> Command {
        ants_at(&self.url, args)
    }

    /// Start `command`, a daemon, its log in the file `log` of the directory.
    fn spawn_daemon(&self, command: &mut Command, log: &str) -> Daemon {
        Daemon::spawn(command, self.dir.join(log))
    }
}

/// The text of the log at `path`, empty before it exists.
fn read_log(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

/// A daemon killed on drop, so a failed assertion does not leave it running, and the file its log goes to.
struct Daemon {
    child: RefCell<Child>,
    log: PathBuf,
    extra: RefCell<Option<Child>>,
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.kill();
    }
}

impl Daemon {
    /// Start `command` with its standard error in the new file `log`.
    fn spawn(command: &mut Command, log: PathBuf) -> Self {
        let child = command.stdout(Stdio::null()).stderr(std::fs::File::create(&log).unwrap()).spawn().unwrap();
        Self { child: RefCell::new(child), log, extra: RefCell::new(None) }
    }

    fn pid(&self) -> u32 {
        self.child.borrow().id()
    }

    fn log(&self) -> String {
        read_log(&self.log)
    }

    /// Wait until the log holds `text` `times` times.
    fn wait_log(&self, text: &str, times: usize) {
        wait_until(WAIT, POLL, || {
            let log = self.log();
            if log.matches(text).count() >= times {
                return Ok(());
            }
            Err(format!("the daemon's log lacks {text:?} {times} times:\n{log}"))
        });
    }

    /// Send it `signal`, as `kill` names it (`-TERM`).
    fn signal(&self, signal: &str) {
        assert!(Command::new("kill").arg(signal).arg(self.pid().to_string()).status().unwrap().success());
    }

    fn running(&self) -> bool {
        self.child.borrow_mut().try_wait().unwrap().is_none()
    }

    /// Wait until it exits by itself: its status.
    fn wait_exit(&self) -> ExitStatus {
        wait_until(WAIT, POLL, || {
            let status = self.child.borrow_mut().try_wait().unwrap();
            status.ok_or_else(|| format!("the daemon is still running\ndaemon log:\n{}", self.log()))
        })
    }

    /// Kill it (SIGKILL) and wait until it is gone.
    fn kill(&self) {
        let mut child = self.child.borrow_mut();
        let _ = child.kill();
        let _ = child.wait();
        if let Some(child) = self.extra.borrow_mut().as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// How many of the replies `search` prints (`ants thread search … --json`) carry each token, a reply counting once
/// for a token: the replies of `from`, or of every ant when None. `token_at` gives the token that a text starting
/// with `tok-` opens with, if it is one of the scenario's.
fn count_tokens(
    search: &mut Command,
    from: Option<&str>,
    token_at: impl Fn(&str) -> Option<&str>,
) -> HashMap<String, usize> {
    // Read as it runs: the replies, each carrying the sense brief, fill a pipe `run` would leave unread.
    let search = search.output().unwrap();
    assert!(search.status.success(), "ants thread search: {}", String::from_utf8_lossy(&search.stderr));
    let mut counts = HashMap::new();
    for line in String::from_utf8_lossy(&search.stdout).lines() {
        let entry: serde_json::Value = serde_json::from_str(line).unwrap();
        let by = entry["from"].as_str();
        if from.map_or(matches!(by, None | Some("human" | "alice")), |from| by != Some(from)) {
            continue;
        }
        let text = without_brief(entry["text"].as_str().unwrap_or_default());
        let tokens: HashSet<&str> = text.match_indices("tok-").filter_map(|(at, _)| token_at(&text[at..])).collect();
        for token in tokens {
            *counts.entry(token.to_owned()).or_insert(0) += 1;
        }
    }
    counts
}

/// `text`, a stub harness's reply echoing its prompt, without the sense brief the first prompt of a session opens
/// with, which quotes the messages of the ant's other threads in flight.
fn without_brief(text: &str) -> std::borrow::Cow<'_, str> {
    let Some(start) = text.find("[ants brief from ") else { return text.into() };
    match text[start..].find("\n[ants message from ") {
        Some(end) => format!("{}{}", &text[..start], &text[start + end..]).into(),
        None => text[..start].into(),
    }
}

/// Wait until `answers` counts every one of `tokens`, looking `every` so often for up to `limit`: the counts.
fn wait_answered(
    limit: Duration,
    every: Duration,
    tokens: &[&str],
    answers: impl Fn() -> HashMap<String, usize>,
    logs: impl Fn() -> String,
) -> HashMap<String, usize> {
    wait_until(limit, every, || {
        let answered = answers();
        let missing: Vec<_> = tokens.iter().filter(|token| !answered.contains_key(**token)).take(10).collect();
        if missing.is_empty() {
            return Ok(answered);
        }
        Err(format!("unanswered, such as {missing:?}\n{}", logs()))
    })
}

/// `GET path` on `addr` over a raw connection: the status and body.
fn get(addr: &str, path: &str) -> (u16, String) {
    let mut stream = std::net::TcpStream::connect(addr).unwrap();
    stream.set_read_timeout(Some(WAIT)).unwrap();
    write!(stream, "GET {path} HTTP/1.1\r\nHost: {addr}\r\n\r\n").unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").unwrap_or_else(|| panic!("GET {path}: {answer:?}"));
    (head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_owned())
}

/// The text without the sense brief that the first prompt of a session carries, and the header of the message after it.
fn unbriefed(text: &str) -> String {
    const START: &str = "[ants brief from sense]\n";
    const END: &str = "- sense_brief: show this brief again, with the other threads in flight now.\n\n";
    match text.find(START).and_then(|at| text[at..].find(END).map(|len| (at, at + len + END.len()))) {
        Some((start, end)) => {
            // The header opening the message after the brief goes with it.
            let rest = &text[end..];
            let rest =
                rest.strip_prefix("[ants message from ").and_then(|r| r.split_once("]\n")).map_or(rest, |(_, r)| r);
            format!("{}{rest}", &text[..start])
        }
        None => text.to_owned(),
    }
}

/// Run `command` to completion, killing it after [`WAIT`].
fn run(command: Command) -> Output {
    run_with_timeout(command, WAIT)
}

fn run_with_timeout(mut command: Command, timeout: Duration) -> Output {
    let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    if !ants_test_support::holds_within(timeout, || child.try_wait().unwrap().is_some()) {
        let _ = child.kill();
    }
    child.wait_with_output().unwrap()
}

/// A child process killed on drop, so a failed assertion does not leave it running.
struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// ACP over stdio: every prompt is answered with `stub: <prompt>`.
#[expect(clippy::too_many_lines, reason = "the whole stub ACP agent: one handler per request")]
fn stub_harness() {
    let options = std::sync::Arc::new(std::sync::Mutex::new(vec![
        SessionConfigOption::select(
            "model",
            "Model",
            "stub-default",
            ["stub-default", "stub-model"]
                .into_iter()
                .map(|value| SessionConfigSelectOption::new(value, value))
                .collect::<Vec<_>>(),
        ),
        SessionConfigOption::select(
            "reasoning_effort",
            "Reasoning effort",
            "low",
            ["low", "high"].into_iter().map(|value| SessionConfigSelectOption::new(value, value)).collect::<Vec<_>>(),
        ),
    ]));
    let on_new = options.clone();
    let on_set = options.clone();
    // On a task board, or told to call tools, each session's workdir and MCP servers, so that a prompt is worked through
    // its tools.
    let tasks_dir = std::env::var_os(tasks::stub::TASKS_ENV).map(PathBuf::from);
    let tools = tasks_dir.is_some() || std::env::var_os(tasks::stub::TOOLS_ENV).is_some();
    let sessions = std::sync::Arc::new(std::sync::Mutex::new(HashMap::new()));
    let (on_session, on_prompt) = (sessions.clone(), sessions);
    let opened = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let args: Vec<_> = std::env::args().collect();
    let adapter = std::env::var("ANTS_TEST_ADAPTER").is_ok().then(|| {
        let overridden = std::env::var("OVERRIDDEN").unwrap_or_default();
        format!("\nargs={}; OVERRIDDEN={overridden}", args[1..].join(" "))
    });
    let context =
        args.windows(2).find(|args| args[0] == "--context").map_or_else(|| "unset".to_owned(), |args| args[1].clone());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let served = runtime.block_on(
        Agent
            .v1()
            .name("stub")
            .on_receive_request(
                async move |init: InitializeRequest, responder, _cx| {
                    responder.respond(
                        InitializeResponse::new(init.protocol_version).agent_capabilities(AgentCapabilities::new()),
                    )
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |new: NewSessionRequest, responder, _cx| {
                    let id = if tools {
                        let n = opened.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let id = format!("stub-{}-{n}", std::process::id());
                        on_session.locked().insert(id.clone(), (new.cwd, new.mcp_servers));
                        id
                    } else {
                        "stub".to_owned()
                    };
                    responder.respond(NewSessionResponse::new(id).config_options(on_new.locked().clone()))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |request: SetSessionConfigOptionRequest, responder, _cx| {
                    let mut options = on_set.locked();
                    let option = options.iter_mut().find(|option| option.id == request.config_id).unwrap();
                    let SessionConfigKind::Select(select) = &mut option.kind else { unreachable!() };
                    select.current_value = request.value.as_value_id().unwrap().clone();
                    responder.respond(SetSessionConfigOptionResponse::new(options.clone()))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .on_receive_request(
                async move |prompt: PromptRequest, responder, cx| {
                    if let Some(gate) = std::env::var_os("ANTS_TEST_PROMPT_GATE") {
                        let gate = Path::new(&gate);
                        std::fs::write(gate, std::process::id().to_string()).unwrap();
                        let release = gate.with_extension("release");
                        let start = Instant::now();
                        let mut pause = Duration::from_millis(2);
                        while !release.is_file() {
                            assert!(start.elapsed() < 5 * WAIT, "the prompt was not released");
                            tokio::time::sleep(pause).await;
                            pause = (pause * 2).min(Duration::from_millis(50));
                        }
                    }
                    if let Some(ms) = std::env::var("ANTS_TEST_PROMPT_DELAY_MS").ok().and_then(|ms| ms.parse().ok()) {
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                    let text: String = prompt
                        .prompt
                        .iter()
                        .filter_map(|block| match block {
                            ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect();
                    let session = on_prompt.locked().get(&prompt.session_id.0.to_string()).cloned();
                    let mut reply = match (&tasks_dir, session) {
                        (Some(dir), Some((cwd, servers))) => {
                            let dir = dir.clone();
                            tokio::task::spawn_blocking(move || tasks::stub::turn(&dir, &cwd, &servers, &text))
                                .await
                                .unwrap()
                        }
                        (None, Some((_, servers))) => {
                            let call = text.clone();
                            let called = tokio::task::spawn_blocking(move || tasks::stub::called(&servers, &call));
                            called.await.unwrap().unwrap_or_else(|| format!("stub: {text}"))
                        }
                        _ => format!("stub: {text}"),
                    };
                    if let Some(adapter) = &adapter {
                        reply.push_str(adapter);
                    }
                    if let Ok(db) = std::env::var("ANTS_TEST_TOOL_DB") {
                        let _ = write!(
                            reply,
                            "\n{db}; BD_DB={}; BD_REMOTE={}",
                            std::env::var("BD_DB").unwrap(),
                            std::env::var("BD_REMOTE").unwrap()
                        );
                        let options = options.locked();
                        let selected: Vec<_> = options
                            .iter()
                            .map(|option| {
                                let SessionConfigKind::Select(select) = &option.kind else { unreachable!() };
                                select.current_value.0.as_ref()
                            })
                            .collect();
                        let _ = write!(reply, "\nmodel={}; effort={}; context={context}", selected[0], selected[1]);
                    }
                    let reply = ContentBlock::Text(TextContent::new(reply));
                    cx.send_notification(SessionNotification::new(
                        prompt.session_id,
                        SessionUpdate::AgentMessageChunk(ContentChunk::new(reply)),
                    ))?;
                    responder.respond(PromptResponse::new(StopReason::EndTurn))
                },
                agent_client_protocol::on_receive_request!(),
            )
            .connect_to(AcpStdio::new()),
    );
    if let Err(e) = served {
        eprintln!("stub harness: {e}");
        std::process::exit(1);
    }
}
