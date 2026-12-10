//! A hub whose JetStream file store fills up: the daemon warns the human past `[storage] warn_percent`, `ants ask`
//! is refused while the store is full, replies that cannot be stored wait in hand, spending no delivery attempt and
//! prompting no harness again, and once the store has room again every message accepted before it filled is
//! answered exactly once, prompted once, none a dead letter.
//!
//! By default the store stays full for a few seconds; the test takes about 45 s, as the daemon first reads the usage
//! 30 s after starting. `ANTS_STRESS=N` keeps it full for N times a message's five attempts, 30 s apart, plus 30 s.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::process::Command;
use std::time::{Duration, Instant};

use ants_daemon::monitoring::storage::CHECK_EVERY;
use ants_test_support::{NatsServer, wait_until};
use async_nats::jetstream;

use super::{Fixture, run, without_brief};

/// The hub's `max_file_store`.
const STORE: u64 = 16 << 20;
/// Messages accepted before the store fills, each answered once it has room again.
const ACCEPTED: usize = 6;
/// The stream that fills the store, besides the ants' own.
const FILLER: &str = "FILLER";

#[expect(clippy::too_many_lines, reason = "one scenario: fill, refuse, free, then the answers")]
pub fn a_full_hub_answers_once_space_returns() {
    let Some(server) = NatsServer::spawn_with(|dir| {
        format!("jetstream {{ store_dir: {:?}, max_file_store: {STORE}, max_memory_store: 8MB }}\n", dir.join("js"))
    }) else {
        return;
    };
    let fixture = Fixture::new("full", &server, "copilot");
    let dir = &fixture.dir;
    let ants = |args: &[&str]| fixture.ants(args);
    let init = run(ants(&["init"]));
    assert!(init.status.success(), "ants init: {}", String::from_utf8_lossy(&init.stderr));
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        format!(
            "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\n\
             [storage]\nwarn_percent = 60\nmax_file_store = {STORE}\n\
             [[ant]]\nname = \"dev-a\"\nworkdir = {dir:?}\nhome = {:?}\n",
            dir.join("home")
        ),
    )
    .unwrap();
    let mut daemon = ants(&["daemon"]);
    daemon.arg("--config").arg(&config).env("PATH", &fixture.bin).env("ANTS_TEST_PROMPT_DELAY_MS", "3000");
    let daemon = fixture.spawn_daemon(&mut daemon, "daemon.log");
    let logs = || super::flood::tail(&daemon.log(), 40);
    let warm = run(ants(&["ask", "--wait", "--timeout", "60s", "@dev-a", "warmup"]));
    assert!(warm.status.success(), "ants ask: {}\n{}", String::from_utf8_lossy(&warm.stderr), logs());

    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let js = runtime.block_on(async { jetstream::new(async_nats::connect(&server.url).await.unwrap()) });
    let filler = || {
        let config = jetstream::stream::Config {
            name: FILLER.to_owned(),
            subjects: vec!["filler.>".to_owned()],
            ..Default::default()
        };
        runtime.block_on(async { js.create_stream(config).await.unwrap() });
    };
    filler();

    // Accepted while there is room, then the store fills before their prompts end.
    let tokens: Vec<String> = (0..ACCEPTED).map(|i| format!("tok-f{i:05}")).collect();
    for token in &tokens {
        let out = run(ants(&["ask", "@dev-a", token]));
        assert!(out.status.success(), "ants ask {token}: {}", String::from_utf8_lossy(&out.stderr));
    }
    for size in [100_000, 1_000, 50] {
        let refused = runtime.block_on(fill(&js, size, u64::MAX));
        assert!(refused.as_deref().is_some_and(|e| e.contains("insufficient resources")), "{refused:?}");
    }
    let refused = run(ants(&["ask", "@dev-a", "tok-f99999"]));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    let full_store = "the hub's JetStream file store is full: free space, or raise max_file_store";
    assert!(!refused.status.success() && stderr.contains(full_store), "ants ask on a full hub: {stderr}");
    // The owner's record is refused too, in a warning of its own.
    let error = &stderr[stderr.find("Error:").unwrap_or_default()..];
    assert_eq!(error.matches("insufficient resources").count(), 1, "the refusal once: {stderr}");
    assert!(!stderr.contains("ants init") && !stderr.contains("outbox"), "no hint that does not apply: {stderr}");
    let attached = dir.join("att.bin");
    std::fs::write(&attached, vec![b'a'; 300_000]).unwrap();
    let refused = run(ants(&["ask", "--attach", attached.to_str().unwrap(), "@dev-a", "tok-f99998"]));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success() && stderr.contains(full_store), "ants ask --attach on a full hub: {stderr}");

    // The replies fail to store and their messages wait in hand, with the daemon idle meanwhile.
    let cpu = cpu_seconds(daemon.pid());
    let full = Instant::now();
    wait_until(Duration::from_secs(30), Duration::from_millis(500), || {
        let stalled = daemon.log().contains("store is full; messages wait in hand");
        stalled.then_some(()).ok_or_else(|| format!("replies not refused\n{}", logs()))
    });
    let stress: u64 = std::env::var("ANTS_STRESS").ok().and_then(|n| n.parse().ok()).unwrap_or(0);
    let hold = Duration::from_secs(if stress == 0 { 3 } else { stress * 5 * 30 + 30 });
    // A real wait: the store stays full for a set time, the outage under test, which the daemon must not spin through.
    // The control client keeps responding to NATS pings meanwhile.
    runtime.block_on(async { tokio::time::sleep(hold).await });
    if let (Some(before), Some(after)) = (cpu, cpu_seconds(daemon.pid())) {
        let busy = after - before;
        assert!(busy < full.elapsed().as_secs_f64() / 2.0, "the daemon spun {busy:.1} s on a full store\n{}", logs());
    }
    let early = answers(&replies(&ants));
    assert!(tokens.iter().all(|token| !early.contains_key(token)), "answered on a full store: {early:?}");

    // Room again, though past the warning share: every accepted message answers on retry. The next storage check
    // warns the human, even if an earlier check could not store its warning while full.
    runtime.block_on(async { js.delete_stream(FILLER).await.unwrap() });
    filler();
    let filled = runtime.block_on(fill(&js, 100_000, STORE * 7 / 10 / 100_000));
    assert!(filled.is_none(), "refused short of full: {filled:?}");
    let warning = "JetStream file store of the hub";
    let limit = Duration::from_secs(90).max(CHECK_EVERY + Duration::from_secs(30));
    wait_until(limit, Duration::from_secs(5), || {
        let replies = replies(&ants);
        let answered = answers(&replies);
        let missing: Vec<_> = tokens.iter().filter(|token| !answered.contains_key(*token)).collect();
        let warned = replies.iter().find(|text| text.contains(warning));
        if let Some(warned) = warned {
            assert!(warned.contains("Using most: FILLER") && warned.contains("max_file_store"), "{warned}");
            if missing.is_empty() {
                return Ok(());
            }
        }
        Err(format!(
            "once freed, {} unanswered, such as {missing:?}, and the storage warning {}\n{}",
            missing.len(),
            if warned.is_some() { "came" } else { "did not come" },
            logs()
        ))
    });
    ants_test_support::quiet_for_blocking(
        Duration::from_secs(2),
        "a message answered twice, as a redelivery would, shows within it",
    );
    let answered = answers(&replies(&ants));
    let twice: Vec<_> = answered.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "answered more than once: {twice:?}\n{}", logs());
    let again = replies(&ants).into_iter().filter(|text| text.contains("may already have taken effect")).count();
    assert_eq!(again, 0, "prompted again\n{}", logs());
    assert!(!answered.contains_key("tok-f99999"), "answered though refused");
    let dead = run(ants(&["dead", "list"]));
    let dead = String::from_utf8_lossy(&dead.stdout);
    assert_eq!(dead.trim(), "no dead letters", "{}", logs());
    assert!(daemon.running(), "the daemon exited\n{}", logs());
}

/// Publish up to `count` messages of `size` bytes into the filler stream; JetStream's error for the first one it
/// refuses, or None when it took them all.
async fn fill(js: &jetstream::Context, size: usize, count: u64) -> Option<String> {
    let payload = vec![b'x'; size];
    for _ in 0..count {
        let ack = match js.publish("filler.x", payload.clone().into()).await {
            Ok(ack) => ack.await,
            Err(e) => Err(e),
        };
        if let Err(e) = ack {
            return Some(e.to_string());
        }
    }
    None
}

/// The texts of dev-a's replies.
fn replies(ants: &impl Fn(&[&str]) -> Command) -> Vec<String> {
    let search =
        ants(&["thread", "search", "--from", "dev-a", "--since", "1h", "--limit", "10000", "--json"]).output().unwrap();
    assert!(search.status.success(), "ants thread search: {}", String::from_utf8_lossy(&search.stderr));
    String::from_utf8_lossy(&search.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|entry| entry["text"].as_str().map(str::to_owned))
        .collect()
}

/// How many of `replies` carry each token.
fn answers(replies: &[String]) -> HashMap<String, usize> {
    let mut counts = HashMap::new();
    for text in replies {
        let text = without_brief(text);
        let mut seen = String::new();
        for (at, _) in text.match_indices("tok-f") {
            let Some(token) = text.get(at..at + 10) else { continue };
            if token[5..].bytes().all(|b| b.is_ascii_digit()) && !seen.contains(token) {
                let _ = write!(seen, "{token} ");
                *counts.entry(token.to_owned()).or_insert(0) += 1;
            }
        }
    }
    counts
}

/// The CPU time process `pid` used so far, where `ps` tells it.
fn cpu_seconds(pid: u32) -> Option<f64> {
    let out = Command::new("ps").args(["-o", "time=", "-p", &pid.to_string()]).output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let (days, clock) = text.trim().split_once('-').unwrap_or(("0", text.trim()));
    let seconds = clock.split(':').try_fold(0.0, |total, part| part.parse::<f64>().ok().map(|n| total * 60.0 + n))?;
    Some(days.parse::<f64>().ok()? * 86_400.0 + seconds)
}
