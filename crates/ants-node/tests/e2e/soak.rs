//! Sustained stub traffic through sense, with reply audits and samples of daemon and JetStream resource use.

use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use ants_test_support::{NatsServer, ants_command, remove_scratch, scratch_dir};
use async_nats::jetstream;
use futures::TryStreamExt as _;

use super::{Daemon, count_tokens, flood, run, tasks};

const ANTS: [&str; 3] = ["soak-a", "soak-b", "soak-c"];
const SAMPLE: Duration = Duration::from_mins(5);
const AUDIT: Duration = Duration::from_hours(1);

pub(super) fn run_probe() {
    let duration = Duration::from_secs(
        std::env::var("ANTS_SOAK_SECONDS")
            .map_or(Ok(3_600), |value| value.parse::<u64>())
            .expect("ANTS_SOAK_SECONDS must be a positive integer"),
    );
    assert!(!duration.is_zero(), "ANTS_SOAK_SECONDS must be positive");
    let Some(server) = NatsServer::start() else { return };
    let dir = scratch_dir("soak");
    let bin = dir.join("bin");
    std::fs::create_dir(&bin).unwrap();
    // Keep an ongoing soak on the same binaries even if another build replaces them.
    let program = bin.join("ants");
    std::fs::copy(super::ANTS, &program).unwrap();
    std::fs::copy(std::env::current_exe().unwrap(), bin.join("copilot")).unwrap();
    let ants = |args: &[&str]| {
        let mut command = if args.first() == Some(&"init") { super::routed(args) } else { ants_command(&program) };
        command.args(["--nats", &server.url]).args(args);
        command
    };
    let init = run(ants(&["init"]));
    assert!(init.status.success(), "{}", String::from_utf8_lossy(&init.stderr));

    let config_file = dir.join("config.toml");
    let attachment = dir.join("sample.bin");
    std::fs::write(&attachment, vec![b'a'; 20_000]).unwrap();
    let mut config = "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\n".to_owned();
    for name in ANTS {
        let home = dir.join(name);
        std::fs::create_dir(&home).unwrap();
        writeln!(config, "\n[[ant]]\nname = {name:?}\nhome = {home:?}\nworkdir = {home:?}\nmax_harnesses = 2").unwrap();
    }
    std::fs::write(&config_file, config).unwrap();
    let mut command = ants(&["daemon", "--config"]);
    command.arg(config_file).env("PATH", bin).env("ANTS_TEST_PROMPT_DELAY_MS", "300");
    let daemon = Daemon::spawn(&mut command, dir.join("daemon.log"));
    let mut threads: Vec<_> = ANTS.iter().map(|name| ask(&ants, &daemon, name, None, "warmup", None)).collect();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let started = Instant::now();
    let mut next_sample = SAMPLE;
    let mut next_audit = AUDIT;
    let mut n = 0;
    println!("soak ready: {:?}, daemon {}, NATS {}, fixture {}", duration, daemon.pid(), server.pid(), dir.display());
    runtime.block_on(sample(&server, &daemon, started.elapsed(), n));
    while started.elapsed() < duration {
        let i = n % ANTS.len();
        let thread = (n % 5 < 3).then_some(threads[i].as_str());
        let file = n.is_multiple_of(20).then_some(attachment.as_path());
        threads[i] = ask(&ants, &daemon, ANTS[i], thread, &format!("tok-s{n:08}"), file);
        n += 1;
        if started.elapsed() >= next_sample {
            runtime.block_on(sample(&server, &daemon, started.elapsed(), n));
            next_sample += SAMPLE;
        }
        if started.elapsed() >= next_audit {
            audit(&ants, n, started.elapsed());
            next_audit += AUDIT;
        }
        let pause = Duration::from_secs(3 + (n % 7) as u64);
        std::thread::sleep(pause.min(duration.saturating_sub(started.elapsed())));
    }
    assert!(n > 0, "the soak ended before any messages were sent");
    audit(&ants, n, started.elapsed());
    runtime.block_on(sample(&server, &daemon, started.elapsed(), n));
    drop(daemon);
    remove_scratch(&dir);
}

fn ask(
    ants: &impl Fn(&[&str]) -> Command,
    daemon: &Daemon,
    name: &str,
    thread: Option<&str>,
    token: &str,
    file: Option<&Path>,
) -> String {
    let mut args = vec!["ask", "--wait", "--timeout", "45s"];
    if let Some(thread) = thread {
        args.extend(["--thread", thread]);
    }
    if let Some(file) = file {
        args.extend(["--attach", file.to_str().unwrap()]);
    }
    let to = format!("@{name}");
    args.extend([&to, token]);
    let out = run(ants(&args));
    assert!(
        out.status.success(),
        "{token} to {to}: {}\n{}",
        String::from_utf8_lossy(&out.stderr),
        flood::tail(&daemon.log(), 40),
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("thread "))
        .expect("ants ask prints the thread")
        .to_owned()
}

fn audit(ants: &impl Fn(&[&str]) -> Command, sent: usize, elapsed: Duration) {
    let since = format!("{}s", elapsed.as_secs() + 60);
    let mut search = ants(&["thread", "search", "--since", &since, "--limit", "100000", "--json"]);
    let replies = count_tokens(&mut search, None, |text| {
        text.get(..13).filter(|token| token.starts_with("tok-s") && token[5..].bytes().all(|b| b.is_ascii_digit()))
    });
    let problems: Vec<_> = (0..sent)
        .filter_map(|i| {
            let token = format!("tok-s{i:08}");
            let count = replies.get(&token).copied().unwrap_or_default();
            (count != 1).then_some((token, count))
        })
        .take(10)
        .collect();
    assert!(problems.is_empty(), "missing or duplicate replies: {problems:?}");
    println!("soak audit +{}s: {sent} messages answered once", elapsed.as_secs());
}

async fn sample(server: &NatsServer, daemon: &Daemon, elapsed: Duration, sent: usize) {
    assert!(daemon.running(), "daemon exited\n{}", flood::tail(&daemon.log(), 40));
    let pid = daemon.pid();
    let js = jetstream::new(async_nats::connect(&server.url).await.unwrap());
    let mut streams = js.streams();
    let (mut stream_bytes, mut kv_bytes) = (0, 0);
    while let Some(info) = streams.try_next().await.unwrap() {
        if info.config.name.starts_with("KV_") {
            kv_bytes += info.state.bytes;
        } else {
            stream_bytes += info.state.bytes;
        }
    }
    let mem = tasks::private_kb(pid).expect("sampling the daemon's private memory");
    let fds = fds(pid).expect("counting the daemon's file descriptors");
    let children = Command::new("ps").args(["-A", "-o", "ppid="]).output().unwrap();
    assert!(children.status.success(), "ps failed");
    let children = String::from_utf8_lossy(&children.stdout)
        .lines()
        .filter(|value| value.trim().parse::<u32>() == Ok(pid))
        .count();
    println!(
        "soak sample +{}s: sent={sent} private_kb={mem} fds={fds} children={children} \
         stream_bytes={stream_bytes} kv_bytes={kv_bytes}",
        elapsed.as_secs(),
    );
}

fn fds(pid: u32) -> Option<usize> {
    if cfg!(target_os = "linux") {
        return Some(std::fs::read_dir(format!("/proc/{pid}/fd")).ok()?.count());
    }
    let out = Command::new("lsof").args(["-nP", "-a", "-p", &pid.to_string(), "-F", "f"]).output().ok()?;
    out.status.success().then(|| {
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|line| line.strip_prefix('f').is_some_and(|n| n.parse::<u32>().is_ok()))
            .count()
    })
}
