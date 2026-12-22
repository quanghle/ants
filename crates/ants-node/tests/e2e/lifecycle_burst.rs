//! Measures delivery of ThreadStarted events to a stub provider during a burst of 1,000 sessions on 200 ants, with
//! optional Git remotes to measure the upstream default as well.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead as _, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ants_proto::provider::jsonrpc::{Request, Response};
use ants_proto::provider::{
    Ack, Capabilities, Event, EventKind, Info, InitializeParams, PROTOCOL_VERSION, RpcError, method,
};
use ants_proto::{Envelope, ThreadId, subject};
use ants_test_support::{NatsServer, have, human, remove_scratch, wait_until};
use futures::StreamExt as _;

use super::{Fixture, flood, many, run};

const ANTS: usize = 200;
const THREADS: usize = 5;
const WAIT: Duration = Duration::from_mins(5);

pub(super) fn measure() {
    if !have("git") {
        return;
    }
    let Some(server) = NatsServer::start() else { return };
    let fixture = Fixture::new("lifecycle-burst", &server, "copilot");
    let ants = |args: &[&str]| fixture.ants(args);
    let init = run(ants(&["init"]));
    assert!(init.status.success(), "{}", String::from_utf8_lossy(&init.stderr));

    let log = fixture.dir.join("received.jsonl");
    let names: Vec<_> = (0..ANTS).map(|i| format!("m-{i:03}")).collect();
    let config_file = config(&fixture.dir, &names, &log);
    let path = std::env::join_paths(
        std::iter::once(fixture.bin.clone())
            .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())),
    )
    .unwrap();
    let mut command = ants(&["daemon", "--config"]);
    command.arg(config_file).env("PATH", path).env("ANTS_TEST_PROMPT_DELAY_MS", "20");
    let daemon = fixture.spawn_daemon(&mut command, "daemon.log");
    let logs = || flood::tail(&daemon.log(), 40);
    wait_until(WAIT, Duration::from_secs(1), || {
        let served = many::served(&ants);
        (served == ANTS).then_some(()).ok_or_else(|| format!("{served}/{ANTS} ants serving\n{}", logs()))
    });

    let messages: Vec<_> = (0..THREADS)
        .flat_map(|j| names.iter().enumerate().map(move |(i, name)| (name, j * ANTS + i)))
        .map(|(name, i)| Envelope::new(human(), name.parse().unwrap(), format!("tok-b{i:04}")))
        .collect();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(publish_and_check_replies(&server, &messages));

    let expected_threads: HashSet<_> = messages.iter().map(|message| message.thread_id.clone()).collect();
    let mut delays = wait_until(WAIT, Duration::from_secs(1), || {
        let mut arrived = HashMap::new();
        for line in super::read_log(&log).split_inclusive('\n').filter(|line| line.ends_with('\n')) {
            let (thread, delay): (ThreadId, u64) = serde_json::from_str(line).unwrap();
            if expected_threads.contains(&thread) {
                arrived.entry(thread).or_insert(delay);
            }
        }
        (arrived.len() == expected_threads.len())
            .then(|| arrived.values().copied().collect::<Vec<_>>())
            .ok_or_else(|| format!("{}/{} thread starts told\n{}", arrived.len(), expected_threads.len(), logs()))
    });
    delays.sort_unstable();
    let percentile = |p: usize| delays[(delays.len() * p).div_ceil(100) - 1];
    println!(
        "thread_started, {} events: p50 {} ms, p99 {} ms, max {} ms",
        delays.len(),
        percentile(50),
        percentile(99),
        percentile(100)
    );
    let without_worktree = messages
        .iter()
        .filter(|message| {
            !fixture
                .dir
                .join(message.to.as_str())
                .join("worktrees")
                .join(message.thread_id.as_str())
                .join(".git")
                .is_file()
        })
        .count();
    assert_eq!(without_worktree, 0, "sessions without a worktree\n{}", logs());
    drop(daemon);
    remove_scratch(&fixture.dir);
}

async fn publish_and_check_replies(server: &NatsServer, messages: &[Envelope]) {
    let human = human();
    let (client, js) = ants_daemon::bus::connect(&server.url, None, None, &human, "lifecycle-probe").await.unwrap();
    let mut replies = client.subscribe(subject::stored_inbox(&human)).await.unwrap();
    client.flush().await.unwrap();

    let start = Instant::now();
    futures::stream::iter(messages)
        .for_each_concurrent(64, |message| async {
            ants_daemon::bus::publish(&js, message).await.unwrap();
        })
        .await;
    println!("published {} messages over {ANTS} ants in {:.2?}", messages.len(), start.elapsed());

    let expected: HashMap<_, _> = messages.iter().map(|message| (message.id, message)).collect();
    let mut seen = HashSet::new();
    let mut receive = |message: async_nats::Message| {
        let reply: Envelope = serde_json::from_slice(&message.payload).unwrap();
        if let Some(sent) = reply.in_reply_to.and_then(|id| expected.get(&id)).filter(|_| reply.notice.is_none()) {
            assert_eq!(sent.to, reply.from);
            assert_eq!(sent.thread_id, reply.thread_id);
            assert!(reply.text.contains(&sent.text), "reply did not echo {}", sent.text);
            assert!(seen.insert(sent.id), "duplicate reply to {}", sent.text);
        }
        seen.len()
    };
    let mut received = 0;
    let drain = async {
        while let Some(message) = replies.next().await {
            received = receive(message);
            if received == messages.len() {
                return;
            }
        }
        panic!("the stored inbox closed early");
    };
    tokio::time::timeout(WAIT, drain)
        .await
        .unwrap_or_else(|_| panic!("waiting for all burst replies on the stored inbox: {received}/{}", messages.len()));
    while let Ok(Some(message)) = tokio::time::timeout(Duration::from_secs(2), replies.next()).await {
        receive(message);
    }
    println!("all {} replies stored once", messages.len());
}

fn config(dir: &Path, names: &[String], log: &Path) -> PathBuf {
    use std::fmt::Write as _;

    let exe = std::env::current_exe().unwrap();
    let remote = std::env::var_os("ANTS_TEST_LIFECYCLE_BURST_REMOTE").map(|_| {
        let remote = dir.join("remote.git");
        let result = std::process::Command::new("git")
            .args(["init", "--quiet", "--bare", "--initial-branch=main"])
            .arg(&remote)
            .output()
            .unwrap();
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        remote
    });
    let mut config = format!(
        "messenger = false\nsage = \"none\"\nharness = \"copilot\"\nhuman = \"human\"\n\
         [providers.probe]\ncommand = {exe:?}\nargs = [\"lifecycle-probe-provider\", {log:?}]\n",
    );
    for (i, name) in names.iter().enumerate() {
        let home = dir.join(name);
        let work = home.join("repo");
        many::make_repo(&work);
        if let Some(remote) = &remote {
            let git = |args: &[&str]| {
                let result = std::process::Command::new("git").args(args).current_dir(&work).output().unwrap();
                assert!(result.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&result.stderr));
            };
            git(&["branch", "-M", "main"]);
            git(&["remote", "add", "origin", remote.to_str().unwrap()]);
            if i == 0 {
                git(&["push", "--quiet", "origin", "main"]);
            }
            git(&["fetch", "--quiet", "origin"]);
            git(&["remote", "set-head", "origin", "main"]);
        }
        writeln!(
            config,
            "\n[[ant]]\nname = {name:?}\nhome = {home:?}\nworkdir = {work:?}\n\
             provider = \"probe\"\nworktrees = true\nmax_harnesses = {THREADS}",
        )
        .unwrap();
    }
    let file = dir.join("config.toml");
    std::fs::write(&file, config).unwrap();
    file
}

/// Record the time at provider receipt, before writing or acknowledging the event.
pub(super) fn provider(path: &Path) {
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap();
    let mut out = std::io::stdout().lock();
    for line in std::io::stdin().lock().lines() {
        let received = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as i64;
        let request: Request = serde_json::from_str(&line.unwrap()).unwrap();
        let response = match request.method.as_str() {
            method::INITIALIZE => {
                let result = request.params::<InitializeParams>().and_then(|params| {
                    params.accept(
                        &[PROTOCOL_VERSION],
                        Info { name: "probe".to_owned(), version: "0.1.0".to_owned() },
                        Capabilities { events: true, ..Capabilities::NONE },
                    )
                });
                Response::new(request.id, result)
            }
            method::EVENT => {
                let event: Event = request.params().unwrap();
                if matches!(event.kind, EventKind::ThreadStarted { .. }) {
                    let delay = u64::try_from(received - event.at.timestamp_millis()).expect("clock went backwards");
                    let line = format!("{}\n", serde_json::to_string(&(event.thread.unwrap(), delay)).unwrap());
                    file.write_all(line.as_bytes()).unwrap();
                }
                Response::new(request.id, Ok(Ack {}))
            }
            other => Response::new(request.id, Err::<Ack, _>(RpcError::method_not_found(other))),
        };
        serde_json::to_writer(&mut out, &response).unwrap();
        writeln!(out).unwrap();
        out.flush().unwrap();
    }
}
