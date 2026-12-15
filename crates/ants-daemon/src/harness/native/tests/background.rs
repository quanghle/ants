//! What a turn leaves running in the background: the idle harness is kept for it, stopped last to make room for another,
//! a run started detached counts too, and one an attempt is parked on keeps its harness from another thread's wake.

use std::sync::Mutex;

use super::*;
use crate::pool::{BackgroundEnd, Pool, SessionStore};
use crate::sync::MutexExt as _;

/// The lines of a stub CLI's turn starting `program` in the background in a session of its own, as Claude Code runs a
/// background command, its pid written to `file` once it is, and `program` again as a child of the CLI's own process
/// group, as an MCP server runs; the turn ends once the first wrote its pid.
fn in_the_background(file: &Path, program: &str) -> Vec<String> {
    let file = file.display();
    let own = format!(
        "perl -MPOSIX -e 'POSIX::setsid() or die; open my $f, \">\", shift or die; print $f \"$$\\n\"; close $f; exec @ARGV' '{file}' {program}"
    );
    vec![
        format!("!bg exec {own}"),
        format!("!bg exec {program}"),
        format!("!sh while [ ! -s '{file}' ]; do sleep 0.05; done"),
        end_turn(3, 1),
    ]
}

#[tokio::test]
async fn an_idle_harness_is_kept_while_its_last_turn_left_a_command_running_in_the_background() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-background", "");
    let (first, second) = (native.dir.join("first.pid"), native.dir.join("second.pid"));
    let started = |run, file: &Path| {
        script(&native, Some(run), &[vec![], vec![hello()], vec![opened("n1")], in_the_background(file, "sleep 60")]);
    };
    started(1, &first);
    started(2, &second);
    let quiet = vec!["!bg exec sleep 60".to_owned(), end_turn(3, 1)];
    script(&native, Some(3), &[vec![], vec![hello()], vec![opened("n1")], quiet]);
    let launch = native.launch(ModelSettings::default());
    let pool = crate::pool::Pool::new(launch, crate::pool::SessionStore::memory(), 1, Duration::ZERO)
        .keeping_background_for(Some(Duration::from_mins(1)));
    let thread: ThreadId = "t1".parse().unwrap();

    pool.prompt(&thread, "check").await.unwrap();
    let check = Killed(written_pid(&native.dir, "first.pid").await);
    let now = std::time::Instant::now();
    assert_eq!(pool.evict_idle(now), 0, "kept while its background command runs");
    assert_eq!(pool.evict_idle(now + Duration::from_secs(50)), 0, "kept up to the limit");
    rustix::process::kill_process(check.0, rustix::process::Signal::KILL).unwrap();
    gone(check.0, "the background command").await;
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 1, "stopped once the command ended");

    pool.prompt(&thread, "check again").await.unwrap();
    let check = Killed(written_pid(&native.dir, "second.pid").await);
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 0, "kept while its background command runs");
    assert_eq!(pool.evict_idle(std::time::Instant::now() + Duration::from_mins(1)), 1, "stopped past the limit");
    gone(check.0, "the background command, ended with the harness").await;

    pool.prompt(&thread, "nothing in the background").await.unwrap();
    assert_eq!(native.cli.runs(), 3);
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 1, "what runs in the CLI's own process group keeps none");
}

#[tokio::test]
async fn a_harness_working_in_the_background_is_the_last_stopped_to_stay_within_the_cap() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-background-cap", "");
    let file = native.dir.join("check.pid");
    let checking = in_the_background(&file, "sleep 60");
    script(&native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], checking]);
    script(&native, None, &[vec![], vec![hello()], vec![opened("n1")], vec![end_turn(3, 1)]]);
    let launch = native.launch(ModelSettings::default());
    let pool = crate::pool::Pool::new(launch, crate::pool::SessionStore::memory(), 2, Duration::from_hours(1));
    let [older, newer, third] = ["t1", "t2", "t3"].map(|thread| thread.parse::<ThreadId>().unwrap());

    pool.prompt(&older, "check").await.unwrap();
    let check = Killed(written_pid(&native.dir, "check.pid").await);
    pool.prompt(&newer, "quiet").await.unwrap();
    pool.prompt(&third, "quiet too").await.unwrap();
    ants_test_support::eventually_within(Duration::from_secs(10), "the newer harness stopped", async || {
        native.cli.ended(2)
    })
    .await;
    assert!(!native.cli.ended(1), "the harness working in the background goes on");
    assert!(rustix::process::test_kill_process(check.0).is_ok(), "and its check with it");
}

/// The line of a stub CLI starting the shell command `run` detached in `dir`, as `nohup` or `perl` do it for an agent: in
/// a session of its own, its parent gone, its pid written to `file` once it runs. Its text holds no `"`.
fn detached(dir: &Path, file: &Path, run: &str) -> String {
    format!(
        "!sh cd '{}'; perl -MPOSIX -e 'fork and exit; POSIX::setsid() or die; exec @ARGV' \
         sh -c \"echo \\$\\$ > '{}'; {run}\" < /dev/null > /dev/null 2>&1; while [ ! -s '{}' ]; do sleep 0.05; done",
        dir.display(),
        file.display(),
        file.display()
    )
}

fn pool(native: &Fixture, max_live: usize) -> Pool {
    Pool::new(native.launch(ModelSettings::default()), SessionStore::memory(), max_live, Duration::from_hours(1))
}

/// A thread's check, its turn over, is started detached by `line`, while a newer thread has nothing running: a third
/// thread's prompt stops the newer one's harness.
async fn kept_for_a_detached_run(native: &Fixture, line: String, before_third: impl AsyncFnOnce()) {
    script(native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], vec![line, end_turn(3, 1)]]);
    script(native, None, &[vec![], vec![hello()], vec![opened("n1")], vec![end_turn(3, 1)]]);
    let pool = pool(native, 2);
    let [older, newer, third] = ["t1", "t2", "t3"].map(|thread| thread.parse::<ThreadId>().unwrap());

    pool.prompt(&older, "check").await.unwrap();
    let check = Killed(written_pid(&native.dir, "check.pid").await);
    pool.prompt(&newer, "quiet").await.unwrap();
    before_third().await;
    pool.prompt(&third, "quiet too").await.unwrap();
    ants_test_support::eventually_within(Duration::from_secs(10), "the newer harness stopped", async || {
        native.cli.ended(2)
    })
    .await;
    assert!(!native.cli.ended(1), "the harness of the detached check goes on");
    assert!(rustix::process::test_kill_process(check.0).is_ok(), "and its check with it");
}

#[tokio::test]
async fn a_run_started_detached_counts_as_background_work_though_only_the_system_s_own_programs_run_in_it() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-detached", "");
    let run = detached(&native.dir, &native.dir.join("check.pid"), "while :; do sleep 1; done");
    kept_for_a_detached_run(&native, run, async || {}).await;
}

#[tokio::test]
async fn what_a_detached_run_started_since_the_turn_counts_as_a_harness_is_chosen_to_stop() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-detached-later", "");
    // Outside the session's directory, nothing of it shows until it runs a program whose environment can be read.
    let (gate, node) = (native.dir.join("gate"), native.dir.join("node.pid"));
    let looping = leftovers::tests::looping();
    let looping = std::iter::once(looping.get_program()).chain(looping.get_args()).map(|arg| arg.to_str().unwrap());
    let looping: Vec<&str> = looping.collect();
    let run = format!(
        "while [ ! -f '{}' ]; do sleep 0.05; done; ANTS_TEST_LOOP=1 {} & echo \\$! > '{}'; wait",
        gate.display(),
        looping.join(" "),
        node.display()
    );
    let run = detached(Path::new("/"), &native.dir.join("check.pid"), &run);
    kept_for_a_detached_run(&native, run, async || {
        std::fs::write(&gate, "").unwrap();
        let node = written_pid(&native.dir, "node.pid").await.as_raw_nonzero().get();
        // Its environment is readable once it runs the program, forked from the shell before.
        ants_test_support::eventually_within(Duration::from_secs(10), "the program runs", async || {
            leftovers::tests::tagged(node)
        })
        .await;
    })
    .await;
}

#[tokio::test]
async fn a_command_an_attempt_is_parked_on_is_not_stopped_for_another_thread_s_wake_but_for_a_human_s_message() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-parked", "");
    let (first, second) = (native.dir.join("first.pid"), native.dir.join("second.pid"));
    script(&native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], in_the_background(&first, "sleep 60")]);
    script(&native, Some(3), &[vec![], vec![hello()], vec![opened("n1")], in_the_background(&second, "sleep 60")]);
    script(&native, None, &[vec![], vec![hello()], vec![opened("n1")], vec![end_turn(3, 1)]]);
    let pool = pool(&native, 1);
    let [parked, woken] = ["t1", "t2"].map(|thread| thread.parse::<ThreadId>().unwrap());
    let ends = Arc::new(Mutex::new(Vec::new()));
    let park = async || {
        let reply = pool.run(&parked, Prompt::new("check")).await.unwrap();
        let ends = ends.clone();
        let tell = Arc::new(move |end| ends.locked().push(end));
        let watched = pool.watch_background(&parked, reply.harness, |left| left, tell);
        assert_eq!(watched.map(|left| left.is_empty()), Some(false), "the check is watched");
    };

    park().await;
    let check = Killed(written_pid(&native.dir, "first.pid").await);
    let (report, capacity) = tokio::sync::watch::channel(None);
    let wake = pool.run_for(&woken, Prompt::new("a wake"), None, None, Some(report));
    tokio::pin!(wake);
    let waits = tokio::time::timeout(crate::pool::KEEP_FOR + Duration::from_secs(1), &mut wake).await;
    assert!(waits.is_err(), "the wake waits for a harness");
    assert_eq!(*capacity.borrow(), Some(ants_proto::WakeCapacityHold::WatchedBackground));
    assert!(rustix::process::test_kill_process(check.0).is_ok(), "the check goes on");
    rustix::process::kill_process(check.0, rustix::process::Signal::KILL).unwrap();
    gone(check.0, "the check").await;
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 0);
    wake.await.unwrap();
    assert_eq!(*ends.locked(), [BackgroundEnd::Ended], "told at the tick, which let the wake on");

    park().await;
    let check = Killed(written_pid(&native.dir, "second.pid").await);
    pool.run(&woken, Prompt { from_human: true, ..Prompt::new("a question") }).await.unwrap();
    gone(check.0, "the check, stopped for the human's message").await;
    assert_eq!(*ends.locked(), [BackgroundEnd::Ended, BackgroundEnd::Stopped]);
}

#[tokio::test]
async fn a_wake_waits_for_a_parked_attempt_s_command_no_longer_than_its_idle_harness_is_kept_for_it() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-parked-limit", "");
    let file = native.dir.join("check.pid");
    script(&native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], in_the_background(&file, "sleep 60")]);
    script(&native, None, &[vec![], vec![hello()], vec![opened("n1")], vec![end_turn(3, 1)]]);
    let limit = Duration::from_secs(1);
    let pool = pool(&native, 1).keeping_background_for(Some(limit));
    let [parked, woken] = ["t1", "t2"].map(|thread| thread.parse::<ThreadId>().unwrap());
    let reply = pool.run(&parked, Prompt::new("check")).await.unwrap();
    let ended = std::time::Instant::now();
    let check = Killed(written_pid(&native.dir, "check.pid").await);
    pool.watch_background(&parked, reply.harness, |left| left, Arc::new(|_| {}));

    pool.prompt(&woken, "a wake").await.unwrap();
    assert!(ended.elapsed() >= limit - Duration::from_millis(100), "it waited: {:?}", ended.elapsed());
    gone(check.0, "the check, past the limit").await;
}

#[tokio::test]
async fn cap_eviction_reports_unwatched_commands_on_their_own_thread() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-cap-notice", "");
    let file = native.dir.join("check.pid");
    script(&native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], in_the_background(&file, "sleep 60")]);
    script(&native, None, &[vec![], vec![hello()], vec![opened("n1")], vec![end_turn(3, 1)], vec![end_turn(4, 1)]]);
    let pool = pool(&native, 1);
    let [first, other] = ["t1", "t2"].map(|thread| thread.parse::<ThreadId>().unwrap());
    pool.prompt(&first, "check").await.unwrap();
    let check = Killed(written_pid(&native.dir, "check.pid").await);
    pool.prompt(&other, "other").await.unwrap();
    gone(check.0, "the evicted check").await;
    assert_eq!(native.received(2)[2]["params"]["text"], "other");

    pool.prompt(&first, "results").await.unwrap();
    let received = native.received(3);
    let text = received[2]["params"]["text"].as_str().unwrap();
    assert!(
        text.contains("within the cap")
            && text.contains(&format!("PID {}", check.0.as_raw_nonzero()))
            && text.contains("sleep")
            && text.ends_with("results"),
        "{text}"
    );
    pool.prompt(&first, "again").await.unwrap();
    assert_eq!(native.received(3)[3]["params"]["text"], "again");
}
