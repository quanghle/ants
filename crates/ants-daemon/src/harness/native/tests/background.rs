//! What a turn leaves running in the background: the idle harness is kept for it, stopped last to make room for another,
//! a run started detached counts too, and one an attempt is parked on keeps its harness from another thread's wake; the
//! CLI's own helpers, its MCP servers and the programs its protocol names, neither keep it nor are listed as left running.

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

/// Initialize the repository under the harness fixture so it is removed with the fixture.
fn init_sweep_repo(repo: &Path) {
    use crate::test_support::run;

    std::fs::create_dir(repo).unwrap();
    run(repo, &["init", "--quiet", "--initial-branch=main"]);
    run(
        repo,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--quiet",
            "--allow-empty",
            "-m",
            "base",
        ],
    );
}

async fn age_worktree(
    worktrees: &crate::worktrees::Worktrees,
    thread: &ThreadId,
    turn_returned_at: chrono::DateTime<chrono::Utc>,
) {
    // The current-thread pool spawns its last activity update as the prompt returns.
    let state = worktrees.state();
    ants_test_support::eventually_within(Duration::from_secs(10), "the prompt's final activity update", async || {
        state.snapshot().worktrees[thread].last_active_at.is_some_and(|at| at >= turn_returned_at)
    })
    .await;
    state.change(|state| {
        state.worktrees.get_mut(thread).unwrap().last_active_at = Some(chrono::Utc::now() - chrono::Duration::days(8));
        ((), true)
    });
}

fn gated_sweep_command(cwd: &Path, pid: &Path, finish: &Path) -> Vec<String> {
    // The stub receives the session directory over RPC, so the command enters it before writing its PID.
    let program = format!(
        r#"perl -e 'chdir shift or die $!; open my $pid, ">", shift or die $!; print $pid "$$\n"; close $pid; until (-e $ARGV[0]) {{ select undef, undef, undef, 0.02 }}' '{}' '{}' '{}'"#,
        cwd.display(),
        pid.display(),
        finish.display(),
    );
    vec![
        format!("!bg exec {}", setsid(&program)),
        format!("!sh while [ ! -s '{}' ]; do sleep 0.05; done", pid.display()),
        end_turn(3, 1),
    ]
}

#[tokio::test]
async fn sweep_keeps_background_commands_until_they_end() {
    use crate::worktrees::{Worktrees, disk::Space, sweep, sweep::Threads as _};

    if !ants_test_support::have("perl") || !ants_test_support::have("git") {
        return;
    }
    let native = Fixture::new("native-background-sweep", "");
    let repo = native.dir.join("repo");
    let home = native.dir.join("home");
    init_sweep_repo(&repo);
    let ant = ants_test_support::user("dev-a");
    let pool = pool(&native, 3).with_worktrees(Worktrees::find(&ant, &repo, &home).await.unwrap());
    let worktrees = pool.swept_worktrees().unwrap();
    let path = |thread: &ThreadId| home.join("worktrees").join(thread.as_str());
    let sweeper = sweep::Sweeper::reading_space(|_| Ok(Space { volume: "test".into(), total: 100, free: 50 }));
    let (link, answers) = sweep::channel();
    let link = Arc::new(link);
    let _registration = sweeper.register(sweep::Ant {
        ant: ant.clone(),
        worktrees: worktrees.clone(),
        threads: link.clone(),
        board: None,
        checks: None,
        cap: u64::MAX,
        sweep: sweep::Settings::default(),
    });

    let [running, ended, watched] = ["running", "ended", "watched"].map(|name| name.parse::<ThreadId>().unwrap());
    let notifications = Arc::new(Mutex::new(Vec::new()));
    let mut checks = Vec::new();
    for (run, thread) in [&running, &ended, &watched].into_iter().enumerate() {
        let cwd = path(thread);
        let pid_file = format!("{thread}.pid");
        let finish = native.dir.join(format!("{thread}.finish"));
        let checking = gated_sweep_command(&cwd, &native.dir.join(&pid_file), &finish);
        script(&native, Some(run + 1), &[vec![], vec![hello()], vec![opened("n1")], checking]);
        let reply = pool.run(thread, Prompt::new("check")).await.unwrap();
        let turn_returned_at = chrono::Utc::now();
        assert_eq!(native.received(run + 1)[1]["params"]["cwd"].as_str(), cwd.to_str());
        let check = Killed(written_pid(&native.dir, &pid_file).await);
        assert!(reply.background.iter().any(|command| command.pid == check.0.as_raw_nonzero().get()));
        if thread == &watched {
            let notifications = notifications.clone();
            let tell = Arc::new(move |end| notifications.locked().push(end));
            assert!(!pool.watch_background(thread, reply.harness, |left| left, tell).unwrap().is_empty());
        }
        age_worktree(&worktrees, thread, turn_returned_at).await;
        checks.push((check, finish));
    }

    let finish = async |index: usize| {
        let (check, file) = &checks[index];
        std::fs::write(file, "").unwrap();
        gone(check.0, "the check ended").await;
    };
    let verify = async {
        finish(1).await;
        let report = sweeper.sweep_once().await;
        if report.removed.iter().any(|(_, thread)| thread == &running) {
            let (check, _) = &checks[0];
            gone(check.0, "the taskless check stopped by sweep").await;
            panic!("sweep removed the taskless worktree and stopped its running check");
        }
        assert_eq!(
            report.removed,
            [(ant.clone(), ended.clone())],
            "sweep state for the ended command: {:?}",
            worktrees.state().snapshot().worktrees.get(&ended)
        );
        assert!(!path(&ended).exists());
        assert_eq!(pool.live(), 2);
        for (thread, index) in [(&running, 0), (&watched, 2)] {
            let (check, _) = &checks[index];
            assert!(path(thread).is_dir());
            assert!(rustix::process::test_kill_process(check.0).is_ok());
        }
        assert!(!link.release(&running).await, "the release check also protects unwatched commands");
        assert!(notifications.locked().is_empty());

        finish(0).await;
        assert_eq!(sweeper.sweep_once().await.removed, [(ant.clone(), running.clone())]);
        assert!(!path(&running).exists());
        assert_eq!(pool.live(), 1);

        finish(2).await;
        pool.check_idle().await;
        assert_eq!(*notifications.locked(), [BackgroundEnd::Ended]);
        assert_eq!(sweeper.sweep_once().await.removed, [(ant, watched.clone())]);
        assert!(!path(&watched).exists());
        assert_eq!(pool.live(), 0);
    };
    tokio::select! {
        () = verify => {}
        () = answers.serve(&pool) => unreachable!("the channel stays open"),
    }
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

/// The line of a stub CLI's turn starting `program` as a helper of its own runs it, as codex runs its MCP servers: in a
/// session of its own, its pid written to `file`, which the turn waits for.
fn helper(file: &Path, program: &str) -> Vec<String> {
    let file = file.display();
    vec![
        format!(
            "!bg exec perl -MPOSIX -e 'POSIX::setsid() or die; open my $f, \">\", shift or die; print $f \"$$\\n\"; close $f; exec @ARGV' '{file}' {program}"
        ),
        format!("!sh while [ ! -s '{file}' ]; do sleep 0.05; done"),
    ]
}

#[tokio::test]
async fn an_idle_harness_with_only_its_own_helpers_running_is_not_kept_but_one_with_a_command_is() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-helpers", "");
    // The helper program the stub protocol names, as codex names its code mode host.
    let stub_host = native.dir.join("stub-host");
    let path = std::env::var_os("PATH").unwrap_or_default();
    let sleep = std::env::split_paths(&path).map(|dir| dir.join("sleep")).find(|sleep| sleep.is_file()).unwrap();
    std::os::unix::fs::symlink(sleep, &stub_host).unwrap();
    let (mcp, host) = ("sleep 61".to_owned(), format!("'{}' 62", stub_host.display()));
    let (mcp, host) = (mcp.as_str(), host.as_str());
    let only_helpers = [helper(&native.dir.join("mcp1.pid"), mcp), helper(&native.dir.join("host1.pid"), host)];
    let only_helpers = [only_helpers.concat(), vec![end_turn(3, 1)]].concat();
    script(&native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], only_helpers]);
    let checking =
        [helper(&native.dir.join("mcp2.pid"), mcp), in_the_background(&native.dir.join("check.pid"), "sleep 60")];
    script(&native, Some(2), &[vec![], vec![hello()], vec![opened("n1")], checking.concat()]);
    let launch = native.launch(ModelSettings::default()).with_mcp(Arc::new(|_| {
        vec![McpServer::Stdio(McpServerStdio::new("helper", "/bin/sleep").args(vec!["61".to_owned()]))]
    }));
    let pool = Pool::new(launch, SessionStore::memory(), 1, Duration::ZERO)
        .keeping_background_for(Some(Duration::from_mins(1)));
    let thread: ThreadId = "t1".parse().unwrap();

    let reply = pool.run(&thread, Prompt::new("quiet")).await.unwrap();
    let (mcp1, host1) =
        (Killed(written_pid(&native.dir, "mcp1.pid").await), Killed(written_pid(&native.dir, "host1.pid").await));
    // What a task's attempt is parked on when the turn declared nothing (`tasks::attempts`).
    assert_eq!(reply.background, Vec::new(), "the turn left nothing in the background");
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 1, "its MCP server and helper program keep none");
    gone(mcp1.0, "the MCP server, ended with the harness").await;
    gone(host1.0, "the helper program, ended with the harness").await;

    let reply = pool.run(&thread, Prompt::new("check")).await.unwrap();
    let mcp2 = Killed(written_pid(&native.dir, "mcp2.pid").await);
    let check = Killed(written_pid(&native.dir, "check.pid").await);
    let left: Vec<i32> = reply.background.iter().map(|process| process.pid).collect();
    assert_eq!(left, [check.0.as_raw_nonzero().get()], "the check alone, not the MCP server");
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 0, "kept while its background command runs");
    rustix::process::kill_process(check.0, rustix::process::Signal::KILL).unwrap();
    gone(check.0, "the background command").await;
    assert_eq!(pool.evict_idle(std::time::Instant::now()), 1, "stopped once the command ended, its MCP server running");
    gone(mcp2.0, "the MCP server, ended with the harness").await;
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
    let wake = pool.run_for(&woken, Prompt::new("a wake"), None, None, Some(report), None);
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
async fn replacing_a_wait_releases_its_watch_while_the_command_runs() {
    if !ants_test_support::have("perl") {
        return;
    }
    let native = Fixture::new("native-replaced-watch", "");
    let file = native.dir.join("check.pid");
    script(&native, Some(1), &[vec![], vec![hello()], vec![opened("n1")], in_the_background(&file, "sleep 60")]);
    let pool = pool(&native, 1);
    let thread = "t1".parse().unwrap();
    let reply = pool.run(&thread, Prompt::new("check")).await.unwrap();
    let check = Killed(written_pid(&native.dir, "check.pid").await);
    let tell = Arc::new(|_| panic!("a replaced watch should stop without firing its callback"));
    assert!(
        !pool
            .watch_background_from(&thread, reply.harness, Some((&reply.background, Some(7))), |left| left, tell)
            .unwrap()
            .is_empty()
    );
    assert!(pool.keep_background_watch(&thread, reply.harness, Some(7)));
    assert!(!pool.keep_background_watch(&thread, reply.harness, None));
    assert!(!pool.keep_background_watch(&thread, reply.harness, Some(7)));
    assert!(rustix::process::test_kill_process(check.0).is_ok());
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
