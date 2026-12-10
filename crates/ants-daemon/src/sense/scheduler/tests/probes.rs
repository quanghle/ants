//! Tests of condition probes as the scheduler runs them: source threads and workdirs, sense events, probes overlapping
//! on a takeover, command and gh checks, a condition failing its checks, and cancelling a probe with its child process.

use ants_sense::Workdirs;
#[cfg(unix)]
use ants_sense::items::ItemValues;

use super::*;

struct Directories(Mutex<Option<PathBuf>>);

impl Workdirs for Directories {
    fn workdir(&self, context: &CallContext) -> Option<PathBuf> {
        assert_eq!(context.thread.as_str(), "scheduler-thread", "always use the original source thread");
        self.0.locked().clone()
    }
}

fn file_trigger() -> Value {
    json!({"kind":"condition","condition":{"kind":"file","path":"flag","event":"appeared"}})
}

#[tokio::test]
async fn probes_use_the_live_source_thread_then_only_same_machine_captured_paths() {
    let root = ants_test_support::scratch_dir("scheduler-workdirs");
    let local = root.join("local");
    let captured = root.join("captured");
    let live = root.join("live");
    for path in [&local, &captured, &live] {
        std::fs::create_dir(path).unwrap();
    }
    let (sense, stores) = setup().await;
    let resolver = Arc::new(Directories(Mutex::new(Some(captured.clone()))));
    let sense = Arc::new(Arc::try_unwrap(sense).unwrap().with_workdirs(resolver.clone()));
    let host = Wakes::default();
    let config = Settings { workdir: local.clone(), ..settings() };
    let first = create(&sense, file_trigger()).await;
    let mut renew = call(json!({"action":"renew","id":first}));
    renew.context.thread = "another-thread".parse().unwrap();
    assert!(!sense.call_tool(renew).await.unwrap().is_error);
    *resolver.0.locked() = Some(live.clone());
    std::fs::write(live.join("flag"), "ready").unwrap();
    cycle(&sense, &*stores.items, &host, &config, Utc::now()).await.unwrap();
    assert_eq!(host.requests.locked()[0].id, format!("{first}:1"));

    *resolver.0.locked() = Some(captured.clone());
    let same_machine = create(&sense, file_trigger()).await;
    *resolver.0.locked() = None;
    std::fs::write(captured.join("flag"), "ready").unwrap();
    cycle(&sense, &*stores.items, &host, &config, Utc::now()).await.unwrap();
    assert_eq!(host.requests.locked()[1].id, format!("{same_machine}:1"));

    *resolver.0.locked() = Some(captured);
    let moved = create(&sense, file_trigger()).await;
    *resolver.0.locked() = None;
    let mut renew = call(json!({"action":"renew","id":moved}));
    renew.context.machine = "m2".into();
    assert!(!sense.call_tool(renew).await.unwrap().is_error);
    let moved_config = Settings { machine: "m2".into(), ..config };
    cycle(&sense, &*stores.items, &host, &moved_config, Utc::now()).await.unwrap();
    assert_eq!(host.requests.locked().len(), 2, "never probe the old machine's absolute path");
    let at = remind::next_due(&*stores.items, Utc::now()).await.unwrap().unwrap();
    std::fs::write(local.join("flag"), "ready").unwrap();
    cycle(&sense, &*stores.items, &host, &moved_config, at).await.unwrap();
    assert_eq!(host.requests.locked()[2].id, format!("{moved}:1"));
    std::fs::remove_dir_all(root).unwrap();
}

async fn tool(sense: &Sense, name: &str, arguments: Value, at: DateTime<Utc>) -> Value {
    let mut call = call(arguments);
    call.name = name.into();
    call.context.at = at;
    let result = sense.call_tool(call).await.unwrap();
    assert!(!result.is_error, "{result:?}");
    let ants_proto::provider::Output::Json(result) = result.output else { panic!("requested JSON") };
    result
}

#[tokio::test]
async fn sense_events_check_overdue_commitments_and_expired_task_leases() {
    let (sense, stores) = setup().await;
    let at = Utc::now();
    let overdue = at - chrono::Duration::minutes(1);
    let promise = tool(&sense, "promise", json!({"title":"overdue","promisee":"alice","due":overdue}), at).await;
    let task = tool(&sense, "task", json!({"action":"create","title":"held"}), at).await;
    let claim = json!({"action":"claim","id":task["task"]["id"]});
    tool(&sense, "task", claim, at - chrono::Duration::minutes(10)).await;
    for (event, id) in [("commitment_overdue", &promise["promise"]["id"]), ("lease_expired", &task["task"]["id"])] {
        create(&sense, json!({"kind":"condition","condition":{"kind":"sense","event":event,"id":id}})).await;
    }
    let host = Wakes::default();
    cycle(&sense, &*stores.items, &host, &settings(), Utc::now()).await.unwrap();
    let requests = host.requests.locked().clone();
    let matched = requests.iter().filter(|request| request.text.contains("sense event condition matched"));
    assert_eq!(matched.count(), 2, "{requests:?}");
    assert!(remind::pending_work(&*stores.items).await.unwrap().is_empty());
}

#[cfg(unix)]
fn script(root: &std::path::Path, name: &str, body: &str) {
    let path = root.join(name);
    ants_test_support::executable(&path, &format!("#!/bin/sh\n{body}\n"));
}

/// How long a test waits on a probe before it fails, never for a probe that works.
#[cfg(unix)]
const PROBE_BOUND: Duration = Duration::from_secs(5);

/// A FIFO named `name` in `root`, open for a probe script to signal through, whose writes never block and which never
/// reads end: a probe opens it to write, `exec 3>name`, or writes to it, `echo > name`.
#[cfg(unix)]
fn fifo(root: &std::path::Path, name: &str) -> tokio::net::unix::pipe::Receiver {
    let path = root.join(name);
    assert!(std::process::Command::new("mkfifo").arg(&path).status().unwrap().success());
    // Opened to read and write, as the open of a FIFO to read waits for a writer.
    let file = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
    tokio::net::unix::pipe::Receiver::from_file(file).unwrap()
}

/// Wait for a probe to write to `signals`.
#[cfg(unix)]
async fn heard(signals: &tokio::net::unix::pipe::Receiver, what: &str) {
    tokio::time::timeout(PROBE_BOUND, async {
        loop {
            signals.readable().await.unwrap();
            match signals.try_read(&mut [0; 16]) {
                Ok(read) if read > 0 => return,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("waited for {what}"));
}

/// Probes of the same revision of a condition overlapping on a takeover fire it once: the first result applied wins,
/// the other refused as the reminder changed.
#[cfg(unix)]
#[tokio::test]
async fn probes_overlapping_on_a_takeover_fire_the_condition_once() {
    let root = ants_test_support::scratch_dir("scheduler-probe-takeover");
    // The first probe stays until released, the one of the takeover ends at once.
    script(
        &root,
        "probe",
        "if test -s runs; then printf x >> runs; exit 0; fi\nprintf x >> runs\necho > started\nread _ < release",
    );
    let started = fifo(&root, "started");
    let _release = fifo(&root, "release");
    let log = SharedLog::default();
    let identity = SenseId::new();
    let items = open(log.clone(), identity.clone()).await;
    let sense = Arc::new(Sense::with_stores(Arc::new(One::new(items.clone()))));
    let id = create(&sense, json!({"kind":"condition","condition":{"kind":"command","command":"./probe"}})).await;
    let host = Arc::new(Wakes::default());
    let config = Arc::new(Settings { workdir: root.clone(), allow: vec!["execute:*".into()], ..settings() });
    let first = tokio::spawn({
        let (sense, items, host, config) = (sense.clone(), items.clone(), host.clone(), config.clone());
        async move { cycle(&sense, &*items, &*host, &config, Utc::now()).await }
    });
    heard(&started, "the first probe to start").await;
    let takeover = open(log, identity).await;
    let standby = Sense::with_stores(Arc::new(One::new(takeover.clone())));
    cycle(&standby, &*takeover, &*host, &config, Utc::now()).await.unwrap();
    assert_eq!(std::fs::read_to_string(root.join("runs")).unwrap(), "xx", "checked at once on the takeover");
    // Held open here, the FIFO keeps the line for the probe to read, and a write to it does not wait for a reader.
    std::fs::write(root.join("release"), "\n").unwrap();
    first.await.unwrap().unwrap();
    assert_eq!(host.requests.locked().iter().map(|r| r.id.clone()).collect::<Vec<_>>(), [format!("{id}:1")]);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn command_checks_use_current_policy_and_environment_without_storing_output() {
    let root = ants_test_support::scratch_dir("scheduler-command-policy");
    script(&root, "probe", "printf 'private command output'\ntest \"$SENSE_RESULT\" = ready");
    let (sense, stores) = setup().await;
    let id = create(&sense, json!({"kind":"condition","condition":{"kind":"command","command":"./probe"}})).await;
    let denied =
        create(&sense, json!({"kind":"condition","condition":{"kind":"command","command":"touch forbidden"}})).await;
    let config = Settings {
        workdir: root.clone(),
        env: BTreeMap::from([("SENSE_RESULT".into(), "ready".into())]),
        allow: vec!["execute:./probe".into()],
        ..settings()
    };
    let host = Wakes::default();
    let at = Utc::now();
    cycle(&sense, &*stores.items, &host, &config, at).await.unwrap();
    assert_eq!(host.requests.locked().len(), 1);
    assert_eq!(host.requests.locked()[0].id, format!("{id}:1"));
    let item = stores.items.get(&id).await.unwrap().unwrap();
    assert!(!serde_json::to_string(&item).unwrap().contains("private command output"));
    assert!(remind::Reminder::of(&item).unwrap().observation.is_none(), "kept out of the log");
    let denied = checks(&*stores.items, &denied).await;
    assert_eq!(denied.unchanged_checks, 1);
    assert!(denied.next_due >= at + chrono::Duration::minutes(1));
    let observation = denied.observation;
    assert_eq!(observation, None, "a refused check sees nothing");
    assert!(!root.join("forbidden").exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn gh_checks_reserve_five_minutes_and_back_off_after_ten_unchanged_observations() {
    let root = ants_test_support::scratch_dir("scheduler-probe-backoff");
    script(
        &root,
        "gh",
        r#"printf x >> runs
printf '%s' '{"state":"OPEN","mergedAt":null,"reviews":[]}'"#,
    );
    let (sense, stores) = setup().await;
    let id = create(
        &sense,
        json!({"kind":"condition","condition":{"kind":"gh_pr","repo":"o/r","number":42,"state":"merged"}}),
    )
    .await;
    let host = Wakes::default();
    let config = Settings {
        workdir: root.clone(),
        env: BTreeMap::from([("PATH".into(), root.to_str().unwrap().into())]),
        ..settings()
    };
    let mut at = Utc::now();
    for check in 0..=10 {
        let next = cycle(&sense, &*stores.items, &host, &config, at).await.unwrap().unwrap();
        let interval = if check == 10 { 30 } else { 5 };
        assert!(next >= at + chrono::Duration::minutes(interval));
        assert!(next < at + chrono::Duration::minutes(interval) + chrono::Duration::seconds(1));
        cycle(&sense, &*stores.items, &host, &config, next - chrono::Duration::seconds(1)).await.unwrap();
        assert_eq!(std::fs::read_to_string(root.join("runs")).unwrap().len(), check + 1);
        at = next;
    }
    let checked = checks(&*stores.items, &id).await;
    assert_eq!(checked.unchanged_checks, 10);
    let observation = checked.observation.unwrap();
    assert_eq!(observation, json!(false), "{observation}");
    assert_eq!(stores.items.get(&id).await.unwrap().unwrap().revision, 1, "nothing written to the log");
    assert!(host.requests.locked().is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

/// A condition whose checks keep failing, as on a repository gh cannot see, wakes the ant once at its third failed
/// check in a row, saying why and how to drop it, a wake failing tried again at the next; the schedule kept in the
/// ant's home counts them for `ants doctor`.
#[cfg(unix)]
#[tokio::test]
async fn a_condition_failing_three_checks_in_a_row_wakes_the_ant_once_saying_why() {
    let root = ants_test_support::scratch_dir("scheduler-probe-failing");
    let why = "GraphQL: Could not resolve to a Repository with the name 'udp/solid-squid'. (repository)";
    script(&root, "gh", &format!("echo \"{why}\" >&2\nexit 1"));
    let (sense, stores) = setup().await;
    let condition =
        json!({"kind":"condition","condition":{"kind":"gh_pr","repo":"udp/solid-squid","number":7,"state":"merged"}});
    let id = create(&sense, condition).await;
    let host = Wakes::default();
    let home = root.join("home");
    let config = Settings {
        workdir: root.clone(),
        env: BTreeMap::from([("PATH".into(), root.to_str().unwrap().into())]),
        home: Some(home.clone()),
        ..settings()
    };
    let mut at = Utc::now();
    for _ in 0..2 {
        at = cycle(&sense, &*stores.items, &host, &config, at).await.unwrap().unwrap();
    }
    assert!(host.requests.locked().is_empty(), "two failed checks tell nothing yet");
    host.errors.locked().push_back(RpcError::unavailable("disconnected"));
    at = cycle(&sense, &*stores.items, &host, &config, at).await.unwrap().unwrap();
    at = cycle(&sense, &*stores.items, &host, &config, at).await.unwrap().unwrap();
    cycle(&sense, &*stores.items, &host, &config, at).await.unwrap();
    let requests = host.requests.locked().clone();
    assert_eq!(
        requests.len(),
        2,
        "the third check's wake failed, the fourth's went, the fifth sent none: {requests:?}"
    );
    assert_eq!(requests[0].id, requests[1].id, "one wake a streak, under one id");
    assert!(requests[1].id.starts_with(&format!("{id}:failing:")), "{}", requests[1].id);
    assert_eq!(requests[1].thread.as_ref().map(ants_proto::ThreadId::as_str), Some("scheduler-thread"));
    let text = &requests[1].text;
    assert!(text.starts_with("scheduled work\n\n") && text.contains("failed its last 4 checks"), "{text}");
    assert!(text.contains(&format!("gh answering the condition failed (exit status: 1): {why}")), "{text}");
    assert!(text.contains(&format!("sense_remind action=drop id={id}")), "{text}");
    let status = remind::checks::read_status(&home).unwrap().unwrap();
    assert_eq!((status.checks[0].failed_checks, status.checks[0].told), (5, true), "{status:?}");
    assert!(remind::pending_work(&*stores.items).await.unwrap().is_empty(), "nothing fired");
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn stopping_or_dropping_the_scheduler_cancels_the_probe_and_its_child_process() {
    cancels_probe(true).await;
    cancels_probe(false).await;
}

#[cfg(unix)]
async fn cancels_probe(explicit_stop: bool) {
    let root = ants_test_support::scratch_dir("scheduler-probe-stop");
    // The probe and its child hold the FIFO open to write: it ends once both are gone.
    script(&root, "probe", "exec 3> alive\nsleep 300 &\necho started >&3\nwait");
    let alive = fifo(&root, "alive");
    let (sense, stores) = setup().await;
    let id = create(&sense, json!({"kind":"condition","condition":{"kind":"command","command":"exec ./probe"}})).await;
    let host = Arc::new(Wakes::default());
    let scheduler =
        start(sense, host.clone(), Settings { workdir: root.clone(), allow: vec!["execute:*".into()], ..settings() });
    heard(&alive, "the probe to start").await;
    // Read to its end by a thread of its own, as readiness does not tell a FIFO's end on every platform and a read
    // blocking the runtime's pool would hold it up past a failure: it ends as the probe and its child are gone. Opened
    // while the probe holds it to write, so that the open does not wait for a writer.
    let mut ended = std::fs::File::open(root.join("alive")).unwrap();
    let (gone, stopped) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        use std::io::Read as _;
        while ended.read(&mut [0; 16]).is_ok_and(|read| read > 0) {}
        let _ = gone.send(());
    });
    drop(alive);
    if explicit_stop {
        scheduler.stop().await;
    } else {
        drop(scheduler);
    }
    tokio::time::timeout(PROBE_BOUND, stopped).await.expect("probe process stopped").unwrap();
    assert!(host.requests.locked().is_empty());
    assert!(remind::pending_work(&*stores.items).await.unwrap().is_empty());
    let reserved = checks(&*stores.items, &id).await;
    assert!(reserved.next_due > Utc::now(), "the reservation survives the interruption");
    std::fs::remove_dir_all(root).unwrap();
}
