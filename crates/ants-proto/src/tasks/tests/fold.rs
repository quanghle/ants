//! The fold of a task's events: each change of its state, the fence of an attempt settled from its record's sequence,
//! at most one live attempt, a change under an attempt no longer live refused, and records read under their own key.

use super::*;

fn created(id: &str, by: &str, assignee: Option<Assignee>) -> TaskEvent {
    let draft = TaskDraft { assignee, ..TaskDraft::new("Port the tabs", 1) };
    event(id, by, 1, TaskChange::Created { draft })
}

fn started(ant: &str, minute: u32) -> TaskEvent {
    event(
        "sq-a",
        ant,
        minute,
        TaskChange::AttemptStarted {
            ant: p(ant),
            thread: thread(),
            machine: machine(),
            trails: Default::default(),
            channel: None,
        },
    )
}

fn fenced(mut event: TaskEvent, fence: u64) -> TaskEvent {
    event.fence = Some(fence);
    event
}

#[test]
fn a_task_whose_result_pull_request_recorded_no_merge_has_it_unlanded() {
    let pull = |url: &str, merged| Link::PullRequest { url: url.into(), number: None, merged };
    let merge = Some(MergedPull { head: None, merge: Some("f00dcafe".into()) });
    let mut task = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    assert_eq!(task.unlanded_result(), None, "no pull request linked");
    task.links.push(Link::Reference { label: "Design".into(), url: "https://example.com/d".into() });
    assert_eq!(task.unlanded_result(), None, "a reference is no result");
    task.links.push(pull("https://x/o/r/pulls/1", None));
    task.links.push(pull("https://x/o/r/pulls/2", None));
    assert_eq!(task.unlanded_result(), Some("https://x/o/r/pulls/2"), "the latest");
    task.links.push(pull("https://x/o/r/pulls/3", Some(MergedPull::default())));
    assert_eq!(task.unlanded_result(), Some("https://x/o/r/pulls/3"), "a merge told no commit records none");
    task.links.pop();
    task.links.push(pull("https://x/o/r/pulls/3", merge));
    assert_eq!(task.unlanded_result(), None, "the latest landed: it carried the commits of the earlier ones");
    task.links.push(pull("https://x/o/r/pulls/5", None));
    assert_eq!(task.unlanded_result(), Some("https://x/o/r/pulls/5"), "a follow-up pull request after a merge");
    for kind in [TaskKind::Review, TaskKind::Decision] {
        let mut task = task.clone();
        task.links = vec![pull("https://x/o/r/pulls/4", None)];
        task.kind = kind;
        assert_eq!(task.unlanded_result(), None, "{kind:?} is carried by no pull request");
    }
}

#[test]
fn an_override_names_the_pull_request_and_keeps_within_the_reason_s_limit() {
    let said = override_reason("https://x/o/r/pulls/2", "  carried by #3 ");
    assert_eq!(said, "override: result pull request https://x/o/r/pulls/2 not landed; carried by #3");
    let long = override_reason("https://x/o/r/pulls/2", &"x".repeat(3 * MAX_TASK_REASON));
    assert_eq!(long.chars().count(), MAX_TASK_REASON);
    assert!(long.starts_with("override: ") && long.ends_with('\u{2026}'));
}

#[test]
fn named_references_are_unique_by_exact_url_and_removal_leaves_other_links() {
    let url = "https://example.com/design?version=1#notes";
    let add = |label, url: &str| {
        event("sq-a", "dev-a", 2, TaskChange::Linked { link: Link::Reference { label, url: url.into() } })
    };
    let pr = Link::PullRequest { url: url.into(), number: None, merged: None };
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    let open = Task::apply(Some(&open), &event("sq-a", "dev-a", 2, TaskChange::Linked { link: pr.clone() })).unwrap();
    let linked = Task::apply(Some(&open), &add("Design draft".into(), url)).unwrap();
    assert!(matches!(
        &linked.links[1],
        Link::Reference { label, url: kept } if label == "Design draft" && kept == url
    ));
    assert!(Task::apply(Some(&linked), &add("Same target".into(), url)).is_err());
    let another = "https://example.com/design?version=2#notes";
    let both = Task::apply(Some(&linked), &add("Design draft".into(), another)).unwrap();
    let remove = event("sq-a", "dev-a", 3, TaskChange::ReferenceRemoved { url: url.into() });
    let removed = Task::apply(Some(&both), &remove).unwrap();
    assert_eq!(removed.links, [pr, Link::Reference { label: "Design draft".into(), url: another.into() }]);
    assert!(Task::apply(Some(&removed), &remove).is_err());
}

#[test]
fn a_merge_is_recorded_on_the_pull_request_s_link_not_beside_it() {
    let url = "https://dev.example/o/r/pulls/7";
    let pull = |merged| Link::PullRequest { url: url.into(), number: Some(7), merged };
    let merge = MergedPull { head: Some("ba5eba11".into()), merge: Some("f00dcafe".into()) };
    let link = |link: Link| event("sq-a", "dev-a", 2, TaskChange::Linked { link });
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    let linked = Task::apply(Some(&open), &link(pull(None))).unwrap();
    assert!(Task::apply(Some(&linked), &link(pull(None))).is_err(), "linked already");

    let merged = Task::apply(Some(&linked), &link(pull(Some(merge.clone())))).unwrap();
    assert_eq!(merged.links, [pull(Some(merge.clone()))], "recorded on the link");
    assert!(Task::apply(Some(&merged), &link(pull(Some(merge.clone())))).is_err(), "recorded already");
    assert!(Task::apply(Some(&merged), &link(pull(None))).is_err(), "the link, merged, covers the one without");
    let later = MergedPull { head: None, merge: merge.merge.clone() };
    let changed = Task::apply(Some(&merged), &link(pull(Some(later.clone())))).unwrap();
    assert_eq!(changed.links, [pull(Some(later))], "a record told again replaces the last");

    let bare = Task::apply(Some(&open), &link(pull(Some(merge.clone())))).unwrap();
    assert_eq!(bare.links, [pull(Some(merge.clone()))], "linked merged at once");
    let other = Link::PullRequest { url: url.into(), number: None, merged: Some(MergedPull::default()) };
    assert!(other.covers(&other) && !pull(None).covers(&other) && !other.covers(&pull(None)));
    assert!(pull(None).records(&pull(Some(merge))), "a merge records on the same pull request");
    assert!(!pull(None).records(&pull(None)) && !pull(None).records(&other), "a merge, and of the same number");
}

#[test]
fn a_merged_pull_request_names_its_commits_in_hex() {
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    let with = |head: Option<&str>, merge: Option<&str>| {
        let merged = MergedPull { head: head.map(str::to_owned), merge: merge.map(str::to_owned) };
        let link = Link::PullRequest { url: "https://x/o/r/pulls/7".into(), number: None, merged: Some(merged) };
        Task::apply(Some(&open), &event("sq-a", "dev-a", 2, TaskChange::Linked { link }))
    };
    assert!(with(Some("ba5eba11"), None).is_ok() && with(None, Some("F00D")).is_ok() && with(None, None).is_ok());
    assert!(with(Some(&"a".repeat(64)), None).is_ok());
    for odd in ["", "xyz", "abc def", &"a".repeat(65)] {
        assert!(matches!(with(Some(odd), None), Err(TaskRefusal::Invalid { .. })), "head {odd:?}");
        assert!(matches!(with(None, Some(odd)), Err(TaskRefusal::Invalid { .. })), "merge {odd:?}");
    }
}

#[test]
fn a_pull_request_link_reads_with_and_without_its_merge() {
    let plain = r#"{"kind":"pull_request","url":"https://x/o/r/pulls/7","number":7}"#;
    let read: Link = serde_json::from_str(plain).unwrap();
    let url = "https://x/o/r/pulls/7";
    assert_eq!(read, Link::PullRequest { url: url.into(), number: Some(7), merged: None });
    assert_eq!(serde_json::to_string(&read).unwrap(), plain, "none is not written");
    let with = r#"{"kind":"pull_request","url":"https://x/o/r/pulls/7","merged":{"merge":"f00d"}}"#;
    let merged = MergedPull { head: None, merge: Some("f00d".into()) };
    let read: Link = serde_json::from_str(with).unwrap();
    assert_eq!(read, Link::PullRequest { url: url.into(), number: None, merged: Some(merged) });
    assert_eq!(serde_json::to_string(&read).unwrap(), with);
}

#[test]
fn only_named_absolute_https_references_without_credentials_are_kept() {
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    for (label, url) in [
        ("", "https://example.com"),
        ("two\nlines", "https://example.com"),
        ("Design", "http://example.com/design"),
        ("Design", "javascript:void(0)"),
        ("Design", "/docs/design"),
        ("Design", "https:///docs/design"),
        ("Design", "https://user:pass@example.com"),
        ("Design", "https://example.com:invalid-port"),
        ("Design", "https://example.com/with spaces"),
    ] {
        let link = Link::Reference { label: label.into(), url: url.into() };
        let change = event("sq-a", "dev-a", 2, TaskChange::Linked { link });
        assert!(matches!(Task::apply(Some(&open), &change), Err(TaskRefusal::Invalid { .. })), "{label:?}, {url}");
    }
}

#[test]
fn an_attempt_waits_wakes_and_closes_the_task_its_fence_the_sequence_of_its_start() {
    let wait = WaitSpec { kind: WaitKind::PullRequest, on: Some("https://x/pulls/7".to_owned()), deadline: at(50) };
    let events = [
        created("sq-a", "dev-a", None),
        started("dev-b", 2),
        fenced(event("sq-a", "dev-b", 3, TaskChange::WaitSet { wait }), 12),
        fenced(event("sq-a", "dev-b", 4, TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None }), 12),
        fenced(event("sq-a", "dev-b", 4, TaskChange::AttemptTrailRun { run: run(1) }), 12),
        fenced(
            event(
                "sq-a",
                "dev-b",
                5,
                TaskChange::Closed { resolution: Resolution::Done, reason: "merged".into(), verdict: None },
            ),
            12,
        ),
    ];
    let seqs = [10, 12, 13, 15, 17, 20];
    let after = |n: usize| Task::fold(seqs.into_iter().zip(&events).take(n)).unwrap().unwrap();

    let open = after(1);
    assert_eq!((open.state, open.assignee.clone(), open.created_by), (TaskState::Open, None, p("dev-a")));
    let active = after(2);
    assert_eq!(active.state, TaskState::Active);
    assert_eq!(active.assignee, Some(ant("dev-b")), "pulled from the pool, the task is the ant's");
    assert_eq!(active.thread_for(&ant("dev-b")), Some(&thread()));
    assert_eq!(active.live_attempt().map(|a| a.fence), Some(12), "the fence is the start's sequence");
    assert_eq!(active.attempts, 1);
    let waiting = after(3);
    assert_eq!(waiting.state, TaskState::Waiting);
    assert!(waiting.live_attempt().is_some(), "a wait keeps the attempt live");
    assert!(waiting.wait.as_ref().is_some_and(|w| w.is_armed() && w.fence == 12));
    let woken = after(4);
    assert_eq!(woken.state, TaskState::Active);
    assert!(woken.wait.as_ref().is_some_and(|w| w.fired.as_ref().map(|f| f.outcome) == Some(WaitOutcome::Fired)));
    assert_eq!(after(5).live_attempt().unwrap().trail_runs, vec![run(1)], "the run is linked to the live attempt");
    let done = after(6);
    assert_eq!((done.state, done.reason.as_deref()), (TaskState::Done, Some("merged")));
    let ending = done.attempt.as_ref().and_then(|a| a.ended.as_ref()).unwrap();
    assert_eq!((ending.end, ending.at), (AttemptEnd::Done, at(5)));
    assert_eq!(done.updated_at, at(5));
}

#[test]
fn a_wait_set_on_a_waiting_task_replaces_the_armed_one_and_a_refused_one_leaves_it() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 12;
    let set = |fence: u64, minute: u32, kind: WaitKind, on: Option<&str>| {
        let wait = WaitSpec { kind, on: on.map(str::to_owned), deadline: at(40) };
        fenced(event("sq-a", "dev-b", minute, TaskChange::WaitSet { wait }), fence)
    };
    let waiting = Task::apply(Some(&active), &set(12, 3, WaitKind::Time, None)).unwrap();
    let replaced = Task::apply(Some(&waiting), &set(12, 4, WaitKind::Review, None)).unwrap();
    assert_eq!((replaced.state, replaced.attempts), (TaskState::Waiting, 1));
    let wait = replaced.wait.as_ref().unwrap();
    assert_eq!((wait.kind, wait.set_at, wait.fence, wait.is_armed()), (WaitKind::Review, at(4), 12, true));
    assert!(replaced.live_attempt().is_some());

    let stale = Task::apply(Some(&waiting), &set(11, 4, WaitKind::Review, None));
    assert!(matches!(stale, Err(TaskRefusal::Stale { .. })), "{stale:?}");
    let past = Task::apply(Some(&waiting), &set(12, 40, WaitKind::Review, None));
    assert!(matches!(past, Err(TaskRefusal::Invalid { .. })), "{past:?}");
    assert!(Task::apply(Some(&open), &set(12, 4, WaitKind::Review, None)).is_err(), "no live attempt");
}

#[test]
fn a_record_of_a_start_settles_its_fence_on_reading() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let start = started("dev-b", 2);
    let record = TaskRecord { task: Task::apply(Some(&open), &start).unwrap(), event: start };
    assert_eq!(record.task.attempt.as_ref().unwrap().fence, 0, "the record cannot hold its own sequence");
    let bytes = serde_json::to_vec(&record).unwrap();
    let read = TaskRecord::read(&bytes, "sq.a", 41).unwrap();
    assert_eq!(read.task.live_attempt().unwrap().fence, 41);
    // A later record holds the fence the keeper wrote it with, and keeps it.
    let branch = TaskChange::AttemptBranch { branch: Branch { name: "tabs".into(), unpushed: true } };
    let next = fenced(event("sq-a", "dev-b", 3, branch), 41);
    let later = TaskRecord { task: Task::apply(Some(&read.task), &next).unwrap(), event: next };
    let bytes = serde_json::to_vec(&later).unwrap();
    let read = TaskRecord::read(&bytes, "sq.a", 52).unwrap();
    assert_eq!(read.task.live_attempt().unwrap().fence, 41);
    assert_eq!(read.task.live_attempt().unwrap().branch.as_ref().map(|b| b.unpushed), Some(true));
    let foreign = TaskRecord::read(&bytes, "sq.b", 52).unwrap_err();
    assert!(matches!(foreign, TaskRefusal::Unreadable { key, .. } if key == "sq.b"), "a record under another key");
    assert!(matches!(TaskRecord::read(b"{}", "sq.a", 1), Err(TaskRefusal::Unreadable { .. })));
}

#[test]
fn a_task_has_one_live_attempt_and_a_change_under_another_is_stale() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 12;
    assert_eq!(
        Task::apply(Some(&active), &started("dev-b", 3)),
        Err(TaskRefusal::LiveAttempt { task: tid("sq-a"), fence: 12 })
    );
    let note = TaskChange::Noted { note: "still here".into() };
    assert_eq!(
        Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, note.clone()), 11)),
        Err(TaskRefusal::Stale { task: tid("sq-a"), fence: 11, live: Some(12) })
    );
    assert!(Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, note.clone()), 12)).is_ok());
    let branch = TaskChange::AttemptBranch { branch: Branch { name: "tabs".into(), unpushed: false } };
    assert!(
        matches!(Task::apply(Some(&active), &event("sq-a", "dev-b", 3, branch)), Err(TaskRefusal::Invalid { .. })),
        "a change of the attempt names its fence"
    );
    let released = TaskChange::Released { reason: "blocked on a decision".into(), to: None };
    let open_again = Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 4, released), 12)).unwrap();
    assert_eq!(open_again.attempt.as_ref().unwrap().ended.as_ref().map(|e| e.end), Some(AttemptEnd::Released));
    assert_eq!((open_again.state, open_again.assignee.clone()), (TaskState::Open, None));
    assert_eq!(
        Task::apply(Some(&open_again), &fenced(event("sq-a", "dev-b", 5, note), 12)),
        Err(TaskRefusal::Stale { task: tid("sq-a"), fence: 12, live: None }),
        "the attempt ended"
    );
}

#[test]
fn a_lost_attempt_reopens_the_task_with_its_assignee_and_counts_a_miss() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 12;
    let lost = Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, TaskChange::AttemptLost), 12)).unwrap();
    assert_eq!((lost.state, lost.assignee.clone(), lost.misses), (TaskState::Open, Some(ant("dev-b")), 1));
    assert_eq!(lost.attempt.as_ref().unwrap().ended.as_ref().map(|e| e.end), Some(AttemptEnd::Lost));
    let mut again = Task::apply(Some(&lost), &started("dev-b", 4)).unwrap();
    assert_eq!((again.attempts, again.threads.len()), (2, 1), "the same thread, one entry");
    again.attempt.as_mut().unwrap().fence = 20;
    let stalled = TaskChange::Stalled { reason: "no declaration twice".into() };
    let stalled = Task::apply(Some(&again), &event("sq-a", "lead", 5, stalled)).unwrap();
    assert_eq!((stalled.state, stalled.misses), (TaskState::Stalled, 2));
    let closed = TaskChange::Closed { resolution: Resolution::Failed, reason: "cannot be done".into(), verdict: None };
    let failed = Task::apply(Some(&stalled), &event("sq-a", "alice", 6, closed)).unwrap();
    let reopened =
        Task::apply(Some(&failed), &event("sq-a", "alice", 7, TaskChange::Reopened { reason: None })).unwrap();
    assert_eq!((reopened.state, reopened.misses), (TaskState::Open, 0), "misses start over");
}

#[test]
fn a_new_thread_records_the_channel_it_starts_in_and_a_thread_kept_keeps_its_own() {
    let ops: ChannelId = "ops".parse().unwrap();
    let start = |ant: &str, minute, thread: ThreadId, channel: Option<&ChannelId>| {
        let change = TaskChange::AttemptStarted {
            ant: p(ant),
            thread,
            machine: machine(),
            trails: Default::default(),
            channel: channel.cloned(),
        };
        event("sq-a", ant, minute, change)
    };
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let mut active = Task::apply(Some(&open), &start("dev-b", 2, thread(), Some(&ops))).unwrap();
    assert_eq!(active.thread_channel(&thread()), Some(&ops));
    active.attempt.as_mut().unwrap().fence = 12;
    let lost = Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, TaskChange::AttemptLost), 12)).unwrap();
    let again = Task::apply(Some(&lost), &start("dev-b", 4, thread(), None)).unwrap();
    assert_eq!(again.thread_channel(&thread()), Some(&ops), "the thread keeps the channel it started in");

    let other: ThreadId = "019a7d2c-0000-7000-8000-000000000002".parse().unwrap();
    let mut active = again;
    active.attempt.as_mut().unwrap().fence = 20;
    let released = TaskChange::Released { reason: "over to dev-c".into(), to: Some(ant("dev-c")) };
    let released = Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 5, released), 20)).unwrap();
    let elsewhere = Task::apply(Some(&released), &start("dev-c", 6, other.clone(), None)).unwrap();
    assert_eq!(elsewhere.thread_channel(&other), None, "a thread started in no channel");
    assert_eq!(elsewhere.thread_channel(&thread()), Some(&ops));
}

#[test]
fn each_change_takes_only_the_states_it_is_for() {
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    assert_eq!(
        Task::apply(Some(&open), &created("sq-a", "dev-a", None)),
        Err(TaskRefusal::TaskExists { task: tid("sq-a") })
    );
    assert_eq!(
        Task::apply(None, &event("sq-a", "dev-a", 1, TaskChange::Undeferred)),
        Err(TaskRefusal::NoSuchTask { task: tid("sq-a") })
    );
    let wrong = |task: &Task, change: TaskChange| {
        matches!(Task::apply(Some(task), &event("sq-a", "alice", 9, change)), Err(TaskRefusal::WrongState { .. }))
    };
    assert!(wrong(&open, TaskChange::Undeferred));
    assert!(wrong(&open, TaskChange::Reopened { reason: None }));
    let fire =
        fenced(event("sq-a", "dev-b", 9, TaskChange::WaitFired { outcome: WaitOutcome::Deadline, output: None }), 1);
    assert!(matches!(Task::apply(Some(&open), &fire), Err(TaskRefusal::Stale { .. })));
    let deferred =
        Task::apply(Some(&open), &event("sq-a", "alice", 2, TaskChange::Deferred { until: at(30) })).unwrap();
    assert_eq!((deferred.state, deferred.defer_until), (TaskState::Deferred, Some(at(30))));
    assert!(wrong(
        &deferred,
        TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread: thread(),
            machine: machine(),
            trails: Default::default(),
            channel: None,
        }
    ));
    let early = event(
        "sq-a",
        "dev-b",
        31,
        TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread: thread(),
            machine: machine(),
            trails: Default::default(),
            channel: None,
        },
    );
    assert!(Task::apply(Some(&deferred), &early).is_ok(), "its time came");
    let past = event("sq-a", "alice", 3, TaskChange::Deferred { until: at(3) });
    assert!(matches!(Task::apply(Some(&open), &past), Err(TaskRefusal::Invalid { .. })));
    let human = Task::apply(
        Some(&open),
        &event("sq-a", "alice", 2, TaskChange::Assigned { to: Some(Assignee::Human { human: p("alice") }) }),
    )
    .unwrap();
    assert!(wrong(
        &human,
        TaskChange::AttemptStarted {
            ant: p("dev-b"),
            thread: thread(),
            machine: machine(),
            trails: Default::default(),
            channel: None,
        }
    ));
    let done = TaskChange::Closed { resolution: Resolution::Done, reason: "done".into(), verdict: None };
    let done = Task::apply(Some(&open), &event("sq-a", "alice", 2, done)).unwrap();
    assert!(wrong(&done, TaskChange::Assigned { to: Some(ant("dev-b")) }));
    assert!(wrong(&done, TaskChange::Stalled { reason: "x".into() }));
    let no_reason = TaskChange::Released { reason: " ".into(), to: None };
    assert!(matches!(
        Task::apply(Some(&open), &event("sq-a", "alice", 2, no_reason)),
        Err(TaskRefusal::Invalid { .. })
    ));
}

#[test]
fn a_reassignment_waits_for_the_live_attempt_to_end() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    let to_c = TaskChange::Assigned { to: Some(ant("dev-c")) };
    assert!(matches!(
        Task::apply(Some(&active), &event("sq-a", "alice", 3, to_c)),
        Err(TaskRefusal::WrongState { .. })
    ));
    assert!(
        Task::apply(Some(&active), &event("sq-a", "alice", 3, TaskChange::Assigned { to: Some(ant("dev-b")) })).is_ok()
    );
}

#[test]
fn fields_stay_in_bounds() {
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    let invalid = |change: TaskChange| {
        matches!(Task::apply(Some(&open), &event("sq-a", "alice", 2, change)), Err(TaskRefusal::Invalid { .. }))
    };
    let edit = |title: &str| TaskChange::Edited {
        title: Some(title.to_owned()),
        body: None,
        acceptance: None,
        kind: None,
        no_trail: None,
    };
    assert!(invalid(edit("")));
    assert!(invalid(edit("two\nlines")));
    assert!(invalid(edit(&"x".repeat(MAX_TASK_TITLE + 1))));
    assert!(!invalid(edit(&"x".repeat(MAX_TASK_TITLE))));
    assert!(invalid(TaskChange::Edited { title: None, body: None, acceptance: None, kind: None, no_trail: None }));
    assert!(invalid(TaskChange::Prioritized { priority: 5 }));
    assert!(invalid(TaskChange::AreaSet { area: Some("Rust".into()) }));
    assert!(invalid(TaskChange::DependencyAdded { dep: Dependency { kind: DepKind::Blocks, on: tid("sq-a") } }));
    let dep = Dependency { kind: DepKind::Blocks, on: tid("sq-b") };
    let with =
        Task::apply(Some(&open), &event("sq-a", "alice", 2, TaskChange::DependencyAdded { dep: dep.clone() })).unwrap();
    let related = TaskChange::DependencyAdded { dep: Dependency { kind: DepKind::Related, on: tid("sq-b") } };
    assert!(matches!(Task::apply(Some(&with), &event("sq-a", "alice", 3, related)), Err(TaskRefusal::Invalid { .. })));
    let without = Task::apply(Some(&with), &event("sq-a", "alice", 3, TaskChange::DependencyRemoved { dep })).unwrap();
    assert!(without.deps.is_empty());
    let wait = WaitSpec { kind: WaitKind::Time, on: Some("noon".into()), deadline: at(50) };
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 7;
    let set = |wait: WaitSpec| {
        Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, TaskChange::WaitSet { wait }), 7))
    };
    assert!(matches!(set(wait.clone()), Err(TaskRefusal::Invalid { .. })), "a time names nothing");
    assert!(set(WaitSpec { on: None, ..wait }).is_ok());
    assert!(matches!(
        set(WaitSpec { kind: WaitKind::Task, on: Some("nope".into()), ..wait }),
        Err(TaskRefusal::Invalid { .. })
    ));
    assert!(set(WaitSpec { kind: WaitKind::Task, on: Some("sq-b".into()), ..wait }).is_ok());
    assert!(matches!(set(WaitSpec { deadline: at(3), on: None, ..wait }), Err(TaskRefusal::Invalid { .. })));
}
