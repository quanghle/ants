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
            focus_seq: None,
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
fn named_references_are_unique_by_exact_url_and_removal_leaves_other_links_then_takes_an_unmerged_pull_request() {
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
    // With no reference of the URL left, the pull request link of it goes, as one linked by mistake.
    let unlinked = Task::apply(Some(&removed), &remove).unwrap();
    assert_eq!(unlinked.links, [Link::Reference { label: "Design draft".into(), url: another.into() }]);
    assert!(Task::apply(Some(&unlinked), &remove).is_err());
    let merged = Link::PullRequest { url: url.into(), number: None, merged: Some(MergedPull::default()) };
    let landed = Task::apply(Some(&open), &event("sq-a", "dev-a", 2, TaskChange::Linked { link: merged })).unwrap();
    assert!(Task::apply(Some(&landed), &remove).is_err(), "a merge recorded stays");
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
fn a_pull_request_link_is_replaced_where_it_stands_by_one_of_the_same_number() {
    let pull = |url: &str, number| Link::PullRequest { url: url.into(), number, merged: None };
    let page = pull("https://dev.example/o/r/pulls/7", Some(7));
    let stored = Link::PullRequest {
        url: "https://dev.example/o/r#7".into(),
        number: Some(7),
        merged: Some(MergedPull { head: Some("ba5eba11".into()), merge: None }),
    };
    let other = pull("https://dev.example/o/r#8", Some(8));
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    let mut linked = open;
    for link in [page.clone(), other.clone(), Link::Branch { name: "nav/tabs".into() }] {
        linked = Task::apply(Some(&linked), &event("sq-a", "dev-a", 2, TaskChange::Linked { link })).unwrap();
    }
    let replace = |task: &Task, from: &Link, to: &Link| {
        let change = TaskChange::LinkReplaced { from: from.clone(), to: to.clone() };
        Task::apply(Some(task), &event("sq-a", "keeper", 3, change))
    };
    let replaced = replace(&linked, &page, &stored).unwrap();
    assert_eq!(replaced.links, [stored.clone(), other, Link::Branch { name: "nav/tabs".into() }], "in place");

    let refused = |result: Result<Task, TaskRefusal>| matches!(result, Err(TaskRefusal::Invalid { .. }));
    assert!(refused(replace(&replaced, &page, &stored)), "the task no longer has the link replaced");
    assert!(refused(replace(&linked, &pull("https://dev.example/o/r/pulls/7", None), &stored)), "only the link equal");
    let twin = Task::apply(Some(&linked), &event("sq-a", "dev-a", 2, TaskChange::Linked { link: stored.clone() }));
    assert!(refused(replace(&twin.unwrap(), &page, &stored)), "another link holds it already");
    assert!(refused(replace(&linked, &page, &pull("https://dev.example/o/r#8", Some(8)))), "of another number");
    assert!(refused(replace(&linked, &page, &Link::Branch { name: "nav/7".into() })), "by a pull request only");
    let branch = Link::Branch { name: "nav/tabs".into() };
    assert!(refused(replace(&linked, &branch, &stored)), "a pull request only");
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
    let wait = WaitSpec {
        review_target: None,
        kind: WaitKind::PullRequest,
        on: Some("https://x/pulls/7".to_owned()),
        deadline: at(50),
    };
    let events = [
        created("sq-a", "dev-a", None),
        started("dev-b", 2),
        fenced(event("sq-a", "dev-b", 3, TaskChange::WaitSet { wait }), 12),
        fenced(
            event(
                "sq-a",
                "dev-b",
                4,
                TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None },
            ),
            12,
        ),
        fenced(event("sq-a", "dev-b", 4, TaskChange::AttemptTrailRun { run: run(1) }), 12),
        fenced(event("sq-a", "dev-b", 5, TaskChange::closed(Resolution::Done, "merged", None)), 12),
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
        let wait = WaitSpec { review_target: None, kind, on: on.map(str::to_owned), deadline: at(40) };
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
fn told_pull_request_blockers_follow_a_replacement_on_the_same_pull_and_attempt_only() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 12;
    let url = "https://github.com/o/r/pull/7";
    let set = |minute, on: &str| {
        let wait = WaitSpec { review_target: None, kind: WaitKind::PullRequest, on: Some(on.into()), deadline: at(50) };
        fenced(event("sq-a", "dev-b", minute, TaskChange::WaitSet { wait }), 12)
    };
    let marked = |minute, blockers: &[&str]| {
        fenced(
            event(
                "sq-a",
                "dev-b",
                minute,
                TaskChange::WaitMarked { blockers: blockers.iter().map(|s| (*s).to_owned()).collect() },
            ),
            12,
        )
    };
    let parked = Task::apply(Some(&active), &set(3, url)).unwrap();
    let marked = Task::apply(Some(&parked), &marked(4, &["checks failing: test"])).unwrap();
    let fired = fenced(
        event(
            "sq-a",
            "dev-b",
            5,
            TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: Some("told".into()), answered_by: None },
        ),
        12,
    );
    let fired = Task::apply(Some(&marked), &fired).unwrap();
    let replacement = Task::apply(Some(&fired), &set(6, "https://GitHub.com/O/R/pull/7/files")).unwrap();
    assert_eq!(replacement.wait.as_ref().unwrap().told_blockers, ["checks failing: test"]);
    assert!(
        Task::apply(Some(&replacement), &set(7, "https://github.com/o/r/pull/8"))
            .unwrap()
            .wait
            .unwrap()
            .told_blockers
            .is_empty()
    );
    let stale = fenced(event("sq-a", "dev-b", 8, TaskChange::WaitMarked { blockers: vec!["other".into()] }), 11);
    assert!(matches!(Task::apply(Some(&replacement), &stale), Err(TaskRefusal::Stale { .. })));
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
    let stalled = TaskChange::Stalled { reason: "no declaration twice".into(), focus_seq: None };
    let stalled = Task::apply(Some(&again), &event("sq-a", "lead", 5, stalled)).unwrap();
    assert_eq!((stalled.state, stalled.misses), (TaskState::Stalled, 2));
    let closed = TaskChange::closed(Resolution::Failed, "cannot be done", None);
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
            focus_seq: None,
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
    let fire = fenced(
        event(
            "sq-a",
            "dev-b",
            9,
            TaskChange::WaitFired { outcome: WaitOutcome::Deadline, output: None, answered_by: None },
        ),
        1,
    );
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
            focus_seq: None,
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
            focus_seq: None,
        },
    );
    assert!(Task::apply(Some(&deferred), &early).is_ok(), "its time came");
    let past = event("sq-a", "alice", 3, TaskChange::Deferred { until: at(3) });
    assert!(matches!(Task::apply(Some(&open), &past), Err(TaskRefusal::Invalid { .. })));
    let human = Task::apply(
        Some(&open),
        &event(
            "sq-a",
            "alice",
            2,
            TaskChange::Assigned { recoverable: false, to: Some(Assignee::Human { human: p("alice") }) },
        ),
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
            focus_seq: None,
        }
    ));
    let done = TaskChange::closed(Resolution::Done, "done", None);
    let done = Task::apply(Some(&open), &event("sq-a", "alice", 2, done)).unwrap();
    assert!(wrong(&done, TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) }));
    assert!(wrong(&done, TaskChange::Stalled { reason: "x".into(), focus_seq: None }));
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
    let to_c = TaskChange::Assigned { recoverable: false, to: Some(ant("dev-c")) };
    assert!(matches!(
        Task::apply(Some(&active), &event("sq-a", "alice", 3, to_c)),
        Err(TaskRefusal::WrongState { .. })
    ));
    assert!(
        Task::apply(
            Some(&active),
            &event("sq-a", "alice", 3, TaskChange::Assigned { recoverable: false, to: Some(ant("dev-b")) })
        )
        .is_ok()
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
    let wait = WaitSpec { review_target: None, kind: WaitKind::Time, on: Some("noon".into()), deadline: at(50) };
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 7;
    let set = |wait: WaitSpec| {
        Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, TaskChange::WaitSet { wait }), 7))
    };
    assert!(matches!(set(wait.clone()), Err(TaskRefusal::Invalid { .. })), "a time names nothing");
    assert!(set(WaitSpec { on: None, ..wait.clone() }).is_ok());
    assert!(matches!(
        set(WaitSpec { kind: WaitKind::Task, on: Some("nope".into()), ..wait.clone() }),
        Err(TaskRefusal::Invalid { .. })
    ));
    assert!(set(WaitSpec { kind: WaitKind::Task, on: Some("sq-b".into()), ..wait.clone() }).is_ok());
    assert!(matches!(set(WaitSpec { deadline: at(3), on: None, ..wait }), Err(TaskRefusal::Invalid { .. })));
}

#[test]
fn only_a_review_wait_can_store_a_review_target() {
    let open = Task::apply(None, &created("sq-a", "dev-a", None)).unwrap();
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 7;
    let target = "https://example.com/o/r#7";
    let set = |kind, target: &str| {
        let wait = WaitSpec { kind, on: None, deadline: at(40), review_target: Some(target.to_owned()) };
        Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, TaskChange::WaitSet { wait }), 7))
    };
    assert!(set(WaitKind::Review, target).is_ok());
    assert!(matches!(set(WaitKind::Review, ""), Err(TaskRefusal::Invalid { .. })));
    assert!(matches!(set(WaitKind::Time, target), Err(TaskRefusal::Invalid { .. })));
    let mut stored = set(WaitKind::Review, target).unwrap();
    stored.wait.as_mut().unwrap().kind = WaitKind::Time;
    assert!(stored.check().is_err());
}

fn parked_history(id: &str, owner: &str, number: u64, kind: WaitKind, on: &str) -> Vec<(u64, TaskEvent)> {
    let mut start = started(owner, 2);
    start.task = tid(id);
    let link =
        Link::PullRequest { url: format!("https://example.org/o/repo#{number}"), number: Some(number), merged: None };
    let wait = WaitSpec { review_target: None, kind, on: Some(on.into()), deadline: at(55) };
    let fence = number * 10;
    let events = [
        created(id, owner, None),
        start,
        event(id, owner, 3, TaskChange::Linked { link }),
        fenced(event(id, owner, 4, TaskChange::WaitSet { wait }), fence),
    ];
    (fence - 1..).zip(events).collect()
}

fn parked_result(id: &str, owner: &str, number: u64, kind: WaitKind, on: &str) -> Task {
    replay(&parked_history(id, owner, number, kind, on))
}

fn replay(history: &[(u64, TaskEvent)]) -> Task {
    Task::fold(history.iter().map(|(seq, event)| (*seq, event))).unwrap().unwrap()
}

#[test]
fn wait_cycle_delivery_keys_bound_the_canonical_path() {
    let ids = |count| (0..count).map(|index| format!("sq-{index:05}")).collect::<Vec<_>>();
    let cycle = |nodes: &[String]| {
        let tasks = nodes.iter().enumerate().map(|(index, id)| {
            let next = &nodes[(index + 1) % nodes.len()];
            parked_result(id, "dev-a", 200 + index as u64, WaitKind::Task, next)
        });
        let paths = TaskSet::new(tasks).wait_cycles(at(5));
        assert_eq!(paths.len(), 1);
        let path = paths[0].iter().map(TaskId::as_str).collect::<Vec<_>>().join("->");
        format!("wait_cycle:{path}")
    };
    let key = |canonical: &str| {
        BlockerReceiptKey::for_wait_cycle("sq".parse().unwrap(), p("dev-a"), 0, canonical, "episode".into())
    };

    let mut short = ids(23);
    let canonical = cycle(&short);
    assert_eq!(canonical.len(), 249);
    assert_eq!(key(&canonical).incident_id, canonical);
    short[1].push_str("abcdefg");
    let boundary = cycle(&short);
    assert_eq!(boundary.len(), 256);
    assert_eq!(key(&boundary).incident_id, boundary);
    short[1].push('h');
    let over = cycle(&short);
    assert_eq!(over.len(), 257);
    assert_eq!(key(&over).incident_id.len(), 82);
    assert!(key(&over).incident_id.starts_with("wait_cycle_sha256:"));

    let mut long = ids(24);
    let canonical = cycle(&long);
    assert_eq!(canonical.len(), 259);
    let original = key(&canonical);
    assert_eq!(
        original.incident_id,
        "wait_cycle_sha256:265acfabf348e012eabefc75de931a32500129d66ec4b9f206b907762e05cc62"
    );
    assert_eq!(original.episode_id, "episode");
    long.rotate_left(7);
    assert_eq!(cycle(&long), canonical);
    assert_eq!(key(&cycle(&long)), original);
    long.swap(5, 6);
    assert_ne!(key(&cycle(&long)), original);
}

#[test]
fn mixed_cycle_survives_replay_but_parallel_watches_do_not_block() {
    let pr = "https://example.org/o/repo#231";
    let a = parked_result("sq-n70.1", "dev-a", 231, WaitKind::Task, "sq-s0t");
    let b = parked_result("sq-s0t", "dev-b", 236, WaitKind::PullRequest, pr);
    let parent = task("sq-n70", "alice", 0, 1, None);
    assert_eq!(a.unlanded_result(), b.wait.as_ref().unwrap().on.as_deref());
    let set = TaskSet::new([a.clone(), b.clone(), parent.clone()]);
    assert_eq!(set.check_write(&b), Err(TaskRefusal::Cycle { path: vec![b.id.clone(), a.id.clone(), b.id.clone()] }));
    assert_eq!(set.cycle_through(&a), Some(vec![a.id.clone(), b.id.clone(), a.id.clone()]));
    let watch = parked_result("sq-n70.1", "dev-a", 231, WaitKind::PullRequest, pr);
    let control = TaskSet::new([watch, b.clone(), parent]);
    assert_eq!(control.check_write(&b), Ok(()));
    let mut x = a;
    let mut y = b;
    x.deps.push(Dependency { kind: DepKind::Blocks, on: y.id.clone() });
    y.deps.push(Dependency { kind: DepKind::Blocks, on: x.id.clone() });
    let hard = TaskSet::new([x, y.clone()]);
    assert!(matches!(hard.check_write(&y), Err(TaskRefusal::Cycle { .. })));
}

#[test]
fn mixed_cycle_needs_a_current_result_and_live_fence_across_boards() {
    let mut a = parked_result("sq-a", "dev-a", 231, WaitKind::Task, "ot-b");
    let mut b = task("ot-b", "alice", 1, 1, None);
    b.deps.push(Dependency { kind: DepKind::Blocks, on: tid("sq-c") });
    let c = parked_result("sq-c", "dev-c", 236, WaitKind::PullRequest, "https://example.org/o/repo#231");
    let mut set = TaskSet::new([b, c.clone()]);
    assert_eq!(set.cycle_through(&a), Some(vec![tid("sq-a"), tid("ot-b"), tid("sq-c"), tid("sq-a")]));
    set.insert(a.clone());
    for url in ["https://example.org/other/repo#231", "https://example.org/o/repo#232"] {
        let mut unrelated = c.clone();
        unrelated.wait.as_mut().unwrap().on = Some(url.into());
        assert_eq!(set.cycle_through(&unrelated), None);
    }
    let mut stale = a.clone();
    stale.wait.as_mut().unwrap().fence += 1;
    assert_eq!(set.cycle_through(&stale), None);
    stale = a.clone();
    stale.state = TaskState::Done;
    set.insert(stale);
    assert_eq!(set.cycle_through(&c), None);
    set.insert(a.clone());
    a.links.push(Link::PullRequest { url: "https://example.org/o/repo#237".into(), number: Some(237), merged: None });
    set.insert(a.clone());
    assert_eq!(set.cycle_through(&c), None);
    a.links.pop();
    let Link::PullRequest { merged, .. } = &mut a.links[0] else { panic!() };
    *merged = Some(MergedPull { head: Some("abc1234".into()), merge: None });
    set.insert(a);
    assert_eq!(set.cycle_through(&c), None);
}

#[test]
fn mixed_cycle_on_review_uses_only_the_current_round() {
    let a = parked_result("sq-a", "dev-a", 231, WaitKind::Review, "abc1234");
    let mut r = parked_result("sq-a.1", "dev-b", 236, WaitKind::PullRequest, "https://example.org/o/repo#231");
    r.kind = TaskKind::Review;
    r.review = Some(ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("abc1234".into()),
        round: at(4),
        pull_request: Some("https://example.org/o/repo#231".into()),
    });
    let set = TaskSet::new([a]);
    assert!(matches!(set.check_write(&r), Err(TaskRefusal::Cycle { .. })));
    r.review.as_mut().unwrap().round = at(3);
    assert!(matches!(set.check_write(&r), Err(TaskRefusal::Cycle { .. })));
    r.review.as_mut().unwrap().head = Some("def5678".into());
    assert_eq!(set.check_write(&r), Ok(()));
}

#[test]
fn proposed_review_target_at_the_same_head_uses_the_renewed_child_for_cycle_validation() {
    let a = "https://example.org/o/repo#231";
    let b = "https://example.org/o/repo#232";
    let mut parent = parked_result("sq-a", "dev-a", 231, WaitKind::Review, "abc1234");
    parent.wait.as_mut().unwrap().kind = WaitKind::Time;
    parent.wait.as_mut().unwrap().on = None;
    parent.links.push(Link::PullRequest { url: b.into(), number: Some(232), merged: None });
    let mut child = parked_result("sq-a.1", "dev-b", 236, WaitKind::Task, "sq-a");
    child.kind = TaskKind::Review;
    child.review = Some(ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("abc1234".into()),
        round: at(4),
        pull_request: Some(a.into()),
    });
    let set = TaskSet::new([parent.clone(), child.clone()]);
    assert!(set.live_cycle_through(&parent, at(5)).is_none());
    let mut renewed = child.clone();
    renewed.review.as_mut().unwrap().pull_request = Some(b.into());
    parent.wait.as_mut().unwrap().kind = WaitKind::Review;
    parent.wait.as_mut().unwrap().on = Some("abc1234".into());
    parent.updated_at = at(6);
    assert_eq!(
        set.check_review_round(&parent, &[renewed]),
        Err(TaskRefusal::Cycle { path: vec![parent.id.clone(), child.id, parent.id] })
    );
}

#[test]
fn mixed_cycle_recognizes_only_pages_of_the_announced_forge() {
    let mut a = parked_result("sq-a", "dev-a", 231, WaitKind::Task, "ot-b");
    let Link::PullRequest { url, .. } = &mut a.links[0] else { panic!() };
    *url = "https://example.org/o/repo/pulls/231".into();
    let b = parked_result("ot-b", "dev-b", 236, WaitKind::PullRequest, "https://example.org/o/repo#231");
    let mut set = TaskSet::new([a.clone(), b.clone()]);
    assert_eq!(set.check_write(&b), Ok(()));
    set.set_forge(Some("https://other.org"));
    assert!(set.wait_cycles(at(5)).is_empty());
    set.set_forge(Some("https://example.org"));
    let path = vec![b.id.clone(), a.id.clone(), b.id.clone()];
    assert_eq!(set.check_write(&b), Err(TaskRefusal::Cycle { path: path.clone() }));
    assert_eq!(set.wait_cycles(at(5)), vec![path]);
    assert!(set.wait_cycles(at(55)).is_empty());
    set.set_forge(None);
    assert!(set.wait_cycles(at(5)).is_empty());
    set.set_forge(Some("https://example.org"));
    a.links.clear();
    set.insert(a);
    assert!(set.wait_cycles(at(5)).is_empty());
}

#[test]
fn mixed_cycle_after_release_keeps_the_review_child_that_blocks_readiness() {
    let a = parked_result("sq-a", "dev-a", 231, WaitKind::Review, "abc1234");
    let release = TaskChange::Released { reason: "hand over".into(), to: None };
    let open = Task::apply(Some(&a), &fenced(event("sq-a", "dev-a", 5, release), 2310)).unwrap();
    let mut r = parked_result("sq-a.1", "dev-b", 236, WaitKind::Task, "sq-a");
    r.kind = TaskKind::Review;
    r.review = Some(ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("abc1234".into()),
        round: at(4),
        pull_request: None,
    });
    let set = TaskSet::new([open.clone(), r.clone()]);
    assert!(set.why(&open, at(6)).contains(&NotReady::OpenChild { task: r.id.clone(), state: TaskState::Waiting }));
    assert_eq!(
        set.check_write(&r),
        Err(TaskRefusal::Cycle { path: vec![r.id.clone(), open.id.clone(), r.id.clone()] })
    );
    assert_eq!(set.wait_cycles(at(6)), vec![vec![open.id.clone(), r.id, open.id]]);
}

#[test]
fn mixed_cycle_uses_pull_identity_for_github_and_forgejo_pages() {
    for (result, page) in [
        ("https://github.com/o/r/pull/231", "https://www.GitHub.com/o/r/pull/231"),
        ("https://forge.example/o/r/pulls/231", "https://FORGE.example/o/r/pulls/231"),
    ] {
        let mut a = parked_result("sq-a", "dev-a", 231, WaitKind::Task, "ot-b");
        let Link::PullRequest { url, .. } = &mut a.links[0] else { panic!() };
        *url = result.into();
        let mut set = TaskSet::new([a]);
        for suffix in ["/files", "#discussion", "?w=1"] {
            let b = parked_result("ot-b", "dev-b", 236, WaitKind::PullRequest, &format!("{page}{suffix}"));
            assert!(matches!(set.check_write(&b), Err(TaskRefusal::Cycle { .. })));
            set.insert(b);
            assert_eq!(set.wait_cycles(at(5)), vec![vec![tid("ot-b"), tid("sq-a"), tid("ot-b")]]);
        }
        for other in [
            page.replace("/o/r/", "/o/other/"),
            page.replace("https:", "http:"),
            "https://another.example/o/r/pulls/231".into(),
        ] {
            let b = parked_result("ot-b", "dev-b", 236, WaitKind::PullRequest, &other);
            assert_eq!(set.check_write(&b), Ok(()));
            set.insert(b);
            assert!(set.wait_cycles(at(5)).is_empty());
        }
    }
}

fn cycle_histories() -> [Vec<(u64, TaskEvent)>; 3] {
    let dep = Dependency { on: tid("sq-c"), kind: DepKind::Blocks };
    [
        parked_history("sq-a", "dev-a", 231, WaitKind::Task, "ot-b"),
        vec![(1, created("ot-b", "alice", None)), (10, event("ot-b", "alice", 2, TaskChange::DependencyAdded { dep }))],
        parked_history("sq-c", "dev-c", 236, WaitKind::PullRequest, "https://example.org/o/repo#231"),
    ]
}

fn evidence(set: &TaskSet, now: u32, histories: &[Vec<(u64, TaskEvent)>]) -> Vec<WaitCycle> {
    set.wait_cycle_evidence(at(now), |id| {
        histories.iter().find(|history| history.first().is_some_and(|(_, e)| &e.task == id)).map(Vec::as_slice)
    })
}

#[test]
fn wait_cycle_evidence_attributes_the_selected_cross_board_edges() {
    let mut histories = cycle_histories();
    let dep = Dependency { on: tid("ot-b"), kind: DepKind::Blocks };
    histories[0].push((3000, event("sq-a", "alice", 5, TaskChange::DependencyAdded { dep })));
    let set = TaskSet::new(histories.iter().map(|history| replay(history)));
    let cycles = evidence(&set, 6, &histories);
    let [cycle] = cycles.as_slice() else { panic!("expected one attributed cycle, got {cycles:?}") };
    assert_eq!(cycle.path, [tid("ot-b"), tid("sq-c"), tid("sq-a"), tid("ot-b")]);
    assert_eq!(set.wait_cycles(at(6)), vec![cycle.path.clone()]);
    let proof = cycle.evidence.as_ref().unwrap();
    assert_eq!(proof.incident_id, "wait_cycle:ot-b->sq-c->sq-a->ot-b");
    assert_eq!(proof.episode_id, "259c338c6c4a2dff");
    assert_eq!(proof.event_at, at(5));
    assert_eq!(
        proof.edges.iter().map(|edge| (&edge.from, &edge.to, edge.kind, edge.at)).collect::<Vec<_>>(),
        [
            (&tid("ot-b"), &tid("sq-c"), WaitEdgeKind::Blocks, at(2)),
            (&tid("sq-c"), &tid("sq-a"), WaitEdgeKind::ResultPull, at(4)),
            (&tid("sq-a"), &tid("ot-b"), WaitEdgeKind::Blocks, at(5)),
        ]
    );
    assert_eq!(proof.edges[1].pull_request.as_deref(), Some("https://example.org/o/repo#231"));
    assert_eq!(proof.edges[1].fence, Some(2360));
    assert_eq!((proof.edges[1].from_revision, proof.edges[1].to_revision), (2362, 2311));
    assert_eq!(proof.edges[2].fence, None, "the parallel task wait was not the chosen edge");

    histories[0].pop();
    let set = TaskSet::new(histories.iter().rev().map(|history| replay(history)));
    let proof = evidence(&set, 6, &histories).remove(0).evidence.unwrap();
    assert_eq!(proof.edges[2].kind, WaitEdgeKind::TaskWait);
    assert_eq!(proof.edges[2].fence, Some(2310));
}

#[test]
fn wait_cycle_evidence_uses_lexical_order_and_path_only_cycles_use_task_id_order() {
    let histories = [
        parked_history("sq-a.2", "dev-a", 231, WaitKind::Task, "sq-a.10"),
        parked_history("sq-a.10", "dev-b", 236, WaitKind::Task, "sq-a.2"),
    ];
    let set = TaskSet::new(histories.iter().map(|history| replay(history)));
    let second = tid("sq-a.2");
    let tenth = tid("sq-a.10");
    let cycle = evidence(&set, 5, &histories).remove(0);
    assert_eq!(cycle.path, [tenth.clone(), second.clone(), tenth.clone()]);
    let proof = cycle.evidence.unwrap();
    assert_eq!(proof.incident_id, "wait_cycle:sq-a.10->sq-a.2->sq-a.10");
    assert_eq!((&proof.edges[0].from, &proof.edges[0].to), (&tenth, &second));
    assert_eq!(set.wait_cycles(at(5)), [vec![second.clone(), tenth, second]]);
}

#[test]
fn restoring_a_cycle_edge_at_the_same_timestamp_starts_a_new_episode() {
    let mut histories = cycle_histories();
    let read = |histories: &[Vec<(u64, TaskEvent)>]| {
        evidence(&TaskSet::new(histories.iter().map(|history| replay(history))), 5, histories)
    };
    let original = read(&histories).remove(0).evidence.unwrap();
    let dep = Dependency { on: tid("sq-c"), kind: DepKind::Blocks };
    histories[1].push((3000, event("ot-b", "alice", 2, TaskChange::DependencyRemoved { dep: dep.clone() })));
    assert!(read(&histories).is_empty());
    histories[1].push((3010, event("ot-b", "alice", 2, TaskChange::DependencyAdded { dep })));
    let restored = read(&histories).remove(0).evidence.unwrap();
    assert_eq!(restored.incident_id, original.incident_id);
    assert_eq!(restored.event_at, original.event_at);
    assert_eq!(restored.edges[0].at, original.edges[0].at);
    assert_eq!((original.edges[0].from_revision, restored.edges[0].from_revision), (10, 3010));
    assert_ne!(restored.episode_id, original.episode_id);
}

#[test]
fn wait_cycle_evidence_keeps_its_identity_until_an_edge_is_restored() {
    let mut histories = cycle_histories();
    let read = |now, histories: &[Vec<(u64, TaskEvent)>]| {
        evidence(&TaskSet::new(histories.iter().map(|history| replay(history))), now, histories)
    };
    let original = read(5, &histories).remove(0).evidence.unwrap();
    histories[0].push((
        3010,
        event(
            "sq-a",
            "alice",
            6,
            TaskChange::Edited {
                title: Some("Renamed".into()),
                body: None,
                acceptance: None,
                kind: None,
                no_trail: None,
            },
        ),
    ));
    histories[1].push((3020, event("ot-b", "alice", 7, TaskChange::Prioritized { priority: 2 })));
    histories[2].push((3030, event("sq-c", "alice", 8, TaskChange::Noted { note: "still waiting".into() })));
    histories.reverse();
    assert_eq!(read(9, &histories).remove(0).evidence.unwrap(), original);

    histories[1].push((3040, event("ot-b", "alice", 10, TaskChange::closed(Resolution::Done, "resolved", None))));
    assert!(read(10, &histories).is_empty());
    histories[1].push((3050, event("ot-b", "alice", 11, TaskChange::Reopened { reason: None })));
    let reopened = read(12, &histories).remove(0).evidence.unwrap();
    assert_eq!(reopened.incident_id, original.incident_id);
    assert_ne!(reopened.episode_id, original.episode_id);
    assert_eq!(reopened.event_at, at(11));

    let dep = Dependency { on: tid("sq-c"), kind: DepKind::Blocks };
    histories[1].push((3060, event("ot-b", "alice", 13, TaskChange::DependencyRemoved { dep: dep.clone() })));
    assert!(read(13, &histories).is_empty());
    histories[1].push((3070, event("ot-b", "alice", 14, TaskChange::DependencyAdded { dep })));
    let restored = read(15, &histories).remove(0).evidence.unwrap();
    assert_eq!(restored.incident_id, original.incident_id);
    assert_ne!(restored.episode_id, reopened.episode_id);
    assert_eq!(restored.event_at, at(14));

    let link = Link::PullRequest { url: "https://example.org/o/repo#232".into(), number: Some(232), merged: None };
    histories[2].push((3080, event("sq-a", "alice", 16, TaskChange::Linked { link: link.clone() })));
    assert!(read(16, &histories).is_empty());
    histories[2].push((3090, event("sq-a", "alice", 17, TaskChange::Unlinked { link })));
    let result_restored = read(18, &histories).remove(0).evidence.unwrap();
    assert_eq!(result_restored.incident_id, original.incident_id);
    assert_ne!(result_restored.episode_id, restored.episode_id);
    assert_eq!(result_restored.event_at, at(17));
    assert_eq!(result_restored.edges[1].to_revision, 3090);
}

#[test]
fn wait_cycle_evidence_rejects_stale_edges_and_marks_incomplete_sources_unknown() {
    let mut histories = cycle_histories();
    let set = TaskSet::new(histories.iter().map(|history| replay(history)));
    assert!(evidence(&set, 55, &histories).is_empty());
    assert!(evidence(&TaskSet::new([replay(&histories[0]), replay(&histories[2])]), 5, &histories).is_empty());
    let cycle = evidence(&set, 5, &histories[1..]).remove(0);
    assert_eq!(cycle.path, set.wait_cycles(at(5))[0]);
    assert!(cycle.evidence.is_none());
    histories[1].remove(0);
    assert!(evidence(&set, 5, &histories).remove(0).evidence.is_none());

    let mut histories = cycle_histories();
    let mut stale = replay(&histories[0]);
    stale.wait.as_mut().unwrap().fence += 1;
    let set = TaskSet::new([stale, replay(&histories[1]), replay(&histories[2])]);
    assert!(evidence(&set, 5, &histories).is_empty());
    for change in [
        TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None, answered_by: None },
        TaskChange::WaitSet {
            wait: WaitSpec {
                review_target: None,
                kind: WaitKind::PullRequest,
                on: Some("https://example.org/o/repo#231".into()),
                deadline: at(55),
            },
        },
        TaskChange::Linked {
            link: Link::PullRequest { url: "https://example.org/o/repo#232".into(), number: Some(232), merged: None },
        },
        TaskChange::Linked {
            link: Link::PullRequest {
                url: "https://example.org/o/repo#231".into(),
                number: Some(231),
                merged: Some(MergedPull { head: Some("abc1234".into()), merge: None }),
            },
        },
    ] {
        histories[0].push((3000, fenced(event("sq-a", "dev-a", 6, change), 2310)));
        let set = TaskSet::new(histories.iter().map(|history| replay(history)));
        assert!(evidence(&set, 7, &histories).is_empty());
        histories[0].pop();
    }
}

#[test]
fn wait_cycle_evidence_identifies_the_current_review_round() {
    let pr = "https://example.org/o/repo#231";
    let parent = parked_history("sq-a", "dev-a", 231, WaitKind::Review, "abc1234");
    let mut review = parked_history("sq-a.1", "dev-b", 236, WaitKind::PullRequest, pr);
    let TaskChange::Created { draft } = &mut review[0].1.change else { panic!() };
    draft.kind = TaskKind::Review;
    draft.review = Some(Box::new(ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("abc1234".into()),
        round: at(4),
        pull_request: Some(pr.into()),
    }));
    let mut parent = parent;
    parent[2].1.at = at(3);
    review[0].1.at = at(4);
    review[1].1.at = at(5);
    review[2].1.at = at(6);
    review[3].1.at = at(7);
    let mut histories = [parent, review];
    let set = TaskSet::new(histories.iter().map(|history| replay(history)));
    let proof = evidence(&set, 8, &histories).remove(0).evidence.unwrap();
    let edge = &proof.edges[0];
    assert_eq!(edge.kind, WaitEdgeKind::ReviewWait);
    assert_eq!(edge.head.as_deref(), Some("abc1234"));
    assert_eq!(edge.pull_request.as_deref(), Some(pr));
    assert_eq!(edge.fence, Some(2310));
    assert_eq!(edge.at, at(4));
    histories[1].push((
        3000,
        event(
            "sq-a.1",
            "alice",
            9,
            TaskChange::ReviewAsked {
                head: Some("def5678".into()),
                pull_request: Some(pr.into()),
                reviewer: None,
                round: at(9),
            },
        ),
    ));
    let set = TaskSet::new(histories.iter().map(|history| replay(history)));
    assert!(evidence(&set, 10, &histories).is_empty());
}

#[test]
fn review_wait_edge_keeps_the_selected_child_when_a_later_link_is_skipped() {
    let pr = "https://example.org/o/repo#231";
    let mut parent = parked_result("sq-a", "dev-a", 231, WaitKind::Review, "abc1234");
    parent.links.push(Link::PullRequest {
        url: "https://example.org/o/repo#232".into(),
        number: Some(232),
        merged: None,
    });
    let mut child = parked_result("sq-a.1", "dev-b", 236, WaitKind::Task, "sq-a");
    child.kind = TaskKind::Review;
    child.review = Some(ReviewOf {
        standing: None,
        aspect: "code".into(),
        head: Some("abc1234".into()),
        round: at(4),
        pull_request: Some(pr.into()),
    });
    let set = TaskSet::new([parent.clone(), child.clone()]);
    assert_eq!(set.live_cycle_through(&parent, at(5)), Some(vec![parent.id.clone(), child.id, parent.id]));
}

#[test]
fn a_person_wait_answered_for_its_person_names_who_answered_and_no_other_firing_does() {
    let open = Task::apply(None, &created("sq-a", "dev-a", Some(ant("dev-b")))).unwrap();
    let mut active = Task::apply(Some(&open), &started("dev-b", 2)).unwrap();
    active.attempt.as_mut().unwrap().fence = 12;
    let park = |kind: WaitKind| {
        let on = if kind == WaitKind::Task { "sq-b" } else { "bob" };
        let wait = WaitSpec { review_target: None, kind, on: Some(on.to_owned()), deadline: at(40) };
        Task::apply(Some(&active), &fenced(event("sq-a", "dev-b", 3, TaskChange::WaitSet { wait }), 12)).unwrap()
    };
    let fire = |task: &Task, outcome, by: Option<&str>| {
        let change = TaskChange::WaitFired { outcome, output: None, answered_by: by.map(p) };
        Task::apply(Some(task), &fenced(event("sq-a", "dev-b", 4, change), 12))
    };
    let person = park(WaitKind::Person);
    let answered = fire(&person, WaitOutcome::Answered, Some("alice")).unwrap();
    let firing = answered.wait.as_ref().and_then(|w| w.fired.as_ref()).unwrap();
    assert_eq!((firing.outcome, firing.supplier.clone()), (WaitOutcome::Answered, Some(p("alice"))));
    let own = fire(&person, WaitOutcome::Answered, None).unwrap();
    assert_eq!(own.wait.as_ref().and_then(|w| w.fired.as_ref()).unwrap().supplier, None, "bob answered himself");

    let invalid = |result: Result<Task, TaskRefusal>| matches!(result, Err(TaskRefusal::Invalid { .. }));
    assert!(invalid(fire(&person, WaitOutcome::Answered, Some("bob"))), "bob answers for no one");
    assert!(invalid(fire(&person, WaitOutcome::Deadline, Some("alice"))), "only an answer names who answered");
    assert!(invalid(fire(&park(WaitKind::Task), WaitOutcome::Answered, Some("alice"))), "only a person wait");
}
