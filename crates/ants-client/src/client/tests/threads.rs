//! Tests of one thread read alone, from the time it started and not from the stream's first message, and of the
//! threads a pull request is linked to, read from the task log, over the transport in memory.

use ants_proto::{Assignee, TaskDraft, TaskThread};

use super::*;
use crate::client::threads::ThreadBounds;
use crate::pulls::{LinkedThread, PullLink, Tie, Unlinked};

/// A thread id of the time-ordered kind, started at 2024-07-11T21:30:24.749Z.
const THREAD: &str = "0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b";

fn thread(id: &str) -> ThreadId {
    id.parse().unwrap()
}

fn time(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

#[test]
fn a_thread_is_read_from_the_time_it_started_and_only_its_own_entries() {
    let (server, client) = alice();
    let (dev_a, mine, other) = (p("dev-a"), thread(THREAD), thread("0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6c"));
    let say = |at: &str, on: &ThreadId, from: &UserId, text: &str| {
        let envelope = Envelope::on_thread(on.clone(), from.clone(), p("alice"), text);
        server.put_at(at, &envelope.subject(), serde_json::to_vec(&envelope).unwrap())
    };
    for n in 0..50 {
        say("2024-07-01T09:00:00Z", &other, &dev_a, &format!("long ago {n}"));
    }
    server.put_at("2024-07-11T21:20:00Z", "ants.inbox.alice.dev-a", "not json");
    let first = say("2024-07-11T21:31:00Z", &mine, &dev_a, "fix it");
    say("2024-07-11T21:32:00Z", &other, &dev_a, "unrelated");
    let note = ants_proto::NotesPost::new(mine.clone(), dev_a.clone(), "a note");
    let note_seq =
        server.put_at("2024-07-11T21:33:00Z", &format!("ants.notes.{mine}.dev-a"), serde_json::to_vec(&note).unwrap());
    let last = say("2024-07-11T21:34:00Z", &mine, &dev_a, "done");
    say("2024-07-12T08:00:00Z", &mine, &dev_a, "much later");
    let until = time("2024-07-11T22:00:00Z");

    let mut reader =
        client.thread_reader(&mine, ThreadBounds { until: Some(until), ..ThreadBounds::default() }).unwrap();
    assert_eq!(server.asked("DIRECT.GET.ANTS"), 0, "nothing is read before a page is asked for");
    let page = block_on(reader.next()).unwrap();
    let read: Vec<(u64, &str)> = page.entries.iter().map(|e| (e.seq, e.text.as_str())).collect();
    assert_eq!(read[0], (first, "fix it"));
    assert_eq!(read[2], (last, "done"));
    assert_eq!((read.len(), page.entries[1].seq, page.entries[1].kind), (3, note_seq, Kind::Note));
    assert!(page.entries.iter().all(|e| e.thread_id == mine), "no other thread's entry");
    assert!(page.done);
    assert_eq!(server.0.borrow().served.get(), 5, "from the start of the thread to the first message past its end");

    // Without a bound the thread runs on to the last message stored.
    let mut unbounded = client.thread_reader(&mine, ThreadBounds::default()).unwrap();
    let texts: Vec<String> = block_on(unbounded.next()).unwrap().entries.into_iter().map(|e| e.text).collect();
    assert_eq!(texts, ["fix it", "a note", "done", "much later"]);

    // From a time given, whatever the id says.
    let from = ThreadBounds { since: Some(time("2024-07-11T21:33:30Z")), until: Some(until) };
    let page = block_on(client.thread_reader(&mine, from).unwrap().next()).unwrap();
    assert_eq!(page.entries.iter().map(|e| e.text.as_str()).collect::<Vec<_>>(), ["done"]);
}

#[test]
fn a_thread_whose_id_tells_no_start_is_read_only_from_a_time_given() {
    let (server, client) = alice();
    let plain = thread("t1");
    let envelope = Envelope::on_thread(plain.clone(), p("dev-a"), p("alice"), "hello");
    server.put_at("2026-12-01T10:00:00Z", &envelope.subject(), serde_json::to_vec(&envelope).unwrap());

    let refused = client.thread_reader(&plain, ThreadBounds::default()).err().unwrap();
    assert!(matches!(refused.kind, ErrorKind::Invalid(_)), "{refused:?}");
    assert!(refused.to_string().contains("tells no start"), "{refused}");
    let bounds = ThreadBounds { since: Some(time("2026-12-01T00:00:00Z")), until: None };
    let page = block_on(client.thread_reader(&plain, bounds).unwrap().next()).unwrap();
    assert_eq!(page.entries.len(), 1);

    let day = chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    let acts = ThreadId::activity(&p("alice"), day);
    assert!(client.thread_reader(&acts, ThreadBounds::default()).is_ok(), "an activity thread starts its day");
}

/// Task `ants-u2g` with `threads` as its threads, stored under its key of the task log.
fn put_task(server: &Server, threads: &[(&str, &str)]) {
    let draft = TaskDraft::new("A task", 2);
    let mut task = draft.task("ants-u2g".parse().unwrap(), &p("alice"), time("2026-12-01T12:00:00Z")).unwrap();
    task.threads = threads
        .iter()
        .map(|(ant, id)| TaskThread { assignee: Assignee::Ant { ant: p(ant) }, thread: thread(id), channel: None })
        .collect();
    let event = ants_proto::TaskEvent {
        task: task.id.clone(),
        by: p("alice"),
        at: time("2026-12-01T12:00:00Z"),
        fence: None,
        request: None,
        change: ants_proto::TaskChange::Created { draft },
    };
    let record = ants_proto::TaskRecord { task: task.clone(), event };
    server.put(&format!("$KV.ants_tasks.{}", task.id.key()), serde_json::to_vec(&record).unwrap());
}

#[test]
fn a_pull_request_s_threads_are_resolved_from_the_task_log_by_the_policy() {
    let (server, client) = alice();
    let link = |task: Option<&str>, thread: Option<&str>| PullLink {
        task: task.map(|t| t.parse().unwrap()),
        thread: thread.map(|t| t.parse().unwrap()),
    };
    let resolved = |link: PullLink| block_on(client.pull_threads(&link)).unwrap();

    let missing = resolved(link(Some("ants-u2g"), Some("t2")));
    assert_eq!((missing.threads, missing.unlinked), (vec![], Some(Unlinked::NoSuchTask)));
    assert_eq!(server.asked("DIRECT.GET.KV_ants_tasks"), 1, "the task log is read, by a batched get");

    put_task(&server, &[("dev-a", "t1"), ("dev-b", "t2")]);
    let vouched = resolved(link(Some("ants-u2g"), Some("t2")));
    let want = LinkedThread {
        thread: thread("t2"),
        tie: Tie::Task,
        assignee: Some(Assignee::Ant { ant: p("dev-b") }),
        channel: None,
    };
    assert_eq!((vouched.threads, vouched.unlinked), (vec![want], None));
    let custom_branch = resolved(link(Some("ants-u2g"), None));
    assert_eq!(custom_branch.threads.iter().map(|t| t.thread.as_str()).collect::<Vec<_>>(), ["t1", "t2"]);
    let claimed = resolved(link(Some("ants-u2g"), Some("t9")));
    assert_eq!((claimed.threads, claimed.unlinked), (vec![], Some(Unlinked::NotTaskThread)));

    let asked = server.asked("DIRECT.GET.KV_ants_tasks");
    let untasked = resolved(link(None, Some("t9")));
    assert_eq!(untasked.threads.iter().map(|t| (t.thread.as_str(), t.tie)).collect::<Vec<_>>(), [("t9", Tie::Branch)]);
    assert_eq!(server.asked("DIRECT.GET.KV_ants_tasks"), asked, "no task named, none read");
    assert_eq!(resolved(PullLink::default()).unlinked, Some(Unlinked::NoLink));
}

#[test]
fn credentials_that_may_not_read_the_task_log_resolve_no_task_and_ask_nothing() {
    let server = Server::default();
    let capabilities = crate::device::Capabilities { tasks_read: false, ..crate::device::Capabilities::all() };
    let session = Session { capabilities, ..alice_on(&server, None).session().clone() };
    let client = Client::new(Rc::new(server.clone()), session);
    let named = PullLink { task: Some("ants-u2g".parse().unwrap()), thread: None };
    let refused = block_on(client.pull_threads(&named)).unwrap_err();
    assert!(matches!(refused.kind, ErrorKind::Invalid(_)), "{refused:?}");
    assert_eq!(server.asked("DIRECT.GET"), 0);
    let branch = PullLink { task: None, thread: Some(thread("t9")) };
    assert_eq!(block_on(client.pull_threads(&branch)).unwrap().threads.len(), 1, "the branch's thread needs no log");
}

#[test]
fn timeline_reads_one_thread_and_spend_counts_each_assigned_run() {
    use crate::client::threads::{TaskSpend, task_spend};
    let (server, client) = alice();
    let other = "legacy";
    let put = |id: &str, author: &str, claimed: &str| {
        let record = serde_json::json!({
            "ant": claimed, "thread_id": id, "message": THREAD, "at": "2026-11-20T10:00:00Z",
            "entries": [{"type":"ended","how":"failed","duration_ms":10,"tokens":12,"cost":0.25}]
        });
        let msg = Message::new(format!("ants.timeline.{id}.{author}"), record.to_string());
        server.put_with(msg.clone());
        server
            .put_with(msg.header("Nats-Stream", "KV_x").header("Nats-Subject", "$KV.x.y").header("Nats-Sequence", "1"));
    };
    put(other, "dev-a", "dev-a");
    put(THREAD, "dev-a", "dev-a");
    put(THREAD, "dev-b", "dev-a");
    put(THREAD, "dev-b", "dev-b");
    server.put(&format!("ants.timeline.{THREAD}.dev-a"), "invalid");
    put(THREAD, "dev-a", "dev-a");
    let timeline = block_on(client.timeline(&thread(THREAD), ThreadBounds::default())).unwrap();
    assert_eq!(server.0.borrow().served.get(), 9);
    assert_eq!(timeline.ends().len(), 3);
    assert_eq!(timeline.ends()[0].at, time("2026-11-20T10:00:00Z"));
    put_task(&server, &[("dev-b", other)]);
    let mut history = block_on(client.task(&"ants-u2g".parse().unwrap())).unwrap().unwrap();
    let mut start = history.events[0].1.clone();
    start.change = ants_proto::TaskChange::AttemptStarted {
        ant: p("dev-a"),
        thread: thread(THREAD),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    history.events.extend([(2, start.clone()), (3, start)]);
    assert_eq!(task_spend(&history, &timeline), TaskSpend { prompts: 2, tokens: 24, cost: 0.5 });
    put(other, "dev-b", "dev-b");
    let total = block_on(client.task_spend(&history)).unwrap();
    assert_eq!(server.asked("DIRECT.GET.ANTS"), 3);
    assert_eq!(total, TaskSpend { prompts: 3, tokens: 36, cost: 0.75 });
}

#[test]
fn timeline_continues_after_a_page_without_prompt_ends() {
    let (server, client) = alice();
    let subject = "ants.timeline.legacy.dev-a";
    for _ in 0..crate::requests::DIRECT_BATCH {
        server.put(subject, "invalid");
    }
    let record = serde_json::json!({
        "ant":"dev-a", "thread_id":"legacy", "message": THREAD, "at":"2026-11-20T10:00:00Z",
        "entries":[{"type":"ended","how":"replied","duration_ms":10,"tokens":7}]
    });
    server.put(subject, record.to_string());
    let result = block_on(client.timeline(&thread("legacy"), ThreadBounds::default())).unwrap();
    assert_eq!(result.ends()[0].end.tokens, 7);
    assert_eq!(server.asked("DIRECT.GET.ANTS"), 2);
}
