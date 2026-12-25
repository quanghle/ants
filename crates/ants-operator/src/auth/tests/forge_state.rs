//! The signer's keeper and the forge's state in `ants_forge_state`: it judges a wait on a pull request from what the
//! forge puts, closes the task the merge finishes and leaves out the forge notices the wait already delivers.

use std::time::Duration;

use ants_daemon::harness::{Harnesses, ModelSettings};
use ants_daemon::pool::{Pool, SessionStore};
use ants_daemon::provider::wake::OwnWakes;
use ants_daemon::tasks::attempts::{Attempts, Events, lost::Before};
use ants_daemon::tasks::keeper::Keeping;
use ants_daemon::tasks::waits::checker::{Checker, Remote};
use ants_daemon::tasks::{Stores, keeper};
use ants_proto::{
    Assignee, FORGE_STATE_BUCKET, Link, Requester, Resolution, ReviewRule, ReviewVerdict, TaskChange, TaskDraft,
    TaskId, TaskOp, TaskOutcome, TaskRefusal, TaskRequest, TaskState, Team, WaitKind, WaitOutcome, WaitSpec,
};
use serde_json::{Value, json};
use tokio::time::timeout;

use super::tasks::{FORGE_SOURCE, applied, forge_publisher, next_in_inbox, publish_forge, signer_keeper, with_board};
use super::*;

const BASE: &str = "https://anthub.quangle.net";

async fn put(js: &jetstream::Context, key: &str, value: &Value) {
    let subject = format!("$KV.ants_forge_state.{key}");
    js.publish(subject, serde_json::to_vec(value).unwrap().into()).await.unwrap().await.unwrap();
}

fn pull_value(state: &str, blockers: &[(&str, bool)]) -> Value {
    let blockers: Vec<Value> =
        blockers.iter().map(|(text, act)| json!({"kind": "check", "act": act, "text": text})).collect();
    json!({
        "source": FORGE_SOURCE, "at": "2026-12-10T09:00:00Z", "base_url": BASE, "repo": "quang/ants", "pull": 12,
        "url": format!("{BASE}/quang/ants#12"), "head": "3f2c9a1e", "state": state,
        "merge_sha": (state == "landed").then_some("9a8b7c6d5e4f"), "blockers": blockers, "reviews": [],
    })
}

async fn until_task(stores: &Stores, task: &TaskId, what: &str, check: impl Fn(&ants_proto::Task) -> bool) {
    timeout(Duration::from_secs(10), async {
        loop {
            if stores.last(task).await.unwrap().is_some_and(|t| check(&t)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

#[tokio::test]
async fn the_signer_judges_waits_on_the_state_the_forge_puts_and_leaves_out_the_notices_they_deliver() {
    let Some(server) = Server::start() else { return };
    let (human, ant) = (ants_test_support::human(), p("dev-a"));
    let (h_client, h_js) = server.connect(&human).await;
    let (a_client, a_js) = server.connect(&ant).await;
    with_board(&h_js, &human, (&a_js, &ant), Team::new(p("backend"), ant.clone(), human.clone())).await;
    bus::ensure_stream(&h_js).await.unwrap();
    let js = forge_publisher(&server, &h_js).await;
    let serving = signer_keeper(&server).await;
    let stores = Stores::open(&a_js, None).await.unwrap();

    let mut draft = TaskDraft::new("Fix checks", 2);
    draft.assignee = Some(Assignee::Ant { ant: ant.clone() });
    let create = TaskRequest::new(
        &Requester::Human(human.clone()),
        TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
    );
    let (task, _) = applied(&h_client, &create).await;
    let thread = ants_proto::ThreadId::generate();
    let by_ant = Requester::Ant(ant.clone());
    let change = |change: TaskChange, fence: Option<u64>| TaskRequest {
        fence,
        thread_id: Some(thread.clone()),
        ..TaskRequest::new(&by_ant, TaskOp::Change { task: task.clone(), change })
    };
    let start = TaskChange::AttemptStarted {
        ant: ant.clone(),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let (_, fence) = applied(&a_client, &change(start, None)).await;
    applied(&a_client, &change(TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() }, Some(fence))).await;
    let stream = bus::open_stream(&a_js, &ant).await.unwrap();
    let mut inbox = bus::inbox_consumer(&stream, &ant, WAIT, 5, 2).await.unwrap();

    // The forge announces itself and puts the pull request, blocked, before the ant waits on it: the first look
    // wakes the wait with what blocks it.
    let url = format!("{BASE}/quang/ants#12");
    let meta = json!({
        "base_url": BASE, "covered": chrono::Utc::now() - chrono::TimeDelta::hours(1), "account": "quang",
    });
    put(&js, &format!("meta.{FORGE_SOURCE}"), &meta).await;
    put(&js, "pull.quang.ants.12", &pull_value("open", &[("CI check test failed", true)])).await;
    let park = || {
        let wait = WaitSpec {
            review_target: None,
            kind: WaitKind::PullRequest,
            on: Some(url.clone()),
            deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
        };
        change(TaskChange::WaitSet { wait }, Some(fence))
    };
    applied(&a_client, &park()).await;
    until_task(&stores, &task, "the wait to fire", |t| t.wait.as_ref().is_some_and(|w| !w.is_armed())).await;
    let fired = stores.last(&task).await.unwrap().unwrap().wait.unwrap().fired.unwrap();
    assert_eq!(fired.output.as_deref(), Some("quang/ants#12 is blocked:\n- CI check test failed"));

    // Set again while the failed check it was told of stands, the wait is refused: it would park until its deadline.
    match keeper::request(&a_client, &park()).await.unwrap() {
        Some(TaskOutcome::Refused { refusal: TaskRefusal::Invalid { why } }) => {
            assert!(why.contains("- CI check test failed\n"), "{why}");
        }
        other => panic!("{other:?} rather than refused"),
    }

    // Checked again after a push, it parks; the forge's events of the pull request then link it to the task and, but
    // for a comment, wake the thread no more, the wait delivering what they say.
    put(&js, "pull.quang.ants.12", &pull_value("open", &[("CI check test is running", false)])).await;
    applied(&a_client, &park()).await;
    let [mut push, _, _, _, land] =
        serde_json::from_str::<[Value; 5]>(include_str!("forge-events.json")).unwrap().map(|mut event| {
            event["thread"] = json!(thread);
            event["task"] = json!(task);
            event
        });
    push["branch"] = json!(format!("ants/{ant}/{thread}"));
    push["author"] = json!(format!("quang/{ant}"));
    push["actor"] = json!("quang/hudson");
    publish_forge(&js, &push).await;
    until_task(&stores, &task, "the pull request to be linked", |t| !t.links.is_empty()).await;
    assert!(timeout(Duration::from_millis(500), inbox.next()).await.is_err(), "the wait delivers the update");
    let comment = json!({
        "id": "opaque-comment", "kind": "commented", "at": "2026-12-10T09:12:00Z", "source": push["source"],
        "sequence": 106, "base_url": BASE, "repo": "quang/ants", "pull": 12, "url": url, "task": task, "thread": thread,
        "actor": "quang/hudson", "author": "quang/hudson", "body": "Is the lint rule on?",
    });
    publish_forge(&js, &comment).await;
    let wake = next_in_inbox(&mut inbox).await;
    assert!(wake.text.contains("> Is the lint rule on?"), "{}", wake.text);

    // Landed in the state, the pull request closes the task it is the result of, and the landed event then tells
    // nobody.
    put(&js, "pull.quang.ants.12", &pull_value("landed", &[])).await;
    until_task(&stores, &task, "the task to close", |t| t.state == TaskState::Done).await;
    let closed = stores.last(&task).await.unwrap().unwrap();
    assert_eq!(closed.reason.as_deref(), Some(format!("pull request {url} merged as commit 9a8b7c6d5e4f").as_str()));
    publish_forge(&js, &land).await;
    assert!(timeout(Duration::from_millis(500), inbox.next()).await.is_err(), "a closed task is told nothing");
    serving.abort();
}

#[tokio::test]
async fn an_ant_fires_a_review_wait_on_two_links_without_reading_forge_state() {
    let Some(server) = Server::start() else { return };
    let (human, ant) = (ants_test_support::human(), p("dev-a"));
    let (h_client, h_js) = server.connect(&human).await;
    let (a_client, errors) = server.watched(&ant).await;
    let mut a_js = jetstream::new(a_client.clone());
    a_js.set_timeout(PATIENT);
    with_board(&h_js, &human, (&a_js, &ant), Team::new(p("backend"), ant.clone(), human.clone())).await;
    bus::ensure_stream(&h_js).await.unwrap();
    bus::init_own_buckets(&h_js).await.unwrap();
    let forge = forge_publisher(&server, &h_js).await;
    let serving = signer_keeper(&server).await;
    let mut board = Stores::open(&h_js, None).await.unwrap().board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.reviews =
        vec![ReviewRule { aspect: "code".into(), by: Assignee::Human { human: human.clone() }, alternate: None }];
    let boards = DirectKv::whole(&h_js, None, ants_proto::BOARDS_BUCKET).await.unwrap().past_relays();
    let last = boards.lookup_last("sq").await.unwrap().1;
    assert!(boards.update("sq", serde_json::to_vec(&board).unwrap(), last).await.unwrap());
    let stores = Stores::served(&a_js, None, &ant).await.unwrap();

    let mut draft = TaskDraft::new("Fix the target of review", 2);
    draft.assignee = Some(Assignee::Ant { ant: ant.clone() });
    let create = TaskRequest::new(
        &Requester::Human(human.clone()),
        TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft },
    );
    let (task, _) = applied(&h_client, &create).await;
    let thread = ants_proto::ThreadId::generate();
    let change = |by: &Requester, change: TaskChange, fence: Option<u64>| TaskRequest {
        fence,
        thread_id: Some(thread.clone()),
        ..TaskRequest::new(by, TaskOp::Change { task: task.clone(), change })
    };
    let by_ant = Requester::Ant(ant.clone());
    let start = TaskChange::AttemptStarted {
        ant: ant.clone(),
        thread: thread.clone(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: None,
        focus_seq: None,
    };
    let (_, fence) = applied(&a_client, &change(&by_ant, start, None)).await;
    let first = format!("{BASE}/quang/ants#12");
    let probe = format!("{BASE}/quang/ants#13");
    for url in [&first, &probe] {
        let link = Link::PullRequest { url: url.clone(), number: None, merged: None };
        applied(&a_client, &change(&by_ant, TaskChange::Linked { link }, Some(fence))).await;
    }

    let meta =
        json!({"base_url": BASE, "covered": chrono::Utc::now() - chrono::TimeDelta::hours(1), "account": "quang"});
    put(&forge, &format!("meta.{FORGE_SOURCE}"), &meta).await;
    let mut open = pull_value("open", &[]);
    open["author_member"] = json!("quang/dev-a");
    open["last_pusher"] = json!("quang/dev-a");
    let mut closed = open.clone();
    closed["pull"] = json!(13);
    closed["url"] = json!(probe);
    closed["head"] = json!("aaaaaaa");
    closed["state"] = json!("closed");
    put(&forge, "pull.quang.ants.12", &open).await;
    put(&forge, "pull.quang.ants.13", &closed).await;
    let (_, probe_js) = server.connect(&ant).await;
    let forbidden = DirectKv::whole(&probe_js, None, FORGE_STATE_BUCKET).await.unwrap();
    assert!(denied(forbidden.get("pull.quang.ants.13")).await, "an ant's credentials cannot read forge state");

    let wait = WaitSpec {
        kind: WaitKind::Review,
        on: None,
        deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
        review_target: None,
    };
    applied(&a_client, &change(&by_ant, TaskChange::WaitSet { wait }, Some(fence))).await;
    let history = stores.task(&task).await.unwrap().unwrap();
    let stored = history.task.wait.as_ref().unwrap();
    assert_eq!((stored.review_target.as_deref(), stored.on.as_deref()), (Some(first.as_str()), Some("3f2c9a1e")));
    let event = &history.events.last().unwrap().1;
    assert!(
        matches!(&event.change, TaskChange::WaitSet { wait } if wait.review_target.as_deref() == Some(first.as_str()))
    );
    assert_eq!(
        ants_proto::Task::fold(history.events.iter().map(|(seq, event)| (*seq, event))).unwrap().unwrap(),
        history.task
    );
    let review = stores.descendants(&task).await.unwrap().pop().unwrap();
    assert_eq!(review.review.as_ref().unwrap().pull_request.as_deref(), Some(first.as_str()));
    let close = TaskChange::closed(Resolution::Done, "approved the selected result", Some(ReviewVerdict::Approve));
    let request = TaskRequest::new(&Requester::Human(human), TaskOp::Change { task: review.id, change: close });
    applied(&h_client, &request).await;

    Box::pin(check_review(&server, &ant, a_client.clone(), &a_js, stores, &task)).await;
    a_client.flush().await.unwrap();
    assert!(errors.is_empty(), "the checker read no forge state: {errors:?}");
    serving.abort();
}

async fn check_review(
    server: &Server,
    ant: &ants_proto::UserId,
    client: Client,
    js: &jetstream::Context,
    stores: Stores,
    task: &TaskId,
) {
    let harness = Harnesses::builtin().get("claude").unwrap();
    let launch = ants_daemon::Launch::new(
        harness,
        server.dir().to_path_buf(),
        Vec::new(),
        Default::default(),
        ModelSettings::default(),
    );
    let pool = Pool::new(launch, SessionStore::memory(), 1, Duration::from_secs(60));
    let marks = bus::ensure_attempts(js, None, ant).await.unwrap();
    let wakes =
        OwnWakes::of(ant, js, std::sync::Arc::new(|_| Box::pin(async { Ok(()) })), SessionStore::memory(), marks);
    let attempts = Attempts {
        ant,
        stores,
        keeping: Keeping::signer(client),
        machine: "m1".parse().unwrap(),
        wakes,
        pool: &pool,
        events: Events::default(),
        command_wait: Duration::from_secs(60),
        before: &Before::none("m1"),
    };
    let due = attempts.stores.due(ant).await.unwrap();
    let (_sender, entries) = tokio::sync::watch::channel(due);
    let workdir = std::env::temp_dir();
    let checker = Checker {
        attempts: &attempts,
        js,
        entries,
        workdir: &workdir,
        env: &Default::default(),
        remote: Remote::default(),
    };
    tokio::select! {
        () = Box::pin(checker.run()) => panic!("the checker stopped"),
        () = until_task(&attempts.stores, task, "the ant's review wait to fire", |t| t.wait.as_ref().is_some_and(|w| !w.is_armed())) => {}
    }
    let fired = attempts.stores.task(task).await.unwrap().unwrap().task.wait.unwrap().fired.unwrap();
    assert_eq!(fired.outcome, WaitOutcome::Fired);
    assert!(fired.output.as_deref().unwrap().contains("approved the selected result"));
}
