//! Reads of the tasks the keeper answers (`ants.taskread.*`): through `ants-client`, each read round trip on the
//! human CLI's and the web device's routes, several reads of one human at once each taking its own answer by id, a
//! definitive denial apart from a transient failure (no answer), a read on another's subject or expired going
//! unanswered, a keeper started on the log answering as the one before it, and a stored milestone listed, shown and previewed
//! through the client on both routes, its preview's digest binding an apply.

use std::rc::Rc;

use ants_client::client::milestones::ReadOutcome;
use ants_client::client::{Client, Session};
use ants_client::device::Capabilities;
use ants_proto::{
    BlockerRef, ListMilestonesQuery, MilestoneId, ProjectedNotReady, ShowMilestoneQuery, TaskReadDenial, TaskReadOp,
    TaskReadOutcome, TaskReadReply, TaskReadRequest, TaskReadRoute, TaskWhySnapshot,
};
use ants_test_support::NatsApi;
use futures::future::join_all;

use super::*;

/// A client of the human on `server`'s unauthenticated bus, on the web device's route when `web`, else the CLI's.
async fn reader(server: &NatsServer, web: bool) -> Client {
    let session = Session {
        human: ants_test_support::human(),
        domain: None,
        account: None,
        name: "test".into(),
        capabilities: Capabilities::all(),
        web,
    };
    let client = Client::new(Rc::new(NatsApi::new(&server.url, None)), session);
    client.connect().await.unwrap();
    client
}

fn milestone() -> MilestoneId {
    "ms-k4p".parse().unwrap()
}

fn denied<T: std::fmt::Debug>(outcome: ReadOutcome<T>) -> TaskReadDenial {
    match outcome {
        ReadOutcome::Denied(denial) => denial,
        ReadOutcome::Ok(read) => panic!("{read:?} rather than a denial"),
    }
}

fn read<T: std::fmt::Debug>(outcome: ReadOutcome<T>) -> T {
    match outcome {
        ReadOutcome::Ok(read) => read,
        ReadOutcome::Denied(denial) => panic!("denied: {denial}"),
    }
}

/// Tasks `blocker` and `blocked`, blocked by it, made on `client`.
async fn blocked_pair(client: &async_nats::Client) -> (TaskId, TaskId) {
    let (blocker, _) = applied(request(client, &create(&human(), "First", |_| {})).await.unwrap());
    let on = blocker.clone();
    let ask = create(&human(), "Second", |d| d.deps = vec![Dependency { kind: DepKind::Blocks, on }]);
    let (blocked, _) = applied(request(client, &ask).await.unwrap());
    (blocker, blocked)
}

#[tokio::test]
async fn each_read_is_answered_through_the_client_on_its_route_or_denied_for_good() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let serving = tokio::spawn(serve(client.clone(), js.clone(), None, None));
    let (blocker, blocked) = blocked_pair(&client).await;

    for web in [false, true] {
        let reader = reader(&server, web).await;

        // The list holds no milestone yet, and heads each board with no focus.
        let list = read(reader.milestones(ListMilestonesQuery::default()).await.unwrap());
        assert_eq!((list.milestones.len(), list.total, list.truncated), (0, 0, false));
        assert_eq!((&list.viewer.by, list.viewer.web), (&ants_test_support::human(), web));
        let boards: Vec<_> = list.board_focuses.iter().map(|f| (f.board.as_str(), f.active_focus.is_none())).collect();
        assert_eq!(boards, [("sq", true)]);
        let missing = ListMilestonesQuery { board: Some("zz".parse().unwrap()), ..Default::default() };
        assert_eq!(
            denied(reader.milestones(missing).await.unwrap()),
            TaskReadDenial::NotFound { what: "board zz".into() }
        );

        // A milestone the keeper does not hold is not found, in detail as in a removal preview.
        let show = ShowMilestoneQuery {
            milestone: milestone(),
            board: None,
            task_scope: Default::default(),
            cursor: None,
            limit: None,
        };
        let not_found = TaskReadDenial::NotFound { what: format!("milestone {}", milestone()) };
        assert_eq!(denied(reader.milestone(show).await.unwrap()), not_found);
        let preview = reader.removal_preview(&milestone(), std::slice::from_ref(&blocked), false).await.unwrap();
        assert_eq!(denied(preview), not_found);

        // Missing reviews of a board or a task the keeper does not hold are not found, never an empty answer.
        let reviews = reader.review_blockers(Some(&"zz".parse().unwrap()), None).await.unwrap();
        assert_eq!(denied(reviews), TaskReadDenial::NotFound { what: "board zz".into() });
        let reviews = reader.review_blockers(None, Some(&"sq-zzz".parse().unwrap())).await.unwrap();
        assert_eq!(denied(reviews), TaskReadDenial::NotFound { what: "task sq-zzz".into() });

        // Why a task waits names its blocker as the log holds it; an unknown task is not found.
        let why = read(reader.task_why(&blocked).await.unwrap());
        assert_eq!((&why.task, why.board.as_str()), (&blocked, "sq"));
        let reason = ProjectedNotReady::BlockedBy { blocker: BlockerRef::visible(&blocker, TaskState::Open) };
        assert_eq!(why.ready_reasons, [reason]);
        assert_eq!((why.focus_hold, why.dispatch_rank), (None, None));
        assert!(read(reader.task_why(&blocker).await.unwrap()).ready_reasons.is_empty());
        let unknown: TaskId = "sq-zzz".parse().unwrap();
        let denial = denied(reader.task_why(&unknown).await.unwrap());
        assert_eq!(denial, TaskReadDenial::NotFound { what: "task sq-zzz".into() });
    }
    serving.abort();
}

#[tokio::test]
async fn reads_of_one_human_at_once_each_take_their_own_answer() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let serving = tokio::spawn(serve(client.clone(), js.clone(), None, None));
    let mut tasks = Vec::new();
    for n in 0..6 {
        let (task, _) = applied(request(&client, &create(&human(), &format!("task {n}"), |_| {})).await.unwrap());
        tasks.push(task);
    }

    // Two tabs of one device and the human's CLI read at once: the tabs share the reply subject, and each read takes
    // the answer echoing its own id.
    let (tab_a, tab_b, cli) = (reader(&server, true).await, reader(&server, true).await, reader(&server, false).await);
    let readers = [&tab_a, &tab_b, &cli];
    let reads = tasks.iter().enumerate().map(|(n, task)| readers[n % 3].task_why(task));
    let answers: Vec<TaskWhySnapshot> = join_all(reads).await.into_iter().map(|a| read(a.unwrap())).collect();
    let answered: Vec<_> = answers.iter().map(|w| w.task.clone()).collect();
    assert_eq!(answered, tasks);
    serving.abort();
}

#[tokio::test]
async fn a_read_on_another_s_subject_expired_or_unanswerable_gets_no_answer_a_malformed_one_a_denial() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let serving = tokio::spawn(serve(client.clone(), js.clone(), None, None));
    let (_, blocked) = blocked_pair(&client).await;
    let human = ants_test_support::human();
    let ask = |op: TaskReadOp, expires_in: chrono::TimeDelta| TaskReadRequest {
        id: Uuid::now_v7(),
        by: human.clone(),
        route: TaskReadRoute::Person,
        op,
        requested_at: Utc::now(),
        expires_at: Utc::now() + expires_in,
    };
    let mut answers = client.subscribe(ants_proto::subject::taskread_human_reply(&human)).await.unwrap();
    let why = TaskReadOp::TaskWhy { task: blocked.clone() };
    let send = async |subject: String, request: &TaskReadRequest| {
        client.publish(subject, serde_json::to_vec(request).unwrap().into()).await.unwrap();
    };

    // On another's subject, as one whose credentials let it publish there would, and expired: no answer to either.
    let foreign = ask(why.clone(), chrono::TimeDelta::seconds(10));
    send(ants_proto::subject::taskread_web(&human), &foreign).await;
    let expired = ask(why.clone(), chrono::TimeDelta::seconds(-1));
    send(expired.subject(), &expired).await;
    // A limit out of bounds is denied for good, and the read after it answered: the two before got nothing.
    let malformed = ask(TaskReadOp::ListMilestones(ListMilestonesQuery { limit: Some(0), ..Default::default() }), {
        chrono::TimeDelta::seconds(10)
    });
    send(malformed.subject(), &malformed).await;
    let fine = ask(why, chrono::TimeDelta::seconds(10));
    send(fine.subject(), &fine).await;
    let mut heard = Vec::new();
    for _ in 0..2 {
        let msg = tokio::time::timeout(Duration::from_secs(5), answers.next()).await.unwrap().unwrap();
        let reply: TaskReadReply = serde_json::from_slice(&msg.payload).unwrap();
        assert_eq!(reply.check_subject(&msg.subject), Ok(()));
        heard.push((reply.request_id, reply.outcome));
    }
    assert_eq!(heard[0].0, malformed.id);
    assert!(matches!(&heard[0].1, TaskReadOutcome::Denied(TaskReadDenial::Invalid { .. })), "{:?}", heard[0].1);
    assert_eq!(heard[1].0, fine.id);
    assert!(matches!(&heard[1].1, TaskReadOutcome::TaskWhy(_)), "{:?}", heard[1].1);
    serving.abort();

    // A keeper that cannot read the log fails the read, answering nothing: the reader times out, a transient failure,
    // never a denial that would drop what it cached.
    let Some(bare) = NatsServer::start() else { return };
    let (b_client, b_js) = bus::connect(&bare.url, None, None, &human, "test").await.unwrap();
    let keeper = Keeper::open(&b_js, None).await.unwrap();
    let unreadable = ask(TaskReadOp::TaskWhy { task: blocked }, chrono::TimeDelta::seconds(10));
    assert!(keeper.answer_read(&unreadable).await.is_err());
    let mut answers = b_client.subscribe(unreadable.reply_subject()).await.unwrap();
    let msg = async_nats::Message {
        subject: unreadable.subject().into(),
        reply: None,
        payload: serde_json::to_vec(&unreadable).unwrap().into(),
        headers: None,
        status: None,
        description: None,
        length: 0,
    };
    read::respond(&b_client, &keeper, msg).await;
    b_client.flush().await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(300), answers.next()).await.is_err(), "answered");
}

#[tokio::test]
async fn a_keeper_started_on_the_log_answers_a_read_as_the_one_before_it() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let first = Keeper::open(&js, None).await.unwrap();
    let (blocker, _) = applied(Some(first.answer(&create(&human(), "First", |_| {})).await.unwrap()));
    let on = blocker.clone();
    let ask = create(&human(), "Second", |d| d.deps = vec![Dependency { kind: DepKind::Blocks, on }]);
    let (blocked, _) = applied(Some(first.answer(&ask).await.unwrap()));
    drop(client);

    let read = |task: &TaskId| TaskReadRequest {
        id: Uuid::now_v7(),
        by: ants_test_support::human(),
        route: TaskReadRoute::Ant,
        op: TaskReadOp::TaskWhy { task: task.clone() },
        requested_at: Utc::now(),
        expires_at: Utc::now() + chrono::TimeDelta::seconds(10),
    };
    let then = first.answer_read(&read(&blocked)).await.unwrap().unwrap();
    let again = Keeper::open(&js, None).await.unwrap().answer_read(&read(&blocked)).await.unwrap().unwrap();
    let (TaskReadOutcome::TaskWhy(mut then), TaskReadOutcome::TaskWhy(again)) = (then, again) else { panic!() };
    then.as_of = again.as_of;
    assert_eq!(then, again);
    assert_eq!(again.ready_reasons.len(), 1);
}

#[tokio::test]
async fn a_stored_milestone_is_read_through_the_client_on_each_route_and_its_preview_binds_an_apply() {
    use super::milestones::{keeper, merged_in_scope, removal};

    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let (m, merged) = merged_in_scope(&keeper(&js).await).await;
    let serving = tokio::spawn(serve(client.clone(), js.clone(), None, None));

    let mut digests = Vec::new();
    for web in [false, true] {
        let reader = reader(&server, web).await;
        let list = read(reader.milestones(ListMilestonesQuery::default()).await.unwrap());
        assert_eq!(list.milestones.iter().map(|i| &i.milestone.id).collect::<Vec<_>>(), [&m]);
        assert_eq!(list.milestones[0].boards[0].counts.remaining_open, 1);
        let show = ShowMilestoneQuery {
            milestone: m.clone(),
            board: None,
            task_scope: Default::default(),
            cursor: None,
            limit: None,
        };
        let shown = read(reader.milestone(show).await.unwrap());
        assert_eq!(shown.viewer.web, web);
        assert_eq!(shown.boards[0].tasks.iter().map(|t| &t.id).collect::<Vec<_>>(), [&merged]);
        assert_eq!(shown.overall.counts, list.milestones[0].overall.counts);
        let preview = read(reader.removal_preview(&m, std::slice::from_ref(&merged), false).await.unwrap());
        assert_eq!(preview.items.iter().map(|i| &i.task).collect::<Vec<_>>(), [&merged]);
        digests.push(preview.preview_digest);
    }
    assert_eq!(digests[0], digests[1], "both routes preview alike");

    // The removal asked on the bus under the digest the client previewed applies.
    let outcome = request(&client, &removal(&m, &merged, digests.remove(0), &["Revert"])).await.unwrap();
    assert!(matches!(outcome, Some(TaskOutcome::MilestoneApplied { .. })), "{outcome:?}");
    serving.abort();
}
