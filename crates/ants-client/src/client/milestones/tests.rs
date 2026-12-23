//! Tests of the reads of what the keeper computes, against ants-proto's canonical milestone fixtures answered by a
//! keeper in memory ([`Keeper`]): every fixture decodes through the client's typed reads, a denial is an outcome and
//! not an error, a read goes on its route's subjects and only when the credentials allow it, concurrent reads of one
//! human each take the answer to their own request past the others', answers a stream relayed and answers on another
//! route, and milestone writes are asked as the fixtures write them.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use ants_proto::{
    FocusHold, MilestonePhase, MilestoneTaskScope, NotReadyReason, Requester, TaskOp, TaskOutcome, TaskReply,
    TaskRequest, UserId, subject,
};
use futures::executor::block_on;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::*;
use crate::api::{Api, BusAdapter, Connect, Events, HttpAnswer, HttpRequest, Pending, Subscription};
use crate::client::Session;
use crate::device::Capabilities;
use crate::p;

const SNAPSHOT: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/1-milestone-snapshot.json");
const PREVIEW: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/2-removal-preview.json");
const INVALIDATED: &str =
    include_str!("../../../../ants-proto/tests/fixtures/milestones/2b-removal-preview-invalidated.json");
const EXPOSURE: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/2c-removal-exposure.json");
const WHY: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/3-task-why.json");
const LIST: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/5-milestone-list.json");
const ENVELOPE: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/6-read-envelope.json");
const HISTORY: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/7-milestone-history.json");
const REQUESTS: &str = include_str!("../../../../ants-proto/tests/fixtures/milestones/requests.json");

/// `fixture` read as a `T`.
fn fixture<T: DeserializeOwned>(text: &str) -> T {
    serde_json::from_str(text).unwrap()
}

/// What `value` writes as.
fn json(value: &impl Serialize) -> Value {
    serde_json::to_value(value).unwrap()
}

/// How the keeper in memory answers a read.
type Answer = Box<dyn Fn(&TaskReadRequest) -> TaskReadOutcome>;

#[derive(Default)]
struct State {
    /// The subscriptions, each a subject and where its messages wait.
    subscribed: Vec<(String, Rc<RefCell<VecDeque<Message>>>)>,
    wakers: Vec<Waker>,
    /// The subject of every publish, in order.
    published: Vec<String>,
    /// The reads not answered yet: all are answered, last first, once `hold` of them wait.
    held: Vec<TaskReadRequest>,
    hold: usize,
    /// Whether every answer comes after one to another request, one on another route and one a stream relayed.
    noise: bool,
    answer: Option<Answer>,
    /// What the keeper answers a change of the tasks.
    changed: Option<TaskOutcome>,
}

/// A keeper in memory, answering reads and changes of the tasks on their reply subjects.
#[derive(Clone, Default)]
struct Keeper(Rc<RefCell<State>>);

impl Keeper {
    fn answering(answer: impl Fn(&TaskReadRequest) -> TaskReadOutcome + 'static) -> Self {
        let keeper = Self::default();
        keeper.0.borrow_mut().answer = Some(Box::new(answer));
        keeper.0.borrow_mut().hold = 1;
        keeper
    }

    fn deliver(state: &State, message: Message) {
        for (subject, queue) in &state.subscribed {
            if *subject == message.subject {
                queue.borrow_mut().push_back(message.clone());
            }
        }
    }

    fn reply(on: &str, reply: &TaskReadReply) -> Message {
        Message::new(on, serde_json::to_vec(reply).unwrap())
    }

    fn answer_held(state: &mut State) {
        let held = std::mem::take(&mut state.held);
        for request in held.iter().rev() {
            let outcome = (state.answer.as_ref().unwrap())(request);
            let reply = TaskReadReply { request_id: request.id, by: request.by.clone(), route: request.route, outcome };
            let on = request.reply_subject();
            if state.noise {
                let other = TaskReadReply {
                    request_id: Uuid::now_v7(),
                    outcome: TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "another tab's".into() }),
                    ..reply.clone()
                };
                Self::deliver(state, Self::reply(&on, &other));
                let routed = TaskReadReply {
                    route: TaskReadRoute::Ant,
                    outcome: TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "another route's".into() }),
                    ..reply.clone()
                };
                Self::deliver(state, Self::reply(&on, &routed));
                let relayed = TaskReadReply {
                    outcome: TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "relayed".into() }),
                    ..reply.clone()
                };
                Self::deliver(state, Self::reply(&on, &relayed).header("Nats-Stream", "ANTS"));
                Self::deliver(state, Message::new(on.clone(), "not json"));
            }
            Self::deliver(state, Self::reply(&on, &reply));
        }
        state.wakers.drain(..).for_each(Waker::wake);
    }
}

impl BusAdapter for Keeper {
    fn connect(&self, _: Connect) -> Pending<'_, Result<(), ApiError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn publish(&self, message: Message) -> Pending<'_, Result<(), ApiError>> {
        let mut state = self.0.borrow_mut();
        state.published.push(message.subject.clone());
        if let Ok(request) = serde_json::from_slice::<TaskReadRequest>(&message.payload) {
            request.check_subject(&message.subject).unwrap();
            state.held.push(request);
            if state.held.len() >= state.hold {
                Self::answer_held(&mut state);
            }
        } else if let Ok(request) = serde_json::from_slice::<TaskRequest>(&message.payload)
            && let Some(outcome) = state.changed.clone()
        {
            let reply = TaskReply { request_id: request.id, by: request.by.clone(), outcome };
            Self::deliver(&state, Message::new(request.reply_subject(), serde_json::to_vec(&reply).unwrap()));
        }
        Box::pin(std::future::ready(Ok(())))
    }

    fn subscribe(&self, subject: String) -> Pending<'_, Result<Box<dyn Subscription>, ApiError>> {
        let queue = Rc::new(RefCell::new(VecDeque::new()));
        self.0.borrow_mut().subscribed.push((subject, queue.clone()));
        let heard = Heard { keeper: self.clone(), queue };
        Box::pin(std::future::ready(Ok(Box::new(heard) as Box<dyn Subscription>)))
    }

    fn request(&self, _: Message, _: Duration) -> Pending<'_, Result<Message, ApiError>> {
        Box::pin(std::future::ready(Err(ApiError::NoResponders)))
    }
}

impl Api for Keeper {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        crate::api::call(self, request)
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        crate::api::stream(self, request)
    }
}

struct Heard {
    keeper: Keeper,
    queue: Rc<RefCell<VecDeque<Message>>>,
}

impl Subscription for Heard {
    /// The next message heard; with none, it waits while the keeper holds a read unanswered, else the wait runs out,
    /// so no test hangs.
    fn next(&mut self, _wait: Option<Duration>) -> Pending<'_, Result<Message, ApiError>> {
        Box::pin(poll_fn(|cx| {
            if let Some(message) = self.queue.borrow_mut().pop_front() {
                return Poll::Ready(Ok(message));
            }
            let mut state = self.keeper.0.borrow_mut();
            if state.held.is_empty() {
                return Poll::Ready(Err(ApiError::TimedOut));
            }
            state.wakers.push(cx.waker().clone());
            Poll::Pending
        }))
    }
}

fn session(human: &str, web: bool, capabilities: Capabilities) -> Session {
    Session { human: p(human), domain: None, account: None, name: "ants-web".into(), capabilities, web }
}

fn client(keeper: &Keeper, web: bool) -> Client {
    Client::new(Rc::new(keeper.clone()), session("alice", web, Capabilities::all()))
}

/// What the client reads of `outcome`, the keeper's answer to every read.
fn served(outcome: TaskReadOutcome) -> (Keeper, Client) {
    let keeper = Keeper::answering(move |_| outcome.clone());
    let client = client(&keeper, true);
    (keeper, client)
}

fn ok<T>(outcome: ReadOutcome<T>) -> T {
    match outcome {
        ReadOutcome::Ok(value) => value,
        ReadOutcome::Denied(denial) => panic!("denied: {denial}"),
    }
}

fn id(s: &str) -> MilestoneId {
    s.parse().unwrap()
}

fn task(s: &str) -> TaskId {
    s.parse().unwrap()
}

#[test]
fn a_milestone_list_decodes_with_its_page_focuses_and_boards() {
    let list: MilestoneListSnapshot = fixture(LIST);
    let (_, client) = served(TaskReadOutcome::Milestones(Box::new(list)));
    let read = ok(block_on(client.milestones(ListMilestonesQuery::default())).unwrap());
    assert_eq!(json(&read), serde_json::from_str::<Value>(LIST).unwrap());
    assert_eq!((read.total, read.truncated, read.next_cursor), (2, false, None));
    assert_eq!(read.board_focuses[0].active_focus, Some(id("ms-k4p")));
    let shared = read.milestones.iter().find(|m| m.milestone.id == id("ms-k4p")).unwrap();
    assert_eq!(shared.milestone.owner_board, "ants".parse().unwrap());
    assert_eq!(shared.boards.len(), 3);
}

#[test]
fn a_shared_milestone_decodes_with_progress_owners_targets_scope_blockers_reviews_and_holds() {
    let snapshot: MilestoneSnapshot = fixture(SNAPSHOT);
    let (_, client) = served(TaskReadOutcome::Milestone(Box::new(snapshot)));
    let query = ShowMilestoneQuery {
        milestone: id("ms-k4p"),
        board: None,
        task_scope: MilestoneTaskScope::Open,
        cursor: None,
        limit: None,
    };
    let read = ok(block_on(client.milestone(query)).unwrap());
    assert_eq!(json(&read), serde_json::from_str::<Value>(SNAPSHOT).unwrap());

    assert_eq!(read.milestone.summary.owner_board, "ants".parse().unwrap());
    assert_eq!(read.overall.counts.original_committed, 20, "the progress of the original commitment, overall");
    let boards: Vec<_> = read.boards.iter().map(|b| &b.summary).collect();
    let owners: Vec<_> = boards.iter().map(|b| b.local_owner.as_ref().map(UserId::to_string)).collect();
    assert_eq!(owners, [Some("ganondorf".into()), Some("daruk".into()), Some("mipha".into())]);
    let releases: Vec<_> = boards.iter().map(|b| b.release_version.as_deref()).collect();
    assert_eq!(releases, [Some("0.9.0"), Some("1.4.0"), None], "a target per board");
    assert!(boards[0].not_ready_reasons.contains(&NotReadyReason::BlockerOpen { count: 1 }));
    assert!(boards[2].ready);

    let ants = &read.boards[0];
    assert_eq!(ants.tasks_scope, MilestoneTaskScope::Open);
    let row = |id: &str| read.boards.iter().flat_map(|b| &b.tasks).find(|t| t.id == task(id)).unwrap();
    assert!(row("ants-a1").is_blocker && row("ants-a1").in_original_commitment);
    assert_eq!(row("ants-a1").pending_reviews.len(), 1, "a review waiting");
    assert!(!row("ants-a2").in_original_commitment, "added after activation");
    let held =
        matches!(row("ants-a5").focus_hold, Some(FocusHold::Frozen { phase: MilestonePhase::ReleaseCandidate, .. }));
    assert!(held, "held by the freeze");
    assert_eq!(row("web-w4").waiting_on_prereqs.len(), 1, "blocked on another board's task");
}

#[test]
fn a_completed_milestone_decodes_with_its_removal_history_and_exposure() {
    let history: MilestoneSnapshot = fixture(HISTORY);
    let (_, client) = served(TaskReadOutcome::Milestone(Box::new(history)));
    let query = ShowMilestoneQuery {
        milestone: id("ms-k4p"),
        board: None,
        task_scope: MilestoneTaskScope::All,
        cursor: None,
        limit: None,
    };
    let read = ok(block_on(client.milestone(query.clone())).unwrap());
    assert_eq!(json(&read), serde_json::from_str::<Value>(HISTORY).unwrap());
    assert_eq!(read.milestone.summary.phase, MilestonePhase::Complete);
    assert!(read.boards.iter().all(|b| b.removal_records.len() == 2 && b.removal_exposures.len() == 2));
    assert_eq!(read.post_completion_warnings.len(), 2);

    // Fixture 2c's exposures and warnings as a detail carries them.
    let exposure: Value = serde_json::from_str(EXPOSURE).unwrap();
    let mut snapshot = json(&read);
    snapshot["boards"][0]["removal_exposures"] = exposure["removal_exposures"].clone();
    snapshot["post_completion_warnings"] = exposure["post_completion_warnings"].clone();
    let carried: MilestoneSnapshot = serde_json::from_value(snapshot.clone()).unwrap();
    let (_, client) = served(TaskReadOutcome::Milestone(Box::new(carried)));
    let read = ok(block_on(client.milestone(query)).unwrap());
    assert_eq!(json(&read), snapshot);
    assert_eq!(read.boards[0].removal_exposures[0].watched_prs.len(), 6);
}

#[test]
fn a_removal_preview_and_why_a_task_waits_decode() {
    let preview: RemovalPreview = fixture(PREVIEW);
    let tasks: Vec<TaskId> = preview.items.iter().map(|i| i.task.clone()).collect();
    let (keeper, client) = served(TaskReadOutcome::RemovalPreview(Box::new(preview)));
    let read = ok(block_on(client.removal_preview(&id("ms-k4p"), &tasks, true)).unwrap());
    assert_eq!(json(&read), serde_json::from_str::<Value>(PREVIEW).unwrap());
    assert_eq!(read.items.len(), 5);
    assert_eq!(keeper.0.borrow().published, ["ants.taskread.alice.web"]);

    let why: TaskWhySnapshot = fixture(WHY);
    let (_, client) = served(TaskReadOutcome::TaskWhy(Box::new(why)));
    let read = ok(block_on(client.task_why(&task("web-w4"))).unwrap());
    assert_eq!(json(&read), serde_json::from_str::<Value>(WHY).unwrap());
    assert!(read.focus_hold.is_some() && read.dispatch_rank.is_none());
}

#[test]
fn missing_review_blockers_are_a_typed_public_read() {
    use ants_proto::{ReviewBlocker, ReviewBlockerStatus};
    let id = task("sq-one");
    let review = ReviewBlocker {
        task: id.clone(),
        episode: Some("episode".into()),
        pull_request: "https://hub.example/quang/ants#435".into(),
        head: Some("abcdef".into()),
        verified_nanos: 601_000_000_000,
        status: ReviewBlockerStatus::Gap,
        cause_code: "missing".into(),
        cause: "missing approval".into(),
        next_safe_action: "reopen the review".into(),
    };
    let keeper = Keeper::answering(move |request| {
        assert_eq!(
            request.op,
            TaskReadOp::ReviewBlockers { board: Some("sq".parse().unwrap()), task: Some(id.clone()) }
        );
        TaskReadOutcome::ReviewBlockers { reviews: vec![review.clone()] }
    });
    let client = client(&keeper, true);
    let read = ok(block_on(client.review_blockers(Some(&"sq".parse().unwrap()), Some(&task("sq-one")))).unwrap());
    assert_eq!(read.len(), 1);
    assert_eq!(read[0].status, ReviewBlockerStatus::Gap);
}

#[test]
fn review_blockers_over_http_ask_one_route_for_a_task_a_board_or_all() {
    #[derive(Clone, Default)]
    struct Http(Rc<RefCell<Vec<String>>>);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            assert_eq!((request.method.as_str(), request.body.len()), ("GET", 0));
            let outcome = if request.path.ends_with("board=zz") {
                TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "board zz".into() })
            } else {
                TaskReadOutcome::ReviewBlockers { reviews: Vec::new() }
            };
            self.0.borrow_mut().push(request.path);
            let (request_id, by) = (Uuid::now_v7(), p("alice"));
            let reply = TaskReadReply { request_id, by, route: TaskReadRoute::Person, outcome };
            Box::pin(std::future::ready(Ok(HttpAnswer::new(200, serde_json::to_vec(&reply).unwrap()))))
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("a read opens no stream");
        }
    }
    let http = Http::default();
    let session = Session { account: Some("ACOLONY".into()), ..session("alice", false, Capabilities::all()) };
    let client = Client::new(Rc::new(http.clone()), session);
    let (board, id) = ("sq".parse().unwrap(), task("sq-one.2"));
    for (board, task) in [(None, None), (Some(&board), None), (None, Some(&id)), (Some(&board), Some(&id))] {
        assert!(ok(block_on(client.review_blockers(board, task)).unwrap()).is_empty());
    }
    let denied = block_on(client.review_blockers(Some(&"zz".parse().unwrap()), None)).unwrap();
    assert_eq!(denied, ReadOutcome::Denied(TaskReadDenial::NotFound { what: "board zz".into() }));
    let asked: Vec<_> = http
        .0
        .borrow()
        .iter()
        .map(|path| path.strip_prefix("/v1/colonies/ACOLONY/review-blockers").unwrap().to_owned())
        .collect();
    assert_eq!(asked, ["", "?board=sq", "?task=sq-one.2", "?board=sq&task=sq-one.2", "?board=zz"]);
}

#[test]
fn keeper_only_reads_are_explicitly_unavailable_over_http() {
    struct Http;
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, _: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            panic!("keeper-only reads must not call HTTP or the bus");
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("keeper-only reads must not subscribe to the bus");
        }
    }
    let http = Client::new(Rc::new(Http), session("alice", true, Capabilities::all()));
    let error = block_on(http.read_tasks(TaskReadOp::ResultStacks { urls: vec![] })).unwrap_err();
    assert_eq!(error.kind, ErrorKind::Invalid("result stacks are not available over HTTP".into()));

    let keeper = Keeper::answering(|request| {
        assert_eq!(request.op, TaskReadOp::ResultStacks { urls: vec!["https://hub.example/quang/ants#42".into()] });
        TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "result stacks".into() })
    });
    let bus = client(&keeper, false);
    let op = TaskReadOp::ResultStacks { urls: vec!["https://hub.example/quang/ants#42".into()] };
    assert_eq!(
        block_on(bus.read_tasks(op)).unwrap(),
        TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "result stacks".into() })
    );
}

#[test]
fn a_denial_is_the_keeper_s_answer_and_not_an_error() {
    let envelope: Value = serde_json::from_str(ENVELOPE).unwrap();
    let answered: TaskReadReply = serde_json::from_value(envelope["reply"].clone()).unwrap();
    let asked: TaskReadRequest = serde_json::from_value(envelope["request"].clone()).unwrap();
    let (keeper, client) = served(answered.outcome);
    let read = block_on(client.task_why(&task("hub-42"))).unwrap();
    assert_eq!(read, ReadOutcome::Denied(TaskReadDenial::NotFound { what: "task hub-42".into() }));
    assert_eq!(json(&read), serde_json::json!({ "status": "denied", "denial": "not_found", "what": "task hub-42" }));
    assert_eq!(keeper.0.borrow().published, [asked.subject()], "fixture 6's route");

    // An answer of another kind than asked for is malformed.
    let (_, client) = served(TaskReadOutcome::TaskWhy(Box::new(fixture(WHY))));
    let wrong = block_on(client.milestones(ListMilestonesQuery::default())).unwrap_err();
    assert!(matches!(wrong.kind, ErrorKind::Malformed(ref why) if why.contains("task_why")), "{wrong}");
}

#[test]
fn a_read_goes_on_its_route_s_subjects() {
    let keeper = Keeper::answering(|request| {
        TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: request.reply_subject() })
    });
    let what = |client: &Client| match block_on(client.task_why(&task("hub-42"))).unwrap() {
        ReadOutcome::Denied(TaskReadDenial::NotFound { what }) => what,
        other => panic!("{other:?}"),
    };
    assert_eq!(what(&client(&keeper, true)), subject::taskread_web_reply(&p("alice")));
    assert_eq!(what(&client(&keeper, false)), subject::taskread_human_reply(&p("alice")));
    assert_eq!(keeper.0.borrow().published, ["ants.taskread.alice.web", "ants.taskread.alice.person"]);

    let request = client(&keeper, false).read_request(TaskReadOp::TaskWhy { task: task("hub-42") });
    assert_eq!((request.by, request.route), (p("alice"), TaskReadRoute::Person));
    assert_eq!(request.expires_at - request.requested_at, wait());
}

#[test]
fn a_read_the_credentials_do_not_allow_or_malformed_is_never_sent() {
    let keeper = Keeper::answering(|_| unreachable!("nothing is sent"));
    let without = Capabilities { taskread: false, ..Capabilities::all() };
    let old = Client::new(Rc::new(keeper.clone()), session("alice", true, without));
    let refused = block_on(old.milestones(ListMilestonesQuery::default())).unwrap_err();
    assert_eq!(refused.kind, ErrorKind::CapabilityMissing { capability: "taskread".into() });

    let limit = ListMilestonesQuery { limit: Some(0), ..ListMilestonesQuery::default() };
    let malformed = block_on(client(&keeper, true).milestones(limit)).unwrap_err();
    assert!(matches!(malformed.kind, ErrorKind::Invalid(_)), "{malformed}");
    assert!(keeper.0.borrow().published.is_empty());
}

#[test]
fn concurrent_reads_of_one_human_each_take_their_own_answer() {
    // Two tabs of alice's on one route: each hears every answer on the shared reply subject, the other's first, with
    // an answer to a third request, one on another route, one a stream relayed and one that does not parse.
    let keeper = Keeper::answering(|request| match &request.op {
        TaskReadOp::TaskWhy { task } => TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: task.to_string() }),
        other => panic!("{other:?}"),
    });
    keeper.0.borrow_mut().hold = 2;
    keeper.0.borrow_mut().noise = true;
    let (one, two) = (client(&keeper, true), client(&keeper, true));
    let (ants_1, web_2) = (task("ants-1"), task("web-2"));
    let (first, second) = block_on(async { futures::join!(one.task_why(&ants_1), two.task_why(&web_2)) });
    let denied = |what: &str| ReadOutcome::Denied(TaskReadDenial::NotFound { what: what.into() });
    assert_eq!((first.unwrap(), second.unwrap()), (denied("ants-1"), denied("web-2")));
    assert_eq!(keeper.0.borrow().published.len(), 2);

    // Nothing but others' answers: the read runs out rather than taking one.
    let keeper = Keeper::answering(|_| unreachable!());
    keeper.0.borrow_mut().hold = 2;
    let lone = client(&keeper, true);
    let foreign = TaskReadReply {
        request_id: Uuid::now_v7(),
        by: p("alice"),
        route: TaskReadRoute::Web,
        outcome: TaskReadOutcome::Denied(TaskReadDenial::NotFound { what: "another tab's".into() }),
    };
    let reading = async {
        let read = lone.task_why(&ants_1);
        futures::pin_mut!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
        {
            let mut state = keeper.0.borrow_mut();
            Keeper::deliver(&state, Message::new(foreign.subject(), serde_json::to_vec(&foreign).unwrap()));
            state.held.clear();
            state.wakers.drain(..).for_each(Waker::wake);
        }
        read.await
    };
    let ran_out = block_on(reading).unwrap_err();
    assert_eq!(ran_out.kind, ErrorKind::Api(ApiError::TimedOut));
}

#[test]
fn milestone_writes_are_asked_as_the_fixtures_write_them() {
    let fixtures: Vec<Value> = fixture(REQUESTS);
    let keeper = Keeper::default();
    let client = client(&keeper, true);
    for written in &fixtures {
        let op: TaskOp = serde_json::from_value(written["op"].clone()).unwrap();
        let request = client.task_request(op);
        assert_eq!(request.requester(), Requester::Human(p("alice")));
        assert_eq!(json(&request)["op"], written["op"]);
    }

    // A removal applied against a preview that no longer holds is refused as fixture 2b says.
    let refusal: TaskOutcome = fixture(INVALIDATED);
    keeper.0.borrow_mut().changed = Some(refusal.clone());
    let remove = fixtures.iter().find(|f| f["op"]["op"] == "remove_tasks").unwrap();
    let request = client.task_request(serde_json::from_value(remove["op"].clone()).unwrap());
    let answer = block_on(client.ask_task(&request)).unwrap();
    assert_eq!(answer, Some(refusal));
    assert_eq!(json(&answer), serde_json::from_str::<Value>(INVALIDATED).unwrap());
}
