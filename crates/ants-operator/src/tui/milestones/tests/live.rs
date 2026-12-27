//! The milestones' reads through the shared client against a keeper in memory ([`Keeper`]): the list is read at
//! once, the milestone and the task drilled into as the view opens them; a later read replaces the snapshot shown, so
//! a lead's decision on a late merge shows; a read failing, as while the connection is down, keeps the rows and says
//! they are not updated, until a read after the connection came back succeeds; a read hanging, as a subscription does while the connection is down, fails once
//! its deadline passed; a failure is kept per read, so the
//! list read answering does not hide the milestone's failing, in whichever order they answer; with no milestones read yet, a failure
//! keeps the view out of the nav; credentials that may not ask read nothing.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use ants_client::api::{
    Api, ApiError, BusAdapter, Connect, Events, HttpAnswer, HttpRequest, Message, Pending, Subscription,
};
use ants_client::client::{Client, Session};
use ants_client::device::Capabilities;
use ants_proto::{TaskReadReply, TaskReadRequest};
use futures::FutureExt as _;
use tokio::sync::mpsc;

use super::*;
use crate::tui::milestones::io::{Event, Io};
use crate::tui::model::Key;
use crate::tui::test_support::keys;

#[derive(Default)]
struct State {
    subscribed: Vec<(String, mpsc::UnboundedSender<Message>)>,
    /// What the keeper answers ShowMilestone of ms-k4p.
    detail: Option<MilestoneSnapshot>,
    /// Whether the connection is down: every publish fails.
    down: bool,
    /// Whether ShowMilestone alone fails.
    detail_fails: bool,
    /// Whether subscribing hangs, as a flush does while the connection is down and reconnecting.
    hangs: bool,
    /// The reads asked, in order.
    asked: Vec<TaskReadOp>,
}

/// A keeper in memory answering the reads of the fixtures on their reply subjects.
#[derive(Clone, Default)]
struct Keeper(Rc<RefCell<State>>);

impl Keeper {
    fn answer(&self, op: &TaskReadOp) -> TaskReadOutcome {
        match op {
            TaskReadOp::ListMilestones(_) => TaskReadOutcome::Milestones(Box::new(list())),
            TaskReadOp::ShowMilestone(query) if query.milestone == id("ms-k4p") => {
                let detail = self.0.borrow().detail.clone().unwrap_or_else(snapshot);
                TaskReadOutcome::Milestone(Box::new(detail))
            }
            TaskReadOp::TaskWhy { .. } => TaskReadOutcome::TaskWhy(Box::new(parse(&WHY))),
            _ => TaskReadOutcome::Denied(ants_proto::TaskReadDenial::NotFound { what: "the fixture".into() }),
        }
    }

    fn asked(&self) -> Vec<TaskReadOp> {
        std::mem::take(&mut self.0.borrow_mut().asked)
    }
}

struct Heard(mpsc::UnboundedReceiver<Message>);

impl Subscription for Heard {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Message, ApiError>> {
        let wait = wait.unwrap_or(Duration::MAX);
        async move {
            match tokio::time::timeout(wait, self.0.recv()).await {
                Ok(Some(message)) => Ok(message),
                Ok(None) => Err(ApiError::Closed),
                Err(_) => Err(ApiError::TimedOut),
            }
        }
        .boxed_local()
    }
}

impl Api for Keeper {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        ants_client::api::call(self, request)
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        ants_client::api::stream(self, request)
    }
}

impl BusAdapter for Keeper {
    fn connect(&self, _: Connect) -> Pending<'_, Result<(), ApiError>> {
        async { Ok(()) }.boxed_local()
    }

    fn publish(&self, message: Message) -> Pending<'_, Result<(), ApiError>> {
        async move {
            let request: TaskReadRequest = serde_json::from_slice(&message.payload).unwrap();
            let detail_fails = self.0.borrow().detail_fails && matches!(request.op, TaskReadOp::ShowMilestone(_));
            if self.0.borrow().down || detail_fails {
                return Err(ApiError::Closed);
            }
            assert_eq!(message.subject, request.subject());
            let outcome = self.answer(&request.op);
            let reply = TaskReadReply { request_id: request.id, by: request.by.clone(), route: request.route, outcome };
            let on = request.reply_subject();
            let mut state = self.0.borrow_mut();
            state.asked.push(request.op);
            let answer = Message::new(on.clone(), serde_json::to_vec(&reply).unwrap());
            for (subject, sender) in &state.subscribed {
                if *subject == on {
                    let _ = sender.send(answer.clone());
                }
            }
            Ok(())
        }
        .boxed_local()
    }

    fn subscribe(&self, subject: String) -> Pending<'_, Result<Box<dyn Subscription>, ApiError>> {
        async move {
            if self.0.borrow().hangs {
                std::future::pending::<()>().await;
            }
            let (sender, receiver) = mpsc::unbounded_channel();
            self.0.borrow_mut().subscribed.push((subject, sender));
            Ok(Box::new(Heard(receiver)) as Box<dyn Subscription>)
        }
        .boxed_local()
    }

    fn request(&self, _: Message, _: Duration) -> Pending<'_, Result<Message, ApiError>> {
        unreachable!("the reads publish and subscribe")
    }
}

fn reads(keeper: &Keeper) -> Io {
    let session = Session {
        human: "alice".parse().unwrap(),
        domain: None,
        account: None,
        name: "ants-chat".into(),
        capabilities: Capabilities::all(),
        web: false,
    };
    Io::new(Some(Client::new(Rc::new(keeper.clone()), session)))
}

/// The next `n` answers, handed to `m` in the order they came.
async fn hand(io: &mut Io, m: &mut Model, n: usize) -> Vec<Event> {
    let mut events = Vec::new();
    for _ in 0..n {
        let Event(op, outcome) =
            tokio::time::timeout(Duration::from_secs(60), io.next()).await.expect("a read answers");
        m.milestones_event(Event(op.clone(), outcome.clone()));
        events.push(Event(op, outcome));
    }
    events
}

/// The next `n` answers, waited for all at once.
async fn answers(io: &mut Io, n: usize) -> Vec<Event> {
    let mut events = Vec::new();
    for _ in 0..n {
        events.push(tokio::time::timeout(Duration::from_secs(60), io.next()).await.expect("a read answers"));
    }
    events
}

fn kind(op: &TaskReadOp) -> u8 {
    match op {
        TaskReadOp::ListMilestones(_) => 0,
        TaskReadOp::ShowMilestone(_) => 1,
        _ => 2,
    }
}

fn kinds(ops: &[TaskReadOp]) -> Vec<u8> {
    let mut kinds: Vec<u8> = ops.iter().map(kind).collect();
    kinds.sort_unstable();
    kinds
}

#[tokio::test]
async fn the_view_follows_the_keeper_and_says_when_it_is_not_updated() {
    let keeper = Keeper::default();
    let mut io = reads(&keeper);
    let mut m = model();
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    assert_eq!(kinds(&keeper.asked()), [0], "the list, at once");
    m.select(nav::Item::Milestones);
    m.focus = Focus::View;
    keys(&mut m, [Key::Enter]);
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    assert_eq!(keeper.asked(), [io::show(id("ms-k4p"))], "the milestone opened, with its open tasks");
    let shown = text(m.data.milestones.as_ref().unwrap(), &Pane::Milestone(id("ms-k4p")));
    assert!(!shown.contains("late merge"), "{shown}");

    keeper.0.borrow_mut().down = true;
    io.refresh();
    let failed = hand(&mut io, &mut m, 2).await;
    assert!(failed.iter().all(|Event(_, outcome)| outcome.is_err()), "{failed:?}");
    let milestones = m.data.milestones.as_ref().unwrap();
    assert_eq!(text(milestones, &Pane::Milestone(id("ms-k4p"))), shown, "the rows stay");
    let drawn = screen(&m, 120, 20);
    assert!(drawn.contains(" not updated: "), "{drawn}");

    let mut decided_snapshot = snapshot();
    let mut warning: ants_proto::LateMergeWarning = serde_json::from_value(
        serde_json::from_str::<serde_json::Value>(&HISTORY).unwrap()["post_completion_warnings"][0].clone(),
    )
    .unwrap();
    warning.resolution = Some(decided());
    decided_snapshot.post_completion_warnings.push(warning);
    {
        let mut state = keeper.0.borrow_mut();
        state.down = false;
        state.detail = Some(decided_snapshot);
    }
    io.refresh();
    hand(&mut io, &mut m, 2).await;
    assert_eq!(kinds(&keeper.asked()), [0, 1], "everything again once the connection is back");
    let drawn = screen(&m, 120, 40);
    assert!(!drawn.contains("not updated"), "{drawn}");
    let shown = text(m.data.milestones.as_ref().unwrap(), &Pane::Milestone(id("ms-k4p")));
    assert!(
        shown.contains("    decided by quang at 2027-01-15 09:00Z: acknowledged, scope unchanged: landed after the release[2J, harmless"),
        "the lead's decision, sanitized: {shown}"
    );

    keys(&mut m, [Key::Right, Key::Enter]);
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    assert_eq!(keeper.asked(), [TaskReadOp::TaskWhy { task: task("ants-a1") }], "why the task shown is not ready");
}

#[tokio::test(start_paused = true)]
async fn the_list_and_what_is_shown_are_read_again_every_while() {
    let keeper = Keeper::default();
    let mut io = reads(&keeper);
    let mut m = model();
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    m.select(nav::Item::Milestones);
    m.focus = Focus::View;
    keys(&mut m, [Key::Enter]);
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    keys(&mut m, [Key::Right, Key::Enter]);
    io.watch(m.milestones_wanted());
    assert_eq!(page(&m).wanted(), io::Wanted { milestone: Some(id("ms-k4p")), task: Some(task("ants-a1")) });
    // The interval's first tick comes at once: drain until the reads started so far are answered.
    while tokio::time::timeout(Duration::from_secs(1), io.next()).await.is_ok() {}
    keeper.asked();
    for round in 0..2 {
        let started = tokio::time::Instant::now();
        hand(&mut io, &mut m, 3).await;
        assert!(started.elapsed() >= io::READ_EVERY - Duration::from_secs(1), "round {round}: {:?}", started.elapsed());
        assert_eq!(kinds(&keeper.asked()), [0, 1, 2], "round {round}: the list, the milestone and the task's why");
    }
}

#[tokio::test]
async fn a_failure_before_any_read_keeps_the_view_out_of_the_nav() {
    let keeper = Keeper::default();
    keeper.0.borrow_mut().down = true;
    let mut io = reads(&keeper);
    let mut m = model();
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    assert!(m.data.milestones.is_none());
    assert!(!nav::items(&m.data, &m.nav, at(0)).contains(&nav::Item::Milestones));
}

#[tokio::test]
async fn without_a_client_nothing_is_read() {
    let mut io = Io::new(None);
    io.watch(io::Wanted { milestone: Some(id("ms-k4p")), task: None });
    io.refresh();
    assert!(tokio::time::timeout(Duration::from_millis(50), io.next()).await.is_err());
}

#[tokio::test]
async fn the_list_answering_does_not_hide_a_milestone_read_failing() {
    let keeper = Keeper::default();
    let mut io = reads(&keeper);
    let mut m = model();
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    m.select(nav::Item::Milestones);
    m.focus = Focus::View;
    keys(&mut m, [Key::Enter]);
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    keeper.0.borrow_mut().detail_fails = true;
    io.refresh();
    let mut events = answers(&mut io, 2).await;
    events.sort_by_key(|Event(op, _)| kind(op));
    let [list, detail] = <[Event; 2]>::try_from(events).unwrap();
    assert!(list.1.is_ok() && detail.1.is_err(), "{list:?} {detail:?}");
    let before = m.data.milestones.clone();
    for order in [[&list, &detail], [&detail, &list]] {
        m.data.milestones.clone_from(&before);
        for Event(op, outcome) in order {
            m.milestones_event(Event(op.clone(), outcome.clone()));
        }
        assert!(screen(&m, 120, 20).contains(" not updated: "), "whichever answers last: {order:?}");
        let milestones = m.data.milestones.as_ref().unwrap();
        assert_eq!(milestones.not_updated(&io::Wanted::default()), None, "the list is current: {order:?}");
    }
    keeper.0.borrow_mut().detail_fails = false;
    io.refresh();
    hand(&mut io, &mut m, 2).await;
    assert!(!screen(&m, 120, 20).contains("not updated"), "the milestone read again");
}

#[tokio::test(start_paused = true)]
async fn a_read_hanging_while_the_connection_is_down_fails_at_its_deadline() {
    let keeper = Keeper::default();
    let mut io = reads(&keeper);
    let mut m = model();
    io.watch(m.milestones_wanted());
    hand(&mut io, &mut m, 1).await;
    m.select(nav::Item::Milestones);
    m.focus = Focus::View;
    keeper.0.borrow_mut().hangs = true;
    io.refresh();
    let started = tokio::time::Instant::now();
    let [Event(op, outcome)] = <[Event; 1]>::try_from(hand(&mut io, &mut m, 1).await).unwrap();
    assert_eq!(op, io::list());
    assert_eq!(started.elapsed(), io::READ_WAIT, "failed at the deadline, not before nor later");
    assert_eq!(outcome.unwrap_err(), "no answer in 10 s");
    let drawn = screen(&m, 120, 20);
    assert!(drawn.contains(" not updated: no answer in 10 s "), "{drawn}");
}
