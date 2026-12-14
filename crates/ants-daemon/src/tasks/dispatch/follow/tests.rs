//! Tests of the dispatcher's loop over a server: a task assigned to an idle ant starts its attempt, the keeper's, and
//! wakes the ant from ants on the attempt's thread, with no message sent by anyone; of two daemons pulling one pool task
//! one attempt starts and one ant is woken, and an ant joining a team pulls from its pool within a retry, nothing else
//! changing on the queue; an ant with nothing due, or paused, is sent nothing; a fired wait wakes the
//! ant again on its attempt's thread, once, and one the person waited on answered wakes it not at all; and a start
//! refused on a paused board leaves the board's tasks unstarted until it reads unpaused, within a retry, its queue entry
//! unchanged; an attempt started while the colony's settings or the ant's own key say trails optional is exempt,
//! closed done with neither a trail run nor a reason; and a new thread starts in the channel its board names, the ant
//! joined by the channel manager and its top-level post stored before the wake, or, the channel missing, is an
//! ordinary one, the wake and the task's log saying why; an ant whose own harness is held, signed out, limited or
//! failing, starts attempts when a fallback is up that takes them, one enforcing the trail gate any, one not only an
//! attempt needing no trail, and none otherwise, the tasks needing a trail behind it passed over without using up the steps
//! of a take-up.

use ants_proto::{
    Assignee, AttemptTrails, DueReason, Envelope, Requester, Resolution, TaskChange, TaskId, TaskOp, TaskRequest,
    TrailExemption, TrailRule, WaitKind, WaitOutcome, WaitSpec,
};
use ants_test_support::{NatsServer, user as p};

use super::super::Fallbacks;
use super::*;
use crate::bus;
use crate::pool::SessionStore;
use crate::tasks::attempts::tests::{Sent, quiet};
use crate::tasks::keeper::Asker;
use crate::tasks::keeper::tests::{applied, bus_with_board, create, human};

/// How often the dispatchers of the tests read the queue again at least: short, so that what they do on a retry, and
/// what they leave undone within a [`quiet`] moment, takes many of them.
const RETRY: Duration = Duration::from_millis(20);

/// One ant's daemon: its connection, its keeper of its own, its dispatcher's settings, its wakes and what they sent.
struct Daemon {
    ant: UserId,
    client: async_nats::Client,
    js: jetstream::Context,
    stores: Stores,
    keeping: Keeping,
    settings: Settings,
    trails: crate::colony::settings::TrailSwitches,
    wakes: OwnWakes,
    sent: Sent,
    /// What holds its harness, and the fallbacks answering meanwhile, as the dispatcher reads it.
    hold: std::cell::Cell<Hold>,
}

impl Daemon {
    /// The daemon of `ant` over `server`, with `capabilities`, keeping the log itself.
    async fn of(server: &NatsServer, ant: &str, capabilities: &[&str]) -> Self {
        let (client, js) = bus::connect(&server.url, None, None, &p(ant), "test").await.unwrap();
        let sent = Sent::default();
        let marks = bus::ensure_attempts(&js, None, &p(ant)).await.unwrap();
        let wakes = OwnWakes::of(&p(ant), &js, sent.outbox(), SessionStore::memory(), marks);
        let capabilities = capabilities.iter().map(|c| (*c).to_owned()).collect();
        let stores = Stores::served(&js, None, &p(ant)).await.expect("a bus keeping the task queue");
        let keeping = Keeping::local(client.clone(), js.clone(), None);
        let settings = Settings { capabilities, ..Settings::default() };
        let trails = crate::colony::settings::TrailSwitches::default();
        Self {
            ant: p(ant),
            client,
            js,
            stores,
            keeping,
            settings,
            trails,
            wakes,
            sent,
            hold: std::cell::Cell::default(),
        }
    }

    /// Run its dispatcher, paused or not as `pause` says, while `body` runs.
    fn running<'a, T>(
        &'a self,
        pause: &crate::pause::Pause,
        body: impl Future<Output = T> + 'a,
    ) -> std::pin::Pin<Box<dyn Future<Output = T> + 'a>> {
        let pause = pause.clone();
        Box::pin(async move { self.run_while(pause, body).await })
    }

    async fn run_while<T>(&self, pause: crate::pause::Pause, body: impl Future<Output = T>) -> T {
        let dispatcher = Dispatcher {
            ant: &self.ant,
            js: &self.js,
            stores: self.stores.clone(),
            keeping: self.keeping.clone(),
            machine: "m1".parse().unwrap(),
            settings: self.settings.clone(),
            pause,
            wakes: self.wakes.clone(),
            trails: self.trails.clone(),
            retry: RETRY,
            entries: None,
            channels: crate::chanadm::nats_admin(self.client.clone(), self.js.clone()),
        };
        tokio::select! {
            () = dispatcher.run(|| self.hold.get()) => unreachable!("the dispatcher runs until dropped"),
            out = body => out,
        }
    }

    fn sent(&self) -> Vec<Envelope> {
        self.sent.all()
    }

    /// Wait for its wakes to have sent `n` envelopes.
    async fn until_sent(&self, n: usize) -> Vec<Envelope> {
        self.sent.until(n).await
    }
}

/// Ask `asker` to make `ask`: the task it changed.
async fn make(asker: &Asker, ask: TaskRequest) -> TaskId {
    applied(asker.ask(&ask).await.unwrap()).0
}

fn assigned_to(ant: &str, title: &str) -> TaskRequest {
    create(&human(), title, |d| d.assignee = Some(Assignee::Ant { ant: p(ant) }))
}

fn running() -> crate::pause::Pause {
    crate::pause::Pause::new(false)
}

#[tokio::test]
async fn an_assignment_to_an_idle_ant_starts_its_attempt_and_wakes_it() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    let task = dev_b
        .running(&running(), async {
            quiet().await;
            assert!(!dev_b.keeping.is_open(), "nothing due, no keeper of its own opened");
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            dev_b.until_sent(1).await;
            quiet().await;
            task
        })
        .await;

    assert!(dev_b.keeping.is_open(), "opened by the first start");
    let sent = dev_b.sent();
    assert_eq!(sent.len(), 1, "one wake: {sent:?}");
    let wake = &sent[0];
    assert_eq!((&wake.from, &wake.to, wake.wake_provider()), (&p("dev-b"), &p("dev-b"), Some("ants")));
    assert!(wake.text.contains(task.as_str()) && wake.text.contains("Port the slider"), "{}", wake.text);
    assert!(wake.text.contains(crate::tasks::note::TURN_END_RULE));
    assert_eq!(wake.turn_budget, ants_proto::DEFAULT_TURN_BUDGET, "a fresh turn budget");
    let history = stores.task(&task).await.unwrap().unwrap();
    let attempt = history.task.live_attempt().expect("a live attempt");
    assert_eq!((&attempt.ant, &attempt.thread), (&p("dev-b"), &wake.thread_id), "the wake is on the attempt's thread");
    assert_eq!(history.task.attempts, 1);
    let held: Vec<_> = stores.due(&p("dev-b")).await.unwrap().into_iter().map(|d| d.reason).collect();
    assert_eq!(held, vec![DueReason::Running]);
}

#[tokio::test]
async fn two_daemons_pulling_one_pool_task_start_one_attempt() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let teams = crate::teams::open(&js, None).await.unwrap();
    let (mut directory, last) = crate::teams::read_checked(&teams).await.unwrap();
    directory.add(&p("backend"), &p("dev-c")).unwrap();
    assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &["rust"]).await;
    let dev_c = Daemon::of(&server, "dev-c", &["Rust"]).await;

    let pulled = async {
        // Both dispatchers are following their queues when the task comes.
        quiet().await;
        let task = make(&keeper, create(&human(), "Pool work", |d| d.area = Some("rust".to_owned()))).await;
        tokio::select! {
            _ = dev_b.until_sent(1) => {}
            _ = dev_c.until_sent(1) => {}
        }
        // The other, if it started one too, has done so within a quiet moment.
        quiet().await;
        task
    };
    let task = dev_b.running(&running(), dev_c.running(&running(), pulled)).await;

    let (b, c) = (dev_b.sent().len(), dev_c.sent().len());
    assert_eq!(b + c, 1, "one ant woken: dev-b {b}, dev-c {c}");
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.attempts, 1, "one attempt");
    let winner = if b == 1 { "dev-b" } else { "dev-c" };
    assert_eq!(history.task.live_attempt().unwrap().ant, p(winner));
}

#[tokio::test]
async fn an_ant_with_nothing_due_or_paused_is_sent_nothing() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &["rust"]).await;

    let mine = dev_b
        .running(&crate::pause::Pause::new(true), async {
            // Another ant's task, and pool tasks of an area dev-b lacks or of none: nothing for dev-b.
            make(&keeper, assigned_to("dev-a", "Not mine")).await;
            make(&keeper, create(&human(), "Go work", |d| d.area = Some("go".to_owned()))).await;
            make(&keeper, create(&human(), "No area", |_| {})).await;
            quiet().await;
            assert!(dev_b.sent().is_empty(), "nothing due, nothing sent: {:?}", dev_b.sent());
            // Its own task, while paused: nothing either.
            let mine = make(&keeper, assigned_to("dev-b", "Mine")).await;
            quiet().await;
            mine
        })
        .await;
    assert!(dev_b.sent().is_empty(), "nothing sent while paused: {:?}", dev_b.sent());
    assert_eq!(stores.task(&mine).await.unwrap().unwrap().task.attempts, 0);

    // Resumed, it starts its own task, and only that.
    let sent = dev_b.running(&running(), dev_b.until_sent(1)).await;
    assert!(sent[0].text.contains(mine.as_str()), "{}", sent[0].text);
}

#[tokio::test]
async fn a_fired_wait_wakes_the_ant_again_on_its_thread_once() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Await CI")).await;
            let started = dev_b.until_sent(1).await;
            let fence = stores.task(&task).await.unwrap().unwrap().task.live_attempt().unwrap().fence;
            let change = |change: TaskChange| {
                let mut ask =
                    TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change });
                ask.fence = Some(fence);
                ask
            };
            let deadline = chrono::Utc::now() + chrono::TimeDelta::hours(1);
            let wait = WaitSpec { kind: WaitKind::CiRun, on: Some("ci-7".to_owned()), deadline };
            make(&keeper, change(TaskChange::WaitSet { wait })).await;
            quiet().await;
            assert_eq!(dev_b.sent().len(), 1, "parked, nothing to wake");
            make(&keeper, change(TaskChange::WaitFired { outcome: WaitOutcome::Fired, output: None })).await;
            let sent = dev_b.until_sent(2).await;
            assert_eq!(sent[1].thread_id, started[0].thread_id, "on the attempt's thread");
            assert!(sent[1].text.contains("ci run ci-7") && sent[1].text.contains("it happened"), "{}", sent[1].text);
            assert!(sent[1].text.contains("Await CI") && sent[1].text.contains(crate::tasks::note::TURN_END_RULE));
            quiet().await;
            assert_eq!(dev_b.sent().len(), 2, "woken once for the firing");
            // A wait on a person that the person answered: the answer is the ant's prompt, so no wake follows.
            let wait = WaitSpec { kind: WaitKind::Person, on: Some("human".to_owned()), deadline };
            make(&keeper, change(TaskChange::WaitSet { wait })).await;
            make(&keeper, change(TaskChange::WaitFired { outcome: WaitOutcome::Answered, output: None })).await;
            quiet().await;
            assert_eq!(dev_b.sent().len(), 2, "no wake for an answer: {:?}", dev_b.sent());
        })
        .await;
}

#[tokio::test]
async fn a_lead_supplies_input_under_the_current_attempt_and_wait_and_wakes_it_once() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client.clone(), &js, None).await.unwrap();
    let other_keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    dev_b
        .running(&running(), async {
            let id = make(&keeper, assigned_to("dev-b", "Use the SVG")).await;
            let started = dev_b.until_sent(1).await;
            let fence = stores.last(&id).await.unwrap().unwrap().live_attempt().unwrap().fence;
            let change = |change| {
                let mut ask =
                    TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: id.clone(), change });
                ask.fence = Some(fence);
                ask
            };
            let lead = Requester::Ant(p("dev-a"));
            let input = "assets/draft icon.svg";
            let supply = |by: &Requester, task: &ants_proto::Task| {
                TaskRequest::supply_input(by, task, None, input.to_owned()).unwrap()
            };
            let wait_on = |kind| TaskChange::WaitSet {
                wait: WaitSpec {
                    kind,
                    on: Some(ants_test_support::human().to_string()),
                    deadline: chrono::Utc::now() + chrono::TimeDelta::hours(1),
                },
            };
            let read = async || stores.last(&id).await.unwrap().unwrap();

            make(&keeper, change(wait_on(WaitKind::Input))).await;
            let stale = supply(&lead, &read().await);
            make(&keeper, change(wait_on(WaitKind::Person))).await;
            let refused = |outcome| assert!(matches!(outcome, Some(TaskOutcome::Refused { .. })), "{outcome:?}");
            refused(keeper.ask(&stale).await.unwrap());
            assert!(read().await.wait.unwrap().is_armed(), "the handoff cannot satisfy a personal reply");

            make(&keeper, change(wait_on(WaitKind::Input))).await;
            refused(other_keeper.ask(&stale).await.unwrap());
            let parked = read().await;
            for by in [Requester::Ant(p("dev-b")), Requester::Ant(p("dev-c")), Requester::Human(p("other"))] {
                let denied = keeper.ask(&supply(&by, &parked)).await.unwrap();
                assert!(matches!(
                    denied,
                    Some(TaskOutcome::Refused { refusal: ants_proto::TaskRefusal::NotAllowed { .. } })
                ));
            }
            let request = supply(&lead, &parked);
            let expired_attempt =
                TaskRequest { id: ants_proto::Uuid::now_v7(), fence: Some(fence + 1), ..request.clone() };
            refused(keeper.ask(&expired_attempt).await.unwrap());
            refused(
                keeper
                    .ask(&change(TaskChange::WaitFired { outcome: WaitOutcome::Deadline, output: None }))
                    .await
                    .unwrap(),
            );
            make(&keeper, change(TaskChange::Noted { note: input.to_owned() })).await;
            assert_eq!(dev_b.sent().len(), 1, "the attempted handoffs and note left the task parked");

            let (given, repeated) = tokio::join!(keeper.ask(&request), other_keeper.ask(&request));
            let (given, repeated) = (given.unwrap(), repeated.unwrap());
            assert_eq!(given, repeated, "a repeat gets the first answer even through another keeper");
            assert!(matches!(given, Some(TaskOutcome::Applied { .. })));
            refused(keeper.ask(&TaskRequest { id: ants_proto::Uuid::now_v7(), ..request }).await.unwrap());
            let sent = dev_b.until_sent(2).await;
            assert_eq!(sent[1].thread_id, started[0].thread_id);
            assert!(sent[1].text.contains("Input supplied by dev-a") && sent[1].text.contains(input), "{sent:?}");
            let history = stores.task(&id).await.unwrap().unwrap();
            assert_eq!(history.task.live_attempt().unwrap().fence, fence);
            let supplied: Vec<_> = history
                .events
                .iter()
                .filter(|(_, event)| matches!(&event.change, TaskChange::InputSupplied { .. }))
                .collect();
            assert_eq!(supplied.len(), 1);
            assert_eq!(supplied[0].1.by, p("dev-a"));
            quiet().await;
            assert_eq!(dev_b.sent().len(), 2, "one start and one resumed turn");
        })
        .await;
}

#[tokio::test]
async fn a_paused_board_starts_nothing_until_resumed_with_its_entry_unchanged() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let mine = make(&keeper, assigned_to("dev-b", "Mine")).await;
    // Open dev-b's keeper now, so that its first repair of the queue comes before the pause, leaving the entry due.
    let nothing = TaskRequest::new(
        &Requester::Ant(p("dev-b")),
        TaskOp::Change { task: "sq-zzz".parse().unwrap(), change: TaskChange::Noted { note: "-".to_owned() } },
    );
    dev_b.keeping.ask(&nothing).await.unwrap();
    crate::tasks::keeper::tests::guards::set_paused(&stores, true).await;

    let unchanged = dev_b
        .running(&running(), async {
            quiet().await;
            assert!(dev_b.sent().is_empty(), "nothing started on a paused board: {:?}", dev_b.sent());
            let entry = stores.due(&p("dev-b")).await.unwrap();
            // Resumed, with nothing in the queue changing, the board read again within a retry starts the task.
            crate::tasks::keeper::tests::guards::set_paused(&stores, false).await;
            dev_b.until_sent(1).await;
            entry
        })
        .await;
    assert_eq!(unchanged.iter().map(|d| (&d.task, d.reason)).collect::<Vec<_>>(), vec![(&mine, DueReason::Ready)]);
    assert_eq!(stores.task(&mine).await.unwrap().unwrap().task.attempts, 1);
}

/// The trail rule of the attempt `daemon`'s dispatcher starts on a new task assigned to it, which is then closed done
/// under it with neither a trail run nor a reason: whether the keeper took that close. A refused one is closed failed,
/// which is never refused, so the next task starts.
async fn started_and_done(daemon: &Daemon, keeper: &Asker, stores: &Stores, title: &str) -> (AttemptTrails, bool) {
    let before = daemon.sent().len();
    let task = daemon
        .running(&running(), async {
            let task = make(keeper, assigned_to(daemon.ant.as_str(), title)).await;
            daemon.until_sent(before + 1).await;
            task
        })
        .await;
    let attempt = stores.task(&task).await.unwrap().unwrap().task.attempt.expect("an attempt");
    let done = TaskChange::Closed { resolution: Resolution::Done, reason: "done".to_owned(), verdict: None };
    let close = |change| {
        let mut close =
            TaskRequest::new(&Requester::Ant(daemon.ant.clone()), TaskOp::Change { task: task.clone(), change });
        close.fence = Some(attempt.fence);
        close
    };
    let closed = matches!(keeper.ask(&close(done)).await.unwrap(), Some(ants_proto::TaskOutcome::Applied { .. }));
    if !closed {
        let failed = TaskChange::Closed { resolution: Resolution::Failed, reason: "no".to_owned(), verdict: None };
        applied(keeper.ask(&close(failed)).await.unwrap());
    }
    (attempt.trails, closed)
}

#[tokio::test]
async fn a_colony_or_an_ant_saying_trails_optional_starts_attempts_closed_done_without_a_trail() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    js.create_stream(crate::hub::colony_settings_config()).await.unwrap();
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let settings = crate::colony::settings::open(&js, None).await.unwrap();
    let mut dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let reader = crate::colony::settings::Reader::open(&dev_b.js, None).await.unwrap();
    dev_b.trails.colony = Some(reader);

    let (trails, closed) = started_and_done(&dev_b, &keeper, &stores, "Needs a trail").await;
    assert_eq!((trails, closed), (AttemptTrails::Required, false), "required everywhere: done is refused");

    crate::colony::settings::modify(&settings, &p("alice"), |s| s.trails = TrailRule::Optional).await.unwrap();
    let (trails, closed) = started_and_done(&dev_b, &keeper, &stores, "Colony exempt").await;
    assert_eq!(trails, AttemptTrails::Exempt { by: TrailExemption::Colony }, "read at the attempt's start");
    assert!(closed, "an exempt attempt closes done with no trail");

    crate::colony::settings::modify(&settings, &p("alice"), |s| s.trails = TrailRule::Required).await.unwrap();
    dev_b.trails.ant = TrailRule::Optional;
    let (trails, closed) = started_and_done(&dev_b, &keeper, &stores, "Ant exempt").await;
    assert_eq!(trails, AttemptTrails::Exempt { by: TrailExemption::Ant });
    assert!(closed);
}

/// Make the board sq name `channel`.
async fn board_names(stores: &Stores, channel: &str) {
    let mut board = stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.channel = Some(channel.parse().unwrap());
    stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_new_thread_starts_in_the_channel_its_board_names_the_ant_joined_by_the_channel_manager() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let ops: ants_proto::ChannelId = "ops".parse().unwrap();
    let stream = bus::ensure_stream(&js).await.unwrap();
    let channels = bus::ensure_channels(&js).await.unwrap();
    let entry = ants_proto::ChannelEntry::new(ops.clone());
    channels.put(entry.key(), serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let colony = bus::ensure_colony(&js, ants_proto::COLONY_TTL).await.unwrap();
    let listed = ants_test_support::colony_entry("dev-b", "m1");
    colony.put("dev-b", serde_json::to_vec(&listed).unwrap().into()).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    board_names(&stores, "ops").await;
    let manager = tokio::spawn(crate::chanadm::serve(
        client.clone(),
        js.clone(),
        crate::mcp::jetstream_colony(js.clone()),
        crate::people::humans::Registry::new(ants_test_support::human()),
        crate::people::behalf::Records::new(js.clone(), None, None),
        stores.clone(),
    ));
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    let (task, root) = dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            dev_b.until_sent(1).await;
            // Stored before the wake went.
            let root = stream.direct_get_last_for_subject(ants_proto::subject::chan(&ops, &p("dev-b"))).await.unwrap();
            (task, serde_json::from_slice::<ants_proto::ChannelPost>(&root.payload).unwrap())
        })
        .await;
    manager.abort();

    let wake = &dev_b.sent()[0];
    assert_eq!((&root.thread_id, root.task.as_ref(), &root.from), (&wake.thread_id, Some(&task), &p("dev-b")));
    assert!(root.mentions.is_empty() && root.text == format!("Working on {task}: Port the slider"), "{root:?}");
    assert!(!wake.text.contains("ordinary"), "{}", wake.text);
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.live_attempt().unwrap().thread, wake.thread_id);
    assert_eq!(history.task.thread_channel(&wake.thread_id), Some(&ops), "the channel recorded at the start");
    let joined: ants_proto::ChannelEntry =
        serde_json::from_slice(&channels.get("ops").await.unwrap().unwrap()).unwrap();
    assert_eq!(joined.members, vec![p("dev-b")]);
}

#[tokio::test]
async fn a_board_naming_a_missing_channel_starts_an_ordinary_thread_and_says_why() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    bus::ensure_channels(&js).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    board_names(&stores, "gone").await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;

    let task = dev_b
        .running(&running(), async {
            let task = make(&keeper, assigned_to("dev-b", "Port the slider")).await;
            dev_b.until_sent(1).await;
            task
        })
        .await;

    let wake = &dev_b.sent()[0];
    let why = format!(
        "The thread of {task} is an ordinary one, not in #gone, which board sq names: the channel does not exist."
    );
    assert!(wake.text.ends_with(&format!("[ants] {why}")), "{}", wake.text);
    let history = stores.task(&task).await.unwrap().unwrap();
    assert_eq!(history.task.thread_channel(&wake.thread_id), None);
    let noted = history.events.iter().any(|(_, e)| matches!(&e.change, TaskChange::Noted { note } if *note == why));
    assert!(noted, "the task's log says why: {:?}", history.events);
}

#[tokio::test]
async fn an_ant_joining_a_team_pulls_from_its_pool_within_a_retry() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let dev_c = Daemon::of(&server, "dev-c", &["rust"]).await;

    dev_c
        .running(&running(), async {
            quiet().await;
            let teams = crate::teams::open(&js, None).await.unwrap();
            let (mut directory, last) = crate::teams::read_checked(&teams).await.unwrap();
            directory.add(&p("backend"), &p("dev-c")).unwrap();
            assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
            make(&keeper, create(&human(), "Pool work", |d| d.area = Some("rust".to_owned()))).await;
            dev_c.until_sent(1).await;
        })
        .await;
}

#[tokio::test]
async fn an_ant_whose_harness_is_held_starts_what_a_fallback_up_takes() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let mut dev_b = Daemon::of(&server, "dev-b", &[]).await;
    dev_b.settings.max_building = 2;
    let task = make(&keeper, assigned_to("dev-b", "Held work")).await;
    let attempts = || async { stores.task(&task).await.unwrap().unwrap().task.attempts };

    for held in [Held::Limited, Held::SignedOut, Held::Failing] {
        dev_b.hold.set(Hold { held: Some(held), fallbacks: Fallbacks::Down });
        dev_b.running(&running(), quiet()).await;
        assert!(dev_b.sent().is_empty(), "{held:?}, no fallback up: nothing sent");
        dev_b.hold.set(Hold { held: Some(held), fallbacks: Fallbacks::Plain });
        dev_b.running(&running(), quiet()).await;
        assert!(dev_b.sent().is_empty(), "{held:?}, no fallback enforcing the gate: a task needing a trail waits");
        assert_eq!(attempts().await, 0, "and no attempt was started for it");
    }

    dev_b.hold.set(Hold { held: Some(Held::Paused), fallbacks: Fallbacks::Gating });
    dev_b.running(&running(), quiet()).await;
    assert!(dev_b.sent().is_empty(), "a pause is not answered by a fallback");

    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Gating });
    let sent = dev_b.running(&running(), dev_b.until_sent(1)).await;
    assert!(sent[0].text.contains(task.as_str()), "{}", sent[0].text);
    assert_eq!(attempts().await, 1, "started on the fallback enforcing the gate");

    dev_b.trails.ant = TrailRule::Optional;
    let exempt = make(&keeper, assigned_to("dev-b", "Needs no trail")).await;
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Down });
    dev_b.running(&running(), quiet()).await;
    assert_eq!(stores.task(&exempt).await.unwrap().unwrap().task.attempts, 0, "no fallback up, nothing starts");
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Plain });
    let sent = dev_b.running(&running(), dev_b.until_sent(2)).await;
    assert!(sent[1].text.contains(exempt.as_str()), "a fallback not enforcing the gate takes an attempt needing none");
}

#[tokio::test]
async fn a_task_needing_no_trail_starts_behind_more_tasks_needing_one_than_a_take_up_has_steps() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = bus_with_board(&server).await;
    let keeper = Asker::local(client, &js, None).await.unwrap();
    let stores = Stores::open(&js, None).await.unwrap();
    let dev_b = Daemon::of(&server, "dev-b", &[]).await;
    let mut gated = Vec::new();
    for n in 0..STEPS + 2 {
        gated.push(make(&keeper, assigned_to("dev-b", &format!("Needs a trail {n}"))).await);
    }
    let decision = make(
        &keeper,
        create(&human(), "Needs no trail", |d| {
            d.kind = ants_proto::TaskKind::Decision;
            d.assignee = Some(Assignee::Ant { ant: p("dev-b") });
        }),
    )
    .await;
    dev_b.hold.set(Hold { held: Some(Held::Limited), fallbacks: Fallbacks::Plain });
    let sent = dev_b.running(&running(), dev_b.until_sent(1)).await;
    assert!(sent[0].text.contains(decision.as_str()), "{}", sent[0].text);
    for task in gated {
        assert_eq!(stores.task(&task).await.unwrap().unwrap().task.attempts, 0, "{task} waits for a gating fallback");
    }
}
