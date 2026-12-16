//! Tests of the machine an ant leaves, the ant served by a whole daemon against nats-server, its harness an in-process
//! fake, and the target a test asking what it would: a busy ant is refused and stays served, as one with a parked
//! attempt; an idle one is released and packed, and served by no daemon started meanwhile; taken back, it is served as
//! before. A move the target never takes up ends, after a while or replaced by a newer order. A moved ant is dropped from
//! the machine's uplink also when the uplink's key changes meanwhile.

use std::sync::Arc;

use agent_client_protocol::v1::schema::{
    AgentCapabilities, ContentBlock, ContentChunk, InitializeRequest, InitializeResponse, LoadSessionRequest,
    LoadSessionResponse, NewSessionRequest, NewSessionResponse, PromptRequest, PromptResponse, SessionNotification,
    SessionUpdate, StopReason, TextContent,
};
use agent_client_protocol::{Agent, DynConnectTo};
use ants_proto::{
    AdminOutcome, Assignee, DueReason, EnrollReply, EnrollRequest, Envelope, MACHINES_BUCKET, OrderState, TaskDue,
    ThreadId, subject,
};
use ants_test_support::{NatsServer, eventually_every, human};
use futures::StreamExt as _;
use serde_json::json;

use super::super::Stores;
use super::super::stream::{
    Asking,
    tests::{orders, user_jwt},
};
use super::*;
use crate::admin::restart::Restarts;
use crate::admin::{ConfigFile, LeafNode};
use crate::daemon::{Stop, run_until};
use crate::harness::{Connector, fakes};
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::secrets::creds;
use crate::worktrees::sweep::Sweeper;

const WAIT: Duration = Duration::from_secs(30);

/// A harness answering each prompt, once `gate` has a permit for it.
fn gated(gate: Arc<tokio::sync::Semaphore>) -> Connector {
    Arc::new(move || {
        let gate = gate.clone();
        DynConnectTo::new(
            Agent
                .v1()
                .name("gated")
                .on_receive_request(
                    async move |init: InitializeRequest, responder, _cx| {
                        let caps = AgentCapabilities::new().load_session(true);
                        responder.respond(InitializeResponse::new(init.protocol_version).agent_capabilities(caps))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_: NewSessionRequest, responder, _cx| responder.respond(NewSessionResponse::new("s1")),
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_: LoadSessionRequest, responder, _cx| responder.respond(LoadSessionResponse::new()),
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |prompt: PromptRequest, responder, cx| {
                        let gate = gate.clone();
                        cx.clone().spawn(async move {
                            gate.acquire().await.unwrap().forget();
                            let text = ContentBlock::Text(TextContent::new("done"));
                            let chunk = SessionUpdate::AgentMessageChunk(ContentChunk::new(text));
                            cx.send_notification(SessionNotification::new(prompt.session_id, chunk))?;
                            responder.respond(PromptResponse::new(StopReason::EndTurn))
                        })
                    },
                    agent_client_protocol::on_receive_request!(),
                ),
        )
    })
}

/// dev-a on machine m1, moving to m2.
struct Colony {
    server: NatsServer,
    client: async_nats::Client,
    js: jetstream::Context,
    machines: DirectKv,
    stores: Stores,
    source: Orders,
    target: Orders,
    order: AdminOrder,
    gate: Arc<tokio::sync::Semaphore>,
    pace: Pace,
    _harness: fakes::Installed,
}

impl Colony {
    async fn start(check: bool) -> Option<Self> {
        let server = NatsServer::start()?;
        let (client, js) = bus::connect(&server.url, None, None, &human(), "test").await.unwrap();
        crate::hub::init(&js, |_| true).await.unwrap();
        let account = nkeys::KeyPair::new_account();
        let [mut source, target] = ["m1", "m2"].map(|machine| orders(&account, machine));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let harness = fakes::install("gated", gated(gate.clone()));
        let (dir, name) = (server.dir(), harness.name());
        std::fs::create_dir_all(dir.join("home/notes")).unwrap();
        std::fs::write(dir.join("home/notes/today.md"), "remember").unwrap();
        let config = format!(
            "nats = {:?}\nharness = {name:?}\nhuman = \"human\"\nmessenger = false\nsage = \"none\"\n\
             [harnesses.{name}]\ncommand = {name:?}\n[[ant]]\nname = \"dev-a\"\nworkdir = {dir:?}\n\
             home = {:?}\nwhoami = \"a tester\"\ndispatch = false\n",
            server.url,
            dir.join("home"),
        );
        let path = dir.join("config.toml");
        std::fs::write(&path, config).unwrap();
        source.config = Some(ConfigFile::new(path, Arc::default()));
        source.nats.clone_from(&server.url);
        let (to, settings) = (target.machine.clone(), Default::default());
        let op = AdminOp::Move { to, settings, check, ignore_missing: false };
        let order = AdminOrder::new("alice".parse().unwrap(), source.machine.clone(), "dev-a".parse().unwrap(), op, "");
        let machines = DirectKv::new(&js, None, MACHINES_BUCKET).await.unwrap();
        let stores = Stores::open(&js, None).await.unwrap();
        let taken = super::super::take(&machines, &source, &order).await.unwrap();
        assert_eq!(taken.state, OrderState::Underway, "{taken:?}");
        let pace = Pace { idle: Duration::from_secs(1), check: Duration::from_millis(200), ..PACE };
        Some(Self { server, client, js, machines, stores, source, target, order, gate, pace, _harness: harness })
    }

    /// The process of m1 started again: nothing of the one before but the disk and the bus.
    fn restart(&mut self) {
        (self.source.restarts, self.source.moves) = (Restarts::default(), Default::default());
        self.source.providers = Default::default();
    }

    /// Run `work` while m1's daemon serves what its config lists.
    async fn serving<T>(&self, work: impl Future<Output = T>) -> T {
        let path = &self.source.config.as_ref().unwrap().path;
        let loaded = config::load(path).unwrap();
        let ant = loaded.ants.into_iter().next().unwrap().into_config(&self.server.url, &loaded.harnesses).unwrap();
        let stop = Stop::default();
        let sweeper = Sweeper::default();
        let mut daemon =
            crate::sync::boxed(|| run_until(ant, &stop, &self.source.restarts, &self.source.providers, &sweeper));
        let worked = tokio::select! {
            served = &mut daemon => panic!("the daemon stopped: {served:?}"),
            worked = timeout(WAIT * 2, work) => worked.expect("done in time"),
        };
        stop.request();
        timeout(WAIT, daemon).await.expect("the daemon stops").unwrap();
        worked
    }

    fn moving(&self) -> Moving<'_> {
        let Self { js, machines, stores, source: orders, order, .. } = self;
        Moving { js, js_domain: None, machines, stores, orders, id: order.id }
    }

    /// Carry out the move on m1 as its driver does: whether m1 has the ant back, with why and m2 told so for a while,
    /// else the step reached.
    async fn carry(&self) -> Result<MoveStep, String> {
        let moving = self.moving();
        let record = moving.record().await.unwrap().unwrap();
        let went = Source::new(&moving, &record, self.pace).unwrap().carry(&record).await;
        let record = moving.record().await.unwrap().unwrap();
        match went {
            Ok(_) => Ok(record.step),
            Err(e) => {
                assert!(undo(&moving, &record).await.unwrap(), "undone");
                let why = format!("{e:#}");
                moving.end(&record, MoveStep::Failed, Some(why.clone()), None).await.unwrap();
                let record = moving.record().await.unwrap().unwrap();
                let _ = timeout(Duration::from_secs(3), tell(&moving, &record)).await;
                Err(why)
            }
        }
    }

    async fn asking(&self) -> Asking<'_> {
        Asking::new(self.client.clone(), &self.stores.devices, &self.target, &self.order).await.unwrap()
    }

    /// What m1 answers m2 asking for the ant, once it decided.
    async fn release(&self) -> MoveAnswer {
        let mut asking = self.asking().await;
        asking.ask(MoveAsk::Offer, WAIT).await.unwrap().expect("an answer");
        let mut released = None;
        eventually_every(Duration::from_millis(20), WAIT, "the ant to be released", async || {
            match asking.ask(MoveAsk::Release, WAIT).await.unwrap().expect("an answer").0 {
                MoveAnswer::Releasing => false,
                answer => {
                    released = Some(answer);
                    true
                }
            }
        })
        .await;
        released.unwrap()
    }

    /// Send dev-a a message, answered on the subscription returned.
    async fn send(&self) -> async_nats::Subscriber {
        let replies = self.client.subscribe(subject::inbox_of(&human())).await.unwrap();
        self.client.flush().await.unwrap();
        let message = Envelope::new(human(), self.order.ant.clone(), "hello");
        bus::publish_json(&self.js, message.subject(), &message, None).await.unwrap();
        replies
    }

    /// Until dev-a, let answer one prompt, did.
    async fn answered(&self, mut replies: async_nats::Subscriber) {
        self.gate.add_permits(1);
        let reply = timeout(WAIT, replies.next()).await.expect("dev-a answers").unwrap();
        let reply: Envelope = serde_json::from_slice(&reply.payload).unwrap();
        assert!(reply.text.ends_with("done"), "{}", reply.text);
    }

    /// Until m1's daemon tells what keeps dev-a busy, as `busy` says.
    async fn until_busy(&self, busy: bool) -> Option<String> {
        let mut told = None;
        eventually_every(Duration::from_millis(20), WAIT, "the daemon to tell what keeps the ant busy", async || {
            match self.source.restarts.busy(&self.order.ant, None).await {
                Some(answer) if answer.is_some() == busy => {
                    told = answer;
                    true
                }
                _ => false,
            }
        })
        .await;
        told
    }

    fn home(&self) -> PathBuf {
        self.server.dir().join("home")
    }
}

#[tokio::test]
async fn a_busy_ant_is_refused_and_stays_served() {
    let Some(colony) = Colony::start(false).await else { return };
    let work = async {
        colony.until_busy(false).await;
        let replies = colony.send().await;
        colony.until_busy(true).await;
        let (carried, answer) = tokio::join!(colony.carry(), colony.release());
        let why = carried.unwrap_err();
        assert!(why.contains("did not go idle") && why.contains("answers a message"), "{why}");
        assert_eq!(answer, MoveAnswer::Refused { reason: why });
        colony.answered(replies).await;
        colony.answered(colony.send().await).await;
    };
    colony.serving(Box::pin(work)).await;
}

#[tokio::test]
async fn an_ant_with_a_parked_attempt_is_refused() {
    let Some(colony) = Colony::start(false).await else { return };
    let work = async {
        colony.until_busy(false).await;
        let due = TaskDue {
            task: "sq-1".parse().unwrap(),
            holder: Assignee::Ant { ant: colony.order.ant.clone() },
            reason: DueReason::Parked,
            priority: 2,
            created_at: chrono::Utc::now(),
            kind: Default::default(),
            area: None,
            thread: Some(ThreadId::generate()),
            since: chrono::Utc::now(),
            fence: Some(7),
            wait: None,
            dispatch_rank: 0,
            focus_seq: 0,
        };
        let queue = crate::tasks::Stores::open(&colony.js, None).await.unwrap().queue;
        queue.put(due.key(), serde_json::to_vec(&due).unwrap()).await.unwrap();
        let busy = colony.until_busy(true).await;
        assert_eq!(busy, Some("it waits on task sq-1".to_owned()));
        let (carried, answer) = tokio::join!(colony.carry(), colony.release());
        let why = carried.unwrap_err();
        assert!(why.ends_with(&busy.unwrap()), "{why}");
        assert_eq!(answer, MoveAnswer::Refused { reason: why });
        colony.until_busy(true).await;
    };
    colony.serving(Box::pin(work)).await;
}

#[tokio::test]
async fn an_idle_ant_is_packed_and_served_by_no_daemon_until_the_target_adopts_it() {
    let Some(mut colony) = Colony::start(false).await else { return };
    let first = async {
        colony.until_busy(false).await;
        let asked = async {
            let offer = colony.asking().await.ask(MoveAsk::Offer, WAIT).await.unwrap().expect("an answer").0;
            let MoveAnswer::Offer(offer) = offer else { panic!("{offer:?}") };
            assert_eq!(
                (offer.settings["whoami"].clone(), offer.busy, offer.home),
                (json!("a tester"), None, colony.home())
            );
            assert_eq!(offer.settings.get("home"), None, "the target's own");
            assert_eq!(offer.settings["harness"], colony._harness.name(), "of the config's top level");
            colony.release().await
        };
        tokio::select! {
            carried = colony.carry() => panic!("{carried:?}"),
            answer = asked => answer,
        }
    };
    let MoveAnswer::Released { package } = colony.serving(Box::pin(first)).await else { panic!("not released") };

    colony.restart();
    let _replies = colony.send().await;
    let next = async {
        let target = async {
            let mut asking = colony.asking().await;
            let mut packed = Vec::new();
            while (packed.len() as u64) < package.size {
                let ask = MoveAsk::Chunk { offset: packed.len() as u64 };
                packed.extend(asking.ask(ask, WAIT).await.unwrap().expect("a chunk").1);
            }
            let (file, home) = (colony.server.dir().join("packed"), colony.server.dir().join("home-there"));
            std::fs::write(&file, packed).unwrap();
            package::check(&file, &package).unwrap();
            package::unpack(&file, &home).unwrap();
            assert_eq!(std::fs::read_to_string(home.join("notes/today.md")).unwrap(), "remember");
            assert!(!Marker::new(&home).exists(), "the source's marker stays there");

            colony.gate.add_permits(1);
            // Nothing tells that a daemon does not serve the ant again: a real wait, over a few of its looks.
            sleep(colony.pace.check * 3).await;
            let entries = crate::bus::ensure_colony(&colony.js, ants_proto::COLONY_TTL).await.unwrap();
            assert_eq!(entries.get("dev-a").await.unwrap(), None, "not served");
            let identity = Identity::new(&colony.js, None, &colony.order.ant).await.unwrap();
            assert!(identity.arrive(colony.order.id, &colony.target.machine).await.unwrap());
        };
        let (carried, ()) = tokio::join!(colony.carry(), target);
        assert_eq!(carried, Ok(MoveStep::Finishing));
        // As above, a real wait over a few looks of the source's daemon.
        sleep(colony.pace.check * 3).await;
        assert!(colony.source.restarts.at_rest(&colony.order.ant), "nor once the target adopted it");
        assert_eq!(colony.gate.available_permits(), 1, "the message waits for the target");
    };
    colony.serving(Box::pin(next)).await;
}

#[tokio::test]
async fn an_ant_whose_target_falls_silent_is_served_again_as_before() {
    let Some(mut colony) = Colony::start(false).await else { return };
    colony.pace.silence = Duration::from_secs(3);
    let work = async {
        colony.until_busy(false).await;
        let (carried, answer) = tokio::join!(colony.carry(), colony.release());
        assert!(matches!(answer, MoveAnswer::Released { .. }), "{answer:?}");
        let why = carried.unwrap_err();
        assert!(why.contains("m2 asked nothing"), "{why}");
        colony.answered(colony.send().await).await;
        let left = std::fs::read_dir(colony.source.creds.as_ref().unwrap().parent().unwrap()).unwrap().count();
        assert_eq!(left, 1, "the host credentials alone, no package");
    };
    colony.serving(Box::pin(work)).await;
}

#[tokio::test]
async fn a_check_reports_what_would_stay_and_keep_the_ant_busy() {
    let Some(colony) = Colony::start(true).await else { return };
    let moving = colony.moving();
    let record = moving.record().await.unwrap().unwrap();
    let source = Source::new(&moving, &record, colony.pace).unwrap();
    let end = async { colony.asking().await.ask(MoveAsk::End { reason: None }, WAIT).await.unwrap().unwrap().0 };
    let (report, answer) = tokio::join!(source.carry(&record), end);
    assert_eq!(answer, MoveAnswer::Ended);
    let report = report.unwrap().expect("the move is done");
    assert_eq!((report.home, report.size), (Some(colony.home()), 8));
    assert_eq!(report.busy.as_deref(), Some("m1 does not serve it now"));
}

#[tokio::test]
async fn a_move_its_target_never_takes_up_ends() {
    let Some(mut colony) = Colony::start(false).await else { return };
    (colony.pace.target, colony.pace.silence) = (Duration::from_secs(1), Duration::from_secs(1));
    let why = colony.carry().await.unwrap_err();
    assert!(why.contains("m2 asked nothing"), "{why}");
}

#[tokio::test]
async fn a_target_that_asks_only_after_the_move_failed_hears_why() {
    let Some(colony) = Colony::start(false).await else { return };
    let config = &colony.source.config.as_ref().unwrap().path;
    let listed = std::fs::read_to_string(config).unwrap();
    std::fs::write(config, listed.replace("\"dev-a\"", "\"dev-b\"")).unwrap();
    let asking = async {
        let moving = colony.moving();
        eventually_every(Duration::from_millis(20), WAIT, "the move to end", async || {
            moving.record().await.unwrap().unwrap().step.ended()
        })
        .await;
        colony.asking().await.ask(MoveAsk::Offer, WAIT).await.unwrap().expect("an answer").0
    };
    let answer = tokio::select! {
        () = super::super::keep(&colony.js, None, &colony.source) => panic!("the moves are kept no more"),
        answer = Box::pin(asking) => answer,
    };
    assert_eq!(answer, MoveAnswer::Refused { reason: "m1 lists no ant dev-a".to_owned() });
}

/// `ants renew` gives the uplink of m1 a new key while the signer drops the moved ant from it: asked again, the signer
/// drops the ant from the uplink as it is then.
#[tokio::test]
async fn an_uplink_renewed_while_the_moved_ant_is_dropped_from_it_keeps_its_new_key_without_the_ant() {
    let Some(mut colony) = Colony::start(false).await else { return };
    let account = nkeys::KeyPair::new_account();
    colony.source.accounts.push(account.public_key());
    let write = |file: &str, name: &str| {
        let user = nkeys::KeyPair::new_user();
        let jwt = user_jwt(&account, &user.public_key(), name);
        let path = colony.server.dir().join(file);
        std::fs::write(&path, creds::text(&jwt, &user.seed().unwrap())).unwrap();
        (path, jwt)
    };
    let config = &colony.source.config.as_ref().unwrap().path;
    let (dev_a, _) = write("dev-a.creds", "dev-a");
    let listed = std::fs::read_to_string(config).unwrap();
    std::fs::write(config, format!("{listed}creds = {dev_a:?}\n")).unwrap();
    Marker::new(&colony.home()).write(colony.order.id).unwrap();
    let (uplink, asked) = write("leaf-m1.creds", "leaf-m1");
    colony.source.leaf = Some(LeafNode {
        conf: uplink,
        uplink: |conf| Ok(("m1".parse()?, conf.to_owned())),
        renew: |_, _| unreachable!("no ant comes"),
        shrink: |conf, asked, shrunk| {
            let (jwt, key) = creds::load(conf, crate::secrets::keystore::os())?;
            if jwt != asked {
                return Ok(None);
            }
            std::fs::write(conf, creds::text(shrunk, &key.seed().unwrap()))?;
            Ok(Some("reconnected".to_owned()))
        },
    });

    let mut requests = colony.client.subscribe(subject::ALL_ENROLL_REQUESTS).await.unwrap();
    colony.client.flush().await.unwrap();
    let signing = async {
        let mut renewed = None;
        loop {
            let request: EnrollRequest = serde_json::from_slice(&requests.next().await.unwrap().payload).unwrap();
            let leaf = request.leaf.unwrap().jwt;
            if leaf == asked {
                renewed.get_or_insert_with(|| write("leaf-m1.creds", "leaf-m1").1);
            }
            let key = ants_proto::verified_jwt(&leaf).unwrap().0.sub;
            let reply = EnrollReply::Retired {
                ant: request.ant.clone(),
                public_key: request.public_key,
                revoked: Vec::new(),
                push_error: None,
                leaf_jwt: Some(user_jwt(&account, &key, "leaf-m1")),
                leaf_error: None,
            };
            let reply = serde_json::to_vec(&reply).unwrap();
            colony.client.publish(subject::enroll_reply(&request.ant), reply.into()).await.unwrap();
            if Some(&leaf) == renewed.as_ref() {
                break;
            }
        }
        std::future::pending::<()>().await;
    };
    let moving = colony.moving();
    let finishing = async {
        let record = moving.record().await.unwrap().unwrap();
        finish::finish(&moving, &record).await.unwrap()
    };
    let report = tokio::select! {
        report = timeout(WAIT, finishing) => report.unwrap(),
        () = signing => unreachable!(),
    };
    assert!(report.notes.iter().any(|note| note.contains("renewed without dev-a")), "{:?}", report.notes);
}

/// What the target checked is what it gets: a change made after it read the settings ends the move, and from the
/// release on the orders changing the ant are refused.
#[tokio::test]
async fn no_change_of_an_ants_settings_is_lost_in_a_move() {
    let Some(colony) = Colony::start(false).await else { return };
    let (orders, stores) = (&colony.source, &colony.stores);
    let order =
        |op| AdminOrder::new("alice".parse().unwrap(), orders.machine.clone(), "dev-a".parse().unwrap(), op, "");
    let give = async |op| {
        let (order, turn) = (order(op), Turn::within(&orders.hold));
        crate::admin::apply(&colony.js, stores, orders, &turn, &order, Utc::now()).boxed().await.unwrap()
    };
    let changing = async {
        colony.asking().await.ask(MoveAsk::Offer, WAIT).await.unwrap().expect("an answer");
        assert_eq!(give(AdminOp::Pause).await.state, OrderState::Applied);
        colony.asking().await.ask(MoveAsk::Release, WAIT).await.unwrap();
    };
    let (carried, ()) = tokio::join!(colony.carry(), changing);
    let why = carried.unwrap_err();
    assert!(why.contains("may have changed since m2 read them"), "{why}");

    colony.moving().change(|record| record.step = MoveStep::Releasing).await.unwrap();
    let outcome = give(AdminOp::Resume).await;
    let why = format!("dev-a is moving to another machine on order {}", colony.order.id);
    assert_eq!((outcome.state, outcome.reason), (OrderState::Refused, Some(why)));
    assert_eq!(give(AdminOp::ReadSettings).await.state, OrderState::Applied);
}

#[tokio::test]
async fn a_newer_order_replaces_a_move_its_target_never_took_up() {
    let Some(colony) = Colony::start(false).await else { return };
    let (earlier, machines, source) = (&colony.order, &colony.machines, &colony.source);
    let sent_at = earlier.sent_at + chrono::TimeDelta::seconds(1);
    let newer = AdminOrder { id: Uuid::now_v7(), sent_at, ..earlier.clone() };
    let offered = async |order: &AdminOrder| {
        let mut asking =
            Asking::new(colony.client.clone(), &colony.stores.devices, &colony.target, order).await.unwrap();
        asking.ask(MoveAsk::Offer, WAIT).await.unwrap().expect("an answer").0
    };
    let replaced = format!("replaced by order {}", newer.id);
    let replacing = async {
        assert!(matches!(offered(earlier).await, MoveAnswer::Offer(_)), "the earlier one is carried out");
        let taken = super::super::take(machines, source, &newer).await.unwrap();
        assert_eq!(taken.state, OrderState::Underway, "{taken:?}");
        assert!(matches!(offered(&newer).await, MoveAnswer::Offer(_)), "the newer one is");
        assert_eq!(offered(earlier).await, MoveAnswer::Refused { reason: replaced.clone() });
        let outcome = machines.lookup(earlier.outcome_key()).await.unwrap();
        let Lookup::Value(outcome) = outcome else { panic!("no outcome") };
        let outcome: AdminOutcome = serde_json::from_slice(&outcome).unwrap();
        assert_eq!((outcome.state, outcome.reason), (OrderState::Refused, Some(replaced)));
    };
    tokio::select! {
        () = super::super::keep(&colony.js, None, source) => panic!("the moves are kept no more"),
        () = Box::pin(replacing) => {}
    }
}
