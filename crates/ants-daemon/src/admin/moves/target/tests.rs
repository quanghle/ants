//! Moves to a machine whose source and `ants signer` are played by the tests: a check, the moves it refuses, an ant
//! adopted whole and across restarts, and one its source took back.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use ants_proto::{
    AdminOutcome, EnrollReply, EnrollRequest, IDENTITIES_BUCKET, MACHINES_BUCKET, MoveOffer, Moves, NamedPath,
    OrderState, SharedSettings, UserId, moves_key, subject,
};
use ants_test_support::{NatsServer, scratch_dir};
use async_nats::jetstream;
use futures::{FutureExt as _, StreamExt as _};
use nkeys::KeyPair;
use serde_json::{Map, Value, json};
use tokio::sync::Notify;

use super::super::stream::tests::{orders, user_jwt};
use super::super::{keep, stream, take};
use super::*;
use crate::admin::{ConfigFile, Stores};
use crate::profile::identity::Identity;
use crate::profile::shared;
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::secrets::creds;
use crate::sync::MutexExt as _;
use crate::{bus, config, hub};

const WAIT: Duration = Duration::from_secs(30);

/// Machines `m1`, which `dev-a` leaves, and `m2`, which it moves to, on one server.
struct Scene {
    server: NatsServer,
    js: jetstream::Context,
    machines: DirectKv,
    account: KeyPair,
    source: Orders,
    target: Orders,
    /// The ant's home on `m1`, and the one it gets on `m2`.
    old_home: PathBuf,
    home: PathBuf,
    offer: MoveOffer,
}

fn dev_a() -> UserId {
    "dev-a".parse().unwrap()
}

impl Scene {
    async fn new() -> Option<Self> {
        let server = NatsServer::start()?;
        let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
        js.create_key_value(hub::machines_config()).await.unwrap();
        js.create_key_value(hub::devices_config()).await.unwrap();
        hub::create_identities(&js).await.unwrap();
        let machines = DirectKv::new(&js, None, MACHINES_BUCKET).await.unwrap();

        let account = KeyPair::new_account();
        let (source, mut target) = (orders(&account, "m1"), orders(&account, "m2"));
        target.nats.clone_from(&server.url);
        let dir = scratch_dir("move-target").canonicalize().unwrap();
        let path = dir.join("config.toml");
        let text = format!(
            "harness = \"own\"\nhuman = \"human\"\nmessenger = false\nsage = \"none\"\n\n[harnesses.own]\ncommand = {:?}\n",
            std::env::current_exe().unwrap()
        );
        std::fs::write(&path, text).unwrap();
        target.config = Some(ConfigFile::new(path, Arc::new(Notify::new())));

        let (old_home, home) = (dir.join("old/dev-a"), dir.join("new/dev-a"));
        std::fs::create_dir_all(old_home.join("memories")).unwrap();
        std::fs::write(old_home.join("memories/big.md"), "x".repeat(300 * 1024)).unwrap();
        let settings = json!({
            "workdir": old_home.join("work"), "whoami": "a tester", "allow": ["read"], "nats": "nats://m1.example",
            "env": { "DB": old_home.join("a.db") },
        });
        let offer = MoveOffer {
            settings: object(settings),
            home: old_home.clone(),
            origin: None,
            paths: Vec::new(),
            size: 300 * 1024,
            busy: None,
            left: Vec::new(),
        };
        Some(Self { server, js, machines, account, source, target, old_home, home, offer })
    }

    fn order(&self, settings: Value, check: bool) -> AdminOrder {
        let mut settings = object(settings);
        settings.entry("home").or_insert_with(|| Value::from(self.home.to_str().unwrap()));
        let op = AdminOp::Move { to: "m2".parse().unwrap(), settings, check, ignore_missing: false };
        AdminOrder::new("alice".parse().unwrap(), "m1".parse().unwrap(), dev_a(), op, "")
    }

    /// Have `m2` take `order`.
    async fn take(&self, order: &AdminOrder) {
        let taken = take(&self.machines, &self.target, order).await.unwrap();
        assert_eq!((taken.state, taken.reason), (OrderState::Underway, None));
    }

    /// Carry out `order` on `m2` until it has an outcome, `source` answering for `m1`.
    async fn moved(&self, order: &AdminOrder, source: &Source) -> AdminOutcome {
        self.take(order).await;
        let (signing, answering) = (self.sign(source), Box::pin(source.answer(self, order)));
        tokio::select! {
            () = Box::pin(keep(&self.js, None, &self.target)) => unreachable!(),
            never = signing => never,
            never = answering => never,
            outcome = tokio::time::timeout(WAIT, self.outcome(order)) => outcome.expect("the move ends"),
        }
    }

    /// The outcome of `order` on `m2`, once its move ended there.
    async fn outcome(&self, order: &AdminOrder) -> AdminOutcome {
        ants_test_support::eventually_every(Duration::from_millis(20), WAIT, "the move to end", async || {
            self.record(order).await.step.ended()
        })
        .await;
        let key = ants_proto::admin_outcome_key(&self.target.machine, &order.ant, &order.id);
        let Lookup::Value(outcome) = self.machines.lookup(&key).await.unwrap() else { panic!("no outcome") };
        serde_json::from_slice(&outcome).unwrap()
    }

    async fn record(&self, order: &AdminOrder) -> MoveRecord {
        let key = moves_key(&self.target.machine);
        let Lookup::Value(moves) = self.machines.lookup(&key).await.unwrap() else { panic!("no moves") };
        let moves: Moves = serde_json::from_slice(&moves).unwrap();
        moves.moves.into_iter().find(|m| m.order.id == order.id).unwrap()
    }

    /// Play `ants signer`: sign the keys asked for while the ant moves, and revoke them once `source` took it back.
    async fn sign<T>(&self, source: &Source) -> T {
        let identity = self.identity().await;
        let client = async_nats::connect(&self.server.url).await.unwrap();
        let mut asked = client.subscribe(subject::ALL_ENROLL_REQUESTS).await.unwrap();
        while let Some(msg) = asked.next().await {
            let request: EnrollRequest = serde_json::from_slice(&msg.payload).unwrap();
            assert_eq!(request.host, "m2");
            let EnrollRequest { ant, public_key, order, .. } = request;
            let (order, subject) = (order.unwrap().id, subject::enroll_reply(&ant));
            let record = identity.read().await.unwrap().unwrap();
            let reply = if record.moving_on(order) || record.arrived_on(order) {
                source.signed.locked().insert(public_key.clone());
                if source.takes_back == Some(TakesBack::Signed) {
                    assert!(identity.take_back(order).await.unwrap());
                }
                let jwt = user_jwt(&self.account, &public_key, ant.as_str());
                EnrollReply::Approved { ant, public_key, jwt, leaf_jwt: None, host_jwt: None }
            } else if source.signed.locked().remove(&public_key) {
                let revoked = vec![public_key.clone()];
                EnrollReply::Retired { ant, public_key, revoked, push_error: None, leaf_jwt: None, leaf_error: None }
            } else {
                EnrollReply::Rejected { ant, public_key: Some(public_key), reason: Some("taken back".to_owned()) }
            };
            client.publish(subject, serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        }
        panic!("the connection closed")
    }

    async fn identity(&self) -> Identity {
        Identity::new(&self.js, None, &dev_a()).await.unwrap()
    }

    fn config(&self) -> &Path {
        &self.target.config.as_ref().unwrap().path
    }

    /// The names of what `m2` holds beside its host credentials.
    fn beside_creds(&self) -> Vec<String> {
        let dir = std::fs::read_dir(self.target.creds.as_ref().unwrap().parent().unwrap()).unwrap();
        let names = dir.map(|entry| entry.unwrap().file_name().into_string().unwrap());
        names.filter(|name| name != "host.creds").collect()
    }

    /// Nothing of `dev-a` is left on `m2`.
    fn assert_undone(&self) {
        assert_eq!(self.beside_creds(), Vec::<String>::new());
        let homes = std::fs::read_dir(self.home.parent().unwrap()).map_or(0, Iterator::count);
        assert_eq!(homes, 0, "the home, whole or in part");
        assert!(config::load(self.config()).unwrap().ants.is_empty());
    }
}

fn object(value: Value) -> Map<String, Value> {
    let Value::Object(map) = value else { panic!("{value}") };
    map
}

/// When the source takes the ant back.
#[derive(Clone, Copy, PartialEq)]
enum TakesBack {
    /// Once the last of its package was fetched.
    Fetched,
    /// Once its new key was signed.
    Signed,
}

/// The daemon of `m1`, as it answers about the move.
#[derive(Default)]
struct Source {
    asked: Mutex<Vec<MoveAsk>>,
    takes_back: Option<TakesBack>,
    /// The ant's new keys, signed and not revoked.
    signed: Mutex<BTreeSet<String>>,
}

impl Source {
    async fn answer<T>(&self, scene: &Scene, order: &AdminOrder) -> T {
        let devices = Stores::open(&scene.js, None).await.unwrap().devices;
        let identity = scene.identity().await;
        let path = scene.old_home.with_extension("package");
        let package = Mutex::new(None);
        let to = scene.target.machine.clone();
        let respond = async |ask: MoveAsk| {
            self.asked.locked().push(ask.clone());
            match ask {
                MoveAsk::Offer => (MoveAnswer::Offer(Box::new(scene.offer.clone())), Vec::new()),
                MoveAsk::Release => {
                    let packed = package.locked().clone();
                    if let Some(package) = packed {
                        return (MoveAnswer::Released { package }, Vec::new());
                    }
                    assert!(identity.depart(order.id, &to, &order.admin).await.unwrap());
                    *package.locked() = Some(package::pack(&scene.old_home, &path).unwrap());
                    (MoveAnswer::Releasing, Vec::new())
                }
                MoveAsk::Chunk { offset } => {
                    let from = usize::try_from(offset).unwrap();
                    let bytes = std::fs::read(&path).unwrap();
                    let to = bytes.len().min(from + usize::try_from(ants_proto::MOVE_CHUNK).unwrap());
                    if to == bytes.len() && self.takes_back == Some(TakesBack::Fetched) {
                        assert!(identity.take_back(order.id).await.unwrap());
                    }
                    (MoveAnswer::Chunk { offset }, bytes[from..to].to_vec())
                }
                MoveAsk::End { .. } => (MoveAnswer::Ended, Vec::new()),
            }
        };
        let client = scene.js.client();
        let answered =
            stream::answer(client, &devices, &scene.source, order, &scene.target.machine, |ask| respond(ask).boxed())
                .await;
        panic!("{answered:?}")
    }

    /// The chunks of the package it was asked for, by number.
    fn chunks(&self) -> Vec<u64> {
        let asked = self.asked.locked();
        let offsets = asked.iter().filter_map(|ask| match ask {
            MoveAsk::Chunk { offset } => Some(offset / ants_proto::MOVE_CHUNK),
            _ => None,
        });
        offsets.collect()
    }

    /// What it was told of the move's end, if anything.
    fn told(&self) -> Option<Option<String>> {
        self.asked.locked().iter().find_map(|ask| match ask {
            MoveAsk::End { reason } => Some(reason.clone()),
            _ => None,
        })
    }
}

#[tokio::test]
async fn a_check_changes_nothing_and_tells_what_a_move_would_do() {
    let Some(mut scene) = Scene::new().await else { return };
    scene.offer.busy = Some("a prompt".to_owned());
    let (order, source) = (scene.order(json!({}), true), Source::default());
    let outcome = scene.moved(&order, &source).await;
    assert_eq!((outcome.state, outcome.reason), (OrderState::Applied, None));
    let report: MoveReport = serde_json::from_value(outcome.result.unwrap()).unwrap();
    let expected = MoveReport {
        workdir: Some(scene.home.join("work")),
        home: Some(scene.home.clone()),
        busy: Some("a prompt".to_owned()),
        size: scene.offer.size,
        ..MoveReport::default()
    };
    assert_eq!(report, expected);
    assert_eq!(*source.asked.locked(), [MoveAsk::Offer, MoveAsk::End { reason: None }]);
    scene.assert_undone();
}

/// Each reason a machine does not take an ant for ends the move on both machines before the source stops the ant.
#[tokio::test]
async fn a_machine_refuses_an_ant_it_cannot_take() {
    let Some(mut scene) = Scene::new().await else { return };
    let refuses = async |scene: &Scene, settings: Value, why: &str| {
        let (order, source) = (scene.order(settings, false), Source::default());
        let outcome = scene.moved(&order, &source).await;
        let reason = outcome.reason.unwrap();
        assert_eq!(outcome.state, OrderState::Refused);
        assert!(reason.contains(why), "{reason}");
        assert_eq!(source.told(), Some(Some(reason)));
        assert!(!source.asked.locked().contains(&MoveAsk::Release));
        assert_eq!(scene.record(&order).await.step, MoveStep::Failed);
    };
    refuses(&scene, json!({ "template": "worker" }), "the daemon sets template itself").await;
    refuses(&scene, json!({ "harness": "nothing" }), "unknown harness \"nothing\"").await;
    let text = std::fs::read_to_string(scene.config()).unwrap();
    std::fs::write(scene.config(), format!("{text}\n[harnesses.gone]\ncommand = \"ants-no-such-harness\"\n")).unwrap();
    refuses(&scene, json!({ "harness": "gone" }), "the harness gone of dev-a is not installed on m2").await;

    let missing = scene.old_home.with_file_name("key");
    scene.offer.paths = vec![NamedPath { path: missing.clone(), named_by: "env.SSH_KEY".to_owned() }];
    refuses(&scene, json!({}), &format!("name paths missing on m2: {} (env.SSH_KEY)", missing.display())).await;
    scene.offer.paths.clear();

    let elsewhere = scene.old_home.with_file_name("checkout");
    scene.offer.settings.insert("workdir".to_owned(), Value::from(elsewhere.to_str().unwrap()));
    scene.offer.origin = Some("git@forge.example:team/app.git".to_owned());
    refuses(&scene, json!({}), "clone forge.example/team/app there or name a workdir").await;
    std::fs::create_dir_all(elsewhere.join(".git")).unwrap();
    let origin =
        |url: &str| std::fs::write(elsewhere.join(".git/config"), format!("[remote \"origin\"]\nurl = {url}\n"));
    origin("https://forge.example/team/other").unwrap();
    refuses(&scene, json!({}), "is no checkout of what the ant works on").await;
    refuses(&scene, json!({ "workdir": "nowhere" }), "there is no workdir").await;
    origin("https://forge.example/team/app").unwrap();

    std::fs::create_dir_all(&scene.home).unwrap();
    std::fs::write(scene.home.join("mine"), "").unwrap();
    refuses(&scene, json!({}), "holds files already").await;
    std::fs::remove_dir_all(&scene.home).unwrap();
    scene.assert_undone();

    let creds = scene.target.creds.as_ref().unwrap().with_file_name("dev-a.creds");
    std::fs::write(&creds, "someone's").unwrap();
    refuses(&scene, json!({}), "m2 holds credentials of dev-a already").await;
    assert_eq!(std::fs::read_to_string(&creds).unwrap(), "someone's", "left alone");
    std::fs::remove_file(&creds).unwrap();

    let text = std::fs::read_to_string(scene.config()).unwrap();
    std::fs::write(scene.config(), format!("{text}\n[[ant]]\nname = \"dev-a\"\nworkdir = \".\"\n")).unwrap();
    refuses(&scene, json!({}), "lists dev-a already").await;
}

/// The ant ends up listed on its new machine as a plain ant, its home there, adopted on its identity record, with its
/// shared settings signed by its new key.
#[tokio::test]
async fn an_ant_is_adopted_with_its_home_settings_and_a_key_of_its_own() {
    let Some(scene) = Scene::new().await else { return };
    let (order, source) = (scene.order(json!({ "model": "m-2" }), false), Source::default());
    let outcome = scene.moved(&order, &source).await;
    assert_eq!((outcome.state, outcome.reason), (OrderState::Applied, None));
    assert_eq!(source.told(), None, "the identity record tells the source");
    assert_eq!(source.chunks(), [0, 1]);
    let report: MoveReport = serde_json::from_value(outcome.result.unwrap()).unwrap();
    scene.assert_adopted(&order, &report).await;
}

/// The move's record says that `ants signer` is waited for, until it signs.
#[tokio::test]
async fn a_move_tells_that_it_waits_for_the_signer() {
    let Some(scene) = Scene::new().await else { return };
    let (order, source) = (scene.order(json!({}), false), Source::default());
    scene.take(&order).await;
    let unsigned = async {
        let mut told = None;
        ants_test_support::eventually_every(Duration::from_millis(20), WAIT, "the record to tell", async || {
            told = Some(scene.record(&order).await).filter(|record| record.error.is_some());
            told.is_some()
        })
        .await;
        let record = told.unwrap();
        assert_eq!(record.step, MoveStep::Adopting);
        let error = record.error.unwrap();
        assert!(error.contains("ants signer"), "{error}");
    };
    let moved = async {
        unsigned.await;
        tokio::select! {
            never = scene.sign(&source) => never,
            outcome = tokio::time::timeout(WAIT, scene.outcome(&order)) => outcome.expect("the move ends"),
        }
    };
    let outcome: AdminOutcome = tokio::select! {
        () = Box::pin(keep(&scene.js, None, &scene.target)) => unreachable!(),
        never = Box::pin(source.answer(&scene, &order)) => never,
        outcome = moved => outcome,
    };
    assert_eq!((outcome.state, scene.record(&order).await.error), (OrderState::Applied, None));
}

impl Scene {
    async fn assert_adopted(&self, order: &AdminOrder, report: &MoveReport) {
        let record = self.identity().await.read().await.unwrap().unwrap();
        assert!(record.moved.is_none() && record.arrived_on(order.id));
        assert_eq!(std::fs::read(self.home.join("memories/big.md")).unwrap().len(), 300 * 1024);
        assert_eq!(self.beside_creds(), ["dev-a.creds"]);
        assert_eq!(std::fs::read_dir(self.home.parent().unwrap()).unwrap().count(), 1, "the home alone");
        let creds_path = self.target.creds.as_ref().unwrap().with_file_name("dev-a.creds");
        let key = creds::check(&creds_path).unwrap().key;
        assert_eq!((report.key.as_ref(), report.home.as_ref()), (Some(&key), Some(&self.home)));

        let text = std::fs::read_to_string(self.config()).unwrap();
        assert!(text.contains(&format!("# moved from m1 by alice's order {}\n[[ant]]\n", order.id)), "{text}");
        let ant = config::load(self.config()).unwrap().ants.into_iter().find(|ant| ant.name == dev_a()).unwrap();
        assert_eq!((ant.workdir.as_path(), ant.creds), (self.home.join("work").as_path(), Some(creds_path)));
        assert_eq!(ant.env["DB"], self.home.join("a.db").to_str().unwrap(), "in its new home");
        assert_eq!((ant.model.as_deref(), ant.whoami.as_deref()), (Some("m-2"), Some("a tester")));
        assert_ne!(ant.nats.as_deref(), Some("nats://m1.example"));

        let stores = Stores::open(&self.js, None).await.unwrap();
        let found = shared::read(stores.shared(&self.target), &dev_a()).await.unwrap();
        let shared::Found::Record(shared, _) = found else { panic!("no shared settings") };
        assert_eq!(shared.signing_key(), Some(key));
        assert_eq!(Value::Object(shared.fields), json!({ "allow": ["read"], "model": "m-2", "whoami": "a tester" }));
    }
}

/// A daemon started again carries on from the step it was at, also when it had carried that step out but not noted so,
/// or had fetched the package in part.
#[tokio::test]
async fn a_move_goes_on_across_restarts_at_each_step() {
    let Some(scene) = Scene::new().await else { return };
    let (order, source) = (scene.order(json!({ "model": "m-2" }), false), Source::default());
    scene.take(&order).await;
    let stores = Stores::open(&scene.js, None).await.unwrap();
    // One step of a daemon started again, which went back to `record` if given.
    let step = async |back: Option<&MoveRecord>| {
        let orders = Orders { moves: Default::default(), ..scene.target.clone() };
        let (js, machines, stores, orders) = (&scene.js, &scene.machines, &stores, &orders);
        let moving = Moving { js, js_domain: None, machines, stores, orders, id: order.id };
        if let Some(back) = back {
            moving.change(|record| record.clone_from(back)).await.unwrap().unwrap();
        }
        let mut failed = None;
        moving.step(&mut failed).await.unwrap();
        assert_eq!(failed, None);
        scene.record(&order).await
    };
    let moving = async {
        let mut at = scene.record(&order).await;
        for expected in [MoveStep::Releasing, MoveStep::Fetching, MoveStep::Adopting, MoveStep::Finishing] {
            let next = step(None).await;
            assert_eq!(next.step, expected);
            if next.step == MoveStep::Adopting {
                let partly = vec![0; usize::try_from(ants_proto::MOVE_CHUNK).unwrap()];
                std::fs::write(Staged::of(&scene.target, &order).unwrap().package(), partly).unwrap();
                assert_eq!(step(Some(&at)).await.step, MoveStep::Fetching, "not what the source sent: fetched anew");
                assert_eq!(step(None).await.step, expected);
            } else {
                assert_eq!(step(Some(&at)).await.step, expected, "carried out again");
            }
            at = next;
        }
        let done = step(None).await;
        assert_eq!(done.step, MoveStep::Done);
        let outcome = scene.outcome(&order).await;
        assert_eq!((outcome.state, outcome.reason), (OrderState::Applied, None));
        let report = serde_json::from_value(outcome.result.unwrap()).unwrap();
        scene.assert_adopted(&order, &report).await;
        let config = std::fs::read_to_string(scene.config()).unwrap();
        assert_eq!(step(Some(&at)).await.step, MoveStep::Done);
        assert_eq!(std::fs::read_to_string(scene.config()).unwrap(), config, "listed once");
    };
    let (signing, answering) = (scene.sign(&source), source.answer(&scene, &order));
    tokio::select! {
        never = signing => never,
        never = answering => never,
        moved = tokio::time::timeout(WAIT, moving) => moved.expect("the move goes on"),
    }
    assert_eq!(source.chunks(), [0, 1, 1, 0, 1], "only what is missing");
}

/// The source took the ant back before it was adopted: nothing is left of it here, and what it has on the bus is as it
/// was.
#[tokio::test]
async fn an_ant_its_source_took_back_is_undone() {
    let Some(scene) = Scene::new().await else { return };
    let old = KeyPair::new_user();
    let old_jwt = user_jwt(&scene.account, &old.public_key(), "dev-a");
    let identities = DirectKv::new(&scene.js, None, IDENTITIES_BUCKET).await.unwrap();
    let fields = object(json!({ "whoami": "a tester" }));
    let mut settings = SharedSettings::new(dev_a(), fields, "m1".parse().unwrap(), None);
    shared::write(&identities, &mut settings, &shared::Signer::new(&old_jwt, old), None).await.unwrap();

    for (takes_back, why) in [
        (TakesBack::Fetched, "`ants signer` refused the key: taken back"),
        (TakesBack::Signed, "m1 took dev-a back meanwhile"),
    ] {
        let source = Source { takes_back: Some(takes_back), ..Source::default() };
        let order = scene.order(json!({}), false);
        let outcome = scene.moved(&order, &source).await;
        assert_eq!((outcome.state, outcome.reason.as_deref()), (OrderState::Refused, Some(why)));
        assert_eq!(source.told(), Some(Some(why.to_owned())));
        assert!(source.signed.locked().is_empty(), "its new key is revoked");
        scene.assert_undone();
        let record = scene.identity().await.read().await.unwrap().unwrap();
        assert!(record.moved.is_none() && record.arrived.is_empty());
    }
    let Lookup::Value(kept) = identities.lookup(settings.key()).await.unwrap() else { panic!("no shared settings") };
    assert_eq!(serde_json::from_slice::<SharedSettings>(&kept).unwrap(), settings);
}
