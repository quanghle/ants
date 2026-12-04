//! Tests of move orders as the CLI sends and shows them: one order stored for both machines, sent again rather than
//! anew while under way, its outcomes told together, and the moves in progress listed from both machines' records.

use ants_daemon::profile::identity::Identity;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{Permissions, Role, admin_outcome_key};
use serde_json::json;

use super::*;
use crate::admin::orders;
use crate::ants::export::unseal;
use crate::auth::{Issue, Registered, issue_host};
use crate::credentials::issued::Kind;
use crate::test_support::Server;
use crate::test_support::orders::{WAIT, p};

fn m(name: &str) -> Machine {
    name.parse().unwrap()
}

/// The lines of `table`, its columns a space apart.
fn cells(table: &str) -> Vec<String> {
    table.lines().map(|line| line.split_whitespace().collect::<Vec<_>>().join(" ")).collect()
}

/// `ants_machines` as the daemon of `machine` writes it.
async fn machines_of(server: &Server, machine: &Machine) -> DirectKv {
    let creds = server.dir().join(format!("host-{machine}.creds"));
    issue_host(&server.dir().join("auth"), machine, None, &creds).unwrap();
    let options = async_nats::ConnectOptions::with_credentials_file(creds).await.unwrap();
    let client = options.custom_inbox_prefix(ants_proto::host_inbox_prefix(machine)).connect(&server.url).await;
    DirectKv::new(&jetstream::new(client.unwrap()), None, MACHINES_BUCKET).await.unwrap()
}

async fn record(kv: &DirectKv, order: &AdminOrder, machine: &Machine, state: OrderState, result: Value) {
    let reason = (state == OrderState::Refused).then(|| result.as_str().unwrap().to_owned());
    let result = reason.is_none().then_some(result);
    let mut outcome = AdminOutcome::of(order, state, reason, result);
    outcome.machine = machine.clone();
    let key = admin_outcome_key(machine, &order.ant, &order.id);
    kv.put(&key, serde_json::to_vec(&outcome).unwrap()).await.unwrap();
}

/// A move whose order reached only one machine is sent on to the other by the same command, as the same order, and
/// both outcomes are told together; once it ended, the command orders anew. A refusal of either machine fails it.
/// While it is under way `ants ant moves` lists it and the ant cannot be unsealed.
#[tokio::test]
async fn a_move_is_one_order_to_two_machines_until_both_decided_it() {
    let Some(server) = Server::start() else { return };
    let (alice, dev_a, m1, m2) = (p("alice"), p("dev-a"), m("m1"), m("m2"));
    let (_, h_js) = server.connect_as(&p("bob"), Role::Human).await;
    ants_daemon::bus::ensure_stream(&h_js).await.unwrap();
    h_js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    ants_daemon::hub::create_identities(&h_js).await.unwrap();
    let creds = server.dir().join("alice-admin.creds");
    let registered = Registered { label: Some("laptop"), admin: true, ..Registered::default() };
    let rights = Permissions::for_user(&alice, Role::Human);
    Issue::new(&server.dir().join("auth"), &alice, Kind::Human, rights).with(&registered).into_file(&creds).unwrap();
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let admin = Admin::of(&nats).unwrap();
    let (_, js) = nats.connect("test").await.unwrap();
    let (on_m1, on_m2) = (machines_of(&server, &m1).await, machines_of(&server, &m2).await);
    let Value::Object(settings) = json!({ "model": "o4" }) else { unreachable!() };
    let order = |wait| Order {
        ant: dev_a.clone(),
        to: m2.clone(),
        machine: Some(m1.clone()),
        settings: settings.clone(),
        check: false,
        ignore_missing: false,
        wait,
    };

    let op = AdminOp::Move { to: m2.clone(), settings: settings.clone(), check: false, ignore_missing: false };
    let half = admin.order(m1.clone(), &dev_a, op).unwrap();
    orders::publish_on(&js, &half, &half.subject()).await.unwrap();
    record(&on_m1, &half, &m1, OrderState::Underway, Value::Null).await;
    let told = order(Duration::ZERO).send(&admin, &js).await.unwrap();
    assert!(told.contains("the daemon of m1 carries it out; the daemon of m2 has not taken it yet"), "{told}");
    let stored = orders::stored(&js, &dev_a).await.unwrap();
    let copies: Vec<_> = stored.iter().map(|(machine, order)| (machine.as_str(), order.id)).collect();
    assert_eq!(copies, [("m1", half.id), ("m2", half.id)], "the same order, stored once for each machine");
    let listed = orders::table(&orders::orders_of(&js, &dev_a).await.unwrap(), Utc::now());
    let [_, on_source, on_target] = &cells(&listed)[..] else { panic!("{listed}") };
    assert!(on_source.ends_with("alice m1 move to m2 underway"), "{listed}");
    assert!(on_target.ends_with("alice m2 move here pending"), "{listed}");

    // Under way: listed, and not unsealed.
    let (_, a_js) = server.connect_as(&dev_a, Role::Ant).await;
    let identity = Identity::new(&a_js, None, &dev_a).await.unwrap();
    identity.ensure().await.unwrap();
    assert!(identity.depart(half.id, &m2, &alice).await.unwrap());
    let mut source = MoveRecord::new(half.clone(), m1.clone());
    source.step = MoveStep::Releasing;
    let keep = async |record: &MoveRecord| {
        let moves = serde_json::to_vec(&Moves { moves: vec![record.clone()] }).unwrap();
        on_m1.put(&moves_key(&m1), moves).await.unwrap();
    };
    keep(&source).await;
    let moves = merged(records(&js).await.unwrap());
    assert_eq!((moves.len(), moves[0].in_progress()), (1, true));
    let refused = unseal(&nats, &dev_a).await.unwrap_err().to_string();
    assert!(refused.contains("dev-a moves to m2 on order"), "{refused}");
    source.step = MoveStep::Failed;
    keep(&source).await;
    unseal(&nats, &dev_a).await.unwrap();
    assert!(!identity.is_moved().await, "a mark its move left behind goes");

    // Carried out: both outcomes in one answer.
    let taken =
        json!({ "workdir": "/srv/app", "home": "/home/m2/dev-a", "size": 5, "notes": ["its uplink is as it was"] });
    let left = json!({
        "home": "/home/m1/dev-a.moved-1",
        "left": [{ "path": "/home/m1/w", "branch": "ants/dev-a/t", "uncommitted": true, "unpushed": 2 }],
    });
    record(&on_m2, &half, &m2, OrderState::Applied, taken).await;
    record(&on_m1, &half, &m1, OrderState::Applied, left).await;
    let told = Decided::wait(&js, half.clone(), WAIT).await.unwrap().told(false);
    let told = told.unwrap();
    let lines: Vec<&str> = told.lines().collect();
    assert_eq!(
        lines,
        [
            "dev-a moved from m1 to m2; its daemon there starts it.",
            "Workdir on m2: /srv/app.",
            "Home on m2: /home/m2/dev-a.",
            "Left on m1: /home/m1/w on branch ants/dev-a/t with uncommitted changes and 2 commits on no remote.",
            "Old home on m1, kept for 7 days: /home/m1/dev-a.moved-1.",
            "m2: its uplink is as it was",
        ]
    );

    // Ended: the same command is another order, which m2 refuses.
    let refused = async {
        let next = loop {
            let stored = orders::stored(&js, &dev_a).await.unwrap();
            if let Some((_, next)) = stored.into_iter().find(|(machine, order)| *machine == m2 && order.id != half.id) {
                break next;
            }
            tokio::time::sleep(POLL).await;
        };
        record(&on_m2, &next, &m2, OrderState::Refused, json!("no harness codex")).await;
        record(&on_m1, &next, &m1, OrderState::Refused, json!("m2 ended the move: no harness codex")).await;
    };
    let (told, ()) = tokio::join!(order(WAIT).send(&admin, &js), refused);
    let told = told.unwrap_err().to_string();
    assert_eq!(told, "dev-a did not move from m1 to m2: the daemon of m2 refused: no harness codex");
}

/// The records of a move's two machines are one row, its errors by machine; one that ended on both is not in progress.
#[test]
fn both_machines_of_a_move_are_one_row() {
    let op = |to: &str| AdminOp::Move { to: m(to), settings: Map::new(), check: false, ignore_missing: false };
    let order = |ant: &str, to: &str| AdminOrder::new(p("alice"), m("m1"), p(ant), op(to), "");
    let (a, b) = (order("dev-a", "m2"), order("dev-b", "m3"));
    let at = |order: &AdminOrder, machine: &str, step, error: Option<&str>| MoveRecord {
        step,
        error: error.map(str::to_owned),
        ..MoveRecord::new(order.clone(), m(machine))
    };
    let records = vec![
        at(&a, "m1", MoveStep::Finishing, Some("no signer answered")),
        at(&b, "m1", MoveStep::Checking, None),
        at(&a, "m2", MoveStep::Done, None),
    ];
    let moves = merged(records);
    assert!(moves.iter().all(Move::in_progress));
    assert_eq!(
        cells(&table(&moves, moves[0].started_at)),
        [
            "ANT FROM TO STARTED BY NOTE",
            "dev-a m1 (finishing) m2 (done) 0s ago alice m1: no signer answered",
            "dev-b m1 (checking) m3 (not taken) 0s ago alice",
        ]
    );
    let ended = merged(vec![at(&a, "m1", MoveStep::Done, None), at(&a, "m2", MoveStep::Done, None)]);
    assert!(!ended[0].in_progress());
}
