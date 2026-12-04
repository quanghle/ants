//! Snapshots of a move of an ant between machines: the order, where it stands, and what its two machines say to each
//! other.

use super::*;

fn package() -> MovePackage {
    MovePackage { size: 1234, sha256: "ab12".into() }
}

fn xkey() -> DeviceKey {
    "XBLFEIK7UCHY5XKH7LGNQ4JZNVOZEWMIHPZH3LP4JUBJ6KQZDVBEWHWB".parse().unwrap()
}

fn left() -> Vec<LeftWork> {
    vec![LeftWork { path: "/w/t1".into(), branch: "ants/dev-a/t1".into(), uncommitted: true, unpushed: 2 }]
}

fn missing() -> Vec<NamedPath> {
    vec![NamedPath { path: "/keys/id".into(), named_by: "env.SSH_KEY".into() }]
}

fn op() -> AdminOp {
    AdminOp::Move {
        to: "mini".parse().unwrap(),
        settings: [("workdir".to_owned(), "/src".into())].into_iter().collect(),
        check: true,
        ignore_missing: true,
    }
}

#[test]
fn move_records() {
    snap("admin_op_move", &op());
    let order = AdminOrder {
        id: id(1),
        admin: user("alice"),
        on_behalf_of: None,
        machine: machine(),
        ant: user("dev-a"),
        op: op(),
        sent_at: at(0),
        credentials: "eyJ0eXAiOiJKV1QifQ.admin".into(),
        signature: "c2ln".into(),
    };
    let record = MoveRecord {
        order,
        machine: machine(),
        step: MoveStep::Finishing,
        error: Some("no answer from `ants signer`".into()),
        package: Some(package()),
        left_home: Some("/home/.ants/dev-a.moved-1".into()),
        started_at: at(1),
        updated_at: at(2),
    };
    snap("moves", &Moves { moves: vec![record] });
    snap(
        "moving_mark",
        &MovedMark { at: at(0), by: user("alice"), moving: Some(Moving { to: "mini".parse().unwrap(), order: id(1) }) },
    );
    snap(
        "move_report",
        &MoveReport {
            workdir: Some("/src".into()),
            home: Some("/home/.ants/dev-a".into()),
            missing: missing(),
            left: left(),
            busy: Some("a prompt on thread t1".into()),
            size: 1234,
            key: Some("UABC".into()),
            notes: vec!["the uplink was left as it is".into()],
        },
    );
}

#[test]
fn move_stream() {
    let request = MoveRequest {
        id: id(2),
        order: id(1),
        machine: "mini".parse().unwrap(),
        ask: MoveAsk::Chunk { offset: 262_144 },
        xkey: xkey(),
        sent_at: at(0),
        credentials: "eyJ0eXAiOiJKV1QifQ.host".into(),
        signature: "c2ln".into(),
    };
    snap("move_request", &request);
    snap(
        "move_ask_variants",
        &[
            MoveAsk::Offer,
            MoveAsk::Release,
            MoveAsk::Chunk { offset: 0 },
            MoveAsk::End { reason: Some("no harness".into()) },
        ],
    );
    let mut reply = MoveReply::new(&request, machine(), xkey(), "YW5zd2Vy".into(), "ZGF0YQ==".into());
    reply.sent_at = at(1);
    reply.credentials = "eyJ0eXAiOiJKV1QifQ.host".into();
    reply.signature = "c2ln".into();
    snap("move_reply", &reply);
    let offer = MoveOffer {
        settings: [("harness".to_owned(), "codex".into())].into_iter().collect(),
        home: "/home/.ants/dev-a".into(),
        origin: Some("https://example.com/repo.git".into()),
        paths: missing(),
        size: 1234,
        busy: Some("a prompt on thread t1".into()),
        left: left(),
    };
    snap(
        "move_answer_variants",
        &[
            MoveAnswer::Offer(Box::new(offer)),
            MoveAnswer::Releasing,
            MoveAnswer::Released { package: package() },
            MoveAnswer::Chunk { offset: 0 },
            MoveAnswer::Ended,
            MoveAnswer::Refused { reason: "busy".into() },
        ],
    );
}
