//! Durable digest intake, replacement, withdrawal, authority checks, settlement and bounded receipt storage.

use ants_proto::{
    BlockerBatchDraft, BlockerBatchItem, BlockerBatchState, BlockerLedger, BlockerReceipt, BlockerReceiptKey,
    FORGE_CURSORS_BUCKET, PendingBlockerBatch,
};

use super::*;
use crate::hub::{Finding, Object, Problem, apply};
use crate::records::direct_kv::DirectKv;

async fn fixture(server: &NatsServer) -> jetstream::Context {
    let (_, js) = bus_with_board(server).await;
    apply(&js, &Finding { object: Object::ForgeCursors, problem: Problem::Missing }).await.unwrap();
    js
}

fn item(board: &str, number: usize) -> BlockerBatchItem {
    BlockerBatchItem {
        key: BlockerReceiptKey {
            board: board.parse().unwrap(),
            recipient: p("dev-a"),
            tier: 0,
            incident_id: format!("incident:{number}"),
            episode_id: format!("episode:{number}"),
        },
        line: format!("blocker {number}"),
    }
}

fn prepare(generation: u64, replaces: Option<&str>, items: Vec<BlockerBatchItem>, overflow_count: u32) -> TaskOp {
    TaskOp::PrepareBlockerBatch {
        expected_generation: generation,
        expected_active: replaces.map(str::to_owned),
        batch: BlockerBatchDraft { items, overflow_count },
    }
}

async fn ask(keeper: &Keeper, op: TaskOp) -> TaskOutcome {
    keeper.answer(&TaskRequest::new(&ant("dev-a"), op)).await.unwrap()
}

fn prepared(outcome: TaskOutcome) -> PendingBlockerBatch {
    let TaskOutcome::BatchPrepared { batch } = outcome else { panic!("expected a prepared batch, got {outcome:?}") };
    *batch
}

async fn ledger(keeper: &Keeper, boards: &[&str]) -> BlockerLedger {
    let boards = boards.iter().map(|board| board.parse().unwrap()).collect();
    let outcome = ask(keeper, TaskOp::ReadBlockerLedger { boards }).await;
    let TaskOutcome::BlockerLedger { ledger } = outcome else { panic!("expected a ledger, got {outcome:?}") };
    *ledger
}

fn take(id: &str, message_id: Uuid) -> TaskOp {
    TaskOp::TakeBlockerBatch { batch_id: id.to_owned(), message_id }
}

fn settle(id: &str, message_id: Uuid) -> TaskOp {
    TaskOp::SettleBlockerBatch { batch_id: id.to_owned(), message_id }
}

fn abandon(id: &str, message_id: Uuid) -> TaskOp {
    TaskOp::AbandonBlockerBatch { batch_id: id.to_owned(), message_id }
}

async fn dispatched(keeper: &Keeper, id: &str, message_id: Uuid) {
    assert_eq!(
        ask(keeper, TaskOp::MarkBatchDispatched { batch_id: id.to_owned(), message_id }).await,
        TaskOutcome::LedgerUpdated
    );
}

fn accepted(outcome: TaskOutcome, want: &[BlockerBatchItem]) -> String {
    let TaskOutcome::BatchAccepted { items, prompt_text } = outcome else { panic!("expected intake, got {outcome:?}") };
    assert_eq!(items, want);
    prompt_text
}

#[tokio::test]
async fn hashed_wait_cycle_and_unrelated_route_settle_together_and_survive_restart() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let path = (0..24).chain([0]).map(|n| format!("sq-{n:05}")).collect::<Vec<_>>().join("->");
    let canonical = format!("wait_cycle:{path}");
    let cycle_key =
        || BlockerReceiptKey::for_wait_cycle("sq".parse().unwrap(), p("dev-a"), 0, &canonical, "cycle-episode".into());
    let items = [
        BlockerBatchItem { key: cycle_key(), line: "24 tasks in a wait cycle starting at sq-00000".into() },
        item("sq", 1),
    ];
    assert!(items[0].key.incident_id.starts_with("wait_cycle_sha256:"));
    let batch = prepared(ask(&keeper, prepare(0, None, items.to_vec(), 0)).await);
    let message_id = Uuid::now_v7();
    accepted(ask(&keeper, take(&batch.batch_id, message_id)).await, &items);
    assert_eq!(ask(&keeper, settle(&batch.batch_id, message_id)).await, TaskOutcome::LedgerUpdated);
    drop(keeper);

    let keeper = Keeper::open(&js, None).await.unwrap();
    let stored = ledger(&keeper, &["sq"]).await;
    assert_eq!(stored.receipts.len(), 2);
    assert!(stored.active_batch.is_none());
    assert_eq!(ask(&keeper, settle(&batch.batch_id, message_id)).await, TaskOutcome::LedgerUpdated);
    let duplicate = BlockerBatchItem { key: cycle_key(), line: items[0].line.clone() };
    assert!(matches!(
        ask(&keeper, prepare(stored.generation, None, vec![duplicate, item("sq", 2)], 0)).await,
        TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } }
    ));
    assert_eq!(ledger(&keeper, &["sq"]).await, stored);
    assert_eq!(ask(&keeper, TaskOp::ResolveBlockerReceipt { key: cycle_key() }).await, TaskOutcome::LedgerUpdated);
    let resolved = ledger(&keeper, &["sq"]).await;
    assert_eq!(resolved.receipts.len(), 2);
    assert!(resolved.receipts.iter().any(|receipt| receipt.key == cycle_key() && receipt.resolved_at.is_some()));
    assert!(resolved.receipts.iter().any(|receipt| receipt.key == items[1].key && receipt.resolved_at.is_none()));
}

#[tokio::test]
async fn a_board_scoped_resolution_keeps_other_receipts_and_active_batch_items() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    add_board(&js, "peer").await;
    let mut directory = forest();
    directory.create(Team::new(p("peer-team"), p("dev-c"), ants_test_support::human()), Some(&p("backend"))).unwrap();
    let teams = crate::teams::open(&js, None).await.unwrap();
    let (_, last) = teams.lookup_last(TEAM_DIRECTORY_KEY).await.unwrap();
    assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
    let keeper = Keeper::open(&js, None).await.unwrap();
    let mut peer = keeper.stores.board(&"peer".parse().unwrap()).await.unwrap().unwrap();
    peer.team = p("peer-team");
    keeper.stores.boards.put("peer", serde_json::to_vec(&peer).unwrap()).await.unwrap();
    let mut peer_item = item("peer", 2);
    peer_item.key.tier = 1;
    let batch = prepared(ask(&keeper, prepare(0, None, vec![item("sq", 1), peer_item.clone()], 0)).await);
    let receipt = |key| BlockerReceipt {
        key,
        first_alerted_at: Utc::now(),
        batch_id: batch.batch_id.clone(),
        resolved_at: None,
        review_digest: None,
        review_digest_at: None,
    };
    let sq: TaskId = "sq-one".parse().unwrap();
    let sq_receipt =
        receipt(BlockerReceiptKey::for_missing_review("sq".parse().unwrap(), p("dev-a"), 0, &sq, "old".into()));
    let peer_receipt = receipt(peer_item.key.clone());
    let kv = DirectKv::new(&js, None, FORGE_CURSORS_BUCKET).await.unwrap();
    let mut stored =
        serde_json::from_slice::<serde_json::Value>(&kv.get("blocker_ledger.dev-a").await.unwrap().unwrap()).unwrap();
    stored["receipts"] = serde_json::json!([sq_receipt, peer_receipt]);
    kv.put("blocker_ledger.dev-a", serde_json::to_vec(&stored).unwrap()).await.unwrap();
    let key = format!("first_review.{}", sq.key());
    let record = serde_json::json!({
        "assessment":{"key":null,"disposition":"ended","reason":"approved","missing":[],"covered":[],"uncertain":[],"lost_approval":null,"approval_only":null,"covered_at":null,"source":null},
        "episode":"old","ended":true,"duration":0,"last_sample":null,"last_server":null,"session":null,
        "task_cursor":0,"board_cursor":0,"task_revision":0,"board_revision":0,"child_revisions":{},"forge_revision":0,
        "aliases_revision":0,"watermark":null,"timer_evidence":{},"receipts":{}
    });
    kv.put(&key, serde_json::to_vec(&record).unwrap()).await.unwrap();
    let scoped = ledger(&keeper, &["sq"]).await;
    assert_eq!(scoped.receipts.len(), 1);
    assert!(scoped.receipts[0].resolved_at.is_some());
    assert_eq!(scoped.active_batch.as_ref().unwrap().items, vec![item("sq", 1)]);
    let both = ledger(&keeper, &["sq", "peer"]).await;
    assert_eq!(both.receipts.len(), 2);
    assert!(both.receipts.iter().any(|r| r.key == peer_receipt.key && r.resolved_at.is_none()));
    assert_eq!(both.active_batch.as_ref().unwrap().items, vec![item("sq", 1), peer_item]);
}

#[tokio::test]
async fn intake_reopens_after_restart_and_rechecks_the_same_request_after_authority_changes() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    add_board(&js, "peer").await;
    let mut directory = forest();
    directory.create(Team::new(p("peer-team"), p("dev-c"), ants_test_support::human()), Some(&p("backend"))).unwrap();
    let teams = crate::teams::open(&js, None).await.unwrap();
    let (_, last) = teams.lookup_last(TEAM_DIRECTORY_KEY).await.unwrap();
    assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
    let keeper = Keeper::open(&js, None).await.unwrap();
    let mut board = keeper.stores.board(&"peer".parse().unwrap()).await.unwrap().unwrap();
    board.team = p("peer-team");
    keeper.stores.boards.put("peer", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let mut peer = item("peer", 2);
    peer.key.tier = 1;
    let items = [item("sq", 1), peer];
    let request = TaskRequest::new(&ant("dev-a"), prepare(0, None, items.to_vec(), 0));
    let batch = prepared(keeper.answer(&request).await.unwrap());
    drop(keeper);
    let keeper = Keeper::open(&js, None).await.unwrap();
    assert_eq!(prepared(keeper.answer(&request).await.unwrap()), batch);
    assert_eq!(ledger(&keeper, &["sq", "peer"]).await.active_batch, Some(batch.clone()));
    let owner = Uuid::now_v7();
    dispatched(&keeper, &batch.batch_id, owner).await;
    drop(keeper);
    let keeper = Keeper::open(&js, None).await.unwrap();
    assert!(matches!(
        ledger(&keeper, &["sq", "peer"]).await.active_batch.unwrap().state,
        BlockerBatchState::Dispatched { .. }
    ));
    let intake = TaskRequest::new(&ant("dev-a"), take(&batch.batch_id, owner));
    assert!(accepted(keeper.answer(&intake).await.unwrap(), &items).contains("- blocker 2\n"));
    drop(keeper);
    let keeper = Keeper::open(&js, None).await.unwrap();
    assert!(ledger(&keeper, &["sq", "peer"]).await.receipts.is_empty());
    assert_eq!(ask(&keeper, take(&batch.batch_id, Uuid::now_v7())).await, TaskOutcome::BatchSuperseded);
    directory.clear_lead(&p("peer-team")).unwrap();
    let (_, last) = teams.lookup_last(TEAM_DIRECTORY_KEY).await.unwrap();
    assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
    let prompt = accepted(keeper.answer(&intake).await.unwrap(), &items[..1]);
    assert!(!prompt.contains("blocker 2"));
    assert_eq!(prompt, accepted(keeper.answer(&intake).await.unwrap(), &items[..1]));
    directory.set_lead(&p("backend"), &p("dev-b")).unwrap();
    let (_, last) = teams.lookup_last(TEAM_DIRECTORY_KEY).await.unwrap();
    assert!(crate::teams::write(&teams, &directory, last).await.unwrap());
    let unauthorized = ask(&keeper, TaskOp::ReadBlockerLedger { boards: vec!["peer".parse().unwrap()] }).await;
    assert!(matches!(unauthorized, TaskOutcome::Refused { refusal: TaskRefusal::NotAllowed { .. } }));
    assert_eq!(keeper.answer(&intake).await.unwrap(), TaskOutcome::BatchSuperseded);
    assert_eq!(ask(&keeper, settle(&batch.batch_id, owner)).await, TaskOutcome::BatchSuperseded);
}

#[tokio::test]
async fn two_keepers_serialize_replacement_and_intake_in_both_orders() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let one = Keeper::open(&js, None).await.unwrap();
    let two = Keeper::open(&js, None).await.unwrap();
    let owner = Uuid::now_v7();
    let a = item("sq", 1);
    let b = item("sq", 2);
    let first = prepared(ask(&one, prepare(0, None, vec![a.clone()], 0)).await);
    dispatched(&one, &first.batch_id, owner).await;
    let second = prepared(ask(&two, prepare(1, Some(&first.batch_id), vec![a.clone(), b.clone()], 0)).await);
    assert_eq!(ask(&one, take(&first.batch_id, owner)).await, TaskOutcome::BatchSuperseded);
    accepted(ask(&one, take(&second.batch_id, owner)).await, &[a.clone(), b.clone()]);
    assert!(ledger(&two, &["sq"]).await.receipts.is_empty());
    assert_eq!(ask(&two, abandon(&second.batch_id, Uuid::now_v7())).await, TaskOutcome::BatchSuperseded);
    assert_eq!(ask(&two, abandon(&second.batch_id, owner)).await, TaskOutcome::LedgerUpdated);
    assert!(ledger(&one, &["sq"]).await.receipts.is_empty());

    let first = prepared(ask(&one, prepare(2, None, vec![a.clone()], 0)).await);
    dispatched(&two, &first.batch_id, owner).await;
    accepted(ask(&one, take(&first.batch_id, owner)).await, &[a]);
    assert_eq!(
        ask(&two, prepare(3, Some(&first.batch_id), vec![item("sq", 1), b.clone()], 0)).await,
        TaskOutcome::LedgerChanged
    );
    assert_eq!(ask(&two, settle(&first.batch_id, owner)).await, TaskOutcome::LedgerUpdated);
    let second = prepared(ask(&two, prepare(3, None, vec![b.clone()], 0)).await);
    let owner = Uuid::now_v7();
    accepted(ask(&one, take(&second.batch_id, owner)).await, &[b]);
    assert_eq!(ask(&two, abandon(&second.batch_id, owner)).await, TaskOutcome::LedgerUpdated);

    let first = prepared(ask(&one, prepare(4, None, vec![item("sq", 2)], 0)).await);
    let owner = Uuid::now_v7();
    dispatched(&one, &first.batch_id, owner).await;
    let replacement = TaskRequest::new(&ant("dev-a"), prepare(5, Some(&first.batch_id), vec![item("sq", 2)], 0));
    let intake = TaskRequest::new(&ant("dev-a"), take(&first.batch_id, owner));
    let (prepare_outcome, intake_outcome) = tokio::join!(two.answer(&replacement), one.answer(&intake));
    match (prepare_outcome.unwrap(), intake_outcome.unwrap()) {
        (TaskOutcome::BatchPrepared { .. }, TaskOutcome::BatchSuperseded)
        | (TaskOutcome::LedgerChanged, TaskOutcome::BatchAccepted { .. }) => {}
        outcomes => panic!("exactly one transition must win, got {outcomes:?}"),
    }
    assert_eq!(ledger(&one, &["sq"]).await.receipts.len(), 1);
}

#[tokio::test]
async fn withdrawn_unread_batch_does_not_write_receipts_or_reopen_on_stale_requests() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let one = Keeper::open(&js, None).await.unwrap();
    let two = Keeper::open(&js, None).await.unwrap();
    let prepare = TaskRequest::new(&ant("dev-a"), prepare(0, None, vec![item("sq", 1)], 0));
    let batch = prepared(one.answer(&prepare).await.unwrap());
    let id = Uuid::now_v7();
    dispatched(&one, &batch.batch_id, id).await;
    let stale_copy = Uuid::now_v7();
    assert_eq!(ask(&two, abandon(&batch.batch_id, stale_copy)).await, TaskOutcome::BatchSuperseded);
    assert_eq!(ask(&two, take(&batch.batch_id, stale_copy)).await, TaskOutcome::BatchSuperseded);
    assert_eq!(ask(&two, settle(&batch.batch_id, id)).await, TaskOutcome::BatchSuperseded);
    assert_eq!(ask(&two, abandon(&batch.batch_id, id)).await, TaskOutcome::LedgerUpdated);
    assert_eq!(ask(&one, take(&batch.batch_id, id)).await, TaskOutcome::BatchSuperseded);
    assert_eq!(one.answer(&prepare).await.unwrap(), TaskOutcome::LedgerChanged);
    assert_eq!(ask(&two, prepare.op).await, TaskOutcome::LedgerChanged);
    let ledger = ledger(&two, &["sq"]).await;
    assert!(ledger.active_batch.is_none() && ledger.receipts.is_empty());
}

#[tokio::test]
async fn failed_settlement_is_atomic_and_an_overflow_route_survives_success_and_replay() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let one = Keeper::open(&js, None).await.unwrap();
    let two = Keeper::open(&js, None).await.unwrap();
    let items: Vec<_> = (1..=20).map(|n| item("sq", n)).collect();
    let batch = prepared(ask(&one, prepare(0, None, items.clone(), 1)).await);
    let id = Uuid::now_v7();
    assert!(accepted(ask(&one, take(&batch.batch_id, id)).await, &items).contains("1 more active"));
    let BlockerBatchState::Accepted { accepted_at, .. } = ledger(&two, &["sq"]).await.active_batch.unwrap().state
    else {
        panic!("intake should be durable");
    };

    let mut stream = js.get_stream(subject::kv_stream(FORGE_CURSORS_BUCKET)).await.unwrap();
    let original = stream.info().await.unwrap().config.clone();
    let limited = jetstream::stream::Config { max_message_size: 1, ..original.clone() };
    js.update_stream(&limited).await.unwrap();
    let request = TaskRequest::new(&ant("dev-a"), settle(&batch.batch_id, id));
    assert!(one.answer(&request).await.is_err(), "the stream refused the receipt write");
    let before = ledger(&two, &["sq"]).await;
    assert!(before.receipts.is_empty() && before.active_batch.is_some());

    js.update_stream(&original).await.unwrap();
    drop(one.answer(&request).await.unwrap());
    let stored = ledger(&two, &["sq"]).await;
    assert!(stored.active_batch.is_none());
    assert_eq!(stored.receipts.len(), 20);
    for (receipt, item) in stored.receipts.iter().zip(&items) {
        assert_eq!(receipt.key, item.key);
        assert!(receipt.first_alerted_at >= accepted_at);
        assert_eq!(receipt.first_alerted_at, stored.receipts[0].first_alerted_at);
    }
    assert_eq!(two.answer(&request).await.unwrap(), TaskOutcome::LedgerUpdated);
    assert_eq!(ledger(&two, &["sq"]).await, stored);
    assert_eq!(ask(&two, take(&batch.batch_id, id)).await, TaskOutcome::BatchSuperseded);
    assert!(matches!(
        ask(&two, prepare(1, None, vec![item("sq", 1)], 0)).await,
        TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } }
    ));
    let extra = item("sq", 21);
    let next = prepared(ask(&two, prepare(1, None, vec![extra.clone()], 0)).await);
    accepted(ask(&two, take(&next.batch_id, Uuid::now_v7())).await, &[extra]);
}

#[tokio::test]
async fn malformed_items_and_routes_outside_the_current_tier_are_refused() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let valid = item("sq", 1);
    let mut wrong_tier = valid.clone();
    wrong_tier.key.tier = 1;
    let mut wrong_recipient = valid.clone();
    wrong_recipient.key.recipient = p("boss");
    for item in [wrong_tier, wrong_recipient, item("missing", 1)] {
        assert!(matches!(
            ask(&keeper, prepare(0, None, vec![item], 0)).await,
            TaskOutcome::Refused { refusal: TaskRefusal::NotAllowed { .. } }
        ));
    }
    let mut ancestor = valid.clone();
    ancestor.key.recipient = p("boss");
    ancestor.key.tier = 1;
    let request = TaskRequest::new(&ant("boss"), prepare(0, None, vec![ancestor], 0));
    prepared(keeper.answer(&request).await.unwrap());
    let mut bad_line = valid.clone();
    bad_line.line = "injected\nline".to_owned();
    let mut too_long = valid.clone();
    too_long.line = "x".repeat(1025);
    for items in [
        vec![],
        vec![valid.clone(), valid.clone()],
        (0..21).map(|n| item("sq", n)).collect(),
        vec![bad_line],
        vec![too_long],
    ] {
        assert!(matches!(
            ask(&keeper, prepare(0, None, items, 0)).await,
            TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } }
        ));
    }
    assert!(matches!(
        ask(&keeper, prepare(0, None, vec![valid], u32::MAX)).await,
        TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } }
    ));
    assert_eq!(ledger(&keeper, &["sq"]).await, BlockerLedger::default());
}

#[tokio::test]
async fn resolution_prunes_only_old_resolved_receipts_and_prepare_reserves_settlement_space() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let kv = DirectKv::new(&js, None, FORGE_CURSORS_BUCKET).await.unwrap();
    let stored_key = "blocker_ledger.dev-a";
    let old = Utc::now() - chrono::TimeDelta::days(40);
    let receipt = |key, resolved_at| BlockerReceipt {
        key,
        first_alerted_at: old,
        batch_id: format!("blocker-batch:dev-a:{}", Uuid::now_v7()),
        resolved_at,
        review_digest: None,
        review_digest_at: None,
    };
    let mut receipts: Vec<_> =
        (0..256).map(|n| receipt(item("sq", n).key, Some(old + chrono::TimeDelta::seconds(n as i64)))).collect();
    receipts.extend([receipt(item("sq", 256).key, None), receipt(item("sq", 257).key, None)]);
    let before = BlockerLedger { receipts, ..BlockerLedger::default() };
    kv.put(stored_key, serde_json::to_vec(&before).unwrap()).await.unwrap();
    let resolve = TaskOp::ResolveBlockerReceipt { key: item("sq", 256).key };
    assert_eq!(ask(&keeper, resolve.clone()).await, TaskOutcome::LedgerUpdated);
    let view = ledger(&keeper, &["sq"]).await;
    assert_eq!(view.receipts.len(), 257);
    assert!(!view.receipts.iter().any(|r| r.key == item("sq", 0).key));
    assert!(view.receipts.iter().any(|r| r.key == item("sq", 257).key && r.resolved_at.is_none()));
    assert_eq!(ask(&keeper, resolve).await, TaskOutcome::LedgerUpdated);
    assert_eq!(ledger(&keeper, &["sq"]).await, view);

    let mut large = BlockerLedger::default();
    for n in 0..350 {
        let mut route = item("sq", n).key;
        route.incident_id = format!("{n:0256}");
        route.episode_id = "e".repeat(256);
        large.receipts.push(receipt(route, None));
    }
    while serde_json::to_vec(&large).unwrap().len() < 250 * 1024 {
        let n = large.receipts.len();
        let mut key = item("sq", n).key;
        key.incident_id = format!("{n:0256}");
        key.episode_id = "e".repeat(256);
        large.receipts.push(receipt(key, None));
    }
    kv.put(stored_key, serde_json::to_vec(&large).unwrap()).await.unwrap();
    assert!(matches!(
        ask(&keeper, prepare(0, None, vec![item("sq", 999)], 0)).await,
        TaskOutcome::Refused { refusal: TaskRefusal::Invalid { .. } }
    ));
    assert_eq!(ledger(&keeper, &["sq"]).await, large);
}

#[tokio::test]
async fn prepare_prunes_oldest_resolved_receipts_to_fit_below_the_count_limit() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let kv = DirectKv::new(&js, None, FORGE_CURSORS_BUCKET).await.unwrap();
    let old = Utc::now() - chrono::TimeDelta::days(40);
    let mut before = BlockerLedger::default();
    while serde_json::to_vec(&before).unwrap().len() < 256 * 1024 - 1400 {
        let n = before.receipts.len();
        let mut key = item("sq", n).key;
        key.incident_id = format!("{n:03}{}", "\\".repeat(253));
        key.episode_id = "\\".repeat(256);
        before.receipts.push(BlockerReceipt {
            key,
            first_alerted_at: old,
            batch_id: format!("blocker-batch:dev-a:{}", Uuid::now_v7()),
            resolved_at: (n != 0).then(|| old + chrono::TimeDelta::seconds(n as i64)),
            review_digest: None,
            review_digest_at: None,
        });
    }
    assert!(before.receipts.len() < 256);
    let oldest_resolved = before.receipts[1].key.clone();
    let unresolved = before.receipts[0].clone();
    let newest_resolved = before.receipts.last().unwrap().clone();
    before.receipts.reverse();
    kv.put("blocker_ledger.dev-a", serde_json::to_vec(&before).unwrap()).await.unwrap();

    let mut draft = item("sq", 999);
    draft.line = "\"".repeat(1024);
    let batch = prepared(ask(&keeper, prepare(0, None, vec![draft.clone()], 0)).await);
    let view = ledger(&keeper, &["sq"]).await;
    assert_eq!(view.active_batch, Some(batch.clone()));
    assert!(view.receipts.contains(&unresolved));
    assert!(view.receipts.contains(&newest_resolved));
    assert!(!view.receipts.iter().any(|r| r.key == oldest_resolved));
    let mut original = before.receipts;
    original.reverse();
    let retained = view.receipts.len() - 1;
    assert_eq!(view.receipts[1..], original[original.len() - retained..]);

    let envelope = Uuid::now_v7();
    accepted(ask(&keeper, take(&batch.batch_id, envelope)).await, std::slice::from_ref(&draft));
    assert_eq!(ask(&keeper, settle(&batch.batch_id, envelope)).await, TaskOutcome::LedgerUpdated);
    let settled = ledger(&keeper, &["sq"]).await;
    assert_eq!(settled.active_batch, None);
    assert_eq!(settled.receipts.len(), view.receipts.len() + 1);
    assert!(settled.receipts.iter().any(|r| r.key == draft.key && r.resolved_at.is_none()));
}

#[tokio::test]
async fn terminal_withdrawal_before_dispatch_mark_clears_the_prepared_batch() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    let sender = Keeper::open(&js, None).await.unwrap();
    let receiver = Keeper::open(&js, None).await.unwrap();
    let first = prepared(ask(&sender, prepare(0, None, vec![item("sq", 1)], 0)).await);
    let id = Uuid::now_v7();

    assert_eq!(ask(&receiver, abandon(&first.batch_id, id)).await, TaskOutcome::LedgerUpdated);
    let state = ledger(&sender, &["sq"]).await;
    assert!(state.receipts.is_empty() && state.active_batch.is_none());
    let late_mark = TaskOp::MarkBatchDispatched { batch_id: first.batch_id.clone(), message_id: id };
    assert_eq!(ask(&sender, late_mark).await, TaskOutcome::BatchSuperseded);
    assert_eq!(ask(&receiver, take(&first.batch_id, id)).await, TaskOutcome::BatchSuperseded);
    let next = prepared(ask(&sender, prepare(1, None, vec![item("sq", 1)], 0)).await);
    assert_ne!(next.batch_id, first.batch_id);
}

#[tokio::test]
async fn an_expired_or_fully_unauthorized_prepared_batch_can_be_replaced() {
    let Some(server) = NatsServer::start() else { return };
    let js = fixture(&server).await;
    add_board(&js, "peer").await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let initial = prepared(ask(&keeper, prepare(0, None, vec![item("sq", 1)], 0)).await);
    let replacement = || prepare(1, Some(&initial.batch_id), vec![item("peer", 2)], 0);
    assert_eq!(ask(&keeper, replacement()).await, TaskOutcome::LedgerChanged);

    let mut board = keeper.stores.board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.team = p("eng");
    keeper.stores.boards.put("sq", serde_json::to_vec(&board).unwrap()).await.unwrap();
    let visible = ledger(&keeper, &["peer"]).await.active_batch.unwrap();
    assert!(visible.items.is_empty());
    let next = prepared(ask(&keeper, replacement()).await);
    assert_eq!(next.replaces.as_ref(), Some(&initial.batch_id));
    assert_eq!(ask(&keeper, take(&initial.batch_id, Uuid::now_v7())).await, TaskOutcome::BatchSuperseded);

    let kv = DirectKv::new(&js, None, FORGE_CURSORS_BUCKET).await.unwrap();
    let key = "blocker_ledger.dev-a";
    let mut record: serde_json::Value = serde_json::from_slice(&kv.get(key).await.unwrap().unwrap()).unwrap();
    record["active_batch"]["created_at"] = serde_json::json!(Utc::now() - chrono::TimeDelta::days(31));
    kv.put(key, serde_json::to_vec(&record).unwrap()).await.unwrap();
    let fresh = prepared(ask(&keeper, prepare(2, Some(&next.batch_id), vec![item("peer", 2)], 0)).await);
    assert_ne!(fresh.batch_id, next.batch_id);
    assert!(ledger(&keeper, &["peer"]).await.receipts.is_empty());
}
