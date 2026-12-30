//! Open tool requests survive history and settle on decisions, cancellation and expiry in the HTTP chat.

use super::*;
use ants_tui::tools::{HeldAct, Update as ToolUpdate};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

fn request(title: &str, ago: i64, ttl: i64) -> ants_proto::ApprovalRequest {
    let mut request = ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        ThreadId::generate(),
        ants_proto::ToolCall { kind: "execute".into(), title: title.into(), ..Default::default() },
        vec![ants_proto::Verdict::AllowOnce, ants_proto::Verdict::Reject],
        Duration::from_secs(3600),
    );
    request.human = Some("alice".parse().unwrap());
    request.requested_at = Utc::now() - chrono::Duration::seconds(ago);
    request.expires_at = request.requested_at + chrono::Duration::seconds(ttl);
    request
}

fn json(value: &impl serde::Serialize) -> serde_json::Value {
    serde_json::to_value(value).unwrap()
}

fn host() -> HttpHost {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connected = true;
    host.events = Some(Box::new(Quiet));
    host
}

fn snapshot(host: &mut HttpHost, bodies: Vec<serde_json::Value>) {
    let entities = bodies
        .into_iter()
        .zip(1..)
        .map(|(body, rev)| ants_proto::api::Entity {
            kind: EntityKind::Message,
            key: format!("row{rev}"),
            rev,
            body: Some(body),
        })
        .collect::<Vec<_>>();
    let watermark = entities.len() as u64;
    let _ = host.event(Event::Snapshot(ants_proto::api::Snapshot {
        scope: Scope::new("messages").unwrap(),
        part: 0,
        last: true,
        watermark,
        entities,
        history: None,
    }));
}

fn take(model: &mut ants_tui::model::Model, update: Update) {
    if let Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } = update {
        drop(model.take(*event, Utc::now()));
    }
}

async fn pending(bodies: Vec<serde_json::Value>, wait: Duration) -> Vec<String> {
    let mut host = host();
    snapshot(&mut host, bodies);
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    let until = tokio::time::Instant::now() + wait;
    while let Ok(update) = tokio::time::timeout_at(until, host.next()).await {
        take(&mut model, update);
    }
    model.data.live.approvals.iter().map(|r| r.tool.title.clone()).collect()
}

#[tokio::test]
async fn probe633_pending_control_a_waiting_request_stays_and_a_decided_one_goes() {
    let (waiting, decided) = (request("waiting", 1, 3600), request("decided", 1, 3600));
    let decision = decided.decide(ants_proto::Verdict::AllowOnce);
    assert_eq!(
        pending(vec![json(&waiting), json(&decided), json(&decision)], Duration::from_millis(500)).await,
        ["waiting"]
    );
}

#[tokio::test]
async fn probe633_pending_an_expired_request_in_the_snapshot_does_not_wait() {
    assert!(
        pending(vec![json(&request("expired yesterday", 86400, 300))], Duration::from_millis(500)).await.is_empty()
    );
}

#[tokio::test]
async fn probe633_pending_a_request_expiring_while_the_chat_is_open_ends() {
    assert!(pending(vec![json(&request("expires now", 0, 1))], Duration::from_secs(3)).await.is_empty());
}

#[tokio::test]
async fn probe633_pending_a_cancelled_request_ends() {
    let request = request("cancelled", 1, 3600);
    assert!(
        pending(vec![json(&request), json(&request.cancelled(Utc::now()))], Duration::from_millis(500))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn probe633_pending_a_request_first_known_from_the_held_read_ends_when_decided() {
    let mut host = host();
    host.watch(&[
        Wanted::new(Part::Feed, Opening(1)),
        Wanted { part: Part::Views, opening: Opening(2), views: Some(Default::default()) },
    ]);
    host.ready.clear();
    let request = request("held", 1, 3600);
    let act = HeldAct {
        human: "alice".parse().unwrap(),
        assistant: "pa".parse().unwrap(),
        verdict: ants_proto::Verdict::AllowOnce,
        sent_at: Utc::now(),
    };
    let updates = vec![ToolUpdate::Pending(request.clone()), ToolUpdate::Held(request.clone(), vec![act])];
    let update = host.completed(viewed(
        Part::Views,
        Opening(2),
        ants_tui::watched::ViewEvent::HeldBatch(updates, Ok(Vec::new())),
    ));
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    take(&mut model, update);
    while let Some(update) = host.ready.pop_front() {
        take(&mut model, update);
    }
    assert_eq!(model.data.live.approvals.len(), 1);
    let _ = host.event(Event::Change(ants_proto::api::Change {
        scope: Scope::new("messages").unwrap(),
        kind: EntityKind::Message,
        key: "decision".into(),
        rev: 9,
        op: ChangeOp::Put,
        body: Some(json(&request.decide(ants_proto::Verdict::AllowOnce))),
    }));
    while let Some(update) = host.ready.pop_front() {
        take(&mut model, update);
    }
    assert!(model.data.live.approvals.is_empty());
}

#[tokio::test]
async fn held_snapshots_update_tool_cards_once_and_clear_them_when_the_decision_drops() {
    let request = request("held", 1, 3600);
    let decision = ants_proto::api::AssistantDecision {
        assistant: "pa".parse().unwrap(),
        act: ants_proto::Act::Decision {
            ant: request.ant.clone(),
            request_id: request.id,
            verdict: ants_proto::Verdict::AllowOnce,
        },
        request: request.clone(),
        sent_at: Utc::now(),
    };
    let order = ants_proto::AdminOrder::new(
        "pa".parse().unwrap(),
        "m1".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        "test",
    );
    let read = Arc::new(AtomicBool::new(true));
    let has_decision = read.clone();
    let (url, _, server) = recording(move |line, _| {
        if !line.contains("/assistant/held") {
            return None;
        }
        Some(serde_json::json!({
            "orders": [order],
            "decisions": if has_decision.load(Ordering::Relaxed) { vec![decision.clone()] } else { Vec::new() },
        }))
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.opening.insert(Part::Feed, Opening(1));
    host.opening.insert(Part::Views, Opening(2));
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    for (expected, acts) in [(vec!["pending", "held"], 1), (Vec::new(), 1), (vec!["held"], 0)] {
        if acts == 0 {
            read.store(false, Ordering::Relaxed);
        }
        host.held(Opening(2));
        let raw = host.jobs.next().await.unwrap();
        let update = host.completed(raw);
        let mut kinds = Vec::new();
        let mut read_orders = false;
        for update in std::iter::once(update).chain(std::mem::take(&mut host.ready)) {
            if let Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } = &update
                && let live::Event::Approval(update) = event.as_ref()
            {
                kinds.push(match update {
                    ToolUpdate::Pending(_) => "pending",
                    ToolUpdate::Held(_, _) => "held",
                    ToolUpdate::Resolved(_, _) => "resolved",
                });
            }
            if let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update {
                assert!(
                    matches!(event.as_ref(), ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Read(Ok(orders))) if orders.len() == 1)
                );
                model.view_event(*event, Utc::now());
                read_orders = true;
            } else {
                take(&mut model, update);
            }
        }
        assert_eq!(kinds, expected);
        assert!(read_orders);
        assert_eq!(ants_tui::held::acts(&model.data, &request).len(), acts);
        assert_eq!(ants_tui::held::items(&model.data).len(), acts + 1);
    }
    server.abort();
}

struct HeldRead {
    host: HttpHost,
    model: ants_tui::model::Model,
    shown: Arc<AtomicBool>,
    request: ants_proto::ApprovalRequest,
    act: HeldAct,
    server: tokio::task::JoinHandle<()>,
}

impl HeldRead {
    async fn new() -> Self {
        let request = request("held", 1, 3600);
        let act = HeldAct {
            human: "alice".parse().unwrap(),
            assistant: "pa".parse().unwrap(),
            verdict: ants_proto::Verdict::AllowOnce,
            sent_at: Utc::now(),
        };
        let decision = ants_proto::api::AssistantDecision {
            assistant: act.assistant.clone(),
            act: act.act(&request),
            request: request.clone(),
            sent_at: act.sent_at,
        };
        let shown = Arc::new(AtomicBool::new(true));
        let read = shown.clone();
        let (url, _, server) = recording(move |line, _| {
            line.contains("/assistant/held").then(|| {
                let decisions = if read.load(Ordering::Relaxed) { vec![decision.clone()] } else { Vec::new() };
                serde_json::json!({"orders": [], "decisions": decisions})
            })
        })
        .await;
        let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
        host.opening.insert(Part::Feed, Opening(1));
        host.opening.insert(Part::Views, Opening(2));
        let model = ants_tui::model::Model::new(
            live::State::new("alice".parse().unwrap(), Duration::from_secs(60)),
            "real".into(),
        );
        Self { host, model, shown, request, act, server }
    }

    async fn poll(&mut self) -> Vec<String> {
        self.host.held(Opening(2));
        let raw = self.host.jobs.next().await.unwrap();
        let update = self.host.completed(raw);
        let mut kinds = Vec::new();
        for update in std::iter::once(update).chain(std::mem::take(&mut self.host.ready)) {
            if let Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } = &update
                && let live::Event::Approval(update) = event.as_ref()
            {
                kinds.push(match update {
                    ToolUpdate::Pending(_) => "pending".into(),
                    ToolUpdate::Held(_, acts) => format!("held:{}", acts.len()),
                    ToolUpdate::Resolved(_, _) => "resolved".into(),
                });
            }
            if let Update::Read { value: Read::Value(HostEvent::Viewed(event)), .. } = update {
                assert!(matches!(
                    event.as_ref(),
                    ants_tui::watched::ViewEvent::Held(ants_tui::held::Event::Read(Ok(_)))
                ));
                self.model.view_event(*event, Utc::now());
            } else {
                take(&mut self.model, update);
            }
        }
        kinds
    }

    fn items(&self) -> Vec<ants_tui::held::Item> {
        ants_tui::held::items(&self.model.data)
    }
}

#[tokio::test]
async fn a_dropped_held_decision_returns_to_chat_when_the_service_offers_it_again() {
    let mut read = HeldRead::new().await;
    assert_eq!(read.poll().await, ["pending", "held:1"]);
    assert!(
        matches!(&read.items()[..], [ants_tui::held::Item::Decision(decision)] if decision.request == read.request && decision.act == read.act)
    );
    assert_eq!(read.poll().await, Vec::<String>::new());
    read.shown.store(false, Ordering::Relaxed);
    assert_eq!(read.poll().await, ["held:0"]);
    assert!(read.items().is_empty());
    assert_eq!(read.model.data.live.approvals.len(), 1);
    assert_eq!(read.host.approvals.assistants().len(), 1);
    read.shown.store(true, Ordering::Relaxed);
    assert_eq!(read.poll().await, ["held:1"]);
    assert!(
        matches!(&read.items()[..], [ants_tui::held::Item::Decision(decision)] if decision.request == read.request && decision.act == read.act)
    );
    assert_eq!(read.poll().await, Vec::<String>::new());
    read.server.abort();
}

#[tokio::test]
async fn a_held_decision_returns_to_chat_after_a_standing_mismatch() {
    let mut read = HeldRead::new().await;
    assert_eq!(read.poll().await, ["pending", "held:1"]);
    let key = (read.request.ant.clone(), read.request.id);
    let standing = "other".parse().unwrap();
    let updates = read.host.approvals.consent(&key, &read.act, Some(&standing), None, None);
    assert!(matches!(&updates[..], [ToolUpdate::Held(_, acts)] if acts.is_empty()));
    read.host.approval_updates(updates);
    assert_eq!(read.poll().await, ["held:0", "held:1"]);
    assert!(
        matches!(&read.items()[..], [ants_tui::held::Item::Decision(decision)] if decision.request == read.request && decision.act == read.act)
    );
    assert_eq!(read.model.data.live.approvals.len(), 1);
    read.server.abort();
}

#[tokio::test]
async fn an_explicit_deny_keeps_a_held_decision_out_of_chat_on_later_polls() {
    let mut read = HeldRead::new().await;
    assert_eq!(read.poll().await, ["pending", "held:1"]);
    let key = (read.request.ant.clone(), read.request.id);
    let confirmations = ants_proto::Confirmations::new(
        "alice".parse().unwrap(),
        vec![ants_proto::ConfirmedAct {
            assistant: read.act.assistant.clone(),
            act: read.act.act(&read.request),
            answer: ants_proto::ActAnswer::Deny,
            until: read.request.expires_at,
        }],
        Utc::now(),
        "jwt",
    );
    let updates = read.host.approvals.consent(&key, &read.act, Some(&read.act.assistant), Some(&confirmations), None);
    assert!(matches!(&updates[..], [ToolUpdate::Held(_, acts)] if acts.is_empty()));
    read.host.approval_updates(updates);
    read.shown.store(false, Ordering::Relaxed);
    assert_eq!(read.poll().await, ["held:0", "held:0"]);
    read.shown.store(true, Ordering::Relaxed);
    assert!(read.poll().await.is_empty());
    assert!(read.items().is_empty());
    assert_eq!(read.model.data.live.approvals.len(), 1);
    read.server.abort();
}

#[tokio::test]
async fn an_escalation_chain_decision_settles_only_its_open_request() {
    let mut host = host();
    let request = request("chain", 1, 3600);
    snapshot(&mut host, vec![json(&request)]);
    let entry = serde_json::from_value(serde_json::json!({
        "ant":request.ant,"machine":"m","instance":"i","harness":"h","capabilities":[],
        "started_at":Utc::now(),"heartbeat_at":Utc::now(),"activity":"idle","handling":0,"harnesses":0,
        "version":"1","perms":1,"escalate_to":["lead"]
    }))
    .unwrap();
    host.colony.push(entry);
    let decision = request.decide(ants_proto::Verdict::Reject);
    let wrong =
        ants_proto::Envelope::decision(request.thread_id.clone(), "stranger".parse().unwrap(), decision.clone());
    host.message("messages", 4, json(&wrong));
    assert!(host.approvals.open.contains_key(&(request.ant.clone(), request.id)));
    let right = ants_proto::Envelope::decision(request.thread_id, "lead".parse().unwrap(), decision);
    host.message("messages", 5, json(&right));
    assert!(host.approvals.open.is_empty());
}

#[tokio::test]
async fn an_assistant_decision_waits_for_explicit_consent_or_a_current_preallow() {
    use ants_proto::{ActAnswer, Confirmations, ConfirmedAct, Envelope, Verdict};
    let (device, _) = review_device();
    let request = request("consent", 1, 3600);
    let act =
        ants_proto::Act::Decision { ant: request.ant.clone(), request_id: request.id, verdict: Verdict::AllowOnce };
    let mut confirmation = Confirmations::new(
        "alice".parse().unwrap(),
        vec![ConfirmedAct {
            assistant: "pa".parse().unwrap(),
            act: act.clone(),
            answer: ActAnswer::Confirm,
            until: request.expires_at,
        }],
        Utc::now(),
        device.jwt.clone(),
    );
    confirmation.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&confirmation.signed()).unwrap());
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("/assistant/confirmations") {
            Some(json(&confirmation))
        } else if line.contains("/assistants/alice") {
            Some(serde_json::json!({"human":"alice","assistant":"pa","verified":true,"signer_revoked":false}))
        } else {
            None
        }
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), device.account.clone(), "alice".parse().unwrap())
        .with_device(device);
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connected = true;
    host.events = Some(Box::new(Quiet));
    snapshot(&mut host, vec![json(&request)]);
    let envelope =
        Envelope::decision(request.thread_id.clone(), "pa".parse().unwrap(), request.decide(Verdict::AllowOnce));
    let envelope = Envelope { on_behalf_of: Some("alice".parse().unwrap()), ..envelope };
    host.message("messages", 4, json(&envelope));
    assert!(host.approvals.open.contains_key(&(request.ant.clone(), request.id)));
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    while !host.approvals.open.is_empty() {
        let update = tokio::time::timeout_at(until, host.next()).await.unwrap();
        if let Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } = update
            && let live::Event::Approval(ToolUpdate::Resolved(_, state)) = event.as_ref()
        {
            assert!(matches!(state, ants_tui::tools::State::DecidedByAnt(ant, _) if ant.as_str() == "pa"));
        }
    }
    assert!(received.try_recv().unwrap().0.contains("/assistants/alice"));
    assert!(received.try_recv().unwrap().0.contains("/assistant/confirmations"));
    server.abort();
}

#[tokio::test]
async fn assistant_preallow_settles_only_while_the_grant_is_current() {
    use ants_proto::{Confirmations, Envelope, PreAllow, Verdict};
    for current in [false, true] {
        let (device, _) = review_device();
        let request = request("preallow", 1, 3600);
        let human: UserId = "alice".parse().unwrap();
        let assistant: UserId = "pa".parse().unwrap();
        let mut confirmations = Confirmations::new(human.clone(), Vec::new(), Utc::now(), device.jwt.clone());
        confirmations.signature =
            data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&confirmations.signed()).unwrap());
        let mut pre = PreAllow::new(
            human.clone(),
            assistant.clone(),
            vec!["dev-a/execute".into()],
            Utc::now(),
            device.jwt.clone(),
        );
        pre.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&pre.signed()).unwrap());
        let standing = serde_json::json!({"human":"alice","assistant":if current { Some("pa") } else { Some("other") },"verified":true,"signer_revoked":false});
        let (url, _received, server) = recording(move |line, _| {
            if line.contains("/assistant/confirmations") {
                Some(json(&confirmations))
            } else if line.contains("/assistant/pre-allow") {
                Some(json(&pre))
            } else if line.contains("/assistant/held") {
                Some(serde_json::json!({"orders":[],"decisions":[]}))
            } else if line.contains("/assistant") {
                Some(standing.clone())
            } else {
                None
            }
        })
        .await;
        let mut host =
            HttpHost::new(HttpApi::new(&url).unwrap(), device.account.clone(), human.clone()).with_device(device);
        host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
        host.connected = true;
        host.events = Some(Box::new(Quiet));
        snapshot(&mut host, vec![json(&request)]);
        let envelope = Envelope::decision(request.thread_id.clone(), assistant, request.decide(Verdict::AllowOnce));
        let envelope = Envelope { on_behalf_of: Some(human), ..envelope };
        host.message("messages", 4, json(&envelope));
        let until = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let update = tokio::time::timeout_at(until, host.next()).await.unwrap();
            if matches!(&update, Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } if matches!(event.as_ref(), live::Event::Approval(ToolUpdate::Held(_, acts)) if acts.is_empty()))
            {
                break;
            }
            if matches!(update, Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } if matches!(event.as_ref(), live::Event::Approval(ToolUpdate::Resolved(..))))
            {
                break;
            }
        }
        assert_eq!(host.approvals.open.is_empty(), current);
        server.abort();
    }
}

#[tokio::test]
async fn pending_history_is_read_on_connect_and_resync_even_outside_the_snapshot() {
    let (url, received, server) = recording(move |line, _| {
        if line.contains("/messages/search?type=approval,decision&since=0") && line.contains("cursor=older") {
            Some(serde_json::json!({"items":[{"seq":1,"id":"01900000-0000-7000-8000-000000000001","ant":"dev-a","thread_id":"t1","tool":{"kind":"execute","title":"old"},"options":["allow_once","reject"],"requested_at":"2026-01-01T00:00:00Z","expires_at":"2099-01-01T00:00:00Z","human":"alice"}]}))
        } else if line.contains("/messages/search?type=approval,decision&since=0") {
            Some(serde_json::json!({"items":[],"next_cursor":"older"}))
        } else { None }
    }).await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connected(Box::new(Quiet));
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    while !host.approvals.open.values().any(|r| r.tool.title == "old") {
        let _ = tokio::time::timeout_at(until, host.next()).await.unwrap();
    }
    let mut received = received;
    assert!(received.try_recv().unwrap().0.contains("/messages/search"));
    assert!(received.try_recv().unwrap().0.contains("cursor=older"));
    host.event(Event::ResyncRequired(ants_proto::api::ResyncRequired {
        scope: Scope::new("messages").unwrap(),
        reason: ants_proto::api::ResyncReason::Gap,
    }));
    tokio::time::timeout(Duration::from_secs(3), async {
        for _ in 0..2 {
            tokio::select! {
                item = received.recv() => assert!(item.unwrap().0.contains("/messages/search")),
                _ = async { loop { host.next().await; } } => panic!("chat stopped"),
            }
        }
    })
    .await
    .unwrap();
    server.abort();
}

/// The cards home shows after the same rows come in the snapshot and again in the history read at connect.
async fn replayed_cards(rows: Vec<serde_json::Value>) -> Vec<String> {
    let items = rows
        .iter()
        .zip(1..)
        .map(|(row, seq)| {
            let mut row = row.clone();
            row["seq"] = serde_json::json!(seq);
            row
        })
        .collect::<Vec<_>>();
    let (url, _received, server) =
        recording(move |line, _| line.contains("/messages/search?").then(|| serde_json::json!({"items": items}))).await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connected(Box::new(Quiet));
    snapshot(&mut host, rows);
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    while let Ok(update) = tokio::time::timeout_at(until, host.next()).await {
        take(&mut model, update);
    }
    server.abort();
    ants_tui::approvals::cards(&model.data, None, Utc::now())
        .iter()
        .map(|card| {
            let how = card.settled.map_or("pending".into(), |state| ants_tui::approvals::how(state, &card.request.ant));
            format!("{}: {how}", card.request.tool.title)
        })
        .collect()
}

#[tokio::test]
async fn a_waiting_request_replayed_from_history_shows_once() {
    assert_eq!(replayed_cards(vec![json(&request("waiting", 1, 3600))]).await, ["waiting: pending"]);
}

#[tokio::test]
async fn a_request_allowed_yesterday_shows_no_card() {
    let old = request("allowed yesterday", 86400, 300);
    let mut decision = old.decide(ants_proto::Verdict::AllowOnce).by(Some("alice".parse().unwrap()));
    decision.decided_at = old.requested_at;
    assert_eq!(replayed_cards(vec![json(&old), json(&decision)]).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_request_expired_yesterday_shows_no_card() {
    assert_eq!(replayed_cards(vec![json(&request("expired yesterday", 86400, 300))]).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_live_request_settles_once_even_when_replayed_from_history() {
    let open = request("live", 1, 3600);
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    let mut host = host();
    snapshot(&mut host, vec![json(&open)]);
    while let Some(update) = host.ready.pop_front() {
        take(&mut model, update);
    }
    assert_eq!(model.data.live.approvals.len(), 1);
    let decision = open.decide(ants_proto::Verdict::AllowOnce).by(Some("alice".parse().unwrap()));
    host.message("messages", 2, json(&decision));
    while let Some(update) = host.ready.pop_front() {
        take(&mut model, update);
    }
    let cards = ants_tui::approvals::cards(&model.data, None, Utc::now());
    assert!(matches!(&cards[..], [card] if card.settled == Some(&ants_tui::tools::State::Decided(decision.clone()))));
    let updates = host.approval_message(ants_proto::api::Message::ApprovalRequest(open));
    assert!(updates.is_empty());
    assert!(host.approval_message(ants_proto::api::Message::ApprovalDecision(decision)).is_empty());
    assert!(host.ready.is_empty());
}
