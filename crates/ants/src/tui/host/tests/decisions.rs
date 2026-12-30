//! Tool decisions end the model's pending state, including disconnected actions, history and assistant consent.

use super::*;

fn decision_request(title: &str) -> ants_proto::ApprovalRequest {
    ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        ThreadId::generate(),
        ants_proto::ToolCall { kind: "execute".into(), title: title.into(), ..Default::default() },
        vec![ants_proto::Verdict::AllowOnce, ants_proto::Verdict::Reject],
        Duration::from_secs(3600),
    )
}

fn pending_request(title: &str) -> ants_proto::ApprovalRequest {
    decision_request(title).for_human(Some("alice".parse().unwrap()), None)
}

fn pending_host() -> HttpHost {
    let mut host =
        HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host
}

fn pending_updates(host: &mut HttpHost) -> Vec<ants_tui::tools::Update> {
    std::mem::take(&mut host.ready)
        .into_iter()
        .filter_map(|update| match update {
            Update::Read { value: Read::Value(HostEvent::Feed(event)), .. } => match *event {
                live::Event::Approval(update) => Some(update),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

fn stored(host: &mut HttpHost, message: ants_proto::api::Message) {
    let updates = host.approval_message(message);
    host.approval_updates(updates);
}

fn chain(ant: &UserId, lead: &UserId) -> ants_proto::ColonyEntry {
    let now = Utc::now();
    serde_json::from_value(serde_json::json!({
        "ant": ant, "machine": "m1", "instance": "i1", "harness": "test", "capabilities": [],
        "started_at": now, "heartbeat_at": now, "activity": "idle", "handling": 0, "harnesses": 0,
        "escalate_to": [lead], "version": "1", "perms": 1
    }))
    .unwrap()
}

fn assistant_decision(
    request: &ants_proto::ApprovalRequest,
    from: &UserId,
    human: Option<&UserId>,
) -> ants_proto::Envelope {
    let mut decision = request.decide(ants_proto::Verdict::AllowOnce);
    decision.on_behalf_of = human.cloned();
    ants_proto::Envelope::decision(request.thread_id.clone(), from.clone(), decision)
}

#[test]
fn pending_requests_end_on_expiry_cancellation_or_decisions_from_the_held_read() {
    let mut host = pending_host();
    let request = pending_request("pending");
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(request.clone()));
    assert!(matches!(&pending_updates(&mut host)[..], [ants_tui::tools::Update::Pending(found)] if found == &request));
    let mut expired = pending_request("expired");
    expired.expires_at = Utc::now() - chrono::Duration::seconds(1);
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(expired));
    assert!(pending_updates(&mut host).is_empty());
    let held = ants_tui::tools::HeldAct {
        human: host.human.clone(),
        assistant: "pa".parse().unwrap(),
        verdict: ants_proto::Verdict::AllowOnce,
        sent_at: Utc::now(),
    };
    let held = host.approvals.held(request.clone(), vec![held], &host.human, Utc::now());
    assert!(matches!(&held[..], [ants_tui::tools::Update::Held(_, _)]));
    stored(&mut host, ants_proto::api::Message::ApprovalDecision(request.decide(ants_proto::Verdict::AllowOnce)));
    assert!(matches!(
        &pending_updates(&mut host)[..],
        [ants_tui::tools::Update::Resolved(_, ants_tui::tools::State::Decided(_))]
    ));
    let cancelled = pending_request("cancelled");
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(cancelled.clone()));
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(cancelled.cancelled(Utc::now())));
    assert!(matches!(
        &pending_updates(&mut host)[..],
        [
            ants_tui::tools::Update::Pending(_),
            ants_tui::tools::Update::Resolved(_, ants_tui::tools::State::Cancelled(_))
        ]
    ));
    let mut live = pending_request("live");
    live.expires_at = Utc::now() + chrono::Duration::seconds(1);
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(live.clone()));
    let updates = host.approvals.expire(live.expires_at);
    host.approval_updates(updates);
    assert!(matches!(
        &pending_updates(&mut host)[..],
        [ants_tui::tools::Update::Pending(_), ants_tui::tools::Update::Resolved(_, ants_tui::tools::State::Expired)]
    ));
}

#[test]
fn chain_decisions_settle_only_when_from_the_requesters_chain_and_in_time() {
    let mut host = pending_host();
    let request = pending_request("chain");
    let lead: UserId = "lead".parse().unwrap();
    let wrong: UserId = "wrong".parse().unwrap();
    stored(&mut host, ants_proto::api::Message::Envelope(Box::new(assistant_decision(&request, &lead, None))));
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(request.clone()));
    stored(&mut host, ants_proto::api::Message::Envelope(Box::new(assistant_decision(&request, &wrong, None))));
    assert!(matches!(&pending_updates(&mut host)[..], [ants_tui::tools::Update::Pending(_)]));
    host.colony.push(chain(&request.ant, &lead));
    let updates = host.approvals.colony(&host.colony);
    host.approval_updates(updates);
    assert!(
        matches!(&pending_updates(&mut host)[..], [ants_tui::tools::Update::Resolved(_, ants_tui::tools::State::DecidedByAnt(by, _))] if by == &lead)
    );
    let late = pending_request("late");
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(late.clone()));
    let mut envelope = assistant_decision(&late, &lead, None);
    envelope.sent_at = late.expires_at;
    stored(&mut host, ants_proto::api::Message::Envelope(Box::new(envelope)));
    assert!(matches!(&pending_updates(&mut host)[..], [ants_tui::tools::Update::Pending(_)]));
}

#[test]
fn assistant_decisions_wait_for_explicit_consent_or_matching_pre_allow() {
    let mut host = pending_host();
    let request = pending_request("assistant");
    let assistant: UserId = "pa".parse().unwrap();
    let human = host.human.clone();
    stored(
        &mut host,
        ants_proto::api::Message::Envelope(Box::new(assistant_decision(&request, &assistant, Some(&human)))),
    );
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(request.clone()));
    assert!(matches!(
        &pending_updates(&mut host)[..],
        [ants_tui::tools::Update::Pending(_), ants_tui::tools::Update::Held(_, _)]
    ));
    let key = (request.ant.clone(), request.id);
    let act = host.approvals.assistants().pop().unwrap().1;
    let confirmed = ants_proto::ConfirmedAct {
        assistant: assistant.clone(),
        act: act.act(&request),
        answer: ants_proto::ActAnswer::Confirm,
        until: request.expires_at,
    };
    let mut record = ants_proto::Confirmations::new(host.human.clone(), vec![confirmed], Utc::now(), "test");
    assert!(!host.approvals.consent(&key, &act, Some(&assistant), Some(&record), None).is_empty());
    let second = pending_request("denied");
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(second.clone()));
    stored(
        &mut host,
        ants_proto::api::Message::Envelope(Box::new(assistant_decision(&second, &assistant, Some(&human)))),
    );
    let key = (second.ant.clone(), second.id);
    let act = host.approvals.assistants().pop().unwrap().1;
    record.acts[0].act = act.act(&second);
    record.acts[0].answer = ants_proto::ActAnswer::Deny;
    assert!(
        matches!(&host.approvals.consent(&key, &act, Some(&assistant), Some(&record), None)[..], [ants_tui::tools::Update::Held(_, acts)] if acts.is_empty())
    );
    let third = pending_request("preallow");
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(third.clone()));
    stored(
        &mut host,
        ants_proto::api::Message::Envelope(Box::new(assistant_decision(&third, &assistant, Some(&human)))),
    );
    let key = (third.ant.clone(), third.id);
    let act = host.approvals.assistants().pop().unwrap().1;
    let rules = ants_proto::PreAllow::new(
        host.human.clone(),
        assistant.clone(),
        vec!["dev-a/execute".into()],
        Utc::now(),
        "test",
    );
    assert!(
        matches!(&host.approvals.consent(&key, &act, Some(&assistant), None, Some(&rules))[..], [ants_tui::tools::Update::Resolved(_, ants_tui::tools::State::DecidedByAnt(by, _))] if by == &assistant)
    );
}

#[tokio::test]
async fn history_reconstructs_requests_older_than_the_snapshot_and_orders_decisions_by_sequence() {
    let old = pending_request("old pending");
    let decided = pending_request("old decided");
    let decision = decided.decide(ants_proto::Verdict::AllowOnce);
    let make = |seq: u64, message: ants_proto::api::Message| {
        let mut value = serde_json::to_value(message).unwrap();
        value["seq"] = seq.into();
        value
    };
    let recent = vec![make(103, ants_proto::api::Message::ApprovalDecision(decision))];
    let older = vec![
        make(2, ants_proto::api::Message::ApprovalRequest(old.clone())),
        make(3, ants_proto::api::Message::ApprovalRequest(decided)),
    ];
    let (url, mut received, server) = recording(move |line, _| {
        if line.contains("messages/search?type=approval,decision&since=0&limit=1000&cursor=older") {
            Some(serde_json::json!({"items": older, "next_cursor": null}))
        } else if line.contains("messages/search?type=approval,decision&since=0&limit=1000") {
            Some(serde_json::json!({"items": recent, "next_cursor": "older"}))
        } else {
            None
        }
    })
    .await;
    let mut host = HttpHost::new(HttpApi::new(&url).unwrap(), "colony".into(), "alice".parse().unwrap());
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.approval_history();
    let job = host.approval_jobs.next().await.unwrap();
    host.approval_job(job);
    let updates = pending_updates(&mut host);
    assert!(
        matches!(&updates[..], [ants_tui::tools::Update::Pending(first), ants_tui::tools::Update::Pending(second), ants_tui::tools::Update::Resolved(third, ants_tui::tools::State::Decided(_))]
        if first == &old && second == third && second.tool.title == "old decided")
    );
    assert!(received.try_recv().unwrap().0.contains("messages/search?type=approval,decision&since=0&limit=1000"));
    assert!(received.try_recv().unwrap().0.contains("cursor=older"));
    server.abort();
}

#[tokio::test]
async fn the_host_reads_signed_assistant_consent_and_settles_its_held_decision() {
    let account = nkeys::KeyPair::new_account();
    let key = nkeys::KeyPair::new_user();
    let jwt = jwt_role(&account, &key, "alice", false, true, None);
    let device = crate::remote::Device {
        human: "alice".parse().unwrap(),
        account: account.public_key(),
        jwt: jwt.clone(),
        key,
        path: "x".into(),
    };
    let request = pending_request("signed consent");
    let assistant: UserId = "pa".parse().unwrap();
    let confirmed = ants_proto::ConfirmedAct {
        assistant: assistant.clone(),
        act: ants_proto::Act::Decision {
            ant: request.ant.clone(),
            request_id: request.id,
            verdict: ants_proto::Verdict::AllowOnce,
        },
        answer: ants_proto::ActAnswer::Confirm,
        until: request.expires_at,
    };
    let mut record = ants_proto::Confirmations::new(device.human.clone(), vec![confirmed], Utc::now(), jwt);
    record.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&record.signed()).unwrap());
    let (url, _, server) = recording(move |line, _| {
        if line.contains("/assistants/alice") {
            Some(serde_json::json!({"human":"alice","assistant":"pa","verified":true,"signer_revoked":false}))
        } else if line.contains("/assistant/confirmations") {
            Some(serde_json::to_value(&record).unwrap())
        } else {
            None
        }
    })
    .await;
    let mut host =
        HttpHost::new(HttpApi::new(&url).unwrap(), device.account.clone(), device.human.clone()).with_device(device);
    host.watch(&[Wanted::new(Part::Feed, Opening(1))]);
    host.connected = true;
    stored(&mut host, ants_proto::api::Message::ApprovalRequest(request.clone()));
    stored(
        &mut host,
        ants_proto::api::Message::Envelope(Box::new(assistant_decision(
            &request,
            &assistant,
            Some(&"alice".parse().unwrap()),
        ))),
    );
    host.check_consents();
    let job = host.approval_jobs.next().await.unwrap();
    host.approval_job(job);
    assert!(matches!(&pending_updates(&mut host)[..], [
        ants_tui::tools::Update::Pending(_),
        ants_tui::tools::Update::Held(_, _),
        ants_tui::tools::Update::Resolved(_, ants_tui::tools::State::DecidedByAnt(by, decision))
    ] if by == &assistant && decision.on_behalf_of.as_ref().is_some_and(|human| human.as_str() == "alice")));
    server.abort();
}

fn decision_key(model: &mut ants_tui::model::Model, key: ants_tui::model::Key) -> Option<Action> {
    (0..3).find_map(|_| model.key(key, Utc::now()))
}

fn outcome_detail(update: Update) -> (Result<Outcome, String>, Option<HostEvent>) {
    let Update::Outcome { result, detail, .. } = update else { panic!("{update:?}") };
    let detail = detail.map(|read| match read {
        Read::Value(event) => event,
        _ => panic!("unexpected warning"),
    });
    (result, detail)
}

#[tokio::test]
async fn decisions_clear_the_model_and_send_a_rejection_note_after_storage() {
    let (device, _) = review_device();
    let (url, mut received, server) =
        recording(move |line, _| line.contains("/decision").then(|| serde_json::json!({}))).await;
    let api = HttpApi::new(&url).unwrap();
    let mut model =
        ants_tui::model::Model::new(live::State::new(device.human.clone(), Duration::from_secs(60)), "real".into());
    let first = decision_request("cargo test");
    let second = decision_request("git push");
    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(first.clone())), Utc::now());
    let action = decision_key(&mut model, ants_tui::model::Key::Char('a')).unwrap();
    assert!(matches!(action, Action::Decide(_, ants_proto::Verdict::AllowOnce)));
    let update = command(
        api.clone(),
        "colony".into(),
        device.human.clone(),
        Some(device.clone()),
        Request { id: Uuid::now_v7(), command: Command::Other(action) },
    )
    .await
    .unwrap();
    let (result, detail) = outcome_detail(update);
    assert!(result.as_ref().unwrap().lines.is_empty());
    assert!(matches!(&detail, Some(HostEvent::Feed(event)) if matches!(event.as_ref(), live::Event::Decided(Ok(_)))));
    let Some(HostEvent::Feed(event)) = detail else { panic!("missing decision event") };
    assert!(model.take(*event, Utc::now()).is_empty());
    assert!(model.asking().is_none());
    assert!(received.try_recv().unwrap().0.contains("/decision"));
    model.take(
        live::Event::Approval(ants_tui::tools::Update::Resolved(first, ants_tui::tools::State::Expired)),
        Utc::now(),
    );

    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(second.clone())), Utc::now());
    assert!(decision_key(&mut model, ants_tui::model::Key::Char('n')).is_none());
    assert!(model.ui.bar.focused);
    model.ui.bar.set_text("open a pull request instead");
    let action = decision_key(&mut model, ants_tui::model::Key::Enter).unwrap();
    assert!(matches!(action, Action::Decide(_, ants_proto::Verdict::Reject)));
    assert!(model.asking().unwrap().storing);
    let update = command(
        api,
        "colony".into(),
        device.human.clone(),
        Some(device),
        Request { id: Uuid::now_v7(), command: Command::Other(action) },
    )
    .await
    .unwrap();
    let (result, detail) = outcome_detail(update);
    assert!(result.is_ok());
    let Some(HostEvent::Feed(event)) = detail else { panic!("missing rejection event") };
    let note = model.take(*event, Utc::now());
    assert!(matches!(&note[..], [Action::Run(exec::Job::Ask { to, thread: Some(thread), text, .. }, _)]
        if to == &second.ant && thread == &second.thread_id && text == "open a pull request instead"));
    assert!(model.asking().is_none());
    assert!(received.try_recv().unwrap().0.contains("/decision"));
    server.abort();
}

#[tokio::test]
async fn batch_decisions_end_the_model_after_success_or_failure() {
    let requests = vec![decision_request("first"), decision_request("second")];
    let (url, _, server) = recording(move |line, _| line.contains("/decision").then(|| serde_json::json!({}))).await;
    let api = HttpApi::new(&url).unwrap();
    let mut model =
        ants_tui::model::Model::new(live::State::new("alice".parse().unwrap(), Duration::from_secs(60)), "real".into());
    model.take(live::Event::Approval(ants_tui::tools::Update::Pending(requests[0].clone())), Utc::now());
    let action = Action::AllowAll(requests.clone());
    let update = command(
        api,
        "colony".into(),
        "alice".parse().unwrap(),
        None,
        Request { id: Uuid::now_v7(), command: Command::Other(action) },
    )
    .await
    .unwrap();
    let (result, detail) = outcome_detail(update);
    assert!(result.is_ok());
    let Some(HostEvent::Feed(event)) = detail else { panic!("missing batch event") };
    assert!(matches!(event.as_ref(), live::Event::Decided(Ok(text)) if text.contains("2 of 2")));
    model.take(*event, Utc::now());

    let (url, _, _, server_failed) = recording_statuses(move |line, _| {
        line.contains("/decision").then(|| {
            (503, serde_json::json!({"type":"about:blank","status":503,"title":"unavailable","code":"unavailable"}))
        })
    })
    .await;
    let api = HttpApi::new(&url).unwrap();
    let update = command(
        api,
        "colony".into(),
        "alice".parse().unwrap(),
        None,
        Request { id: Uuid::now_v7(), command: Command::Other(Action::AllowAll(requests)) },
    )
    .await
    .unwrap();
    let (result, detail) = outcome_detail(update);
    assert!(result.is_err());
    let Some(HostEvent::Feed(event)) = detail else { panic!("missing failed batch event") };
    assert!(matches!(event.as_ref(), live::Event::Decided(Err(_))));
    model.take(*event, Utc::now());
    server.abort();
    server_failed.abort();
}

#[tokio::test]
async fn disconnected_actions_report_their_ending_events() {
    use ants_tui::{catchup, credentials, held, settings, watched::ViewEvent};
    let order = ants_proto::AdminOrder::new(
        "pa".parse().unwrap(),
        "m1".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        "x",
    );
    let ant: ants_proto::UserId = "dev-a".parse().unwrap();
    let thread = ThreadId::generate();
    let actions = vec![
        Action::Decide(Box::new(decision_request("first")), ants_proto::Verdict::AllowOnce),
        Action::AllowAll(vec![decision_request("first")]),
        Action::Answer(held::Answer {
            held: held::Item::Order(Box::new(order)),
            answer: ants_proto::ActAnswer::Confirm,
        }),
        Action::Credentials(credentials::Order::Approve(ant.clone(), "k".into())),
        Action::Settings(settings::Ask::Set(ant.clone(), "m1".parse().unwrap(), ants_proto::AdminOp::Pause)),
        Action::Settings(settings::Ask::Read(ant)),
        Action::Summarise(catchup::Ask::Tldr { thread: thread.clone(), ahead: false }),
        Action::Summarise(catchup::Ask::Digest(Utc::now())),
        Action::Search(ants_tui::search_filter::Search::default()),
        Action::Change(thread, ants_tui::model::Change::Pin(true), 1),
    ];
    for action in actions {
        let mut host =
            HttpHost::new(HttpApi::new("http://127.0.0.1:1").unwrap(), "colony".into(), "alice".parse().unwrap());
        host.start(Request { id: Uuid::now_v7(), command: Command::Other(action.clone()) });
        let (result, detail) = outcome_detail(host.jobs.next().await.unwrap());
        assert!(result.unwrap_err().contains("disconnected"));
        let Some(detail) = detail else { panic!("missing ending event for {action:?}") };
        match (action, detail) {
            (Action::Decide(..) | Action::AllowAll(_), HostEvent::Feed(event)) => {
                assert!(matches!(event.as_ref(), live::Event::Decided(Err(_))));
            }
            (Action::Answer(_), HostEvent::Viewed(event)) => {
                assert!(matches!(event.as_ref(), ViewEvent::Held(held::Event::Done(_, Err(_)))));
            }
            (Action::Credentials(_), HostEvent::Viewed(event)) => {
                assert!(matches!(event.as_ref(), ViewEvent::Credentials(credentials::Event::Done(_, Err(_)))));
            }
            (Action::Settings(settings::Ask::Set(..)), HostEvent::Viewed(event)) => {
                assert!(matches!(
                    event.as_ref(),
                    ViewEvent::Settings(settings::Event::Sent(_, settings::Sent::Failed(_)))
                ));
            }
            (Action::Settings(settings::Ask::Read(_)), HostEvent::Viewed(event)) => {
                assert!(matches!(event.as_ref(), ViewEvent::Settings(settings::Event::Read(_, Err(_)))));
            }
            (Action::Summarise(_), HostEvent::Viewed(event)) => {
                assert!(matches!(event.as_ref(), ViewEvent::Summarised(catchup::Summarised { result: Err(_), .. })));
            }
            (Action::Search(_), HostEvent::Viewed(event)) => {
                assert!(matches!(event.as_ref(), ViewEvent::Found(Err(_))));
            }
            (Action::Change(..), HostEvent::Viewed(event)) => {
                assert!(matches!(event.as_ref(), ViewEvent::Acted(ants_tui::acts::Acted::Changed(_, _, Err(_)))));
            }
            (action, detail) => panic!("wrong ending event for {action:?}: {detail:?}"),
        }
    }
}
