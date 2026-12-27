//! Native chat integration tests.
use super::*;
use crate::test_support::live::user;
use crate::tools::{self};
use ants_proto::Verdict;
use ants_proto::{ActAnswer, ApprovalRequest};
use ants_tui::held::Decision;
use chrono::Utc;

/// The page's answers to pa's decisions are recorded as `ants assistant confirm` records them: the request
/// confirmed is decided for alice, the one denied waits on, its decision dropped.
#[tokio::test]
async fn the_page_s_answers_to_decisions_are_recorded_as_ants_assistant_confirm_records_them() {
    use ants_daemon::bus;
    use ants_proto::{ApprovalDecision, Envelope, Role};

    use crate::tools::State;

    async fn recorded(io: &mut Io, answer: Answer) -> Result<String, String> {
        assert!(io.answer(answer.clone()));
        loop {
            if let Event::Done(answered, done) = io.next().await {
                assert_eq!(*answered, answer);
                return done;
            }
        }
    }

    let Some(server) = crate::test_support::Server::start() else { return };
    let (alice, pa, dev_a) = (user("alice"), user("pa"), user("dev-a"));
    let creds = server.creds_as(&alice, Role::Human);
    let account = crate::people::devices::account_of(Some(&creds)).unwrap();
    let (_, js) = bus::connect(&server.url, Some(&creds), None, &alice, "test").await.unwrap();
    crate::people::humans::ensure(&js).await.unwrap();
    let (_, human) = server.connect(&ants_test_support::human()).await;
    let stream = bus::ensure_stream(&human).await.unwrap();
    crate::people::assistant::designate(&js, &creds, &alice, &pa).await.unwrap();
    let (_, ant_js) = server.connect(&dev_a).await;
    let (_, pa_js) = server.connect(&pa).await;
    let [push, rm] = ["git push", "rm -rf build"]
        .map(|title| crate::test_support::live::request("dev-a", title, vec![Verdict::AllowOnce]));
    for r in [&push, &rm] {
        bus::publish_json(&ant_js, r.subject(), r, None).await.unwrap();
        let decision = ApprovalDecision::new(r.id, dev_a.clone(), Verdict::AllowOnce);
        let envelope = Envelope::decision(r.thread_id.clone(), pa.clone(), decision).on_behalf(Some(alice.clone()));
        bus::publish_json(&pa_js, envelope.subject(), &envelope, None).await.unwrap();
    }
    let held = tools::held(&js, &stream, Utc::now()).await.unwrap();
    let answer = |request: &ApprovalRequest, answer| {
        let (_, acts) = held.iter().find(|(r, _)| r.id == request.id).expect("held for alice");
        let decision = Decision { request: request.clone(), act: acts[0].clone() };
        Answer { held: Item::Decision(Box::new(decision)), answer }
    };

    let mut io = Io::new(js.clone(), alice.clone(), account, Ok(creds.clone()));
    let confirmed = recorded(&mut io, answer(&push, ActAnswer::Confirm)).await.unwrap();
    assert_eq!(confirmed, format!("confirmed: pa's allow-once on request dev-a/{} takes effect for alice", push.id));
    let denied = recorded(&mut io, answer(&rm, ActAnswer::Deny)).await.unwrap();
    assert_eq!(denied, format!("denied: pa's allow-once on request dev-a/{} is dropped", rm.id));

    let state_of = async |r: &ApprovalRequest| {
        let (seq, _) = tools::find(&stream, &tools::qualified(r)).await.unwrap();
        tools::state(&js, &stream, seq, r, Utc::now()).await.unwrap()
    };
    let State::DecidedByAnt(by, decision) = state_of(&push).await else { panic!("git push decided") };
    assert_eq!((by, decision.on_behalf_of, decision.verdict), (pa, Some(alice), Verdict::AllowOnce));
    assert_eq!(state_of(&rm).await, State::Pending, "denied, waiting for a decision");
    assert!(tools::held(&js, &stream, Utc::now()).await.unwrap().is_empty(), "nothing waits for alice");
}
