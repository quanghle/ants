//! Tests of admin proofs: an admin device's proof verifies on a task request, a message and a channel post, and its
//! evidence on the keeper's side; tampering with any field it binds, another user's or a revoked, expired, web or
//! non-admin device's credentials, a sender ahead of the clock or on behalf of another all fail.

use chrono::{DateTime, TimeDelta, Utc};
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde_json::json;

use super::*;
use crate::test_support::{NOW, user_jwt};
use crate::{Answer, Attachment, Quote, Requester, TaskChange, TaskId, TaskOp};

struct Device {
    account: KeyPair,
    key: KeyPair,
    jwt: String,
}

impl Device {
    fn new(name: &str, tags: &[&str]) -> Self {
        let account = KeyPair::new_account();
        let key = KeyPair::new_user();
        let jwt = user_jwt(&account, &key, name, tags, Some(NOW + 3600));
        Self { account, key, jwt }
    }

    fn admin(name: &str) -> Self {
        Self::new(name, &["ants-admin"])
    }

    fn prove(&self, payload: &[u8]) -> AdminProof {
        let signature = BASE64URL_NOPAD.encode(&self.key.sign(payload).unwrap());
        AdminProof { credentials: self.jwt.clone(), signature }
    }

    fn accounts(&self) -> [String; 1] {
        [self.account.public_key()]
    }
}

fn now() -> DateTime<Utc> {
    DateTime::from_timestamp(i64::try_from(NOW).unwrap(), 0).unwrap()
}

fn p(id: &str) -> UserId {
    id.parse().unwrap()
}

fn not_revoked(_: &str) -> bool {
    false
}

fn message(from: &str) -> Envelope {
    let mut message = Envelope::new(p(from), p("dev-c"), "the icon is fine");
    message.sent_at = now();
    message
}

fn post(from: &str) -> ChannelPost {
    let channel: ChannelId = "ants-tasks".parse().unwrap();
    let mut post = ChannelPost::new(channel, p(from), "ship it");
    post.sent_at = now();
    post
}

fn supply(by: &str) -> TaskRequest {
    let op = TaskOp::Change {
        task: "sq-m".parse::<TaskId>().unwrap(),
        change: TaskChange::InputSupplied { revision: 12, input: "icon.svg".to_owned() },
    };
    let mut request = TaskRequest::new(&Requester::Human(p(by)), op);
    request.fence = Some(9);
    request.requested_at = now();
    request.expires_at = now() + TimeDelta::seconds(30);
    request
}

#[test]
fn an_admin_device_s_proof_verifies_on_each_carrier() {
    let carol = Device::admin("carol");
    let accounts = carol.accounts();
    let accounts = || accounts.iter().map(String::as_str);

    let mut request = supply("carol");
    assert_eq!(request.verify_admin_proof(accounts(), not_revoked, now()), None, "no proof, nothing to verify");
    request.admin_proof = Some(carol.prove(&request.admin_signed()));
    let verified = request.verify_admin_proof(accounts(), not_revoked, now()).unwrap().unwrap();
    assert_eq!((verified.id.as_str(), verified.public_key), ("carol", carol.key.public_key()));

    let mut message = message("carol");
    message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
    assert!(message.verify_admin_proof(accounts(), not_revoked, now()).unwrap().is_ok());

    let mut post = post("carol");
    post.admin_proof = Some(Box::new(carol.prove(&post.admin_signed())));
    assert!(post.verify_admin_proof(accounts(), not_revoked, now()).unwrap().is_ok());
}

#[test]
fn a_proof_binds_every_field_it_signs() {
    let carol = Device::admin("carol");
    let accounts = carol.accounts();
    let check =
        |message: &Envelope| message.verify_admin_proof(accounts.iter().map(String::as_str), not_revoked, now());
    let mut signed = message("carol");
    signed.admin_proof = Some(Box::new(carol.prove(&signed.admin_signed())));
    assert!(check(&signed).unwrap().is_ok());

    let quote = Quote { from: p("dev-c"), text: Some("which icon?".to_owned()) };
    let attachment = Attachment::new("icon.svg", "image/svg+xml", 3, "0".repeat(64)).unwrap();
    let answer = Answer { question: Uuid::now_v7(), picks: Vec::new() };
    type Tamper = Box<dyn Fn(&mut Envelope)>;
    let tampered: [(&str, Tamper); 10] = [
        ("id", Box::new(|m| m.id = Uuid::now_v7())),
        ("thread", Box::new(|m| m.thread_id = ThreadId::generate())),
        ("to", Box::new(|m| m.to = p("dev-b"))),
        ("text", Box::new(|m| m.text.push('!'))),
        ("sent_at", Box::new(|m| m.sent_at -= TimeDelta::seconds(1))),
        ("in_reply_to", Box::new(|m| m.in_reply_to = Some(Uuid::now_v7()))),
        ("quote", Box::new(move |m| m.quote = Some(quote.clone()))),
        ("attachments", Box::new(move |m| m.attachments = vec![attachment.clone()])),
        ("answer", Box::new(move |m| m.answer = Some(answer.clone()))),
        ("from", Box::new(|m| m.from = p("dave"))),
    ];
    for (field, tamper) in tampered {
        let mut message = signed.clone();
        tamper(&mut message);
        assert!(check(&message).unwrap().is_err(), "{field} is bound");
    }
    let mut behalf = signed.clone();
    behalf.on_behalf_of = Some(p("alice"));
    assert_eq!(check(&behalf).unwrap(), Err(AdminProofError::OnBehalfOf));

    let mut request = supply("carol");
    request.admin_proof = Some(carol.prove(&request.admin_signed()));
    let mut moved = request.clone();
    moved.op = TaskOp::Change {
        task: "sq-n".parse::<TaskId>().unwrap(),
        change: TaskChange::InputSupplied { revision: 12, input: "icon.svg".to_owned() },
    };
    let mut refenced = request;
    refenced.fence = Some(10);
    for other in [moved, refenced] {
        assert!(other.verify_admin_proof(accounts.iter().map(String::as_str), not_revoked, now()).unwrap().is_err());
    }
    let mut on_a_post = post("carol");
    on_a_post.admin_proof = Some(Box::new(carol.prove(&signed.admin_signed())));
    let reused = on_a_post.verify_admin_proof(accounts.iter().map(String::as_str), not_revoked, now());
    assert!(reused.unwrap().is_err(), "a message's proof proves no post");
}

#[test]
fn only_an_unrevoked_admin_device_of_the_bus_proves_for_itself_in_time() {
    let carol = Device::admin("carol");
    let accounts = carol.accounts();
    let accounts = || accounts.iter().map(String::as_str);
    let mut request = supply("carol");
    let payload = request.admin_signed();
    let check = |request: &TaskRequest, at: DateTime<Utc>| {
        request.verify_admin_proof(accounts(), not_revoked, at).expect("a proof")
    };

    request.admin_proof = Some(carol.prove(&payload));
    let revoked = request.verify_admin_proof(accounts(), |key| key == carol.key.public_key(), now());
    assert_eq!(revoked.unwrap(), Err(AdminProofError::Revoked(carol.key.public_key())));
    let expired = check(&request, now() + TimeDelta::hours(2));
    assert!(matches!(expired, Err(AdminProofError::Credentials(JwtError::Expired(_)))), "{expired:?}");
    let ahead = check(&request, now() - ORDER_CLOCK_SKEW - TimeDelta::seconds(1));
    assert_eq!(ahead, Err(AdminProofError::Ahead(now())));

    let as_dave = TaskRequest { by: p("dave"), ..request.clone() };
    let as_dave = TaskRequest { admin_proof: Some(carol.prove(&as_dave.admin_signed())), ..as_dave };
    assert_eq!(check(&as_dave, now()), Err(AdminProofError::NotTheActor { named: p("carol"), actor: p("dave") }));

    let forged = AdminProof { signature: carol.prove(b"something else").signature, ..carol.prove(&payload) };
    request.admin_proof = Some(forged);
    assert!(matches!(check(&request, now()), Err(AdminProofError::Credentials(JwtError::BadSignature(_)))));

    for tags in [&["ants-perms:4"][..], &["ants-admin", "ants-web"], &[&*crate::AssistantOf::tag(&p("alice"))]] {
        let jwt = user_jwt(&carol.account, &carol.key, "carol", tags, Some(NOW + 3600));
        let signature = carol.prove(&payload).signature;
        request.admin_proof = Some(AdminProof { credentials: jwt, signature });
        let refused = check(&request, now());
        assert_eq!(refused, Err(AdminProofError::Credentials(JwtError::NotAdmin(p("carol")))), "{tags:?}");
    }

    let stranger = Device::admin("carol");
    request.admin_proof = Some(stranger.prove(&payload));
    assert!(matches!(check(&request, now()), Err(AdminProofError::Credentials(JwtError::ForeignAccount(_)))));
}

#[test]
fn evidence_verifies_the_admin_s_own_signature_of_a_message_or_post() {
    let carol = Device::admin("carol");
    let accounts = carol.accounts();
    let check =
        |evidence: &PersonAnswerEvidence, at| evidence.verify(accounts.iter().map(String::as_str), not_revoked, at);

    let mut message = message("carol");
    message.quote = Some(Quote { from: p("dev-c"), text: Some("which icon?".to_owned()) });
    message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
    let evidence = PersonAnswerEvidence::of_envelope(&message).unwrap();
    assert_eq!(evidence.signed_bytes(), message.admin_signed(), "the very bytes signed");
    assert!(check(&evidence, now()).is_ok());

    let mut post = post("carol");
    post.admin_proof = Some(Box::new(carol.prove(&post.admin_signed())));
    let evidence = PersonAnswerEvidence::of_post(&post).unwrap();
    assert_eq!(evidence.signed_bytes(), post.admin_signed());
    assert!(check(&evidence, now()).is_ok());
    let expired = check(&evidence, now() + TimeDelta::hours(2));
    assert!(matches!(expired, Err(AdminProofError::Credentials(JwtError::Expired(_)))), "checked at the keeper's now");

    let elsewhere = PersonAnswerEvidence {
        carrier: AnswerCarrier::ChannelPost { channel: "general".parse().unwrap() },
        ..evidence.clone()
    };
    assert!(check(&elsewhere, now()).is_err(), "the channel is bound");
    let short = PersonAnswerEvidence { text_sha256: "ab".to_owned(), ..evidence };
    assert!(matches!(check(&short, now()), Err(AdminProofError::Malformed(_))));
    let behalf = ChannelPost { on_behalf_of: Some(p("alice")), ..post };
    let behalf = ChannelPost { admin_proof: Some(Box::new(carol.prove(&behalf.admin_signed()))), ..behalf };
    let evidence = PersonAnswerEvidence::of_post(&behalf).unwrap();
    assert!(check(&evidence, now()).is_err(), "evidence never stands for a post on behalf of another");
    assert_eq!(PersonAnswerEvidence::of_envelope(&Envelope { admin_proof: None, ..message }), None);
}

#[test]
fn a_proof_is_never_copied_to_a_reply_or_a_follow_up() {
    let carol = Device::admin("carol");
    let mut message = message("carol");
    message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
    let reply = message.reply(p("dev-c"), "thanks", crate::Role::Human).unwrap();
    assert_eq!(reply.admin_proof, None);
    assert_eq!(message.follow_up(p("carol"), p("dev-c"), "more").admin_proof, None);
}

#[test]
fn only_a_human_proves_and_only_an_ant_forwards_evidence_with_the_wait_it_ends() {
    let carol = Device::admin("carol");
    let mut request = supply("carol");
    request.admin_proof = Some(carol.prove(&request.admin_signed()));
    assert_eq!(request.check_op(), Ok(()));
    let as_ant = TaskRequest { human: false, ..request.clone() };
    assert!(as_ant.check_op().is_err(), "an ant proves no admin role");

    let mut message = message("carol");
    message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
    let evidence = PersonAnswerEvidence::of_envelope(&message).map(Box::new);
    let fired =
        TaskChange::WaitFired { outcome: crate::WaitOutcome::Answered, output: None, answered_by: Some(p("carol")) };
    let op = TaskOp::Change { task: "sq-m".parse().unwrap(), change: fired };
    let mut forwarded = TaskRequest::new(&Requester::Ant(p("dev-c")), op);
    forwarded.fence = Some(9);
    forwarded.answer_evidence = evidence.clone();
    assert_eq!(forwarded.check_op(), Ok(()));
    let deadline =
        TaskChange::WaitFired { outcome: crate::WaitOutcome::Deadline, output: None, answered_by: Some(p("carol")) };
    let late = TaskRequest { op: TaskOp::Change { task: "sq-m".parse().unwrap(), change: deadline }, ..forwarded };
    assert!(late.check_op().is_err(), "evidence goes only with an answer");
    let with_input = TaskRequest { answer_evidence: evidence, admin_proof: None, ..request };
    assert!(with_input.check_op().is_err(), "evidence goes only with a person wait answered");
}

#[test]
fn a_reply_to_a_post_copies_no_proof() {
    let carol = Device::admin("carol");
    let mut post = post("carol");
    post.admin_proof = Some(Box::new(carol.prove(&post.admin_signed())));
    let reply = post.reply(p("dev-c"), "on it", &[], &crate::Humans::of([p("carol")])).unwrap();
    assert_eq!(reply.admin_proof, None);
}

fn attempt_thread() -> ThreadId {
    "019a7d2c-0000-7000-8000-000000000001".parse().unwrap()
}

/// Task `sq-m` attempted by dev-c on [`attempt_thread`], in `channel` if any, with a person wait on alice set at
/// [`now`] if `wait`.
fn waiting(channel: Option<&str>, wait: Option<WaitKind>) -> Task {
    let event = |change| crate::TaskEvent {
        task: "sq-m".parse().unwrap(),
        by: p("dev-c"),
        at: now(),
        fence: None,
        request: None,
        change,
    };
    let started = TaskChange::AttemptStarted {
        ant: p("dev-c"),
        thread: attempt_thread(),
        machine: "m1".parse().unwrap(),
        trails: Default::default(),
        channel: channel.map(|c| c.parse().unwrap()),
        focus_seq: None,
    };
    let mut events =
        vec![event(TaskChange::Created { draft: crate::TaskDraft::new("Pick the icon", 2) }), event(started)];
    if let Some(kind) = wait {
        let wait = crate::WaitSpec {
            review_target: None,
            kind,
            on: Some("alice".into()),
            deadline: now() + TimeDelta::hours(1),
        };
        events.push(crate::TaskEvent { fence: Some(2), ..event(TaskChange::WaitSet { wait }) });
    }
    Task::fold((1..).zip(&events)).unwrap().unwrap()
}

#[test]
fn evidence_answers_only_the_person_wait_armed_on_the_attempt_s_thread() {
    let carol = Device::admin("carol");
    let signed = |mut message: Envelope| {
        message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
        PersonAnswerEvidence::of_envelope(&message).unwrap()
    };
    let mut answer = message("carol");
    answer.thread_id = attempt_thread();
    let evidence = signed(answer.clone());
    let refused = |evidence: &PersonAnswerEvidence, task: &Task| match evidence.check_answers(task) {
        Err(AdminProofError::NotForTheWait(why)) => why,
        other => panic!("expected a refusal, got {other:?}"),
    };

    let task = waiting(None, Some(WaitKind::Person));
    assert_eq!(evidence.check_answers(&task), Ok(()));
    assert_eq!(refused(&evidence, &waiting(None, None)), "no person wait is armed");
    assert_eq!(refused(&evidence, &waiting(None, Some(WaitKind::Input))), "no person wait is armed");
    let unstarted = Task::fold([(
        1,
        &crate::TaskEvent {
            task: "sq-m".parse().unwrap(),
            by: p("dev-c"),
            at: now(),
            fence: None,
            request: None,
            change: TaskChange::Created { draft: crate::TaskDraft::new("Pick the icon", 2) },
        },
    )])
    .unwrap()
    .unwrap();
    assert_eq!(refused(&evidence, &unstarted), "the task has no live attempt");

    let elsewhere =
        signed(Envelope { thread_id: "019a7d2c-0000-7000-8000-000000000002".parse().unwrap(), ..answer.clone() });
    assert_eq!(refused(&elsewhere, &task), "sent on another thread than the attempt's");
    let other_ant = signed(Envelope { to: p("dev-d"), ..answer.clone() });
    assert_eq!(refused(&other_ant, &task), "sent to another than the attempt's ant");

    let skew = ORDER_CLOCK_SKEW;
    let early = signed(Envelope { sent_at: now() - skew, ..answer.clone() });
    assert_eq!(early.check_answers(&task), Ok(()), "within the clock skew of the wait");
    let earlier = signed(Envelope { sent_at: now() - skew - TimeDelta::seconds(1), ..answer });
    assert_eq!(refused(&earlier, &task), "sent before the wait was set");

    let posted = |channel: &str| {
        let mut post = post("carol");
        post.channel = channel.parse().unwrap();
        post.thread_id = attempt_thread();
        post.admin_proof = Some(Box::new(carol.prove(&post.admin_signed())));
        PersonAnswerEvidence::of_post(&post).unwrap()
    };
    let in_channel = waiting(Some("ants-tasks"), Some(WaitKind::Person));
    assert_eq!(posted("ants-tasks").check_answers(&in_channel), Ok(()));
    assert_eq!(refused(&posted("general"), &in_channel), "posted in another channel than the thread's");
    assert_eq!(refused(&posted("ants-tasks"), &task), "posted in another channel than the thread's");
}

#[test]
fn only_a_user_key_is_looked_up_for_revocation() {
    let carol = Device::admin("carol");
    let proof = carol.prove(b"anything");
    assert_eq!(proof.signing_key(), Some(carol.key.public_key()));
    for sub in ["*", ">", "U.X", "two words", &carol.account.public_key()] {
        let body = json!({
            "iss": carol.account.public_key(),
            "sub": sub,
            "name": "carol",
            "iat": NOW - 10,
            "nats": { "type": "user", "tags": ["ants-admin"], "version": 2 },
        });
        let forged = AdminProof { credentials: crate::test_support::jwt(&carol.account, &body), ..proof.clone() };
        assert_eq!(forged.signing_key(), None, "{sub:?} names no user key");
    }
}

#[test]
fn a_request_not_asked_as_a_human_proves_nothing_even_unchecked() {
    let carol = Device::admin("carol");
    let accounts = carol.accounts();
    let mut request = supply("carol");
    request.admin_proof = Some(carol.prove(&request.admin_signed()));
    let verify =
        |request: &TaskRequest| request.verify_admin_proof(accounts.iter().map(String::as_str), not_revoked, now());
    assert!(matches!(verify(&request), Some(Ok(_))));
    let as_ant = TaskRequest { human: false, ..request };
    assert!(matches!(verify(&as_ant), Some(Err(AdminProofError::Malformed(_)))));
}
