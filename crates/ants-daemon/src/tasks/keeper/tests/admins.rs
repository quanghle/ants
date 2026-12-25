//! Tests of the keeper's admin proofs (ants-c0k): an admin device's proof lets its human supply input waited on
//! another, and an ant's daemon record an admin's answer to a person wait on another with the admin's evidence; a
//! revoked, web or non-admin device's proof, evidence bound to another thread, ant or channel or older than the wait,
//! evidence riding a firing other than an answer, and any proof at a keeper without accounts are refused, naming why;
//! the board's owner needs no proof, so one that fails refuses the owner nothing; and no proof is stored with the
//! record.

use ants_proto::{
    AdminProof, AnswerCarrier, ChannelId, ChannelPost, DeviceRevocation, Envelope, PersonAnswerEvidence, WaitKind,
    WaitOutcome, WaitSpec, revoked_device_key,
};
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde_json::json;

use crate::records::direct_kv::DirectKv;

use super::*;

/// A human device's credentials, issued by `account` with `tags`.
struct Device {
    key: KeyPair,
    jwt: String,
}

impl Device {
    fn new(account: &KeyPair, name: &str, tags: &[&str]) -> Self {
        let key = KeyPair::new_user();
        let claims = json!({
            "iss": account.public_key(), "sub": key.public_key(), "name": name,
            "exp": Utc::now().timestamp() + 3600,
            "nats": { "type": "user", "version": 2, "tags": tags },
        });
        let part = |value: &serde_json::Value| BASE64URL_NOPAD.encode(value.to_string().as_bytes());
        let signed = format!("{}.{}", part(&json!({ "typ": "JWT", "alg": "ed25519-nkey" })), part(&claims));
        let jwt = format!("{signed}.{}", BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()));
        Self { key, jwt }
    }

    fn prove(&self, payload: &[u8]) -> AdminProof {
        AdminProof {
            credentials: self.jwt.clone(),
            signature: BASE64URL_NOPAD.encode(&self.key.sign(payload).unwrap()),
        }
    }

    /// `request`, as a human's, with this device's proof.
    fn signed(&self, mut request: TaskRequest) -> TaskRequest {
        request.admin_proof = Some(self.prove(&request.admin_signed()));
        request
    }
}

struct Bus {
    _server: NatsServer,
    keeper: Keeper,
    account: KeyPair,
    devices: async_nats::jetstream::kv::Store,
    js: jetstream::Context,
}

/// A bus with the board of [`bus_with_board`] and the devices bucket, its keeper taking `admins` for admins as the
/// bus's account vouches, or nobody without them.
async fn bus(admins: bool) -> Option<Bus> {
    let server = NatsServer::start()?;
    let (_, js) = bus_with_board(&server).await;
    let devices = js.create_key_value(crate::hub::devices_config()).await.unwrap();
    let account = KeyPair::new_account();
    let verifier = AdminVerifier {
        accounts: if admins { vec![account.public_key()] } else { Vec::new() },
        devices: DirectKv::new(&js, None, ants_proto::DEVICES_BUCKET).await.unwrap(),
    };
    let keeper = Keeper::open(&js, None).await.unwrap().with_admins(Some(verifier));
    Some(Bus { _server: server, keeper, account, devices, js })
}

impl Bus {
    async fn ask(&self, request: &TaskRequest) -> Option<TaskOutcome> {
        Some(self.keeper.answer(request).await.unwrap())
    }

    /// A task of dev-b's started and parked on a wait of `kind` on bob: its id, the attempt's fence, and the wait's
    /// revision.
    async fn parked(&self, kind: WaitKind) -> (TaskId, u64, u64) {
        let assigned = create(&human(), "Icons", |d| d.assignee = Some(Assignee::Ant { ant: p("dev-b") }));
        let (task, _) = applied(self.ask(&assigned).await);
        let (_, fence) = applied(self.ask(&change(&ant("dev-b"), &task, started("dev-b"))).await);
        let wait = WaitSpec {
            review_target: None,
            kind,
            on: Some("bob".to_owned()),
            deadline: Utc::now() + chrono::TimeDelta::hours(1),
        };
        let mut parked = change(&ant("dev-b"), &task, TaskChange::WaitSet { wait });
        parked.fence = Some(fence);
        let (_, revision) = applied(self.ask(&parked).await);
        (task, fence, revision)
    }

    async fn revoke(&self, device: &Device) {
        let record = DeviceRevocation { key: device.key.public_key(), revoked_at: 1, ..Default::default() };
        let key = revoked_device_key(&device.key.public_key());
        self.devices.put(key, serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    }

    async fn stored(&self, task: &TaskId) -> String {
        let stores = Stores::open(&self.js, None).await.unwrap();
        String::from_utf8(stores.tasks.get(task.key()).await.unwrap().unwrap()).unwrap()
    }
}

fn supply(by: &str, task: &TaskId, fence: u64, revision: u64) -> TaskRequest {
    let mut request =
        change(&Requester::Human(p(by)), task, TaskChange::InputSupplied { revision, input: "icon.svg".to_owned() });
    request.fence = Some(fence);
    request
}

fn not_allowed(outcome: Option<TaskOutcome>) -> String {
    match refusal(outcome) {
        TaskRefusal::NotAllowed { what, .. } => what,
        other => panic!("{other:?} rather than not allowed"),
    }
}

#[tokio::test]
async fn an_admin_device_supplies_input_waited_on_another_and_no_other_device_does() {
    let Some(bus) = bus(true).await else { return };
    let (task, fence, revision) = bus.parked(WaitKind::Input).await;

    let web = Device::new(&bus.account, "carol", &["ants-admin", "ants-web"]);
    let refused = not_allowed(bus.ask(&web.signed(supply("carol", &task, fence, revision))).await);
    assert!(refused.contains("carries no ants-admin tag"), "a web device is no admin: {refused}");
    let plain = Device::new(&bus.account, "carol", &[]);
    let refused = not_allowed(bus.ask(&plain.signed(supply("carol", &task, fence, revision))).await);
    assert!(refused.contains("an admin from an admin-role device"), "{refused}");
    let refused = not_allowed(bus.ask(&supply("carol", &task, fence, revision)).await);
    assert!(!refused.contains("admin proof"), "no proof, the rule alone: {refused}");
    let revoked = Device::new(&bus.account, "carol", &["ants-admin"]);
    bus.revoke(&revoked).await;
    let refused = not_allowed(bus.ask(&revoked.signed(supply("carol", &task, fence, revision))).await);
    assert!(refused.contains("revoked"), "{refused}");
    let dave = Device::new(&bus.account, "dave", &["ants-admin"]);
    let refused = not_allowed(bus.ask(&dave.signed(supply("carol", &task, fence, revision))).await);
    assert!(refused.contains("not of carol"), "{refused}");

    let carol = Device::new(&bus.account, "carol", &["ants-admin"]);
    applied(bus.ask(&carol.signed(supply("carol", &task, fence, revision))).await);
    let stored = bus.stored(&task).await;
    assert!(stored.contains("\"input_supplied\"") && !stored.contains(&carol.jwt), "no proof stored: {stored}");
}

#[tokio::test]
async fn a_keeper_without_accounts_takes_no_one_for_an_admin_but_the_owner_needs_no_proof() {
    let Some(bus) = bus(false).await else { return };
    let (task, fence, revision) = bus.parked(WaitKind::Input).await;
    let carol = Device::new(&bus.account, "carol", &["ants-admin"]);
    let refused = not_allowed(bus.ask(&carol.signed(supply("carol", &task, fence, revision))).await);
    assert!(refused.contains("no account key vouches for an admin"), "{refused}");
    let owner = ants_test_support::human();
    let owners = Device::new(&bus.account, owner.as_str(), &["ants-admin"]);
    applied(bus.ask(&owners.signed(supply(owner.as_str(), &task, fence, revision))).await);
}

/// dev-b's firing of its person wait on `task` as answered by `by`, forwarding `evidence`.
fn answered(task: &TaskId, fence: u64, by: &str, evidence: Option<PersonAnswerEvidence>) -> TaskRequest {
    fired(WaitOutcome::Answered, task, fence, by, evidence)
}

/// dev-b's firing of its person wait on `task` with `outcome`, naming `by` and forwarding `evidence`.
fn fired(
    outcome: WaitOutcome,
    task: &TaskId,
    fence: u64,
    by: &str,
    evidence: Option<PersonAnswerEvidence>,
) -> TaskRequest {
    let fired = TaskChange::WaitFired { outcome, output: None, answered_by: Some(p(by)) };
    let mut request = change(&ant("dev-b"), task, fired);
    request.fence = Some(fence);
    request.answer_evidence = evidence.map(Box::new);
    request
}

#[tokio::test]
async fn an_admin_s_answer_to_a_person_wait_on_another_is_recorded_only_with_its_evidence() {
    let Some(bus) = bus(true).await else { return };
    let (task, fence, _) = bus.parked(WaitKind::Person).await;
    let carol = Device::new(&bus.account, "carol", &["ants-admin"]);
    let message = |edit: &dyn Fn(&mut Envelope)| {
        let mut message = Envelope::on_thread(thread(), p("carol"), p("dev-b"), "use the blue one");
        edit(&mut message);
        message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
        PersonAnswerEvidence::of_envelope(&message)
    };

    let refused = not_allowed(bus.ask(&answered(&task, fence, "carol", None)).await);
    assert!(refused.contains("only the board's owner or an admin"), "{refused}");
    for (why, evidence) in [
        ("another thread", message(&|m| m.thread_id = ants_proto::ThreadId::generate())),
        ("another than the attempt's ant", message(&|m| m.to = p("dev-a"))),
        ("before the wait was set", message(&|m| m.sent_at -= chrono::TimeDelta::hours(1))),
    ] {
        let refused = not_allowed(bus.ask(&answered(&task, fence, "carol", evidence)).await);
        assert!(refused.contains(why), "{why}: {refused}");
    }
    let refused = not_allowed(bus.ask(&answered(&task, fence, "dave", message(&|_| {}))).await);
    assert!(refused.contains("not the admin's who the firing names"), "{refused}");
    let mut channel_post = ChannelPost::on_thread("ops".parse::<ChannelId>().unwrap(), thread(), p("carol"), "ok");
    channel_post.admin_proof = Some(Box::new(carol.prove(&channel_post.admin_signed())));
    let posted = PersonAnswerEvidence::of_post(&channel_post).unwrap();
    assert_eq!(posted.carrier, AnswerCarrier::ChannelPost { channel: "ops".parse().unwrap() });
    let refused = not_allowed(bus.ask(&answered(&task, fence, "carol", Some(posted))).await);
    assert!(refused.contains("another channel than the thread's"), "{refused}");

    applied(bus.ask(&answered(&task, fence, "carol", message(&|_| {}))).await);
    let stored = bus.stored(&task).await;
    assert!(stored.contains("\"answered_by\":\"carol\"") && !stored.contains(&carol.jwt), "{stored}");
}

#[tokio::test]
async fn answer_evidence_on_a_firing_other_than_an_answer_is_refused() {
    let Some(bus) = bus(true).await else { return };
    let (task, fence, _) = bus.parked(WaitKind::Person).await;
    let carol = Device::new(&bus.account, "carol", &["ants-admin"]);
    let mut message = Envelope::on_thread(thread(), p("carol"), p("dev-b"), "use the blue one");
    message.admin_proof = Some(Box::new(carol.prove(&message.admin_signed())));
    let evidence = PersonAnswerEvidence::of_envelope(&message);

    let verifier = bus.keeper.admins.as_ref();
    for outcome in [WaitOutcome::Deadline, WaitOutcome::Fired, WaitOutcome::CannotFire] {
        let request = fired(outcome, &task, fence, "carol", evidence.clone());
        let checked = crate::tasks::keeper::admins::check(verifier, &request, Utc::now()).await;
        assert!(
            matches!(&checked, Err(ants_proto::AdminProofError::Malformed(why)) if why.contains("firing names")),
            "{outcome:?}: {checked:?}"
        );
    }
    let request = answered(&task, fence, "carol", evidence);
    let checked = crate::tasks::keeper::admins::check(verifier, &request, Utc::now()).await;
    assert_eq!(checked.unwrap().map(|admin| admin.to_string()), Some("carol".to_owned()), "an answer's is taken");
}
