//! The CLI binary against a real HTTP service, with no bus address in the CLI, and a local HTTP boundary for retries.

use std::process::Command;

use ants_daemon::bus::relayed::GuardedKv as _;
use ants_server::{Config, Service};
use futures::StreamExt as _;
use nkeys::KeyPair;
use serde_json::json;

#[cfg(target_os = "macos")]
#[path = "cli_api/macos_keychain.rs"]
mod macos_keychain;

fn jwt(account: &KeyPair, key: &KeyPair, name: &str, service: bool) -> String {
    jwt_admin(account, key, name, service, false)
}

fn jwt_role(account: &KeyPair, key: &KeyPair, name: &str, role: &str) -> String {
    jwt_for_role(account, key, name, role, false)
}

fn jwt_admin(account: &KeyPair, key: &KeyPair, name: &str, service: bool, admin: bool) -> String {
    jwt_for_role(account, key, name, if service { "server" } else { "human" }, admin)
}

fn jwt_for_role(account: &KeyPair, key: &KeyPair, name: &str, role: &str, admin: bool) -> String {
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let device = uuid::Uuid::new_v4();
    let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap();
    let user = name.parse().unwrap();
    let (permissions, tags) = match role {
        "server" => (ants_proto::Permissions::for_server(), vec![ants_proto::SERVER_TAG.to_owned()]),
        "ant" => (ants_proto::Permissions::for_user(&user, ants_proto::Role::Ant), Vec::new()),
        "assistant" => (
            ants_proto::Permissions::for_assistant(&user, &"alice".parse().unwrap()),
            vec![ants_proto::AssistantOf::tag(&"alice".parse().unwrap())],
        ),
        _ => (ants_proto::Permissions::for_user(&user, ants_proto::Role::Human), vec![format!("ants-device:{device}")]),
    };
    let mut tags = tags;
    if admin {
        tags.push(ants_proto::ADMIN_TAG.to_owned());
    }
    tags.push(ants_proto::PERMISSIONS_VERSION.tag());
    let payload = json!({"iss":account.public_key(),"sub":key.public_key(),"name":name,"iat":now,"nats":{"type":"user","tags":tags,"version":2,"pub":{"allow":permissions.publish},"sub":{"allow":permissions.subscribe}}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
}
fn creds(path: &std::path::Path, jwt: &str, key: &KeyPair) {
    std::fs::write(path, format!("-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n",key.seed().unwrap())).unwrap();
}

fn sealed_jwt(
    account: &KeyPair,
    key: &KeyPair,
    name: &str,
    device: ants_proto::DeviceId,
    xkey: &nkeys::XKey,
) -> String {
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap();
    let permissions = ants_proto::Permissions::for_user(&name.parse().unwrap(), ants_proto::Role::Human);
    let tags = [
        device.tag(),
        xkey.public_key().parse::<ants_proto::DeviceKey>().unwrap().tag(),
        ants_proto::PERMISSIONS_VERSION.tag(),
    ];
    let payload = json!({"iss":account.public_key(),"sub":key.public_key(),"name":name,"iat":now,"nats":{"type":"user","tags":tags,"version":2,"pub":{"allow":permissions.publish},"sub":{"allow":permissions.subscribe}}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
}

fn sealed_creds(path: &std::path::Path, jwt: &str, key: &KeyPair, xkey: &nkeys::XKey) {
    creds(path, jwt, key);
    let mut text = std::fs::read_to_string(path).unwrap();
    text.push_str("\n-----BEGIN ANTS XKEY SEED-----\n");
    text.push_str(&xkey.seed().unwrap());
    text.push_str("\n------END ANTS XKEY SEED------\n");
    std::fs::write(path, text).unwrap();
}

fn service_config(account: &KeyPair, dir: &std::path::Path, url: &str, creds: &std::path::Path) -> Config {
    Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        url,
        creds.display()
    ))
    .unwrap()
}

async fn assert_reaction(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    human: &ants_proto::UserId,
    id: uuid::Uuid,
) {
    let creds = creds.to_owned();
    let command_creds = creds.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                command_creds.to_str().unwrap(),
                "react",
                &id.to_string(),
                "eyes",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let key = ants_proto::reaction_key(human, &id, &"eyes".parse().unwrap());
    let entry =
        js.get_key_value(ants_proto::REACTIONS_BUCKET).await.unwrap().guarded_entry(&key).await.unwrap().unwrap();
    let entry: ants_proto::ReactionEntry = serde_json::from_slice(&entry.value).unwrap();
    assert_eq!(entry.by, *human);
    assert_eq!(entry.message, id);
    let missing = uuid::Uuid::now_v7();
    let output = cli(address.port(), &creds, &["react", &missing.to_string(), "eyes"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("not found"));
}

async fn assert_renewal(address: std::net::SocketAddr, creds: &std::path::Path, nats: &str, account: &KeyPair) {
    let client = async_nats::connect(nats).await.unwrap();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::renew("alice")).await.unwrap();
    client.flush().await.unwrap();
    let account = KeyPair::from_seed(&account.seed().unwrap()).unwrap();
    let relay = tokio::spawn(async move {
        let message = requests.next().await.unwrap();
        let request: ants_proto::RenewRequest = serde_json::from_slice(&message.payload).unwrap();
        assert_eq!(request.name, "alice");
        let requested = KeyPair::from_public_key(&request.public_key).unwrap();
        let signed = jwt(&account, &requested, "alice", false);
        let reply = ants_proto::RenewReply::signed("alice", &request.public_key, signed);
        client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
        request.public_key
    });
    let creds = creds.to_owned();
    let renew_creds = creds.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args(["--server", &format!("http://{address}"), "--creds", renew_creds.to_str().unwrap(), "renew"])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let requested = relay.await.unwrap();
    let text = std::fs::read_to_string(&creds).unwrap();
    let signed = text.lines().nth(1).unwrap();
    assert_eq!(ants_proto::verified_jwt(signed).unwrap().0.sub, requested);
}

async fn assert_tool_decision(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let request = ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        ants_proto::ThreadId::generate(),
        ants_proto::ToolCall {
            kind: "execute".into(),
            title: "ls".into(),
            input: Some("  unsafe\u{7f}\u{9b}\u{202e}  ".into()),
            ..Default::default()
        },
        vec![ants_proto::Verdict::AllowOnce],
        std::time::Duration::from_secs(60),
    );
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let creds = creds.to_owned();
    let id = request.id;
    let listed = cli(address.port(), &creds, &["tools", "list"]).await;
    assert!(listed.status.success(), "{}", String::from_utf8_lossy(&listed.stderr));
    assert!(String::from_utf8_lossy(&listed.stdout).contains(&id.to_string()));
    assert_tool_output(address, &creds, &request).await;
    let invalid = cli(address.port(), &creds, &["tools", "reject", &id.to_string(), "allow-once"]).await;
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("takes only a request"));
    let key = uuid::Uuid::now_v7().to_string();
    let invalid_login = cli(address.port(), &creds, &["login", "--idempotency-key", &key]).await;
    assert!(!invalid_login.status.success());
    assert!(String::from_utf8_lossy(&invalid_login.stderr).contains("not supported for a new login"));
    let command_creds = creds.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                command_creds.to_str().unwrap(),
                "tools",
                "decide",
                &id.to_string(),
                "allow-once",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject(&request.decision_subject())
        .await
        .unwrap();
    let decision: ants_proto::ApprovalDecision = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(decision.request_id, id);
    assert_eq!(decision.verdict, ants_proto::Verdict::AllowOnce);
    assert_eq!(decision.by, Some("alice".parse().unwrap()));
    let listed = cli(address.port(), &creds, &["tools", "list"]).await;
    assert!(listed.status.success(), "{}", String::from_utf8_lossy(&listed.stderr));
    assert!(!String::from_utf8_lossy(&listed.stdout).contains(&id.to_string()));
    for (operation, flags, verdict) in [
        ("approve", Vec::new(), ants_proto::Verdict::AllowOnce),
        ("approve", vec!["--always"], ants_proto::Verdict::AllowAlways),
        ("reject", Vec::new(), ants_proto::Verdict::Reject),
    ] {
        let request = ants_proto::ApprovalRequest {
            id: uuid::Uuid::now_v7(),
            options: vec![
                ants_proto::Verdict::AllowOnce,
                ants_proto::Verdict::AllowAlways,
                ants_proto::Verdict::Reject,
            ],
            ..request.clone()
        };
        js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
        let id = request.id.to_string();
        let mut args = vec!["tools", operation, &id];
        args.extend(flags);
        let output = cli(address.port(), &creds, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let stored = js
            .get_stream(ants_proto::STREAM)
            .await
            .unwrap()
            .get_last_raw_message_by_subject(&request.decision_subject())
            .await
            .unwrap();
        let decision: ants_proto::ApprovalDecision = serde_json::from_slice(&stored.payload).unwrap();
        assert_eq!(decision.request_id, request.id);
        assert_eq!(decision.verdict, verdict);
    }
    assert_tool_note(address, &creds, js, &request).await;
}

async fn assert_tool_note(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    request: &ants_proto::ApprovalRequest,
) {
    let request = ants_proto::ApprovalRequest {
        id: uuid::Uuid::now_v7(),
        options: vec![ants_proto::Verdict::Reject],
        ..request.clone()
    };
    js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap().await.unwrap();
    let id = request.id.to_string();
    let rejected = cli(address.port(), creds, &["tools", "reject", &id, "--note", "stored note"]).await;
    assert!(rejected.status.success(), "{}", String::from_utf8_lossy(&rejected.stderr));
    let outer: ants_proto::api::Decision = serde_json::from_slice(&rejected.stdout).unwrap();
    assert_eq!(outer.decision["verdict"], "reject");
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    let note: ants_proto::Envelope = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(note.text, "stored note");
    let invalid =
        cli(address.port(), creds, &["tools", "reject", &uuid::Uuid::now_v7().to_string(), "--note", "not sent"]).await;
    assert!(!invalid.status.success());
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::Envelope>(&stored.payload).unwrap().text, "stored note");
}

async fn assert_tool_output(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    request: &ants_proto::ApprovalRequest,
) {
    let id = request.id.to_string();
    let shown = cli(address.port(), creds, &["tools", "show", &id]).await;
    assert!(shown.status.success(), "{}", String::from_utf8_lossy(&shown.stderr));
    let value: serde_json::Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(value["id"], id);
    assert!(String::from_utf8_lossy(&shown.stdout).contains("\\u007f\\u009b\\u202e"));
    assert_eq!(value["tool"]["input"], request.tool.input.as_deref().unwrap());
    let json = cli(address.port(), creds, &["tools", "show", &id, "--json"]).await;
    assert!(json.status.success(), "{}", String::from_utf8_lossy(&json.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&json.stdout).unwrap(), value);
}

fn trail_record() -> ants_proto::TrailRun {
    let now = chrono::Utc::now();
    ants_proto::TrailRun {
        run: ants_proto::RunId::generate(),
        conductor: "dev-a".parse().unwrap(),
        route: vec![],
        returns: vec![],
        detours: vec![],
        navigation: None,
        goal: None,
        explored: 0,
        owner: Some("alice".parse().unwrap()),
        thread: ants_proto::ThreadId::generate(),
        parent: None,
        spends_from: None,
        grants: vec![],
        origin: ants_proto::provider::Origin {
            by: ants_proto::provider::Starter::Human { user: "alice".parse().unwrap() },
            channel: None,
        },
        untrusted_task: false,
        work_branch: None,
        limits: ants_proto::TrailLimits::DEFAULT,
        state: ants_proto::RunState::Running,
        phase: None,
        steps: 0,
        turns: 0,
        started_at: now,
        updated_at: now,
        ended_at: None,
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    }
}

async fn assert_trail_controls(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    use ants_proto::{RunState, TrailAction, TrailOutcome, TrailRequest};
    let record = trail_record();
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    kv.put(record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let client = js.client();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::trail(&record.conductor)).await.unwrap();
    client.flush().await.unwrap();
    let conductor = record.conductor.clone();
    let fixture = record.clone();
    let relay = tokio::spawn(async move {
        for index in 0..2 {
            let message = requests.next().await.unwrap();
            let request: TrailRequest = serde_json::from_slice(&message.payload).unwrap();
            assert_eq!(request.ant, conductor);
            assert_eq!(request.by.as_str(), "alice");
            let (outcome, state) = match request.action.clone() {
                TrailAction::Stop { run } if index == 0 => {
                    (TrailOutcome::Stopped { run, waiting: vec![] }, RunState::Stopped { by: request.by.clone() })
                }
                TrailAction::Resume { run, limits: None } if index == 1 => {
                    (TrailOutcome::Resumed { run }, RunState::Running)
                }
                action => panic!("unexpected {action:?}"),
            };
            let mut stored = fixture.clone();
            stored.state = state;
            kv.put(stored.key(), serde_json::to_vec(&stored).unwrap().into()).await.unwrap();
            let reply = request.answer(outcome);
            client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
            client.flush().await.unwrap();
        }
    });
    for (op, expected) in [("stop", "stopped"), ("resume", "resumed")] {
        let creds = creds.to_owned();
        let run = record.run.to_string();
        let output = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_ants"))
                .args(["--server", &format!("http://{address}"), "--creds", creds.to_str().unwrap(), "trail", op, &run])
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["outcome"], expected);
    }
    relay.await.unwrap();
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let stored = kv.guarded_get(&record.key()).await.unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::TrailRun>(&stored).unwrap().state, RunState::Running);
}

async fn assert_queue_controls(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    use ants_proto::{CancelRequest, QueueRequest};
    let ant = "dev-a".parse().unwrap();
    let thread = ants_proto::ThreadId::generate();
    let message = uuid::Uuid::now_v7();
    let client = js.client();
    let mut queues = ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::queue(&ant)).await.unwrap();
    let mut cancellations =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::cancel(&ant, &thread)).await.unwrap();
    client.flush().await.unwrap();
    let requested_thread = thread.clone();
    let relay = tokio::spawn(async move {
        let request: QueueRequest = serde_json::from_slice(&queues.next().await.unwrap().payload).unwrap();
        assert_eq!(request.by.as_str(), "alice");
        let reply = request.answer(vec![], None, None);
        client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        let request: CancelRequest = serde_json::from_slice(&cancellations.next().await.unwrap().payload).unwrap();
        assert_eq!(request.thread_id, requested_thread);
        assert!(request.withdraw.is_none());
        let reply = request.answer(true);
        client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        let request: CancelRequest = serde_json::from_slice(&cancellations.next().await.unwrap().payload).unwrap();
        let reply = request.answer(false);
        client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
    });
    for args in [vec!["queue", "dev-a"], vec!["cancel", "dev-a", thread.as_str()]] {
        let creds = creds.to_owned();
        let args = args.into_iter().map(str::to_owned).collect::<Vec<_>>();
        let output = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_ants"))
                .args(["--server", &format!("http://{address}"), "--creds", creds.to_str().unwrap()])
                .args(args)
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert!(serde_json::from_slice::<serde_json::Value>(&output.stdout).is_ok());
    }
    let failed = cli(address.port(), creds, &["cancel", "dev-a", thread.as_str()]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("no running prompt"));
    relay.await.unwrap();
    let output = cli(address.port(), creds, &["withdraw", "dev-a", thread.as_str(), &message.to_string()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let reply: ants_proto::CancelReply = serde_json::from_slice(&output.stdout).unwrap();
    assert!(reply.cancelled);
    let kv = ants_daemon::records::direct_kv::DirectKv::new(js, None, ants_proto::ATTEMPTS_BUCKET).await.unwrap();
    let mark = ants_daemon::delivery::queue::mark(&kv, &ant, &message).await.unwrap().unwrap();
    assert!(matches!(mark, ants_proto::MessageMark::Withdrawn { by, .. } if by.as_str() == "alice"));
    let output =
        cli(address.port(), creds, &["withdraw", "dev-a", &message.to_string(), "--thread", thread.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(serde_json::from_slice::<ants_proto::CancelReply>(&output.stdout).unwrap().cancelled);
}

async fn assert_reminders(address: std::net::SocketAddr, creds: &std::path::Path, js: &async_nats::jetstream::Context) {
    let thread = ants_proto::ThreadId::generate();
    let file = creds.with_file_name("reminders.json");
    let now = chrono::Utc::now();
    let mut reminders = ants_proto::Reminders::default();
    reminders.remind(
        &thread,
        ants_proto::Reminder {
            at: now,
            due: now + chrono::Duration::hours(1),
            message: None,
            note: "later".into(),
            pushed: false,
        },
    );
    std::fs::write(&file, serde_json::to_vec(&reminders).unwrap()).unwrap();
    let creds = creds.to_owned();
    let input = file.clone();
    let command_creds = creds.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                command_creds.to_str().unwrap(),
                "remind",
                "set",
                "--file",
                input.to_str().unwrap(),
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let kv = js.get_key_value(ants_proto::THREADS_BUCKET).await.unwrap();
    let key = ants_proto::reminders_key(&"alice".parse().unwrap());
    let stored = kv.guarded_get(&key).await.unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::Reminders>(&stored).unwrap(), reminders);
    let natural = cli(address.port(), &creds, &["remind", "set", thread.as_str(), "1h", "natural"]).await;
    assert!(natural.status.success(), "{}", String::from_utf8_lossy(&natural.stderr));
    let stored = kv.guarded_get(&key).await.unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::Reminders>(&stored).unwrap().remind[&thread].note, "natural");
    let clear = cli(address.port(), &creds, &["remind", "clear", thread.as_str()]).await;
    assert!(clear.status.success(), "{}", String::from_utf8_lossy(&clear.stderr));
    let stored = kv.guarded_get(&key).await.unwrap().unwrap();
    assert!(!serde_json::from_slice::<ants_proto::Reminders>(&stored).unwrap().remind.contains_key(&thread));
    let set = cli(address.port(), &creds, &["remind", "set", "--file", file.to_str().unwrap()]).await;
    assert!(set.status.success(), "{}", String::from_utf8_lossy(&set.stderr));
    let clear = cli(address.port(), &creds, &["remind", "clear", "--file", file.to_str().unwrap()]).await;
    assert!(clear.status.success(), "{}", String::from_utf8_lossy(&clear.stderr));
    let stored = kv.guarded_get(&key).await.unwrap().unwrap();
    assert!(!serde_json::from_slice::<ants_proto::Reminders>(&stored).unwrap().remind.contains_key(&thread));
    let message = ants_proto::Envelope::new("alice".parse().unwrap(), "dev-a".parse().unwrap(), "remind this");
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let id = message.id.to_string();
    let result = cli(address.port(), &creds, &["remind", "set", &id, "1h", "message reminder"]).await;
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let stored = kv.guarded_get(&key).await.unwrap().unwrap();
    let reminder = &serde_json::from_slice::<ants_proto::Reminders>(&stored).unwrap().remind[&message.thread_id];
    assert_eq!(reminder.message, Some(message.id));
    assert_eq!(reminder.note, "message reminder");
}

async fn assert_inbox_mark(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let human: ants_proto::UserId = "alice".parse().unwrap();
    let envelope = ants_proto::Envelope::new("dev-a".parse().unwrap(), human.clone(), "older");
    let older =
        js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
    let envelope = ants_proto::Envelope::new("dev-a".parse().unwrap(), human, "newer");
    let ack =
        js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
    let first = creds.to_owned();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                first.to_str().unwrap(),
                "inbox",
                "--limit",
                "1",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0]["text"], "newer");
    assert!(page.next_cursor.is_some());
    let kv = js.get_key_value(ants_proto::READ_BUCKET).await.unwrap();
    let stored = kv.guarded_get("alice").await.unwrap().unwrap();
    let marker: ants_proto::ReadMarker = serde_json::from_slice(&stored).unwrap();
    assert!(marker.is_read(ants_proto::LogSeq::of_stream(ack.sequence)));
    assert!(!marker.is_read(ants_proto::LogSeq::of_stream(older.sequence)));
    let creds = creds.to_owned();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                creds.to_str().unwrap(),
                "inbox",
                "--limit",
                "1",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0]["text"], "older");
    let stored = kv.guarded_get("alice").await.unwrap().unwrap();
    let marker: ants_proto::ReadMarker = serde_json::from_slice(&stored).unwrap();
    assert_eq!(marker.below, ants_proto::LogSeq::of_stream(ack.sequence));
}

async fn assert_thread_cursor_and_missing_write(address: std::net::SocketAddr, creds: &std::path::Path, thread: &str) {
    let creds = creds.to_owned();
    let thread = thread.to_owned();
    tokio::task::spawn_blocking(move || {
        let run = |args: &[&str]| {
            Command::new(env!("CARGO_BIN_EXE_ants"))
                .args(["--server", &format!("http://{address}"), "--creds", creds.to_str().unwrap()])
                .args(args)
                .output()
                .unwrap()
        };
        let output = run(&["thread", "show", &thread, "--limit", "1"]);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(page.items.len(), 1);
        assert!(page.items[0]["seq"].as_u64().is_some());
        let cursor = page.next_cursor.unwrap();
        let output = run(&["thread", "show", &thread, "--cursor", &cursor]);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let next: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
        assert!(!next.items.iter().any(|item| item["id"] == page.items[0]["id"]));
        let id = uuid::Uuid::now_v7().to_string();
        let output = run(&["tools", "decide", &id, "allow-once"]);
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("not found"));
        for (args, expected) in [
            (vec!["ask", "@alice", "private"], "same human"),
            (vec!["ask", "@bob", "private"], "encryption key"),
            (vec!["ask", "@unled", "private"], "lead"),
        ] {
            let output = run(&args);
            assert!(!output.status.success());
            assert!(String::from_utf8_lossy(&output.stderr).contains(expected), "{args:?}");
        }
        let output = run(&["ask", "@backend", "private"]);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert!(String::from_utf8_lossy(&output.stdout).contains("to dev-a"));
        for args in
            [vec!["thread", "list", "--ant", "dev-a"], vec!["thread", "search", "--grep", "hello", "--type", "message"]]
        {
            let output = run(&args);
            assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
            let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&output.stdout).unwrap();
            assert!(!page.items.is_empty(), "{args:?}");
        }
    })
    .await
    .unwrap();
}

struct SealedFixture {
    address: std::net::SocketAddr,
    dir: std::path::PathBuf,
    alice: std::path::PathBuf,
    bob: std::path::PathBuf,
    later: std::path::PathBuf,
    source: std::path::PathBuf,
    account: KeyPair,
    alice_key: KeyPair,
    bob_key: KeyPair,
    ad: ants_proto::DeviceId,
    bd: ants_proto::DeviceId,
    ax: nkeys::XKey,
    bx: nkeys::XKey,
    js: async_nats::jetstream::Context,
}

#[tokio::test]
async fn cli_seals_human_asks_and_attachments_against_a_real_service() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let service_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-sealed");
    let service_creds = dir.join("server.creds");
    creds(&service_creds, &jwt(&account, &service_key, "server", true), &service_key);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    messaging_stores(&js).await;
    let humans = js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    for name in ["alice", "bob"] {
        let human = ants_proto::HumanEntry::new(name.parse().unwrap());
        humans.put(name, serde_json::to_vec(&human).unwrap().into()).await.unwrap();
    }
    let service = Service::new(service_config(&account, &dir, &nats.url, &service_creds)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let alice = KeyPair::new_user();
    let bob = KeyPair::new_user();
    let later = KeyPair::new_user();
    let ax = nkeys::XKey::new();
    let bx = nkeys::XKey::new();
    let lx = nkeys::XKey::new();
    let ad = ants_proto::DeviceId::generate();
    let bd = ants_proto::DeviceId::generate();
    let ld = ants_proto::DeviceId::generate();
    let ac = dir.join("alice.creds");
    let bc = dir.join("bob.creds");
    let lc = dir.join("later.creds");
    sealed_creds(&ac, &sealed_jwt(&account, &alice, "alice", ad, &ax), &alice, &ax);
    sealed_creds(&bc, &sealed_jwt(&account, &bob, "bob", bd, &bx), &bob, &bx);
    sealed_creds(&lc, &sealed_jwt(&account, &later, "bob", ld, &lx), &later, &lx);
    let source = dir.join("private.txt");
    std::fs::write(&source, b"private file contents").unwrap();
    let fixture = SealedFixture {
        address,
        dir: dir.clone(),
        alice: ac,
        bob: bc,
        later: lc,
        source,
        account,
        alice_key: alice,
        bob_key: bob,
        ad,
        bd,
        ax,
        bx,
        js: js.clone(),
    };
    sealed_refusals(&fixture).await;
    sealed_keys_without_human(&fixture).await;
    let (envelope, attachment) = sealed_exchange(&fixture).await;
    sealed_assistant_sender(&fixture, &envelope).await;
    sealed_honored_claim(&fixture).await;
    sealed_search_window(&fixture).await;
    sealed_mixed_title(&fixture, &envelope).await;
    sealed_search_order_and_list_window(&fixture).await;
    sealed_later(&fixture, &envelope, &attachment).await;
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn sealed_refusals(f: &SealedFixture) {
    let (address, dir, ac, bc, source, account, alice, bob, ad, bd, ax, bx, js) = (
        f.address,
        &f.dir,
        &f.alice,
        &f.bob,
        &f.source,
        &f.account,
        &f.alice_key,
        &f.bob_key,
        f.ad,
        f.bd,
        &f.ax,
        &f.bx,
        &f.js,
    );
    let failed = cli(address.port(), ac, &["ask", "@bob", "private text", "--attach", source.to_str().unwrap()]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("encryption key"));
    let mut files = js.get_stream(ants_proto::FILES_STREAM).await.unwrap();
    let files = files.info().await.unwrap();
    assert_eq!(files.state.messages, 0);
    let devices = js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    assert!(
        devices.guarded_get(&ants_proto::device_entry_key(&"alice".parse().unwrap(), &ad)).await.unwrap().is_none()
    );
    let foreign = KeyPair::new_account();
    devices
        .put(
            ants_proto::device_entry_key(&"bob".parse().unwrap(), &bd),
            sealed_jwt(&foreign, bob, "bob", bd, bx).into(),
        )
        .await
        .unwrap();
    let failed = cli(address.port(), ac, &["ask", "@bob", "private"]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("encryption key"));
    devices.delete(ants_proto::device_entry_key(&"bob".parse().unwrap(), &bd)).await.unwrap();
    let bob_refusal = cli(address.port(), bc, &["inbox", "--peek"]).await;
    assert!(bob_refusal.status.success(), "{}", String::from_utf8_lossy(&bob_refusal.stderr));
    let failed = cli(address.port(), ac, &["ask", "@alice", "private"]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("same human"));
    let sent = cli(address.port(), ac, &["ask", "@bob", "private text", "--plaintext"]).await;
    assert!(sent.status.success(), "{}", String::from_utf8_lossy(&sent.stderr));
    let sent = String::from_utf8(sent.stdout).unwrap();
    let thread = sent.lines().find_map(|line| line.strip_prefix("thread ")).unwrap().to_owned();
    let message = sent.lines().find_map(|line| line.strip_prefix("message ")).unwrap().to_owned();
    let inbox = cli(address.port(), bc, &["inbox", "--peek"]).await;
    assert!(inbox.status.success());
    assert!(String::from_utf8_lossy(&inbox.stdout).contains("private text"));
    let published = cli(address.port(), bc, &["ask", "@alice", "ready", "--plaintext"]).await;
    assert!(published.status.success());
    let wrong = nkeys::XKey::new();
    devices
        .put(
            ants_proto::device_entry_key(&"alice".parse().unwrap(), &ad),
            sealed_jwt(account, alice, "alice", ad, &wrong).into(),
        )
        .await
        .unwrap();
    let failed = cli(address.port(), ac, &["ask", "@bob", "private", "--attach", source.to_str().unwrap()]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("not verified"));
    assert_eq!(js.get_stream(ants_proto::FILES_STREAM).await.unwrap().info().await.unwrap().state.messages, 0);
    devices
        .put(
            ants_proto::device_entry_key(&"alice".parse().unwrap(), &ad),
            sealed_jwt(account, alice, "alice", ad, ax).into(),
        )
        .await
        .unwrap();
    let own = KeyPair::new_user();
    let own_creds = dir.join("no-key.creds");
    creds(&own_creds, &jwt(account, &own, "alice", false), &own);
    let failed = cli(address.port(), &own_creds, &["ask", "@bob", "private"]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("encryption key"));
    let clear = cli(address.port(), &own_creds, &["ask", "@bob", "explicit clear", "--plaintext"]).await;
    assert!(clear.status.success(), "{}", String::from_utf8_lossy(&clear.stderr));
    assert!(!thread.is_empty() && !message.is_empty());
}

async fn sealed_keys_without_human(f: &SealedFixture) {
    let (alice, bob): (ants_proto::UserId, ants_proto::UserId) = ("alice".parse().unwrap(), "bob".parse().unwrap());
    let humans = f.js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    let devices = f.js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    assert!(devices.guarded_get(&ants_proto::device_entry_key(&bob, &f.bd)).await.unwrap().is_some());
    let entry = humans.guarded_get("bob").await.unwrap().unwrap();
    humans.delete("bob").await.unwrap();
    let subject = ants_proto::subject::inbox(&bob, &alice);
    let stream = f.js.get_stream(ants_proto::STREAM).await.unwrap();
    let prior = stream.get_last_raw_message_by_subject(&subject).await.unwrap();
    let failed = cli(f.address.port(), &f.alice, &["ask", "@bob", "never sent clear", "--json"]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("no human entry"));
    assert!(String::from_utf8_lossy(&failed.stderr).contains("--plaintext"));
    let after = stream.get_last_raw_message_by_subject(&subject).await.unwrap();
    assert_eq!(after.sequence, prior.sequence);
    let sent = cli(f.address.port(), &f.alice, &["ask", "@bob", "explicit clear", "--plaintext", "--json"]).await;
    assert!(sent.status.success(), "{}", String::from_utf8_lossy(&sent.stderr));
    let after = stream.get_last_raw_message_by_subject(&subject).await.unwrap();
    assert_ne!(after.sequence, prior.sequence);
    let envelope: ants_proto::Envelope = serde_json::from_slice(&after.payload).unwrap();
    assert_eq!(envelope.text, "explicit clear");
    assert!(envelope.sealed.is_none());
    humans.put("bob", entry.to_vec().into()).await.unwrap();
}

async fn sealed_assistant_sender(f: &SealedFixture, thread: &ants_proto::Envelope) {
    use ants_proto::{
        AssistantGrant, DeviceId, DeviceKey, SealingDevice, UserId, assistant_grant_key, device_entry_key,
    };
    let (bob, assistant): (UserId, UserId) = ("bob".parse().unwrap(), "pa".parse().unwrap());
    let humans = f.js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    let devices = f.js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    let bob_key = device_entry_key(&bob, &f.bd);
    let bob_entry = devices.guarded_get(&bob_key).await.unwrap().unwrap().to_vec();
    devices.delete(&bob_key).await.unwrap();
    let assistant_key = nkeys::XKey::new();
    let assistant_device = DeviceId::generate();
    let mut grant = AssistantGrant::new(
        bob.clone(),
        Some(assistant.clone()),
        chrono::Utc::now(),
        sealed_jwt(&f.account, &f.bob_key, "bob", f.bd, &f.bx),
    )
    .with_sealing(Some(SealingDevice { device: assistant_device, xkey: assistant_key.public_key().parse().unwrap() }));
    grant.signature = data_encoding::BASE64URL_NOPAD.encode(&f.bob_key.sign(&grant.signed()).unwrap());
    humans.put(assistant_grant_key(&bob), serde_json::to_vec(&grant).unwrap().into()).await.unwrap();
    let mut envelope =
        ants_proto::Envelope::on_thread(thread.thread_id.clone(), assistant, bob.clone(), "assistant sealed");
    envelope.on_behalf_of = Some(bob.clone());
    let recipient: DeviceKey = f.bx.public_key().parse().unwrap();
    ants_client::sealed::seal_envelope(
        &mut envelope,
        &ants_client::sealed::content_key(),
        Vec::new(),
        assistant_device,
        &assistant_key,
        &[(f.bd, &recipient)],
    )
    .unwrap();
    f.js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
    let opened = cli(f.address.port(), &f.bob, &["thread", "show", envelope.thread_id.as_str()]).await;
    assert!(opened.status.success(), "{}", String::from_utf8_lossy(&opened.stderr));
    let opened: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&opened.stdout).unwrap();
    let opened = opened.items.iter().find(|item| item["id"] == envelope.id.to_string()).unwrap();
    assert_eq!(opened["text"], "assistant sealed");
    assert_eq!(opened["sealed"], "opened");
    humans.delete(assistant_grant_key(&bob)).await.unwrap();
    devices.put(&bob_key, bob_entry.into()).await.unwrap();
}

async fn sealed_honored_claim(f: &SealedFixture) {
    use ants_proto::{
        AssistantGrant, AssistantRecord, DeviceId, DeviceKey, SealingDevice, UserId, assistant_record_key,
    };
    let (alice, bob, assistant): (UserId, UserId, UserId) =
        ("alice".parse().unwrap(), "bob".parse().unwrap(), "qa".parse().unwrap());
    let assistant_key = KeyPair::new_user();
    let xkey = nkeys::XKey::new();
    let device = DeviceId::generate();
    let mut grant = AssistantGrant::new(
        alice.clone(),
        Some(assistant.clone()),
        chrono::Utc::now(),
        sealed_jwt(&f.account, &f.alice_key, "alice", f.ad, &f.ax),
    )
    .with_sealing(Some(SealingDevice { device, xkey: xkey.public_key().parse().unwrap() }));
    grant.signature = data_encoding::BASE64URL_NOPAD.encode(&f.alice_key.sign(&grant.signed()).unwrap());
    let humans = f.js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    humans.put(grant.key(), serde_json::to_vec(&grant).unwrap().into()).await.unwrap();
    let devices = f.js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    let record = AssistantRecord { jwt: jwt_role(&f.account, &assistant_key, "qa", "assistant") };
    devices.put(assistant_record_key(&assistant), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let mut envelope = ants_proto::Envelope::new(assistant.clone(), bob, "honored assistant sealed");
    envelope.on_behalf_of = Some(alice.clone());
    let recipient: DeviceKey = f.bx.public_key().parse().unwrap();
    ants_client::sealed::seal_envelope(
        &mut envelope,
        &ants_client::sealed::content_key(),
        Vec::new(),
        device,
        &xkey,
        &[(f.bd, &recipient)],
    )
    .unwrap();
    f.js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
    let title =
        cli(f.address.port(), &f.alice, &["thread", "title", envelope.thread_id.as_str(), "honored title"]).await;
    assert!(title.status.success(), "{}", String::from_utf8_lossy(&title.stderr));
    let title: ants_proto::ThreadTitle = serde_json::from_slice(&title.stdout).unwrap();
    assert!(title.sealed.is_some());
    let title = cli(f.address.port(), &f.bob, &["thread", "title", envelope.thread_id.as_str()]).await;
    assert!(title.status.success(), "{}", String::from_utf8_lossy(&title.stderr));
    assert!(String::from_utf8_lossy(&title.stdout).contains("honored title"));
    humans.delete(grant.key()).await.unwrap();
    devices.delete(assistant_record_key(&assistant)).await.unwrap();
}

async fn sealed_search_window(f: &SealedFixture) {
    let thread = ants_proto::ThreadId::generate();
    for text in ["order marker one", "order marker two", "order marker three"] {
        let sent = cli(f.address.port(), &f.alice, &["ask", "@bob", text, "--thread", thread.as_str(), "--json"]).await;
        assert!(sent.status.success(), "{}", String::from_utf8_lossy(&sent.stderr));
    }
    let search = cli(
        f.address.port(),
        &f.bob,
        &[
            "thread",
            "search",
            "--from",
            "alice",
            "--to",
            "bob",
            "--grep",
            "order marker",
            "--limit",
            "2",
            "--since",
            "0",
        ],
    )
    .await;
    assert!(search.status.success(), "{}", String::from_utf8_lossy(&search.stderr));
    let search: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&search.stdout).unwrap();
    assert_eq!(
        search.items.iter().map(|item| item["text"].as_str().unwrap()).collect::<Vec<_>>(),
        ["order marker two", "order marker three"]
    );
    let older = cli(
        f.address.port(),
        &f.bob,
        &[
            "thread",
            "search",
            "--from",
            "alice",
            "--to",
            "bob",
            "--grep",
            "order marker",
            "--limit",
            "2",
            "--since",
            "0",
            "--cursor",
            search.next_cursor.as_deref().unwrap(),
        ],
    )
    .await;
    assert!(older.status.success(), "{}", String::from_utf8_lossy(&older.stderr));
    let older: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&older.stdout).unwrap();
    assert_eq!(older.items[0]["text"], "order marker one");
    let old = cli(
        f.address.port(),
        &f.alice,
        &["ask", "@bob", "outside window sealed", "--thread", thread.as_str(), "--json"],
    )
    .await;
    assert!(old.status.success(), "{}", String::from_utf8_lossy(&old.stderr));
    let listed = cli(f.address.port(), &f.bob, &["thread", "list", "--since", "0"]).await;
    assert!(listed.status.success(), "{}", String::from_utf8_lossy(&listed.stderr));
    let listed: ants_proto::api::Page<ants_proto::api::ThreadListItem> =
        serde_json::from_slice(&listed.stdout).unwrap();
    let window =
        listed.items.iter().find(|item| item.thread_id == thread).unwrap().last_at + chrono::Duration::nanoseconds(1);
    let recent = cli(
        f.address.port(),
        &f.bob,
        &["ask", "@alice", "inside window clear", "--thread", thread.as_str(), "--plaintext"],
    )
    .await;
    assert!(recent.status.success(), "{}", String::from_utf8_lossy(&recent.stderr));
    let since = window.to_rfc3339();
    let outside =
        cli(f.address.port(), &f.bob, &["thread", "list", "--since", &since, "--grep", "outside window"]).await;
    assert!(outside.status.success(), "{}", String::from_utf8_lossy(&outside.stderr));
    let outside: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&outside.stdout).unwrap();
    assert!(!outside.items.iter().any(|item| item["thread_id"] == thread.as_str()));
    let inside = cli(f.address.port(), &f.bob, &["thread", "list", "--since", &since, "--grep", "inside window"]).await;
    assert!(inside.status.success(), "{}", String::from_utf8_lossy(&inside.stderr));
    let inside: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&inside.stdout).unwrap();
    assert!(inside.items.iter().any(|item| item["thread_id"] == thread.as_str()));
}

async fn sealed_mixed_title(f: &SealedFixture, original: &ants_proto::Envelope) {
    use ants_proto::{AssistantGrant, DeviceId, DeviceKey, SealingDevice, UserId, assistant_grant_key};
    let (alice, bob, assistant): (UserId, UserId, UserId) =
        ("alice".parse().unwrap(), "bob".parse().unwrap(), "pa".parse().unwrap());
    let humans = f.js.get_key_value(ants_proto::HUMANS_BUCKET).await.unwrap();
    let assistant_key = nkeys::XKey::new();
    let assistant_device = DeviceId::generate();
    let mut unrelated = ants_proto::Envelope::on_thread(
        original.thread_id.clone(),
        alice.clone(),
        "dev-a".parse().unwrap(),
        "not a human recipient",
    );
    let alice_key: DeviceKey = f.ax.public_key().parse().unwrap();
    ants_client::sealed::seal_envelope(
        &mut unrelated,
        &ants_client::sealed::content_key(),
        Vec::new(),
        f.ad,
        &f.ax,
        &[(f.ad, &alice_key)],
    )
    .unwrap();
    f.js.publish(unrelated.subject(), serde_json::to_vec(&unrelated).unwrap().into()).await.unwrap().await.unwrap();
    let mut unhonored =
        ants_proto::Envelope::on_thread(original.thread_id.clone(), assistant.clone(), alice.clone(), "unhonored");
    unhonored.on_behalf_of = Some(bob.clone());
    ants_client::sealed::seal_envelope(
        &mut unhonored,
        &ants_client::sealed::content_key(),
        Vec::new(),
        assistant_device,
        &assistant_key,
        &[(f.ad, &alice_key)],
    )
    .unwrap();
    f.js.publish(unhonored.subject(), serde_json::to_vec(&unhonored).unwrap().into()).await.unwrap().await.unwrap();
    let title = cli(f.address.port(), &f.alice, &["thread", "title", original.thread_id.as_str(), "mixed title"]).await;
    assert!(title.status.success(), "{}", String::from_utf8_lossy(&title.stderr));
    let mut grant = AssistantGrant::new(
        bob.clone(),
        Some(assistant.clone()),
        chrono::Utc::now(),
        sealed_jwt(&f.account, &f.bob_key, "bob", f.bd, &f.bx),
    )
    .with_sealing(Some(SealingDevice { device: assistant_device, xkey: assistant_key.public_key().parse().unwrap() }));
    grant.signature = data_encoding::BASE64URL_NOPAD.encode(&f.bob_key.sign(&grant.signed()).unwrap());
    humans.put(assistant_grant_key(&bob), serde_json::to_vec(&grant).unwrap().into()).await.unwrap();
    let mut honored =
        ants_proto::Envelope::on_thread(original.thread_id.clone(), assistant, alice, "honored assistant");
    honored.on_behalf_of = Some(bob);
    ants_client::sealed::seal_envelope(
        &mut honored,
        &ants_client::sealed::content_key(),
        Vec::new(),
        assistant_device,
        &assistant_key,
        &[(f.ad, &alice_key)],
    )
    .unwrap();
    f.js.publish(honored.subject(), serde_json::to_vec(&honored).unwrap().into()).await.unwrap().await.unwrap();
    let title =
        cli(f.address.port(), &f.alice, &["thread", "title", original.thread_id.as_str(), "honored title"]).await;
    assert!(title.status.success(), "{}", String::from_utf8_lossy(&title.stderr));
    let shown = cli(f.address.port(), &f.alice, &["thread", "show", original.thread_id.as_str()]).await;
    assert!(shown.status.success(), "{}", String::from_utf8_lossy(&shown.stderr));
    let shown: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&shown.stdout).unwrap();
    let honored = shown.items.iter().find(|item| item["id"] == honored.id.to_string()).unwrap();
    assert_eq!(honored["text"], "honored assistant");
    assert_eq!(honored["sealed"], "opened");
    humans.delete(assistant_grant_key(&"bob".parse().unwrap())).await.unwrap();
}

async fn sealed_search_order_and_list_window(f: &SealedFixture) {
    let (alice, bob): (ants_proto::UserId, ants_proto::UserId) = ("alice".parse().unwrap(), "bob".parse().unwrap());
    let thread = ants_proto::ThreadId::generate();
    let publish = async |text: &str, sent_at: Option<chrono::DateTime<chrono::Utc>>| {
        let mut envelope = ants_proto::Envelope::on_thread(thread.clone(), alice.clone(), bob.clone(), text);
        if let Some(sent_at) = sent_at {
            envelope.sent_at = sent_at;
        }
        let recipient = f.bx.public_key().parse().unwrap();
        ants_client::sealed::seal_envelope(
            &mut envelope,
            &ants_client::sealed::content_key(),
            Vec::new(),
            f.ad,
            &f.ax,
            &[(f.bd, &recipient)],
        )
        .unwrap();
        f.js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap()
    };
    let old = publish("window-needle outside", Some(chrono::Utc::now() + chrono::Duration::days(1))).await;
    let stored = f.js.get_stream(ants_proto::STREAM).await.unwrap().get_raw_message(old.sequence).await.unwrap();
    let stored = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::from(stored.time));
    let since = (stored + chrono::Duration::milliseconds(1)).to_rfc3339();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut ticks = tokio::time::interval(std::time::Duration::from_millis(1));
        while chrono::Utc::now() <= chrono::DateTime::parse_from_rfc3339(&since).unwrap() {
            ticks.tick().await;
        }
    })
    .await
    .unwrap();
    publish("recent unrelated", Some(chrono::Utc::now() - chrono::Duration::days(1))).await;
    let listing = cli(
        f.address.port(),
        &f.bob,
        &["thread", "list", "--grep", "window-needle", "--since", &since, "--limit", "1"],
    )
    .await;
    assert!(listing.status.success(), "{}", String::from_utf8_lossy(&listing.stderr));
    let listing: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&listing.stdout).unwrap();
    assert!(listing.items.is_empty(), "{listing:?}");
    let listing =
        cli(f.address.port(), &f.bob, &["thread", "list", "--grep", "recent unrelated", "--since", &since]).await;
    assert!(listing.status.success(), "{}", String::from_utf8_lossy(&listing.stderr));
    let listing: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&listing.stdout).unwrap();
    assert!(listing.items.iter().any(|item| item["thread_id"] == thread.as_str()));
    let listing =
        cli(f.address.port(), &f.bob, &["thread", "list", "--grep", "window-needle", "--since", "0", "--limit", "1"])
            .await;
    assert!(listing.status.success(), "{}", String::from_utf8_lossy(&listing.stderr));
    let listing: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&listing.stdout).unwrap();
    assert_eq!(listing.items.len(), 1);
    assert_eq!(listing.items[0]["thread_id"], thread.as_str());
    assert!(listing.items[0]["matched"].as_str().unwrap().contains("outside"));
}

async fn sealed_exchange(f: &SealedFixture) -> (ants_proto::Envelope, ants_proto::Attachment) {
    let (address, dir, ac, bc, source, js) = (f.address, &f.dir, &f.alice, &f.bob, &f.source, &f.js);
    let sent = cli(
        address.port(),
        ac,
        &["ask", "@bob", "private text only sealed", "--attach", source.to_str().unwrap(), "--json"],
    )
    .await;
    assert!(sent.status.success(), "{}", String::from_utf8_lossy(&sent.stderr));
    let envelope: ants_proto::Envelope = serde_json::from_slice(&sent.stdout).unwrap();
    let handles: serde_json::Value = serde_json::from_slice(&sent.stdout).unwrap();
    assert_eq!(handles["attachment_handles"].as_array().unwrap().len(), 1);
    assert_eq!(envelope.text, "");
    assert!(envelope.sealed.is_some());
    assert!(envelope.attachments.is_empty());
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.bob.alice")
        .await
        .unwrap();
    let raw = String::from_utf8(stored.payload.to_vec()).unwrap();
    assert!(!raw.contains("private text") && !raw.contains("private.txt"));
    let shown = cli(address.port(), bc, &["thread", "show", envelope.thread_id.as_str()]).await;
    assert!(shown.status.success(), "{}", String::from_utf8_lossy(&shown.stderr));
    let shown = String::from_utf8(shown.stdout).unwrap();
    assert!(shown.contains("private text") && shown.contains("private.txt"), "{shown}");
    let reference: ants_proto::api::Page<serde_json::Value> = serde_json::from_str(&shown).unwrap();
    let opened = reference.items.iter().find(|item| item["id"] == envelope.id.to_string()).unwrap();
    assert_eq!(opened["sealed"], "opened");
    let attachment: ants_proto::Attachment = serde_json::from_value(opened["attachments"][0].clone()).unwrap();
    let target = dir.join("opened.txt");
    let downloaded = cli(
        address.port(),
        bc,
        &["attachment", "get", &envelope.attachment_handle(attachment.id).to_string(), "-o", target.to_str().unwrap()],
    )
    .await;
    assert!(downloaded.status.success(), "{}", String::from_utf8_lossy(&downloaded.stderr));
    assert_eq!(std::fs::read(target).unwrap(), b"private file contents");
    let search = cli(
        address.port(),
        bc,
        &["thread", "search", "--from", "alice", "--to", "bob", "--grep", "private text", "--limit", "1"],
    )
    .await;
    assert!(search.status.success(), "{}", String::from_utf8_lossy(&search.stderr));
    let search: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&search.stdout).unwrap();
    assert_eq!(search.items.len(), 1);
    assert!(search.items.iter().any(|item| item["text"].as_str().unwrap().contains("private text")));
    let search =
        cli(address.port(), bc, &["thread", "search", "--from", "alice", "--to", "bob", "--grep", "[sealed]"]).await;
    assert!(search.status.success(), "{}", String::from_utf8_lossy(&search.stderr));
    let search: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&search.stdout).unwrap();
    assert!(search.items.is_empty());
    let listing = cli(address.port(), bc, &["thread", "list", "--grep", "only sealed", "--limit", "1"]).await;
    assert!(listing.status.success(), "{}", String::from_utf8_lossy(&listing.stderr));
    let listing: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&listing.stdout).unwrap();
    assert_eq!(listing.items.len(), 1);
    assert_eq!(listing.items[0]["thread_id"], envelope.thread_id.as_str());
    assert!(listing.items[0]["opening"].as_str().unwrap().contains("only sealed"));
    let own = cli(address.port(), ac, &["thread", "show", envelope.thread_id.as_str()]).await;
    assert!(String::from_utf8_lossy(&own.stdout).contains("private text"));
    let quoted =
        cli(address.port(), bc, &["ask", "@alice", "reply", "--reply-to", &envelope.id.to_string(), "--json"]).await;
    assert!(quoted.status.success(), "{}", String::from_utf8_lossy(&quoted.stderr));
    let quoted: ants_proto::Envelope = serde_json::from_slice(&quoted.stdout).unwrap();
    assert!(quoted.sealed.is_some() && quoted.quote.is_none());
    let clear_quote = cli(
        address.port(),
        bc,
        &["ask", "@alice", "clear quote", "--reply-to", &envelope.id.to_string(), "--plaintext", "--json"],
    )
    .await;
    assert!(clear_quote.status.success(), "{}", String::from_utf8_lossy(&clear_quote.stderr));
    let clear_quote: ants_proto::Envelope = serde_json::from_slice(&clear_quote.stdout).unwrap();
    assert!(clear_quote.sealed.is_none());
    assert!(clear_quote.quote.as_ref().unwrap().text.is_none());
    let opened = cli(address.port(), ac, &["thread", "show", envelope.thread_id.as_str()]).await;
    let opened = String::from_utf8(opened.stdout).unwrap();
    assert!(opened.contains("private text") && opened.contains("reply"), "{opened}");
    (envelope, attachment)
}

async fn sealed_later(f: &SealedFixture, envelope: &ants_proto::Envelope, attachment: &ants_proto::Attachment) {
    let (address, dir, ac, bc, lc, source, bob, js) =
        (f.address, &f.dir, &f.alice, &f.bob, &f.later, &f.source, &f.bob_key, &f.js);
    let devices = js.get_key_value(ants_proto::DEVICES_BUCKET).await.unwrap();
    let title = cli(address.port(), ac, &["thread", "title", envelope.thread_id.as_str(), "private title"]).await;
    assert!(title.status.success(), "{}", String::from_utf8_lossy(&title.stderr));
    let title = cli(address.port(), bc, &["thread", "title", envelope.thread_id.as_str()]).await;
    assert!(String::from_utf8_lossy(&title.stdout).contains("private title"));
    let later = cli(address.port(), lc, &["thread", "show", envelope.thread_id.as_str()]).await;
    assert!(later.status.success());
    assert!(!String::from_utf8_lossy(&later.stdout).contains("private text"));
    assert!(String::from_utf8_lossy(&later.stdout).contains("[sealed]"));
    let later: ants_proto::api::Page<serde_json::Value> = serde_json::from_slice(&later.stdout).unwrap();
    let unreadable = later.items.iter().find(|item| item["id"] == envelope.id.to_string()).unwrap();
    assert_eq!(unreadable["sealed"], "unreadable");
    let target = dir.join("later.txt");
    let failed = cli(
        address.port(),
        lc,
        &["attachment", "get", &envelope.attachment_handle(attachment.id).to_string(), "-o", target.to_str().unwrap()],
    )
    .await;
    assert!(!failed.status.success());
    assert!(!target.exists());
    let revoked = ants_proto::revoked_device_key(&bob.public_key());
    devices.put(revoked, b"{}".to_vec().into()).await.unwrap();
    let failed = cli(address.port(), ac, &["ask", "@bob", "private", "--attach", source.to_str().unwrap()]).await;
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("encryption key"));
    let unreadable = cli(address.port(), ac, &["thread", "show", envelope.thread_id.as_str()]).await;
    assert!(String::from_utf8_lossy(&unreadable.stdout).contains("[forged]"));
}

async fn assert_dead_controls(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let ant = "dev-a".parse().unwrap();
    let envelope = ants_proto::Envelope::new("alice".parse().unwrap(), ant, "replay");
    let dead = ants_proto::DeadLetter::of_envelope(
        envelope.to.clone(),
        ants_proto::LogSeq::of_stream(1),
        1,
        "failed",
        envelope.clone(),
    );
    let ack = js.publish(dead.subject(), serde_json::to_vec(&dead).unwrap().into()).await.unwrap().await.unwrap();
    let creds = creds.to_owned();
    let list = cli(address.port(), &creds, &["dead", "list"]).await;
    assert!(list.status.success(), "{}", String::from_utf8_lossy(&list.stderr));
    let page: ants_proto::api::DeadLetterPage = serde_json::from_slice(&list.stdout).unwrap();
    assert!(page.items.iter().any(|item| item.seq == ack.sequence));
    let raw = ants_proto::DeadLetter::of_payload(
        "dev-a".parse().unwrap(),
        ants_proto::LogSeq::of_stream(1),
        1,
        "bad",
        b"bad",
    );
    let drop = js.publish(raw.subject(), serde_json::to_vec(&raw).unwrap().into()).await.unwrap().await.unwrap();
    for (op, seq) in [("replay", ack.sequence), ("drop", drop.sequence)] {
        let creds = creds.clone();
        let output = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_ants"))
                .args([
                    "--server",
                    &format!("http://{address}"),
                    "--creds",
                    creds.to_str().unwrap(),
                    "dead",
                    op,
                    &seq.to_string(),
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
        assert!(stream.get_raw_message(seq).await.is_err());
    }
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject(&envelope.subject())
        .await
        .unwrap();
    let replayed: ants_proto::Envelope = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(replayed.id, envelope.id);
}

async fn messaging_stores(js: &async_nats::jetstream::Context) {
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    js.create_stream(ants_daemon::hub::threads_config()).await.unwrap();
    for bucket in [
        ants_proto::READ_BUCKET,
        ants_proto::HUMANS_BUCKET,
        ants_proto::DEVICES_BUCKET,
        ants_proto::REACTIONS_BUCKET,
        ants_proto::TRAIL_RUNS_BUCKET,
        ants_proto::CHANNELS_BUCKET,
        ants_proto::ATTEMPTS_BUCKET,
        ants_proto::COLONY_BUCKET,
        ants_proto::NOTIFY_BUCKET,
        ants_proto::TEAMS_BUCKET,
        ants_proto::IDENTITIES_BUCKET,
        ants_proto::SESSIONS_BUCKET,
        ants_proto::MACHINES_BUCKET,
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let teams = js.get_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    teams
        .put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&ants_proto::TeamDirectory::default()).unwrap().into())
        .await
        .unwrap();
    js.create_stream(ants_daemon::hub::colony_settings_config()).await.unwrap();
    ants_daemon::hub::apply(
        js,
        &ants_daemon::hub::Finding {
            object: ants_daemon::hub::Object::Files,
            problem: ants_daemon::hub::Problem::Missing,
        },
    )
    .await
    .unwrap();
}

async fn reconnect_proxy(
    proxy: tokio::net::TcpListener,
    address: std::net::SocketAddr,
    ready: tokio::sync::mpsc::UnboundedSender<(u8, Option<String>)>,
    drop: tokio::sync::oneshot::Receiver<()>,
) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut drop = Some(drop);
    for index in 0..2 {
        let (mut input, _) = proxy.accept().await.unwrap();
        let mut output = tokio::net::TcpStream::connect(address).await.unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            input.read_exact(&mut byte).await.unwrap();
            head.push(byte[0]);
        }
        let text = String::from_utf8(head.clone()).unwrap();
        let cursor = text.lines().find_map(|line| {
            line.to_ascii_lowercase().strip_prefix("last-event-id:").map(str::trim).map(str::to_owned)
        });
        output.write_all(&head).await.unwrap();
        if index == 0 {
            ready.send((0, cursor)).unwrap();
            let stop = drop.take().unwrap();
            let mut service_data = Vec::new();
            let mut buffer = [0; 4096];
            while !String::from_utf8_lossy(&service_data).contains("event: snapshot") {
                let n = output.read(&mut buffer).await.unwrap();
                if n == 0 {
                    break;
                }
                service_data.extend_from_slice(&buffer[..n]);
                input.write_all(&buffer[..n]).await.unwrap();
            }
            tokio::select! {
                _ = stop => {}
                _ = tokio::io::copy_bidirectional(&mut input, &mut output) => {}
            }
        } else {
            let mut data = Vec::new();
            let mut buffer = [0; 4096];
            while !String::from_utf8_lossy(&data).contains("event: resync_required")
                || !String::from_utf8_lossy(&data).contains("event: snapshot")
            {
                let n = output.read(&mut buffer).await.unwrap();
                if n == 0 {
                    break;
                }
                data.extend_from_slice(&buffer[..n]);
                input.write_all(&buffer[..n]).await.unwrap();
            }
            assert!(String::from_utf8_lossy(&data).contains("event: resync_required"));
            ready.send((1, cursor)).unwrap();
            break;
        }
    }
}

async fn assert_attachment_and_colony(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    envelope: &ants_proto::Envelope,
    dir: &std::path::Path,
) {
    let handle = envelope.attachment_handle(envelope.attachments[0].id).to_string();
    let target = dir.join("download.txt");
    let output = cli(address.port(), creds, &["attachment", "get", &handle, "-o", target.to_str().unwrap()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(std::fs::read(&target).unwrap(), b"attachment data");
    let output =
        cli(address.port(), creds, &["attachment", "get", &handle, "--output", target.to_str().unwrap()]).await;
    assert!(!output.status.success());
    assert_eq!(std::fs::read(&target).unwrap(), b"attachment data");
    let channels = cli(address.port(), creds, &["channel", "list"]).await;
    assert!(channels.status.success(), "{}", String::from_utf8_lossy(&channels.stderr));
    let page: ants_proto::api::Page<ants_proto::ChannelEntry> = serde_json::from_slice(&channels.stdout).unwrap();
    assert!(page.items.is_empty());
    let colony = cli(address.port(), creds, &["colony", "--json"]).await;
    assert!(colony.status.success(), "{}", String::from_utf8_lossy(&colony.stderr));
    let initial: serde_json::Value = serde_json::from_slice(&colony.stdout).unwrap();
    assert_eq!(initial["settings"]["trails"], "required");
    let changed =
        cli(address.port(), creds, &["colony", "set", "--trails", "optional", "--navigator", "dev-a", "--json"]).await;
    assert!(changed.status.success(), "{}", String::from_utf8_lossy(&changed.stderr));
    let changed: serde_json::Value = serde_json::from_slice(&changed.stdout).unwrap();
    assert_eq!(changed["settings"]["trails"], "optional");
    assert_eq!(changed["settings"]["navigator"], "dev-a");
    assert_eq!(changed["settings"]["by"], "alice");
    let changed = cli(address.port(), creds, &["colony", "set", "--navigator", "none", "--json"]).await;
    assert!(changed.status.success(), "{}", String::from_utf8_lossy(&changed.stderr));
    let changed: serde_json::Value = serde_json::from_slice(&changed.stdout).unwrap();
    assert_eq!(changed["settings"]["trails"], "optional");
    assert!(changed["settings"].get("navigator").is_none());
    let settings = js
        .get_key_value(ants_proto::COLONY_SETTINGS_BUCKET)
        .await
        .unwrap()
        .guarded_get(ants_proto::COLONY_SETTINGS_KEY)
        .await
        .unwrap()
        .unwrap();
    let stored: ants_proto::ColonySettings = serde_json::from_slice(&settings).unwrap();
    assert_eq!(stored.trails, ants_proto::TrailRule::Optional);
    assert_eq!(stored.by, Some("alice".parse().unwrap()));
    assert!(stored.navigator.is_none());
}

#[tokio::test]
async fn cli_watch_exits_immediately_when_a_real_service_revokes_the_device() {
    use http_body_util::{BodyExt as _, Full};
    use hyper::{Request, body::Bytes, client::conn::http1};
    use hyper_util::rt::TokioIo;
    let account = KeyPair::new_account();
    let user = KeyPair::new_user();
    let service_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-revoked");
    let user_creds = dir.join("alice.creds");
    creds(&user_creds, &jwt(&account, &user, "alice", false), &user);
    let service = Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"",
            account.public_key(),
            dir.display()
        ))
        .unwrap(),
    )
    .unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let revocation = ants_proto::DeviceRevocation {
        key: user.public_key(),
        revoked_at: u64::try_from(chrono::Utc::now().timestamp()).unwrap(),
        name: None,
        device: None,
        role: None,
        epoch: None,
    };
    let body = serde_json::to_vec(&revocation).unwrap();
    let path = format!("/v1/colonies/{}/revocations", account.public_key());
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let nonce = uuid::Uuid::new_v4().to_string();
    let signature = data_encoding::BASE64URL_NOPAD
        .encode(&service_key.sign(&ants_proto::api::signing_bytes("POST", &path, &body, &timestamp, &nonce)).unwrap());
    let request = Request::post(&path)
        .header("authorization", format!("Ants-Device {}", jwt(&account, &service_key, "server", true)))
        .header("x-ants-timestamp", timestamp)
        .header("x-ants-nonce", nonce)
        .header("x-ants-signature", signature)
        .header("idempotency-key", uuid::Uuid::now_v7().to_string())
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(tokio::net::TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let answer = sender.send_request(request).await.unwrap();
    assert!(answer.status().is_success(), "{:?}", answer.collect().await.unwrap().to_bytes());
    connection.abort();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                user_creds.to_str().unwrap(),
                "watch",
                "--scope",
                "inbox:alice",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr).unwrap().contains("access revoked"));
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_login_then_authenticated_read_against_a_real_service() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let service_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-login");
    let service_creds = dir.join("server.creds");
    let user_creds = dir.join("alice.creds");
    let config = dir.join("config.toml");
    creds(&service_creds, &jwt(&account, &service_key, "server", true), &service_key);
    let service = Service::new(service_config(&account, &dir, &nats.url, &service_creds)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let client = async_nats::connect(&nats.url).await.unwrap();
    let mut calls = ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::REGISTRATION_API).await.unwrap();
    client.flush().await.unwrap();
    let signer = KeyPair::from_seed(&account.seed().unwrap()).unwrap();
    let relay = tokio::spawn(async move {
        let message = calls.next().await.unwrap();
        let call: ants_proto::api::RegistrationCall = serde_json::from_slice(&message.payload).unwrap();
        let registration: ants_proto::api::RegistrationRequest = serde_json::from_slice(&call.body).unwrap();
        let ants_proto::api::RegistrationRequest::Native(native) = registration else { panic!("not native") };
        let response = ants_proto::api::RegistrationResponse::json(200, json!({"id":"registration","state":"pending"}));
        client.publish(message.reply.unwrap(), serde_json::to_vec(&response).unwrap().into()).await.unwrap();
        let message = calls.next().await.unwrap();
        let call: ants_proto::api::RegistrationCall = serde_json::from_slice(&message.payload).unwrap();
        assert!(call.path.ends_with("/registrations/registration"));
        let requested = KeyPair::from_public_key(&native.request.public_key).unwrap();
        let signed = jwt(&signer, &requested, "alice", false);
        let sender = nkeys::XKey::new();
        let recipient = nkeys::XKey::from_public_key(&native.request.reply_xkey).unwrap();
        let sealed = sender
            .seal(&serde_json::to_vec(&ants_proto::LoginAnswer::Signed { jwt: signed }).unwrap(), &recipient)
            .unwrap();
        let reply = ants_proto::LoginReply {
            name: native.request.name,
            public_key: native.request.public_key,
            sender: sender.public_key(),
            sealed: data_encoding::BASE64URL_NOPAD.encode(&sealed),
        };
        let response = ants_proto::api::RegistrationResponse::json(
            200,
            json!({"id":"registration","state":"native","reply":reply}),
        );
        client.publish(message.reply.unwrap(), serde_json::to_vec(&response).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
    });
    let login_creds = user_creds.clone();
    let login_config = config.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .env("ANTS_CONFIG", &login_config)
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                login_creds.to_str().unwrap(),
                "login",
                "--use",
                "--name",
                "alice",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    relay.await.unwrap();
    assert!(std::fs::read_to_string(&config).unwrap().contains("creds ="));
    let doctor_creds = user_creds.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .env("ANTS_CONFIG", &config)
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                doctor_creds.to_str().unwrap(),
                "doctor",
                "--json",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout.lines().any(|line| serde_json::from_str::<serde_json::Value>(line)
            .is_ok_and(|value| value["check"] == "session" && value["status"] == "ok")),
        "{stdout}"
    );
    assert_renewal(address, &user_creds, &nats.url, &account).await;
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_writes_messages_and_notes_to_a_real_service_without_a_bus_address() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let service_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-bus");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &key, "alice", false), &key);
    creds(&service_creds, &jwt(&account, &service_key, "server", true), &service_key);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    messaging_stores(&js).await;
    let service = Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
            account.public_key(),
            dir.display(),
            nats.url,
            service_creds.display()
        ))
        .unwrap(),
    )
    .unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let ask_creds = user_creds.clone();
    let source = dir.join("attached.txt");
    std::fs::write(&source, b"attachment data").unwrap();
    let attached = source.clone();
    let output = tokio::task::spawn_blocking(move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ants"));
        command.args([
            "--server",
            &format!("http://{address}"),
            "--creds",
            ask_creds.to_str().unwrap(),
            "ask",
            "@dev-a",
            "hello",
            "--attach",
            attached.to_str().unwrap(),
        ]);
        command.output().unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    let envelope: ants_proto::Envelope = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(envelope.text, "hello");
    assert_eq!(envelope.to.as_str(), "dev-a");
    assert_eq!(envelope.attachments.len(), 1);
    assert_attachment_and_colony(address, &user_creds, &js, &envelope, &dir).await;
    assert_reaction(address, &user_creds, &js, &envelope.from, envelope.id).await;
    assert_tool_decision(address, &user_creds, &js).await;
    assert_trail_controls(address, &user_creds, &js).await;
    assert_queue_controls(address, &user_creds, &js).await;
    assert_reminders(address, &user_creds, &js).await;
    assert_inbox_mark(address, &user_creds, &js).await;
    assert_dead_controls(address, &user_creds, &js).await;
    assert_thread_metadata_and_marks(address, &user_creds, &js, &envelope.thread_id).await;
    assert_notify_prefs(address, &user_creds, &js).await;
    assert_team_and_channel_writes(address, &user_creds, &js).await;
    assert_spend_digest_admin(address, &dir, &account, &user_creds, &js).await;
    let notes_subject = ants_proto::subject::notes(&envelope.thread_id, &envelope.from);
    let notes_creds = user_creds.clone();
    let notes_thread = envelope.thread_id.clone();
    recipient_stores(&js).await;
    let output = tokio::task::spawn_blocking(move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ants"));
        command.args([
            "--server",
            &format!("http://{address}"),
            "--creds",
            notes_creds.to_str().unwrap(),
            "notes",
            notes_thread.as_str(),
            "shared",
        ]);
        command.output().unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored =
        js.get_stream(ants_proto::STREAM).await.unwrap().get_last_raw_message_by_subject(&notes_subject).await.unwrap();
    let post: ants_proto::NotesPost = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(post.text, "shared");
    assert_post_notes_attachments(address, &user_creds, &js, &envelope.thread_id, &source).await;
    assert_thread_cursor_and_missing_write(address, &user_creds, envelope.thread_id.as_str()).await;
    assert_unanswered(address, &user_creds, &js).await;
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn assert_thread_metadata_and_marks(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    thread: &ants_proto::ThreadId,
) {
    let title = cli(address.port(), creds, &["thread", "title", thread.as_str(), "Changed title"]).await;
    assert!(title.status.success(), "{}", String::from_utf8_lossy(&title.stderr));
    let kv = js.get_key_value(ants_proto::THREADS_BUCKET).await.unwrap();
    let stored = kv.guarded_get(&ants_proto::title_key(thread)).await.unwrap().unwrap();
    let stored: ants_proto::ThreadTitle = serde_json::from_slice(&stored).unwrap();
    assert_eq!(stored.title, "Changed title");
    assert_eq!(stored.by.as_str(), "alice");
    for (op, flag) in
        [("pin", true), ("unpin", false), ("archive", true), ("unarchive", false), ("done", true), ("undone", false)]
    {
        let result = cli(address.port(), creds, &["thread", op, thread.as_str()]).await;
        assert!(result.status.success(), "{op}: {}", String::from_utf8_lossy(&result.stderr));
        if matches!(op, "pin" | "unpin" | "archive" | "unarchive") {
            let key = ants_proto::marks_key(&"alice".parse().unwrap());
            let value = kv.guarded_get(&key).await.unwrap().unwrap();
            let marks: ants_proto::ThreadMarks = serde_json::from_slice(&value).unwrap();
            assert_eq!(marks.pinned.contains_key(thread), op == "pin");
            assert_eq!(marks.archived.contains_key(thread), op == "archive");
        } else {
            assert_eq!(kv.guarded_get(&ants_proto::done_key(thread)).await.unwrap().is_some(), flag);
        }
    }
    let invalid = cli(address.port(), creds, &["thread", "title", thread.as_str(), "bad\nline"]).await;
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("title"));
    let cleared = cli(address.port(), creds, &["thread", "title", thread.as_str(), "--clear"]).await;
    assert!(cleared.status.success(), "{}", String::from_utf8_lossy(&cleared.stderr));
    assert!(kv.guarded_get(&ants_proto::title_key(thread)).await.unwrap().is_none());
    let summary = ants_proto::ThreadSummary {
        thread_id: thread.clone(),
        text: "stored summary".into(),
        by: "dev-a".parse().unwrap(),
        asker: "alice".parse().unwrap(),
        at: chrono::Utc::now(),
        upto: ants_proto::LogSeq::of_stream(u64::MAX),
        tokens: 12,
    };
    kv.put(&ants_proto::summary_key(thread), serde_json::to_vec(&summary).unwrap().into()).await.unwrap();
    let tldr = cli(address.port(), creds, &["thread", "tldr", thread.as_str()]).await;
    assert!(tldr.status.success(), "{}", String::from_utf8_lossy(&tldr.stderr));
    assert_eq!(serde_json::from_slice::<ants_proto::ThreadSummary>(&tldr.stdout).unwrap(), summary);
    let muted = cli(address.port(), creds, &["thread", "mute", thread.as_str()]).await;
    assert!(muted.status.success(), "{}", String::from_utf8_lossy(&muted.stderr));
    let notify = js.get_key_value(ants_proto::NOTIFY_BUCKET).await.unwrap();
    let prefs = notify.guarded_get("alice").await.unwrap().unwrap();
    assert!(serde_json::from_slice::<ants_proto::NotifyPrefs>(&prefs).unwrap().muted.contains_key(thread));
    let unmuted = cli(address.port(), creds, &["thread", "unmute", thread.as_str()]).await;
    assert!(unmuted.status.success(), "{}", String::from_utf8_lossy(&unmuted.stderr));
    let prefs = notify.guarded_get("alice").await.unwrap().unwrap();
    assert!(!serde_json::from_slice::<ants_proto::NotifyPrefs>(&prefs).unwrap().muted.contains_key(thread));
    let invalid = cli(address.port(), creds, &["thread", "mute", thread.as_str(), "4000d"]).await;
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("365d"));
}

#[tokio::test]
async fn cli_tldr_generates_reuses_refreshes_and_refuses_without_storing() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let server_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-tldr");
    let human = dir.join("alice.creds");
    let service = dir.join("server.creds");
    let config = dir.join("config.toml");
    creds(&human, &jwt(&account, &key, "alice", false), &key);
    creds(&service, &jwt(&account, &server_key, "server", true), &server_key);
    std::fs::write(&config, "[cli]\nsummary_ant = 'summary-bot'\n").unwrap();
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    messaging_stores(&js).await;
    let service = Service::new(service_config(&account, &dir, &nats.url, &service)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let alice = "alice".parse().unwrap();
    let ant = "summary-bot".parse().unwrap();
    let thread = ants_proto::ThreadId::generate();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::inbox(&ant, &alice)).await.unwrap();
    js.client().flush().await.unwrap();
    let empty = cli_config(address.port(), &human, &config, &["thread", "tldr", thread.as_str()]).await.unwrap();
    assert!(!empty.status.success());
    assert!(
        String::from_utf8_lossy(&empty.stderr).contains("no messages"),
        "{}",
        String::from_utf8_lossy(&empty.stderr)
    );
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), requests.next()).await.is_err());
    let kv = js.get_key_value(ants_proto::THREADS_BUCKET).await.unwrap();
    assert!(kv.guarded_get(&ants_proto::summary_key(&thread)).await.unwrap().is_none());

    let mut message =
        ants_proto::Envelope::on_thread(thread.clone(), alice.clone(), "dev-a".parse().unwrap(), "fix the build");
    message.sent_at = chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z").unwrap().to_utc();
    let first_seq = js
        .publish(message.subject(), serde_json::to_vec(&message).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence;
    let note = ants_proto::NotesPost::new(thread.clone(), alice.clone(), "note after message");
    let note_seq =
        js.publish(note.subject(), serde_json::to_vec(&note).unwrap().into()).await.unwrap().await.unwrap().sequence;
    let post =
        ants_proto::ChannelPost::on_thread("ops".parse().unwrap(), thread.clone(), alice.clone(), "post after note");
    let last_seq =
        js.publish(post.subject(), serde_json::to_vec(&post).unwrap().into()).await.unwrap().await.unwrap().sequence;
    assert!(first_seq < note_seq && note_seq < last_seq);
    publish_tldr_forged_history(&js, &thread, &alice, last_seq).await;

    let command = cli_config(address.port(), &human, &config, &["thread", "tldr", thread.as_str()]);
    let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
    assert_eq!(sent.owner, Some(alice.clone()));
    assert_ne!(sent.thread_id, thread);
    assert_eq!(
        sent.summary.as_ref(),
        Some(&ants_proto::SummaryRequest::thread(thread.clone(), ants_proto::LogSeq::of_stream(last_seq)))
    );
    assert_tldr_prompt(&js, &sent, first_seq).await;
    publish_tldr_wrong_replies(&js, &sent, first_seq).await;
    let reply = summary_reply(&sent, "  first summary  ", 42);
    let reply_seq =
        js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap().sequence;
    let output = tokio::time::timeout(std::time::Duration::from_secs(15), command).await.unwrap().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored: ants_proto::ThreadSummary = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(stored.text, "first summary");
    assert_eq!((stored.by.clone(), stored.asker.clone(), stored.tokens), (ant.clone(), alice.clone(), 42));
    assert_eq!(stored.upto, ants_proto::LogSeq::of_stream(last_seq));
    assert_eq!(
        serde_json::from_slice::<ants_proto::ThreadSummary>(
            &kv.guarded_get(&ants_proto::summary_key(&thread)).await.unwrap().unwrap()
        )
        .unwrap(),
        stored
    );
    let marker: ants_proto::ReadMarker = serde_json::from_slice(
        &js.get_key_value(ants_proto::READ_BUCKET).await.unwrap().guarded_get("alice").await.unwrap().unwrap(),
    )
    .unwrap();
    assert!(marker.is_read(ants_proto::LogSeq::of_stream(reply_seq)));

    assert_tldr_reuses_refreshes_and_refuses(address.port(), &human, &config, &thread, &js, &mut requests).await;
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn publish_tldr_forged_history(
    js: &async_nats::jetstream::Context,
    thread: &ants_proto::ThreadId,
    alice: &ants_proto::UserId,
    last_seq: u64,
) {
    let forged_channel = ants_proto::ChannelPost::on_thread(
        "ops".parse().unwrap(),
        thread.clone(),
        alice.clone(),
        "forged channel history entry",
    );
    let forged_channel_seq = js
        .publish(
            ants_proto::subject::chan(&"dev".parse().unwrap(), alice),
            serde_json::to_vec(&forged_channel).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence;
    let forged_sender = ants_proto::ChannelPost::on_thread(
        "ops".parse().unwrap(),
        thread.clone(),
        "mallory".parse().unwrap(),
        "forged channel sender history entry",
    );
    let forged_sender_seq = js
        .publish(
            ants_proto::subject::chan(&forged_sender.channel, alice),
            serde_json::to_vec(&forged_sender).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence;
    let forged_note =
        ants_proto::NotesPost::new(thread.clone(), "mallory".parse().unwrap(), "forged notes sender history entry");
    let forged_note_seq = js
        .publish(ants_proto::subject::notes(thread, alice), serde_json::to_vec(&forged_note).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap()
        .sequence;
    assert!(
        last_seq < forged_channel_seq && forged_channel_seq < forged_sender_seq && forged_sender_seq < forged_note_seq
    );
    let wrong = "wrong-bot".parse().unwrap();
    for (subject, body) in [
        (
            ants_proto::subject::approvals(&wrong),
            serde_json::to_value(ants_proto::ChannelPost::on_thread(
                "ops".parse().unwrap(),
                thread.clone(),
                alice.clone(),
                "forged post on approvals",
            ))
            .unwrap(),
        ),
        (
            ants_proto::subject::timeline(thread, &wrong),
            serde_json::to_value(ants_proto::NotesPost::new(thread.clone(), alice.clone(), "forged note on timeline"))
                .unwrap(),
        ),
        (
            ants_proto::subject::dead(&wrong),
            serde_json::to_value(ants_proto::Envelope::on_thread(
                thread.clone(),
                alice.clone(),
                "dev-a".parse().unwrap(),
                "forged inbox on dead",
            ))
            .unwrap(),
        ),
    ] {
        js.publish(subject, serde_json::to_vec(&body).unwrap().into()).await.unwrap().await.unwrap();
    }
    let mut hybrid = serde_json::to_value(ants_proto::ChannelPost::on_thread(
        "ops".parse().unwrap(),
        thread.clone(),
        alice.clone(),
        "forged hybrid on channel",
    ))
    .unwrap();
    hybrid["to"] = serde_json::json!("dev-a");
    js.publish(ants_proto::subject::chan(&"ops".parse().unwrap(), alice), serde_json::to_vec(&hybrid).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let mut hybrid =
        serde_json::to_value(ants_proto::NotesPost::new(thread.clone(), alice.clone(), "forged hybrid on notes"))
            .unwrap();
    hybrid["to"] = serde_json::json!("dev-a");
    js.publish(ants_proto::subject::notes(thread, alice), serde_json::to_vec(&hybrid).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
}

async fn assert_tldr_prompt(js: &async_nats::jetstream::Context, sent: &ants_proto::Envelope, first_seq: u64) {
    assert!(sent.text.contains("alice -> dev-a: fix the build"), "{}", sent.text);
    assert!(sent.text.contains("alice -> notes: note after message"), "{}", sent.text);
    assert!(sent.text.contains("alice -> #ops: post after note"), "{}", sent.text);
    assert!(!sent.text.contains("forged"), "{}", sent.text);
    assert!(sent.text.find("fix the build").unwrap() < sent.text.find("note after").unwrap());
    assert!(sent.text.find("note after").unwrap() < sent.text.find("post after").unwrap());
    let stored = js.get_stream(ants_proto::STREAM).await.unwrap().get_raw_message(first_seq).await.unwrap();
    let stored_at = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::from(stored.time));
    assert!(sent.text.contains(&stored_at.format("%Y-%m-%d %H:%M:%S").to_string()), "{}", sent.text);
    assert!(!sent.text.contains("2020-01-01"), "{}", sent.text);
}

async fn publish_tldr_wrong_replies(js: &async_nats::jetstream::Context, sent: &ants_proto::Envelope, first_seq: u64) {
    let wrong = "wrong-bot".parse().unwrap();
    let mut wrong_reply =
        ants_proto::Envelope::on_thread(sent.thread_id.clone(), wrong, sent.from.clone(), "wrong sender");
    wrong_reply.summary = Some(ants_proto::SummaryRequest { tokens: Some(99), ..sent.summary.clone().unwrap() });
    js.publish(wrong_reply.subject(), serde_json::to_vec(&wrong_reply).unwrap().into()).await.unwrap().await.unwrap();
    let mut mismatch = summary_reply(sent, "wrong request", 98);
    mismatch.summary.as_mut().unwrap().upto = ants_proto::LogSeq::of_stream(first_seq);
    js.publish(mismatch.subject(), serde_json::to_vec(&mismatch).unwrap().into()).await.unwrap().await.unwrap();
}

async fn assert_tldr_reuses_refreshes_and_refuses(
    port: u16,
    human: &std::path::Path,
    config: &std::path::Path,
    thread: &ants_proto::ThreadId,
    js: &async_nats::jetstream::Context,
    requests: &mut ants_daemon::bus::relayed::Heard,
) {
    let alice: ants_proto::UserId = "alice".parse().unwrap();
    let ant: ants_proto::UserId = "summary-bot".parse().unwrap();
    let kv = js.get_key_value(ants_proto::THREADS_BUCKET).await.unwrap();
    let stored: ants_proto::ThreadSummary =
        serde_json::from_slice(&kv.guarded_get(&ants_proto::summary_key(thread)).await.unwrap().unwrap()).unwrap();
    let reused = cli_config(port, human, config, &["thread", "tldr", thread.as_str(), "--json"]).await.unwrap();
    assert!(reused.status.success(), "{}", String::from_utf8_lossy(&reused.stderr));
    assert_eq!(serde_json::from_slice::<ants_proto::ThreadSummary>(&reused.stdout).unwrap(), stored);
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), requests.next()).await.is_err());

    let later =
        ants_proto::Envelope::on_thread(thread.clone(), alice.clone(), "dev-a".parse().unwrap(), "later message");
    let later_seq =
        js.publish(later.subject(), serde_json::to_vec(&later).unwrap().into()).await.unwrap().await.unwrap().sequence;
    let stale = cli_config(port, human, config, &["thread", "tldr", thread.as_str()]);
    let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
    assert_eq!(sent.summary.as_ref().unwrap().upto, ants_proto::LogSeq::of_stream(later_seq));
    assert!(sent.text.contains("later message"));
    let reply = summary_reply(&sent, "stale summary", 7);
    js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap();
    let stale = tokio::time::timeout(std::time::Duration::from_secs(15), stale).await.unwrap().unwrap();
    assert!(stale.status.success(), "{}", String::from_utf8_lossy(&stale.stderr));
    let stale: ants_proto::ThreadSummary = serde_json::from_slice(&stale.stdout).unwrap();
    assert_eq!(stale.text, "stale summary");

    let forced = cli_config(port, human, config, &["thread", "tldr", thread.as_str(), "--new"]);
    let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
    assert_eq!(sent.summary.as_ref().unwrap().upto, ants_proto::LogSeq::of_stream(later_seq));
    let concurrent = ants_proto::ThreadSummary { text: "concurrent summary".into(), ..stale.clone() };
    kv.put(&ants_proto::summary_key(thread), serde_json::to_vec(&concurrent).unwrap().into()).await.unwrap();
    let reply = summary_reply(&sent, "forced summary", 3);
    js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap();
    let forced = tokio::time::timeout(std::time::Duration::from_secs(15), forced).await.unwrap().unwrap();
    assert!(forced.status.success(), "{}", String::from_utf8_lossy(&forced.stderr));
    let forced: ants_proto::ThreadSummary = serde_json::from_slice(&forced.stdout).unwrap();
    assert_eq!(forced.text, "forced summary");
    assert_eq!(
        serde_json::from_slice::<ants_proto::ThreadSummary>(
            &kv.guarded_get(&ants_proto::summary_key(thread)).await.unwrap().unwrap()
        )
        .unwrap(),
        forced
    );

    let refused = cli_config(port, human, config, &["thread", "tldr", thread.as_str(), "--new"]);
    let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
    let reply = sent.reply(ant.clone(), "no summary", ants_proto::Role::Human).unwrap();
    let reply_seq =
        js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap().sequence;
    let refused = tokio::time::timeout(std::time::Duration::from_secs(15), refused).await.unwrap().unwrap();
    assert!(!refused.status.success());
    assert!(refused.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("answered with no summary"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let marker: ants_proto::ReadMarker = serde_json::from_slice(
        &js.get_key_value(ants_proto::READ_BUCKET).await.unwrap().guarded_get("alice").await.unwrap().unwrap(),
    )
    .unwrap();
    assert!(marker.is_read(ants_proto::LogSeq::of_stream(reply_seq)));
    assert_eq!(
        serde_json::from_slice::<ants_proto::ThreadSummary>(
            &kv.guarded_get(&ants_proto::summary_key(thread)).await.unwrap().unwrap()
        )
        .unwrap(),
        forced
    );
}

fn summary_reply(request: &ants_proto::Envelope, text: &str, tokens: u64) -> ants_proto::Envelope {
    let mut reply = request.reply(request.to.clone(), text, ants_proto::Role::Human).unwrap();
    reply.summary = Some(ants_proto::SummaryRequest { tokens: Some(tokens), ..request.summary.clone().unwrap() });
    reply
}

#[tokio::test]
async fn cli_tldr_refuses_a_forged_summary_subject_then_accepts_the_real_reply() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let server_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-tldr-forged");
    let human = dir.join("alice.creds");
    let service = dir.join("server.creds");
    let config = dir.join("config.toml");
    creds(&human, &jwt(&account, &key, "alice", false), &key);
    creds(&service, &jwt(&account, &server_key, "server", true), &server_key);
    std::fs::write(&config, "[cli]\nsummary_ant = 'summary-bot'\n").unwrap();
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    messaging_stores(&js).await;
    let service = Service::new(service_config(&account, &dir, &nats.url, &service)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let alice: ants_proto::UserId = "alice".parse().unwrap();
    let ant: ants_proto::UserId = "summary-bot".parse().unwrap();
    let thread = ants_proto::ThreadId::generate();
    let message = ants_proto::Envelope::on_thread(thread.clone(), alice.clone(), "dev-a".parse().unwrap(), "fix it");
    js.publish(message.subject(), serde_json::to_vec(&message).unwrap().into()).await.unwrap().await.unwrap();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::inbox(&ant, &alice)).await.unwrap();
    js.client().flush().await.unwrap();
    let kv = js.get_key_value(ants_proto::THREADS_BUCKET).await.unwrap();
    let mut command = cli_config(address.port(), &human, &config, &["thread", "tldr", thread.as_str()]);
    let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
    let forged = summary_reply(&sent, "forged summary", 99);
    let wrong = "wrong-bot".parse().unwrap();
    let wrong_subject = ants_proto::subject::inbox(&alice, &wrong);
    assert_ne!(wrong_subject, forged.subject());
    js.publish(wrong_subject.clone(), serde_json::to_vec(&forged).unwrap().into()).await.unwrap().await.unwrap();
    let forged_without_summary = sent.reply(ant.clone(), "forged without summary", ants_proto::Role::Human).unwrap();
    js.publish(wrong_subject, serde_json::to_vec(&forged_without_summary).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    js.publish(ants_proto::subject::approvals(&wrong), serde_json::to_vec(&forged).unwrap().into())
        .await
        .unwrap()
        .await
        .unwrap();
    let early = tokio::time::timeout(std::time::Duration::from_secs(1), &mut command).await;
    let stored_after_forgery = kv.guarded_get(&ants_proto::summary_key(&thread)).await.unwrap();
    let real = summary_reply(&sent, "real summary", 7);
    let real_seq =
        js.publish(real.subject(), serde_json::to_vec(&real).unwrap().into()).await.unwrap().await.unwrap().sequence;
    let ended_early = early.is_ok();
    let output = match early {
        Ok(output) => output.unwrap(),
        Err(_) => tokio::time::timeout(std::time::Duration::from_secs(15), command).await.unwrap().unwrap(),
    };
    assert!(stored_after_forgery.is_none(), "forged reply stored a summary");
    assert!(!ended_early, "forged reply ended the wait: {output:?}");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored: ants_proto::ThreadSummary = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!((stored.text.as_str(), &stored.by, stored.tokens), ("real summary", &ant, 7));
    assert_eq!(
        serde_json::from_slice::<ants_proto::ThreadSummary>(
            &kv.guarded_get(&ants_proto::summary_key(&thread)).await.unwrap().unwrap()
        )
        .unwrap(),
        stored
    );
    let marker: ants_proto::ReadMarker = serde_json::from_slice(
        &js.get_key_value(ants_proto::READ_BUCKET).await.unwrap().guarded_get("alice").await.unwrap().unwrap(),
    )
    .unwrap();
    assert!(marker.is_read(ants_proto::LogSeq::of_stream(real_seq)));
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_tldr_reuses_a_concurrent_creation_after_missing_or_deleted_summary() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let server_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-tldr-race");
    let human = dir.join("alice.creds");
    let service = dir.join("server.creds");
    let config = dir.join("config.toml");
    creds(&human, &jwt(&account, &key, "alice", false), &key);
    creds(&service, &jwt(&account, &server_key, "server", true), &server_key);
    std::fs::write(&config, "[cli]\nsummary_ant = 'summary-bot'\n").unwrap();
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    messaging_stores(&js).await;
    let service = Service::new(service_config(&account, &dir, &nats.url, &service)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let alice = "alice".parse().unwrap();
    let ant = "summary-bot".parse().unwrap();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::inbox(&ant, &alice)).await.unwrap();
    js.client().flush().await.unwrap();
    let kv = js.get_key_value(ants_proto::THREADS_BUCKET).await.unwrap();

    for deleted in [false, true] {
        let thread = ants_proto::ThreadId::generate();
        let message = ants_proto::Envelope::on_thread(thread.clone(), alice.clone(), "dev-a".parse().unwrap(), "work");
        let seq = js
            .publish(message.subject(), serde_json::to_vec(&message).unwrap().into())
            .await
            .unwrap()
            .await
            .unwrap()
            .sequence;
        let summary = ants_proto::ThreadSummary {
            thread_id: thread.clone(),
            text: "another writer".into(),
            by: ant.clone(),
            asker: alice.clone(),
            at: chrono::Utc::now(),
            upto: ants_proto::LogSeq::of_stream(seq),
            tokens: 11,
        };
        let path = format!("/v1/colonies/{}/threads/{thread}/summary", account.public_key());
        let jwt = jwt(&account, &key, "alice", false);
        if deleted {
            let prior = ants_proto::ThreadSummary { text: "deleted".into(), ..summary.clone() };
            let (status, headers) = summary_http(address, &jwt, &key, "PUT", &path, Some(&prior), None).await;
            assert!(status.is_success(), "{status}: {headers:?}");
            let (status, _) =
                summary_http(address, &jwt, &key, "DELETE", &path, None, headers.get("etag").map(String::as_str)).await;
            assert_eq!(status, hyper::StatusCode::NO_CONTENT);
        }
        let (status, headers) = summary_http(address, &jwt, &key, "GET", &path, None, None).await;
        assert_eq!(status, hyper::StatusCode::NOT_FOUND);
        let missing_rev = headers.get("etag").cloned();

        let command = cli_config(address.port(), &human, &config, &["thread", "tldr", thread.as_str()]);
        let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
        let sent: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
        assert_eq!(sent.summary.as_ref().unwrap().upto, summary.upto);
        let (status, headers) =
            summary_http(address, &jwt, &key, "PUT", &path, Some(&summary), missing_rev.as_deref()).await;
        assert!(status.is_success(), "{status}: {headers:?}");
        let stored_rev = headers.get("etag").unwrap().clone();
        let reply = summary_reply(&sent, "this request's later reply", 12);
        js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap();
        let output = tokio::time::timeout(std::time::Duration::from_secs(15), command).await.unwrap().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(serde_json::from_slice::<ants_proto::ThreadSummary>(&output.stdout).unwrap(), summary);
        assert_eq!(
            serde_json::from_slice::<ants_proto::ThreadSummary>(
                &kv.guarded_get(&ants_proto::summary_key(&thread)).await.unwrap().unwrap()
            )
            .unwrap(),
            summary
        );
        let (status, headers) = summary_http(address, &jwt, &key, "GET", &path, None, None).await;
        assert_eq!(status, hyper::StatusCode::OK);
        assert_eq!(headers.get("etag"), Some(&stored_rev));
        assert!(missing_rev.is_some(), "missing summary must expose its revision, including delete tombstones");
        if deleted {
            assert_ne!(missing_rev.as_deref(), Some("\"0\""));
        } else {
            assert_eq!(missing_rev.as_deref(), Some("\"0\""));
        }
    }
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn summary_http(
    address: std::net::SocketAddr,
    jwt: &str,
    key: &KeyPair,
    method: &str,
    path: &str,
    summary: Option<&ants_proto::ThreadSummary>,
    revision: Option<&str>,
) -> (hyper::StatusCode, std::collections::BTreeMap<String, String>) {
    use http_body_util::{BodyExt as _, Full};
    use hyper::{Request, body::Bytes, client::conn::http1};
    use hyper_util::rt::TokioIo;
    let body = summary.map_or_else(Vec::new, |summary| serde_json::to_vec(summary).unwrap());
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let nonce = uuid::Uuid::new_v4().to_string();
    let signature = data_encoding::BASE64URL_NOPAD
        .encode(&key.sign(&ants_proto::api::signing_bytes(method, path, &body, &timestamp, &nonce)).unwrap());
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Ants-Device {jwt}"))
        .header("x-ants-timestamp", timestamp)
        .header("x-ants-nonce", nonce)
        .header("x-ants-signature", signature);
    if method != "GET" {
        request = request.header("idempotency-key", uuid::Uuid::now_v7().to_string());
    }
    if let Some(revision) = revision {
        request = request.header("if-match", revision);
    }
    let request = request.body(Full::new(Bytes::from(body))).unwrap();
    let (mut sender, connection) =
        http1::handshake(TokioIo::new(tokio::net::TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(connection);
    let response = sender.send_request(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let headers =
        parts.headers.iter().map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned())).collect();
    let _ = body.collect().await.unwrap();
    connection.abort();
    (parts.status, headers)
}

fn cli_config(
    port: u16,
    creds: &std::path::Path,
    config: &std::path::Path,
    args: &[&str],
) -> tokio::task::JoinHandle<std::process::Output> {
    let (creds, config) = (creds.to_owned(), config.to_owned());
    let args = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
    tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .env("ANTS_CONFIG", config)
            .args(["--server", &format!("http://127.0.0.1:{port}"), "--creds", creds.to_str().unwrap()])
            .args(args)
            .output()
            .unwrap()
    })
}

async fn assert_notify_prefs(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let output = cli(address.port(), creds, &["notify", "snooze", "1h"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let kv = js.get_key_value(ants_proto::NOTIFY_BUCKET).await.unwrap();
    let stored = kv.guarded_get("alice").await.unwrap().unwrap();
    let prefs: ants_proto::NotifyPrefs = serde_json::from_slice(&stored).unwrap();
    assert!(prefs.snoozed_until.is_some_and(|until| until > chrono::Utc::now()));
    let output = cli(address.port(), creds, &["notify", "resume"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = kv.guarded_get("alice").await.unwrap().unwrap();
    assert!(serde_json::from_slice::<ants_proto::NotifyPrefs>(&stored).unwrap().snoozed_until.is_none());
    for duration in ["0s", "4000d"] {
        let invalid = cli(address.port(), creds, &["notify", "snooze", duration]).await;
        assert!(!invalid.status.success(), "{duration}");
        assert!(String::from_utf8_lossy(&invalid.stderr).contains("365d"));
    }
    assert!(
        serde_json::from_slice::<ants_proto::NotifyPrefs>(&kv.guarded_get("alice").await.unwrap().unwrap())
            .unwrap()
            .snoozed_until
            .is_none()
    );
    let output = cli(address.port(), creds, &["channel", "notify", "ops", "mentions"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = kv.guarded_get("alice").await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<ants_proto::NotifyPrefs>(&stored).unwrap().channels[&"ops".parse().unwrap()],
        ants_proto::ChannelNotify::Mentions
    );
}

async fn assert_spend_and_refusals(address: std::net::SocketAddr, creds: &std::path::Path) {
    let output = cli(address.port(), creds, &["spend", "--days", "2"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["items"].is_array());
    let invalid = cli(address.port(), creds, &["spend", "--days", "0"]).await;
    assert!(!invalid.status.success());
    let invalid = cli(address.port(), creds, &["notify", "snooze", "nonsense"]).await;
    assert!(!invalid.status.success());
    let id = uuid::Uuid::now_v7().to_string();
    let invalid = cli(address.port(), creds, &["tools", "approve", &id, "--rule"]).await;
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("no public route"));
}

async fn assert_digest(address: std::net::SocketAddr, creds: &std::path::Path, js: &async_nats::jetstream::Context) {
    let alice = "alice".parse().unwrap();
    let ant = "system-messenger".parse().unwrap();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::inbox(&ant, &alice)).await.unwrap();
    js.client().flush().await.unwrap();
    let creds = creds.to_owned();
    let command = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args([
                "--server",
                &format!("http://{address}"),
                "--creds",
                creds.to_str().unwrap(),
                "digest",
                "--since",
                "1h",
            ])
            .output()
            .unwrap()
    });
    let request = tokio::time::timeout(std::time::Duration::from_secs(10), requests.next()).await.unwrap().unwrap();
    let envelope: ants_proto::Envelope = serde_json::from_slice(&request.payload).unwrap();
    assert!(envelope.summary.is_some());
    assert_eq!(envelope.owner, Some(alice));
    assert!(!envelope.text.contains("\"thread_id\""));
    assert!(envelope.text.contains("hello"));
    let mut reply = envelope.reply(ant, "digest reply", ants_proto::Role::Ant).unwrap();
    reply.summary = Some(ants_proto::SummaryRequest { tokens: Some(12), ..envelope.summary.clone().unwrap() });
    js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap();
    let output = tokio::time::timeout(std::time::Duration::from_secs(15), command).await.unwrap().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let printed = String::from_utf8(output.stdout).unwrap();
    assert!(printed.contains("digest reply") && printed.contains("12 tokens"), "{printed}");
}

#[tokio::test]
async fn cli_digest_orders_all_search_pages_and_uses_the_latest_sequence() {
    let dir = ants_test_support::scratch_dir("cli-digest-pages");
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let path = dir.join("alice.creds");
    creds(&path, &jwt(&account, &key, "alice", false), &key);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let fake = tokio::spawn(async move {
        let row = |seq, text: &str| json!({"seq":seq,"thread_id":"thread","from":"worker","to":"alice","sent_at":"2026-12-23T00:00:00Z","text":text});
        let newer = json!({"items":[row(2000, "middle"), row(2001, "newest")], "next_cursor":"older"});
        let older = json!({"items":[row(999, "oldest"), row(1000, "older")]});
        let newest = registration_exchange(&listener, 200, &newer.to_string()).await;
        let old = registration_exchange(&listener, 200, &older.to_string()).await;
        let sent =
            registration_exchange(&listener, 503, r#"{"code":"unavailable","status":503,"title":"unavailable"}"#).await;
        (newest.0, old.0, sent.2)
    });
    let output = cli(port, &path, &["digest", "--since", "2h"]).await;
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("HTTP 503"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (newest, old, body) = fake.await.unwrap();
    assert!(newest.contains("limit=1000&since=2h"));
    assert!(old.contains("cursor=older"));
    let envelope: ants_proto::Envelope = serde_json::from_slice(&body).unwrap();
    assert_eq!(envelope.summary.unwrap().upto, ants_proto::LogSeq::of_stream(2001));
    assert!(envelope.text.find("oldest").unwrap() < envelope.text.find("older").unwrap());
    assert!(envelope.text.find("older").unwrap() < envelope.text.find("middle").unwrap());
    assert!(envelope.text.find("middle").unwrap() < envelope.text.find("newest").unwrap());
    ants_test_support::remove_scratch(&dir);
}

async fn assert_spend_digest_admin(
    address: std::net::SocketAddr,
    dir: &std::path::Path,
    account: &KeyPair,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    assert_spend_and_refusals(address, creds).await;
    assert_digest(address, creds, js).await;
    assert_admin_orders(address, dir, account, creds, js).await;
}

async fn assert_admin_orders(
    address: std::net::SocketAddr,
    dir: &std::path::Path,
    account: &KeyPair,
    human: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let admin = KeyPair::new_user();
    let path = dir.join("admin.creds");
    creds(&path, &jwt_admin(account, &admin, "alice", false, true), &admin);
    let refused = cli(address.port(), human, &["ant", "pause", "dev-a", "--machine", "mini", "--no-wait"]).await;
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("forbidden"));
    let order = cli(address.port(), &path, &["ant", "pause", "dev-a", "--machine", "mini", "--no-wait"]).await;
    assert!(order.status.success(), "{}", String::from_utf8_lossy(&order.stderr));
    let outcome: ants_proto::AdminOutcome = serde_json::from_slice(&order.stdout).unwrap();
    assert_eq!(outcome.state, ants_proto::OrderState::Pending);
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject(&ants_proto::subject::admin_order(
            &"mini".parse().unwrap(),
            &"dev-a".parse().unwrap(),
        ))
        .await
        .unwrap();
    let stored: ants_proto::AdminOrder = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(stored.id, outcome.id);
    assert!(matches!(stored.op, ants_proto::AdminOp::Pause));
    let read = cli(address.port(), &path, &["ant", "orders", "dev-a", &outcome.id.to_string()]).await;
    assert!(read.status.success(), "{}", String::from_utf8_lossy(&read.stderr));
    let read: ants_proto::AdminOutcome = serde_json::from_slice(&read.stdout).unwrap();
    assert_eq!(read.id, outcome.id);
    let list = cli(address.port(), &path, &["ant", "orders", "dev-a", "--json"]).await;
    assert!(list.status.success(), "{}", String::from_utf8_lossy(&list.stderr));
    let listed: ants_proto::AdminOrderItem = serde_json::from_slice(&list.stdout).unwrap();
    assert_eq!(listed.id, outcome.id);
    assert_eq!(listed.state, ants_proto::OrderState::Pending);
    assert_admin_writes(address, &path, human, js).await;
}

async fn assert_admin_writes(
    address: std::net::SocketAddr,
    admin: &std::path::Path,
    human: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    use ants_proto::AdminOp;
    let ant: ants_proto::UserId = "cli-admin".parse().unwrap();
    let machine = "mini".parse().unwrap();
    let run = "018f3d80-0000-7000-8000-000000000001".parse().unwrap();
    let mut record = trail_record();
    record.run = run;
    record.conductor = ant.clone();
    record.limits.turns = 123;
    js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET)
        .await
        .unwrap()
        .put(record.key(), serde_json::to_vec(&record).unwrap().into())
        .await
        .unwrap();
    let mut orders =
        ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::admin_order(&machine, &ant))
            .await
            .unwrap();
    js.client().flush().await.unwrap();
    for (args, expected) in [
        (vec!["resume"], "resume"),
        (vec!["restart", "--now"], "restart"),
        (vec!["add", "--on", "mini", "--harness", "claude"], "add"),
        (vec!["clone", "cli-clone", "--model", "one"], "clone"),
        (vec!["move", "--to", "other", "--check", "--ignore-missing"], "move"),
        (vec!["retire"], "retire"),
        (vec!["mcp", "--sign-in", "github", "--callback", "http://127.0.0.1"], "mcp_sign_in"),
        (vec!["stop-trail", "run"], "stop_trail"),
        (vec!["resume-trail", "run", "--steps", "11"], "resume_trail"),
    ] {
        let mut command = vec!["ant", args[0], "cli-admin", "--no-wait"];
        if args[0] != "add" {
            command.extend(["--machine", "mini"]);
        }
        command.extend(&args[1..]);
        if matches!(args[0], "stop-trail" | "resume-trail") {
            let run = command.iter().position(|arg| *arg == "run").unwrap();
            command[run] = "018f3d80-0000-7000-8000-000000000001";
        }
        let denied = cli(address.port(), human, &command).await;
        assert!(!denied.status.success(), "{command:?}");
        assert!(String::from_utf8_lossy(&denied.stderr).contains("forbidden"), "{command:?}");
        let output = cli(address.port(), admin, &command).await;
        assert!(output.status.success(), "{command:?}: {}", String::from_utf8_lossy(&output.stderr));
        let outcome: ants_proto::AdminOutcome = serde_json::from_slice(&output.stdout).unwrap();
        let order = tokio::time::timeout(std::time::Duration::from_secs(5), orders.next()).await.unwrap().unwrap();
        let stored: ants_proto::AdminOrder = serde_json::from_slice(&order.payload).unwrap();
        assert_eq!(stored.id, outcome.id);
        assert_eq!(stored.op.kind(), expected);
        match &stored.op {
            AdminOp::Restart { now } => assert!(*now),
            AdminOp::Add { settings, .. } => assert_eq!(settings["harness"], "claude"),
            AdminOp::Clone { new, settings } => {
                assert_eq!(new.as_str(), "cli-clone");
                assert_eq!(settings["model"], "one");
            }
            AdminOp::Move { to, check, ignore_missing, .. } => {
                assert_eq!(to.as_str(), "other");
                assert!(*check && *ignore_missing);
            }
            AdminOp::McpSignIn { server, callback } => {
                assert_eq!(server, "github");
                assert_eq!(callback.as_deref(), Some("http://127.0.0.1"));
            }
            AdminOp::ResumeTrail { limits, .. } => {
                let limits = limits.unwrap();
                assert_eq!(limits.steps, 11);
                assert_eq!(limits.turns, 123);
            }
            _ => {}
        }
    }
    drop(orders);
    assert_move_reuse(address, admin, human, js).await;
    assert_admin_set_and_refusal(address, admin, human, js).await;
}

async fn assert_move_reuse(
    address: std::net::SocketAddr,
    admin: &std::path::Path,
    human: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    use ants_proto::{AdminOp, AdminOrder, AdminOutcome};
    let text = std::fs::read_to_string(admin).unwrap();
    let jwt = text.lines().nth(1).unwrap().to_owned();
    let key = nkeys::KeyPair::from_seed(text.lines().nth(5).unwrap()).unwrap();
    let ant = "cli-move-reuse".parse().unwrap();
    let source = "mini".parse().unwrap();
    let target = "other".parse().unwrap();
    let op = AdminOp::Move { to: target, settings: serde_json::Map::new(), check: false, ignore_missing: false };
    let mut order = AdminOrder::new("alice".parse().unwrap(), source, ant, op, jwt);
    order.signature = data_encoding::BASE64URL_NOPAD.encode(&key.sign(&order.signed()).unwrap());
    let target = match &order.op {
        AdminOp::Move { to, .. } => to,
        _ => unreachable!(),
    };
    let subject = ants_proto::subject::admin_order(target, &order.ant);
    let message = async_nats::jetstream::message::PublishMessage::build()
        .payload(serde_json::to_vec(&order).unwrap().into())
        .message_id(order.message_id(&subject));
    js.send_publish(subject, message).await.unwrap().await.unwrap();
    let command = ["ant", "move", "cli-move-reuse", "--machine", "mini", "--to", "other", "--wait", "0s"];
    let output = cli(address.port(), human, &command).await;
    assert!(!output.status.success());
    let output = cli(address.port(), admin, &command).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let answer: AdminOutcome = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer.id, order.id);
    let output = cli(address.port(), admin, &command).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<AdminOutcome>(&output.stdout).unwrap().id, order.id);
    for machine in [&order.machine, target] {
        let subject = ants_proto::subject::admin_order(machine, &order.ant);
        let stored =
            js.get_stream(ants_proto::STREAM).await.unwrap().get_last_raw_message_by_subject(&subject).await.unwrap();
        assert_eq!(serde_json::from_slice::<AdminOrder>(&stored.payload).unwrap(), order);
    }
    for different in [
        vec!["--machine", "different"],
        vec!["--to", "different"],
        vec!["--check"],
        vec!["--ignore-missing"],
        vec!["--model", "one"],
    ] {
        let mut args = vec!["ant", "move", "cli-move-reuse", "--machine", "mini", "--to", "other", "--no-wait"];
        if different[0] == "--machine" || different[0] == "--to" {
            let at = args.iter().position(|v| *v == different[0]).unwrap();
            args[at + 1] = different[1];
        } else {
            args.extend(&different);
        }
        let output = cli(address.port(), admin, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_ne!(serde_json::from_slice::<AdminOutcome>(&output.stdout).unwrap().id, order.id);
    }
    let output = cli(
        address.port(),
        admin,
        &["ant", "move", "cli-move-other", "--machine", "mini", "--to", "other", "--no-wait"],
    )
    .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_ne!(serde_json::from_slice::<AdminOutcome>(&output.stdout).unwrap().id, order.id);
    let output =
        cli(address.port(), admin, &["ant", "pause", "cli-move-reuse", "--machine", "mini", "--no-wait"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_ne!(serde_json::from_slice::<AdminOutcome>(&output.stdout).unwrap().id, order.id);
    let kv = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    for machine in [&order.machine, target] {
        let mut outcome = AdminOutcome::of(&order, ants_proto::OrderState::Applied, None, None);
        outcome.machine = machine.clone();
        kv.put(outcome.key(), serde_json::to_vec(&outcome).unwrap().into()).await.unwrap();
    }
    let output = cli(
        address.port(),
        admin,
        &["ant", "move", "cli-move-reuse", "--machine", "mini", "--to", "other", "--no-wait"],
    )
    .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_ne!(serde_json::from_slice::<AdminOutcome>(&output.stdout).unwrap().id, order.id);
}

async fn assert_admin_set_and_refusal(
    address: std::net::SocketAddr,
    admin: &std::path::Path,
    human: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    use ants_proto::AdminOp;
    let ant: ants_proto::UserId = "cli-admin".parse().unwrap();
    let machine = "mini".parse().unwrap();
    let mut orders =
        ants_daemon::bus::relayed::subscribe(&js.client(), ants_proto::subject::admin_order(&machine, &ant))
            .await
            .unwrap();
    js.client().flush().await.unwrap();
    let mut command = vec!["ant", "set", "cli-admin", "--machine", "mini", "model=one", "--no-wait"];
    let denied = cli(address.port(), human, &command).await;
    assert!(!denied.status.success());
    let client = js.client();
    let kv = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    let reader = tokio::spawn(async move {
        let order = orders.next().await.unwrap();
        let order: ants_proto::AdminOrder = serde_json::from_slice(&order.payload).unwrap();
        assert!(matches!(order.op, AdminOp::ReadSettings));
        let outcome = ants_proto::AdminOutcome::of(
            &order,
            ants_proto::OrderState::Applied,
            None,
            Some(serde_json::to_value(ants_proto::Settings::default()).unwrap()),
        );
        kv.put(outcome.key(), serde_json::to_vec(&outcome).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
        let order = orders.next().await.unwrap();
        let order: ants_proto::AdminOrder = serde_json::from_slice(&order.payload).unwrap();
        assert!(matches!(order.op, AdminOp::Set { .. }));
        order
    });
    let output = cli(address.port(), admin, &command).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = tokio::time::timeout(std::time::Duration::from_secs(5), reader).await.unwrap().unwrap();
    assert!(matches!(stored.op, AdminOp::Set { changes } if changes.len() == 1));
    command = vec!["ant", "pause", "cli-admin", "--machine", "mini", "--wait", "3s"];
    let subject = ants_proto::subject::admin_order(&machine, &ant);
    let mut orders = ants_daemon::bus::relayed::subscribe(&js.client(), subject).await.unwrap();
    js.client().flush().await.unwrap();
    let kv = js.get_key_value(ants_proto::MACHINES_BUCKET).await.unwrap();
    let refusal = tokio::spawn(async move {
        let order = orders.next().await.unwrap();
        let order: ants_proto::AdminOrder = serde_json::from_slice(&order.payload).unwrap();
        let outcome = ants_proto::AdminOutcome::of(
            &order,
            ants_proto::OrderState::Refused,
            Some("deliberate refusal".to_owned()),
            None,
        );
        kv.put(outcome.key(), serde_json::to_vec(&outcome).unwrap().into()).await.unwrap();
    });
    let output = cli(address.port(), admin, &command).await;
    assert!(!output.status.success(), "{}", String::from_utf8_lossy(&output.stdout));
    assert!(String::from_utf8_lossy(&output.stderr).contains("deliberate refusal"));
    tokio::time::timeout(std::time::Duration::from_secs(5), refusal).await.unwrap().unwrap();
}

async fn assert_team_and_channel_writes(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let alice = ants_proto::HumanEntry::new("alice".parse().unwrap());
    js.get_key_value(ants_proto::HUMANS_BUCKET)
        .await
        .unwrap()
        .put("alice", serde_json::to_vec(&alice).unwrap().into())
        .await
        .unwrap();
    let identity = ants_proto::AntIdentity::new("dev-a".parse().unwrap(), "dev-a".to_owned(), chrono::Utc::now());
    for ant in ["dev-a", "dev-b", "dev-c", "dev-d"] {
        let identity = ants_proto::AntIdentity { ant: ant.parse().unwrap(), ..identity.clone() };
        js.get_key_value(ants_proto::IDENTITIES_BUCKET)
            .await
            .unwrap()
            .put(identity.key(), serde_json::to_vec(&identity).unwrap().into())
            .await
            .unwrap();
    }
    let output =
        cli(address.port(), creds, &["team", "create", "cli-team", "--lead", "dev-a", "--description", "CLI team"])
            .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let kv = js.get_key_value(ants_proto::TEAMS_BUCKET).await.unwrap();
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(directory.team(&"cli-team".parse().unwrap()).unwrap().description.as_deref(), Some("CLI team"));
    for args in [
        vec!["team", "set", "cli-team", "dev-a", "--description", "ignored"],
        vec!["team", "delete", "cli-team", "dev-a"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("does not accept extra positional arguments"));
        assert_eq!(kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap(), stored);
    }
    let output =
        cli(address.port(), creds, &["team", "create", "atomic-bad", "--member", "dev-b", "--member", "unknown-ant"])
            .await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unknown-ant"));
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert!(!directory.is_team(&"atomic-bad".parse().unwrap()));
    let output = cli(address.port(), creds, &["team", "create", "atomic-many", "--member", "dev-c", "dev-d"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(
        directory.team(&"atomic-many".parse().unwrap()).unwrap().members,
        ["dev-c".parse().unwrap(), "dev-d".parse().unwrap()]
    );
    let members = (0..32).map(|n| format!("member{n}")).collect::<Vec<_>>();
    let mut args = vec!["team", "create", "atomic-limit"];
    for member in &members {
        args.extend(["--member", member]);
    }
    let output = cli(address.port(), creds, &args).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("at most 31 members"));
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert!(!directory.is_team(&"atomic-limit".parse().unwrap()));
    assert_nested_team_writes(address, creds, &kv).await;
    let output = cli(address.port(), creds, &["ask", "@cli-team", "team routed"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    let message: ants_proto::Envelope = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(message.text, "team routed");
    assert_eq!(message.team.as_ref().map(ants_proto::UserId::as_str), Some("cli-team"));
    assert_channel_writes(address, creds, js).await;
    assert_team_owner_and_repair(address, creds, &kv).await;
}

async fn assert_channel_writes(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let output =
        cli(address.port(), creds, &["channel", "create", "cli-channel", "--description", "CLI channel"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let channels = js.get_key_value(ants_proto::CHANNELS_BUCKET).await.unwrap();
    let stored = channels.guarded_get("cli-channel").await.unwrap().unwrap();
    let channel: ants_proto::ChannelEntry = serde_json::from_slice(&stored).unwrap();
    assert_eq!(channel.description.as_deref(), Some("CLI channel"));
    for args in [
        vec!["channel", "create", "extra-channel", "dev-a", "dev-b"],
        vec!["channel", "set", "cli-channel", "dev-c", "--description", "ignored"],
        vec!["channel", "delete", "cli-channel", "dev-a"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        if args[1] == "delete" {
            assert!(stderr.contains("does not accept extra positional arguments"), "{stderr}");
        } else {
            assert!(stderr.contains("does not accept positional members; use --member"), "{stderr}");
        }
        assert!(channels.guarded_get("extra-channel").await.unwrap().is_none());
        assert_eq!(channels.guarded_get("cli-channel").await.unwrap().unwrap(), stored);
    }
    for args in [
        vec!["channel", "set", "cli-channel", "--owner", "dev-a", "--messenger", "dev-a"],
        vec!["channel", "add", "cli-channel", "@dev-b", "--member", "alice"],
        vec!["channel", "remove", "cli-channel", "dev-b"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    let stored = channels.guarded_get("cli-channel").await.unwrap().unwrap();
    let channel: ants_proto::ChannelEntry = serde_json::from_slice(&stored).unwrap();
    assert_eq!(channel.members, ["alice".parse().unwrap()]);
    assert_eq!(channel.owner.as_ref().map(ants_proto::UserId::as_str), Some("dev-a"));
    assert_eq!(channel.messenger.as_ref().map(ants_proto::UserId::as_str), Some("dev-a"));
    for args in [
        vec!["channel", "set", "cli-channel", "--owner", "alice"],
        vec!["channel", "set", "cli-channel", "--messenger", "alice"],
        vec!["channel", "create", "cli-channel"],
        vec!["channel", "set", "cli-channel", "--owner", "dev-a", "--no-owner"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(!output.status.success(), "{}", String::from_utf8_lossy(&output.stdout));
    }
    assert_eq!(channels.guarded_get("cli-channel").await.unwrap().unwrap(), stored);
    for args in [
        vec!["channel", "set", "cli-channel", "--member", "dev-b,dev-c", "--default-messenger", "--no-owner"],
        vec!["channel", "set", "cli-channel", "--no-description"],
        vec!["channel", "delete", "cli-channel"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    assert!(channels.guarded_get("cli-channel").await.unwrap().is_none());
}

async fn assert_team_owner_and_repair(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    kv: &async_nats::jetstream::kv::Store,
) {
    let output = cli(address.port(), creds, &["team", "set", "cli-team", "--owner", "unknown-human"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unknown-human"));
    let output = cli(address.port(), creds, &["team", "set", "cli-team", "--owner", "alice"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(
        directory.team(&"cli-team".parse().unwrap()).unwrap().owner.as_ref().map(ants_proto::UserId::as_str),
        Some("alice")
    );
    let output = cli(address.port(), creds, &["team", "set", "cli-team", "--no-owner"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert!(directory.team(&"cli-team".parse().unwrap()).unwrap().owner.is_none());
    let output = cli(address.port(), creds, &["team", "create", "owned-team", "--owner", "alice"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let mut directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(
        directory.team(&"owned-team".parse().unwrap()).unwrap().owner.as_ref().map(ants_proto::UserId::as_str),
        Some("alice")
    );
    let output = cli(address.port(), creds, &["team", "repair"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let preview: ants_proto::TeamAdminOutcome = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        matches!(preview, ants_proto::TeamAdminOutcome::Repair { broken, applied: false, .. } if broken.is_empty())
    );
    let output = cli(address.port(), creds, &["team", "repair", "--apply"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    directory
        .teams
        .iter_mut()
        .find(|team| team.team.as_str() == "cli-team")
        .unwrap()
        .members
        .push("dev-a".parse().unwrap());
    kv.put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap().into()).await.unwrap();
    let broken = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let output = cli(address.port(), creds, &["team", "repair"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let preview: ants_proto::TeamAdminOutcome = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        matches!(preview, ants_proto::TeamAdminOutcome::Repair { broken, applied: false, .. } if !broken.is_empty())
    );
    assert_eq!(kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap(), broken);
    let output = cli(address.port(), creds, &["team", "repair", "--apply"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let repaired: ants_proto::TeamAdminOutcome = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        matches!(repaired, ants_proto::TeamAdminOutcome::Repair { broken, applied: true, .. } if !broken.is_empty())
    );
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert!(directory.check().is_ok());
}

async fn assert_nested_team_writes(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    kv: &async_nats::jetstream::kv::Store,
) {
    for args in [
        vec!["team", "create", "inner", "--member", "dev-b", "--lead", "dev-b"],
        vec!["team", "add", "cli-team", "inner"],
        vec!["team", "set", "inner", "--description", "inner only"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert_eq!(directory.team(&"cli-team".parse().unwrap()).unwrap().description.as_deref(), Some("CLI team"));
    assert_eq!(directory.team(&"inner".parse().unwrap()).unwrap().description.as_deref(), Some("inner only"));
    assert_eq!(directory.team(&"inner".parse().unwrap()).unwrap().members.len(), 1);
    for args in [
        vec!["team", "remove", "inner", "dev-b"],
        vec!["team", "add", "inner", "dev-b"],
        vec!["team", "delete", "inner"],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    let stored = kv.guarded_get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().unwrap();
    let directory: ants_proto::TeamDirectory = serde_json::from_slice(&stored).unwrap();
    assert!(directory.team(&"inner".parse().unwrap()).is_none());
    assert!(directory.team(&"cli-team".parse().unwrap()).is_some());
}

async fn assert_post_notes_attachments(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    thread: &ants_proto::ThreadId,
    source: &std::path::Path,
) {
    for args in [
        vec!["post", "ops", "with attachment", "--attach", source.to_str().unwrap()],
        vec!["notes", thread.as_str(), "with attachment", "--attach", source.to_str().unwrap()],
    ] {
        let output = cli(address.port(), creds, &args).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["attachments"].as_array().unwrap().len(), 1);
        let attachment = &value["attachments"][0];
        assert_eq!(attachment["name"], "attached.txt");
        let stored = js.get_stream(ants_proto::STREAM).await.unwrap();
        let message = if args[0] == "post" {
            stored
                .get_last_raw_message_by_subject(&ants_proto::subject::chan(
                    &"ops".parse().unwrap(),
                    &"alice".parse().unwrap(),
                ))
                .await
                .unwrap()
        } else {
            stored
                .get_last_raw_message_by_subject(&ants_proto::subject::notes(thread, &"alice".parse().unwrap()))
                .await
                .unwrap()
        };
        assert!(String::from_utf8_lossy(&message.payload).contains("attached.txt"));
    }
}

async fn recipient_stores(js: &async_nats::jetstream::Context) {
    let bob = ants_proto::HumanEntry::new("bob".parse().unwrap());
    js.get_key_value(ants_proto::HUMANS_BUCKET)
        .await
        .unwrap()
        .put("bob", serde_json::to_vec(&bob).unwrap().into())
        .await
        .unwrap();
    let teams = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TEAMS_BUCKET.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut directory = ants_proto::TeamDirectory::default();
    directory
        .create(
            ants_proto::Team::new("backend".parse().unwrap(), "dev-a".parse().unwrap(), "alice".parse().unwrap()),
            None,
        )
        .unwrap();
    directory.create(ants_proto::Team::unled("unled".parse().unwrap(), "alice".parse().unwrap()), None).unwrap();
    teams.put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap().into()).await.unwrap();
}

async fn assert_unanswered(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
) {
    let thread = ants_proto::ThreadId::generate();
    let question = ants_proto::Question {
        text: "continue?".into(),
        header: None,
        options: vec![
            ants_proto::QuestionOption { label: "yes".into(), description: None },
            ants_proto::QuestionOption { label: "no".into(), description: None },
        ],
        multi_select: false,
        free_text: false,
    };
    let envelope = ants_proto::Envelope::asking(thread, "dev-a".parse().unwrap(), "alice".parse().unwrap(), question);
    js.publish(envelope.subject(), serde_json::to_vec(&envelope).unwrap().into()).await.unwrap().await.unwrap();
    let read = || {
        let creds = creds.to_owned();
        tokio::task::spawn_blocking(move || {
            let output = Command::new(env!("CARGO_BIN_EXE_ants"))
                .args(["--server", &format!("http://{address}"), "--creds", creds.to_str().unwrap(), "questions"])
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            serde_json::from_slice::<ants_proto::api::Page<serde_json::Value>>(&output.stdout).unwrap()
        })
    };
    assert!(read().await.unwrap().items.iter().any(|item| item["id"] == envelope.id.to_string()));
    let answer =
        ants_proto::Envelope::answering(&envelope, "alice".parse().unwrap(), vec![ants_proto::Pick::Options(vec![1])])
            .unwrap();
    js.publish(answer.subject(), serde_json::to_vec(&answer).unwrap().into()).await.unwrap().await.unwrap();
    assert!(!read().await.unwrap().items.iter().any(|item| item["id"] == envelope.id.to_string()));
}

async fn send_timeout_proxy(
    proxy: tokio::net::TcpListener,
    address: std::net::SocketAddr,
    sent: tokio::sync::mpsc::UnboundedSender<(String, Vec<u8>)>,
) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let first = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut connections = tokio::task::JoinSet::new();
    loop {
        while let Some(result) = connections.try_join_next() {
            result.unwrap();
        }
        let (mut input, _) = proxy.accept().await.unwrap();
        let (sent, first) = (sent.clone(), first.clone());
        connections.spawn(async move {
            let mut output = tokio::net::TcpStream::connect(address).await.unwrap();
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                input.read_exact(&mut byte).await.unwrap();
                head.push(byte[0]);
            }
            let headers = String::from_utf8(head.clone()).unwrap();
            let header = |key: &str| {
                headers.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case(key).then(|| value.trim().to_owned())
                })
            };
            let length = header("content-length").map_or(0, |value| value.parse::<usize>().unwrap());
            let mut body = vec![0; length];
            input.read_exact(&mut body).await.unwrap();
            output.write_all(&head).await.unwrap();
            output.write_all(&body).await.unwrap();
            let message = headers.starts_with("POST ")
                && headers.lines().next().unwrap().split_whitespace().nth(1).unwrap().ends_with("/messages");
            if message {
                sent.send((header("idempotency-key").unwrap(), body)).unwrap();
            }
            if message && first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                let mut response = Vec::new();
                while !response.ends_with(b"\r\n\r\n") {
                    output.read_exact(&mut byte).await.unwrap();
                    response.push(byte[0]);
                }
                assert!(response.starts_with(b"HTTP/1.1 200"), "{}", String::from_utf8_lossy(&response));
                tokio::time::sleep(std::time::Duration::from_secs(6)).await;
            } else {
                let _ = tokio::io::copy_bidirectional(&mut input, &mut output).await;
            }
        });
    }
}

fn cli_ask(
    address: std::net::SocketAddr,
    creds: &std::path::Path,
    thread: &ants_proto::ThreadId,
) -> impl Fn() -> Command + use<> {
    let (file, thread_id) = (creds.to_owned(), thread.to_string());
    move || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ants"));
        command.args(["--server", &format!("http://{address}"), "--creds", file.to_str().unwrap(), "ask", "@dev-a"]);
        command.args(["--thread", &thread_id, "--wait", "--timeout", "1s", "--", "- item", "--wait"]);
        command
    }
}

async fn subject_count(js: &async_nats::jetstream::Context, subject: &str) -> usize {
    use ants_daemon::bus::relayed::{Gets, Got};
    let mut gets = Gets::open(js, ants_proto::STREAM, subject, ants_client::requests::Position::all()).await.unwrap();
    let mut count = 0;
    loop {
        match gets.next().await.unwrap() {
            Got::Stored(_) => count += 1,
            Got::More => {}
            Got::End => return count,
            Got::Relayed { .. } => panic!("unexpected relayed message"),
        }
    }
}

#[tokio::test]
async fn cli_wait_ignores_history_and_exits_unsuccessfully_without_a_new_reply() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let service_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-wait");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &key, "alice", false), &key);
    creds(&service_creds, &jwt(&account, &service_key, "server", true), &service_key);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    messaging_stores(&js).await;
    let service = Service::new(service_config(&account, &dir, &nats.url, &service_creds)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let thread = ants_proto::ThreadId::generate();
    let old =
        ants_proto::Envelope::on_thread(thread.clone(), "dev-a".parse().unwrap(), "alice".parse().unwrap(), "old");
    js.publish(old.subject(), serde_json::to_vec(&old).unwrap().into()).await.unwrap().await.unwrap();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = proxy.local_addr().unwrap();
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
    let proxy = tokio::spawn(send_timeout_proxy(proxy, address, sent_tx));
    let args = cli_ask(proxy_address, &user_creds, &thread);
    let command = args();
    let output = tokio::task::spawn_blocking(move || {
        let mut command = command;
        command.output().unwrap()
    })
    .await
    .unwrap();
    assert!(!output.status.success(), "{}", String::from_utf8_lossy(&output.stdout));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("old"), "{stdout}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("no reply on thread"), "{stdout}");
    let initial = sent_rx.recv().await.unwrap();
    let retry = sent_rx.recv().await.unwrap();
    assert_eq!(initial, retry);
    let stored = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(sent.text, "- item --wait");
    assert_eq!(subject_count(&js, "ants.inbox.dev-a.alice").await, 1);
    let command = args();
    let waiting = tokio::task::spawn_blocking(move || {
        let mut command = command;
        command.output().unwrap()
    });
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(20));
    let sent = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            interval.tick().await;
            let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
            if let Ok(stored) = stream.get_last_raw_message_by_subject("ants.inbox.dev-a.alice").await {
                let envelope: ants_proto::Envelope = serde_json::from_slice(&stored.payload).unwrap();
                if envelope.id != sent.id {
                    break envelope;
                }
            }
        }
    })
    .await
    .unwrap();
    let fresh =
        ants_proto::Envelope::on_thread(thread, "dev-a".parse().unwrap(), "alice".parse().unwrap(), "new reply");
    js.publish(fresh.subject(), serde_json::to_vec(&fresh).unwrap().into()).await.unwrap().await.unwrap();
    let output = waiting.await.unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("new reply") && !stdout.contains("old"), "{stdout}");
    assert_eq!(stdout.matches("new reply").count(), 1, "{stdout}");
    assert_ne!(initial.0, sent_rx.recv().await.unwrap().0);
    assert_ne!(sent.id, fresh.id);
    let kv = js.get_key_value(ants_proto::READ_BUCKET).await.unwrap();
    let marker = kv.guarded_get("alice").await.unwrap().unwrap();
    let marker: ants_proto::ReadMarker = serde_json::from_slice(&marker).unwrap();
    let fresh = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.alice.dev-a")
        .await
        .unwrap();
    assert!(marker.is_read(ants_proto::LogSeq::of_stream(fresh.sequence)));
    proxy.abort();
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

async fn task_stores(js: &async_nats::jetstream::Context) {
    for (bucket, history) in [
        (ants_proto::DEVICES_BUCKET, 2),
        (ants_proto::TASKS_BUCKET, 64),
        (ants_proto::BOARDS_BUCKET, 2),
        (ants_proto::TASK_QUEUE_BUCKET, 2),
        (ants_proto::TEAMS_BUCKET, 2),
        (ants_proto::IDENTITIES_BUCKET, 2),
        (ants_proto::HUMANS_BUCKET, 2),
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config { bucket: bucket.into(), history, ..Default::default() })
            .await
            .unwrap();
    }
    ants_daemon::bus::ensure_owners(js).await.unwrap();
    let board = ants_proto::Board {
        prefix: "demo".parse().unwrap(),
        title: "Demo".into(),
        description: None,
        team: "team".parse().unwrap(),
        owner: "alice".parse().unwrap(),
        created_by: "alice".parse().unwrap(),
        created_at: chrono::Utc::now(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    };
    js.get_key_value(ants_proto::BOARDS_BUCKET)
        .await
        .unwrap()
        .put("demo", serde_json::to_vec(&board).unwrap().into())
        .await
        .unwrap();
    js.get_key_value(ants_proto::TEAMS_BUCKET)
        .await
        .unwrap()
        .put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&ants_proto::TeamDirectory::default()).unwrap().into())
        .await
        .unwrap();
}

#[tokio::test]
async fn cli_board_writes_persist_and_refuse_in_a_real_service() {
    use ants_daemon::records::direct_kv::{DirectKv, Lookup};
    use ants_proto::{Board, HumanEntry, Team, TeamDirectory};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let human = KeyPair::new_user();
    let server = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-board-writes");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &human, "alice", false), &human);
    creds(&service_creds, &jwt(&account, &server, "server", true), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    task_stores(&js).await;
    let teams = DirectKv::whole(&js, None, ants_proto::TEAMS_BUCKET).await.unwrap();
    let mut team = Team::unled("team".parse().unwrap(), "alice".parse().unwrap());
    team.members = ["dev-a".parse().unwrap()].into();
    teams
        .put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&TeamDirectory { teams: vec![team] }).unwrap())
        .await
        .unwrap();
    let humans = DirectKv::whole(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    humans.put("alice", serde_json::to_vec(&HumanEntry::new("alice".parse().unwrap())).unwrap()).await.unwrap();
    let identities = DirectKv::whole(&js, None, ants_proto::IDENTITIES_BUCKET).await.unwrap();
    identities.put("dev-a", b"{}".to_vec()).await.unwrap();
    let port = ants_test_support::free_port();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        nats.url,
        service_creds.display()
    ))
    .unwrap();
    let running = tokio::spawn(async move { Service::new(config).unwrap().run().await.unwrap() });
    ants_test_support::eventually("board CLI service", async || {
        tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    })
    .await;
    let output = cli(
        port,
        &user_creds,
        &[
            "board",
            "create",
            "new",
            "--title",
            "New",
            "--team",
            "team",
            "--description",
            "before",
            "--review",
            "code=ant:dev-a",
        ],
    )
    .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let board: Board = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(board.title, "New");
    assert_eq!(board.owner.as_str(), "alice");
    assert_eq!(board.reviews[0].by, ants_proto::Assignee::Ant { ant: "dev-a".parse().unwrap() });
    let boards = DirectKv::whole(&js, None, ants_proto::BOARDS_BUCKET).await.unwrap();
    let (Lookup::Value(stored), _) = boards.lookup_last("new").await.unwrap() else { panic!("missing board") };
    assert_eq!(serde_json::from_slice::<Board>(&stored).unwrap(), board);
    let output = cli(port, &user_creds, &["board", "create", "new", "--title", "Duplicate", "--team", "team"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("conflict"));
    let output =
        cli(port, &user_creds, &["board", "set", "new", "--title", "Changed", "--no-description", "--no-reviews"])
            .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let board: Board = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(board.title, "Changed");
    assert!(board.description.is_none() && board.reviews.is_empty());
    let output = cli(port, &user_creds, &["board", "set", "new", "--team", "absent"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("refused"));
    let output = cli(port, &user_creds, &["board", "pause", "new"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let board: Board = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(board.paused.as_ref().unwrap().by.as_str(), "alice");
    let (Lookup::Value(stored), _) = boards.lookup_last("new").await.unwrap() else { panic!("missing board") };
    assert_eq!(serde_json::from_slice::<Board>(&stored).unwrap(), board);
    let output = cli(port, &user_creds, &["board", "pause", "new"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("conflict"));
    let output = cli(port, &user_creds, &["board", "resume", "new"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(serde_json::from_slice::<Board>(&output.stdout).unwrap().paused.is_none());
    let output = cli(port, &user_creds, &["board", "resume", "new"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("conflict"));
    running.abort();
    let _ = running.await;
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_task_create_and_change_persist_in_a_real_service() {
    use ants_proto::{TaskChange, TaskOutcome, TaskRecord};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let human = KeyPair::new_user();
    let server = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-tasks");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &human, "alice", false), &human);
    creds(&service_creds, &jwt(&account, &server, "server", true), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    task_stores(&js).await;
    let port = ants_test_support::free_port();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        nats.url,
        service_creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let running = tokio::spawn(async move { service.run().await.unwrap() });
    ants_test_support::eventually("service task listener", async || {
        tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    })
    .await;
    assert_unknown_board(port, &user_creds).await;
    let milestones = cli(port, &user_creds, &["milestone", "list", "--limit", "1"]).await;
    assert!(milestones.status.success(), "{}", String::from_utf8_lossy(&milestones.stderr));
    let invalid_limit = cli(port, &user_creds, &["milestone", "list", "--limit", "no"]).await;
    assert!(!invalid_limit.status.success());
    let doctor = cli(port, &dir.join("missing"), &["doctor", "--json"]).await;
    assert!(!doctor.status.success());
    assert!(String::from_utf8_lossy(&doctor.stdout).contains("\"check\":\"credentials\""));
    assert!(String::from_utf8_lossy(&doctor.stdout).contains("\"status\":\"fail\""));
    let doctor = cli(ants_test_support::free_port(), &user_creds, &["doctor", "--json"]).await;
    assert!(!doctor.status.success());
    assert!(String::from_utf8_lossy(&doctor.stdout).contains("\"check\":\"service\""));
    let config = dir.join("selected.toml");
    std::fs::write(&config, format!("[cli]\nserver = \"http://127.0.0.1:{port}\"\ncreds = \"{}\"\n[colonies.partial]\nserver = \"http://127.0.0.1:{port}\"\n", user_creds.display())).unwrap();
    for colony in ["undefined", "partial"] {
        let output = tokio::task::spawn_blocking({
            let config = config.clone();
            move || {
                Command::new(env!("CARGO_BIN_EXE_ants"))
                    .env("ANTS_CONFIG", config)
                    .args(["--colony", colony, "task", "list"])
                    .output()
                    .unwrap()
            }
        })
        .await
        .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains(colony));
    }
    let output =
        cli(port, &user_creds, &["task", "create", "--board", "demo", "--title", "first", "--kind", "bug"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let TaskOutcome::Applied { task, last: 1 } = serde_json::from_slice(&output.stdout).unwrap() else {
        panic!("{}", String::from_utf8_lossy(&output.stdout));
    };
    let id = task.clone();
    assert_task_kind(&js, &id, 1, ants_proto::TaskKind::Bug).await;
    assert_task_reads(port, &user_creds, &js, &id).await;
    let output =
        cli(port, &user_creds, &["task", "update", task.as_str(), "--title", "changed", "--kind", "review"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(matches!(serde_json::from_slice(&output.stdout).unwrap(), TaskOutcome::Applied { last: 2, .. }));
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(&js, None, ants_proto::TASKS_BUCKET).await.unwrap();
    let (ants_daemon::records::direct_kv::Lookup::Value(value), _) = kv.lookup_last(&id.key()).await.unwrap() else {
        panic!("missing task")
    };
    let stored = TaskRecord::read(&value, &id.key(), 2).unwrap();
    assert!(matches!(&stored.event.change, TaskChange::Edited { title: Some(title), .. } if title == "changed"));
    assert_eq!(stored.task.title, "changed");
    assert_eq!(stored.task.kind, ants_proto::TaskKind::Review);
    let output = cli(port, &user_creds, &["task", "update", task.as_str(), "--kind", "bug"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, &user_creds, &["task", "close", id.as_str(), "--reason", "done"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    for op in ["list", "ready"] {
        let output = cli(port, &user_creds, &["task", op]).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let page: ants_client::tasks::BoardTasks = serde_json::from_slice(&output.stdout).unwrap();
        assert!(page.tasks.is_empty(), "{op}: {page:?}");
    }
    assert_task_reply(&js, port, &user_creds, &id, stored).await;
    running.abort();
    let _ = running.await;
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_remaining_public_writes_persist_and_refuse_in_a_real_service() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let human = KeyPair::new_user();
    let server = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-remaining-public");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &human, "alice", false), &human);
    creds(&service_creds, &jwt(&account, &server, "server", true), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    task_stores(&js).await;
    for bucket in [
        ants_proto::TRAILS_BUCKET,
        ants_proto::TRAIL_MAP_BUCKET,
        ants_proto::TRAIL_TIPS_BUCKET,
        ants_proto::TRAIL_RATINGS_BUCKET,
        ants_proto::TRAIL_RUNS_BUCKET,
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 16,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let port = ants_test_support::free_port();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        nats.url,
        service_creds.display()
    ))
    .unwrap();
    let running = tokio::spawn(async move { Service::new(config).unwrap().run().await.unwrap() });
    ants_test_support::eventually("remaining public CLI service", async || {
        tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    })
    .await;
    let output = cli(port, &user_creds, &["task", "create", "--board", "demo", "--title", "first"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let ants_proto::TaskOutcome::Applied { task, .. } = serde_json::from_slice(&output.stdout).unwrap() else {
        panic!()
    };
    let output = cli(port, &user_creds, &["task", "update", task.as_str(), "--priority", "1", "--area", "cli"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, &user_creds, &["task", "show", task.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let shown: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(shown["task"]["priority"], 1);
    assert_eq!(shown["task"]["area"], "cli");
    let output = cli(port, &user_creds, &["board", "create", "new"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("give --title"));
    let output =
        cli(port, &user_creds, &["milestone", "create", "Release", "--board", "demo", "--release-version", "1.0"])
            .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let ants_proto::TaskOutcome::MilestoneApplied { milestone, .. } = serde_json::from_slice(&output.stdout).unwrap()
    else {
        panic!()
    };
    let output = cli(port, &user_creds, &["milestone", "scope-add", milestone.as_str(), task.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, &user_creds, &["milestone", "remove", milestone.as_str(), task.as_str(), "--preview"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stdout).contains("digest"));
    let output = cli(port, &user_creds, &["milestone", "scope-add", milestone.as_str(), "demo-missing"]).await;
    assert!(!output.status.success());
    assert_candidate_verification(port, &user_creds, &js, &milestone, &task).await;
    let output = cli(port, &user_creds, &["assistant", "set", "dev-a"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, &user_creds, &["assistant", "show", "--json"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["assistant"], "dev-a");
    let output = cli(port, &user_creds, &["assistant", "allow", "dev-a/execute:cargo test*", "--json"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, &user_creds, &["assistant", "confirm", "dev-a/00000000-0000-7000-8000-000000000001"]).await;
    assert!(!output.status.success());
    assert_remaining_trails(port, &user_creds, &js, &dir).await;
    running.abort();
    let _ = running.await;
    ants_test_support::remove_scratch(&dir);
}

async fn assert_candidate_verification(
    port: u16,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    milestone: &ants_proto::MilestoneId,
    task: &ants_proto::TaskId,
) {
    let output = cli(port, creds, &["task", "create", "--board", "demo", "--title", "second"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let ants_proto::TaskOutcome::Applied { task: second, .. } = serde_json::from_slice(&output.stdout).unwrap() else {
        panic!()
    };
    let output = cli(port, creds, &["milestone", "activate", milestone.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, creds, &["milestone", "freeze", milestone.as_str(), "--reason", "cut"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let commit = "a".repeat(40);
    for op in ["record", "verify"] {
        let mut command = vec!["milestone", "candidate", op, milestone.as_str(), "demo", "1.0", &commit];
        if op == "verify" {
            command.extend(["--task", task.as_str(), "--task", second.as_str()]);
        }
        let output = cli(port, creds, &command).await;
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    }
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, None, ants_proto::TASKS_BUCKET).await.unwrap();
    let (ants_daemon::records::direct_kv::Lookup::Value(record), rev) = kv.lookup_last(&milestone.key()).await.unwrap()
    else {
        panic!("missing milestone")
    };
    let record = ants_proto::MilestoneRecord::read(&record, milestone, rev).unwrap();
    let verified = &record.milestone.boards[&"demo".parse().unwrap()].candidate.as_ref().unwrap().verified;
    assert_eq!(verified.as_ref().unwrap().tasks, [task.clone(), second.clone()].into());
    let output = cli(
        port,
        creds,
        &[
            "milestone",
            "candidate",
            "verify",
            milestone.as_str(),
            "demo",
            "1.0",
            &commit,
            "--task",
            task.as_str(),
            "--task",
            task.as_str(),
        ],
    )
    .await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("a verification names each task once"));
}

async fn assert_remaining_trails(
    port: u16,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    dir: &std::path::Path,
) {
    let script = dir.join("sample.py");
    std::fs::write(
        &script,
        "meta = {\"name\": \"sample\", \"description\": \"sample\", \"phases\": [], \"waypoints\": {\"a\": {\"description\": \"a\"}, \"b\": {\"description\": \"b\"}}}\nasync def a(state):\n    return state\nasync def b(state):\n    return state\n",
    ).unwrap();
    let output = cli(port, creds, &["trail", "save", script.to_str().unwrap()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    std::fs::write(
        &script,
        "meta = {\"name\": \"other\", \"description\": \"other\", \"phases\": [], \"waypoints\": {\"b\": {\"description\": \"b\"}}}\nasync def b(state):\n    return state\n",
    ).unwrap();
    let output = cli(port, creds, &["trail", "save", script.to_str().unwrap()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, creds, &["trail", "show", "sample"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["name"], "sample");
    std::fs::write(&script, "invalid script !").unwrap();
    let output = cli(port, creds, &["trail", "save", script.to_str().unwrap()]).await;
    assert!(!output.status.success());
    let run = trail_record();
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    kv.put(run.key(), serde_json::to_vec(&run).unwrap().into()).await.unwrap();
    let entry = ants_proto::JournalEntry {
        call: 1,
        function: ants_proto::TrailFunction::Agent,
        args: json!({"prompt":"read"}),
        answer: ants_proto::CallAnswer::Ok(json!("done")),
    };
    kv.put(
        ants_proto::trail_call_key(&run.conductor, &run.run, entry.call),
        serde_json::to_vec(&entry).unwrap().into(),
    )
    .await
    .unwrap();
    let session = ants_proto::TrailSession {
        session: "opaque".into(),
        dump: None,
        pending: vec![],
        queued: vec![],
        anew: vec![],
        changes: vec![],
    };
    kv.put(ants_proto::trail_session_key(&run.conductor, &run.run), serde_json::to_vec(&session).unwrap().into())
        .await
        .unwrap();
    let thread = run.thread.to_string();
    let client = js.client();
    let mut requests =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::trail(&run.conductor)).await.unwrap();
    client.flush().await.unwrap();
    let output = cli(port, creds, &["trail", "run", "sample", "--ant", "dev-a", "--thread", &thread]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("--yes starts it without asking"));
    assert!(String::from_utf8_lossy(&output.stdout).contains("steps:      50"));
    let output = cli(port, creds, &["trail", "start", "sample", "--ant", "dev-a", "--json"]).await;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("steps:      50"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("--yes starts it without asking"));
    assert!(tokio::time::timeout(std::time::Duration::from_millis(100), requests.next()).await.is_err());
    let output = cli(port, creds, &["trail", "run", run.run.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["run"], run.run.as_str());
    let output = cli(port, creds, &["trail", "show", run.run.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let detail = serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap();
    assert_eq!(detail["run"], run.run.as_str());
    assert_eq!(detail["journal"], json!([entry]));
    assert_eq!(detail["pending"], json!([]));
    assert_eq!(detail["queued"], json!([]));
    assert!(detail.get("session").is_none());
    let run_id = run.run.clone();
    let relay = tokio::spawn(async move {
        let message = requests.next().await.unwrap();
        let request: ants_proto::TrailRequest = serde_json::from_slice(&message.payload).unwrap();
        assert!(matches!(&request.action, ants_proto::TrailAction::Start { thread, .. } if thread == &run.thread));
        let reply = request.answer(ants_proto::TrailOutcome::Started { run: run.run.clone() });
        client.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
    });
    let output =
        cli(port, creds, &["trail", "run", "sample", "--ant", "dev-a", "--yes", "--thread", &thread, "--json"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stderr).contains("steps:      50"));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        json!({"run": run_id, "conductor": "dev-a", "thread": thread})
    );
    relay.await.unwrap();
    assert_trail_map(port, creds).await;
    assert_trail_retirement(port, creds, js, &run_id).await;
    let output = cli(port, creds, &["trail", "rm", "sample"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, creds, &["trail", "show", "sample"]).await;
    assert!(!output.status.success());
}

async fn assert_trail_map(port: u16, creds: &std::path::Path) {
    let output = cli(port, creds, &["trail", "map"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, creds, &["trail", "map", "sample@a"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let listed = serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap();
    assert!(listed["items"].as_array().unwrap().is_empty());
    assert_eq!(listed["place"], json!({"trail":"sample","at":"a"}));
    assert_eq!(listed["description"], "a");
    assert_eq!(listed["tips"], json!([]));
    assert_eq!(listed["proposals"], json!([]));
    let edge =
        ants_proto::MapEdge { from: Some("sample@a".parse().unwrap()), outcome: None, to: "other@b".parse().unwrap() };
    let output = cli(port, creds, &["trail", "map", "pin", "sample@a", "other@b"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["id"], edge.id());
    let output = cli(port, creds, &["trail", "map", "sample@a"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let listed = serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap();
    assert_eq!(listed["items"][0]["id"], edge.id());
    let output = cli(port, creds, &["trail", "map", "ban", &edge.id()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["mark"]["mark"], "banned");
    let output = cli(port, creds, &["trail", "map", "unpin", "--edge", &edge.id()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, creds, &["trail", "map", "pin", "--from", "sample@a", "--to", "other@b"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["id"], edge.id());
    let outgoing =
        ants_proto::MapEdge { from: Some("other@b".parse().unwrap()), outcome: None, to: "sample@b".parse().unwrap() };
    let output = cli(port, creds, &["trail", "map", "pin", "other@b", "sample@b"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = cli(port, creds, &["trail", "map", "other@b"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let listed = serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap();
    assert_eq!(listed["items"][0]["id"], outgoing.id());
    assert_eq!(listed["description"], "b");
    let output = cli(port, creds, &["trail", "rm", "other"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    for args in [vec!["trail", "map", "other@b"], vec!["trail", "map", "--place", "other@b", "--json"]] {
        let output = cli(port, creds, &args).await;
        assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
        let listed = serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap();
        assert_eq!(listed["items"][0]["id"], outgoing.id());
        assert_eq!(listed["items"][0]["removed"], true);
        assert_eq!(listed["edges"][0]["id"], outgoing.id());
        assert!(listed.get("description").is_none());
        assert!(listed.get("tips").is_none());
        assert!(listed.get("proposals").is_none());
    }
}

async fn assert_trail_retirement(
    port: u16,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    run: &ants_proto::RunId,
) {
    let tip = ants_proto::TrailTip {
        trail: "sample".parse().unwrap(),
        id: "k3f7q2ab".parse().unwrap(),
        writer: "dev-a".parse().unwrap(),
        text: "test retirement".into(),
        tip_key: None,
        run: run.clone(),
        script: ants_proto::script_sha256("1"),
        written_at: chrono::Utc::now(),
        retired: None,
    };
    let tips = js.get_key_value(ants_proto::TRAIL_TIPS_BUCKET).await.unwrap();
    tips.put(tip.key(), serde_json::to_vec(&tip).unwrap().into()).await.unwrap();
    let output = cli(port, creds, &["trail", "tips", "sample", "--retire", "k3f7q2ab"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let retired = tips.guarded_get(&tip.retired_key()).await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<ants_proto::TipRetired>(&retired).unwrap().by.as_ref().unwrap().as_str(),
        "alice"
    );
    for id in ["k3f7q2ab", "k3f7q2ac"] {
        let output = cli(port, creds, &["trail", "tips", "sample", "--retire", id, "--writer", "dev-a"]).await;
        assert!(!output.status.success());
        let expected = if id == "k3f7q2ab" { "refused" } else { "service route not found" };
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

async fn assert_task_kind(
    js: &async_nats::jetstream::Context,
    id: &ants_proto::TaskId,
    rev: u64,
    kind: ants_proto::TaskKind,
) {
    let kv = ants_daemon::records::direct_kv::DirectKv::whole(js, None, ants_proto::TASKS_BUCKET).await.unwrap();
    let (ants_daemon::records::direct_kv::Lookup::Value(value), _) = kv.lookup_last(&id.key()).await.unwrap() else {
        panic!("missing task")
    };
    assert_eq!(ants_proto::TaskRecord::read(&value, &id.key(), rev).unwrap().task.kind, kind);
}

async fn assert_task_reads(
    port: u16,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    id: &ants_proto::TaskId,
) {
    assert_task_history(port, creds, id).await;
    assert_review_evidence(port, creds, js, id).await;
    assert_missing_task(port, creds).await;
}

async fn assert_missing_task(port: u16, creds: &std::path::Path) {
    let missing = cli(port, creds, &["task", "close", "demo-missing", "--reason", "done"]).await;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("no task demo-missing"));
}

async fn assert_unknown_board(port: u16, creds: &std::path::Path) {
    let unknown_board = cli(port, creds, &["board", "show", "missing"]).await;
    assert!(!unknown_board.status.success());
    assert!(String::from_utf8_lossy(&unknown_board.stderr).contains("not found"));
    let blockers = cli(port, creds, &["board", "blockers", "missing"]).await;
    assert!(blockers.status.success(), "{}", String::from_utf8_lossy(&blockers.stderr));
    let blockers: serde_json::Value = serde_json::from_slice(&blockers.stdout).unwrap();
    assert!(blockers["review_error"].as_str().unwrap().contains("board missing"));
    assert_eq!(blockers["unknown_detectors"][0]["kind"], "missing_review");
    assert_eq!(blockers["reviews"], serde_json::Value::Null);
}

#[tokio::test]
async fn cli_task_history_prints_stored_events_in_order_and_reports_a_missing_task() {
    use ants_proto::{TaskChange, TaskOutcome};
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let dir = ants_test_support::scratch_dir("cli-task-history");
    let account = KeyPair::new_account();
    let human = KeyPair::new_user();
    let server = KeyPair::new_user();
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &human, "alice", false), &human);
    creds(&service_creds, &jwt(&account, &server, "server", true), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    task_stores(&js).await;
    let port = ants_test_support::free_port();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        account.public_key(),
        dir.display(),
        nats.url,
        service_creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let running = tokio::spawn(async move { service.run().await.unwrap() });
    ants_test_support::eventually("service task listener", async || {
        tokio::net::TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    })
    .await;
    let created = cli(port, &user_creds, &["task", "create", "--board", "demo", "--title", "first"]).await;
    assert!(created.status.success(), "{}", String::from_utf8_lossy(&created.stderr));
    let TaskOutcome::Applied { task, .. } = serde_json::from_slice(&created.stdout).unwrap() else {
        panic!("{}", String::from_utf8_lossy(&created.stdout));
    };
    let updated = cli(port, &user_creds, &["task", "update", task.as_str(), "--title", "changed"]).await;
    assert!(updated.status.success(), "{}", String::from_utf8_lossy(&updated.stderr));
    let json = cli(port, &user_creds, &["task", "history", task.as_str(), "--json"]).await;
    assert!(json.status.success(), "{}", String::from_utf8_lossy(&json.stderr));
    let items = String::from_utf8(json.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<ants_proto::api::TaskHistoryItem>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(items.len(), 2);
    assert!(items[0].seq > 0 && items[0].seq < items[1].seq);
    assert!(matches!(&items[0].event.change, TaskChange::Created { draft } if draft.title == "first"));
    assert!(matches!(&items[1].event.change, TaskChange::Edited { title: Some(title), .. } if title == "changed"));
    assert!(items.iter().all(|item| item.event.task == task && item.event.by.as_str() == "alice"));
    let plain = cli(port, &user_creds, &["task", "history", task.as_str()]).await;
    assert!(plain.status.success(), "{}", String::from_utf8_lossy(&plain.stderr));
    let plain = String::from_utf8(plain.stdout).unwrap();
    let lines = plain.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 2);
    assert!(lines[0].starts_with(&format!("{:>6}  ", items[0].seq)));
    assert!(lines[1].starts_with(&format!("{:>6}  ", items[1].seq)));
    assert!(lines[0].contains("alice: created: first"), "{plain}");
    assert!(lines[1].contains("alice: edited"), "{plain}");
    for options in [vec!["task", "history", "demo-missing"], vec!["task", "history", "demo-missing", "--json"]] {
        let missing = cli(port, &user_creds, &options).await;
        assert!(!missing.status.success());
        assert!(missing.stdout.is_empty());
        assert!(String::from_utf8_lossy(&missing.stderr).contains("no task demo-missing"));
    }
    running.abort();
    let _ = running.await;
    ants_test_support::remove_scratch(&dir);
}

async fn assert_review_evidence(
    port: u16,
    creds: &std::path::Path,
    js: &async_nats::jetstream::Context,
    id: &ants_proto::TaskId,
) {
    for (args, primary) in [
        (vec!["task", "show", id.as_str()], "task"),
        (vec!["task", "why", id.as_str()], "status"),
        (vec!["board", "show", "demo"], "prefix"),
        (vec!["board", "blockers"], "reviews"),
        (vec!["board", "blockers", "demo"], "reviews"),
    ] {
        let output = cli(port, creds, &args).await;
        assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(value.get(primary).is_some(), "{args:?}: {value}");
        assert!(value["review_error"].as_str().unwrap().contains("unavailable"), "{args:?}: {value}");
        assert_eq!(value["unknown_detectors"][0]["kind"], "missing_review", "{args:?}: {value}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("could not be read"), "{args:?}");
    }
    let bucket =
        async_nats::jetstream::kv::Config { bucket: ants_proto::FORGE_CURSORS_BUCKET.into(), ..Default::default() };
    let evidence = js.create_key_value(bucket).await.unwrap();
    let record = json!({
        "assessment": {
            "key": {"task":id,"origin":"https://hub.example","account":"quang","repo":"ants","number":7,"head":"abcdef"},
            "disposition":"gap","reason":"missing_aspects","missing":[{"aspect":"code","reason":"private-reason"}],
            "lost_approval":null,"approval_only":null,"covered_at":null,"source":"private-source"
        },
        "episode":"episode-1","ended":false,"duration":ants_proto::REVIEW_BLOCKER_AFTER_NS+1,
        "last_sample":null,"last_server":null,"session":"private-session","task_cursor":1,"board_cursor":1,
        "task_revision":1,"board_revision":1,"child_revisions":{},"forge_revision":1,"aliases_revision":0,
        "watermark":null,"timer_evidence":{"private-timer":"x"},"receipts":{"private-receipt":"x"},
        "dispatch_obstacles":{"code":{"reason":"private-obstacle","inputs":"private-inputs"}}
    });
    evidence.put(format!("first_review.{}", id.key()), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    for (args, primary) in [
        (vec!["task", "show", id.as_str()], "task"),
        (vec!["task", "why", id.as_str()], "status"),
        (vec!["board", "show", "demo"], "prefix"),
        (vec!["board", "blockers"], "reviews"),
        (vec!["board", "blockers", "demo"], "reviews"),
    ] {
        let output = cli(port, creds, &args).await;
        assert!(output.status.success(), "{args:?}: {}", String::from_utf8_lossy(&output.stderr));
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(value.get(primary).is_some(), "{args:?}: {value}");
        assert!(value.get("review_error").is_none(), "{args:?}: {value}");
        assert_eq!(value["reviews"][0]["task"], id.as_str(), "{args:?}: {value}");
        assert_eq!(value["reviews"][0]["status"], "gap", "{args:?}: {value}");
        assert_eq!(value["reviews"][0]["verified_nanos"], ants_proto::REVIEW_BLOCKER_AFTER_NS + 1);
        assert_eq!(value["blockers"][0]["kind"], "missing_review", "{args:?}: {value}");
        assert_eq!(value["blockers"][0]["pull_request"], "https://hub.example/quang/ants#7");
        assert_eq!(value["blockers"][0]["head"], "abcdef");
        assert_eq!(value["blockers"][0]["owner"]["board"], "demo");
        assert!(value["unknown_detectors"].as_array().unwrap().is_empty(), "{args:?}: {value}");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("private-"), "{args:?}: {value}");
    }
}

async fn cli(port: u16, creds: &std::path::Path, args: &[&str]) -> std::process::Output {
    let creds = creds.to_owned();
    let args = args.iter().map(|arg| (*arg).to_owned()).collect::<Vec<_>>();
    tokio::task::spawn_blocking(move || {
        let mut command = if let Some(binary) = std::env::var_os("ANTS_E2E_CLI") {
            let binary = std::path::PathBuf::from(binary);
            let home = std::path::PathBuf::from(std::env::var_os("ANTS_E2E_HOME").unwrap());
            let mut command = Command::new(&binary);
            command.env_clear().env("HOME", &home).env("USERPROFILE", &home).env("PATH", binary.parent().unwrap());
            command
        } else {
            Command::new(env!("CARGO_BIN_EXE_ants"))
        };
        command
            .args(["--server", &format!("http://127.0.0.1:{port}"), "--creds", creds.to_str().unwrap()])
            .args(args)
            .output()
            .unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn cli_status_reports_503_and_timeout_without_stdout() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let account = KeyPair::new_account();
    let user = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-status-failure");
    let path = dir.join("alice.creds");
    creds(&path, &jwt(&account, &user, "alice", false), &user);
    for (status, timeout) in [(503, false), (0, true), (200, false)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let service = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(stream.read_u8().await.unwrap());
            }
            assert!(String::from_utf8_lossy(&headers).contains("/home/alice"));
            if timeout {
                let _ = stream.read_u8().await;
            } else {
                let (reason, content, body) = if status == 503 {
                    (
                        "Service Unavailable",
                        "application/problem+json",
                        r#"{"type":"about:blank","status":503,"title":"unavailable","code":"unavailable"}"#,
                    )
                } else {
                    ("OK", "application/json", r#"{"colony":"colony","human":"alice","items":[]}"#)
                };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: {content}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let output = cli(port, &path, &["status"]).await;
        if status == 200 {
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
                json!({"colony":"colony","human":"alice","items":[]})
            );
            service.abort();
            continue;
        }
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty(), "{}", String::from_utf8_lossy(&output.stdout));
        let stderr = String::from_utf8(output.stderr).unwrap();
        let cause = if timeout { "no answer in time" } else { "HTTP 503: unavailable" };
        assert!(stderr.contains(&format!("Error: Home is unavailable: {cause}")), "{stderr}");
        service.abort();
    }
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_rejects_extra_team_and_channel_words_before_loading_credentials() {
    let dir = ants_test_support::scratch_dir("cli-team-channel-words");
    let missing = dir.join("missing.creds");
    for args in [
        vec!["channel", "create", "probe", "dev-a", "dev-b"],
        vec!["channel", "set", "probe", "dev-a", "--description", "d"],
        vec!["channel", "delete", "probe", "dev-a"],
        vec!["team", "set", "probe", "dev-a", "--description", "d"],
        vec!["team", "delete", "probe", "dev-a"],
    ] {
        let output = cli(0, &missing, &args).await;
        assert!(!output.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(&format!("{} {} does not accept", args[0], args[1])), "{args:?}: {stderr}");
        assert!(!stderr.contains("missing.creds"), "{args:?}: {stderr}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_ant_orders_requests_bounded_pages_and_follows_the_cursor() {
    let dir = ants_test_support::scratch_dir("cli-orders-pages");
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let token = jwt(&account, &key, "alice", false);
    let user_creds = dir.join("alice.creds");
    creds(&user_creds, &token, &key);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "mini".parse().unwrap(),
        "worker".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        &token,
    );
    let first = ants_proto::AdminOrderItem::pending(order.clone(), order.machine.clone(), order.ant.clone());
    let mut second = first.clone();
    second.id = uuid::Uuid::from_u128(0x01900000_0000_7000_8000_000000000002);
    second.reason = Some("first\nsecond\u{1b}\u{202e}".into());
    let fake = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (items, next_cursor) in [(vec![first], Some("next+/=")), (vec![second], None)] {
            let body =
                serde_json::to_string(&ants_proto::api::Page { items, next_cursor: next_cursor.map(str::to_owned) })
                    .unwrap();
            requests.push(registration_exchange(&listener, 200, &body).await.0);
        }
        requests
    });
    let output = cli(port, &user_creds, &["ant", "orders", "worker", "--json"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let output = String::from_utf8(output.stdout).unwrap();
    assert!(!output.contains(['\u{1b}', '\u{202e}']));
    let rows = output
        .lines()
        .map(|line| serde_json::from_str::<ants_proto::AdminOrderItem>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].id, uuid::Uuid::from_u128(0x01900000_0000_7000_8000_000000000002));
    assert_eq!(rows[1].reason.as_deref(), Some("first\nsecond\u{1b}\u{202e}"));
    let requests = fake.await.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].contains("?limit=50 "), "{}", requests[0]);
    assert!(requests[1].contains("?limit=50&cursor=next%2B%2F%3D "), "{}", requests[1]);
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_ant_orders_refuses_a_cursor_cycle_without_repeating_history() {
    let dir = ants_test_support::scratch_dir("cli-orders-cycle");
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let token = jwt(&account, &key, "alice", false);
    let user_creds = dir.join("alice.creds");
    creds(&user_creds, &token, &key);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "mini".parse().unwrap(),
        "worker".parse().unwrap(),
        ants_proto::AdminOp::Pause,
        &token,
    );
    let item = ants_proto::AdminOrderItem::pending(order.clone(), order.machine.clone(), order.ant.clone());
    let (finished, mut finish) = tokio::sync::oneshot::channel();
    let fake = tokio::spawn(async move {
        for (index, cursor) in ["a", "b", "a"].into_iter().enumerate() {
            let items = if index == 0 { vec![item.clone()] } else { Vec::new() };
            let body =
                serde_json::to_string(&ants_proto::api::Page { items, next_cursor: Some(cursor.to_owned()) }).unwrap();
            registration_exchange(&listener, 200, &body).await;
        }
        tokio::select! {
            _ = &mut finish => {}
            _ = registration_exchange(&listener, 200, r#"{"items":[]}"#) => {}
        }
    });
    let output = cli(port, &user_creds, &["ant", "orders", "worker", "--json"]).await;
    let _ = finished.send(());
    fake.await.unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("admin order history repeated a cursor"));
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_ant_orders_uses_public_http_without_a_bus_and_keeps_json_rows() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let dir = ants_test_support::scratch_dir("cli-orders");
    let account = KeyPair::new_account();
    let server_key = KeyPair::new_user();
    let server_jwt = jwt(&account, &server_key, "server", true);
    let server_creds = dir.join("server.creds");
    creds(&server_creds, &server_jwt, &server_key);
    let service = Service::new(service_config(&account, &dir.join("state"), &nats.url, &server_creds)).unwrap();
    let listener = service.bind().await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let running = service.clone();
    let running = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let key = KeyPair::new_user();
    let token = jwt(&account, &key, "alice", false);
    let user_creds = dir.join("alice.creds");
    creds(&user_creds, &token, &key);
    let empty = cli(port, &user_creds, &["ant", "orders", "worker"]).await;
    assert!(empty.status.success(), "{}", String::from_utf8_lossy(&empty.stderr));
    assert_eq!(String::from_utf8_lossy(&empty.stdout).trim(), "no admin orders to worker");
    let empty = cli(port, &user_creds, &["ant", "orders", "worker", "--json"]).await;
    assert!(empty.status.success());
    assert!(empty.stdout.is_empty());
    let ant = "worker".parse().unwrap();
    let machine = "mini".parse().unwrap();
    let mut first =
        ants_proto::AdminOrder::new("alice".parse().unwrap(), machine, ant, ants_proto::AdminOp::Pause, &token);
    let mut ids = Vec::new();
    for n in 1..=51 {
        first.id = uuid::Uuid::from_u128(0x01900000_0000_7000_8000_000000000000 + n);
        first.signature = data_encoding::BASE64URL_NOPAD.encode(&key.sign(&first.signed()).unwrap());
        js.publish(first.subject(), serde_json::to_vec(&first).unwrap().into()).await.unwrap().await.unwrap();
        ids.push(first.id);
    }
    let mut stored = ants_proto::AdminOutcome::of(&first, ants_proto::OrderState::Applied, None, None);
    stored.id = ids[0];
    machines.put(&stored.key(), serde_json::to_vec(&stored).unwrap().into()).await.unwrap();
    let listed = cli(port, &user_creds, &["ant", "orders", "worker", "--json"]).await;
    assert!(listed.status.success(), "{}", String::from_utf8_lossy(&listed.stderr));
    let rows = String::from_utf8(listed.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), ids.len());
    assert_eq!(
        rows.iter().map(|row| row["id"].as_str().unwrap()).collect::<Vec<_>>(),
        ids.iter().map(uuid::Uuid::to_string).collect::<Vec<_>>()
    );
    assert_eq!(rows[0]["state"], "applied");
    assert_eq!(rows[1]["state"], "pending");
    assert!(rows[1].get("decided_at").is_none());
    let table = cli(port, &user_creds, &["ant", "orders", "worker"]).await;
    assert!(table.status.success(), "{}", String::from_utf8_lossy(&table.stderr));
    let table = String::from_utf8(table.stdout).unwrap();
    assert!(table.contains("SENT") && table.contains("STATE"));
    assert_eq!(table.lines().count(), ids.len() + 1);
    let denied_key = KeyPair::new_user();
    let denied_token = jwt_role(&account, &denied_key, "worker", "ant");
    let denied_creds = dir.join("ant-reader.creds");
    creds(&denied_creds, &denied_token, &denied_key);
    let denied = cli(port, &denied_creds, &["ant", "orders", "worker"]).await;
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("forbidden"));
    running.abort();
    let _ = running.await;
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_moves_and_avatar_mutations_use_the_real_public_routes() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let human = KeyPair::new_user();
    let server = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-avatar");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &human, "alice", false), &human);
    creds(&service_creds, &jwt(&account, &server, "server", true), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let identities = js.create_key_value(ants_daemon::hub::identities_config()).await.unwrap();
    let machines = js.create_key_value(ants_daemon::hub::machines_config()).await.unwrap();
    let ant = "dev-a".parse().unwrap();
    let record = ants_proto::AntIdentity::new(ant, "identity".into(), chrono::Utc::now());
    identities.put("dev-a", serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let order = ants_proto::AdminOrder::new(
        "alice".parse().unwrap(),
        "m1".parse().unwrap(),
        "dev-a".parse().unwrap(),
        ants_proto::AdminOp::Move {
            to: "m2".parse().unwrap(),
            settings: Default::default(),
            check: false,
            ignore_missing: false,
        },
        "credential",
    );
    let moves = ants_proto::Moves { moves: vec![ants_proto::MoveRecord::new(order.clone(), "m1".parse().unwrap())] };
    machines.put("m1.moves", serde_json::to_vec(&moves).unwrap().into()).await.unwrap();
    let service = Service::new(service_config(&account, &dir, &nats.url, &service_creds)).unwrap();
    let listener = service.bind().await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let running = tokio::spawn(async move { service.accept(listener).await.unwrap() });
    let output = cli(port, &user_creds, &["ant", "moves", "--json"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let page: ants_proto::api::Page<ants_proto::Move> = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].order, order.id);
    assert_eq!(page.items[0].source.as_ref().unwrap().step, ants_proto::MoveStep::Checking);
    let output = cli(
        port,
        &user_creds,
        &[
            "ant",
            "avatar",
            "dev-a",
            "--seed",
            "new",
            "--color",
            "BLUE",
            "--idempotency-key",
            "01940000-0000-7000-8000-000000000001",
        ],
    )
    .await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let changed: ants_proto::AntIdentity = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(changed.avatar.as_deref(), Some("new"));
    assert_eq!(changed.color.as_deref(), Some("blue"));
    let stored = identities.guarded_get("dev-a").await.unwrap().unwrap();
    assert_eq!(serde_json::from_slice::<ants_proto::AntIdentity>(&stored).unwrap(), changed);
    let output = cli(port, &user_creds, &["ant", "avatar", "dev-a", "--reset", "--auto-color"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let changed: ants_proto::AntIdentity = serde_json::from_slice(&output.stdout).unwrap();
    assert!(changed.avatar.is_none() && changed.color.is_none());
    let output = cli(port, &user_creds, &["ant", "avatar", "dev-a", "--color", "invalid"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid"));
    running.abort();
    let _ = running.await;
    ants_test_support::remove_scratch(&dir);
}

async fn registration_exchange(
    listener: &tokio::net::TcpListener,
    status: u16,
    body: &str,
) -> (String, String, Vec<u8>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut input = Vec::new();
    let mut byte = [0];
    while !input.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).await.unwrap();
        input.push(byte[0]);
    }
    let headers = String::from_utf8(input).unwrap();
    let header = |key: &str| {
        headers.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case(key).then(|| value.trim().to_owned())
        })
    };
    let length = header("content-length").map_or(0, |value| value.parse::<usize>().unwrap());
    let mut body_in = vec![0; length];
    socket.read_exact(&mut body_in).await.unwrap();
    let reason = if status == 200 { "OK" } else { "Service Unavailable" };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await.unwrap();
    (headers.lines().next().unwrap().to_owned(), header("idempotency-key").unwrap_or_default(), body_in)
}

#[tokio::test]
async fn cli_login_retries_transient_post_and_poll_without_changing_keys() {
    let dir = ants_test_support::scratch_dir("cli-login-retry");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let fake = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (status, body) in [
            (503, ""),
            (200, r#"{"id":"reg","state":"pending"}"#),
            (503, ""),
            (200, r#"{"id":"reg","state":"refused","reason":"done"}"#),
        ] {
            requests.push(registration_exchange(&listener, status, body).await);
        }
        requests
    });
    let config = dir.join("config.toml");
    let home = dir.join("home");
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .env("ANTS_CONFIG", config)
            .env("HOME", home)
            .args(["--server", &format!("http://{address}"), "login", "--name", "alice", "--account", "A"])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let requests = tokio::time::timeout(std::time::Duration::from_secs(10), fake).await.unwrap().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("registration reg: approval needed"));
    assert!(String::from_utf8_lossy(&output.stderr).contains("registration refused: done"));
    assert_eq!(requests[0].0, requests[1].0);
    assert!(!requests[0].1.is_empty());
    assert_eq!(requests[0].1, requests[1].1);
    assert_eq!(requests[0].2, requests[1].2);
    assert!(requests[2].0.contains("/registrations/reg"));
    assert_eq!(requests[2].0, requests[3].0);
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_login_checks_the_default_target_before_registering_or_storing_seeds() {
    let dir = ants_test_support::scratch_dir("cli-login-target");
    let home = dir.join("home");
    let target = home.join(".config/ants/auth/alice.creds");
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    let wrong = KeyPair::new_account();
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    creds(&target, &jwt(&wrong, &key, "alice", false), &key);
    let config = dir.join("config.toml");
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .env("ANTS_CONFIG", config)
            .env("HOME", home)
            .args([
                "--server",
                "http://127.0.0.1:1",
                "login",
                "--name",
                "alice",
                "--account",
                &account.public_key(),
                "--store-key",
            ])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("signed by another colony account"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(std::fs::read_to_string(target).unwrap().contains(&key.seed().unwrap()));
    ants_test_support::remove_scratch(&dir);
}

async fn assert_task_history(port: u16, creds: &std::path::Path, id: &ants_proto::TaskId) {
    let output = cli(port, creds, &["task", "show", id.as_str()]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let history: ants_client::tasks::TaskHistory = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!history.history_unavailable);
    assert_eq!(history.last, 1);
    assert!(
        matches!(&history.events[..], [(1, event)] if matches!(event.change, ants_proto::TaskChange::Created { .. }))
    );
}

async fn assert_task_reply(
    js: &async_nats::jetstream::Context,
    port: u16,
    user_creds: &std::path::Path,
    id: &ants_proto::TaskId,
    mut stored: ants_proto::TaskRecord,
) {
    use ants_proto::TaskChange;
    let thread = ants_proto::ThreadId::generate();
    let now = chrono::Utc::now();
    stored.task.state = ants_proto::TaskState::Waiting;
    stored.task.attempt = Some(ants_proto::Attempt {
        fence: 3,
        ant: "dev-a".parse().unwrap(),
        thread: thread.clone(),
        machine: "machine".parse().unwrap(),
        started_at: now,
        branch: None,
        ended: None,
        trails: ants_proto::AttemptTrails::Required,
        trail_runs: Vec::new(),
        no_trail: None,
    });
    stored.task.wait = Some(ants_proto::Wait {
        standing: Vec::new(),
        gaps: Vec::new(),
        told_blockers: Vec::new(),
        review_target: None,
        kind: ants_proto::WaitKind::Person,
        on: Some("bob".into()),
        deadline: now + chrono::Duration::hours(1),
        fence: 3,
        set_at: now,
        revision: None,
        fired: None,
    });
    stored.event.change = TaskChange::WaitSet {
        wait: ants_proto::WaitSpec {
            review_target: None,
            kind: ants_proto::WaitKind::Person,
            on: Some("bob".into()),
            deadline: now + chrono::Duration::hours(1),
        },
    };
    let kv = js.get_key_value(ants_proto::TASKS_BUCKET).await.unwrap();
    let rev = kv.put(id.key(), serde_json::to_vec(&stored).unwrap().into()).await.unwrap();
    let output = cli(port, user_creds, &["reply", id.as_str(), "--", "- item"]).await;
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("not waiting on this human"));
    stored.task.wait.as_mut().unwrap().on = Some("alice".into());
    stored.event.change = TaskChange::WaitSet {
        wait: ants_proto::WaitSpec {
            review_target: None,
            kind: ants_proto::WaitKind::Person,
            on: Some("alice".into()),
            deadline: now + chrono::Duration::hours(1),
        },
    };
    kv.update(id.key(), serde_json::to_vec(&stored).unwrap().into(), rev).await.unwrap();
    let output = cli(port, user_creds, &["reply", id.as_str(), "--", "- item"]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let message = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    let sent: ants_proto::Envelope = serde_json::from_slice(&message.payload).unwrap();
    assert_eq!(sent.to.as_str(), "dev-a");
    assert_eq!(sent.thread_id, thread);
    assert_eq!(sent.text, "- item");
}

struct FixtureProcess(std::process::Child);
impl Drop for FixtureProcess {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            self.0.kill().unwrap();
        }
        self.0.wait().unwrap();
    }
}

async fn fixture_wait_ready(label: &str, logs: &[&std::path::Path], ready: impl Fn() -> bool) {
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
    let ready = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            interval.tick().await;
            if ready() {
                return;
            }
        }
    })
    .await;
    if ready.is_err() {
        let logs = logs
            .iter()
            .map(|path| format!("{}:\n{}", path.display(), std::fs::read_to_string(path).unwrap_or_default()))
            .collect::<Vec<_>>()
            .join("\n");
        panic!("{label}: timed out\n{logs}");
    }
}

async fn fixture_command(command: &mut Command, logs: &[&std::path::Path]) -> std::process::Output {
    use std::io::{BufReader, Read as _};
    use std::process::Stdio;
    let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let stdout = std::thread::spawn(move || {
        let mut data = Vec::new();
        BufReader::new(stdout).read_to_end(&mut data).unwrap();
        data
    });
    let stderr = std::thread::spawn(move || {
        let mut data = Vec::new();
        BufReader::new(stderr).read_to_end(&mut data).unwrap();
        data
    });
    let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
    let wait = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            interval.tick().await;
            if let Some(status) = child.try_wait().unwrap() {
                return status;
            }
        }
    })
    .await;
    if wait.is_err() {
        child.kill().unwrap();
        child.wait().unwrap();
        let stdout = String::from_utf8_lossy(&stdout.join().unwrap()).into_owned();
        let stderr = String::from_utf8_lossy(&stderr.join().unwrap()).into_owned();
        let logs = logs
            .iter()
            .map(|path| format!("{}:\n{}", path.display(), std::fs::read_to_string(path).unwrap_or_default()))
            .collect::<Vec<_>>()
            .join("\n");
        panic!("{command:?}: timed out\nstdout: {stdout}\nstderr: {stderr}\n{logs}");
    }
    let status = wait.unwrap();
    std::process::Output { status, stdout: stdout.join().unwrap(), stderr: stderr.join().unwrap() }
}

async fn fixture_registrar(js: &async_nats::jetstream::Context, account: &KeyPair) -> tokio::task::JoinHandle<()> {
    let client = js.client();
    let mut registrations =
        ants_daemon::bus::relayed::subscribe(&client, ants_proto::subject::REGISTRATION_API).await.unwrap();
    js.client().flush().await.unwrap();
    let signer = KeyPair::from_seed(&account.seed().unwrap()).unwrap();
    tokio::spawn(async move {
        let message = registrations.next().await.unwrap();
        let call: ants_proto::api::RegistrationCall = serde_json::from_slice(&message.payload).unwrap();
        let ants_proto::api::RegistrationRequest::Native(native) = serde_json::from_slice(&call.body).unwrap() else {
            panic!("expected native registration")
        };
        let response = ants_proto::api::RegistrationResponse::json(200, json!({"id":"fixture","state":"pending"}));
        client.publish(message.reply.unwrap(), serde_json::to_vec(&response).unwrap().into()).await.unwrap();
        let message = registrations.next().await.unwrap();
        let key = KeyPair::from_public_key(&native.request.public_key).unwrap();
        let sender = nkeys::XKey::new();
        let recipient = nkeys::XKey::from_public_key(&native.request.reply_xkey).unwrap();
        let sealed = sender
            .seal(
                &serde_json::to_vec(&ants_proto::LoginAnswer::Signed { jwt: jwt(&signer, &key, "alice", false) })
                    .unwrap(),
                &recipient,
            )
            .unwrap();
        let reply = ants_proto::LoginReply {
            name: native.request.name,
            public_key: native.request.public_key,
            sender: sender.public_key(),
            sealed: data_encoding::BASE64URL_NOPAD.encode(&sealed),
        };
        let response =
            ants_proto::api::RegistrationResponse::json(200, json!({"id":"fixture","state":"native","reply":reply}));
        client.publish(message.reply.unwrap(), serde_json::to_vec(&response).unwrap().into()).await.unwrap();
        client.flush().await.unwrap();
    })
}

async fn fixture_watch(js: &async_nats::jetstream::Context, run: impl Fn(&[&str]) -> Command) {
    use std::io::{BufRead as _, BufReader};
    use std::process::Stdio;
    let record = trail_record();
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    kv.put(record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let mut watch = run(&["watch", "--scope", &format!("trail-run:{}", record.run), "--json"]);
    watch.stdout(Stdio::piped());
    let mut watch = FixtureProcess(watch.spawn().unwrap());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let stdout = watch.0.stdout.take().unwrap();
    let id = record.run.to_string();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains(&id) && tx.send(line).is_err() {
                break;
            }
        }
    });
    let initial = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv()).await.unwrap().unwrap();
    assert!(initial.contains(&record.run.to_string()));
    let progress = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        record.thread.clone(),
        ants_proto::StatusUpdate::Phase { run: record.run.clone(), phase: "live".into() },
    );
    kv.put(format!("server.progress.{}.phase", record.run), serde_json::to_vec(&progress).unwrap().into())
        .await
        .unwrap();
    let live = tokio::time::timeout(std::time::Duration::from_secs(10), rx.recv()).await.unwrap().unwrap();
    assert!(live.contains("live"), "{live}");
    drop(watch);
    reader.join().unwrap();
}

async fn fixture_operations(
    js: &async_nats::jetstream::Context,
    run: impl Fn(&[&str]) -> Command,
    port: u16,
    user_creds: &std::path::Path,
    logs: &[&std::path::Path],
) {
    let output = fixture_command(&mut run(&["ask", "@dev-a", "clean-home"]), logs).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let sent = js
        .get_stream(ants_proto::STREAM)
        .await
        .unwrap()
        .get_last_raw_message_by_subject("ants.inbox.dev-a.alice")
        .await
        .unwrap();
    let envelope: ants_proto::Envelope = serde_json::from_slice(&sent.payload).unwrap();
    assert_eq!(envelope.text, "clean-home");
    let reply = ants_proto::Envelope::on_thread(
        envelope.thread_id.clone(),
        "dev-a".parse().unwrap(),
        "alice".parse().unwrap(),
        "real reply",
    );
    js.publish(reply.subject(), serde_json::to_vec(&reply).unwrap().into()).await.unwrap().await.unwrap();
    let value = fixture_command(&mut run(&["inbox", "--peek"]), logs).await;
    assert!(value.status.success(), "{}", String::from_utf8_lossy(&value.stderr));
    assert!(String::from_utf8_lossy(&value.stdout).contains("real reply"));
    let value = fixture_command(&mut run(&["thread", "show", envelope.thread_id.as_str()]), logs).await;
    assert!(value.status.success(), "{}", String::from_utf8_lossy(&value.stderr));
    assert!(String::from_utf8_lossy(&value.stdout).contains("clean-home"));
    let value = fixture_command(&mut run(&["task", "create", "--board", "demo", "--title", "clean"]), logs).await;
    assert!(value.status.success(), "{}", String::from_utf8_lossy(&value.stderr));
    let ants_proto::TaskOutcome::Applied { task, .. } = serde_json::from_slice(&value.stdout).unwrap() else {
        panic!("task not applied")
    };
    let value = fixture_command(&mut run(&["task", "update", task.as_str(), "--title", "changed"]), logs).await;
    assert!(value.status.success(), "{}", String::from_utf8_lossy(&value.stderr));
    let kv = js.get_key_value(ants_proto::TASKS_BUCKET).await.unwrap();
    let raw = kv.guarded_get(&task.key()).await.unwrap().unwrap();
    let stored = ants_proto::TaskRecord::read(&raw, &task.key(), 2).unwrap();
    assert_eq!(stored.task.title, "changed");
    let output = fixture_command(&mut run(&["board", "show", "demo"]), logs).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stdout).contains("Demo"));
    let output = fixture_command(&mut run(&["milestone", "list"]), logs).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_task_reply(js, port, user_creds, &task, stored).await;
}

async fn fixture_service(js: &async_nats::jetstream::Context) {
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: ants_proto::STREAM_SUBJECTS.iter().map(|subject| (*subject).to_owned()).collect(),
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    task_stores(js).await;
    for bucket in [
        ants_proto::THREADS_BUCKET,
        ants_proto::READ_BUCKET,
        ants_proto::REACTIONS_BUCKET,
        ants_proto::TRAIL_RUNS_BUCKET,
        ants_proto::TRAILS_BUCKET,
        ants_proto::TRAIL_TIPS_BUCKET,
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
#[ignore = "the clean-home service fixture invokes this with its real binaries"]
async fn cli_only_clean_home_drives_real_operations() {
    use std::process::Stdio;
    let Some(nats) = ants_test_support::NatsServer::start() else { panic!("fixture needs nats-server") };
    let dir = ants_test_support::scratch_dir("cli-clean-home");
    let root = std::path::PathBuf::from(std::env::var_os("ANTS_E2E_HOME").expect("fixture home"));
    let cli = std::path::PathBuf::from(std::env::var_os("ANTS_E2E_CLI").expect("fixture CLI"));
    let node = std::path::PathBuf::from(std::env::var_os("ANTS_E2E_NODE").expect("fixture node"));
    let server = std::path::PathBuf::from(std::env::var_os("ANTS_E2E_SERVICE").expect("fixture service"));
    assert!(node.is_file() && server.is_file(), "fixture binaries are missing");
    assert_eq!(std::fs::read_dir(cli.parent().unwrap()).unwrap().count(), 1);
    let account = KeyPair::new_account();
    let service_key = KeyPair::new_user();
    let service_creds = dir.join("server.creds");
    creds(&service_creds, &jwt(&account, &service_key, "server", true), &service_key);
    let port = ants_test_support::free_port();
    let url = format!("http://127.0.0.1:{port}");
    let service_config = dir.join("server.toml");
    std::fs::write(&service_config, format!("[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"\n", account.public_key(), dir.join("state").display(), nats.url, service_creds.display())).unwrap();
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    fixture_service(&js).await;
    let log = dir.join("service.log");
    let file = std::fs::File::create(&log).unwrap();
    let mut service = FixtureProcess(
        Command::new(server)
            .args(["serve", "--config"])
            .arg(&service_config)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap(),
    );
    let node_log = dir.join("node.log");
    fixture_wait_ready("clean-home service", &[&log, &node_log], || {
        std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
    })
    .await;
    let node_config = dir.join("node.toml");
    let work = dir.join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(&node_config, format!("nats = \"{}\"\nhuman = \"alice\"\nprovider = \"none\"\nharness = \"copilot\"\nmessenger = false\n[[ant]]\nname = \"dev-a\"\nworkdir = \"{}\"\nworktrees = false\n", nats.url, work.display())).unwrap();
    let file = std::fs::File::create(&node_log).unwrap();
    let mut node = FixtureProcess(
        Command::new(node)
            .args(["daemon", "--config"])
            .arg(&node_config)
            .env("HOME", &dir)
            .env("USERPROFILE", &dir)
            .env("RUST_LOG", "info")
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap(),
    );
    fixture_wait_ready("clean-home daemon", &[&node_log, &log], || {
        std::fs::read_to_string(&node_log).unwrap().contains("serving inbox")
    })
    .await;
    let registrar = fixture_registrar(&js, &account).await;
    let user_creds = root.join("alice.creds");
    let run = |args: &[&str]| {
        let mut command = Command::new(&cli);
        command
            .env_clear()
            .env("HOME", &root)
            .env("USERPROFILE", &root)
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("PATH", cli.parent().unwrap())
            .args(["--server", &url, "--creds"])
            .arg(&user_creds)
            .args(args);
        command
    };
    let output = fixture_command(&mut run(&["login", "--name", "alice"]), &[&node_log, &log]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    registrar.await.unwrap();
    let output = fixture_command(&mut run(&["doctor", "--json"]), &[&node_log, &log]).await;
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"check\":\"session\",\"status\":\"ok\""));
    fixture_operations(&js, &run, port, &user_creds, &[&node_log, &log]).await;
    fixture_watch(&js, run).await;
    assert!(node.0.try_wait().unwrap().is_none());
    assert!(service.0.try_wait().unwrap().is_none());
    drop(service);
    drop(node);
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_watch_reconnects_to_a_real_service_with_its_scoped_cursor() {
    use std::io::{BufRead as _, BufReader};
    use std::process::Stdio;
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let account = KeyPair::new_account();
    let user = KeyPair::new_user();
    let service_key = KeyPair::new_user();
    let dir = ants_test_support::scratch_dir("cli-api-reconnect");
    let user_creds = dir.join("alice.creds");
    let service_creds = dir.join("server.creds");
    creds(&user_creds, &jwt(&account, &user, "alice", false), &user);
    creds(&service_creds, &jwt(&account, &service_key, "server", true), &service_key);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(async_nats::jetstream::stream::Config {
        name: ants_proto::STREAM.into(),
        subjects: vec!["ants.>".into()],
        allow_direct: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for bucket in
        [ants_proto::THREADS_BUCKET, ants_proto::READ_BUCKET, ants_proto::HUMANS_BUCKET, ants_proto::DEVICES_BUCKET]
    {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let service = Service::new(service_config(&account, &dir, &nats.url, &service_creds)).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = proxy.local_addr().unwrap();
    let (ready_tx, mut ready_rx) = tokio::sync::mpsc::unbounded_channel();
    let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
    let proxy = tokio::spawn(reconnect_proxy(proxy, address, ready_tx, drop_rx));
    let mut child = Command::new(env!("CARGO_BIN_EXE_ants"))
        .args([
            "--server",
            &format!("http://{proxy_address}"),
            "--creds",
            user_creds.to_str().unwrap(),
            "watch",
            "--scope",
            "home:alice",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (line_tx, mut line_rx) = tokio::sync::mpsc::unbounded_channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if line_tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let (index, cursor) =
        tokio::time::timeout(std::time::Duration::from_secs(10), ready_rx.recv()).await.unwrap().unwrap();
    assert_eq!((index, cursor), (0, None));
    let home = tokio::time::timeout(std::time::Duration::from_secs(10), line_rx.recv()).await.unwrap().unwrap();
    assert!(home.contains("alice"), "{home}");
    service.restore(&account.public_key()).unwrap();
    drop_tx.send(()).unwrap();
    let (index, cursor) =
        tokio::time::timeout(std::time::Duration::from_secs(10), ready_rx.recv()).await.unwrap().unwrap();
    assert_eq!(index, 1);
    assert!(cursor.is_some_and(|cursor| !cursor.is_empty()));
    let home = tokio::time::timeout(std::time::Duration::from_secs(10), line_rx.recv()).await.unwrap().unwrap();
    assert!(home.contains("alice"), "{home}");
    child.kill().unwrap();
    child.wait().unwrap();
    reader.join().unwrap();
    proxy.await.unwrap();
    listener.abort();
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn cli_reads_a_real_service_session_with_standard_device_credentials() {
    let account = KeyPair::new_account();
    let key = KeyPair::new_user();
    let directory = std::env::temp_dir().join(format!("ants-cli-api-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let service = Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"",
            account.public_key(),
            directory.display()
        ))
        .unwrap(),
    )
    .unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = service.clone();
    let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let device = uuid::Uuid::new_v4();
    let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap();
    let payload = json!({"iss":account.public_key(),"sub":key.public_key(),"name":"alice","iat":now,"nats":{"type":"user","tags":[format!("ants-device:{device}"),ants_proto::PERMISSIONS_VERSION.tag()],"version":2}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    let signature = data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap());
    let jwt = format!("{signed}.{signature}");
    let creds = directory.join("alice.creds");
    std::fs::write(&creds, format!("-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n", key.seed().unwrap())).unwrap();
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_ants"))
            .args(["--server", &format!("http://{address}"), "--creds", creds.to_str().unwrap(), "doctor"])
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("credentials: ok alice") && stdout.contains("session: ok alice"), "{stdout}");
    listener.abort();
    std::fs::remove_dir_all(directory).unwrap();
}
