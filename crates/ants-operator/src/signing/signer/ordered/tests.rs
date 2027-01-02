//! Tests of enrollment requests carrying an order: the signer signs for the machine an order names only, under no
//! team's name, and on a leaf's machine renews the uplink to carry the ant.

use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::profile::identity::Identity;
use ants_daemon::secrets::creds;
use ants_daemon::{bus, hub};
use ants_proto::{
    AdminOp, AdminOrder, EnrollHost, EnrollLeaf, EnrollReply, EnrollRequest, FILES_STREAM, INTAKE_STREAM, LINKS_BUCKET,
    Machine, OUTBOX_STREAM, Permissions, Role, STREAM, UserId, subject,
};
use ants_test_support::user as p;
use async_nats::jetstream::Context;
use async_nats::jetstream::stream::{Config, External, Source, SubjectTransform};
use futures::StreamExt as _;
use nkeys::KeyPair;
use serde_json::json;

use crate::auth::{self, Issue, Registered, issue_host};
use crate::credentials::issued::Kind;
use crate::node::members::{self, EnrollApprover};
use crate::node::outbox;
use crate::signing::signer::{Options, serve};
use crate::test_support::Server;

mod again;
mod moves;
mod unread;

/// Longer than the signer waits for a read of the hub.
const WAIT: Duration = Duration::from_secs(30);
/// How long a request the signer ignores goes unanswered before the test stops waiting.
const IGNORED: Duration = Duration::from_millis(1500);

/// `op` about `ant` on `machine`, signed with the credentials `creds` of `admin`.
fn order(admin: &str, creds: &Path, machine: &str, ant: &str, op: AdminOp) -> AdminOrder {
    let (jwt, key) = auth::read_creds(creds).unwrap();
    let mut order = AdminOrder::new(p(admin), machine.parse().unwrap(), p(ant), op, jwt);
    order.signature = auth::sign(&key, &order.signed()).unwrap();
    order
}

fn add() -> AdminOp {
    AdminOp::Add { settings: serde_json::Map::new(), assistant_of: None }
}

/// What the signer answers the enrollment request of `ant` for `key` carrying `order`, signed with the credentials
/// `creds`, asked again every 200ms until `wait` ends: none when it ignores the request.
async fn ask(
    client: &async_nats::Client,
    creds: &Path,
    ant: &str,
    key: &KeyPair,
    order: &AdminOrder,
    wait: Duration,
) -> Option<EnrollReply> {
    ask_full(client, creds, ant, key, order, Alongside::default(), wait).await
}

/// [`ask`], asking for the host credentials of the machine `host` names with its key too.
async fn ask_with(
    client: &async_nats::Client,
    creds: &Path,
    ant: &str,
    key: &KeyPair,
    order: &AdminOrder,
    host: Option<(&str, &KeyPair)>,
    wait: Duration,
) -> Option<EnrollReply> {
    ask_full(client, creds, ant, key, order, Alongside { host, ..Default::default() }, wait).await
}

/// [`ask`], the request carrying the uplink credentials `leaf` of the leaf node of the machine they name, signed with
/// their key too.
async fn ask_through(
    client: &async_nats::Client,
    creds: &Path,
    leaf: Option<(&str, &Path)>,
    ant: &str,
    key: &KeyPair,
    order: &AdminOrder,
    wait: Duration,
) -> Option<EnrollReply> {
    ask_full(client, creds, ant, key, order, Alongside { leaf, ..Default::default() }, wait).await
}

/// What an ask goes along with: through the leaf node `leaf`, a machine and its uplink credentials, and asking for
/// the host credentials `host`, a machine and its key, either as given.
#[derive(Clone, Copy, Default)]
struct Alongside<'a> {
    /// Publish once, without retrying when the deadline expires or the replies close.
    once: bool,
    leaf: Option<(&'a str, &'a Path)>,
    host: Option<(&'a str, &'a KeyPair)>,
}

/// [`ask`] with what goes `alongside` it.
async fn ask_full(
    client: &async_nats::Client,
    creds: &Path,
    ant: &str,
    key: &KeyPair,
    order: &AdminOrder,
    Alongside { leaf, host, once }: Alongside<'_>,
    wait: Duration,
) -> Option<EnrollReply> {
    let (jwt, signer) = auth::read_creds(creds).unwrap();
    let replies = client.subscribe(subject::enroll_reply(&p(ant))).await.unwrap();
    let mut request = EnrollRequest::new(p(ant), key.public_key(), "m1");
    request.enrollment = jwt;
    request.order = Some(Box::new(order.clone()));
    let leaf = leaf.map(|(machine, creds)| {
        let (jwt, key) = auth::read_creds(creds).unwrap();
        request.leaf = Some(EnrollLeaf { machine: machine.parse().unwrap(), jwt, signature: String::new() });
        key
    });
    let publish = || {
        request.sent_at = chrono::Utc::now();
        if let Some((machine, host_key)) = host {
            let public_key = host_key.public_key();
            request.host_creds = Some(EnrollHost { machine: machine.parse().unwrap(), public_key });
        }
        request.signature = auth::sign(&signer, &request.signed()).unwrap();
        if let Some(key) = &leaf {
            let signature = auth::sign(key, &request.signed()).unwrap();
            request.leaf.as_mut().unwrap().signature = signature;
        }
        let subject = request.subject();
        let payload = serde_json::to_vec(&request).unwrap().into();
        async move { client.publish(subject, payload).await.unwrap() }
    };
    ask_replies(replies, &key.public_key(), once, wait, publish).await
}

/// Publish, then wait for a reply for `key`. Only retrying calls have an inner timeout; a closed stream never retries.
async fn ask_replies<F: Future<Output = ()>>(
    mut replies: impl futures::Stream<Item = async_nats::Message> + Unpin,
    key: &str,
    once: bool,
    wait: Duration,
    mut publish: impl FnMut() -> F,
) -> Option<EnrollReply> {
    let asking = async {
        loop {
            publish().await;
            loop {
                let next = if once {
                    replies.next().await
                } else {
                    match tokio::time::timeout(Duration::from_millis(200), replies.next()).await {
                        Ok(next) => next,
                        Err(_) => break,
                    }
                };
                let msg = next?;
                let reply: EnrollReply = serde_json::from_slice(&msg.payload).unwrap();
                if reply.answers(key) {
                    return Some(reply);
                }
                if !once {
                    break;
                }
            }
        }
    };
    tokio::time::timeout(wait, asking).await.ok().flatten()
}

fn reply_message(reply: &EnrollReply) -> async_nats::Message {
    let payload = serde_json::to_vec(reply).unwrap().into();
    async_nats::Message {
        subject: reply.subject().into(),
        reply: None,
        payload,
        headers: None,
        status: None,
        description: None,
        length: 0,
    }
}

fn key_reply(key: &str) -> EnrollReply {
    EnrollReply::Rejected { ant: p("dev-a"), public_key: Some(key.to_owned()), reason: None }
}

#[tokio::test(start_paused = true)]
async fn a_one_send_request_publishes_once_when_its_deadline_expires() {
    let mut published = 0;
    let publish = || {
        published += 1;
        assert_eq!(published, 1, "one-send must not publish again");
        std::future::ready(())
    };
    let replies = futures::stream::pending();
    assert_eq!(ask_replies(replies, "key", true, Duration::from_secs(1), publish).await, None);
    assert_eq!(published, 1);
}

#[tokio::test]
async fn a_one_send_request_filters_replies_and_publishes_once_when_its_subscription_closes() {
    let (wrong, matching) = (key_reply("other"), key_reply("key"));
    let mut published = 0;
    let replies = futures::stream::iter([reply_message(&wrong), reply_message(&matching)]);
    let reply = ask_replies(replies, "key", true, WAIT, || {
        published += 1;
        std::future::ready(())
    })
    .await;
    assert_eq!((reply, published), (Some(matching), 1));

    let mut published = 0;
    let replies = futures::stream::iter([reply_message(&wrong)]);
    let reply = ask_replies(replies, "key", true, WAIT, || {
        published += 1;
        assert_eq!(published, 1, "one-send must not publish again");
        std::future::ready(())
    })
    .await;
    assert_eq!((reply, published), (None, 1), "closure is not an answer or a retry");
}

#[tokio::test(start_paused = true)]
async fn retrying_requests_publish_again_on_a_wrong_key_and_after_200ms() {
    let (sender, replies) = futures::channel::mpsc::unbounded();
    let (wrong, matching) = (key_reply("other"), key_reply("key"));
    let start = tokio::time::Instant::now();
    let mut published = 0;
    let reply = ask_replies(replies, "key", false, WAIT, || {
        published += 1;
        if published == 1 {
            sender.unbounded_send(reply_message(&wrong)).unwrap();
        } else if published == 3 {
            sender.unbounded_send(reply_message(&matching)).unwrap();
        }
        std::future::ready(())
    })
    .await;
    assert_eq!(reply, Some(matching));
    assert_eq!(published, 3);
    let elapsed = start.elapsed();
    assert!(
        (Duration::from_millis(200)..Duration::from_millis(210)).contains(&elapsed),
        "retry after 200ms: {elapsed:?}"
    );
}

/// A hub keeping identities, whose intake sources the outboxes of the machines `m1` and `m2`, each behind a leaf node,
/// with `dev-a` served on `m1`.
struct Colony {
    server: Server,
    /// A human's.
    js: Context,
    m1: Host,
    m2: Host,
    identity: Identity,
    /// The key of `dev-a` on `m1`.
    old: KeyPair,
}

impl Colony {
    /// The credentials of `dev-a` are issued for `kind` with `new`. None when nats-server is not installed.
    async fn start(kind: Kind, new: Registered<'_>) -> Option<Self> {
        let server = Server::start()?;
        let (_, mut js) = server.connect_as(&p("bob"), Role::Human).await;
        // None of its requests is denied: only a slow server leaves one unanswered for a second.
        js.set_timeout(WAIT);
        bus::ensure_stream(&js).await.unwrap();
        ants_daemon::hub::ensure_bucket(&js, ants_daemon::hub::Object::Devices).await.unwrap();
        bus::ensure_links(&js).await.unwrap();
        js.create_stream(hub::files_config()).await.unwrap();
        hub::create_identities(&js).await.unwrap();
        let (dev_a, creds) = (p("dev-a"), server.dir().join("dev-a.creds"));
        let rights = Permissions::for_user(&dev_a, Role::Ant);
        Issue::new(&server.dir().join("auth"), &dev_a, kind, rights).with(&new).into_file(&creds).unwrap();
        let m1 = Host::new(&server, "m1", &[dev_a.clone(), p("dev-b")]).await;
        let m2 = Host::new(&server, "m2", &[p("dev-b")]).await;
        let sources = [&m1, &m2].map(|host| Source {
            name: OUTBOX_STREAM.to_owned(),
            external: Some(External { api_prefix: host.machine.api_prefix(), delivery_prefix: None }),
            subject_transforms: vec![SubjectTransform {
                source: ">".to_owned(),
                destination: subject::intake(&host.machine),
            }],
            ..Source::default()
        });
        let intake = Config { name: INTAKE_STREAM.to_owned(), sources: Some(sources.into()), ..Config::default() };
        js.create_stream(intake).await.unwrap();
        assert!(outbox::admit_ant(&js, &m1.machine, &dev_a).await.unwrap());
        let identity = Identity::new(&js, None, &dev_a).await.unwrap();
        let old = auth::read_creds(&creds).unwrap().1;
        Some(Self { server, js, m1, m2, identity, old })
    }

    fn auth(&self) -> PathBuf {
        self.server.dir().join("auth")
    }

    /// New credentials of the admin `human`, expiring at `expires_at` if given.
    fn admin(&self, human: &str, expires_at: Option<u64>) -> PathBuf {
        let creds = self.server.dir().join(format!("{human}-admin.creds"));
        let new = Registered { label: Some("laptop"), admin: true, expires_at, ..Registered::default() };
        let rights = Permissions::for_user(&p(human), Role::Human);
        Issue::new(&self.auth(), &p(human), Kind::Human, rights).with(&new).into_file(&creds).unwrap();
        creds
    }

    /// Run `checks` while the signer serves.
    async fn signing(&self, checks: impl Future<Output = ()>) {
        let config = self.server.dir().join("signer.toml");
        std::fs::write(&config, "").unwrap();
        let options =
            Options { config: &config, approval_timeout: WAIT, reconnect: WAIT * 6, tick: Duration::from_millis(200) };
        let team = self.auth();
        tokio::select! {
            r = serve(&self.server.url, &team, None, &options, |_, _| {}, std::future::pending()) => {
                panic!("the signer stopped: {r:?}")
            }
            () = checks => {}
        }
    }

    /// The live keys of `dev-a`, oldest first.
    fn live(&self) -> Vec<String> {
        let mut keys = crate::signing::signer::live(&self.auth()).unwrap();
        keys.retain(|i| i.name == "dev-a");
        keys.dedup_by(|a, b| a.key == b.key);
        keys.into_iter().map(|i| i.key).collect()
    }

    /// The machines `dev-a` may send from: its uplink credentials allow it, its leaf node's members hold it and the hub
    /// takes its messages from the machine's outbox, all or none.
    async fn sends_from(&self) -> Vec<&str> {
        let mut sourced = Vec::new();
        for stream in [STREAM, &subject::kv_stream(LINKS_BUCKET), FILES_STREAM] {
            let mut stream = self.js.get_stream(stream).await.unwrap();
            let sources = stream.info().await.unwrap().config.sources.clone().unwrap_or_default();
            sourced.push(sources.into_iter().flat_map(|s| s.subject_transforms).map(|t| t.source).collect::<Vec<_>>());
        }
        let mut machines = Vec::new();
        for host in [&self.m1, &self.m2] {
            let (jwt, _) = auth::read_creds(&host.uplink).unwrap();
            let kind = creds::Finding::from_jwt(&jwt).unwrap().kind;
            let creds::Kind::Leaf { ants, .. } = kind else { panic!("{kind:?}") };
            let members = members::issued(&self.auth(), &host.machine).unwrap().unwrap();
            // The hub takes no other ant's messages from an outbox here.
            let outbox = format!("ants.in.{}.", host.machine);
            let mut carried = vec![ants.contains(&p("dev-a")), members.ants.contains(&p("dev-a"))];
            carried.extend(sourced.iter().map(|from| from.iter().any(|source| source.starts_with(&outbox))));
            assert_eq!(carried, [carried[0]; 5], "uplink, members, messages, links and files of {}", host.machine);
            assert!(ants.contains(&p("dev-b")), "the other ant stays");
            machines.extend(carried[0].then_some(host.machine.as_str()));
        }
        machines
    }
}

/// A machine running a leaf node.
struct Host {
    machine: Machine,
    creds: PathBuf,
    uplink: PathBuf,
    client: async_nats::Client,
}

impl Host {
    async fn new(server: &Server, name: &str, ants: &[UserId]) -> Self {
        let team = server.dir().join("auth");
        let machine: Machine = name.parse().unwrap();
        let creds = server.dir().join(format!("host-{name}.creds"));
        issue_host(&team, &machine, None, &creds).unwrap();
        let uplink = server.dir().join(format!("leaf-{name}.creds"));
        let ants = auth::members(ants, &[]);
        auth::issue_leaf(&team, &machine, &ants, &[], EnrollApprover::Without, None, &uplink).unwrap();
        let client = async_nats::ConnectOptions::with_credentials_file(&creds)
            .await
            .unwrap()
            .custom_inbox_prefix(ants_proto::host_inbox_prefix(&machine))
            .connect(&server.url)
            .await
            .unwrap();
        Self { machine, creds, uplink, client }
    }

    /// What the signer answers the machine about `key` of `dev-a` on `order`, the leaf node taking its uplink
    /// credentials renewed.
    async fn ask(&self, key: &KeyPair, order: &AdminOrder) -> EnrollReply {
        let leaf = Some((self.machine.as_str(), self.uplink.as_path()));
        let reply = ask_through(&self.client, &self.creds, leaf, "dev-a", key, order, WAIT).await.expect("an answer");
        if let EnrollReply::Approved { leaf_jwt: Some(jwt), .. } | EnrollReply::Retired { leaf_jwt: Some(jwt), .. } =
            &reply
        {
            // The signer handles requests from this connection in order. This separate reply subject and key let
            // the refusal confirm that all repeats have been handled before replacing the uplink credentials.
            let probe = KeyPair::new_user();
            let host = Some((self.machine.as_str(), &probe));
            let why = refusal(ask_with(&self.client, &self.creds, "dev-sync", &probe, order, host, WAIT).await);
            assert!(why.contains("an order grants no host credentials"), "{why}");
            let seed = auth::read_creds(&self.uplink).unwrap().1.seed().unwrap();
            std::fs::write(&self.uplink, creds::text(jwt, &seed)).unwrap();
        }
        reply
    }

    /// The user JWT signed for `key` of `dev-a` on `order`.
    async fn signed(&self, key: &KeyPair, order: &AdminOrder) -> String {
        match self.ask(key, order).await {
            EnrollReply::Approved { jwt, leaf_jwt: Some(_), public_key, .. } if public_key == key.public_key() => jwt,
            other => panic!("not signed: {other:?}"),
        }
    }

    /// The keys revoked, on asking about `key` of `dev-a` on `order`.
    async fn revoked(&self, key: &KeyPair, order: &AdminOrder) -> Vec<String> {
        match self.ask(key, order).await {
            EnrollReply::Retired { revoked, push_error: None, leaf_error: None, .. } => revoked,
            other => panic!("not revoked: {other:?}"),
        }
    }

    async fn refused(&self, key: &KeyPair, order: &AdminOrder) -> String {
        refusal(Some(self.ask(key, order).await))
    }
}

fn refusal(reply: Option<EnrollReply>) -> String {
    match reply {
        Some(EnrollReply::Rejected { reason: Some(reason), .. }) => reason,
        _ => panic!("expected a rejection with a reason"),
    }
}

/// The signer signs a key on an admin's order to add the ant, or clone one as it, on the machine asking, with its live
/// host credentials, and that one key only; it refuses an order no admin signed, one altered after signing, one for another machine or
/// ant, and one under the name of a team, and ignores a request not from a machine.
#[tokio::test]
async fn the_signer_signs_on_an_admin_s_order_for_the_machine_asking_only() {
    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let (alice, bob) = (p("alice"), p("bob"));
    let admin_creds = server.dir().join("alice-admin.creds");
    let admin = Registered { label: Some("laptop"), admin: true, ..Registered::default() };
    let rights = Permissions::for_user(&alice, Role::Human);
    Issue::new(&team, &alice, Kind::Human, rights).with(&admin).into_file(&admin_creds).unwrap();
    let bob_creds = server.creds_as(&bob, Role::Human);
    let host_creds: PathBuf = server.dir().join("host-m1.creds");
    let m1: Machine = "m1".parse().unwrap();
    issue_host(&team, &m1, None, &host_creds).unwrap();
    let client = async_nats::ConnectOptions::with_credentials_file(&host_creds)
        .await
        .unwrap()
        .custom_inbox_prefix(ants_proto::host_inbox_prefix(&m1))
        .connect(&server.url)
        .await
        .unwrap();
    let config = server.dir().join("signer.toml");
    std::fs::write(&config, "").unwrap();
    let options =
        Options { config: &config, approval_timeout: WAIT, reconnect: WAIT * 3, tick: Duration::from_millis(200) };
    let serving = serve(&server.url, &team, None, &options, |_, _| {}, std::future::pending());

    let checks = async {
        let ok = order("alice", &admin_creds, "m1", "dev-c", add());
        let (first, second) = (KeyPair::new_user(), KeyPair::new_user());
        // The signer answers each repeat of a request, and an answer names the key asked for, not the order: a
        // fresh key per ask keeps a late answer to an earlier ask from passing for this one's.
        let fresh = KeyPair::new_user;
        let Some(EnrollReply::Approved { jwt, .. }) = ask(&client, &host_creds, "dev-c", &first, &ok, WAIT).await
        else {
            panic!("an admin's order is signed")
        };
        let (claims, _) = ants_proto::verified_jwt(&jwt).unwrap();
        assert_eq!((claims.sub, claims.name.as_str()), (first.public_key(), "dev-c"));
        let reused = refusal(ask(&client, &host_creds, "dev-c", &second, &ok, WAIT).await);
        assert!(reused.contains("of dev-c signed already"), "{reused}");

        let no_admin = order("bob", &bob_creds, "m1", "dev-d", add());
        let refused = refusal(ask(&client, &host_creds, "dev-d", &fresh(), &no_admin, WAIT).await);
        assert!(refused.contains("admin"), "{refused}");
        let mut forged = order("alice", &admin_creds, "m1", "dev-d", add());
        forged.op =
            AdminOp::Add { settings: json!({ "model": "o3" }).as_object().unwrap().clone(), assistant_of: None };
        let refused = refusal(ask(&client, &host_creds, "dev-d", &fresh(), &forged, WAIT).await);
        assert!(refused.contains("not signed by"), "{refused}");
        let elsewhere = order("alice", &admin_creds, "m2", "dev-d", add());
        let refused = refusal(ask(&client, &host_creds, "dev-d", &fresh(), &elsewhere, WAIT).await);
        assert!(refused.contains("for m2, not m1"), "{refused}");
        let other_ant = order("alice", &admin_creds, "m1", "dev-e", add());
        let refused = refusal(ask(&client, &host_creds, "dev-d", &fresh(), &other_ant, WAIT).await);
        assert!(refused.contains("about dev-e, not dev-d"), "{refused}");
        let clone = AdminOp::Clone { new: p("dev-f"), settings: serde_json::Map::new() };
        let clone = order("alice", &admin_creds, "m1", "dev-c", clone);
        let refused = refusal(ask(&client, &host_creds, "dev-c", &fresh(), &clone, WAIT).await);
        assert!(
            refused.contains("about dev-f, not dev-c"),
            "a clone order signs no key of the ant it clones: {refused}"
        );
        let third = KeyPair::new_user();
        let Some(EnrollReply::Approved { jwt, .. }) = ask(&client, &host_creds, "dev-f", &third, &clone, WAIT).await
        else {
            panic!("a clone order is signed for the clone")
        };
        assert_eq!(ants_proto::verified_jwt(&jwt).unwrap().0.name, "dev-f");
        let (host_too, host_key, key) = (order("alice", &admin_creds, "m1", "dev-d", add()), fresh(), fresh());
        let with_host = ask_with(&client, &host_creds, "dev-d", &key, &host_too, Some(("m1", &host_key)), WAIT);
        let refused = refusal(with_host.await);
        assert!(refused.contains("grants no host credentials"), "{refused}");
        let unasked = order("alice", &admin_creds, "m1", "dev-d", AdminOp::Pause);
        let refused = refusal(ask(&client, &host_creds, "dev-d", &fresh(), &unasked, WAIT).await);
        assert!(refused.contains("asks nothing of the signer"), "{refused}");

        let by_human = order("alice", &admin_creds, "m1", "dev-d", add());
        assert_eq!(ask(&client, &bob_creds, "dev-d", &fresh(), &by_human, IGNORED).await, None, "no machine asks");

        let (_, h_js) = server.connect_as(&bob, Role::Human).await;
        crate::test_support::put_team(&h_js, "crew").await;
        let named = order("alice", &admin_creds, "m1", "crew", add());
        let refused = refusal(ask(&client, &host_creds, "crew", &fresh(), &named, WAIT).await);
        assert!(refused.contains("the name crew is taken by a team"), "an add order: {refused}");
        let clone = AdminOp::Clone { new: p("crew"), settings: serde_json::Map::new() };
        let clone = order("alice", &admin_creds, "m1", "dev-c", clone);
        let refused = refusal(ask(&client, &host_creds, "crew", &fresh(), &clone, WAIT).await);
        assert!(refused.contains("the name crew is taken by a team"), "a clone order: {refused}");
    };
    tokio::select! {
        r = serving => panic!("the signer stopped: {r:?}"),
        () = checks => {}
    }
}

/// On a machine running a leaf node, the signer signs an add order's key only for a request carrying the leaf's
/// uplink credentials, signed with their key too, and renews them to carry the ant, which it keeps among the leaf's
/// members; it refuses a request carrying none, or another machine's. A retire order's request revokes the ant's key
/// all the same without them, and with them has the signer renew them without the ant, which leaves the members.
#[tokio::test]
async fn on_a_leaf_node_s_machine_the_signer_renews_the_uplink_to_carry_the_ant_an_order_adds() {
    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let alice = p("alice");
    let admin_creds = server.dir().join("alice-admin.creds");
    let admin = Registered { label: Some("laptop"), admin: true, ..Registered::default() };
    let rights = Permissions::for_user(&alice, Role::Human);
    Issue::new(&team, &alice, Kind::Human, rights).with(&admin).into_file(&admin_creds).unwrap();
    let host_creds: PathBuf = server.dir().join("host-m1.creds");
    let (m1, m2): (Machine, Machine) = ("m1".parse().unwrap(), "m2".parse().unwrap());
    issue_host(&team, &m1, None, &host_creds).unwrap();
    let on_leaf = auth::members(&[p("dev-a")], std::slice::from_ref(&alice));
    let (m1_uplink, m2_uplink) = (server.dir().join("leaf-m1.creds"), server.dir().join("leaf-m2.creds"));
    auth::issue_leaf(&team, &m1, &on_leaf, &[], EnrollApprover::Without, None, &m1_uplink).unwrap();
    auth::issue_leaf(&team, &m2, &on_leaf, &[], EnrollApprover::Without, None, &m2_uplink).unwrap();
    let client = async_nats::ConnectOptions::with_credentials_file(&host_creds)
        .await
        .unwrap()
        .custom_inbox_prefix(ants_proto::host_inbox_prefix(&m1))
        .connect(&server.url)
        .await
        .unwrap();
    let config = server.dir().join("signer.toml");
    std::fs::write(&config, "").unwrap();
    let options =
        Options { config: &config, approval_timeout: WAIT, reconnect: WAIT * 3, tick: Duration::from_millis(200) };
    let serving = serve(&server.url, &team, None, &options, |_, _| {}, std::future::pending());

    let checks = async {
        let bare = order("alice", &admin_creds, "m1", "dev-c", add());
        let refused = refusal(ask(&client, &host_creds, "dev-c", &KeyPair::new_user(), &bare, WAIT).await);
        assert!(refused.contains("m1 runs a leaf node"), "{refused}");
        let other = order("alice", &admin_creds, "m1", "dev-c", add());
        let through_m2 = Some(("m2", m2_uplink.as_path()));
        let refused =
            refusal(ask_through(&client, &host_creds, through_m2, "dev-c", &KeyPair::new_user(), &other, WAIT).await);
        assert!(refused.contains("of m2, not of m1"), "{refused}");

        // The refusals establish that the signer is listening. Add and retire share the issued key,
        // so send each once to keep a late retry reply from answering the next order.
        let key = KeyPair::new_user();
        let once = Alongside { once: true, ..Default::default() };
        let ok = order("alice", &admin_creds, "m1", "dev-c", add());
        let through_m1 = Some(("m1", m1_uplink.as_path()));
        let through_leaf = Alongside { leaf: through_m1, ..once };
        let reply = ask_full(&client, &host_creds, "dev-c", &key, &ok, through_leaf, WAIT).await;
        let Some(EnrollReply::Approved { jwt, leaf_jwt: Some(renewed), .. }) = reply else {
            panic!("signed with the uplink renewed")
        };
        let (claims, _) = ants_proto::verified_jwt(&jwt).unwrap();
        assert_eq!((claims.sub, claims.name.as_str()), (key.public_key(), "dev-c"));
        let (old, _) = auth::read_creds(&m1_uplink).unwrap();
        assert!(auth::allows_all(&renewed, &old).unwrap() && !auth::allows_all(&old, &renewed).unwrap());
        let kept = members::issued(&team, &m1).unwrap().unwrap();
        assert_eq!(kept.ants, [p("dev-a"), p("dev-c")], "a later `ants-server auth leaf m1` keeps dev-c");
        assert_eq!(members::issued(&team, &m2).unwrap().unwrap().ants, [p("dev-a")]);

        let (_, uplink_key) = auth::read_creds(&m1_uplink).unwrap();
        let seed = uplink_key.seed().unwrap();
        std::fs::write(&m1_uplink, ants_daemon::secrets::creds::text(&renewed, &seed)).unwrap();
        let bare = order("alice", &admin_creds, "m1", "dev-c", AdminOp::Retire);
        let reply = ask_full(&client, &host_creds, "dev-c", &key, &bare, once, WAIT).await;
        let Some(EnrollReply::Retired { revoked, leaf_jwt: None, leaf_error: Some(why), .. }) = reply else {
            panic!("retired, the uplink left as it is")
        };
        assert_eq!(revoked, [key.public_key()]);
        assert!(why.contains("m1 runs a leaf node"), "{why}");
        assert_eq!(members::issued(&team, &m1).unwrap().unwrap().ants, [p("dev-a"), p("dev-c")]);

        let retire = order("alice", &admin_creds, "m1", "dev-c", AdminOp::Retire);
        let reply = ask_full(&client, &host_creds, "dev-c", &key, &retire, through_leaf, WAIT).await;
        let Some(EnrollReply::Retired { revoked, leaf_jwt: Some(shrunk), leaf_error: None, .. }) = reply else {
            panic!("retired again, the uplink renewed without dev-c")
        };
        assert!(revoked.is_empty(), "the key was already revoked");
        assert_eq!(ants_proto::verified_jwt(&shrunk).unwrap().0.sub, uplink_key.public_key());
        assert!(auth::allows_all(&shrunk, &old).unwrap() && auth::allows_all(&old, &shrunk).unwrap());
        assert_eq!(members::issued(&team, &m1).unwrap().unwrap().ants, [p("dev-a")]);
    };
    tokio::select! {
        r = serving => panic!("the signer stopped: {r:?}"),
        () = checks => {}
    }
}
