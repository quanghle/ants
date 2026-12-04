//! Tests of requests carrying a move order: the machine the ant moves to gets its new key signed, the one it left has
//! the earlier keys revoked, and each machine's uplink and outbox carry the ant while it may send from there.

use ants_daemon::profile::identity::Identity;
use ants_daemon::secrets::creds;
use ants_daemon::{bus, hub, teams};
use ants_proto::{FILES_STREAM, INTAKE_STREAM, LINKS_BUCKET, OUTBOX_STREAM, STREAM, UserId, subject};
use async_nats::jetstream::Context;
use async_nats::jetstream::stream::{Config, External, Source, SubjectTransform};

use super::*;
use crate::credentials::issued::{self, Issued};
use crate::credentials::revoke;
use crate::node::outbox;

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
        let options = Options {
            config: &config,
            approval_timeout: WAIT,
            reconnect: WAIT * 6,
            tick: Duration::from_millis(200),
            metrics: None,
        };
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
        // Past the answers to repeats of the request.
        tokio::time::sleep(Duration::from_millis(500)).await;
        if let EnrollReply::Approved { leaf_jwt: Some(jwt), .. } | EnrollReply::Retired { leaf_jwt: Some(jwt), .. } =
            &reply
        {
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

/// The order to move `dev-a` from `from` to `to`, by the admin `admin` with `creds`.
fn moving(admin: &str, creds: &Path, from: &Host, to: &Host) -> AdminOrder {
    let to = to.machine.clone();
    let op = AdminOp::Move { to, settings: serde_json::Map::new(), check: false, ignore_missing: false };
    order(admin, creds, from.machine.as_str(), "dev-a", op)
}

/// The machine the ant moves to has a key signed once the other released the ant, and the other has the earlier key
/// revoked once it arrived, though the admin's credentials were revoked meanwhile; then the ant moves back. It keeps its
/// team.
#[tokio::test]
async fn a_moved_ant_gets_a_key_where_it_goes_and_loses_the_one_where_it_was() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { js, m1, m2, identity, old, .. } = &colony;
    let alice = colony.admin("alice", None);
    crate::test_support::put_team(js, "crew").await;
    let kv = teams::open(js, None).await.unwrap();
    let (mut directory, last) = teams::read_checked(&kv).await.unwrap();
    directory.add(&p("crew"), &p("dev-a")).unwrap();
    assert!(teams::write(&kv, &directory, last).await.unwrap());

    let checks = async {
        let there = moving("alice", &alice, m1, m2);
        let (new, other) = (KeyPair::new_user(), KeyPair::new_user());
        let refused = m2.refused(&new, &there).await;
        assert!(refused.contains("m1 has not released dev-a"), "{refused}");
        assert!(identity.depart(there.id, &m2.machine, &p("alice")).await.unwrap());
        let refused = m1.refused(old, &there).await;
        assert!(refused.contains("no key of dev-a was signed on the order"), "{refused}");

        let (claims, _) = ants_proto::verified_jwt(&m2.signed(&new, &there).await).unwrap();
        assert_eq!((claims.sub, claims.name.as_str()), (new.public_key(), "dev-a"));
        assert_eq!(colony.sends_from().await, ["m1", "m2"]);
        let refused = m2.refused(&other, &there).await;
        assert!(refused.contains(&format!("had the key {} of dev-a signed already", new.public_key())), "{refused}");
        let refused = m1.refused(old, &there).await;
        assert!(refused.contains("dev-a has not arrived"), "{refused}");
        assert_eq!(colony.live(), [old.public_key(), new.public_key()]);

        assert!(identity.arrive(there.id, &m2.machine).await.unwrap());
        revoke::revoke(&colony.auth(), None, &[auth::read_creds(&alice).unwrap().1.public_key()]).unwrap();
        let refused = m1.refused(&other, &moving("alice", &alice, m2, m1)).await;
        assert!(refused.contains("signed by revoked credentials"), "{refused}");
        m2.signed(&new, &there).await;
        let refused = m1.refused(&new, &there).await;
        assert!(refused.contains("no earlier than the one signed on the order"), "{refused}");
        assert_eq!(m1.revoked(old, &there).await, [old.public_key()]);
        assert_eq!(m1.revoked(old, &there).await, [old.public_key()], "asked again");
        assert_eq!(colony.live(), [new.public_key()]);
        assert_eq!(colony.sends_from().await, ["m2"]);

        // The revoked admin's credentials and the machine left name another machine in the order's place.
        let mut forged = AdminOrder { id: there.id, ..moving("alice", &alice, m2, m1) };
        forged.signature = auth::sign(&auth::read_creds(&alice).unwrap().1, &forged.signed()).unwrap();
        let refused = m1.refused(&new, &forged).await;
        assert!(refused.contains("the order moves dev-a to m2, not to m1"), "{refused}");
        assert_eq!((colony.live(), colony.sends_from().await), (vec![new.public_key()], vec!["m2"]));

        let back = moving("carol", &colony.admin("carol", None), m2, m1);
        assert!(identity.depart(back.id, &m1.machine, &p("carol")).await.unwrap());
        m1.signed(&other, &back).await;
        assert!(identity.arrive(back.id, &m1.machine).await.unwrap());
        assert_eq!(m2.revoked(&new, &back).await, [new.public_key()]);
        assert_eq!(colony.live(), [other.public_key()]);
        assert_eq!(colony.sends_from().await, ["m1"]);
        let (directory, _) = teams::read_checked(&kv).await.unwrap();
        assert_eq!(directory.holder(&p("dev-a")).map(|team| &team.team), Some(&p("crew")));
    };
    Box::pin(colony.signing(checks)).await;
}

/// The key signed for a move that failed is revoked when its machine asks again, and otherwise with the earlier ones by
/// the next move, or with the ant's key when it is retired.
#[tokio::test]
async fn the_key_of_a_failed_move_lasts_no_longer_than_the_ant_s_own() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { m1, m2, identity, old, .. } = &colony;
    let alice = colony.admin("alice", None);
    let keys: [KeyPair; 4] = std::array::from_fn(|_| KeyPair::new_user());

    let checks = async {
        // A move on which `to` had `key` signed, the ant then taken back.
        let failed = async |key: &KeyPair, from: &Host, to: &Host| {
            let order = moving("alice", &alice, from, to);
            assert!(identity.depart(order.id, &to.machine, &p("alice")).await.unwrap());
            to.signed(key, &order).await;
            assert!(identity.take_back(order.id).await.unwrap());
            order
        };
        let order = failed(&keys[0], m1, m2).await;
        assert_eq!(m2.revoked(&keys[0], &order).await, [keys[0].public_key()]);
        assert_eq!(m2.revoked(&keys[0], &order).await, [keys[0].public_key()], "asked again");
        assert_eq!((colony.live(), colony.sends_from().await), (vec![old.public_key()], vec!["m1"]));

        failed(&keys[1], m1, m2).await;
        let order = moving("alice", &alice, m1, m2);
        assert!(identity.depart(order.id, &m2.machine, &p("alice")).await.unwrap());
        m2.signed(&keys[2], &order).await;
        assert!(identity.arrive(order.id, &m2.machine).await.unwrap());
        assert_eq!(m1.revoked(old, &order).await, [old.public_key(), keys[1].public_key()]);
        assert_eq!(colony.live(), [keys[2].public_key()]);

        failed(&keys[3], m2, m1).await;
        let retire = self::order("alice", &alice, "m2", "dev-a", AdminOp::Retire);
        assert_eq!(m2.revoked(&keys[2], &retire).await, [keys[2].public_key(), keys[3].public_key()]);
        assert!(colony.live().is_empty());
    };
    Box::pin(colony.signing(checks)).await;
}

/// An order by credentials expired since moves the ant on only if a key was signed on it before; and an ant revoked
/// while it moves gets no key, its new machine left without its rights.
#[tokio::test]
async fn a_move_stands_once_its_key_was_signed_until_the_ant_is_revoked() {
    let Some(colony) = Colony::start(Kind::Ant, Registered::default()).await else { return };
    let Colony { m1, m2, identity, old, .. } = &colony;
    let now = auth::now().unwrap();
    let expired = colony.admin("alice", Some(now - 1));

    let checks = async {
        let there = moving("alice", &expired, m1, m2);
        assert!(identity.depart(there.id, &m2.machine, &p("alice")).await.unwrap());
        let new = KeyPair::new_user();
        let refused = m2.refused(&new, &there).await;
        assert!(refused.contains("expired"), "{refused}");
        let signed = Issued::new(&new.public_key(), "dev-a", Kind::Ant, None).unwrap();
        let signed = Issued { issued_at: now - 60, order: Some(there.id), ..signed };
        issued::record(&colony.auth(), &signed).unwrap();
        m2.signed(&new, &there).await;
        assert_eq!(colony.sends_from().await, ["m1", "m2"]);

        revoke::revoke(&colony.auth(), Some("dev-a"), &[]).unwrap();
        assert_eq!(m2.revoked(&new, &there).await, [new.public_key()]);
        assert_eq!(colony.sends_from().await, ["m1"]);
        assert!(identity.arrive(there.id, &m2.machine).await.unwrap());
        assert_eq!(m1.revoked(old, &there).await, [old.public_key()], "revoked already, the rest is left to do");
        assert_eq!(colony.sends_from().await, Vec::<&str>::new());
    };
    Box::pin(colony.signing(checks)).await;
}

/// Only its human moves an assistant, which stays its assistant.
#[tokio::test]
async fn only_its_human_moves_an_assistant() {
    let new = Registered { assistant_of: Some(p("alice")), ..Registered::default() };
    let Some(colony) = Colony::start(Kind::Assistant, new).await else { return };
    let Colony { m1, m2, identity, .. } = &colony;
    let (alice, carol) = (colony.admin("alice", None), colony.admin("carol", None));

    let checks = async {
        let key = KeyPair::new_user();
        let order = moving("carol", &carol, m1, m2);
        assert!(identity.depart(order.id, &m2.machine, &p("carol")).await.unwrap());
        let refused = m2.refused(&key, &order).await;
        assert!(refused.contains("only alice moves dev-a, its assistant"), "{refused}");
        assert!(identity.take_back(order.id).await.unwrap());

        let order = moving("alice", &alice, m1, m2);
        assert!(identity.depart(order.id, &m2.machine, &p("alice")).await.unwrap());
        let jwt = m2.signed(&key, &order).await;
        ants_proto::verify_assistant_of(&jwt, [auth::account_key(&colony.auth()).unwrap().as_str()], &p("alice"), 0)
            .unwrap();
        let order = moving("alice", &alice, m1, m2).on_behalf(Some(p("alice")));
        let refused = m2.refused(&key, &order).await;
        assert!(refused.contains("only an admin orders it"), "{refused}");
    };
    Box::pin(colony.signing(checks)).await;
}
