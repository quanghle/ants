//! What the two machines of a move say to each other over core NATS: the target asks ([`Asking`]), the source answers
//! ([`answer`]), both signing with their host credentials, each answer sealed to the key the target made for the move.
//! A request without an answer is sent again, so a dropped uplink only delays the move.

use std::convert::Infallible;
use std::time::Duration;

use ants_proto::{
    AdminOrder, DeviceKey, Machine, MoveAnswer, MoveAsk, MoveReply, MoveRequest, revoked_device_key, subject,
};
use anyhow::{Context as _, Result, anyhow, bail, ensure};
use async_nats::Client;
use chrono::Utc;
use data_encoding::{BASE64, BASE64URL_NOPAD};
use futures::StreamExt as _;
use futures::future::BoxFuture;
use nkeys::{KeyPair, XKey};

use crate::admin::Orders;
use crate::bus::relayed::{self, Heard};
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::secrets::{creds, keystore};

/// How often a request is sent again until its answer comes.
const REPEAT: Duration = Duration::from_secs(2);

/// What the target of a move asks its source through.
pub(super) struct Asking<'a> {
    client: Client,
    devices: &'a DirectKv,
    orders: &'a Orders,
    order: &'a AdminOrder,
    xkey: XKey,
    replies: Heard,
}

impl<'a> Asking<'a> {
    /// To ask the source of `order` with the host credentials of `orders`, `devices` telling the keys revoked.
    pub(super) async fn new(
        client: Client,
        devices: &'a DirectKv,
        orders: &'a Orders,
        order: &'a AdminOrder,
    ) -> Result<Self> {
        let replies = relayed::subscribe(&client, subject::move_replies(&order.machine, &order.id)).await?;
        Ok(Self { client, devices, orders, order, xkey: XKey::new(), replies })
    }

    /// The source's answer to `ask`, with the bytes it carries: none when none came within `wait`.
    pub(super) async fn ask(&mut self, ask: MoveAsk, wait: Duration) -> Result<Option<(MoveAnswer, Vec<u8>)>> {
        let (jwt, key) = host_key(self.orders)?;
        let source = &self.order.machine;
        let mut request = MoveRequest::new(self.order.id, self.orders.machine.clone(), ask, public(&self.xkey)?);
        request.credentials = jwt;
        let mut repeats = tokio::time::interval(REPEAT);
        let end = tokio::time::sleep(wait);
        tokio::pin!(end);
        loop {
            tokio::select! {
                _ = repeats.tick() => {
                    request.sent_at = Utc::now();
                    request.signature = sign(&key, &request.signed())?;
                    self.client.publish(request.subject(source), serde_json::to_vec(&request)?.into()).await?;
                }
                msg = self.replies.next() => {
                    let msg = msg.context("the NATS connection closed")?;
                    let Ok(reply) = serde_json::from_slice::<MoveReply>(&msg.payload) else { continue };
                    if reply.id != request.id {
                        continue;
                    }
                    match self.open(&reply).await {
                        Ok(answer) => return Ok(Some(answer)),
                        Err(e) => {
                            tracing::warn!(order = %self.order.id, "ignoring an answer about a move: {e:#}");
                        }
                    }
                }
                () = &mut end => return Ok(None),
            }
        }
    }

    async fn open(&self, reply: &MoveReply) -> Result<(MoveAnswer, Vec<u8>)> {
        ensure!(reply.machine == self.order.machine, "answered by {}", reply.machine);
        let accounts = self.orders.accounts.iter().map(String::as_str);
        let host = reply.verify(accounts, Utc::now())?;
        check_live(self.devices, &host.public_key).await?;
        let sender = XKey::from_public_key(reply.xkey.as_str()).map_err(|e| anyhow!("the answer's key: {e}"))?;
        let open = |sealed: &str| -> Result<Vec<u8>> {
            let sealed = BASE64.decode(sealed.as_bytes())?;
            self.xkey.open(&sealed, &sender).map_err(|e| anyhow!("opening the answer: {e}"))
        };
        let data = if reply.data.is_empty() { Vec::new() } else { open(&reply.data)? };
        Ok((serde_json::from_slice(&open(&reply.answer)?).context("reading the answer")?, data))
    }
}

/// Answer what `target`, the machine the ant of `order` moves to, asks with what `respond` says and the bytes it gives,
/// until dropped; what anyone else asks is ignored. Fails once the connection closes.
pub(super) async fn answer<'f>(
    client: Client,
    devices: &DirectKv,
    orders: &Orders,
    order: &AdminOrder,
    target: &Machine,
    mut respond: impl FnMut(MoveAsk) -> BoxFuture<'f, (MoveAnswer, Vec<u8>)>,
) -> Result<Infallible> {
    let mut asked = relayed::subscribe(&client, subject::move_asks(&orders.machine, &order.id)).await?;
    let (jwt, key) = host_key(orders)?;
    while let Some(msg) = asked.next().await {
        let Ok(request) = serde_json::from_slice::<MoveRequest>(&msg.payload) else { continue };
        let checked = async {
            ensure!(request.order == order.id && request.machine == *target, "asked by {}", request.machine);
            let host = request.verify(orders.accounts.iter().map(String::as_str), Utc::now())?;
            check_live(devices, &host.public_key).await
        };
        if let Err(e) = checked.await {
            tracing::warn!(order = %order.id, "ignoring a question about a move: {e:#}");
            continue;
        }
        let (answer, data) = respond(request.ask.clone()).await;
        let sealed = seal(&request, &answer, &data).and_then(|(xkey, answer, data)| {
            let mut reply = MoveReply::new(&request, orders.machine.clone(), xkey, answer, data);
            reply.credentials.clone_from(&jwt);
            reply.signature = sign(&key, &reply.signed())?;
            Ok((reply.subject(), serde_json::to_vec(&reply)?))
        });
        match sealed {
            Ok((subject, reply)) => client.publish(subject, reply.into()).await?,
            Err(e) => tracing::warn!(order = %order.id, "answering a question about a move: {e:#}"),
        }
    }
    bail!("the NATS connection closed")
}

/// `answer` and `data` sealed to the key of `request` from a key made for it.
fn seal(request: &MoveRequest, answer: &MoveAnswer, data: &[u8]) -> Result<(DeviceKey, String, String)> {
    let target = XKey::from_public_key(request.xkey.as_str()).map_err(|e| anyhow!("the request's key: {e}"))?;
    let xkey = XKey::new();
    let seal = |bytes: &[u8]| -> Result<String> {
        Ok(BASE64.encode(&xkey.seal(bytes, &target).map_err(|e| anyhow!("sealing the answer: {e}"))?))
    };
    let data = if data.is_empty() { String::new() } else { seal(data)? };
    Ok((public(&xkey)?, seal(&serde_json::to_vec(answer)?)?, data))
}

fn public(xkey: &XKey) -> Result<DeviceKey> {
    Ok(xkey.public_key().parse()?)
}

fn host_key(orders: &Orders) -> Result<(String, KeyPair)> {
    creds::load(orders.creds.as_deref().context("no host credentials")?, keystore::os())
}

fn sign(key: &KeyPair, bytes: &[u8]) -> Result<String> {
    Ok(BASE64URL_NOPAD.encode(&key.sign(bytes).map_err(|e| anyhow!("signing with the host key: {e}"))?))
}

/// Check that the host credentials whose key is `key` are not revoked.
async fn check_live(devices: &DirectKv, key: &str) -> Result<()> {
    match devices.lookup(revoked_device_key(key)).await? {
        Lookup::Value(_) => bail!("signed by revoked host credentials ({key})"),
        Lookup::NoValue | Lookup::NoBucket => Ok(()),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use ants_proto::{AdminOp, DEVICES_BUCKET, PERMISSIONS_VERSION};
    use ants_test_support::{NatsServer, scratch_dir};
    use serde_json::json;

    use super::*;

    /// The user JWT of `name` for the key `user`, issued by `account`.
    pub(in crate::admin::moves) fn user_jwt(account: &KeyPair, user: &str, name: &str) -> String {
        let claims = json!({
            "iss": account.public_key(), "sub": user, "name": name,
            "nats": { "type": "user", "version": 2, "tags": [PERMISSIONS_VERSION.tag()] },
        });
        let part = |value: &serde_json::Value| BASE64URL_NOPAD.encode(value.to_string().as_bytes());
        let signed = format!("{}.{}", part(&json!({ "typ": "JWT", "alg": "ed25519-nkey" })), part(&claims));
        format!("{signed}.{}", sign(account, signed.as_bytes()).unwrap())
    }

    /// The host credentials of `machine`, issued by `account`, in a file of their own.
    pub(in crate::admin::moves) fn orders(account: &KeyPair, machine: &str) -> Orders {
        let host = KeyPair::new_user();
        let jwt = user_jwt(account, &host.public_key(), &format!("host-{machine}"));
        let path = scratch_dir(&format!("move-stream-{machine}")).join("host.creds");
        std::fs::write(&path, creds::text(&jwt, &host.seed().unwrap())).unwrap();
        Orders {
            machine: machine.parse().unwrap(),
            nats: String::new(),
            remote: true,
            accounts: vec![account.public_key()],
            config: None,
            restarts: Default::default(),
            providers: Default::default(),
            creds: Some(path),
            js_domain: None,
            leaf: None,
            hold: Default::default(),
            moves: Default::default(),
        }
    }

    #[tokio::test]
    async fn only_the_machine_an_ant_moves_to_is_answered() {
        let Some(server) = NatsServer::start() else { return };
        let (client, js) =
            crate::bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
        let devices = DirectKv::new(&js, None, DEVICES_BUCKET).await.unwrap();
        let account = KeyPair::new_account();
        let [source, target, other] = ["m1", "m2", "m3"].map(|machine| orders(&account, machine));
        let op = AdminOp::Move {
            to: target.machine.clone(),
            settings: Default::default(),
            check: false,
            ignore_missing: false,
        };
        let order = AdminOrder::new("alice".parse().unwrap(), source.machine.clone(), "dev-a".parse().unwrap(), op, "");
        let chunk = vec![7; usize::try_from(ants_proto::MOVE_CHUNK).unwrap()];
        let respond = |ask| match ask {
            MoveAsk::Chunk { offset } => (MoveAnswer::Chunk { offset }, chunk.clone()),
            _ => (MoveAnswer::Releasing, Vec::new()),
        };
        let respond = |ask| Box::pin(std::future::ready(respond(ask))) as BoxFuture<'_, _>;
        let answering = answer(client.clone(), &devices, &source, &order, &target.machine, respond);
        let asking = async {
            let mut asking = Asking::new(client.clone(), &devices, &target, &order).await.unwrap();
            let wait = Duration::from_secs(10);
            let answer = asking.ask(MoveAsk::Release, wait).await.unwrap();
            assert_eq!(answer, Some((MoveAnswer::Releasing, Vec::new())));
            let answer = asking.ask(MoveAsk::Chunk { offset: 9 }, wait).await.unwrap();
            assert_eq!(answer, Some((MoveAnswer::Chunk { offset: 9 }, chunk.clone())));
            let mut asking = Asking::new(client.clone(), &devices, &other, &order).await.unwrap();
            assert_eq!(asking.ask(MoveAsk::Offer, Duration::from_millis(300)).await.unwrap(), None);
        };
        tokio::select! {
            answered = answering => panic!("{answered:?}"),
            () = asking => {}
        }
    }
}
