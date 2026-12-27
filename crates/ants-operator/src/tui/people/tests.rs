//! Native presence tests.
use super::*;
use crate::people::presence;
use crate::test_support::live::user;
use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{DeviceId, Following, PRESENCE_BUCKET, PRESENCE_TTL, presence_key};
use futures::StreamExt as _;
use std::time::Duration;
/// Wait until `io` tells that `online` are online, within `secs`.
async fn told(io: &mut Io, secs: u64, online: &[&UserId]) {
    let online: HashSet<UserId> = online.iter().copied().cloned().collect();
    let told = async { while !matches!(io.next().await, Event::Online(Ok(now)) if now == online) {} };
    tokio::time::timeout(Duration::from_secs(secs), told).await.expect("told in time");
}

/// The key of the presence of a device of `human`.
fn key(human: &UserId, device: DeviceId) -> String {
    presence_key(human, &device, Following::Inbox)
}

#[tokio::test]
async fn who_comes_and_goes_shows_at_once_through_one_consumer() {
    let Some(server) = ants_test_support::NatsServer::start() else { return };
    let client = async_nats::connect(&server.url).await.unwrap();
    let js = jetstream::new(client.clone());
    presence::ensure_bucket(&js).await.unwrap();
    let mut created = client.subscribe("$JS.API.CONSUMER.CREATE.KV_ants_presence.>").await.unwrap();
    let mut unnamed = client.subscribe("$JS.API.CONSUMER.CREATE.KV_ants_presence").await.unwrap();
    client.flush().await.unwrap();
    let kv = DirectKv::new(&js, None, PRESENCE_BUCKET).await.unwrap();
    let (alice, bob) = (user("alice"), user("bob"));
    let device = DeviceId::generate();
    kv.put(key(&alice, device), "{}").await.unwrap();
    let mut io = Io::new(js);
    told(&mut io, 5, &[&alice]).await;
    kv.put(key(&bob, device), "{}").await.unwrap();
    told(&mut io, 5, &[&alice, &bob]).await;
    kv.delete(key(&bob, device)).await.unwrap();
    told(&mut io, 5, &[&alice]).await;
    // Alice's device died: gone as the bucket drops its presence, while nothing else is asked.
    told(&mut io, PRESENCE_TTL.as_secs() + 5, &[]).await;
    client.flush().await.unwrap();
    assert!(unnamed.next().now_or_never().is_some() && unnamed.next().now_or_never().is_none(), "one consumer");
    assert!(created.next().now_or_never().is_none(), "one consumer");
}

/// A restart of nats-server drops the bucket, held in memory.
#[tokio::test]
async fn who_is_online_shows_again_after_the_server_restarts() {
    let Some(mut server) = crate::test_support::Server::start_restartable() else { return };
    let (alice, bob) = (user("alice"), user("bob"));
    let (mut phone, _) = crate::test_support::presence::device(&server, &alice, "phone").await;
    let (mut laptop, device) = crate::test_support::presence::device(&server, &bob, "laptop").await;
    phone.set_timeout(crate::test_support::ACROSS_RESTARTS);
    laptop.set_timeout(crate::test_support::ACROSS_RESTARTS);
    presence::ensure_bucket(&laptop).await.unwrap();
    let kv = DirectKv::new(&laptop, None, PRESENCE_BUCKET).await.unwrap();
    kv.put(key(&bob, device), "{}").await.unwrap();
    let phone_client = phone.client();
    let mut io = Io::new(phone);
    told(&mut io, 5, &[&bob]).await;
    let log = server.restart_logging();
    let back = async {
        while presence::ensure_bucket(&laptop).await.is_err() || kv.put(key(&bob, device), "{}").await.is_err() {}
    };
    // The bucket is gone, then bob is there again.
    let online = [&bob];
    let ((), ()) = tokio::join!(back, told(&mut io, 40, &online));
    // The server has taken all both clients sent once it answers a flush of each.
    phone_client.flush().await.unwrap();
    laptop.client().flush().await.unwrap();
    let log = std::fs::read_to_string(log).unwrap();
    assert!(log.contains("Server is ready") && !log.contains("Violation"), "{log}");
}
