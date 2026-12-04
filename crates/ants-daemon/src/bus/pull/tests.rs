//! Tests of a pull consumer the hub lost: it is created again delivering what was stored while there was none and what
//! was not settled, not what was; a hub out of reach has lost none, and one no longer pulled from stays gone.

use std::time::{Duration, SystemTime};

use ants_proto::{ChannelPost, Envelope, STREAM, UserId};
use ants_test_support::{NatsServer, eventually, free_port, human};
use async_nats::jetstream::consumer::{self, DeliverPolicy, SequenceInfo};
use async_nats::jetstream::{self, message, stream};
use futures::StreamExt as _;

use super::taken::Taken;
use super::{CONFIRM, Pull};
use crate::bus::{self, chan_consumer, double_ack, inbox_consumer, open_stream, publish_json};

const ACK_WAIT: Duration = Duration::from_secs(60);

async fn connect(server: &NatsServer) -> (jetstream::Context, stream::Stream<()>, UserId) {
    let dev: UserId = "dev-a".parse().unwrap();
    let (_, js) = bus::connect(&server.url, None, None, &dev, "test").await.unwrap();
    let stream = open_stream(&js, &dev).await.unwrap();
    (js, stream, dev)
}

async fn info(stream: &stream::Stream<()>, name: &str) -> Option<consumer::Info> {
    stream.consumer_info(name).await.ok()
}

/// The next message of `pull` and its text, whatever its request fails with before.
async fn next(pull: &mut Pull) -> (String, jetstream::Message) {
    let read = async {
        loop {
            if let Ok(msg) = pull.next().await.expect("the messages go on") {
                let value: serde_json::Value = serde_json::from_slice(&msg.payload).unwrap();
                return (value["text"].as_str().unwrap().to_owned(), msg);
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(30), read).await.expect("no message")
}

/// Pull through the loss of the consumer `name`: `first` is answered, `held` is in hand, and `gap` is stored once the
/// consumer is gone.
async fn lose(js: &jetstream::Context, name: &str, mut pull: Pull, send: impl AsyncFn(&str)) -> Pull {
    let stream = js.get_stream_no_info(STREAM).await.unwrap();
    send("first").await;
    send("held").await;
    let (text, first) = next(&mut pull).await;
    assert_eq!(text, "first");
    double_ack(&js.client(), &first).await.unwrap();
    let (text, held) = next(&mut pull).await;
    assert_eq!(text, "held");

    js.delete_consumer_from_stream(name, STREAM).await.unwrap();
    send("gap").await;
    let (text, again) = next(&mut pull).await;
    assert_eq!(text, "held", "not settled, so delivered once more");
    let (text, gap) = next(&mut pull).await;
    assert_eq!(text, "gap");
    // The copy taken before the loss gets the ack, as the daemon ignores the delivery of a message in hand.
    drop(again);
    double_ack(&js.client(), &held).await.unwrap();
    double_ack(&js.client(), &gap).await.unwrap();
    eventually("every message settled", async || {
        info(&stream, name).await.is_some_and(|i| i.num_pending == 0 && i.num_ack_pending == 0)
    })
    .await;
    send("after").await;
    let (text, after) = next(&mut pull).await;
    assert_eq!(text, "after");
    double_ack(&js.client(), &after).await.unwrap();
    pull
}

#[tokio::test]
async fn a_lost_inbox_consumer_is_created_again() {
    let Some(server) = NatsServer::start() else { return };
    let (js, stream, dev) = connect(&server).await;
    let pull = inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let send = async |text: &str| {
        let envelope = Envelope::new(human(), dev.clone(), text);
        publish_json(&js, envelope.subject(), &envelope, None).await.unwrap();
    };
    let name = ants_proto::inbox_consumer(&dev);
    let pull = lose(&js, &name, pull, send).await;
    pull.settings().set_in_hand(&stream, 7).await.unwrap();
    assert_eq!(info(&stream, &name).await.unwrap().config.max_ack_pending, 7);
    drop(pull);
    inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
}

/// One starting with what is stored from its creation on delivers the posts of the gap too, and is taken as it is by a
/// daemon started later.
#[tokio::test]
async fn a_lost_channel_consumer_is_created_again() {
    let Some(server) = NatsServer::start() else { return };
    let (js, stream, dev) = connect(&server).await;
    let send = async |text: &str| {
        let post = ChannelPost::new("general".parse().unwrap(), human(), text);
        publish_json(&js, post.subject(), &post, None).await.unwrap();
    };
    send("history").await;
    let pull = chan_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let name = ants_proto::chan_consumer(&dev);
    let pull = lose(&js, &name, pull, send).await;
    pull.settings().set_in_hand(&stream, 7).await.unwrap();
    drop(pull);
    let mut pull = chan_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let config = info(&stream, &name).await.unwrap().config;
    assert_eq!(config.max_ack_pending, 4);
    assert!(matches!(config.deliver_policy, DeliverPolicy::ByStartTime { .. }), "{config:?}");
    send("later").await;
    assert_eq!(next(&mut pull).await.0, "later");
}

#[tokio::test]
async fn a_hub_out_of_reach_has_lost_no_consumer() {
    let store = |dir: &std::path::Path| format!("jetstream {{ store_dir: {:?} }}\n", dir.join("js"));
    let Some(mut server) = NatsServer::spawn_on(free_port(), store) else { return };
    let (js, stream, dev) = connect(&server).await;
    let mut pull = inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let name = ants_proto::inbox_consumer(&dev);
    let created = info(&stream, &name).await.unwrap().created;
    server.stop();
    assert!(tokio::time::timeout(CONFIRM * 6, async { while let Some(Err(_)) = pull.next().await {} }).await.is_err());
    server.start_again();
    let envelope = Envelope::new(human(), dev.clone(), "back");
    eventually("the hub back", async || publish_json(&js, envelope.subject(), &envelope, None).await.is_ok()).await;
    assert_eq!(next(&mut pull).await.0, "back");
    assert_eq!(info(&stream, &name).await.unwrap().created, created);
}

/// As with a paused ant, or a retired one whose daemon deletes its consumers.
#[tokio::test]
async fn a_consumer_deleted_as_it_is_no_longer_pulled_from_stays_gone() {
    let Some(server) = NatsServer::start() else { return };
    let (js, stream, dev) = connect(&server).await;
    let mut pull = inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let name = ants_proto::inbox_consumer(&dev);
    js.delete_consumer_from_stream(&name, STREAM).await.unwrap();
    // Looking for it already.
    assert!(pull.next().await.unwrap().is_err());
    assert!(tokio::time::timeout(CONFIRM / 4, async { while pull.next().await.is_some() {} }).await.is_err());
    drop(pull);
    tokio::time::sleep(CONFIRM * 2).await;
    assert!(info(&stream, &name).await.is_none());
}

/// A message delivered to a request that went silent, so never taken, is not taken as settled with those around it.
#[test]
fn a_delivery_that_never_came_is_taken_once_its_consumer_was_created_again() {
    let start = SystemTime::now();
    let message = |stream_sequence: u64, consumer_sequence: u64| message::Info {
        domain: None,
        acc_hash: None,
        stream: STREAM,
        consumer: "inbox-dev-a",
        stream_sequence,
        consumer_sequence,
        delivered: 1,
        pending: 0,
        published: (start + Duration::from_secs(stream_sequence)).into(),
        token: None,
    };
    let sequence = |consumer_sequence, stream_sequence| SequenceInfo {
        consumer_sequence,
        stream_sequence,
        last_active: Some(start.into()),
    };
    // Up to 2 acked and up to 4 delivered before; 8 went missing.
    let mut taken = Taken::after(&sequence(2, 2), &sequence(4, 4));
    for (seq, delivery) in [(6, 5), (10, 7), (12, 8)] {
        assert!(taken.take(&message(seq, delivery)));
        taken.settle(&message(seq, delivery));
    }
    assert!(taken.take(&message(14, 9)), "in hand");
    taken.created_again();
    let again: Vec<u64> = (1..=8).map(|n| n * 2).filter(|seq| taken.take(&message(*seq, seq / 2))).collect();
    assert_eq!(again, [4, 8, 14, 16]);

    let recreated = message::Info { published: (start + ACK_WAIT).into(), ..message(1, 1) };
    assert!(taken.take(&recreated), "the first message of a stream created anew");
}
