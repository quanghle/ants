//! Tests of a pull consumer the hub lost: it is created again delivering what was stored while there was none and what
//! was not settled, not what was; a hub out of reach has lost none, and one no longer pulled from stays gone until it is
//! opened again, at its place; a reader stopping hands back at once what it received but never yielded; and a reader
//! whose runtime stalled keeps its request.

use std::time::{Duration, SystemTime};

use ants_proto::{ChannelPost, Envelope, STREAM, UserId};
use ants_test_support::{NatsServer, eventually, free_port, human};
use async_nats::jetstream::consumer::{self, DeliverPolicy, SequenceInfo};
use async_nats::jetstream::{self, message, stream};
use futures::StreamExt as _;

use super::taken::Taken;
use super::{CONFIRM, IDLE_HEARTBEAT, Place, Pull};
use crate::bus::{self, chan_consumer, double_ack, inbox_consumer, open_stream, publish_json};
use crate::profile::identity::Identity;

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
    let pull = chan_consumer(&stream, &dev, ACK_WAIT, 5, 4, None).await.unwrap();
    let name = ants_proto::chan_consumer(&dev);
    let pull = lose(&js, &name, pull, send).await;
    pull.settings().set_in_hand(&stream, 7).await.unwrap();
    drop(pull);
    let mut pull = chan_consumer(&stream, &dev, ACK_WAIT, 5, 4, None).await.unwrap();
    let config = info(&stream, &name).await.unwrap().config;
    assert_eq!(config.max_ack_pending, 4);
    assert!(matches!(config.deliver_policy, DeliverPolicy::ByStartTime { .. }), "{config:?}");
    send("later").await;
    assert_eq!(next(&mut pull).await.0, "later");
}

/// Its place, written at times, is that of the oldest message not settled; one of a stream created anew since starts with
/// the first message there. Opening one there already asks for nothing the server refuses.
#[tokio::test]
async fn a_channel_consumer_lost_while_nothing_pulls_from_it_starts_at_its_place() {
    let Some(server) = NatsServer::start() else { return };
    let (js, stream, dev) = connect(&server).await;
    crate::hub::create_identities(&js).await.unwrap();
    let identity = Identity::new(&js, None, &dev).await.unwrap();
    identity.ensure().await.unwrap();
    let place = || Some(Place::posts(identity.clone()).written_every(Duration::from_millis(50)));
    let stands = async || identity.read().await.unwrap().unwrap().heard.posts;
    let send = async |text: &str| {
        let post = ChannelPost::new("general".parse().unwrap(), human(), text);
        publish_json(&js, post.subject(), &post, None).await.unwrap();
    };
    let name = ants_proto::chan_consumer(&dev);
    let open = async || chan_consumer(&stream, &dev, ACK_WAIT, 5, 4, place()).await.unwrap();
    send("history").await;
    let mut pull = open().await;
    let begun = stands().await;
    assert!(begun.is_some());
    for text in ["first", "held", "later"] {
        send(text).await;
        let (taken, message) = next(&mut pull).await;
        assert_eq!(taken, text);
        if text != "held" {
            double_ack(&js.client(), &message).await.unwrap();
        }
    }
    tokio::select! {
        _ = pull.next() => unreachable!("nothing was sent"),
        () = eventually("the place written", async || stands().await > begun) => {}
    }
    drop(pull);
    js.delete_consumer_from_stream(&name, STREAM).await.unwrap();
    send("gap").await;
    let mut pull = open().await;
    for text in ["held", "later", "gap"] {
        let (taken, message) = next(&mut pull).await;
        assert_eq!(taken, text);
        double_ack(&js.client(), &message).await.unwrap();
    }
    drop(pull);

    let mut asked = js.client().subscribe("$JS.EVENT.ADVISORY.API").await.unwrap();
    drop(open().await);
    let mut seen = 0;
    while let Ok(Some(asked)) = tokio::time::timeout(Duration::from_millis(500), asked.next()).await {
        let advisory: serde_json::Value = serde_json::from_slice(&asked.payload).unwrap();
        let response = advisory["response"].as_str().unwrap();
        assert!(!response.contains("\"error\""), "{advisory}");
        seen += 1;
    }
    assert!(seen > 0, "the consumer's creation, at least");

    js.delete_stream(STREAM).await.unwrap();
    js.create_stream(crate::hub::stream_config()).await.unwrap();
    send("anew").await;
    assert_eq!(next(&mut open().await).await.0, "anew");
}

#[tokio::test]
async fn a_hub_out_of_reach_has_lost_no_consumer() {
    let store = |dir: &std::path::Path| format!("jetstream {{ store_dir: {:?} }}\n", dir.join("js"));
    let Some(mut server) = NatsServer::spawn_on(free_port(), store) else { return };
    let (js, stream, dev) = connect(&server).await;
    // Short, as the message may go to a pull request made while the hub was gone, whose reply subject nobody hears.
    let mut pull = inbox_consumer(&stream, &dev, Duration::from_secs(5), 5, 4).await.unwrap();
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

/// A reader stopping hands back the messages it received but never yielded: the next reader has them at once, not
/// after their ack wait.
#[tokio::test]
async fn messages_received_but_not_yielded_are_handed_back_at_once() {
    let Some(server) = NatsServer::start() else { return };
    let (js, stream, dev) = connect(&server).await;
    let mut pull = inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    for text in ["first", "second", "third"] {
        let envelope = Envelope::new(human(), dev.clone(), text);
        publish_json(&js, envelope.subject(), &envelope, None).await.unwrap();
    }
    let (text, first) = next(&mut pull).await;
    assert_eq!(text, "first");
    double_ack(&js.client(), &first).await.unwrap();
    let name = ants_proto::inbox_consumer(&dev);
    eventually("the rest delivered", async || {
        info(&stream, &name).await.is_some_and(|i| i.num_pending == 0 && i.num_ack_pending == 2)
    })
    .await;
    // What the server sent before the flush's answer is in the reader's buffer.
    js.client().flush().await.unwrap();
    bus::hand_back(pull).await;

    let mut pull = inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let again = tokio::time::timeout(ACK_WAIT / 4, async { [next(&mut pull).await, next(&mut pull).await] });
    let mut again = again.await.expect("handed back, not left to the ack wait");
    again.sort_by(|a, b| a.0.cmp(&b.0));
    let again: Vec<_> = again.iter().map(|(text, msg)| (text.as_str(), msg.info().unwrap().delivered)).collect();
    // Delivered once more only: not again into the stopping reader's request.
    assert_eq!(again, [("second", 2), ("third", 2)]);
}

/// A reader whose runtime stalls past two heartbeats, as under load, keeps its request: a message the stream delivers to
/// it meanwhile is yielded at once, not left to its ack wait in a request given up before its heartbeats were read.
#[tokio::test]
async fn a_reader_stalled_past_its_heartbeats_keeps_its_request() {
    let Some(server) = NatsServer::start() else { return };
    let (js, stream, dev) = connect(&server).await;
    let mut pull = inbox_consumer(&stream, &dev, ACK_WAIT, 5, 4).await.unwrap();
    let before = Envelope::new(human(), dev.clone(), "before");
    publish_json(&js, before.subject(), &before, None).await.unwrap();
    let (text, before) = next(&mut pull).await;
    assert_eq!(text, "before");
    double_ack(&js.client(), &before).await.unwrap();

    let stall = async {
        // Waiting on the request, its heartbeats timed, before the runtime stalls.
        tokio::time::sleep(IDLE_HEARTBEAT / 4).await;
        let (url, stalled) = (server.url.clone(), Envelope::new(human(), dev.clone(), "stalled"));
        let sender = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let (_, js) = bus::connect(&url, None, None, &human(), "test").await.unwrap();
                tokio::time::sleep(IDLE_HEARTBEAT).await;
                publish_json(&js, stalled.subject(), &stalled, None).await.unwrap();
            });
        });
        std::thread::sleep(IDLE_HEARTBEAT * 3);
        sender.join().unwrap();
    };
    let read = tokio::time::timeout(ACK_WAIT / 4, next(&mut pull));
    let (read, ()) = tokio::join!(read, stall);
    let (text, msg) = read.expect("yielded, not left to the ack wait");
    assert_eq!((text.as_str(), msg.info().unwrap().delivered), ("stalled", 1));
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
    ants_test_support::quiet_for(CONFIRM * 2, "the consumer, recreated, would show").await;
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
