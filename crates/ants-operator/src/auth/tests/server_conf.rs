//! The nats-server feature flags the server.conf of `ants-server auth init` turns on: v2 ack and flow control subjects, the
//! only ones credentials allow, and v2 JetStream API replies, which hub outbox sourcing needs.

use super::*;

#[test]
fn server_conf_turns_on_both_feature_flags_in_one_block() {
    let dir = ants_test_support::scratch_dir("server-conf-flags");
    init(&dir).unwrap();
    let conf = fs::read_to_string(dir.join(SERVER_CONF)).unwrap();
    let flags: Vec<_> = conf.lines().filter(|line| line.starts_with("feature_flags")).collect();
    assert_eq!(flags, ["feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true }"]);
    ants_test_support::remove_scratch(&dir);
}

#[tokio::test]
async fn a_server_on_server_conf_alone_acks_with_v2_subjects() {
    let Some(server) = Server::start() else { return };
    let nats_conf = fs::read_to_string(server.dir().join("nats.conf")).unwrap();
    assert!(!nats_conf.contains("js_ack_fc_v2"), "the flag comes from server.conf only: {nats_conf}");
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (_h, h_js) = server.connect(&human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    let (_a, a_js) = server.connect(&dev_a).await;
    let mut inbox =
        bus::inbox_consumer(&bus::open_stream(&a_js, &dev_a).await.unwrap(), &dev_a, WAIT, 5, 1).await.unwrap();
    bus::publish(&h_js, &Envelope::new(human, dev_a.clone(), "ack me")).await.unwrap();

    let msg = timeout(WAIT, inbox.next()).await.unwrap().unwrap().unwrap();
    let reply = msg.reply.as_ref().map_or_default(ToString::to_string);
    // v2: $JS.ACK.<domain>.<account hash>.<stream>.<consumer>.<delivered>.<stream seq>.<consumer seq>.<time>.<pending>.<token>
    assert_eq!(reply.split('.').nth(4), Some(STREAM), "a v2 ack subject: {reply}");
    msg.double_ack().await.expect("the credentials may ack with v2 subjects");
}

#[tokio::test]
async fn a_hub_block_before_the_include_is_replaced_by_server_conf() {
    // The layout of contrib/'s node.sh before this change: the hub's own block first, then the include.
    let Some(server) = Server::start_flags_before_include("feature_flags { js_ack_fc_v2: false }") else { return };
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (_h, h_js) = server.connect(&human).await;
    bus::ensure_stream(&h_js).await.unwrap();
    let (_a, a_js) = server.connect(&dev_a).await;
    let mut inbox =
        bus::inbox_consumer(&bus::open_stream(&a_js, &dev_a).await.unwrap(), &dev_a, WAIT, 5, 1).await.unwrap();
    bus::publish(&h_js, &Envelope::new(human, dev_a.clone(), "ack me")).await.unwrap();

    let msg = timeout(WAIT, inbox.next()).await.unwrap().unwrap().unwrap();
    let reply = msg.reply.as_ref().map_or_default(ToString::to_string);
    assert_eq!(reply.split('.').nth(4), Some(STREAM), "server.conf's block, coming last, wins: {reply}");
}

#[test]
fn server_conf_says_the_last_feature_flags_block_wins() {
    let dir = ants_test_support::scratch_dir("server-conf-last-wins");
    init(&dir).unwrap();
    let conf = fs::read_to_string(dir.join(SERVER_CONF)).unwrap();
    assert!(conf.contains("comes last"), "{conf}");
    assert!(!conf.contains("of the including configuration replaces this one"), "{conf}");
    ants_test_support::remove_scratch(&dir);
}

#[test]
fn copying_server_conf_says_to_restart_when_it_changes_the_flags() {
    // nats-server rejects a reload changing feature_flags whole, so the revocations it carried would not apply.
    assert!(RELOAD_SERVER_CONF.starts_with("reload it (SIGHUP), or restart it if the copy changes its feature flags"));
    assert!(HUB_FLAGS_FIX.contains("js_ack_fc_v2: true, js_api_reply_v2: true"));
}
