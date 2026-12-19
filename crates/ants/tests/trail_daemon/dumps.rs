//! A run's dumped state put apart from its session record, once for each state: the records put as the calls it waits
//! on change name the state rather than repeat it. A restarted conductor continues from the state its record names: past
//! a put the daemon stopped in, past messages a stream relayed onto the record or the state, and from a record holding
//! its state as every record did before; a record naming a state that does not match keeps its run unrestored, intact.

use futures::TryStreamExt as _;

use super::*;

/// The messages stored under each key of `run` matching `tail` (`session`, `dump.*`), by key.
async fn stored(js: &async_nats::jetstream::Context, run: &RunId, tail: &str) -> Vec<(String, usize)> {
    let stream = js.get_stream(format!("KV_{TRAIL_RUNS_BUCKET}")).await.unwrap();
    let filter = subject::kv(TRAIL_RUNS_BUCKET, format_args!("{}.{tail}", trail_run_key(&ant("lead"), run)));
    let mut counts: Vec<(String, usize)> =
        stream.info_with_subjects(filter).await.unwrap().try_collect().await.unwrap();
    counts.sort();
    counts
}

/// Store a message on `key` as a stream relays one, carrying the headers it adds to what it sends.
async fn relay(js: &async_nats::jetstream::Context, key: &str) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Stream", "ANTS");
    headers.insert("Nats-Subject", "ants.inbox.lead");
    headers.insert("Nats-Sequence", "1");
    let subject = subject::kv(TRAIL_RUNS_BUCKET, key);
    js.publish_with_headers(subject, headers, "{}".into()).await.unwrap().await.unwrap();
}

#[tokio::test]
async fn a_pass_puts_its_state_once_however_often_its_record_changes() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let script = r#"await parallel(agent("a", ant="dev"), agent("b", ant="ops"), agent("c", ant="qa"))"#;
    let run = lead.start(script, TrailLimits::default()).await;
    let steps = [lead.step().await, lead.step().await, lead.step().await];
    eventually("the steps are stored sent", async || {
        let pending = lead.session(&run).await.0.pending;
        pending.len() == 3 && pending.iter().all(|call| call.sent)
    })
    .await;
    let runs = DirectKv::new(&lead.js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    let record = runs.get(trail_session_key(&ant("lead"), &run)).await.unwrap().unwrap();
    let record: TrailSession = serde_json::from_slice(&record).unwrap();
    assert_eq!(record.session, "", "the record repeats no state");
    let digest = record.dump.expect("the record names its state");
    let state = runs.get(trail_dump_key(&ant("lead"), &run, &digest)).await.unwrap().unwrap();
    assert_eq!(TrailSession::digest(&state), digest);

    let records: usize = stored(&lead.js, &run, "session").await.iter().map(|(_, n)| n).sum();
    let dumps = stored(&lead.js, &run, "dump.*").await;
    assert!(records > 1, "the record is put again as the steps go out and are marked sent: {records}");
    assert!(dumps.iter().all(|(_, n)| *n == 1), "each state is put once: {dumps:?}");
    assert!(dumps.len() < records, "fewer states than records: {} of {records}", dumps.len());

    for step in &steps {
        assert!(lead.reply(step, &step.text.to_uppercase()).await);
    }
    assert_eq!(lead.ended(&run).await, RunState::Done { result: json!(["A", "B", "C"]) });
    let dumps = stored(&lead.js, &run, "dump.*").await;
    assert!(dumps.iter().all(|(_, n)| *n == 1), "each state is put once: {dumps:?}");
}

#[tokio::test]
async fn a_restarted_conductor_continues_from_the_state_its_record_names_and_puts_it_no_second_time() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let (run, b) = Box::pin(second_step_stored(&mut lead, TWO_STEPS)).await;
    let js = lead.js.clone();
    let dumps = stored(&js, &run, "dump.*").await;
    drop(lead);

    let again = conductor(&server, &ants_binary(), Vec::new()).await;
    eventually("the run is continued", async || again.trails.unfinished().iter().any(|h| h.run == run)).await;
    again.trails.settled().await;
    assert_eq!(stored(&js, &run, "dump.*").await, dumps, "the state restored is not put again");
    assert!(again.reply(&b, "B").await);
    assert_eq!(again.ended(&run).await, RunState::Done { result: json!("AB") });
}

#[tokio::test]
async fn a_record_not_put_after_its_state_leaves_the_run_at_the_state_its_last_record_names() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start(TWO_STEPS, TrailLimits::default()).await;
    let a = lead.step().await;
    eventually("the step is stored sent", async || lead.session(&run).await.0.pending.iter().all(|call| call.sent))
        .await;
    let runs = DirectKv::new(&lead.js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    let key = trail_session_key(&ant("lead"), &run);
    let waiting_on_a = runs.get(&key).await.unwrap().unwrap();
    assert!(lead.reply(&a, "A").await);
    let b = lead.step().await;
    eventually("the second step is stored sent", async || {
        lead.session(&run).await.0.pending.iter().any(|call| call.message == b.id && call.sent)
    })
    .await;
    lead.serving.abort();
    drop(lead);
    // As a daemon stopped after putting the state that waits on b, before the record naming it and so before acking a's
    // answer, which comes again.
    runs.put(&key, waiting_on_a).await.unwrap();

    let mut again = conductor(&server, &ants_binary(), Vec::new()).await;
    assert!(again.reply(&a, "A").await, "the answer delivered again answers the step the record waits on");
    let b_again = again.step().await;
    assert_eq!((&b_again.to, b_again.text.as_str()), (&ant("ops"), "b"), "the run goes on from its answer to a");
    assert!(again.reply(&b_again, "B").await);
    assert_eq!(again.ended(&run).await, RunState::Done { result: json!("AB") });
    let dumps = stored(&again.js, &run, "dump.*").await;
    assert!(dumps.iter().all(|(_, n)| *n <= 2), "a state put again is put under the same key: {dumps:?}");
}

#[tokio::test]
async fn messages_relayed_onto_the_record_and_its_state_hide_neither() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let (run, b) = Box::pin(second_step_stored(&mut lead, TWO_STEPS)).await;
    let js = lead.js.clone();
    let digest = lead.session(&run).await.0.dump.expect("the record names its state");
    drop(lead);
    relay(&js, &trail_session_key(&ant("lead"), &run)).await;
    relay(&js, &trail_dump_key(&ant("lead"), &run, &digest)).await;

    let again = conductor(&server, &ants_binary(), Vec::new()).await;
    assert!(again.reply(&b, "B").await, "the run is continued past the relayed messages");
    assert_eq!(again.ended(&run).await, RunState::Done { result: json!("AB") });
}

#[tokio::test]
async fn a_record_holding_its_state_continues_and_its_next_record_puts_the_state_apart() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let run = lead.start(TWO_STEPS, TrailLimits::default()).await;
    let a = lead.step().await;
    eventually("the step is stored sent", async || lead.session(&run).await.0.pending.iter().all(|call| call.sent))
        .await;
    lead.serving.abort();
    let (stored, state) = lead.session(&run).await;
    lead.put_session(&run, stored, &state).await;
    drop(lead);

    let mut again = conductor(&server, &ants_binary(), Vec::new()).await;
    assert!(again.reply(&a, "A").await);
    let b = again.step().await;
    eventually("the second step is stored sent", async || {
        let (stored, _) = again.session(&run).await;
        stored.dump.is_some() && stored.pending.iter().any(|call| call.message == b.id && call.sent)
    })
    .await;
    assert!(again.reply(&b, "B").await);
    assert_eq!(again.ended(&run).await, RunState::Done { result: json!("AB") });
}

#[tokio::test]
async fn a_record_naming_a_state_that_does_not_match_keeps_its_run_until_the_state_is_back() {
    let Some(server) = NatsServer::start() else { return };
    init(&server).await;
    let mut lead = conductor(&server, &ants_binary(), Vec::new()).await;
    let (run, b) = Box::pin(second_step_stored(&mut lead, TWO_STEPS)).await;
    let digest = lead.session(&run).await.0.dump.expect("the record names its state");
    let runs = DirectKv::new(&lead.js, None, TRAIL_RUNS_BUCKET).await.unwrap();
    drop(lead);
    let key = trail_dump_key(&ant("lead"), &run, &digest);
    let kept = runs.get(&key).await.unwrap().unwrap();
    runs.put(&key, b"{}".to_vec()).await.unwrap();

    let again = conductor(&server, &ants_binary(), Vec::new()).await;
    again.trails.settled().await;
    assert!(!again.trails.unfinished().iter().any(|h| h.run == run), "the run is not continued from another state");
    let reply = b.reply(b.to.clone(), "B", Role::Ant).unwrap();
    let e = again.trails.take(&reply).await.expect_err("the reply waits for its run");
    assert!(format!("{e:#}").contains(&format!("continuing run {run}")), "{e:#}");
    assert!(!again.header(&run).await.state.finished(), "the run is kept as it was");

    runs.put(&key, kept).await.unwrap();
    assert!(again.trails.take(&reply).await.unwrap(), "the reply delivered again answers the step");
    assert_eq!(again.ended(&run).await, RunState::Done { result: json!("AB") });
}
