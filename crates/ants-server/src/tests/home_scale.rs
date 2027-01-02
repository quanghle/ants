//! Home's fixed ANTS cut, batched state and approval reads, and opt-in 200k-message timing.
//!
//! Run `cargo test --release -p ants-server --lib home_cold_200k -- --ignored --nocapture`.
//! It seeds 200,000 messages over 5,000 threads, 2,000 done states and 1,000 approvals; the exact count is 3,500
//! and the cold cut must take under two seconds.

use super::*;
use std::time::{Duration, Instant};

async fn fixture() -> Option<(ants_test_support::NatsServer, Fixture, Service, async_nats::jetstream::Context)> {
    let nats = ants_test_support::NatsServer::start()?;
    let f = Fixture::new().await;
    let service_key = KeyPair::new_user();
    let creds = f.state.join("home-scale.creds");
    credentials(&creds, &f.jwt(&service_key, "server", "server"), &service_key);
    let (service, _, task) = messaging_service(&f, &nats, &creds).await;
    let js = service.state.bus.as_ref().unwrap().connect().await.unwrap().clone();
    task.abort();
    let _ = task.await;
    Some((nats, f, service, js))
}

async fn publish(js: &async_nats::jetstream::Context, subject: String, body: Vec<u8>) {
    js.publish(subject, body.into()).await.unwrap().await.unwrap();
}

async fn home(service: &Service, f: &Fixture, js: &async_nats::jetstream::Context) -> api::Home {
    let colony = service.colony(&f.account.public_key()).unwrap();
    messaging::compute_home_at(js, None, &colony, &"alice".parse().unwrap(), Utc::now).await.unwrap().0
}

async fn observed_reads(
    observed: &mut async_nats::Subscriber,
) -> (std::collections::BTreeMap<String, usize>, Vec<String>, Vec<String>) {
    let mut filters = std::collections::BTreeMap::new();
    let mut decisions = Vec::new();
    let mut dones = Vec::new();
    while let Ok(Some(message)) = tokio::time::timeout(Duration::from_millis(50), observed.next()).await {
        let Ok(request) = serde_json::from_slice::<Value>(&message.payload) else { continue };
        if message.subject.as_str() == "$JS.API.DIRECT.GET.ANTS" {
            if let Some(filter) = request["next_by_subj"].as_str() {
                *filters.entry(filter.to_owned()).or_insert(0) += 1;
            }
            if let Some(subjects) = request["multi_last"].as_array() {
                decisions.extend(subjects.iter().map(|subject| subject.as_str().unwrap().to_owned()));
            }
        } else if message.subject.as_str() == "$JS.API.DIRECT.GET.KV_ants_threads"
            && let Some(subjects) = request["multi_last"].as_array()
        {
            dones.extend(subjects.iter().map(|subject| subject.as_str().unwrap().to_owned()));
        }
    }
    (filters, decisions, dones)
}

#[tokio::test]
async fn home_reads_fixed_ants_once_and_batches_done_and_active_decisions() {
    let Some((nats, f, service, js)) = fixture().await else { return };
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let bob_entry = HumanEntry::new(bob.clone());
    humans.put(bob_entry.key(), serde_json::to_vec(&bob_entry).unwrap()).await.unwrap();
    let threads = DirectKv::new(&js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    let mut done_threads = Vec::new();
    for i in 0..4 {
        let thread = ThreadId::generate();
        let message =
            ants_proto::Envelope::on_thread(thread.clone(), bob.clone(), alice.clone(), format!("message {i}"));
        publish(&js, message.subject(), serde_json::to_vec(&message).unwrap()).await;
        let done = ants_proto::ThreadDone::new(thread.clone(), alice.clone(), ants_proto::LogSeq::of_stream(1_000));
        threads.put(ants_proto::done_key(&thread), serde_json::to_vec(&done).unwrap()).await.unwrap();
        done_threads.push(thread);
    }
    let post_thread = ThreadId::generate();
    let post = ants_proto::ChannelPost::on_thread("ops".parse().unwrap(), post_thread.clone(), ant.clone(), "post");
    publish(&js, post.subject(), serde_json::to_vec(&post).unwrap()).await;
    let note_thread = ThreadId::generate();
    let note = ants_proto::NotesPost::new(note_thread.clone(), ant.clone(), "note");
    publish(&js, note.subject(), serde_json::to_vec(&note).unwrap()).await;
    let mut active = Vec::new();
    for i in 0..3 {
        let mut request = ants_proto::ApprovalRequest::new(
            ant.clone(),
            ThreadId::generate(),
            ants_proto::ToolCall { kind: "execute".into(), title: format!("tool {i}"), ..Default::default() },
            vec![ants_proto::Verdict::AllowOnce],
            Duration::from_secs(60),
        );
        request.human = Some(alice.clone());
        publish(&js, request.subject(), serde_json::to_vec(&request).unwrap()).await;
        active.push(request);
    }
    let decision = active[0].decide(ants_proto::Verdict::AllowOnce);
    publish(&js, decision.subject(), serde_json::to_vec(&decision).unwrap()).await;
    let mut expired = active[1].clone();
    expired.id = Uuid::now_v7();
    expired.expires_at = Utc::now() - chrono::Duration::seconds(1);
    publish(&js, expired.subject(), serde_json::to_vec(&expired).unwrap()).await;
    let mut cancelled = active[2].clone();
    cancelled.id = Uuid::now_v7();
    cancelled.cancelled_at = Some(Utc::now());
    publish(&js, cancelled.subject(), serde_json::to_vec(&cancelled).unwrap()).await;
    for request in [&expired, &cancelled] {
        publish(&js, request.decision_subject(), b"not JSON".to_vec()).await;
    }
    let client = async_nats::connect(&nats.url).await.unwrap();
    #[expect(clippy::disallowed_methods, reason = "observing the Home reads' direct-get requests")]
    let mut observed = client.subscribe("$JS.API.DIRECT.GET.>").await.unwrap();
    let value = home(&service, &f, &js).await;
    assert_eq!(
        value.count,
        Some(2),
        "done hides the inbox messages, and only the two unsettled active requests remain"
    );
    assert!(value.items.iter().all(|item| !done_threads.iter().any(|thread| item.thread == thread.to_string())));
    let (filters, decisions, dones) = observed_reads(&mut observed).await;
    for filter in [
        ants_proto::subject::inbox_of(&alice),
        ants_proto::subject::ALL_CHANNELS.to_owned(),
        ants_proto::subject::ALL_NOTES.to_owned(),
        ants_proto::subject::ALL_APPROVAL_REQUESTS.to_owned(),
    ] {
        assert_eq!(filters.get(&filter), Some(&1), "each ANTS filter is read once for the fixed cut: {filters:?}");
    }
    assert_eq!(dones, ["$KV.ants_threads.done.*", "$KV.ants_threads.done.*"]);
    assert_eq!(
        decisions,
        active
            .iter()
            .map(ants_proto::ApprovalRequest::decision_subject)
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    );
    let head = js.get_stream(ants_proto::STREAM).await.unwrap().get_info().await.unwrap().state.last_sequence;
    let subject = active[1].decision_subject();
    assert!(ants_daemon::stream::reading::lasts_until(&js, vec![subject.clone()], head).await.unwrap().is_empty());
    let later = active[1].decide(ants_proto::Verdict::AllowOnce);
    publish(&js, later.subject(), serde_json::to_vec(&later).unwrap()).await;
    assert!(ants_daemon::stream::reading::lasts_until(&js, vec![subject.clone()], head).await.unwrap().is_empty());
    let latest = js.get_stream(ants_proto::STREAM).await.unwrap().get_info().await.unwrap().state.last_sequence;
    let messages = ants_daemon::stream::reading::lasts_until(&js, vec![subject], latest).await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(serde_json::from_slice::<ants_proto::ApprovalDecision>(&messages[0].payload).unwrap(), later);
}

#[tokio::test]
async fn home_decisions_cross_the_1024_subject_batch_boundary() {
    let Some((nats, f, service, js)) = fixture().await else { return };
    let alice: UserId = "alice".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let mut requests = Vec::new();
    let mut acks = Vec::new();
    for index in 0..ants_client::lasts::MULTI_LAST_MAX + 1 {
        let request = ants_proto::ApprovalRequest::new(
            ant.clone(),
            ThreadId::generate(),
            ants_proto::ToolCall { kind: "execute".into(), title: format!("tool {index}"), ..Default::default() },
            vec![ants_proto::Verdict::AllowOnce],
            Duration::from_secs(60),
        )
        .for_human(Some(alice.clone()), None);
        acks.push(js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap());
        requests.push(request);
    }
    for ack in acks {
        ack.await.unwrap();
    }
    requests.sort_unstable_by_key(ants_proto::ApprovalRequest::decision_subject);
    let decided = requests.last().unwrap().decide(ants_proto::Verdict::AllowOnce);
    publish(&js, decided.subject(), serde_json::to_vec(&decided).unwrap()).await;
    let client = async_nats::connect(&nats.url).await.unwrap();
    #[expect(clippy::disallowed_methods, reason = "observing Home's second direct-get decision batch")]
    let mut observed = client.subscribe("$JS.API.DIRECT.GET.ANTS").await.unwrap();
    let value = home(&service, &f, &js).await;
    assert_eq!(value.count, Some(ants_client::lasts::MULTI_LAST_MAX as u64));
    assert!(!value.items.iter().any(|item| item.thread == requests.last().unwrap().thread_id.to_string()));
    let mut batches = Vec::new();
    while let Ok(Some(message)) = tokio::time::timeout(Duration::from_millis(50), observed.next()).await {
        let Ok(payload) = serde_json::from_slice::<Value>(&message.payload) else { continue };
        if let Some(subjects) = payload["multi_last"].as_array() {
            batches.push(subjects.iter().map(|subject| subject.as_str().unwrap().to_owned()).collect::<Vec<_>>());
        }
    }
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), ants_client::lasts::MULTI_LAST_MAX);
    assert_eq!(batches[1], [decided.subject()]);
}

#[tokio::test]
#[ignore = "200k ANTS messages over 5,000 threads; run in release with --nocapture"]
async fn home_cold_200k() {
    let Some((_nats, f, service, js)) = fixture().await else { return };
    let alice: UserId = "alice".parse().unwrap();
    let bob: UserId = "bob".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let humans = DirectKv::new(&js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
    let bob_entry = HumanEntry::new(bob.clone());
    humans.put(bob_entry.key(), serde_json::to_vec(&bob_entry).unwrap()).await.unwrap();
    let threads: Vec<_> = (0..5_000).map(|_| ThreadId::generate()).collect();
    let mut acks = Vec::with_capacity(256);
    for index in 0..200_000 {
        let thread = &threads[index % threads.len()];
        let (subject, body) = match (index / threads.len() + index % threads.len()) % 4 {
            0 | 1 => {
                let message = ants_proto::Envelope::on_thread(
                    thread.clone(),
                    bob.clone(),
                    alice.clone(),
                    format!("message {index} {}", "m".repeat(128)),
                );
                (message.subject(), serde_json::to_vec(&message).unwrap())
            }
            2 => {
                let post = ants_proto::ChannelPost::on_thread(
                    "ops".parse().unwrap(),
                    thread.clone(),
                    ant.clone(),
                    format!("post {index} {}", "m".repeat(128)),
                );
                (post.subject(), serde_json::to_vec(&post).unwrap())
            }
            _ => {
                let post = ants_proto::NotesPost::new(
                    thread.clone(),
                    ant.clone(),
                    format!("note {index} {}", "m".repeat(128)),
                );
                (post.subject(), serde_json::to_vec(&post).unwrap())
            }
        };
        acks.push(js.publish(subject, body.into()).await.unwrap());
        if acks.len() == 256 {
            for ack in acks.drain(..) {
                ack.await.unwrap();
            }
        }
    }
    for ack in acks {
        ack.await.unwrap();
    }
    let kv = DirectKv::new(&js, None, ants_proto::THREADS_BUCKET).await.unwrap();
    for thread in &threads[..2_000] {
        let done = ants_proto::ThreadDone::new(thread.clone(), alice.clone(), ants_proto::LogSeq::of_stream(200_000));
        kv.put(ants_proto::done_key(thread), serde_json::to_vec(&done).unwrap()).await.unwrap();
    }
    let mut acks = Vec::new();
    for (index, thread) in threads.iter().take(1_000).enumerate() {
        let request = ants_proto::ApprovalRequest::new(
            ant.clone(),
            thread.clone(),
            ants_proto::ToolCall { kind: "execute".into(), title: format!("tool {index}"), ..Default::default() },
            vec![ants_proto::Verdict::AllowOnce],
            Duration::from_secs(3_600),
        )
        .for_human(Some(alice.clone()), None);
        acks.push(js.publish(request.subject(), serde_json::to_vec(&request).unwrap().into()).await.unwrap());
        if index % 2 == 0 {
            let decision = request.decide(ants_proto::Verdict::AllowOnce);
            acks.push(js.publish(decision.subject(), serde_json::to_vec(&decision).unwrap().into()).await.unwrap());
        }
        if acks.len() >= 256 {
            for ack in acks.drain(..) {
                ack.await.unwrap();
            }
        }
    }
    for ack in acks {
        ack.await.unwrap();
    }
    let start = Instant::now();
    let value = home(&service, &f, &js).await;
    let elapsed = start.elapsed();
    eprintln!("cold Home 200k messages / 5,000 threads: {elapsed:?}");
    assert_eq!(value.count, Some(3_500));
    assert!(elapsed < Duration::from_secs(2), "cold Home took {elapsed:?}");
}
