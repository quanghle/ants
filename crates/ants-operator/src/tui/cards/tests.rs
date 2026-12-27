//! Native card reads.

use ants_proto::{Role, SESSIONS_BUCKET, THREADS_BUCKET, ThreadTitle, thread_spend_key};
use ants_tui::cards::{Cards, Spent};
use futures::StreamExt as _;

use super::*;
use crate::connection::Nats;
use crate::test_support::live::user;

/// Read until `shown` holds of what is read, within `secs`.
async fn read_until(io: &mut Io, secs: u64, shown: impl Fn(&Read) -> bool) -> Read {
    let read = async {
        loop {
            let read = io.next().await;
            if shown(&read) {
                return read;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(secs), read).await.expect("shown in time")
}

fn titled(read: &Read, thread: &ThreadId, title: &str) -> bool {
    read.titles.as_ref().is_ok_and(|titles| titles.get(thread).is_some_and(|t| t == title))
}

#[tokio::test]
async fn threads_are_shown_and_their_changes_at_once_by_no_request_of_their_own() {
    let Some(server) = ants_test_support::NatsServer::start() else { return };
    let alice = user("alice");
    let nats = Nats::new(&server.url, None, None, Some(&alice)).unwrap();
    let (client, js) = nats.connect("test").await.unwrap();
    let sessions = js.get_key_value(SESSIONS_BUCKET).await.unwrap();
    let meta = thread_meta::open(&nats, &js).await.unwrap();
    let threads: Vec<ThreadId> = (0..40).map(|_| ThreadId::generate()).collect();
    for thread in &threads {
        meta.put_title(&ThreadTitle::new(thread.clone(), "Deploy", alice.clone()).unwrap()).await.unwrap();
        let spent = r#"{"tokens":10,"cost":0.5,"total":{"tokens":30,"cost":1.0}}"#;
        sessions.put(thread_spend_key(&user("dev-a"), thread), spent.into()).await.unwrap();
    }
    meta.set_done(&threads[0], 7).await.unwrap();

    let source = Source::open(&nats, &js).await;
    let mut gets = client.subscribe("$JS.API.DIRECT.GET.>").await.unwrap();
    client.flush().await.unwrap();
    let mut io = Io::new(source);
    io.threads(&threads);
    let read = read_until(&mut io, 5, |read| read.titles.as_ref().is_ok_and(|t| t.len() == threads.len())).await;
    let (done, _) = read.meta.unwrap();
    assert_eq!(done.keys().collect::<Vec<_>>(), [&threads[0]]);
    assert_eq!(read.spend.unwrap().len(), threads.len());

    meta.put_title(&ThreadTitle::new(threads[3].clone(), "Roll back", alice).unwrap()).await.unwrap();
    // Well before the next read due.
    read_until(&mut io, 5, |read| titled(read, &threads[3], "Roll back")).await;
    client.flush().await.unwrap();
    let mut asked = Vec::new();
    while let Some(Some(get)) = gets.next().now_or_never() {
        asked.push(get.subject.to_string());
    }
    let of_threads = |s: &&String| [THREADS_BUCKET, SESSIONS_BUCKET].iter().any(|b| s.contains(b));
    assert!(asked.iter().filter(of_threads).count() < 10, "of {} threads: {asked:#?}", threads.len());
}

#[tokio::test]
async fn a_human_s_credentials_follow_the_threads_past_a_restart_of_the_server() {
    let Some(mut server) = crate::test_support::Server::start_restartable() else { return };
    let alice = user("alice");
    let creds = server.creds_as(&alice, Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (_, js) = nats.connect("test").await.unwrap();
    let meta = thread_meta::open(&nats, &js).await.unwrap();
    let thread = ThreadId::generate();
    let title = |text: &str| ThreadTitle::new(thread.clone(), text, alice.clone()).unwrap();
    meta.put_title(&title("Deploy")).await.unwrap();

    let source = Source::open(&nats, &js).await;
    let mut io = Io::new(source);
    io.threads([&thread]);
    read_until(&mut io, 5, |read| titled(read, &thread, "Deploy")).await;
    assert!(io.followed.is_some());

    let log = server.restart_logging();
    let put = async || while meta.put_title(&title("Roll back")).await.is_err() {};
    let (_, read) = tokio::join!(put(), read_until(&mut io, 40, |read| titled(read, &thread, "Roll back")));
    assert!(io.followed.is_some() && read.spend.is_ok());
    let log = std::fs::read_to_string(&log).unwrap();
    assert!(log.contains("Server is ready") && !log.contains("Violation"), "{log}");
}

#[test]
fn a_failed_read_keeps_what_was_read_and_tells_once() {
    let thread = ThreadId::generate();
    let mut cards = Cards::default();
    let spent = Spent { tokens: 10, cost: 0.25 };
    let ok = || Read {
        titles: Ok(HashMap::new()),
        meta: Ok((HashMap::new(), HashMap::new())),
        done_acting: HashMap::new(),
        spend: Ok([(thread.clone(), vec![(user("dev-a"), spent), (user("dev-b"), spent)])].into()),
        today: Ok(vec![(user("dev-a"), spent)]),
        reminders: Ok(Reminders::default()),
    };
    assert_eq!(cards.take(ok()), None);
    assert_eq!(cards.spent(&thread), Some(Spent { tokens: 20, cost: 0.5 }));
    assert_eq!(cards.spent_by(&thread, &user("dev-b")), Some(spent));
    assert_eq!(cards.today().map(|s| s.tokens), Some(10));
    let failing = || Read { spend: Err(anyhow!("no bucket")), ..ok() };
    assert_eq!(cards.take(failing()).as_deref(), Some("reading the spend: no bucket"));
    assert_eq!(cards.take(failing()), None, "told once");
    assert_eq!(cards.spent(&thread).map(|s| s.tokens), Some(20), "kept");
    assert_eq!(cards.take(ok()), None);
    assert!(cards.failed.is_empty());
}
