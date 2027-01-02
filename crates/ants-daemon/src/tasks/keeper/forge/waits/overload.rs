//! Isolated task-keeper load and answer timing, portable across release refs.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ants_proto::{Link, Requester, TaskChange, TaskDraft, TaskEvent, TaskId, TaskRecord, TaskRequest, TaskState};
use ants_test_support::{NatsServer, human};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::task::JoinSet;

use super::*;

const BASE: &str = "https://hub.example";

pub(super) async fn fixture(js: &jetstream::Context, count: usize) {
    crate::tasks::keeper::tests::with_board(js).await;
    for prefix in ["hub", "web", "ants"] {
        crate::tasks::keeper::tests::add_board(js, prefix).await;
    }
    for object in [crate::hub::Object::ForgeState, crate::hub::Object::ForgeCursors] {
        crate::hub::apply(js, &crate::hub::Finding { object, problem: crate::hub::Problem::Missing }).await.unwrap();
    }
    let stores = crate::tasks::Stores::open(js, None).await.unwrap();
    for i in 0..count {
        let prefix = ["sq", "hub", "web", "ants"][i % 4];
        let id: TaskId = format!("{prefix}-{:04}", i).parse().unwrap();
        let mut draft = TaskDraft::new(format!("load {i}"), 2);
        if i < 73 {
            draft.links.push(Link::PullRequest {
                url: format!("{BASE}/quang/ants#{}", i + 1),
                number: None,
                merged: None,
            });
        }
        let mut task = draft.task(id.clone(), &human(), Utc::now()).unwrap();
        if i >= 100 {
            task.state = TaskState::Done;
            task.reason = Some("fixture".into());
        }
        let event = TaskEvent {
            task: id.clone(),
            by: human(),
            at: Utc::now(),
            fence: None,
            request: None,
            change: TaskChange::Created { draft },
        };
        stores.tasks.put(id.key(), serde_json::to_vec(&TaskRecord { event, task }).unwrap()).await.unwrap();
    }
    let head = "abcdef1234567890abcdef1234567890abcdef12";
    for i in 0..73 {
        let key = format!("pull.quang.ants.{}", i + 1);
        let value = json!({
            "source":"s1", "at":Utc::now(), "base_url":BASE, "repo":"quang/ants", "pull":i + 1,
            "url":format!("{BASE}/quang/ants#{}", i + 1), "head":head, "state":"open", "blockers":[], "reviews":[],
            "review_status":{"head":head,"draft":false,"approval_blocked":true,"approved":false,"changes_requested":false}
        });
        stores
            .tasks
            .exact_bucket(FORGE_STATE_BUCKET)
            .await
            .unwrap()
            .put(key, serde_json::to_vec(&value).unwrap())
            .await
            .unwrap();
    }
    let meta = json!({"base_url":BASE,"covered":Utc::now(),"account":"quang"});
    stores
        .tasks
        .exact_bucket(FORGE_STATE_BUCKET)
        .await
        .unwrap()
        .put("meta.s1", serde_json::to_vec(&meta).unwrap())
        .await
        .unwrap();
}

async fn proxy(server: &str, latency: Duration) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let target = server.strip_prefix("nats://").unwrap().to_owned();
    let run = tokio::spawn(async move {
        while let Ok((incoming, _)) = listener.accept().await {
            let target = target.clone();
            tokio::spawn(async move {
                let outgoing = tokio::net::TcpStream::connect(target).await.unwrap();
                let (read, mut write) = incoming.into_split();
                let (mut from, to) = outgoing.into_split();
                let to = Arc::new(tokio::sync::Mutex::new(to));
                let forward = async move {
                    let mut read = BufReader::new(read);
                    let mut line = Vec::new();
                    let mut delayed = JoinSet::new();
                    while read.read_until(b'\n', &mut line).await.unwrap() != 0 {
                        if line.windows(b"DIRECT.GET.".len()).any(|part| part == b"DIRECT.GET.")
                            || line.windows(b"STREAM.INFO.".len()).any(|part| part == b"STREAM.INFO.")
                        {
                            let size = std::str::from_utf8(&line)
                                .ok()
                                .and_then(|line| line.split_whitespace().last()?.parse::<usize>().ok());
                            if let Some(size) = size {
                                let mut message = std::mem::take(&mut line);
                                let mut payload = vec![0; size + 2];
                                read.read_exact(&mut payload).await.unwrap();
                                message.extend(payload);
                                let to = to.clone();
                                delayed.spawn(async move {
                                    tokio::time::sleep(latency).await;
                                    let mut to = to.lock().await;
                                    let _ = to.write_all(&message).await;
                                    let _ = to.flush().await;
                                });
                                continue;
                            }
                        }
                        let mut to = to.lock().await;
                        if to.write_all(&line).await.is_err() || to.flush().await.is_err() {
                            break;
                        }
                        line.clear();
                    }
                    while delayed.join_next().await.is_some() {}
                };
                let back = async move {
                    let _ = tokio::io::copy(&mut from, &mut write).await;
                };
                tokio::select! { () = forward => {}, () = back => {} }
            });
        }
    });
    (address, run)
}

pub(super) async fn engine(js: &jetstream::Context) -> Engine {
    Engine {
        kv: DirectKv::whole(js, None, FORGE_STATE_BUCKET).await.unwrap(),
        state: std::sync::Arc::default(),
        session: "load".into(),
        view: crate::tasks::view::View::default(),
        seen: BTreeMap::new(),
        redactor: Redactor::off(),
    }
}

#[tokio::test]
#[ignore = "production-sized isolated NATS load; set ANTS_KEEPER_LOAD_DELAY_MS=15 for slow store reads"]
async fn keeper_overload_load() {
    let Some(server) = NatsServer::start() else { return };
    let (client, js) = crate::bus::connect(&server.url, None, None, &human(), "load").await.unwrap();
    fixture(&js, 9600).await;
    let (url, proxy) = proxy(
        &server.url,
        Duration::from_millis(
            std::env::var("ANTS_KEEPER_LOAD_DELAY_MS").ok().and_then(|n| n.parse().ok()).unwrap_or(0),
        ),
    )
    .await;
    let (slow_client, slow) = crate::bus::connect(&url, None, None, &human(), "load").await.unwrap();
    let keeper = Arc::new(Keeper::open(&slow, None).await.unwrap());
    let mut engine = engine(&slow).await;
    let start = Instant::now();
    let cold_request = TaskRequest::new(
        &Requester::Human(human()),
        ants_proto::TaskOp::Change {
            task: "sq-0096".parse().unwrap(),
            change: TaskChange::Noted { note: "answer during cold pass".into() },
        },
    );
    let (pass, answer) = tokio::join!(engine.pass(&keeper, &slow), async {
        let start = Instant::now();
        let outcome = keeper.answer(&cold_request).await.unwrap();
        (outcome, start.elapsed())
    });
    assert!(!pass.unwrap());
    assert!(matches!(answer.0, ants_proto::TaskOutcome::Applied { .. }));
    eprintln!("keeper-load cold pass={:?}", start.elapsed());
    eprintln!("keeper-load cold answer={:?}", answer.1);
    assert!(answer.1 < ants_proto::TASKADM_WAIT, "a task change timed out during the cold pass: {:?}", answer.1);
    let start = Instant::now();
    assert!(!engine.pass(&keeper, &slow).await.unwrap());
    eprintln!("keeper-load warm pass={:?}", start.elapsed());
    let start = Instant::now();
    keeper.repair().await.unwrap();
    eprintln!("keeper-load repair={:?}", start.elapsed());
    let request = TaskRequest::new(
        &Requester::Human(human()),
        ants_proto::TaskOp::Change {
            task: "sq-0000".parse().unwrap(),
            change: TaskChange::Noted { note: "answer".into() },
        },
    );
    let start = Instant::now();
    assert!(matches!(keeper.answer(&request).await.unwrap(), ants_proto::TaskOutcome::Applied { .. }));
    eprintln!("keeper-load answer={:?}", start.elapsed());
    queue_rebuild_answer(&keeper).await;
    let running = Arc::new(AtomicBool::new(true));
    let answers = Arc::new(std::sync::Mutex::new(Vec::new()));
    let stream = {
        let (running, answers, keeper) = (running.clone(), answers.clone(), keeper.clone());
        let forge = keeper.stores().tasks.exact_bucket(FORGE_STATE_BUCKET).await.unwrap();
        tokio::spawn(async move {
            let mut pace = tokio::time::interval(Duration::from_millis(50));
            while running.load(Ordering::SeqCst) {
                pace.tick().await;
                let value = json!({
                    "source":"s1", "at":Utc::now(), "base_url":BASE, "repo":"quang/ants", "pull":9999,
                    "url":format!("{BASE}/quang/ants#9999"), "head":"abc", "state":"open", "blockers":[], "reviews":[]
                });
                forge.put("pull.quang.ants.9999", serde_json::to_vec(&value).unwrap()).await.unwrap();
                let request = TaskRequest::new(
                    &Requester::Human(human()),
                    ants_proto::TaskOp::Change {
                        task: "sq-0096".parse().unwrap(),
                        change: TaskChange::Noted { note: "stream".into() },
                    },
                );
                let start = Instant::now();
                assert!(matches!(keeper.answer(&request).await.unwrap(), ants_proto::TaskOutcome::Applied { .. }));
                answers.lock().unwrap().push(start.elapsed());
            }
        })
    };
    let mut pace = tokio::time::interval(Duration::from_millis(60));
    let start = Instant::now();
    for _ in 0..3 {
        assert!(!engine.pass(&keeper, &slow).await.unwrap());
        pace.tick().await;
    }
    eprintln!("keeper-load stream three passes={:?}", start.elapsed());
    running.store(false, Ordering::SeqCst);
    stream.await.unwrap();
    let answers = answers.lock().unwrap();
    eprintln!("keeper-load stream answers={} max={:?}", answers.len(), answers.iter().max());
    assert!(!answers.is_empty(), "the steady stream answered no task changes");
    assert!(answers.iter().all(|latency| *latency < ants_proto::TASKADM_WAIT), "a task change timed out: {answers:?}");
    let _ = (client, slow_client);
    proxy.abort();
}

async fn queue_rebuild_answer(keeper: &Arc<Keeper>) {
    let queue = &keeper.stores().queue;
    let mut queued = Vec::new();
    queue.scan(">", |key, _| queued.push(key.to_owned())).await.unwrap();
    for key in queued {
        queue.delete(&key).await.unwrap();
    }
    keeper.repair_queue_race.store(true, Ordering::SeqCst);
    let gated = keeper.repair_in_queue.notified();
    let repairing_keeper = keeper.clone();
    let repairing = tokio::spawn(async move { repairing_keeper.repair().await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), gated).await.expect("repair reached the queue lock");
    keeper.queue_wait_race.store(true, Ordering::SeqCst);
    let queued = keeper.queue_waiting.notified();
    let request = TaskRequest::new(
        &Requester::Human(human()),
        ants_proto::TaskOp::Change {
            task: "sq-0000".parse().unwrap(),
            change: TaskChange::Noted { note: "answer behind full queue rebuild".into() },
        },
    );
    let answering_keeper = keeper.clone();
    let answering = tokio::spawn(async move { answering_keeper.answer(&request).await.unwrap() });
    tokio::time::timeout(Duration::from_secs(5), queued).await.expect("task reached the held queue");
    let start = Instant::now();
    keeper.repair_queue_continue.notify_one();
    let (written, (answer, waited)) = tokio::join!(repairing, async { (answering.await, start.elapsed()) });
    let written = written.unwrap();
    eprintln!("keeper-load answer behind full rebuild={waited:?} entries={written}");
    assert!(written > 0, "the repair did not rebuild any queue entries");
    assert!(matches!(answer.unwrap(), ants_proto::TaskOutcome::Applied { .. }));
    assert!(waited < ants_proto::TASKADM_WAIT, "a task change timed out behind the full queue rebuild");
}
