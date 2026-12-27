//! Chat task-board polling: unchanged reads download revisions, not tasks; changed records and reconnects update the view.

use std::sync::atomic::Ordering;
use std::time::Duration;

use ants_daemon::hub;
use ants_proto::{
    Assignee, BoardPause, DueReason, TaskChange, TaskDraft, TaskEvent, TaskKind, TaskRecord, Uuid, subject,
};
use chrono::Utc;

use super::*;
use crate::test_support::Server;
use crate::tui::reads::Reads;
use ants_proto::{Board, Task, TaskDue};
use ants_tui::reads::Read;

async fn setup() -> Option<(Server, async_nats::Client, jetstream::Context, jetstream::Context)> {
    let server = Server::start()?;
    let (client, js) = server.connect(&ants_test_support::human()).await;
    let (_, keeper) = server.keeper().await;
    for config in [hub::tasks_config(), hub::boards_config(), hub::task_queue_config()] {
        js.create_stream(config).await.unwrap();
    }
    Some((server, client, js, keeper))
}

fn board(prefix: &str) -> Board {
    Board {
        prefix: prefix.parse().unwrap(),
        title: prefix.to_owned(),
        description: None,
        team: ants_test_support::user("team"),
        owner: ants_test_support::human(),
        created_by: ants_test_support::human(),
        created_at: Utc::now(),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    }
}

async fn write_board(js: &jetstream::Context, board: &Board) {
    let bytes = serde_json::to_vec(board).unwrap();
    js.publish(subject::kv(BOARDS_BUCKET, board.prefix.as_str()), bytes.into()).await.unwrap().await.unwrap();
}

fn task(prefix: &str, base: &str, body: usize) -> Task {
    let mut draft = TaskDraft::new(base, 2);
    draft.body = "x".repeat(body);
    draft.task(format!("{prefix}-{base}").parse().unwrap(), &ants_test_support::human(), Utc::now()).unwrap()
}

async fn write_task(js: &jetstream::Context, task: &Task, change: TaskChange) {
    let event = TaskEvent {
        task: task.id.clone(),
        by: ants_test_support::human(),
        at: Utc::now(),
        fence: None,
        request: Some(Uuid::now_v7()),
        change,
    };
    let record = TaskRecord { event, task: task.clone() };
    let bytes = serde_json::to_vec(&record).unwrap();
    js.publish(subject::kv(TASKS_BUCKET, task.id.key()), bytes.into()).await.unwrap().await.unwrap();
}

async fn create(js: &jetstream::Context, task: &Task) {
    let mut draft = TaskDraft::new(&task.title, task.priority);
    draft.body.clone_from(&task.body);
    write_task(js, task, TaskChange::Created { draft }).await;
}

fn due(task: &Task) -> TaskDue {
    TaskDue {
        task: task.id.clone(),
        holder: Assignee::Human { human: ants_test_support::human() },
        reason: DueReason::Ready,
        priority: task.priority,
        created_at: task.created_at,
        kind: TaskKind::Task,
        area: None,
        thread: None,
        since: Utc::now(),
        fence: None,
        wait: None,
        dispatch_rank: 3,
        focus_seq: 0,
    }
}

async fn write_due(js: &jetstream::Context, due: &TaskDue) {
    let bytes = serde_json::to_vec(due).unwrap();
    js.publish(subject::kv(TASK_QUEUE_BUCKET, due.key()), bytes.into()).await.unwrap().await.unwrap();
}

async fn poll(js: &jetstream::Context, cursor: Option<Cursor>) -> BoardRead {
    read(js.clone(), None, cursor).await.unwrap()
}

fn snapshot(read: BoardRead) -> (Cursor, Boards) {
    let Some(Read::Boards(boards)) = read.change else { panic!("expected a full board snapshot") };
    (read.cursor, boards)
}

fn delta(read: BoardRead) -> (Cursor, BoardChanges) {
    let Some(Read::BoardChanges(changes)) = read.change else { panic!("expected changed board records") };
    (read.cursor, changes)
}

fn bytes(client: &async_nats::Client) -> u64 {
    client.statistics().in_bytes.load(Ordering::Relaxed)
}

#[test]
fn deltas_refresh_sidebar_counts_when_the_model_takes_them() {
    use crate::test_support::{live::at, render::rendered};
    use crate::tui::{nav, test_support::model};
    use ants_proto::{TaskSet, TaskState};

    let mut m = model();
    let first = task("one", "a", 0);
    let mut triage = task("one", "b", 0);
    triage.untrusted = true;
    let other = task("two", "a", 0);
    let boards =
        Boards::new(vec![board("one"), board("two")], TaskSet::new([first.clone(), triage.clone(), other]), Vec::new());
    m.read(Read::Boards(boards), at(0));
    let row = |m: &crate::tui::model::Model, prefix: &str| {
        let shown = rendered(60, 30, |f| nav::draw(f, f.area(), &m.data, &m.ui, &m.nav, at(1), false));
        shown
            .lines()
            .find_map(|line| line.trim_matches(|c: char| c == '│' || c == ' ').strip_prefix(prefix))
            .unwrap()
            .to_owned()
    };
    assert_eq!(row(&m, "board one"), " 2 1 triage");
    assert_eq!(row(&m, "board two"), " 1");

    let mut changed = first.clone();
    changed.state = TaskState::Stalled;
    triage.state = TaskState::Done;
    m.read(
        Read::BoardChanges(BoardChanges {
            tasks: vec![(first.id.key(), Some(changed)), (triage.id.key(), Some(triage))],
            ..BoardChanges::default()
        }),
        at(1),
    );
    assert_eq!(row(&m, "board one"), " 1 1 stalled");
    assert_eq!(row(&m, "board two"), " 1");

    m.read(
        Read::BoardChanges(BoardChanges {
            tasks: vec![(first.id.key(), None)],
            boards: vec![("two".to_owned(), None)],
            ..BoardChanges::default()
        }),
        at(2),
    );
    assert_eq!(row(&m, "board one"), "");
    assert!(m.data.boards.as_ref().unwrap().board(&"two".parse().unwrap()).is_none());
    assert_eq!(m.data.boards.as_ref().unwrap().set.tasks().count(), 1);
}

#[tokio::test]
async fn unchanged_board_polls_download_revisions_not_the_tasks_again() {
    let Some((_server, client, js, keeper)) = setup().await else { return };
    write_board(&js, &board("one")).await;
    write_board(&js, &board("two")).await;
    for n in 0..64 {
        let prefix = if n % 2 == 0 { "one" } else { "two" };
        let task = task(prefix, &format!("t{n}"), 12_000);
        create(&keeper, &task).await;
    }
    let before = bytes(&client);
    let (cursor, boards) = snapshot(poll(&js, None).await);
    let initial = bytes(&client) - before;
    assert_eq!(boards.set.tasks().count(), 64);
    assert!(initial > 700_000, "initial snapshot bytes: {initial}");
    let before = bytes(&client);
    let mut cursor = cursor;
    for _ in 0..6 {
        let read = poll(&js, Some(cursor)).await;
        assert!(read.change.is_none(), "unchanged tasks must not be sent to the model");
        cursor = read.cursor;
    }
    let per_minute = bytes(&client) - before;
    assert!(per_minute < 64_000, "unchanged minute downloaded {per_minute} bytes");
    let stores = Stores::open(&js, None).await.unwrap();
    let before = bytes(&client);
    for _ in 0..6 {
        let (_, read) = crate::tasks::read_all_with_queue(&stores).await.unwrap();
        assert_eq!(read.tasks.len(), 64);
    }
    let legacy = bytes(&client) - before;
    eprintln!(
        "chat task board bytes: initial {initial}, legacy six 10s polls {legacy}, revision six 10s polls {per_minute}"
    );
    assert!(initial * 6 > per_minute * 10, "unchanged polls must avoid re-downloading the full snapshot");
    assert!(legacy > 4_000_000 && legacy > per_minute * 50, "legacy six polls downloaded {legacy} bytes");
}

#[tokio::test]
async fn changes_are_bounded_and_reconnects_take_a_fresh_snapshot() {
    let Some((_server, client, js, keeper)) = setup().await else { return };
    write_board(&js, &board("one")).await;
    let mut changed = task("one", "a", 12_000);
    let untouched = task("one", "b", 12_000);
    create(&keeper, &changed).await;
    create(&keeper, &untouched).await;
    let (cursor, mut boards) = snapshot(poll(&js, None).await);

    changed.title = "changed".to_owned();
    write_task(
        &keeper,
        &changed,
        TaskChange::Edited {
            title: Some(changed.title.clone()),
            body: None,
            acceptance: None,
            kind: None,
            no_trail: None,
        },
    )
    .await;
    let queue = due(&changed);
    write_due(&keeper, &queue).await;
    let before = bytes(&client);
    let (cursor, changes) = delta(poll(&js, Some(cursor)).await);
    assert_eq!(changes.tasks.len(), 1);
    assert_eq!(changes.queue.len(), 1);
    changes.apply(&mut boards);
    assert_eq!(boards.set.get(&changed.id).unwrap().title, "changed");
    assert_eq!(boards.set.get(&untouched.id).unwrap().title, "b");
    assert_eq!(boards.queue.as_slice(), std::slice::from_ref(&queue));
    let changed_bytes = bytes(&client) - before;
    assert!(changed_bytes < 30_000, "changed poll downloaded {changed_bytes} bytes");
    eprintln!("chat task board bytes: one changed task and queue entry {changed_bytes}");

    let read = poll(&js, Some(cursor)).await;
    assert!(read.change.is_none());
    let cursor = read.cursor;
    let mut paused = board("one");
    paused.paused = Some(BoardPause { by: ants_test_support::human(), at: Utc::now() });
    write_board(&js, &paused).await;
    let (cursor, changes) = delta(poll(&js, Some(cursor)).await);
    assert!(changes.tasks.is_empty());
    changes.apply(&mut boards);
    assert!(boards.board(&paused.prefix).unwrap().paused.is_some());
    assert_eq!(boards.set.tasks().count(), 2);

    // The queue's latest record is bounded by key; a delete is not an empty queue and is applied explicitly.
    let queue_kv = Stores::open(&keeper, None).await.unwrap().queue;
    queue_kv.delete(&queue.key()).await.unwrap();
    let (cursor, changes) = delta(poll(&js, Some(cursor)).await);
    assert!(changes.tasks.is_empty());
    assert_eq!(changes.queue, [(queue.key(), None)]);
    changes.apply(&mut boards);
    assert!(boards.queue.is_empty());

    // New boards pick up an already existing task without downloading the tasks of old boards.
    let preexisting = task("new", "old", 0);
    create(&keeper, &preexisting).await;
    let read = poll(&js, Some(cursor)).await;
    assert!(read.change.is_none(), "an unregistered board's task is not shown");
    let cursor = read.cursor;
    write_board(&js, &board("new")).await;
    let (_, changes) = delta(poll(&js, Some(cursor)).await);
    assert_eq!(changes.tasks.len(), 1);
    changes.apply(&mut boards);
    assert!(boards.set.get(&preexisting.id).is_some());

    changed.title = "while disconnected".to_owned();
    write_task(
        &keeper,
        &changed,
        TaskChange::Edited {
            title: Some(changed.title.clone()),
            body: None,
            acceptance: None,
            kind: None,
            no_trail: None,
        },
    )
    .await;
    let (cursor, reconnect) = snapshot(poll(&js, None).await);
    assert_eq!(reconnect.set.get(&changed.id).unwrap().title, "while disconnected");
    assert_eq!(reconnect.set.tasks().count(), 3);
    assert!(poll(&js, Some(cursor)).await.change.is_none());
}

#[tokio::test]
async fn the_chat_timer_is_ten_seconds_and_refresh_discards_its_cursor() {
    let Some((_server, _client, js, _keeper)) = setup().await else { return };
    write_board(&js, &board("one")).await;
    let (cursor, _) = snapshot(poll(&js, None).await);
    let mut reads = Reads::new(js, None, ants_test_support::human(), false);
    reads.board_cursor = Some(cursor);
    reads.boards_again = true;
    assert!(reads.boards.is_none());
    assert_eq!(super::super::DIRECTORY_EVERY, Duration::from_secs(10));
    assert_eq!(reads.directories.period(), Duration::from_secs(10));
    reads.refresh();
    assert!(reads.board_cursor.is_none());
    assert!(!reads.boards_again);
}
