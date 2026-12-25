//! Real git worktrees and task records for an ended squash merge and two live attempts.

use std::path::Path;
use std::process::Command;

use ants_proto::{
    Assignee, AttemptTrails, Link, MergedPull, Resolution, TASKS_BUCKET, Task, TaskChange, TaskDraft, TaskEvent,
    TaskId, TaskRecord, ThreadId, TrailExemption, WaitKind, WaitSpec,
};
use ants_test_support::user;
use async_nats::jetstream::Context;
use chrono::Utc;

use super::{ANT, git};

pub(super) struct Attempts {
    pub merged: String,
    pub running: String,
    pub parked: String,
}

impl Attempts {
    pub async fn prepare(repo: &Path, home: &Path, js: &Context) -> Self {
        let [merged, running, parked] = std::array::from_fn(|_| {
            let thread = ThreadId::generate().to_string();
            let path = home.join("worktrees").join(&thread);
            git(repo, &["worktree", "add", "-b", &format!("ants/{ANT}/{thread}"), path.to_str().unwrap()]);
            thread
        });
        let proof = squash(repo, &home.join("worktrees").join(&merged));

        let closed = TaskChange::closed(Resolution::Done, "landed", None);
        record(js, "wt-aaa", &merged, [TaskChange::Linked { link: proof }, closed]).await;
        record(js, "wt-bbb", &running, []).await;
        let wait = WaitSpec {
            review_target: None,
            kind: WaitKind::Time,
            on: None,
            deadline: Utc::now() + chrono::TimeDelta::days(1),
        };
        record(js, "wt-ccc", &parked, [TaskChange::WaitSet { wait }]).await;
        Self { merged, running, parked }
    }
}

fn squash(repo: &Path, tree: &Path) -> Link {
    let remote = repo.with_file_name("origin.git");
    git(repo, &["init", "--bare", remote.to_str().unwrap()]);
    git(repo, &["remote", "add", "origin", remote.to_str().unwrap()]);
    std::fs::write(tree.join("feature"), "landed").unwrap();
    git(tree, &["add", "feature"]);
    git(tree, &["commit", "-qm", "feature"]);
    git(tree, &["push", "origin", "HEAD:refs/heads/topic"]);
    let head = revision(tree);
    git(repo, &["merge", "--squash", &head]);
    git(repo, &["commit", "-qm", "squash"]);
    let merge = revision(repo);
    assert_ne!(merge, head);
    git(repo, &["push", "origin", "HEAD:refs/heads/main", ":refs/heads/topic"]);
    Link::PullRequest {
        url: "https://anthub.quangle.net/quang/ants#42".into(),
        number: Some(42),
        merged: Some(MergedPull { head: Some(head), merge: Some(merge) }),
    }
}

fn revision(repo: &Path) -> String {
    let out = Command::new("git").args(["rev-parse", "HEAD"]).current_dir(repo).output().unwrap();
    assert!(out.status.success());
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

async fn record<const N: usize>(js: &Context, id: &str, thread: &str, changes: [TaskChange; N]) {
    let id: TaskId = id.parse().unwrap();
    let log = js.get_key_value(TASKS_BUCKET).await.unwrap();
    let mut draft = TaskDraft::new("worktree", 2);
    draft.assignee = Some(Assignee::Ant { ant: user(ANT) });
    let start = TaskChange::AttemptStarted {
        ant: user(ANT),
        thread: thread.parse().unwrap(),
        machine: "other".parse().unwrap(),
        trails: AttemptTrails::Exempt { by: TrailExemption::Ant },
        channel: None,
        focus_seq: None,
    };
    let mut previous: Option<Task> = None;
    for change in [TaskChange::Created { draft }, start].into_iter().chain(changes) {
        let fence = previous.as_ref().and_then(Task::live_attempt).map(|a| a.fence);
        let event = TaskEvent { task: id.clone(), by: user(ANT), at: Utc::now(), fence, request: None, change };
        let task = Task::apply(previous.as_ref(), &event).unwrap();
        let mut record = TaskRecord { event, task };
        let seq = log.put(id.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
        record.settle(seq);
        previous = Some(record.task);
    }
}
