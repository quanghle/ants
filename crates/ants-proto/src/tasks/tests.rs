//! Tasks: ids and keys, the fold of a task's events with its fence and one live attempt, the ready rule, its order and
//! its reasons, dependency cycles, the rights over tasks, the requests and queue entries on the wire, and the guards:
//! the stall after three missed attempts and the triage of tasks of untrusted origin, the review policy, review tasks and decisions,
//! and the trail rule of an attempt.

use chrono::{DateTime, Utc};

use super::*;
use crate::{Team, TeamDirectory, p};

mod fold;
mod guards;
mod ids;
mod ready;
mod recoverable;
mod requests;
mod reviews;
mod rights;
mod trails;

fn at(minute: u32) -> DateTime<Utc> {
    format!("2026-12-01T12:{minute:02}:00Z").parse().unwrap()
}

fn tid(s: &str) -> TaskId {
    s.parse().unwrap()
}

fn thread() -> ThreadId {
    "019a7d2c-0000-7000-8000-000000000001".parse().unwrap()
}

fn machine() -> Machine {
    "m1".parse().unwrap()
}

/// The trail run `n`.
fn run(n: u8) -> crate::RunId {
    format!("run-{n}").parse().unwrap()
}

fn event(task: &str, by: &str, minute: u32, change: TaskChange) -> TaskEvent {
    TaskEvent { task: tid(task), by: p(by), at: at(minute), fence: None, request: None, change }
}

/// Task `id`, open, created by `by` at minute `minute` at priority `priority`, assigned as given.
fn task(id: &str, by: &str, minute: u32, priority: u8, assignee: Option<Assignee>) -> Task {
    let draft = TaskDraft { assignee, ..TaskDraft::new(format!("Task {id}"), priority) };
    draft.task(tid(id), &p(by), at(minute)).unwrap()
}

fn ant(name: &str) -> Assignee {
    Assignee::Ant { ant: p(name) }
}

/// eng (lead `boss`): boss, backend, web; backend (lead `dev-a`): dev-a, dev-b; web (lead `dev-c`): dev-c, dev-d.
fn forest() -> TeamDirectory {
    let mut directory = TeamDirectory::default();
    directory.create(Team::new(p("eng"), p("boss"), p("alice")), None).unwrap();
    let mut backend = Team::new(p("backend"), p("dev-a"), p("alice"));
    backend.members.push(p("dev-b"));
    directory.create(backend, Some(&p("eng"))).unwrap();
    let mut web = Team::new(p("web"), p("dev-c"), p("alice"));
    web.members.push(p("dev-d"));
    directory.create(web, Some(&p("eng"))).unwrap();
    directory
}

/// Board `sq` of team backend, owned by alice.
fn board() -> Board {
    Board {
        prefix: "sq".parse().unwrap(),
        title: "solid-squid".to_owned(),
        description: None,
        team: p("backend"),
        owner: p("alice"),
        created_by: p("alice"),
        created_at: at(0),
        paused: None,
        reviews: Vec::new(),
        channel: None,
    }
}
