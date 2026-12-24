//! Tests of `/pr` and `/queue`: off without a forge, taking a pull request named or the thread's task's, refusing what
//! the forge's credentials may not go to.

use ants_proto::{Assignee, Link, TaskDraft, TaskSet, TaskThread};

use super::*;
use crate::tui::board::Boards;

const FORGE: &str = "https://anthub.example";

fn run(m: &mut Model, text: &str) -> Option<Action> {
    m.follow_drafts();
    m.ui.bar.focused = true;
    m.ui.bar.set_text(text);
    m.key(Key::Enter, at(0))
}

fn told(m: &Model) -> String {
    m.ui.bar.status.as_ref().unwrap().text.clone()
}

/// A model with the forge, showing the thread of task sq-a, which has the pull requests `urls` linked.
fn linked(urls: &[&str]) -> (Model, ThreadId) {
    let thread = ThreadId::generate();
    let mut task =
        TaskDraft::new("Port the button", 2).task("sq-a".parse().unwrap(), &user("alice"), at(-600)).unwrap();
    task.threads.push(TaskThread {
        assignee: Assignee::Ant { ant: user("dev-a") },
        thread: thread.clone(),
        channel: None,
    });
    for url in urls {
        task.links.push(Link::PullRequest { url: (*url).to_owned(), number: None, merged: None });
    }
    let mut m = model();
    m.data.forge = Some(FORGE.to_owned());
    let mut boards = Boards::default();
    boards.set = TaskSet::new([task]);
    m.data.boards = Some(boards);
    let mut page = thread::Page::new(thread.clone());
    page.history.loaded(&thread, Ok(vec![message(1, &thread, "alice", "dev-a", "deploy")])).unwrap();
    m.pages.push(Page::Thread(page));
    (m, thread)
}

#[test]
fn the_commands_are_refused_without_a_forge_naming_the_key_that_gives_one() {
    let mut m = model();
    for text in ["/pr quang/ants#7", "/pr", "/queue ants"] {
        assert_eq!(run(&mut m, text), None, "{text}");
        assert!(told(&m).starts_with("no forge: `forge = "), "{text}: {}", told(&m));
    }
    assert!(m.unfit("pr", at(0)).is_some() && m.unfit("queue", at(0)).is_some(), "the palette dims them");
    m.data.forge = Some(FORGE.to_owned());
    assert!(m.unfit("pr", at(0)).is_none() && m.unfit("queue", at(0)).is_none());
}

#[test]
fn a_pull_request_named_is_shown_as_named_and_a_queue_by_its_repository() {
    let mut m = model();
    m.data.forge = Some(FORGE.to_owned());
    for named in ["quang/ants#7", "ants#7", "https://anthub.example/quang/ants#7"] {
        let (job, line) = (Job::Pull(named.to_owned()), format!("/pr {named}"));
        assert_eq!(run(&mut m, &line), Some(Action::Run(job, line.clone())), "{named}");
    }
    assert_eq!(
        run(&mut m, "/queue quang/ants"),
        Some(Action::Run(Job::Queue("quang/ants".to_owned()), "/queue quang/ants".to_owned()))
    );
}

#[test]
fn without_a_name_the_pull_request_is_the_latest_of_the_forge_linked_to_the_threads_task() {
    let (mut m, _) = linked(&[
        "https://anthub.example/quang/ants#3",
        "https://anthub.example/quang/ants#9",
        "https://github.com/quanghle/ants/pull/12",
    ]);
    let job = Job::Pull("https://anthub.example/quang/ants#9".to_owned());
    assert_eq!(run(&mut m, "/pr"), Some(Action::Run(job, "/pr".to_owned())), "GitHub's link is not the forge's");
}

#[test]
fn without_a_name_or_a_linked_pull_request_of_the_forge_it_says_what_to_name() {
    let (mut m, _) = linked(&["https://github.com/quanghle/ants/pull/12"]);
    assert_eq!(run(&mut m, "/pr"), None);
    assert!(
        told(&m).starts_with("sq-a has no pull request of the forge https://anthub.example linked"),
        "{}",
        told(&m)
    );
    let mut nothing = model();
    nothing.data.forge = Some(FORGE.to_owned());
    assert_eq!(run(&mut nothing, "/pr"), None);
    assert!(told(&nothing).starts_with("name a pull request: /pr URL"), "{}", told(&nothing));
}
