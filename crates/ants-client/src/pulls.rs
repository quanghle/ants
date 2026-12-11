//! The threads a pull request is linked to, with no I/O: which of them a client may show beside the pull request
//! ([`resolve`]), from what the forge records of it ([`PullLink`]) and the task it names, if any.
//!
//! The forge knows two things: the task a pull request is for (anthub's `Pull.task`) and the thread of the ant that
//! opened it, parsed from the branch `ants/<author>/<thread>` (`Pull.thread`). A branch name is the pusher's word, so
//! the policy takes a thread by the task's record alone where there is a task, as the keeper does for a forge event
//! (`ants_daemon::tasks::keeper`):
//! - a task and a thread of the branch that is one of the task's threads: that thread ([`Tie::Task`]);
//! - a task and a thread of the branch that is none of the task's: no thread ([`Unlinked::NotTaskThread`]), as the
//!   keeper wakes no ant for it;
//! - a task and no thread, as for a pull request on a branch of another name: every thread of the task, the latest
//!   last ([`Tie::Task`]), none when it has none ([`Unlinked::TaskHasNoThread`]);
//! - no task and a thread of the branch: that thread, unvouched ([`Tie::Branch`]), which is safe to show as any
//!   thread is: a client reads only the stored messages of a thread any human may read, and a sealed message shows as
//!   such;
//! - a task the log does not hold: no thread ([`Unlinked::NoSuchTask`]), the thread of the branch not taken on the
//!   word of a task that is not there;
//! - neither: no thread ([`Unlinked::NoLink`]).

use ants_proto::{Assignee, ChannelId, Task, TaskId, ThreadId};
use serde::{Deserialize, Serialize};

/// What the forge records of a pull request that links it to threads.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullLink {
    /// The task the pull request is for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// The thread its branch names, `ants/<author>/<thread>`: none for a branch of another name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
}

/// What links a thread to a pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tie {
    /// A thread of the pull request's task, by the task's record.
    Task,
    /// The thread its branch names, with no task to vouch for it.
    Branch,
}

/// A thread a pull request is linked to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkedThread {
    pub thread: ThreadId,
    pub tie: Tie,
    /// Whom the task has the thread for: none for a thread only the branch names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<Assignee>,
    /// The channel the thread started in, if it is a task's and started in one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel: Option<ChannelId>,
}

/// Why a pull request has no linked thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Unlinked {
    /// The forge records neither a task nor a thread.
    NoLink,
    /// The task is not in the task log.
    NoSuchTask,
    /// The thread of the branch is none of the task's.
    NotTaskThread,
    /// The task has no thread yet.
    TaskHasNoThread,
}

/// The threads a pull request is linked to, oldest first, and why there are none when there are none.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullThreads {
    pub threads: Vec<LinkedThread>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unlinked: Option<Unlinked>,
}

impl PullThreads {
    fn none(why: Unlinked) -> Self {
        Self { threads: Vec::new(), unlinked: Some(why) }
    }
}

/// The threads `link` ties a pull request to, by the policy of this module. `task` is the task `link` names as the
/// log holds it, None when the log holds none or `link` names none.
pub fn resolve(link: &PullLink, task: Option<&Task>) -> PullThreads {
    let of_task = |known: &ants_proto::TaskThread| LinkedThread {
        thread: known.thread.clone(),
        tie: Tie::Task,
        assignee: Some(known.assignee.clone()),
        channel: known.channel.clone(),
    };
    match (&link.task, task, &link.thread) {
        (None, _, None) => PullThreads::none(Unlinked::NoLink),
        (None, _, Some(thread)) => {
            let branch = LinkedThread { thread: thread.clone(), tie: Tie::Branch, assignee: None, channel: None };
            PullThreads { threads: vec![branch], unlinked: None }
        }
        (Some(_), None, _) => PullThreads::none(Unlinked::NoSuchTask),
        (Some(_), Some(task), Some(thread)) => match task.threads.iter().find(|known| &known.thread == thread) {
            Some(known) => PullThreads { threads: vec![of_task(known)], unlinked: None },
            None => PullThreads::none(Unlinked::NotTaskThread),
        },
        (Some(_), Some(task), None) if task.threads.is_empty() => PullThreads::none(Unlinked::TaskHasNoThread),
        (Some(_), Some(task), None) => {
            PullThreads { threads: task.threads.iter().map(of_task).collect(), unlinked: None }
        }
    }
}

#[cfg(test)]
mod tests {
    //! Tests of the policy that takes a pull request's linked threads from the task and thread the forge records.

    use ants_proto::{TaskDraft, TaskThread};

    use super::*;
    use crate::p;

    fn task(threads: &[(&str, &str)]) -> Task {
        let created = "2026-12-01T12:00:00Z".parse().unwrap();
        let mut task = TaskDraft::new("A task", 2).task("ants-u2g".parse().unwrap(), &p("alice"), created).unwrap();
        task.threads = threads
            .iter()
            .map(|(ant, thread)| TaskThread {
                assignee: Assignee::Ant { ant: p(ant) },
                thread: thread.parse().unwrap(),
                channel: Some("ants-tasks".parse().unwrap()),
            })
            .collect();
        task
    }

    fn link(task: Option<&str>, thread: Option<&str>) -> PullLink {
        PullLink { task: task.map(|t| t.parse().unwrap()), thread: thread.map(|t| t.parse().unwrap()) }
    }

    fn threads(resolved: &PullThreads) -> Vec<(&str, Tie)> {
        resolved.threads.iter().map(|t| (t.thread.as_str(), t.tie)).collect()
    }

    #[test]
    fn a_branch_thread_that_is_one_of_the_task_s_is_the_task_s() {
        let task = task(&[("dev-a", "t1"), ("dev-b", "t2")]);
        let resolved = resolve(&link(Some("ants-u2g"), Some("t2")), Some(&task));
        assert_eq!(threads(&resolved), [("t2", Tie::Task)]);
        assert_eq!(resolved.threads[0].assignee, Some(Assignee::Ant { ant: p("dev-b") }));
        assert_eq!(resolved.threads[0].channel, Some("ants-tasks".parse().unwrap()));
        assert_eq!(resolved.unlinked, None);
    }

    #[test]
    fn a_branch_thread_that_is_none_of_the_task_s_is_not_taken() {
        let task = task(&[("dev-a", "t1")]);
        let resolved = resolve(&link(Some("ants-u2g"), Some("elsewhere")), Some(&task));
        assert_eq!((threads(&resolved), resolved.unlinked), (vec![], Some(Unlinked::NotTaskThread)));
    }

    #[test]
    fn a_task_on_a_branch_of_another_name_gives_every_thread_of_the_task_the_latest_last() {
        let resolved = resolve(&link(Some("ants-u2g"), None), Some(&task(&[("dev-a", "t1"), ("dev-b", "t2")])));
        assert_eq!(threads(&resolved), [("t1", Tie::Task), ("t2", Tie::Task)]);
        let none = resolve(&link(Some("ants-u2g"), None), Some(&task(&[])));
        assert_eq!((threads(&none), none.unlinked), (vec![], Some(Unlinked::TaskHasNoThread)));
    }

    #[test]
    fn a_pull_request_with_no_task_takes_the_thread_of_its_branch_unvouched() {
        let resolved = resolve(&link(None, Some("t9")), None);
        assert_eq!((threads(&resolved), resolved.unlinked), (vec![("t9", Tie::Branch)], None));
        assert_eq!(resolved.threads[0].assignee, None);
    }

    #[test]
    fn a_task_the_log_does_not_hold_vouches_for_no_thread() {
        for thread in [None, Some("t9")] {
            let resolved = resolve(&link(Some("ants-u2g"), thread), None);
            assert_eq!((threads(&resolved), resolved.unlinked), (vec![], Some(Unlinked::NoSuchTask)));
        }
        let none = resolve(&PullLink::default(), None);
        assert_eq!((threads(&none), none.unlinked), (vec![], Some(Unlinked::NoLink)));
    }
}
