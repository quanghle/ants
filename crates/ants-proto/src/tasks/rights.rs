//! Who may make which change of a task ([`Rights`]): a human any; a team's lead the tasks of the boards of its team and
//! of the teams beneath it; an ant its own tasks, a task it creates, and a request to another ant, which that ant may
//! release with a reason, back to the requester's lead. Attempts are their ant's alone, started by the daemon serving
//! it, which links the attempt's trail runs. A decision assigned to an ant or a human is closed only by its assignee or a
//! human: the ruling is theirs. Review tasks are the keeper's to create and ask again, from the board's review policy.

use super::{Assignee, Board, Task, TaskChange, TaskDraft, TaskKind, TaskRefusal};
use crate::{TeamDirectory, UserId};

/// Who asks for a change of a task, as the subject of the request tells ([`crate::TaskRequest::check_subject`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Requester {
    Human(UserId),
    /// An ant, or a human's assistant, which asks as the ant it is.
    Ant(UserId),
    /// A webhook, creating tasks of untrusted origin on the boards its credentials name, and changing none.
    Webhook(UserId),
}

impl Requester {
    pub fn id(&self) -> &UserId {
        match self {
            Self::Human(id) | Self::Ant(id) | Self::Webhook(id) => id,
        }
    }

    pub fn is_human(&self) -> bool {
        matches!(self, Self::Human(_))
    }

    /// The ant asking, None for a human.
    fn ant(&self) -> Option<&UserId> {
        match self {
            Self::Ant(ant) => Some(ant),
            Self::Human(_) | Self::Webhook(_) => None,
        }
    }
}

/// The rights over the tasks of `board`, with the teams of `directory`.
#[derive(Debug, Clone, Copy)]
pub struct Rights<'a> {
    pub board: &'a Board,
    pub directory: &'a TeamDirectory,
}

impl Rights<'_> {
    /// Whether `by` manages every task of the board: a human, or the lead of the board's team or of a team above it.
    pub fn manages(&self, by: &Requester) -> bool {
        match by {
            Requester::Human(_) => true,
            Requester::Ant(ant) => self.directory.manages(ant, &self.board.team),
            Requester::Webhook(_) => false,
        }
    }

    /// Whether `by` may make `change` of the live attempt at `task`: only its ant, recording no one but the board's
    /// owner, or `admin`, an admin whose proof the caller verified, as answering a person wait for another.
    fn may_change_attempt(
        &self,
        by: &Requester,
        task: &Task,
        change: &TaskChange,
        admin: Option<&UserId>,
    ) -> Result<(), TaskRefusal> {
        let id = by.id();
        let Some(live) = task.live_attempt().map(|a| &a.ant) else {
            return Err(TaskRefusal::NoLiveAttempt { task: task.id.clone() });
        };
        if let TaskChange::WaitFired { answered_by: Some(answerer), .. } = change
            && *answerer != self.board.owner
            && admin != Some(answerer)
        {
            let what = format!(
                "record {answerer} answering for another at {}: only the board's owner or an admin from an \
                 admin-role device does",
                task.id
            );
            return Err(not_allowed(id, &what));
        }
        if by.ant() == Some(live) {
            return Ok(());
        }
        Err(not_allowed(id, &format!("change the attempt of {live}")))
    }

    /// Whether `by` answers a person or input wait at any task of the board, whoever it names: the board's owner.
    pub fn answers_for_anyone(&self, by: &Requester) -> bool {
        matches!(by, Requester::Human(human) if *human == self.board.owner)
    }

    /// Whether `ant` may pull `task` from a pool: unassigned, it is of the board's team or a team beneath; assigned to
    /// a team, of that team or one beneath. Whether its capabilities name the task's area is its daemon's to tell.
    pub fn may_pull(&self, ant: &UserId, task: &Task) -> bool {
        let team = match &task.assignee {
            None => &self.board.team,
            Some(Assignee::Team { team }) => team,
            Some(Assignee::Ant { .. } | Assignee::Human { .. }) => return false,
        };
        self.directory.ants_under(team).contains(ant)
    }

    /// Whether `ant` may start an attempt of `task`, whatever its state: the task is assigned to it, or the ant may
    /// pull it from its pool ([`Rights::may_pull`]).
    pub fn may_start(&self, ant: &UserId, task: &Task) -> Result<(), TaskRefusal> {
        match &task.assignee {
            Some(Assignee::Ant { ant: assigned }) if assigned == ant => Ok(()),
            None | Some(Assignee::Team { .. }) if self.may_pull(ant, task) => Ok(()),
            Some(Assignee::Human { .. }) => Err(not_allowed(ant, "start a task assigned to a human")),
            _ => Err(not_allowed(ant, &format!("start {}, neither assigned to it nor in its pools", task.id))),
        }
    }

    /// Where `ant` releases `task`, a request of another ant assigned to it: to the requester's lead, the lead of its
    /// team or, for a lead, of the nearest team above with another lead; else, for a human's task, a requester on no
    /// team or a release by that lead itself, to none, back to the board's pool, which its lead triages.
    pub fn release_target(&self, task: &Task, ant: &UserId) -> Option<Assignee> {
        if task.created_by == *ant {
            return None;
        }
        let teams = self.directory.ancestors(&task.created_by);
        let lead =
            teams.iter().filter_map(|t| self.directory.lead_of(&t.team).ok()).find(|l| **l != task.created_by)?;
        (lead != ant).then(|| Assignee::Ant { ant: lead.clone() })
    }

    /// Whether `by` may create `draft` on the board, as a child of `parent` if given: one who manages the board any;
    /// an ant one unassigned, assigned to itself or a request to another ant, and a child only of a task it may change.
    /// A webhook creates only drafts of untrusted origin, which go to triage.
    pub fn may_create(&self, by: &Requester, draft: &TaskDraft, parent: Option<&Task>) -> Result<(), TaskRefusal> {
        if matches!(by, Requester::Webhook(_)) && !draft.untrusted {
            return Err(not_allowed(by.id(), "create a task but of untrusted origin, as a webhook"));
        }
        if draft.review.is_some() {
            return Err(not_allowed(by.id(), REVIEWS_KEPT));
        }
        if draft.no_trail && !by.is_human() {
            return Err(not_allowed(by.id(), NO_TRAIL_HUMANS));
        }
        if self.manages(by) {
            return Ok(());
        }
        let ant = by.id();
        if matches!(draft.assignee, Some(Assignee::Team { .. } | Assignee::Human { .. })) {
            return Err(not_allowed(ant, "assign a new task to a team or a human; the board's lead does"));
        }
        if let Some(parent) = parent
            && !owns(ant, parent)
        {
            return Err(not_allowed(ant, &format!("add a child to {}, neither assigned to it nor its own", parent.id)));
        }
        Ok(())
    }

    /// Whether `by` may make `change` of `task`, a task of the board. Attempts are the ant's: only the ant assigned,
    /// or one that may pull the task from its pool, starts one, and only the live attempt's ant changes it (its
    /// branch, its waits), but one who manages the board may also end it as lost. Otherwise one who manages the board
    /// may make any change; an ant only of a task assigned to it or its own, assigning only one of its own, to none or
    /// an ant, and releasing a request of another ant only to the requester's lead ([`Rights::release_target`]).
    ///
    /// Only one who manages the board takes a task out of triage (accepting or assigning it) or out of a stall
    /// (reopening or assigning it); of a task in triage, others only note. A webhook changes no task.
    pub fn may_change(&self, by: &Requester, task: &Task, change: &TaskChange) -> Result<(), TaskRefusal> {
        self.may_change_verified(by, task, change, None)
    }

    /// [`Rights::may_change`], with `admin` the human whose admin proof the caller verified ([`crate::AdminProof`]):
    /// supplying input as `by`, or answering the person wait `change` fires for another. Such an admin answers a person
    /// or input wait at any task of the board, as its owner does; no one else is taken for an admin.
    pub fn may_change_verified(
        &self,
        by: &Requester,
        task: &Task,
        change: &TaskChange,
        admin: Option<&UserId>,
    ) -> Result<(), TaskRefusal> {
        let id = by.id();
        let live_ant = task.live_attempt().map(|a| &a.ant);
        if matches!(by, Requester::Webhook(_)) {
            return Err(not_allowed(id, "change a task, as a webhook, which only creates them"));
        }
        match change {
            TaskChange::Created { .. } => return Err(TaskRefusal::TaskExists { task: task.id.clone() }),
            TaskChange::AttemptStarted { ant, .. } => {
                if by.ant() != Some(ant) {
                    return Err(not_allowed(id, "start an attempt for another ant"));
                }
                return self.may_start(ant, task);
            }
            TaskChange::AttemptBranch { .. }
            | TaskChange::AttemptTrailRun { .. }
            | TaskChange::AttemptNoTrail { .. }
            | TaskChange::WaitSet { .. }
            | TaskChange::WaitMarked { .. }
            | TaskChange::WaitFired { .. } => return self.may_change_attempt(by, task, change, admin),
            _ if change.cuts_attempt() && by.ant().is_some() && by.ant() == live_ant => return Ok(()),
            TaskChange::InputSupplied { .. } => {
                let wait = task.input_wait().ok_or_else(|| task.wrong_state("no delegable input wait is armed"))?;
                if wait.on.as_deref() == Some(id.as_str())
                    || by.ant().is_some_and(|ant| self.directory.manages(ant, &self.board.team))
                    || self.answers_for_anyone(by)
                    || (by.is_human() && admin == Some(id))
                {
                    return Ok(());
                }
                return Err(not_allowed(
                    id,
                    &format!(
                        "supply input to {}: only the named person, a lead of its board, its owner or an admin from an \
                         admin-role device may",
                        task.id
                    ),
                ));
            }
            TaskChange::ReviewAsked { .. } => return Err(not_allowed(id, REVIEWS_KEPT)),
            TaskChange::LinkReplaced { .. } => return Err(not_allowed(id, LINKS_KEPT)),
            TaskChange::Edited { no_trail: Some(_), .. } if !by.is_human() => {
                return Err(not_allowed(id, NO_TRAIL_HUMANS));
            }
            TaskChange::Closed { .. } if task.kind == TaskKind::Decision => {
                if let Some(ruler) = decision_ruler(task) {
                    if by.is_human() || ruler == id {
                        return Ok(());
                    }
                    let what = format!("close {}, a decision only its assignee {ruler} or a human rules on", task.id);
                    return Err(not_allowed(id, &what));
                }
            }
            _ => {}
        }
        if self.manages(by) {
            return Ok(());
        }
        let lead = "the board's lead or a human does";
        match change {
            TaskChange::Accepted => return Err(not_allowed(id, &format!("accept {} out of triage; {lead}", task.id))),
            TaskChange::Noted { .. } => {}
            _ if task.in_triage() => {
                return Err(not_allowed(id, &format!("change {}, in triage, but by a note; {lead}", task.id)));
            }
            TaskChange::Assigned { .. } | TaskChange::Reopened { .. } if task.state == super::TaskState::Stalled => {
                return Err(not_allowed(id, &format!("reopen or assign {}, stalled; {lead}", task.id)));
            }
            _ => {}
        }
        match change {
            TaskChange::Assigned { to, .. } | TaskChange::Released { to, .. } if task.created_by == *id => {
                if matches!(to, Some(Assignee::Team { .. } | Assignee::Human { .. })) {
                    return Err(not_allowed(id, "assign a task to a team or a human; the board's lead does"));
                }
                Ok(())
            }
            TaskChange::Assigned { .. } => {
                Err(not_allowed(id, &format!("assign {}, which it did not create", task.id)))
            }
            TaskChange::Released { to, .. } if task.assignee.as_ref().is_some_and(|a| a.is_ant(id)) => {
                let target = self.release_target(task, id);
                if *to == target {
                    return Ok(());
                }
                let target = target.map_or_else(|| "none".to_owned(), |t| t.to_string());
                Err(not_allowed(id, &format!("release {} but to {target}", task.id)))
            }
            _ if change.cuts_attempt() => Err(not_allowed(id, "end the attempt of another ant")),
            TaskChange::Recovered { .. } => {
                Err(not_allowed(id, &format!("move {} back to the pool; the board's leads do", task.id)))
            }
            TaskChange::ResultResponsibility { .. } if task.state.is_closed() && !self.manages(by) => Err(not_allowed(
                id,
                &format!("record result responsibility on closed task {}; the board's lead or a human does", task.id),
            )),
            _ if owns(id, task) => Ok(()),
            _ => Err(not_allowed(id, &format!("change {}, neither assigned to it nor its own", task.id))),
        }
    }
}

fn decision_ruler(task: &Task) -> Option<&UserId> {
    match &task.assignee {
        Some(Assignee::Ant { ant }) => Some(ant),
        Some(Assignee::Human { human }) => Some(human),
        Some(Assignee::Team { .. }) | None => None,
    }
}

/// Why no ant or webhook exempts a task from the trail rule: only a human does.
const NO_TRAIL_HUMANS: &str = "exempt a task from the trail rule (`no_trail`): only a human does";

/// Why no requester creates a review task of a board's policy, or asks one again.
const LINKS_KEPT: &str = "replace a pull request link where it stands: the keeper does, storing a page of the \
                          colony's forge in the form the forge names it by";
const REVIEWS_KEPT: &str = "create or ask again a review of the board's review policy: the keeper does, as the \
                            reviewed task waits on review";

/// Whether `ant` may change `task` as its own: assigned to it, or created by it.
fn owns(ant: &UserId, task: &Task) -> bool {
    task.created_by == *ant || task.assignee.as_ref().is_some_and(|a| a.is_ant(ant))
}

fn not_allowed(by: &UserId, what: &str) -> TaskRefusal {
    TaskRefusal::NotAllowed { by: by.clone(), what: what.to_owned() }
}
