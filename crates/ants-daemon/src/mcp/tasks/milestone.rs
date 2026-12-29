//! The `milestone` tool: an ant reads the milestones (`list`, `show`, `removal_preview`) through the keeper's shared
//! read ([`TaskReadOp`]), the same snapshot `ants milestone` and `ants chat` read, and asks the keeper for the
//! milestone changes of `docs/design/milestones.md` §3.2 ([`TaskOp::Milestone`], [`TaskOp::BoardFocus`]) as the ant,
//! the keeper deciding who may make each. Writes are refused where the `task` tool refuses its own: on an untrusted
//! thread and where an attempt at a task of untrusted origin works ([`Hub::may_write`]). A removal whose preview
//! changed since its digest was read comes back as the keeper's structured refusal, for the ant to preview it again.
//! No action tags, publishes or deploys: a release version or a candidate is recorded, never released.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    BoardPrefix, BranchTip, CandidateDecision, DisarmDraft, EvidenceTarget, FocusOp, FollowUpDraft, InviteResponse,
    LateMergeAction, ListMilestonesQuery, MilestoneId, MilestoneOp, MilestonePhase, MilestoneTaskScope, RemovalAction,
    RemovalTerms, ScopeApproval, ShowMilestoneQuery, TaskDraft, TaskId, TaskOp, TaskOutcome, TaskReadOp,
    TaskReadOutcome, TaskRefusal, ThreadId, UserId,
};
use chrono::{DateTime, Utc};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, schemars, tool, tool_router};
use serde::Deserialize;

use super::show::refused;
use super::{named, task_id};
use crate::mcp::Hub;
use crate::mcp::tools::{Tools, text};

/// The actions of the `milestone` tool: its reads, then its changes, in the order of `ants milestone`'s.
pub const ACTIONS: &[&str] = &[
    "list",
    "show",
    "removal_preview",
    "create",
    "invite",
    "accept",
    "decline",
    "leave",
    "set_target",
    "record_branch_tip",
    "scope_add",
    "set_blocker",
    "attest_containment",
    "remove",
    "resolve_disarm",
    "resolve_late_merge",
    "activate",
    "focus",
    "policy",
    "freeze",
    "grant_exception",
    "revoke_exception",
    "candidate_record",
    "candidate_verify",
    "candidate_sign_off",
    "carry_over",
    "complete",
];

/// The actions that only read, which run before a trail is linked.
pub const READS: &[&str] = &["list", "show", "removal_preview"];

/// The priority of a follow-up task a removal or a late merge's resolution creates, as `ants milestone` gives it.
const FOLLOW_UP_PRIORITY: u8 = 2;

#[derive(Debug, Default, Deserialize, schemars::JsonSchema)]
pub(crate) struct MilestoneArgs {
    /// Reads: `list`, `show`, `removal_preview`. Changes: `create`, `invite`, `accept`, `decline`, `leave`,
    /// `set_target`, `record_branch_tip`, `scope_add`, `set_blocker`, `attest_containment`, `remove`,
    /// `resolve_disarm`, `resolve_late_merge`, `activate`, `focus`, `policy`, `freeze`, `grant_exception`,
    /// `revoke_exception`, `candidate_record`, `candidate_verify`, `candidate_sign_off`, `carry_over`, `complete`.
    pub action: String,
    /// The milestone, such as `ms-k4p`: every action but list, create, focus (unless `none`) and policy.
    #[serde(default)]
    pub milestone: Option<String>,
    /// The board, by its prefix: create, invite, accept, decline, leave, set_target, record_branch_tip, focus, policy
    /// and the candidate actions; list and show narrow to it.
    #[serde(default)]
    pub board: Option<String>,
    /// The tasks: scope_add, removal_preview, remove and carry_over; candidate_verify, those whose work the candidate
    /// holds.
    #[serde(default)]
    pub tasks: Vec<String>,
    /// The task: set_blocker, attest_containment, resolve_disarm, resolve_late_merge and the exceptions.
    #[serde(default)]
    pub task: Option<String>,
    /// create: the milestone's name, one line of up to 200 characters.
    #[serde(default)]
    pub name: Option<String>,
    /// create and accept: the board's release version, which puts the milestone on the release path. Setting it
    /// never tags, publishes or deploys.
    #[serde(default)]
    pub release_version: Option<String>,
    /// create and accept: who answers for it on the board; the board's lead when not given.
    #[serde(default)]
    pub owner: Option<String>,
    /// Why, up to 2000 characters: needed by leave, set_blocker, remove, resolve_disarm, resolve_late_merge, focus,
    /// freeze, the exceptions and carry_over.
    #[serde(default)]
    pub reason: Option<String>,
    /// set_target and attest_containment: the repository's canonical HTTPS URL.
    #[serde(default)]
    pub repo: Option<String>,
    /// set_target and attest_containment: the target branch.
    #[serde(default)]
    pub branch: Option<String>,
    /// set_target: the branch's tip, a full commit resolved outside ants; record_branch_tip: the tip recorded;
    /// attest_containment: the resolved tip whose history holds the landing commit.
    #[serde(default)]
    pub tip: Option<String>,
    /// When `tip` was observed: an RFC 3339 time, now when not given (for attest_containment, `observed_at`).
    #[serde(default)]
    pub tip_as_of: Option<String>,
    /// scope_add: mark the tasks blockers; set_blocker: false to unmark (true by default).
    #[serde(default)]
    pub blocker: Option<bool>,
    /// attest_containment, resolve_disarm and resolve_late_merge: the pull request's URL.
    #[serde(default)]
    pub pr: Option<String>,
    /// attest_containment: the commit the pull request's landing made, in full (a squash's merge commit).
    #[serde(default)]
    pub landing_commit: Option<String>,
    /// The candidate's version: the candidate actions; attest_containment against a candidate instead of a branch.
    #[serde(default)]
    pub version: Option<String>,
    /// The candidate's full commit, with `version`.
    #[serde(default)]
    pub commit: Option<String>,
    /// attest_containment, candidate_verify and resolve_disarm `observed_disarmed`: when it was observed, an RFC 3339
    /// time, now when not given.
    #[serde(default)]
    pub observed_at: Option<String>,
    /// resolve_disarm: `observed_disarmed` (seen disarmed on the forge at `observed_head`) or `accepted_risk`.
    /// Neither proves the work is left out of a release.
    #[serde(default)]
    pub kind: Option<String>,
    /// resolve_disarm `observed_disarmed`: the pull request's head, a full commit, when seen disarmed.
    #[serde(default)]
    pub observed_head: Option<String>,
    /// resolve_disarm and resolve_late_merge: the removal's record, its latest when not given.
    #[serde(default)]
    pub removal_seq: Option<u64>,
    /// remove and leave: the digest (`sha256:…`) of the removal preview approved, as removal_preview returns it.
    #[serde(default)]
    pub preview_digest: Option<String>,
    /// removal_preview, remove and leave: ask that the removed work stay out of the release, its open pull requests'
    /// automatic merges left to disarm on the forge. It proves nothing left out.
    #[serde(default)]
    pub request_exclusion: bool,
    /// remove, leave and carry_over: approve for these boards after the freeze, as one who acts for each.
    #[serde(default)]
    pub approve: Vec<String>,
    /// remove, leave and carry_over: void a board's pinned candidate, naming it `BOARD=VERSION@COMMIT`.
    #[serde(default)]
    pub void_candidates: Vec<String>,
    /// Why the candidates are voided; the change's reason when not given.
    #[serde(default)]
    pub void_reason: Option<String>,
    /// remove and leave: `scope-only` (the default), `revert` (a follow-up task per revert) or `disable-feature`;
    /// resolve_late_merge: `ack`, `revert` or `disable-feature`.
    #[serde(default)]
    pub then: Option<String>,
    /// remove, leave and resolve_late_merge: the follow-up tasks of a revert or a disabling, `BOARD=TITLE` each.
    #[serde(default)]
    pub follow_ups: Vec<String>,
    /// carry_over: the planned milestone the tasks go to; none carries them to the backlog.
    #[serde(default)]
    pub to: Option<String>,
    /// policy: whether a focused board starts ready non-bug tasks of other milestones.
    #[serde(default)]
    pub spillover: Option<bool>,
    /// policy: whether a focused board starts ready non-bug tasks of no milestone.
    #[serde(default)]
    pub backlog: Option<bool>,
    /// list: only those in this phase, `planning`, `active`, `feature_freeze`, `release_candidate` or `complete`.
    #[serde(default)]
    pub phase: Option<String>,
    /// list: complete ones too; show: closed tasks too.
    #[serde(default)]
    pub all: bool,
    /// list: the page after this milestone; show: the page of a board's tasks after this cursor (`BOARD:TASK`).
    #[serde(default)]
    pub after: Option<String>,
    /// list and show: how many a page holds.
    #[serde(default)]
    pub limit: Option<u32>,
    /// attest_containment and candidate_verify: up to 2000 characters.
    #[serde(default)]
    pub note: Option<String>,
}

/// What an action asks the keeper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ask {
    Read(TaskReadOp),
    Change(TaskOp),
}

fn milestone_id(text: &str) -> Result<MilestoneId, String> {
    text.trim().parse().map_err(|e| format!("{e}"))
}

fn board(text: &str) -> Result<BoardPrefix, String> {
    text.trim().parse().map_err(|e| format!("{e}"))
}

fn user(text: &str) -> Result<UserId, String> {
    text.trim().trim_start_matches('@').parse().map_err(|e| format!("{e}"))
}

/// An observation's time: RFC 3339, `now` when not given.
fn observed(text: Option<&str>, now: DateTime<Utc>) -> Result<DateTime<Utc>, String> {
    let Some(text) = text else { return Ok(now) };
    DateTime::parse_from_rfc3339(text.trim())
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| format!("{text}: an observed time is an RFC 3339 time"))
}

fn follow_up(text: &str) -> Result<FollowUpDraft, String> {
    let (on, title) = text.split_once('=').ok_or_else(|| format!("{text}: a follow-up is BOARD=TITLE"))?;
    Ok(FollowUpDraft { board: board(on)?, draft: TaskDraft::new(title.trim(), FOLLOW_UP_PRIORITY) })
}

fn void_candidate(text: &str) -> Result<(BoardPrefix, String, String), String> {
    let wrong = || format!("{text}: a voided candidate is BOARD=VERSION@COMMIT");
    let (on, candidate) = text.split_once('=').ok_or_else(wrong)?;
    let (version, commit) = candidate.split_once('@').ok_or_else(wrong)?;
    Ok((board(on)?, version.trim().to_owned(), commit.trim().to_owned()))
}

/// A scope reduction's approvals and candidate decisions, by board.
type Decisions = (BTreeMap<BoardPrefix, ScopeApproval>, BTreeMap<BoardPrefix, CandidateDecision>);

impl MilestoneArgs {
    fn milestone(&self) -> Result<MilestoneId, String> {
        let action = self.action.trim();
        self.milestone
            .as_deref()
            .ok_or_else(|| format!("{action} names the milestone (`milestone`)"))
            .and_then(milestone_id)
    }

    fn board(&self) -> Result<BoardPrefix, String> {
        let action = self.action.trim();
        self.board.as_deref().ok_or_else(|| format!("{action} names the board (`board`)")).and_then(board)
    }

    fn task(&self) -> Result<TaskId, String> {
        let action = self.action.trim();
        self.task.as_deref().ok_or_else(|| format!("{action} names the task (`task`)")).and_then(task_id)
    }

    fn tasks(&self) -> Result<Vec<TaskId>, String> {
        if self.tasks.is_empty() {
            return Err(format!("{} names the tasks (`tasks`)", self.action.trim()));
        }
        self.tasks.iter().map(|t| task_id(t)).collect()
    }

    fn reason(&self) -> Result<String, String> {
        self.reason.clone().ok_or_else(|| format!("{} takes the reason (`reason`)", self.action.trim()))
    }

    fn needed<'a>(&self, value: Option<&'a String>, field: &str) -> Result<&'a str, String> {
        value.map(String::as_str).ok_or_else(|| format!("{} takes `{field}`", self.action.trim()))
    }

    fn candidate(&self) -> Result<(String, String), String> {
        let version = self.needed(self.version.as_ref(), "version")?;
        let commit = self.needed(self.commit.as_ref(), "commit")?;
        Ok((version.to_owned(), commit.to_owned()))
    }

    fn follow_ups(&self) -> Result<Vec<FollowUpDraft>, String> {
        self.follow_ups.iter().map(|f| follow_up(f)).collect()
    }

    /// The approvals and candidate decisions of a scope reduction for `reason`, by `by` at `now`.
    fn decisions(&self, reason: &str, by: &UserId, now: DateTime<Utc>) -> Result<Decisions, String> {
        let approvals = self
            .approve
            .iter()
            .map(|b| Ok((board(b)?, ScopeApproval { by: by.clone(), at: now })))
            .collect::<Result<_, String>>()?;
        let void_reason = self.void_reason.clone().unwrap_or_else(|| reason.to_owned());
        let decisions = self
            .void_candidates
            .iter()
            .map(|text| {
                let (on, version, commit) = void_candidate(text)?;
                let reason = void_reason.clone();
                Ok((on, CandidateDecision { version, commit, by: by.clone(), at: now, reason }))
            })
            .collect::<Result<_, String>>()?;
        Ok((approvals, decisions))
    }

    /// The terms of a removal for `reason`, by `by` at `now`, under the digest named.
    fn terms(&self, reason: String, by: &UserId, now: DateTime<Utc>) -> Result<RemovalTerms, String> {
        let preview_digest = self.preview_digest.clone().ok_or_else(|| {
            format!(
                "{} names the digest of its approved preview (`preview_digest`): removal_preview returns it",
                self.action.trim()
            )
        })?;
        let (approvals, candidate_decisions) = self.decisions(&reason, by, now)?;
        let action = match self.then.as_deref().map(str::trim) {
            None | Some("scope-only") => RemovalAction::ScopeOnly,
            Some("revert") => RemovalAction::CreateRevertTasks,
            Some("disable-feature") => RemovalAction::CreateFeatureDisableTask,
            Some(other) => return Err(format!("{other}: `then` is scope-only, revert or disable-feature")),
        };
        Ok(RemovalTerms {
            reason,
            preview_digest,
            request_exclusion: self.request_exclusion,
            approvals,
            candidate_decisions,
            action,
            follow_ups: self.follow_ups()?,
        })
    }

    /// What the action asks the keeper, by `by` at `now`: a read or a change, shape-checked as the keeper checks it.
    #[expect(clippy::too_many_lines, reason = "one arm per action, each a few lines")]
    pub(crate) fn into_ask(self, by: &UserId, now: DateTime<Utc>) -> Result<Ask, String> {
        let action = self.action.trim().to_owned();
        let op = match action.as_str() {
            "list" => {
                let phase = self
                    .phase
                    .as_deref()
                    .map(|p| {
                        named::<MilestonePhase>(
                            "phase",
                            p,
                            "planning, active, feature_freeze, release_candidate or complete",
                        )
                    })
                    .transpose()?;
                let query = ListMilestonesQuery {
                    board: self.board.as_deref().map(board).transpose()?,
                    phase,
                    include_completed: self.all,
                    cursor: self.after.as_deref().map(milestone_id).transpose()?,
                    limit: self.limit,
                };
                return Ok(Ask::Read(TaskReadOp::ListMilestones(query)));
            }
            "show" => {
                let task_scope = if self.all { MilestoneTaskScope::All } else { MilestoneTaskScope::Open };
                let on = self.board.as_deref().map(board).transpose()?;
                // A cursor pages the board it names: show that board's part.
                let on = on.or_else(|| self.after.as_deref().and_then(ants_proto::parse_task_cursor).map(|(b, _)| b));
                let query = ShowMilestoneQuery {
                    milestone: self.milestone()?,
                    board: on,
                    task_scope,
                    cursor: self.after.clone(),
                    limit: self.limit,
                };
                return Ok(Ask::Read(TaskReadOp::ShowMilestone(query)));
            }
            "removal_preview" => {
                let op = TaskReadOp::RemovalPreview {
                    milestone: self.milestone()?,
                    tasks: self.tasks()?,
                    request_exclusion: self.request_exclusion,
                };
                return Ok(Ask::Read(op));
            }
            "create" => MilestoneOp::Create {
                name: self.needed(self.name.as_ref(), "name")?.to_owned(),
                board: self.board()?,
                release_version: self.release_version.clone(),
                local_owner: self.owner.as_deref().map(user).transpose()?,
            },
            "invite" => MilestoneOp::Invite { milestone: self.milestone()?, board: self.board()? },
            "accept" | "decline" => {
                let accept = action == "accept";
                MilestoneOp::Respond {
                    milestone: self.milestone()?,
                    board: self.board()?,
                    response: if accept { InviteResponse::Accept } else { InviteResponse::Decline },
                    release_version: self.release_version.clone().filter(|_| accept),
                    local_owner: self.owner.as_deref().filter(|_| accept).map(user).transpose()?,
                    reason: self.reason,
                }
            }
            "leave" => {
                let reason = self.reason()?;
                let removal = match self.preview_digest {
                    Some(_) => Some(self.terms(reason.clone(), by, now)?),
                    None if self.request_exclusion
                        || !self.approve.is_empty()
                        || !self.void_candidates.is_empty()
                        || self.void_reason.is_some()
                        || self.then.is_some()
                        || !self.follow_ups.is_empty() =>
                    {
                        return Err("the terms of a removal go with `preview_digest`, the digest of its approved \
                                    preview: removal_preview returns it"
                            .to_owned());
                    }
                    None => None,
                };
                MilestoneOp::Leave { milestone: self.milestone()?, board: self.board()?, reason, removal }
            }
            "set_target" => {
                let tip = match &self.tip {
                    Some(sha) => Some(BranchTip { sha: sha.clone(), as_of: observed(self.tip_as_of.as_deref(), now)? }),
                    None => None,
                };
                MilestoneOp::SetBoardTarget {
                    milestone: self.milestone()?,
                    board: self.board()?,
                    repo: self.needed(self.repo.as_ref(), "repo")?.to_owned(),
                    branch: self.needed(self.branch.as_ref(), "branch")?.to_owned(),
                    tip,
                }
            }
            "record_branch_tip" => MilestoneOp::RecordBranchTip {
                milestone: self.milestone()?,
                board: self.board()?,
                tip: BranchTip {
                    sha: self.needed(self.tip.as_ref(), "tip")?.to_owned(),
                    as_of: observed(self.tip_as_of.as_deref(), now)?,
                },
            },
            "scope_add" => MilestoneOp::ScopeAdd {
                milestone: self.milestone()?,
                tasks: self.tasks()?,
                blocker: self.blocker.unwrap_or(false),
                reason: self.reason,
            },
            "set_blocker" => MilestoneOp::SetBlocker {
                milestone: self.milestone()?,
                task: self.task()?,
                blocker: self.blocker.unwrap_or(true),
                reason: self.reason()?,
            },
            "attest_containment" => {
                let observed_at = observed(self.observed_at.as_deref(), now)?;
                let target = match (&self.version, &self.repo) {
                    (Some(_), Some(_)) => {
                        return Err("attest_containment names a candidate (`version`, `commit`) or a branch (`repo`, \
                                    `branch`, `tip`), not both"
                            .to_owned());
                    }
                    (Some(_), None) => {
                        let (version, commit) = self.candidate()?;
                        EvidenceTarget::Candidate { version, commit }
                    }
                    (None, Some(repo)) => EvidenceTarget::Branch {
                        repo: repo.clone(),
                        branch: self.needed(self.branch.as_ref(), "branch")?.to_owned(),
                        tip_sha: Some(self.needed(self.tip.as_ref(), "tip")?.to_owned()),
                        tip_as_of: Some(match &self.tip_as_of {
                            Some(at) => observed(Some(at), now)?,
                            None => observed_at,
                        }),
                    },
                    (None, None) => {
                        return Err("attest_containment names a candidate (`version`, `commit`) or a branch (`repo`, \
                                    `branch`, `tip`)"
                            .to_owned());
                    }
                };
                let task = self.task()?;
                MilestoneOp::AttestContainment {
                    milestone: self.milestone()?,
                    board: task.board(),
                    task,
                    pr_url: self.needed(self.pr.as_ref(), "pr")?.to_owned(),
                    landing_commit: self.needed(self.landing_commit.as_ref(), "landing_commit")?.to_owned(),
                    target,
                    observed_at,
                    note: self.note.clone(),
                }
            }
            "remove" => {
                let removal = self.terms(self.reason()?, by, now)?;
                MilestoneOp::RemoveTasks { milestone: self.milestone()?, tasks: self.tasks()?, removal }
            }
            "resolve_disarm" => {
                let reason = self.reason()?;
                let resolution = match self.kind.as_deref().map(str::trim) {
                    Some("observed_disarmed") => DisarmDraft::ObservedDisarmed {
                        head: self.needed(self.observed_head.as_ref(), "observed_head")?.to_owned(),
                        observed_at: observed(self.observed_at.as_deref(), now)?,
                        reason,
                    },
                    Some("accepted_risk") => DisarmDraft::AcceptedRisk { reason },
                    _ => return Err("resolve_disarm takes `kind`: observed_disarmed or accepted_risk".to_owned()),
                };
                MilestoneOp::ResolveDisarm {
                    milestone: self.milestone()?,
                    task: self.task()?,
                    removal_seq: self.removal_seq,
                    pr_url: self.needed(self.pr.as_ref(), "pr")?.to_owned(),
                    resolution,
                }
            }
            "resolve_late_merge" => {
                let then = match self.then.as_deref().map(str::trim) {
                    Some("ack") => LateMergeAction::ScopeOnlyAck,
                    Some("revert") => LateMergeAction::CreateRevertTasks,
                    Some("disable-feature") => LateMergeAction::CreateFeatureDisableTask,
                    _ => return Err("resolve_late_merge takes `then`: ack, revert or disable-feature".to_owned()),
                };
                MilestoneOp::ResolveLateMerge {
                    milestone: self.milestone()?,
                    task: self.task()?,
                    removal_seq: self.removal_seq,
                    pr_url: self.needed(self.pr.as_ref(), "pr")?.to_owned(),
                    action: then,
                    reason: self.reason()?,
                    follow_ups: self.follow_ups()?,
                }
            }
            "activate" => MilestoneOp::Activate { milestone: self.milestone()?, reason: self.reason },
            "focus" => {
                let milestone = self.milestone.as_deref().map(milestone_id).transpose()?;
                let op = FocusOp::SetFocus { board: self.board()?, milestone, reason: self.reason()? };
                op.check().map_err(|why| format!("invalid request: {why}"))?;
                return Ok(Ask::Change(TaskOp::BoardFocus(op)));
            }
            "policy" => {
                let (Some(spillover), Some(backlog)) = (self.spillover, self.backlog) else {
                    return Err("policy takes `spillover` and `backlog`, each true or false".to_owned());
                };
                return Ok(Ask::Change(TaskOp::BoardFocus(FocusOp::SetPolicy {
                    board: self.board()?,
                    spillover,
                    backlog,
                })));
            }
            "freeze" => MilestoneOp::Freeze { milestone: self.milestone()?, reason: self.reason()? },
            "grant_exception" => {
                MilestoneOp::GrantException { milestone: self.milestone()?, task: self.task()?, reason: self.reason()? }
            }
            "revoke_exception" => MilestoneOp::RevokeException {
                milestone: self.milestone()?,
                task: self.task()?,
                reason: self.reason()?,
            },
            "candidate_record" => {
                let (version, commit) = self.candidate()?;
                MilestoneOp::RecordCandidate { milestone: self.milestone()?, board: self.board()?, version, commit }
            }
            "candidate_verify" => {
                let (version, commit) = self.candidate()?;
                let tasks = self.tasks()?;
                let verified_tasks: BTreeSet<TaskId> = tasks.iter().cloned().collect();
                if verified_tasks.len() < tasks.len() {
                    return Err("a verification names each task once".to_owned());
                }
                MilestoneOp::VerifyCandidate {
                    milestone: self.milestone()?,
                    board: self.board()?,
                    version,
                    commit,
                    verified_tasks,
                    observed_at: observed(self.observed_at.as_deref(), now)?,
                    note: self.note,
                }
            }
            "candidate_sign_off" => {
                let (version, commit) = self.candidate()?;
                MilestoneOp::SignOffCandidate {
                    milestone: self.milestone()?,
                    board: self.board()?,
                    version,
                    commit,
                    reason: self.reason,
                }
            }
            "carry_over" => {
                let reason = self.reason()?;
                let (approvals, candidate_decisions) = self.decisions(&reason, by, now)?;
                MilestoneOp::CarryOver {
                    milestone: self.milestone()?,
                    tasks: self.tasks()?,
                    to: self.to.as_deref().map(milestone_id).transpose()?,
                    reason,
                    approvals,
                    candidate_decisions,
                }
            }
            "complete" => MilestoneOp::Complete { milestone: self.milestone()?, reason: self.reason },
            other => return Err(format!("{other}: the action is one of {}", ACTIONS.join(", "))),
        };
        op.check().map_err(|why| format!("invalid request: {why}"))?;
        Ok(Ask::Change(TaskOp::Milestone(op)))
    }
}

/// A value as the tool returns it: one JSON object.
fn json(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).unwrap_or_else(|e| format!("{{\"error\": \"unserializable answer: {e}\"}}"))
}

impl Hub {
    /// What `milestone` does: a read answered with the keeper's snapshot, or a change asked of the keeper as the ant.
    pub(crate) async fn milestone(&self, thread: &ThreadId, args: MilestoneArgs) -> Result<String, String> {
        let access = self.task_access()?;
        match args.into_ask(&self.ant, Utc::now())? {
            Ask::Read(op) => {
                let request = crate::tasks::keeper::read_of(&self.ant, op);
                let outcome =
                    access.keeping.read(&request).await.map_err(|e| format!("the read was not made: {e:#}"))?;
                match outcome {
                    Some(TaskReadOutcome::Denied(denial)) => Err(denial.to_string()),
                    Some(outcome) => Ok(json(&outcome)),
                    None => Err("no task keeper answered the read in time: try again shortly".to_owned()),
                }
            }
            Ask::Change(op) => {
                self.may_write(thread).await?;
                let mut request = ants_proto::TaskRequest::new(&ants_proto::Requester::Ant(self.ant.clone()), op);
                request.thread_id = Some(thread.clone());
                let outcome = access.ask(&request).await.map_err(|e| format!("the change was not asked: {e:#}"))?;
                match outcome {
                    Some(
                        outcome @ (TaskOutcome::MilestoneApplied { .. }
                        | TaskOutcome::FocusApplied { .. }
                        | TaskOutcome::Applied { .. }),
                    ) => Ok(json(&outcome)),
                    Some(TaskOutcome::Refused { refusal: refusal @ TaskRefusal::RemovalPreviewInvalidated { .. } }) => {
                        Err(format!(
                            "{refusal}: call milestone(action: \"removal_preview\") with the same tasks, and remove \
                             under its new digest once approved. {}",
                            json(&refusal)
                        ))
                    }
                    Some(TaskOutcome::Refused { refusal }) => Err(refused(&refusal, false)),
                    Some(other) => Err(format!("unexpected keeper answer to a milestone change: {}", json(&other))),
                    None => Err(format!(
                        "no keeper answered within {}s (the keeper runs in `ants-server serve` or `ants-server keeper`), so the change may not have \
                         been made: milestone(action: \"list\") or \"show\" tells whether it was; while none \
                         answers, tell the thread's owner",
                        ants_proto::TASKADM_WAIT.as_secs()
                    )),
                }
            }
        }
    }
}

#[tool_router(router = milestones_router, vis = "pub(in crate::mcp)")]
impl Tools {
    #[tool(description = "The milestones of the boards, the keeper's shared snapshot that `ants milestone` and ants \
        chat read. Reads (JSON): `list` (each milestone with its boards' parts and focus; `board`, `phase`, `all`, \
        `after`, `limit`), `show` (`milestone`: phase, readiness and counts overall and per board, each board's \
        target, focus and candidate, scoped tasks, removals with what they still expose; `board`, `all`, `after`, \
        `limit`), `removal_preview` (`milestone`, `tasks`, `request_exclusion`: what removing them would do and the \
        digest an approval names, changing nothing). Changes, asked of the keeper as this ant, which decides who \
        may make each (a board's lead acts for it; a milestone's owner for it): `create` (`name`, `board`, \
        `release_version`, `owner`), `invite` (`board`), `accept` or `decline` (`board`, `release_version`, \
        `owner`, `reason`), `leave` (`board`, `reason`, and with tasks still scoped the removal terms below), \
        `set_target` (`board`, `repo`, `branch`, `tip`, `tip_as_of`), `record_branch_tip` (`board`, `tip`), \
        `scope_add` (`tasks`, `blocker`), `set_blocker` (`task`, `blocker` false to unset, `reason`), \
        `attest_containment` (`task`, `pr`, `landing_commit`, and a candidate `version`+`commit` or a branch \
        `repo`+`branch`+`tip`: history only, never contents), `remove` (`tasks`, `reason`, `preview_digest` from \
        removal_preview, `request_exclusion`, `approve` boards, `void_candidates` BOARD=VERSION@COMMIT, `then` \
        scope-only/revert/disable-feature, `follow_ups` BOARD=TITLE; a preview changed since is refused with what \
        changed: preview again), `resolve_disarm` (`task`, `pr`, `kind` observed_disarmed with `observed_head` or \
        accepted_risk, `reason`; neither proves exclusion), `resolve_late_merge` (`task`, `pr`, `then` \
        ack/revert/disable-feature, `reason`, `follow_ups`), `activate`, `focus` (`board`, `milestone` or none, \
        `reason`), `policy` (`board`, `spillover`, `backlog`), `freeze` (`reason`), `grant_exception` or \
        `revoke_exception` (`task`, `reason`), `candidate_record`, `candidate_verify` (with `tasks`) or \
        `candidate_sign_off` (`board`, `version`, `commit`), `carry_over` (`tasks`, `to` or none for the backlog, \
        `reason`), `complete`. No action tags, publishes or deploys. Changes are refused on a thread a webhook or \
        schedule started, or one an attempt at a task of untrusted origin works or worked on.")]
    async fn milestone(
        &self,
        Parameters(args): Parameters<MilestoneArgs>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.milestone(&thread, args).await))
    }
}

#[cfg(test)]
mod tests;
