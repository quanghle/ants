//! `ants milestone`: create milestones, invite boards to them and answer, set each board's target, change their scope
//! (adding, marking blockers, removing under a preview's digest), freeze them, grant exceptions, record, verify and sign
//! off each board's candidate, carry work over and complete them, and set each board's focus and policy
//! (`docs/design/milestones.md` §10). Each subcommand turns into one keeper request ([`Ask`]): a change
//! ([`TaskOp::Milestone`], [`TaskOp::BoardFocus`]) or a read ([`TaskReadOp`]), whose answer [`render`] prints.
//!
//! Not wired to `ants` yet: the calls go through the shared client of ants-nu3.10, and until it lands the
//! subcommands are parsed and rendered against the ants-proto fixtures in the tests only.
#![cfg_attr(not(test), expect(dead_code, reason = "wired to `ants` with the shared client (ants-nu3.10, ants-nu3.12)"))]

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    BoardPrefix, BranchTip, CandidateDecision, DisarmDraft, EvidenceTarget, FocusOp, FollowUpDraft, InviteResponse,
    LateMergeAction, ListMilestonesQuery, MilestoneId, MilestoneOp, MilestonePhase, MilestoneTaskScope, RemovalAction,
    RemovalTerms, ScopeApproval, ShowMilestoneQuery, TaskDraft, TaskId, TaskOp, TaskReadOp, UserId,
};
use chrono::{DateTime, Utc};
use clap::{Args, Subcommand};

use crate::teams::parse_name;

pub(crate) mod render;

/// Where `ants chat` (ants-nu3.11, its Milestones Work view and `/milestone`) and the MCP `milestone` tool
/// (ants-nu3.13, by action) do what each subcommand does: the rows `tui/parity.rs` takes once `ants milestone` is wired.
pub(crate) const PARITY: &[(&str, &str, &str)] = &[
    ("milestone create", "/milestone create", "create"),
    ("milestone list", "Work: Milestones", "list"),
    ("milestone show", "Work: Milestones, a milestone opened", "show"),
    ("milestone invite", "/milestone invite", "invite"),
    ("milestone accept", "/milestone accept", "accept"),
    ("milestone decline", "/milestone decline", "decline"),
    ("milestone leave", "/milestone leave", "leave"),
    ("milestone target set", "/milestone target set", "set_target"),
    ("milestone target tip", "/milestone target tip", "record_branch_tip"),
    ("milestone scope-add", "/milestone scope-add", "scope_add"),
    ("milestone blocker", "/milestone blocker", "set_blocker"),
    ("milestone attest-containment", "/milestone attest-containment", "attest_containment"),
    ("milestone remove", "Work: Milestones, the removal preview", "removal_preview, remove"),
    ("milestone resolve-disarm", "Work: Milestones, Removal Watch & Forge Actions", "resolve_disarm"),
    ("milestone resolve-late-merge", "Work: Milestones, Removal Watch & Forge Actions", "resolve_late_merge"),
    ("milestone activate", "/milestone activate", "activate"),
    ("milestone focus", "/milestone focus", "focus"),
    ("milestone policy", "/milestone policy", "policy"),
    ("milestone freeze", "/milestone freeze", "freeze"),
    ("milestone exception grant", "/milestone exception grant", "grant_exception"),
    ("milestone exception revoke", "/milestone exception revoke", "revoke_exception"),
    ("milestone candidate record", "/milestone candidate record", "candidate_record"),
    ("milestone candidate verify", "/milestone candidate verify", "candidate_verify"),
    ("milestone candidate sign-off", "/milestone candidate sign-off", "candidate_sign_off"),
    ("milestone carryover", "/milestone carryover", "carry_over"),
    ("milestone complete", "/milestone complete", "complete"),
];

/// The priority of a follow-up task a removal or a late merge's resolution creates.
const FOLLOW_UP_PRIORITY: u8 = 2;

/// `ants milestone`: its subcommand, and whether it prints JSON.
#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct MilestoneArgs {
    #[command(subcommand)]
    pub command: MilestoneCommand,
    /// The keeper's answer as one JSON object; a refusal exits non-zero all the same.
    #[arg(long, global = true)]
    pub json: bool,
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum MilestoneCommand {
    /// Create a milestone on a board, which takes part in it from the start; the keeper picks its id (`ms-…`).
    Create {
        /// One line of up to 200 characters.
        name: String,
        /// The board creating it, the milestone's owner board.
        #[arg(long)]
        board: BoardPrefix,
        /// The board's release version for it, which puts the milestone on the release path (freeze, candidates).
        /// Setting it never tags, publishes or deploys.
        #[arg(long, value_name = "VERSION")]
        release_version: Option<String>,
        /// Who answers for it on the board; the board's lead when not given.
        #[arg(long, value_name = "USER", value_parser = parse_name)]
        owner: Option<UserId>,
    },
    /// List the milestones, those not complete or with --all every one, with each board's part and focus.
    List {
        /// Only those the board accepted or is invited to.
        #[arg(long)]
        board: Option<BoardPrefix>,
        /// Only those in this phase: planning, active, feature_freeze, release_candidate or complete.
        #[arg(long, value_parser = parse_phase)]
        phase: Option<MilestonePhase>,
        /// Complete ones too.
        #[arg(long, conflicts_with = "phase")]
        all: bool,
        /// The page after this milestone, the last of the previous page.
        #[arg(long, value_name = "MILESTONE")]
        after: Option<MilestoneId>,
        /// How many milestones a page shows: 1-200, 100 when not given.
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
    },
    /// Show a milestone: its phase, readiness and counts overall and per board, each board's target, focus and
    /// candidate, its scoped tasks not closed (or with --all every one), and its removals with what they still expose.
    Show {
        milestone: MilestoneId,
        /// Only this board's part; the overall counts stay the whole milestone's.
        #[arg(long)]
        board: Option<BoardPrefix>,
        /// Closed tasks too.
        #[arg(long)]
        all: bool,
        /// The page of a board's tasks after this cursor, as a truncated page names it (`BOARD:TASK`), showing that
        /// board's part alone.
        #[arg(long, value_name = "CURSOR")]
        after: Option<String>,
        /// How many tasks of a board a page shows: 1-500, 200 when not given.
        #[arg(long, value_name = "N")]
        limit: Option<u32>,
    },
    /// Invite a board to take part in a milestone: by the milestone's owner.
    Invite { milestone: MilestoneId, board: BoardPrefix },
    /// Accept an invitation for a board, with its release version and local owner.
    Accept {
        milestone: MilestoneId,
        board: BoardPrefix,
        /// The board's release version for it. Setting it never tags, publishes or deploys.
        #[arg(long, value_name = "VERSION")]
        release_version: Option<String>,
        /// Who answers for it on the board; the board's lead when not given.
        #[arg(long, value_name = "USER", value_parser = parse_name)]
        owner: Option<UserId>,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Decline an invitation for a board.
    Decline {
        milestone: MilestoneId,
        board: BoardPrefix,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Take a board out of a milestone it accepted. Its tasks still in scope leave with it as a removal does: name
    /// the digest of their preview (`remove --preview`) and its terms.
    Leave {
        milestone: MilestoneId,
        board: BoardPrefix,
        /// Why, up to 2000 characters; also the reason of the removal of its tasks.
        #[arg(long)]
        reason: String,
        #[command(flatten)]
        terms: RemovalArgs,
    },
    /// A board's target: the repository and branch its tasks' work lands on, and the branch's tip.
    #[command(subcommand)]
    Target(TargetCommand),
    /// Add tasks to a milestone's scope.
    ScopeAdd {
        milestone: MilestoneId,
        #[arg(required = true)]
        tasks: Vec<TaskId>,
        /// Mark them blockers: the milestone is not ready while one is open.
        #[arg(long)]
        blocker: bool,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Mark a scoped task a blocker of the milestone, or with --unset no longer.
    Blocker {
        milestone: MilestoneId,
        task: TaskId,
        #[arg(long)]
        unset: bool,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: String,
    },
    /// Attest that the commit a task's pull request landed is in the history of its board's target: history only,
    /// never contents, as a later revert can undo it.
    AttestContainment(Box<AttestArgs>),
    /// Remove tasks from a milestone's scope: --preview shows what it would do and the digest to approve, which the
    /// removal then names with its terms. A removal leaves the scope only: nothing reverts by itself.
    Remove(Box<RemoveArgs>),
    /// Resolve a disarm a removal left to do on a pull request: seen disarmed on the forge at a head, or the risk
    /// accepted. Neither proves the work is left out of a release.
    ResolveDisarm(Box<ResolveDisarmArgs>),
    /// Decide what to do of a removed task's pull request that landed after its removal.
    ResolveLateMerge(Box<ResolveLateMergeArgs>),
    /// Activate a milestone: at the first activation its scope becomes the original commitment.
    Activate {
        milestone: MilestoneId,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Focus a board on a milestone, or with --none on none: its scoped tasks go first.
    Focus {
        board: BoardPrefix,
        #[arg(required_unless_present = "none")]
        milestone: Option<MilestoneId>,
        #[arg(long, conflicts_with = "milestone")]
        none: bool,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: String,
    },
    /// Set whether a focused board starts tasks of other milestones (spillover) and of none (backlog).
    Policy {
        board: BoardPrefix,
        /// Start ready tasks of other milestones: on or off.
        #[arg(long, value_name = "on|off", value_parser = parse_switch, action = clap::ArgAction::Set)]
        spillover: bool,
        /// Start ready tasks of no milestone: on or off.
        #[arg(long, value_name = "on|off", value_parser = parse_switch, action = clap::ArgAction::Set)]
        backlog: bool,
    },
    /// Freeze a milestone's features: its scoped tasks not started start only with an exception.
    Freeze {
        milestone: MilestoneId,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: String,
    },
    /// Let a scoped task start under the freeze, or no longer.
    #[command(subcommand)]
    Exception(ExceptionCommand),
    /// A board's release candidate: record it, verify which tasks' work it holds, sign it off.
    #[command(subcommand)]
    Candidate(CandidateCommand),
    /// Carry tasks over to a planned milestone, or with --backlog to none: none is marked done.
    Carryover {
        milestone: MilestoneId,
        #[arg(required = true)]
        tasks: Vec<TaskId>,
        /// The planned milestone they go to.
        #[arg(long, value_name = "MILESTONE", required_unless_present = "backlog")]
        to: Option<MilestoneId>,
        #[arg(long, conflicts_with = "to")]
        backlog: bool,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: String,
        /// Approve the carryover for a board after the freeze, as one who acts for it; once per board.
        #[arg(long = "approve", value_name = "BOARD")]
        approvals: Vec<BoardPrefix>,
        /// Void a board's pinned candidate, naming it: BOARD=VERSION@COMMIT; once per board.
        #[arg(long = "void-candidate", value_name = "BOARD=VERSION@COMMIT", value_parser = parse_board_candidate)]
        void_candidates: Vec<(BoardPrefix, String, String)>,
        /// Why the candidates are voided, up to 2000 characters; the carryover's reason when not given.
        #[arg(long, value_name = "WHY", requires = "void_candidates")]
        void_reason: Option<String>,
    },
    /// Complete a milestone: the boards focused on it focus on none.
    Complete {
        milestone: MilestoneId,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: Option<String>,
    },
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum TargetCommand {
    /// Set a board's target: its repository and branch, with the branch's tip if resolved.
    Set {
        milestone: MilestoneId,
        board: BoardPrefix,
        /// The repository's canonical HTTPS URL, such as https://host/account/repo.
        #[arg(long, value_name = "URL")]
        repo: String,
        #[arg(long)]
        branch: String,
        /// The branch's tip, a full commit, as resolved outside ants.
        #[arg(long, value_name = "SHA")]
        tip: Option<String>,
        /// When the tip was observed: an RFC 3339 time, now when not given.
        #[arg(long, value_name = "TIME", requires = "tip", value_parser = parse_observed)]
        tip_as_of: Option<DateTime<Utc>>,
    },
    /// Record the tip of a board's target branch, a full commit, as observed outside ants.
    Tip {
        milestone: MilestoneId,
        board: BoardPrefix,
        sha: String,
        /// When it was observed: an RFC 3339 time, now when not given.
        #[arg(long, value_name = "TIME", value_parser = parse_observed)]
        as_of: Option<DateTime<Utc>>,
    },
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExceptionCommand {
    /// Let a scoped task start under the freeze.
    Grant {
        milestone: MilestoneId,
        task: TaskId,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: String,
    },
    /// Take a freeze exception back.
    Revoke {
        milestone: MilestoneId,
        task: TaskId,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: String,
    },
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum CandidateCommand {
    /// Record a board's release candidate: its version at a full commit.
    Record { milestone: MilestoneId, board: BoardPrefix, version: String, commit: String },
    /// Record that a board's candidate holds the work of the tasks named, as verified outside ants.
    Verify {
        milestone: MilestoneId,
        board: BoardPrefix,
        version: String,
        commit: String,
        /// A task whose work the candidate holds; once per task.
        #[arg(long = "task", value_name = "TASK", required = true)]
        tasks: Vec<TaskId>,
        /// When it was verified: an RFC 3339 time, now when not given.
        #[arg(long, value_name = "TIME", value_parser = parse_observed)]
        observed_at: Option<DateTime<Utc>>,
        /// Up to 2000 characters.
        #[arg(long)]
        note: Option<String>,
    },
    /// Sign off a board's candidate.
    SignOff {
        milestone: MilestoneId,
        board: BoardPrefix,
        version: String,
        commit: String,
        /// Why, up to 2000 characters.
        #[arg(long)]
        reason: Option<String>,
    },
}

/// The terms of a removal of scoped tasks, which `remove` and `leave` carry.
#[derive(Args, Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RemovalArgs {
    /// The digest of the removal preview approved (`sha256:…`), as `remove --preview` shows it.
    #[arg(long, value_name = "DIGEST")]
    pub preview_digest: Option<String>,
    /// Ask that the removed work stay out of the release: their open pull requests' automatic merges are left to
    /// disarm on the forge. It proves nothing left out.
    #[arg(long)]
    pub request_exclusion: bool,
    /// Approve the removal for a board after the freeze, as one who acts for it; once per board.
    #[arg(long = "approve", value_name = "BOARD", requires = "preview_digest")]
    pub approvals: Vec<BoardPrefix>,
    /// Void a board's pinned candidate, naming it: BOARD=VERSION@COMMIT; once per board.
    #[arg(long = "void-candidate", value_name = "BOARD=VERSION@COMMIT", value_parser = parse_board_candidate, requires = "preview_digest")]
    pub void_candidates: Vec<(BoardPrefix, String, String)>,
    /// Why the candidates are voided, up to 2000 characters; the removal's reason when not given.
    #[arg(long, value_name = "WHY", requires = "void_candidates")]
    pub void_reason: Option<String>,
    /// What to do of merged work beside leaving the scope: scope-only, revert (a follow-up task per revert) or
    /// disable-feature (one follow-up task).
    #[arg(long, value_name = "ACTION", value_parser = parse_removal_action, requires = "preview_digest")]
    pub action: Option<RemovalAction>,
    /// A follow-up task of a revert or a disabling: BOARD=TITLE; once per task.
    #[arg(long = "follow-up", value_name = "BOARD=TITLE", value_parser = parse_follow_up, requires = "preview_digest")]
    pub follow_ups: Vec<FollowUpDraft>,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct RemoveArgs {
    pub milestone: MilestoneId,
    #[arg(required = true)]
    pub tasks: Vec<TaskId>,
    /// Show what removing them would do, and the digest an approval names, changing nothing.
    #[arg(long, conflicts_with_all = ["preview_digest", "reason"])]
    pub preview: bool,
    /// Why, up to 2000 characters.
    #[arg(long, required_unless_present = "preview")]
    pub reason: Option<String>,
    #[command(flatten)]
    pub terms: RemovalArgs,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct AttestArgs {
    pub milestone: MilestoneId,
    /// The task whose pull request landed; its board is the one attesting.
    pub task: TaskId,
    /// The pull request's URL.
    #[arg(long, value_name = "URL")]
    pub pr: String,
    /// The commit its landing made, in full: for a squash, the merge commit.
    #[arg(long, value_name = "SHA")]
    pub landing_commit: String,
    /// The board's candidate it is in the history of: VERSION@COMMIT.
    #[arg(long, value_name = "VERSION@COMMIT", value_parser = parse_candidate, conflicts_with_all = ["repo", "branch", "tip"], required_unless_present = "repo")]
    pub candidate: Option<(String, String)>,
    /// The target branch's repository, as `target set` names it.
    #[arg(long, value_name = "URL", requires_all = ["branch", "tip"])]
    pub repo: Option<String>,
    #[arg(long, requires = "repo")]
    pub branch: Option<String>,
    /// The branch's resolved tip it is in the history of.
    #[arg(long, value_name = "SHA", requires = "repo")]
    pub tip: Option<String>,
    /// When the tip was resolved: an RFC 3339 time, the observation's when not given.
    #[arg(long, value_name = "TIME", requires = "tip", value_parser = parse_observed)]
    pub tip_as_of: Option<DateTime<Utc>>,
    /// When the history was observed: an RFC 3339 time, now when not given.
    #[arg(long, value_name = "TIME", value_parser = parse_observed)]
    pub observed_at: Option<DateTime<Utc>>,
    /// Up to 2000 characters.
    #[arg(long)]
    pub note: Option<String>,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolveDisarmArgs {
    pub milestone: MilestoneId,
    /// The removed task.
    #[arg(long)]
    pub task: TaskId,
    /// Its pull request's URL.
    #[arg(long, value_name = "URL")]
    pub pr: String,
    /// The head, a full commit, at which the pull request was seen disarmed on the forge.
    #[arg(long, value_name = "SHA", required_unless_present = "accept_risk")]
    pub observed_head: Option<String>,
    /// When it was seen disarmed: an RFC 3339 time, now when not given.
    #[arg(long, value_name = "TIME", requires = "observed_head", value_parser = parse_observed)]
    pub observed_at: Option<DateTime<Utc>>,
    /// Accept the risk without an observed disarm.
    #[arg(long, conflicts_with = "observed_head")]
    pub accept_risk: bool,
    /// Why, up to 2000 characters.
    #[arg(long)]
    pub reason: String,
    /// The removal's record, its latest when not given.
    #[arg(long, value_name = "SEQ")]
    pub removal_seq: Option<u64>,
}

#[derive(Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolveLateMergeArgs {
    pub milestone: MilestoneId,
    /// The removed task.
    #[arg(long)]
    pub task: TaskId,
    /// Its pull request's URL.
    #[arg(long, value_name = "URL")]
    pub pr: String,
    /// ack (leave the scope as it is), revert (a follow-up task per revert) or disable-feature (one follow-up task).
    #[arg(long, value_name = "ACTION", value_parser = parse_late_merge_action)]
    pub action: LateMergeAction,
    /// Why, up to 2000 characters.
    #[arg(long)]
    pub reason: String,
    /// A follow-up task of a revert or a disabling: BOARD=TITLE; once per task.
    #[arg(long = "follow-up", value_name = "BOARD=TITLE", value_parser = parse_follow_up)]
    pub follow_ups: Vec<FollowUpDraft>,
    /// The removal's record, its latest when not given.
    #[arg(long, value_name = "SEQ")]
    pub removal_seq: Option<u64>,
}

/// What a subcommand asks the keeper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ask {
    Change(TaskOp),
    Read(TaskReadOp),
}

impl MilestoneCommand {
    /// The request it makes as `by` at `now`, checked as the keeper checks its shape.
    pub(crate) fn ask(self, by: &UserId, now: DateTime<Utc>) -> Result<Ask, String> {
        let ask = self.into_ask(by, now)?;
        match &ask {
            Ask::Change(TaskOp::Milestone(op)) => op.check()?,
            Ask::Change(TaskOp::BoardFocus(op)) => op.check()?,
            Ask::Change(_) => {}
            Ask::Read(op) => op.check().map_err(|denial| denial.to_string())?,
        }
        Ok(ask)
    }

    #[expect(clippy::too_many_lines, reason = "one arm per subcommand, each a few lines")]
    fn into_ask(self, by: &UserId, now: DateTime<Utc>) -> Result<Ask, String> {
        let op = match self {
            Self::Create { name, board, release_version, owner } => {
                MilestoneOp::Create { name, board, release_version, local_owner: owner }
            }
            Self::List { board, phase, all, after, limit } => {
                let query = ListMilestonesQuery { board, phase, include_completed: all, cursor: after, limit };
                return Ok(Ask::Read(TaskReadOp::ListMilestones(query)));
            }
            Self::Show { milestone, board, all, after, limit } => {
                let task_scope = if all { MilestoneTaskScope::All } else { MilestoneTaskScope::Open };
                // A cursor pages the board it names: show that board's part.
                let board = board.or_else(|| after.as_deref().and_then(ants_proto::parse_task_cursor).map(|(b, _)| b));
                let query = ShowMilestoneQuery { milestone, board, task_scope, cursor: after, limit };
                return Ok(Ask::Read(TaskReadOp::ShowMilestone(query)));
            }
            Self::Invite { milestone, board } => MilestoneOp::Invite { milestone, board },
            Self::Accept { milestone, board, release_version, owner, reason } => MilestoneOp::Respond {
                milestone,
                board,
                response: InviteResponse::Accept,
                release_version,
                local_owner: owner,
                reason,
            },
            Self::Decline { milestone, board, reason } => MilestoneOp::Respond {
                milestone,
                board,
                response: InviteResponse::Decline,
                release_version: None,
                local_owner: None,
                reason,
            },
            Self::Leave { milestone, board, reason, terms } => {
                let removal = terms.preview_digest.is_some().then(|| terms.into_terms(reason.clone(), by, now));
                MilestoneOp::Leave { milestone, board, reason, removal }
            }
            Self::Target(TargetCommand::Set { milestone, board, repo, branch, tip, tip_as_of }) => {
                let tip = tip.map(|sha| BranchTip { sha, as_of: tip_as_of.unwrap_or(now) });
                MilestoneOp::SetBoardTarget { milestone, board, repo, branch, tip }
            }
            Self::Target(TargetCommand::Tip { milestone, board, sha, as_of }) => {
                MilestoneOp::RecordBranchTip { milestone, board, tip: BranchTip { sha, as_of: as_of.unwrap_or(now) } }
            }
            Self::ScopeAdd { milestone, tasks, blocker, reason } => {
                MilestoneOp::ScopeAdd { milestone, tasks, blocker, reason }
            }
            Self::Blocker { milestone, task, unset, reason } => {
                MilestoneOp::SetBlocker { milestone, task, blocker: !unset, reason }
            }
            Self::AttestContainment(args) => args.into_op(now),
            Self::Remove(args) => {
                let RemoveArgs { milestone, tasks, preview, reason, terms } = *args;
                if preview {
                    let request_exclusion = terms.request_exclusion;
                    if terms != (RemovalArgs { request_exclusion, ..RemovalArgs::default() }) {
                        return Err("a preview takes no terms but --request-exclusion: the others go with \
                                    --preview-digest"
                            .to_owned());
                    }
                    return Ok(Ask::Read(TaskReadOp::RemovalPreview { milestone, tasks, request_exclusion }));
                }
                if terms.preview_digest.is_none() {
                    return Err(format!(
                        "a removal names the digest of its approved preview: `ants milestone remove {milestone} \
                         TASK… --preview` shows it"
                    ));
                }
                let removal = terms.into_terms(reason.unwrap_or_default(), by, now);
                MilestoneOp::RemoveTasks { milestone, tasks, removal }
            }
            Self::ResolveDisarm(args) => {
                let ResolveDisarmArgs { milestone, task, pr, observed_head, observed_at, reason, removal_seq, .. } =
                    *args;
                let resolution = match observed_head {
                    Some(head) => {
                        DisarmDraft::ObservedDisarmed { head, observed_at: observed_at.unwrap_or(now), reason }
                    }
                    None => DisarmDraft::AcceptedRisk { reason },
                };
                MilestoneOp::ResolveDisarm { milestone, task, removal_seq, pr_url: pr, resolution }
            }
            Self::ResolveLateMerge(args) => {
                let ResolveLateMergeArgs { milestone, task, pr, action, reason, follow_ups, removal_seq } = *args;
                MilestoneOp::ResolveLateMerge { milestone, task, removal_seq, pr_url: pr, action, reason, follow_ups }
            }
            Self::Activate { milestone, reason } => MilestoneOp::Activate { milestone, reason },
            Self::Focus { board, milestone, reason, .. } => {
                return Ok(Ask::Change(TaskOp::BoardFocus(FocusOp::SetFocus { board, milestone, reason })));
            }
            Self::Policy { board, spillover, backlog } => {
                return Ok(Ask::Change(TaskOp::BoardFocus(FocusOp::SetPolicy { board, spillover, backlog })));
            }
            Self::Freeze { milestone, reason } => MilestoneOp::Freeze { milestone, reason },
            Self::Exception(ExceptionCommand::Grant { milestone, task, reason }) => {
                MilestoneOp::GrantException { milestone, task, reason }
            }
            Self::Exception(ExceptionCommand::Revoke { milestone, task, reason }) => {
                MilestoneOp::RevokeException { milestone, task, reason }
            }
            Self::Candidate(CandidateCommand::Record { milestone, board, version, commit }) => {
                MilestoneOp::RecordCandidate { milestone, board, version, commit }
            }
            Self::Candidate(CandidateCommand::Verify {
                milestone,
                board,
                version,
                commit,
                tasks,
                observed_at,
                note,
            }) => {
                let verified_tasks: BTreeSet<TaskId> = tasks.iter().cloned().collect();
                if verified_tasks.len() < tasks.len() {
                    return Err("a verification names each task once".to_owned());
                }
                let observed_at = observed_at.unwrap_or(now);
                MilestoneOp::VerifyCandidate { milestone, board, version, commit, verified_tasks, observed_at, note }
            }
            Self::Candidate(CandidateCommand::SignOff { milestone, board, version, commit, reason }) => {
                MilestoneOp::SignOffCandidate { milestone, board, version, commit, reason }
            }
            Self::Carryover { milestone, tasks, to, reason, approvals, void_candidates, void_reason, .. } => {
                let terms = RemovalArgs { approvals, void_candidates, void_reason, ..RemovalArgs::default() }
                    .into_terms(reason.clone(), by, now);
                let (approvals, candidate_decisions) = (terms.approvals, terms.candidate_decisions);
                MilestoneOp::CarryOver { milestone, tasks, to, reason, approvals, candidate_decisions }
            }
            Self::Complete { milestone, reason } => MilestoneOp::Complete { milestone, reason },
        };
        Ok(Ask::Change(TaskOp::Milestone(op)))
    }
}

impl RemovalArgs {
    /// The terms it names, for a removal for `reason`, approved and decided by `by` at `now`.
    fn into_terms(self, reason: String, by: &UserId, now: DateTime<Utc>) -> RemovalTerms {
        let approval = || ScopeApproval { by: by.clone(), at: now };
        let approvals: BTreeMap<_, _> = self.approvals.into_iter().map(|board| (board, approval())).collect();
        let void_reason = self.void_reason.unwrap_or_else(|| reason.clone());
        let candidate_decisions = self
            .void_candidates
            .into_iter()
            .map(|(board, version, commit)| {
                let decision =
                    CandidateDecision { version, commit, by: by.clone(), at: now, reason: void_reason.clone() };
                (board, decision)
            })
            .collect();
        RemovalTerms {
            reason,
            preview_digest: self.preview_digest.unwrap_or_default(),
            request_exclusion: self.request_exclusion,
            approvals,
            candidate_decisions,
            action: self.action.unwrap_or_default(),
            follow_ups: self.follow_ups,
        }
    }
}

impl AttestArgs {
    fn into_op(self, now: DateTime<Utc>) -> MilestoneOp {
        let observed_at = self.observed_at.unwrap_or(now);
        let target = match (self.candidate, self.repo, self.branch) {
            (Some((version, commit)), _, _) => EvidenceTarget::Candidate { version, commit },
            (None, Some(repo), Some(branch)) => EvidenceTarget::Branch {
                repo,
                branch,
                tip_as_of: self.tip.as_ref().map(|_| self.tip_as_of.unwrap_or(observed_at)),
                tip_sha: self.tip,
            },
            _ => EvidenceTarget::Unset,
        };
        MilestoneOp::AttestContainment {
            milestone: self.milestone,
            board: self.task.board(),
            task: self.task,
            pr_url: self.pr,
            landing_commit: self.landing_commit,
            target,
            observed_at,
            note: self.note,
        }
    }
}

/// A phase as the command line names it.
fn parse_phase(s: &str) -> Result<MilestonePhase, String> {
    serde_json::from_value(serde_json::Value::String(s.to_owned()))
        .map_err(|_| format!("{s}: a phase is planning, active, feature_freeze, release_candidate or complete"))
}

fn parse_switch(s: &str) -> Result<bool, String> {
    match s {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err(format!("{s}: say on or off")),
    }
}

/// A time something was observed: RFC 3339.
fn parse_observed(s: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| format!("{s}: give an RFC 3339 time, such as 2026-12-15T18:00:00Z"))
}

/// A candidate as the command line names it: VERSION@COMMIT.
fn parse_candidate(s: &str) -> Result<(String, String), String> {
    match s.rsplit_once('@') {
        Some((version, commit)) if !version.is_empty() && !commit.is_empty() => {
            Ok((version.to_owned(), commit.to_owned()))
        }
        _ => Err(format!("{s}: name a candidate as VERSION@COMMIT")),
    }
}

fn parse_board_candidate(s: &str) -> Result<(BoardPrefix, String, String), String> {
    let (board, candidate) = s.split_once('=').ok_or_else(|| format!("{s}: say BOARD=VERSION@COMMIT"))?;
    let board = board.parse().map_err(|e| format!("{board}: {e}"))?;
    let (version, commit) = parse_candidate(candidate)?;
    Ok((board, version, commit))
}

fn parse_removal_action(s: &str) -> Result<RemovalAction, String> {
    match s {
        "scope-only" => Ok(RemovalAction::ScopeOnly),
        "revert" => Ok(RemovalAction::CreateRevertTasks),
        "disable-feature" => Ok(RemovalAction::CreateFeatureDisableTask),
        _ => Err(format!("{s}: an action is scope-only, revert or disable-feature")),
    }
}

fn parse_late_merge_action(s: &str) -> Result<LateMergeAction, String> {
    match s {
        "ack" => Ok(LateMergeAction::ScopeOnlyAck),
        "revert" => Ok(LateMergeAction::CreateRevertTasks),
        "disable-feature" => Ok(LateMergeAction::CreateFeatureDisableTask),
        _ => Err(format!("{s}: an action is ack, revert or disable-feature")),
    }
}

/// A follow-up task as the command line names it: BOARD=TITLE, at priority 2.
fn parse_follow_up(s: &str) -> Result<FollowUpDraft, String> {
    let (board, title) = s.split_once('=').ok_or_else(|| format!("{s}: say BOARD=TITLE"))?;
    let board = board.parse().map_err(|e| format!("{board}: {e}"))?;
    Ok(FollowUpDraft { board, draft: TaskDraft::new(title, FOLLOW_UP_PRIORITY) })
}

#[cfg(test)]
mod tests;
