//! What `ants milestone` prints of the keeper's answers: a list, a milestone in detail, a removal preview, why a task
//! waits, a change applied and a refusal. Every text the keeper relays was written by someone else, so each passes
//! through [`one_line`] before it reaches the terminal; ids, boards and users are checked types already. The three
//! kinds of release-inclusion evidence (landed, contained, verified in the candidate) print apart, and nothing printed
//! says work is left out of a release.

use ants_proto::{
    BlockerRef, BoardFocusEntry, CandidateView, DepKind, DisarmResolution, DisarmStatus, DisarmTrigger, DispatchRank,
    EvidenceSlot, EvidenceTarget, EvidenceUnknownReason, FocusStatus, LandedSource, LateMergeAction, LateMergeWarning,
    MilestoneBoardSnapshot, MilestoneBoardSummary, MilestoneCounts, MilestoneListSnapshot, MilestoneOverall,
    MilestoneSnapshot, MilestoneSummary, MilestoneTaskScope, MilestoneTaskView, ObservableArmState, ObservedPrState,
    OutstandingDisarm, PrRemovalEvidence, PreviewInvalidationReason, ProjectedNotReady, RemovalChoice, RemovalExposure,
    RemovalKind, RemovalPreview, RemovalRecord, RemovalWorkState, TaskOutcome, TaskReadDenial, TaskRefusal,
    TaskWhySnapshot, WatchOrigin, WatchedPr, WatchedPrState, one_line,
};
use chrono::{DateTime, Utc};

/// The widest a name, a title or a version prints.
const NAME_WIDTH: usize = 80;
/// The widest a reason or a note prints.
const REASON_WIDTH: usize = 200;
/// The widest a URL, a repository or a branch prints.
const URL_WIDTH: usize = 200;
/// What every view of removal evidence says once: none of it shows work left out.
pub(crate) const NOT_EXCLUSION: &str =
    "none of this evidence shows work left out of a release: a removal leaves the scope only";

fn name(text: &str) -> String {
    one_line(text, NAME_WIDTH)
}

fn reason(text: &str) -> String {
    one_line(text, REASON_WIDTH)
}

fn url(text: &str) -> String {
    one_line(text, URL_WIDTH)
}

fn time(at: DateTime<Utc>) -> String {
    at.format("%Y-%m-%d %H:%M:%SZ").to_string()
}

fn on_off(on: bool) -> &'static str {
    if on { "on" } else { "off" }
}

fn snake(value: &impl serde::Serialize) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        _ => "?".to_owned(),
    }
}

/// A list of milestones ([`ants_proto::TaskReadOp::ListMilestones`]).
pub(crate) fn list(snapshot: &MilestoneListSnapshot) -> Vec<String> {
    let mut lines = Vec::new();
    if !snapshot.board_focuses.is_empty() {
        lines.push("focus:".to_owned());
        lines.extend(snapshot.board_focuses.iter().map(|entry| format!("  {}", focus_entry(entry))));
    }
    if snapshot.milestones.is_empty() {
        lines.push("no milestone".to_owned());
    }
    for item in &snapshot.milestones {
        lines.push(summary_line(&item.milestone));
        lines.push(format!("  overall: {}", overall_line(&item.overall)));
        for board in &item.boards {
            lines.push(format!("  {}", board_line(board)));
        }
    }
    let shown = snapshot.milestones.len();
    match &snapshot.next_cursor {
        Some(last) if snapshot.truncated => {
            lines.push(format!("{shown} of {} milestones: --after {last} shows the next page", snapshot.total));
        }
        _ => lines.push(format!("{shown} of {} milestones, as of {}", snapshot.total, time(snapshot.as_of))),
    }
    lines
}

fn focus_entry(entry: &BoardFocusEntry) -> String {
    let readable = if entry.readable { "" } else { " (not readable)" };
    let focus = match (&entry.active_focus, &entry.active_focus_name) {
        (Some(id), Some(focus)) => format!("{id} ({})", name(focus)),
        (Some(id), None) => id.to_string(),
        (None, _) => "none".to_owned(),
    };
    format!(
        "{}{readable}: {focus}, spillover {}, backlog {}",
        entry.board,
        on_off(entry.spillover),
        on_off(entry.backlog)
    )
}

fn summary_line(summary: &MilestoneSummary) -> String {
    let path = if summary.release_path { ", release path" } else { "" };
    let frozen = summary.frozen_at.map_or_else(String::new, |at| format!(", frozen {}", time(at)));
    format!(
        "{} [{}] {} (owner board {}{path}{frozen})",
        summary.id,
        summary.phase,
        name(&summary.name),
        summary.owner_board
    )
}

fn overall_line(overall: &MilestoneOverall) -> String {
    let mut line = if overall.ready {
        "ready".to_owned()
    } else if overall.not_ready_boards.is_empty() {
        "not ready".to_owned()
    } else {
        let boards: Vec<String> = overall.not_ready_boards.iter().map(ToString::to_string).collect();
        format!("not ready (boards {})", boards.join(", "))
    };
    line = format!("{line}; {}", progress(&overall.counts));
    if overall.pending_disarms > 0 {
        line = format!("{line}; {} disarm(s) left to do", overall.pending_disarms);
    }
    if overall.late_merge_warnings > 0 {
        line = format!("{line}; {} late merge(s) unresolved", overall.late_merge_warnings);
    }
    line
}

fn progress(counts: &MilestoneCounts) -> String {
    let scope = counts.original_committed + counts.added_after_activation;
    format!("{} of {scope} done, {} open", counts.completed_total, counts.remaining_open)
}

fn board_line(board: &MilestoneBoardSummary) -> String {
    if !board.readable {
        return format!("{}: {} (not readable)", board.board, board.participation.as_str());
    }
    let release = board.release_version.as_deref().map_or_else(String::new, |v| format!(", release {}", name(v)));
    let ready = if board.ready { "ready".to_owned() } else { not_ready(board) };
    format!(
        "{}: {}{release}, {}; {}; {}",
        board.board,
        board.participation.as_str(),
        focus_view(&board.focus.status),
        progress(&board.counts),
        ready
    )
}

fn not_ready(board: &MilestoneBoardSummary) -> String {
    if board.not_ready_reasons.is_empty() {
        return "not ready".to_owned();
    }
    let reasons: Vec<String> = board.not_ready_reasons.iter().map(ToString::to_string).collect();
    format!("not ready: {}", reasons.join("; "))
}

fn focus_view(status: &FocusStatus) -> String {
    match status {
        FocusStatus::Focused => "focused".to_owned(),
        FocusStatus::Pending { active_focus } => format!("pending (focused on {active_focus})"),
        FocusStatus::Unfocused => "unfocused".to_owned(),
    }
}

/// A milestone in detail ([`ants_proto::TaskReadOp::ShowMilestone`]).
pub(crate) fn show(snapshot: &MilestoneSnapshot) -> Vec<String> {
    let header = &snapshot.milestone;
    let mut lines = vec![summary_line(&header.summary)];
    let scope = match snapshot.filter.task_scope {
        MilestoneTaskScope::Open => "tasks not closed",
        MilestoneTaskScope::All => "every task",
    };
    let board = snapshot.filter.board.as_ref().map_or_else(String::new, |b| format!(", board {b} only"));
    lines.push(format!("  as of {} (record {}), {scope}{board}", time(snapshot.as_of), snapshot.log_seq));
    lines.push(format!("  overall: {}", overall_line(&snapshot.overall)));
    lines.extend(counts_lines(&snapshot.overall.counts, "  "));
    if header.post_completion_exposure {
        lines.push(
            "  a removed task's pull request landed after the milestone completed, which it does not reopen".to_owned(),
        );
    }
    if !snapshot.post_completion_warnings.is_empty() {
        lines.push("  late merges after completion:".to_owned());
        lines.extend(snapshot.post_completion_warnings.iter().flat_map(|w| late_merge_warning(w, "    ")));
    }
    for board in &snapshot.boards {
        lines.push(String::new());
        lines.extend(board_detail(board));
    }
    lines
}

fn counts_lines(counts: &MilestoneCounts, indent: &str) -> Vec<String> {
    vec![
        format!(
            "{indent}scope: {} committed at activation, {} added after; {} done ({} of the original), {} failed, {} open",
            counts.original_committed,
            counts.added_after_activation,
            counts.completed_total,
            counts.completed_from_original,
            counts.failed_not_delivered,
            counts.remaining_open
        ),
        format!(
            "{indent}left the scope: {} removed and {} carried over of the original, {} removed and {} carried over \
             of those added",
            counts.removed_from_original,
            counts.carried_over_from_original,
            counts.removed_added,
            counts.carried_over_added
        ),
        format!(
            "{indent}blockers: {} of {} done, {} failed, {} waiting on reviews or a result not landed; {} review(s) \
             pending",
            counts.blockers_done,
            counts.blockers_total,
            counts.blockers_failed,
            counts.blockers_unlanded_or_review,
            counts.pending_reviews
        ),
    ]
}

fn board_detail(board: &MilestoneBoardSnapshot) -> Vec<String> {
    let summary = &board.summary;
    if !summary.readable {
        return vec![format!("board {}: {} (not readable)", summary.board, summary.participation.as_str())];
    }
    let mut lines = vec![format!("board {}: {}", summary.board, summary.participation.as_str())];
    let mut field = |label: &str, value: String| lines.push(format!("  {label}: {value}"));
    field("owner", summary.local_owner.as_ref().map_or_else(|| "none".to_owned(), ToString::to_string));
    field("release version", summary.release_version.as_deref().map_or_else(|| "none".to_owned(), name));
    field("target", target(&summary.target));
    field(
        "focus",
        format!(
            "{}, spillover {}, backlog {}",
            focus_view(&summary.focus.status),
            on_off(summary.focus.spillover),
            on_off(summary.focus.backlog)
        ),
    );
    field("candidate", summary.candidate.as_ref().map_or_else(|| "none".to_owned(), candidate));
    field("readiness", if summary.ready { "ready".to_owned() } else { not_ready(summary) });
    lines.extend(counts_lines(&summary.counts, "  "));
    let shown = board.tasks.len();
    let scope = match board.tasks_scope {
        MilestoneTaskScope::Open => "not closed",
        MilestoneTaskScope::All => "in scope",
    };
    lines.push(format!("  tasks {scope}: {shown} of {}", board.tasks_total));
    for task in &board.tasks {
        lines.extend(task_lines(task));
    }
    if let Some(cursor) = board.next_cursor.as_deref().filter(|_| board.tasks_truncated) {
        lines.push(format!("    --after {} shows the next page", one_line(cursor, URL_WIDTH)));
    }
    if !board.removal_records.is_empty() {
        lines.push("  removals:".to_owned());
        for record in &board.removal_records {
            lines.extend(removal_record(record));
            let exposure =
                board.removal_exposures.iter().find(|e| e.removal_seq == record.removal_seq && e.task == record.task);
            lines.extend(exposure.into_iter().flat_map(exposure_lines));
        }
        lines.push(format!("    {NOT_EXCLUSION}"));
    }
    lines
}

/// A board's active target: its candidate, else its branch, else unset.
fn target(target: &EvidenceTarget) -> String {
    match target {
        EvidenceTarget::Candidate { version, commit } => format!("candidate {} at {}", name(version), name(commit)),
        EvidenceTarget::Branch { repo, branch, tip_sha, tip_as_of } => {
            let tip = match (tip_sha, tip_as_of) {
                (Some(sha), Some(at)) => format!(", tip {} as of {}", name(sha), time(*at)),
                (Some(sha), None) => format!(", tip {}", name(sha)),
                (None, _) => ", tip not resolved".to_owned(),
            };
            format!("{} branch {}{tip}", url(repo), url(branch))
        }
        EvidenceTarget::Unset => "unset".to_owned(),
    }
}

fn candidate(candidate: &CandidateView) -> String {
    let verified = if candidate.verified { "verified" } else { "not verified" };
    let signed = if candidate.signed_off { "signed off" } else { "not signed off" };
    let mut line = format!("{} at {}: {verified}, {signed}", name(&candidate.version), name(&candidate.commit));
    if let Some(void) = &candidate.invalidated {
        line = format!(
            "{line}; voided by {} at {} (record {}): {}",
            void.by,
            time(void.at),
            void.event_seq,
            reason(&void.reason)
        );
    }
    line
}

fn task_lines(task: &MilestoneTaskView) -> Vec<String> {
    let assignee = task.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
    let mut marks = Vec::new();
    if task.is_blocker {
        marks.push("blocker");
    }
    if !task.in_original_commitment {
        marks.push("added");
    }
    let marks = if marks.is_empty() { String::new() } else { format!(" ({})", marks.join(", ")) };
    let kind = if task.kind.is_task() { String::new() } else { format!("{} ", task.kind.as_str()) };
    let mut lines = vec![format!(
        "    {kind}{} [{}] P{} {assignee}{marks}: {}",
        task.id,
        task.state.as_str(),
        task.priority,
        name(&task.title)
    )];
    let mut note = |text: String| lines.push(format!("      {text}"));
    if let Some(rank) = task.dispatch_rank {
        note(format!("due: {}", rank_text(rank)));
    }
    if let Some(hold) = &task.focus_hold {
        note(format!("held: {hold}"));
    }
    if let Some(exception) = &task.freeze_exception {
        note(format!("freeze exception by {} at {}: {}", exception.by, time(exception.at), reason(&exception.reason)));
    }
    if let Some(pr) = &task.unlanded_result_pr {
        note(format!("result not landed: {}", url(pr)));
    }
    for review in &task.pending_reviews {
        let by = review.assignee.as_ref().map_or_else(|| "unassigned".to_owned(), ToString::to_string);
        note(format!("review {} [{}] {by}: {}", review.id, review.state.as_str(), name(&review.title)));
    }
    for prereq in &task.waiting_on_prereqs {
        note(format!("waits on {}", blocker(prereq)));
    }
    for dep in &task.dependencies {
        let kind = match dep.kind {
            DepKind::Blocks => "blocked by",
            DepKind::ParentChild => "child of",
            DepKind::DiscoveredFrom => "discovered from",
            DepKind::Related => "related to",
        };
        note(format!("{kind} {}", blocker(&dep.target)));
    }
    lines
}

fn rank_text(rank: DispatchRank) -> &'static str {
    match rank {
        DispatchRank::P0 => "priority 0 first",
        DispatchRank::BlockerOrPrereq => "a blocker of the focus, or its prerequisite",
        DispatchRank::FocusedScope => "in the focus's scope",
        DispatchRank::Unfocused => "the board focuses on none",
        DispatchRank::Spillover => "spillover from another milestone",
        DispatchRank::Backlog => "backlog, in no milestone",
    }
}

fn blocker(blocker: &BlockerRef) -> String {
    match blocker {
        BlockerRef::Visible { task, state, .. } => format!("{task} [{}]", state.as_str()),
    }
}

fn removal_record(record: &RemovalRecord) -> Vec<String> {
    let kind = match &record.kind {
        RemovalKind::RemoveTasks => "removed".to_owned(),
        RemovalKind::Leave => "left with its board".to_owned(),
        RemovalKind::DuplicateClose { duplicate_of } => format!("closed as a duplicate of {duplicate_of}"),
    };
    let mut lines = vec![format!(
        "    {} {kind} by {} at {} (record {}): {}",
        record.task,
        record.by,
        time(record.at),
        record.removal_seq,
        reason(&record.reason)
    )];
    let mut note = |text: String| lines.push(format!("      {text}"));
    let mut facts = vec![format!("work {}", work_state(record.work_state_at_apply))];
    if record.was_blocker {
        facts.push("was a blocker".to_owned());
    }
    if record.request_exclusion {
        facts.push("exclusion asked".to_owned());
    }
    note(format!("{}; preview {}", facts.join(", "), name(&record.preview_digest)));
    if let Some(approval) = &record.approval {
        note(format!("approved by {} at {}", approval.by, time(approval.at)));
    }
    if let Some(decision) = &record.candidate_decision {
        note(format!(
            "voided candidate {} at {}, decided by {} at {}: {}",
            name(&decision.version),
            name(&decision.commit),
            decision.by,
            time(decision.at),
            reason(&decision.reason)
        ));
    }
    if !record.created_tasks.is_empty() {
        let created: Vec<String> = record.created_tasks.iter().map(ToString::to_string).collect();
        note(format!("follow-ups: {}", created.join(", ")));
    }
    note("evidence at the removal:".to_owned());
    lines.extend(evidence_lines(&record.evidence_at_apply, "        "));
    lines
}

fn work_state(state: RemovalWorkState) -> &'static str {
    match state {
        RemovalWorkState::NotStarted => "not started",
        RemovalWorkState::Active => "under way",
        RemovalWorkState::OpenPr => "in an open pull request",
        RemovalWorkState::Merged => "merged",
        RemovalWorkState::Candidate => "in the board's candidate",
    }
}

fn evidence_lines(evidence: &ants_proto::TaskRemovalEvidence, indent: &str) -> Vec<String> {
    let mut lines = vec![format!("{indent}against target: {}", target(&evidence.board_target))];
    if evidence.prs.is_empty() {
        lines.push(format!("{indent}no pull request linked yet: tracked all the same"));
    }
    for pr in &evidence.prs {
        lines.extend(pr_evidence(pr, indent));
    }
    lines.push(format!("{indent}verified in candidate: {}", verified(&evidence.verified_in_candidate)));
    lines
}

fn pr_evidence(pr: &PrRemovalEvidence, indent: &str) -> Vec<String> {
    let head = pr.head.as_deref().map_or_else(String::new, |h| format!(", head {}", name(h)));
    let mut lines = vec![format!(
        "{indent}pull request {}: {}{head}, auto-merge {}",
        url(&pr.pr_url),
        pr_state(pr.pr_state),
        arm(&pr.observable_arm)
    )];
    let landed = match &pr.landed {
        None => "no".to_owned(),
        Some(EvidenceSlot::Unknown { reason }) => unknown(*reason),
        Some(EvidenceSlot::Known(landed)) => {
            let branch =
                landed.branch.as_deref().map_or_else(|| "branch unknown".to_owned(), |b| format!("branch {}", url(b)));
            let commit = landed
                .landing_commit
                .as_deref()
                .map_or_else(|| "landing commit unknown".to_owned(), |c| format!("landing commit {}", name(c)));
            let head = landed.head.as_deref().map_or_else(String::new, |h| format!(", head {}", name(h)));
            let source = match landed.source {
                LandedSource::ForgeBusState => "the forge",
                LandedSource::TaskLogLink => "the task's link",
            };
            format!(
                "in {} {branch}, {commit}{head}, seen by {source} at {}",
                url(&landed.repo),
                time(landed.observed_at)
            )
        }
    };
    lines.push(format!("{indent}  landed: {landed}"));
    let contained = match &pr.contained {
        EvidenceSlot::Unknown { reason } => unknown(*reason),
        EvidenceSlot::Known(contained) => {
            let note = contained.note.as_deref().map_or_else(String::new, |n| format!(": {}", reason(n)));
            format!(
                "{} in the history of {}, attested by {} as observed at {}{note}",
                name(&contained.landing_commit),
                target(&contained.target),
                contained.attested_by,
                time(contained.observed_at)
            )
        }
    };
    lines.push(format!("{indent}  contained (history only): {contained}"));
    lines
}

fn verified(slot: &EvidenceSlot<ants_proto::VerifiedCandidateEvidence>) -> String {
    match slot {
        EvidenceSlot::Unknown { reason } => unknown(*reason),
        EvidenceSlot::Known(verified) => {
            let note = verified.note.as_deref().map_or_else(String::new, |n| format!(": {}", reason(n)));
            format!(
                "{}, verified by {} as observed at {}{note}",
                target(&verified.target),
                verified.verified_by,
                time(verified.observed_at)
            )
        }
    }
}

fn unknown(why: Option<EvidenceUnknownReason>) -> String {
    let why = why.map(|why| match why {
        EvidenceUnknownReason::NoForgeOnBus => "no forge state on the bus",
        EvidenceUnknownReason::ForgeStale => "the forge state is stale",
        EvidenceUnknownReason::ExternalForgeHost => "a forge the bus does not watch",
        EvidenceUnknownReason::PullMissingFromForgeState => "the forge state lacks the pull request",
        EvidenceUnknownReason::TargetUnset => "the board's target is unset",
        EvidenceUnknownReason::BranchTipUnresolved => "the target branch's tip is not resolved",
        EvidenceUnknownReason::LandingCommitUnknown => "its landing commit is unknown",
        EvidenceUnknownReason::AttestationMissing => "no attestation",
        EvidenceUnknownReason::TargetMismatch => "attested against another target",
        EvidenceUnknownReason::EvidenceStale => "the evidence is stale",
        EvidenceUnknownReason::AttestationUnauthorized => "attested by one who does not act for the board",
        EvidenceUnknownReason::CandidateNotPinned => "no candidate recorded",
        EvidenceUnknownReason::CandidateUnverified => "the candidate is not verified",
        EvidenceUnknownReason::VerificationUnauthorized => "verified by one who does not act for the board",
        EvidenceUnknownReason::CandidateInvalidated => "the candidate was voided",
        EvidenceUnknownReason::NotNamedInVerification => "the candidate's verification does not name it",
    });
    why.map_or_else(|| "unknown".to_owned(), |why| format!("unknown: {why}"))
}

fn pr_state(state: ObservedPrState) -> &'static str {
    match state {
        ObservedPrState::Open => "open",
        ObservedPrState::Closed => "closed",
        ObservedPrState::Landed => "landed",
        ObservedPrState::Unknown => "state unknown",
    }
}

fn arm(arm: &ObservableArmState) -> String {
    match arm {
        ObservableArmState::Unarmed { reason: Some(why) } => format!("unarmed ({})", snake(why)),
        arm => arm.as_str().to_owned(),
    }
}

/// What removals still expose, each task's watched pull requests with their disarms and late merges, and the late
/// merges after completion: the removal watch, as a milestone's detail shows it per board.
pub(crate) fn removal_watch(exposures: &[RemovalExposure], warnings: &[LateMergeWarning]) -> Vec<String> {
    let mut lines = Vec::new();
    for exposure in exposures {
        let exclusion = if exposure.request_exclusion { ", exclusion asked" } else { "" };
        lines.push(format!(
            "    {} (board {}, removal {}{exclusion})",
            exposure.task, exposure.board, exposure.removal_seq
        ));
        lines.extend(exposure_lines(exposure));
    }
    if !warnings.is_empty() {
        lines.push("  late merges after completion:".to_owned());
        lines.extend(warnings.iter().flat_map(|w| late_merge_warning(w, "    ")));
    }
    lines
}

fn exposure_lines(exposure: &RemovalExposure) -> Vec<String> {
    let mut lines = Vec::new();
    if exposure.watched_prs.is_empty() {
        lines.push("      watch: no pull request yet; one linked before completion joins it".to_owned());
    }
    for watched in exposure.watched_prs.values() {
        lines.extend(watched_lines(watched));
    }
    for late in &exposure.late_merges {
        let after = if late.post_completion { " after completion" } else { "" };
        let at = landing(&late.repo, late.branch.as_deref(), late.merge_sha.as_deref());
        lines.push(format!("      late merge{after}: {} landed {at} at {}", url(&late.pr_url), time(late.observed_at)));
    }
    if let Some(decision) = &exposure.late_merge_decision {
        lines.push(format!(
            "      late merge decided by {} at {}: {}: {}",
            decision.by,
            time(decision.at),
            late_action(decision.action),
            reason(&decision.reason)
        ));
    }
    lines
}

fn watched_lines(watched: &WatchedPr) -> Vec<String> {
    let origin = match watched.origin {
        WatchOrigin::AtRemoval => "linked at the removal",
        WatchOrigin::LinkedBeforeComplete => "linked after the removal",
    };
    let state = match &watched.watch_state {
        WatchedPrState::Active => "watched".to_owned(),
        WatchedPrState::ClosedWithoutLanding { at } => format!("closed without landing at {}", time(*at)),
        WatchedPrState::Landed { at, merge_sha, .. } => {
            let sha = merge_sha.as_deref().map_or_else(String::new, |s| format!(" as {}", name(s)));
            format!("landed{sha} at {}", time(*at))
        }
    };
    let head = watched.last_head.as_deref().map_or_else(String::new, |h| format!(", head {}", name(h)));
    let mut lines = vec![format!(
        "      pull request {} ({origin}): {state}{head}, auto-merge {}",
        url(&watched.pr_url),
        arm(&watched.last_arm)
    )];
    if let Some(disarm) = &watched.disarm {
        lines.push(format!("        disarm: {}", disarm_status(disarm)));
    }
    for earlier in &watched.disarm_history {
        lines.push(format!("        superseded: {}", disarm_resolution(earlier)));
    }
    lines
}

fn disarm_status(status: &DisarmStatus) -> String {
    match status {
        DisarmStatus::Pending { since, trigger } => {
            let (left, trigger) = match trigger {
                DisarmTrigger::RemovalRequestedExclusion => {
                    ("left to do", "the removal asked for exclusion".to_owned())
                }
                DisarmTrigger::LateLinkedPr => ("left to do", "linked after the removal".to_owned()),
                DisarmTrigger::ReArmedOnForge { arm: state } => {
                    ("reopened", format!("armed again on the forge: {}", arm(state)))
                }
                DisarmTrigger::HeadChanged { old_head, new_head } => {
                    let old = old_head.as_deref().map_or_else(|| "unknown".to_owned(), name);
                    ("reopened", format!("a new head, {old} to {}", name(new_head)))
                }
            };
            format!("{left} since {} ({trigger})", time(*since))
        }
        DisarmStatus::Resolved { resolution } => disarm_resolution(resolution),
    }
}

fn disarm_resolution(resolution: &DisarmResolution) -> String {
    match resolution {
        DisarmResolution::ObservedDisarmed(seen) => format!(
            "observed disarmed at head {} by {} at {}: {}",
            name(&seen.head),
            seen.by,
            time(seen.observed_at),
            reason(&seen.reason)
        ),
        DisarmResolution::AcceptedRisk(risk) => {
            let head = risk.head_at_decision.as_deref().map_or_else(|| "unknown".to_owned(), name);
            format!(
                "risk accepted, not observed, by {} at {} (head {head}, auto-merge {}): {}",
                risk.by,
                time(risk.decided_at),
                arm(&risk.arm_at_decision),
                reason(&risk.reason)
            )
        }
    }
}

fn landing(repo: &str, branch: Option<&str>, merge_sha: Option<&str>) -> String {
    let branch = branch.map_or_else(|| "branch unknown".to_owned(), |b| format!("branch {}", url(b)));
    let sha = merge_sha.map_or_else(|| "commit unknown".to_owned(), |s| format!("as {}", name(s)));
    format!("in {} {branch} {sha}", url(repo))
}

fn late_action(action: LateMergeAction) -> &'static str {
    match action {
        LateMergeAction::ScopeOnlyAck => "acknowledged, scope unchanged",
        LateMergeAction::CreateRevertTasks => "revert",
        LateMergeAction::CreateFeatureDisableTask => "disable the feature",
    }
}

fn late_merge_warning(warning: &LateMergeWarning, indent: &str) -> Vec<String> {
    let at = landing(&warning.repo, warning.branch.as_deref(), warning.merge_sha.as_deref());
    let mut lines = vec![format!(
        "{indent}{} board {} (removal {}): {} landed {at} at {}",
        warning.task,
        warning.board,
        warning.removal_seq,
        url(&warning.pr_url),
        time(warning.observed_at)
    )];
    match &warning.resolution {
        Some(decision) => lines.push(format!(
            "{indent}  decided by {} at {}: {}: {}",
            decision.by,
            time(decision.at),
            late_action(decision.action),
            reason(&decision.reason)
        )),
        None => {
            let actions: Vec<&str> = warning
                .allowed_actions
                .iter()
                .map(|action| match action {
                    LateMergeAction::ScopeOnlyAck => "ack",
                    LateMergeAction::CreateRevertTasks => "revert",
                    LateMergeAction::CreateFeatureDisableTask => "disable-feature",
                })
                .collect();
            lines.push(format!("{indent}  not decided: resolve-late-merge --action {}", actions.join("|")));
        }
    }
    lines
}

/// What removing tasks would do ([`ants_proto::TaskReadOp::RemovalPreview`]).
pub(crate) fn preview(preview: &RemovalPreview) -> Vec<String> {
    let exclusion = if preview.request_exclusion { ", asking for exclusion" } else { "" };
    let mut lines = vec![
        format!("removal from {} [{}]{exclusion}, as of {}", preview.milestone, preview.phase, time(preview.as_of)),
        format!("  digest: {}", name(&preview.preview_digest)),
    ];
    if preview.approval_required {
        lines.push(
            "  needs an approval (--approve BOARD) by one who acts for each board: the milestone is frozen".to_owned(),
        );
    }
    for board in &preview.candidate_decision_required_boards {
        lines.push(format!(
            "  the pinned candidate of board {board} needs a decision (--void-candidate {board}=VERSION@COMMIT)"
        ));
    }
    for board in &preview.candidate_invalidation_boards {
        lines.push(format!("  voids the candidate of board {board} until one is recorded and verified again"));
    }
    for (board, board_target) in &preview.board_targets {
        lines.push(format!("  board {board} target: {}", target(board_target)));
    }
    for item in &preview.items {
        let was_blocker = if item.was_blocker { ", a blocker" } else { "" };
        lines.push(format!(
            "  {} (board {}): work {}{was_blocker}",
            item.task,
            item.board,
            work_state(item.work_state)
        ));
        if !item.affected_dependents.is_empty() {
            let dependents: Vec<String> = item.affected_dependents.iter().map(blocker).collect();
            lines.push(format!("    dependents counted again: {}", dependents.join(", ")));
        }
        lines.extend(evidence_lines(&item.evidence, "    "));
        for pr in &item.disarm_required_prs {
            lines.push(format!("    left to disarm on the forge: {}", url(pr)));
        }
        if item.may_still_ship_warning {
            lines.push("    its code may still ship: merged, or in a candidate".to_owned());
        }
        let choices: Vec<&str> = item.allowed_actions.iter().map(|c| choice(*c)).collect();
        lines.push(format!("    choices: {}", choices.join(", ")));
    }
    lines.push(format!("  {NOT_EXCLUSION}"));
    lines.push(format!(
        "  to apply: ants milestone remove {} TASK… --preview-digest {} --reason WHY",
        preview.milestone,
        name(&preview.preview_digest)
    ));
    lines
}

fn choice(choice: RemovalChoice) -> &'static str {
    match choice {
        RemovalChoice::ScopeOnly => "scope-only",
        RemovalChoice::CreateRevertTasks => "revert",
        RemovalChoice::CreateFeatureDisableTask => "disable-feature",
        RemovalChoice::Cancel => "cancel",
    }
}

/// Why a task is not ready, or held, or where it ranks ([`ants_proto::TaskReadOp::TaskWhy`]).
pub(crate) fn why(snapshot: &TaskWhySnapshot) -> Vec<String> {
    let task = &snapshot.task;
    let mut lines = Vec::new();
    if snapshot.ready_reasons.is_empty() {
        match (&snapshot.focus_hold, snapshot.dispatch_rank) {
            (Some(hold), _) => lines.push(format!("{task} is ready but held: {hold}")),
            (None, Some(rank)) => lines.push(format!("{task} is ready: {}", rank_text(rank))),
            (None, None) => lines.push(format!("{task} is ready")),
        }
    } else {
        lines.push(format!("{task} is not ready:"));
        lines.extend(snapshot.ready_reasons.iter().map(|r| format!("  {}", projected(r))));
        if let Some(hold) = &snapshot.focus_hold {
            lines.push(format!("  and once ready, held: {hold}"));
        }
    }
    for prereq in &snapshot.waiting_on_prereqs {
        lines.push(format!("  waits on prerequisite {}", blocker(prereq)));
    }
    lines
}

fn projected(reason_: &ProjectedNotReady) -> String {
    match reason_ {
        ProjectedNotReady::State { state } => format!("it is {}", state.as_str()),
        ProjectedNotReady::Stalled { misses, why } => {
            let why = why.as_deref().map_or_else(String::new, |w| format!(": {}", reason(w)));
            format!("stalled after {misses} missed turn(s){why}")
        }
        ProjectedNotReady::Triage => "in triage".to_owned(),
        ProjectedNotReady::Deferred { until } => format!("deferred until {}", time(*until)),
        ProjectedNotReady::BlockedBy { blocker: b } => format!("blocked by {}", blocker(b)),
        ProjectedNotReady::MissingBlocker { task } => format!("blocked by {task}, which does not exist"),
        ProjectedNotReady::OpenChild { child } => format!("child {} is open", blocker(child)),
    }
}

/// What the keeper answered a change, or why it refused.
pub(crate) fn outcome(outcome: &TaskOutcome) -> Vec<String> {
    match outcome {
        TaskOutcome::MilestoneApplied { milestone, last, created_tasks, skipped_follow_ups, outstanding_disarms } => {
            let mut lines = vec![format!("milestone {milestone} changed (record {last})")];
            if !created_tasks.is_empty() {
                let created: Vec<String> = created_tasks.iter().map(ToString::to_string).collect();
                lines.push(format!("  created: {}", created.join(", ")));
            }
            lines.extend(skipped_follow_ups.iter().map(|s| format!("  not created: {}: {}", s.id, s.refusal)));
            lines.extend(outstanding_disarms.iter().map(outstanding));
            lines
        }
        TaskOutcome::FocusApplied { board, last } => {
            vec![format!("the focus of board {board} changed (record {last})")]
        }
        TaskOutcome::MilestoneChanged { milestone } => {
            vec![format!("milestone {milestone} kept changing meanwhile: nothing changed; ask again")]
        }
        TaskOutcome::FocusChanged { board } => {
            vec![format!("the focus of board {board} kept changing meanwhile: nothing changed; ask again")]
        }
        TaskOutcome::Refused { refusal } => refused(refusal),
        other => vec![format!("unexpected answer: {}", snake_tag(other))],
    }
}

fn snake_tag(outcome: &TaskOutcome) -> String {
    serde_json::to_value(outcome)
        .ok()
        .and_then(|v| v.get("outcome").and_then(|o| o.as_str()).map(str::to_owned))
        .unwrap_or_else(|| "?".to_owned())
}

fn outstanding(disarm: &OutstandingDisarm) -> String {
    let head = disarm.current_head.as_deref().map_or_else(String::new, |h| format!(", head {}", name(h)));
    format!(
        "  {} (board {}, removal {}): {}{head}, auto-merge {}: disarm {}",
        disarm.task,
        disarm.board,
        disarm.removal_seq,
        url(&disarm.pr_url),
        arm(&disarm.observable_arm),
        disarm_status(&disarm.status)
    )
}

/// A refusal, with what to do next for those of milestones.
pub(crate) fn refused(refusal: &TaskRefusal) -> Vec<String> {
    match refusal {
        TaskRefusal::NoSuchMilestone { .. } => {
            vec![format!("{refusal}: `ants milestone list --all` lists the milestones")]
        }
        TaskRefusal::BoardNotParticipating { milestone, .. } => {
            vec![format!("{refusal}: `ants milestone show {milestone}` shows its boards")]
        }
        TaskRefusal::MilestoneWrongPhase { milestone, phase, why } => {
            vec![format!("milestone {milestone} is {phase}: {}", reason(why))]
        }
        TaskRefusal::MilestoneHeld { task, .. } => vec![format!("{refusal}: `ants task why {task}` tells the hold")],
        TaskRefusal::QueueStale { .. } => vec![format!("{refusal}; ask again")],
        TaskRefusal::RemovalPreviewRequired { milestone } => {
            vec![format!("{refusal}: `ants milestone remove {milestone} TASK… --preview` shows it, and its digest")]
        }
        TaskRefusal::RemovalPreviewInvalidated { milestone, reasons } => {
            let mut lines =
                vec![format!("the removal preview of milestone {milestone} changed since it was approved:")];
            lines.extend(reasons.iter().map(|r| format!("  {}", invalidation(r))));
            lines.push(format!(
                "preview it again (`ants milestone remove {milestone} TASK… --preview`) and approve the new digest"
            ));
            lines
        }
        TaskRefusal::DisarmHeadMismatch { expected, got } => vec![format!(
            "the forge shows the pull request's head at {}, not {}: observe it disarmed at that head",
            name(expected),
            name(got)
        )],
        TaskRefusal::DisarmContradictsForge { .. } => vec![refusal.to_string()],
        TaskRefusal::PullAlreadyClosed { pr_url } => vec![format!("pull request {} closed already", url(pr_url))],
        TaskRefusal::PullAlreadyLanded { pr_url } => vec![format!(
            "pull request {} landed already: resolve its late merge (`resolve-late-merge`) instead",
            url(pr_url)
        )],
        TaskRefusal::ApprovalRequired { board, .. } => vec![format!("{refusal}: --approve {board}")],
        TaskRefusal::DecisionRequired { board, .. } => {
            vec![format!("{refusal}: --void-candidate {board}=VERSION@COMMIT")]
        }
        TaskRefusal::BoardNotReady { board, reasons } => {
            let mut lines = vec![format!("board {board} is not ready:")];
            lines.extend(reasons.iter().map(|r| format!("  {r}")));
            lines
        }
        other => vec![crate::tasks::refusal(other)],
    }
}

fn invalidation(reason_: &PreviewInvalidationReason) -> String {
    match reason_ {
        PreviewInvalidationReason::MilestoneChanged => "the milestone changed".to_owned(),
        PreviewInvalidationReason::ExclusionModeChanged => "whether it asks for exclusion changed".to_owned(),
        PreviewInvalidationReason::BoardTargetChanged { board } => format!("the target of board {board} changed"),
        PreviewInvalidationReason::CandidateChanged { board } => format!("the candidate of board {board} changed"),
        PreviewInvalidationReason::TaskChanged { task } => format!("task {task} changed"),
        PreviewInvalidationReason::DependenciesChanged { task } => format!("the dependencies of task {task} changed"),
        PreviewInvalidationReason::PullRequestChanged { task, pr_url } => {
            format!("pull request {} of task {task} changed", url(pr_url))
        }
        PreviewInvalidationReason::ContainmentEvidenceChanged { task, pr_url } => {
            format!("the containment evidence of task {task}'s pull request {} changed", url(pr_url))
        }
        PreviewInvalidationReason::CandidateVerificationChanged { task } => {
            format!("whether the candidate's verification names task {task} changed")
        }
    }
}

/// Why the keeper answered a read with nothing.
pub(crate) fn denial(denial: &TaskReadDenial) -> String {
    match denial {
        TaskReadDenial::NotFound { what } => format!("{} not found", reason(what)),
        TaskReadDenial::Invalid { why } => format!("invalid read: {}", reason(why)),
    }
}
