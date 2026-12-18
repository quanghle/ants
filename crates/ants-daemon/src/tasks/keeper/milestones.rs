//! The keeper's milestone and focus writes (`docs/design/milestones.md` §2.3, §3): a lead's or a human's
//! [`MilestoneOp`] or [`ants_proto::FocusOp`] is decided by the shared rules ([`decide_milestone`],
//! [`decide_focus`]) against the log as the keeper's view holds it, and appended to the milestone's key or the focus
//! key expecting the whole log's last message, as a task change is: of two keepers racing, the loser catches up and
//! decides again.
//!
//! A change that leaves other keys to change (a focus, a carryover's arrival, follow-up tasks) records them as pending
//! in its own message ([`Pending`]); [`Keeper::reconcile_pending`] makes them, each checked first so a retry makes none
//! twice, then records them settled, with the follow-up tasks it could not create. Every request and repair reconciles
//! first, and again after each catch-up before deciding, so nothing is decided, and no answer given, on a log with a
//! change half made, the changes a close as a duplicate left ([`super::duplicates`]) taken in the same order.
//! Allotting an id, the keeper counts as taken those a pending change reserved.
//!
//! Activation stays refused ([`TaskRefusal::NotYetEnabled`]) until dispatch follows milestones (ants-nu3.9).

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    Board, BoardPrefix, DisarmStatus, Effect, FOCUS_KEY, FocusRecord, FollowUpSpec, FreshPull, LateMergeRef, Milestone,
    MilestoneChange, MilestoneEvent, MilestoneId, MilestoneOp, MilestoneRecord, MilestoneWorld, MovedKey,
    OutstandingDisarm, Pending, PendingOp, PreviewInvalidationReason, RemovalEvidenceAtApply, RemovalTerms, Requester,
    Rights, SkippedFollowUp, Task, TaskChange, TaskEvent, TaskFacts, TaskId, TaskKind, TaskOp, TaskOutcome, TaskRecord,
    TaskRefusal, TaskRequest, TaskSet, TeamDirectory, UserId, Uuid, WorldTask, decide_focus, decide_milestone,
};
use anyhow::Result;
use chrono::{DateTime, Utc};

use super::forge::BusForge;
use super::forge::evidence::{
    self, DigestTask, Evidence, ForgeView, PreviewDigestInput, PullObservation, RemovalEvidenceProvider as _,
};
use super::{Keeper, TRIES};
use crate::tasks::view::{Stored, StoredOf, View};

/// Whether a milestone activates: not until dispatch and the start checks follow milestones (ants-nu3.9), so no
/// focus holds work before the queue and the dispatcher honour it.
pub(super) const ACTIVATION_ENABLED: bool = false;
/// Most writes one reconciliation makes before it leaves the rest to the next request or repair.
pub(super) const RECONCILE_WRITES: usize = 256;

/// What a milestone decision reads beside the milestone: the keeper's view of the log, the boards, teams and humans
/// and, for a removal or a disarm, the bus forge.
pub(super) struct World<'a> {
    pub view: &'a View,
    pub boards: &'a BTreeMap<BoardPrefix, Board>,
    pub directory: &'a TeamDirectory,
    pub humans: &'a Humans,
    pub forge: ForgeView<'a>,
    /// The inputs of the removal previews the keeper answered last, for a refused apply to name what moved since.
    pub previews: Option<&'a Previews>,
}

/// Which users are humans, as far as a decision asked: the keeper reads the humans' entries only by direct gets
/// naming their key, so a decision asking of a user not looked up yet takes it for no human and records it, for the
/// keeper to look it up ([`Humans::learn`]) and decide again.
#[derive(Default)]
pub(super) struct Humans {
    found: BTreeMap<UserId, bool>,
    /// Whether `found` names every human, the users it does not name being none: a test's.
    whole: bool,
    asked: std::sync::Mutex<BTreeSet<UserId>>,
}

impl Humans {
    /// The humans `humans`, every other user being none.
    #[cfg(test)]
    pub fn whole(humans: impl IntoIterator<Item = UserId>) -> Self {
        Self { found: humans.into_iter().map(|h| (h, true)).collect(), whole: true, ..Self::default() }
    }

    fn is(&self, user: &UserId) -> bool {
        match self.found.get(user) {
            Some(human) => *human,
            None => {
                if !self.whole {
                    self.asked.lock().unwrap().insert(user.clone());
                }
                false
            }
        }
    }

    /// Look up the users asked of and not yet looked up: whether there were any, for the decision to be made again.
    pub async fn learn(&mut self, stores: &crate::tasks::Stores) -> Result<bool> {
        let asked = std::mem::take(self.asked.get_mut().unwrap());
        for user in &asked {
            self.found.insert(user.clone(), stores.is_human(user).await?);
        }
        Ok(!asked.is_empty())
    }
}

/// How many removal previews' inputs the keeper keeps ([`Previews`]).
const PREVIEWS: usize = 64;

/// The inputs of the last [`PREVIEWS`] removal previews the keeper answered, by digest: an apply naming one that no
/// longer matches is refused with what moved since ([`PreviewDigestInput::changes`]). Kept in memory only: after a
/// restart, or once forgotten, the refusal names the milestone changed.
#[derive(Default)]
pub(super) struct Previews(std::sync::Mutex<std::collections::VecDeque<(String, PreviewDigestInput)>>);

impl Previews {
    pub fn keep(&self, digest: String, input: PreviewDigestInput) {
        let mut kept = self.0.lock().expect("never poisoned");
        kept.retain(|(d, _)| *d != digest);
        kept.push_back((digest, input));
        while kept.len() > PREVIEWS {
            kept.pop_front();
        }
    }

    fn get(&self, digest: &str) -> Option<PreviewDigestInput> {
        self.0.lock().expect("never poisoned").iter().find(|(d, _)| d == digest).map(|(_, input)| input.clone())
    }
}

/// The open tasks `task` needs, on any board: the open tasks it is blocked by and its open children, and theirs in
/// turn, each once.
pub(super) fn open_prerequisites(set: &TaskSet, task: &TaskId) -> BTreeSet<TaskId> {
    let open = |id: &TaskId| set.get(id).is_some_and(|t| !t.state.is_closed());
    let mut seen = BTreeSet::new();
    let mut stack = vec![task.clone()];
    while let Some(id) = stack.pop() {
        if let Some(t) = set.get(&id) {
            stack.extend(t.blockers().filter(|b| open(b) && !seen.contains(*b)).cloned());
        }
        stack.extend(set.children(&id).filter(|c| open(c) && !seen.contains(*c)).cloned());
        seen.insert(id);
    }
    seen.remove(task);
    seen
}

impl World<'_> {
    fn acts(&self, user: &UserId, board: &BoardPrefix) -> bool {
        self.humans.is(user) || self.boards.get(board).is_some_and(|b| self.directory.manages(user, &b.team))
    }

    /// The tasks a removal of `tasks` binds in its preview digest: each with its record's sequence and the open tasks
    /// depending on it (`Blocks` on it, or its children), each with theirs.
    pub fn digest_tasks<'t>(&'t self, tasks: &[TaskId]) -> Result<Vec<DigestTask<'t>>, TaskRefusal> {
        let set = &self.view.set;
        tasks
            .iter()
            .map(|id| {
                let task = set.get(id).ok_or_else(|| TaskRefusal::NoSuchTask { task: id.clone() })?;
                let open = |t: &&Task| !t.state.is_closed();
                let mut dependents: Vec<(TaskId, u64)> = set
                    .tasks()
                    .filter(open)
                    .filter(|t| t.blockers().any(|b| b == id))
                    .map(|t| (t.id.clone(), self.view.last(&t.id)))
                    .collect();
                dependents.extend(
                    set.children(id)
                        .filter_map(|c| set.get(c))
                        .filter(open)
                        .map(|t| (t.id.clone(), self.view.last(&t.id))),
                );
                Ok(DigestTask { task, task_seq: self.view.last(id), dependents })
            })
            .collect()
    }
}

impl MilestoneWorld for World<'_> {
    fn manages(&self, by: &Requester, board: &BoardPrefix) -> bool {
        self.boards.get(board).is_some_and(|board| Rights { board, directory: self.directory }.manages(by))
    }

    fn acts_for(&self, user: &UserId, board: &BoardPrefix) -> bool {
        self.acts(user, board)
    }

    fn board_exists(&self, board: &BoardPrefix) -> bool {
        self.boards.contains_key(board)
    }

    fn task(&self, task: &TaskId) -> Option<WorldTask> {
        let set = &self.view.set;
        let t = set.get(task)?;
        let open_reviews =
            set.children(task).filter_map(|c| set.get(c)).any(|c| c.kind == TaskKind::Review && !c.state.is_closed());
        let facts = TaskFacts { state: t.state, open_reviews, unlanded_result: t.unlanded_result().is_some() };
        Some(WorldTask { kind: t.kind, facts })
    }

    fn milestone_of(&self, task: &TaskId) -> Option<MilestoneId> {
        self.view.milestone_of(task).cloned()
    }

    fn milestone(&self, milestone: &MilestoneId) -> Option<&Milestone> {
        self.view.milestones.get(milestone).map(|r| &r.milestone)
    }

    fn prerequisites(&self, task: &TaskId) -> BTreeSet<TaskId> {
        open_prerequisites(&self.view.set, task)
    }

    fn removal_evidence(
        &self,
        milestone: &Milestone,
        tasks: &[TaskId],
        terms: &RemovalTerms,
    ) -> Result<BTreeMap<TaskId, RemovalEvidenceAtApply>, TaskRefusal> {
        let digest_tasks = self.digest_tasks(tasks)?;
        let provider = Evidence { acts_for: |user: &UserId, board: &BoardPrefix| self.acts(user, board) };
        let (input, digest) = provider.preview_digest(&self.forge, milestone, &digest_tasks, terms.request_exclusion);
        if digest != terms.preview_digest {
            let previewed = self.previews.and_then(|p| p.get(&terms.preview_digest));
            let reasons =
                previewed.map_or_else(|| vec![PreviewInvalidationReason::MilestoneChanged], |p| p.changes(&input));
            return Err(TaskRefusal::RemovalPreviewInvalidated { milestone: milestone.id.clone(), reasons });
        }
        Ok(digest_tasks
            .iter()
            .map(|t| {
                let evidence = provider.task_evidence(&self.forge, milestone, &t.task.id.board(), t.task);
                let work_state = evidence::work_state(t.task, &evidence);
                (t.task.id.clone(), RemovalEvidenceAtApply { work_state, evidence })
            })
            .collect())
    }

    fn fresh_pull(&self, pr_url: &str) -> Option<FreshPull> {
        match evidence::observe(&self.forge, pr_url) {
            PullObservation::Open { head, arm, .. } => Some(FreshPull { head, arm }),
            _ => None,
        }
    }
}

/// A record to append under `key`, expecting its last message at `key_last`.
pub(super) struct Put {
    pub key: String,
    pub key_last: u64,
    pub payload: Vec<u8>,
}

impl Keeper {
    /// Whether milestones activate on this keeper: [`ACTIVATION_ENABLED`], or a test's.
    fn activates(&self) -> bool {
        ACTIVATION_ENABLED || self.activation
    }

    /// The answer to milestone or focus `request`, on a view caught up and reconciled that holds no record of it.
    pub(super) async fn settle_milestone(&self, view: &mut View, request: &TaskRequest) -> Result<TaskOutcome> {
        let refused = |refusal: TaskRefusal| Ok(TaskOutcome::Refused { refusal });
        if matches!(&request.op, TaskOp::Milestone(MilestoneOp::Activate { .. })) && !self.activates() {
            return refused(TaskRefusal::NotYetEnabled { what: "activating a milestone".to_owned() });
        }
        let boards: BTreeMap<BoardPrefix, Board> =
            self.stores.boards().await?.into_iter().map(|b| (b.prefix.clone(), b)).collect();
        let directory = self.directory().await?;
        let mut humans = Humans::default();
        let reads_forge = matches!(
            &request.op,
            TaskOp::Milestone(
                MilestoneOp::RemoveTasks { .. } | MilestoneOp::Leave { .. } | MilestoneOp::ResolveDisarm { .. }
            )
        );
        let forge = if reads_forge { BusForge::read(&self.stores.tasks).await? } else { BusForge::default() };
        for _ in 0..TRIES {
            let now = Utc::now();
            let decided = loop {
                let world = World {
                    view,
                    boards: &boards,
                    directory: &directory,
                    humans: &humans,
                    forge: forge.view(now),
                    previews: Some(&self.previews),
                };
                let decided = decide(&world, request, now);
                if !humans.learn(&self.stores).await? {
                    break decided;
                }
            };
            let put = match decided {
                Ok(put) => put,
                Err(refusal) => return refused(refusal),
            };
            let stored = self.stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await?;
            let moved = match self.catch_up(view).await? {
                Ok(moved) => moved,
                Err(refusal) => return refused(refusal),
            };
            if stored {
                tracing::info!(by = %request.by, key = put.key, "stored a milestone change");
            }
            self.reconcile_pending(view).await?;
            if !moved.is_empty() || view.policy_moved() {
                self.write_queue(view, moved).await;
            }
            if let Some(stored) = view.stored(&request.id, &request.by) {
                return Ok(outcome_of(view, stored));
            }
        }
        Ok(match &request.op {
            TaskOp::BoardFocus(op) => TaskOutcome::FocusChanged { board: op.board().clone() },
            TaskOp::Milestone(op) => match op.milestone() {
                Some(milestone) => TaskOutcome::MilestoneChanged { milestone: milestone.clone() },
                None => TaskOutcome::Refused { refusal: TaskRefusal::Invalid { why: "the log kept changing".into() } },
            },
            _ => unreachable!("only milestone and focus requests come here"),
        })
    }

    /// Make what the milestones' changes and the closes as a duplicate ([`super::duplicates`]) left pending on other
    /// keys, oldest first, each once, and record each settled (`docs/design/milestones.md` §2.3): before any request
    /// is decided or answered and before any repair.
    ///
    /// Fails, for the requester to ask again, when [`RECONCILE_WRITES`] writes (a test keeper's own cap) leave changes pending: no request is
    /// decided or answered on a log with a change half made, and the next request or repair settles on.
    pub(super) async fn reconcile_pending(&self, view: &mut View) -> Result<()> {
        let mut refused: BTreeMap<TaskId, TaskRefusal> = BTreeMap::new();
        let mut watches_refused = BTreeSet::new();
        let mut writes = 0;
        loop {
            // Each catch-up may bring another keeper's link, whose watches join before any `complete` is decided.
            self.settle_removal_watches(view, &mut writes, &mut watches_refused).await?;
            let Some(next) = super::duplicates::next_of(view) else { return Ok(()) };
            if writes == self.reconcile_writes {
                anyhow::bail!("changes still pending after {writes} writes: the next request or repair goes on");
            }
            let put = match &next {
                MovedKey::Task(duplicate) => super::duplicates::next_write(view, duplicate),
                MovedKey::Milestone(id) => match next_write(view, id, &refused) {
                    Next::Put(put) => put,
                    Next::Refused(task, refusal) => {
                        tracing::warn!(%task, %refusal, milestone = %id, "a follow-up task a milestone change asked for is refused");
                        refused.insert(task, refusal);
                        continue;
                    }
                },
            };
            writes += 1;
            #[cfg(test)]
            {
                let rival = self.rival_settling.lock().unwrap().take();
                if let Some(rival) = rival {
                    assert!(self.stores.tasks.append(&rival.key, rival.payload, view.upto, rival.key_last).await?);
                }
            }
            if self.stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await? {
                tracing::info!(key = put.key, of = ?next, "settled a change on another key");
            }
            match self.catch_up(view).await? {
                Ok(moved) => self.write_queue(view, moved).await,
                Err(refusal) => return Err(refusal.into()),
            }
        }
    }
}

/// The record `request` appends as `world` holds the log at `now`.
pub(super) fn decide(world: &World<'_>, request: &TaskRequest, now: DateTime<Utc>) -> Result<Put, TaskRefusal> {
    let view = world.view;
    let by = request.requester();
    let seq = view.upto + 1;
    match &request.op {
        TaskOp::Milestone(op) => {
            let (id, current) = match op {
                MilestoneOp::Create { .. } => (allot_milestone(view, &request.id)?, None),
                _ => {
                    let id =
                        op.milestone().cloned().ok_or_else(|| TaskRefusal::Invalid { why: "no milestone".into() })?;
                    if let Some(why) = view.unreadable(&id.key()) {
                        return Err(TaskRefusal::Unreadable { key: id.key(), why: why.to_owned() });
                    }
                    let current = view.milestones.get(&id);
                    (id, current)
                }
            };
            let decision = decide_milestone(current.map(|r| &r.milestone), op, &by, now, world)?;
            let late_merge = match &decision.change {
                MilestoneChange::LateMergeResolved { task, removal_seq, .. } => {
                    Some(LateMergeRef { task: task.clone(), removal_seq: *removal_seq })
                }
                _ => None,
            };
            let ops = pending_ops(view, &request.id, decision.effects, late_merge)?;
            let event = MilestoneEvent {
                milestone: id.clone(),
                by: request.by.clone(),
                at: now,
                request: Some(request.id),
                change: decision.change,
            };
            let mut pending = current.map_or_else(Vec::new, |r| r.pending.clone());
            if !ops.is_empty() {
                pending.push(Pending { origin_seq: seq, ops });
            }
            let record = milestone_record(current.map(|r| &r.milestone), event, seq, pending)?;
            let key = id.key();
            Ok(Put { key_last: view.last_of(&key), key, payload: to_json(&record) })
        }
        TaskOp::BoardFocus(op) => {
            let change = decide_focus(&view.focus, op, &by, world)?;
            let event = ants_proto::FocusEvent { by: request.by.clone(), at: now, request: Some(request.id), change };
            Ok(focus_put(view, event))
        }
        _ => unreachable!("only milestone and focus requests come here"),
    }
}

pub(super) fn to_json(value: &impl serde::Serialize) -> Vec<u8> {
    serde_json::to_vec(value).expect("a record is plain data")
}

/// The record of `event`, stored at `seq`, of `current`, none for a creation.
pub(super) fn milestone_record(
    current: Option<&Milestone>,
    event: MilestoneEvent,
    seq: u64,
    pending: Vec<Pending>,
) -> Result<MilestoneRecord, TaskRefusal> {
    let milestone = match current {
        None => Milestone::created(&event, seq),
        Some(m) => {
            let mut m = m.clone();
            m.apply(&event, seq).map(|()| m)
        }
    }
    .map_err(|e| TaskRefusal::Invalid { why: e.to_string() })?;
    Ok(MilestoneRecord { event, milestone, pending })
}

fn focus_put(view: &View, event: ants_proto::FocusEvent) -> Put {
    let mut table = view.focus.clone();
    table.apply(&event, view.upto + 1);
    Put {
        key: FOCUS_KEY.to_owned(),
        key_last: view.last_of(FOCUS_KEY),
        payload: to_json(&FocusRecord { event, table }),
    }
}

/// The pending changes of `effects`, each follow-up task allotted its id now.
fn pending_ops(
    view: &View,
    request: &Uuid,
    effects: Vec<Effect>,
    late_merge: Option<LateMergeRef>,
) -> Result<Vec<PendingOp>, TaskRefusal> {
    let mut taken = BTreeSet::new();
    effects
        .into_iter()
        .map(|effect| {
            Ok(match effect {
                Effect::AutoFocus { boards } => PendingOp::AutoFocus { boards },
                Effect::ClearFocus { boards } => PendingOp::ClearFocus { boards },
                Effect::CarryIn { to, tasks } => PendingOp::CarryIn { to, tasks },
                Effect::CreateFollowUps { follow_ups } => {
                    let mut specs = Vec::with_capacity(follow_ups.len());
                    for (n, follow_up) in follow_ups.into_iter().enumerate() {
                        let id = allot_follow_up(view, &follow_up.board, request, n, &taken)?;
                        taken.insert(id.clone());
                        specs.push(FollowUpSpec { id, draft: follow_up.draft });
                    }
                    PendingOp::CreateFollowUps { follow_ups: specs, late_merge: late_merge.clone() }
                }
            })
        })
        .collect()
}

/// The id of a new milestone for `request`: `ms-` and the request's random bits in base 36, as a task's.
fn allot_milestone(view: &View, request: &Uuid) -> Result<MilestoneId, TaskRefusal> {
    let base = super::base36(request.as_u64_pair().1);
    for len in super::SHORTEST_BASE..=base.len() {
        let id = MilestoneId::new(&base[..len]).map_err(|e| TaskRefusal::Invalid { why: e.to_string() })?;
        if view.last_of(&id.key()) == 0 {
            return Ok(id);
        }
    }
    Err(TaskRefusal::Invalid { why: "no free milestone id for the request".to_owned() })
}

/// The id of follow-up task `n` of `request` on `board`, none of `taken`.
fn allot_follow_up(
    view: &View,
    board: &BoardPrefix,
    request: &Uuid,
    n: usize,
    taken: &BTreeSet<TaskId>,
) -> Result<TaskId, TaskRefusal> {
    // Each follow-up's bits differ: the request's, stepped by a large odd number per follow-up.
    let step = 0x9e37_79b9_7f4a_7c15_u64.wrapping_mul(u64::try_from(n).unwrap_or(u64::MAX).wrapping_add(1));
    let base = super::base36(request.as_u64_pair().1.wrapping_add(step));
    for len in super::SHORTEST_BASE..=base.len() {
        let id = TaskId::new(board, &base[..len]).map_err(|e| TaskRefusal::Invalid { why: e.to_string() })?;
        if !view.taken(&id) && !taken.contains(&id) {
            return Ok(id);
        }
    }
    Err(TaskRefusal::Invalid { why: format!("no free id on board {board} for a follow-up task") })
}

/// What reconciling milestone `id`'s oldest pending changes writes next.
enum Next {
    Put(Put),
    /// The follow-up task's creation is refused: it is recorded skipped, not created.
    Refused(TaskId, TaskRefusal),
}

/// The next write settling the oldest pending changes of milestone `id`: the first change not made yet, checked on the
/// log as `view` holds it, else the record that they are settled. Follow-up tasks of `refused` are recorded skipped.
fn next_write(view: &View, id: &MilestoneId, refused: &BTreeMap<TaskId, TaskRefusal>) -> Next {
    let record = &view.milestones[id];
    let pending = &record.pending[0];
    let now = Utc::now();
    let mut created = Vec::new();
    let mut skipped = Vec::new();
    let mut late_merge = None;
    for op in &pending.ops {
        match op {
            PendingOp::AutoFocus { boards } => {
                let boards = live_accepted(view, id, boards);
                if let Some(change) = view.focus.auto_focus(id, &boards) {
                    return Next::Put(focus_put(view, keeper_focus(now, change)));
                }
            }
            PendingOp::ClearFocus { boards } => {
                if let Some(change) = view.focus.clear_focus(id, boards) {
                    return Next::Put(focus_put(view, keeper_focus(now, change)));
                }
            }
            PendingOp::CarryIn { to, tasks } => {
                let Some(target) = view.milestones.get(to) else {
                    tracing::warn!(from = %id, %to, "work carried over to a milestone the log does not hold");
                    continue;
                };
                if !target.milestone.applied_origins.contains(&(id.clone(), pending.origin_seq)) {
                    let event = keeper_event(
                        to,
                        now,
                        MilestoneChange::CarriedOverIn {
                            from: id.clone(),
                            origin_seq: pending.origin_seq,
                            tasks: tasks.clone(),
                        },
                    );
                    return milestone_put(view, target, event, target.pending.clone());
                }
            }
            PendingOp::CreateFollowUps { follow_ups, late_merge: of } => {
                late_merge.clone_from(of);
                for spec in follow_ups {
                    if view.holds(&spec.id) {
                        created.push(spec.id.clone());
                        continue;
                    }
                    if let Some(refusal) = refused.get(&spec.id) {
                        skipped.push(SkippedFollowUp { id: spec.id.clone(), refusal: refusal.clone() });
                        continue;
                    }
                    let event = TaskEvent {
                        task: spec.id.clone(),
                        by: UserId::keeper(),
                        at: now,
                        fence: None,
                        request: None,
                        change: TaskChange::Created { draft: spec.draft.clone() },
                    };
                    let task =
                        match Task::apply(None, &event).and_then(|task| view.set.check_write(&task).map(|()| task)) {
                            Ok(task) => task,
                            Err(refusal) => return Next::Refused(spec.id.clone(), refusal),
                        };
                    let payload = to_json(&TaskRecord { event, task });
                    return Next::Put(Put { key: spec.id.key(), key_last: 0, payload });
                }
            }
        }
    }
    let event = keeper_event(
        id,
        now,
        MilestoneChange::Settled { origin_seq: pending.origin_seq, created_tasks: created, skipped, late_merge },
    );
    milestone_put(view, record, event, record.pending[1..].to_vec())
}

/// The boards of `boards` that still take part in milestone `id`, while it is live.
fn live_accepted(view: &View, id: &MilestoneId, boards: &[BoardPrefix]) -> Vec<BoardPrefix> {
    let Some(m) = view.milestones.get(id).map(|r| &r.milestone).filter(|m| m.phase.is_live()) else {
        return Vec::new();
    };
    boards.iter().filter(|b| m.accepted(b).is_some()).cloned().collect()
}

fn milestone_put(view: &View, current: &MilestoneRecord, event: MilestoneEvent, pending: Vec<Pending>) -> Next {
    let key = current.milestone.id.key();
    match milestone_record(Some(&current.milestone), event, view.upto + 1, pending) {
        Ok(record) => Next::Put(Put { key_last: view.last_of(&key), key, payload: to_json(&record) }),
        Err(refusal) => unreachable!("a keeper's milestone change applies: {refusal}"),
    }
}

pub(super) fn keeper_event(milestone: &MilestoneId, at: DateTime<Utc>, change: MilestoneChange) -> MilestoneEvent {
    MilestoneEvent { milestone: milestone.clone(), by: UserId::keeper(), at, request: None, change }
}

fn keeper_focus(at: DateTime<Utc>, change: ants_proto::FocusChange) -> ants_proto::FocusEvent {
    ants_proto::FocusEvent { by: UserId::keeper(), at, request: None, change }
}

/// The answer to a request the log holds `stored` for: as first given, once settled.
pub(super) fn outcome_of(view: &View, stored: &Stored) -> TaskOutcome {
    match &stored.of {
        StoredOf::Task(task) => TaskOutcome::Applied { task: task.clone(), last: stored.seq },
        StoredOf::Focus(board) => TaskOutcome::FocusApplied { board: board.clone(), last: stored.seq },
        StoredOf::Milestone(id) => {
            let outstanding_disarms = view.milestones.get(id).map_or_else(Vec::new, |r| {
                r.milestone
                    .exposures
                    .iter()
                    .filter(|e| e.removal_seq == stored.seq)
                    .flat_map(|e| {
                        e.watched_prs.values().filter(|w| matches!(w.disarm, Some(DisarmStatus::Pending { .. }))).map(
                            |w| OutstandingDisarm {
                                removal_seq: e.removal_seq,
                                task: e.task.clone(),
                                board: e.board.clone(),
                                pr_url: w.pr_url.clone(),
                                current_head: w.last_head.clone(),
                                observable_arm: w.last_arm.clone(),
                                status: w.disarm.clone().expect("a pending disarm"),
                                history: w.disarm_history.clone(),
                            },
                        )
                    })
                    .collect()
            });
            TaskOutcome::MilestoneApplied {
                milestone: id.clone(),
                last: stored.seq,
                created_tasks: stored.created.clone(),
                skipped_follow_ups: stored.skipped.clone(),
                outstanding_disarms,
            }
        }
    }
}
