//! Private revisioned episode records and independent task/board history replay.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use ants_client::tasks::{KeyMessage, is_milestone_key, read_record};
use ants_proto::forge::ForgePull;
use ants_proto::{
    Board, BoardPrefix, FOCUS_KEY, FORGE_CURSORS_BUCKET, FORGE_STATE_BUCKET, FocusRecord, FocusTable, Milestone,
    MilestoneId, MilestonePolicy, MilestoneRecord, REVIEW_BLOCKER_AFTER_NS, ReviewBlocker, ReviewBlockerStatus, Task,
    TaskId, TaskKind, TaskState, TeamDirectory,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use super::super::state::State;
use super::{Assessment, Disposition, Inputs, Key, aspects, assess, assessment, latest};
use crate::records::direct_kv::{DirectKv, Entry, Lookup};
use crate::tasks::keeper::Keeper;
use crate::tasks::reviews::{self, ReviewHead};
use crate::tasks::view::View;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Record {
    pub assessment: Assessment,
    pub episode: Option<String>,
    pub ended: bool,
    pub duration: u64,
    pub last_sample: Option<DateTime<Utc>>,
    pub last_server: Option<DateTime<Utc>>,
    pub session: Option<String>,
    pub task_cursor: u64,
    pub board_cursor: u64,
    pub task_revision: u64,
    pub board_revision: u64,
    pub child_revisions: BTreeMap<TaskId, u64>,
    pub forge_revision: u64,
    pub aliases_revision: u64,
    #[serde(default)]
    pub policy_revision: u64,
    pub watermark: Option<DateTime<Utc>>,
    #[serde(default)]
    pub linked_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub result: Option<String>,
    pub timer_evidence: BTreeMap<String, String>,
    pub receipts: BTreeMap<String, String>,
    #[serde(default)]
    pub digests: BTreeMap<String, ants_proto::ReviewBlockerDigest>,
    #[serde(default)]
    pub ended_episodes: Vec<EndedEpisode>,
    #[serde(default)]
    pub dispatch_obstacles: BTreeMap<String, DispatchObstacle>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct DispatchObstacle {
    pub reason: String,
    pub inputs: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct EndedEpisode {
    pub id: String,
    pub key: Option<Key>,
    pub reason: String,
    pub receipts: BTreeMap<String, String>,
}

impl Record {
    fn new(assessment: Assessment, tasks: u64, boards: u64) -> Self {
        Self {
            assessment,
            episode: None,
            ended: false,
            duration: 0,
            last_sample: None,
            last_server: None,
            session: None,
            task_cursor: tasks,
            board_cursor: boards,
            task_revision: 0,
            board_revision: 0,
            child_revisions: BTreeMap::new(),
            forge_revision: 0,
            aliases_revision: 0,
            policy_revision: 0,
            watermark: None,
            linked_at: None,
            result: None,
            timer_evidence: BTreeMap::new(),
            receipts: BTreeMap::new(),
            digests: BTreeMap::new(),
            ended_episodes: Vec::new(),
            dispatch_obstacles: BTreeMap::new(),
        }
    }
}

pub(super) fn record_key(id: &TaskId) -> String {
    format!("first_review.{}", id.key())
}

fn decode(value: &[u8]) -> Result<Record> {
    serde_json::from_slice(value).context("decoding first review evidence")
}

pub(in crate::tasks::keeper) async fn review_resolved(
    stores: &crate::tasks::Stores,
    id: &TaskId,
    episode: &str,
) -> Result<bool> {
    let kv = stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let (Some(record), _) = read(&kv, &record_key(id)).await? else { return Ok(false) };
    Ok(record.ended_episodes.iter().any(|ended| ended.id == episode)
        || (record.ended && record.episode.as_deref() == Some(episode)))
}

/// A probe reports an existing receipt; a claim records publication. Retries and keeper restarts reuse it.
pub(in crate::tasks::keeper) async fn claim(
    keeper: &Keeper,
    by: &ants_proto::UserId,
    id: &TaskId,
    episode: &str,
    claim: bool,
    escalate_after: Option<u64>,
    digest: Option<&ants_proto::ReviewBlockerDigest>,
) -> Result<ants_proto::TaskOutcome> {
    let Some(board) = keeper.stores.board(&id.board()).await? else {
        return Ok(ants_proto::TaskOutcome::Refused {
            refusal: ants_proto::TaskRefusal::NoSuchBoard { board: id.board() },
        });
    };
    let directory = keeper.directory().await?;
    let chain = crate::tasks::leads::chain(&directory, &board.team);
    let Some(tier) = chain.iter().position(|lead| lead == by) else {
        return Ok(ants_proto::TaskOutcome::Refused {
            refusal: ants_proto::TaskRefusal::Invalid { why: format!("{by} does not lead board {}", board.prefix) },
        });
    };
    let kv = keeper.stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let key = record_key(id);
    for _ in 0..crate::tasks::keeper::TRIES {
        let (Some(mut record), rev) = read(&kv, &key).await? else {
            return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None });
        };
        let receipt = format!("alert:{by}");
        if record.episode.as_deref() != Some(episode)
            || record.ended
            || record.assessment.disposition != Disposition::Gap
            || record.duration <= REVIEW_BLOCKER_AFTER_NS
            || crate::tasks::leads::review_tier(record.duration, escalate_after) < tier
        {
            return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None });
        }
        if record.receipts.contains_key(&receipt) {
            if claim
                && let Some(digest) = digest
                && record.digests.get(&receipt) != Some(digest)
            {
                record.digests.insert(receipt.clone(), digest.clone());
                if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
                    return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed {
                        claimed: false,
                        digest: Some(digest.clone()),
                    });
                }
                continue;
            }
            return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed {
                claimed: !claim,
                digest: record.digests.get(&receipt).cloned(),
            });
        }
        if !claim {
            return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None });
        }
        record.receipts.insert(receipt.clone(), episode.to_owned());
        if let Some(digest) = digest {
            record.digests.insert(format!("alert:{by}"), digest.clone());
        }
        if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
            return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed { claimed: true, digest: digest.cloned() });
        }
    }
    anyhow::bail!("missing-review alert kept changing")
}

/// The board-visible assessment, never private forge data. Unknown and held suppress a blocker, not its episode.
pub(in crate::tasks::keeper) async fn projections(
    stores: &crate::tasks::Stores,
    board: Option<&BoardPrefix>,
    task: Option<&TaskId>,
) -> Result<Vec<ReviewBlocker>> {
    let kv = stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let mut found = Vec::new();
    let mut add = |key: &str, value: &[u8]| -> Result<()> {
        let Some(id) = key.strip_prefix("first_review.").and_then(|key| TaskId::from_key(key).ok()) else {
            return Ok(());
        };
        if board.is_some_and(|board| id.board() != *board) || task.is_some_and(|task| id != *task) {
            return Ok(());
        }
        let record = decode(value)?;
        if let Some(blocker) = project(&id, &record) {
            found.push(blocker);
        }
        Ok(())
    };
    if let Some(task) = task {
        match kv.lookup(record_key(task)).await? {
            Lookup::Value(value) => add(&record_key(task), &value)?,
            Lookup::NoValue => {}
            Lookup::NoBucket => anyhow::bail!("first review store is missing"),
        }
    } else {
        let mut error = None;
        kv.scan("first_review.>", |key, value| {
            if error.is_none() {
                error = add(key, value).err();
            }
        })
        .await?;
        if let Some(error) = error {
            return Err(error);
        }
    }
    found.sort_by(|a, b| a.task.cmp(&b.task));
    Ok(found)
}

fn project(id: &TaskId, record: &Record) -> Option<ReviewBlocker> {
    let key = record.assessment.key.as_ref();
    if key.is_none()
        && (record.assessment.disposition != Disposition::Unknown
            || record.result.is_none()
            || record.assessment.reason == "forge_missing")
    {
        return None;
    }
    let status = match record.assessment.disposition {
        Disposition::Gap if record.duration > REVIEW_BLOCKER_AFTER_NS => ReviewBlockerStatus::Gap,
        Disposition::Gap => return None,
        Disposition::Unknown => ReviewBlockerStatus::Unknown,
        Disposition::Held => ReviewBlockerStatus::Held,
        Disposition::Ended | Disposition::Covered => {
            if record
                .episode
                .as_ref()
                .is_none_or(|episode| record.ended_episodes.last().is_none_or(|ended| ended.id != *episode))
            {
                return None;
            }
            ReviewBlockerStatus::Resolved
        }
    };
    if status == ReviewBlockerStatus::Gap && record.episode.is_none() {
        return None;
    }
    let mut cause = match record.assessment.reason.as_str() {
        "missing_aspects" => "first approval still missing".to_owned(),
        "no_policy" => "board has no review policy".to_owned(),
        reason => reason.replace('_', " "),
    };
    if record.assessment.lost_approval == Some(true) {
        cause.push_str("; an earlier approval was lost on push");
    }
    let obstacles = record
        .assessment
        .missing
        .iter()
        .filter_map(|missing| missing.remedy.as_ref().map(|remedy| format!("{}: {remedy}", missing.aspect)))
        .collect::<Vec<_>>();
    if !obstacles.is_empty() {
        let _ = write!(cause, "; {}", obstacles.join("; "));
    } else if !record.assessment.missing.is_empty() {
        let _ = write!(
            cause,
            "; missing: {}",
            record.assessment.missing.iter().map(|missing| missing.aspect.as_str()).collect::<Vec<_>>().join(", ")
        );
    }
    let action = if record.assessment.reason == "no_policy" {
        record.dispatch_obstacles.get("policy").map_or_else(
            || format!("Ask a human to set a review policy: `ants board set {} --review ASPECT=WHO`", id.board()),
            |obstacle| obstacle.reason.clone(),
        )
    } else if let Some(remedy) = record.assessment.missing.iter().find_map(|missing| missing.remedy.as_ref()) {
        remedy.clone()
    } else if status == ReviewBlockerStatus::Gap {
        format!("Check `ants task show {id}` and the pull request; request or reopen the missing review")
    } else if status == ReviewBlockerStatus::Held {
        "Wait for the recorded hold to lift; do not bypass it".to_owned()
    } else if status == ReviewBlockerStatus::Unknown {
        "Wait for fresh, unambiguous forge evidence; do not infer coverage".to_owned()
    } else {
        "No action: the missing-review episode ended".to_owned()
    };
    Some(ReviewBlocker {
        task: id.clone(),
        episode: record.episode.clone(),
        pull_request: record
            .result
            .clone()
            .or_else(|| key.map(|key| format!("{}/{}/{}#{}", key.origin, key.account, key.repo, key.number)))?,
        head: key.and_then(|key| key.head.clone()),
        verified_nanos: record.duration,
        status,
        cause_code: record.assessment.reason.clone(),
        cause,
        next_safe_action: action,
    })
}

async fn read(kv: &DirectKv, key: &str) -> Result<(Option<Record>, u64)> {
    match kv.lookup_last(key).await? {
        (Lookup::Value(bytes), rev) => Ok((Some(decode(&bytes)?), rev)),
        (Lookup::NoValue, rev) => Ok((None, rev)),
        (Lookup::NoBucket, _) => anyhow::bail!("first review store is missing"),
    }
}

fn same(a: Option<&Key>, b: Option<&Key>) -> bool {
    a.is_some() && a == b
}

fn normalize_key(record: &mut Record, state: &State) {
    if let Some(key) = &mut record.assessment.key
        && let Some(account) = state.account_resolved(&key.account)
    {
        key.account = account.to_owned();
    }
}

fn same_result(a: &str, b: &str, state: &State) -> bool {
    if a == b {
        return true;
    }
    let parsed = ants_proto::forge::ForgePullUrl::parse(a);
    let origin =
        state.active().map(|(_, meta)| meta.base_url.as_str()).or_else(|| parsed.as_ref().map(|p| p.origin.as_str()));
    let Some(origin) = origin else { return false };
    let (Some(a), Some(b)) =
        (super::super::canonical::linked_pull(a, origin), super::super::canonical::linked_pull(b, origin))
    else {
        return false;
    };
    a.origin.eq_ignore_ascii_case(&b.origin)
        && a.repo == b.repo
        && a.number == b.number
        && state.resolve_account(&a.account) == state.resolve_account(&b.account)
}

fn end(record: &mut Record, reason: &str) {
    if let Some(id) = &record.episode
        && !record.ended
    {
        record.ended_episodes.push(EndedEpisode {
            id: id.clone(),
            key: record.assessment.key.clone(),
            reason: reason.to_owned(),
            receipts: record.receipts.clone(),
        });
        record.ended = true;
        record.assessment.disposition = Disposition::Ended;
        record.assessment.reason = reason.to_owned();
    }
    record.last_sample = None;
    record.last_server = None;
}

fn elapsed(before: DateTime<Utc>, after: DateTime<Utc>) -> Option<u64> {
    let diff = (after - before).to_std().ok()?;
    Some(u64::try_from(diff.as_nanos()).unwrap_or(u64::MAX))
}

fn sample(record: &mut Record, next: &Assessment, now: DateTime<Utc>) {
    let Some(coverage) = next.covered_at else { return };
    if let (Some(last), Some(server)) = (record.last_sample, record.last_server)
        && let (Some(covered), Some(wall)) = (elapsed(last, coverage), elapsed(server, now))
    {
        if u128::from(covered) < super::super::state::FRESH.to_std().unwrap().as_nanos()
            && u128::from(wall) < super::super::state::FRESH.to_std().unwrap().as_nanos()
        {
            record.duration = record.duration.saturating_add(covered.min(wall));
        } else {
            record.last_sample = None;
            record.last_server = None;
        }
    } else if record.last_sample.is_some() || record.last_server.is_some() {
        record.last_sample = None;
        record.last_server = None;
    }
    if record.last_sample != Some(coverage) {
        record.last_sample = Some(coverage);
        record.last_server = Some(now);
    }
}

fn apply(record: &mut Record, mut next: Assessment, now: DateTime<Utc>, source: Option<&str>) {
    if next.key.is_none() && record.assessment.key.is_some() && next.disposition == Disposition::Ended {
        next.key = record.assessment.key.clone();
    }
    if next.disposition == Disposition::Unknown
        && record.episode.is_some()
        && !record.ended
        && matches!(
            next.reason.as_str(),
            "forge_stale"
                | "coverage_stale"
                | "foreign_board_coverage_unknown"
                | "wrong_source_or_key"
                | "forge_missing"
                | "wrong_origin_or_alias"
        )
        && let Some(key) = &record.assessment.key
    {
        next.key = Some(key.clone());
    }
    if record.episode.is_some() && !same(record.assessment.key.as_ref(), next.key.as_ref()) {
        if let (Some(old), Some(new)) = (record.assessment.key.as_ref(), next.key.as_ref())
            && old.task == new.task
            && old.origin == new.origin
            && old.account == new.account
            && old.repo == new.repo
            && old.number == new.number
            && old.head.is_some()
            && new.head.is_some()
            && old.head != new.head
        {
            end(record, "push");
        } else if next.disposition == Disposition::Ended {
            end(record, &next.reason);
        } else if next.disposition != Disposition::Unknown {
            end(record, "result_replaced");
        }
    }
    if next.disposition == Disposition::Ended
        || next.disposition == Disposition::Covered
        || next.disposition == Disposition::Held
    {
        if record.episode.is_some() {
            end(record, &next.reason);
        }
        record.assessment = next;
        return;
    }
    if next.disposition == Disposition::Unknown {
        record.last_sample = None;
        record.last_server = None;
        if record.episode.is_some() && !record.ended {
            record.assessment.source = next.source;
            record.assessment.disposition = Disposition::Unknown;
            record.assessment.reason = next.reason;
            record.assessment.covered_at = next.covered_at;
            if next.key.as_ref().is_some_and(|key| key.head.is_some()) && next.key == record.assessment.key {
                record.assessment.key = next.key;
            }
            return;
        }
        record.assessment = next;
        return;
    }
    if record.ended || record.episode.is_none() {
        record.episode = Some(uuid::Uuid::now_v7().to_string());
        record.ended = false;
        record.duration = 0;
        record.last_sample = None;
        record.last_server = None;
        record.timer_evidence.clear();
        record.receipts.clear();
        record.digests.clear();
        record.dispatch_obstacles.clear();
    } else if record.assessment.source.as_deref() != source {
        record.last_sample = None;
        record.last_server = None;
    }
    if next.disposition == Disposition::Covered {
        record.dispatch_obstacles.clear();
    }
    sample(record, &next, now);
    record.assessment = next;
}

fn board_of(bytes: Option<&[u8]>, key: &str) -> Option<Board> {
    let board: Board = serde_json::from_slice(bytes?).ok()?;
    board.check(key).ok()?;
    Some(board)
}

type BoardHistory = Vec<(u64, DateTime<Utc>, Board)>;

async fn board_changes<'a>(
    kv: &DirectKv,
    board: &BoardPrefix,
    from: u64,
    to: u64,
    cache: &'a mut BTreeMap<BoardPrefix, BoardHistory>,
) -> Result<&'a [(u64, DateTime<Utc>, Board)]> {
    if !cache.contains_key(board) {
        let mut history = Vec::new();
        for entry in kv.entries_after(board.as_str(), from).await? {
            if entry.seq() > to {
                break;
            }
            if let Entry::Put { seq, key, value, at } = entry {
                let Some(board) = board_of(value.as_deref(), &key) else {
                    anyhow::bail!("unreadable board history at {key}");
                };
                history.push((seq, at.into(), board));
            }
        }
        cache.insert(board.clone(), history);
    }
    Ok(cache.get(board).map_or_default(Vec::as_slice))
}

async fn board_snapshot(
    kv: &DirectKv,
    board: &BoardPrefix,
    from: u64,
    to: u64,
    cache: &mut BTreeMap<BoardPrefix, BoardHistory>,
) -> Result<Option<Board>> {
    if let Some((_, _, board)) = board_changes(kv, board, from, to, cache).await?.last() {
        return Ok(Some(board.clone()));
    }
    Ok(kv.get(board.as_str()).await?.and_then(|value| board_of(Some(&value), board.as_str())))
}

async fn historical_board(
    kv: &DirectKv,
    id: &TaskId,
    history: &[(u64, DateTime<Utc>, Board)],
    current: Option<&Board>,
    at: DateTime<Utc>,
) -> Result<Option<Board>> {
    if let Some((_, _, board)) = history.iter().rev().find(|(_, time, _)| *time <= at) {
        return Ok(Some(board.clone()));
    }
    if history.first().is_some_and(|(_, time, _)| *time > at) {
        return prior_board(kv, &id.board(), at).await;
    }
    Ok(current.cloned())
}

async fn prior_task(kv: &DirectKv, id: &TaskId, cursor: u64) -> Result<Option<Task>> {
    let mut prior = None;
    for entry in kv.entries_after(&id.key(), 0).await? {
        if let Entry::Put { seq, key, value, .. } = entry
            && seq <= cursor
        {
            if value.is_some() {
                prior = Some(read_record(&KeyMessage { seq, key, value })?.task);
            } else {
                prior = None;
            }
        }
    }
    Ok(prior)
}

async fn prior_focus(kv: &DirectKv, cursor: u64) -> Result<Option<FocusTable>> {
    let mut prior = None;
    for entry in kv.entries_after(FOCUS_KEY, 0).await? {
        if let Entry::Put { seq, value, .. } = entry
            && seq <= cursor
        {
            prior = value
                .map(|value| FocusRecord::read(&value, seq).map(|r| r.table).map_err(anyhow::Error::msg))
                .transpose()?;
        }
    }
    Ok(prior)
}

async fn prior_milestone(kv: &DirectKv, id: &MilestoneId, cursor: u64) -> Result<Option<Milestone>> {
    let mut prior = None;
    for entry in kv.entries_after(&id.key(), 0).await? {
        if let Entry::Put { seq, value, .. } = entry
            && seq <= cursor
        {
            prior = value
                .map(|value| MilestoneRecord::read(&value, id, seq).map(|r| r.milestone).map_err(anyhow::Error::msg))
                .transpose()?;
        }
    }
    Ok(prior)
}

async fn prior_board(kv: &DirectKv, board: &BoardPrefix, at: DateTime<Utc>) -> Result<Option<Board>> {
    let mut prior = None;
    for entry in kv.entries_after(board.as_str(), 0).await? {
        if let Entry::Put { key, value, at: time, .. } = entry
            && DateTime::<Utc>::from(time) <= at
        {
            prior = if value.is_some() {
                let board = board_of(value.as_deref(), &key);
                if board.is_none() {
                    anyhow::bail!("unreadable board history at {key}");
                }
                board
            } else {
                None
            };
        }
    }
    Ok(prior)
}

struct Historical<'a> {
    parent: Option<Task>,
    children: Vec<Task>,
    focus: FocusTable,
    milestones: BTreeMap<MilestoneId, Milestone>,
    view: &'a View,
}

impl<'a> Historical<'a> {
    async fn at(kv: &DirectKv, view: &'a View, id: &TaskId, entries: &[Entry], cursor: u64) -> Result<Self> {
        let mut milestones =
            view.milestones.iter().map(|(id, r)| (id.clone(), r.milestone.clone())).collect::<BTreeMap<_, _>>();
        let mut children = view.set.children(id).filter_map(|child| view.set.get(child)).cloned().collect::<Vec<_>>();
        let mut seen = BTreeSet::new();
        let mut parent = view.set.get(id).cloned();
        let mut focus = view.focus.clone();
        for entry in entries {
            let Entry::Put { seq, key, .. } = entry else { continue };
            if *seq <= cursor || !seen.insert(key.clone()) {
                continue;
            }
            if let Ok(task) = TaskId::from_key(key) {
                if task == *id {
                    parent = prior_task(kv, id, cursor).await?;
                } else if task.parent().as_ref() == Some(id) {
                    children.retain(|c| c.id != task);
                    if let Some(prior) = prior_task(kv, &task, cursor).await? {
                        children.push(prior);
                    }
                }
            } else if key == FOCUS_KEY {
                focus = prior_focus(kv, cursor).await?.unwrap_or_default();
            } else if is_milestone_key(key) {
                let milestone = MilestoneId::from_key(key)?;
                if let Some(old) = prior_milestone(kv, &milestone, cursor).await? {
                    milestones.insert(milestone, old);
                } else {
                    milestones.remove(&milestone);
                }
            }
        }
        Ok(Self { parent, children, focus, milestones, view })
    }
}

struct Replay<'a> {
    kv: &'a DirectKv,
    id: &'a TaskId,
    entries: &'a [Entry],
    state: &'a State,
    boards: &'a DirectKv,
    board_history: &'a [(u64, DateTime<Utc>, Board)],
    board: Option<&'a Board>,
}

async fn task_history(replay: &Replay<'_>, record: &mut Record, view: &View) -> Result<()> {
    if record.ended && record.timer_evidence.is_empty() && record.receipts.is_empty() {
        return Ok(());
    }
    let Replay { kv, id, entries, state, .. } = *replay;
    let mut history = Historical::at(kv, view, id, entries, record.task_cursor).await?;
    let mut changed = BTreeSet::new();
    for entry in entries {
        if let Entry::Put { seq, key, value, at } = entry {
            if *seq <= record.task_cursor {
                continue;
            }
            let Some(value) = value else { continue };
            if let Ok(task) = TaskId::from_key(key) {
                if task == *id {
                    let r = read_record(&KeyMessage { seq: *seq, key: key.clone(), value: Some(value.clone()) })?;
                    history.parent = Some(r.task.clone());
                    if r.task.state.is_closed() {
                        changed.insert("task_closed");
                    } else if latest(&r.task).is_none() {
                        changed.insert("result_removed");
                    } else if let Some(old) = &record.assessment.key
                        && let Some(url) = latest(&r.task)
                        && let Some(target) = super::super::canonical::linked_pull(url, &old.origin)
                        && (target.number != old.number
                            || target.repo != old.repo
                            || state.resolve_account(&target.account) != state.resolve_account(&old.account)
                            || !target.origin.eq_ignore_ascii_case(&old.origin))
                    {
                        changed.insert("result_replaced");
                    }
                } else if task.parent().as_ref() == Some(id) {
                    let r = read_record(&KeyMessage { seq: *seq, key: key.clone(), value: Some(value.clone()) })?;
                    history.children.retain(|c| c.id != task);
                    history.children.push(r.task.clone());
                    if r.task.kind == TaskKind::Review && r.task.state == TaskState::Failed {
                        record.child_revisions.insert(task, *seq);
                    }
                    historical_coverage(replay, record, &history, (*at).into()).await?;
                }
            } else if key == FOCUS_KEY {
                history.focus = FocusRecord::read(value, *seq).map_err(anyhow::Error::msg)?.table;
                if history.held(id) {
                    changed.insert("milestone_frozen");
                }
            } else if is_milestone_key(key) {
                let milestone = MilestoneId::from_key(key)?;
                let r = MilestoneRecord::read(value, &milestone, *seq).map_err(anyhow::Error::msg)?;
                history.milestones.insert(milestone, r.milestone);
                if history.held(id) {
                    changed.insert("milestone_frozen");
                }
            }
        }
    }
    if let Some(reason) = changed.first() {
        end(record, reason);
    }
    Ok(())
}

impl Historical<'_> {
    fn held(&self, id: &TaskId) -> bool {
        self.parent.as_ref().is_some_and(|parent| {
            MilestonePolicy::new(&self.view.set, self.milestones.values(), &self.focus)
                .review_hold(&id.board(), Some(parent))
                .is_some()
        })
    }
}

async fn historical_coverage(
    replay: &Replay<'_>,
    record: &mut Record,
    history: &Historical<'_>,
    at: DateTime<Utc>,
) -> Result<()> {
    if record.episode.is_none() || record.ended {
        return Ok(());
    }
    let Some(parent) = &history.parent else { return Ok(()) };
    let Some(key) = &record.assessment.key else { return Ok(()) };
    let Some(url) = latest(parent) else { return Ok(()) };
    let Some(target) = super::super::canonical::linked_pull(url, &key.origin) else { return Ok(()) };
    if target.number != key.number
        || target.repo != key.repo
        || replay.state.resolve_account(&target.account) != replay.state.resolve_account(&key.account)
    {
        return Ok(());
    }
    let board = historical_board(replay.boards, replay.id, replay.board_history, replay.board, at).await?;
    let Some(board) = board else { return Ok(()) };
    if board.reviews.is_empty() || board.paused.is_some() {
        return Ok(());
    }
    let policy = MilestonePolicy::new(&history.view.set, history.milestones.values(), &history.focus);
    if policy.review_hold(&replay.id.board(), Some(parent)).is_some() {
        return Ok(());
    }
    let Some(head) = key.head.as_deref() else { return Ok(()) };
    let mut out = assessment(Some(key.clone()), Disposition::Unknown, "evidence_unknown");
    aspects(&mut out, parent, &board, &history.children, replay.state, (&key.origin, key, head));
    if out.disposition == Disposition::Covered {
        end(record, "all_aspects_covered");
    }
    Ok(())
}

pub(in crate::tasks::keeper::forge) async fn reconcile(
    keeper: &Keeper,
    view: &View,
    state: &State,
    now: DateTime<Utc>,
    session: &str,
) -> Result<bool> {
    let stores = &keeper.stores;
    let kv = stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let task_bound = view.upto;
    let board_bound = stores.boards.lasts(">").await?.upto;
    let mut boards: BTreeMap<BoardPrefix, BoardHistory> = BTreeMap::new();
    let mut children = children(view);
    let mut ids = BTreeSet::new();
    for task in view.set.tasks().filter(|t| !t.state.is_closed() && t.unlanded_result().is_some()) {
        ids.insert(task.id.clone());
    }
    let mut records = BTreeMap::new();
    kv.scan("first_review.>", |key, value| {
        if let Ok(record) = decode(value)
            && let Some(id) = key.strip_prefix("first_review.").and_then(|k| TaskId::from_key(k).ok())
        {
            if (record.episode.is_some() || record.assessment.key.is_some())
                && (!record.ended
                    || !record.timer_evidence.is_empty()
                    || !record.receipts.is_empty()
                    || view.set.get(&id).is_some_and(|t| !t.state.is_closed() && t.unlanded_result().is_some()))
            {
                ids.insert(id.clone());
            }
            records.insert(id, record);
        }
    })
    .await?;
    let mut task_from = task_bound;
    let mut board_from = BTreeMap::<BoardPrefix, u64>::new();
    let mut board_latest = BTreeMap::<BoardPrefix, u64>::new();
    for id in &ids {
        if let std::collections::btree_map::Entry::Vacant(entry) = board_latest.entry(id.board()) {
            entry.insert(stores.boards.lookup_last(id.board().as_str()).await?.1);
        }
        if let Some(record) = records.get(id) {
            if !record.ended || !record.timer_evidence.is_empty() || !record.receipts.is_empty() {
                task_from = task_from.min(record.task_cursor);
                board_from
                    .entry(id.board())
                    .and_modify(|from| *from = (*from).min(record.board_cursor))
                    .or_insert(record.board_cursor);
            }
        } else {
            task_from = task_from.min(task_bound);
        }
    }
    let history = if ids.is_empty() || task_from == task_bound {
        Vec::new()
    } else {
        stores.tasks.entries_after(">", task_from).await?.into_iter().filter(|e| e.seq() <= task_bound).collect()
    };
    let mut raced = false;
    for id in ids {
        if let Some(record) = records.get(&id)
            && finalized(record, &id, view, state, &board_latest, &children)
        {
            continue;
        }
        let board_cursor = board_from.get(&id.board()).copied().unwrap_or(board_bound);
        let bounds = Bounds {
            task: task_bound,
            board: board_bound,
            board_from: board_cursor,
            board_last: board_latest.get(&id.board()).copied().unwrap_or_default(),
            boards: &mut boards,
            children: &mut children,
            history: &history,
            stored: records.remove(&id),
        };
        raced |= reconcile_task(keeper, &kv, view, state, (now, session), &id, bounds).await?;
    }
    Ok(raced)
}

/// Dispatch each verified omission once. The assessment is read from its own revision, and every task append is
/// guarded by the same log precondition as explicit review requests. Obstacle inputs are persisted even without a child.
pub(in crate::tasks::keeper::forge) async fn dispatch(
    keeper: &Keeper,
    view: &mut View,
    state: &State,
    now: DateTime<Utc>,
) -> Result<bool> {
    let kv = keeper.stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let mut records = BTreeMap::new();
    kv.scan("first_review.>", |key, value| {
        if let Ok(record) = decode(value)
            && let Some(id) = key.strip_prefix("first_review.").and_then(|k| TaskId::from_key(k).ok())
            && record.assessment.disposition == Disposition::Gap
            && !record.ended
        {
            records.insert(id, record);
        }
    })
    .await?;
    for (id, _) in records {
        if dispatch_task(keeper, view, state, now, &kv, &id).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn dispatch_task(
    keeper: &Keeper,
    view: &mut View,
    state: &State,
    now: DateTime<Utc>,
    kv: &DirectKv,
    id: &TaskId,
) -> Result<bool> {
    let mut again = false;
    let key = record_key(id);
    let (Some(mut record), rev) = read(kv, &key).await? else { return Ok(false) };
    if record.assessment.disposition != Disposition::Gap || record.ended {
        return Ok(false);
    }
    let Some(task) = view.set.get(id).cloned() else { return Ok(false) };
    let Some(result) = latest(&task) else { return Ok(false) };
    let Some(assessed) = &record.assessment.key else { return Ok(false) };
    let Some(head) = assessed.head.as_deref() else { return Ok(false) };
    if record.task_revision != view.last(id) || record.result.as_deref() != Some(result) {
        return Ok(false);
    }
    let Some(board) = keeper.stores.board(&id.board()).await? else { return Ok(false) };
    if board.paused.is_some() || view.policy().review_hold(&id.board(), Some(&task)).is_some() {
        return Ok(false);
    }
    let Some(pull) = state.pull(&assessed.account, &assessed.repo, assessed.number) else { return Ok(false) };
    if !pull.head.eq_ignore_ascii_case(head)
        || state.pull_revision(&assessed.account, &assessed.repo, assessed.number) != record.forge_revision
    {
        return Ok(false);
    }
    let directory = keeper.directory().await?;
    let mut inputs = BTreeMap::new();
    let data = ObstacleInputs { board: &board, directory: &directory, task: &task, pull, head };
    let (requested, mut obstacles) = requested_obstacles(&record, &data, view)?;
    if board.reviews.is_empty() {
        let reason = format!(
            "board {} has no review policy, so nothing reviews {}: a human sets one with `ants board set {} --review ASPECT=WHO`",
            board.prefix, id, board.prefix
        );
        obstacles.insert("policy".to_owned(), reason);
    } else if id.depth() >= ants_proto::MAX_TASK_DEPTH {
        for aspect in &requested {
            obstacles
                .insert(aspect.clone(), format!("task {} is as deep as tasks go, so it can have no review child", id));
        }
    } else if !requested.is_empty() {
        match state.review_parties(pull, Some(head), super::super::state::ReviewRead::Request) {
            Ok((author, last_pusher)) => {
                let forge = ReviewHead { head: head.to_owned(), author, last_pusher };
                let round = reviews::review_wait(&task).map_or(record.linked_at.unwrap_or(now), |wait| wait.set_at);
                let data = ObstacleInputs { board: &board, directory: &directory, task: &task, pull, head };
                let plan = DispatchPlan {
                    obstacles: &mut obstacles,
                    requested: &requested,
                    data: &data,
                    forge: &forge,
                    result,
                    round,
                    record: &record,
                };
                if dispatch_plan(keeper, view, state, plan).await? {
                    let data = ObstacleInputs { board: &board, directory: &directory, task: &task, pull, head };
                    if changed_since(keeper, state, view.upto, record.board_cursor, id, Some(assessed)).await? {
                        return Ok(true);
                    }
                    persist_obstacles(&mut inputs, &obstacles, &record, &data, view)?;
                    if record.dispatch_obstacles != inputs {
                        record.dispatch_obstacles = inputs;
                        remedies(&mut record);
                        kv.update(&key, serde_json::to_vec(&record)?, rev).await?;
                    }
                    return Ok(true);
                }
            }
            Err(reason) => {
                for aspect in &requested {
                    obstacles.insert(aspect.clone(), reason.to_owned());
                }
            }
        }
    }
    let data = ObstacleInputs { board: &board, directory: &directory, task: &task, pull, head };
    persist_obstacles(&mut inputs, &obstacles, &record, &data, view)?;
    if record.dispatch_obstacles != inputs {
        if changed_since(keeper, state, view.upto, record.board_cursor, id, Some(assessed)).await? {
            return Ok(true);
        }
        record.dispatch_obstacles = inputs;
        remedies(&mut record);
        if !kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
            again = true;
        }
    }
    Ok(again)
}

struct DispatchPlan<'a> {
    obstacles: &'a mut BTreeMap<String, String>,
    requested: &'a [String],
    data: &'a ObstacleInputs<'a>,
    forge: &'a ReviewHead,
    result: &'a str,
    round: DateTime<Utc>,
    record: &'a Record,
}

fn requested_obstacles(
    record: &Record,
    data: &ObstacleInputs<'_>,
    view: &View,
) -> Result<(Vec<String>, BTreeMap<String, String>)> {
    let mut requested = Vec::new();
    let mut obstacles = BTreeMap::new();
    for obstacle in &record.assessment.missing {
        if obstacle.reason == "failed_review"
            && let Some(child) = obstacle.child.as_ref().and_then(|id| view.set.get(id))
            && child.state == TaskState::Failed
        {
            obstacles.insert(
                obstacle.aspect.clone(),
                format!(
                    "review {} failed and needs authorized reopening; ask its reviewer or a lead to reopen it",
                    child.id
                ),
            );
        } else if obstacle.reason == "no_current_review" {
            let signature = dispatch_inputs(data, view, &obstacle.aspect)?;
            if let Some(previous) = record.dispatch_obstacles.get(&obstacle.aspect)
                && previous.inputs == signature
            {
                obstacles.insert(obstacle.aspect.clone(), previous.reason.clone());
            } else {
                requested.push(obstacle.aspect.clone());
            }
        }
    }
    Ok((requested, obstacles))
}

async fn dispatch_plan(keeper: &Keeper, view: &mut View, state: &State, plan: DispatchPlan<'_>) -> Result<bool> {
    let DispatchPlan { obstacles, requested, data, forge, result, round, record } = plan;
    let (plan, refused) = reviews::Round::for_aspects(
        &view.set,
        data.board,
        data.directory,
        data.task,
        Some(data.head.to_owned()),
        Some(forge),
        Some(requested),
    );
    obstacles.extend(refused);
    let Some(next) = reviews::automatic(&view.set, data.board, data.task, &plan, (result, round, requested)) else {
        return Ok(false);
    };
    if changed_since(keeper, state, view.upto, record.board_cursor, &data.task.id, record.assessment.key.as_ref())
        .await?
    {
        return Ok(true);
    }
    let aspect = match &next.change {
        ants_proto::TaskChange::Created { draft } => draft.review.as_ref().map(|of| of.aspect.clone()),
        _ => view.set.get(&next.task).and_then(|task| task.review.as_ref()).map(|of| of.aspect.clone()),
    };
    match keeper.append_review(view, next, None).await? {
        Ok(()) => Ok(true),
        Err(reason) => {
            if let Some(aspect) = aspect {
                obstacles.insert(aspect, reason.to_string());
            }
            Ok(false)
        }
    }
}

struct ObstacleInputs<'a> {
    board: &'a Board,
    directory: &'a TeamDirectory,
    task: &'a Task,
    pull: &'a ForgePull,
    head: &'a str,
}

fn persist_obstacles(
    inputs: &mut BTreeMap<String, DispatchObstacle>,
    obstacles: &BTreeMap<String, String>,
    record: &Record,
    data: &ObstacleInputs<'_>,
    view: &View,
) -> Result<()> {
    for (aspect, reason) in obstacles {
        let signature = dispatch_inputs(data, view, aspect)?;
        let previous = record.dispatch_obstacles.get(aspect);
        if previous.is_none_or(|old| old.inputs != signature || old.reason != *reason) {
            tracing::warn!(task = %data.task.id, aspect, %reason, "a missing review cannot be dispatched");
        }
        inputs.insert(aspect.clone(), DispatchObstacle { reason: reason.clone(), inputs: signature });
    }
    Ok(())
}

fn remedies(record: &mut Record) {
    for missing in &mut record.assessment.missing {
        missing.remedy = record.dispatch_obstacles.get(&missing.aspect).map(|obstacle| obstacle.reason.clone());
    }
}

fn dispatch_inputs(data: &ObstacleInputs<'_>, view: &View, aspect: &str) -> Result<String> {
    let ObstacleInputs { board, directory, task, pull, head } = data;
    let children = view
        .set
        .tasks()
        .filter(|child| child.id.parent().as_ref() == Some(&task.id) && child.kind == TaskKind::Review)
        .map(|child| (&child.id, child.state, &child.assignee, &child.review))
        .collect::<Vec<_>>();
    let input = serde_json::to_vec(&(
        aspect,
        &board.reviews,
        directory,
        task.attempt.as_ref().map_or(&task.created_by, |attempt| &attempt.ant),
        &pull.author_member,
        &pull.last_pusher,
        head,
        children,
    ))?;
    let digest = ring::digest::digest(&ring::digest::SHA256, &input);
    Ok(digest.as_ref().iter().map(|byte| format!("{byte:02x}")).collect())
}

fn finalized(
    record: &Record,
    id: &TaskId,
    view: &View,
    state: &State,
    boards: &BTreeMap<BoardPrefix, u64>,
    children: &BTreeMap<TaskId, Vec<Task>>,
) -> bool {
    let Some(task) = view.set.get(id) else { return false };
    record.ended
        && record.assessment.disposition != Disposition::Unknown
        && record.timer_evidence.is_empty()
        && record.receipts.is_empty()
        && !task.state.is_closed()
        && task.unlanded_result().is_some()
        && record.task_revision == view.last(id)
        && boards.get(&id.board()) == Some(&record.board_revision)
        && record.result.as_deref() == super::latest(task)
        && record.policy_revision == view.policy().policy_seq(task)
        && (record.assessment.disposition != Disposition::Held
            || state.active().is_none_or(|(_, meta)| {
                let coverage = record
                    .assessment
                    .key
                    .as_ref()
                    .filter(|k| k.account != meta.account)
                    .and(meta.boards_covered)
                    .map_or(meta.covered, |boards| meta.covered.min(boards));
                record.watermark == Some(coverage)
            }))
        && record
            .assessment
            .key
            .as_ref()
            .is_some_and(|key| record.forge_revision == state.pull_revision(&key.account, &key.repo, key.number))
        && children
            .get(id)
            .map_or_default(Vec::as_slice)
            .iter()
            .all(|child| record.child_revisions.get(&child.id) == Some(&view.last(&child.id)))
        && record.child_revisions.len() == children.get(id).map_or(0, Vec::len)
}

fn children(view: &View) -> BTreeMap<TaskId, Vec<ants_proto::Task>> {
    let mut children: BTreeMap<TaskId, Vec<ants_proto::Task>> = BTreeMap::new();
    for child in view.set.tasks().filter(|t| t.kind == TaskKind::Review) {
        if let Some(parent) = child.id.parent() {
            children.entry(parent).or_default().push(child.clone());
        }
    }
    children
}

struct Bounds<'a> {
    task: u64,
    board: u64,
    board_from: u64,
    board_last: u64,
    boards: &'a mut BTreeMap<BoardPrefix, BoardHistory>,
    children: &'a mut BTreeMap<TaskId, Vec<ants_proto::Task>>,
    history: &'a [Entry],
    stored: Option<Record>,
}

async fn reconcile_task(
    keeper: &Keeper,
    kv: &DirectKv,
    view: &View,
    state: &State,
    pass: (DateTime<Utc>, &str),
    id: &TaskId,
    bounds: Bounds<'_>,
) -> Result<bool> {
    let (now, session) = pass;
    let stores = &keeper.stores;
    let (task_bound, board_bound) = (bounds.task, bounds.board);
    let (boards, children) = (bounds.boards, bounds.children);
    let id = id.clone();
    let key = record_key(&id);
    let (latest_record, rev) = read(kv, &key).await?;
    #[cfg(test)]
    if bounds.stored.is_some()
        && keeper.first_review_rival.swap(false, std::sync::atomic::Ordering::SeqCst)
        && let Lookup::Value(value) = kv.lookup(&key).await?
    {
        assert!(kv.update(&key, value, rev).await?);
    }
    let mut record = latest_record.or(bounds.stored);
    if record.is_none() {
        let Some(initial) =
            initial(&stores.boards, view, state, &id, (bounds.board_from, board_bound), boards, now).await?
        else {
            return Ok(false);
        };
        record = Some(initial);
    }
    let Some(mut record) = record else { return Ok(false) };
    normalize_key(&mut record, state);
    if record.session.as_deref() != Some(session) {
        record.last_sample = None;
        record.last_server = None;
        record.session = Some(session.to_owned());
    }
    let board = id.board();
    if board_changes(&stores.boards, &board, bounds.board_from, board_bound, boards)
        .await?
        .iter()
        .any(|(seq, _, board)| *seq > record.board_cursor && board.paused.is_some())
    {
        end(&mut record, "board_paused");
    }
    let history = board_snapshot(&stores.boards, &board, bounds.board_from, board_bound, boards).await?;
    let board_history = board_changes(&stores.boards, &board, bounds.board_from, board_bound, boards).await?;
    let replay = Replay {
        kv: &stores.tasks,
        id: &id,
        entries: bounds.history,
        state,
        boards: &stores.boards,
        board_history,
        board: history.as_ref(),
    };
    task_history(&replay, &mut record, view).await?;
    let board_revision = board_changes(&stores.boards, &board, bounds.board_from, board_bound, boards)
        .await?
        .last()
        .map_or(0, |(seq, _, _)| *seq);
    let task = view.set.get(&id);
    let url = task.and_then(super::latest);
    refresh_link(&stores.tasks, &mut record, &id, url, bounds.history, state).await?;
    let link_time = record.linked_at;
    let children = children.get(&id).map_or_default(Vec::as_slice);
    if let Some(task) = task {
        let next = assess(&Inputs {
            task,
            board: history.as_ref(),
            policy: &view.policy(),
            children,
            state,
            now,
            linked_at: link_time,
        });
        if record.episode.is_some() && record.assessment.source.as_deref() != next.source.as_deref() {
            record.last_sample = None;
            record.last_server = None;
        }
        apply(&mut record, next, now, state.active().map(|(s, _)| s));
        remedies(&mut record);
        record.task_revision = view.last(&id);
        record.child_revisions = children.iter().map(|c| (c.id.clone(), view.last(&c.id))).collect();
    } else if record.episode.is_some() {
        end(&mut record, "task_removed");
    }
    record.board_revision = board_revision.max(bounds.board_last);
    if let Some(task) = task {
        record.policy_revision = view.policy().policy_seq(task);
    }
    finish_record(&mut record, task_bound, board_bound, state);
    #[cfg(test)]
    if keeper.first_review_race.swap(false, std::sync::atomic::Ordering::SeqCst) {
        keeper.first_review_before_commit.notify_one();
        keeper.first_review_continue.notified().await;
    }
    if changed_since(keeper, state, task_bound, board_bound, &id, record.assessment.key.as_ref()).await? {
        return Ok(true);
    }
    Ok(!kv.update(&key, serde_json::to_vec(&record)?, rev).await?)
}

async fn initial(
    kv: &DirectKv,
    view: &View,
    state: &State,
    id: &TaskId,
    (from, to): (u64, u64),
    boards: &mut BTreeMap<BoardPrefix, BoardHistory>,
    now: DateTime<Utc>,
) -> Result<Option<Record>> {
    let Some(task) = view.set.get(id) else { return Ok(None) };
    let history = board_snapshot(kv, &id.board(), from, to, boards).await?;
    let next = assess(&Inputs {
        task,
        board: history.as_ref(),
        policy: &view.policy(),
        children: &[],
        state,
        now,
        linked_at: None,
    });
    if next.disposition == Disposition::Ended {
        return Ok(None);
    }
    Ok(Some(Record::new(next, view.upto, to)))
}

async fn refresh_link(
    kv: &DirectKv,
    record: &mut Record,
    id: &TaskId,
    url: Option<&str>,
    history: &[Entry],
    state: &State,
) -> Result<()> {
    if let Some(url) = url {
        if record.result.as_deref().is_none_or(|old| !same_result(old, url, state)) || record.linked_at.is_none() || {
            let mut changed = false;
            for entry in history {
                if let Entry::Put { seq, key, value, .. } = entry
                    && *seq > record.task_cursor
                    && key == &id.key()
                {
                    changed |= if value.is_some() {
                        latest(&read_record(&KeyMessage { seq: *seq, key: key.clone(), value: value.clone() })?.task)
                            .is_none_or(|old| !same_result(old, url, state))
                    } else {
                        true
                    };
                }
            }
            changed
        } {
            record.linked_at = linked_at(kv, id, Some(url), state).await?;
        }
    } else {
        record.linked_at = None;
    }
    record.result = url.map(str::to_owned);
    Ok(())
}

fn finish_record(record: &mut Record, task_bound: u64, board_bound: u64, state: &State) {
    record.task_cursor = task_bound;
    record.board_cursor = board_bound;
    if let Some(key) = &record.assessment.key {
        record.forge_revision = state.pull_revision(&key.account, &key.repo, key.number);
    }
    record.aliases_revision = state.alias_revision();
    record.watermark = record.assessment.covered_at;
}

async fn changed_since(
    keeper: &Keeper,
    state: &State,
    tasks: u64,
    boards: u64,
    id: &TaskId,
    key: Option<&Key>,
) -> Result<bool> {
    let stores = &keeper.stores;
    if stores.boards.lookup_last(id.board().as_str()).await?.1 > boards
        || relevant_task_change(&stores.tasks, tasks, id).await?
    {
        return Ok(true);
    }
    let forge = stores.tasks.exact_bucket(FORGE_STATE_BUCKET).await?;
    if !forge.entries_after("meta.*", state.revision()).await?.is_empty()
        || !forge.entries_after("rename.*", state.revision()).await?.is_empty()
    {
        return Ok(true);
    }
    if let Some(key) = key {
        let pull = format!("pull.{}.{}.{}", key.account, key.repo, key.number);
        return Ok(forge.lookup_last(&pull).await?.1 > state.pull_revision(&key.account, &key.repo, key.number));
    }
    Ok(false)
}

pub(in crate::tasks::keeper) async fn relevant_task_change(kv: &DirectKv, tasks: u64, id: &TaskId) -> Result<bool> {
    for entry in kv.entries_after(">", tasks).await? {
        if let Entry::Put { key, .. } = entry
            && (key == FOCUS_KEY
                || key == id.key()
                || is_milestone_key(&key)
                || TaskId::from_key(&key).is_ok_and(|task| task.parent().as_ref() == Some(id)))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn linked_at(kv: &DirectKv, id: &TaskId, url: Option<&str>, state: &State) -> Result<Option<DateTime<Utc>>> {
    let Some(url) = url else { return Ok(None) };
    let mut since = None;
    for entry in kv.entries_after(&id.key(), 0).await? {
        if let Entry::Put { seq, key, value, at } = entry {
            let held = read_record(&KeyMessage { seq, key, value })
                .is_ok_and(|r| latest(&r.task).is_some_and(|held| same_result(held, url, state)));
            if held {
                since.get_or_insert(DateTime::<Utc>::from(at));
            } else {
                since = None;
            }
        }
    }
    Ok(since)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_review_projection_is_strict_and_keeps_held_unknown_and_resolution_separate() {
        let now = "2026-12-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        for number in [435, 443] {
            let id: TaskId = "sq-one".parse().unwrap();
            let key = Key {
                task: id.clone(),
                origin: "https://hub.example".into(),
                account: "quang".into(),
                repo: "ants".into(),
                number,
                head: Some("abcdef1234567890abcdef1234567890abcdef12".into()),
            };
            let mut next = assessment(Some(key), Disposition::Gap, "missing_aspects");
            next.source = Some("s1".into());
            next.covered_at = Some(now);
            let mut record = Record::new(next.clone(), 0, 0);
            apply(&mut record, next.clone(), now, Some("s1"));
            for duration in [599_000_000_000, REVIEW_BLOCKER_AFTER_NS - 1, REVIEW_BLOCKER_AFTER_NS] {
                record.duration = duration;
                assert!(project(&id, &record).is_none());
            }
            record.duration = REVIEW_BLOCKER_AFTER_NS + 1;
            let found = project(&id, &record).unwrap();
            assert_eq!(found.status, ReviewBlockerStatus::Gap);
            assert_eq!(found.episode, record.episode.clone());
            assert_eq!(found.head, record.assessment.key.as_ref().unwrap().head);
            assert!(found.pull_request.ends_with(&format!("#{number}")));
            record.assessment.missing.push(super::super::Obstacle {
                aspect: "code".into(),
                reason: "no_current_review".into(),
                child: None,
                remedy: Some("reopen the failed review".into()),
            });
            let failed = project(&id, &record).unwrap();
            assert!(failed.cause.contains("reopen the failed review"));
            assert_eq!(failed.next_safe_action, "reopen the failed review");
            next.disposition = Disposition::Unknown;
            next.reason = "forge_stale".into();
            apply(&mut record, next.clone(), now, Some("s1"));
            assert_eq!(project(&id, &record).unwrap().status, ReviewBlockerStatus::Unknown);
            next.disposition = Disposition::Held;
            next.reason = "draft".into();
            apply(&mut record, next.clone(), now, Some("s1"));
            assert_eq!(project(&id, &record).unwrap().status, ReviewBlockerStatus::Held);
            next.disposition = Disposition::Ended;
            next.reason = "approved".into();
            apply(&mut record, next, now, Some("s1"));
            assert_eq!(project(&id, &record).unwrap().status, ReviewBlockerStatus::Resolved);
        }
    }

    #[test]
    fn a_proven_rename_normalizes_both_result_identities_without_changing_unrelated_pulls() {
        let mut state = State::default();
        let now = "2026-12-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let meta = serde_json::json!({"base_url":"https://hub.example","covered":now,"account":"quang"});
        state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now);
        let rename = serde_json::json!({"source":"s1","old":"old","new":"quang"});
        state.take("rename.old", Some(&serde_json::to_vec(&rename).unwrap()), now);
        let old = "https://hub.example/old/ants#443";
        let new = "https://hub.example/quang/ants#443";
        assert!(same_result(old, new, &state));
        assert!(same_result(new, old, &state));
        assert!(!same_result(old, "https://hub.example/quang/ants#444", &state));
        assert!(!same_result(old, "https://hub.example/another/ants#443", &state));
    }

    #[test]
    fn repeated_watermarks_accumulate_verified_coverage_but_unknown_resets_it() {
        let start = "2026-12-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let key = Key {
            task: "sq-one".parse().unwrap(),
            origin: "https://hub.example".into(),
            account: "quang".into(),
            repo: "ants".into(),
            number: 435,
            head: Some("abcdef1234567890abcdef1234567890abcdef12".into()),
        };
        let mut next = super::super::assessment(Some(key.clone()), Disposition::Gap, "missing");
        next.source = Some("s1".into());
        next.covered_at = Some(start);
        let mut record = Record::new(next.clone(), 0, 0);
        apply(&mut record, next.clone(), start, Some("s1"));
        apply(&mut record, next.clone(), start + chrono::TimeDelta::seconds(60), Some("s1"));
        assert_eq!(record.duration, 0);
        let later = start + chrono::TimeDelta::seconds(60);
        next.covered_at = Some(later);
        apply(&mut record, next.clone(), later, Some("s1"));
        assert_eq!(record.duration, 60_000_000_000);
        let mut unknown = super::super::assessment(Some(key), Disposition::Unknown, "forge_stale");
        unknown.source = Some("s1".into());
        apply(&mut record, unknown, later, Some("s1"));
        assert!(record.last_sample.is_none());
        assert_eq!(record.duration, 60_000_000_000);
        next.covered_at = Some(later + chrono::TimeDelta::seconds(1));
        apply(&mut record, next.clone(), later + chrono::TimeDelta::seconds(1), Some("s1"));
        assert_eq!(record.duration, 60_000_000_000);
        next.covered_at = Some(later + chrono::TimeDelta::seconds(2));
        apply(&mut record, next, later + chrono::TimeDelta::seconds(2), Some("s1"));
        assert_eq!(record.duration, 61_000_000_000);
    }

    #[test]
    fn a_freshness_gap_breaks_the_baseline_without_losing_verified_duration() {
        let start = "2026-12-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let key = Key {
            task: "sq-one".parse().unwrap(),
            origin: "https://hub.example".into(),
            account: "quang".into(),
            repo: "ants".into(),
            number: 435,
            head: Some("abcdef1234567890abcdef1234567890abcdef12".into()),
        };
        let mut next = super::super::assessment(Some(key), Disposition::Gap, "missing");
        next.source = Some("s1".into());
        next.covered_at = Some(start);
        let mut record = Record::new(next.clone(), 0, 0);
        apply(&mut record, next.clone(), start, Some("s1"));
        let before = start + chrono::TimeDelta::seconds(60);
        next.covered_at = Some(before);
        apply(&mut record, next.clone(), before, Some("s1"));
        assert_eq!(record.duration, 60_000_000_000);
        let recovered = before + chrono::TimeDelta::seconds(601);
        next.covered_at = Some(recovered);
        apply(&mut record, next.clone(), recovered, Some("s1"));
        assert_eq!(record.duration, 60_000_000_000);
        next.covered_at = Some(recovered + chrono::TimeDelta::seconds(1));
        apply(&mut record, next, recovered + chrono::TimeDelta::seconds(1), Some("s1"));
        assert_eq!(record.duration, 61_000_000_000);
    }

    #[test]
    fn an_unverified_head_keeps_the_episode_and_receipts_but_a_fresh_push_ends_it() {
        let start = "2026-12-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let mut key = Key {
            task: "sq-one".parse().unwrap(),
            origin: "https://hub.example".into(),
            account: "quang".into(),
            repo: "ants".into(),
            number: 435,
            head: Some("abcdef1234567890abcdef1234567890abcdef12".into()),
        };
        let mut next = super::super::assessment(Some(key.clone()), Disposition::Gap, "missing");
        next.source = Some("s1".into());
        next.covered_at = Some(start);
        let mut record = Record::new(next.clone(), 0, 0);
        apply(&mut record, next.clone(), start, Some("s1"));
        let id = record.episode.clone().unwrap();
        record.receipts.insert("timer".into(), "receipt".into());
        next.covered_at = Some(start + chrono::TimeDelta::seconds(1));
        apply(&mut record, next.clone(), start + chrono::TimeDelta::seconds(1), Some("s1"));
        assert_eq!(record.duration, 1_000_000_000);
        key.head = Some("fedcba9876543210fedcba9876543210fedcba98".into());
        for reason in ["forge_stale", "coverage_stale"] {
            let mut stale = super::super::assessment(Some(key.clone()), Disposition::Unknown, reason);
            stale.source = Some("s1".into());
            apply(&mut record, stale, start + chrono::TimeDelta::seconds(2), Some("s1"));
            assert_eq!(record.episode.as_deref(), Some(id.as_str()));
            assert_eq!(record.assessment.key.as_ref().unwrap().head, next.key.as_ref().unwrap().head);
            assert_eq!(record.receipts["timer"], "receipt");
        }
        apply(&mut record, next, start + chrono::TimeDelta::seconds(3), Some("s1"));
        assert_eq!(record.duration, 1_000_000_000);
        let mut fresh =
            super::super::assessment(Some(key), Disposition::Unknown, "review_status_missing_or_wrong_head");
        fresh.source = Some("s1".into());
        fresh.covered_at = Some(start + chrono::TimeDelta::seconds(4));
        apply(&mut record, fresh, start + chrono::TimeDelta::seconds(4), Some("s1"));
        assert_eq!(record.ended_episodes[0].id, id);
        assert_eq!(record.ended_episodes[0].reason, "push");
        assert_eq!(record.ended_episodes[0].receipts["timer"], "receipt");
    }
}
