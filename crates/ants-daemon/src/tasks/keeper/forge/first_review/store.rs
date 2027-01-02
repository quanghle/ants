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
use futures::StreamExt as _;
use serde::{Deserialize, Serialize};

use super::super::state::{FRESH, State};
use super::{Assessment, Disposition, Inputs, Key, aspects, assess, assessment, latest};
use crate::records::direct_kv::{DirectKv, Entry, Lookup};
use crate::tasks::keeper::Keeper;
use crate::tasks::reviews::{self, ReviewHead};
use crate::tasks::view::View;

/// Cold records are independent; bound their concurrent store reads without serializing the whole pass.
const INITIAL_RECONCILES: usize = 4;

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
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
    #[serde(default)]
    pub unasked: Option<Unasked>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Unasked {
    pub episode: String,
    pub url: String,
    pub head: String,
    pub since: DateTime<Utc>,
    #[serde(default)]
    pub reviewer_since: Option<DateTime<Utc>>,
    #[serde(default)]
    pub duration: u64,
    #[serde(default)]
    pub last_sample: Option<DateTime<Utc>>,
    #[serde(default)]
    pub last_server: Option<DateTime<Utc>>,
    pub gaps: Vec<ants_proto::ReviewGap>,
    pub receipts: BTreeMap<String, String>,
    pub digests: BTreeMap<String, ants_proto::ReviewBlockerDigest>,
}

fn unasked_reviewer(gaps: &[ants_proto::ReviewGap]) -> bool {
    gaps.iter()
        .any(|gap| matches!(gap, ants_proto::ReviewGap::Reviewer { reason, .. } if !reason.starts_with("unknown:")))
}

fn unasked_elapsed(unasked: &Unasked, now: DateTime<Utc>) -> (bool, u64) {
    let reviewer = unasked_reviewer(&unasked.gaps) || unasked.reviewer_since.is_some();
    let elapsed = if reviewer {
        u64::try_from((now - unasked.reviewer_since.unwrap_or(unasked.since)).to_std().unwrap_or_default().as_nanos())
            .unwrap_or(u64::MAX)
    } else {
        unasked.duration
    };
    (reviewer, elapsed)
}

fn unasked_change(old: &mut Unasked, gaps: Vec<ants_proto::ReviewGap>, now: DateTime<Utc>) {
    let before = unasked_reviewer(&old.gaps);
    let after = unasked_reviewer(&gaps);
    if before && !after && old.reviewer_since.is_none() {
        old.reviewer_since = Some(old.since);
    } else if !before && after && old.reviewer_since.is_none() {
        old.reviewer_since = Some(now);
    }
    old.gaps = gaps;
}

fn unasked_sample(unasked: &mut Unasked, state: &State, now: DateTime<Utc>) {
    if unasked_reviewer(&unasked.gaps) || unasked.reviewer_since.is_some() {
        return;
    }
    let Some((source, meta)) = state.active() else { return };
    let Some(target) = super::super::canonical::linked_pull(&unasked.url, &meta.base_url) else { return };
    let Some(pull) = state.pull(&target.account, &target.repo, target.number) else { return };
    let Some(coverage) = state.fresh(now, &target.account) else {
        unasked.last_sample = None;
        unasked.last_server = None;
        return;
    };
    if pull.source != source || !pull.head.eq_ignore_ascii_case(&unasked.head) {
        unasked.last_sample = None;
        unasked.last_server = None;
        return;
    }
    if let (Some(last), Some(server)) = (unasked.last_sample, unasked.last_server)
        && let (Some(covered), Some(wall)) = (elapsed(last, coverage), elapsed(server, now))
    {
        if u128::from(covered) < super::super::state::FRESH.to_std().unwrap().as_nanos()
            && u128::from(wall) < super::super::state::FRESH.to_std().unwrap().as_nanos()
        {
            unasked.duration = unasked.duration.saturating_add(covered.min(wall));
        } else {
            unasked.last_sample = None;
            unasked.last_server = None;
        }
    }
    if unasked.last_sample != Some(coverage) {
        unasked.last_sample = Some(coverage);
        unasked.last_server = Some(now);
    }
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
            origin: None,
            policy_revision: 0,
            watermark: None,
            linked_at: None,
            result: None,
            timer_evidence: BTreeMap::new(),
            receipts: BTreeMap::new(),
            digests: BTreeMap::new(),
            ended_episodes: Vec::new(),
            dispatch_obstacles: BTreeMap::new(),
            unasked: None,
        }
    }
}

pub(in crate::tasks::keeper) async fn note_unasked(
    stores: &crate::tasks::Stores,
    task: &TaskId,
    url: &str,
    head: &str,
    gaps: Vec<ants_proto::ReviewGap>,
) -> Result<()> {
    note_unasked_from(stores, task, url, head, gaps, None).await
}

pub(in crate::tasks::keeper) async fn note_unasked_from(
    stores: &crate::tasks::Stores,
    task: &TaskId,
    url: &str,
    head: &str,
    gaps: Vec<ants_proto::ReviewGap>,
    since: Option<u64>,
) -> Result<()> {
    let kv = stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let key = record_key(task);
    for _ in 0..crate::tasks::keeper::TRIES {
        let (stored, rev) = if gaps.is_empty() {
            match kv.lookup_last(&key).await? {
                (Lookup::NoBucket, _) => return Ok(()),
                (Lookup::NoValue, rev) => (None, rev),
                (Lookup::Value(bytes), rev) => (Some(decode(&bytes)?), rev),
            }
        } else {
            read(&kv, &key).await?
        };
        if let Some(since) = since
            && relevant_task_change(&stores.tasks, since, task).await?
        {
            return Ok(());
        }
        let episode = format!("unasked:{task}:{url}:{head}");
        if gaps.is_empty() {
            let Some(mut record) = stored else { return Ok(()) };
            if record.unasked.as_ref().is_none_or(|old| old.episode != episode) {
                return Ok(());
            }
            record.unasked = None;
            if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
                return Ok(());
            }
            continue;
        }
        let mut record =
            stored.unwrap_or_else(|| Record::new(assessment(None, Disposition::Unknown, "evidence_unknown"), 0, 0));
        if let Some(old) = &mut record.unasked
            && old.episode == episode
        {
            if old.gaps == gaps {
                return Ok(());
            }
            unasked_change(old, gaps.clone(), stores.server_now().await?);
        } else {
            record.unasked = Some(Unasked {
                episode,
                url: url.to_owned(),
                head: head.to_owned(),
                since: stores.server_now().await?,
                reviewer_since: None,
                duration: 0,
                last_sample: None,
                last_server: None,
                gaps: gaps.clone(),
                receipts: BTreeMap::new(),
                digests: BTreeMap::new(),
            });
        }
        if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
            return Ok(());
        }
    }
    anyhow::bail!("unasked reviewer report kept changing")
}

pub(in crate::tasks::keeper::forge) async fn unasked_pass(keeper: &Keeper, view: &View, state: &State) -> Result<bool> {
    let kv = keeper.stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
    let mut entries = Vec::new();
    let mut raced = false;
    kv.scan("first_review.>", |key, value| {
        if let (Some(id), Ok(record)) =
            (key.strip_prefix("first_review.").and_then(|key| TaskId::from_key(key).ok()), decode(value))
            && record.unasked.is_some()
        {
            entries.push(id);
        }
    })
    .await?;
    for id in entries {
        let key = record_key(&id);
        for _ in 0..crate::tasks::keeper::TRIES {
            let (Some(mut record), rev) = read(&kv, &key).await? else { break };
            if relevant_task_change(&keeper.stores.tasks, view.upto, &id).await? {
                raced = true;
                break;
            }
            let Some(old) = record.unasked.as_ref() else { break };
            let Some(task) = view.set.get(&id) else {
                record.unasked = None;
                if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
                    break;
                }
                continue;
            };
            let target = super::super::review_target(&keeper.stores.tasks, task).await?;
            if target.as_deref().is_none_or(|url| !ants_proto::same_review_pull(url, &old.url)) {
                let moved = unasked_moved(keeper, task, old, target.as_deref()).await?;
                record.unasked = moved;
            } else if let Some((account, members)) =
                super::super::standing(&keeper.stores.tasks, &old.url, &old.head).await?
            {
                let gaps = unasked_gaps(keeper, view, task, old, &account, &members).await?;
                if gaps.is_empty() {
                    record.unasked = None;
                } else if let Some(unasked) = &mut record.unasked {
                    unasked_change(unasked, gaps, keeper.stores.server_now().await?);
                    unasked_sample(unasked, state, keeper.stores.server_now().await?);
                }
            } else {
                let target =
                    state.active().and_then(|(_, meta)| super::super::canonical::linked_pull(&old.url, &meta.base_url));
                let now = keeper.stores.server_now().await?;
                if let Some(target) = target
                    && state.fresh(now, &target.account).is_some()
                    && state.pull(&target.account, &target.repo, target.number).is_some_and(|p| {
                        !p.head.eq_ignore_ascii_case(&old.head) || p.state != ants_proto::forge::ForgePullState::Open
                    })
                {
                    record.unasked = None;
                }
            }
            if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
                break;
            }
            raced = true;
        }
    }
    Ok(raced)
}

async fn unasked_gaps(
    keeper: &Keeper,
    view: &View,
    task: &Task,
    old: &Unasked,
    account: &str,
    members: &[reviews::Standing],
) -> Result<Vec<ants_proto::ReviewGap>> {
    let mut gaps = Vec::new();
    let reported = old.gaps.iter().chain(task.wait.as_ref().filter(|w| w.is_armed()).into_iter().flat_map(|w| &w.gaps));
    for gap in reported {
        match gap {
            ants_proto::ReviewGap::Reviewer { reviewer, reason } => {
                if reason.starts_with("unknown:") {
                    continue;
                }
                if members.iter().any(|m| m.member == *reviewer && m.known)
                    && !task.wait.as_ref().is_some_and(|w| w.is_armed() && w.standing.contains(reviewer))
                    && !reviews::standing_open(&view.set, task, reviewer, &old.url, &old.head)
                {
                    let local = reviews::standing_local(reviewer, Some(account));
                    let disabled = if let Some(local) = &local {
                        keeper.disabled_members(std::slice::from_ref(local)).await?
                    } else {
                        BTreeSet::new()
                    };
                    if let Some(reason) =
                        keeper.standing_gap(task, reviewer, local.as_ref(), &disabled, Some(&old.url)).await?
                        && !gaps
                            .iter()
                            .any(|g| matches!(g, ants_proto::ReviewGap::Reviewer { reviewer: r, .. } if r == reviewer))
                    {
                        gaps.push(ants_proto::ReviewGap::Reviewer { reviewer: reviewer.clone(), reason });
                    }
                }
            }
            ants_proto::ReviewGap::Aspect { aspect, reason } => {
                if let Some(gap) = unasked_aspect(keeper, view, task, &old.url, &old.head, aspect, reason).await?
                    && !gaps.iter().any(|g| matches!(g, ants_proto::ReviewGap::Aspect { aspect: a, .. } if a == aspect))
                {
                    gaps.push(gap);
                }
            }
        }
    }
    Ok(gaps)
}

pub(in crate::tasks::keeper) async fn unasked_aspect(
    keeper: &Keeper,
    view: &View,
    task: &Task,
    url: &str,
    head: &str,
    aspect: &str,
    reason: &str,
) -> Result<Option<ants_proto::ReviewGap>> {
    let Some(board) = keeper.stores.board(&task.id.board()).await? else { return Ok(None) };
    let Some(index) = board.reviews.iter().position(|rule| rule.aspect == aspect) else { return Ok(None) };
    let keep = || Some(ants_proto::ReviewGap::Aspect { aspect: aspect.to_owned(), reason: reason.to_owned() });
    let Some((changes, forge)) = super::super::aspect_evidence(&keeper.stores.tasks, url, head).await? else {
        return Ok(keep());
    };
    if !changes {
        return Ok(None);
    }
    let directory = keeper.directory().await?;
    let disabled = keeper.disabled_reviewers(view, &board, &directory, task).await?;
    let (round, obstacles) = reviews::Round::planned(
        &view.set,
        &board,
        task,
        Some(head.to_owned()),
        Some(&forge),
        Some(&[aspect.to_owned()]),
        &reviews::Reviewers::new(&directory, &disabled),
    );
    let reason = obstacles
        .get(aspect)
        .cloned()
        .or_else(|| round.assignees().get(index).is_some_and(Option::is_none).then(|| reason.to_owned()));
    Ok(reason.map(|reason| ants_proto::ReviewGap::Aspect { aspect: aspect.to_owned(), reason }))
}

async fn unasked_moved(keeper: &Keeper, task: &Task, old: &Unasked, target: Option<&str>) -> Result<Option<Unasked>> {
    let mut gaps =
        old.gaps.iter().filter(|gap| matches!(gap, ants_proto::ReviewGap::Aspect { .. })).cloned().collect::<Vec<_>>();
    let Some(url) = target else { return Ok(None) };
    let Ok(Ok(Some(head))) =
        super::super::review_head(&keeper.stores.tasks, url, None, super::super::ReviewRead::FollowUp, Some(&task.id))
            .await
    else {
        return Ok(None);
    };
    if let Some((account, members)) = super::super::standing(&keeper.stores.tasks, url, &head.head).await? {
        for member in members.iter().filter(|member| member.known) {
            let local = reviews::standing_local(&member.member, Some(&account));
            let disabled = if let Some(local) = &local {
                keeper.disabled_members(std::slice::from_ref(local)).await?
            } else {
                BTreeSet::new()
            };
            if let Some(reason) =
                keeper.standing_gap(task, &member.member, local.as_ref(), &disabled, Some(url)).await?
            {
                gaps.push(ants_proto::ReviewGap::Reviewer { reviewer: member.member.clone(), reason });
            }
        }
    }
    if gaps.is_empty() {
        return Ok(None);
    }
    Ok(Some(Unasked {
        episode: format!("unasked:{}:{url}:{}", task.id, head.head),
        url: url.to_owned(),
        head: head.head,
        since: keeper.stores.server_now().await?,
        reviewer_since: None,
        duration: 0,
        last_sample: None,
        last_server: None,
        gaps,
        receipts: BTreeMap::new(),
        digests: BTreeMap::new(),
    }))
}

fn unasked_project(id: &TaskId, unasked: &Unasked, now: DateTime<Utc>) -> Option<ReviewBlocker> {
    let (reviewer, elapsed) = unasked_elapsed(unasked, now);
    if !reviewer && elapsed <= REVIEW_BLOCKER_AFTER_NS {
        return None;
    }
    let mut cause = Vec::new();
    let mut action = Vec::new();
    for gap in &unasked.gaps {
        match gap {
            ants_proto::ReviewGap::Aspect { aspect, reason } => {
                cause.push(format!("{aspect}: {reason}"));
                action.push(format!("{aspect}: {reason}"));
            }
            ants_proto::ReviewGap::Reviewer { reviewer, reason } => {
                cause.push(format!("{reviewer}: {reason}"));
                action.push(format!("{reviewer}: {reason}"));
            }
        }
    }
    Some(ReviewBlocker {
        task: id.clone(),
        episode: Some(unasked.episode.clone()),
        pull_request: unasked.url.clone(),
        head: Some(unasked.head.clone()),
        verified_nanos: elapsed,
        status: if reviewer || elapsed > REVIEW_BLOCKER_AFTER_NS {
            ReviewBlockerStatus::Gap
        } else {
            ReviewBlockerStatus::Unknown
        },
        cause_code: "reviewer_unavailable".to_owned(),
        cause: cause.join("; "),
        next_safe_action: action.join("; "),
    })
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
        if let Some(unasked) = &mut record.unasked
            && unasked.episode == episode
        {
            let now = keeper.stores.server_now().await?;
            let (reviewer, elapsed) = unasked_elapsed(unasked, now);
            if (reviewer && crate::tasks::leads::reviewer_tier(elapsed, escalate_after) < tier)
                || (!reviewer
                    && (elapsed <= REVIEW_BLOCKER_AFTER_NS
                        || crate::tasks::leads::review_tier(elapsed, escalate_after) < tier))
            {
                return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None });
            }
            if unasked.receipts.contains_key(&receipt) {
                return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed {
                    claimed: !claim,
                    digest: unasked.digests.get(&receipt).cloned(),
                });
            }
            if !claim {
                return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed { claimed: false, digest: None });
            }
            unasked.receipts.insert(receipt.clone(), episode.to_owned());
            if let Some(digest) = digest {
                unasked.digests.insert(receipt, digest.clone());
            }
            if kv.update(&key, serde_json::to_vec(&record)?, rev).await? {
                return Ok(ants_proto::TaskOutcome::ReviewBlockerAlertClaimed {
                    claimed: true,
                    digest: digest.cloned(),
                });
            }
            continue;
        }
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
    let now = stores.server_now().await?;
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
        if let Some(unasked) = &record.unasked
            && let Some(blocker) = unasked_project(&id, unasked, now)
        {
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
    let children = children(view);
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
    let mut initial = Vec::new();
    let tracked_changed = records.iter().any(|(id, record)| !record.ended && record.task_revision != view.last(id));
    for id in ids {
        if let Some(record) = records.get(&id)
            && (finalized(record, &id, view, state, &board_latest, &children)
                || (unchanged(record, &id, view, state, (now, session), &board_latest, &children)
                    && !race_requested(keeper)))
        {
            if tracked_changed && !record.ended && record.task_cursor < task_bound {
                raced |= advance_cursor(&kv, &id, record, task_bound).await?;
            }
            continue;
        }
        let board_cursor = board_from.get(&id.board()).copied().unwrap_or(board_bound);
        let board_last = board_latest.get(&id.board()).copied().unwrap_or_default();
        if !records.contains_key(&id) {
            initial.push((id, board_cursor, board_last));
            continue;
        }
        let bounds = Bounds {
            task: task_bound,
            board: board_bound,
            board_from: board_cursor,
            board_last,
            boards: &mut boards,
            children: &children,
            history: &history,
            stored: records.remove(&id),
        };
        raced |= reconcile_task(keeper, &kv, view, state, (now, session), &id, bounds).await?;
    }
    raced |= reconcile_initial(
        keeper,
        &kv,
        view,
        state,
        (now, session),
        initial,
        Initial { task: task_bound, board: board_bound, boards: &boards, children: &children, history: &history },
    )
    .await?;
    Ok(raced)
}

/// The shared log advanced for another tracked task; keep this cursor current without redoing its assessment.
async fn advance_cursor(kv: &DirectKv, id: &TaskId, record: &Record, bound: u64) -> Result<bool> {
    let key = record_key(id);
    let (latest, revision) = read(kv, &key).await?;
    let Some(mut latest) = latest else { return Ok(true) };
    if latest.task_cursor >= bound {
        return Ok(false);
    }
    if latest.task_revision != record.task_revision || latest.child_revisions != record.child_revisions {
        return Ok(true);
    }
    latest.task_cursor = bound;
    Ok(!kv.update(&key, serde_json::to_vec(&latest)?, revision).await?)
}

fn race_requested(_keeper: &Keeper) -> bool {
    #[cfg(test)]
    return _keeper.first_review_race.load(std::sync::atomic::Ordering::SeqCst);
    #[cfg(not(test))]
    false
}

#[derive(Clone, Copy)]
struct Initial<'a> {
    task: u64,
    board: u64,
    boards: &'a BTreeMap<BoardPrefix, BoardHistory>,
    children: &'a BTreeMap<TaskId, Vec<ants_proto::Task>>,
    history: &'a [Entry],
}

async fn reconcile_initial(
    keeper: &Keeper,
    kv: &DirectKv,
    view: &View,
    state: &State,
    pass: (DateTime<Utc>, &str),
    initial: Vec<(TaskId, u64, u64)>,
    common: Initial<'_>,
) -> Result<bool> {
    let mut raced = false;
    let mut initial = futures::stream::iter(initial)
        .map(|(id, board_from, board_last)| {
            let initial_boards = common.boards.clone();
            async move {
                let mut boards = initial_boards;
                let bounds = Bounds {
                    task: common.task,
                    board: common.board,
                    board_from,
                    board_last,
                    boards: &mut boards,
                    children: common.children,
                    history: common.history,
                    stored: None,
                };
                reconcile_task(keeper, kv, view, state, pass, &id, bounds).await
            }
        })
        .buffer_unordered(INITIAL_RECONCILES);
    while let Some(result) = initial.next().await {
        raced |= result?;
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
    let mut boards = BTreeMap::new();
    let mut disabled = BTreeMap::new();
    let mut directory = None;
    for (id, record) in records {
        let Some(task) = view.set.get(&id).cloned() else { continue };
        let prefix = id.board();
        if !boards.contains_key(&prefix) {
            let board = keeper.stores.board(&prefix).await?;
            let revision = keeper.stores.boards.lookup_last(prefix.as_str()).await?.1;
            boards.insert(prefix.clone(), (board, revision));
        }
        let (Some(board), revision) = &boards[&prefix] else { continue };
        if board.paused.is_some() || view.policy().review_hold(&prefix, Some(&task)).is_some() {
            continue;
        }
        if directory.is_none() {
            directory = Some(keeper.directory().await?);
        }
        let directory = directory.as_ref().expect("dispatch directory");
        let extra = view
            .set
            .children(&id)
            .filter_map(|id| view.set.get(id))
            .filter(|child| child.review.is_some())
            .filter_map(|child| match &child.assignee {
                Some(ants_proto::Assignee::Ant { ant }) => Some(ant.clone()),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let key = (prefix.clone(), extra);
        if !disabled.contains_key(&key) {
            disabled.insert(key.clone(), keeper.disabled_reviewers(view, board, directory, &task).await?);
        }
        let disabled = &disabled[&key];
        let Some(result) = latest(&task) else { continue };
        let Some(assessed) = &record.assessment.key else { continue };
        let Some(head) = assessed.head.as_deref() else { continue };
        let Some(pull) = state.pull(&assessed.account, &assessed.repo, assessed.number) else { continue };
        let data = ObstacleInputs { board, directory, disabled, task: &task, pull, head };
        let mut obstacles_unchanged = !record.assessment.missing.is_empty();
        for missing in &record.assessment.missing {
            let Some(old) = record.dispatch_obstacles.get(&missing.aspect) else {
                obstacles_unchanged = false;
                break;
            };
            if missing.reason != "failed_review" && dispatch_inputs(&data, view, &missing.aspect)? != old.inputs {
                obstacles_unchanged = false;
                break;
            }
        }
        if record.task_revision == view.last(&id)
            && record.board_revision == *revision
            && record.result.as_deref() == Some(result)
            && record.forge_revision == state.pull_revision(&assessed.account, &assessed.repo, assessed.number)
            && pull.head.eq_ignore_ascii_case(head)
            && (if record.assessment.reason == "no_policy" {
                board.reviews.is_empty() && record.dispatch_obstacles.contains_key("policy")
            } else {
                obstacles_unchanged
            })
        {
            continue;
        }
        if dispatch_task(keeper, view, state, now, &kv, &id, &data).await? {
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
    data: &ObstacleInputs<'_>,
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
    let board = data.board;
    if board.paused.is_some() || view.policy().review_hold(&id.board(), Some(&task)).is_some() {
        return Ok(false);
    }
    let Some(pull) = state.pull(&assessed.account, &assessed.repo, assessed.number) else { return Ok(false) };
    if !pull.head.eq_ignore_ascii_case(head)
        || state.pull_revision(&assessed.account, &assessed.repo, assessed.number) != record.forge_revision
    {
        return Ok(false);
    }
    let mut inputs = BTreeMap::new();
    let (requested, mut obstacles) = requested_obstacles(&record, data, view)?;
    if board.reviews.is_empty() {
        obstacles.insert("policy".to_owned(), no_policy(id));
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
                let plan = DispatchPlan {
                    obstacles: &mut obstacles,
                    requested: &requested,
                    data,
                    forge: &forge,
                    result,
                    round,
                    record: &record,
                };
                if dispatch_plan(keeper, view, state, plan).await? {
                    if changed_since(keeper, state, view.upto, record.board_cursor, id, Some(assessed)).await? {
                        return Ok(true);
                    }
                    persist_obstacles(&mut inputs, &obstacles, &record, data, view)?;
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
    persist_obstacles(&mut inputs, &obstacles, &record, data, view)?;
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

fn no_policy(id: &TaskId) -> String {
    let board = id.board();
    format!(
        "board {board} has no review policy, so nothing reviews {id}: a human sets one with `ants board set {board} --review ASPECT=WHO`"
    )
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
        data.task,
        Some(data.head.to_owned()),
        Some(forge),
        Some(requested),
        &reviews::Reviewers::new(data.directory, data.disabled),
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
    disabled: &'a BTreeSet<ants_proto::UserId>,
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
    let ObstacleInputs { board, directory, disabled, task, pull, head } = data;
    let children = view
        .set
        .children(&task.id)
        .filter_map(|id| view.set.get(id))
        .filter(|child| child.kind == TaskKind::Review)
        .map(|child| (&child.id, child.state, &child.assignee, &child.review))
        .collect::<Vec<_>>();
    let input = serde_json::to_vec(&(
        aspect,
        &board.reviews,
        directory,
        disabled,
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

fn unchanged(
    record: &Record,
    id: &TaskId,
    view: &View,
    state: &State,
    pass: (DateTime<Utc>, &str),
    boards: &BTreeMap<BoardPrefix, u64>,
    children: &BTreeMap<TaskId, Vec<Task>>,
) -> bool {
    let (now, session) = pass;
    let Some(task) = view.set.get(id) else { return false };
    if record.session.as_deref() != Some(session)
        || record.ended
        || task.state.is_closed()
        || task.unlanded_result().is_none()
        || record.task_revision != view.last(id)
        || boards.get(&id.board()) != Some(&record.board_revision)
        || record.result.as_deref() != super::latest(task)
        || record.policy_revision != view.policy().policy_seq(task)
        || !children
            .get(id)
            .map_or_default(Vec::as_slice)
            .iter()
            .all(|child| record.child_revisions.get(&child.id) == Some(&view.last(&child.id)))
        || record.child_revisions.len() != children.get(id).map_or(0, Vec::len)
    {
        return false;
    }
    if record.assessment.reason == "forge_missing" && state.active().is_none() {
        return true;
    }
    let Some((source, meta)) = state.active() else { return false };
    if record.assessment.source.as_deref() != Some(source) {
        return false;
    }
    let Some(key) = &record.assessment.key else {
        return record.assessment.reason == "wrong_origin_or_alias"
            && record.origin.as_deref().is_some_and(|origin| origin.eq_ignore_ascii_case(&meta.base_url))
            && record.aliases_revision == state.alias_revision();
    };
    if record.forge_revision != state.pull_revision(&key.account, &key.repo, key.number) {
        return false;
    }
    if record.assessment.reason == "forge_stale" {
        return now - meta.put_at >= FRESH || now < meta.put_at;
    }
    let coverage = if key.account == meta.account {
        meta.covered
    } else {
        let Some(boards) = meta.boards_covered else { return false };
        meta.covered.min(boards)
    };
    if now - meta.put_at >= FRESH || now < meta.put_at || now - coverage >= FRESH || now < coverage {
        return false;
    }
    record.watermark == Some(coverage)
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
    children: &'a BTreeMap<TaskId, Vec<ants_proto::Task>>,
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
    let (latest_record, rev, linked) =
        read_task_record(kv, &stores.tasks, view, state, &id, bounds.stored.is_none()).await?;
    #[cfg(test)]
    if bounds.stored.is_some()
        && keeper.first_review_rival.swap(false, std::sync::atomic::Ordering::SeqCst)
        && let Lookup::Value(value) = kv.lookup(&key).await?
    {
        assert!(kv.update(&key, value, rev).await?);
    }
    let new = latest_record.is_none() && bounds.stored.is_none();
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
    record.linked_at = if new { linked } else { record.linked_at };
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
        no_policy_obstacle(&mut record, &id, history.as_ref());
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
    race_before_commit(keeper).await;
    if changed_since(keeper, state, task_bound, board_bound, &id, record.assessment.key.as_ref()).await? {
        return Ok(true);
    }
    Ok(!kv.update(&key, serde_json::to_vec(&record)?, rev).await?)
}

#[cfg(test)]
async fn race_before_commit(keeper: &Keeper) {
    if keeper.first_review_race.swap(false, std::sync::atomic::Ordering::SeqCst) {
        keeper.first_review_before_commit.notify_one();
        keeper.first_review_continue.notified().await;
    }
}

async fn read_task_record(
    kv: &DirectKv,
    tasks: &DirectKv,
    view: &View,
    state: &State,
    id: &TaskId,
    new: bool,
) -> Result<(Option<Record>, u64, Option<DateTime<Utc>>)> {
    let url = view.set.get(id).and_then(super::latest);
    let key = record_key(id);
    let ((record, revision), linked) = tokio::try_join!(read(kv, &key), async {
        if new && let Some(url) = url { linked_at(tasks, id, Some(url), state).await } else { Ok(None) }
    })?;
    Ok((record, revision, linked))
}

fn no_policy_obstacle(record: &mut Record, id: &TaskId, board: Option<&Board>) {
    if record.assessment.reason == "no_policy" && board.is_some_and(|board| board.reviews.is_empty()) {
        record.dispatch_obstacles.clear();
        record
            .dispatch_obstacles
            .insert("policy".to_owned(), DispatchObstacle { reason: no_policy(id), inputs: String::new() });
    }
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
    record.origin = state.active().map(|(_, meta)| meta.base_url.clone());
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
    let forge = stores.tasks.exact_bucket(FORGE_STATE_BUCKET).await?;
    let board_id = id.board();
    let (board, task, metas, renames, pull) = tokio::try_join!(
        Box::pin(stores.boards.lookup_last(board_id.as_str())),
        Box::pin(relevant_task_change(&stores.tasks, tasks, id)),
        Box::pin(forge.entries_after("meta.*", state.revision())),
        Box::pin(forge.entries_after("rename.*", state.revision())),
        Box::pin(async {
            if let Some(key) = key {
                let pull = format!("pull.{}.{}.{}", key.account, key.repo, key.number);
                Ok(forge.lookup_last(&pull).await?.1 > state.pull_revision(&key.account, &key.repo, key.number))
            } else {
                Ok(false)
            }
        }),
    )?;
    Ok(board.1 > boards || task || !metas.is_empty() || !renames.is_empty() || pull)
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
    fn unasked_reviewer_clock_starts_when_it_joins_and_survives_its_line() {
        let now = "2026-12-20T12:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let id: TaskId = "sq-one".parse().unwrap();
        let aspect = ants_proto::ReviewGap::Aspect { aspect: "code".into(), reason: "nobody".into() };
        let member = "quang/dev-c".parse::<ants_proto::forge::ForgeMember>().unwrap();
        let reviewer = ants_proto::ReviewGap::Reviewer { reviewer: member, reason: "dispatch off".into() };
        let mut entry = Unasked {
            episode: "episode".into(),
            url: "https://hub.example/quang/ants#1".into(),
            head: "a".into(),
            since: now - chrono::TimeDelta::hours(5),
            reviewer_since: None,
            duration: 0,
            last_sample: None,
            last_server: None,
            gaps: vec![aspect.clone()],
            receipts: BTreeMap::new(),
            digests: BTreeMap::new(),
        };
        assert!(unasked_project(&id, &entry, now).is_none());
        unasked_change(&mut entry, vec![aspect.clone(), reviewer], now);
        assert_eq!(entry.reviewer_since, Some(now));
        assert_eq!(unasked_project(&id, &entry, now).unwrap().verified_nanos, 0);
        unasked_change(&mut entry, vec![aspect], now);
        assert_eq!(entry.reviewer_since, Some(now));
        assert_eq!(unasked_project(&id, &entry, now).unwrap().verified_nanos, 0);
    }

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
