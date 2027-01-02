//! The watches of removed tasks' pull requests (`docs/design/milestones.md` §6.4), kept by the keeper in every phase of
//! the milestone, `complete` included:
//!
//! - **Joining** (T2): a record linking a pull request to a task that a milestone not yet complete removed keeps, on
//!   the task, a [`PendingRemovalWatch`] for each such removal not watching it yet ([`queue`]), in the same write.
//!   [`Keeper::settle_removal_watches`], which [`Keeper::reconcile_pending`] runs after each catch-up, records each on its milestone
//!   once (`removal_pr_watch_added`, then the late landing the link told, if any), and then clears them on the task
//!   with a keeper note. A keeper stopped between those writes leaves them for the next request or repair, which
//!   checks each against the milestone first, so none is recorded twice and every link made before `complete` joins
//!   before `complete` can be decided.
//! - **Reconciling** (T4, T5): [`Keeper::reconcile_watches`] reads every watched pull request from a fresh bus forge,
//!   or a landing from the task's own link, and appends what [`evidence::watch_changes`] makes of it: the head and arm
//!   moved, a resolved disarm left to do again, a close, a late landing, the commit a landing made learned later.
//!   [`Keeper::repair`] runs it, and so does each pass of the forge waits.
//! - **Notices**: each disarm reopened and each late landing is told once to the lead of the removed task's board, or
//!   its owner with no lead, keyed in [`FORGE_CURSORS_BUCKET`] by what it tells ([`Keeper::notify_removals`]), so a
//!   keeper restarted between the record and its notice sends it then, and a replay sends nothing twice.

use std::collections::BTreeSet;

use ants_proto::{
    Envelope, FORGE_CURSORS_BUCKET, Link, MilestoneChange, MilestoneEvent, MilestoneId, MilestoneRecord,
    PendingRemovalWatch, Task, TaskChange, TaskEvent, TaskId, TaskRecord, UserId, Uuid, WatchOrigin, WatchedPrState,
};
use anyhow::Result;
use chrono::{DateTime, Utc};

use super::Keeper;
use super::forge::evidence::{self, ForgeView, PullObservation, WatchObservation, canonical};
use super::forge::{BusForge, send_notice};
use super::milestones::Put;
use crate::records::direct_kv::Lookup;
use crate::tasks::leads::board_thread;
use crate::tasks::view::View;

/// Most writes one settling or reconciliation makes before it leaves the rest to the next request or repair.
const WRITES: usize = 256;

/// Keep on `task`, changed by `change` in the record stored at `link_seq`, the watches its link of a pull request
/// joins: one per removal of it from a milestone not complete, not watching that pull request yet nor waiting to, and
/// one per such removal watching it when the link records a merge the watch has not seen land: so a landing reaches
/// the milestone through [`Keeper::reconcile_pending`] before its `complete` is decided. A merge the link records
/// rides on the watch waiting to join.
pub(super) fn queue(view: &View, task: &mut Task, change: &TaskChange, link_seq: u64) {
    let TaskChange::Linked { link: Link::PullRequest { url, merged, .. } } = change else { return };
    let wanted = canonical(url);
    for record in view.milestones.values() {
        let milestone = &record.milestone;
        if milestone.completed.is_some() {
            continue;
        }
        for exposure in milestone.exposures.iter().filter(|e| e.task == task.id) {
            let watched = exposure.watched_prs.iter().find(|(key, _)| canonical(key) == wanted);
            if watched.is_some_and(|(_, w)| merged.is_none() || !followed(w)) {
                continue;
            }
            let waiting = task.pending_removal_watches.iter_mut().find(|p| {
                p.milestone == milestone.id && p.removal_seq == exposure.removal_seq && canonical(&p.pr_url) == wanted
            });
            match waiting {
                Some(waiting) => {
                    if waiting.merged.is_none() {
                        waiting.merged.clone_from(merged);
                    }
                }
                None => task.pending_removal_watches.push(PendingRemovalWatch {
                    milestone: milestone.id.clone(),
                    removal_seq: exposure.removal_seq,
                    pr_url: wanted.clone(),
                    link_seq,
                    merged: merged.clone(),
                }),
            }
        }
    }
}

impl Keeper {
    /// Record on their milestones the watches tasks keep waiting to join, oldest link first, each once, and clear them
    /// on each task once all of its are: before any request is decided or answered and before any repair.
    ///
    /// Counts its writes in `writes`, the keeper's cap on reconciling writes [`Keeper::reconcile_pending`] shares, and
    /// skips the tasks in `refused`, adding each whose record the log refuses: warned of and left waiting rather than
    /// holding every request back. Fails, for the requester to ask again, when that cap leaves watches to join, as
    /// [`Keeper::reconcile_pending`] does: no `complete` is decided before every link made before it joins.
    pub(super) async fn settle_removal_watches(
        &self,
        view: &mut View,
        writes: &mut usize,
        refused: &mut BTreeSet<TaskId>,
    ) -> Result<()> {
        loop {
            let next = view
                .set
                .tasks()
                .filter(|t| !refused.contains(&t.id))
                .filter_map(|t| t.pending_removal_watches.iter().map(|p| p.link_seq).min().map(|seq| (seq, &t.id)))
                .min()
                .map(|(_, id)| id.clone());
            let Some(id) = next else { return Ok(()) };
            if *writes == self.reconcile_writes {
                anyhow::bail!("removal watches left to join after {writes} writes: the next request or repair goes on");
            }
            let put = match settle_next(view, &id, Utc::now()) {
                Ok(put) => put,
                Err(why) => {
                    tracing::warn!(task = %id, why, "the removal watches a task waits to join cannot be recorded");
                    refused.insert(id);
                    continue;
                }
            };
            *writes += 1;
            if self.stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await? {
                tracing::info!(key = put.key, task = %id, "settled a removal watch");
            }
            match self.catch_up(view).await? {
                Ok(moved) => self.write_queue(view, moved).await,
                Err(refusal) => return Err(refusal.into()),
            }
        }
    }

    /// [`Keeper::reconcile_watches`] against the bus forge read now, if any watch is left to follow.
    pub(super) async fn reconcile_watches_now(&self, view: &mut View) -> Result<()> {
        if !view.milestones.values().any(|r| r.milestone.exposures.iter().any(|e| e.watched_prs.values().any(followed)))
        {
            return Ok(());
        }
        let forge = BusForge::read(&self.forge_cache, &self.stores.tasks).await?;
        let now = self.stores.tasks.server_now().await?;
        self.reconcile_watches(view, &forge.view(now)).await
    }

    /// Append, one record at a time, what `forge`, or a task's own link, shows of every watched pull request not done
    /// with, until nothing is left to record.
    pub(super) async fn reconcile_watches(&self, view: &mut View, forge: &ForgeView<'_>) -> Result<()> {
        for _ in 0..WRITES {
            let Some((id, put)) = next_watch_write(view, forge) else { return Ok(()) };
            if self.stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await? {
                tracing::info!(milestone = %id, "recorded what a removal's watched pull request did");
            }
            self.catch_up(view).await?.map_err(anyhow::Error::from)?;
        }
        tracing::warn!("watched pull requests left to record after {WRITES} writes: the next pass goes on");
        Ok(())
    }

    /// Tell the lead of each removed task's board, once, of each disarm reopened and each late landing its
    /// milestones record.
    pub(super) async fn notify_removals(&self, view: &View) -> Result<()> {
        let sent = |key: &str| self.removal_notices_sent.lock().expect("removal notices").contains(key);
        let notices: Vec<_> = notices(view).into_iter().filter(|n| !sent(&n.key)).collect();
        if notices.is_empty() {
            return Ok(());
        }
        let cursors = self.stores.tasks.exact_bucket(FORGE_CURSORS_BUCKET).await?;
        let directory = self.directory().await?;
        for notice in notices {
            let known_sent = || self.removal_notices_sent.lock().expect("removal notices").insert(notice.key.clone());
            match cursors.lookup(&notice.key).await? {
                Lookup::Value(_) => {
                    known_sent();
                    continue;
                }
                Lookup::NoBucket => anyhow::bail!("the bus has no {FORGE_CURSORS_BUCKET} bucket"),
                Lookup::NoValue => {}
            }
            let Some(board) = self.stores.board(&notice.board).await? else { continue };
            let to = directory.lead_of(&board.team).map_or_else(|_| board.owner.clone(), Clone::clone);
            let envelope = Envelope {
                id: notice.id(),
                ..Envelope::on_thread(board_thread(&board.prefix), UserId::keeper(), to, notice.text)
            };
            // At least once, as `send_notice` bounds it: the cursor is written only after the publish.
            send_notice(cursors.js(), &envelope).await?;
            cursors.create(&notice.key, b"sent".to_vec()).await?;
            known_sent();
        }
        Ok(())
    }
}

/// Whether a watched pull request is still followed: until it lands with the commit its landing made known.
fn followed(watched: &ants_proto::WatchedPr) -> bool {
    !matches!(watched.watch_state, WatchedPrState::Landed { merge_sha: Some(_), .. })
}

/// The next write settling task `id`'s waiting watches at `now`: the first not recorded on its milestone yet, else the
/// task's record clearing them. Why not, when the milestone does not take the record.
pub(super) fn settle_next(view: &View, id: &TaskId, now: DateTime<Utc>) -> Result<Put, String> {
    // An unreadable last record leaves the task as an earlier one held it: nothing is written over it.
    let task = view.task(id).map_err(|refusal| refusal.to_string())?;
    let mut told = Vec::new();
    for waiting in &task.pending_removal_watches {
        match join(view, task, waiting, now) {
            Joining::Write(put) => return put,
            Joining::Joined => told.push(format!("{} watched for milestone {}", waiting.pr_url, waiting.milestone)),
            Joining::Ignored(why) => {
                told.push(format!("{} not watched for milestone {}: {why}", waiting.pr_url, waiting.milestone));
            }
        }
    }
    let note = format!("Linked after its removal from a milestone: {}.", told.join("; "));
    let note: String = note.chars().take(ants_proto::MAX_TASK_REASON).collect();
    let event = TaskEvent {
        task: id.clone(),
        by: UserId::keeper(),
        at: now,
        fence: None,
        request: None,
        change: TaskChange::Noted { note },
    };
    let mut cleared = Task::apply(Some(task), &event).map_err(|refusal| refusal.to_string())?;
    cleared.pending_removal_watches.clear();
    Ok(Put { key: id.key(), key_last: view.last(id), payload: to_json(&TaskRecord { event, task: cleared }) })
}

/// Where one watch a task waits to join stands.
enum Joining {
    /// The next record joining it.
    Write(Result<Put, String>),
    /// Recorded on its milestone, with the landing its link told.
    Joined,
    /// It joins no watch, for the reason given.
    Ignored(&'static str),
}

/// The next record joining `waiting`, of `task`, to its removal's watch at `now`.
fn join(view: &View, task: &Task, waiting: &PendingRemovalWatch, now: DateTime<Utc>) -> Joining {
    if let Some(why) = view.unreadable(&waiting.milestone.key()) {
        return Joining::Write(Err(format!("milestone {} is unreadable: {why}", waiting.milestone)));
    }
    let Some(record) = view.milestones.get(&waiting.milestone) else { return Joining::Ignored("no such milestone") };
    let milestone = &record.milestone;
    if milestone.completed.as_ref().is_some_and(|c| c.seq < waiting.link_seq) {
        return Joining::Ignored("linked once the milestone completed");
    }
    let Some(exposure) = milestone.exposure(&task.id, Some(waiting.removal_seq)) else {
        return Joining::Ignored("no such removal");
    };
    let wanted = canonical(&waiting.pr_url);
    let change = if exposure.watched_prs.keys().any(|key| canonical(key) == wanted) {
        let Some(merged) = &waiting.merged else { return Joining::Joined };
        let seen = WatchObservation {
            milestone: milestone.id.clone(),
            removal_seq: waiting.removal_seq,
            task: task.id.clone(),
            pr_url: waiting.pr_url.clone(),
            seen: landed_from_link(&waiting.pr_url, merged, now),
        };
        match evidence::watch_changes(milestone, &seen, now).and_then(first_change) {
            Some(change) => change,
            None => return Joining::Joined,
        }
    } else {
        MilestoneChange::RemovalPrWatchAdded {
            removal_seq: waiting.removal_seq,
            task: task.id.clone(),
            pr_url: waiting.pr_url.clone(),
            origin: WatchOrigin::LinkedBeforeComplete,
            link_seq: waiting.link_seq,
            merged: waiting.merged.clone(),
            at: now,
        }
    };
    Joining::Write(milestone_put(view, record, change, now))
}

/// The next record a watched pull request makes, as `forge` or its task's link shows it: the milestone and the write.
pub(super) fn next_watch_write(view: &View, forge: &ForgeView<'_>) -> Option<(MilestoneId, Put)> {
    let now = forge.now();
    for record in view.milestones.values().filter(|r| view.unreadable(&r.milestone.id.key()).is_none()) {
        let milestone = &record.milestone;
        for exposure in &milestone.exposures {
            for (url, _) in exposure.watched_prs.iter().filter(|(_, w)| followed(w)) {
                let seen = WatchObservation {
                    milestone: milestone.id.clone(),
                    removal_seq: exposure.removal_seq,
                    task: exposure.task.clone(),
                    pr_url: url.clone(),
                    seen: observation(view, forge, &exposure.task, url),
                };
                let Some(change) = evidence::watch_changes(milestone, &seen, now).and_then(first_change) else {
                    continue;
                };
                match milestone_put(view, record, change, now) {
                    Ok(put) => return Some((milestone.id.clone(), put)),
                    Err(why) => {
                        tracing::warn!(milestone = %milestone.id, why, "a watched pull request's record is refused");
                    }
                }
            }
        }
    }
    None
}

/// The first of `changes` one observation of a watched pull request makes to record. A reopen is recorded before the
/// observation moving the baseline it was judged against: stopped between the two, the keeper finds the reopen made
/// and records the observation, where the other order would leave the new head the baseline, and the reopen it called
/// for never made.
fn first_change(mut changes: Vec<MilestoneChange>) -> Option<MilestoneChange> {
    let reopen = changes.iter().position(|c| matches!(c, MilestoneChange::RemovalDisarmReopened { .. }));
    let at = reopen.unwrap_or(0);
    (at < changes.len()).then(|| changes.swap_remove(at))
}

/// Pull request `url` of task `task` as the bus forge shows it fresh, or landed as the task's link records it when
/// the bus forge does not show it landed: a landing on a forge the bus does not follow is known from the link alone.
/// A landing the bus forge shows without its commit takes the one the link records, as the forge's evidence does.
fn observation(view: &View, forge: &ForgeView<'_>, task: &TaskId, url: &str) -> PullObservation {
    let seen = evidence::observe(forge, url);
    let wanted = canonical(url);
    let merged = view.task(task).ok().and_then(|t| {
        t.links.iter().find_map(|link| match link {
            Link::PullRequest { url, merged: Some(merged), .. } if canonical(url) == wanted => Some(merged),
            _ => None,
        })
    });
    match seen {
        PullObservation::Landed { repo, head, merge_sha: None, branch, observed_at } => {
            PullObservation::Landed { repo, head, merge_sha: merged.and_then(|m| m.merge.clone()), branch, observed_at }
        }
        PullObservation::Landed { .. } => seen,
        _ => merged.map_or(seen, |merged| landed_from_link(url, merged, forge.now())),
    }
}

/// A landing of pull request `url` as a link records it, seen at `at`.
fn landed_from_link(url: &str, merged: &ants_proto::MergedPull, at: DateTime<Utc>) -> PullObservation {
    PullObservation::Landed {
        repo: repo_of(url),
        head: merged.head.clone(),
        merge_sha: merged.merge.clone(),
        branch: None,
        observed_at: at,
    }
}

/// The repository of pull request `url`: its canonical form up to `#N`, or a page's up to `/pull/N` or `/pulls/N`.
fn repo_of(url: &str) -> String {
    let url = canonical(url);
    if let Some((repo, _)) = url.split_once('#') {
        return repo.to_owned();
    }
    for page in ["/pulls/", "/pull/"] {
        if let Some((repo, _)) = url.rsplit_once(page) {
            return repo.to_owned();
        }
    }
    url
}

/// The record of `change` on `record`'s milestone, keeping what the milestone left pending.
fn milestone_put(
    view: &View,
    record: &MilestoneRecord,
    change: MilestoneChange,
    at: DateTime<Utc>,
) -> Result<Put, String> {
    let event =
        MilestoneEvent { milestone: record.milestone.id.clone(), by: UserId::keeper(), at, request: None, change };
    let key = record.milestone.id.key();
    if let Some(why) = view.unreadable(&key) {
        return Err(format!("its last record is unreadable: {why}"));
    }
    let mut milestone = record.milestone.clone();
    milestone.apply(&event, view.upto + 1).map_err(|e| e.to_string())?;
    let record = MilestoneRecord { event, milestone, pending: record.pending.clone() };
    Ok(Put { key_last: view.last_of(&key), key, payload: to_json(&record) })
}

fn to_json(value: &impl serde::Serialize) -> Vec<u8> {
    serde_json::to_vec(value).expect("a record is plain data")
}

/// One thing a removal's watch tells the lead of the removed task's board.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Notice {
    /// Its key in [`FORGE_CURSORS_BUCKET`], once sent.
    pub key: String,
    pub board: ants_proto::BoardPrefix,
    pub text: String,
}

impl Notice {
    /// The id of its message, the same for the same notice, so the stream keeps one of two sent.
    fn id(&self) -> Uuid {
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        digest.update(b"ants.removal.notice\0");
        digest.update(self.key.as_bytes());
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest.finish().as_ref()[..16]);
        uuid::Builder::from_custom_bytes(bytes).into_uuid()
    }
}

/// What the milestones of `view` tell: each disarm reopened, by the reopen's number, and each late landing.
pub(super) fn notices(view: &View) -> Vec<Notice> {
    let mut notices = Vec::new();
    for record in view.milestones.values() {
        let milestone = &record.milestone;
        for exposure in &milestone.exposures {
            for (url, watched) in &exposure.watched_prs {
                let key = |what: &str| {
                    let hash = ring::digest::digest(&ring::digest::SHA256, url.as_bytes());
                    let url = data_encoding::HEXLOWER.encode(&hash.as_ref()[..12]);
                    format!("removal_notice.{}.{}.{}.{url}.{what}", milestone.id, exposure.removal_seq, exposure.task)
                };
                let of =
                    format!("Task {} was removed from milestone {} ({})", exposure.task, milestone.id, milestone.name);
                for n in 1..=watched.disarm_history.len() {
                    let trigger = match &watched.disarm {
                        Some(ants_proto::DisarmStatus::Pending { trigger, .. })
                            if n == watched.disarm_history.len() =>
                        {
                            match trigger {
                                ants_proto::DisarmTrigger::HeadChanged { new_head, .. } => {
                                    format!(" (new head {new_head})")
                                }
                                ants_proto::DisarmTrigger::ReArmedOnForge { .. } => " (armed again)".to_owned(),
                                _ => String::new(),
                            }
                        }
                        _ => String::new(),
                    };
                    notices.push(Notice {
                        key: key(&n.to_string()),
                        board: exposure.board.clone(),
                        text: format!(
                            "[ants] {of}, asking its work be left out; its pull request {url} is no longer known disarmed{trigger}. \
                             Disarm it on the forge and record it, or accept the risk: `ants milestone resolve-disarm {} \
                             --task {} --pr {url} --removal-seq {} (--observed-head SHA | --accept-risk) --reason ...`.",
                            milestone.id, exposure.task, exposure.removal_seq
                        ),
                    });
                }
                if let Some(late) = exposure.late_merges.iter().find(|l| l.pr_url == *url) {
                    let after = if late.post_completion {
                        "after the milestone completed: the finished milestone shows it as a warning"
                    } else {
                        "before the milestone completed: a candidate the board recorded no longer stands"
                    };
                    notices.push(Notice {
                        key: key("landed"),
                        board: exposure.board.clone(),
                        text: format!(
                            "[ants] {of}, and its pull request {url} landed {after}. Choose what to do of the merged \
                             work: `ants milestone resolve-late-merge {} --task {} --pr {url} --removal-seq {} \
                             --action ack|revert|disable-feature --reason ...`.",
                            milestone.id, exposure.task, exposure.removal_seq
                        ),
                    });
                }
            }
        }
    }
    notices
}
