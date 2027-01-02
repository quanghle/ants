//! Tests of the watches of removed tasks' pull requests on a real task log (`docs/design/milestones.md` §6.4): a pull
//! request linked before the milestone completed joins its removal's watch once, also after a keeper stopped between
//! the link and the watch or between the watch and the task's note, and one linked after joins none; a resolved
//! disarm reopened by a new head and by a re-arm, told to the board's lead once each; a late landing before
//! completion voiding the board's candidate, and after it a warning that leaves the milestone complete, its commit
//! learned later; repairs after a restart writing nothing twice; a keeper stopped between a watch's record and its
//! notice, or between the notice and its key, telling the lead once on restart; and the forge follower's passes doing
//! the same across a restart; and a landing after a release completed leaving its candidate, its late merge decided
//! once by the board's lead, a keeper started afresh showing the warning and then its decision in the milestone's
//! detail read.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    DisarmDraft, DisarmStatus, DisarmTrigger, FORGE_CURSORS_BUCKET, FORGE_STATE_BUCKET, LateMergeAction, Link,
    MergedPull, MilestoneChange, MilestoneId, MilestoneOp, MilestonePhase, MilestoneRecord, RemovalAction,
    RemovalTerms, WatchOrigin, WatchedPrState,
};
use futures::TryStreamExt as _;
use serde_json::{Value, json};

use super::super::forge::BusForge;
use super::super::forge::evidence::{Evidence, RemovalEvidenceProvider as _};
use super::super::milestones::{Humans, World};
use super::super::watches;
use super::*;
use crate::hub::{Finding, Object, Problem, apply};
use crate::records::direct_kv::{DirectKv, Entry};
use crate::tasks::view::View;

const BASE: &str = "https://hub.example";
const H1: &str = "1111111111111111111111111111111111111111";
const H2: &str = "2222222222222222222222222222222222222222";
const MERGE: &str = "9999999999999999999999999999999999999999";

/// A bus with the stores of [`bus_with_board`], the messages stream, the forge's cursors and state, its forge
/// announced fresh, and a keeper activating milestones.
async fn colony(server: &NatsServer) -> (jetstream::Context, Keeper) {
    let (_client, js) = bus_with_board(server).await;
    for object in [Object::Stream, Object::ForgeCursors, Object::ForgeState] {
        apply(&js, &Finding { object, problem: Problem::Missing }).await.unwrap();
    }
    put(&js, "meta.s1", &json!({"base_url": BASE, "covered": Utc::now(), "account": "quang"})).await;
    (js.clone(), keeper(&js).await)
}

async fn keeper(js: &jetstream::Context) -> Keeper {
    Keeper::open(js, None).await.unwrap()
}

async fn put(js: &jetstream::Context, key: &str, value: &Value) {
    let subject = format!("$KV.{FORGE_STATE_BUCKET}.{key}");
    js.publish(subject, serde_json::to_vec(value).unwrap().into()).await.unwrap().await.unwrap();
}

/// Pull request `number` of `quang/ants` on the forge, in `state` at `head`, armed as `arm` says.
async fn pull(js: &jetstream::Context, number: u64, state: &str, head: &str, arm: &str) {
    let value = json!({
        "source": "s1", "at": Utc::now(), "base_url": BASE, "repo": "quang/ants", "pull": number,
        "url": pr(number), "head": head, "state": state, "merge_sha": (state == "landed").then_some(MERGE),
        "blockers": [], "reviews": [], "merge_readiness": {"eligibility": "eligible", "arm": arm},
    });
    put(js, &format!("pull.quang.ants.{number}"), &value).await;
}

fn pr(number: u64) -> String {
    format!("{BASE}/quang/ants#{number}")
}

fn lead() -> Requester {
    ant("dev-a")
}

fn ms(op: MilestoneOp) -> TaskRequest {
    TaskRequest::new(&lead(), TaskOp::Milestone(op))
}

async fn ok(keeper: &Keeper, op: MilestoneOp) -> MilestoneId {
    match keeper.answer(&ms(op)).await.unwrap() {
        TaskOutcome::MilestoneApplied { milestone, .. } => milestone,
        other => panic!("{other:?} rather than a milestone applied"),
    }
}

async fn create_ms(keeper: &Keeper, name: &str, release_version: Option<&str>) -> MilestoneId {
    let op = MilestoneOp::Create {
        name: name.to_owned(),
        board: "sq".parse().unwrap(),
        release_version: release_version.map(str::to_owned),
        local_owner: None,
    };
    ok(keeper, op).await
}

async fn task_on(keeper: &Keeper, title: &str) -> TaskId {
    applied(Some(keeper.answer(&create(&human(), title, |_| {})).await.unwrap())).0
}

async fn scope(keeper: &Keeper, m: &MilestoneId, task: &TaskId, blocker: bool) {
    ok(keeper, MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![task.clone()], blocker, reason: None }).await;
}

/// Link pull request `url` to `task`, merged as `merged` says: the record's sequence.
async fn link(keeper: &Keeper, task: &TaskId, url: &str, merged: Option<MergedPull>) -> u64 {
    let link = Link::PullRequest { url: url.to_owned(), number: None, merged };
    applied(Some(keeper.answer(&change(&human(), task, TaskChange::Linked { link })).await.unwrap())).1
}

/// Remove `task` from `m` with the digest a preview shows now, asking its work be left out when `exclusion` says.
async fn remove(keeper: &Keeper, m: &MilestoneId, task: &TaskId, exclusion: bool) {
    remove_all(keeper, m, std::slice::from_ref(task), exclusion).await;
}

/// Remove `tasks` from `m` in one removal, as [`remove`] does one.
async fn remove_all(keeper: &Keeper, m: &MilestoneId, tasks: &[TaskId], exclusion: bool) {
    let stores = keeper.stores();
    let mut view = View::default();
    view.catch_up(&stores.tasks).await.unwrap();
    let boards = stores.boards().await.unwrap().into_iter().map(|b| (b.prefix.clone(), b)).collect();
    let humans = Humans::whole([ants_test_support::human()]);
    let forge = BusForge::read(&super::super::forge::Cache::default(), &stores.tasks).await.unwrap();
    let directory = forest();
    let world = World {
        view: &view,
        boards: &boards,
        directory: &directory,
        humans: &humans,
        forge: forge.view(Utc::now()),
        previews: None,
    };
    let digest_tasks = world.digest_tasks(tasks).unwrap();
    let provider = Evidence {
        acts_for: |user: &UserId, board: &BoardPrefix| ants_proto::MilestoneWorld::acts_for(&world, user, board),
    };
    let (_, digest) = provider.preview_digest(&world.forge, &view.milestones[m].milestone, &digest_tasks, exclusion);
    let removal = RemovalTerms {
        reason: "not this time".into(),
        preview_digest: digest,
        request_exclusion: exclusion,
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
        action: RemovalAction::ScopeOnly,
        follow_ups: Vec::new(),
    };
    ok(keeper, MilestoneOp::RemoveTasks { milestone: m.clone(), tasks: tasks.to_vec(), removal }).await;
}

/// Every record of milestone `id`'s key, oldest first.
async fn records(stores: &Stores, id: &MilestoneId) -> Vec<MilestoneRecord> {
    let entries = stores.tasks.entries_after(&id.key(), 0).await.unwrap();
    entries
        .into_iter()
        .filter_map(|e| match e {
            Entry::Put { seq, value: Some(value), .. } => Some(MilestoneRecord::read(&value, id, seq).unwrap()),
            _ => None,
        })
        .collect()
}

/// The changes of milestone `id`'s records the keeper made, oldest first.
async fn keeper_changes(stores: &Stores, id: &MilestoneId) -> Vec<MilestoneChange> {
    let records = records(stores, id).await;
    records.into_iter().filter(|r| r.event.request.is_none()).map(|r| r.event.change).collect()
}

/// Milestone `m` in detail, as a keeper started afresh on the log answers a person's `ShowMilestone`.
async fn shown(js: &jetstream::Context, m: &MilestoneId) -> ants_proto::MilestoneSnapshot {
    let request = ants_proto::TaskReadRequest {
        id: Uuid::now_v7(),
        by: ants_test_support::human(),
        route: ants_proto::TaskReadRoute::Person,
        op: ants_proto::TaskReadOp::ShowMilestone(ants_proto::ShowMilestoneQuery {
            milestone: m.clone(),
            board: None,
            task_scope: Default::default(),
            cursor: None,
            limit: None,
        }),
        requested_at: Utc::now(),
        expires_at: Utc::now() + chrono::TimeDelta::seconds(10),
    };
    match keeper(js).await.answer_read(&request).await.unwrap().unwrap() {
        ants_proto::TaskReadOutcome::Milestone(snapshot) => *snapshot,
        other => panic!("{other:?} rather than a milestone"),
    }
}

async fn last(stores: &Stores, id: &MilestoneId) -> ants_proto::Milestone {
    records(stores, id).await.pop().unwrap().milestone
}

/// The number of records of the whole log, to tell a repair that wrote nothing.
async fn log_len(stores: &Stores) -> usize {
    stores.tasks.entries_after(">", 0).await.unwrap().len()
}

/// The notices of removals the lead of board `sq`, dev-a, was sent, and the keys marking them sent.
async fn notices(js: &jetstream::Context) -> (usize, usize) {
    let subject = ants_proto::subject::inbox(&p("dev-a"), &UserId::keeper());
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let sent = match stream.info_with_subjects(subject.clone()).await.unwrap().try_next().await.unwrap() {
        Some((_, count)) => count,
        None => 0,
    };
    let cursors = DirectKv::new(js, None, FORGE_CURSORS_BUCKET).await.unwrap();
    (sent, cursors.keys("removal_notice.>").await.unwrap().len())
}

/// The record a keeper's forge link of pull request `url` to `task` stores on `view`, with the watches it queues.
fn linked_record(view: &View, task: &TaskId, url: &str, merged: Option<MergedPull>) -> super::super::milestones::Put {
    let link = Link::PullRequest { url: url.to_owned(), number: None, merged };
    let event = ants_proto::TaskEvent {
        task: task.clone(),
        by: UserId::keeper(),
        at: Utc::now(),
        fence: None,
        request: None,
        change: TaskChange::Linked { link },
    };
    let mut linked = Task::apply(Some(view.set.get(task).unwrap()), &event).unwrap();
    watches::queue(view, &mut linked, &event.change, view.upto + 1);
    assert_eq!(linked.pending_removal_watches.len(), 1);
    let payload = serde_json::to_vec(&ants_proto::TaskRecord { event, task: linked }).unwrap();
    super::super::milestones::Put { key: task.key(), key_last: view.last(task), payload }
}

/// The log as stored now.
async fn view_of(stores: &Stores) -> View {
    let mut view = View::default();
    view.catch_up(&stores.tasks).await.unwrap();
    view
}

/// Store `put` on the log as it stands.
async fn store(stores: &Stores, put: super::super::milestones::Put) {
    let view = view_of(stores).await;
    assert!(stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await.unwrap());
}

/// Store a record no keeper can read as `key`'s last.
async fn spoil(stores: &Stores, key: &str) {
    let view = view_of(stores).await;
    assert!(stores.tasks.append(key, b"{".to_vec(), view.upto, view.last_of(key)).await.unwrap());
}

/// The number of records of `key`.
async fn records_of(stores: &Stores, key: &str) -> usize {
    stores.tasks.entries_after(key, 0).await.unwrap().len()
}

fn watch_added(change: &MilestoneChange) -> bool {
    matches!(change, MilestoneChange::RemovalPrWatchAdded { .. })
}

#[tokio::test]
async fn a_pull_request_linked_before_completion_joins_its_removal_s_watch_once_and_one_linked_after_joins_none() {
    let Some(server) = NatsServer::start() else { return };
    let (js, first) = colony(&server).await;
    let stores = first.stores();
    let m = create_ms(&first, "Now", None).await;
    let gone = task_on(&first, "Gone").await;
    scope(&first, &m, &gone, false).await;
    ok(&first, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    remove(&first, &m, &gone, true).await;
    assert!(last(stores, &m).await.exposure(&gone, None).unwrap().watched_prs.is_empty(), "no pull request yet");

    // The link is stored with its watch waiting on the task: a keeper stopping now leaves it there.
    let external = "https://github.com/acme/app/pull/1";
    let link_seq = link(&first, &gone, external, None).await;
    let waiting = stores.last(&gone).await.unwrap().unwrap().pending_removal_watches;
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(
        (waiting[0].milestone.clone(), waiting[0].link_seq, waiting[0].pr_url.as_str()),
        (m.clone(), link_seq, external)
    );
    assert!(!keeper_changes(stores, &m).await.iter().any(watch_added));

    // Two keepers repairing at once record it once, and clear it on the task once.
    let (second, third) = (keeper(&js).await, keeper(&js).await);
    let (a, b) = tokio::join!(second.repair(), third.repair());
    a.unwrap();
    b.unwrap();
    let added: Vec<_> = keeper_changes(stores, &m).await.into_iter().filter(watch_added).collect();
    assert_eq!(added.len(), 1, "{added:?}");
    let watched = last(stores, &m).await.exposure(&gone, None).unwrap().watched_prs[external].clone();
    assert_eq!(watched.origin, WatchOrigin::LinkedBeforeComplete);
    assert!(matches!(watched.disarm, Some(DisarmStatus::Pending { trigger: DisarmTrigger::LateLinkedPr, .. })));
    let history = stores.task(&gone).await.unwrap().unwrap();
    assert!(history.task.pending_removal_watches.is_empty());
    let notes: Vec<_> = history
        .events
        .iter()
        .filter(|(_, e)| e.by == UserId::keeper() && matches!(e.change, TaskChange::Noted { .. }))
        .collect();
    assert_eq!(notes.len(), 1, "{notes:?}");
    let TaskChange::Noted { note } = &notes[0].1.change else { unreachable!() };
    assert!(note.contains(external) && note.contains(m.as_str()), "{note}");

    // A keeper stopped after recording the watch, before the task's note: the next answer clears it, recording none.
    let second_pr = "https://github.com/acme/app/pull/2";
    link(&first, &gone, second_pr, None).await;
    {
        let mut view = View::default();
        view.catch_up(&stores.tasks).await.unwrap();
        let put = watches::settle_next(&view, &gone, Utc::now()).unwrap();
        assert!(put.key.starts_with("_m."), "the watch is recorded first");
        assert!(stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await.unwrap());
    }
    task_on(&keeper(&js).await, "Anything").await;
    let added: Vec<_> = keeper_changes(stores, &m).await.into_iter().filter(watch_added).collect();
    assert_eq!(added.len(), 2, "{added:?}");
    assert!(stores.last(&gone).await.unwrap().unwrap().pending_removal_watches.is_empty());

    // Replayed after a restart, nothing is written twice.
    let before = log_len(stores).await;
    keeper(&js).await.repair().await.unwrap();
    keeper(&js).await.repair().await.unwrap();
    assert_eq!(log_len(stores).await, before);

    // Complete: a pull request linked from now on joins no watch.
    ok(&first, MilestoneOp::Complete { milestone: m.clone(), reason: None }).await;
    assert_eq!(last(stores, &m).await.phase, MilestonePhase::Complete);
    link(&first, &gone, "https://github.com/acme/app/pull/3", None).await;
    assert!(stores.last(&gone).await.unwrap().unwrap().pending_removal_watches.is_empty());
    first.repair().await.unwrap();
    assert_eq!(last(stores, &m).await.exposure(&gone, None).unwrap().watched_prs.len(), 2);
}

#[tokio::test]
async fn a_complete_is_answered_only_once_every_earlier_link_joined_within_the_keeper_s_write_cap() {
    let Some(server) = NatsServer::start() else { return };
    let (js, first) = colony(&server).await;
    let stores = first.stores();
    let m = create_ms(&first, "Now", None).await;
    let gone = task_on(&first, "Gone").await;
    scope(&first, &m, &gone, false).await;
    ok(&first, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    remove(&first, &m, &gone, true).await;
    let (one, two) = ("https://github.com/acme/app/pull/1", "https://github.com/acme/app/pull/2");
    let joined = || async { keeper_changes(stores, &m).await.into_iter().filter(watch_added).count() };
    let waiting = || async { stores.last(&gone).await.unwrap().unwrap().pending_removal_watches.len() };
    // A link's watch takes two writes: its record on the milestone, then the task's cleared.
    let capped = keeper(&js).await.with_reconcile_writes(1);

    // A repair over the cap fails, and the next repair goes on.
    link(&first, &gone, one, None).await;
    assert!(capped.repair().await.is_err(), "a repair leaving a watch to join is not done");
    assert_eq!((joined().await, waiting().await), (1, 1));
    capped.repair().await.unwrap();
    assert_eq!((joined().await, waiting().await), (1, 0));

    // The complete is not decided while the task still keeps a watch; once a repair clears it, the complete (whose
    // own changes take more writes than the cap) is decided.
    link(&first, &gone, two, None).await;
    let complete = ms(MilestoneOp::Complete { milestone: m.clone(), reason: None });
    assert!(capped.answer(&complete).await.is_err(), "no answer on a half-joined watch");
    assert_eq!((joined().await, waiting().await), (2, 1));
    assert_ne!(last(stores, &m).await.phase, MilestonePhase::Complete);
    capped.repair().await.unwrap();
    assert_eq!((joined().await, waiting().await), (2, 0));
    assert!(matches!(first.answer(&complete).await.unwrap(), TaskOutcome::MilestoneApplied { .. }));
    assert_eq!(last(stores, &m).await.phase, MilestonePhase::Complete);
    assert_eq!(joined().await, 2);
    let milestone = last(stores, &m).await;
    let watched = &milestone.exposure(&gone, None).unwrap().watched_prs;
    assert!(watched.contains_key(one) && watched.contains_key(two), "{watched:?}");
}

#[tokio::test]
async fn a_resolved_disarm_reopens_on_a_new_head_and_on_a_re_arm_told_to_the_lead_once_each() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores();
    let m = create_ms(&keeper_one, "Now", None).await;
    let gone = task_on(&keeper_one, "Gone").await;
    pull(&js, 1, "open", H1, "unarmed").await;
    link(&keeper_one, &gone, &pr(1), None).await;
    scope(&keeper_one, &m, &gone, false).await;
    remove(&keeper_one, &m, &gone, true).await;
    let resolve = |head: &str| MilestoneOp::ResolveDisarm {
        milestone: m.clone(),
        task: gone.clone(),
        removal_seq: None,
        pr_url: pr(1),
        resolution: DisarmDraft::ObservedDisarmed {
            head: head.to_owned(),
            observed_at: Utc::now(),
            reason: "cancelled on the forge".into(),
        },
    };
    ok(&keeper_one, resolve(H1)).await;
    let disarm = |m: &ants_proto::Milestone| m.exposure(&gone, None).unwrap().watched_prs[&pr(1)].disarm.clone();

    // Seen again at the head it was resolved at, unarmed: nothing to record, nothing to tell.
    let before = log_len(stores).await;
    keeper_one.repair().await.unwrap();
    assert_eq!(log_len(stores).await, before);
    assert_eq!(notices(&js).await, (0, 0));

    // A new head reopens it, the reopen recorded before the head moves, and the lead is told once.
    pull(&js, 1, "open", H2, "unarmed").await;
    keeper_one.repair().await.unwrap();
    let changes = keeper_changes(stores, &m).await;
    let tail: Vec<_> = changes.iter().rev().take(2).rev().cloned().collect();
    assert!(
        matches!(&tail[0], MilestoneChange::RemovalDisarmReopened { trigger: DisarmTrigger::HeadChanged { old_head, new_head }, .. }
            if old_head.as_deref() == Some(H1) && new_head == H2),
        "{tail:?}"
    );
    assert!(matches!(&tail[1], MilestoneChange::RemovalPrObserved { head: Some(head), .. } if head == H2), "{tail:?}");
    assert!(matches!(disarm(&last(stores, &m).await), Some(DisarmStatus::Pending { .. })));
    assert_eq!(notices(&js).await, (1, 1));

    // Resolved at the new head, then armed again on the forge: reopened as a re-arm, told once more.
    ok(&keeper_one, resolve(H2)).await;
    pull(&js, 1, "open", H2, "armed").await;
    keeper_one.repair().await.unwrap();
    let watched = last(stores, &m).await.exposure(&gone, None).unwrap().watched_prs[&pr(1)].clone();
    assert!(matches!(
        watched.disarm,
        Some(DisarmStatus::Pending { trigger: DisarmTrigger::ReArmedOnForge { .. }, .. })
    ));
    assert_eq!(watched.disarm_history.len(), 2);
    assert_eq!(notices(&js).await, (2, 2));

    // Keepers restarted replay it all: no record and no notice twice.
    let before = log_len(stores).await;
    keeper(&js).await.repair().await.unwrap();
    keeper(&js).await.repair().await.unwrap();
    assert_eq!(log_len(stores).await, before);
    assert_eq!(notices(&js).await, (2, 2));
}

#[tokio::test]
async fn a_late_landing_voids_the_candidate_before_completion_and_only_warns_after_it() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores();

    // A release milestone: its removed task's pull request lands once the board's candidate is recorded.
    let r = create_ms(&keeper_one, "Release", Some("1.0")).await;
    let (kept, gone) = (task_on(&keeper_one, "Kept").await, task_on(&keeper_one, "Gone").await);
    scope(&keeper_one, &r, &kept, true).await;
    scope(&keeper_one, &r, &gone, false).await;
    ok(&keeper_one, MilestoneOp::Activate { milestone: r.clone(), reason: None }).await;
    pull(&js, 2, "open", H1, "unarmed").await;
    link(&keeper_one, &gone, &pr(2), None).await;
    remove(&keeper_one, &r, &gone, false).await;
    ok(&keeper_one, MilestoneOp::Freeze { milestone: r.clone(), reason: "cut".into() }).await;
    ok(&keeper_one, MilestoneOp::GrantException { milestone: r.clone(), task: kept.clone(), reason: "fix".into() })
        .await;
    let close = change(&human(), &kept, TaskChange::closed(Resolution::Done, "in", None));
    applied(Some(keeper_one.answer(&close).await.unwrap()));
    let record = MilestoneOp::RecordCandidate {
        milestone: r.clone(),
        board: "sq".parse().unwrap(),
        version: "1.0".into(),
        commit: H1.into(),
    };
    ok(&keeper_one, record).await;
    pull(&js, 2, "landed", H1, "unarmed").await;
    keeper_one.repair().await.unwrap();
    let released = last(stores, &r).await;
    let exposure = released.exposure(&gone, None).unwrap();
    assert_eq!(exposure.late_merges.len(), 1);
    assert!(!exposure.late_merges[0].post_completion);
    let candidate = released.boards[&"sq".parse::<BoardPrefix>().unwrap()].candidate.clone().unwrap();
    assert!(candidate.invalidated.is_some(), "the landing voids the candidate");
    assert_eq!(notices(&js).await, (1, 1));

    // A plain milestone, completed: a landing known from the task's link alone, first without its commit.
    let m = create_ms(&keeper_one, "Plain", None).await;
    let late = task_on(&keeper_one, "Late").await;
    let external = "https://github.com/acme/app/pull/4";
    link(&keeper_one, &late, external, None).await;
    scope(&keeper_one, &m, &late, false).await;
    ok(&keeper_one, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    remove(&keeper_one, &m, &late, false).await;
    ok(&keeper_one, MilestoneOp::Complete { milestone: m.clone(), reason: None }).await;
    link(&keeper_one, &late, external, Some(MergedPull { head: Some(H2.into()), merge: None })).await;
    keeper_one.repair().await.unwrap();
    let done = last(stores, &m).await;
    assert_eq!(done.phase, MilestonePhase::Complete, "a late landing never reopens a complete milestone");
    let late_merges = &done.exposure(&late, None).unwrap().late_merges;
    assert_eq!(late_merges.len(), 1);
    assert!(late_merges[0].post_completion && late_merges[0].merge_sha.is_none(), "{late_merges:?}");
    assert_eq!(notices(&js).await, (2, 2));

    // Its commit, learned later, is recorded once, with no second warning nor notice.
    link(&keeper_one, &late, external, Some(MergedPull { head: Some(H2.into()), merge: Some(MERGE.into()) })).await;
    keeper_one.repair().await.unwrap();
    keeper(&js).await.repair().await.unwrap();
    let changes = keeper_changes(stores, &m).await;
    let learned = changes.iter().filter(|c| matches!(c, MilestoneChange::RemovalLandingCommitLearned { .. })).count();
    let observed = changes.iter().filter(|c| matches!(c, MilestoneChange::RemovalLateMergeObserved { .. })).count();
    assert_eq!((learned, observed), (1, 1));
    let watched = last(stores, &m).await.exposure(&late, None).unwrap().watched_prs[external].clone();
    assert!(matches!(&watched.watch_state, WatchedPrState::Landed { merge_sha: Some(sha), .. } if sha == MERGE));
    assert_eq!(notices(&js).await, (2, 2));
}

#[tokio::test]
async fn a_landing_linked_on_a_watched_pull_request_voids_the_candidate_before_a_complete_decided_after_it() {
    let Some(server) = NatsServer::start() else { return };
    let (_js, keeper) = colony(&server).await;
    let stores = keeper.stores();

    // A release milestone signed off, its removed task's pull request linked open after the removal and watched.
    let r = create_ms(&keeper, "Release", Some("1.0")).await;
    let (kept, gone) = (task_on(&keeper, "Kept").await, task_on(&keeper, "Gone").await);
    scope(&keeper, &r, &kept, true).await;
    scope(&keeper, &r, &gone, false).await;
    ok(&keeper, MilestoneOp::Activate { milestone: r.clone(), reason: None }).await;
    remove(&keeper, &r, &gone, false).await;
    let external = "https://github.com/acme/app/pull/7";
    link(&keeper, &gone, external, None).await;
    ok(&keeper, MilestoneOp::Freeze { milestone: r.clone(), reason: "cut".into() }).await;
    assert!(last(stores, &r).await.exposure(&gone, None).unwrap().watched_prs.contains_key(external));
    ok(&keeper, MilestoneOp::GrantException { milestone: r.clone(), task: kept.clone(), reason: "fix".into() }).await;
    let close = change(&human(), &kept, TaskChange::closed(Resolution::Done, "in", None));
    applied(Some(keeper.answer(&close).await.unwrap()));
    let board: BoardPrefix = "sq".parse().unwrap();
    let (version, commit) = ("1.0".to_owned(), H1.to_owned());
    let record = MilestoneOp::RecordCandidate {
        milestone: r.clone(),
        board: board.clone(),
        version: version.clone(),
        commit: commit.clone(),
    };
    ok(&keeper, record).await;
    let verify = MilestoneOp::VerifyCandidate {
        milestone: r.clone(),
        board: board.clone(),
        version: version.clone(),
        commit: commit.clone(),
        verified_tasks: BTreeSet::from([kept.clone()]),
        observed_at: Utc::now(),
        note: None,
    };
    ok(&keeper, verify).await;
    let sign =
        MilestoneOp::SignOffCandidate { milestone: r.clone(), board: board.clone(), version, commit, reason: None };
    ok(&keeper, sign).await;

    // Its landing, linked with no repair nor forge pass after it, reaches the milestone before `complete` is decided.
    link(&keeper, &gone, external, Some(MergedPull { head: Some(H2.into()), merge: Some(MERGE.into()) })).await;
    let complete = keeper.answer(&ms(MilestoneOp::Complete { milestone: r.clone(), reason: None })).await.unwrap();
    assert!(!matches!(complete, TaskOutcome::MilestoneApplied { .. }), "{complete:?}");
    let released = last(stores, &r).await;
    assert_ne!(released.phase, MilestonePhase::Complete);
    let late_merges = &released.exposure(&gone, None).unwrap().late_merges;
    assert_eq!(late_merges.len(), 1);
    assert!(!late_merges[0].post_completion, "{late_merges:?}");
    assert!(
        released.boards[&board].candidate.as_ref().unwrap().invalidated.is_some(),
        "the landing voids the candidate"
    );
}

#[tokio::test]
async fn two_tasks_one_removal_removed_sharing_a_pull_request_are_each_told_of_its_landing() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let m = create_ms(&keeper_one, "Plain", None).await;
    let (a, b) = (task_on(&keeper_one, "A").await, task_on(&keeper_one, "B").await);
    scope(&keeper_one, &m, &a, false).await;
    scope(&keeper_one, &m, &b, false).await;
    ok(&keeper_one, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    pull(&js, 3, "open", H1, "unarmed").await;
    link(&keeper_one, &a, &pr(3), None).await;
    link(&keeper_one, &b, &pr(3), None).await;
    remove_all(&keeper_one, &m, &[a.clone(), b.clone()], false).await;
    let removed = last(keeper_one.stores(), &m).await;
    assert_eq!(removed.exposure(&a, None).unwrap().removal_seq, removed.exposure(&b, None).unwrap().removal_seq);

    // The landing is told once for each task, also after a fresh keeper repairs.
    pull(&js, 3, "landed", H1, "unarmed").await;
    keeper_one.repair().await.unwrap();
    assert_eq!(notices(&js).await, (2, 2));
    keeper(&js).await.repair().await.unwrap();
    assert_eq!(notices(&js).await, (2, 2));
}

#[tokio::test]
async fn a_landing_another_keeper_links_while_a_change_settles_voids_the_candidate_before_complete() {
    let Some(server) = NatsServer::start() else { return };
    let (_js, keeper) = colony(&server).await;
    let stores = keeper.stores();

    // A release milestone signed off, its removed task's pull request watched open.
    let r = create_ms(&keeper, "Release", Some("1.0")).await;
    let (kept, gone) = (task_on(&keeper, "Kept").await, task_on(&keeper, "Gone").await);
    scope(&keeper, &r, &kept, true).await;
    scope(&keeper, &r, &gone, false).await;
    ok(&keeper, MilestoneOp::Activate { milestone: r.clone(), reason: None }).await;
    remove(&keeper, &r, &gone, false).await;
    let external = "https://github.com/acme/app/pull/8";
    link(&keeper, &gone, external, None).await;
    ok(&keeper, MilestoneOp::Freeze { milestone: r.clone(), reason: "cut".into() }).await;
    ok(&keeper, MilestoneOp::GrantException { milestone: r.clone(), task: kept.clone(), reason: "fix".into() }).await;
    let close = change(&human(), &kept, TaskChange::closed(Resolution::Done, "in", None));
    applied(Some(keeper.answer(&close).await.unwrap()));
    let board: BoardPrefix = "sq".parse().unwrap();
    let (version, commit) = ("1.0".to_owned(), H1.to_owned());
    let record = |c: &str| MilestoneOp::RecordCandidate {
        milestone: r.clone(),
        board: board.clone(),
        version: version.clone(),
        commit: c.to_owned(),
    };
    ok(&keeper, record(&commit)).await;
    let verify = MilestoneOp::VerifyCandidate {
        milestone: r.clone(),
        board: board.clone(),
        version: version.clone(),
        commit: commit.clone(),
        verified_tasks: BTreeSet::from([kept.clone()]),
        observed_at: Utc::now(),
        note: None,
    };
    ok(&keeper, verify).await;
    let sign =
        MilestoneOp::SignOffCandidate { milestone: r.clone(), board: board.clone(), version, commit, reason: None };
    ok(&keeper, sign).await;

    // A keeper stores a carry-over between two other milestones and stops before carrying the task in.
    let (side, other) = (create_ms(&keeper, "Side", None).await, create_ms(&keeper, "Other", None).await);
    let extra = task_on(&keeper, "Extra").await;
    scope(&keeper, &side, &extra, false).await;
    let carry = MilestoneOp::CarryOver {
        milestone: side.clone(),
        tasks: vec![extra.clone()],
        to: Some(other.clone()),
        reason: "later".into(),
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
    };
    let mut view = View::default();
    view.catch_up(&stores.tasks).await.unwrap();
    {
        let boards = stores.boards().await.unwrap().into_iter().map(|b| (b.prefix.clone(), b)).collect();
        let humans = Humans::whole([ants_test_support::human()]);
        let forge = BusForge::default();
        let directory = forest();
        let world = World {
            view: &view,
            boards: &boards,
            directory: &directory,
            humans: &humans,
            forge: forge.view(Utc::now()),
            previews: None,
        };
        let put = super::super::milestones::decide(&world, &ms(carry), Utc::now()).unwrap();
        assert!(stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await.unwrap());
    }
    view.catch_up(&stores.tasks).await.unwrap();
    assert!(!view.milestones[&side].pending.is_empty());

    // Another keeper records the landing as the next keeper carries the task in, before it decides `complete`.
    let merged = MergedPull { head: Some(H2.into()), merge: Some(MERGE.into()) };
    keeper.rival_settling(linked_record(&view, &gone, external, Some(merged)));
    let complete = keeper.answer(&ms(MilestoneOp::Complete { milestone: r.clone(), reason: None })).await.unwrap();
    assert!(!matches!(complete, TaskOutcome::MilestoneApplied { .. }), "{complete:?}");
    assert!(last(stores, &other).await.scope.contains_key(&extra), "the carry-over settled");
    let released = last(stores, &r).await;
    assert_ne!(released.phase, MilestonePhase::Complete);
    let late_merges = &released.exposure(&gone, None).unwrap().late_merges;
    assert_eq!(late_merges.len(), 1);
    assert!(!late_merges[0].post_completion, "{late_merges:?}");
    assert!(
        released.boards[&board].candidate.as_ref().unwrap().invalidated.is_some(),
        "the landing voids the candidate"
    );
}

#[tokio::test]
async fn an_unreadable_last_record_of_a_task_or_milestone_is_left_alone_by_settling_and_reconciling() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores();
    let m = create_ms(&keeper_one, "Plain", None).await;
    let (waits, watched) = (task_on(&keeper_one, "Waits").await, task_on(&keeper_one, "Watched").await);
    scope(&keeper_one, &m, &waits, false).await;
    scope(&keeper_one, &m, &watched, false).await;
    ok(&keeper_one, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    pull(&js, 5, "open", H1, "unarmed").await;
    link(&keeper_one, &watched, &pr(5), None).await;
    remove_all(&keeper_one, &m, &[waits.clone(), watched.clone()], false).await;

    // A link a stopped keeper left waiting to join, then an unreadable record of its task.
    store(stores, linked_record(&view_of(stores).await, &waits, "https://github.com/acme/app/pull/9", None)).await;
    spoil(stores, &waits.key()).await;
    let task_records = records_of(stores, &waits.key()).await;
    let milestone_records = records_of(stores, &m.key()).await;
    keeper_one.repair().await.ok();
    keeper(&js).await.repair().await.ok();
    assert_eq!(records_of(stores, &waits.key()).await, task_records, "the task's unreadable record stays last");
    assert_eq!(records_of(stores, &m.key()).await, milestone_records, "no watch joins from an earlier record");

    // A watched pull request landing once the milestone's last record is unreadable.
    spoil(stores, &m.key()).await;
    pull(&js, 5, "landed", H1, "unarmed").await;
    let milestone_records = records_of(stores, &m.key()).await;
    keeper_one.repair().await.ok();
    keeper(&js).await.repair().await.ok();
    assert_eq!(records_of(stores, &m.key()).await, milestone_records, "the milestone's unreadable record stays last");
}

#[tokio::test]
async fn a_landing_the_bus_shows_without_its_commit_learns_it_from_the_task_s_link_once() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores();
    let m = create_ms(&keeper_one, "Plain", None).await;
    let late = task_on(&keeper_one, "Late").await;
    scope(&keeper_one, &m, &late, false).await;
    ok(&keeper_one, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    pull(&js, 6, "open", H1, "unarmed").await;
    link(&keeper_one, &late, &pr(6), None).await;
    remove(&keeper_one, &m, &late, false).await;
    ok(&keeper_one, MilestoneOp::Complete { milestone: m.clone(), reason: None }).await;

    // The bus shows the landing without its commit; the task's link then records it.
    let value = json!({
        "source": "s1", "at": Utc::now(), "base_url": BASE, "repo": "quang/ants", "pull": 6,
        "url": pr(6), "head": H1, "state": "landed", "merge_sha": null,
        "blockers": [], "reviews": [], "merge_readiness": {"eligibility": "eligible", "arm": "unarmed"},
    });
    put(&js, "pull.quang.ants.6", &value).await;
    keeper_one.repair().await.unwrap();
    assert_eq!(notices(&js).await, (1, 1));
    link(&keeper_one, &late, &pr(6), Some(MergedPull { head: Some(H1.into()), merge: Some(MERGE.into()) })).await;
    keeper_one.repair().await.unwrap();
    keeper_one.repair().await.unwrap();
    keeper(&js).await.repair().await.unwrap();
    let changes = keeper_changes(stores, &m).await;
    let learned = changes.iter().filter(|c| matches!(c, MilestoneChange::RemovalLandingCommitLearned { .. })).count();
    assert_eq!(learned, 1);
    let watched = last(stores, &m).await.exposure(&late, None).unwrap().watched_prs[&pr(6)].clone();
    assert!(matches!(&watched.watch_state, WatchedPrState::Landed { merge_sha: Some(sha), .. } if sha == MERGE));
    assert_eq!(notices(&js).await, (1, 1));
}

/// Record the next write a pass over the watched pull requests makes, as a keeper stopped right after it leaves it:
/// the change recorded.
async fn record_one_watch_write(stores: &Stores) -> MilestoneChange {
    let view = view_of(stores).await;
    let forge = BusForge::read(&super::super::forge::Cache::default(), &stores.tasks).await.unwrap();
    let now = stores.tasks.server_now().await.unwrap();
    let (id, put) = watches::next_watch_write(&view, &forge.view(now)).expect("a watched pull request to record");
    assert!(stores.tasks.append(&put.key, put.payload, view.upto, put.key_last).await.unwrap());
    keeper_changes(stores, &id).await.pop().unwrap()
}

/// How many of the changes the keeper made on milestone `id` `which` holds of.
async fn count(stores: &Stores, id: &MilestoneId, which: impl Fn(&MilestoneChange) -> bool) -> usize {
    keeper_changes(stores, id).await.iter().filter(|c| which(c)).count()
}

/// Milestone `Plain` with task `Gone` removed asking for exclusion while pull request 1 was open at H1, its disarm
/// observed at `H1`.
async fn removed_and_disarmed(js: &jetstream::Context, keeper: &Keeper) -> (MilestoneId, TaskId, MilestoneOp) {
    let m = create_ms(keeper, "Plain", None).await;
    let gone = task_on(keeper, "Gone").await;
    pull(js, 1, "open", H1, "unarmed").await;
    link(keeper, &gone, &pr(1), None).await;
    scope(keeper, &m, &gone, false).await;
    ok(keeper, MilestoneOp::Activate { milestone: m.clone(), reason: None }).await;
    remove(keeper, &m, &gone, true).await;
    let resolve = |head: &str| MilestoneOp::ResolveDisarm {
        milestone: m.clone(),
        task: gone.clone(),
        removal_seq: None,
        pr_url: pr(1),
        resolution: DisarmDraft::ObservedDisarmed {
            head: head.to_owned(),
            observed_at: Utc::now(),
            reason: "cancelled on the forge".into(),
        },
    };
    ok(keeper, resolve(H1)).await;
    let at_h2 = resolve(H2);
    (m, gone, at_h2)
}

fn reopen(change: &MilestoneChange) -> bool {
    matches!(change, MilestoneChange::RemovalDisarmReopened { .. })
}

fn late_merge(change: &MilestoneChange) -> bool {
    matches!(change, MilestoneChange::RemovalLateMergeObserved { .. })
}

#[tokio::test]
async fn a_keeper_stopped_between_a_watch_s_record_and_its_notice_tells_the_lead_once_on_restart() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores();
    let (m, gone, resolve_at_h2) = removed_and_disarmed(&js, &keeper_one).await;

    // A new head: the keeper records the reopen and stops before recording the head and telling the lead.
    pull(&js, 1, "open", H2, "unarmed").await;
    assert!(reopen(&record_one_watch_write(stores).await), "the reopen is recorded first");
    assert_eq!(notices(&js).await, (0, 0));
    keeper(&js).await.repair().await.unwrap();
    let observed_h2 =
        |c: &MilestoneChange| matches!(c, MilestoneChange::RemovalPrObserved { head: Some(head), .. } if head == H2);
    assert_eq!((count(stores, &m, reopen).await, count(stores, &m, observed_h2).await), (1, 1));
    assert_eq!(notices(&js).await, (1, 1));
    let before = log_len(stores).await;
    keeper(&js).await.repair().await.unwrap();
    assert_eq!((log_len(stores).await, notices(&js).await), (before, (1, 1)));

    // Resolved and completed, then landed: the keeper records the landing and stops before telling the lead.
    ok(&keeper_one, resolve_at_h2).await;
    ok(&keeper_one, MilestoneOp::Complete { milestone: m.clone(), reason: None }).await;
    pull(&js, 1, "landed", H2, "unarmed").await;
    let landed = record_one_watch_write(stores).await;
    assert!(matches!(landed, MilestoneChange::RemovalLateMergeObserved { post_completion: true, .. }), "{landed:?}");
    assert_eq!(notices(&js).await, (1, 1));
    keeper(&js).await.repair().await.unwrap();
    assert_eq!(notices(&js).await, (2, 2));

    // Stopped after the notice's publish and before its key: the next keeper's notice is the same message, kept once.
    let cursors = DirectKv::new(&js, None, FORGE_CURSORS_BUCKET).await.unwrap();
    let keys = cursors.keys("removal_notice.>").await.unwrap();
    let landed_key = keys.iter().find(|k| k.ends_with(".landed")).unwrap();
    cursors.delete(landed_key).await.unwrap();
    assert_eq!(cursors.get(landed_key).await.unwrap(), None);
    keeper(&js).await.repair().await.unwrap();
    assert!(cursors.get(landed_key).await.unwrap().is_some(), "the notice is marked sent again");
    assert_eq!(notices(&js).await, (2, 2));

    let done = last(stores, &m).await;
    assert_eq!(done.phase, MilestonePhase::Complete, "a late landing never reopens a complete milestone");
    let late_merges = &done.exposure(&gone, None).unwrap().late_merges;
    assert!(late_merges.len() == 1 && late_merges[0].post_completion, "{late_merges:?}");
    assert_eq!((count(stores, &m, reopen).await, count(stores, &m, late_merge).await), (1, 1));
}

#[tokio::test]
async fn the_forge_s_pass_records_a_reopen_and_a_late_landing_once_and_a_restarted_follower_nothing_twice() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores().clone();
    let (m, gone, resolve_at_h2) = removed_and_disarmed(&js, &keeper_one).await;
    let follow = || async {
        let keeper = std::sync::Arc::new(keeper(&js).await);
        let (k, j) = (keeper.clone(), js.clone());
        let pass = tokio::spawn(async move { Box::pin(forge::serve(&k, &j, None, forge::ANNOUNCEMENT_GRACE)).await });
        (keeper, pass)
    };
    // Two passes: the first may have read the forge before the last put.
    let judged = |keeper: std::sync::Arc<Keeper>| async move {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            for _ in 0..2 {
                let finished = keeper.forge_judged.notified();
                keeper.forge_wake.notify_one();
                finished.await;
            }
        })
        .await
        .expect("the follower to pass over the forge's state");
    };

    // The follower's pass reopens the disarm on a new head and tells the lead once.
    let (follower, pass) = follow().await;
    pull(&js, 1, "open", H2, "unarmed").await;
    judged(follower.clone()).await;
    assert_eq!(count(&stores, &m, reopen).await, 1);
    assert_eq!(notices(&js).await, (1, 1));

    // Restarted, the follower's passes write nothing twice.
    pass.abort();
    let _ = pass.await;
    let before = log_len(&stores).await;
    let (follower, pass) = follow().await;
    judged(follower.clone()).await;
    assert_eq!((log_len(&stores).await, notices(&js).await), (before, (1, 1)));

    // Completed, the pull request lands: one post-completion warning, told once, across another restart.
    ok(&keeper_one, resolve_at_h2).await;
    ok(&keeper_one, MilestoneOp::Complete { milestone: m.clone(), reason: None }).await;
    pull(&js, 1, "landed", H2, "unarmed").await;
    judged(follower.clone()).await;
    assert_eq!(notices(&js).await, (2, 2));
    pass.abort();
    let _ = pass.await;
    let before = log_len(&stores).await;
    let (follower, pass) = follow().await;
    judged(follower).await;
    pass.abort();
    assert_eq!((log_len(&stores).await, notices(&js).await), (before, (2, 2)));
    let done = last(&stores, &m).await;
    assert_eq!(done.phase, MilestonePhase::Complete);
    let late_merges = &done.exposure(&gone, None).unwrap().late_merges;
    assert!(late_merges.len() == 1 && late_merges[0].post_completion, "{late_merges:?}");
    assert_eq!(count(&stores, &m, late_merge).await, 1);
}

#[tokio::test]
async fn a_landing_after_a_release_completed_leaves_its_candidate_learns_its_commit_and_is_resolved_once() {
    let Some(server) = NatsServer::start() else { return };
    let (js, keeper_one) = colony(&server).await;
    let stores = keeper_one.stores();

    // A release milestone signed off and completed, its removed task's pull request still open.
    let r = create_ms(&keeper_one, "Release", Some("1.0")).await;
    let (kept, gone) = (task_on(&keeper_one, "Kept").await, task_on(&keeper_one, "Gone").await);
    scope(&keeper_one, &r, &kept, true).await;
    scope(&keeper_one, &r, &gone, false).await;
    ok(&keeper_one, MilestoneOp::Activate { milestone: r.clone(), reason: None }).await;
    pull(&js, 4, "open", H1, "unarmed").await;
    link(&keeper_one, &gone, &pr(4), None).await;
    remove(&keeper_one, &r, &gone, false).await;
    ok(&keeper_one, MilestoneOp::Freeze { milestone: r.clone(), reason: "cut".into() }).await;
    ok(&keeper_one, MilestoneOp::GrantException { milestone: r.clone(), task: kept.clone(), reason: "fix".into() })
        .await;
    let close = change(&human(), &kept, TaskChange::closed(Resolution::Done, "in", None));
    applied(Some(keeper_one.answer(&close).await.unwrap()));
    let board: BoardPrefix = "sq".parse().unwrap();
    let (version, commit) = ("1.0".to_owned(), H1.to_owned());
    let record = MilestoneOp::RecordCandidate {
        milestone: r.clone(),
        board: board.clone(),
        version: version.clone(),
        commit: commit.clone(),
    };
    ok(&keeper_one, record).await;
    let verify = MilestoneOp::VerifyCandidate {
        milestone: r.clone(),
        board: board.clone(),
        version: version.clone(),
        commit: commit.clone(),
        verified_tasks: BTreeSet::from([kept.clone()]),
        observed_at: Utc::now(),
        note: None,
    };
    ok(&keeper_one, verify).await;
    let sign =
        MilestoneOp::SignOffCandidate { milestone: r.clone(), board: board.clone(), version, commit, reason: None };
    ok(&keeper_one, sign).await;
    ok(&keeper_one, MilestoneOp::Complete { milestone: r.clone(), reason: None }).await;
    let finished = last(stores, &r).await.boards[&board].candidate.clone();

    // Its landing, linked first without its commit: a warning beside the finished milestone, told once.
    link(&keeper_one, &gone, &pr(4), Some(MergedPull { head: Some(H1.into()), merge: None })).await;
    keeper_one.repair().await.unwrap();
    let done = last(stores, &r).await;
    assert_eq!(done.phase, MilestonePhase::Complete, "a late landing never reopens a complete milestone");
    assert_eq!(done.boards[&board].candidate, finished, "the finished candidate record is left as it was");
    let late_merges = &done.exposure(&gone, None).unwrap().late_merges;
    assert!(late_merges.len() == 1 && late_merges[0].post_completion && late_merges[0].merge_sha.is_none());
    assert_eq!(notices(&js).await, (1, 1));

    // The forge then shows it landed with its commit: learned once, with no second warning nor notice.
    pull(&js, 4, "landed", H1, "unarmed").await;
    keeper_one.repair().await.unwrap();
    keeper(&js).await.repair().await.unwrap();
    let learned = |c: &MilestoneChange| matches!(c, MilestoneChange::RemovalLandingCommitLearned { .. });
    assert_eq!((count(stores, &r, late_merge).await, count(stores, &r, learned).await), (1, 1));
    let done = last(stores, &r).await;
    let late_merges = &done.exposure(&gone, None).unwrap().late_merges;
    assert_eq!(late_merges[0].merge_sha.as_deref(), Some(MERGE));
    assert_eq!(done.boards[&board].candidate, finished);
    assert_eq!(notices(&js).await, (1, 1));

    // A keeper started afresh shows the warning beside the complete milestone, its actions open.
    let detail = shown(&js, &r).await;
    assert_eq!(detail.milestone.summary.phase, MilestonePhase::Complete);
    assert!(detail.milestone.post_completion_exposure);
    let [warning] = detail.post_completion_warnings.as_slice() else { panic!("{detail:?}") };
    assert_eq!((&warning.board, &warning.task, warning.pr_url.as_str()), (&board, &gone, pr(4).as_str()));
    assert!(warning.post_completion && warning.resolution.is_none());
    assert_eq!((warning.head.as_deref(), warning.merge_sha.as_deref()), (Some(H1), Some(MERGE)));
    let open =
        [LateMergeAction::ScopeOnlyAck, LateMergeAction::CreateRevertTasks, LateMergeAction::CreateFeatureDisableTask];
    assert_eq!(warning.allowed_actions, open, "{warning:?}");

    // The board's lead decides what becomes of the merged work, once, the milestone left complete.
    let resolve = || MilestoneOp::ResolveLateMerge {
        milestone: r.clone(),
        task: gone.clone(),
        removal_seq: None,
        pr_url: pr(4),
        action: ants_proto::LateMergeAction::ScopeOnlyAck,
        reason: "ships disabled".into(),
        follow_ups: Vec::new(),
    };
    ok(&keeper_one, resolve()).await;
    let again = keeper_one.answer(&ms(resolve())).await.unwrap();
    assert!(matches!(again, TaskOutcome::Refused { .. }), "{again:?}");
    let done = last(stores, &r).await;
    assert_eq!(done.phase, MilestonePhase::Complete);
    assert!(done.exposure(&gone, None).unwrap().late_merge_decision.is_some());

    // Decided, the warning stays on the record with its decision and no action left.
    let detail = shown(&js, &r).await;
    let [warning] = detail.post_completion_warnings.as_slice() else { panic!("{detail:?}") };
    assert_eq!(warning.resolution.as_ref().map(|d| d.action), Some(LateMergeAction::ScopeOnlyAck));
    assert!(warning.allowed_actions.is_empty(), "{warning:?}");
}
