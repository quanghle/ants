//! Tests of the keeper's milestone and focus writes on a real task log: who acts for which board, consent, decline and
//! leave; activation refused until dispatch follows milestones, and once enabled focusing only boards with none, once
//! of two keepers at once; freeze, carryover and both completion paths; a removal bound to its preview digest and the
//! follow-up tasks it creates; what a change left pending on other keys settled once, after a keeper stopped between
//! its two writes, before any answer, a repeat answered as first; a task write losing its race to a removal neither
//! taking a follow-up's reserved id nor passing for that follow-up; and a reconciliation over its cap answering
//! nothing until a later request settles the rest; and a follow-up the log refuses recorded skipped and answered.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    FOCUS_KEY, FocusOp, FocusRecord, FollowUpDraft, InviteResponse, Link, MergedPull, MilestoneChange, MilestoneId,
    MilestoneOp, MilestonePhase, MilestoneRecord, PendingOp, RemovalAction, RemovalTerms, TaskState, Uuid,
};

use super::super::milestones::{Put, World, decide};
use super::*;
use crate::tasks::view::View;

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

/// The stores of [`with_board`] with board `hb` of team eng beside `sq` of team backend: dev-a leads backend, so acts
/// for `sq` alone; boss leads eng, above backend, so acts for both.
async fn two_boards(server: &NatsServer) -> jetstream::Context {
    let (_client, js) = bus_with_board(server).await;
    let mut board = Stores::open(&js, None).await.unwrap().board(&"sq".parse().unwrap()).await.unwrap().unwrap();
    board.prefix = "hb".parse().unwrap();
    board.team = p("eng");
    Stores::open(&js, None).await.unwrap().boards.put("hb", serde_json::to_vec(&board).unwrap()).await.unwrap();
    js
}

async fn keeper(js: &jetstream::Context) -> Keeper {
    Keeper::open(js, None).await.unwrap().with_activation()
}

fn ms(by: &Requester, op: MilestoneOp) -> TaskRequest {
    TaskRequest::new(by, TaskOp::Milestone(op))
}

fn board(prefix: &str) -> BoardPrefix {
    prefix.parse().unwrap()
}

fn create_ms(name: &str, on: &str, release_version: Option<&str>) -> MilestoneOp {
    MilestoneOp::Create {
        name: name.to_owned(),
        board: board(on),
        release_version: release_version.map(str::to_owned),
        local_owner: None,
    }
}

/// The milestone a create stored, from its outcome.
fn milestone_applied(outcome: TaskOutcome) -> (MilestoneId, u64) {
    match outcome {
        TaskOutcome::MilestoneApplied { milestone, last, .. } => (milestone, last),
        other => panic!("{other:?} rather than a milestone applied"),
    }
}

fn refused(outcome: TaskOutcome) -> TaskRefusal {
    match outcome {
        TaskOutcome::Refused { refusal } => refusal,
        other => panic!("{other:?} rather than a refusal"),
    }
}

async fn answer(keeper: &Keeper, request: &TaskRequest) -> TaskOutcome {
    keeper.answer(request).await.unwrap()
}

async fn task_on(keeper: &Keeper, on: &str, title: &str) -> TaskId {
    match answer(keeper, &create_on(on, &human(), title, |_| {})).await {
        TaskOutcome::Applied { task, .. } => task,
        other => panic!("{other:?}"),
    }
}

/// Every record of milestone `id`'s key, oldest first.
async fn records(stores: &Stores, id: &MilestoneId) -> Vec<MilestoneRecord> {
    let entries = stores.tasks.entries_after(&id.key(), 0).await.unwrap();
    entries
        .into_iter()
        .filter_map(|e| match e {
            crate::records::direct_kv::Entry::Put { seq, value: Some(value), .. } => {
                Some(MilestoneRecord::read(&value, id, seq).unwrap())
            }
            _ => None,
        })
        .collect()
}

async fn milestone(stores: &Stores, id: &MilestoneId) -> MilestoneRecord {
    records(stores, id).await.pop().unwrap()
}

/// The focus records, oldest first.
async fn focus_records(stores: &Stores) -> Vec<FocusRecord> {
    let entries = stores.tasks.entries_after(FOCUS_KEY, 0).await.unwrap();
    entries
        .into_iter()
        .filter_map(|e| match e {
            crate::records::direct_kv::Entry::Put { seq, value: Some(value), .. } => {
                Some(FocusRecord::read(&value, seq).unwrap())
            }
            _ => None,
        })
        .collect()
}

async fn focus_of(stores: &Stores, on: &str) -> Option<MilestoneId> {
    focus_records(stores).await.pop().and_then(|r| r.table.focus(&board(on)).cloned())
}

/// The milestone record `request` decides on the log as it stands, what a keeper writes first, and the log's last
/// sequence it was decided at.
async fn first_write(js: &jetstream::Context, request: &TaskRequest) -> (Put, u64) {
    let stores = Stores::open(js, None).await.unwrap();
    let mut view = View::default();
    view.catch_up(&stores.tasks).await.unwrap();
    let boards = stores.boards().await.unwrap().into_iter().map(|b| (b.prefix.clone(), b)).collect();
    let humans = BTreeSet::from([ants_test_support::human()]);
    let forge = super::super::forge::BusForge::default();
    let world =
        World { view: &view, boards: &boards, directory: &forest(), humans: &humans, forge: forge.view(Utc::now()) };
    (decide(&world, request, Utc::now()).unwrap(), view.upto)
}

/// Store what `request` decides as a keeper stopping right after its first write would: the milestone's record, with
/// what it leaves to do on other keys pending, and nothing else.
async fn first_write_only(js: &jetstream::Context, request: &TaskRequest) {
    let stores = Stores::open(js, None).await.unwrap();
    let (put, upto) = first_write(js, request).await;
    assert!(stores.tasks.append(&put.key, put.payload, upto, put.key_last).await.unwrap());
}

/// Milestone "Now" of dev-a's on `sq`, holding a task whose pull request merged: what a removal removes.
async fn merged_in_scope(keeper: &Keeper) -> (MilestoneId, TaskId) {
    let lead = ant("dev-a");
    let (m, _) = milestone_applied(answer(keeper, &ms(&lead, create_ms("Now", "sq", None))).await);
    let merged = task_on(keeper, "sq", "Merged work").await;
    let link = Link::PullRequest {
        url: "https://github.com/acme/app/pull/7".to_owned(),
        number: Some(7),
        merged: Some(MergedPull { head: None, merge: Some(COMMIT.to_owned()) }),
    };
    applied(Some(answer(keeper, &change(&human(), &merged, TaskChange::Linked { link })).await));
    let scope =
        MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![merged.clone()], blocker: false, reason: None };
    milestone_applied(answer(keeper, &ms(&lead, scope)).await);
    (m, merged)
}

/// dev-a's removal of `merged` from `m` under preview `digest`, asking for a revert task of each title.
fn removal(m: &MilestoneId, merged: &TaskId, digest: String, titles: &[&str]) -> TaskRequest {
    let follow_ups =
        titles.iter().map(|t| FollowUpDraft { board: board("sq"), draft: TaskDraft::new(*t, 1) }).collect();
    let removal = RemovalTerms {
        reason: "not this time".into(),
        preview_digest: digest,
        request_exclusion: false,
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
        action: RemovalAction::CreateRevertTasks,
        follow_ups,
    };
    ms(&ant("dev-a"), MilestoneOp::RemoveTasks { milestone: m.clone(), tasks: vec![merged.clone()], removal })
}

/// The digest a preview of removing `merged` from `m` shows now, as the keeper computes it.
async fn preview_digest(stores: &Stores, m: &MilestoneId, merged: &TaskId) -> String {
    let mut view = View::default();
    view.catch_up(&stores.tasks).await.unwrap();
    let boards = stores.boards().await.unwrap().into_iter().map(|b| (b.prefix.clone(), b)).collect();
    let humans = BTreeSet::from([ants_test_support::human()]);
    let forge = super::super::forge::BusForge::default();
    let directory = forest();
    let world =
        World { view: &view, boards: &boards, directory: &directory, humans: &humans, forge: forge.view(Utc::now()) };
    let tasks = world.digest_tasks(std::slice::from_ref(merged)).unwrap();
    let provider = super::super::forge::evidence::Evidence {
        acts_for: |user: &UserId, board: &BoardPrefix| ants_proto::MilestoneWorld::acts_for(&world, user, board),
    };
    use super::super::forge::evidence::RemovalEvidenceProvider as _;
    provider.preview_digest(&world.forge, &view.milestones[m].milestone, &tasks, false).1
}

/// The follow-up tasks milestone `m`'s record leaves pending, by id.
fn pending_follow_ups(record: &MilestoneRecord) -> Vec<TaskId> {
    let ops = record.pending.iter().flat_map(|p| &p.ops);
    ops.flat_map(|op| match op {
        PendingOp::CreateFollowUps { follow_ups, .. } => follow_ups.iter().map(|f| f.id.clone()).collect(),
        _ => Vec::new(),
    })
    .collect()
}

#[tokio::test]
async fn whoever_acts_for_a_board_creates_invites_answers_and_leaves_for_it_alone() {
    let Some(server) = NatsServer::start() else { return };
    let js = two_boards(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let (lead, other_lead, member) = (ant("dev-a"), ant("boss"), ant("dev-b"));

    // A board's lead creates a milestone on it, and a repeat is answered as first, stored once.
    let create = ms(&lead, create_ms("Sign-up", "sq", None));
    let (m, last) = milestone_applied(answer(&keeper, &create).await);
    assert_eq!(
        answer(&keeper, &create).await,
        TaskOutcome::MilestoneApplied {
            milestone: m.clone(),
            last,
            created_tasks: Vec::new(),
            skipped_follow_ups: Vec::new(),
            outstanding_disarms: Vec::new()
        }
    );
    assert_eq!(records(stores, &m).await.len(), 1, "a repeat is stored once");
    let created = milestone(stores, &m).await;
    assert_eq!((created.milestone.owner_board.as_str(), created.event.request), ("sq", Some(create.id)));

    // No one but whoever acts for a board creates on it.
    let theirs = refused(answer(&keeper, &ms(&lead, create_ms("Theirs", "hb", None))).await);
    assert!(matches!(theirs, TaskRefusal::NotAllowed { .. }), "{theirs:?}");
    let members = refused(answer(&keeper, &ms(&member, create_ms("Mine", "sq", None))).await);
    assert!(matches!(members, TaskRefusal::NotAllowed { .. }), "{members:?}");

    // The owner invites board hb; only whoever acts for hb answers for it.
    let invite = MilestoneOp::Invite { milestone: m.clone(), board: board("hb") };
    milestone_applied(answer(&keeper, &ms(&lead, invite)).await);
    let respond = |response| MilestoneOp::Respond {
        milestone: m.clone(),
        board: board("hb"),
        response,
        release_version: None,
        local_owner: None,
        reason: None,
    };
    let forged = refused(answer(&keeper, &ms(&lead, respond(InviteResponse::Accept))).await);
    assert!(matches!(forged, TaskRefusal::NotAllowed { .. }), "{forged:?}");
    milestone_applied(answer(&keeper, &ms(&other_lead, respond(InviteResponse::Accept))).await);
    assert!(milestone(stores, &m).await.milestone.accepted(&board("hb")).is_some());

    // A lead scopes its own board's tasks alone, of a board that accepted.
    let ours = task_on(&keeper, "sq", "Ours").await;
    let theirs = task_on(&keeper, "hb", "Theirs").await;
    let scope = |task: &TaskId| MilestoneOp::ScopeAdd {
        milestone: m.clone(),
        tasks: vec![task.clone()],
        blocker: false,
        reason: None,
    };
    milestone_applied(answer(&keeper, &ms(&lead, scope(&ours))).await);
    let across = refused(answer(&keeper, &ms(&lead, scope(&theirs))).await);
    assert!(matches!(across, TaskRefusal::NotAllowed { .. }), "{across:?}");
    milestone_applied(answer(&keeper, &ms(&other_lead, scope(&theirs))).await);

    // hb leaves: its task still in scope leaves by the removal rules, so a leave naming none is refused, changing
    // nothing.
    let leave =
        |removal| MilestoneOp::Leave { milestone: m.clone(), board: board("hb"), reason: "elsewhere".into(), removal };
    let bare = refused(answer(&keeper, &ms(&other_lead, leave(None))).await);
    assert_eq!(bare, TaskRefusal::RemovalPreviewRequired { milestone: m.clone() });
    assert!(milestone(stores, &m).await.milestone.scope.contains_key(&theirs));

    // A second milestone, declined by hb.
    let (n, _) = milestone_applied(answer(&keeper, &ms(&lead, create_ms("Later", "sq", None))).await);
    milestone_applied(
        answer(&keeper, &ms(&lead, MilestoneOp::Invite { milestone: n.clone(), board: board("hb") })).await,
    );
    let decline = MilestoneOp::Respond {
        milestone: n.clone(),
        board: board("hb"),
        response: InviteResponse::Decline,
        release_version: None,
        local_owner: None,
        reason: Some("no room".into()),
    };
    milestone_applied(answer(&keeper, &ms(&other_lead, decline)).await);
    let declined = milestone(stores, &n).await.milestone;
    assert_eq!(declined.boards[&board("hb")].state, ants_proto::BoardParticipationState::Declined);
    let into_declined =
        MilestoneOp::ScopeAdd { milestone: n.clone(), tasks: vec![theirs.clone()], blocker: false, reason: None };
    let late = refused(answer(&keeper, &ms(&other_lead, into_declined)).await);
    assert_eq!(late, TaskRefusal::BoardNotParticipating { board: board("hb"), milestone: n.clone() });

    // A keeper started afterwards answers the repeat from the log, and holds every milestone.
    let second = Keeper::open(&js, None).await.unwrap();
    assert_eq!(milestone_applied(answer(&second, &create).await), (m.clone(), last));
    assert_eq!(records(stores, &m).await.iter().filter(|r| r.event.request == Some(create.id)).count(), 1);
}

#[tokio::test]
async fn activation_is_refused_until_dispatch_follows_milestones_as_a_duplicate_close_is() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = Keeper::open(&js, None).await.unwrap();
    let (m, _) = milestone_applied(answer(&keeper, &ms(&human(), create_ms("Sign-up", "sq", None))).await);
    let activate = ms(&human(), MilestoneOp::Activate { milestone: m.clone(), reason: None });
    assert_eq!(
        refused(answer(&keeper, &activate).await),
        TaskRefusal::NotYetEnabled { what: "activating a milestone".to_owned() }
    );
    assert_eq!(milestone(keeper.stores(), &m).await.milestone.phase, MilestonePhase::Planning);

    // A board's policy is set, though no focus holds work yet.
    let policy = FocusOp::SetPolicy { board: board("sq"), spillover: true, backlog: false };
    let TaskOutcome::FocusApplied { board: set, .. } =
        answer(&keeper, &TaskRequest::new(&human(), TaskOp::BoardFocus(policy))).await
    else {
        panic!()
    };
    assert_eq!(set.as_str(), "sq");
    assert!(focus_records(keeper.stores()).await.pop().unwrap().table.board(&board("sq")).spillover);

    let task = task_on(&keeper, "sq", "Port the fields").await;
    let original = task_on(&keeper, "sq", "Port the fields again").await;
    let mut duplicate = TaskChange::closed(Resolution::Done, "a duplicate", None);
    if let TaskChange::Closed { duplicate, .. } = &mut duplicate {
        duplicate.duplicate_of = Some(original.clone());
    }
    let close = TaskRequest::new(&human(), TaskOp::Change { task: task.clone(), change: duplicate });
    assert_eq!(
        refused(answer(&keeper, &close).await),
        TaskRefusal::NotYetEnabled { what: "closing a task as a duplicate".to_owned() }
    );
    assert_eq!(keeper.stores().task(&task).await.unwrap().unwrap().task.state, TaskState::Open);
}

#[tokio::test]
async fn activation_focuses_each_board_with_none_once_of_two_keepers_at_once() {
    let Some(server) = NatsServer::start() else { return };
    let js = two_boards(&server).await;
    let (one, two) = (keeper(&js).await, keeper(&js).await);
    let stores = one.stores();
    let boss = ant("boss");

    // hb focuses on its own milestone first.
    let (theirs, _) = milestone_applied(answer(&one, &ms(&boss, create_ms("Theirs", "hb", None))).await);
    milestone_applied(
        answer(&one, &ms(&boss, MilestoneOp::Activate { milestone: theirs.clone(), reason: None })).await,
    );
    assert_eq!(focus_of(stores, "hb").await, Some(theirs.clone()));

    // A shared milestone accepted by both boards.
    let (m, _) = milestone_applied(answer(&one, &ms(&boss, create_ms("Shared", "sq", None))).await);
    milestone_applied(answer(&one, &ms(&boss, MilestoneOp::Invite { milestone: m.clone(), board: board("hb") })).await);
    let accept = MilestoneOp::Respond {
        milestone: m.clone(),
        board: board("hb"),
        response: InviteResponse::Accept,
        release_version: None,
        local_owner: None,
        reason: None,
    };
    milestone_applied(answer(&one, &ms(&boss, accept)).await);

    // Two keepers activate it at once, for two requests: one is stored, the other decided again and refused.
    let a = ms(&boss, MilestoneOp::Activate { milestone: m.clone(), reason: Some("go".into()) });
    let b = ms(&human(), MilestoneOp::Activate { milestone: m.clone(), reason: None });
    let (x, y) = tokio::join!(one.answer(&a), two.answer(&b));
    let outcomes = [x.unwrap(), y.unwrap()];
    assert_eq!(
        outcomes.iter().filter(|o| matches!(o, TaskOutcome::MilestoneApplied { .. })).count(),
        1,
        "{outcomes:?}"
    );
    assert!(outcomes.iter().any(|o| matches!(
        o,
        TaskOutcome::Refused { refusal: TaskRefusal::MilestoneWrongPhase { phase: MilestonePhase::Active, .. } }
    )));
    let history = records(stores, &m).await;
    assert_eq!(history.iter().filter(|r| matches!(r.event.change, MilestoneChange::Activated { .. })).count(), 1);
    assert!(history.last().unwrap().pending.is_empty(), "settled before the answer");

    // sq, focused on none, focuses on it; hb keeps its own focus. One focus record each.
    assert_eq!(focus_of(stores, "sq").await, Some(m.clone()));
    assert_eq!(focus_of(stores, "hb").await, Some(theirs.clone()));
    let auto = focus_records(stores).await;
    assert_eq!(
        auto.iter()
            .filter(
                |r| matches!(&r.event.change, ants_proto::FocusChange::AutoFocused { milestone, .. } if *milestone == m)
            )
            .count(),
        1
    );

    // hb switches by itself, then leaves, which leaves it focused on none.
    let switch = FocusOp::SetFocus { board: board("hb"), milestone: Some(m.clone()), reason: "now".into() };
    let ask = TaskRequest::new(&boss, TaskOp::BoardFocus(switch));
    let TaskOutcome::FocusApplied { last, .. } = answer(&two, &ask).await else { panic!() };
    assert_eq!(answer(&one, &ask).await, TaskOutcome::FocusApplied { board: board("hb"), last }, "a repeat");
    assert_eq!(focus_of(stores, "hb").await, Some(m.clone()));
    let refocus = refused(
        answer(
            &one,
            &TaskRequest::new(
                &ant("dev-a"),
                TaskOp::BoardFocus(FocusOp::SetFocus {
                    board: board("hb"),
                    milestone: None,
                    reason: "not mine".into(),
                }),
            ),
        )
        .await,
    );
    assert!(matches!(refocus, TaskRefusal::NotAllowed { .. }), "{refocus:?}");
    let leave = MilestoneOp::Leave { milestone: m.clone(), board: board("hb"), reason: "done".into(), removal: None };
    milestone_applied(answer(&one, &ms(&boss, leave)).await);
    assert_eq!(focus_of(stores, "hb").await, None);
    assert_eq!(focus_of(stores, "sq").await, Some(m));
}

#[tokio::test]
async fn freeze_carryover_and_both_completion_paths_clear_the_focus() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let lead = ant("dev-a");
    let ok = |o: TaskOutcome| milestone_applied(o);

    // Without a release version: active, then complete once nothing is open in scope.
    let (m, _) = ok(answer(&keeper, &ms(&lead, create_ms("Plain", "sq", None))).await);
    let (later, _) = ok(answer(&keeper, &ms(&lead, create_ms("Later", "sq", None))).await);
    let must = task_on(&keeper, "sq", "Must").await;
    let maybe = task_on(&keeper, "sq", "Maybe").await;
    let add =
        |tasks: Vec<TaskId>, blocker| MilestoneOp::ScopeAdd { milestone: m.clone(), tasks, blocker, reason: None };
    ok(answer(&keeper, &ms(&lead, add(vec![must.clone()], true))).await);
    ok(answer(&keeper, &ms(&lead, add(vec![maybe.clone()], false))).await);
    ok(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None })).await);
    let freeze =
        refused(answer(&keeper, &ms(&lead, MilestoneOp::Freeze { milestone: m.clone(), reason: "x".into() })).await);
    assert!(matches!(freeze, TaskRefusal::MilestoneWrongPhase { .. }), "{freeze:?}");
    // Each attempt is a request of its own: a repeat of a refused one is answered refused, as first.
    let complete = || ms(&lead, MilestoneOp::Complete { milestone: m.clone(), reason: None });
    assert!(matches!(refused(answer(&keeper, &complete()).await), TaskRefusal::Invalid { .. }), "open work in scope");

    // The open task is carried over to the later milestone: it leaves one scope and arrives in the other once.
    let carry = MilestoneOp::CarryOver {
        milestone: m.clone(),
        tasks: vec![maybe.clone()],
        to: Some(later.clone()),
        reason: "next time".into(),
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
    };
    ok(answer(&keeper, &ms(&lead, carry)).await);
    assert!(!milestone(stores, &m).await.milestone.scope.contains_key(&maybe));
    assert!(milestone(stores, &later).await.milestone.scope.contains_key(&maybe));
    let blocker = MilestoneOp::CarryOver {
        milestone: m.clone(),
        tasks: vec![must.clone()],
        to: None,
        reason: "drop".into(),
        approvals: BTreeMap::new(),
        candidate_decisions: BTreeMap::new(),
    };
    assert!(matches!(refused(answer(&keeper, &ms(&lead, blocker)).await), TaskRefusal::Invalid { .. }));
    let close = change(&human(), &must, TaskChange::closed(Resolution::Done, "shipped", None));
    applied(Some(answer(&keeper, &close).await));
    assert_eq!(focus_of(stores, "sq").await, Some(m.clone()));
    ok(answer(&keeper, &complete()).await);
    let done = milestone(stores, &m).await;
    assert_eq!((done.milestone.phase, done.pending.len()), (MilestonePhase::Complete, 0));
    assert_eq!(focus_of(stores, "sq").await, None, "completion leaves the board focused on none");
    assert!(matches!(
        refused(answer(&keeper, &ms(&lead, add(vec![maybe.clone()], false))).await),
        TaskRefusal::MilestoneWrongPhase { .. }
    ));

    // With a release version: frozen, a candidate recorded, verified and signed off, then complete.
    let (r, _) = ok(answer(&keeper, &ms(&lead, create_ms("Release", "sq", Some("1.0")))).await);
    let shipped = task_on(&keeper, "sq", "Shipped").await;
    let scope =
        MilestoneOp::ScopeAdd { milestone: r.clone(), tasks: vec![shipped.clone()], blocker: true, reason: None };
    ok(answer(&keeper, &ms(&lead, scope)).await);
    ok(answer(&keeper, &ms(&lead, MilestoneOp::Activate { milestone: r.clone(), reason: None })).await);
    let finish = || ms(&lead, MilestoneOp::Complete { milestone: r.clone(), reason: None });
    assert!(matches!(refused(answer(&keeper, &finish()).await), TaskRefusal::MilestoneWrongPhase { .. }));
    ok(answer(&keeper, &ms(&lead, MilestoneOp::Freeze { milestone: r.clone(), reason: "cut".into() })).await);
    let exception = MilestoneOp::GrantException { milestone: r.clone(), task: shipped.clone(), reason: "fix".into() };
    ok(answer(&keeper, &ms(&lead, exception)).await);
    applied(Some(answer(&keeper, &change(&human(), &shipped, TaskChange::closed(Resolution::Done, "in", None))).await));
    let (version, commit) = ("1.0".to_owned(), COMMIT.to_owned());
    let record = MilestoneOp::RecordCandidate {
        milestone: r.clone(),
        board: board("sq"),
        version: version.clone(),
        commit: commit.clone(),
    };
    ok(answer(&keeper, &ms(&lead, record)).await);
    assert_eq!(milestone(stores, &r).await.milestone.phase, MilestonePhase::ReleaseCandidate);
    assert!(matches!(refused(answer(&keeper, &finish()).await), TaskRefusal::BoardNotReady { .. }), "not signed off");
    let verify = MilestoneOp::VerifyCandidate {
        milestone: r.clone(),
        board: board("sq"),
        version: version.clone(),
        commit: commit.clone(),
        verified_tasks: BTreeSet::from([shipped.clone()]),
        observed_at: Utc::now(),
        note: None,
    };
    ok(answer(&keeper, &ms(&lead, verify)).await);
    let sign =
        MilestoneOp::SignOffCandidate { milestone: r.clone(), board: board("sq"), version, commit, reason: None };
    ok(answer(&keeper, &ms(&lead, sign)).await);
    ok(answer(&keeper, &finish()).await);
    assert_eq!(milestone(stores, &r).await.milestone.phase, MilestonePhase::Complete);
    assert_eq!(focus_of(stores, "sq").await, None);
}

#[tokio::test]
async fn what_a_stopped_keeper_left_pending_is_settled_once_before_any_answer() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let first = keeper(&js).await;
    let stores = first.stores();
    let lead = ant("dev-a");
    let (m, _) = milestone_applied(answer(&first, &ms(&lead, create_ms("Now", "sq", None))).await);
    let (later, _) = milestone_applied(answer(&first, &ms(&lead, create_ms("Later", "sq", None))).await);
    let task = task_on(&first, "sq", "Moves").await;
    let scope = MilestoneOp::ScopeAdd { milestone: m.clone(), tasks: vec![task.clone()], blocker: false, reason: None };
    milestone_applied(answer(&first, &ms(&lead, scope)).await);

    // A keeper stores an activation and stops before focusing the board.
    let activate = ms(&lead, MilestoneOp::Activate { milestone: m.clone(), reason: None });
    first_write_only(&js, &activate).await;
    assert_eq!(milestone(stores, &m).await.pending.len(), 1);
    assert_eq!(focus_of(stores, "sq").await, None);

    // The next keeper settles it before answering the repeat, as first.
    let second = keeper(&js).await;
    let (id, last) = milestone_applied(answer(&second, &activate).await);
    assert_eq!(id, m);
    assert_eq!(focus_of(stores, "sq").await, Some(m.clone()));
    let settled = milestone(stores, &m).await;
    assert!(settled.pending.is_empty());
    assert!(matches!(settled.event.change, MilestoneChange::Settled { origin_seq, .. } if origin_seq == last));

    // A carryover stopped after its first write arrives once, however many keepers repair.
    let carry = ms(
        &lead,
        MilestoneOp::CarryOver {
            milestone: m.clone(),
            tasks: vec![task.clone()],
            to: Some(later.clone()),
            reason: "next".into(),
            approvals: BTreeMap::new(),
            candidate_decisions: BTreeMap::new(),
        },
    );
    first_write_only(&js, &carry).await;
    assert!(!milestone(stores, &later).await.milestone.scope.contains_key(&task), "not arrived yet");
    let (third, fourth) = (keeper(&js).await, keeper(&js).await);
    let (x, y) = tokio::join!(third.repair(), fourth.repair());
    x.unwrap();
    y.unwrap();
    milestone_applied(answer(&second, &carry).await);
    let arrivals = records(stores, &later).await;
    assert_eq!(arrivals.iter().filter(|r| matches!(r.event.change, MilestoneChange::CarriedOverIn { .. })).count(), 1);
    assert!(arrivals.last().unwrap().milestone.scope.contains_key(&task));
    assert!(milestone(stores, &m).await.pending.is_empty());
}

#[tokio::test]
async fn a_removal_applies_only_its_previewed_digest_and_creates_its_follow_ups_once() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let first = keeper(&js).await;
    let stores = first.stores();
    let (m, merged) = merged_in_scope(&first).await;
    let remove = |digest| removal(&m, &merged, digest, &["Revert the merged work"]);
    let stale = refused(answer(&first, &remove(format!("sha256:{}", "0".repeat(64)))).await);
    assert!(matches!(stale, TaskRefusal::RemovalPreviewInvalidated { .. }), "{stale:?}");
    assert!(milestone(stores, &m).await.milestone.scope.contains_key(&merged), "nothing removed");

    let digest = preview_digest(stores, &m, &merged).await;

    // A keeper stores the removal and stops before creating the revert task; the next one creates it once.
    let ask = remove(digest);
    first_write_only(&js, &ask).await;
    let second = keeper(&js).await;
    let TaskOutcome::MilestoneApplied { created_tasks, .. } = answer(&second, &ask).await else { panic!() };
    assert_eq!(created_tasks.len(), 1);
    let revert = &created_tasks[0];
    let history = stores.task(revert).await.unwrap().unwrap();
    assert_eq!((history.events.len(), history.task.title.as_str()), (1, "Revert the merged work"));
    assert_eq!(history.events[0].1.by, UserId::keeper());
    let removed = milestone(stores, &m).await.milestone;
    assert!(!removed.scope.contains_key(&merged));
    assert_eq!(removed.removals.len(), 1);
    assert_eq!(removed.removals[0].created_tasks, created_tasks);
    assert_eq!(removed.exposures.len(), 1, "an exposure is kept for the removed task");
    let TaskOutcome::MilestoneApplied { created_tasks: again, .. } = answer(&first, &ask).await else { panic!() };
    assert_eq!(again, created_tasks, "a repeat to another keeper is answered as first");
}

#[tokio::test]
async fn a_task_write_losing_its_race_to_a_removal_takes_no_reserved_id_nor_passes_for_its_follow_up() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let (m, merged) = merged_in_scope(&keeper).await;
    let remove = removal(&m, &merged, preview_digest(stores, &m, &merged).await, &["Revert the merged work"]);
    let (put, _) = first_write(&js, &remove).await;
    let reserved = pending_follow_ups(&MilestoneRecord::read(&put.payload, &m, 1).unwrap());
    let [reserved] = reserved.as_slice() else { panic!("{reserved:?}") };

    // A create whose id would be the reserved one, its first write losing to the removal's record.
    let mut create = create_on("sq", &human(), "Unrelated", |_| {});
    let short = reserved.to_string().rsplit_once('-').unwrap().1.to_owned();
    let low = short.chars().rev().fold(0, |n, c| n * 36 + u64::from(c.to_digit(36).unwrap()));
    create.id = Uuid::from_u64_pair(7, low);
    keeper.rival(put);
    let (created, _) = applied(Some(answer(&keeper, &create).await));
    assert_ne!(&created, reserved);
    assert_eq!(stores.task(&created).await.unwrap().unwrap().task.title, "Unrelated");
    let revert = stores.task(reserved).await.unwrap().unwrap();
    assert_eq!((revert.events.len(), revert.task.title.as_str()), (1, "Revert the merged work"));
    let settled = milestone(stores, &m).await;
    assert!(
        matches!(&settled.event.change, MilestoneChange::Settled { created_tasks, .. } if created_tasks == std::slice::from_ref(reserved))
    );
    let TaskOutcome::MilestoneApplied { created_tasks, .. } = answer(&keeper, &remove).await else { panic!() };
    assert_eq!(&created_tasks, std::slice::from_ref(reserved));
}

#[tokio::test]
async fn a_reconciliation_over_its_cap_answers_nothing_until_a_repeat_settles_the_rest() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await.with_reconcile_writes(1);
    let stores = keeper.stores();
    let (m, merged) = merged_in_scope(&keeper).await;
    let remove = removal(&m, &merged, preview_digest(stores, &m, &merged).await, &["Revert one", "Revert two"]);
    first_write_only(&js, &remove).await;
    let reserved = pending_follow_ups(&milestone(stores, &m).await);
    assert_eq!(reserved.len(), 2);

    // Each answer makes one write and, with changes still pending, answers nothing.
    for made in 1..=2 {
        assert!(keeper.answer(&remove).await.is_err(), "no answer on a half-made log");
        let held = futures::future::join_all(reserved.iter().map(|id| stores.task(id))).await;
        assert_eq!(held.into_iter().filter(|t| t.as_ref().unwrap().is_some()).count(), made);
        assert!(!milestone(stores, &m).await.pending.is_empty());
    }
    // The third settles the change and answers it whole.
    let TaskOutcome::MilestoneApplied { created_tasks, skipped_follow_ups, .. } = answer(&keeper, &remove).await else {
        panic!()
    };
    assert_eq!(created_tasks, reserved);
    assert!(skipped_follow_ups.is_empty());
    assert!(milestone(stores, &m).await.pending.is_empty());
}

#[tokio::test]
async fn a_follow_up_the_log_refuses_is_recorded_skipped_and_answered_with_why() {
    let Some(server) = NatsServer::start() else { return };
    let (_client, js) = bus_with_board(&server).await;
    let keeper = keeper(&js).await;
    let stores = keeper.stores();
    let (m, merged) = merged_in_scope(&keeper).await;
    let mut remove = removal(&m, &merged, preview_digest(stores, &m, &merged).await, &["Revert", "Blocked on nothing"]);
    let missing: TaskId = "sq-zzzzzz".parse().unwrap();
    let TaskOp::Milestone(MilestoneOp::RemoveTasks { removal, .. }) = &mut remove.op else { unreachable!() };
    removal.follow_ups[1].draft.deps.push(Dependency { kind: DepKind::Blocks, on: missing.clone() });

    let TaskOutcome::MilestoneApplied { created_tasks, skipped_follow_ups, .. } = answer(&keeper, &remove).await else {
        panic!()
    };
    let [revert] = created_tasks.as_slice() else { panic!("{created_tasks:?}") };
    assert_eq!(stores.task(revert).await.unwrap().unwrap().task.title, "Revert");
    let [skipped] = skipped_follow_ups.as_slice() else { panic!("{skipped_follow_ups:?}") };
    assert_eq!(skipped.refusal, TaskRefusal::NoSuchTask { task: missing });
    assert!(stores.task(&skipped.id).await.unwrap().is_none());
    let settled = milestone(stores, &m).await;
    assert!(settled.pending.is_empty());
    assert!(
        matches!(&settled.event.change, MilestoneChange::Settled { skipped, .. } if skipped == &skipped_follow_ups)
    );
    let again = Keeper::open(&js, None).await.unwrap().with_activation();
    let TaskOutcome::MilestoneApplied { skipped_follow_ups: repeated, .. } = answer(&again, &remove).await else {
        panic!()
    };
    assert_eq!(repeated, skipped_follow_ups, "a repeat to another keeper is answered as first");
}
