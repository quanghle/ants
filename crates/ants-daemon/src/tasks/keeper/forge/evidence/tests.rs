//! What a removal shows of its work and how a watched pull request's observations move its milestone: the bus forge
//! read only while fresh and on its origin, the three kinds of evidence kept apart and bound to the board's exact
//! target, the preview's digest moving with what it binds and not with heartbeats, and disarms left to do again on a
//! new head or a re-arm, never on what cannot be observed, and once on a closed pull request reopened, however often
//! (`docs/design/milestones.md` §6, the ants-nu3.8.1 matrix).

use ants_proto::ContainmentAttestation;
use ants_proto::{
    DisarmAcceptedRisk, DisarmObservation, DisarmResolution, MilestoneEvent, MilestoneId, RemovalKind, RemovalRecord,
    ResolvedBranchTip,
};
use serde_json::{Value, json};

use super::*;

const BASE: &str = "https://hub.example";
const H1: &str = "1111111111111111111111111111111111111111";
const H2: &str = "2222222222222222222222222222222222222222";
const MERGE: &str = "3333333333333333333333333333333333333333";
const TIP1: &str = "4444444444444444444444444444444444444444";
const TIP2: &str = "5555555555555555555555555555555555555555";
const RC: &str = "6666666666666666666666666666666666666666";

fn at(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

fn now() -> DateTime<Utc> {
    at("2026-12-16T12:00:00Z")
}

fn mins(n: i64) -> TimeDelta {
    TimeDelta::minutes(n)
}

fn board(s: &str) -> BoardPrefix {
    s.parse().unwrap()
}

fn tid(s: &str) -> TaskId {
    s.parse().unwrap()
}

fn user(s: &str) -> UserId {
    s.parse().unwrap()
}

fn acts(user: &UserId, _: &BoardPrefix) -> bool {
    matches!(user.as_str(), "quang" | "ganondorf")
}

fn url(repo: &str, n: u64) -> String {
    format!("{BASE}/{repo}#{n}")
}

/// The forge's state with its announcement put `age` ago, covering what was committed until then.
fn forge(age: TimeDelta) -> State {
    let mut state = State::default();
    let meta = json!({
        "base_url": BASE, "covered": (now() - age).to_rfc3339(), "account": "quang",
        "boards_covered": (now() - age - mins(1)).to_rfc3339(),
    });
    assert!(state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now() - age));
    state
}

fn put_pull(state: &mut State, repo: &str, n: u64, fields: Value) {
    let mut value = json!({
        "source": "s1", "at": "2026-12-16T11:00:00Z", "base_url": BASE, "repo": repo, "pull": n,
        "url": url(repo, n), "head": H1, "state": "open", "blockers": [], "reviews": [],
    });
    for (k, v) in fields.as_object().unwrap() {
        value[k] = v.clone();
    }
    let key = format!("pull.{}.{n}", repo.replace('/', "."));
    assert!(state.take(&key, Some(&serde_json::to_vec(&value).unwrap()), now()));
}

fn readiness(arm: &str) -> Value {
    json!({"merge_readiness": {"eligibility": "eligible", "arm": arm}})
}

fn task(id: &str, links: Value) -> Task {
    serde_json::from_value(json!({
        "id": id, "title": "Work", "kind": "task", "priority": 2, "state": "open", "attempts": 0, "misses": 0,
        "created_by": "quang", "created_at": "2026-12-15T08:00:00Z", "updated_at": "2026-12-15T09:00:00Z",
        "links": links,
    }))
    .unwrap()
}

fn pr_link(url: &str, merged: Option<Value>) -> Value {
    let mut link = json!({"kind": "pull_request", "url": url});
    if let Some(merged) = merged {
        link["merged"] = merged;
    }
    link
}

/// A milestone built by its records, through the fold the keeper replays.
struct Ledger {
    m: Milestone,
}

impl Ledger {
    fn new() -> Self {
        let created = MilestoneChange::Created {
            name: "0.9".to_owned(),
            owner_board: board("ants"),
            release_version: Some("0.9.0".to_owned()),
            local_owner: user("quang"),
        };
        let m = Milestone::created(&event(created), 1).unwrap();
        Self { m }
    }

    fn apply(&mut self, change: MilestoneChange) -> u64 {
        let seq = self.m.last_seq + 1;
        self.m.apply(&event(change), seq).unwrap();
        seq
    }

    fn target(&mut self, repo: &str, tip: Option<(&str, DateTime<Utc>)>) {
        let tip = tip.map(|(sha, as_of)| ResolvedBranchTip {
            sha: sha.to_owned(),
            as_of,
            recorded_by: user("quang"),
            recorded_at: as_of,
        });
        self.apply(MilestoneChange::BoardTargetSet {
            board: board("ants"),
            repo: format!("{BASE}/{repo}"),
            branch: "main".to_owned(),
            tip,
        });
    }

    fn attest(&mut self, task: &str, pr_url: &str, landing: &str, by: &str, observed_at: DateTime<Utc>) {
        let target = self.m.boards[&board("ants")].evidence_target();
        self.apply(MilestoneChange::ContainmentAttested {
            attestation: ContainmentAttestation {
                board: board("ants"),
                task: tid(task),
                pr_url: pr_url.to_owned(),
                landing_commit: landing.to_owned(),
                target,
                attested_by: user(by),
                observed_at,
                recorded_at: observed_at,
                note: None,
            },
        });
    }

    fn candidate(&mut self, commit: &str) {
        self.apply(MilestoneChange::CandidateRecorded {
            board: board("ants"),
            version: "0.9.0-rc.1".to_owned(),
            commit: commit.to_owned(),
        });
    }

    fn remove(&mut self, task: &Task, evidence: TaskRemovalEvidence, request_exclusion: bool) -> u64 {
        let record = RemovalRecord {
            removal_seq: 0,
            task: task.id.clone(),
            board: task.id.board(),
            kind: RemovalKind::RemoveTasks,
            by: user("quang"),
            at: now(),
            reason: "deferred".to_owned(),
            request_exclusion,
            preview_digest: format!("sha256:{}", "0".repeat(64)),
            was_blocker: false,
            work_state_at_apply: work_state(task, &evidence),
            evidence_at_apply: evidence,
            approval: None,
            candidate_decision: None,
            created_tasks: Vec::new(),
        };
        self.apply(MilestoneChange::TasksRemoved { removals: vec![record] })
    }

    fn watched(&self, removal_seq: u64, task: &str, pr_url: &str) -> &ants_proto::WatchedPr {
        &self.m.exposure(&tid(task), Some(removal_seq)).unwrap().watched_prs[pr_url]
    }

    /// Classify an observation and fold what it makes; the records made.
    fn see(&mut self, removal_seq: u64, task: &str, pr_url: &str, seen: PullObservation) -> Vec<MilestoneChange> {
        let watch = WatchObservation {
            milestone: self.m.id.clone(),
            removal_seq,
            task: tid(task),
            pr_url: pr_url.to_owned(),
            seen,
        };
        let changes = watch_changes(&self.m, &watch, now()).expect("the watch exists");
        for change in &changes {
            self.apply(change.clone());
        }
        changes
    }
}

fn event(change: MilestoneChange) -> MilestoneEvent {
    MilestoneEvent {
        milestone: "ms-k4p".parse::<MilestoneId>().unwrap(),
        by: user("quang"),
        at: now(),
        request: None,
        change,
    }
}

fn evidence(state: Option<&State>, ledger: &Ledger, task: &Task) -> TaskRemovalEvidence {
    task_evidence(&ForgeView::new(state, now()), &acts, &ledger.m, &task.id.board(), task)
}

fn reason<T>(slot: &EvidenceSlot<T>) -> Option<Why> {
    match slot {
        EvidenceSlot::Known(_) => None,
        EvidenceSlot::Unknown { reason } => *reason,
    }
}

// --- observe: the bus forge, fresh, on its origin -----------------------------------------------------------------

#[test]
fn a_pull_request_is_observed_only_on_a_fresh_announcement_of_its_own_forge() {
    let pr = url("quang/ants", 7);
    let unobservable = |reason| PullObservation::Unobservable { reason };
    assert_eq!(observe(&ForgeView::new(None, now()), &pr), unobservable(Why::NoForgeOnBus));
    assert_eq!(observe(&ForgeView::new(Some(&State::default()), now()), &pr), unobservable(Why::NoForgeOnBus));

    let mut stale = forge(FRESH);
    put_pull(&mut stale, "quang/ants", 7, readiness("armed"));
    assert_eq!(observe(&ForgeView::new(Some(&stale), now()), &pr), unobservable(Why::ForgeStale));
    let mut ahead = forge(-mins(1));
    put_pull(&mut ahead, "quang/ants", 7, readiness("armed"));
    assert_eq!(observe(&ForgeView::new(Some(&ahead), now()), &pr), unobservable(Why::ForgeStale));

    let mut state = forge(mins(4));
    put_pull(&mut state, "quang/ants", 7, readiness("armed"));
    let view = ForgeView::new(Some(&state), now());
    for external in ["https://github.com/quang/ants/pull/7", "https://other.example/quang/ants#7"] {
        assert_eq!(observe(&view, external), unobservable(Why::ExternalForgeHost), "{external}");
    }
    assert_eq!(observe(&view, &url("quang/ants", 8)), unobservable(Why::PullMissingFromForgeState));
    let open =
        PullObservation::Open { head: H1.to_owned(), arm: ObservableArmState::Armed, observed_at: now() - mins(4) };
    assert_eq!(observe(&view, &pr), open);
    assert_eq!(observe(&view, &format!("{BASE}/quang/ants/pulls/7")), open, "the page form is the same pull request");
}

#[test]
fn each_field_of_readiness_that_cannot_be_read_is_unknown_never_unarmed() {
    let mut state = forge(mins(1));
    let cases = [
        (readiness("armed"), ObservableArmState::Armed),
        (readiness("queued"), ObservableArmState::Queued),
        (
            json!({"merge_readiness": {"eligibility": "unknown", "arm": "unarmed", "unarmed_reason": "cancelled"}}),
            ObservableArmState::Unarmed { reason: Some(ants_proto::forge::ForgeUnarmedReason::Cancelled) },
        ),
        (json!({"merge_readiness": {"eligibility": "unknown", "arm": "armed"}}), ObservableArmState::Armed),
        (readiness("whatever"), ObservableArmState::Unknown),
        (json!({"merge_readiness": {"eligibility": 3, "arm": "armed"}}), ObservableArmState::Unknown),
        (json!({}), ObservableArmState::Unknown),
    ];
    for (n, (fields, arm)) in cases.into_iter().enumerate() {
        let n = n as u64 + 1;
        put_pull(&mut state, "quang/ants", n, fields);
        let seen = observe(&ForgeView::new(Some(&state), now()), &url("quang/ants", n));
        assert!(matches!(&seen, PullObservation::Open { arm: a, .. } if *a == arm), "{n}: {seen:?}");
    }
}

#[test]
fn the_same_number_in_two_repositories_and_a_renamed_account_never_mix() {
    let mut state = forge(mins(1));
    put_pull(&mut state, "quang/ants", 12, json!({"state": "landed", "head": H1, "merge_sha": MERGE}));
    put_pull(&mut state, "other/ants", 12, json!({"head": H2}));
    let rename = json!({"source": "s1", "old": "acme", "new": "quang"});
    state.take("rename.acme", Some(&serde_json::to_vec(&rename).unwrap()), now());
    let view = ForgeView::new(Some(&state), now());

    let PullObservation::Landed { repo, merge_sha, observed_at, .. } = observe(&view, &url("quang/ants", 12)) else {
        panic!("quang/ants#12 landed");
    };
    assert_eq!((repo.as_str(), merge_sha.as_deref()), (format!("{BASE}/quang/ants").as_str(), Some(MERGE)));
    assert_eq!(observed_at, now() - mins(1));
    assert!(matches!(observe(&view, &url("acme/ants", 12)), PullObservation::Landed { repo: r, .. } if r == repo));
    let PullObservation::Open { head, observed_at, .. } = observe(&view, &url("other/ants", 12)) else {
        panic!("other/ants#12 is open");
    };
    assert_eq!(head, H2);
    assert_eq!(observed_at, now() - mins(2), "another account's board is covered as far as boards_covered");

    // An attestation on quang/ants#12 is no evidence on other/ants#12, nor on a target of another repository.
    let mut ledger = Ledger::new();
    ledger.target("quang/ants", Some((TIP1, now() - mins(1))));
    ledger.attest("ants-a1", &url("quang/ants", 12), MERGE, "quang", now() - mins(1));
    let ours = task("ants-a1", json!([pr_link(&url("quang/ants", 12), None)]));
    let theirs = task("ants-a2", json!([pr_link(&url("other/ants", 12), None)]));
    assert!(evidence(Some(&state), &ledger, &ours).prs[0].contained.known().is_some());
    assert_eq!(reason(&evidence(Some(&state), &ledger, &theirs).prs[0].contained), Some(Why::LandingCommitUnknown));
    ledger.target("quang/anthub", Some((TIP1, now() - mins(1))));
    assert_eq!(reason(&evidence(Some(&state), &ledger, &ours).prs[0].contained), Some(Why::TargetMismatch));
}

// --- the three kinds of evidence ---------------------------------------------------------------------------------

#[test]
fn containment_is_bound_to_the_exact_tip_while_fresh_and_to_a_candidate_without_expiry() {
    let mut state = forge(mins(1));
    let pr = url("quang/ants", 7);
    put_pull(&mut state, "quang/ants", 7, json!({"state": "landed", "head": H1, "merge_sha": MERGE}));
    let t = task("ants-a1", json!([pr_link(&pr, None)]));
    let mut ledger = Ledger::new();
    assert_eq!(evidence(Some(&state), &ledger, &t).board_target, EvidenceTarget::Unset);
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).prs[0].contained), Some(Why::TargetUnset));
    ledger.target("quang/ants", None);
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).prs[0].contained), Some(Why::BranchTipUnresolved));
    ledger.target("quang/ants", Some((TIP1, now() - mins(2))));
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).prs[0].contained), Some(Why::AttestationMissing));
    ledger.attest("ants-a1", &pr, MERGE, "quang", now() - mins(1));
    let known = evidence(Some(&state), &ledger, &t);
    let contained = known.prs[0].contained.known().expect("attested on the current tip");
    assert_eq!((contained.landing_commit.as_str(), &contained.target), (MERGE, &known.board_target));

    // 15 minutes on, the tip and the attestation are stale, the landing known from the task's link.
    let linked = task("ants-a1", json!([pr_link(&pr, Some(json!({"head": H1, "merge": MERGE})))]));
    let later = ForgeView::new(None, now() + mins(13));
    let stale = task_evidence(&later, &acts, &ledger.m, &board("ants"), &linked);
    assert_eq!(reason(&stale.prs[0].contained), Some(Why::EvidenceStale));

    // The branch moved: the attestation names a tip that is no longer the target.
    ledger.apply(MilestoneChange::BranchTipRecorded {
        board: board("ants"),
        tip: ResolvedBranchTip { sha: TIP2.to_owned(), as_of: now(), recorded_by: user("quang"), recorded_at: now() },
    });
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).prs[0].contained), Some(Why::TargetMismatch));

    // A candidate is pinned: the landing stays shown beside it, the branch's attestation no longer counts.
    ledger.candidate(RC);
    let pinned = evidence(Some(&state), &ledger, &t);
    assert!(matches!(pinned.board_target, EvidenceTarget::Candidate { ref commit, .. } if commit == RC));
    assert!(pinned.prs[0].landed.as_ref().and_then(EvidenceSlot::known).is_some());
    assert_eq!(reason(&pinned.prs[0].contained), Some(Why::TargetMismatch));
    ledger.attest("ants-a1", &pr, MERGE, "quang", now() - mins(1));
    let days_later = ForgeView::new(Some(&state), now() + TimeDelta::days(3));
    let lasting = task_evidence(&days_later, &acts, &ledger.m, &board("ants"), &linked);
    assert!(lasting.prs[0].contained.known().is_some(), "a candidate is immutable: no expiry");
}

#[test]
fn a_squash_binds_the_merge_commit_and_neither_a_revert_nor_a_cherry_pick_shows_code_left_out() {
    let mut state = forge(mins(1));
    let pr = url("quang/ants", 7);
    put_pull(&mut state, "quang/ants", 7, json!({"state": "landed", "head": H1, "merge_sha": MERGE}));
    let t = task("ants-a1", json!([pr_link(&pr, None)]));
    let mut ledger = Ledger::new();
    ledger.target("quang/ants", Some((TIP1, now() - mins(1))));

    // Squash: the head is no ancestor of the target; an attestation on it is no evidence.
    ledger.attest("ants-a1", &pr, H1, "quang", now() - mins(1));
    let squash = evidence(Some(&state), &ledger, &t);
    let landed = squash.prs[0].landed.as_ref().and_then(EvidenceSlot::known).unwrap();
    assert_eq!((landed.landing_commit.as_deref(), landed.head.as_deref()), (Some(MERGE), Some(H1)));
    assert_eq!(landed.source, LandedSource::ForgeBusState);
    assert_eq!(landed.branch, None, "the bus forge does not say the branch; never the board target's");
    assert_eq!(reason(&squash.prs[0].contained), Some(Why::AttestationMissing));

    // Landed with no landing commit known: containment cannot be judged.
    put_pull(&mut state, "quang/ants", 7, json!({"state": "landed", "head": H1}));
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).prs[0].contained), Some(Why::LandingCommitUnknown));

    // A revert keeps the history: landed and contained stay, only a verified candidate speaks to contents.
    put_pull(&mut state, "quang/ants", 7, json!({"state": "landed", "head": H1, "merge_sha": MERGE}));
    ledger.attest("ants-a1", &pr, MERGE, "quang", now() - mins(1));
    let reverted = evidence(Some(&state), &ledger, &t);
    assert!(reverted.prs[0].contained.known().is_some());
    assert_eq!(reason(&reverted.verified_in_candidate), Some(Why::CandidateNotPinned));

    // A cherry-pick of a closed pull request: no landing, no ancestry, nothing said of exclusion.
    put_pull(&mut state, "quang/ants", 8, json!({"state": "closed"}));
    let picked = task("ants-a2", json!([pr_link(&url("quang/ants", 8), None)]));
    let picked = evidence(Some(&state), &ledger, &picked);
    assert_eq!((picked.prs[0].pr_state, &picked.prs[0].landed), (ObservedPrState::Closed, &None));
    assert_eq!(reason(&picked.prs[0].contained), Some(Why::LandingCommitUnknown));

    for shown in [squash, reverted, picked] {
        let text = serde_json::to_string(&shown).unwrap();
        for word in ["excluded", "not_merged", "not_contained", "left_out"] {
            assert!(!text.contains(word), "{word} in {text}");
        }
    }
}

#[test]
fn a_landing_the_task_records_stands_when_the_forge_cannot_be_read() {
    let pr = url("quang/ants", 7);
    let merged = json!({"head": H1, "merge": MERGE});
    let t = task("ants-a1", json!([pr_link(&pr, Some(merged)), pr_link(&format!("{BASE}/quang/ants/pulls/7"), None)]));
    let missing = forge(mins(1));
    let shown = evidence(Some(&missing), &Ledger::new(), &t);
    assert_eq!(shown.prs.len(), 1, "one pull request named in two forms is one");
    let landed = shown.prs[0].landed.as_ref().and_then(EvidenceSlot::known).unwrap();
    assert_eq!((landed.source, landed.landing_commit.as_deref()), (LandedSource::TaskLogLink, Some(MERGE)));
    assert_eq!(landed.repo, format!("{BASE}/quang/ants"));
    assert_eq!(landed.observed_at, t.updated_at);
    assert_eq!(shown.prs[0].pr_state, ObservedPrState::Landed);

    let open = task("ants-a2", json!([pr_link(&pr, None)]));
    let unknown = evidence(None, &Ledger::new(), &open);
    assert_eq!(unknown.prs[0].pr_state, ObservedPrState::Unknown);
    assert_eq!(unknown.prs[0].observable_arm, ObservableArmState::Unknown);
    assert_eq!(unknown.prs[0].landed.as_ref().and_then(reason), Some(Why::NoForgeOnBus));
    assert_eq!(work_state(&open, &unknown), RemovalWorkState::OpenPr, "a pull request not seen may still land");
}

#[test]
fn only_one_acting_for_the_board_makes_evidence_and_only_on_its_current_candidate() {
    let mut state = forge(mins(1));
    let pr = url("quang/ants", 7);
    put_pull(&mut state, "quang/ants", 7, json!({"state": "landed", "head": H1, "merge_sha": MERGE}));
    let t = task("ants-a1", json!([pr_link(&pr, None)]));
    let mut ledger = Ledger::new();
    ledger.target("quang/ants", Some((TIP1, now() - mins(1))));
    ledger.attest("ants-a1", &pr, MERGE, "rando", now() - mins(1));
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).prs[0].contained), Some(Why::AttestationUnauthorized));

    ledger.candidate(RC);
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).verified_in_candidate), Some(Why::CandidateUnverified));
    let verify = |tasks: &[&str]| MilestoneChange::CandidateVerified {
        board: board("ants"),
        version: "0.9.0-rc.1".to_owned(),
        commit: RC.to_owned(),
        verified_tasks: tasks.iter().map(|t| tid(t)).collect(),
        observed_at: now() - mins(1),
        note: None,
    };
    ledger.apply(verify(&["ants-a9"]));
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).verified_in_candidate), Some(Why::NotNamedInVerification));
    ledger.apply(verify(&["ants-a1"]));
    let verified = evidence(Some(&state), &ledger, &t);
    assert_eq!(verified.verified_in_candidate.known().unwrap().verified_by, user("quang"));
    assert_eq!(work_state(&t, &verified), RemovalWorkState::Candidate);

    let not_lead = |u: &UserId, b: &BoardPrefix| u.as_str() != "quang" && acts(u, b);
    let shown = task_evidence(&ForgeView::new(Some(&state), now()), &not_lead, &ledger.m, &board("ants"), &t);
    assert_eq!(reason(&shown.verified_in_candidate), Some(Why::VerificationUnauthorized), "asked again at each read");

    ledger.remove(
        &task("ants-a5", json!([])),
        TaskRemovalEvidence {
            board_target: EvidenceTarget::Unset,
            prs: Vec::new(),
            verified_in_candidate: EvidenceSlot::unknown(Why::CandidateNotPinned),
        },
        false,
    );
    assert_eq!(reason(&evidence(Some(&state), &ledger, &t).verified_in_candidate), Some(Why::CandidateInvalidated));
}

// --- the preview's digest ----------------------------------------------------------------------------------------

#[test]
fn the_digest_moves_with_what_the_preview_binds_and_not_with_heartbeats() {
    let pr = url("quang/ants", 7);
    let t = task("ants-a1", json!([pr_link(&pr, None)]));
    let mut ledger = Ledger::new();
    ledger.target("quang/ants", Some((TIP1, now() - mins(1))));
    let digest_of = |state: &State, ledger: &Ledger, t: &Task, seq: u64, deps: Vec<(TaskId, u64)>, excl: bool| {
        let tasks = [DigestTask { task: t, task_seq: seq, dependents: deps }];
        preview_digest(&ForgeView::new(Some(state), now()), &acts, &ledger.m, &tasks, excl).1
    };
    let mut state = forge(mins(1));
    put_pull(&mut state, "quang/ants", 7, readiness("armed"));
    let deps = vec![(tid("web-w7"), 40), (tid("ants-a2"), 30)];
    let first = digest_of(&state, &ledger, &t, 10, deps.clone(), true);
    assert!(first.strip_prefix("sha256:").is_some_and(|hex| hex.len() == 64 && is_lower_hex(hex)), "{first}");

    // Heartbeats: the announcement put again and covering more, while fresh; dependents named in another order.
    let mut beat = forge(TimeDelta::seconds(5));
    put_pull(
        &mut beat,
        "quang/ants",
        7,
        json!({"at": "2026-12-16T11:59:00Z", "merge_readiness": {"eligibility": "eligible", "arm": "armed"}}),
    );
    let reversed: Vec<_> = deps.iter().rev().cloned().collect();
    assert_eq!(digest_of(&beat, &ledger, &t, 10, reversed, true), first);

    let mut changed = Vec::new();
    changed.push(("exclusion", digest_of(&state, &ledger, &t, 10, deps.clone(), false)));
    changed.push(("task", digest_of(&state, &ledger, &t, 11, deps.clone(), true)));
    changed.push(("dependents", digest_of(&state, &ledger, &t, 10, vec![(tid("web-w7"), 41)], true)));
    let mut moved = forge(mins(1));
    put_pull(
        &mut moved,
        "quang/ants",
        7,
        json!({"head": H2, "merge_readiness": {"eligibility": "eligible", "arm": "armed"}}),
    );
    changed.push(("head", digest_of(&moved, &ledger, &t, 10, deps.clone(), true)));
    let mut unarmed = forge(mins(1));
    put_pull(
        &mut unarmed,
        "quang/ants",
        7,
        json!({"merge_readiness": {"eligibility": "eligible", "arm": "unarmed", "unarmed_reason": "cancelled"}}),
    );
    changed.push(("arm", digest_of(&unarmed, &ledger, &t, 10, deps.clone(), true)));
    let mut landed = forge(mins(1));
    put_pull(&mut landed, "quang/ants", 7, json!({"state": "landed", "merge_sha": MERGE}));
    changed.push(("landing", digest_of(&landed, &ledger, &t, 10, deps.clone(), true)));
    let mut stale = forge(FRESH);
    put_pull(&mut stale, "quang/ants", 7, readiness("armed"));
    changed.push(("forge gone stale", digest_of(&stale, &ledger, &t, 10, deps.clone(), true)));
    let mut tip = Ledger::new();
    tip.target("quang/ants", Some((TIP2, now() - mins(1))));
    changed.push(("tip", digest_of(&state, &tip, &t, 10, deps.clone(), true)));
    let mut attested = Ledger::new();
    attested.target("quang/ants", Some((TIP1, now() - mins(1))));
    attested.attest("ants-zz", &pr, MERGE, "quang", now());
    changed.push(("milestone record", digest_of(&state, &attested, &t, 10, deps, true)));
    for (what, digest) in changed {
        assert_ne!(digest, first, "{what} must invalidate the preview");
    }
}

fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// --- watching a removed task's pull requests ---------------------------------------------------------------------

fn open(head: &str, arm: ObservableArmState) -> PullObservation {
    PullObservation::Open { head: head.to_owned(), arm, observed_at: now() }
}

fn unarmed() -> ObservableArmState {
    ObservableArmState::Unarmed { reason: Some(ants_proto::forge::ForgeUnarmedReason::Cancelled) }
}

fn gone() -> PullObservation {
    PullObservation::Unobservable { reason: Why::ForgeStale }
}

/// A milestone with `ants-a1` removed asking for exclusion while its pull request was open at H1 with `arm`.
fn removed(arm: &str) -> (Ledger, u64, String) {
    let pr = url("quang/ants", 7);
    let mut state = forge(mins(1));
    put_pull(&mut state, "quang/ants", 7, readiness(arm));
    let mut ledger = Ledger::new();
    let t = task("ants-a1", json!([pr_link(&pr, None)]));
    let shown = evidence(Some(&state), &ledger, &t);
    let seq = ledger.remove(&t, shown, true);
    (ledger, seq, pr)
}

fn resolve(ledger: &mut Ledger, seq: u64, pr: &str, resolution: DisarmResolution) {
    ledger.apply(MilestoneChange::RemovalDisarmResolved {
        removal_seq: seq,
        task: tid("ants-a1"),
        pr_url: pr.to_owned(),
        resolution,
    });
}

fn observed(pr: &str, head: &str) -> DisarmResolution {
    DisarmResolution::ObservedDisarmed(DisarmObservation {
        pr_url: pr.to_owned(),
        head: head.to_owned(),
        by: user("quang"),
        observed_at: now(),
        recorded_at: now(),
        reason: "cancelled on the forge".to_owned(),
    })
}

fn accepted(ledger: &Ledger, seq: u64, pr: &str) -> DisarmResolution {
    let watched = ledger.watched(seq, "ants-a1", pr);
    DisarmResolution::AcceptedRisk(DisarmAcceptedRisk {
        pr_url: pr.to_owned(),
        head_at_decision: watched.last_head.clone(),
        arm_at_decision: watched.last_arm.clone(),
        by: user("quang"),
        decided_at: now(),
        reason: "ships disabled".to_owned(),
    })
}

fn reopened(changes: &[MilestoneChange]) -> Option<&DisarmTrigger> {
    changes.iter().find_map(|c| match c {
        MilestoneChange::RemovalDisarmReopened { trigger, .. } => Some(trigger),
        _ => None,
    })
}

fn pending(ledger: &Ledger, seq: u64, pr: &str) -> bool {
    matches!(ledger.watched(seq, "ants-a1", pr).disarm, Some(DisarmStatus::Pending { .. }))
}

#[test]
fn a_cancel_seen_on_the_bus_alone_leaves_the_disarm_to_do_and_unobservable_state_changes_nothing() {
    let (mut l, seq, pr) = removed("armed");
    assert!(matches!(
        l.watched(seq, "ants-a1", &pr).disarm,
        Some(DisarmStatus::Pending { trigger: DisarmTrigger::RemovalRequestedExclusion, .. })
    ));
    let changes = l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    assert!(matches!(changes.as_slice(), [MilestoneChange::RemovalPrObserved { .. }]));
    assert!(pending(&l, seq, &pr), "only a recorded resolution resolves a disarm");
    assert!(l.see(seq, "ants-a1", &pr, open(H1, unarmed())).is_empty(), "a heartbeat writes nothing");

    let changes = l.see(seq, "ants-a1", &pr, gone());
    assert!(matches!(
        changes.as_slice(),
        [MilestoneChange::RemovalPrObserved { head: None, arm: ObservableArmState::Unknown, .. }]
    ));
    assert!(l.see(seq, "ants-a1", &pr, gone()).is_empty());
    let watched = l.watched(seq, "ants-a1", &pr);
    assert_eq!((watched.last_head.as_deref(), &watched.watch_state), (Some(H1), &WatchedPrState::Active));
    assert!(pending(&l, seq, &pr));
}

#[test]
fn an_observed_disarm_reopens_on_a_re_arm_and_on_a_new_head_which_wins_over_the_arm() {
    let (mut l, seq, pr) = removed("armed");
    l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    resolve(&mut l, seq, &pr, observed(&pr, H1));
    assert!(l.see(seq, "ants-a1", &pr, open(H1, unarmed())).is_empty());
    let changes = l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Armed));
    assert_eq!(reopened(&changes), Some(&DisarmTrigger::ReArmedOnForge { arm: ObservableArmState::Armed }));
    assert!(pending(&l, seq, &pr));
    assert_eq!(l.watched(seq, "ants-a1", &pr).disarm_history.len(), 1);
    assert!(l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Armed)).is_empty(), "replayed, nothing twice");

    // Resolved again, then a new head pushed and armed in one read: the head change is the trigger.
    l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    resolve(&mut l, seq, &pr, observed(&pr, H1));
    let changes = l.see(seq, "ants-a1", &pr, open(H2, ObservableArmState::Queued));
    let head_changed = DisarmTrigger::HeadChanged { old_head: Some(H1.to_owned()), new_head: H2.to_owned() };
    assert_eq!(reopened(&changes), Some(&head_changed));
    let watched = l.watched(seq, "ants-a1", &pr);
    assert_eq!((watched.last_head.as_deref(), &watched.last_arm), (Some(H2), &ObservableArmState::Queued));
    assert_eq!(watched.disarm_history.len(), 2);
}

#[test]
fn an_accepted_risk_on_an_armed_pull_request_reopens_only_on_an_edge_through_unarmed_or_a_new_head() {
    let quiet: [&[PullObservation]; 3] = [
        &[open(H1, ObservableArmState::Armed)],
        &[open(H1, ObservableArmState::Queued)],
        &[gone(), open(H1, ObservableArmState::Armed)],
    ];
    for steps in quiet {
        let (mut l, seq, pr) = removed("armed");
        let risk = accepted(&l, seq, &pr);
        resolve(&mut l, seq, &pr, risk);
        for step in steps {
            assert_eq!(reopened(&l.see(seq, "ants-a1", &pr, step.clone())), None, "{steps:?}");
        }
        assert!(!pending(&l, seq, &pr));
    }
    let edges: [&[PullObservation]; 3] = [
        &[open(H1, unarmed()), open(H1, ObservableArmState::Armed)],
        &[open(H1, unarmed()), gone(), open(H1, ObservableArmState::Armed)],
        &[open(H2, ObservableArmState::Armed)],
    ];
    for steps in edges {
        let (mut l, seq, pr) = removed("armed");
        let risk = accepted(&l, seq, &pr);
        resolve(&mut l, seq, &pr, risk);
        let last = steps.len() - 1;
        for (n, step) in steps.iter().enumerate() {
            let reopens = reopened(&l.see(seq, "ants-a1", &pr, step.clone())).is_some();
            assert_eq!(reopens, n == last, "{steps:?} at {n}");
        }
    }
}

#[test]
fn a_head_pushed_while_pending_is_the_baseline_and_the_resolution_at_it_reopens_nothing() {
    let (mut l, seq, pr) = removed("unarmed");
    let changes = l.see(seq, "ants-a1", &pr, open(H2, unarmed()));
    assert!(reopened(&changes).is_none());
    assert!(matches!(changes.as_slice(), [MilestoneChange::RemovalPrObserved { .. }]));
    resolve(&mut l, seq, &pr, observed(&pr, H2));
    assert!(l.see(seq, "ants-a1", &pr, open(H2, unarmed())).is_empty());

    // On a forge not read fresh, an observed disarm at a newer head moves the baseline to it.
    let (mut l, seq, pr) = removed("unarmed");
    l.see(seq, "ants-a1", &pr, gone());
    resolve(&mut l, seq, &pr, observed(&pr, H2));
    assert_eq!(l.watched(seq, "ants-a1", &pr).last_head.as_deref(), Some(H2));
    assert_eq!(reopened(&l.see(seq, "ants-a1", &pr, open(H2, unarmed()))), None);

    // An accepted risk under a stale forge keeps the head it was decided at.
    let (mut l, seq, pr) = removed("unarmed");
    l.see(seq, "ants-a1", &pr, gone());
    let risk = accepted(&l, seq, &pr);
    resolve(&mut l, seq, &pr, risk);
    assert_eq!(reopened(&l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Armed))), None);
}

#[test]
fn a_late_landing_is_recorded_once_then_its_commit_learned() {
    let landing = |merge_sha: Option<&str>| PullObservation::Landed {
        repo: format!("{BASE}/quang/ants"),
        head: Some(H1.to_owned()),
        merge_sha: merge_sha.map(str::to_owned),
        branch: None,
        observed_at: now(),
    };
    for completed in [false, true] {
        let (mut l, seq, pr) = removed("armed");
        l.candidate(RC);
        if completed {
            l.apply(MilestoneChange::Completed { reason: None });
        }
        let changes = l.see(seq, "ants-a1", &pr, landing(None));
        assert!(matches!(
            changes.as_slice(),
            [MilestoneChange::RemovalLateMergeObserved { post_completion, .. }] if *post_completion == completed
        ));
        let candidate = l.m.boards[&board("ants")].candidate.as_ref().unwrap();
        assert_eq!(candidate.invalidated.is_some(), !completed, "a finished candidate record is never touched");
        assert!(l.see(seq, "ants-a1", &pr, landing(None)).is_empty());
        let changes = l.see(seq, "ants-a1", &pr, landing(Some(MERGE)));
        assert!(
            matches!(changes.as_slice(), [MilestoneChange::RemovalLandingCommitLearned { merge_sha, .. }] if merge_sha == MERGE)
        );
        assert!(l.see(seq, "ants-a1", &pr, landing(Some(MERGE))).is_empty());
        let exposure = l.m.exposure(&tid("ants-a1"), Some(seq)).unwrap();
        assert_eq!(exposure.late_merges.len(), 1);
        assert_eq!(exposure.late_merges[0].merge_sha.as_deref(), Some(MERGE));
    }
}

#[test]
fn a_watch_the_milestone_does_not_hold_is_refused() {
    let (l, seq, pr) = removed("armed");
    for (removal_seq, task, pr_url) in
        [(seq + 1, "ants-a1", pr.clone()), (seq, "ants-a2", pr), (seq, "ants-a1", url("quang/ants", 9))]
    {
        let watch = WatchObservation { milestone: l.m.id.clone(), removal_seq, task: tid(task), pr_url, seen: gone() };
        assert_eq!(watch_changes(&l.m, &watch, now()), None);
    }
}

fn closed() -> PullObservation {
    PullObservation::Closed { observed_at: now() }
}

fn landing() -> PullObservation {
    PullObservation::Landed {
        repo: format!("{BASE}/quang/ants"),
        head: Some(H1.to_owned()),
        merge_sha: Some(MERGE.to_owned()),
        branch: None,
        observed_at: now(),
    }
}

#[test]
fn a_pull_request_closed_then_reopened_is_watched_again_and_its_landing_recorded() {
    let (mut l, seq, pr) = removed("armed");
    l.candidate(RC);
    let changes = l.see(seq, "ants-a1", &pr, closed());
    assert!(matches!(changes.as_slice(), [MilestoneChange::RemovalPrClosed { .. }]));
    assert!(l.see(seq, "ants-a1", &pr, closed()).is_empty());
    assert!(l.see(seq, "ants-a1", &pr, gone()).is_empty(), "nothing is known of a closed pull request gone unread");

    let changes = l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Armed));
    assert!(matches!(changes.as_slice(), [MilestoneChange::RemovalPrObserved { .. }]), "reopened at the same head");
    assert_eq!(l.watched(seq, "ants-a1", &pr).watch_state, WatchedPrState::Active);
    assert!(pending(&l, seq, &pr), "the disarm asked for at the removal is still to do");

    let changes = l.see(seq, "ants-a1", &pr, landing());
    assert!(matches!(changes.as_slice(), [MilestoneChange::RemovalLateMergeObserved { post_completion: false, .. }]));
    assert!(l.m.boards[&board("ants")].candidate.as_ref().unwrap().invalidated.is_some());

    // Closed, then landed with no open state seen between: the landing is recorded all the same.
    let (mut l, seq, pr) = removed("armed");
    l.see(seq, "ants-a1", &pr, closed());
    assert!(matches!(
        l.see(seq, "ants-a1", &pr, landing()).as_slice(),
        [MilestoneChange::RemovalLateMergeObserved { .. }]
    ));
}

#[test]
fn a_resolved_disarm_reopens_when_its_closed_pull_request_is_reopened_armed() {
    let (mut l, seq, pr) = removed("armed");
    l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    resolve(&mut l, seq, &pr, observed(&pr, H1));
    l.see(seq, "ants-a1", &pr, closed());
    assert_eq!(reopened(&l.see(seq, "ants-a1", &pr, open(H1, unarmed()))), None);
    let changes = l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Armed));
    assert_eq!(reopened(&changes), Some(&DisarmTrigger::ReArmedOnForge { arm: ObservableArmState::Armed }));

    // An accepted risk taken while armed: the close is an unarmed edge, so armed after the reopen reopens it.
    let (mut l, seq, pr) = removed("armed");
    let risk = accepted(&l, seq, &pr);
    resolve(&mut l, seq, &pr, risk);
    l.see(seq, "ants-a1", &pr, closed());
    let changes = l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Queued));
    assert_eq!(reopened(&changes), Some(&DisarmTrigger::ReArmedOnForge { arm: ObservableArmState::Queued }));
}

#[test]
fn a_removal_applied_before_the_forge_announced_itself_keeps_its_watch_under_the_canonical_form() {
    let page = format!("{BASE}/quang/ants/pulls/7");
    let t = task("ants-a1", json!([pr_link(&page, None)]));
    let mut l = Ledger::new();
    let shown = evidence(None, &l, &t);
    assert_eq!(shown.prs[0].pr_url, url("quang/ants", 7));
    let seq = l.remove(&t, shown, true);
    let exposure = l.m.exposure(&tid("ants-a1"), Some(seq)).unwrap();
    assert_eq!(exposure.watched_prs.keys().collect::<Vec<_>>(), [&url("quang/ants", 7)]);

    // The forge announces itself and the link is rewritten: either form finds the watch.
    let mut state = forge(mins(1));
    put_pull(&mut state, "quang/ants", 7, readiness("armed"));
    let seen = observe(&ForgeView::new(Some(&state), now()), &page);
    for named in [page, url("quang/ants", 7), "https://HUB.example/quang/ants#7".to_string()] {
        let watch = WatchObservation {
            milestone: l.m.id.clone(),
            removal_seq: seq,
            task: tid("ants-a1"),
            pr_url: named.clone(),
            seen: seen.clone(),
        };
        let changes = watch_changes(&l.m, &watch, now()).unwrap_or_else(|| panic!("{named} finds no watch"));
        assert!(
            matches!(changes.as_slice(), [MilestoneChange::RemovalPrObserved { pr_url, .. }] if *pr_url == url("quang/ants", 7))
        );
    }
    assert_eq!(canonical("https://github.com/quang/ants/pull/7"), "https://github.com/quang/ants/pull/7");
    assert_eq!(canonical("https://example.com/not/a/pull"), "https://example.com/not/a/pull");
}

#[test]
fn a_pull_request_closed_at_a_removal_asking_for_exclusion_has_its_disarm_to_do_once_reopened() {
    for request_exclusion in [true, false] {
        let pr = url("quang/ants", 7);
        let mut state = forge(mins(1));
        put_pull(&mut state, "quang/ants", 7, json!({"state": "closed"}));
        let mut l = Ledger::new();
        let t = task("ants-a1", json!([pr_link(&pr, None)]));
        let shown = evidence(Some(&state), &l, &t);
        let seq = l.remove(&t, shown, request_exclusion);
        let watched = l.watched(seq, "ants-a1", &pr);
        assert!(matches!(watched.watch_state, WatchedPrState::ClosedWithoutLanding { .. }));
        assert_eq!(watched.disarm, None);

        l.see(seq, "ants-a1", &pr, open(H1, ObservableArmState::Armed));
        let watched = l.watched(seq, "ants-a1", &pr);
        assert_eq!(watched.watch_state, WatchedPrState::Active);
        let expected = request_exclusion.then_some(DisarmTrigger::RemovalRequestedExclusion);
        let trigger = match &watched.disarm {
            Some(DisarmStatus::Pending { trigger, .. }) => Some(trigger.clone()),
            _ => None,
        };
        assert_eq!(trigger, expected, "exclusion asked: {request_exclusion}");
    }
}

/// A milestone with `ants-a1` removed asking for exclusion while its pull request was closed.
fn removed_closed() -> (Ledger, u64, String) {
    let pr = url("quang/ants", 7);
    let mut state = forge(mins(1));
    put_pull(&mut state, "quang/ants", 7, json!({"state": "closed"}));
    let mut ledger = Ledger::new();
    let t = task("ants-a1", json!([pr_link(&pr, None)]));
    let shown = evidence(Some(&state), &ledger, &t);
    let seq = ledger.remove(&t, shown, true);
    (ledger, seq, pr)
}

#[test]
fn a_closed_pull_request_read_stale_stays_closed_and_its_reopen_opens_the_disarm_whatever_its_arm() {
    for arm in [unarmed(), ObservableArmState::Unknown] {
        let (mut l, seq, pr) = removed_closed();
        assert!(l.see(seq, "ants-a1", &pr, gone()).is_empty(), "nothing is known of a closed pull request gone unread");
        let watched = l.watched(seq, "ants-a1", &pr);
        assert!(matches!(watched.watch_state, WatchedPrState::ClosedWithoutLanding { .. }));
        assert_eq!(watched.disarm, None, "an unobservable read opens no disarm");

        l.see(seq, "ants-a1", &pr, open(H1, arm.clone()));
        let watched = l.watched(seq, "ants-a1", &pr);
        assert_eq!(watched.watch_state, WatchedPrState::Active, "{arm:?}");
        assert!(
            matches!(
                watched.disarm,
                Some(DisarmStatus::Pending { trigger: DisarmTrigger::RemovalRequestedExclusion, .. })
            ),
            "reopened {arm:?}: {:?}",
            watched.disarm
        );
    }
}

#[test]
fn a_second_close_and_reopen_opens_no_second_disarm_and_keeps_one_resolved_since() {
    // Still to do after the first reopen: a second close and reopen leaves the one disarm to do.
    let (mut l, seq, pr) = removed_closed();
    l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    let first = l.watched(seq, "ants-a1", &pr).disarm.clone();
    assert!(matches!(first, Some(DisarmStatus::Pending { .. })));
    assert!(matches!(l.see(seq, "ants-a1", &pr, closed()).as_slice(), [MilestoneChange::RemovalPrClosed { .. }]));
    let changes = l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    assert!(matches!(changes.as_slice(), [MilestoneChange::RemovalPrObserved { .. }]), "{changes:?}");
    let watched = l.watched(seq, "ants-a1", &pr);
    assert_eq!(watched.disarm, first, "the same disarm, not a second one");
    assert!(watched.disarm_history.is_empty());

    // Resolved after the first reopen: closed and reopened unarmed at the same head, it stays resolved.
    resolve(&mut l, seq, &pr, observed(&pr, H1));
    let resolved = l.watched(seq, "ants-a1", &pr).disarm.clone();
    assert!(matches!(resolved, Some(DisarmStatus::Resolved { .. })), "{resolved:?}");
    l.see(seq, "ants-a1", &pr, closed());
    let changes = l.see(seq, "ants-a1", &pr, open(H1, unarmed()));
    assert_eq!(reopened(&changes), None, "{changes:?}");
    let watched = l.watched(seq, "ants-a1", &pr);
    assert_eq!(watched.disarm, resolved);
    assert!(watched.disarm_history.is_empty());
}
