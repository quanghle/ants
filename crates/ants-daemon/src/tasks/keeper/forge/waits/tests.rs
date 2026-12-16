//! Judgments of the waits on the forge: the URLs of its pull requests and check runs, what an open pull request renders
//! as and when that changes.

use ants_proto::forge::{ForgeBlocker, ForgeReview};

use super::*;

fn pull(blockers: &[(&str, bool)]) -> ForgePull {
    ForgePull {
        source: "s1".to_owned(),
        at: Utc::now(),
        base_url: "https://hub.example".to_owned(),
        repo: "quang/ants".to_owned(),
        pull: 7,
        url: "https://hub.example/quang/ants#7".to_owned(),
        head: "abc1234".to_owned(),
        author_member: None,
        last_pusher: None,
        task: None,
        thread: None,
        state: ForgePullState::Open,
        merge_readiness: None,
        merge_sha: None,
        blockers: blockers
            .iter()
            .map(|(text, act)| ForgeBlocker { kind: "check".to_owned(), act: *act, text: (*text).to_owned() })
            .collect(),
        reviews: Vec::new(),
    }
}

fn meta(boards_covered: Option<DateTime<Utc>>) -> Meta {
    let at = |text: &str| text.parse::<DateTime<Utc>>().unwrap();
    Meta {
        base_url: "https://hub.example".to_owned(),
        covered: at("2026-12-10T10:00:00Z"),
        account: "quang".to_owned(),
        boards_covered,
        put_at: at("2026-12-10T10:00:00Z"),
    }
}

#[test]
fn a_target_is_the_pull_request_or_the_check_run_a_url_names() {
    let pull = Target::pull("HTTPS://Hub.Example/quang/ants#7").unwrap();
    assert_eq!((pull.origin(), Target::run("https://hub.example/quang/ants#7")), ("https://hub.example", None));
    let run = Target::run("http://hub.example/quang/ants/runs/01JF-1").unwrap();
    assert_eq!(run.origin(), "http://hub.example");
    assert_eq!(Target::pull("http://hub.example/quang/ants/runs/01JF-1"), None);
}

#[test]
fn an_open_pull_request_renders_the_same_whatever_else_changes() {
    let redactor = Redactor::off();
    let blocked = render(&pull(&[("CI check test failed", true), ("waiting for review", false)]), &redactor);
    assert_eq!(blocked.text, "quang/ants#7 is blocked:\n- CI check test failed\n- waiting for review");
    assert_eq!(blocked.actionable, ["CI check test failed"]);
    let mut again = pull(&[("CI check test failed", true), ("waiting for review", false)]);
    again.merge_sha = Some("abc".to_owned());
    assert_eq!(render(&again, &redactor).hash, blocked.hash, "a field the rendering leaves out does not change it");
    let ready = render(&pull(&[]), &redactor);
    assert_eq!(ready.text, "quang/ants#7 is ready to merge");
    assert_eq!(ready.actionable, ["ready to merge"]);
    assert_ne!(ready.hash, blocked.hash);
}

#[test]
fn a_blocker_cannot_add_lines_to_the_rendering() {
    let rendered = render(&pull(&[("one\n- two", true)]), &Redactor::off());
    assert_eq!(rendered.text, "quang/ants#7 is blocked:\n- one - two");
}

fn with_kinds(mut pull: ForgePull, kinds: &[&str]) -> ForgePull {
    for (blocker, kind) in pull.blockers.iter_mut().zip(kinds) {
        blocker.kind = (*kind).to_owned();
    }
    pull
}

fn approved(sha: &str) -> ForgeReview {
    ForgeReview {
        reviewer: "quang/dev-a".parse().unwrap(),
        verdict: ForgeReviewVerdict::Approve,
        sha: sha.to_owned(),
        at: None,
        body: None,
        truncated: false,
    }
}

#[test]
fn approvals_are_short_for_an_approval_of_an_earlier_commit_with_no_review_asked() {
    let mut pull = with_kinds(pull(&[("needs 1 approval", false)]), &["review"]);
    pull.reviews = vec![approved("0000000")];
    assert_eq!(Standing::of(&pull, false), Standing { short: true, conflict: false });
    assert_eq!(Standing::of(&pull, true), Standing::default(), "a review of the head is asked");
    pull.reviews = vec![approved("ABC1234FFFF")];
    assert_eq!(Standing::of(&pull, false), Standing::default(), "the approval is of the head, whichever is shortened");
    pull.reviews = Vec::new();
    assert_eq!(Standing::of(&pull, false), Standing::default(), "none was lost: the pull request was never approved");
    pull.reviews = vec![approved("0000000")];
    pull.blockers[0].kind = "check".to_owned();
    assert_eq!(Standing::of(&pull, false), Standing::default(), "the forge does not say approvals are short");
    pull.blockers[0].kind = "review".to_owned();
    pull.head = String::new();
    assert_eq!(Standing::of(&pull, false), Standing::default(), "a forge that does not tell the head");
}

#[test]
fn a_review_task_with_no_head_closes_only_from_a_verdict_of_the_pulls_head() {
    let by = |_: &ForgeReview| true;
    let mut pull = pull(&[]);
    pull.reviews = vec![approved("0000000")];
    assert!(last_review(&pull, None, by).is_none(), "a verdict of an earlier commit");
    assert!(last_review(&pull, Some("0000000"), by).is_none(), "the pull has advanced");
    pull.reviews.push(approved("ABC1234FFFF"));
    assert!(last_review(&pull, None, by).is_none(), "a prefix is insufficient");
    pull.head = "abc1234ffff".into();
    assert_eq!(last_review(&pull, None, by).map(|r| r.sha.as_str()), Some("ABC1234FFFF"));
    assert!(last_review(&pull, Some("abc1234ffff"), by).is_some());
    pull.head = String::new();
    pull.reviews = vec![approved("")];
    assert!(last_review(&pull, None, by).is_none(), "no commit is known");
}

#[test]
fn what_began_to_hold_is_told_once() {
    let held = Standing { short: true, conflict: true };
    assert_eq!(held.news(Standing::default()), [SHORT, CONFLICT]);
    assert_eq!(held.news(Standing { short: true, conflict: false }), [CONFLICT]);
    assert!(held.news(held).is_empty());
    assert!(Standing::default().news(held).is_empty());
}

#[test]
fn which_files_conflict_does_not_change_the_hash_but_whether_they_do_does() {
    let redactor = Redactor::off();
    let one = render(&with_kinds(pull(&[("conflicts with main: a.rs", true)]), &["conflict"]), &redactor);
    let two = render(&with_kinds(pull(&[("conflicts with main: a.rs, b.rs", true)]), &["conflict"]), &redactor);
    assert_ne!(one.text, two.text);
    assert_eq!(one.hash, two.hash);
    assert_ne!(one.hash, render(&pull(&[]), &redactor).hash);
}

#[test]
fn a_commit_is_the_head_when_either_is_the_other_shortened_and_none_is_the_head_of_none() {
    assert!(is_head("abc1234ffff", "ABC1234"));
    assert!(is_head("abc1234", "abc1234ffff"));
    assert!(!is_head("abc1234", "def5678"));
    assert!(!is_head("abc1234", ""), "a pull request the forge tells no head of");
    assert!(!is_head("", "abc1234"));
}

#[test]
fn a_missing_item_of_another_account_is_gone_only_as_the_boards_are_covered_too() {
    let at = |text: &str| text.parse::<DateTime<Utc>>().unwrap();
    let stored = at("2026-12-10T09:00:00Z");
    let (before, after) = (at("2026-12-10T08:00:00Z"), at("2026-12-10T09:30:00Z"));
    for (boards, own, foreign) in
        [(None, true, true), (Some(after), true, true), (Some(before), true, false), (Some(stored), true, false)]
    {
        let meta = meta(boards);
        assert_eq!(covers(&meta, "quang", stored), own, "its own account, boards covered {boards:?}");
        assert_eq!(covers(&meta, "other", stored), foreign, "another account, boards covered {boards:?}");
    }
    let mut stale = meta(Some(after));
    stale.covered = before;
    assert!(!covers(&stale, "quang", stored), "the forge's database is not covered past the record");
    assert!(!covers(&stale, "other", stored));
}

#[test]
fn a_target_names_its_account() {
    assert_eq!(Target::pull("https://hub.example/other/ants#7").unwrap().account(), "other");
    assert_eq!(Target::run("https://hub.example/other/ants/runs/R-1").unwrap().account(), "other");
}

#[test]
fn queued_checks_ignore_progress_but_wake_on_a_new_blocker_or_readiness() {
    let hash = |items: &[(&str, bool)]| render(&pull(items), &Redactor::off()).hash;
    let specs = ("specs queued", false);
    let test = ("test queued", false);
    let queued = hash(&[specs, test]);
    assert_eq!(queued, hash(&[test, ("queue position 3", false), specs, ("1 commit behind main", false)]));
    assert_eq!(queued, hash(&[specs, ("trail position 2", false), ("7 commits behind main", false), test]));
    // Required checks the ant does not act on, added queued, running, or passed and gone (ants-e4v).
    assert_eq!(queued, hash(&[("specs running", false), test, ("windows queued", false)]));
    assert_eq!(queued, hash(&[test]));
    for reason in ["test failed", "changes requested", "conflicts with main"] {
        assert_ne!(queued, hash(&[specs, test, (reason, true)]));
    }
    assert_ne!(queued, hash(&[]));
    assert_ne!(hash(&[("queue position 1", false)]), hash(&[]));
}
