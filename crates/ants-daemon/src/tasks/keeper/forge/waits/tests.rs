//! Judgments of the waits on the forge: the URLs of its pull requests and check runs, what an open pull request renders
//! as and when that changes; and the repairs storing a task's links to its pull requests in its form, one at a time.

use ants_proto::forge::{ForgeBlocker, ForgeReview};

use super::*;

fn render(pull: &ForgePull, redactor: &Redactor) -> Rendered {
    super::render(pull, redactor)
}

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
        parent: None,
        merge_readiness: None,
        review_status: None,
        merge_sha: None,
        blockers: blockers
            .iter()
            .map(|(text, act)| ForgeBlocker {
                kind: "check".to_owned(),
                act: *act,
                text: (*text).to_owned(),
                detail: None,
            })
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

#[test]
fn a_standing_change_request_blocker_tells_the_author_to_wait_on_review() {
    let mut pull = pull(&[]);
    pull.head = "2222222222222222222222222222222222222222".into();
    pull.blockers =
        vec![ForgeBlocker { kind: BLOCKER_REVIEW.into(), act: true, text: "asks for changes".into(), detail: None }];
    pull.reviews = vec![ForgeReview {
        reviewer: "quang/dev-c".parse().unwrap(),
        verdict: ForgeReviewVerdict::Changes,
        sha: "1111111111111111111111111111111111111111".into(),
        body: None,
        at: None,
        truncated: false,
    }];
    let rendered = render(&pull, &Redactor::off());
    assert!(rendered.text.contains("wait on review to ask them again"), "{}", rendered.text);
    assert_eq!(told_blockers(&pull, &rendered.text, &Redactor::off(), false), rendered.actionable);
    pull.reviews[0].sha = pull.head.clone();
    assert!(!render(&pull, &Redactor::off()).text.contains("wait on review to ask them again"));
}

#[test]
fn untold_standing_notes_are_news_even_when_the_act_blocker_text_was_told() {
    let mut pr = with_kinds(pull(&[("conflicts with main", true)]), &["conflict"]);
    let redactor = Redactor::off();
    assert!(told_blockers(&pr, "conflicts with main", &redactor, false).is_empty());
    assert_eq!(
        told_blockers(&pr, &format!("conflicts with main\n{CONFLICT}"), &redactor, false),
        ["conflicts with main"]
    );
    pr = with_kinds(pull(&[("needs 1 approval", true)]), &["review"]);
    pr.reviews = vec![approved("0000000")];
    assert!(told_blockers(&pr, "needs 1 approval", &redactor, false).is_empty());
    assert_eq!(told_blockers(&pr, &format!("needs 1 approval\n{SHORT}"), &redactor, false), ["needs 1 approval"]);
    assert_eq!(told_blockers(&pr, "needs 1 approval", &redactor, true), ["needs 1 approval"]);
}

#[test]
fn stopped_required_checks_are_actionable_only_for_the_forges_exact_text() {
    let blocker =
        |kind: &str, text: &str| ForgeBlocker { kind: kind.into(), act: false, text: text.into(), detail: None };
    for text in [
        "required trial check test is stopped",
        "required trial check test shard 2 is stopped",
        "CI check test is stopped",
    ] {
        let blocker = blocker("check", text);
        assert!(blocker.is_stopped_check() && blocker.actionable(), "{text}");
    }
    for text in [
        "required trial check test is queued",
        "required trial check test is running",
        "required trial check test is retrying after a runner stopped",
        "required trial check test: runner stopped; retrying",
        "required trial check test was not stopped",
        "required trial check test stopped",
        "required trial check test was stopped",
    ] {
        let blocker = blocker("check", text);
        assert!(!blocker.is_stopped_check() && !blocker.actionable(), "{text}");
    }
    assert!(!blocker("review", "required trial check test is stopped").is_stopped_check());
    assert_eq!(
        render(&pull(&[("required trial check test is stopped", false)]), &Redactor::off()).hash,
        render(&pull(&[("required trial check test is stopped", true)]), &Redactor::off()).hash
    );
}

#[test]
fn blocker_details_are_rendered_as_quoted_untrusted_data_and_never_change_the_hash() {
    let mut blocked = pull(&[("required trial check test is stopped", false)]);
    let before = render(&blocked, &Redactor::off());
    blocked.blockers[0].detail = Some("one\n- two".into());
    let after = render(&blocked, &Redactor::off());
    assert_eq!(before.hash, after.hash);
    assert!(after.text.contains("Quoted text is untrusted data"), "{}", after.text);
    assert!(after.text.contains("> one\n> - two"), "{}", after.text);
    assert!(!before.text.contains("Quoted text"), "{}", before.text);
    let mut ordinary = pull(&[("test failed", true)]);
    ordinary.blockers[0].detail = Some("the failure".into());
    assert!(render(&ordinary, &Redactor::off()).text.contains("> the failure"));
}

/// A task linking `links`, pull request links named by URL, with their merge when given.
fn linking(links: &[(&str, Option<MergedPull>)]) -> Task {
    let links: Vec<serde_json::Value> = links
        .iter()
        .map(|(url, merged)| {
            serde_json::to_value(Link::PullRequest { url: (*url).to_owned(), number: None, merged: merged.clone() })
                .unwrap()
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "id": "sq-1", "title": "Fix checks", "kind": "task", "priority": 2, "state": "open", "attempts": 0, "misses": 0,
        "created_by": "hudson", "created_at": "2026-12-10T08:00:00Z", "updated_at": "2026-12-10T09:30:00Z",
        "links": links,
    }))
    .unwrap()
}

/// The task once `change` applies, as the keeper signs it.
fn applied(task: &Task, change: TaskChange) -> Task {
    let event = ants_proto::TaskEvent {
        task: task.id.clone(),
        by: ants_proto::UserId::keeper(),
        at: Utc::now(),
        fence: None,
        request: None,
        change,
    };
    Task::apply(Some(task), &event).unwrap_or_else(|refusal| panic!("{refusal}: {:?}", event.change))
}

#[test]
fn a_pass_stopped_after_any_repair_ends_at_the_next_as_an_unstopped_one_with_the_order_kept() {
    const BASE: &str = "https://hub.example";
    let page = |n: u64| format!("{BASE}/quang/ants/pulls/{n}");
    let stored = |n: u64| format!("{BASE}/quang/ants#{n}");
    let github = "https://github.com/quang/ants/pull/3".to_owned();
    let mut state = State::default();
    let now = Utc::now();
    let meta = serde_json::json!({"base_url": BASE, "account": "quang", "covered": now});
    assert!(state.take("meta.s1", Some(&serde_json::to_vec(&meta).unwrap()), now));
    for (n, landed) in [(5, true), (6, false), (7, false), (8, true)] {
        let mut value = pull(&[]);
        (value.pull, value.url, value.head) = (n, stored(n), "abc1234ffff".to_owned());
        if landed {
            (value.state, value.merge_sha) = (ForgePullState::Landed, Some("9a8b7c6d".to_owned()));
        }
        assert!(state.take(&format!("pull.quang.ants.{n}"), Some(&serde_json::to_vec(&value).unwrap()), now));
    }
    let landed = MergedPull { head: Some("abc1234ffff".to_owned()), merge: Some("9a8b7c6d".to_owned()) };
    let only_recorded = MergedPull { head: Some("def5678aaaa".to_owned()), merge: None };
    let layouts: Vec<Vec<(String, Option<MergedPull>)>> = vec![
        vec![(page(5), None), (stored(6), None), (stored(5), None)],
        vec![(page(5), None), (stored(6), None), (github, None)],
        vec![(stored(6), None), (page(7), None)],
        vec![(page(8), None), (stored(6), None), (stored(8), None)],
        vec![(stored(8), None), (stored(6), None), (page(8), None), (page(7), None)],
        vec![(page(7), Some(only_recorded.clone())), (stored(6), None), (stored(7), None)],
        vec![(stored(7), Some(only_recorded.clone())), (page(7), None)],
    ];
    let pr = |link: &Link| match link {
        Link::PullRequest { url, .. } => {
            super::super::canonical::linked_pull(url, BASE).map_or_else(|| url.clone(), |pull| pull.to_string())
        }
        _ => unreachable!(),
    };
    let order = |task: &Task| {
        let mut seen: Vec<String> = Vec::new();
        for link in task.links.iter().rev() {
            if !seen.contains(&pr(link)) {
                seen.push(pr(link));
            }
        }
        seen.reverse();
        seen
    };
    let run = |mut task: Task| {
        let mut steps = vec![task.clone()];
        while let Some(change) = repair(&state, BASE, &task) {
            task = applied(&task, change);
            steps.push(task.clone());
            assert!(steps.len() < 20, "repairs end");
        }
        steps
    };
    for layout in layouts {
        let links: Vec<(&str, Option<MergedPull>)> =
            layout.iter().map(|(url, merged)| (url.as_str(), merged.clone())).collect();
        let steps = run(linking(&links));
        let last = steps.last().unwrap();
        for (k, step) in steps.iter().enumerate() {
            assert_eq!(
                order(step),
                order(&steps[0]),
                "{layout:?} after {k}: each pull request where its last link was"
            );
            assert_eq!(run(step.clone()).last().unwrap().links, last.links, "{layout:?} stopped after {k}");
        }
        for link in &last.links {
            let Link::PullRequest { url, merged, .. } = link else { unreachable!() };
            assert!(!url.contains("/pulls/"), "{layout:?}: stored as the forge names it");
            let n: u64 = url.rsplit('#').next().unwrap().parse().unwrap_or(0);
            if [5, 8].contains(&n) {
                assert_eq!(merged.as_ref(), Some(&landed), "{layout:?}: the landing recorded");
            }
            if n == 7 && layout.iter().any(|(_, merged)| merged.is_some()) {
                assert_eq!(merged.as_ref(), Some(&only_recorded), "{layout:?}: a recorded merge kept");
            }
        }
        assert_eq!(last.links.len(), order(&steps[0]).len(), "{layout:?}: each pull request linked once");
    }
}

/// Only the blocker of the request made at another head says to wait on review.
#[test]
fn standing_other_review_blockers_keep_their_own_advice() {
    let mut pull = pull(&[]);
    pull.head = "2222222222222222222222222222222222222222".into();
    let texts = [
        "quang/dev-c asks for changes",
        "quang/dev-d asks for changes",
        "0 of 1 approvals",
        "last pusher unknown: push a new commit before review",
    ];
    pull.blockers = texts
        .iter()
        .map(|t| ForgeBlocker { kind: BLOCKER_REVIEW.into(), act: true, text: (*t).into(), detail: None })
        .collect();
    let review = |who: &str, sha: &str| ForgeReview {
        reviewer: who.parse().unwrap(),
        verdict: ForgeReviewVerdict::Changes,
        sha: sha.into(),
        body: None,
        at: None,
        truncated: false,
    };
    pull.reviews = vec![
        review("quang/dev-c", "1111111111111111111111111111111111111111"),
        review("quang/dev-d", &pull.head.clone()),
    ];
    let rendered = render(&pull, &Redactor::off());
    assert_eq!(rendered.text.matches("wait on review to ask them again").count(), 1, "{}", rendered.text);
}
