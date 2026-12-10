//! Judgments of the waits on the forge: the URLs of its pull requests and check runs, what an open pull request renders
//! as and when that changes.

use super::super::state::{Blocker, Pull, PullState};
use super::*;

fn pull(blockers: &[(&str, bool)]) -> Pull {
    Pull {
        source: "s1".to_owned(),
        base_url: "https://hub.example".to_owned(),
        repo: "ants".to_owned(),
        pull: 7,
        url: "https://hub.example/quang/ants#7".to_owned(),
        state: PullState::Open,
        merge_sha: None,
        blockers: blockers.iter().map(|(text, act)| Blocker { act: *act, text: (*text).to_owned() }).collect(),
        reviews: Vec::new(),
    }
}

#[test]
fn pull_request_urls_name_the_account_and_the_repository() {
    let pull = Target::pull("HTTPS://Hub.Example/quang/ants#7").unwrap();
    let account = "quang".to_owned();
    assert_eq!(
        pull,
        Target::Pull { origin: "https://hub.example".to_owned(), account, repo: "ants".to_owned(), number: 7 }
    );
    assert!(Target::pull("https://hub.example/a-b_1/c_d-2#12").is_some());
}

#[test]
fn pull_request_urls_of_the_plain_repo_or_of_other_forges_are_refused() {
    for url in [
        "https://hub.example/ants#7",
        "https://hub.example/quang/ants",
        "https://hub.example/quang/ants#0",
        "https://hub.example/quang/ants#7x",
        "https://hub.example/quang/ants#-7",
        "https://hub.example/Quang/ants#7",
        "https://hub.example/quang/Ants#7",
        "https://hub.example/quang//ants#7",
        "https://hub.example//ants#7",
        "https://hub.example/quang/ants/x#7",
        "https://hub.example/quang/ants/pulls/7",
        "https://github.com/quang/ants/pull/7",
        "https://hub.example/quang/ants/pulls/7#7",
        "ftp://hub.example/quang/ants#7",
    ] {
        assert!(Target::pull(url).is_none(), "{url}");
    }
}

#[test]
fn check_run_urls_name_the_account_and_the_repository() {
    let run = Target::run("http://hub.example/quang/ants/runs/01JF-1").unwrap();
    assert_eq!(
        run,
        Target::Run {
            origin: "http://hub.example".to_owned(),
            account: "quang".to_owned(),
            repo: "ants".to_owned(),
            run_id: "01JF-1".to_owned(),
        }
    );
}

#[test]
fn check_run_urls_of_the_plain_repo_or_of_other_forges_are_refused() {
    for url in [
        "https://hub.example/ants/runs/01JF-1",
        "https://hub.example/quang/ants/runs/",
        "https://hub.example/quang/ants/runs/1/extra",
        "https://hub.example/quang/ants/run/1",
        "https://hub.example/Quang/ants/runs/1",
        "https://hub.example/quang/ants/runs/a.b",
        "https://hub.example/quang/ants/actions/runs/9",
        "https://github.com/quang/ants/actions/runs/9",
        "https://hub.example/quang/ants#7",
    ] {
        assert!(Target::run(url).is_none(), "{url}");
    }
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
