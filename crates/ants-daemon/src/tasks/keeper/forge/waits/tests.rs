//! Judgments of the waits on the forge: the URLs of its pull requests and check runs, what an open pull request renders
//! as and when that changes.

use ants_proto::forge::ForgeBlocker;

use super::*;

fn pull(blockers: &[(&str, bool)]) -> ForgePull {
    ForgePull {
        source: "s1".to_owned(),
        at: Utc::now(),
        base_url: "https://hub.example".to_owned(),
        repo: "ants".to_owned(),
        pull: 7,
        url: "https://hub.example/quang/ants#7".to_owned(),
        head: "abc1234".to_owned(),
        task: None,
        thread: None,
        state: ForgePullState::Open,
        merge_sha: None,
        blockers: blockers
            .iter()
            .map(|(text, act)| ForgeBlocker { kind: "check".to_owned(), act: *act, text: (*text).to_owned() })
            .collect(),
        reviews: Vec::new(),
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
