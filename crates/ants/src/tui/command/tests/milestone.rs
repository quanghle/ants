//! Tests of `/milestone`: its words read as `ants milestone` reads them, a read and `remove --preview` run at once,
//! a change waiting for y before it is asked of the keeper, and malformed words refused on the status line.

use super::*;
use crate::cmd::milestone::MilestoneCommand;
use crate::tui::milestones::Confirm;
use crate::tui::model::Prompt;

fn submitted(m: &mut Model, text: &str) -> Option<Action> {
    m.ui.bar.set_text(text);
    m.submit(text.to_owned(), at(0))
}

fn job(action: Option<Action>) -> MilestoneCommand {
    match action {
        Some(Action::Run(Job::Milestone(command), _)) => command,
        other => panic!("not a /milestone job: {other:?}"),
    }
}

#[test]
fn milestone_reads_run_at_once_and_changes_wait_for_y() {
    let mut m = model();
    assert!(matches!(job(submitted(&mut m, "/milestone list --all")), MilestoneCommand::List { all: true, .. }));
    assert!(matches!(job(submitted(&mut m, "/milestone show ms-k4p")), MilestoneCommand::Show { .. }));
    let preview = job(submitted(&mut m, "/milestone remove ms-k4p ants-a4 --preview"));
    assert!(matches!(preview, MilestoneCommand::Remove(ref args) if args.preview));
    assert!(m.prompt.is_none(), "reads ask nothing");

    let typed = "/milestone create Next --board ants --release-version 1.0.0";
    assert_eq!(submitted(&mut m, typed), None, "nothing is asked before y");
    let Some(Prompt::Milestone(Confirm { command, .. })) = &m.prompt else { panic!("asks: {:?}", m.prompt) };
    assert!(matches!(command, MilestoneCommand::Create { release_version: Some(v), .. } if v == "1.0.0"));
    let screen = drawn(&m, 100, 20);
    assert!(screen.contains(typed), "{screen}");
    assert!(m.prompt_line().unwrap().to_string().contains("y asks the keeper for the change shown"));
    let created = job(m.key(Key::Char('y'), at(0)));
    assert!(matches!(created, MilestoneCommand::Create { .. }));
    assert!(m.prompt.is_none());
    assert_eq!(m.ui.bar.status.take().map(|s| s.tone), Some(Tone::Busy));

    submitted(&mut m, "/milestone freeze ms-k4p --reason 'code complete'");
    assert!(matches!(&m.prompt, Some(Prompt::Milestone(Confirm { command: MilestoneCommand::Freeze { .. }, .. }))));
    drawn(&m, 100, 20);
    assert_eq!(m.key(Key::Char('n'), at(0)), None);
    assert!(m.prompt.is_none());
    assert_eq!(m.ui.bar.status, Some(Status { text: "nothing asked of the milestones".into(), tone: Tone::Done }));
}

/// The screen `m` draws, `width` by `height`.
fn drawn(m: &Model, width: u16, height: u16) -> String {
    crate::test_support::render::rendered(width, height, |f| crate::tui::frame::draw(f, m, at(0)))
}

#[test]
fn a_milestone_change_is_asked_only_once_shown_whole() {
    let mut m = model();
    let digest = format!("sha256:{}", "a".repeat(64));
    let terms = format!(
        "ants-a4 --reason drop --request-exclusion --approve web --void-candidate web=2.0.0@{}",
        "b".repeat(40)
    );
    let typed = format!("/milestone remove ms-k4p {terms} --preview-digest {digest}");
    submitted(&mut m, &typed);
    assert_eq!(m.key(Key::Char('y'), at(0)), None, "nothing is asked before the change is drawn");
    assert!(m.ui.bar.status.take().unwrap().text.contains("not shown whole"));

    submitted(&mut m, &typed);
    let screen = drawn(&m, 80, 24);
    for word in typed.split(' ') {
        assert!(screen.contains(word), "{word} shown in\n{screen}");
    }
    assert!(matches!(job(m.key(Key::Char('y'), at(0))), MilestoneCommand::Remove(_)));

    submitted(&mut m, &typed);
    let screen = drawn(&m, 80, 5);
    assert!(screen.contains("the change does not fit the screen"), "{screen}");
    assert_eq!(m.key(Key::Char('y'), at(0)), None, "a change cut by the screen is not asked");
    assert!(m.ui.bar.status.take().unwrap().text.contains("not shown whole"));

    assert_eq!(submitted(&mut m, "/milestone create 'Ne\u{202e}xt' --board ants"), None);
    let status = m.ui.bar.status.take().unwrap();
    assert!(status.tone == Tone::Error && status.text.contains("reordering"), "{status:?}");
    assert!(m.prompt.is_none());
}

#[test]
fn malformed_milestone_words_are_refused_on_the_status_line() {
    let mut m = model();
    for (typed, told) in [
        ("/milestone freeze ms-k4p", "the following required arguments were not provided: --reason"),
        ("/milestone create Next --board ants --version 1.0", "unexpected argument '--version' found"),
        ("/milestone policy web --spillover on", "the following required arguments were not provided: --backlog"),
    ] {
        assert_eq!(submitted(&mut m, typed), None, "{typed}");
        let status = m.ui.bar.status.take().unwrap();
        assert!(status.tone == Tone::Error && status.text.starts_with(told), "{typed}: {status:?}");
        assert!(m.prompt.is_none(), "{typed}");
    }
    assert_eq!(submitted(&mut m, "/milestone"), None);
    assert!(m.ui.bar.status.take().unwrap().text.starts_with("usage: /milestone list"));
}
