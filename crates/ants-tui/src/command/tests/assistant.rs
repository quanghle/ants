//! Tests of `/assistant`: its words read as `ants assistant enable|show|disable|set|clear|allow` reads them into a
//! job, malformed ones and the subcommands left to the CLI refused on the status line, `disable` without `--retire`
//! asking y or n first, and the jobs doing what `ants assistant` does, what it prints on the status line or in the
//! pager.

use super::*;
use crate::assistant::Disabling;
use crate::cmd::assistant::AssistantCommand;
use crate::model::Prompt;

/// What submitting `text` in the bar does.
fn submitted(m: &mut Model, text: &str) -> Option<Action> {
    m.ui.bar.set_text(text);
    m.submit(text.to_owned(), at(0))
}

/// The job of `ants assistant` that `action` runs.
fn command(action: Option<Action>) -> AssistantCommand {
    match action {
        Some(Action::Run(Job::Assistant(command), _)) => command,
        other => panic!("not an /assistant job: {other:?}"),
    }
}

#[test]
fn assistant_runs_a_job_of_ants_assistant_and_refuses_malformed_words_on_the_status_line() {
    let mut m = model();
    let AssistantCommand::Enable(args) = command(submitted(&mut m, "/assistant enable --name eyes --harness claude"))
    else {
        panic!("enable")
    };
    assert_eq!((args.name, args.harness.as_deref(), args.on), (Some(user("eyes")), Some("claude"), None));
    assert_eq!(m.ui.bar.status, Some(Status { text: "running…".into(), tone: Tone::Busy }));
    assert_eq!(command(submitted(&mut m, "/assistant set @dev-a")), AssistantCommand::Set { ant: user("dev-a") });
    assert_eq!(command(submitted(&mut m, "/assistant show")), AssistantCommand::Show { human: None, json: false });
    assert_eq!(
        command(submitted(&mut m, "/assistant confirm")),
        AssistantCommand::Confirm { act: None, deny: false, json: false }
    );
    assert_eq!(
        command(submitted(&mut m, "/assistant confirm @dev-a/execute --deny")),
        AssistantCommand::Confirm { act: Some("dev-a/execute".into()), deny: true, json: false }
    );
    let allow = command(submitted(&mut m, "/assistant allow --remove 'dev-a/execute:cargo test*'"));
    let rules = vec!["dev-a/execute:cargo test*".to_owned()];
    assert_eq!(allow, AssistantCommand::Allow { rules, remove: true, clear: false, json: false });
    let AssistantCommand::Disable(args) = command(submitted(&mut m, "/assistant disable --retire")) else {
        panic!("disable --retire runs at once")
    };
    assert!(args.retire);

    for (typed, told) in [
        ("/assistant set", "the following required arguments were not provided: <ANT>"),
        ("/assistant allow --remove", "the following required arguments were not provided: <RULE>"),
        ("/assistant confirm --deny", "the following required arguments were not provided: <ACT>"),
        ("/assistant clear now", "unexpected argument 'now' found"),
    ] {
        assert_eq!(submitted(&mut m, typed), None, "{typed}");
        let status = m.ui.bar.status.take().unwrap();
        assert!(status.tone == Tone::Error && status.text.starts_with(told), "{typed}: {status:?}");
        assert_eq!(m.ui.bar.text(), typed, "kept to correct");
    }
    for typed in ["/assistant", "/assistant seal on", "/assistant key dev-a"] {
        assert_eq!(submitted(&mut m, typed), None, "{typed}");
        let status = m.ui.bar.status.take().unwrap();
        assert!(status.text.starts_with("usage: /assistant enable"), "{typed}: {status:?}");
    }
}

#[test]
fn assistant_disable_asks_y_to_retire_the_dedicated_assistant_too_n_to_withdraw_it_alone() {
    let mut m = model();
    for (key, retire) in [('y', true), ('n', false)] {
        assert_eq!(submitted(&mut m, "/assistant disable --name pa"), None, "nothing runs before the answer");
        let Some(Prompt::Disable(Disabling(args))) = &m.prompt else { panic!("asks: {:?}", m.prompt) };
        assert_eq!((args.name.clone(), args.retire), (Some(user("pa")), false));
        assert!(m.prompt_line().unwrap().to_string().contains("y withdraws the assistant and retires"));
        let AssistantCommand::Disable(args) = command(m.key(Key::Char(key), at(0))) else { panic!("disable") };
        assert_eq!((args.name, args.retire), (Some(user("pa")), retire), "{key}");
        assert!(m.prompt.is_none());
        assert_eq!(m.ui.bar.status.take().map(|s| s.tone), Some(Tone::Busy));
    }
    submitted(&mut m, "/assistant disable");
    assert_eq!(m.key(Key::Esc, at(0)), None);
    assert!(m.prompt.is_none());
    assert_eq!(m.ui.bar.status, Some(Status { text: "the assistant stays".into(), tone: Tone::Done }));
}
