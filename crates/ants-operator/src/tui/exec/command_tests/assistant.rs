//! Native chat integration tests.
use crate::connection::Nats;
use crate::test_support::live::{at, user};
use crate::tui::exec::{Ctx, Exec};
use crate::tui::test_support::model;
use ants_proto::Role;
use ants_tui::command::Tone;
use ants_tui::model::{Action, Model};

fn submitted(m: &mut Model, text: &str) -> Option<Action> {
    m.ui.bar.set_text(text);
    m.submit(text.to_owned(), at(0))
}

/// The jobs `/assistant` runs do what `ants assistant` does for the human of the chat, its lines on the status
/// line, all of them in the pager past two, its refusal as the error.
#[tokio::test]
async fn the_assistant_jobs_show_allow_clear_and_refuse_as_ants_assistant_does() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let (alice, pa) = (user("alice"), user("pa"));
    let creds = server.creds_as(&alice, Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (client, js) = nats.connect("test").await.unwrap();
    crate::people::assistant::designate(&js, &creds, &alice, &pa).await.unwrap();
    let ctx = Ctx {
        client,
        js,
        me: nats.me.clone(),
        domain: None,
        meta: Err("unused".into()),
        sealing: crate::people::sealed::Sealing::of(&nats),
        account: None,
        keyring: None,
        admin: Err("unused".into()),
        reach: nats.reach(),
        forge: None,
    };
    let mut exec = Exec::new(ctx);
    let mut m = model();
    let mut said = async |text: &str| {
        let Some(Action::Run(job, text)) = submitted(&mut m, text) else { panic!("{text} runs a job") };
        exec.run(job, text);
        let action = m.outcome(exec.next().await.command());
        let status = m.ui.bar.status.take().unwrap();
        (status.tone, status.text, action)
    };

    let (tone, line, _) = said("/assistant show").await;
    assert!(tone == Tone::Done && line.starts_with("alice has assistant pa, granted "), "{line}");

    let (tone, line, paged) = said("/assistant allow 'dev-a/execute:cargo test*' '*/read:/work/*'").await;
    assert_eq!(tone, Tone::Done);
    let printed =
        "decisions of pa for alice take effect unconfirmed on:\n  dev-a/execute:cargo test*\n  */read:/work/*";
    assert_eq!(paged, Some(Action::Page(printed.to_owned())));
    assert_eq!(
        line,
        "decisions of pa for alice take effect unconfirmed on: · the pager shows all ants assistant printed"
    );

    let (tone, line, _) = said("/assistant clear").await;
    assert_eq!((tone, line.as_str()), (Tone::Done, "pa is no longer the assistant of alice"));

    let config = server.dir().join("none.toml");
    let (tone, line, _) = said(&format!("/assistant disable --retire --config {}", config.display())).await;
    assert_eq!(tone, Tone::Error);
    assert!(line.starts_with("alice-assistant is not a dedicated assistant of alice on this machine"), "{line}");
}
