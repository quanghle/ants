//! Native chat integration tests.
use crate::channel;
use crate::connection::Nats;
use crate::test_support::live::{at, user};
use crate::tui::exec::{Ctx, Exec};
use crate::tui::test_support::model;
use ants_proto::ChannelId;
use ants_proto::Role;
use ants_tui::command::Tone;
use ants_tui::model::Action;

/// The jobs `/channel` runs create, change and delete the channel as `ants channel` does, the status line telling
/// what it prints and warns of and the channel named to read back.
#[tokio::test]
async fn the_channel_jobs_create_change_and_delete_as_ants_channel_does() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let alice = user("alice");
    let creds = server.creds_as(&alice, Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (client, js) = nats.connect("test").await.unwrap();
    let ctx = Ctx {
        client,
        js: js.clone(),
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
    let ops: ChannelId = "ops".parse().unwrap();
    let mut said = async |text: &str| {
        m.ui.bar.set_text(text);
        let Some(Action::Run(job, text)) = m.submit(text.to_owned(), at(0)) else { panic!("{text} runs a job") };
        exec.run(job, text);
        let outcome = exec.next().await.command();
        let named = outcome.result.as_ref().ok().and_then(|done| done.channel.clone());
        m.outcome(outcome);
        let status = m.ui.bar.status.take().unwrap();
        (status.tone, status.text, named)
    };

    let (tone, line, named) = said("/channel create ops --member bob --description 'Deploys'").await;
    assert_eq!((tone, named.as_ref()), (Tone::Warn, Some(&ops)), "{line}");
    let created = "created #ops: members bob; messenger system-messenger (default)\ndescription: Deploys · ";
    assert!(
        line.starts_with(created) && line.contains("bob is not in the colony"),
        "warned as ants channel warns: {line}"
    );
    let entry = channel::get(&channel::open(&js).await.unwrap(), &ops).await.unwrap().unwrap();
    assert_eq!((entry.members, entry.description.as_deref()), (vec![user("bob")], Some("Deploys")));

    let (tone, line, _) = said("/channel create #ops").await;
    assert_eq!(tone, Tone::Error);
    assert!(line.contains("exists"), "{line}");

    let (tone, line, _) = said("/channel add ops @bob alice").await;
    assert_eq!(tone, Tone::Warn, "bob is a member already: {line}");
    assert!(line.starts_with("#ops: members bob,alice;") && line.contains("bob is already a member of #ops"), "{line}");

    let (_, line, named) = said("/channel delete ops").await;
    assert_eq!((line.as_str(), named), ("deleted #ops; the posts to #ops stay in the stream", Some(ops.clone())));
    assert!(channel::get(&channel::open(&js).await.unwrap(), &ops).await.unwrap().is_none());
}
