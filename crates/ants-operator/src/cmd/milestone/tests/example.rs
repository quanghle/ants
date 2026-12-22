//! The three-board example of docs/tasks.md (Milestones, "Example: one milestone across ants, hub and web"), run
//! command by command through the keeper: a named initiative without a release version, a shared milestone whose
//! boards carry distinct release versions or none, a focus conflict, the hold reasons, a cross-board cycle refused,
//! a freeze exception, a removal of merged work, candidates, a carryover, completion and a keeper restart.

use ants_proto::Role;

use super::keeper::{ants, colony_of, digest, id, keeper, merged, p, state};
use crate::connection::Nats;
use crate::test_support::Server;

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "the documented example, step by step against one keeper")]
async fn the_three_board_example_of_the_docs_runs_as_documented() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let signer = colony_of(&server, &nats, &["ants", "hub", "web"]).await;

    // web focuses on a named initiative with no release version.
    let messages = id(&ants(&nats, "milestone create 'Messages first' --board web").await.unwrap());
    let inbox =
        id(&ants(&nats, &format!("task create 'Inbox view' --board web --milestone {messages}")).await.unwrap());
    ants(&nats, &format!("milestone activate {messages}")).await.unwrap();

    // One milestone across the three boards: ants 0.9.0, hub 1.4.0, web no release version.
    let signup =
        id(&ants(&nats, "milestone create 'Sign-up on the host' --board ants --release-version 0.9.0").await.unwrap());
    ants(&nats, &format!("milestone invite {signup} hub")).await.unwrap();
    ants(&nats, &format!("milestone invite {signup} web")).await.unwrap();
    ants(&nats, &format!("milestone accept {signup} hub --release-version 1.4.0")).await.unwrap();
    ants(&nats, &format!("milestone accept {signup} web")).await.unwrap();
    let part_two = id(&ants(&nats, "milestone create 'Sign-up, part two' --board web").await.unwrap());

    let records =
        id(&ants(&nats, &format!("task create 'Publish the accounts records' --board ants --milestone {signup}"))
            .await
            .unwrap());
    let flag =
        id(&ants(&nats, &format!("task create 'Old sign-up flag' --board ants --milestone {signup}")).await.unwrap());
    let pair =
        id(&ants(&nats, &format!("task create 'Pair a terminal over HTTPS' --board hub --blocked-by {records}"))
            .await
            .unwrap());
    ants(&nats, &format!("milestone scope-add {signup} {pair} --blocker --reason 'must-have'")).await.unwrap();
    let page = id(&ants(&nats, &format!("task create 'Sign-up page' --board web --milestone {signup}")).await.unwrap());
    let fix = id(&ants(
        &nats,
        &format!("task create 'Sign-up form rejects plus' --board web --kind bug --milestone {signup}"),
    )
    .await
    .unwrap());
    let emails =
        id(&ants(&nats, &format!("task create 'Sign-up emails' --board web --milestone {signup}")).await.unwrap());
    let backlog = id(&ants(&nats, "task create 'Tidy the logs' --board ants").await.unwrap());

    // A dependency closing a cycle across boards is refused, naming the path.
    let cycle = ants(&nats, &format!("task add-dependency {records} {pair}")).await.unwrap_err();
    assert!(cycle.contains(&pair) && cycle.contains(&records), "{cycle}");

    // Activated: ants and hub focus on it; web keeps its focus and shows it pending.
    ants(&nats, &format!("milestone activate {signup}")).await.unwrap();
    let list = ants(&nats, "milestone list").await.unwrap();
    assert!(list.contains(&format!("  web: accepted, pending (focused on {messages})")), "{list}");

    // Each hold names its reason; spillover and backlog are off until a board turns them on.
    let why = ants(&nats, &format!("task why {backlog}")).await.unwrap();
    assert!(why.contains("held: backlog off"), "{why}");
    ants(&nats, "milestone policy ants --spillover off --backlog on").await.unwrap();
    let why = ants(&nats, &format!("task why {backlog}")).await.unwrap();
    assert!(!why.contains("held"), "{why}");
    let why = ants(&nats, &format!("task why {page}")).await.unwrap();
    assert!(why.contains("held: spillover off"), "{why}");
    let why = ants(&nats, &format!("task why {pair}")).await.unwrap();
    assert!(why.contains(&records), "{why}");
    let why = ants(&nats, &format!("task why {records}")).await.unwrap();
    assert!(why.contains("due: "), "{why}");

    // web switches; its initiative stays active, unfocused on web.
    ants(&nats, &format!("milestone focus web {signup} --reason 'sign-up first'")).await.unwrap();
    let list = ants(&nats, "milestone list").await.unwrap();
    assert!(list.contains("  web: accepted, focused;"), "{list}");
    assert!(list.contains("[active] Messages first"), "{list}");
    let shown = ants(&nats, &format!("milestone show {messages}")).await.unwrap();
    assert!(shown.contains(&format!("{inbox} [open]")), "{shown}");

    // Feature freeze: the bug starts, a feature needs an exception.
    ants(&nats, &format!("milestone freeze {signup} --reason 'code complete'")).await.unwrap();
    let why = ants(&nats, &format!("task why {emails}")).await.unwrap();
    assert!(why.contains("held: frozen"), "{why}");
    let why = ants(&nats, &format!("task why {fix}")).await.unwrap();
    assert!(!why.contains("held"), "a bug of the milestone starts: {why}");
    ants(&nats, &format!("milestone exception grant {signup} {page} --reason 'the copy only'")).await.unwrap();
    let why = ants(&nats, &format!("task why {page}")).await.unwrap();
    assert!(!why.contains("held"), "{why}");

    // A merged task removed from the scope only, under its preview's digest and ants's approval.
    merged(&nats, &flag, 7).await;
    let preview = ants(&nats, &format!("milestone remove {signup} {flag} --preview")).await.unwrap();
    let removal = format!(
        "milestone remove {signup} {flag} --reason 'ships dark' --action scope-only --approve ants --preview-digest {}",
        digest(&preview)
    );
    ants(&nats, &removal).await.unwrap();

    // The work lands; each versioned board records, verifies and signs off its candidate.
    for task in [&records, &pair, &page, &fix] {
        ants(&nats, &format!("task close {task} --reason landed")).await.unwrap();
    }
    let (c_ants, c_hub) = ("a".repeat(40), "b".repeat(40));
    let unversioned =
        ants(&nats, &format!("milestone candidate record {signup} web 0.6.0 {}", "c".repeat(40))).await.unwrap_err();
    assert!(unversioned.contains("board web names no release version"), "{unversioned}");
    for (board, version, commit, task) in [("ants", "0.9.0", &c_ants, &records), ("hub", "1.4.0", &c_hub, &pair)] {
        ants(&nats, &format!("milestone candidate record {signup} {board} {version} {commit}")).await.unwrap();
        ants(&nats, &format!("milestone candidate verify {signup} {board} {version} {commit} --task {task}"))
            .await
            .unwrap();
        ants(&nats, &format!("milestone candidate sign-off {signup} {board} {version} {commit}")).await.unwrap();
    }

    // web's unfinished work carries over; then the milestone completes.
    let open = ants(&nats, &format!("milestone complete {signup}")).await.unwrap_err();
    assert!(open.contains(&format!("task {emails} is open in the scope")), "{open}");
    ants(
        &nats,
        &format!("milestone carryover {signup} {emails} --to {part_two} --reason 'after launch' --approve web"),
    )
    .await
    .unwrap();
    ants(&nats, &format!("milestone complete {signup}")).await.unwrap();
    let shown = ants(&nats, &format!("milestone show {signup} --all")).await.unwrap();
    assert!(shown.starts_with(&format!("{signup} [complete] Sign-up on the host")), "{shown}");
    assert!(shown.contains("left the scope: 1 removed and 1 carried over of the original"), "{shown}");

    // Completion leaves its boards unfocused: web goes back to its initiative, whose task is due again.
    ants(&nats, &format!("milestone focus web {messages} --reason 'back to messages'")).await.unwrap();
    let why = ants(&nats, &format!("task why {inbox}")).await.unwrap();
    assert!(why.contains("due: "), "{why}");

    // A keeper restarted reads the same history back.
    let before = state(&nats, &signup).await;
    signer.abort();
    let _signer = keeper(&server).await;
    assert_eq!(before, state(&nats, &signup).await);
    let shown = ants(&nats, &format!("milestone show {part_two}")).await.unwrap();
    assert!(shown.contains(&format!("{emails} [open]")), "{shown}");
}
