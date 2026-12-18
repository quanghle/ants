//! `ants milestone` end to end through the keeper served with the signer's credentials, run with a human's real
//! credentials.

use std::time::Duration;

use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{AntIdentity, IDENTITIES_BUCKET, Link, MergedPull, Role, TaskChange, TaskId, TaskOp, UserId};
use chrono::Utc;
use clap::Parser as _;

use crate::cli::{Cli, Command};
use crate::connection::Nats;
use crate::test_support::Server;

pub(super) fn p(id: &str) -> UserId {
    id.parse().unwrap()
}

fn words(args: &str) -> Vec<String> {
    let mut words = Vec::new();
    for (i, part) in args.split('\'').enumerate() {
        if i % 2 == 1 {
            words.push(part.to_owned());
        } else {
            words.extend(part.split_whitespace().map(str::to_owned));
        }
    }
    words
}

fn parse(args: &str) -> Command {
    Cli::try_parse_from(std::iter::once("ants".to_owned()).chain(words(args))).unwrap().command.unwrap()
}

/// What `ants ARGS` prints, joined, or why it failed; a removal whose preview changed is not approved again.
pub(super) async fn ants(nats: &Nats<'_>, args: &str) -> Result<String, String> {
    let lines = match parse(args) {
        Command::Milestone(args) => Box::pin(super::super::exec(nats, args, |_| None)).await,
        Command::Task(command) => Box::pin(crate::cmd::task::exec(nats, command)).await,
        Command::Board(command) => Box::pin(crate::cmd::board::exec(nats, command)).await,
        _ => panic!("{args}"),
    };
    let out = lines.map(|lines| lines.join("\n")).map_err(|e| format!("{e:#}"));
    eprintln!(
        "$ ants {args}\n{}\n",
        match &out {
            Ok(o) => o.clone(),
            Err(e) => format!("ERR {e}"),
        }
    );
    out
}

pub(super) async fn keeper(server: &Server) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let wait = Duration::from_secs(5);
    let approver =
        crate::credentials::approver::Approver::connect_signer(&server.url, &server.dir().join("auth"), None, wait)
            .await
            .unwrap();
    tokio::spawn(ants_daemon::tasks::keeper::serve(approver.client.clone(), approver.hub().clone(), None, None))
}

/// The id the first line of a `created …` or `milestone … changed` answer names.
pub(super) fn id(out: &str) -> String {
    let first = out.lines().next().unwrap();
    first.strip_prefix("created ").unwrap_or(first).split(' ').find(|w| w.contains('-')).unwrap().to_owned()
}

/// A milestone's whole state as `show --all` prints it, but for the time of the read: its record says what changed.
pub(super) async fn state(nats: &Nats<'_>, m: &str) -> String {
    let shown = ants(nats, &format!("milestone show {m} --all")).await.unwrap();
    shown
        .lines()
        .map(|l| l.split_once(" (record ").filter(|_| l.starts_with("  as of ")).map_or(l, |(_, rest)| rest))
        .collect::<Vec<_>>()
        .join("\n")
}

pub(super) fn digest(preview: &str) -> String {
    preview.lines().find_map(|l| l.trim().strip_prefix("digest: ")).unwrap().to_owned()
}

/// Link a merged pull request to `task`, as the forge reports one: what a revert or a disabling follows.
pub(super) async fn merged(nats: &Nats<'_>, task: &str, number: u64) {
    let (client, js) = nats.connect("test").await.unwrap();
    let asker = crate::tasks::asker(nats, &client, &js).await.unwrap();
    let link = Link::PullRequest {
        url: format!("https://github.com/acme/app/pull/{number}"),
        number: Some(number),
        merged: Some(MergedPull { head: None, merge: Some(format!("{number}").repeat(40)) }),
    };
    let task: TaskId = task.parse().unwrap();
    let op = TaskOp::Change { task, change: TaskChange::Linked { link } };
    crate::tasks::ask(&asker, &nats.me.id, op).await.unwrap();
}

/// The team squid, its boards ants and web and the keeper serving them.
async fn colony(server: &Server, nats: &Nats<'_>) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    colony_of(server, nats, &["ants", "web"]).await
}

/// The team squid, its `boards` and the keeper serving them.
pub(super) async fn colony_of(
    server: &Server,
    nats: &Nats<'_>,
    boards: &[&str],
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let js = nats.connect("test").await.unwrap().1;
    ants_daemon::hub::create_identities(&js).await.unwrap();
    ants_daemon::hub::ensure_bucket(&js, ants_daemon::hub::Object::Teams).await.unwrap();
    let kv = DirectKv::whole(&js, None, IDENTITIES_BUCKET).await.unwrap();
    for ant in ["zelda", "dev-a"] {
        let record = AntIdentity::new(p(ant), format!("{ant}-id"), Utc::now());
        kv.put(ant, serde_json::to_vec(&record).unwrap()).await.unwrap();
    }
    let squid = crate::cmd::team::TeamCommand::Create {
        team: p("squid"),
        lead: Some(p("zelda")),
        members: vec![p("dev-a")],
        owner: None,
        description: None,
    };
    Box::pin(crate::cmd::team::run(nats, squid)).await.unwrap();
    let signer = keeper(server).await;
    for board in boards {
        ants(nats, &format!("board create {board} --title {board} --team squid")).await.unwrap();
    }
    signer
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one lifecycle against one keeper, each step building on the ones before")]
async fn a_release_goal_and_a_local_initiative_run_from_creation_to_completion_through_the_keeper() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let signer = colony(&server, &nats).await;

    // A release goal of board ants, web taking part with its own release version, and a local initiative of web.
    let m = id(&ants(&nats, "milestone create One --board ants --release-version 1.0.0").await.unwrap());
    let local = id(&ants(&nats, "milestone create Local --board web").await.unwrap());
    ants(&nats, &format!("milestone invite {m} web")).await.unwrap();
    ants(&nats, &format!("milestone accept {m} web --release-version 2.0.0")).await.unwrap();
    let list = ants(&nats, "milestone list").await.unwrap();
    assert!(list.contains(&format!("{m} [planning] One (owner board ants, release path)")), "{list}");
    assert!(list.contains("  ants: accepted, release 1.0.0,") && list.contains("  web: accepted, release 2.0.0,"));
    assert!(list.contains(&format!("{local} [planning] Local (owner board web)\n")), "no release path: {list}");

    // Tasks join the scope as they are created or updated; a duplicate gives its place to its original.
    let a1 = ants(&nats, &format!("task create 'A one' --board ants --milestone {m}")).await.unwrap();
    assert!(a1.ends_with(&format!("in the scope of milestone {m} (record 6)")), "{a1}");
    let a1 = id(&a1);
    let w1 = id(&ants(&nats, "task create 'W one' --board web").await.unwrap());
    let w2 = id(&ants(&nats, "task create 'W two' --board web").await.unwrap());
    for w in [&w1, &w2] {
        let added = ants(&nats, &format!("task update {w} --milestone {m}")).await.unwrap();
        assert!(added.starts_with(&format!("task {w} in the scope of milestone {m}")), "{added}");
    }
    let a2 = id(&ants(&nats, &format!("task create 'A one again' --board ants --milestone {m}")).await.unwrap());
    let terms = format!("task close {a2} --reason same --duplicate-of {a1} --preview-digest x");
    assert!(ants(&nats, &terms).await.unwrap_err().contains("digest"), "a malformed digest is refused");
    let closed = ants(&nats, &format!("task close {a2} --reason same --duplicate-of {a1}")).await.unwrap();
    assert!(closed.contains("[done]"), "{closed}");
    let backlog = id(&ants(&nats, "task create Backlog --board ants").await.unwrap());

    // Activated, focused and frozen: the keeper explains every hold.
    ants(&nats, &format!("milestone activate {m}")).await.unwrap();
    let policy = ants(&nats, "milestone policy ants --spillover off --backlog off").await.unwrap();
    assert!(policy.starts_with("the focus of board ants changed"), "{policy}");
    let why = ants(&nats, &format!("task why {backlog}")).await.unwrap();
    assert_eq!(
        why,
        format!(
            "{backlog} is ready\n  held: backlog off: board ants focuses on {m} (One), and the task is in no milestone"
        )
    );
    let json: serde_json::Value =
        serde_json::from_str(&ants(&nats, &format!("task why {backlog} --json")).await.unwrap()).unwrap();
    assert_eq!(json["keeper"]["focus_hold"]["hold"], "backlog_off", "{json}");
    ants(&nats, &format!("milestone freeze {m} --reason 'code complete'")).await.unwrap();
    let why = ants(&nats, &format!("task why {a1}")).await.unwrap();
    assert!(why.ends_with(&format!("held: frozen: milestone {m} (One) is in feature_freeze")), "{why}");
    ants(&nats, &format!("milestone exception grant {m} {a1} --reason 'late fix'")).await.unwrap();
    assert!(!ants(&nats, &format!("task why {a1}")).await.unwrap().contains("held"), "the exception lifts the hold");

    // A removal after the freeze: previewed, refused unapproved, previewed again once stale, applied with exclusion.
    let preview = ants(&nats, &format!("milestone remove {m} {w1} --preview --request-exclusion")).await.unwrap();
    assert!(preview.contains("needs an approval (--approve BOARD)"), "{preview}");
    let stale = digest(&preview);
    let unapproved = format!("milestone remove {m} {w1} --reason drop --request-exclusion --preview-digest {stale}");
    let unapproved = ants(&nats, &unapproved).await.unwrap_err();
    assert!(unapproved.ends_with("--approve web"), "{unapproved}");
    assert!(ants(&nats, &format!("milestone show {m}")).await.unwrap().contains(&format!("{w1} [open]")), "kept");
    ants(&nats, &format!("task update {w1} --title 'W one, renamed'")).await.unwrap();
    let remove = format!("milestone remove {m} {w1} --reason drop --request-exclusion --approve web --preview-digest");
    let invalidated = ants(&nats, &format!("{remove} {stale}")).await.unwrap_err();
    assert!(invalidated.starts_with(&format!("the removal preview of milestone {m} changed since it was approved:\n  task {w1} changed\nthe removal previewed again:")), "{invalidated}");
    let fresh = digest(&invalidated);
    assert_ne!(fresh, stale);
    let removed = ants(&nats, &format!("{remove} {fresh}")).await.unwrap();
    assert!(removed.starts_with(&format!("milestone {m} changed")), "{removed}");

    // Candidates bound to their version and commit; a stale sign-off refused.
    let (c1, c2) = ("1".repeat(40), "2".repeat(40));
    ants(&nats, &format!("milestone candidate record {m} ants 1.0.0 {c1}")).await.unwrap();
    ants(&nats, &format!("milestone candidate verify {m} ants 1.0.0 {c1} --task {a1}")).await.unwrap();
    let stale = ants(&nats, &format!("milestone candidate sign-off {m} ants 1.0.0 {c2}")).await.unwrap_err();
    assert!(stale.contains(&format!("1.0.0 at {c2} is not board ants's current candidate")), "{stale}");
    ants(&nats, &format!("milestone candidate sign-off {m} ants 1.0.0 {c1}")).await.unwrap();
    ants(&nats, &format!("milestone candidate record {m} web 2.0.0 {c2}")).await.unwrap();
    ants(&nats, &format!("milestone candidate verify {m} web 2.0.0 {c2} --task {w2}")).await.unwrap();
    ants(&nats, &format!("milestone candidate sign-off {m} web 2.0.0 {c2}")).await.unwrap();

    // An ant's credentials change nothing; open work holds the completion until it rolls over.
    let ant = server.creds_as(&p("dev-a"), Role::Ant);
    let ant = Nats::new(&server.url, Some(&ant), None, None).unwrap();
    let refused = ants(&ant, &format!("milestone complete {m}")).await.unwrap_err();
    assert!(refused.contains("needs a human's credentials"), "{refused}");
    let open = ants(&nats, &format!("milestone complete {m}")).await.unwrap_err();
    assert!(open.contains(&format!("task {a1} is open in the scope")), "{open}");
    ants(&nats, &format!("task close {a1} --reason shipped")).await.unwrap();
    let rolled = format!(
        "milestone carryover {m} {w2} --to {local} --reason later --approve web --void-candidate web=2.0.0@{c2}"
    );
    ants(&nats, &rolled).await.unwrap();
    let voided = ants(&nats, &format!("milestone complete {m}")).await.unwrap_err();
    assert!(voided.ends_with("candidate 2.0.0 voided by a later change"), "{voided}");
    let c3 = "3".repeat(40);
    ants(&nats, &format!("milestone candidate record {m} web 2.0.1 {c3}")).await.unwrap();
    ants(&nats, &format!("milestone candidate verify {m} web 2.0.1 {c3} --task {w2}")).await.unwrap();
    ants(&nats, &format!("milestone candidate sign-off {m} web 2.0.1 {c3}")).await.unwrap();
    let done = ants(&nats, &format!("milestone complete {m}")).await.unwrap();
    assert!(done.starts_with(&format!("milestone {m} changed")), "{done}");

    // The keeper restarted, the history and status read back as they were.
    signer.abort();
    let _signer = keeper(&server).await;
    let shown = state(&nats, &m).await;
    assert!(shown.starts_with(&format!("{m} [complete] One")), "{shown}");
    assert!(
        shown.contains("1 done (1 of the original)") && shown.contains("1 removed and 1 carried over of the original"),
        "{shown}"
    );
    let local = ants(&nats, &format!("milestone show {local}")).await.unwrap();
    assert!(local.contains(&format!("{w2} [open]")), "carried over: {local}");
    let json: serde_json::Value =
        serde_json::from_str(&ants(&nats, "milestone list --all --json").await.unwrap()).unwrap();
    assert_eq!(json["outcome"], "milestones", "{json}");
}

#[tokio::test]
async fn a_refusal_and_a_denied_read_print_the_keepers_json_and_fail() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let _signer = keeper(&server).await;
    for (args, outcome) in
        [("milestone create One --board nope --json", "refused"), ("milestone show ms-zzz --json", "denied")]
    {
        let Command::Milestone(args) = parse(args) else { unreachable!() };
        let (stdout, exit) = super::super::printed(Box::pin(super::super::exec(&nats, args, |_| None)).await);
        let refused = exit.unwrap_err();
        let refused = refused.downcast_ref::<super::super::Refused>().expect("the keeper's refusal");
        let [json] = stdout.as_slice() else { panic!("{stdout:?}") };
        assert_eq!(refused.json.as_ref(), Some(json));
        let json: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(json["outcome"], outcome, "{json}");
    }
}

#[tokio::test]
async fn a_created_task_its_milestone_refuses_is_still_named() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let _signer = colony(&server, &nats).await;
    let error = ants(&nats, "task create Lost --board ants --milestone ms-zzz").await.unwrap_err();
    let (created, why) = error.split_once('\n').expect("the created line, then the refusal");
    assert!(created.starts_with("created ants-"), "{error}");
    assert!(why.contains("not added to milestone ms-zzz"), "{error}");
    let task = id(created);
    let error = ants(&nats, &format!("task update {task} --title Found --milestone ms-zzz")).await.unwrap_err();
    let (changed, _) = error.split_once('\n').expect("the changed line, then the refusal");
    assert!(changed.contains(&task.to_string()) && changed.contains("Found"), "{error}");
    assert!(error.contains(&format!("task {task} not added to milestone ms-zzz")), "{error}");
    assert!(ants(&nats, &format!("task show {task}")).await.unwrap().contains("Found"));
}

#[tokio::test]
async fn a_duplicate_closed_out_of_a_frozen_milestone_needs_its_approval_and_voids_the_candidate_it_names() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let _signer = colony(&server, &nats).await;
    let m = id(&ants(&nats, "milestone create One --board ants --release-version 1.0.0").await.unwrap());
    let original = id(&ants(&nats, "task create Original --board web").await.unwrap());
    let kept = id(&ants(&nats, &format!("task create Kept --board ants --milestone {m}")).await.unwrap());
    let duplicate = id(&ants(&nats, &format!("task create Duplicate --board ants --milestone {m}")).await.unwrap());
    ants(&nats, &format!("milestone activate {m}")).await.unwrap();
    ants(&nats, &format!("milestone freeze {m} --reason 'code complete'")).await.unwrap();
    let c1 = "1".repeat(40);
    ants(&nats, &format!("milestone candidate record {m} ants 1.0.0 {c1}")).await.unwrap();
    ants(&nats, &format!("milestone candidate verify {m} ants 1.0.0 {c1} --task {kept}")).await.unwrap();
    ants(&nats, &format!("milestone candidate sign-off {m} ants 1.0.0 {c1}")).await.unwrap();
    let preview = ants(&nats, &format!("milestone remove {m} {duplicate} --preview")).await.unwrap();
    let close =
        format!("task close {duplicate} --reason same --duplicate-of {original} --preview-digest {}", digest(&preview));
    let before = state(&nats, &m).await;

    let unapproved = ants(&nats, &format!("{close} --void-candidate 1.0.0@{c1}")).await.unwrap_err();
    assert!(unapproved.contains("needs an approval"), "{unapproved}");
    let unvoided = ants(&nats, &format!("{close} --approve")).await.unwrap_err();
    assert!(unvoided.contains("pinned candidate"), "{unvoided}");
    assert_eq!(before, state(&nats, &m).await, "refusals change nothing");
    let shown = ants(&nats, &format!("task show {duplicate}")).await.unwrap();
    assert!(!shown.contains("[done]"), "still open: {shown}");

    let closed = ants(&nats, &format!("{close} --approve --void-candidate 1.0.0@{c1}")).await.unwrap();
    assert!(closed.contains("[done]"), "{closed}");
    let shown = ants(&nats, &format!("milestone show {m}")).await.unwrap();
    for line in [
        format!("tasks not closed: 1 of 1\n    {kept} [open]"),
        "left the scope: 1 removed and 0 carried over of the original".to_owned(),
        format!("{duplicate} closed as a duplicate of {original} by alice"),
        "approved by alice".to_owned(),
        format!("voided candidate 1.0.0 at {c1}, decided by alice"),
        "readiness: not ready: candidate 1.0.0 voided by a later change".to_owned(),
    ] {
        assert!(shown.contains(&line), "{line}: {shown}");
    }
    assert_ne!(before, state(&nats, &m).await);
    let refused = ants(&nats, &format!("milestone candidate sign-off {m} ants 1.0.0 {c1}")).await.unwrap_err();
    assert!(refused.contains("void"), "the candidate named is voided: {refused}");
}

#[tokio::test]
async fn a_stale_removal_prints_the_new_preview_with_json_and_once_approved_is_asked_under_its_digest() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let _signer = colony(&server, &nats).await;
    let m = id(&ants(&nats, "milestone create One --board ants").await.unwrap());
    let task = id(&ants(&nats, &format!("task create Scoped --board ants --milestone {m}")).await.unwrap());
    ants(&nats, &format!("milestone activate {m}")).await.unwrap();
    let stale = digest(&ants(&nats, &format!("milestone remove {m} {task} --preview")).await.unwrap());
    ants(&nats, &format!("task update {task} --title Renamed")).await.unwrap();
    let fresh = digest(&ants(&nats, &format!("milestone remove {m} {task} --preview")).await.unwrap());
    assert_ne!(stale, fresh);
    let removal = format!("milestone remove {m} {task} --reason drop --preview-digest {stale}");
    let before = state(&nats, &m).await;

    let Command::Milestone(args) = parse(&format!("{removal} --json")) else { unreachable!() };
    let mut asked = false;
    let (stdout, exit) = super::super::printed(
        Box::pin(super::super::exec(&nats, args, |_| {
            asked = true;
            Some(true)
        }))
        .await,
    );
    assert!(!asked, "--json asks nothing");
    assert!(exit.is_err(), "fails all the same");
    let [json] = stdout.as_slice() else { panic!("{stdout:?}") };
    let json: serde_json::Value = serde_json::from_str(json).unwrap();
    assert_eq!(json["outcome"]["outcome"], "refused", "{json}");
    assert_eq!(json["preview"]["preview_digest"], fresh.as_str(), "{json}");
    assert_eq!(before, state(&nats, &m).await);

    let Command::Milestone(args) = parse(&removal) else { unreachable!() };
    let mut shown = Vec::new();
    let removed = Box::pin(super::super::exec(&nats, args, |lines| {
        shown = lines.to_vec();
        Some(true)
    }))
    .await
    .unwrap();
    assert!(shown.iter().any(|line| line.contains(&fresh)), "the new digest shown: {shown:?}");
    assert!(removed[0].starts_with(&format!("milestone {m} changed")), "{removed:?}");
    let shown = ants(&nats, &format!("milestone show {m}")).await.unwrap();
    assert!(!shown.contains(&format!("{task} [open]")), "{task} left the scope: {shown}");
}

#[tokio::test]
async fn a_removal_leaves_the_scope_only_or_asks_for_revert_or_disable_work_and_a_cancelled_one_changes_nothing() {
    let Some(server) = Server::start() else { return };
    let creds = server.creds_as(&p("alice"), Role::Human);
    let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let _signer = colony(&server, &nats).await;
    let m = id(&ants(&nats, "milestone create One --board ants").await.unwrap());
    let mut tasks = Vec::new();
    for title in ["Scoped", "Reverted", "Disabled"] {
        tasks.push(id(&ants(&nats, &format!("task create {title} --board ants --milestone {m}")).await.unwrap()));
    }
    let [scoped, reverted, disabled] = &tasks[..] else { unreachable!() };
    merged(&nats, reverted, 7).await;
    merged(&nats, disabled, 8).await;
    ants(&nats, &format!("milestone activate {m}")).await.unwrap();

    // Previewed, then not asked, or asked under a stale digest and not approved again: nothing changes.
    let preview = ants(&nats, &format!("milestone remove {m} {scoped} --preview")).await.unwrap();
    assert_eq!(
        digest(&preview),
        digest(&ants(&nats, &format!("milestone remove {m} {scoped} --preview")).await.unwrap())
    );
    ants(&nats, &format!("task update {scoped} --title 'Scoped, renamed'")).await.unwrap();
    let before = state(&nats, &m).await;
    let declined =
        ants(&nats, &format!("milestone remove {m} {scoped} --reason drop --preview-digest {}", digest(&preview)))
            .await
            .unwrap_err();
    assert!(declined.contains("the removal previewed again:"), "{declined}");
    let words = format!("milestone remove {m} {scoped} --reason drop --preview-digest {}", digest(&preview));
    let Command::Milestone(args) = parse(&words) else { unreachable!() };
    let mut shown = Vec::new();
    let declined = Box::pin(super::super::exec(&nats, args, |lines| {
        shown = lines.to_vec();
        Some(false)
    }))
    .await
    .unwrap_err();
    assert!(shown.iter().any(|line| line == "the removal previewed again:"), "{shown:?}");
    assert_eq!(format!("{declined:#}"), "nothing removed", "what was shown is not printed again");
    let after = state(&nats, &m).await;
    assert_eq!(before, after, "a cancelled removal changes nothing");
    let listed = ants(&nats, "task list --board ants").await.unwrap();
    assert_eq!(listed.lines().count(), 4, "no follow-up task: {listed}");

    // Scope-only, revert and disable-feature: only the last two make follow-up tasks, as named.
    for (task, terms, follow_up) in [
        (scoped, "--action scope-only".to_owned(), None),
        (reverted, "--action revert --follow-up 'ants=Revert the change'".to_owned(), Some("Revert the change")),
        (disabled, "--action disable-feature --follow-up 'ants=Disable the flag'".to_owned(), Some("Disable the flag")),
    ] {
        let preview = ants(&nats, &format!("milestone remove {m} {task} --preview")).await.unwrap();
        let removal =
            format!("milestone remove {m} {task} --reason drop {terms} --preview-digest {}", digest(&preview));
        let removed = ants(&nats, &removal).await.unwrap();
        assert!(removed.starts_with(&format!("milestone {m} changed")), "{removed}");
        let shown = ants(&nats, &format!("milestone show {m}")).await.unwrap();
        assert!(!shown.contains(&format!("{task} [open]")), "{task} left the scope: {shown}");
        let listed = ants(&nats, "task list --board ants").await.unwrap();
        if let Some(title) = follow_up {
            assert!(listed.contains(title), "{title}: {listed}");
        }
    }
    let listed = ants(&nats, "task list --board ants").await.unwrap();
    assert_eq!(listed.lines().count(), 6, "one follow-up each for revert and disable-feature: {listed}");
}
