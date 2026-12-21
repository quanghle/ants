//! Reads of the tasks asked of the keeper, against nats-server: each credential asks only on its own subject and hears
//! only its own answers, and the keeper, with the signer's credentials, answers each on the subject of who asked, so a
//! human's CLI and its web devices never hear each other's answers; and through `ants-client`, the signer's keeper
//! answers a human's milestone list, detail and removal preview on both, whose digest an apply then binds.

use crate::credentials::issued::Kind as Issued;

use super::*;

/// A client on `creds` reporting the server's errors, its replies under `prefix`.
async fn watched_creds(
    server: &Server,
    prefix: &str,
    creds: &str,
    name: &str,
) -> (Client, mpsc::UnboundedReceiver<String>) {
    let path = server.dir().join(format!("{name}.creds"));
    std::fs::write(&path, creds).unwrap();
    server.watched_prefix(prefix, &path).await
}

fn keeper_creds(server: &Server) -> String {
    let team = server.dir().join("auth");
    let path = team.join("taskread-keeper.creds");
    issue_keeper(&team, None, &path).unwrap();
    std::fs::read_to_string(path).unwrap()
}

/// No credentials of ants may publish it.
const NOWHERE: &str = "nowhere.at.all";

/// A round trip on `client`, which the server answers in order: the refusal of a publish to [`NOWHERE`] is the first
/// violation it sends, so it refused nothing sent before, and registered every subscription sent before.
async fn nothing_refused(client: &Client, errors: &mut mpsc::UnboundedReceiver<String>) {
    client.publish(NOWHERE, "".into()).await.unwrap();
    let v = next_violation(client, errors).await;
    assert!(v.contains(&format!("Publish to \"{NOWHERE}\"")), "refused before: {v}");
}

/// `client` publishes each of `allowed` and subscribes to each of `heard`, and the server refuses none of them; then
/// it refuses each of `refused` and `unheard`.
async fn rights(
    client: &Client,
    errors: &mut mpsc::UnboundedReceiver<String>,
    allowed: &[String],
    heard: &[String],
    refused: &[String],
    unheard: &[String],
) {
    let mut subs = Vec::new();
    for s in heard {
        subs.push(client.subscribe(s.clone()).await.unwrap());
    }
    for s in allowed {
        client.publish(s.clone(), "{}".into()).await.unwrap();
    }
    nothing_refused(client, errors).await;
    for s in refused {
        client.publish(s.clone(), "{}".into()).await.unwrap();
        let v = next_violation(client, errors).await;
        assert!(v.contains(&format!("Publish to \"{s}\"")), "{s}: {v}");
    }
    for s in unheard {
        let _sub = client.subscribe(s.clone()).await.unwrap();
        let v = next_violation(client, errors).await;
        assert!(v.contains(&format!("Subscription to \"{s}\"")), "{s}: {v}");
    }
}

fn all(subjects: &[&str]) -> Vec<String> {
    subjects.iter().map(|&s| s.to_owned()).collect()
}

#[tokio::test]
async fn each_credential_asks_reads_of_the_tasks_and_hears_their_answers_only_on_its_own_subjects() {
    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let (alice, dev_a, pa, watch, hook) = (p("alice"), p("dev-a"), p("pa"), p("watch"), p("hook"));

    let (ant, mut errors) = server.watched(&dev_a).await;
    let own = [subject::taskread(&dev_a)];
    let reply = [subject::taskread_reply(&dev_a)];
    let refused = all(&["ants.taskread.dev-b", "ants.taskread.dev-a.person", "ants.taskread.dev-a.web"]);
    let unheard = all(&["_PERSON.dev-a.taskread", "_PERSON.>", "_INBOX.dev-b.taskread"]);
    rights(&ant, &mut errors, &own, &reply, &refused, &unheard).await;

    let creds = server.dir().join("pa-assistant.creds");
    let new = Registered { assistant_of: Some(alice.clone()), ..Registered::default() };
    let assistant = Permissions::for_assistant(&pa, &alice);
    Issue::new(&team, &pa, Kind::Assistant, assistant).with(&new).into_file(&creds).unwrap();
    let (assistant, mut errors) = server.watched_with(&pa, &creds).await;
    let own = [subject::taskread(&pa)];
    let reply = [subject::taskread_reply(&pa)];
    let refused = all(&["ants.taskread.pa.person", "ants.taskread.alice.person", "ants.taskread.alice"]);
    let unheard = all(&["_PERSON.pa.taskread", "_PERSON.alice.taskread"]);
    rights(&assistant, &mut errors, &own, &reply, &refused, &unheard).await;

    let laptop = server.creds_as(&alice, Role::Human);
    let (human, mut errors) = server.watched_with(&alice, &laptop).await;
    let own = [subject::taskread_human(&alice)];
    let reply = [subject::taskread_human_reply(&alice)];
    let refused = all(&["ants.taskread.alice", "ants.taskread.alice.web", "ants.taskread.bob.person"]);
    let unheard = all(&["_PERSON.bob.taskread", "_PERSON.>"]);
    rights(&human, &mut errors, &own, &reply, &refused, &unheard).await;

    let out = server.dir().join("alice-web.creds");
    let new = Registered { web: true, ..Registered::default() };
    Issue::new(&team, &alice, Kind::Human, Permissions::for_web(&alice)).with(&new).into_file(&out).unwrap();
    let (web, mut errors) = server.watched_with(&alice, &out).await;
    let own = [subject::taskread_web(&alice)];
    let reply = [subject::taskread_web_reply(&alice)];
    let refused = all(&["ants.taskread.alice.person", "ants.taskread.alice", "ants.taskread.bob.web"]);
    let unheard = all(&["_PERSON.alice.taskread", "_PERSON.>", "_INBOX.bob.taskread.web"]);
    rights(&web, &mut errors, &own, &reply, &refused, &unheard).await;

    // Observers and webhooks ask no read.
    for (user, kind, permissions) in [
        (&watch, Issued::Observer, Permissions::for_observer(&watch)),
        (&hook, Issued::Webhook, Permissions::for_webhook(&hook, &[])),
    ] {
        let creds = server.dir().join(format!("{user}.creds"));
        issue_with(&team, user, kind, permissions, &creds).unwrap();
        let (client, mut errors) = server.watched_with(user, &creds).await;
        let refused =
            [subject::taskread(user), format!("{}.person", subject::taskread(user)), subject::taskread_web(user)];
        rights(&client, &mut errors, &[], &[], &refused, &[]).await;
    }

    // The keeper hears every read and asks none; it answers only on the replies' own subjects.
    let creds = keeper_creds(&server);
    let (keeper, mut errors) = watched_creds(&server, ants_proto::KEEPER_INBOX, &creds, "keeper").await;
    let heard = all(&[
        subject::ALL_TASKREAD_REQUESTS,
        subject::ALL_HUMAN_TASKREAD_REQUESTS,
        subject::ALL_WEB_TASKREAD_REQUESTS,
    ]);
    let answers =
        [subject::taskread_reply(&dev_a), subject::taskread_human_reply(&alice), subject::taskread_web_reply(&alice)];
    let refused = [
        subject::taskread(&dev_a),
        subject::taskread_human(&alice),
        subject::taskread_web(&alice),
        "_INBOX.alice.taskread.other".to_owned(),
        "_INBOX.alice.taskadm.web".to_owned(),
        "_PERSON.alice.other".to_owned(),
    ];
    rights(&keeper, &mut errors, &answers, &heard, &refused, &[]).await;
}

#[tokio::test]
async fn the_keeper_answers_a_human_s_cli_and_its_web_device_each_on_its_own_and_neither_hears_the_other_s() {
    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let (alice, dev_a) = (p("alice"), p("dev-a"));

    let creds = keeper_creds(&server);
    let (keeper, mut k_errors) = watched_creds(&server, ants_proto::KEEPER_INBOX, &creds, "keeper").await;
    let mut asked = keeper.subscribe(subject::ALL_TASKREAD_REQUESTS).await.unwrap();
    let mut asked_human = keeper.subscribe(subject::ALL_HUMAN_TASKREAD_REQUESTS).await.unwrap();
    let mut asked_web = keeper.subscribe(subject::ALL_WEB_TASKREAD_REQUESTS).await.unwrap();
    nothing_refused(&keeper, &mut k_errors).await;

    let laptop = server.creds_as(&alice, Role::Human);
    let (human, mut h_errors) = server.watched_with(&alice, &laptop).await;
    let out = server.dir().join("alice-web.creds");
    let new = Registered { web: true, ..Registered::default() };
    Issue::new(&team, &alice, Kind::Human, Permissions::for_web(&alice)).with(&new).into_file(&out).unwrap();
    let (web, mut w_errors) = server.watched_with(&alice, &out).await;
    let (ant, mut a_errors) = server.watched(&dev_a).await;

    // Each listens where its answers come; the web device as widely as its credentials let it, all of its human's
    // inbox, and the human's CLI on every answer of its own.
    let mut cli_answers = human.subscribe(subject::taskread_human_reply(&alice)).await.unwrap();
    let mut web_answers = web.subscribe(format!("{}.>", inbox_prefix(&alice))).await.unwrap();
    let mut ant_answers = ant.subscribe(subject::taskread_reply(&dev_a)).await.unwrap();
    for (client, errors) in [(&human, &mut h_errors), (&web, &mut w_errors), (&ant, &mut a_errors)] {
        nothing_refused(client, errors).await;
    }

    // Each asks with its reply subject; the keeper answers each on it.
    let asks = [
        (&human, subject::taskread_human(&alice), subject::taskread_human_reply(&alice), &mut asked_human, "cli"),
        (&web, subject::taskread_web(&alice), subject::taskread_web_reply(&alice), &mut asked_web, "web"),
        (&ant, subject::taskread(&dev_a), subject::taskread_reply(&dev_a), &mut asked, "ant"),
    ];
    for (client, ask, reply, heard, answer) in asks {
        client.publish_with_reply(ask.clone(), reply.clone(), "{}".into()).await.unwrap();
        let msg = timeout(WAIT, heard.next()).await.expect("the keeper hears no read").unwrap();
        assert_eq!((msg.subject.as_str(), msg.reply.as_deref()), (ask.as_str(), Some(reply.as_str())));
        keeper.publish(reply, answer.into()).await.unwrap();
    }
    nothing_refused(&keeper, &mut k_errors).await;

    // The web device hears its own answer and nothing of the CLI's, answered before it; the CLI hears its own.
    let heard = timeout(WAIT, web_answers.next()).await.expect("no answer to the web device").unwrap();
    assert_eq!(
        (heard.subject.as_str(), &heard.payload[..]),
        (subject::taskread_web_reply(&alice).as_str(), &b"web"[..])
    );
    let heard = timeout(WAIT, cli_answers.next()).await.expect("no answer to the CLI").unwrap();
    assert_eq!(&heard.payload[..], b"cli");
    let heard = timeout(WAIT, ant_answers.next()).await.expect("no answer to the ant").unwrap();
    assert_eq!(&heard.payload[..], b"ant");
    for (client, errors) in [(&human, &mut h_errors), (&web, &mut w_errors), (&ant, &mut a_errors)] {
        nothing_refused(client, errors).await;
    }
    assert!(timeout(Duration::from_millis(200), web_answers.next()).await.is_err(), "the web device heard more");
    assert!(timeout(Duration::from_millis(200), cli_answers.next()).await.is_err(), "the CLI heard more");

    // And a web device never listens to the CLI's.
    let _sub = web.subscribe(subject::taskread_human_reply(&alice)).await.unwrap();
    let v = next_violation(&web, &mut w_errors).await;
    assert!(v.contains("Subscription to \"_PERSON.alice.taskread\""), "{v}");
}

/// `ants-client` reading as `human` with `creds`, on the web device's route when `web`.
async fn client_on(server: &Server, human: &UserId, creds: &std::path::Path, web: bool) -> ants_client::client::Client {
    let session = ants_client::client::Session {
        human: human.clone(),
        domain: None,
        account: None,
        name: "test".into(),
        capabilities: ants_client::device::Capabilities::all(),
        web,
    };
    let transport = ants_test_support::NatsTransport::new(&server.url, Some(creds));
    let client = ants_client::client::Client::new(std::rc::Rc::new(transport), session);
    client.connect().await.unwrap();
    client
}

fn read<T: std::fmt::Debug>(outcome: ants_client::client::milestones::ReadOutcome<T>) -> T {
    match outcome {
        ants_client::client::milestones::ReadOutcome::Ok(read) => read,
        ants_client::client::milestones::ReadOutcome::Denied(denial) => panic!("denied: {denial}"),
    }
}

#[tokio::test]
async fn the_signer_s_keeper_answers_a_human_s_milestone_reads_on_the_cli_and_the_web_and_binds_an_apply_to_its_preview()
 {
    use ants_daemon::tasks::keeper;
    use ants_proto::{
        Link, ListMilestonesQuery, MergedPull, MilestoneOp, RemovalAction, RemovalTerms, RemovalWorkState, Requester,
        ShowMilestoneQuery, TaskChange, TaskDraft, TaskOp, TaskOutcome, TaskRequest, Team,
    };

    let Some(server) = Server::start() else { return };
    let team = server.dir().join("auth");
    let (human, dev_a) = (ants_test_support::human(), p("dev-a"));
    let (h_client, h_js) = server.connect(&human).await;
    let (a_client, a_js) = server.connect(&dev_a).await;
    super::tasks::with_board(&h_js, &human, (&a_js, &dev_a), Team::new(p("backend"), dev_a.clone(), human.clone()))
        .await;
    let serving = super::tasks::signer_keeper(&server).await;

    // dev-a, who leads the board's team, makes milestone "Now" holding a task whose pull request merged.
    let lead = Requester::Ant(dev_a.clone());
    let ask = async |client: &Client, request: TaskRequest| {
        let answer = keeper::request(client, &request).await.unwrap();
        answer.unwrap_or_else(|| panic!("no answer to {:?}", request.op))
    };
    let create = MilestoneOp::Create {
        name: "Now".into(),
        board: "sq".parse().unwrap(),
        release_version: None,
        local_owner: None,
    };
    let TaskOutcome::MilestoneApplied { milestone, .. } =
        ask(&a_client, TaskRequest::new(&lead, TaskOp::Milestone(create))).await
    else {
        panic!()
    };
    let draft = TaskOp::Create { board: "sq".parse().unwrap(), parent: None, draft: TaskDraft::new("Merged work", 2) };
    let (task, _) = super::tasks::applied(&h_client, &TaskRequest::new(&Requester::Human(human.clone()), draft)).await;
    let link = Link::PullRequest {
        url: "https://github.com/acme/app/pull/7".into(),
        number: Some(7),
        merged: Some(MergedPull { head: None, merge: Some("0123456789abcdef0123456789abcdef01234567".into()) }),
    };
    let linked = TaskOp::Change { task: task.clone(), change: TaskChange::Linked { link } };
    super::tasks::applied(&h_client, &TaskRequest::new(&Requester::Human(human.clone()), linked)).await;
    let scope =
        MilestoneOp::ScopeAdd { milestone: milestone.clone(), tasks: vec![task.clone()], blocker: false, reason: None };
    let scoped = ask(&a_client, TaskRequest::new(&lead, TaskOp::Milestone(scope))).await;
    assert!(matches!(scoped, TaskOutcome::MilestoneApplied { .. }), "{scoped:?}");

    // The human reads it on its CLI's credentials and on its web device's, each answered alike.
    let out = server.dir().join("human-web.creds");
    let new = Registered { web: true, ..Registered::default() };
    Issue::new(&team, &human, Kind::Human, Permissions::for_web(&human)).with(&new).into_file(&out).unwrap();
    let cli = server.creds_as(&human, Role::Human);
    let mut digest = None;
    for (creds, web) in [(&cli, false), (&out, true)] {
        let reader = client_on(&server, &human, creds, web).await;
        let list = read(reader.milestones(ListMilestonesQuery::default()).await.unwrap());
        assert_eq!(list.milestones.iter().map(|m| &m.milestone.id).collect::<Vec<_>>(), [&milestone]);
        assert_eq!(list.viewer.web, web);
        let show = ShowMilestoneQuery {
            milestone: milestone.clone(),
            board: None,
            task_scope: Default::default(),
            cursor: None,
            limit: None,
        };
        let shown = read(reader.milestone(show).await.unwrap());
        assert_eq!(shown.boards[0].tasks.iter().map(|t| &t.id).collect::<Vec<_>>(), [&task]);
        let preview = read(reader.removal_preview(&milestone, std::slice::from_ref(&task), false).await.unwrap());
        assert_eq!(preview.items[0].work_state, RemovalWorkState::Merged);
        assert_eq!(*digest.get_or_insert_with(|| preview.preview_digest.clone()), preview.preview_digest);
    }

    // dev-a removes the task under the digest the human's preview showed.
    let removal = RemovalTerms {
        reason: "not this time".into(),
        preview_digest: digest.unwrap(),
        request_exclusion: false,
        approvals: Default::default(),
        candidate_decisions: Default::default(),
        action: RemovalAction::ScopeOnly,
        follow_ups: Vec::new(),
    };
    let remove = MilestoneOp::RemoveTasks { milestone, tasks: vec![task], removal };
    let removed = ask(&a_client, TaskRequest::new(&lead, TaskOp::Milestone(remove))).await;
    assert!(matches!(removed, TaskOutcome::MilestoneApplied { .. }), "{removed:?}");
    serving.abort();
}
