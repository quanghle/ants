//! Tests of the wait on a pull request: over a server with the task board and dev-b's daemon, with a stand-in for the
//! trail pr-blocked, the merge of the task's own pull request closes the task as done with the merged commit and no
//! wake, the pull request the daemon opens being linked first; a merge the acceptance asks work after, a merge of the
//! result of an attempt lacking its trail, the merge of a pull request not the task's result and a close without a
//! merge fire the wait with what the check saw; so does a first check finding the pull request ready to merge, once, or
//! blocked by something new to the ant, also after a restart; a URL of no
//! forge, a daemon running no trails, a colony with no trail pr-blocked saved or a /pulls/N link to a host answering
//! without the Forgejo API can never fire it, one not answering keeps it, saying why. Then the parts: what each check decides (the first sets what
//! later ones are compared with, a change fires), what of a first check is news to the ant, the reading of a pull request's URL and the trail's args, of the
//! trail's result, of an acceptance asking for work after the merge, and the output made fit for the log. Checks failing
//! in a row wake the ant once with the last error, the wait staying armed, and one that does not fail starts the count
//! again (a streak of its own telling again).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ants_proto::{
    Link, MergedPull, Requester, TaskDraft, TaskEvent, TaskId, TaskOp, TaskRequest, TaskState, TrailFunction,
};
use ants_test_support::user as p;
use chrono::TimeDelta;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::watch;

use super::super::tests::{checked_by, checked_with, fired, park, wait};
use super::super::{MAX_TASK_REASON, Remote, TrailChecks};
use super::*;
use crate::sync::MutexExt as _;
use crate::tasks::attempts::tests::{Fixture, quiet};
use crate::tasks::keeper::tests::{applied, human};

/// The trail's stand-in: answers each check with the result kept for its args' pull request, after a read of its own
/// through the check's reads, and keeps the args it was given; with `unsaved`, it tells no trail saved and fails each
/// check.
#[derive(Default)]
struct Forge {
    results: Mutex<BTreeMap<String, Value>>,
    asked: Mutex<Vec<Value>>,
    /// How many checks it was asked for, told as each comes.
    checks: watch::Sender<usize>,
    unsaved: bool,
    command: Option<&'static str>,
}

impl Forge {
    fn answer(&self, repo_pr: &str, result: Value) {
        self.results.locked().insert(repo_pr.to_owned(), result);
    }
}

impl TrailChecks for Forge {
    fn check<'a>(
        &'a self,
        name: &'a str,
        args: Value,
        reads: &'a crate::sense::Reads<'a>,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            if self.unsaved {
                return Err(format!("no trail is saved as {name}"));
            }
            assert_eq!(name, TRAIL);
            let command = self.command.unwrap_or("echo read");
            let read = reads.read(TrailFunction::Command, json!({"command": command})).await;
            if let ants_proto::CallAnswer::Ok(v) = &read
                && v["status"] != 0
            {
                return Err(format!("{command} failed"));
            }
            assert!(matches!(&read, ants_proto::CallAnswer::Ok(_)), "{read:?}");
            self.asked.locked().push(args.clone());
            self.checks.send_modify(|checks| *checks += 1);
            let key = format!("{}#{}", args["repo"].as_str().unwrap_or_default(), args["pr"]);
            self.results.locked().get(&key).cloned().ok_or_else(|| format!("no pull request {key}"))
        })
    }

    fn saved<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool, String>> {
        Box::pin(async move { Ok(!self.unsaved && name == TRAIL) })
    }
}

/// The head commit the stand-in tells of a merged pull request.
const HEAD: &str = "ba5eba11";

fn merged(commit: &str) -> Value {
    json!({"output": "o/r#7 is merged", "done": true, "state": "merged", "commit": commit, "head": HEAD})
}

/// The waits on pull requests answered by `forge`, their reads running unasked.
fn through(forge: &Arc<Forge>) -> Remote<'static> {
    Remote { trails: Some(forge.clone()), allow: &[], unasked: true, redactor: Redactor::default(), tell_after: None }
}

async fn edit_acceptance(fx: &Fixture, task: &TaskId, acceptance: &str) {
    let change = TaskChange::Edited {
        title: None,
        body: None,
        acceptance: Some(acceptance.to_owned()),
        kind: None,
        no_trail: None,
    };
    applied(fx.lead.ask(&TaskRequest::new(&human(), TaskOp::Change { task: task.clone(), change })).await.unwrap());
}

#[tokio::test]
async fn the_merge_of_the_task_s_own_pull_request_closes_it_done_with_the_commit_and_no_wake() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    forge.answer("o/r#7", merged("f00dcafe"));
    let none = BTreeMap::new();
    let (task, fence, thread) = fx.started("Ship it", "m1").await;
    let run = TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() };
    let mut link = TaskRequest::new(&Requester::Ant(p("dev-b")), TaskOp::Change { task: task.clone(), change: run });
    link.thread_id = Some(thread.clone());
    link.fence = Some(fence);
    applied(fx.keeping.ask(&link).await.unwrap());
    park(&fx, &task, fence, wait(WaitKind::PullRequest, None, TimeDelta::days(3))).await;

    let linking = async {
        quiet().await;
        assert_eq!(fx.task(&task).await.task.state, TaskState::Waiting, "no pull request linked yet");
        crate::tasks::waits::published(&fx.attempts(), &thread, "https://github.com/o/r/pull/7").await;
    };
    let closed = |h: &TaskHistory| h.task.state.is_closed();
    let (history, ()) = tokio::join!(checked_with(&fx, &task, &none, through(&forge), closed), linking);
    let task = history.expect("closed by the merge").task;
    assert_eq!(task.state, TaskState::Done);
    assert_eq!(task.reason.as_deref(), Some("pull request https://github.com/o/r/pull/7 merged as commit f00dcafe"));
    let merged = Some(MergedPull { head: Some(HEAD.into()), merge: Some("f00dcafe".into()) });
    let url = "https://github.com/o/r/pull/7".into();
    assert_eq!(task.links, vec![Link::PullRequest { url, number: Some(7), merged }], "the merge is on the link");
    assert_eq!(forge.asked.locked().first(), Some(&json!({"pr": 7, "repo": "o/r"})));
    assert!(fx.sent().is_empty(), "no turn");
}

#[tokio::test]
async fn a_merge_with_work_after_it_one_not_the_task_s_result_and_a_close_fire_the_wait_with_what_was_seen() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    forge.answer("o/r#7", merged("f00d"));
    forge.answer("o/r#8", json!({"output": "o/r#8 is closed", "done": true, "state": "closed", "commit": null}));
    let none = BTreeMap::new();
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    let output = |h: &TaskHistory| h.task.wait.as_ref().and_then(|w| w.fired.clone()).and_then(|f| f.output);

    let (task, fence, _) = fx.started("Ship, then deploy", "m1").await;
    edit_acceptance(&fx, &task, "Deployed to staging after the merge.").await;
    let url = "https://github.com/o/r/pull/7";
    applied(fx.ask(&task, fence, TaskChange::Linked { link: link(url) }).await);
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.unwrap();
    assert_eq!((history.task.state, fired(&history)), (TaskState::Active, Some(WaitOutcome::Fired)));
    assert_eq!(output(&history).as_deref(), Some("o/r#7 is merged"));

    let (task, fence, _) = fx.started("Ship with no trail", "m1").await;
    applied(fx.ask(&task, fence, TaskChange::Linked { link: link(url) }).await);
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.unwrap();
    assert_eq!(fired(&history), Some(WaitOutcome::Fired), "no trail run nor reason: the ant closes it");

    let (task, fence, _) = fx.started("Wait for theirs", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.unwrap();
    assert_eq!(fired(&history), Some(WaitOutcome::Fired), "not the task's result: the ant closes it");

    let (task, fence, _) = fx.started("Closed unmerged", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some("https://github.com/o/r/pull/8"), TimeDelta::days(3)))
        .await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.unwrap();
    assert_eq!((fired(&history), output(&history).as_deref()), (Some(WaitOutcome::Fired), Some("o/r#8 is closed")));
}

#[tokio::test]
async fn a_pull_request_ready_by_the_first_check_wakes_the_ant_once_and_a_failure_before_it_does_too() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    let seen = |output: &str, act: &str| json!({"output": output, "done": false, "state": "open", "act": [act]});
    let ready = seen("o/r#7 is ready to merge", "ready to merge");
    forge.answer("o/r#7", ready.clone());
    let none = BTreeMap::new();
    let output = |h: &TaskHistory| h.task.wait.as_ref().and_then(|w| w.fired.clone()).and_then(|f| f.output);
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    let waits = || wait(WaitKind::PullRequest, Some("https://github.com/o/r/pull/7"), TimeDelta::days(3));
    let (task, fence, _) = fx.started("Ship it", "m1").await;

    park(&fx, &task, fence, waits()).await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.expect("not at its deadline");
    assert_eq!(fired(&history), Some(WaitOutcome::Fired));
    assert_eq!(output(&history).as_deref(), Some("o/r#7 is ready to merge"));

    // Waiting on, for another to merge it.
    park(&fx, &task, fence, waits()).await;
    let asked = forge.asked.locked().len();
    let told_once = async {
        let mut checks = forge.checks.subscribe();
        checks.wait_for(|checks| *checks > asked).await.unwrap();
        quiet().await;
        fired(&fx.task(&task).await)
    };
    assert_eq!(checked_by(&fx, &none, through(&forge), told_once).await, None, "checked, and found as told");
    assert_eq!(forge.asked.locked().len(), asked + 1, "checked once, the next check minutes later");

    // A check failed while no checker ran: the next one's first check tells it.
    forge.answer("o/r#7", seen("o/r#7 is blocked:\n- checks failing: test", "checks failing: test"));
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.expect("fired by the failure");
    assert_eq!(output(&history).as_deref(), Some("o/r#7 is blocked:\n- checks failing: test"));
}

#[tokio::test]
async fn github_and_forgejo_told_blockers_mark_replacement_waits_and_a_new_check_clears_them() {
    for url in ["https://github.com/o/r/pull/7", "https://forge.example/o/r/pulls/7"] {
        let Some(fx) = Fixture::start().await else { return };
        let forge = Arc::new(Forge::default());
        let seen = |output: &str, act: &[&str]| json!({"output": output, "done": false, "state": "open", "act": act});
        let failure = seen("o/r#7 is blocked:\n- checks failing: test", &["checks failing: test"]);
        forge.answer("o/r#7", failure.clone());
        let (task, fence, _) = fx.started("Fix a pull request", "m1").await;
        let waits = || wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3));
        park(&fx, &task, fence, waits()).await;
        let history =
            checked_with(&fx, &task, &BTreeMap::new(), through(&forge), |h| fired(h).is_some()).await.unwrap();
        assert_eq!(history.task.wait.as_ref().unwrap().told_blockers, ["checks failing: test"]);
        park(&fx, &task, fence, waits()).await;
        let history = fx.task(&task).await;
        assert_eq!(history.task.wait.as_ref().unwrap().told_blockers, ["checks failing: test"]);
        let asked = forge.asked.locked().len();
        let unchanged = async {
            let mut checks = forge.checks.subscribe();
            checks.wait_for(|checks| *checks > asked).await.unwrap();
            quiet().await;
            fx.task(&task).await
        };
        let history = checked_by(&fx, &BTreeMap::new(), through(&forge), unchanged).await;
        assert!(history.task.wait.as_ref().unwrap().is_armed());
        assert_eq!(history.task.wait.as_ref().unwrap().told_blockers, ["checks failing: test"]);
        forge.answer("o/r#7", seen("o/r#7 is blocked:\n- checks running", &[]));
        let history = checked_with(&fx, &task, &BTreeMap::new(), through(&forge), |h| {
            h.task.wait.as_ref().is_some_and(|w| w.told_blockers.is_empty())
        })
        .await
        .unwrap();
        assert!(history.task.wait.as_ref().unwrap().told_blockers.is_empty());
        assert!(history.task.wait.as_ref().unwrap().is_armed(), "a first check with no new act wakes nothing");
        forge.answer("o/r#7", seen("o/r#7 is ready to merge", &["ready to merge"]));
        let history =
            checked_with(&fx, &task, &BTreeMap::new(), through(&forge), |h| fired(h).is_some()).await.unwrap();
        assert!(history.task.wait.as_ref().unwrap().told_blockers.is_empty(), "ready to merge is not a blocker");
    }
}

#[tokio::test]
async fn a_url_of_no_forge_a_daemon_running_no_trails_or_no_trail_saved_can_never_fire_the_wait() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    let none = BTreeMap::new();
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    let (task, fence, _) = fx.started("A merge request", "m1").await;
    let gitlab = "https://gitlab.com/o/r/-/merge_requests/7";
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(gitlab), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.unwrap();
    assert_eq!(fired(&history), Some(WaitOutcome::CannotFire));

    let (task, fence, _) = fx.started("No trails", "m1").await;
    let url = "https://dev.example.net/o/r/pulls/7";
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, Remote::default(), fired_now).await.unwrap();
    assert_eq!(fired(&history), Some(WaitOutcome::CannotFire));
    assert!(forge.asked.locked().is_empty());

    // At once, on the first failed check, not at the deadline three days on.
    let unsaved = Arc::new(Forge { unsaved: true, ..Forge::default() });
    let (task, fence, _) = fx.started("No trail saved", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, through(&unsaved), fired_now).await.unwrap();
    let why = history.task.wait.as_ref().and_then(|w| w.fired.clone()).and_then(|f| f.output);
    assert_eq!(fired(&history), Some(WaitOutcome::CannotFire));
    assert!(why.as_deref().is_some_and(|why| why.starts_with("no trail pr-blocked is saved")), "{why:?}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_missing_checker_command_fails_the_wait_at_once() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge { command: Some("ants-missing-checker-tool"), ..Forge::default() });
    let (task, fence, _) = fx.started("Missing tool", "m1").await;
    let forgejo = host("200 OK", r#"{"version":"11.0.0"}"#).await;
    let url = format!("{forgejo}/o/r/pulls/7");
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(&url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &BTreeMap::new(), through(&forge), |h| fired(h).is_some()).await.unwrap();
    assert_eq!(fired(&history), Some(WaitOutcome::CannotFire));
    let why = history.task.wait.unwrap().fired.unwrap().output.unwrap();
    assert!(why.contains("command not found") && why.contains("ants-missing-checker-tool"), "{why}");
}

#[cfg(unix)]
#[tokio::test]
async fn the_shell_status_distinguishes_a_missing_tool_from_a_transient_failure() {
    for (command, missing) in [("ants-missing-checker-tool", true), ("exit 127", true), ("exit 1", false)] {
        let forge = Forge { command: Some(command), ..Forge::default() };
        let context = crate::conditions::Context {
            workdir: std::path::Path::new("."),
            env: &BTreeMap::new(),
            allow: &[],
            unasked: true,
            items: None,
            now: Utc::now(),
        };
        let error = super::super::run_trail(&forge, TRAIL, json!({}), context).await.unwrap_err();
        assert_eq!(error.is::<super::super::MissingCommand>(), missing, "{error:#}");
    }
}

/// A host serving each request `status` with `body`, its origin `http://127.0.0.1:PORT`.
async fn host(status: &'static str, body: &'static str) -> String {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut request = [0; 4096];
            let _ = stream.read(&mut request).await;
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    origin
}

#[tokio::test]
async fn a_pulls_link_to_a_host_without_the_forgejo_api_cannot_fire_at_its_first_failed_check() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    let none = BTreeMap::new();
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    let why = |h: &TaskHistory| h.task.wait.as_ref().and_then(|w| w.fired.clone()).and_then(|f| f.output);

    let anthub = host("404 Not Found", "").await;
    let url = format!("{anthub}/quang/ants-web/pulls/10");
    let (task, fence, _) = fx.started("Not a Forgejo", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(&url), TimeDelta::days(3))).await;
    let history = checked_with(&fx, &task, &none, through(&forge), fired_now).await.expect("not at its deadline");
    assert_eq!(fired(&history), Some(WaitOutcome::CannotFire));
    let why = why(&history).unwrap_or_default();
    assert!(why.contains("/api/v1/version answers HTTP 404, no Forgejo API"), "{why}");

    // A Forgejo whose check fails keeps the wait, to its deadline.
    let forgejo = host("200 OK", r#"{"version":"11.0.0"}"#).await;
    let url = format!("{forgejo}/o/r/pulls/10");
    let (task, fence, _) = fx.started("A Forgejo down a while", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(&url), TimeDelta::days(3))).await;
    assert!(checked_with(&fx, &task, &none, through(&forge), fired_now).await.is_none(), "still waiting");

    // So does a host that does not answer.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/o/r/pulls/10", listener.local_addr().unwrap());
    drop(listener);
    let (task, fence, _) = fx.started("A host not answering", "m1").await;
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(&url), TimeDelta::days(3))).await;
    assert!(checked_with(&fx, &task, &none, through(&forge), fired_now).await.is_none(), "still waiting");
}

#[test]
fn only_a_definite_answer_of_no_forgejo_to_its_version_says_the_host_is_not_forgejo() {
    let answer = |body: &str, code: &str| not_forgejo(&format!("{body}\n{code}"));
    for code in ["404", "405", "410", "400"] {
        assert_eq!(answer("", code), Some(format!("answers HTTP {code}, no Forgejo API")));
    }
    assert_eq!(answer("<html>", "200"), Some("answers HTTP 200 with no Forgejo version".to_owned()));
    assert_eq!(answer(r#"{"version":""}"#, "200"), Some("answers HTTP 200 with no Forgejo version".to_owned()));
    assert_eq!(answer(r#"{"version":11}"#, "204"), Some("answers HTTP 204 with no Forgejo version".to_owned()));
    assert_eq!(answer(r#"{"version":"11.0.0"}"#, "200"), None);
    for code in ["000", "", "x", "302", "401", "403", "408", "429", "500", "502", "503"] {
        assert_eq!(answer("", code), None, "{code}");
    }
    assert_eq!(not_forgejo(""), None);
}

fn watched(task: &Task, on: Option<&str>) -> Watched {
    let spec = ants_proto::WaitSpec {
        review_target: None,
        kind: WaitKind::PullRequest,
        on: on.map(str::to_owned),
        deadline: Utc::now(),
    };
    Watched { task: task.id.clone(), fence: 1, wait: spec }
}

fn task(acceptance: &str, links: &[&str]) -> Task {
    let mut draft = TaskDraft::new("Ship it", 2);
    draft.acceptance = acceptance.to_owned();
    draft.links = links.iter().map(|url| link(url)).collect();
    draft.task("sq-1".parse().unwrap(), &p("dev-b"), Utc::now()).unwrap()
}

fn open(output: &str) -> Seen {
    Seen { output: output.to_owned(), state: State::Open, act: Vec::new(), commit: None, head: None }
}

#[test]
fn the_first_check_sets_what_later_ones_are_compared_with_and_a_change_fires() {
    let (url, redactor) = ("https://github.com/o/r/pull/7", Redactor::default());
    let task = task("", &[url]);
    let wait = watched(&task, None);
    let mut last = Vec::new();
    let blocked = "o/r#7 is blocked:\n- checks running";
    assert_eq!(decide(&wait, &task, url, open(blocked), false, &mut last, &redactor), None, "the first sets it");
    assert_eq!(decide(&wait, &task, url, open(blocked), false, &mut last, &redactor), None, "unchanged");
    let ready = "o/r#7 is ready to merge";
    let fires = decide(&wait, &task, url, open(ready), false, &mut last, &redactor);
    assert_eq!(fires, Some(Look::Tell(WaitOutcome::Fired, ready.to_owned())));
    let other = "https://github.com/o/r/pull/8";
    assert_eq!(
        decide(&wait, &task, other, open(ready), false, &mut last, &redactor),
        None,
        "another pull request starts over"
    );

    let merged = |commit: Option<&str>| Seen {
        output: "o/r#7 is merged".to_owned(),
        state: State::Merged,
        act: Vec::new(),
        commit: commit.map(str::to_owned),
        head: None,
    };
    let recorded = |merged: MergedPull| Link::PullRequest { url: url.into(), number: Some(7), merged: Some(merged) };
    let closes = decide(&wait, &task, url, merged(Some("abc")), false, &mut last, &redactor);
    let close = Look::Close(format!("pull request {url} merged as commit abc"));
    let abc = MergedPull { head: None, merge: Some("abc".into()) };
    assert_eq!(closes, Some(Look::Recorded(Box::new(recorded(abc.clone())), Box::new(close))), "recorded, then closed");
    let fires = decide(&wait, &task, other, merged(None), false, &mut last, &redactor);
    assert_eq!(fires, Some(Look::Tell(WaitOutcome::Fired, "o/r#7 is merged".to_owned())), "not the task's result");
    let by_other_url =
        decide(&wait, &task, "https://GitHub.com/o/r/pull/7/files", merged(Some("abc")), false, &mut last, &redactor);
    let Some(Look::Recorded(link, look)) = by_other_url else { panic!("{by_other_url:?}") };
    assert!(matches!(*look, Look::Close(_)), "the same pull request, whatever its URL's form");
    assert_eq!(*link, recorded(abc.clone()), "recorded on the task's own link");
    let after = self::task("Release notes written after merging.", &[url]);
    let fires = decide(&wait, &after, url, merged(Some("abc")), false, &mut last, &redactor);
    let tell = Look::Tell(WaitOutcome::Fired, "o/r#7 is merged".to_owned());
    assert_eq!(fires, Some(Look::Recorded(Box::new(recorded(abc)), Box::new(tell))), "also recorded");

    let known = Seen { head: Some("c0ffee".into()), ..merged(Some("abc")) };
    let mut recorded_task = self::task("", &[url]);
    recorded_task.links = vec![recorded(MergedPull { head: Some("c0ffee".into()), merge: Some("abc".into()) })];
    let again = decide(&wait, &recorded_task, url, known, false, &mut last, &redactor);
    assert!(matches!(again, Some(Look::Close(_))), "a merge recorded already is not recorded again: {again:?}");
    let told_nothing = decide(&wait, &task, url, merged(None), false, &mut last, &redactor);
    let tell = Look::Tell(WaitOutcome::Fired, "o/r#7 is merged".to_owned());
    assert_eq!(told_nothing, Some(tell), "no commit told, nothing recorded: the keeper would refuse the close");
}

#[test]
fn a_first_check_is_news_when_it_holds_something_to_act_on_the_ant_was_not_told() {
    let redactor = Redactor::default();
    let seen = |output: &str, act: &str| Seen { act: vec![act.to_owned()], ..open(output) };
    let news = |seen: &Seen, told: Option<&str>| is_news(seen, told, &redactor);
    assert!(!news(&open("o/r#7 is blocked:\n- checks running"), None), "nothing to act on");
    let ready = seen("o/r#7 is ready to merge", "ready to merge");
    assert!(news(&ready, None));
    assert!(!news(&ready, Some("o/r#7 is ready to merge")));
    assert!(news(&ready, Some("o/r#7 is blocked:\n- checks failing: test")));
    let changes = "changes requested (1 reviews)";
    let pushed = seen("o/r#7 is blocked:\n- checks running\n- changes requested (1 reviews)", changes);
    assert!(!news(&pushed, Some("o/r#7 is blocked:\n- changes requested (1 reviews)")), "a fix pushed since");
    let long = seen(&format!("{} past the cut", "x".repeat(MAX_TASK_REASON)), "past the cut");
    assert!(!news(&long, Some(&fit(&long.output, &redactor))), "cut for the log");
}

#[test]
fn what_the_ant_was_told_of_a_pull_request_is_its_attempt_s_last_firing_on_it() {
    let (url, other) = ("https://github.com/o/r/pull/7", "https://github.com/o/r/pull/8");
    let task = task("", &[url]);
    let mut events = Vec::new();
    let mut fires = |fence: u64, on: Option<&str>, outcome: WaitOutcome, output: Option<&str>| {
        let set = TaskChange::WaitSet { wait: wait(WaitKind::PullRequest, on, TimeDelta::days(3)) };
        let fired = TaskChange::WaitFired { outcome, output: output.map(str::to_owned), answered_by: None };
        for change in [set, fired] {
            let (task, by) = (task.id.clone(), p("dev-b"));
            let event = TaskEvent { task, by, at: Utc::now(), fence: Some(fence), request: None, change };
            events.push((events.len() as u64, event));
        }
    };
    fires(1, Some(url), WaitOutcome::Fired, Some("by an earlier attempt"));
    fires(2, Some(url), WaitOutcome::Fired, Some("first"));
    fires(2, None, WaitOutcome::Fired, Some("its own"));
    fires(2, Some(other), WaitOutcome::Fired, Some("another's"));
    fires(2, Some(url), WaitOutcome::Deadline, None);
    let history = TaskHistory { task, last: 0, events, history_unavailable: false };
    assert_eq!(told(&history, 2, "https://github.com/o/r/pull/7/files"), Some("its own"));
    assert_eq!(told(&history, 2, other), Some("another's"));
    assert_eq!(told(&history, 3, url), None);
}

#[test]
fn a_pull_request_is_read_from_its_github_or_forgejo_url_into_the_trail_s_args() {
    let gh = PullRef::parse("https://github.com/o/r/pull/7/files?w=1").unwrap();
    assert_eq!(gh.args(true), Some(json!({"pr": 7, "repo": "o/r"})));
    let fj = PullRef::parse(" https://Dev.Example.net:3000/udp/solid-squid/pulls/42#issuecomment-1 ").unwrap();
    assert_eq!(
        fj.args(false),
        Some(json!({"pr": 42, "repo": "udp/solid-squid", "api": "https://dev.example.net:3000/api/v1"}))
    );
    assert_eq!(fj.args(true).unwrap()["token_env"], TOKEN_ENV);
    assert_eq!((gh.bus(), fj.bus()), (None, None));
    for wrong in [
        "https://github.com/o/r/pulls/7",
        "https://dev.example.net/o/r/pull/7",
        "https://gitlab.com/o/r/-/merge_requests/7",
        "https://github.com/o/r/pull/0",
        "https://github.com/-o/r/pull/7",
        "https://github.com/o;rm/r/pull/7",
        "https://github.com/o/$(x)/pull/7",
        "https://dev.example.net$(x)/o/r/pulls/7",
        "ftp://github.com/o/r/pull/7",
        "github.com/o/r/pull/7",
        "",
    ] {
        assert_eq!(PullRef::parse(wrong), None, "{wrong}");
    }
}

#[test]
fn a_pull_request_of_the_bus_forge_is_read_from_its_host_account_repository_and_number_and_has_no_trail_args() {
    let bus = PullRef::parse(" https://Hub.Example.net/quang/ants#42 ").unwrap();
    assert_eq!(
        bus.bus(),
        Some(("https://hub.example.net", "quang", "ants", 42)),
        "the state key pull.quang.ants.42 names the account"
    );
    assert_eq!(bus.args(true), None, "no trail checks it");
    assert!(!same("https://hub.example.net/quang/ants#42", "https://hub.example.net/rauru/ants#42"), "accounts differ");
    assert!(same("https://hub.example.net/quang/ants#42", "https://HUB.example.net/quang/ants#42"));
    assert_eq!(
        link("https://hub.example.net/quang/ants#42"),
        Link::PullRequest { url: "https://hub.example.net/quang/ants#42".to_owned(), number: Some(42), merged: None }
    );
    assert!(
        !same("https://hub.example.net/quang/ants#42", "http://hub.example.net/quang/ants#42"),
        "the scheme counts"
    );
    assert!(!same("https://hub.example.net/quang/ants#42", "https://hub.example.net/quang/ants#43"));
    assert!(
        same("https://hub.example.net/quang/ants/pulls/42", "https://hub.example.net/quang/ants#42"),
        "the keeper stores the page's pull request in the bus form"
    );
    assert!(!same("https://hub.example.net/rauru/ants/pulls/42", "https://hub.example.net/quang/ants#42"));
    assert!(!same("https://hub.example.net/quang/ants/pulls/42", "https://hub.example.net/quang/ants#43"));
    // The forms of GitHub and Forgejo stay theirs, a fragment after the number included.
    assert_eq!(PullRef::parse("https://github.com/o/r/pull/7#5").unwrap().bus(), None);
    assert_eq!(PullRef::parse("https://dev.example.net/o/r/pulls/7#issuecomment-1").unwrap().bus(), None);
    for wrong in [
        "https://hub.example.net/ants#42",
        "https://hub.example.net/quang/ants#0",
        "https://hub.example.net/quang/ants#",
        "https://hub.example.net/quang/ants#4x",
        "https://hub.example.net/quang/ants#+4",
        "https://hub.example.net/quang/Ants#4",
        "https://hub.example.net/quang/an.ts#4",
        "https://hub.example.net/a/b/ants#4",
        "https://hub.example.net/Quang/ants#4",
        "https://hub.example.net//ants#4",
        "https://hub.example.net/quang//ants#4",
        "https://hub.example.net/quang/#4",
        "https://github.com/o/r#1",
        "https://www.GitHub.com/o/r#1",
        "https://github.com/r#1",
        "https://hub.example.net/quang/ants/#4",
        "https://hub.example.net/#4",
        "https://hub.example.net#4",
        "https://hub.example.net$(x)/quang/ants#4",
        "ftp://hub.example.net/quang/ants#4",
        "hub.example.net/quang/ants#4",
    ] {
        assert_eq!(PullRef::parse(wrong), None, "{wrong}");
    }
}

#[tokio::test]
async fn a_wait_on_a_pull_request_of_the_bus_forge_runs_no_trail_and_fires_at_its_deadline_alone() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    let none = BTreeMap::new();
    let fired_now = |h: &TaskHistory| fired(h).is_some();
    let url = "https://hub.example.net/quang/ants#7";
    for (title, remote) in [("With trails", through(&forge)), ("No trails", Remote::default())] {
        let (task, fence, _) = fx.started(title, "m1").await;
        park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::seconds(2))).await;
        let history = checked_with(&fx, &task, &none, remote, fired_now).await.expect("the deadline fires it");
        assert_eq!(fired(&history), Some(WaitOutcome::Deadline), "{title}");
    }
    assert!(forge.asked.locked().is_empty(), "no trail was run");
}

#[test]
fn the_trail_s_result_is_read_and_requires_state_and_output() {
    let seen = Seen::read(&merged("F00D")).unwrap();
    assert_eq!((seen.state, seen.commit.as_deref(), seen.head.as_deref()), (State::Merged, Some("F00D"), Some(HEAD)));
    let older = json!({"output": "x", "done": true, "state": "merged", "commit": "f00d"});
    assert_eq!(Seen::read(&older).unwrap().head, None, "a trail saved before the head tells none");
    for odd in [json!("; rm -rf"), json!(""), json!(["abc"]), json!("a".repeat(65))] {
        let odd = json!({"output": "x", "done": true, "state": "merged", "head": odd});
        assert_eq!(Seen::read(&odd).unwrap().head, None, "a head is hex of at most 64 digits");
    }
    let open = Seen::read(&json!({"output": "o/r#7 is ready to merge\n", "done": false, "state": "open"})).unwrap();
    assert_eq!((open.output.as_str(), open.state), ("o/r#7 is ready to merge", State::Open));
    let closed = Seen::read(&json!({"output": "o/r#7 is closed", "done": true, "state": "closed"})).unwrap();
    assert_eq!(closed.state, State::Closed);
    let odd = Seen::read(&json!({"output": "x", "done": true, "state": "merged", "commit": "; rm -rf"})).unwrap();
    assert_eq!(odd.commit, None, "a commit is hex");
    let act = Seen::read(&json!({"output": "x", "state": "open", "act": ["ready to merge"]})).unwrap().act;
    assert_eq!(act, ["ready to merge"]);
    assert!(Seen::read(&json!({"output": "o/r#7 is merged", "done": true})).is_err(), "state is required");
    assert!(Seen::read(&json!({"output": "x", "state": "draft"})).is_err());
    assert!(Seen::read(&json!({"done": true, "state": "merged"})).is_err());
}

#[test]
fn an_acceptance_asks_for_work_after_the_merge_in_so_many_words() {
    assert!(after_merge("Deployed after the merge"));
    assert!(after_merge("AFTER MERGING, tag the release"));
    assert!(after_merge("post-merge: update the docs site"));
    assert!(!after_merge("The tests pass and the pull request is merged"));
    assert!(!after_merge(""));
}

#[test]
fn the_output_is_redacted_and_cut_for_the_task_s_log() {
    let redactor = Redactor::default().with_env([("FORGEJO_TOKEN", "s3cret-token-value")]);
    assert_eq!(fit("a\tb s3cret-token-value\nc", &redactor), "a b [redacted]\nc");
    let long = fit(&"x".repeat(MAX_TASK_REASON + 5), &redactor);
    assert!(long.chars().count() == MAX_TASK_REASON && long.ends_with('…'));
}

#[test]
fn the_task_s_own_pull_request_is_the_latest_linked() {
    let task = task("", &["https://github.com/o/r/pull/1", "https://github.com/o/r/pull/2"]);
    assert_eq!(waited_on(&task, None).as_deref(), Some("https://github.com/o/r/pull/2"));
    assert_eq!(waited_on(&task, Some("https://x/pulls/3")).as_deref(), Some("https://x/pulls/3"));
    assert_eq!(waited_on(&self::task("", &[]), None), None);
    assert!(is_result(&task, "https://github.com/o/r/pull/1/"));
    assert!(!is_result(&task, "https://github.com/o/r/pull/3"));
}

#[tokio::test]
async fn checks_failing_in_a_row_tell_the_ant_on_its_thread_with_the_last_error_and_the_wait_stays_armed() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    let none = BTreeMap::new();
    let (task, fence, thread) = fx.started("Ship it", "m1").await;
    let url = "https://github.com/o/r/pull/7";
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let remote = Remote { tell_after: Some(1), ..through(&forge) };
    let told = |_: &TaskHistory| !fx.sent().is_empty();
    let history = checked_with(&fx, &task, &none, remote, told).await.expect("told");
    assert_eq!((history.task.state, fired(&history)), (TaskState::Waiting, None), "still waiting");
    let sent = fx.sent();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].thread_id, thread);
    assert!(sent[0].text.contains(url) && sent[0].text.contains("no pull request o/r#7"), "{}", sent[0].text);
}

#[test]
fn the_ant_is_told_once_at_the_nth_failed_check_in_a_row_and_never_before() {
    let mut streak = Failing::new(Utc::now());
    assert_eq!((0..FAILED_CHECKS - 1).filter(|_| streak.failed(FAILED_CHECKS)).count(), 0);
    assert!(streak.failed(FAILED_CHECKS), "the Nth");
    streak.told = true;
    assert!(!streak.failed(FAILED_CHECKS), "once");

    // A wake that failed is tried again with the next check.
    let mut streak = Failing::new(Utc::now());
    assert!(streak.failed(1));
    assert!(streak.failed(1), "not told yet");
}

#[tokio::test]
async fn a_check_that_does_not_fail_starts_the_count_again_and_each_streak_tells_once() {
    let Some(fx) = Fixture::start().await else { return };
    let forge = Arc::new(Forge::default());
    let none = BTreeMap::new();
    let (task, fence, thread) = fx.started("Ship it", "m1").await;
    let url = "https://github.com/o/r/pull/7";
    park(&fx, &task, fence, wait(WaitKind::PullRequest, Some(url), TimeDelta::days(3))).await;
    let due = fx.stores.due(&p("dev-b")).await.unwrap();
    let watched = due.iter().find_map(Watched::of).expect("parked");
    let attempts = fx.attempts();
    let (_entries, receiver) = tokio::sync::watch::channel(Vec::new());
    let workdir = std::env::temp_dir();
    let checker = Checker {
        attempts: &attempts,
        js: &fx.js,
        entries: receiver,
        workdir: &workdir,
        env: &none,
        remote: through(&forge),
    };
    let mut memory = Memory::default();
    let start = Utc::now();
    let mut checks = 0;
    // One check, at least CI_EVERY after the one before.
    let mut check = async |memory: &mut Memory| {
        let now = start + TimeDelta::minutes(6 * checks);
        checks += 1;
        let mut pass = Pass::default();
        checker.on_pull_request(&watched, now, memory, &mut pass).await.unwrap();
        fx.sent().len()
    };

    for _ in 0..FAILED_CHECKS - 1 {
        assert_eq!(check(&mut memory).await, 0, "not told before the Nth failed check");
    }
    forge.answer("o/r#7", json!({"output": "o/r#7 is open", "done": false, "state": "open", "act": []}));
    assert_eq!(check(&mut memory).await, 0, "a check that did not fail");
    assert!(memory.failing.is_empty(), "the count starts again");
    forge.results.locked().clear();
    for _ in 0..FAILED_CHECKS - 1 {
        assert_eq!(check(&mut memory).await, 0, "the count started again");
    }
    assert_eq!(check(&mut memory).await, 1, "told at the Nth failed check of the new streak");
    for _ in 0..3 {
        assert_eq!(check(&mut memory).await, 1, "once");
    }
    let sent = fx.sent();
    assert_eq!(sent[0].thread_id, thread);
    assert!(sent[0].text.contains("no pull request o/r#7") && sent[0].text.contains(url), "{}", sent[0].text);
    assert_eq!(fx.task(&task).await.task.state, TaskState::Waiting, "the wait stays armed");
}
