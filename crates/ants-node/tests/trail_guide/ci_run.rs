//! The trail ci-run of contrib/skills/ants-pr-watch/SKILL.md, run as a task's wait on a CI run runs it, with the real
//! worker and a fake host answering its command() reads as gh and a Forgejo API would: a run queued or running is not
//! done, one ended is done with its conclusion, a reference of no host it knows and a Forgejo run the API does not
//! list are unknown, a failed read fails the check, every command it runs is one the skill's allow rules let run, and
//! a reference with shell in it reaches no command.

use serde_json::{Value, json};

use super::pr_watch::{allow, check, trail};

/// The result of a check that succeeded, after checking its keys are those of the contract.
fn result(checked: Result<Value, String>) -> Value {
    let result = checked.unwrap();
    let mut keys: Vec<&String> = result.as_object().unwrap().keys().collect();
    keys.sort();
    let unknown = result.get("unknown") == Some(&json!(true));
    let expected: &[&str] = if unknown { &["done", "output", "unknown"] } else { &["conclusion", "done", "output"] };
    assert_eq!(keys, expected, "{result}");
    result
}

#[tokio::test]
async fn the_ci_run_trail_tells_a_github_run_running_then_ended_with_its_conclusion() {
    let (script, _) = trail("ci-run");
    let allow = allow();
    let args = json!({"run": "https://github.com/acme/widgets/actions/runs/42/job/7?pr=3"});
    let view =
        |status: &str, conclusion: &str| json!({"status": status, "conclusion": conclusion, "workflowName": "CI"});

    let (checked, commands) = check(&script, &args, &allow, |_| (0, view("in_progress", ""))).await;
    assert_eq!(
        result(checked),
        json!({"done": false, "conclusion": null, "output": "acme/widgets run 42 (CI): in_progress"})
    );
    assert_eq!(commands, ["gh run view 42 --repo acme/widgets --json status,conclusion,workflowName"]);

    for conclusion in ["success", "failure", "cancelled", "timed_out"] {
        let (checked, _) = check(&script, &args, &allow, |_| (0, view("completed", conclusion))).await;
        let told = format!("acme/widgets run 42 (CI): {conclusion}");
        assert_eq!(result(checked), json!({"done": true, "conclusion": conclusion, "output": told}));
    }

    let (failed, _) = check(&script, &args, &allow, |_| (1, json!("gh: not logged in"))).await;
    assert!(failed.unwrap_err().contains("exited with status 1"), "a failed read fails the check");
}

#[tokio::test]
async fn the_ci_run_trail_tells_a_forgejo_run_through_its_api_with_the_token_named() {
    let (script, private) = trail("ci-run");
    let allow = allow();
    assert_eq!(private["token_env"], "FORGEJO_TOKEN", "the skill's args are the daemon's for a Forgejo run");
    let public = json!({"run": private["run"]});
    let runs = |status: &str| {
        json!({"total_count": 2, "workflow_runs": [
            {"index_in_repo": 120, "status": "running", "workflow_id": "ci.yml"},
            {"index_in_repo": 12, "status": status, "workflow_id": "ci.yml"},
        ]})
    };

    let (checked, commands) = check(&script, &public, &allow, |_| (0, runs("running"))).await;
    assert_eq!(result(checked)["done"], false);
    assert_eq!(commands, ["curl -sf https://forge.example.net/api/v1/repos/acme/widgets/actions/runs?run_number=12"]);

    for status in ["success", "failure", "cancelled", "skipped"] {
        let (checked, commands) = check(&script, &private, &allow, |_| (0, runs(status))).await;
        let told = format!("acme/widgets run 12 (ci.yml): {status}");
        assert_eq!(result(checked), json!({"done": true, "conclusion": status, "output": told}));
        assert!(commands[0].starts_with("curl -sf -H \"Authorization: token $FORGEJO_TOKEN\" "), "{commands:?}");
    }
    for status in ["waiting", "blocked", "unknown"] {
        let (checked, _) = check(&script, &public, &allow, |_| (0, runs(status))).await;
        assert_eq!(result(checked)["done"], false, "{status}");
    }

    let (checked, _) = check(&script, &public, &allow, |_| (0, json!({"total_count": 0, "workflow_runs": []}))).await;
    assert_eq!(result(checked)["unknown"], true, "a run the API does not list");
}

#[tokio::test]
async fn a_reference_of_no_known_host_or_with_shell_in_it_is_unknown_and_runs_nothing() {
    let (script, _) = trail("ci-run");
    let allow = allow();
    for run in [
        "https://gitlab.com/acme/widgets/-/pipelines/7",
        "https://github.com/acme/widgets/pull/7",
        "https://github.com/acme/widgets/actions/runs/0",
        "https://github.com/-acme/widgets/actions/runs/7",
        "https://github.com/acme/$(rm -rf ~)/actions/runs/7",
        "https://forge.example.net;rm/acme/widgets/actions/runs/7",
        "ftp://github.com/acme/widgets/actions/runs/7",
        "ci-7",
        "",
    ] {
        let (checked, commands) =
            check(&script, &json!({"run": run}), &allow, |command| panic!("{run}: ran {command}")).await;
        let result = result(checked);
        assert_eq!((&result["unknown"], &result["done"]), (&json!(true), &json!(false)), "{run}");
        assert!(result["output"].as_str().unwrap().contains("is no run of GitHub Actions"), "{run}");
        assert!(commands.is_empty());
    }
}
