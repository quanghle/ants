//! Only the shipped hook may guard a loaded thread. Evidence is read again on every development call.

use ants_proto::{Envelope, Requester, TaskChange, TaskOp, TaskOutcome, TaskRequest, UserId};

use super::*;
use crate::tasks::attempts::tests::Fixture;

#[test]
fn registration_requires_the_trusted_synchronous_hook() {
    let list = json!({"data":[{"errors":[],"hooks":[{"source":"sessionFlags","key":KEY,
        "eventName":"preToolUse","handlerType":"command","command":COMMAND,"async":false,
        "enabled":true,"matcher":null,"currentHash":HASH,"trustStatus":"trusted"}]}]});
    assert!(registered(&list));
    assert!(!registered(&json!({"data":[]})));
    for (field, value) in [
        ("enabled", json!(false)),
        ("async", json!(true)),
        ("trustStatus", json!("untrusted")),
        ("matcher", json!("Bash")),
        ("currentHash", json!("wrong")),
        ("command", json!("true")),
    ] {
        let mut changed = list.clone();
        changed["data"][0]["hooks"][0][field] = value;
        assert!(!registered(&changed), "{field}");
    }
}

#[cfg(unix)]
#[test]
fn command_requires_an_explicit_allow_and_a_successful_request() {
    let dir = ants_test_support::scratch_dir("codex-hook");
    ants_test_support::executable(&dir.join("curl"), "#!/bin/sh\necho \"$REPLY\"\nexit \"$STATUS\"\n");
    for (reply, status, expected) in
        [("allow", "0", 0), ("deny:trail required", "0", 2), ("", "0", 2), ("invalid", "0", 2), ("allow", "28", 2)]
    {
        let output = std::process::Command::new("/bin/sh")
            .args(["-c", COMMAND])
            .env_clear()
            .env("PATH", &dir)
            .env("STATUS", status)
            .env("REPLY", reply)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(expected));
        if reply.starts_with("deny:") {
            assert_eq!(output.stderr, b"trail required\n");
        }
    }
    ants_test_support::remove_scratch(&dir);
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires Codex 0.177.4"]
async fn codex_trusts_only_the_blocking_hook_on_the_loaded_thread() {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    for blocking in [true, false] {
        let dir = ants_test_support::scratch_dir("codex-registration");
        let mut args = vec!["app-server".to_owned(), "--enable".into(), "multi_agent".into()];
        add_settings(&mut args);
        if !blocking {
            for arg in &mut args {
                *arg = arg.replace("onFailure=\"block\",", "");
            }
        }
        let mut child = tokio::process::Command::new("codex")
            .args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", &dir)
            .env("CODEX_HOME", &dir)
            .current_dir(&dir)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut result = Value::Null;
        for (id, method) in ["initialize", "config/read", "thread/start", "hooks/list"].into_iter().enumerate() {
            let params = match method {
                "initialize" => {
                    json!({"clientInfo":{"name":"probe","version":"1"},"capabilities":{"experimentalApi":false}})
                }
                "config/read" => json!({"cwd":dir}),
                "thread/start" => {
                    json!({"cwd":dir,"approvalPolicy":"never","sandbox":"workspace-write","ephemeral":true})
                }
                _ => json!({"threadId":result["thread"]["id"]}),
            };
            let request = json!({"id":id,"method":method,"params":params});
            input.write_all(format!("{request}\n").as_bytes()).await.unwrap();
            loop {
                let line = tokio::time::timeout(std::time::Duration::from_secs(10), lines.next_line())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                let response: Value = serde_json::from_str(&line).unwrap();
                if response["id"] == id {
                    assert!(response["error"].is_null(), "{response}");
                    result = response["result"].clone();
                    if method == "config/read" {
                        assert!(restricted(&result));
                    }
                    break;
                }
            }
        }
        child.kill().await.unwrap();
        ants_test_support::remove_scratch(&dir);
        assert_eq!(registered(&result), blocking, "{result}");
    }
}

#[tokio::test]
async fn inspection_stays_open_and_unknown_tools_fail_closed() {
    for tool in ["view_image", "tool_search", "mcp__ants__find_trails", "mcp__ants__run_trail", "mcp__ants__task"] {
        let payload = json!({"tool_name":tool}).to_string();
        assert_eq!(answer(payload.as_bytes(), async || panic!("inspection")).await, "allow");
    }
    assert!(answer(b"{}", async || None).await.starts_with("deny:"));
    assert_eq!(answer(br#"{"tool_name":"unknown"}"#, async || Some("unavailable".into())).await, "deny:unavailable");
}

#[tokio::test]
async fn direct_and_delegated_calls_follow_the_same_live_attempt() {
    let Some(tasks) = Fixture::start().await else { return };
    let (task, fence, thread) = tasks.started("Inspect", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread.clone(), ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&tasks.stores), &ant, &envelope).await.unwrap().unwrap();
    let check = async |allowed: bool| {
        for name in ["Bash", "apply_patch", "mcp__elsewhere__task", "spawn_agent", "send_input", "exec"] {
            let payload = json!({"tool_name":name,"agent_id":"child"}).to_string();
            let result = answer(payload.as_bytes(), async || gate.refusal(true).await).await;
            if allowed {
                assert_eq!(result, "allow");
            } else {
                assert!(result.starts_with("deny:") && result.contains("run_trail"), "{name}: {result}");
            }
        }
    };
    check(false).await;
    let op = TaskOp::Change { task, change: TaskChange::AttemptTrailRun { run: "run-1".parse().unwrap() } };
    let mut link = TaskRequest::new(&Requester::Ant(ant), op);
    link.thread_id = Some(thread);
    link.fence = Some(fence);
    assert!(matches!(tasks.keeping.ask(&link).await.unwrap(), Some(TaskOutcome::Applied { .. })));
    check(true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn only_posts_to_the_attempt_path_reach_the_hook() {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt as _;
    let Some(tasks) = Fixture::start().await else { return };
    let (_, _, thread) = tasks.started("Inspect", "m1").await;
    let ant: UserId = "dev-b".parse().unwrap();
    let envelope = Envelope::on_thread(thread, ants_test_support::human(), ant.clone(), "go");
    let gate = AttemptGate::of(Some(&tasks.stores), &ant, &envelope).await.unwrap().unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let _listener = Listener(tokio::spawn(serve(socket, "/gate".into(), gate)));
    for (method, path) in [("GET", "/gate"), ("POST", "/wrong")] {
        let output = tokio::process::Command::new("curl")
            .args([
                "-q",
                "-fsS",
                "--noproxy",
                "*",
                "--max-time",
                "5",
                "-X",
                method,
                "-d",
                r#"{"tool_name":"view_image"}"#,
                &format!("{base}{path}"),
            ])
            .output()
            .await
            .unwrap();
        assert_eq!(output.stdout, b"deny:Cannot check the task trail gate.");
    }
    for (tool, code) in [("view_image", 0), ("Bash", 2)] {
        let mut child = tokio::process::Command::new("/bin/sh")
            .args(["-c", COMMAND])
            .env("ANTS_CODEX_GATE", format!("{base}/gate"))
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(json!({"tool_name":tool}).to_string().as_bytes()).await.unwrap();
        let output = child.wait_with_output().await.unwrap();
        assert_eq!(output.status.code(), Some(code));
        if code == 2 {
            assert!(String::from_utf8_lossy(&output.stderr).contains("run_trail"));
        }
    }
}
