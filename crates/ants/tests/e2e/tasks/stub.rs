//! The stub harness's turns on a task board: what a model would do with each prompt, as the task's title plans it,
//! declared through the session's own `ants mcp` server, each turn written to a journal the scenario reads.

use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use agent_client_protocol::v1::schema::McpServer;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// The variable naming the scenario's directory, which turns the stub harness to task work.
pub const TASKS_ENV: &str = "ANTS_TEST_TASKS";
/// How long a tool call may take: the keeper's own wait (10 s) and a repeat of it.
const CALL_WAIT: Duration = Duration::from_secs(30);
/// The line ending the thread's history a session started over opens with.
const HISTORY_END: &str = "[ants] End of the thread's history.";
/// How many times a declaration no keeper answered is asked again, a second apart, as a model told so would.
const RETRIES: usize = 8;

/// What a prompt asks of the ant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// A wake starting an attempt.
    Start,
    /// A wake taking the attempt up again after its wait ended, or the background commands it waited on.
    Resume,
    /// A message from someone, such as the person a wait named answering.
    Message,
    /// Anything else, such as the reminder to declare.
    Other,
}

/// One tool call of a turn.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Call {
    pub tool: String,
    pub args: Value,
    pub ok: bool,
    pub text: String,
    /// When the call was made, in milliseconds since the epoch, and how long it took.
    pub at_ms: i64,
    pub ms: u64,
}

/// One turn as the journal holds it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Turn {
    pub ant: String,
    pub kind: Kind,
    /// The task the prompt names, if it names one.
    pub task: Option<String>,
    pub title: Option<String>,
    /// Milliseconds since the epoch.
    pub start_ms: i64,
    pub end_ms: i64,
    pub calls: Vec<Call>,
    /// The prompt's opening, to tell what woke the ant when a check fails.
    pub prompt: String,
}

/// The turn the stub harness takes in `cwd`, the ant's workdir (named after the ant), on `text`, with the session's
/// MCP servers `servers`, journaled under `dir`: what it replies.
pub fn turn(dir: &Path, cwd: &Path, servers: &[McpServer], text: &str) -> String {
    let start_ms = now_ms();
    let ant = cwd.file_name().map_or_else(String::new, |n| n.to_string_lossy().into_owned());
    let (kind, task) = classify(text);
    let title = task.as_deref().and_then(|task| title_of(text, task));
    let mut session = Mcp::of(servers);
    let mut calls = Vec::new();
    match session.as_mut() {
        Some(mcp) => {
            for (tool, args) in plan(dir, kind, task.as_deref(), title.as_deref(), text) {
                calls.extend(mcp.declare(&tool, &args));
            }
        }
        None => calls.push(Call {
            tool: "-".to_owned(),
            args: Value::Null,
            ok: false,
            text: "no MCP server of the session could be started".to_owned(),
            at_ms: now_ms(),
            ms: 0,
        }),
    }
    drop(session);
    let prompt = text.chars().take(1500).collect();
    let turn = Turn { ant, kind, task, title, start_ms, end_ms: now_ms(), calls, prompt };
    let line = serde_json::to_string(&turn).expect("a turn") + "\n";
    let journal = dir.join(format!("turns.{}.jsonl", std::process::id()));
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(journal).expect("the journal");
    file.write_all(line.as_bytes()).expect("a journal line");
    format!("worked on {:?}: {}", turn.task, turn.calls.iter().map(|c| c.text.as_str()).collect::<Vec<_>>().join(" | "))
}

/// The variable having the stub harness call the tool a message asks for ([`called`]).
pub const TOOLS_ENV: &str = "ANTS_TEST_TOOLS";

/// What the tool answers that the message ending `text` asks to call, as its line `call TOOL ARGUMENTS` (JSON), by the
/// session's MCP servers `servers`: none when it asks for none.
pub fn called(servers: &[McpServer], text: &str) -> Option<String> {
    let text = text.rsplit_once(HISTORY_END).map_or(text, |(_, prompt)| prompt);
    let (tool, args) = text.lines().rev().find_map(|line| line.strip_prefix("call "))?.split_once(' ')?;
    let mut mcp = Mcp::of(servers).expect("an MCP server of the session");
    let calls = mcp.declare(tool, &serde_json::from_str(args).expect("the tool's arguments"));
    calls.last().map(|call| format!("{tool}: {}", call.text))
}

/// Milliseconds since the epoch.
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// What `text` asks and the task its wake names. A session started over opens with the thread's history, wakes of
/// earlier turns among it: only what follows its end is this turn's prompt.
fn classify(text: &str) -> (Kind, Option<String>) {
    let text = text.rsplit_once(HISTORY_END).map_or(text, |(_, prompt)| prompt);
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("[ants] Task ") else { continue };
        let Some((task, after)) = rest.split_once(' ') else { continue };
        if after.starts_with("is assigned to this ant and ready") || after.starts_with("pulled from the pool") {
            return (Kind::Start, Some(task.to_owned()));
        }
        if after.starts_with("waited on ") {
            return (Kind::Resume, Some(task.to_owned()));
        }
    }
    for line in text.lines() {
        let background = line
            .strip_prefix("[ants] The background commands task ")
            .or_else(|| line.strip_prefix("[ants] The harness running the background commands task "));
        if let Some(task) = background.and_then(|rest| rest.split(' ').next()) {
            return (Kind::Resume, Some(task.to_owned()));
        }
    }
    // A person's words come as they are, after the history under `[ants message]`, or after the notice that they
    // steered the turn in flight; the rest of `[ants]` is the daemon's own: the reminder to declare, a lead's digest.
    let text = text.trim_start();
    let steered = text.lines().next().is_some_and(|l| l.contains("interrupted the previous prompt on this thread"));
    if text.starts_with("[ants message") || !text.starts_with("[ants]") || steered {
        return (Kind::Message, None);
    }
    (Kind::Other, None)
}

/// The title the wake gives `task`.
fn title_of(text: &str, task: &str) -> Option<String> {
    let opening = format!("Task {task} (P");
    let text = text.rsplit_once(HISTORY_END).map_or(text, |(_, prompt)| prompt);
    let line = text.lines().find(|line| line.starts_with(&opening))?;
    Some(line.split_once("): ")?.1.to_owned())
}

/// A file under `dir` marking that `what` happened to `task` once, across the harness's restarts: whether it was
/// there already.
fn marked(dir: &Path, what: &str, task: &str) -> bool {
    let marks = dir.join("marks");
    let _ = std::fs::create_dir_all(&marks);
    let mark = marks.join(format!("{task}.{what}"));
    let had = mark.exists();
    let _ = std::fs::write(mark, "");
    had
}

/// How many times `what` happened to `task`, counting this one.
fn count(dir: &Path, what: &str, task: &str) -> usize {
    let marks = dir.join("marks");
    let _ = std::fs::create_dir_all(&marks);
    (1..).find(|n| !marks.join(format!("{task}.{what}.{n}")).exists()).map_or(1, |n| {
        let _ = std::fs::write(marks.join(format!("{task}.{what}.{n}")), "");
        n
    })
}

/// A stable small number of `text`.
fn hash(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3))
}

/// Why the stub's attempts use no trail, as its `task_done` done says.
const NO_TRAIL: &str = "the stub harness runs no trail";

/// The declarations of the turn, as the task's title plans it: `stress N: PLAN [ARG]` for the scenario's tasks,
/// `Review …` for the keeper's reviews.
fn plan(dir: &Path, kind: Kind, task: Option<&str>, title: Option<&str>, text: &str) -> Vec<(String, Value)> {
    // The stub runs no trail, so each done gives the reason.
    let done = |reason: &str| vec![("task_done".to_owned(), json!({ "reason": reason, "no_trail": NO_TRAIL }))];
    let (Some(task), Some(title)) = (task, title) else {
        // A message, the reminder, or a wake whose title was cut: declare the task in hand done, approving a review
        // (refused on any other kind) or not (refused on a review).
        let mut approve = done("done once asked again");
        approve[0].1["verdict"] = json!("approve");
        approve.extend(done("done once asked again"));
        return approve;
    };
    if title.starts_with("Review ") {
        // A review: the first verdict on one of three asks for changes, the next ones approve.
        if hash(task).is_multiple_of(3) && !marked(dir, "rejected", task) {
            return vec![(
                "task_done".to_owned(),
                json!({ "reason": "change the naming", "verdict": "changes", "no_trail": NO_TRAIL }),
            )];
        }
        return vec![(
            "task_done".to_owned(),
            json!({ "reason": "approved", "verdict": "approve", "no_trail": NO_TRAIL }),
        )];
    }
    let planned = title.split_once(": ").map_or("done", |(_, plan)| plan);
    let (step, arg) = planned.split_once(' ').unwrap_or((planned, ""));
    let wait = |kind: &str, on: Option<&str>, deadline: &str| {
        let mut args = json!({ "kind": kind, "deadline": deadline });
        if let Some(on) = on {
            args["on"] = json!(on);
        }
        vec![("task_wait".to_owned(), args)]
    };
    if kind == Kind::Resume {
        if step == "review" && text.contains(": changes asked") {
            let round = count(dir, "round", task) + 1;
            return wait("review", Some(&format!("head-{round}")), "3m");
        }
        return done("done after the wait");
    }
    match step {
        "fail" => vec![("task_done".to_owned(), json!({ "reason": "cannot be done", "resolution": "failed" }))],
        "release" if !marked(dir, "released", task) => {
            vec![("task_release".to_owned(), json!({ "reason": "another ant should take it" }))]
        }
        "wait-time" => wait("time", None, &format!("{arg}s")),
        "wait-task" => wait("task", Some(arg), "40s"),
        "wait-command" => wait("command", Some("cargo test"), "30s"),
        "wait-person" => wait("person", Some(arg), "40s"),
        "review" => wait("review", Some("head-1"), "3m"),
        _ => done("done"),
    }
}

/// A session's `ants mcp` server, spoken to over its standard input and output.
struct Mcp {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
    next: u64,
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Mcp {
    /// The first of `servers` that starts.
    fn of(servers: &[McpServer]) -> Option<Self> {
        servers.iter().find_map(|server| match server {
            McpServer::Stdio(stdio) => {
                Self::start(&stdio.command, &stdio.args, stdio.env.iter().map(|e| (&e.name, &e.value)))
            }
            _ => None,
        })
    }

    /// `command` with `args` and `env`, initialized: None when it cannot start.
    fn start<'a>(
        command: &PathBuf,
        args: &[String],
        env: impl Iterator<Item = (&'a String, &'a String)>,
    ) -> Option<Self> {
        let mut child = Command::new(command)
            .args(args)
            .envs(env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        let stdin = child.stdin.take()?;
        let stdout = child.stdout.take()?;
        let (send, lines) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let mut mcp = Self { child, stdin, lines, next: 1 };
        mcp.request("server/discover", json!({})).ok()?;
        Some(mcp)
    }

    fn send(&mut self, message: &Value) -> std::io::Result<()> {
        let line = serde_json::to_string(message).expect("a message") + "\n";
        self.stdin.write_all(line.as_bytes())?;
        self.stdin.flush()
    }

    /// The result of `method` with `params`, or why there is none.
    fn request(&mut self, method: &str, mut params: Value) -> Result<Value, String> {
        let id = self.next;
        self.next += 1;
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": ants_daemon::mcp::MCP_VERSION,
            "io.modelcontextprotocol/clientInfo": { "name": "stub", "version": "0" },
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
            .map_err(|e| format!("asking {method}: {e}"))?;
        let deadline = Instant::now() + CALL_WAIT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = match self.lines.recv_timeout(left) {
                Ok(line) => line,
                Err(RecvTimeoutError::Timeout) => return Err(format!("{method}: no answer within {CALL_WAIT:?}")),
                Err(RecvTimeoutError::Disconnected) => return Err(format!("{method}: the server ended")),
            };
            let Ok(message) = serde_json::from_str::<Value>(&line) else { continue };
            if message["id"] != json!(id) || message.get("method").is_some() {
                continue;
            }
            if let Some(error) = message.get("error") {
                return Err(format!("{method}: {error}"));
            }
            return Ok(message["result"].clone());
        }
    }

    /// Call `tool` with `args`, asked again while no keeper answers: each call made.
    fn declare(&mut self, tool: &str, args: &Value) -> Vec<Call> {
        let mut calls = Vec::new();
        for _ in 0..RETRIES {
            let (started, at_ms) = (Instant::now(), now_ms());
            let result = self.request("tools/call", json!({ "name": tool, "arguments": args }));
            let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let (ok, text) = match result {
                Ok(result) => {
                    let text: Vec<&str> =
                        result["content"].as_array().into_iter().flatten().filter_map(|c| c["text"].as_str()).collect();
                    (result["isError"] != json!(true), text.join("\n"))
                }
                Err(e) => (false, e),
            };
            let silent = !ok && (text.contains("no keeper answered") || text.contains("was not asked"));
            calls.push(Call { tool: tool.to_owned(), args: args.clone(), ok, text, at_ms, ms });
            if !silent {
                break;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
        calls
    }
}
