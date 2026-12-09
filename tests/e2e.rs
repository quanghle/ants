//! The server, the commands and git together: who may sign in, what a push may do, how a pull request gets merged, who
//! is told, and moving to another database. Each runs on SQLite, and on PostgreSQL when ANTHUB_TEST_POSTGRES names a
//! server (`postgres://USER:PASSWORD@HOST`).

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc::{Receiver, channel},
    time::{Duration, Instant},
};

use data_encoding::{BASE64, BASE64URL_NOPAD};
use nkeys::KeyPair;
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_anthub");

struct Hub {
    dir: tempfile::TempDir,
    url: String,
    account: KeyPair,
    server: Option<Child>,
    heard: Receiver<(String, Value)>,
}

impl Drop for Hub {
    fn drop(&mut self) {
        self.stop();
    }
}

/// An empty database on the PostgreSQL server of the tests, if there is one.
fn postgres() -> Option<String> {
    let server = std::env::var("ANTHUB_TEST_POSTGRES").ok()?;
    let name = format!("t{}", uuid::Uuid::now_v7().simple());
    sqlx::any::install_default_drivers();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let db = sqlx::AnyPool::connect(&format!("{server}/postgres")).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}"))).execute(&db).await.unwrap();
    });
    Some(format!("{server}/{name}"))
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

impl Hub {
    fn start(database: Option<String>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let (hook, heard) = webhook();
        let mut hub =
            Self { dir, url: format!("http://127.0.0.1:{port}"), account: KeyPair::new_account(), server: None, heard };
        hub.issue("alice", &["ants.notes.*.alice"], &["ants-device:01a2418d-0da0-7363-b054-76274acb2741"]);
        for ant in ["dev-a", "dev-b", "ci"] {
            hub.issue(ant, &[&format!("ants.notes.*.{ant}")], &[]);
        }
        let mut init = hub.anthub("alice", &["init", "--config", "hub.toml", "--data", "data"]);
        ok(init.args(database.iter().flat_map(|url| ["--database", url])));
        let config = hub.path("hub.toml");
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(hub.path("secret"), format!("whsec_{}", BASE64.encode(b"secretsecretsecret"))).unwrap();
        let text = text
            .replace("127.0.0.1:4290", &format!("127.0.0.1:{port}"))
            .replace("runners = []", "runners = [\"ci\"]")
            .replace("notify = []", "");
        let notify =
            format!("[[notify]]\nuser = \"dev-a\"\nurl = \"{hook}\"\nsecret_file = \"{}\"\n", hub.show("secret"));
        std::fs::write(config, text + &notify).unwrap();
        hub.serve();
        hub
    }

    fn serve(&mut self) {
        let serve = self.anthub("alice", &["serve", "--config", "hub.toml"]).spawn().unwrap();
        self.server = Some(serve);
        let address = self.url.trim_start_matches("http://");
        for _ in 0..200 {
            if TcpStream::connect(address).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("the server does not answer");
    }

    fn stop(&mut self) {
        if let Some(mut server) = self.server.take() {
            server.kill().unwrap();
            server.wait().unwrap();
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn show(&self, name: &str) -> String {
        self.path(name).display().to_string()
    }

    /// Write the credentials of a user of the colony that may publish on `subjects`.
    fn issue(&self, name: &str, subjects: &[&str], tags: &[&str]) {
        let user = KeyPair::new_user();
        let claims = json!({
            "iat": 1_700_000_000, "iss": self.account.public_key(), "name": name, "sub": user.public_key(),
            "nats": { "type": "user", "version": 2, "pub": { "allow": subjects }, "tags": tags },
        });
        let part = |json: &Value| BASE64URL_NOPAD.encode(json.to_string().as_bytes());
        let signed = format!("{}.{}", part(&json!({ "typ": "JWT", "alg": "ed25519-nkey" })), part(&claims));
        let jwt = format!("{signed}.{}", BASE64URL_NOPAD.encode(&self.account.sign(signed.as_bytes()).unwrap()));
        let creds = format!(
            "-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n\
             -----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n",
            user.seed().unwrap()
        );
        std::fs::write(self.path(&format!("{name}.creds")), creds).unwrap();
        std::fs::write(self.path(&format!("{name}.key")), user.public_key()).unwrap();
    }

    fn command(&self, program: &str, who: &str, dir: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(program);
        command.args(args).current_dir(dir).env("ANTHUB_URL", &self.url);
        command.env("ANTHUB_CREDS", self.path(&format!("{who}.creds"))).env("GIT_TERMINAL_PROMPT", "0");
        command.env("GIT_CONFIG_GLOBAL", "/dev/null").env_remove("ANTS_CREDS");
        for role in ["AUTHOR", "COMMITTER"] {
            command.env(format!("GIT_{role}_NAME"), who).env(format!("GIT_{role}_EMAIL"), format!("{who}@test"));
        }
        command
    }

    fn anthub(&self, who: &str, args: &[&str]) -> Command {
        self.command(BIN, who, self.dir.path(), args)
    }

    fn git(&self, who: &str, args: &[&str]) -> Command {
        self.command("git", who, &self.path(who), args)
    }

    /// A pull request command in the clone of `who`, its answer as JSON.
    fn pr(&self, who: &str, args: &[&str]) -> Value {
        let out = ok(self.command(BIN, who, &self.path(who), &["--json", "pr"]).args(args));
        serde_json::from_str(&out).unwrap()
    }

    fn ci(&self, args: &[&str]) -> Command {
        let mut command = self.anthub("dev-a", &["-R", "app", "ci"]);
        command.args(args);
        command
    }

    fn report(&self, token: &str, path: &str, body: Value) -> Value {
        ureq::post(format!("{}/api/jobs/{path}", self.url))
            .header("authorization", format!("Bearer {token}"))
            .send_json(body)
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap()
    }

    fn commit(&self, who: &str, file: &str, text: &str) -> String {
        let file = self.path(who).join(file);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, text).unwrap();
        ok(&mut self.git(who, &["add", "."]));
        ok(&mut self.git(who, &["commit", "-qm", text]));
        ok(&mut self.git(who, &["rev-parse", "HEAD"])).trim().to_owned()
    }

    /// Repo `app` with a first commit on main, cloned by alice, dev-a and dev-b.
    fn with_repo(database: Option<String>) -> Self {
        let hub = Self::start(database);
        ok(&mut hub.anthub("alice", &["repo", "create", "app"]));
        ok(&mut hub.anthub("alice", &["clone", "app", "alice"]));
        hub.commit("alice", "README", "first");
        ok(&mut hub.git("alice", &["push", "-q", "origin", "HEAD:main"]));
        for ant in ["dev-a", "dev-b"] {
            ok(&mut hub.anthub(ant, &["clone", "app", ant]));
        }
        hub
    }

    /// The next notification of dev-a.
    fn next_heard(&self) -> Value {
        self.heard.recv_timeout(Duration::from_secs(10)).expect("a notification").1
    }

    fn token(&self, who: &str) -> String {
        let mut helper = self.anthub(who, &["credential", "get"]);
        let mut helper = helper.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        let host = self.url.trim_start_matches("http://");
        write!(helper.stdin.take().unwrap(), "protocol=http\nhost={host}\n").unwrap();
        let said = String::from_utf8(helper.wait_with_output().unwrap().stdout).unwrap();
        said.lines().find_map(|line| line.strip_prefix("password=")).unwrap().to_owned()
    }
}

fn run(command: &mut Command) -> Output {
    command.stdin(Stdio::null()).output().unwrap()
}

fn ok(command: &mut Command) -> String {
    let out = run(command);
    assert!(out.status.success(), "{command:?}\n{}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap()
}

/// Run a command that has to fail, saying `why`.
fn refused(command: &mut Command, why: &str) {
    let out = run(command);
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{command:?} went through");
    assert!(said.contains(why), "{command:?}\nsaid: {said}\nnot: {why}");
}

/// A webhook checking signatures as `ants webhook serve` does: its URL, and each event with its id.
fn webhook() -> (String, Receiver<(String, Value)>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let (tell, heard) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = BufReader::new(stream.unwrap());
            let mut headers = std::collections::HashMap::new();
            loop {
                let mut line = String::new();
                if stream.read_line(&mut line).unwrap() == 0 || line.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = line.trim().split_once(": ") {
                    headers.insert(name.to_lowercase(), value.to_owned());
                }
            }
            let mut body = vec![0; headers["content-length"].parse().unwrap()];
            stream.read_exact(&mut body).unwrap();
            let body = String::from_utf8(body).unwrap();
            let signed = format!("{}.{}.{body}", headers["webhook-id"], headers["webhook-timestamp"]);
            let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, b"secretsecretsecret");
            let tag = BASE64.decode(headers["webhook-signature"].strip_prefix("v1,").unwrap().as_bytes()).unwrap();
            ring::hmac::verify(&key, signed.as_bytes(), &tag).expect("a signed event");
            stream
                .get_mut()
                .write_all(b"HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .unwrap();
            let _ = tell.send((headers["webhook-id"].clone(), serde_json::from_str(&body).unwrap()));
        }
    });
    (url, heard)
}

fn on_each_database(test: fn(Option<String>)) {
    test(None);
    match postgres() {
        Some(url) => test(Some(url)),
        None => eprintln!("skipped on PostgreSQL: ANTHUB_TEST_POSTGRES is unset"),
    }
}

#[test]
fn only_members_of_the_colony_sign_in() {
    let hub = Hub::start(None);
    let list = ["repo", "list"];
    ok(&mut hub.anthub("dev-a", &list));
    refused(&mut hub.anthub("dev-a", &["repo", "create", "x"]), "only humans create repos");

    hub.issue("hook", &["ants.inbox.dev-a.hook.webhook"], &[]);
    refused(&mut hub.anthub("hook", &list), "neither an ant nor a human");
    hub.issue("leaf-m1", &["ants.notes.*.dev-a"], &[]);
    refused(&mut hub.anthub("leaf-m1", &list), "neither an ant nor a human");

    let stranger = Hub::start(None);
    std::fs::copy(stranger.path("dev-a.creds"), hub.path("stranger.creds")).unwrap();
    refused(&mut hub.anthub("stranger", &list), "not by the bus's account");

    let other = hub.url.replace("127.0.0.1", "localhost");
    refused(hub.anthub("dev-a", &list).env("ANTHUB_URL", other), "for this server's url");
    refused(hub.anthub("dev-a", &list).env("ANTHUB_URL", "http://example.com"), "not https");

    let key = std::fs::read_to_string(hub.path("dev-b.key")).unwrap();
    let revoked = json!([{ "key": key, "revoked_at": 1_800_000_000, "name": "dev-b" }]);
    std::fs::write(hub.path("revoked.json"), revoked.to_string()).unwrap();
    refused(&mut hub.anthub("dev-b", &list), "revoked");
    ok(&mut hub.anthub("dev-a", &list));
    std::fs::write(hub.path("revoked.json"), "{").unwrap();
    refused(&mut hub.anthub("dev-a", &list), "revoked credentials");
}

#[test]
fn the_default_branch_changes_only_by_merging() {
    let hub = Hub::with_repo(None);
    let old = ok(&mut hub.git("dev-a", &["rev-parse", "HEAD"])).trim().to_owned();
    hub.commit("dev-a", "a", "a");
    let why = "main changes through pull requests";
    refused(&mut hub.git("dev-a", &["push", "origin", "HEAD:main"]), why);
    refused(&mut hub.git("dev-a", &["push", "origin", ":main"]), why);
    refused(&mut hub.git("dev-a", &["push", "origin", "HEAD:refs/pull/1/head"]), "hidden ref");

    // A deletion naming no old commit, which git's own push never sends.
    let token = hub.token("dev-a");
    let none = "0".repeat(40);
    let line = format!("{none} {none} refs/heads/main\0 report-status");
    let push = format!("{:04x}{line}0000", line.len() + 4);
    let mut answer = ureq::post(format!("{}/app.git/git-receive-pack", hub.url))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/x-git-receive-pack-request")
        .send(push)
        .unwrap();
    assert!(answer.body_mut().read_to_string().unwrap().contains(why));
    let heads = ok(&mut hub.git("dev-a", &["ls-remote", "origin", "refs/heads/*"]));
    assert_eq!(heads.trim(), format!("{old}\trefs/heads/main"));
}

#[test]
fn a_pull_request_merges_once_reviewed_and_green() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
        hub.commit(
            "dev-a",
            ".anthub/ci.toml",
            r#"[check.verify]
runner = "arm"
shards = 2
run = '''printf '%s: %s\n' "$ANTHUB_SHARD" "$(cat lib)"
test -z "${ANTHUB_CREDS:-}" && test -n "$ANTHUB_BASE" && test "$ANTHUB_CHECK" = verify &&
test "$(git rev-parse HEAD)" = "$ANTHUB_SHA"
'''

[check.deploy]
when = "main"
run = "exit 99"
secrets = ["DEPLOY"]
"#,
        );
        let first = hub.commit("dev-a", "lib", "one");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
        let create = ["create", "--title", "Fix it", "--head", "fix", "-r", "dev-b"];
        let pull = hub.pr("dev-a", &create);
        assert_eq!((&pull["number"], &pull["ci"]), (&json!(1), &json!("queued")));
        assert_eq!(pull["blockers"], json!(["0 of 1 approvals", "CI: queued"]));
        let app = |who: &str, args: &[&str]| {
            let mut command = hub.anthub(who, &["-R", "app", "pr"]);
            command.args(args);
            command
        };
        refused(&mut app("dev-a", &create), "has an open pull request");
        refused(&mut app("dev-a", &["approve", "1", "--commit", &first]), "do not review their own");

        // An approval is of the commit read, and lapses with the next push.
        hub.pr("dev-b", &["approve", "1", "--commit", &first[..10]]);
        assert!(hub.next_heard()["text"].as_str().unwrap().starts_with("dev-b approved"));
        let second = hub.commit("dev-a", "lib", "two");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
        refused(&mut app("dev-b", &["approve", "1", "--commit", &first]), &format!("it is at {second}"));
        let blocked = hub.pr("dev-b", &["reject", "1", "--commit", &second, "name it better"]);
        assert_eq!(blocked["blockers"], json!(["dev-b asks for changes", "0 of 1 approvals", "CI: queued"]));
        assert!(hub.next_heard()["text"].as_str().unwrap().contains("name it better"));
        hub.pr("dev-b", &["approve", "1", "--commit", &second]);
        hub.next_heard();
        refused(&mut app("dev-b", &["merge", "1"]), "CI: queued");

        let runner = |who: &str| hub.anthub(who, &["runner", "--once", "--label", "light", "--label", "arm"]);
        refused(&mut runner("dev-a"), "not among the server's runners");
        ok(&mut hub.anthub("ci", &["runner", "--once"]));
        assert_eq!(hub.pr("dev-a", &["show", "1"])["ci"], "queued");
        ok(&mut runner("ci"));
        let showing = hub.pr("dev-a", &["show", "1"]);
        assert_eq!(showing["ci"], "running");
        assert_eq!(showing["checks"][0]["jobs"][0]["state"], "success");
        assert_eq!(showing["checks"][0]["jobs"][1]["state"], "queued");
        refused(&mut app("dev-b", &["merge", "1"]), "CI: running");
        ok(&mut runner("ci"));
        assert!(hub.next_heard()["text"].as_str().unwrap().ends_with("ended: success."));
        let log =
            |shard: &str| hub.anthub("dev-a", &["-R", "app", "ci", "log", "1", "--check", "verify", "--shard", shard]);
        assert_eq!(ok(&mut log("1")), "1/2: two\n");
        assert_eq!(ok(&mut log("2")), "2/2: two\n");
        let local = &["ci", "run", "verify", "--shard", "2/2"];
        assert_eq!(ok(&mut hub.command(BIN, "dev-a", &hub.path("dev-a"), local)), "2/2: two\n");

        let merged = hub.pr("dev-b", &["merge", "1", "--squash"]);
        assert_eq!((&merged["state"], &merged["blockers"]), (&json!("merged"), &json!([])));
        assert!(hub.next_heard()["text"].as_str().unwrap().ends_with("was merged by dev-b."));
        ok(&mut hub.git("alice", &["pull", "-q", "origin", "main"]));
        assert_eq!(ok(&mut hub.git("alice", &["log", "--format=%an %s"])), "dev-a Fix it (#1)\nalice first\n");
        assert_eq!(std::fs::read_to_string(hub.path("alice/lib")).unwrap(), "two");
        let refs = ok(&mut hub.git("alice", &["ls-remote", "origin", "refs/heads/fix", "refs/pull/1/head"]));
        assert_eq!(refs.trim(), format!("{second}\trefs/pull/1/head"), "the branch goes, its commits stay");
    });
}

#[test]
fn invalid_ci_fails_closed_and_no_config_means_no_checks() {
    let hub = Hub::with_repo(None);
    ok(&mut hub.anthub("alice", &["-R", "app", "repo", "set", "--approvals", "0"]));
    ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
    hub.commit("dev-a", ".github/workflows/ci.yml", "on: push");
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
    assert_eq!(hub.pr("dev-a", &["create", "--title", "Fix"])["checks"], json!([]));
    hub.commit("dev-a", ".anthub/ci.toml", "[check.valid]\nrun = 'true'\n[check.broken]\nrun = 'true'\nshards = 17\n");
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
    let pull = hub.pr("dev-b", &["show", "1"]);
    assert_eq!(pull["ci"], "failure");
    assert_eq!(pull["checks"].as_array().unwrap().len(), 1);
    assert_eq!(pull["checks"][0]["name"], "ci.toml");
    assert_eq!(pull["checks"][0]["jobs"], json!([]));
    assert!(ok(&mut hub.anthub("dev-a", &["-R", "app", "ci", "log", "1"])).contains("shards must be 1 to 16"));
    refused(&mut hub.anthub("dev-b", &["-R", "app", "pr", "merge", "1"]), "CI: failure");
    refused(&mut hub.command(BIN, "dev-a", &hub.path("dev-a"), &["ci", "run", "valid"]), "shards must be 1 to 16");
}

#[test]
fn trials_follow_pushes_not_main_and_share_work_by_tree() {
    on_each_database(|database| {
        let mut hub = Hub::with_repo(database);
        ok(&mut hub.anthub("alice", &["-R", "app", "repo", "set", "--approvals", "0"]));
        let advance_main = |hub: &Hub, branch: &str, number: &str| {
            ok(&mut hub.git("dev-b", &["fetch", "-q", "origin", "main"]));
            ok(&mut hub.git("dev-b", &["switch", "-qc", branch, "origin/main"]));
            hub.commit("dev-b", branch, "in main");
            ok(&mut hub.git("dev-b", &["push", "-q", "origin", branch]));
            hub.pr("dev-b", &["create", "--title", branch]);
            hub.pr("dev-b", &["merge", number])["merge_sha"].clone()
        };
        let pins = |hub: &Hub| {
            ok(Command::new("git").arg("--git-dir").arg(hub.path("data/repos/app.git")).args([
                "for-each-ref",
                "--format=%(objectname)",
                "refs/anthub/ci/",
            ]))
        };
        let wait_for_pins = |hub: &Hub, expected: &str| {
            let until = Instant::now() + Duration::from_secs(5);
            loop {
                let current = pins(hub);
                if current == expected {
                    break;
                }
                assert!(Instant::now() < until, "expected pins {expected:?}, found {current:?}");
                std::thread::sleep(Duration::from_millis(50));
            }
        };
        let main = advance_main(&hub, "main-only", "1");
        ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
        let head = hub.commit(
            "dev-a",
            ".anthub/ci.toml",
            "[check.test]\nrun = 'test \"$ANTHUB_EVENT\" = pull && cat main-only'\n",
        );
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
        let first = hub.pr("dev-a", &["create", "--title", "Fix"]);
        assert_eq!(first["trial_base"], main);
        assert_ne!(first["trial_sha"], head);
        refused(&mut hub.git("dev-a", &["push", "origin", "HEAD:refs/anthub/trial/2"]), "hidden ref");
        assert!(ok(&mut hub.git("dev-a", &["ls-remote", "origin", "refs/anthub/*"])).is_empty());

        ok(&mut hub.git("dev-a", &["switch", "-qc", "same"]));
        ok(&mut hub.git("dev-a", &["commit", "--allow-empty", "-qm", "same tree"]));
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "same"]));
        let second = hub.pr("dev-a", &["create", "--title", "Same tree"]);
        assert_ne!(first["trial_sha"], second["trial_sha"]);
        assert_eq!(first["checks"], second["checks"]);
        let live = format!("{}\n", first["trial_sha"].as_str().unwrap());
        assert_eq!(pins(&hub), live, "the reused tree did not create another checkout pin");

        ok(&mut hub.git("dev-a", &["switch", "-q", "fix"]));
        hub.commit("dev-a", "different", "different tree");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
        let changed = hub.pr("dev-a", &["show", "2"]);
        assert_ne!(changed["trial_sha"], first["trial_sha"]);
        assert_eq!(pins(&hub).lines().count(), 2);
        hub.pr("dev-a", &["close", "2"]);
        hub.stop();
        hub.serve();
        wait_for_pins(&hub, &live);

        ok(&mut hub.anthub("ci", &["runner", "--once"]));
        assert_eq!(ok(&mut hub.ci(&["log", "3"])), "in main");
        let ready = hub.pr("dev-a", &["show", "3"]);
        assert_eq!(ready["ci"], "success");
        hub.stop();
        hub.serve();
        wait_for_pins(&hub, "");
        assert_eq!(ok(&mut hub.ci(&["log", "3"])), "in main");

        let moved = advance_main(&hub, "next-main", "4");
        let stale = hub.pr("dev-a", &["show", "3"]);
        assert_eq!(stale["trial_sha"], ready["trial_sha"]);
        assert_eq!(stale["checks"], ready["checks"]);
        assert_eq!(stale["trial_behind"], 2);
        refused(&mut hub.anthub("dev-a", &["-R", "app", "pr", "merge", "3"]), "trial is stale");
        let fresh: Value = serde_json::from_str(&ok(hub.ci(&["rerun", "3", "--check", "test"]).arg("--json"))).unwrap();
        assert_eq!(fresh["trial_base"], moved);
        assert_eq!(fresh["ci"], "queued");
        assert_ne!(fresh["checks"][0]["jobs"][0]["id"], stale["checks"][0]["jobs"][0]["id"]);
    });
}

#[test]
fn only_matching_paths_skip_and_a_skip_does_not_cache_a_tree_result() {
    let hub = Hub::with_repo(None);
    ok(&mut hub.anthub("alice", &["-R", "app", "repo", "set", "--approvals", "0"]));
    ok(&mut hub.git("dev-b", &["switch", "-qc", "checks"]));
    hub.commit(
        "dev-b",
        ".anthub/ci.toml",
        "[check.test]\nrun = 'test ! -d docs'\nskip_if_only = ['docs/**', '.anthub/**']\n",
    );
    ok(&mut hub.git("dev-b", &["push", "-q", "origin", "checks"]));
    let config = hub.pr("dev-b", &["create", "--title", "Checks"]);
    assert_eq!(config["ci"], "queued", ".anthub never skips");
    ok(&mut hub.anthub("ci", &["runner", "--once"]));
    hub.pr("dev-b", &["merge", "1"]);

    ok(&mut hub.git("dev-a", &["pull", "-q", "origin", "main"]));
    ok(&mut hub.git("dev-a", &["switch", "-qc", "docs"]));
    let doc = "docs/deep/a file";
    hub.commit("dev-a", doc, "text");
    let mut local = hub.command(BIN, "dev-a", &hub.path("dev-a"), &["ci", "run", "--list"]);
    assert!(ok(&mut local).contains("[skipped]"));
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "docs"]));
    let skipped = hub.pr("dev-a", &["create", "--title", "Docs"]);
    assert_eq!(skipped["ci"], "success");
    assert_eq!(skipped["checks"][0]["state"], "skipped");
    assert_eq!(skipped["checks"][0]["jobs"], json!([]));
    assert_eq!(skipped["blockers"], json!([]));

    ok(&mut hub.git("dev-b", &["fetch", "-q", "origin", "main"]));
    ok(&mut hub.git("dev-b", &["switch", "-qc", "new-base", "origin/main"]));
    hub.commit("dev-b", "code", "checked");
    ok(&mut hub.git("dev-b", &["push", "-q", "origin", "new-base"]));
    hub.pr("dev-b", &["create", "--title", "New base"]);
    ok(&mut hub.anthub("ci", &["runner", "--once"]));
    hub.pr("dev-b", &["merge", "3"]);

    ok(&mut hub.git("dev-a", &["fetch", "-q", "origin", "main"]));
    ok(&mut hub.git("dev-a", &["switch", "-qc", "docs-and-code", "origin/main"]));
    ok(&mut hub.git("dev-a", &["rm", "-q", "code"]));
    hub.commit("dev-a", doc, "text");
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "docs-and-code"]));
    let mixed = hub.pr("dev-a", &["create", "--title", "Docs and code"]);
    assert_eq!(mixed["ci"], "queued", "same tree, but the deletion must be checked");
    ok(&mut hub.anthub("ci", &["runner", "--once"]));
    assert_eq!(hub.pr("dev-a", &["show", "4"])["ci"], "failure");
    assert_eq!(hub.pr("dev-a", &["show", "2"])["checks"][0]["state"], "skipped");
}

#[test]
fn main_checks_wait_for_cancelled_deploys_and_redact_runner_secrets() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        ok(&mut hub.anthub("alice", &["-R", "app", "repo", "set", "--approvals", "0"]));
        let mut secrets = hub.anthub("ci", &["runner", "--once", "--secrets", "runner.env"]);
        let value = "synthetic-deploy-token";
        std::fs::write(hub.path("runner.env"), format!("DEPLOY={value}\nUNUSED=example\n")).unwrap();
        ok(&mut hub.git("dev-a", &["switch", "-qc", "deploy"]));
        hub.commit(
            "dev-a",
            ".anthub/ci.toml",
            r#"[check.verify]
run = 'test "$ANTHUB_EVENT" = pull && test -z "${DEPLOY:-}"'

[check.deploy]
when = "main"
secrets = ["DEPLOY"]
run = '''test "$ANTHUB_EVENT" = main && test -z "$ANTHUB_PULL" && test -n "$ANTHUB_BASE" &&
test -z "${UNUSED:-}" && test -n "$DEPLOY" || exit 1
head -c 65534 /dev/zero | tr '\000' x
printf '%s\n' "$DEPLOY" >&2
printf 'again:%s\n' "$DEPLOY"
printf 'deployed:%s' "$DEPLOY" > "$ANTHUB_SUMMARY"
'''
"#,
        );
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "deploy"]));
        hub.pr("dev-a", &["create", "--title", "Deploy"]);
        ok(&mut secrets);
        assert_eq!(hub.pr("dev-a", &["show", "1"])["ci"], "queued");
        ok(&mut hub.anthub("ci", &["runner", "--once"]));
        let first = hub.pr("dev-a", &["merge", "1"]);
        let token = hub.token("ci");
        let claim = |main_only| hub.report(&token, "claim", json!({"labels": [], "main_only": main_only}));
        assert_eq!(claim(false), Value::Null);
        let old = claim(true);
        assert_eq!(old["event"], "main");
        assert_eq!(old["sha"], first["merge_sha"]);
        assert_eq!(old["secrets"], json!(["DEPLOY"]));

        ok(&mut hub.git("dev-a", &["fetch", "-q", "origin", "main"]));
        ok(&mut hub.git("dev-a", &["switch", "-qc", "empty", "origin/main"]));
        ok(&mut hub.git("dev-a", &["commit", "--allow-empty", "-qm", "same deploy tree"]));
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "empty"]));
        let second = hub.pr("dev-a", &["create", "--title", "Same tree"]);
        assert_eq!(second["ci"], "success", "the pull check reused the tree");
        let merged = hub.pr("dev-a", &["merge", "2"]);
        assert_ne!(old["sha"], merged["merge_sha"]);
        let id = old["id"].as_str().unwrap();
        assert_eq!(
            hub.report(&token, &format!("{id}/beat"), json!({"claim": old["claim"], "log": "stale"})),
            json!({"cancel": true})
        );
        assert_eq!(claim(true), Value::Null, "a new deploy waits for the old runner to stop");
        assert_eq!(
            hub.report(&token, id, json!({"claim": old["claim"], "log": "", "summary": "", "success": false})),
            json!({"cancel": true})
        );
        ok(&mut secrets);
        let main: Value = ureq::get(format!("{}/api/repos/app/ci/main", hub.url))
            .header("authorization", format!("Bearer {token}"))
            .call()
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap();
        assert_eq!(main["sha"], merged["merge_sha"]);
        assert_eq!(main["checks"][0]["state"], "success");
        let job = &main["checks"][0]["jobs"][0];
        assert_ne!(job["id"], old["id"]);
        assert_eq!(job["summary"], "deployed:***");
        let log = ok(&mut hub.ci(&["log", "--main", "--check", "deploy"]));
        assert_eq!(log, format!("{}***\nagain:***\n", "x".repeat(65534)));
        assert_eq!(
            std::fs::read_to_string(hub.path(&format!("data/logs/{}.log", job["id"].as_str().unwrap()))).unwrap(),
            log
        );
    });
}

#[test]
fn finished_logs_keep_only_the_last_mib_and_failures_keep_the_summary() {
    let hub = Hub::with_repo(None);
    ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
    hub.commit(
        "dev-a",
        ".anthub/ci.toml",
        r#"[check.test]
run = '''printf 'discard me\n'
head -c 1100000 /dev/zero | tr '\000' x
printf 'kept\n'
printf 'reason\n' > "$ANTHUB_SUMMARY"
exit 1
'''

[check.timeout]
runner = "slow"
timeout = "250ms"
run = "echo started; sleep 30; echo too-late"
"#,
    );
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
    hub.pr("dev-a", &["create", "--title", "Fix"]);
    ok(&mut hub.anthub("ci", &["runner", "--once"]));
    ok(&mut hub.anthub("ci", &["runner", "--once", "--label", "slow"]));
    let pull = hub.pr("dev-b", &["show", "1"]);
    let job = &pull["checks"][0]["jobs"][0];
    assert_eq!(job["state"], "failure");
    assert_eq!(job["summary"], "reason\n");
    assert_eq!(pull["checks"][1]["summary"], "stopped: check timed out");
    let read = |check: &str| hub.anthub("dev-a", &["-R", "app", "ci", "log", "1", "--check", check]);
    assert_eq!(ok(&mut read("timeout")), "started\n\nstopped: check timed out\n");
    let log = ok(&mut read("test"));
    assert_eq!(log.len(), 1 << 20);
    assert!(log.starts_with('x') && log.ends_with("kept\n"));
    let id = job["id"].as_str().unwrap();
    assert_eq!(std::fs::read_to_string(hub.path(&format!("data/logs/{id}.log"))).unwrap(), log);
    ok(&mut hub.anthub("dev-a", &["-R", "app", "ci", "rerun", "1"]));
    assert_eq!(hub.pr("dev-b", &["show", "1"])["ci"], "queued");
    assert_eq!(ok(&mut read("test")), "");
}

#[test]
fn a_running_job_streams_its_log_and_cancels_its_process_group() {
    let hub = Hub::with_repo(None);
    ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
    hub.commit(
        "dev-a",
        ".anthub/ci.toml",
        r#"[check.test]
run = '''sleep 60 &
printf '%s\n' "$!"
wait
'''
"#,
    );
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
    let pull = hub.pr("dev-a", &["create", "--title", "Fix"]);
    let id = pull["checks"][0]["jobs"][0]["id"].as_str().unwrap();
    let token = hub.token("dev-b");
    let job_log = || -> Value {
        ureq::get(format!("{}/api/jobs/{id}/log", hub.url))
            .header("authorization", format!("Bearer {token}"))
            .call()
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap()
    };
    let mut runner = hub.anthub("ci", &["runner", "--once"]).spawn().unwrap();
    let follow = hub.anthub("dev-b", &["-R", "app", "ci", "log", "1", "-f"]).stdout(Stdio::piped()).spawn().unwrap();
    let until = Instant::now() + Duration::from_secs(16);
    let first = loop {
        let log = job_log();
        let text = log["log"].as_str().unwrap();
        if !text.is_empty() {
            assert_eq!(log["state"], "running");
            break text.to_owned();
        }
        assert!(Instant::now() < until, "no live log from the runner");
        std::thread::sleep(Duration::from_millis(100));
    };
    hub.pr("dev-a", &["close", "1"]);
    let until = Instant::now() + Duration::from_secs(14);
    loop {
        if let Some(status) = runner.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        assert!(Instant::now() < until, "the runner kept working after cancellation");
        std::thread::sleep(Duration::from_millis(100));
    }
    let result = follow.wait_with_output().unwrap();
    assert!(result.status.success());
    assert_eq!(result.stdout, first.as_bytes());
    assert_eq!(job_log()["state"], "cancelled");
    let child: u32 = first.trim().parse().unwrap();
    let process = Command::new("ps").args(["-o", "stat=", "-p", &child.to_string()]).output().unwrap();
    assert!(!process.status.success() || String::from_utf8_lossy(&process.stdout).trim_start().starts_with('Z'));
}

#[test]
fn expired_claims_retry_twice_and_cannot_report_after_expiry() {
    let mut hub = Hub::with_repo(None);
    ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
    hub.commit("dev-a", ".anthub/ci.toml", "[check.test]\nrun = 'true'\n");
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
    let pull = hub.pr("dev-a", &["create", "--title", "Fix"]);
    let id = pull["checks"][0]["jobs"][0]["id"].as_str().unwrap();
    let database = format!("sqlite:{}", hub.show("data/anthub.db"));
    sqlx::any::install_default_drivers();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    for attempt in 1..=3 {
        let token = hub.token("ci");
        let post = |path: &str, body: Value| -> Value {
            ureq::post(format!("{}/api/jobs/{path}", hub.url))
                .header("authorization", format!("Bearer {token}"))
                .send_json(body)
                .unwrap()
                .body_mut()
                .read_json()
                .unwrap()
        };
        let job = post("claim", json!({"labels": []}));
        assert_eq!(job["id"], id);
        let claim = job["claim"].as_str().unwrap().to_owned();
        hub.stop();
        runtime.block_on(async {
            let db = sqlx::AnyPool::connect(&database).await.unwrap();
            sqlx::query("UPDATE jobs SET beat_at = 1 WHERE id = $1").bind(id).execute(&db).await.unwrap();
            db.close().await;
        });
        hub.serve();
        let want = if attempt == 3 { "failure" } else { "queued" };
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let pull = hub.pr("dev-a", &["show", "1"]);
            if pull["ci"] == want {
                if attempt == 3 {
                    assert_eq!(pull["checks"][0]["summary"], "runner lost");
                }
                break;
            }
            assert!(Instant::now() < until, "runner loss did not become {want}");
            std::thread::sleep(Duration::from_millis(50));
        }
        let token = hub.token("ci");
        let result: Value = ureq::post(format!("{}/api/jobs/{id}/beat", hub.url))
            .header("authorization", format!("Bearer {token}"))
            .send_json(json!({"claim": claim, "log": "stale log"}))
            .unwrap()
            .body_mut()
            .read_json()
            .unwrap();
        assert_eq!(result, json!({"cancel": true}));
    }
    let log = ok(&mut hub.anthub("dev-a", &["-R", "app", "ci", "log", "1"]));
    assert_eq!(log, "\nrunner lost\n".repeat(3));
}

#[test]
fn a_conflict_or_a_deleted_branch_keeps_it_from_merging() {
    let hub = Hub::with_repo(None);
    ok(&mut hub.anthub("alice", &["-R", "app", "repo", "set", "--approvals", "0"]));
    for ant in ["dev-a", "dev-b"] {
        ok(&mut hub.git(ant, &["switch", "-qc", ant]));
        hub.commit(ant, "lib", ant);
        ok(&mut hub.git(ant, &["push", "-q", "origin", ant]));
        hub.pr(ant, &["create", "--title", ant]);
    }
    hub.pr("dev-b", &["merge", "2"]);
    assert_eq!(hub.pr("dev-a", &["show", "1"])["blockers"], json!(["conflicts with main: lib"]));
    assert!(hub.next_heard()["text"].as_str().unwrap().contains("now conflicts with main: lib"));
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", ":dev-a"]));
    assert_eq!(hub.pr("dev-a", &["show", "1"])["state"], "closed");
}

#[test]
fn a_database_moves_with_everything_in_it() {
    on_each_database(|target| {
        let mut hub = Hub::with_repo(None);
        ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
        hub.commit("dev-a", "lib", "one");
        hub.commit("dev-a", ".anthub/ci.toml", "[check.test]\nrun = 'echo kept'\n");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
        hub.pr("dev-a", &["create", "--title", "Fix"]);
        ok(&mut hub.anthub("ci", &["runner", "--once"]));
        let before = hub.pr("dev-b", &["comment", "1", "naïve 'quotes'", "--path", "lib", "--line", "7"]);
        hub.stop();
        let to = target.unwrap_or_else(|| format!("sqlite:{}", hub.show("other.db")));
        let moving = ["move-database", "--config", "hub.toml", &to];
        ok(&mut hub.anthub("alice", &moving));
        refused(&mut hub.anthub("alice", &moving), "is not empty");
        let config = std::fs::read_to_string(hub.path("hub.toml")).unwrap();
        let line =
            |l: &str| if l.starts_with("database") { format!("database = \"{to}\"\n") } else { format!("{l}\n") };
        std::fs::write(hub.path("hub.toml"), config.lines().map(line).collect::<String>()).unwrap();
        hub.serve();
        assert_eq!(hub.pr("dev-b", &["show", "1"]), before);
        assert_eq!(ok(&mut hub.anthub("dev-b", &["-R", "app", "ci", "log", "1"])), "kept\n");
        ok(&mut hub.git("dev-b", &["switch", "-qc", "next"]));
        hub.commit("dev-b", "other", "two");
        ok(&mut hub.git("dev-b", &["push", "-q", "origin", "next"]));
        assert_eq!(hub.pr("dev-b", &["create", "--title", "Next"])["number"], 2);
    });
}
