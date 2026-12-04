//! The server, the commands and git together: who may sign in, what a push may do, how a pull request gets merged, who
//! is told, and moving to another database. Each runs on SQLite, and on PostgreSQL when ANTHUB_TEST_POSTGRES names a
//! server (`postgres://USER:PASSWORD@HOST`).

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc::{Receiver, channel},
    time::Duration,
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
    let mut helper = hub.anthub("dev-a", &["credential", "get"]);
    let mut helper = helper.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
    let host = hub.url.trim_start_matches("http://");
    write!(helper.stdin.take().unwrap(), "protocol=http\nhost={host}\n").unwrap();
    let said = String::from_utf8(helper.wait_with_output().unwrap().stdout).unwrap();
    let token = said.lines().find_map(|l| l.strip_prefix("password=")).unwrap();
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
        hub.commit("dev-a", ".github/workflows/ci.yml", "on: push");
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

        // One job for each commit; only a runner of the config reports.
        let runner = |who: &str, test: &str| hub.anthub(who, &["runner", "--once", "--command", test]);
        refused(&mut runner("dev-a", "true"), "not among the server's runners");
        ok(&mut runner("ci", "true"));
        ok(&mut runner("ci", "echo \"creds: $ANTHUB_CREDS\"; cat lib; exit 3"));
        assert_eq!(ok(&mut app("dev-a", &["log", "1"])), "creds: \ntwo");
        assert!(hub.next_heard()["text"].as_str().unwrap().ends_with("ended: failure."));
        refused(&mut app("dev-b", &["merge", "1"]), "CI: failure");
        hub.pr("dev-a", &["rerun", "1"]);
        ok(&mut runner("ci", "grep two lib"));
        hub.next_heard();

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
fn a_conflict_or_a_deleted_branch_keeps_it_from_merging() {
    let hub = Hub::with_repo(None);
    ok(&mut hub.anthub("alice", &["-R", "app", "repo", "set", "--approvals", "0"]));
    for ant in ["dev-a", "dev-b"] {
        ok(&mut hub.git(ant, &["switch", "-qc", ant]));
        hub.commit(ant, "lib", ant);
        ok(&mut hub.git(ant, &["push", "-q", "origin", ant]));
        hub.pr(ant, &["create", "--title", ant]);
    }
    hub.pr("dev-a", &["merge", "1"]);
    assert_eq!(hub.pr("dev-b", &["show", "2"])["blockers"], json!(["conflicts with main: lib"]));
    ok(&mut hub.git("dev-b", &["push", "-q", "origin", ":dev-b"]));
    assert_eq!(hub.pr("dev-b", &["show", "2"])["state"], "closed");
}

#[test]
fn a_database_moves_with_everything_in_it() {
    on_each_database(|target| {
        let mut hub = Hub::with_repo(None);
        ok(&mut hub.git("dev-a", &["switch", "-qc", "fix"]));
        hub.commit("dev-a", "lib", "one");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "fix"]));
        hub.pr("dev-a", &["create", "--title", "Fix"]);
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
        ok(&mut hub.git("dev-b", &["switch", "-qc", "next"]));
        hub.commit("dev-b", "other", "two");
        ok(&mut hub.git("dev-b", &["push", "-q", "origin", "next"]));
        assert_eq!(hub.pr("dev-b", &["create", "--title", "Next"])["number"], 2);
    });
}
