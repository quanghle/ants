//! The server, the commands and git together: who may sign in, what a push may do, how a pull request gets merged, who
//! is told, and moving to another database. Each runs on SQLite, and on PostgreSQL when ANTHUB_TEST_POSTGRES names a
//! server (`postgres://USER:PASSWORD@HOST`).

#![cfg(unix)]

use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::mpsc::{Receiver, channel},
    time::{Duration, Instant, UNIX_EPOCH},
};

use data_encoding::{BASE64, BASE64URL_NOPAD};
use nkeys::KeyPair;
use ring::rand::{SecureRandom, SystemRandom};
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

    fn key(&self, who: &str, args: &[&str]) -> Value {
        serde_json::from_str(&ok(self.anthub(who, &["--json", "key"]).args(args))).unwrap()
    }

    fn make_signing_key(&self, name: &str) -> String {
        ok(Command::new("ssh-keygen").args(["-qt", "ed25519", "-N", "", "-C", name, "-f"]).arg(self.path(name)));
        format!("{name}.pub")
    }

    fn sign_head(&self, who: &str, key: &str) -> String {
        let second = UNIX_EPOCH.elapsed().unwrap().as_secs();
        ok(self
            .git(who, &["-c", "gpg.format=ssh", "-c"])
            .arg(format!("user.signingkey={}", self.show(key)))
            .args(["commit", "-qS", "--amend", "--no-edit"])
            .env("GIT_COMMITTER_DATE", format!("@{second} +0000")));
        ok(&mut self.git(who, &["rev-parse", "HEAD"])).trim().to_owned()
    }

    fn server_key(&self) -> String {
        ureq::get(format!("{}/api/signing-key", self.url)).call().unwrap().body_mut().read_to_string().unwrap()
    }

    fn assert_server_signed(&self, sha: &str) {
        assert_eq!(
            self.bare(&[
                "-c",
                &format!("gpg.ssh.allowedSignersFile={}", self.show("data/allowed_signers")),
                "-c",
                &format!("gpg.ssh.revocationFile={}", self.show("data/revoked_signers")),
                "log",
                "-1",
                "--format=%G? %GS",
                sha,
            ]),
            "G anthub"
        );
    }

    fn ci(&self, args: &[&str]) -> Command {
        let mut command = self.anthub("dev-a", &["-R", "app", "ci"]);
        command.args(args);
        command
    }

    fn rules(&self, args: &[&str]) {
        ok(self.anthub("alice", &["-R", "app", "repo", "set"]).args(args));
    }

    fn queue(&self) -> Value {
        serde_json::from_str(&ok(&mut self.anthub("dev-a", &["--json", "-R", "app", "queue"]))).unwrap()
    }

    fn bare(&self, args: &[&str]) -> String {
        ok(Command::new("git").arg("--git-dir").arg(self.path("data/repos/app.git")).args(args)).trim().to_owned()
    }

    fn branch(&self, who: &str, branch: &str, file: &str, text: &str) -> Value {
        ok(&mut self.git(who, &["switch", "-qc", branch, "origin/main"]));
        self.commit(who, file, text);
        ok(&mut self.git(who, &["push", "-q", "origin", branch]));
        self.pr(who, &["create", "--title", branch])
    }

    fn claim(&self, token: &str) -> Value {
        self.report(token, "claim", json!({"labels": []}))
    }

    fn finish(&self, token: &str, job: &Value, pass: bool) {
        assert_eq!(
            self.report(
                token,
                job["id"].as_str().unwrap(),
                json!({"claim": job["claim"], "success": pass, "log": if pass { "" } else { "check failed\n" },
                       "summary": if pass { "" } else { "candidate broken" }}),
            ),
            json!({"cancel": false})
        );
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

    fn heard_kind(&self, kind: &str) -> Value {
        loop {
            let event = self.next_heard();
            if event["kind"] == kind {
                return event;
            }
        }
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
fn old_clients_are_told_which_version_to_install() {
    let hub = Hub::start(None);
    let version = ok(Command::new(BIN).arg("--version"));
    let version = version.trim().strip_prefix("anthub ").unwrap();
    let agent = ureq::Agent::config_builder().http_status_as_error(false).build().new_agent();
    for older in [None, Some("0.0.0"), Some("not-a-version")] {
        let mut sign_in = agent.post(format!("{}/api/session", hub.url));
        if let Some(older) = older {
            sign_in = sign_in.header("anthub-version", older);
        }
        let mut response = sign_in.send_json(json!({})).unwrap();
        assert_eq!(response.status(), 426);
        let answer: Value = response.body_mut().read_json().unwrap();
        assert!(answer["error"].as_str().unwrap().contains(&format!("ants update --version v{version}")));
    }
    ok(&mut hub.anthub("alice", &["repo", "list"]));
}

#[test]
fn only_members_of_the_colony_sign_in() {
    let hub = Hub::start(None);
    let list = ["repo", "list"];
    ok(&mut hub.anthub("dev-a", &list));
    refused(&mut hub.anthub("dev-a", &["repo", "create", "x"]), "only humans create repos");
    hub.issue("anthub", &["ants.notes.*.anthub"], &[]);
    refused(&mut hub.anthub("anthub", &list), "reserved for the server");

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
fn signing_keys_are_owned_retired_and_revoked() {
    on_each_database(|database| {
        let mut hub = Hub::start(database);
        let allowed = hub.show("data/allowed_signers");
        let revoked = hub.show("data/revoked_signers");
        let server_key = hub.server_key();
        assert!(server_key.starts_with("ssh-ed25519 ") && server_key.split_whitespace().count() == 2);
        let mode = std::fs::metadata(hub.path("data/signing_key")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let server_signer = format!("anthub namespaces=\"git\" {server_key}");
        assert_eq!(std::fs::read_to_string(&allowed).unwrap(), server_signer);
        assert_eq!(std::fs::read(&revoked).unwrap(), b"");

        std::fs::write(hub.path("server.pub"), &server_key).unwrap();
        refused(&mut hub.anthub("dev-a", &["key", "add", "server.pub"]), "the server signing key cannot be registered");
        let public = hub.make_signing_key("signing");
        refused(&mut hub.anthub("dev-a", &["key", "add", "signing"]), "expected one OpenSSH public key");
        let token = hub.token("dev-a");
        let bad_key = ureq::post(format!("{}/api/keys", hub.url))
            .header("authorization", format!("Bearer {token}"))
            .send_json(json!({"key": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5"}));
        assert!(matches!(bad_key, Err(ureq::Error::StatusCode(400))));
        let key = hub.key("dev-a", &["add", &public]);
        let fingerprint = key["fingerprint"].as_str().unwrap();
        let printed = ok(Command::new("ssh-keygen").args(["-lf", &hub.show(&public)]));
        assert_eq!(fingerprint, printed.split_ascii_whitespace().nth(1).unwrap());
        assert_eq!(key["format"], "ssh");
        assert!(!key["key"].as_str().unwrap().ends_with(" signing"));
        assert_eq!(hub.key("dev-a", &["add", &public]), key);
        assert_eq!(hub.key("dev-b", &["list", "dev-a"]), json!([key]));
        assert_eq!(hub.key("dev-b", &["list", "dev-b"]), json!([]));
        refused(&mut hub.anthub("dev-b", &["key", "add", &public]), "registered to dev-a");
        refused(&mut hub.anthub("dev-b", &["key", "remove", fingerprint]), "only dev-a and admins");
        refused(&mut hub.anthub("dev-b", &["key", "revoke", fingerprint]), "only dev-a and admins");

        ok(&mut hub.command("git", "dev-a", hub.dir.path(), &["init", "-q", "--initial-branch", "main", "dev-a"]));
        let commit = |hub: &Hub, second: i64| {
            ok(hub
                .git("dev-a", &["-c", "gpg.format=ssh", "-c"])
                .arg(format!("user.signingkey={}", hub.show("signing")))
                .args(["commit", "-qS", "--allow-empty", "-m", "signed"])
                .env("GIT_COMMITTER_DATE", format!("@{second} +0000")));
            ok(&mut hub.git("dev-a", &["rev-parse", "HEAD"])).trim().to_owned()
        };
        let verify = |hub: &Hub, sha: &str| {
            let mut git = hub.git("dev-a", &["-c", &format!("gpg.ssh.allowedSignersFile={allowed}"), "-c"]);
            git.args([&format!("gpg.ssh.revocationFile={revoked}"), "verify-commit", sha]);
            git.env("TZ", "Pacific/Honolulu");
            git
        };
        let added = key["added_at"].as_i64().unwrap() / 1000;
        let too_early = commit(&hub, added - 1);
        let valid = commit(&hub, added);
        assert!(!run(&mut verify(&hub, &too_early)).status.success());
        ok(&mut verify(&hub, &valid));

        let credential = std::fs::read_to_string(hub.path("dev-a.key")).unwrap();
        let blocked = json!([{ "key": credential, "revoked_at": 1_800_000_000 }]);
        std::fs::write(hub.path("revoked.json"), blocked.to_string()).unwrap();
        let denied = ureq::post(format!("{}/api/keys/remove", hub.url))
            .header("authorization", format!("Bearer {token}"))
            .send_json(json!({"fingerprint": fingerprint}));
        assert!(matches!(denied, Err(ureq::Error::StatusCode(401))));
        ok(&mut verify(&hub, &valid));
        hub.issue(
            "admin",
            &["ants.notes.*.admin"],
            &["ants-admin", "ants-device:01a2418d-0da0-7363-b054-76274acb2741"],
        );
        let next_second = Duration::from_secs(u64::try_from(added + 1).unwrap());
        std::thread::sleep(next_second.saturating_sub(UNIX_EPOCH.elapsed().unwrap()));
        let retired = hub.key("admin", &["remove", fingerprint]);
        assert_eq!(hub.key("admin", &["remove", fingerprint]), retired);
        assert_eq!(retired["revoked"], 0);
        let too_late = commit(&hub, retired["removed_at"].as_i64().unwrap() / 1000 + 1);
        ok(&mut verify(&hub, &valid));
        assert!(!run(&mut verify(&hub, &too_late)).status.success());
        refused(&mut hub.anthub("dev-b", &["key", "add", &public]), "registered to dev-a");

        let stale = std::fs::read(&allowed).unwrap();
        let leaked = hub.key("admin", &["revoke", fingerprint]);
        assert_eq!(leaked["removed_at"], retired["removed_at"]);
        assert_eq!(leaked["revoked"], 1);
        assert_eq!(hub.key("admin", &["revoke", fingerprint]), leaked);
        assert_eq!(std::fs::read_to_string(&allowed).unwrap(), server_signer);
        std::fs::write(&allowed, stale).unwrap();
        assert!(!run(&mut verify(&hub, &valid)).status.success());
        assert_eq!(std::fs::read_to_string(&revoked).unwrap(), format!("{}\n", key["key"].as_str().unwrap()));
        hub.stop();
        std::fs::write(&allowed, "stale").unwrap();
        std::fs::remove_file(&revoked).unwrap();
        hub.serve();
        assert_eq!(hub.server_key(), server_key);
        assert_eq!(std::fs::read_to_string(&allowed).unwrap(), server_signer);
        assert_eq!(std::fs::read_to_string(&revoked).unwrap(), format!("{}\n", key["key"].as_str().unwrap()));
        assert_eq!(hub.key("dev-b", &["list"]), json!([leaked]));
    });
}

#[test]
fn a_partial_trust_file_update_keeps_revocation_effective_and_can_be_retried() {
    let hub = Hub::start(None);
    let public = hub.make_signing_key("signing");
    let key = hub.key("dev-a", &["add", &public]);
    let fingerprint = key["fingerprint"].as_str().unwrap();
    let allowed = hub.path("data/allowed_signers");
    std::fs::remove_file(&allowed).unwrap();
    std::fs::create_dir(&allowed).unwrap();
    refused(&mut hub.anthub("dev-a", &["key", "revoke", fingerprint]), "the server failed");
    assert_eq!(hub.key("dev-b", &["list"])[0]["revoked"], 1);
    let revoked = hub.path("data/revoked_signers");
    assert_eq!(std::fs::read_to_string(&revoked).unwrap(), format!("{}\n", key["key"].as_str().unwrap()));
    std::fs::remove_dir(&allowed).unwrap();
    assert_eq!(hub.key("dev-a", &["revoke", fingerprint])["revoked"], 1);
    assert_eq!(std::fs::read_to_string(&allowed).unwrap(), format!("anthub namespaces=\"git\" {}", hub.server_key()));
}

#[test]
fn pull_details_show_current_signature_trust() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        let public = hub.make_signing_key("signing");
        ok(&mut hub.git("dev-a", &["switch", "-qc", "topic"]));
        let unsigned = hub.commit("dev-a", "topic", "unsigned change");
        // Let the signature fall in the key's validity window even though registration happens after the push.
        let second = UNIX_EPOCH.elapsed().unwrap().as_secs() + 3600;
        ok(hub
            .git("dev-a", &["-c", "gpg.format=ssh", "-c"])
            .arg(format!("user.signingkey={}", hub.show("signing")))
            .args(["commit", "-qS", "--allow-empty", "-m", "signed change"])
            .env("GIT_COMMITTER_DATE", format!("@{second} +0000")));
        let signed = ok(&mut hub.git("dev-a", &["rev-parse", "HEAD"])).trim().to_owned();
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "topic"]));
        hub.pr("dev-a", &["create", "--title", "topic"]);
        let token = hub.token("dev-b");
        let details = || {
            ureq::get(format!("{}/api/repos/app/pulls/1", hub.url))
                .header("authorization", format!("Bearer {token}"))
                .call()
        };
        let first: Value = details().unwrap().body_mut().read_json().unwrap();
        assert_eq!(first["head_sha"], signed);
        assert_eq!(first["commits"].as_array().unwrap().len(), 2);
        assert_eq!(first["commits"][0]["sha"], signed);
        assert_eq!(first["commits"][0]["signature"]["state"], "unverified");
        assert!(first["commits"][0]["signature"]["signer"].is_null());
        assert_eq!(
            first["commits"][1],
            json!({"sha": unsigned, "subject": "unsigned change", "author": "dev-a",
                   "signature": {"state": "unsigned", "signer": null, "fingerprint": null}})
        );
        let show = || ok(&mut hub.anthub("dev-b", &["-R", "app", "pr", "show", "1"]));
        assert!(show().contains("signed change (unverified)"));

        let key = hub.key("dev-b", &["add", &public]);
        let fingerprint = key["fingerprint"].as_str().unwrap();
        let verified = hub.pr("dev-b", &["show", "1"]);
        assert_eq!(
            verified["commits"][0],
            json!({"sha": signed, "subject": "signed change", "author": "dev-a",
                   "signature": {"state": "verified", "signer": "dev-b", "fingerprint": fingerprint}})
        );
        let text = show();
        assert!(text.contains(&format!("{} signed change (verified by dev-b)", &signed[..7])));
        assert!(text.contains(&format!("{} unsigned change (unsigned)", &unsigned[..7])));

        let allowed = hub.path("data/allowed_signers");
        let stale = std::fs::read(&allowed).unwrap();
        hub.key("dev-b", &["revoke", fingerprint]);
        std::fs::write(&allowed, stale).unwrap();
        let revoked = hub.pr("dev-b", &["show", "1"]);
        assert_eq!(revoked["commits"][0]["signature"]["state"], "unverified");
        assert!(revoked["commits"][0]["signature"]["signer"].is_null());

        let revoked_file = hub.path("data/revoked_signers");
        let saved = std::fs::read(&revoked_file).unwrap();
        std::fs::remove_file(&revoked_file).unwrap();
        assert!(matches!(details(), Err(ureq::Error::StatusCode(500))));
        hub.pr("dev-b", &["approve", "1", "--commit", &signed]);
        assert_eq!(hub.pr("dev-b", &["merge", "1"])["state"], "merged");
        std::fs::write(revoked_file, saved).unwrap();
        assert_eq!(hub.pr("dev-b", &["show", "1"])["commits"], revoked["commits"]);
    });
}

#[test]
fn a_signed_repo_checks_every_pull_commit_before_arming() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        let created: Value =
            serde_json::from_str(&ok(&mut hub.anthub("alice", &["--json", "repo", "create", "strict", "--signed"])))
                .unwrap();
        assert_eq!(created["signed"], 1);
        refused(&mut hub.anthub("dev-b", &["repo", "edit", "app", "--signed"]), "only alice and admins");
        ok(&mut hub.anthub("alice", &["repo", "edit", "app", "--signed"]));
        let main = hub.bare(&["rev-parse", "main"]);
        let public = hub.make_signing_key("signing");
        hub.key("dev-b", &["add", &public]);
        ok(&mut hub.git("dev-a", &["switch", "-qc", "topic"]));
        let unsigned = hub.commit("dev-a", "topic", "unsigned parent");
        hub.commit("dev-a", "tip", "signed tip");
        let signed = hub.sign_head("dev-a", "signing");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "topic"]));

        let reason = format!("commit {} is unsigned", &unsigned[..7]);
        let opened = hub.pr("dev-a", &["create", "--title", "topic"]);
        assert_eq!(opened["blockers"], json!(["0 of 1 approvals", reason]));
        hub.pr("dev-b", &["approve", "1", "--commit", &signed]);
        let view = hub.pr("dev-b", &["show", "1"]);
        assert_eq!(view["commits"][0]["signature"]["state"], "verified");
        assert_eq!(view["blockers"], json!([reason]));
        refused(&mut hub.anthub("dev-b", &["-R", "app", "pr", "merge", "1", "--squash"]), &reason);
        assert_eq!(hub.pr("dev-b", &["show", "1"])["armed"], "");
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);

        ok(&mut hub.anthub("alice", &["repo", "edit", "app", "--no-signed"]));
        assert_eq!(hub.pr("dev-b", &["merge", "1", "--squash"])["state"], "merged");
    });
}

#[test]
fn the_queue_rechecks_signature_trust_before_landing() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        hub.rules(&["--signed", "--queue-depth", "2"]);
        let main = hub.bare(&["rev-parse", "main"]);
        let public = hub.make_signing_key("signing");
        let key = hub.key("dev-b", &["add", &public]);
        ok(&mut hub.git("dev-a", &["switch", "-qc", "topic"]));
        hub.commit("dev-a", ".anthub/ci.toml", "[check.test]\nrun = 'true'\n");
        let signed = hub.sign_head("dev-a", "signing");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "topic"]));
        hub.pr("dev-a", &["create", "--title", "topic"]);
        hub.pr("dev-b", &["approve", "1", "--commit", &signed]);

        let revoked_file = hub.path("data/revoked_signers");
        std::fs::remove_file(&revoked_file).unwrap();
        refused(&mut hub.anthub("dev-b", &["-R", "app", "pr", "merge", "1"]), "the server failed");
        std::fs::write(revoked_file, "").unwrap();
        let armed = hub.pr("dev-b", &["merge", "1"]);
        assert_eq!(armed["armed"], "merge");
        assert_eq!(armed["queue"]["number"], 1);

        let fresh = hub.make_signing_key("fresh");
        hub.key("dev-b", &["add", &fresh]);
        ok(&mut hub.git("dev-a", &["switch", "-qc", "other", "origin/main"]));
        hub.commit("dev-a", "other", "other");
        let other = hub.sign_head("dev-a", "fresh");
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", "other"]));
        hub.pr("dev-a", &["create", "--title", "other"]);
        hub.pr("dev-b", &["approve", "2", "--commit", &other]);
        let tail = hub.pr("dev-b", &["merge", "2"]);
        assert_eq!(tail["queue"]["position"], 2);
        let runner = hub.token("ci");
        let job = hub.claim(&runner);
        assert_eq!(job["check"], "test");
        assert_eq!(job["sha"], tail["queue"]["sha"], "the passing check is for the speculative tail");

        hub.key("dev-b", &["revoke", key["fingerprint"].as_str().unwrap()]);
        hub.finish(&runner, &job, true);
        let blocked = hub.pr("dev-b", &["show", "1"]);
        assert_eq!(blocked["blockers"], json!([format!("commit {} is unverified", &signed[..7])]));
        assert_eq!(blocked["state"], "open");
        assert_eq!(blocked["armed"], "");
        assert_eq!(hub.pr("dev-b", &["show", "2"])["state"], "merged");
        assert_eq!(hub.queue(), json!([]));
        assert_eq!(hub.bare(&["rev-parse", "main^1"]), main, "the revoked entry did not land");
        assert_eq!(hub.bare(&["rev-parse", "main^2"]), other);
    });
}

#[test]
fn git_http_advertises_all_branches_alongside_internal_refs() {
    let hub = Hub::with_repo(None);
    let main = ok(&mut hub.git("dev-a", &["rev-parse", "HEAD"]));
    let main = main.trim();
    ok(&mut hub.git("dev-a", &["switch", "-qc", "topic"]));
    hub.commit("dev-a", "topic", "first topic commit");
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "topic"]));
    hub.bare(&["update-ref", "refs/anthub/trial/1", main]);

    let topic = hub.commit("dev-a", "topic", "second topic commit");
    ok(&mut hub.git("dev-a", &["push", "-q", "origin", "topic"]));
    let advertised = ok(&mut hub.git("dev-b", &["ls-remote", "--refs", "--sort=refname", "origin"]));
    assert_eq!(advertised, format!("{main}\trefs/heads/main\n{topic}\trefs/heads/topic\n"));
    ok(&mut hub.git("dev-b", &["fetch", "-q", "origin"]));
    assert_eq!(ok(&mut hub.git("dev-b", &["rev-parse", "origin/topic"])).trim(), topic);

    assert_eq!(hub.bare(&["rev-parse", "--show-ref-format"]), "files");
}

#[test]
fn an_archived_repository_remains_readable_without_advancing_pulls_or_checks() {
    on_each_database(|database| {
        let mut hub = Hub::with_repo(database);
        let pull = hub.branch("dev-a", "topic", ".anthub/ci.toml", "[check.verify]\nshards = 2\nrun = 'true'\n");
        assert_eq!(pull["ci"], "queued");
        let job = hub.claim(&hub.token("ci"));
        assert_eq!(job["repo"], "app");
        let main = hub.bare(&["rev-parse", "main"]);
        hub.stop();
        let config = hub.path("hub.toml");
        let text =
            std::fs::read_to_string(&config).unwrap().replace("[[notify]]", "archived = [\"app\"]\n\n[[notify]]");
        std::fs::write(config, text).unwrap();
        hub.serve();

        ok(&mut hub.git("dev-b", &["fetch", "origin"]));
        let frozen = hub.pr("dev-a", &["show", "1"]);
        assert_eq!(frozen["head_sha"], pull["head_sha"]);
        assert_eq!(frozen["blockers"], json!(["app is archived read-only"]));
        let mut write = hub.anthub("dev-a", &["-R", "app", "pr", "comment", "1", "a comment"]);
        refused(&mut write, "app is archived read-only");
        refused(&mut hub.ci(&["rerun", "1"]), "app is archived read-only");
        refused(&mut hub.git("dev-a", &["push", "origin", "HEAD:other"]), "403");

        let token = hub.token("ci");
        assert!(hub.claim(&token).is_null(), "the second, queued job stays unclaimed");
        let finish = hub.report(
            &token,
            job["id"].as_str().unwrap(),
            json!({"claim": job["claim"], "success": true, "log": "", "summary": ""}),
        );
        assert_eq!(finish, json!({"cancel": true}));
        assert_eq!(hub.pr("dev-a", &["show", "1"])["ci"], "running", "the recorded state stays frozen");
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);
        ok(&mut hub.anthub("alice", &["repo", "create", "live"]));
    });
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
        assert_eq!(pull["blockers"], json!(["0 of 1 approvals"]));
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
        assert_eq!(blocked["blockers"], json!(["dev-b asks for changes", "0 of 1 approvals"]));
        assert!(hub.next_heard()["text"].as_str().unwrap().contains("name it better"));
        hub.pr("dev-b", &["approve", "1", "--commit", &second]);
        hub.next_heard();

        let runner = |who: &str| hub.anthub(who, &["runner", "--once", "--label", "light", "--label", "arm"]);
        refused(&mut runner("dev-a"), "not among the server's runners");
        ok(&mut hub.anthub("ci", &["runner", "--once"]));
        assert_eq!(hub.pr("dev-a", &["show", "1"])["ci"], "queued");
        ok(&mut runner("ci"));
        let showing = hub.pr("dev-a", &["show", "1"]);
        assert_eq!(showing["ci"], "running");
        assert_eq!(showing["checks"][0]["jobs"][0]["state"], "success");
        assert_eq!(showing["checks"][0]["jobs"][1]["state"], "queued");
        ok(&mut runner("ci"));
        assert_eq!(hub.next_heard()["kind"], "ready");
        let log =
            |shard: &str| hub.anthub("dev-a", &["-R", "app", "ci", "log", "1", "--check", "verify", "--shard", shard]);
        assert_eq!(ok(&mut log("1")), "1/2: two\n");
        assert_eq!(ok(&mut log("2")), "2/2: two\n");
        let local = &["ci", "run", "verify", "--shard", "2/2"];
        assert_eq!(ok(&mut hub.command(BIN, "dev-a", &hub.path("dev-a"), local)), "2/2: two\n");

        let merged = hub.pr("dev-b", &["merge", "1", "--squash"]);
        assert_eq!((&merged["state"], &merged["blockers"]), (&json!("merged"), &json!([])));
        hub.assert_server_signed(merged["merge_sha"].as_str().unwrap());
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
    let armed = hub.pr("dev-b", &["merge", "1"]);
    assert_eq!(armed["blockers"], json!(["required trial check ci.toml failed"]));
    assert_eq!(armed["armed"], "merge");
    assert_eq!(armed["queue"], Value::Null);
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
        let armed = hub.pr("dev-a", &["merge", "3"]);
        assert_eq!(armed["queue"]["base"], moved, "the queue tests current main without rerunning the trial");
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

const TRAIN_CI: &str = "[check.test]\nrun = 'true'\n[check.optional]\nrunner = 'other'\nrun = 'true'\n";

fn train(hub: &Hub, count: usize) -> Value {
    hub.rules(&["--approvals", "0", "--require", "test", "--queue-depth", &count.to_string()]);
    for (i, name) in ["a", "b", "c"].into_iter().take(count).enumerate() {
        let branch = format!("train-{name}");
        ok(&mut hub.git("dev-a", &["switch", "-qc", &branch, "origin/main"]));
        hub.commit("dev-a", ".anthub/ci.toml", TRAIN_CI);
        hub.commit("dev-a", name, name);
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", &branch]));
        hub.pr("dev-a", &["create", "--title", &branch]);
        hub.pr("dev-a", &["merge", &(i + 1).to_string(), "--squash"]);
    }
    hub.queue()
}

#[test]
fn a_plain_merge_signs_the_merge_commit_not_the_trial() {
    let hub = Hub::with_repo(None);
    hub.rules(&["--approvals", "0"]);
    let main = hub.bare(&["rev-parse", "main"]);
    let pull = hub.branch("dev-a", "topic", "topic", "topic");
    let head = pull["head_sha"].as_str().unwrap();
    let trial = pull["trial_sha"].as_str().unwrap();
    assert_eq!(hub.bare(&["log", "-1", "--format=%G?", trial]), "N");
    let key = hub.path("data/signing_key");
    let offline = hub.path("data/signing_key.offline");
    std::fs::rename(&key, &offline).unwrap();
    refused(&mut hub.anthub("dev-a", &["-R", "app", "pr", "merge", "1"]), "the server failed");
    assert_eq!(hub.bare(&["rev-parse", "main"]), main);
    std::fs::rename(offline, key).unwrap();
    let merged = hub.pr("dev-a", &["merge", "1"]);
    let sha = merged["merge_sha"].as_str().unwrap();
    assert_eq!(hub.bare(&["show", "-s", "--format=%P", sha]), format!("{main} {head}"));
    hub.assert_server_signed(sha);
}

#[test]
fn the_deepest_pass_lands_the_whole_tested_train() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        let main = hub.bare(&["rev-parse", "main"]);
        let entries = train(&hub, 3);
        assert_eq!(entries[0]["base"], main);
        assert_eq!(entries[1]["base"], entries[0]["sha"]);
        assert_eq!(entries[2]["base"], entries[1]["sha"]);
        assert_eq!(entries[2]["checks"].as_array().unwrap().len(), 1);
        assert_eq!(entries[2]["checks"][0]["name"], "test");
        assert_eq!(hub.pr("dev-a", &["show", "3"])["checks"].as_array().unwrap().len(), 2);
        let token = hub.token("ci");
        let optional = hub.report(&token, "claim", json!({"labels": ["other"]}));
        assert_eq!(optional["check"], "optional");
        hub.finish(&token, &optional, false);
        let deepest = hub.claim(&token);
        assert_eq!(deepest["sha"], entries[2]["sha"]);
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);
        hub.finish(&token, &deepest, true);
        assert_eq!(hub.bare(&["rev-parse", "main"]), entries[2]["sha"]);
        for (i, entry) in entries.as_array().unwrap().iter().enumerate() {
            let pull = hub.pr("dev-a", &["show", &(i + 1).to_string()]);
            assert_eq!(pull["state"], "merged");
            assert_eq!(pull["merge_sha"], entry["sha"]);
            hub.assert_server_signed(entry["sha"].as_str().unwrap());
            assert!(hub.bare(&["show-ref", "--heads"]).lines().all(|line| line.ends_with("refs/heads/main")));
        }
        assert_eq!(hub.queue(), json!([]));
        assert_eq!(hub.claim(&token), Value::Null, "shallower jobs are no longer wanted");
    });
}

#[test]
fn upgrade_rebuilds_unsigned_candidates_before_landing() {
    on_each_database(|database| {
        let mut hub = Hub::with_repo(database.clone());
        let entries = train(&hub, 2);
        let main = hub.bare(&["rev-parse", "main"]);
        hub.stop();
        let mut base = main.clone();
        let legacy: Vec<_> = entries
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                let tree = hub.bare(&["show", "-s", "--format=%T", entry["sha"].as_str().unwrap()]);
                let sha = hub.bare(&[
                    "-c",
                    "user.name=anthub",
                    "-c",
                    "user.email=anthub@anthub.invalid",
                    "commit-tree",
                    "--no-gpg-sign",
                    &tree,
                    "-p",
                    &base,
                    "-m",
                    "old unsigned candidate",
                ]);
                (std::mem::replace(&mut base, sha.clone()), sha)
            })
            .collect();
        let database = database.unwrap_or_else(|| format!("sqlite:{}", hub.show("data/anthub.db")));
        sqlx::any::install_default_drivers();
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let db = sqlx::AnyPool::connect(&database).await.unwrap();
            let mut tx = db.begin().await.unwrap();
            for (i, ((base, sha), entry)) in legacy.iter().zip(entries.as_array().unwrap()).enumerate() {
                let id: String = sqlx::query_scalar("SELECT id FROM queue WHERE sha = $1")
                    .bind(entry["sha"].as_str().unwrap())
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                let state = if i == 0 { "landing" } else { "built" };
                sqlx::query("UPDATE queue SET base = $1, sha = $2, state = $3 WHERE id = $4")
                    .bind(base)
                    .bind(sha)
                    .bind(state)
                    .bind(&id)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                hub.bare(&["update-ref", &format!("refs/anthub/gate/{id}"), sha]);
            }
            sqlx::query("UPDATE pulls SET merge_sha = $1 WHERE number = 1")
                .bind(&legacy[0].1)
                .execute(&mut *tx)
                .await
                .unwrap();
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 3").execute(&mut *tx).await.unwrap();
            tx.commit().await.unwrap();
            db.close().await;
        });

        hub.serve();
        let rebuilt = hub.queue();
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);
        assert_eq!(rebuilt[1]["base"], rebuilt[0]["sha"]);
        for (entry, (_, old)) in rebuilt.as_array().unwrap().iter().zip(&legacy) {
            let sha = entry["sha"].as_str().unwrap();
            assert_ne!(sha, old);
            hub.assert_server_signed(sha);
        }
        let token = hub.token("ci");
        hub.finish(&token, &hub.claim(&token), true);
        assert_eq!(hub.bare(&["rev-parse", "main"]), rebuilt[1]["sha"]);
        assert_eq!(hub.pr("dev-a", &["show", "1"])["merge_sha"], rebuilt[0]["sha"]);
    });
}

#[test]
fn a_failed_train_bisects_until_the_predecessor_passes() {
    for b_passes in [true, false] {
        let hub = Hub::with_repo(None);
        let main = hub.bare(&["rev-parse", "main"]);
        let entries = train(&hub, 3);
        let token = hub.token("ci");
        let c = hub.claim(&token);
        assert_eq!(c["sha"], entries[2]["sha"]);
        hub.finish(&token, &c, false);
        assert_eq!(hub.queue()[2]["checks"][0]["state"], "failure", "C cannot yet be blamed");
        assert_eq!(ok(&mut hub.ci(&["log", "3", "--check", "test"])), "check failed\n");
        let b = hub.claim(&token);
        assert_eq!(b["sha"], entries[1]["sha"], "B is the first probe");
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);
        hub.finish(&token, &b, b_passes);
        let blamed = if b_passes {
            assert_eq!(hub.bare(&["rev-parse", "main"]), entries[1]["sha"]);
            assert_eq!(hub.pr("dev-a", &["show", "2"])["state"], "merged");
            assert_eq!(hub.queue(), json!([]));
            "3"
        } else {
            assert_eq!(hub.bare(&["rev-parse", "main"]), main);
            let a = hub.claim(&token);
            assert_eq!(a["pull"], 1, "A is the second probe");
            let tree = |sha: &Value| hub.bare(&["rev-parse", &format!("{}^{{tree}}", sha.as_str().unwrap())]);
            assert_eq!(tree(&a["sha"]), tree(&entries[0]["sha"]), "A reuses the equivalent trial");
            hub.finish(&token, &a, true);
            assert_eq!(hub.bare(&["rev-parse", "main"]), entries[0]["sha"]);
            let rebuilt = hub.queue();
            assert_eq!(rebuilt.as_array().unwrap().len(), 1);
            assert_eq!(rebuilt[0]["number"], 3);
            assert_eq!(rebuilt[0]["base"], entries[0]["sha"]);
            assert_ne!(rebuilt[0]["sha"], entries[2]["sha"]);
            let new_c = hub.claim(&token);
            assert_eq!(new_c["sha"], rebuilt[0]["sha"]);
            hub.finish(&token, &new_c, true);
            assert_eq!(hub.bare(&["rev-parse", "main"]), rebuilt[0]["sha"]);
            "2"
        };
        let pull = hub.pr("dev-a", &["show", blamed]);
        assert_eq!(pull["state"], "open");
        assert_eq!(pull["armed"], "squash");
        assert_eq!(pull["blockers"], json!(["required queue check test failed"]));
        let failed = hub.heard_kind("queue-left");
        let text = failed["text"].as_str().unwrap();
        assert!(text.contains(&format!("app#{blamed} ")));
        assert!(text.contains("anthub ci run test --shard 1/1") && text.contains("candidate broken"));
        if b_passes {
            ok(&mut hub.ci(&["rerun", blamed, "--check", "test"]));
            assert_eq!(hub.queue()[0]["number"], 3);
            let retry = hub.claim(&token);
            assert_eq!(retry["id"], c["id"], "rerun forgets the failed result of the same tree");
            hub.finish(&token, &retry, true);
            assert_eq!(hub.pr("dev-a", &["show", blamed])["state"], "merged");
        }
    }
}

#[test]
fn groups_need_distinct_approvers_and_a_required_check_cannot_be_removed() {
    let hub = Hub::with_repo(None);
    hub.rules(&["--approvals", "2", "--approvers", "dev-*", "--approvers", "dev-b|ci", "--require", "test"]);
    let pull = hub.branch("dev-a", "fix", ".anthub/ci.toml", TRAIN_CI);
    let head = pull["head_sha"].as_str().unwrap();
    hub.pr("dev-a", &["merge", "1"]);
    let one = hub.pr("dev-b", &["approve", "1", "--commit", head]);
    assert_eq!(one["blockers"], json!(["1 of 2 approvals", "needs approval from dev-b|ci"]));
    // The actual last pusher does not count, even when a group matches.
    ok(&mut hub.git("dev-b", &["fetch", "-q", "origin", "fix"]));
    ok(&mut hub.git("dev-b", &["switch", "-qc", "fix", "origin/fix"]));
    let head = hub.commit("dev-b", "extra", "extra");
    ok(&mut hub.git("dev-b", &["push", "-q", "origin", "fix"]));
    let excluded = hub.pr("dev-b", &["approve", "1", "--commit", &head]);
    assert_eq!(excluded["blockers"][0], "0 of 2 approvals");
    hub.rules(&["--approvers", "*", "--approvers", "alice"]);
    ok(&mut hub.anthub("ci", &["clone", "app", "ci"]));
    hub.pr("alice", &["approve", "1", "--commit", &head]);
    let matched = hub.pr("ci", &["approve", "1", "--commit", &head]);
    assert_eq!(matched["blockers"], json!([]), "alice must be reassigned from * to alice");
    assert_eq!(matched["queue"]["position"], 1);

    let main = hub.bare(&["rev-parse", "main"]);
    let token = hub.token("ci");
    let job = hub.claim(&token);
    hub.commit("dev-b", ".anthub/ci.toml", "[check.test]\nwhen = 'main'\nrun = 'true'\n");
    ok(&mut hub.git("dev-b", &["push", "-q", "origin", "fix"]));
    let changed = hub.pr("dev-a", &["show", "1"]);
    assert_eq!(changed["armed"], "merge");
    assert_eq!(changed["queue"], Value::Null);
    assert!(changed["blockers"].as_array().unwrap().contains(&json!("missing required pull check test")));
    assert_eq!(hub.bare(&["rev-parse", "main"]), main);
    let id = job["id"].as_str().unwrap();
    assert_eq!(
        hub.report(&token, &format!("{id}/beat"), json!({"claim": job["claim"], "log": ""})),
        json!({"cancel": true})
    );
    assert_eq!(hub.pr("dev-a", &["merge", "1", "--cancel"])["armed"], "");
}

#[test]
fn push_slots_reject_excess_uploads_and_recover_after_disconnect() {
    let hub = Hub::with_repo(None);
    let pull = hub.branch("dev-a", "fix", "fix.txt", "keep this branch");
    let head = pull["head_sha"].as_str().unwrap();
    let token = hub.token("dev-b");
    let host = hub.url.trim_start_matches("http://");
    let deletion = format!("{head} {} refs/heads/fix\0 report-status\n", "0".repeat(40));
    let commands = format!("{:04x}{deletion}0000", deletion.len() + 4);
    let length = commands.len() + 1;
    let timeout = Duration::from_secs(10);
    let start = |length| {
        let mut socket = TcpStream::connect(host).unwrap();
        socket.set_read_timeout(Some(timeout)).unwrap();
        socket.set_write_timeout(Some(timeout)).unwrap();
        write!(
            socket,
            "POST /app.git/git-receive-pack HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\n\
             Content-Type: application/x-git-receive-pack-request\r\nContent-Length: {length}\r\n\
             Expect: 100-continue\r\nConnection: close\r\n\r\n",
        )
        .unwrap();
        let mut status = String::new();
        BufReader::new(&socket).read_line(&mut status).unwrap();
        (socket, status)
    };
    let (_, status) = start((256 << 20) + 1);
    assert!(status.starts_with("HTTP/1.1 413 "), "{status}");
    let mut uploads: Vec<_> = (0..4)
        .map(|_| {
            let (mut socket, status) = start(length);
            assert!(status.starts_with("HTTP/1.1 100 "), "{status}");
            socket.write_all(commands.as_bytes()).unwrap();
            socket
        })
        .collect();
    let (_, status) = start(length);
    assert!(status.starts_with("HTTP/1.1 503 "), "{status}");
    drop(uploads.pop());
    let until = Instant::now() + timeout;
    loop {
        let (_, status) = start(length);
        if status.starts_with("HTTP/1.1 100 ") {
            break;
        }
        assert!(status.starts_with("HTTP/1.1 503 ") && Instant::now() < until, "{status}");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(hub.bare(&["rev-parse", "refs/heads/fix"]), head);
}

#[test]
fn a_push_upload_does_not_hold_the_queue_but_ref_updates_do() {
    on_each_database(|database| {
        let hub = Hub::with_repo(database);
        let main = hub.bare(&["rev-parse", "main"]);
        let [fix, other] = ["fix", "other"].map(|branch| {
            hub.branch("dev-a", branch, ".anthub/ci.toml", &format!("# {branch}\n[check.test]\nrun = 'true'\n"))
        });
        for pull in [&fix, &other] {
            let number = pull["number"].to_string();
            hub.pr("dev-b", &["approve", &number, "--commit", pull["head_sha"].as_str().unwrap()]);
            hub.pr("dev-a", &["merge", &number, "--squash"]);
        }
        let stale_job = hub.queue()[0]["checks"][0]["jobs"][0]["id"].clone();
        assert!(stale_job.is_string());
        let old = fix["head_sha"].as_str().unwrap();
        ok(&mut hub.git("dev-b", &["fetch", "-q", "origin", "fix"]));
        ok(&mut hub.git("dev-b", &["switch", "-qc", "fix", "origin/fix"]));
        // Send enough of a real pack to pass the socket buffers before leaving its last byte unsent.
        let mut bytes = vec![0; 8 << 20];
        SystemRandom::new().fill(&mut bytes).unwrap();
        std::fs::write(hub.path("dev-b/payload.bin"), bytes).unwrap();
        let new = hub.commit("dev-b", "extra", "new head");
        let mut pack = hub.git("dev-b", &["pack-objects", "--stdout", "--revs"]);
        let mut pack = pack.stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        writeln!(pack.stdin.take().unwrap(), "{new}\n^{old}").unwrap();
        let pack = pack.wait_with_output().unwrap();
        assert!(pack.status.success());

        let timeout = Duration::from_secs(10);
        let host = hub.url.trim_start_matches("http://");
        let pusher = hub.token("dev-b");
        let runner = hub.token("ci");
        let mut push = TcpStream::connect(host).unwrap();
        push.set_write_timeout(Some(timeout)).unwrap();
        push.set_read_timeout(Some(timeout)).unwrap();
        let first = format!("{old} {new} refs/heads/fix\0 report-status\n");
        let second = format!("{} {new} refs/heads/other\n", other["head_sha"].as_str().unwrap());
        let commands = format!("{:04x}{first}{:04x}{second}0000", first.len() + 4, second.len() + 4);
        let size = commands.len() + pack.stdout.len();
        write!(
            push,
            "POST /app.git/git-receive-pack HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {pusher}\r\n\
             Content-Type: application/x-git-receive-pack-request\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n\
             {commands}",
        )
        .unwrap();
        let (last, partial) = pack.stdout.split_last().unwrap();
        push.write_all(partial).unwrap();

        let agent: ureq::Agent = ureq::Agent::config_builder().timeout_global(Some(timeout)).build().into();
        let show = |number: &str| -> Value {
            agent
                .get(format!("{}/api/repos/app/pulls/{number}", hub.url))
                .header("authorization", format!("Bearer {pusher}"))
                .call()
                .unwrap()
                .body_mut()
                .read_json()
                .unwrap()
        };
        let report = |path: &str, body: Value| -> Value {
            agent
                .post(format!("{}/api/jobs/{path}", hub.url))
                .header("authorization", format!("Bearer {runner}"))
                .send_json(body)
                .unwrap()
                .body_mut()
                .read_json()
                .unwrap()
        };
        let job = report("claim", json!({"labels": []}));
        assert_eq!(job["id"], stale_job);
        assert_eq!(show("1")["head_sha"], old);

        // Pause Git after the ref changes but before anthub can record who pushed them.
        let hook = hub.path("data/repos/app.git/hooks/post-receive");
        std::fs::write(
            &hook,
            "#!/bin/sh\ntouch test-received\ni=0\nwhile test \"$i\" -lt 200; do\n\
             test ! -f test-release || exit 0\nsleep 0.05\ni=$((i + 1))\ndone\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700)).unwrap();
        push.write_all(&[*last]).unwrap();
        let until = Instant::now() + timeout;
        while !hub.path("data/repos/app.git/test-received").exists() {
            assert!(Instant::now() < until, "Git did not update the refs");
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(hub.bare(&["rev-parse", "fix"]), new);
        std::thread::scope(|scope| {
            let (send, got) = channel();
            let (report, job) = (&report, &job);
            scope.spawn(move || {
                let result = report(
                    job["id"].as_str().unwrap(),
                    json!({"claim": job["claim"], "success": true, "log": "", "summary": ""}),
                );
                send.send(result).unwrap();
            });
            let early = got.recv_timeout(Duration::from_millis(500));
            std::fs::write(hub.path("data/repos/app.git/test-release"), "").unwrap();
            assert_eq!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout), "landing ran before pusher attribution");
            assert_eq!(got.recv_timeout(timeout).unwrap(), json!({"cancel": true}));
        });
        let mut result = String::new();
        push.read_to_string(&mut result).unwrap();
        assert!(result.contains("ok refs/heads/fix") && result.contains("ok refs/heads/other"), "{result}");
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);
        for number in ["1", "2"] {
            let pull = show(number);
            assert_eq!(pull["head_sha"], new);
            assert_eq!(pull["pusher"], "dev-b");
            let excluded = hub.pr("dev-b", &["approve", number, "--commit", &new]);
            assert_eq!(excluded["state"], "open");
            assert_eq!(excluded["blockers"][0], "0 of 1 approvals");
        }
        let fresh = hub.claim(&runner);
        assert_eq!(fresh["id"], show("1")["checks"][0]["jobs"][0]["id"]);
        hub.finish(&runner, &fresh, true);
        assert_eq!(hub.bare(&["rev-parse", "main"]), main, "green CI cannot land an unapproved head");
        assert_eq!(hub.pr("alice", &["approve", "1", "--commit", &new])["state"], "merged");
        assert_eq!(hub.bare(&["show", "main:extra"]), "new head");
    });
}

#[test]
fn a_speculative_conflict_leaves_and_rejoins_when_its_predecessor_is_removed() {
    let hub = Hub::with_repo(None);
    hub.rules(&["--approvals", "0", "--queue-depth", "2"]);
    for (i, branch) in ["front", "back"].into_iter().enumerate() {
        ok(&mut hub.git("dev-a", &["switch", "-qc", branch, "origin/main"]));
        hub.commit("dev-a", ".anthub/ci.toml", "[check.test]\nrun = 'true'\n");
        hub.commit("dev-a", "README", branch);
        ok(&mut hub.git("dev-a", &["push", "-q", "origin", branch]));
        hub.pr("dev-a", &["create", "--title", branch]);
        hub.pr("dev-a", &["merge", &(i + 1).to_string()]);
    }
    let blocked = hub.pr("dev-a", &["show", "2"]);
    assert_eq!(blocked["armed"], "merge");
    assert_eq!(blocked["blockers"], json!(["conflicts with queue through #1"]));
    let left = hub.next_heard();
    assert_eq!(left["kind"], "queue-left");
    assert!(left["text"].as_str().unwrap().contains("conflicts with queue through #1: README"));
    hub.pr("dev-a", &["merge", "1", "--cancel"]);
    assert_eq!(hub.queue()[0]["number"], 2);
    assert_eq!(hub.queue()[0]["base"], hub.bare(&["rev-parse", "main"]));
}

#[test]
fn a_landing_recovers_on_both_sides_of_the_ref_move() {
    on_each_database(|database| {
        let mut hub = Hub::with_repo(database.clone());
        let main = hub.bare(&["rev-parse", "main"]);
        let entries = train(&hub, 2);
        let target = entries[1]["sha"].as_str().unwrap();
        let job = entries[1]["checks"][0]["jobs"][0]["id"].as_str().unwrap();
        let database = database.unwrap_or_else(|| format!("sqlite:{}", hub.show("data/anthub.db")));
        sqlx::any::install_default_drivers();
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let journal = |after_move: bool| {
            runtime.block_on(async {
                let connection = sqlx::AnyPool::connect(&database).await.unwrap();
                let mut tx = connection.begin().await.unwrap();
                sqlx::query("UPDATE pulls SET merge_sha = (SELECT sha FROM queue WHERE pull_id = pulls.id)")
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                sqlx::query("UPDATE queue SET state = 'landing'").execute(&mut *tx).await.unwrap();
                let check: String = sqlx::query_scalar("SELECT check_id FROM jobs WHERE id = $1")
                    .bind(job)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                sqlx::query("UPDATE jobs SET state = 'success', ended_at = 1 WHERE id = $1")
                    .bind(job)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                sqlx::query("UPDATE checks SET state = 'success', ended_at = 1 WHERE id = $1")
                    .bind(check)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                if !after_move {
                    // A verdict already in the store must be rechecked if the ref did not move.
                    sqlx::query(
                        "INSERT INTO comments (id, pull_id, author, body, path, line, verdict, sha, created_at) \
                         SELECT 'interrupted', id, 'dev-b', 'hold', '', 0, 'changes', head_sha, 0 FROM pulls WHERE number = 2",
                    )
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                }
                tx.commit().await.unwrap();
                connection.close().await;
            });
        };

        hub.stop();
        journal(false);
        hub.serve();
        assert_eq!(hub.pr("dev-a", &["show", "2"])["merge_sha"], "");
        assert_eq!(hub.bare(&["rev-parse", "main"]), main);
        assert_eq!(hub.queue().as_array().unwrap().len(), 1);

        // Restore the same journal and move the ref, then stop before any branch cleanup or finalization.
        hub.stop();
        runtime.block_on(async {
            let db = sqlx::AnyPool::connect(&database).await.unwrap();
            sqlx::query("DELETE FROM comments").execute(&db).await.unwrap();
            sqlx::query(
                "INSERT INTO queue (id, repo_id, pull_id, joined_at, state, sha, base) \
                 SELECT 'interrupted', repo_id, id, 9223372036854775807, 'landing', $1, $2 FROM pulls WHERE number = 2",
            )
            .bind(target)
            .bind(entries[1]["base"].as_str().unwrap())
            .execute(&db)
            .await
            .unwrap();
            db.close().await;
        });
        journal(true);
        hub.bare(&["update-ref", "refs/heads/main", target, &main]);
        hub.bare(&["update-ref", "-d", "refs/heads/train-a"]);
        hub.serve();
        for (i, entry) in entries.as_array().unwrap().iter().enumerate() {
            let number = (i + 1).to_string();
            let pull = hub.pr("dev-a", &["show", &number]);
            assert_eq!(pull["state"], "merged");
            assert_eq!(pull["merge_sha"], entry["sha"]);
        }
        assert_eq!(hub.queue(), json!([]));
        assert_eq!(hub.bare(&["show-ref", "--heads"]), format!("{target} refs/heads/main"));
        hub.stop();
        hub.serve();
        assert_eq!(hub.pr("dev-a", &["show", "1"])["state"], "merged");
        assert_eq!(hub.bare(&["rev-parse", "main"]), target);
    });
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
    assert!(hub.heard_kind("conflict")["text"].as_str().unwrap().contains("now conflicts with main: lib"));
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
        hub.rules(&["--approvals", "0", "--require", "test"]);
        hub.pr("dev-b", &["comment", "1", "naïve 'quotes'", "--path", "lib", "--line", "7"]);
        let next = hub.branch("dev-b", "next", ".anthub/ci.toml", "[check.test]\nrun = 'echo next'\n");
        assert_eq!(next["number"], 2);
        hub.pr("dev-b", &["merge", "2"]);
        let queue = hub.queue();
        let public = hub.make_signing_key("signing");
        let key = hub.key("dev-a", &["add", &public]);
        let before = hub.pr("dev-b", &["show", "1"]);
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
        assert_eq!(hub.queue(), queue);
        assert_eq!(hub.key("dev-a", &["list"]), json!([key]));
        assert_eq!(ok(&mut hub.anthub("dev-b", &["-R", "app", "ci", "log", "1"])), "kept\n");
        ok(&mut hub.anthub("ci", &["runner", "--once"]));
        assert_eq!(hub.bare(&["rev-parse", "main"]), queue[0]["sha"]);
        assert_eq!(hub.branch("dev-b", "later", "other", "later")["number"], 3);
    });
}
