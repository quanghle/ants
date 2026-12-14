//! Two colonies on one shared hub, each served by a daemon of its own: a NATS server whose operator belongs to its
//! host signs each colony's two accounts from the colony's host spec, and the colonies' same-named ants and built-in
//! messengers answer on their own bus only, the stored messages of the one invisible to the other.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;

use ants_test_support::{NatsServer, ants_command, have, wait_until};
use data_encoding::{BASE32_NOPAD, BASE64URL_NOPAD};
use nkeys::KeyPair;
use serde_json::{Value, json};

use super::{ANTS, Daemon, Fixture, POLL, WAIT, run};

/// The host of a shared cluster: the operator and system account its NATS server trusts, which sign the accounts of
/// the colonies from their host specs.
struct Host {
    operator: KeyPair,
    system: KeyPair,
    accounts: Vec<(String, String)>,
}

impl Host {
    fn new() -> Self {
        Self { operator: KeyPair::new_operator(), system: KeyPair::new_account(), accounts: Vec::new() }
    }

    /// A NATS v2 JWT for `subject`, signed by the operator.
    fn jwt(&self, subject: &str, name: &str, nats: &Value) -> String {
        let mut claims = json!({ "iss": self.operator.public_key(), "name": name, "sub": subject, "nats": nats });
        claims["iat"] = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs().into();
        let id = ring::digest::digest(&ring::digest::SHA512_256, &serde_json::to_vec(&claims).unwrap());
        claims["jti"] = BASE32_NOPAD.encode(id.as_ref()).into();
        let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
        let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(&serde_json::to_vec(&claims).unwrap()));
        let signature = self.operator.sign(signed.as_bytes()).unwrap();
        format!("{signed}.{}", BASE64URL_NOPAD.encode(&signature))
    }

    /// Sign the two accounts of the colony `spec` describes, as its host does: the exports and imports as given, the
    /// store account with JetStream and the bus account without.
    fn admit(&mut self, spec: &Value) {
        let limits = |storage: i64| {
            json!({
                "subs": -1, "data": -1, "payload": -1, "imports": -1, "exports": -1, "wildcards": true,
                "conn": -1, "leaf": -1,
                "mem_storage": storage, "disk_storage": storage, "streams": storage, "consumer": storage,
            })
        };
        let account = |key: &str, name: &str, limits: Value, grants: (&str, &Value)| {
            let nats = json!({
                "limits": limits,
                grants.0: grants.1,
                "default_permissions": { "pub": {}, "sub": {} },
                "type": "account",
                "version": 2,
            });
            (key.to_owned(), self.jwt(key, name, &nats))
        };
        let (bus, store) = (spec["bus_account"].as_str().unwrap(), spec["store_account"].as_str().unwrap());
        let store = account(store, "store", limits(-1), ("exports", &spec["store_exports"]));
        let bus = account(bus, "bus", limits(0), ("imports", &spec["bus_imports"]));
        self.accounts.extend([store, bus]);
    }

    /// The configuration of the shared cluster's server, for the files in `dir`.
    fn server_conf(&self, dir: &Path, spec: &Value) -> String {
        let settings = &spec["required_server_settings"];
        let operator = self.operator.public_key();
        let system = self.system.public_key();
        let operator_jwt =
            self.jwt(&operator, "host", &json!({ "system_account": system, "type": "operator", "version": 2 }));
        let system_nats = json!({
            "limits": { "conn": -1, "leaf": -1, "subs": -1, "data": -1, "payload": -1, "wildcards": true },
            "type": "account",
            "version": 2,
        });
        let mut preload = format!("  {system}: {}\n", self.jwt(&system, "SYS", &system_nats));
        for (key, jwt) in &self.accounts {
            writeln!(preload, "  {key}: {jwt}").unwrap();
        }
        let flags: String = settings["feature_flags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|flag| format!("  {}: true\n", flag.as_str().unwrap()))
            .collect();
        format!(
            "max_control_line: {}\njetstream {{ store_dir: {:?} }}\nfeature_flags {{\n{flags}}}\n\
             operator: {operator_jwt}\nsystem_account: {system}\nresolver: MEMORY\nresolver_preload: {{\n{preload}}}\n",
            settings["max_control_line"],
            dir.join("js"),
        )
    }
}

/// Removes the directories it holds when dropped, a failed assertion's unwinding included.
struct Removed(Vec<PathBuf>);

impl Drop for Removed {
    fn drop(&mut self) {
        for dir in &self.0 {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// One colony of the shared hub: its auth directory, holding the seeds of its two accounts, and the files of its
/// daemon.
struct Colony {
    name: &'static str,
    fixture: Fixture,
    auth: PathBuf,
    human: PathBuf,
}

impl Colony {
    /// `ants ARGS…` against the hub, as a user whose home is `home`.
    fn ants(&self, home: &Path, args: &[&str]) -> Command {
        let mut command = self.fixture.ants(args);
        command.env("HOME", home);
        command
    }

    /// Run `ants ARGS…` with the colony's human credentials: its output.
    fn as_human(&self, home: &Path, args: &[&str]) -> String {
        let creds = self.human.to_str().unwrap();
        let mut all = vec!["--creds", creds];
        all.extend_from_slice(args);
        let out = run(self.ants(home, &all));
        assert!(out.status.success(), "{}: ants {args:?}: {}", self.name, String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    /// What `who` answers to `text` in this colony.
    fn ask(&self, home: &Path, who: &str, text: &str) -> String {
        self.as_human(home, &["ask", "--wait", "--timeout", "50s", &format!("@{who}"), text])
    }

    /// The ants of the colony's listing, each with the machine its entry names, by name.
    fn listed(&self, home: &Path) -> Vec<(String, String)> {
        let mut listed: Vec<_> = self
            .as_human(home, &["colony", "--json"])
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter_map(|entry| Some((entry["ant"].as_str()?.to_owned(), entry["machine"].as_str()?.to_owned())))
            .collect();
        listed.sort();
        listed
    }

    /// How many messages of the colony hold `text`, as its human reads them.
    fn messages_with(&self, home: &Path, text: &str) -> usize {
        self.as_human(home, &["thread", "search", "--grep", text, "--json"]).lines().count()
    }
}

/// Issue the credentials of a colony in `auth`: its human, and `dev-a` and the built-in messenger for its daemon.
fn issue(auth: &Path, name: &str) {
    let dir = auth.to_str().unwrap();
    let run_ok = |args: &[&str]| {
        let out = run({
            let mut command = ants_command(ANTS);
            command.args(["auth"]).args(args).args(["--dir", dir]);
            command
        });
        assert!(out.status.success(), "{name}: ants auth {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    };
    run_ok(&["user", "human", "--human", "--out", auth.join("human.creds").to_str().unwrap()]);
    run_ok(&["user", "dev-a", "--out", auth.join("dev-a.creds").to_str().unwrap()]);
    run_ok(&["builtin", "messenger"]);
}

/// The daemon of `colony`, serving its file `config`.
fn daemon(colony: &Colony, home: &Path, config: &Path) -> Daemon {
    let mut command = colony.ants(home, &["daemon", "--config", config.to_str().unwrap()]);
    command.env("PATH", &colony.fixture.bin).env("RUST_LOG", "info");
    colony.fixture.spawn_daemon(&mut command, "daemon.log")
}

/// The ants and messengers of two colonies on one hub, answering each its own colony's messages from a daemon of its
/// own, the colonies' threads and listings apart, and the one's daemon going away leaving the other's serving.
#[expect(clippy::too_many_lines, reason = "one scenario: the host, the colonies, their daemons, then the checks")]
pub fn two_colonies_on_a_shared_hub_each_served_by_its_own_daemon() {
    if !have("nats-server") {
        return;
    }
    // Each colony's seeds stay in its directory; the host sees the public keys and exports its spec holds.
    let scratch = ants_test_support::scratch_dir("shared-hub");
    // Declared first, so it is dropped last: after the daemons and the server, which hold files in the directories.
    let mut removed = Removed(vec![scratch.clone()]);
    let mut host = Host::new();
    let mut specs = Vec::new();
    for name in ["alpha", "beta"] {
        let auth = scratch.join(name).join("auth");
        let init = run({
            let mut command = ants_command(ANTS);
            command.args(["auth", "init", "--shared", "--dir", auth.to_str().unwrap()]);
            command
        });
        assert!(init.status.success(), "{name}: ants auth init --shared: {}", String::from_utf8_lossy(&init.stderr));
        let spec = run({
            let mut command = ants_command(ANTS);
            command.args(["auth", "host-spec", "--dir", auth.to_str().unwrap()]);
            command
        });
        assert!(spec.status.success(), "{name}: ants auth host-spec: {}", String::from_utf8_lossy(&spec.stderr));
        let spec: Value = serde_json::from_slice(&spec.stdout).unwrap();
        host.admit(&spec);
        specs.push(spec);
    }
    assert_ne!(specs[0]["bus_account"], specs[1]["bus_account"], "the colonies share an account");
    assert_eq!(
        specs[0]["required_server_settings"], specs[1]["required_server_settings"],
        "the colonies ask the host for different server settings"
    );
    let Some(hub) = NatsServer::spawn_with(|dir| host.server_conf(dir, &specs[0])) else { return };

    let home = scratch.join("user");
    std::fs::create_dir_all(&home).unwrap();
    let fixtures: Vec<(&str, Fixture)> =
        ["alpha", "beta"].map(|name| (name, Fixture::new(&format!("shared-{name}"), &hub, "copilot"))).into();
    removed.0.extend(fixtures.iter().map(|(_, fixture)| fixture.dir.clone()));
    let colonies: Vec<Colony> = fixtures
        .into_iter()
        .map(|(name, fixture)| {
            let auth = scratch.join(name).join("auth");
            issue(&auth, name);
            Colony { name, fixture, human: auth.join("human.creds"), auth }
        })
        .collect();
    for colony in &colonies {
        let init = run(colony.ants(&home, &["--creds", colony.human.to_str().unwrap(), "init"]));
        assert!(init.status.success(), "{}: ants init: {}", colony.name, String::from_utf8_lossy(&init.stderr));
    }

    // Both colonies have a `dev-a` and a built-in messenger, and one user's machine serves both: its own files and
    // machine name for each.
    let workdir = scratch.join("work");
    std::fs::create_dir_all(&workdir).unwrap();
    let daemons: Vec<Daemon> = colonies
        .iter()
        .map(|colony| {
            let (name, auth) = (colony.name, &colony.auth);
            let config = scratch.join(format!("{name}.toml"));
            std::fs::write(
                &config,
                format!(
                    "nats = {:?}\nharness = \"copilot\"\nhuman = \"human\"\nsage = \"none\"\nprovider = \"none\"\n\
                     machine = \"m-{name}\"\nauth_dir = {:?}\nhomes = {:?}\n\n\
                     [[ant]]\nname = \"dev-a\"\nworkdir = {workdir:?}\ncreds = {:?}\n",
                    colony.fixture.url,
                    auth,
                    scratch.join(name).join("agents"),
                    auth.join("dev-a.creds"),
                ),
            )
            .unwrap();
            daemon(colony, &home, &config)
        })
        .collect();

    // Each colony's ants answer its human, from their own colony's tokens.
    let logs = || daemons.iter().map(Daemon::log).collect::<Vec<_>>().join("\n--\n");
    for colony in &colonies {
        for who in ["dev-a", "system-messenger"] {
            let token = format!("tok-{}-{who}", colony.name);
            let said = colony.ask(&home, who, &token);
            assert!(
                said.contains(&format!("{who}: stub:")) && said.contains(&token),
                "{}: {who}: {said}\n{}",
                colony.name,
                logs()
            );
        }
    }

    // What the one colony stored, the other's human does not read, and the listings name each its own machine.
    let [alpha, beta] = &colonies[..] else { unreachable!() };
    for (own, other) in [(alpha, beta), (beta, alpha)] {
        let token = format!("tok-{}-dev-a", own.name);
        assert!(own.messages_with(&home, &token) >= 2, "{} keeps its message and its answer", own.name);
        assert_eq!(other.messages_with(&home, &token), 0, "{} reads {}'s messages", other.name, own.name);
        let machine = format!("m-{}", own.name);
        let expected = [("dev-a".to_owned(), machine.clone()), ("system-messenger".to_owned(), machine)];
        assert_eq!(own.listed(&home), expected, "{} lists its own ants only", own.name);
    }

    // Each daemon keeps to its own homes, and the one going away leaves the other serving.
    for colony in &colonies {
        let homes = scratch.join(colony.name).join("agents");
        let mut kept: Vec<String> = std::fs::read_dir(&homes)
            .unwrap()
            .flatten()
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        kept.sort();
        assert_eq!(kept, ["dev-a", "system-messenger"], "{}'s homes", colony.name);
    }
    daemons[0].kill();
    let said = beta.ask(&home, "dev-a", "tok-beta-alone");
    assert!(said.contains("dev-a: stub: tok-beta-alone"), "{said}\n{}", daemons[1].log());
    wait_until(WAIT, POLL, || match alpha.listed(&home) {
        listed if listed.is_empty() => Ok(()),
        listed => Err(format!("alpha still lists {listed:?} after its daemon was killed")),
    });
    assert_eq!(beta.listed(&home).len(), 2, "beta's ants are listed meanwhile");
    assert!(daemons[1].running(), "{}", daemons[1].log());
}
