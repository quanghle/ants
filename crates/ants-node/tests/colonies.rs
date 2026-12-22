//! The `ants` binary with several colonies in `~/.ants/config.toml`: `ants colony add`, `list`, `use` and `remove` edit
//! the file and keep its comments, `--colony` and `ANTS_COLONY` pick a colony's auth directory and daemon config over
//! the default colony's, and a colony the file does not define is refused naming those it does.
//! The assistant grant test connects to a throwaway hub.

#![cfg_attr(
    target_os = "macos",
    allow(linker_messages, reason = "a test binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]

use std::path::{Path, PathBuf};
use std::process::Output;

use ants_test_support::{ants_command, scratch_dir};

const ANTS: &str = env!("CARGO_BIN_EXE_ants-node");

struct Home {
    dir: PathBuf,
}

impl Home {
    fn new(name: &str) -> Self {
        Self { dir: scratch_dir(name).canonicalize().unwrap() }
    }

    fn run(&self, args: &[&str]) -> Output {
        self.run_with(args, &[])
    }

    fn run_with(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let service = args.iter().any(|arg| {
            matches!(*arg, "init" | "auth" | "signer" | "enroll" | "bridge" | "webhook" | "serve" | "keeper" | "db")
        });
        let mut command = if service {
            let mut command = ants_command(std::env::current_exe().unwrap());
            command
                .args(["--exact", "service_command_proxy", "--nocapture"])
                .env("ANTS_NODE_SERVICE_ARGS", serde_json::to_string(args).unwrap());
            command
        } else {
            let mut command = ants_command(ANTS);
            command.args(args);
            command
        };
        command.env("HOME", &self.dir).env("USERPROFILE", &self.dir).envs(env.iter().copied());
        command.output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).unwrap()
    }

    fn config(&self) -> PathBuf {
        self.dir.join(".ants/config.toml")
    }

    /// A colony's keys in `dir/NAME/auth` and the credentials of `human` there, issued offline.
    fn keys(&self, name: &str, human: &str) -> (PathBuf, PathBuf) {
        let auth = self.dir.join(name).join("auth");
        let dir = auth.to_str().unwrap();
        self.ok(&["auth", "init", "--dir", dir]);
        self.ok(&["auth", "user", human, "--human", "--dir", dir]);
        (auth.clone(), auth.join(format!("{human}.creds")))
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn service_command_proxy() {
    if let Ok(args) = std::env::var("ANTS_NODE_SERVICE_ARGS") {
        let args = serde_json::from_str(&args).unwrap();
        if let Err(error) = ants_operator::service_args(args) {
            eprintln!("Error: {error:#}");
            std::process::exit(1);
        }
    }
}

fn text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap()
}

#[test]
fn colonies_are_added_listed_defaulted_and_removed_with_the_comments_kept() {
    let home = Home::new("colonies-cli");
    let (work_auth, work_creds) = home.keys("work", "alice");
    let (home_auth, home_creds) = home.keys("home", "bob");
    let [work_auth_s, work_creds_s, home_auth_s, home_creds_s] =
        [&work_auth, &work_creds, &home_auth, &home_creds].map(|p| p.to_str().unwrap().to_owned());
    std::fs::create_dir_all(home.config().parent().unwrap()).unwrap();
    let before = "# my ants\nnats = \"nats://127.0.0.1:4222\" # the leaf\n\n[cli]\n# always me\nhuman = \"alice\"\n";
    std::fs::write(home.config(), before).unwrap();

    assert!(home.ok(&["colony", "list"]).starts_with("no colonies defined"));
    home.ok(&[
        "colony",
        "add",
        "work",
        "--nats",
        "wss://hub.work.example/nats",
        "--creds",
        &work_creds_s,
        "--auth-dir",
        &work_auth_s,
    ]);
    home.ok(&[
        "colony",
        "add",
        "home",
        "--nats",
        "nats://127.0.0.1:1",
        "--creds",
        &home_creds_s,
        "--auth-dir",
        &home_auth_s,
        "--use",
    ]);
    let added = text(&home.config());
    assert!(added.starts_with(before.trim_end_matches('\n')) && added.contains("colony = \"home\""), "{added}");
    assert!(added.contains("# always me\nhuman = \"alice\""), "comments stay: {added}");

    let list = home.ok(&["colony", "list"]);
    assert!(list.contains("* home") && list.contains("  work") && list.contains("alice (human)"), "{list}");
    let json = home.ok(&["colony", "list", "--json"]);
    assert_eq!(json.lines().count(), 2, "{json}");
    assert!(home.ok(&["--colony", "work", "colony", "list"]).contains("* work"), "--colony marks its colony");

    let again = home.run(&["colony", "add", "work", "--nats", "nats://h:1", "--creds", &work_creds_s]);
    assert!(String::from_utf8_lossy(&again.stderr).contains("defined already"));
    let bad = home.run(&["colony", "use", "play"]);
    assert!(!bad.status.success() && String::from_utf8_lossy(&bad.stderr).contains("home, work"));

    home.ok(&["colony", "use", "work"]);
    assert!(home.ok(&["colony", "list"]).contains("* work"));
    home.ok(&["colony", "remove", "home"]);
    home.ok(&["colony", "remove", "work"]);
    assert_eq!(text(&home.config()), before, "the file is as it was");
    assert!(home_creds.exists() && work_creds.exists(), "the credentials stay");
}

#[test]
fn auth_and_doctor_take_the_auth_directory_and_config_of_the_colony_in_use() {
    let home = Home::new("colonies-auth");
    let (work_auth, work_creds) = home.keys("work", "alice");
    let (home_auth, home_creds) = home.keys("home", "bob");
    let daemon_config = home.dir.join("work/config.toml");
    let [work_auth_s, work_creds_s, home_auth_s, home_creds_s, daemon_config_s] =
        [&work_auth, &work_creds, &home_auth, &home_creds, &daemon_config].map(|p| p.to_str().unwrap().to_owned());
    home.ok(&[
        "colony",
        "add",
        "work",
        "--nats",
        "nats://127.0.0.1:1",
        "--creds",
        &work_creds_s,
        "--auth-dir",
        &work_auth_s,
        "--config",
        &daemon_config_s,
        "--use",
    ]);
    home.ok(&[
        "colony",
        "add",
        "home",
        "--nats",
        "nats://127.0.0.1:1",
        "--creds",
        &home_creds_s,
        "--auth-dir",
        &home_auth_s,
    ]);

    let issued = |env: &[(&str, &str)], args: &[&str]| {
        let out = home.run_with(args, env);
        assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8(out.stdout).unwrap()
    };
    let by_default = issued(&[], &["auth", "issued"]);
    assert!(by_default.contains("alice") && !by_default.contains("bob"), "the default colony's keys: {by_default}");
    let by_flag = issued(&[], &["--colony", "home", "auth", "issued"]);
    assert!(by_flag.contains("bob") && !by_flag.contains("alice"), "--colony: {by_flag}");
    let by_env = issued(&[("ANTS_COLONY", "home")], &["auth", "issued"]);
    assert!(by_env.contains("bob") && !by_env.contains("alice"), "ANTS_COLONY: {by_env}");
    let by_dir = issued(&[], &["--colony", "home", "auth", "issued", "--dir", &work_auth_s]);
    assert!(by_dir.contains("alice") && !by_dir.contains("bob"), "--dir over the colony's: {by_dir}");
    let by_env_dir = issued(&[("ANTS_AUTH_DIR", &work_auth_s)], &["--colony", "home", "auth", "issued"]);
    assert!(by_env_dir.contains("alice"), "ANTS_AUTH_DIR over the colony's: {by_env_dir}");

    let doctor = |args: &[&str]| {
        let mut all = vec!["--colony", "work", "doctor", "--no-harness"];
        all.extend_from_slice(args);
        let out = home.run(&all);
        String::from_utf8_lossy(&out.stdout).into_owned()
    };
    let report = doctor(&[]);
    assert!(report.contains(&format!("no config file at {daemon_config_s}")), "the colony's config: {report}");
    assert!(report.contains(&work_auth_s), "the colony's auth directory: {report}");
    let explicit = doctor(&["--config", "/nowhere/config.toml"]);
    assert!(explicit.contains("no config file at /nowhere/config.toml"), "--config over the colony's: {explicit}");

    let unknown = home.run(&["--colony", "play", "auth", "issued"]);
    let err = String::from_utf8_lossy(&unknown.stderr);
    assert!(!unknown.status.success() && err.contains("\"play\"") && err.contains("home, work"), "{err}");

    let daemon = home.run(&["daemon", "--colony", "work"]);
    let err = String::from_utf8_lossy(&daemon.stderr);
    assert!(!daemon.status.success() && err.contains("give --config FILE, not --colony"), "{err}");
}

#[test]
fn assistant_and_leaf_use_the_selected_daemon_config() {
    let home = Home::new("colonies-writes");
    let (auth, creds) = home.keys("work", "alice");
    let machine = home.dir.join(".config/ants/leaf.conf");
    let auth_dir = auth.to_str().unwrap();
    home.ok(&["auth", "leaf", "m1", "--human", "alice", "--dir", auth_dir]);
    home.ok(&["leaf", "config", "m1", "--uplink", "nats-leaf://localhost:7423", "--dir", auth_dir]);
    let args = ["leaf", "config", "m1", "--uplink", "nats-leaf://localhost:7422"];
    let original = text(&machine);
    let config = home.dir.join("work/config.toml");
    home.ok(&[
        "colony",
        "add",
        "work",
        "--nats",
        "nats://127.0.0.1:1",
        "--creds",
        creds.to_str().unwrap(),
        "--auth-dir",
        auth.to_str().unwrap(),
        "--config",
        config.to_str().unwrap(),
    ]);
    let profiles = text(&home.config());
    std::fs::write(&config, "leaf_config = 'selected.conf'\n").unwrap();
    let selected = home.dir.join("work/selected.conf");
    let out = home.run_with(&args, &[("ANTS_COLONY", "work")]);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    assert!(text(&selected).contains("localhost:7422"));
    let other = home.dir.join("other.conf");
    let mut explicit = vec!["--colony", "work"];
    explicit.extend(args);
    explicit.extend(["--out", other.to_str().unwrap()]);
    home.ok(&explicit);
    assert!(text(&other).contains("localhost:7422"));

    std::fs::remove_file(&config).unwrap();
    let missing = home.run_with(&args, &[("ANTS_COLONY", "work")]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains(&format!("reading config {}", config.display())));
    home.ok(&explicit);
    let outbox = home.run(&["--colony", "work", "leaf", "outbox", "m1", "--leaf-config", "missing-leaf.conf"]);
    let err = String::from_utf8_lossy(&outbox.stderr);
    assert!(!outbox.status.success() && err.contains("reading the members of m1 from missing-leaf.conf"), "{err}");
    assert_eq!(text(&machine), original);

    let hub = home.dir.join("work/nats.conf");
    let hub_config = "listen: \"127.0.0.1:4222\"\njetstream { store_dir: \"jetstream\" }\n";
    std::fs::write(&hub, hub_config).unwrap();
    std::fs::write(&config, "[nats_server]\nconfig = 'nats.conf'\n").unwrap();
    let plain = home.run_with(&args, &[("ANTS_COLONY", "work")]);
    let err = String::from_utf8_lossy(&plain.stderr);
    assert!(!plain.status.success() && err.contains("nats.conf") && err.contains("--out"), "{err}");
    home.ok(&explicit);
    assert_eq!(text(&hub), hub_config);

    std::fs::write(&config, "[nats_server]\nconfig = 'selected.conf'\n").unwrap();
    let mut switch = args;
    switch[4] = "nats-leaf://localhost:7424";
    let managed = home.run_with(&switch, &[("ANTS_COLONY", "work")]);
    assert!(managed.status.success(), "{}", String::from_utf8_lossy(&managed.stderr));
    assert!(text(&selected).contains("localhost:7424"));

    std::fs::write(&config, "[").unwrap();
    let assistant = ["--colony", "work", "assistant", "enable"];
    let err = home.run(&assistant);
    assert!(String::from_utf8_lossy(&err.stderr).contains(&format!("parsing config {}", config.display())), "{err:?}");
    let mut override_args = assistant.to_vec();
    override_args.extend(["--config", other.to_str().unwrap()]);
    let err = home.run(&override_args);
    assert!(String::from_utf8_lossy(&err.stderr).contains(&format!("parsing config {}", other.display())), "{err:?}");
    assert!(!home.run_with(&args, &[("ANTS_COLONY", "work")]).status.success());
    assert_eq!(text(&home.config()), profiles);
    assert_eq!(text(&machine), original);
}

#[test]
fn enabling_an_assistant_appends_only_to_the_colony_config() {
    let home = Home::new("colonies-assistant");
    let (auth, creds) = home.keys("work", "alice");
    let Some(server) = ants_test_support::NatsServer::start_with(|dir| {
        std::fs::copy(auth.join("server.conf"), dir.join("server.conf")).unwrap();
        "include \"server.conf\"".to_owned()
    }) else {
        return;
    };
    let config = home.dir.join("work/config.toml");
    std::fs::write(&config, "harness = 'copilot'\nhuman = 'alice'\n").unwrap();
    home.ok(&["--nats", &server.url, "--creds", creds.to_str().unwrap(), "init"]);
    home.ok(&[
        "colony",
        "add",
        "work",
        "--nats",
        &server.url,
        "--creds",
        creds.to_str().unwrap(),
        "--auth-dir",
        auth.to_str().unwrap(),
        "--config",
        config.to_str().unwrap(),
    ]);
    let profiles = text(&home.config());
    home.ok(&["--colony", "work", "assistant", "enable"]);
    assert!(text(&config).contains("alice-assistant"));
    assert!(auth.join("alice-assistant.creds").is_file());
    assert_eq!(text(&home.config()), profiles);
}
