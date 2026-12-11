//! The `ants` binary with several colonies in `~/.ants/config.toml`: `ants colony add`, `list`, `use` and `remove` edit
//! the file and keep its comments, `--colony` and `ANTS_COLONY` pick a colony's auth directory and daemon config over
//! the default colony's, and a colony the file does not define is refused naming those it does. Nothing here connects.

use std::path::{Path, PathBuf};
use std::process::Output;

use ants_test_support::{ants_command, scratch_dir};

const ANTS: &str = env!("CARGO_BIN_EXE_ants");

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
        let mut command = ants_command(ANTS);
        command.env("HOME", &self.dir).args(args).envs(env.iter().copied());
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
