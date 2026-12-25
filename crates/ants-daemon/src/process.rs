//! Running a program, git above all, for what it prints: every process the daemon starts and waits for outside its
//! harnesses and trails. Each starts in the blocking pool ([`spawn`]), and every child of the daemon is waited for as
//! [`wait`] does.

use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::process::{Output, Stdio};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::Command;

/// Apply before the owner's environment so explicit settings survive.
pub(crate) fn unattended(command: &mut Command) {
    command
        .env_remove("ANTS_CREDS")
        .env_remove("ANTHUB_CREDS")
        .env_remove("GIT_CONFIG_PARAMETERS")
        .env_remove("GIT_CONFIG_COUNT");
    if std::env::var_os("GIT_CONFIG_COUNT").is_some() {
        for (key, _) in std::env::vars_os() {
            if key.to_str().is_some_and(|k| k.starts_with("GIT_CONFIG_KEY_") || k.starts_with("GIT_CONFIG_VALUE_")) {
                command.env_remove(key);
            }
        }
    }
    no_prompts(command);
}

fn no_prompts(command: &mut Command) {
    command
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .env("SSH_ASKPASS_REQUIRE", "never")
        .env("GIT_ASKPASS", "")
        .env("SSH_ASKPASS", "");
}

/// Wrap the owner's Git options between origin-specific resets and stop helpers.
pub(crate) fn protect_origins(command: &mut Command) {
    let Some(origins) = protected_origins(command, |name: &str| std::env::var_os(name)) else {
        // Git must refuse a malformed launch policy before consulting any helper.
        command.env("GIT_CONFIG_COUNT", "invalid-ANTS_GIT_PROTECTED_ORIGINS");
        return;
    };
    protect(command, &origins);
}

/// The origins `command` gets protected, from the daemon's environment, which `daemon` reads, and the owner's set on
/// `command`: none when `ANTS_GIT_PROTECTED_ORIGINS` names anything but HTTP(S) origins.
fn protected_origins(
    command: &Command,
    daemon: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Option<std::collections::BTreeSet<String>> {
    let mut origins = std::collections::BTreeSet::new();
    for name in ["ANTS_GIT_PROTECTED_ORIGINS", "ANTHUB_URL"] {
        let ambient = daemon(name);
        let owner =
            command.as_std().get_envs().find(|(key, _)| *key == name).and_then(|(_, value)| value).map(OsStr::to_owned);
        for value in ambient.as_deref().into_iter().chain(owner.as_deref()) {
            if name == "ANTHUB_URL" {
                if let Some(origin) = value.to_str().and_then(git_origin) {
                    origins.insert(origin);
                }
                continue;
            }
            let list = value.to_str()?.split_ascii_whitespace().map(git_origin).collect::<Option<Vec<_>>>()?;
            origins.extend(list);
        }
    }
    Some(origins)
}

/// The origins the daemon's Git protects for an ant whose `env` is this, with `daemon` reading the daemon's environment,
/// for which the numbered Git options of `env` set no credential helper: the daemon's fetches and pushes
/// there stop at the stop helper. Err, saying why, when the protected origins or the Git options of `env` are
/// malformed, which stops every Git command of the ant's.
pub fn origins_without_helper(
    env: &std::collections::BTreeMap<String, String>,
    daemon: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> Result<Vec<String>, String> {
    let mut command = Command::new("git");
    command.envs(env);
    let origins = protected_origins(&command, daemon)
        .ok_or("ANTS_GIT_PROTECTED_ORIGINS names something other than HTTP(S) origins")?;
    let options = owner_options(&command)
        .ok_or("its GIT_CONFIG_COUNT is not a number of GIT_CONFIG_KEY_<n> and GIT_CONFIG_VALUE_<n> pairs it sets")?;
    let helps = |key: &str, origin: &str| {
        let key = key.to_ascii_lowercase();
        let Some(scope) = key.strip_prefix("credential.").and_then(|key| key.strip_suffix(".helper")) else {
            return key == "credential.helper";
        };
        let (scheme, rest) = scope.split_once("://").unwrap_or((scope, ""));
        let authority = rest.split('/').next().unwrap_or_default();
        git_origin(&format!("{scheme}://{authority}")).as_deref() == Some(origin)
    };
    Ok(origins
        .into_iter()
        .filter(|origin| !options.iter().any(|(key, value)| !value.is_empty() && helps(key, origin)))
        .collect())
}

/// The canonical origin of an HTTP(S) Git service, with no path or user information.
fn git_origin(value: &str) -> Option<String> {
    let origin = value.to_ascii_lowercase();
    let (scheme, authority) = origin.split_once("://")?;
    if !matches!(scheme, "http" | "https") {
        return None;
    }
    let (host, port) = match authority.split_once(':') {
        Some((host, port)) if port.bytes().all(|c| c.is_ascii_digit()) => {
            (host, Some(port.parse::<std::num::NonZeroU16>().ok()?.get()))
        }
        Some(_) => return None,
        None => (authority, None),
    };
    if host.split('.').any(|part| {
        part.is_empty()
            || part.starts_with('-')
            || part.ends_with('-')
            || !part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
    }) {
        return None;
    }
    Some(match (scheme, port) {
        ("https", Some(443)) | ("http", Some(80)) | (_, None) => format!("{scheme}://{host}"),
        (_, Some(port)) => format!("{scheme}://{host}:{port}"),
    })
}

fn owner_options(command: &Command) -> Option<Vec<(String, String)>> {
    let owner: std::collections::BTreeMap<_, _> = command
        .as_std()
        .get_envs()
        .filter_map(|(key, value)| Some((key.to_str()?, value?.to_str()?)))
        .filter(|(key, _)| key.starts_with("GIT_CONFIG_"))
        .collect();
    let count = owner.get("GIT_CONFIG_COUNT").copied().unwrap_or("0").parse::<usize>().ok()?;
    if count > owner.len() / 2 {
        return None;
    }
    (0..count)
        .map(|i| {
            let key = owner.get(format!("GIT_CONFIG_KEY_{i}").as_str())?;
            let value = owner.get(format!("GIT_CONFIG_VALUE_{i}").as_str())?;
            Some(((*key).to_owned(), (*value).to_owned()))
        })
        .collect()
}

fn protect(command: &mut Command, origins: &std::collections::BTreeSet<String>) {
    let Some(options) = owner_options(command) else {
        command.env("GIT_CONFIG_COUNT", "invalid-owner-Git-configuration");
        return;
    };
    let resets = origins.iter().map(|origin| (format!("credential.{origin}.helper"), String::new()));
    let stops = origins.iter().map(|origin| {
        let stop = format!(r#"!f() {{ if [ "$1" = get ]; then echo "Check the origin-specific Git helper and credentials for {origin} in [[ant]].env" >&2; echo quit=true; fi; }}; f"#);
        (format!("credential.{origin}.helper"), stop)
    });
    command.env("GIT_CONFIG_COUNT", (options.len() + 2 * origins.len()).to_string());
    for (i, (key, value)) in resets.chain(options).chain(stops).enumerate() {
        command.env(format!("GIT_CONFIG_KEY_{i}"), key).env(format!("GIT_CONFIG_VALUE_{i}"), value);
    }
}

pub(crate) fn daemon_environment<K: AsRef<OsStr>, V: AsRef<OsStr>>(
    command: &mut Command,
    env: impl IntoIterator<Item = (K, V)>,
) {
    unattended(command);
    command.envs(env);
    no_prompts(command);
    protect_origins(command);
}

/// The owning ant's environment for Git children, shared by review and thread worktrees.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct GitEnv(std::sync::Arc<std::collections::BTreeMap<String, String>>);

impl std::fmt::Debug for GitEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GitEnv")
    }
}

impl GitEnv {
    pub(crate) fn new(env: &std::collections::BTreeMap<String, String>) -> Self {
        Self(std::sync::Arc::new(env.clone()))
    }

    pub(crate) fn remote(&self) -> Vec<(&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()
    }

    pub(crate) async fn git<I, S>(&self, dir: &Path, args: I, timeout: Duration) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        run("git", dir, args, &self.remote(), Some(timeout)).await
    }
}

/// Run git in `dir` and return what it printed, or fail with what it printed on stderr.
pub(crate) async fn git<I, S>(dir: &Path, args: I) -> Result<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    run("git", dir, args, &[], None).await
}

/// Run `program` in `dir` with `env` added, and return what it printed, or fail with what it printed on stderr, or
/// after `timeout`, killing it.
pub(crate) async fn run<P, I, S>(
    program: P,
    dir: &Path,
    args: I,
    env: &[(&str, &str)],
    timeout: Option<Duration>,
) -> Result<String>
where
    P: AsRef<OsStr>,
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    run_with_input(program, dir, args, env, timeout, &[]).await
}

/// Like [`run`], feeding stdin while draining both output pipes.
pub(crate) async fn run_with_input<P, I, S>(
    program: P,
    dir: &Path,
    args: I,
    env: &[(&str, &str)],
    timeout: Option<Duration>,
    input: &[u8],
) -> Result<String>
where
    P: AsRef<OsStr>,
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let program = program.as_ref();
    let args: Vec<S> = args.into_iter().collect();
    let shown = || {
        let words = std::iter::once(program).chain(args.iter().map(AsRef::as_ref));
        words.map(OsStr::to_string_lossy).collect::<Vec<_>>().join(" ")
    };
    let mut command = Command::new(program);
    daemon_environment(&mut command, env.iter().copied());
    if program == "git" {
        command.args(["-c", "credential.interactive=false"]);
    }
    command
        .args(&args)
        .current_dir(dir)
        .stdin(if input.is_empty() { Stdio::null() } else { Stdio::piped() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let output = output_of(command, input);
    let output = match timeout {
        Some(timeout) => tokio::time::timeout(timeout, output)
            .await
            .map_err(|_| anyhow::anyhow!("{}: no answer within {}", shown(), ants_proto::duration::format(timeout)))?,
        None => output.await,
    }
    .with_context(|| format!("running {}", shown()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stderr = stderr.trim();
        if stderr.is_empty() {
            bail!("{}: {}", shown(), output.status);
        }
        bail!("{}: {stderr}", shown());
    }
    String::from_utf8(output.stdout).with_context(|| format!("{}: output is no UTF-8", shown()))
}

/// Local evidence must not trigger a promisor fetch. Deny transports too for older Git.
pub(crate) const LOCAL_GIT: [(&str, &str); 3] =
    [("GIT_NO_LAZY_FETCH", "1"), ("GIT_ALLOW_PROTOCOL", ""), ("GIT_OPTIONAL_LOCKS", "0")];

/// The exit code of `program` run in `dir`, what it prints dropped. None when it cannot be run or a signal ended it.
pub(crate) async fn exit_code<I, S>(program: &str, dir: &Path, args: I) -> Option<i32>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = Command::new(program);
    if program == "git" {
        daemon_environment(&mut command, LOCAL_GIT);
        command.args(["-c", "credential.interactive=false"]);
    }
    command.args(args).current_dir(dir).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    wait(&mut spawn(command).await.ok()?).await.ok()?.code()
}

/// Run `command` for its exit status and what it printed, as tokio's `Command::output` does, started as [`spawn`]
/// does and waited for as [`wait`] does.
pub(crate) async fn output(mut command: Command) -> io::Result<Output> {
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    output_of(command, &[]).await
}

/// [`output`], the stdio of `command` as it set it.
async fn output_of(command: Command, input: &[u8]) -> io::Result<Output> {
    async fn read(pipe: Option<impl AsyncRead + Unpin>) -> io::Result<Vec<u8>> {
        let mut read = Vec::new();
        if let Some(mut pipe) = pipe {
            pipe.read_to_end(&mut read).await?;
        }
        Ok(read)
    }
    let mut child = spawn(command).await?;
    let (stdout, stderr) = (child.stdout.take(), child.stderr.take());
    let stdin = child.stdin.take();
    let write = async move {
        if let Some(mut pipe) = stdin {
            pipe.write_all(input).await?;
        }
        Ok::<_, io::Error>(())
    };
    let (status, stdout, stderr, ()) = tokio::try_join!(wait(&mut child), read(stdout), read(stderr), write)?;
    Ok(Output { status, stdout, stderr })
}

/// Start `command` in the blocking pool rather than on the calling thread, which the fork and exec of the program
/// would hold for the time of the system call: a burst of sessions, each starting git, would otherwise hold the
/// runtime's one thread. The child is the runtime's, waited for and killed on drop as any other.
pub(crate) use ants_process::spawn;
/// Wait for `child` to exit, its stdin closed first, as tokio's `Child::wait` does, but on macOS by a kqueue of its own
/// rather than by SIGCHLD, so that no other child's exit wakes it, as with Linux's pidfds.
pub(crate) use ants_process::wait;

/// Fields after the parenthesized comm of Linux `/proc/PID/stat`, beginning at field 3 (state). The name can contain
/// whitespace, parentheses, and non-UTF-8 bytes, and is bounded by its last `)`.
#[cfg(target_os = "linux")]
pub(crate) fn stat_fields(stat: &[u8]) -> Option<std::str::SplitAsciiWhitespace<'_>> {
    let end = stat.iter().rposition(|b| *b == b')')?;
    Some(std::str::from_utf8(stat.get(end + 1..)?).ok()?.split_ascii_whitespace())
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use std::future::Future as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_stat_fields_ignore_the_raw_name_and_reject_invalid_fields() {
        let stat = b"28 (a ) \xff b) S 1 2";
        assert_eq!(stat_fields(stat).unwrap().collect::<Vec<_>>(), ["S", "1", "2"]);
        assert!(stat_fields(b"28 (a ) \xff b").is_none_or(|mut fields| fields.next().is_none()));
        assert!(stat_fields(b"28 (a ) \xff b) S \xff").is_none());
    }

    #[tokio::test]
    async fn unattended_children_drop_ambient_creds_and_accept_owner_settings() {
        const MARKER: &str = "ANTS_TEST_AMBIENT_GIT";
        if std::env::var_os(MARKER).is_none() {
            for configured in [false, true] {
                let mut parent = Command::new(std::env::current_exe().unwrap());
                parent
                    .arg("unattended_children_drop_ambient_creds_and_accept_owner_settings")
                    .env(MARKER, "1")
                    .env_remove("ANTHUB_URL")
                    .env_remove("ANTS_GIT_PROTECTED_ORIGINS");
                for (key, value) in [
                    ("ANTS_CREDS", "ambient"),
                    ("ANTHUB_CREDS", "ambient"),
                    ("GIT_CONFIG_PARAMETERS", "ambient"),
                    ("GIT_CONFIG_COUNT", "1"),
                    ("GIT_CONFIG_KEY_0", "user.name"),
                    ("GIT_CONFIG_VALUE_0", "human"),
                ] {
                    if configured {
                        parent.env(key, value);
                    } else {
                        parent.env_remove(key);
                    }
                }
                assert!(parent.status().await.unwrap().success(), "configured={configured}");
            }
            return;
        }
        let mut child = Command::new("sh");
        daemon_environment(
            &mut child,
            [
                ("GIT_ASKPASS", "desktop"),
                ("SSH_ASKPASS", "desktop"),
                ("GCM_INTERACTIVE", "always"),
                ("GIT_TERMINAL_PROMPT", "1"),
                ("SSH_ASKPASS_REQUIRE", "force"),
            ],
        );
        child.args([
            "-c",
            r#"test "$GIT_CONFIG_COUNT" = 0 && test -z "${GIT_CONFIG_PARAMETERS+x}" && test -z "${GIT_CONFIG_VALUE_0+x}" && test -z "${ANTS_CREDS+x}" && test -z "${ANTHUB_CREDS+x}" && test "$GIT_TERMINAL_PROMPT" = 0 &&
            test "$GCM_INTERACTIVE" = never && test "$SSH_ASKPASS_REQUIRE" = never &&
            test "$GIT_ASKPASS" = "" && test "$SSH_ASKPASS" = """#,
        ]);
        assert!(child.status().await.unwrap().success());
        let mut owner = Command::new("sh");
        daemon_environment(&mut owner, [("ANTS_CREDS", "owner"), ("ANTHUB_CREDS", "second")]);
        owner.args(["-c", r#"test "$ANTS_CREDS" = owner && test "$ANTHUB_CREDS" = second"#]);
        assert!(owner.status().await.unwrap().success());
    }

    #[test]
    fn owner_options_stay_in_order_between_resets_and_stops() {
        let mut child = Command::new("git");
        let key = "credential.https://git.example:8443.helper";
        child
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "user.name")
            .env("GIT_CONFIG_VALUE_0", "dev-a")
            .env("GIT_CONFIG_KEY_1", key)
            .env("GIT_CONFIG_VALUE_1", "owner-helper");
        protect(&mut child, &std::collections::BTreeSet::from(["https://git.example:8443".to_owned()]));
        let env: std::collections::BTreeMap<_, _> =
            child.as_std().get_envs().map(|(k, v)| (k.to_str().unwrap(), v.unwrap().to_str().unwrap())).collect();
        assert_eq!(env["GIT_CONFIG_COUNT"], "4");
        assert_eq!((env["GIT_CONFIG_KEY_0"], env["GIT_CONFIG_VALUE_0"]), (key, ""));
        assert_eq!((env["GIT_CONFIG_KEY_1"], env["GIT_CONFIG_VALUE_1"]), ("user.name", "dev-a"));
        assert_eq!((env["GIT_CONFIG_KEY_2"], env["GIT_CONFIG_VALUE_2"]), (key, "owner-helper"));
        assert_eq!(env["GIT_CONFIG_KEY_3"], key);
        assert!(env["GIT_CONFIG_VALUE_3"].contains("https://git.example:8443 in [[ant]].env"));
    }

    #[test]
    fn protected_origins_are_additive_and_use_effective_ports() {
        assert_eq!(git_origin("https://FORGE.invalid:443").as_deref(), Some("https://forge.invalid"));
        assert_eq!(git_origin("http://local.test:80").as_deref(), Some("http://local.test"));
        assert_eq!(git_origin("https://git.example:8443").as_deref(), Some("https://git.example:8443"));
        for invalid in [
            "https://host:bad",
            "https://host:65536",
            "https://host/path",
            "https://user@host",
            "https://",
            "https://host:0",
        ] {
            assert!(git_origin(invalid).is_none(), "{invalid}");
        }
        let mut command = Command::new("git");
        unattended(&mut command);
        command
            .env("ANTS_GIT_PROTECTED_ORIGINS", "https://forge.invalid https://git.example:8443")
            .env("ANTHUB_URL", "https://hint.invalid");
        protect_origins(&mut command);
        let entries = owner_options(&command).unwrap();
        for origin in ["https://forge.invalid", "https://git.example:8443", "https://hint.invalid"] {
            assert!(entries.contains(&(format!("credential.{origin}.helper"), String::new())));
        }
    }

    #[tokio::test]
    async fn configured_origin_uses_only_its_owner_helper_in_a_shared_clone() {
        use std::collections::BTreeMap;
        use std::os::unix::fs::PermissionsExt as _;

        let Some(repo) = crate::test_support::repo("git-owner-helpers") else { return };
        let root = repo.parent().unwrap();
        let global = root.join("global");
        std::fs::write(
            &global,
            "[credential]\nhelper = !touch \"$HOME/manager\" && echo username=other && echo password=dummy\n",
        )
        .unwrap();
        let ask = root.join("ask");
        std::fs::write(&ask, "#!/bin/sh\ntouch \"$HOME/prompt\"\nexit 1\n").unwrap();
        std::fs::set_permissions(&ask, std::fs::Permissions::from_mode(0o755)).unwrap();
        let key = "credential.https://forge.invalid.helper";
        let mut env: BTreeMap<String, String> = BTreeMap::from([
            ("HOME".into(), root.display().to_string()),
            ("ANTS_GIT_PROTECTED_ORIGINS".into(), "https://forge.invalid".into()),
            ("GIT_CONFIG_GLOBAL".into(), global.display().to_string()),
            ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
            ("GIT_ASKPASS".into(), ask.display().to_string()),
            ("GIT_CONFIG_COUNT".into(), "3".into()),
            ("GIT_CONFIG_KEY_0".into(), key.into()),
            ("GIT_CONFIG_VALUE_0".into(), String::new()),
            ("GIT_CONFIG_KEY_1".into(), key.into()),
            (
                "GIT_CONFIG_VALUE_1".into(),
                r#"!f() { test -n "$OWNER" || exit 1; echo username=$OWNER; echo password=dummy; }; f"#.into(),
            ),
            ("GIT_CONFIG_KEY_2".into(), key.into()),
            ("GIT_CONFIG_VALUE_2".into(), r#"!f() { if [ "$1" = get ]; then echo quit=true; fi; }; f"#.into()),
        ]);
        let fill = async |env: &BTreeMap<String, String>, host: &str| {
            run_with_input(
                "git",
                &repo,
                ["credential", "fill"],
                &GitEnv::new(env).remote(),
                Some(Duration::from_secs(10)),
                format!("protocol=https\nhost={host}\n\n").as_bytes(),
            )
            .await
        };
        let mut missing = env.clone();
        missing.retain(|key, _| {
            !key.starts_with("GIT_CONFIG_KEY_") && !key.starts_with("GIT_CONFIG_VALUE_") && key != "GIT_CONFIG_COUNT"
        });
        for host in ["forge.invalid", "forge.invalid:443"] {
            let error = fill(&missing, host).await.unwrap_err();
            assert!(error.to_string().contains("origin-specific Git helper"), "{error}");
        }
        assert!(!root.join("manager").exists());
        assert!(!root.join("prompt").exists());
        for owner in ["one", "two"] {
            env.insert("OWNER".into(), owner.into());
            let result = fill(&env, "forge.invalid").await.unwrap();
            assert!(result.lines().any(|line| line == format!("username={owner}")));
        }
        let mut single = missing.clone();
        single.insert("GIT_CONFIG_COUNT".into(), "1".into());
        single.insert("GIT_CONFIG_KEY_0".into(), key.into());
        single.insert("GIT_CONFIG_VALUE_0".into(), env["GIT_CONFIG_VALUE_1"].clone());
        single.insert("OWNER".into(), "single".into());
        assert!(fill(&single, "forge.invalid").await.unwrap().contains("username=single"));
        single.remove("OWNER");
        assert!(fill(&single, "forge.invalid").await.is_err());
        env.remove("OWNER");
        assert!(fill(&env, "forge.invalid").await.is_err());
        env.insert("GIT_CONFIG_VALUE_1".into(), "!/missing/fixture-helper".into());
        assert!(fill(&env, "forge.invalid").await.is_err());
        assert!(!root.join("manager").exists());
        assert!(!root.join("prompt").exists());
        for host in ["other.invalid", "forge.invalid:8443", "sub.forge.invalid"] {
            assert!(fill(&missing, host).await.unwrap().contains("username=other"), "{host}");
        }
        assert!(fill(&env, "other.invalid").await.unwrap().contains("username=other"));
        assert!(root.join("manager").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn a_wait_wakes_at_the_exit_of_its_own_child_alone() {
        let mut sleeping = Command::new("sleep");
        sleeping.arg("30").kill_on_drop(true);
        let mut child = spawn(sleeping).await.unwrap();
        let pid = rustix::process::Pid::from_raw(child.id().unwrap().cast_signed()).unwrap();
        let polls = Arc::new(AtomicUsize::new(0));
        let polled = polls.clone();
        let waiting = tokio::spawn(async move {
            let mut waited = std::pin::pin!(wait(&mut child));
            std::future::poll_fn(|cx| {
                polled.fetch_add(1, Ordering::Relaxed);
                waited.as_mut().poll(cx)
            })
            .await
        });
        ants_test_support::eventually_every(
            Duration::from_millis(1),
            Duration::from_secs(10),
            "the wait's first poll",
            async || polls.load(Ordering::Relaxed) > 0,
        )
        .await;
        let dir = std::env::temp_dir();
        for _ in 0..20 {
            assert_eq!(exit_code("true", &dir, std::iter::empty::<&str>()).await, Some(0));
        }
        assert_eq!(output(Command::new("true")).await.unwrap().status.code(), Some(0));
        let woken = polls.load(Ordering::Relaxed);
        assert!(woken <= 2, "the wait was polled {woken} times as 21 other children exited");
        rustix::process::kill_process(pid, rustix::process::Signal::KILL).unwrap();
        let status = tokio::time::timeout(Duration::from_secs(10), waiting).await.unwrap().unwrap().unwrap();
        assert!(!status.success());
    }
}
