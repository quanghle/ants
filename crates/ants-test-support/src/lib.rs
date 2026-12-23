//! Test helpers shared by the ants crates (dev-dependency only): external tools, a throwaway nats-server, a scripted
//! stub CLI ([`StubCli`]), the `ants` command free of the caller's `ANTS_*` variables ([`ants_command`]), waits for a
//! condition ([`eventually`], [`holds_within`] and [`wait_until`] without a runtime) or for nothing to happen
//! ([`quiet_for`]), a client's transport over async-nats ([`NatsApi`]) and sample records ([`user`], [`human`],
//! [`colony_entry`], [`trail_run`]) and a test's capture of what it logs ([`capture_logs`]).
//!
//! A test that needs `nats-server` skips when the tool is not on PATH, unless [`REQUIRE_TOOLS`] is set to `1`
//! (CI sets it), where it fails instead, so a broken install cannot pass as skipped tests. Every test nats-server uses
//! v2 JetStream ack and flow control subjects.

mod api;
mod colony;
mod task_watch;
mod trails;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock, PoisonError};
use std::time::Duration;

pub use api::NatsApi;
pub use colony::{colony_entry, human, user};
pub use trails::{trail_leg, trail_run};

pub use task_watch::TaskWatch;

/// Environment variable that turns a missing tool into a test failure.
pub const REQUIRE_TOOLS: &str = "ANTS_REQUIRE_TOOLS";

/// Whether `tool` runs. When it does not, the caller skips its test, or this panics under [`REQUIRE_TOOLS`]`=1`.
pub fn have(tool: &str) -> bool {
    if Command::new(tool).arg("--version").output().is_ok() {
        return true;
    }
    assert!(std::env::var(REQUIRE_TOOLS).as_deref() != Ok("1"), "{tool} is not on PATH and {REQUIRE_TOOLS}=1");
    eprintln!("{tool} not on PATH; skipping");
    false
}

/// Makes `subscriber` this thread's default until the guard drops, for a test reading what the code it runs logs.
///
/// Use it instead of `tracing::subscriber::set_default`: while that test's subscriber is the only one registered,
/// another test's thread without a subscriber that first reaches a callsite caches it as disabled for every thread
/// (tokio-rs/tracing#3611), and the test misses the event. Two subscribers registered for good, enabling nothing,
/// keep tracing from taking that shortcut even when no test currently has a subscriber.
pub fn capture_logs(subscriber: impl tracing::Subscriber + Send + Sync + 'static) -> tracing::subscriber::DefaultGuard {
    static BYSTANDERS: LazyLock<[tracing::Dispatch; 2]> =
        LazyLock::new(|| std::array::from_fn(|_| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default())));
    LazyLock::force(&BYSTANDERS);
    let guard = tracing::subscriber::set_default(subscriber);
    tracing::callsite::rebuild_interest_cache();
    guard
}

/// The directory under `target/` holding the files of tests.
fn test_tmp() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/test-tmp")
}

/// A fresh directory under `target/`, unique to this process and call. The caller removes it.
pub fn scratch_dir(name: &str) -> PathBuf {
    static DIRS: AtomicUsize = AtomicUsize::new(0);
    let n = DIRS.fetch_add(1, Ordering::Relaxed);
    let dir = test_tmp().join(format!("{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Remove a test's scratch directory, as [`scratch_dir`]'s caller must: a writer the test started may still be
/// finishing a file in it (a store's cache, a log), which makes the removal fail with the directory not empty, so it
/// tries again for up to a second before failing.
pub fn remove_scratch(dir: &Path) {
    let mut result = Ok(());
    holds_within(Duration::from_secs(1), || {
        result = std::fs::remove_dir_all(dir);
        !matches!(&result, Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty)
    });
    match result {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        result => result.unwrap(),
    }
}

/// The ports [`free_port`] hands out: below the ephemeral ports of Linux (from 32768) and macOS (from 49152), which
/// port-0 binds and nats-servers listening on port -1 take.
const RESERVED_PORTS: std::ops::Range<u16> = 20_000..32_000;

/// A TCP port of 127.0.0.1 nothing listens on, for a server that must start after its client or for an address
/// where nothing answers. No other call, in this test process or another, gets it until this process exits: each
/// port handed out stays locked by a file under `target/test-tmp/ports`. Port-0 binds, taking ephemeral ports, miss it too.
pub fn free_port() -> u16 {
    static PORTS: Mutex<(u16, Vec<File>)> = Mutex::new((0, Vec::new()));
    let mut ports = PORTS.lock().unwrap_or_else(PoisonError::into_inner);
    let (next, held) = &mut *ports;
    let span = RESERVED_PORTS.end - RESERVED_PORTS.start;
    if *next == 0 {
        use std::hash::{BuildHasher as _, Hasher as _};
        // Random, away from the ports of other test processes and of a run just before, whose servers may still be
        // stopping.
        let random = std::hash::RandomState::new().build_hasher().finish();
        *next = RESERVED_PORTS.start + u16::try_from(random % u64::from(span)).unwrap();
    }
    let locks = test_tmp().join("ports");
    std::fs::create_dir_all(&locks).unwrap();
    for _ in 0..span {
        let port = *next;
        *next = if port + 1 == RESERVED_PORTS.end { RESERVED_PORTS.start } else { port + 1 };
        let lock = File::options().create(true).truncate(false).write(true).open(locks.join(port.to_string())).unwrap();
        // Held by another test process, or by this one through another handle.
        if lock.try_lock().is_err() {
            continue;
        }
        // A listener bound to a wildcard address does not keep another from binding 127.0.0.1 alone.
        let refused = std::net::TcpStream::connect(("127.0.0.1", port)).is_err();
        if refused && std::net::TcpListener::bind(("0.0.0.0", port)).is_ok() {
            held.push(lock);
            return port;
        }
    }
    panic!("no free port left in {RESERVED_PORTS:?}");
}

/// The pauses of a poll: 2 ms, doubling up to 100 ms, so a condition that holds soon is seen soon and one that takes
/// long costs few checks.
fn pauses() -> impl Iterator<Item = Duration> {
    pauses_up_to(Duration::from_millis(100))
}

/// [`pauses`] growing up to `longest`.
fn pauses_up_to(longest: Duration) -> impl Iterator<Item = Duration> {
    let first = Duration::from_millis(2).min(longest);
    std::iter::successors(Some(first), move |pause| Some(pause.saturating_mul(2).min(longest)))
}

/// How long a test waits for something that must happen, a step sent or an answer: a bound for a failure, not a time
/// waited, long enough that a loaded machine (`scripts/check.sh` beside other builds) only makes the test slower.
pub const PATIENCE: Duration = Duration::from_secs(60);

/// Wait until `check` holds, for up to [`PATIENCE`]; panics naming `what` otherwise.
pub async fn eventually(what: &str, check: impl AsyncFnMut() -> bool) {
    eventually_within(PATIENCE, what, check).await;
}

/// Wait until `check` holds, polling at growing pauses (2 ms up to 100 ms) for up to `limit`, a bound for a failure and
/// not a time waited; panics naming `what` otherwise.
pub async fn eventually_within(limit: Duration, what: &str, check: impl AsyncFnMut() -> bool) {
    eventually_every(Duration::from_millis(100), limit, what, check).await;
}

/// [`eventually_within`] for a thread that blocks, as a test of a child process does: whether `check` held within
/// `limit`. The caller asserts, with what it knows of the failure, such as a child's log.
pub fn holds_within(limit: Duration, mut check: impl FnMut() -> bool) -> bool {
    let start = std::time::Instant::now();
    for pause in pauses() {
        if check() {
            return true;
        }
        if start.elapsed() >= limit {
            return false;
        }
        std::thread::sleep(pause);
    }
    unreachable!("the pauses never end")
}

/// Wait `window` to see that nothing happens in it, where the thing that must not happen has no event to wait for,
/// such as a message taken twice or one that crosses a boundary it must not. A window is a guess at how long the
/// thing would take: keep it short, and say in `why` what is waited out.
pub async fn quiet_for(window: Duration, why: &str) {
    let _ = why;
    tokio::time::sleep(window).await;
}

/// [`quiet_for`] on a thread that blocks.
pub fn quiet_for_blocking(window: Duration, why: &str) {
    let _ = why;
    std::thread::sleep(window);
}

/// [`eventually_within`] with pauses growing up to `every` instead of 100 ms: for a check that costs much, such as a
/// search of a large store, or one that many tests make.
pub async fn eventually_every(every: Duration, limit: Duration, what: &str, mut check: impl AsyncFnMut() -> bool) {
    let start = tokio::time::Instant::now();
    for pause in pauses_up_to(every) {
        if check().await {
            return;
        }
        assert!(start.elapsed() < limit, "{what}: timed out after {limit:?}");
        tokio::time::sleep(pause).await;
    }
}

/// A named pipe a test's child tells it a line through, awaited as it arrives instead of polled for in a file: `path`
/// is for the child's `echo ... > path`, which does not block, as the test holds the pipe open.
#[cfg(unix)]
pub struct Told {
    path: PathBuf,
    lines: tokio::io::BufReader<tokio::net::unix::pipe::Receiver>,
}

#[cfg(unix)]
impl Told {
    /// Make the named pipe at `path`, which must not exist; needs a Tokio runtime.
    pub fn at(path: &Path) -> Self {
        let status = Command::new("mkfifo").arg(path).status().unwrap();
        assert!(status.success(), "mkfifo {}: {status}", path.display());
        // Opened for reading and writing, the open does not wait for the child, and the pipe never reads as ended.
        let file = std::fs::OpenOptions::new().read(true).write(true).open(path).unwrap();
        let receiver = tokio::net::unix::pipe::Receiver::from_file(file).unwrap();
        Self { path: path.to_owned(), lines: tokio::io::BufReader::new(receiver) }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The next line the child wrote, without its end of line.
    pub async fn line(&mut self) -> String {
        use tokio::io::AsyncBufReadExt as _;
        let mut line = String::new();
        self.lines.read_line(&mut line).await.unwrap();
        line.trim_end().to_owned()
    }
}

/// Wait until `check` gives a value, polling at pauses growing from 2 ms up to `every` for up to `limit`, without an
/// async runtime; panics with the state `check` last described otherwise.
pub fn wait_until<T>(limit: Duration, every: Duration, mut check: impl FnMut() -> Result<T, String>) -> T {
    let start = std::time::Instant::now();
    for pause in pauses_up_to(every) {
        match check() {
            Ok(value) => return value,
            Err(state) => assert!(start.elapsed() < limit, "timed out after {limit:?}: {state}"),
        }
        std::thread::sleep(pause);
    }
    unreachable!("the pauses never end")
}

/// The command running the `ants` executable `program` with none of the `ANTS_*` variables of this process, so what
/// the calling shell exports (`ANTS_CREDS`, `ANTS_CONFIG`, `ANTS_JS_DOMAIN`, `ANTS_ANT`, `ANTS_METRICS`, …) changes
/// nothing of what a test runs: a test sets the ones it means, but for `ANTS_HUMAN`, set to [`human`] as whom the CLI
/// acts without credentials. Its home is an empty scratch directory, one per test process, unless the test sets another: the credentials, config file and ants' homes of whoever runs the tests are
/// neither read nor written.
pub fn ants_command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    static HOME: OnceLock<PathBuf> = OnceLock::new();
    let home = HOME.get_or_init(|| scratch_dir("home"));
    let mut command = Command::new(program);
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(|name| name.starts_with("ANTS_")) {
            command.env_remove(name);
        }
    }
    command.env("HOME", home).env("USERPROFILE", home).env_remove("XDG_CONFIG_HOME").env_remove("XDG_DATA_HOME");
    command.env("ANTS_HUMAN", human().as_str());
    command
}

/// `config`, read in `dir`, with feature flag `js_ack_fc_v2` on, in its `feature_flags` block if it has one: a second
/// block would replace the first. A config naming the flag keeps its value, so a test can turn it off, and one whose
/// included files name it, as an `ants auth init` server.conf does, gets no block of its own, which would replace theirs.
fn with_ack_fc_v2(config: &str, dir: &Path) -> String {
    const BLOCK: &str = "feature_flags {";
    const FLAG: &str = "js_ack_fc_v2";
    if config.contains(FLAG) {
        return config.to_owned();
    }
    match config.find(BLOCK) {
        Some(at) => {
            let at = at + BLOCK.len();
            format!("{}\n  {FLAG}: true\n{}", &config[..at], &config[at..])
        }
        None if included(config, dir).any(|text| text.contains(FLAG)) => config.to_owned(),
        None => format!("{config}\nfeature_flags {{ {FLAG}: true }}\n"),
    }
}

/// The text of each file `config`, read in `dir`, includes.
fn included<'a>(config: &'a str, dir: &'a Path) -> impl Iterator<Item = String> + 'a {
    config
        .lines()
        .filter_map(|line| line.trim().strip_prefix("include "))
        .filter_map(|file| std::fs::read_to_string(dir.join(file.trim().trim_matches(['"', '\'']))).ok())
}

/// A nats-server with JetStream on a port of its choosing, its files in a scratch directory; stopped and removed on
/// drop.
pub struct NatsServer {
    child: Child,
    dir: PathBuf,
    pub url: String,
}

impl Drop for NatsServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl NatsServer {
    /// None when nats-server is not installed (see [`have`]).
    pub fn start() -> Option<Self> {
        Self::start_with(|_| String::new())
    }

    /// Like [`start`](Self::start), with configuration lines from `extra`, which gets the server's directory to put
    /// included files in.
    pub fn start_with(extra: impl FnOnce(&Path) -> String) -> Option<Self> {
        Self::spawn_with(|dir| format!("jetstream {{ store_dir: {:?} }}\n{}", dir.join("js"), extra(dir)))
    }

    /// Like [`start`](Self::start), listening on `port` of 127.0.0.1 (see [`free_port`]), for a client started first.
    pub fn start_on(port: u16) -> Option<Self> {
        Self::spawn(&format!("127.0.0.1:{port}"), |dir| format!("jetstream {{ store_dir: {:?} }}\n", dir.join("js")))
    }

    /// A nats-server whose whole configuration, JetStream included, comes from `conf`, which gets the server's
    /// directory, adding the listen address, ports file and v2 ack and flow control. None when nats-server is missing.
    pub fn spawn_with(conf: impl FnOnce(&Path) -> String) -> Option<Self> {
        // The server picks its own port and reports it in the ports file, so parallel tests cannot collide.
        Self::spawn("127.0.0.1:-1", conf)
    }

    /// Like [`spawn_with`](Self::spawn_with), listening on `port` of 127.0.0.1 (see [`free_port`]), so that a client
    /// connected to it reconnects after [`stop`](Self::stop) and [`start_again`](Self::start_again).
    pub fn spawn_on(port: u16, conf: impl FnOnce(&Path) -> String) -> Option<Self> {
        Self::spawn(&format!("127.0.0.1:{port}"), conf)
    }

    fn spawn(listen: &str, conf: impl FnOnce(&Path) -> String) -> Option<Self> {
        if !have("nats-server") {
            return None;
        }
        let dir = scratch_dir("nats");
        let path = dir.join("nats.conf");
        let config = format!("listen: {listen}\nports_file_dir: {dir:?}\n{}", conf(&dir));
        write_conf(&path, &with_ack_fc_v2(&config, &dir));
        let (child, url) = launch(&dir);
        Some(Self { child, dir, url })
    }

    /// Stop the server as a container's stop does (SIGTERM), letting it shut down gracefully, keeping its files for
    /// [`start_again`](Self::start_again).
    pub fn stop(&mut self) {
        let status = Command::new("kill").arg("-TERM").arg(self.child.id().to_string()).status().unwrap();
        assert!(status.success());
        self.child.wait().unwrap();
    }

    /// Start the server [`stop`](Self::stop)ped again on the same configuration and files. A server that picked its
    /// own port may get another one: [`url`](Self::url) follows.
    pub fn start_again(&mut self) {
        (self.child, self.url) = launch(&self.dir);
    }

    /// The server's directory, removed with it.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The server's process id, to signal it (SIGHUP reloads its configuration).
    pub fn pid(&self) -> u32 {
        self.child.id()
    }
}

/// Replace the nats-server configuration `path` with `text` at once (written beside it, then renamed over it), so a
/// server starting or reloading never reads it half written.
pub fn write_conf(path: &Path, text: &str) {
    let temporary = path.with_extension("conf.tmp");
    std::fs::write(&temporary, text).unwrap();
    std::fs::rename(&temporary, path).unwrap();
}

/// Start nats-server on the configuration in `dir`; the child and its client URL, from its ports file.
fn launch(dir: &Path) -> (Child, String) {
    let mut child = Command::new("nats-server")
        .arg("-c")
        .arg(dir.join("nats.conf"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let ports = dir.join(format!("nats-server_{}.ports", child.id()));
    let url = || {
        std::fs::read_to_string(&ports).ok().and_then(|json| {
            let ports: serde_json::Value = serde_json::from_str(&json).ok()?;
            Some(ports["nats"][0].as_str()?.to_owned())
        })
    };
    let mut started = None;
    if holds_within(Duration::from_secs(10), || {
        started = url();
        started.is_some()
    }) && let Some(url) = started
    {
        return (child, url);
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("nats-server did not start");
}

/// Write the executable file `path` holding `contents`, as a fake tool a test runs.
///
/// A child process writes it, never this one: a process another test thread forks keeps a copy of this process's
/// descriptors until it execs, and one still open on the file for writing makes running it fail with "Text file busy"
/// (ETXTBSY) on Linux.
#[cfg(unix)]
pub fn executable(path: &Path, contents: &str) {
    use std::io::Write as _;
    let mut child = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(contents.as_bytes()).unwrap();
    let status = child.wait().unwrap();
    assert!(status.success(), "writing {}: {status}", path.display());
}

/// A scripted stub of a CLI speaking JSON lines on stdio, such as a native harness protocol: a POSIX shell script that
/// plays blocks of lines from a script file and records what it gets.
///
/// Each start of the stub is a run, numbered from 1. A run plays the script `<stub>.script.<run>` if there is one, else
/// `<stub>.script`: block 0 when it starts, then block N after reading its Nth line of input, until its input ends. A
/// line of a block is printed to stdout as it is, except `!stderr TEXT`, printed to stderr, `!echo TEXT`, which prints
/// the line just read with its first character replaced by TEXT, `!sleep SECONDS`, `!sh COMMAND`, which runs a shell
/// command on no input, `!bg COMMAND`, which starts one in the background, a child of the stub, with neither input nor
/// output, and `!exit CODE`, which ends the run. Blocks are separated by `---` lines. The run records its
/// input lines, its arguments, its environment and its working directory beside the stub ([`StubCli::received`],
/// [`StubCli::args`], [`StubCli::env`], [`StubCli::cwd`]), and the end of its input ([`StubCli::ended`]).
#[cfg(unix)]
pub struct StubCli {
    path: PathBuf,
}

#[cfg(unix)]
const STUB_CLI: &str = r#"#!/bin/sh
stub=$0
run=$(( $(cat "$stub.runs" 2>/dev/null || echo 0) + 1 ))
echo "$run" > "$stub.runs"
script="$stub.script.$run"
[ -f "$script" ] || script="$stub.script"
log="$stub.log.$run"
: > "$log"
for arg in "$@"; do printf '%s\n' "$arg"; done > "$stub.args.$run"
env > "$stub.env.$run"
pwd > "$stub.cwd.$run"
play() {
    awk -v want="$1" '/^---$/ { n++; next } n == want' "$script" > "$stub.block.$run"
    while IFS= read -r line; do
        case "$line" in
        '!exit '*) exit "${line#!exit }" ;;
        '!stderr '*) printf '%s\n' "${line#!stderr }" >&2 ;;
        '!echo '*) printf '%s%s\n' "${line#!echo }" "${input#?}" ;;
        '!sleep '*) sleep "${line#!sleep }" ;;
        '!sh '*) sh -c "${line#!sh }" < /dev/null ;;
        '!bg '*) sh -c "${line#!bg }" < /dev/null > /dev/null 2>&1 & ;;
        *) printf '%s\n' "$line" ;;
        esac
    done < "$stub.block.$run"
}
n=0
play 0
while IFS= read -r input; do
    printf '%s\n' "$input" >> "$log"
    n=$((n + 1))
    play "$n"
done
: > "$stub.ended.$run"
"#;

#[cfg(unix)]
impl StubCli {
    /// A stub named `name` in `dir`, with an empty script.
    pub fn new(dir: &Path, name: &str) -> Self {
        let path = dir.join(name);
        executable(&path, STUB_CLI);
        let stub = Self { path };
        std::fs::write(stub.file("script"), "").unwrap();
        stub
    }

    /// Set the blocks run `run` plays, or every run without a script of its own when None.
    pub fn script<L: AsRef<str>>(&self, run: Option<usize>, blocks: &[impl AsRef<[L]>]) {
        let text: Vec<String> = blocks
            .iter()
            .map(|block| block.as_ref().iter().map(|line| format!("{}\n", line.as_ref())).collect())
            .collect();
        let file = match run {
            Some(run) => format!("script.{run}"),
            None => "script".to_owned(),
        };
        std::fs::write(self.file(&file), text.join("---\n")).unwrap();
    }

    /// The stub's executable.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// How many times it was started.
    pub fn runs(&self) -> usize {
        std::fs::read_to_string(self.file("runs")).map_or(0, |n| n.trim().parse().unwrap())
    }

    /// The lines of input run `run` read.
    pub fn received(&self, run: usize) -> Vec<String> {
        self.lines(&format!("log.{run}"))
    }

    /// The arguments run `run` was started with.
    pub fn args(&self, run: usize) -> Vec<String> {
        self.lines(&format!("args.{run}"))
    }

    /// The value of the environment variable `name` in run `run`.
    pub fn env(&self, run: usize, name: &str) -> Option<String> {
        let prefix = format!("{name}=");
        self.lines(&format!("env.{run}")).into_iter().find_map(|line| line.strip_prefix(&prefix).map(str::to_owned))
    }

    /// Whether the input of run `run` ended, as it does when the process starting the stub closes its stdin.
    pub fn ended(&self, run: usize) -> bool {
        self.file(&format!("ended.{run}")).exists()
    }

    /// The working directory of run `run`.
    pub fn cwd(&self, run: usize) -> PathBuf {
        self.lines(&format!("cwd.{run}")).concat().into()
    }

    fn file(&self, suffix: &str) -> PathBuf {
        let mut name = self.path.as_os_str().to_owned();
        name.push(format!(".{suffix}"));
        name.into()
    }

    fn lines(&self, suffix: &str) -> Vec<String> {
        std::fs::read_to_string(self.file(suffix)).unwrap_or_default().lines().map(str::to_owned).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_stub_cli_plays_a_block_per_line_read() {
        use std::io::Write as _;
        let dir = scratch_dir("stub-cli");
        let stub = StubCli::new(&dir, "cli");
        stub.script(None, &[&["ready"][..], &["!stderr oops", "one"], &["!exit 3"]]);
        stub.script(Some(2), &[["second"]]);
        let run = |input: &str| {
            let mut child = Command::new(stub.path())
                .arg("--flag")
                .env("STUB_VAR", "set")
                .current_dir(&dir)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
            child.wait_with_output().unwrap()
        };
        let first = run("a\nb\nc\n");
        assert_eq!(String::from_utf8_lossy(&first.stdout), "ready\none\n");
        assert_eq!(String::from_utf8_lossy(&first.stderr), "oops\n");
        assert_eq!(first.status.code(), Some(3), "ended by the third block");
        assert_eq!(stub.received(1), ["a", "b"]);
        assert_eq!(String::from_utf8_lossy(&run("x\n").stdout), "second\n", "its own script");
        assert_eq!(stub.runs(), 2);
        assert_eq!(stub.args(1), ["--flag"]);
        assert_eq!(stub.env(1, "STUB_VAR").as_deref(), Some("set"));
        assert_eq!(stub.cwd(1).canonicalize().unwrap(), dir.canonicalize().unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_free_port_is_handed_out_once_and_locked_against_other_processes() {
        let (a, b) = (free_port(), free_port());
        assert_ne!(a, b);
        assert!(RESERVED_PORTS.contains(&a) && RESERVED_PORTS.contains(&b), "{a} {b}");
        let lock = File::open(test_tmp().join("ports").join(a.to_string())).unwrap();
        assert!(lock.try_lock().is_err(), "another process cannot take port {a}");
    }

    #[test]
    fn the_ack_flag_joins_the_feature_flags_block_a_config_has() {
        let dir = Path::new("/nonexistent");
        let config = with_ack_fc_v2("jetstream {}\nfeature_flags { js_api_reply_v2: true }\n", dir);
        assert_eq!(config.matches("feature_flags").count(), 1, "{config}");
        assert!(config.contains("js_ack_fc_v2: true") && config.contains("js_api_reply_v2: true"), "{config}");
        assert!(with_ack_fc_v2("jetstream {}\n", dir).ends_with("feature_flags { js_ack_fc_v2: true }\n"));
    }

    #[test]
    fn a_config_naming_the_ack_flag_keeps_its_value() {
        let config = "jetstream {}\nfeature_flags { js_ack_fc_v2: false }\n";
        assert_eq!(with_ack_fc_v2(config, Path::new("/nonexistent")), config);
    }

    #[test]
    fn a_config_including_the_ack_flag_gets_no_block_of_its_own() {
        let dir = scratch_dir("ack-flag");
        std::fs::create_dir_all(dir.join("auth")).unwrap();
        let flags = "feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true }\n";
        std::fs::write(dir.join("auth/server.conf"), flags).unwrap();
        let config = "jetstream {}\ninclude \"auth/server.conf\"\n";
        assert_eq!(with_ack_fc_v2(config, &dir), config, "a block of its own would replace the included one");
        // A block of the config's own replaces the included one, so it takes the flag too.
        let own = with_ack_fc_v2(&format!("{config}feature_flags {{ js_api_reply_v2: true }}\n"), &dir);
        assert_eq!(own.matches("js_ack_fc_v2: true").count(), 1, "{own}");
        remove_scratch(&dir);
    }

    #[test]
    fn a_blocking_wait_returns_as_the_condition_holds_and_gives_up_at_its_limit() {
        let start = std::time::Instant::now();
        let mut checks = 0;
        assert!(holds_within(Duration::from_secs(10), || {
            checks += 1;
            checks == 4
        }));
        assert!(start.elapsed() < Duration::from_secs(1), "polled at growing pauses from 2 ms: {:?}", start.elapsed());
        assert!(!holds_within(Duration::from_millis(50), || false));
    }

    #[tokio::test]
    async fn an_async_wait_ends_with_its_condition_and_panics_at_its_limit() {
        let mut checks = 0;
        eventually("the fourth check", async || {
            checks += 1;
            checks == 4
        })
        .await;
        let late = tokio::spawn(eventually_within(Duration::from_millis(30), "never", async || false));
        assert!(late.await.unwrap_err().is_panic());
    }
}
