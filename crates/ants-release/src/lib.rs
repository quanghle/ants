//! Lean release installation shared by the CLI and operator binaries.

use std::cmp::Ordering;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use serde::Deserialize;

pub mod http;

/// The repository publishing the releases, `owner/name`.
const REPO: &str = "quanghle/ants";
const API_URL: &str = "https://api.github.com";
/// Exit status of `ants update --check` when a newer release is out.
pub const AVAILABLE_EXIT_CODE: i32 = 10;
/// Longest answer of the GitHub API read.
const MAX_ANSWER: usize = 1024 * 1024;
/// Largest archive downloaded.
const MAX_ARCHIVE: usize = 256 * 1024 * 1024;
const API_TIMEOUT: Duration = Duration::from_secs(30);
const DOWNLOAD_TIMEOUT: Duration = Duration::from_mins(10);
const SMOKE_TIMEOUT: Duration = Duration::from_secs(30);
const SUMS: &str = "SHA256SUMS";
const NATS_EXE: &str = if cfg!(windows) { "nats-server.exe" } else { "nats-server" };

#[derive(clap::Args, Debug)]
pub struct UpdateArgs {
    /// Only tell whether a newer release is out: exit status 0 when up to date, 10 when one is.
    #[arg(long)]
    pub check: bool,
    /// Install this release (a tag such as v0.2.0) rather than the latest, even when not newer.
    #[arg(long, value_name = "TAG")]
    pub version: Option<String>,
    /// Consider pre-releases too.
    #[arg(long)]
    pub pre: bool,
}

/// A release's version: `vMAJOR.MINOR.PATCH[-PRE][+BUILD]`, ordered as semantic versions are (build ignored).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    core: [u64; 3],
    pre: Vec<Ident>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Ident {
    // Before `Alpha`: numeric identifiers sort below alphanumeric ones.
    Num(u64),
    Alpha(String),
}

impl Version {
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.strip_prefix('v').unwrap_or(text);
        let text = text.split_once('+').map_or(text, |(version, _)| version);
        let (core, pre) = match text.split_once('-') {
            Some((core, pre)) => (core, Some(pre)),
            None => (text, None),
        };
        let mut numbers = core.split('.').map(|n| n.parse::<u64>().ok());
        let core = [numbers.next()??, numbers.next()??, numbers.next()??];
        if numbers.next().is_some() {
            return None;
        }
        let pre = match pre {
            Some(pre) => pre
                .split('.')
                .map(|id| match id.parse() {
                    _ if id.is_empty() => None,
                    Ok(n) => Some(Ident::Num(n)),
                    Err(_) => Some(Ident::Alpha(id.to_owned())),
                })
                .collect::<Option<_>>()?,
            None => Vec::new(),
        };
        Some(Self { core, pre })
    }

    /// The version of this executable.
    pub fn running() -> Self {
        Self::parse(env!("CARGO_PKG_VERSION")).expect("the package version is a semantic version")
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.core.cmp(&other.core).then_with(|| match (self.pre.is_empty(), other.pre.is_empty()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => self.pre.cmp(&other.pre),
        })
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [major, minor, patch] = self.core;
        write!(f, "v{major}.{minor}.{patch}")?;
        for (i, id) in self.pre.iter().enumerate() {
            f.write_str(if i == 0 { "-" } else { "." })?;
            match id {
                Ident::Num(n) => write!(f, "{n}")?,
                Ident::Alpha(s) => f.write_str(s)?,
            }
        }
        Ok(())
    }
}

/// A release as the GitHub API lists it.
#[derive(Debug, Clone, Deserialize)]
pub struct Release {
    pub tag_name: String,
    #[serde(default)]
    draft: bool,
    #[serde(default)]
    prerelease: bool,
    #[serde(default)]
    assets: Vec<Asset>,
}

#[derive(Debug, Clone, Deserialize)]
struct Asset {
    name: String,
    browser_download_url: String,
}

impl Release {
    pub fn version(&self) -> Option<Version> {
        Version::parse(&self.tag_name)
    }
}

/// The release target this executable was built for, as the release archives name it; none for a target without
/// releases.
pub fn target() -> Option<&'static str> {
    if cfg!(all(target_arch = "x86_64", target_os = "linux", target_env = "gnu")) {
        Some("x86_64-unknown-linux-gnu")
    } else if cfg!(all(target_arch = "aarch64", target_os = "linux", target_env = "gnu")) {
        Some("aarch64-unknown-linux-gnu")
    } else if cfg!(all(target_arch = "aarch64", target_os = "macos")) {
        Some("aarch64-apple-darwin")
    } else if cfg!(all(target_arch = "x86_64", target_os = "windows", target_env = "msvc")) {
        Some("x86_64-pc-windows-msvc")
    } else {
        None
    }
}

/// The name of the archive of `tag` for `target`, as the release workflow packs it.
fn archive_name(tag: &str, target: &str, package: &str) -> String {
    let extension = if target.contains("windows") { "zip" } else { "tar.gz" };
    format!("ants-{package}-{tag}-{target}.{extension}")
}

/// The archive of `release` for `target` and the release's `SHA256SUMS`.
fn assets<'a>(release: &'a Release, target: &str, package: &str) -> Result<(&'a Asset, &'a Asset)> {
    let name = archive_name(&release.tag_name, target, package);
    let find = |name: &str| release.assets.iter().find(|a| a.name == name);
    let archive = find(&name).with_context(|| format!("release {} has no {name}", release.tag_name))?;
    let sums = find(SUMS).with_context(|| format!("release {} has no {SUMS}", release.tag_name))?;
    Ok((archive, sums))
}

/// The SHA-256 digest `sums`, a `sha256sum` listing, gives for the file `name`.
fn expected_digest(sums: &str, name: &str) -> Result<Vec<u8>> {
    let line = sums
        .lines()
        .filter_map(|line| line.split_once(char::is_whitespace))
        .find(|(_, file)| file.trim_start().trim_start_matches('*') == name);
    let (digest, _) = line.with_context(|| format!("{SUMS} lists no {name}"))?;
    let digest = data_encoding::HEXLOWER_PERMISSIVE
        .decode(digest.as_bytes())
        .ok()
        .filter(|d| d.len() == 32)
        .with_context(|| format!("{SUMS} gives a malformed digest for {name}"))?;
    Ok(digest)
}

/// Check `bytes`, the file `name`, against the digest `sums` lists for it.
pub fn verify(bytes: &[u8], name: &str, sums: &str) -> Result<()> {
    let expected = expected_digest(sums, name)?;
    let actual = ring::digest::digest(&ring::digest::SHA256, bytes);
    if actual.as_ref() != expected.as_slice() {
        bail!(
            "{name} does not match its SHA-256 digest in {SUMS} (expected {}, got {})",
            data_encoding::HEXLOWER.encode(&expected),
            data_encoding::HEXLOWER.encode(actual.as_ref())
        );
    }
    Ok(())
}

/// Why an update may not replace the executable `exe`, with the command to run instead: it was installed by `cargo
/// install` into `cargo_bin`.
fn refusal(exe: &Path, cargo_bin: Option<&Path>) -> Option<String> {
    let cargo_bin = cargo_bin?;
    exe.parent().is_some_and(|dir| dir == cargo_bin).then(|| {
        format!(
            "{} was installed by cargo install; update it the same way: cargo install --locked --git \
             https://github.com/{REPO} {}",
            exe.display(),
            exe_name(exe).unwrap_or("ants").trim_end_matches(".exe"),
        )
    })
}

/// `$CARGO_HOME/bin`, else `~/.cargo/bin`, as found on disk.
fn cargo_bin() -> Option<PathBuf> {
    let home =
        std::env::var_os("CARGO_HOME").map(PathBuf::from).or_else(|| Some(std::env::home_dir()?.join(".cargo")))?;
    home.join("bin").canonicalize().ok()
}

async fn api<T: serde::de::DeserializeOwned>(path: &str) -> Result<T> {
    let url = format!("{API_URL}/repos/{REPO}{path}");
    let headers = [("accept", "application/vnd.github+json".to_owned())];
    let body = tokio::time::timeout(API_TIMEOUT, http::download(&url, &headers, MAX_ANSWER))
        .await
        .context("GitHub did not answer in time")?
        .with_context(|| format!("asking GitHub for the releases of {REPO}"))?;
    serde_json::from_slice(&body).with_context(|| format!("GitHub's answer for {path}"))
}

/// The release tagged `tag`, else the newest one, a pre-release only if `pre`.
pub async fn resolve(tag: Option<&str>, pre: bool) -> Result<Release> {
    if let Some(tag) = tag {
        let tag = if tag.starts_with('v') { tag.to_owned() } else { format!("v{tag}") };
        return api(&format!("/releases/tags/{tag}")).await.with_context(|| format!("finding release {tag}"));
    }
    let releases: Vec<Release> = api("/releases?per_page=100").await?;
    newest(releases, pre).with_context(|| format!("no release of {REPO} is published"))
}

/// The newest of `releases` that is published, a pre-release only if `pre`.
fn newest(releases: Vec<Release>, pre: bool) -> Option<Release> {
    releases
        .into_iter()
        .filter(|r| !r.draft && (pre || !r.prerelease))
        .filter_map(|r| Some((r.version()?, r)))
        .max_by(|(a, _), (b, _)| a.cmp(b))
        .map(|(_, r)| r)
}

/// The executable to replace, its real path: refused when `cargo install` put it there or this target has no
/// releases.
pub fn executable() -> Result<PathBuf> {
    let exe = std::env::current_exe().and_then(|exe| exe.canonicalize()).context("finding the ants executable")?;
    if let Some(refused) = refusal(&exe, cargo_bin().as_deref()) {
        bail!("{refused}");
    }
    if target().is_none() {
        bail!(
            "no release is built for this platform ({} {}); build from source: cargo install --locked --git \
             https://github.com/{REPO} ants",
            std::env::consts::OS,
            std::env::consts::ARCH
        );
    }
    Ok(exe)
}

/// A directory for the files of an update or download, removed when dropped.
pub struct Scratch(PathBuf);

impl Scratch {
    /// A new, empty directory at `path`, anything there before removed.
    pub fn create(path: PathBuf) -> std::io::Result<Self> {
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// One beside the executable `exe`, for an update.
    fn beside(exe: &Path) -> Result<Self> {
        let dir = exe.parent().context("the executable's directory")?;
        let scratch = dir.join(format!(".ants-update-{}", std::process::id()));
        match Self::create(scratch.clone()) {
            Ok(scratch) => Ok(scratch),
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                let command: Vec<String> =
                    std::iter::once(exe.display().to_string()).chain(std::env::args().skip(1)).collect();
                let how = if cfg!(windows) { "from an administrator's prompt:" } else { "as root: sudo" };
                bail!("{} is not writable; run the update {how} {}", dir.display(), command.join(" "))
            }
            Err(e) => Err(e).with_context(|| format!("creating {}", scratch.display())),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Install `release` in place of `exe`: download its archive for this target, check it against `SHA256SUMS`, unpack
/// it, run its binaries with `--version`, then replace them beside `exe`. All binaries are checked before replacing
/// any. The nats-server the archive holds goes beside `exe` first, unless one as new is there: returned when it went.
pub async fn install(release: &Release, exe: &Path) -> Result<Option<NatsServer>> {
    let target = target().context("no release is built for this platform")?;
    let name = exe_name(exe)?;
    let package = package(name);
    let (archive, sums) = assets(release, target, package)?;
    let scratch = Scratch::beside(exe)?;
    let fetch = async |asset: &Asset, limit| {
        tokio::time::timeout(DOWNLOAD_TIMEOUT, http::download(&asset.browser_download_url, &[], limit))
            .await
            .with_context(|| format!("downloading {} took too long", asset.name))?
            .with_context(|| format!("downloading {}", asset.name))
    };
    let sums = fetch(sums, MAX_ANSWER).await?;
    let bytes = fetch(archive, MAX_ARCHIVE).await?;
    verify(&bytes, &archive.name, &String::from_utf8_lossy(&sums))?;
    let packed = scratch.0.join(&archive.name);
    std::fs::write(&packed, &bytes).with_context(|| format!("writing {}", packed.display()))?;
    let unpacked = unpack(&packed, &scratch.0).await?;
    let binaries = stage_binaries(&unpacked, &scratch.0, exe, release).await?;
    if package != "cli" && !unpacked.join(NATS_EXE).is_file() {
        bail!("{} holds no {}", archive.name, NATS_EXE);
    }
    let nats_server = if package == "cli" { None } else { stage_nats_server(&unpacked, &scratch.0, exe).await? };
    let mut replacements = Vec::new();
    if let Some(nats_server) = &nats_server {
        replacements.push((nats_server.staged.clone(), nats_server.path.clone()));
    }
    replacements.extend(binaries);
    replace_all(&replacements)?;
    Ok(nats_server)
}

/// The archive containing `name`, and its binaries, in replacement order (the running one last).
fn package(name: &str) -> &'static str {
    match name.trim_end_matches(".exe") {
        "ants-server" => "server",
        "ants-node" => "node",
        _ => "cli",
    }
}

fn package_binaries(name: &str) -> &'static [&'static str] {
    match package(name) {
        "server" => &["ants", "ants-node", "ants-server"],
        "node" => &["ants", "ants-node"],
        _ => &["ants"],
    }
}

fn platform_name(name: &str) -> String {
    if cfg!(windows) { format!("{name}.exe") } else { name.to_owned() }
}

async fn stage_binaries(
    unpacked: &Path,
    scratch: &Path,
    exe: &Path,
    release: &Release,
) -> Result<Vec<(PathBuf, PathBuf)>> {
    let name = exe_name(exe)?;
    let mut staged = Vec::new();
    for &binary in package_binaries(name) {
        let filename = platform_name(binary);
        let destination = if filename == name { exe.to_owned() } else { exe.with_file_name(&filename) };
        let source = unpacked.join(&filename);
        let target = scratch.join(&filename);
        std::fs::rename(&source, &target).with_context(|| format!("the archive holds no {filename}"))?;
        prepare(&target, &destination)?;
        smoke_test(&target, release).await?;
        staged.push((target, destination));
    }
    Ok(staged)
}

/// The nats-server of a release, put beside the ants executable.
#[derive(Debug)]
pub struct NatsServer {
    staged: PathBuf,
    /// Where it went.
    pub path: PathBuf,
    /// The version of the one it replaced, none when there was none.
    was: Option<Version>,
    version: Version,
}

impl fmt::Display for NatsServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "nats-server {} at {}", self.version, self.path.display())?;
        match &self.was {
            Some(was) => write!(f, " (was {was})"),
            None => Ok(()),
        }
    }
}

/// Stage in `scratch` the nats-server of the release unpacked in `unpacked`, to go beside `exe`: none when the
/// archive holds none, or the one there is as new or does not tell its version. The archive digest authenticates the
/// bundled version; it need not match the pin of the updater, which may itself be older or newer.
async fn stage_nats_server(unpacked: &Path, scratch: &Path, exe: &Path) -> Result<Option<NatsServer>> {
    let bundled = unpacked.join(NATS_EXE);
    if !bundled.is_file() {
        return Ok(None);
    }
    let path = exe.with_file_name(NATS_EXE);
    let staged = scratch.join(NATS_EXE);
    std::fs::rename(&bundled, &staged).with_context(|| format!("staging {}", staged.display()))?;
    prepare(&staged, &path)?;
    let version = nats_version(&staged).await.context("the release's nats-server failed its check")?;
    let was = if path.exists() {
        match nats_version(&path).await {
            Ok(was) => Some(was),
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), "keeping the nats-server beside ants");
                return Ok(None);
            }
        }
    } else {
        None
    };
    if was.as_ref().is_some_and(|was| *was >= version) {
        return Ok(None);
    }
    Ok(Some(NatsServer { staged, path, was, version }))
}

fn exe_name(exe: &Path) -> Result<&'static str> {
    match exe.file_name().and_then(|name| name.to_str()) {
        Some("ants") => Ok("ants"),
        Some("ants.exe") => Ok("ants.exe"),
        Some("ants-node") => Ok("ants-node"),
        Some("ants-node.exe") => Ok("ants-node.exe"),
        Some("ants-server") => Ok("ants-server"),
        Some("ants-server.exe") => Ok("ants-server.exe"),
        _ => bail!("the release has no binary for {}", exe.display()),
    }
}

/// Unpack the archive `packed` into `into` with the system's `tar` (bsdtar on Windows, which reads zip too): the
/// directory holding its files.
pub async fn unpack(packed: &Path, into: &Path) -> Result<PathBuf> {
    let output = tokio::process::Command::new("tar")
        .arg(if cfg!(windows) { "-xf" } else { "-xzf" })
        .arg(packed)
        .arg("-C")
        .arg(into)
        .kill_on_drop(true)
        .output()
        .await
        .context("running tar to unpack the release")?;
    if !output.status.success() {
        bail!(
            "tar failed to unpack the release ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    let name = packed.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let dir = name.trim_end_matches(".zip").trim_end_matches(".tar.gz");
    Ok(into.join(dir))
}

/// Give `staged` the permissions of `exe`, executable, and flush it to disk.
pub fn prepare(staged: &Path, exe: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(exe).map_or(0o755, |m| m.permissions().mode()) | 0o111;
        std::fs::set_permissions(staged, std::fs::Permissions::from_mode(mode & 0o7777))?;
    }
    #[cfg(not(unix))]
    let _ = exe;
    std::fs::File::open(staged).and_then(|f| f.sync_all()).with_context(|| format!("flushing {}", staged.display()))
}

/// Run `staged --version`, which must name the version of `release`.
async fn smoke_test(staged: &Path, release: &Release) -> Result<()> {
    let run = tokio::process::Command::new(staged).arg("--version").kill_on_drop(true).output();
    let output = tokio::time::timeout(SMOKE_TIMEOUT, run)
        .await
        .context("the new binary did not answer --version in time")?
        .context("running the new binary")?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let name = exe_name(staged)?;
    let prefix = format!("{} ", name.trim_end_matches(".exe"));
    let version = printed.trim().strip_prefix(&prefix).unwrap_or_default();
    if !output.status.success() || version.is_empty() || Version::parse(version).as_ref() != release.version().as_ref()
    {
        bail!(
            "the new binary failed its check: `{name} --version` gave {:?} ({}), not {}",
            printed.trim(),
            output.status,
            release.tag_name
        );
    }
    Ok(())
}

/// Rename `staged` over `exe` in one step. Windows does not replace a running executable, so one there is first
/// renamed aside to `<exe>.old`, which `remove_old` deletes on a later run.
fn replace(staged: &Path, exe: &Path) -> Result<()> {
    if cfg!(windows) && exe.exists() {
        let old = old_path(exe);
        match std::fs::remove_file(&old) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => bail!("removing {} left by the last update, still running: {e}", old.display()),
        }
        std::fs::rename(exe, &old).with_context(|| format!("renaming {} aside", exe.display()))?;
        if let Err(e) = std::fs::rename(staged, exe) {
            if let Err(restoring) = std::fs::rename(&old, exe) {
                tracing::warn!(error = %restoring, "restoring {} from {}", exe.display(), old.display());
            }
            return Err(e).with_context(|| format!("replacing {}", exe.display()));
        }
        return Ok(());
    }
    std::fs::rename(staged, exe).with_context(|| format!("replacing {}", exe.display()))
}

fn old_path(exe: &Path) -> PathBuf {
    let mut old = exe.as_os_str().to_owned();
    old.push(".old");
    PathBuf::from(old)
}

fn replace_all(replacements: &[(PathBuf, PathBuf)]) -> Result<()> {
    let mut backups = Vec::new();
    for (staged, destination) in replacements {
        let backup = if destination.exists() {
            let backup = staged.with_file_name(format!(
                ".{}.backup-{}",
                std::process::id(),
                destination.file_name().unwrap_or_default().to_string_lossy()
            ));
            std::fs::copy(destination, &backup).with_context(|| format!("backing up {}", destination.display()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let mode = std::fs::metadata(destination)?.permissions().mode();
                std::fs::set_permissions(&backup, std::fs::Permissions::from_mode(mode))?;
            }
            Some(backup)
        } else {
            None
        };
        backups.push(backup);
    }
    for (index, (staged, destination)) in replacements.iter().enumerate() {
        if let Err(error) = replace(staged, destination) {
            for ((_, destination), backup) in replacements.iter().zip(&backups).take(index + 1).rev() {
                let restored = if let Some(backup) = backup {
                    replace(backup, destination)
                } else {
                    std::fs::remove_file(destination)
                        .or_else(|e| if e.kind() == std::io::ErrorKind::NotFound { Ok(()) } else { Err(e) })
                        .map_err(Into::into)
                };
                if let Err(restoring) = restored {
                    tracing::error!(error = %format!("{restoring:#}"), "restoring {}", destination.display());
                }
            }
            return Err(error);
        }
    }
    Ok(())
}

async fn nats_version(exe: &Path) -> Result<Version> {
    let run = tokio::process::Command::new(exe).arg("--version").kill_on_drop(true).output();
    let output = tokio::time::timeout(SMOKE_TIMEOUT, run)
        .await
        .with_context(|| format!("{} did not answer --version in time", exe.display()))?
        .with_context(|| format!("running {} --version", exe.display()))?;
    let printed = String::from_utf8_lossy(&output.stdout);
    let version = printed.trim().strip_prefix("nats-server: ").and_then(Version::parse);
    match version {
        Some(version) if output.status.success() => Ok(version),
        _ => bail!("`{} --version` gave {:?} ({})", exe.display(), printed.trim(), output.status),
    }
}

/// Delete the executables an earlier update renamed aside, ants and nats-server, once nothing runs them.
#[cfg(windows)]
pub fn remove_old() {
    if let Ok(exe) = std::env::current_exe() {
        // Each fails while it still runs, or when none is left; the next start tries again.
        let _ = std::fs::remove_file(old_path(&exe));
        if exe
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("ants-node") || name.starts_with("ants-server"))
        {
            let _ = std::fs::remove_file(old_path(&exe.with_file_name(NATS_EXE)));
        }
    }
}

fn update_binary(exe: Option<&Path>) -> &'static str {
    exe.and_then(|exe| exe_name(exe).ok()).unwrap_or("ants").trim_end_matches(".exe")
}

/// `ants update`, or the corresponding command of the operator executable.
pub async fn run(args: UpdateArgs) -> Result<(Option<PathBuf>, bool, bool)> {
    let running = Version::running();
    let release = resolve(args.version.as_deref(), args.pre).await?;
    let version = release.version().with_context(|| format!("release tag {} is not a version", release.tag_name))?;
    let exe = std::env::current_exe().ok();
    let binary = update_binary(exe.as_deref());
    if args.check {
        if available_exit(&running, &version).is_some() {
            println!("{binary} {version} is available (running {running}); `{binary} update` installs it");
            return Ok((None, true, false));
        }
        println!("{binary} {running} is up to date (latest release {version})");
        return Ok((None, false, false));
    }
    if args.version.is_none() && version <= running {
        println!("{binary} {running} is up to date (latest release {version})");
        return Ok((None, false, false));
    }
    let exe = executable()?;
    let nats_server = install(&release, &exe).await?;
    println!("installed {binary} {version} at {} (was {running})", exe.display());
    if let Some(nats_server) = &nats_server {
        println!("installed {nats_server}");
    }
    Ok((nats_server.map(|n| n.path), false, true))
}

/// The exit status `ants update --check` uses for an available release.
pub fn available_exit(running: &Version, latest: &Version) -> Option<i32> {
    (latest > running).then_some(AVAILABLE_EXIT_CODE)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(text: &str) -> Version {
        Version::parse(text).unwrap()
    }

    fn release(tag: &str, prerelease: bool, assets: &[&str]) -> Release {
        Release {
            tag_name: tag.to_owned(),
            draft: false,
            prerelease,
            assets: assets
                .iter()
                .map(|name| Asset { name: (*name).to_owned(), browser_download_url: format!("https://x/{name}") })
                .collect(),
        }
    }

    #[test]
    fn versions_order_as_semantic_versions() {
        let ordered = ["v0.1.0", "v0.2.0-alpha", "v0.2.0-alpha.1", "v0.2.0-alpha.beta", "v0.2.0-rc.2", "v0.2.0-rc.10"];
        for pair in ordered.windows(2) {
            assert!(v(pair[0]) < v(pair[1]), "{} < {}", pair[0], pair[1]);
        }
        assert!(v("v0.2.0-rc.10") < v("0.2.0"));
        assert!(v("v0.10.0") > v("v0.9.9"));
        assert_eq!(v("v1.2.3+build.5"), v("1.2.3"));
        assert_eq!(v("v0.2.0-rc.1").to_string(), "v0.2.0-rc.1");
        for bad in ["", "v1", "v1.2", "v1.2.3.4", "v1.x.3", "v1.2.3-", "v1.2.3-a..b", "latest"] {
            assert!(Version::parse(bad).is_none(), "{bad}");
        }
        assert_eq!(available_exit(&v("v0.2.0"), &v("v0.3.0")), Some(10));
        assert_eq!(available_exit(&v("v0.3.0"), &v("v0.2.0")), None);
    }

    #[test]
    fn update_names_the_running_binary_not_the_cli_of_an_operator_archive() {
        assert_eq!(update_binary(Some(Path::new("/bin/ants"))), "ants");
        assert_eq!(update_binary(Some(Path::new("/bin/ants.exe"))), "ants");
        assert_eq!(update_binary(Some(Path::new("/bin/ants-node"))), "ants-node");
        assert_eq!(update_binary(Some(Path::new("/bin/ants-node.exe"))), "ants-node");
        assert_eq!(update_binary(Some(Path::new("/bin/ants-server"))), "ants-server");
        assert_eq!(update_binary(Some(Path::new("/bin/ants-server.exe"))), "ants-server");
    }

    #[test]
    fn the_newest_published_release_wins_pre_releases_only_when_asked() {
        let mut draft = release("v9.0.0", false, &[]);
        draft.draft = true;
        let releases = vec![
            release("v0.1.0", false, &[]),
            release("v0.3.0-rc.1", true, &[]),
            release("v0.2.0", false, &[]),
            release("nightly", true, &[]),
            draft,
        ];
        assert_eq!(newest(releases.clone(), false).unwrap().tag_name, "v0.2.0");
        assert_eq!(newest(releases, true).unwrap().tag_name, "v0.3.0-rc.1");
        assert!(newest(vec![], false).is_none());
    }

    #[test]
    fn the_archive_for_the_target_is_picked_with_the_checksums() {
        let tag = "v0.1.0";
        let names: Vec<String> = [
            ("aarch64-apple-darwin", "cli"),
            ("aarch64-apple-darwin", "node"),
            ("aarch64-apple-darwin", "server"),
            ("x86_64-unknown-linux-gnu", "node"),
            ("x86_64-pc-windows-msvc", "cli"),
        ]
        .iter()
        .map(|(target, package)| archive_name(tag, target, package))
        .chain([SUMS.to_owned()])
        .collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let full = release(tag, false, &names);
        let (archive, sums) = assets(&full, "x86_64-pc-windows-msvc", "cli").unwrap();
        assert_eq!((archive.name.as_str(), sums.name.as_str()), ("ants-cli-v0.1.0-x86_64-pc-windows-msvc.zip", SUMS));
        for package in ["cli", "node", "server"] {
            let (archive, _) = assets(&full, "aarch64-apple-darwin", package).unwrap();
            assert_eq!(archive.name, format!("ants-{package}-v0.1.0-aarch64-apple-darwin.tar.gz"));
        }

        let missing = assets(&full, "aarch64-unknown-linux-gnu", "node").unwrap_err().to_string();
        assert!(missing.contains("no ants-node-v0.1.0-aarch64-unknown-linux-gnu.tar.gz"), "{missing}");
        let unsummed = release(tag, false, &names[..1]);
        assert!(assets(&unsummed, "aarch64-apple-darwin", "cli").unwrap_err().to_string().contains(SUMS));
    }

    #[test]
    fn an_archive_is_checked_against_its_listed_digest() {
        let bytes = b"archive bytes";
        let digest = data_encoding::HEXLOWER.encode(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
        let other = "0".repeat(64);
        let sums = format!("{other}  ants-other.tar.gz\n{digest}  ants-a.tar.gz\n{other} *ants-b.zip\n");
        verify(bytes, "ants-a.tar.gz", &sums).unwrap();
        let mismatch = verify(bytes, "ants-b.zip", &sums).unwrap_err().to_string();
        assert!(mismatch.contains("does not match"), "{mismatch}");
        let unlisted = verify(bytes, "ants-c.zip", &sums).unwrap_err().to_string();
        assert!(unlisted.contains("lists no ants-c.zip"), "{unlisted}");
        let malformed = verify(bytes, "x", "abc  x\n").unwrap_err().to_string();
        assert!(malformed.contains("malformed"), "{malformed}");
        assert_eq!(expected_digest(&sums.to_uppercase().replace("ANTS-A.TAR.GZ", "a"), "a").unwrap().len(), 32);
    }

    #[test]
    fn an_executable_from_cargo_install_is_refused() {
        let cargo_bin = Path::new("/home/me/.cargo/bin");
        let refused = refusal(&cargo_bin.join("ants"), Some(cargo_bin)).unwrap();
        assert!(refused.contains("cargo install --locked --git https://github.com/quanghle/ants ants"), "{refused}");
        let refused = refusal(&cargo_bin.join("ants-node"), Some(cargo_bin)).unwrap();
        assert!(refused.ends_with("ants-node"), "{refused}");
        assert!(refusal(Path::new("/home/me/.local/bin/ants"), Some(cargo_bin)).is_none());
        assert!(refusal(&cargo_bin.join("ants"), None).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_companion_replacement_rolls_back_the_earlier_files() {
        let dir = ants_test_support::scratch_dir("update-rollback");
        let scratch = dir.join("scratch");
        let bin = dir.join("bin");
        std::fs::create_dir_all(&scratch).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        let first = bin.join("ants");
        let second = bin.join("ants-node");
        std::fs::write(&first, "old").unwrap();
        std::fs::write(&second, "other").unwrap();
        let staged = scratch.join("ants");
        std::fs::write(&staged, "new").unwrap();
        let result = replace_all(&[(staged, first.clone()), (scratch.join("missing"), second.clone())]);
        assert!(result.is_err());
        assert_eq!(std::fs::read_to_string(&first).unwrap(), "old");
        assert_eq!(std::fs::read_to_string(&second).unwrap(), "other");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn updates_select_the_running_package_from_the_archive() {
        for name in ["ants", "ants-node", "ants-server", "ants.exe", "ants-node.exe", "ants-server.exe"] {
            assert_eq!(exe_name(Path::new(name)).unwrap(), name);
        }
        assert!(exe_name(Path::new("other")).unwrap_err().to_string().contains("no binary"));
        assert_eq!(package_binaries("ants"), ["ants"]);
        assert_eq!(package_binaries("ants-node"), ["ants", "ants-node"]);
        assert_eq!(package_binaries("ants-server"), ["ants", "ants-node", "ants-server"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn review_an_update_refuses_missing_companions_but_accepts_a_newer_nats_pin() {
        let dir = ants_test_support::scratch_dir("update-contract");
        let (unpacked, scratch, bin) = (dir.join("unpacked"), dir.join("scratch"), dir.join("bin"));
        for path in [&unpacked, &scratch, &bin] {
            std::fs::create_dir_all(path).unwrap();
        }
        let release = release("v0.1.0", false, &[]);
        let fake = |name: &str, version: &str| {
            ants_test_support::executable(&unpacked.join(name), &format!("#!/bin/sh\necho '{name} {version}'\n"));
        };
        fake("ants-server", "0.1.0");
        let failure = stage_binaries(&unpacked, &scratch, &bin.join("ants-server"), &release).await.unwrap_err();
        assert!(format!("{failure:#}").contains("archive holds no ants"), "{failure:#}");
        assert!(!bin.join("ants-server").exists());
        let nats = unpacked.join("nats-server");
        let newer = "v99.0.0";
        ants_test_support::executable(&nats, &format!("#!/bin/sh\necho 'nats-server: {newer}'\n"));
        let staged = stage_nats_server(&unpacked, &scratch, &bin.join("ants-node")).await.unwrap().unwrap();
        assert_eq!(staged.version, Version::parse(newer).unwrap());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_update_stages_only_its_archive_binaries_and_checks_their_identity() {
        let dir = ants_test_support::scratch_dir("update-packages");
        let (unpacked, scratch, bin) = (dir.join("unpacked"), dir.join("scratch"), dir.join("bin"));
        for dir in [&unpacked, &scratch, &bin] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let release = release("v0.1.0", false, &[]);
        let fake = |name: &str, version: &str| {
            ants_test_support::executable(&unpacked.join(name), &format!("#!/bin/sh\necho '{name} {version}'\n"));
        };
        for name in ["ants", "ants-node", "ants-server"] {
            fake(name, "0.1.0");
        }
        let staged = stage_binaries(&unpacked, &scratch, &bin.join("ants-node"), &release).await.unwrap();
        assert_eq!(
            staged,
            [(scratch.join("ants"), bin.join("ants")), (scratch.join("ants-node"), bin.join("ants-node"))]
        );
        assert!(unpacked.join("ants-server").exists());
        for name in ["ants", "ants-node", "ants-server"] {
            fake(name, "0.1.0");
        }
        fake("ants-node", "0.2.0");
        assert!(stage_binaries(&unpacked, &scratch, &bin.join("ants-server"), &release).await.is_err());
        assert!(!bin.join("ants").exists() && !bin.join("ants-server").exists());
        for name in ["ants", "ants-node", "ants-server"] {
            fake(name, "0.1.0");
        }
        let staged = stage_binaries(&unpacked, &scratch, &bin.join("ants-server"), &release).await.unwrap();
        assert_eq!(staged.last().unwrap(), &(scratch.join("ants-server"), bin.join("ants-server")));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn an_unwritable_directory_is_refused_and_a_replacement_is_whole() {
        let dir = ants_test_support::scratch_dir("update-replace");
        let name = if cfg!(windows) { "ants.exe" } else { "ants" };
        let exe = dir.join(name);
        std::fs::write(&exe, "old").unwrap();
        let scratch = Scratch::beside(&exe).unwrap();
        let staged = scratch.0.join(name);
        std::fs::write(&staged, "new").unwrap();
        prepare(&staged, &exe).unwrap();
        replace(&staged, &exe).unwrap();
        assert_eq!(std::fs::read_to_string(&exe).unwrap(), "new");
        drop(scratch);
        let left: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left.len(), if cfg!(windows) { 2 } else { 1 }, "only the executable stays: {left:?}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(std::fs::metadata(&exe).unwrap().permissions().mode() & 0o111, 0o111);
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
            let refused = Scratch::beside(&exe).map(|_| ());
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
            // Root writes anywhere.
            if let Err(refused) = refused {
                let refused = refused.to_string();
                assert!(refused.contains("is not writable") && refused.contains("sudo"), "{refused}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_bundled_nats_server_goes_beside_ants_unless_one_as_new_is_there() {
        let dir = ants_test_support::scratch_dir("update-nats-server");
        let (unpacked, scratch, bin) = (dir.join("unpacked"), dir.join("scratch"), dir.join("bin"));
        for d in [&unpacked, &scratch, &bin] {
            std::fs::create_dir_all(d).unwrap();
        }
        let exe = bin.join("ants-node");
        let fake = |path: &Path, version: &str| {
            ants_test_support::executable(path, &format!("#!/bin/sh\necho 'nats-server: {version}'\n"));
        };
        let staged = async || {
            fake(&unpacked.join("nats-server"), "v2.15.3");
            stage_nats_server(&unpacked, &scratch, &exe).await.unwrap()
        };

        let new = staged().await.unwrap();
        assert_eq!(
            (new.path.clone(), new.was.clone(), new.version.to_string()),
            (bin.join("nats-server"), None, "v2.15.3".into())
        );
        fake(&bin.join("nats-server"), "v2.14.9");
        assert_eq!(staged().await.unwrap().was, Some(v("v2.14.9")), "an older one is replaced");
        fake(&bin.join("nats-server"), "v2.15.3");
        assert!(staged().await.is_none(), "one as new stays");
        fake(&bin.join("nats-server"), "v2.16.0");
        assert!(staged().await.is_none(), "a newer one stays");
        std::fs::write(bin.join("nats-server"), "#!/bin/sh\nexit 1\n").unwrap();
        assert!(staged().await.is_none(), "one not telling its version stays");
        std::fs::remove_file(bin.join("nats-server")).unwrap();
        fake(&unpacked.join("nats-server"), "v2.99.0");
        assert_eq!(stage_nats_server(&unpacked, &scratch, &exe).await.unwrap().unwrap().version, v("v2.99.0"));
        std::fs::remove_file(scratch.join("nats-server")).unwrap();
        assert!(stage_nats_server(&unpacked, &scratch, &exe).await.unwrap().is_none(), "an archive without one");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
