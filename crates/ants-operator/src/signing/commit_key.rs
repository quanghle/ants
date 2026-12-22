//! The commit signing key of an ant added from a template, whose `env` has Git sign with an SSH key
//! (`gpg.format = ssh`, `user.signingkey` a file): made on this machine as the ant is added, unless it is there already
//! from an earlier add of the name, its private half never leaving it; listed in the machine's
//! `gpg.ssh.allowedSignersFile` for the ant's `user.email`; and registered where the ant's commits are checked by the
//! template's `signing_key.register` command, if any. Retiring the ant has the template's `signing_key.retire` command
//! retire the key and marks its line in the allowed signers file valid only before then, so the commits it signed stay
//! verified; its files stay, so a later add of the name signs with the same key again.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use ants_daemon::profile::template::{ANT, FINGERPRINT, KEY, MANAGER, SigningKeyCommands};
use ants_proto::UserId;
use anyhow::{Context as _, Result, bail};
use chrono::{DateTime, Utc};

/// How long a `signing_key` command, `ssh-keygen` or `git` may run.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// What an ant's `env` says of the key its commits are signed with.
#[derive(Debug, PartialEq)]
struct Signing {
    public: PathBuf,
    private: PathBuf,
    /// The `user.email` its commits carry, which the allowed signers file names the key for.
    principal: Option<String>,
    /// The `gpg.ssh.allowedSignersFile` `env` names, if it does.
    allowed: Option<PathBuf>,
}

/// The Git options `env` sets with `GIT_CONFIG_COUNT`, `GIT_CONFIG_KEY_<n>` and `GIT_CONFIG_VALUE_<n>`, by their keys
/// in lowercase, the last of a key winning.
fn git_options(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let count = env.get("GIT_CONFIG_COUNT").and_then(|n| n.trim().parse::<usize>().ok()).unwrap_or(0);
    (0..count)
        .filter_map(|n| {
            let key = env.get(&format!("GIT_CONFIG_KEY_{n}"))?;
            Some((key.to_ascii_lowercase(), env.get(&format!("GIT_CONFIG_VALUE_{n}")).cloned().unwrap_or_default()))
        })
        .collect()
}

/// `path` with a leading `~/` made the user's home, as Git reads a path option.
fn expand(path: &str, home: &Path) -> PathBuf {
    match path.strip_prefix("~/") {
        Some(rest) => home.join(rest),
        None => PathBuf::from(path),
    }
}

/// The key an ant with `env` signs its commits with: none unless Git signs with an SSH key in a file, `home` the user's
/// home a leading `~/` stands for.
fn signing(env: &BTreeMap<String, String>, home: &Path) -> Option<Signing> {
    let options = git_options(env);
    if !options.get("gpg.format").is_some_and(|format| format.eq_ignore_ascii_case("ssh")) {
        return None;
    }
    let key = options.get("user.signingkey").map(|key| key.trim()).filter(|key| !key.is_empty())?;
    // A literal key, not a file.
    if key.starts_with("key::") || key.starts_with("ssh-") {
        return None;
    }
    let key = expand(key, home);
    let (public, private) = if key.extension().is_some_and(|ext| ext == "pub") {
        (key.clone(), key.with_extension(""))
    } else {
        (PathBuf::from(format!("{}.pub", key.display())), key)
    };
    let principal = options.get("user.email").map(|email| email.trim().to_owned()).filter(|email| !email.is_empty());
    let allowed = options.get("gpg.ssh.allowedsignersfile").map(|path| expand(path.trim(), home));
    Some(Signing { public, private, principal, allowed })
}

/// Run `program` with `args`, the ant's `env` over this process's, in `dir`; its stdout, or why it failed.
async fn run(program: &str, args: &[String], env: &BTreeMap<String, String>, dir: Option<&Path>) -> Result<String> {
    let mut command = tokio::process::Command::new(program);
    command.args(args).envs(env).stdin(Stdio::null()).kill_on_drop(true);
    if let Some(dir) = dir.filter(|dir| dir.is_dir()) {
        command.current_dir(dir);
    }
    let output = tokio::time::timeout(COMMAND_TIMEOUT, command.output())
        .await
        .with_context(|| format!("{program} did not finish within {}s", COMMAND_TIMEOUT.as_secs()))?
        .with_context(|| format!("running {program}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let why = stderr.lines().rev().find(|line| !line.trim().is_empty()).unwrap_or("no message").trim();
        bail!("{program} failed ({}): {why}", output.status);
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn arg(path: &Path) -> String {
    path.display().to_string()
}

/// Make the key pair of `signing` unless it is there, its comment `comment`; whether it was made.
async fn make_key(signing: &Signing, comment: &str) -> Result<bool> {
    let (public, private) = (&signing.public, &signing.private);
    let no_env = BTreeMap::new();
    match (private.exists(), public.exists()) {
        (true, true) => Ok(false),
        (true, false) => {
            let derived = run("ssh-keygen", &["-y".to_owned(), "-f".to_owned(), arg(private)], &no_env, None).await?;
            std::fs::write(public, derived).with_context(|| format!("writing {}", public.display()))?;
            Ok(false)
        }
        (false, true) => bail!(
            "{} is there without its private key {}: a human removes it, or puts the private key back",
            public.display(),
            private.display()
        ),
        (false, false) => {
            if let Some(dir) = private.parent() {
                create_private_dir(dir)?;
            }
            let args = ["-q", "-t", "ed25519", "-N", "", "-C", comment, "-f"].map(str::to_owned);
            run("ssh-keygen", &[args.as_slice(), &[arg(private)]].concat(), &no_env, None).await?;
            Ok(true)
        }
    }
}

/// Create `dir`, only its owner reading it where it is new.
fn create_private_dir(dir: &Path) -> Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir).with_context(|| format!("creating {}", dir.display()))
}

/// The key type and its base64 blob of the public key at `path`.
fn public_key(path: &Path) -> Result<(String, String)> {
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let mut fields = text.split_whitespace();
    match (fields.next(), fields.next()) {
        (Some(kind), Some(blob)) => Ok((kind.to_owned(), blob.to_owned())),
        _ => bail!("{} holds no OpenSSH public key", path.display()),
    }
}

/// The SHA256 fingerprint of the public key at `path`.
async fn fingerprint(path: &Path) -> Result<String> {
    let args = ["-l", "-E", "sha256", "-f"].map(str::to_owned);
    let out = run("ssh-keygen", &[args.as_slice(), &[arg(path)]].concat(), &BTreeMap::new(), None).await?;
    out.split_whitespace().nth(1).map(str::to_owned).with_context(|| format!("no fingerprint of {}", path.display()))
}

/// The allowed signers file of an ant with `env`: the one `env` names, else the user's Git configuration's.
async fn allowed_signers(signing: &Signing, env: &BTreeMap<String, String>) -> Option<PathBuf> {
    if let Some(path) = &signing.allowed {
        return Some(path.clone());
    }
    let args = ["config", "--global", "--type=path", "--get", "gpg.ssh.allowedSignersFile"].map(str::to_owned);
    let path = run("git", &args, env, None).await.ok()?;
    Some(PathBuf::from(path.trim())).filter(|path| !path.as_os_str().is_empty())
}

/// Write `lines` to `path` in place of what it holds, through a file beside it.
fn write_lines(path: &Path, lines: &[String]) -> Result<()> {
    if let Some(dir) = path.parent() {
        create_private_dir(dir)?;
    }
    let mut text = lines.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    let temporary = path.with_extension("ants-new");
    std::fs::write(&temporary, text).with_context(|| format!("writing {}", temporary.display()))?;
    std::fs::rename(&temporary, path).with_context(|| format!("replacing {}", path.display()))
}

fn read_lines(path: &Path) -> Result<Vec<String>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(text.lines().map(str::to_owned).collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

/// Whether `line` of an allowed signers file names the key `blob`.
fn names(line: &str, blob: &str) -> bool {
    !line.trim_start().starts_with('#') && line.split_whitespace().any(|field| field == blob)
}

/// List the key `kind` `blob` for `principal` in the allowed signers file at `path`, valid at any time, in place of
/// every line naming it before.
fn allow(path: &Path, principal: &str, kind: &str, blob: &str) -> Result<()> {
    let mut lines: Vec<String> = read_lines(path)?.into_iter().filter(|line| !names(line, blob)).collect();
    lines.push(format!("{principal} {kind} {blob}"));
    write_lines(path, &lines)
}

/// Mark the lines of the allowed signers file at `path` naming the key `blob` valid only before `at`, unless they
/// are already; how many lines name it.
fn allow_before(path: &Path, blob: &str, at: DateTime<Utc>) -> Result<usize> {
    let until = format!("valid-before=\"{}\"", at.format("%Y%m%d%H%M%SZ"));
    let mut named = 0;
    let lines: Vec<String> = read_lines(path)?
        .into_iter()
        .map(|line| {
            if !names(&line, blob) {
                return line;
            }
            named += 1;
            let fields: Vec<&str> = line.split_whitespace().collect();
            let Some(at_blob) = fields.iter().position(|field| *field == blob) else { return line };
            if at_blob < 2 || fields[1..at_blob - 1].iter().any(|option| option.contains("valid-before=")) {
                return line;
            }
            let options = fields[1..at_blob - 1].join(" ");
            let options = if options.is_empty() { until.clone() } else { format!("{options},{until}") };
            format!("{} {options} {}", fields[0], fields[at_blob - 1..].join(" "))
        })
        .collect();
    if named > 0 {
        write_lines(path, &lines)?;
    }
    Ok(named)
}

/// Run `command`, a template's `signing_key` command, for `ant` of `manager` with its `env`, in `workdir`.
async fn run_command(
    command: &[String],
    ant: &UserId,
    manager: Option<&UserId>,
    public: &Path,
    fingerprint: &str,
    env: &BTreeMap<String, String>,
    workdir: &Path,
) -> Result<()> {
    let substituted: Vec<String> = command
        .iter()
        .map(|part| {
            let part = part.replace(KEY, &arg(public)).replace(FINGERPRINT, fingerprint).replace(ANT, ant.as_str());
            match manager {
                Some(manager) => part.replace(MANAGER, manager.as_str()),
                None => part,
            }
        })
        .collect();
    let (program, args) = substituted.split_first().context("no program")?;
    run(program, args, env, Some(workdir)).await.map(drop)
}

/// The command a template's `signing_key` runs, as said in an outcome.
fn shown(command: &[String]) -> String {
    format!("`{}`", command.join(" "))
}

/// Give `ant`, added by `manager` with `env` working in `workdir`, its commit signing key, listed in the allowed
/// signers file and registered with `commands`' `register`; say what was done, nothing when its commits are not
/// signed with an SSH key in a file. `home` is the user's home. Nothing failing here fails the add: the outcome says.
pub(crate) async fn provision(
    ant: &UserId,
    manager: &UserId,
    env: &BTreeMap<String, String>,
    commands: &SigningKeyCommands,
    workdir: &Path,
    home: &Path,
) -> Option<String> {
    let signing = signing(env, home)?;
    let public = signing.public.display();
    let comment = format!("{} signing", signing.principal.as_deref().unwrap_or(ant.as_str()));
    let made = match make_key(&signing, &comment).await {
        Ok(made) => made,
        Err(e) => return Some(format!("Its commit signing key {public} does not exist: making it failed ({e:#}).")),
    };
    let mut said = if made {
        format!("Its commit signing key {public} was made")
    } else {
        format!("Its commit signing key {public}, there already, signs again")
    };
    let (kind, blob) = match public_key(&signing.public) {
        Ok(key) => key,
        Err(e) => return Some(format!("{said}, but it does not read ({e:#}).")),
    };
    match (allowed_signers(&signing, env).await, &signing.principal) {
        (Some(path), Some(principal)) => match allow(&path, principal, &kind, &blob) {
            Ok(()) => _ = write!(said, ", listed for {principal} in {}", path.display()),
            Err(e) => _ = write!(said, ", not listed in {} ({e:#})", path.display()),
        },
        (None, _) => said.push_str(", listed in no allowed signers file, as Git's configuration names none"),
        (Some(path), None) => _ = write!(said, ", not listed in {}, as its env sets no user.email", path.display()),
    }
    if !commands.register.is_empty() {
        let register = shown(&commands.register);
        let registered = match fingerprint(&signing.public).await {
            Ok(fingerprint) => {
                run_command(&commands.register, ant, Some(manager), &signing.public, &fingerprint, env, workdir).await
            }
            Err(e) => Err(e),
        };
        match registered {
            Ok(()) => _ = write!(said, ", and registered with {register}"),
            Err(e) => {
                _ = write!(
                    said,
                    ", but registering it with {register} failed ({e:#}): until a human registers it, the forge does not \
                 verify its commits"
                );
            }
        }
    }
    said.push('.');
    Some(said)
}

/// Retire the commit signing key of `ant`, added by `manager` with `env` working in `workdir`, at `at`: the template's
/// `commands`' `retire` run, and its lines of the allowed signers file valid only before then; say what was done,
/// nothing when its commits are not signed with an SSH key in a file. Run before its credentials are revoked, which the
/// command may sign in with. Its files stay for a later add of the name.
pub(crate) async fn retire(
    ant: &UserId,
    manager: Option<&UserId>,
    env: &BTreeMap<String, String>,
    commands: &SigningKeyCommands,
    workdir: &Path,
    home: &Path,
    at: DateTime<Utc>,
) -> Option<String> {
    let signing = signing(env, home)?;
    let public = signing.public.display();
    let (_, blob) = match public_key(&signing.public) {
        Ok(key) => key,
        Err(e) => return Some(format!("Its commit signing key {public} was not retired: it does not read ({e:#}).")),
    };
    let mut said = format!("Its commit signing key {public} was retired");
    match allowed_signers(&signing, env).await {
        Some(path) => match allow_before(&path, &blob, at) {
            Ok(0) => _ = write!(said, ", listed in no line of {}", path.display()),
            Ok(_) => _ = write!(said, ", valid in {} only for commits before now", path.display()),
            Err(e) => _ = write!(said, ", its lines in {} left as they are ({e:#})", path.display()),
        },
        None => said.push_str(", listed in no allowed signers file"),
    }
    if !commands.retire.is_empty() {
        let command = shown(&commands.retire);
        let retired = match fingerprint(&signing.public).await {
            Ok(fingerprint) => {
                run_command(&commands.retire, ant, manager, &signing.public, &fingerprint, env, workdir).await
            }
            Err(e) => Err(e),
        };
        match retired {
            Ok(()) => _ = write!(said, ", and retired with {command}"),
            Err(e) => {
                _ = write!(
                    said,
                    ", but retiring it with {command} failed ({e:#}): until a human retires it there, the forge still \
                 takes it"
                );
            }
        }
    }
    _ = write!(said, "; its files stay, for a later add of {ant}.");
    Some(said)
}

#[cfg(test)]
mod tests;
