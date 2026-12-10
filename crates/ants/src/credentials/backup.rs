//! `ants auth backup` and `ants auth restore`: the account keys in one file encrypted with a passphrase ([`age`]), and
//! the record of the last backup, which `ants doctor` compares the auth directory with ([`state`]).
//!
//! The account keys live in files of the auth directory, never in the OS credential store, which holds only user seeds
//! ([`crate::credentials::keys`]): a backup takes them from there, with the files of the colony's state, and a restore
//! writes them back there. A backup always holds the seeds of the bus account and the store account, all a colony on a
//! shared cluster keeps; a self-hosted colony's adds the operator and system account seeds and `server.conf`, which
//! come all three or none. `issued.jsonl`, `revoked.json`, `host.toml` and a leaf node's local trust (its two seeds
//! and `leaf-server.conf`) come when there. Credentials files (`.creds`) stay out: `ants auth` issues them again.

use std::collections::BTreeMap;
use std::fs;
use std::io::{IsTerminal as _, Write as _};
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow, bail};
use nkeys::KeyPair;
use serde::{Deserialize, Serialize};

use crate::auth::{self, ACCOUNT_SEED, OPERATOR_SEED, SERVER_CONF, STORE_SEED, SYSTEM_SEED};
use crate::credentials::age;
use crate::credentials::issued::ISSUED;
use crate::credentials::revoke::REVOKED;

/// The record of the last backup, in the auth directory.
const RECORD: &str = "backup.json";
/// The environment variable a passphrase may come from, for scripts.
const PASSPHRASE_ENV: &str = "ANTS_BACKUP_PASSPHRASE";
/// The format a backup is written in: 2 since a backup holds the colony of a shared cluster, which has no operator.
const FORMAT: u32 = 2;
/// The seeds of a colony every backup holds, by file, with the first letter of their public keys.
const REQUIRED_SEEDS: [(&str, char); 2] = [(ACCOUNT_SEED, 'A'), (STORE_SEED, 'A')];
/// The operator and system account seeds of a self-hosted colony, which a backup holds with [`SERVER_CONF`] or not at
/// all.
const OPERATOR_SEEDS: [(&str, char); 2] = [(OPERATOR_SEED, 'O'), (SYSTEM_SEED, 'A')];
/// The seeds of a leaf node's local trust on a shared cluster, regenerated from the colony's by `ants auth leaf`.
const LEAF_SEEDS: [(&str, char); 2] = [(LEAF_OPERATOR_SEED, 'O'), (LEAF_SYSTEM_SEED, 'A')];
const LEAF_OPERATOR_SEED: &str = "leaf-operator.nk";
const LEAF_SYSTEM_SEED: &str = "leaf-system.nk";
const LEAF_SERVER_CONF: &str = "leaf-server.conf";
/// The settings of a colony on a shared cluster for the host's revocation endpoint.
const HOST_FILE: &str = "host.toml";
/// The other files of the auth directory a backup holds, each only once there.
const FILES: [&str; 5] = [SERVER_CONF, ISSUED, REVOKED, HOST_FILE, LEAF_SERVER_CONF];

/// Every seed a backup may hold, by file, with the first letter of its public key.
fn seeds() -> impl Iterator<Item = (&'static str, char)> {
    REQUIRED_SEEDS.into_iter().chain(OPERATOR_SEEDS).chain(LEAF_SEEDS)
}

/// The name of every file a backup may hold.
fn names() -> impl Iterator<Item = &'static str> {
    seeds().map(|(name, _)| name).chain(FILES)
}

/// What a backup file holds, encrypted.
#[derive(Serialize, Deserialize)]
struct Contents {
    ants_backup: u32,
    /// Seconds since the epoch.
    created_at: u64,
    /// The public key of the bus's account.
    account: String,
    /// The text of each file, by name.
    files: BTreeMap<String, String>,
}

/// The last backup of an auth directory, or the backup it was restored from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    /// When the backup was made, seconds since the epoch.
    pub at: u64,
    pub file: PathBuf,
    /// The public key of the bus's account.
    pub account: String,
    /// The public key of the store account.
    pub store: String,
    /// The entries of `issued.jsonl` it holds.
    pub issued: usize,
    /// The SHA-256 of the `revoked.json` it holds, in hex; empty without one.
    pub revoked: String,
}

/// How the auth directory stands against its last backup.
#[derive(Debug, PartialEq, Eq)]
pub enum State {
    /// No backup of these account keys was made, or none recorded.
    None,
    /// The last backup holds the auth directory as it is.
    Current(Record),
    /// Keys were issued or revoked since the last backup.
    Behind {
        record: Record,
        /// Entries of `issued.jsonl` since; negative when it lost some.
        issued: isize,
        revoked: bool,
    },
}

/// `ants auth backup FILE`, with the passphrase from `passphrase_file`, [`PASSPHRASE_ENV`] or the terminal.
pub fn run_backup(dir: &Path, file: &Path, passphrase_file: Option<&Path>) -> Result<()> {
    if !auth::holds_colony(dir) {
        bail!("no account keys in {}: back them up on the machine holding them, or give --dir", dir.display());
    }
    let passphrase = passphrase(passphrase_file, Confirm::Twice)?;
    let record = backup(dir, file, &passphrase, age::WORK_FACTOR)?;
    println!(
        "account keys of {} ({} issued.jsonl entries) backed up to {}: keep it off this machine, and the passphrase \
         apart from it; `ants auth restore FILE` brings them back",
        dir.display(),
        record.issued,
        record.file.display()
    );
    Ok(())
}

/// `ants auth restore FILE`, with the passphrase as for [`run_backup`].
pub fn run_restore(dir: &Path, file: &Path, passphrase_file: Option<&Path>, force: bool) -> Result<()> {
    let existing = if force { Existing::Replace } else { Existing::Refuse };
    if existing == Existing::Refuse {
        refuse_overwrite(dir)?;
    }
    let passphrase = passphrase(passphrase_file, Confirm::Once)?;
    let record = restore(dir, file, &passphrase, existing)?;
    println!(
        "account keys of account {} restored into {}, as backed up {} ({} issued.jsonl entries); keys issued and \
         revocations made since are not in it: revoke any such key again, and push the account with `ants auth push`",
        record.account,
        dir.display(),
        ants_daemon::secrets::creds::time(record.at),
        record.issued
    );
    Ok(())
}

/// Back up the account keys of `dir` into `out`, encrypted with `passphrase` at scrypt's `work_factor` and readable by
/// its owner only, and record the backup in `dir`.
pub fn backup(dir: &Path, out: &Path, passphrase: &str, work_factor: u8) -> Result<Record> {
    check_passphrase(passphrase)?;
    let account = auth::account_key(dir)?;
    let mut files = BTreeMap::new();
    for name in names() {
        let path = dir.join(name);
        match fs::read_to_string(&path) {
            Ok(text) => {
                files.insert(name.to_owned(), text);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        }
    }
    let contents = Contents { ants_backup: FORMAT, created_at: auth::now()?, account, files };
    check_contents(&contents).with_context(|| format!("the account keys in {} are not complete", dir.display()))?;
    let encrypted = age::encrypt(&serde_json::to_vec(&contents)?, passphrase.as_bytes(), work_factor)?;
    auth::replace_secret(out, &encrypted)?;
    let out = std::path::absolute(out).unwrap_or_else(|_| out.to_owned());
    let record = Record::of(&contents, out);
    write_record(dir, &record)?;
    Ok(record)
}

/// What [`restore`] does with the team files a directory holds already.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Existing {
    /// Restore only into a directory without any.
    Refuse,
    /// Restore over them, removing those the backup has none of.
    Replace,
}

/// Restore the account keys of the backup `file`, encrypted with `passphrase`, into `dir`, over the team files there
/// or not as `existing` says; the backup then counts as the last one of `dir`.
pub fn restore(dir: &Path, file: &Path, passphrase: &str, existing: Existing) -> Result<Record> {
    let encrypted = fs::read(file).with_context(|| format!("reading {}", file.display()))?;
    let plaintext =
        age::decrypt(&encrypted, passphrase.as_bytes()).with_context(|| format!("decrypting {}", file.display()))?;
    let contents: Contents = serde_json::from_slice(&plaintext)
        .with_context(|| format!("{} is not a backup of `ants auth backup`", file.display()))?;
    if contents.ants_backup > FORMAT {
        bail!("{} is a backup of a newer ants (format {}): upgrade ants", file.display(), contents.ants_backup);
    }
    check_contents(&contents).with_context(|| format!("{} holds no account keys to restore", file.display()))?;
    if existing == Existing::Refuse {
        refuse_overwrite(dir)?;
    }
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    for name in names() {
        let path = dir.join(name);
        match contents.files.get(name) {
            Some(text) if name.ends_with(".nk") => auth::replace_secret(&path, text)?,
            Some(text) => replace(&path, text)?,
            None => match fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    return Err(e).with_context(|| format!("removing {}", path.display()));
                }
                _ => {}
            },
        }
    }
    let file = std::path::absolute(file).unwrap_or_else(|_| file.to_owned());
    let record = Record::of(&contents, file);
    write_record(dir, &record)?;
    Ok(record)
}

/// How the auth directory `dir` stands against its last backup.
pub fn state(dir: &Path) -> Result<State> {
    let path = dir.join(RECORD);
    let record: Record = match fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).with_context(|| format!("reading {}", path.display()))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(State::None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    if record.account != auth::account_key(dir)? || !auth::store_key(dir).is_ok_and(|key| key == record.store) {
        return Ok(State::None);
    }
    let issued = entries(read_optional(&dir.join(ISSUED))?.as_deref());
    let revoked = digest(read_optional(&dir.join(REVOKED))?.as_deref());
    if issued == record.issued && revoked == record.revoked {
        return Ok(State::Current(record));
    }
    let since = issued as isize - record.issued as isize;
    let revoked = revoked != record.revoked;
    Ok(State::Behind { record, issued: since, revoked })
}

impl Record {
    fn of(contents: &Contents, file: PathBuf) -> Self {
        let text = |name: &str| contents.files.get(name).map(String::as_str);
        Self {
            at: contents.created_at,
            file,
            account: contents.account.clone(),
            store: text(STORE_SEED)
                .and_then(|seed| KeyPair::from_seed(seed.trim()).ok())
                .map_or_default(|key| key.public_key()),
            issued: entries(text(ISSUED)),
            revoked: digest(text(REVOKED)),
        }
    }
}

fn write_record(dir: &Path, record: &Record) -> Result<()> {
    let mut text = serde_json::to_string_pretty(record)?;
    text.push('\n');
    replace(&dir.join(RECORD), &text)
}

/// Replace the file at `path` with `text` at once: written beside it, then renamed over it.
fn replace(path: &Path, text: &str) -> Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(format!(".{}.tmp", std::process::id()));
    let temporary = PathBuf::from(temporary);
    let written = fs::write(&temporary, text)
        .with_context(|| format!("writing {}", temporary.display()))
        .and_then(|()| fs::rename(&temporary, path).with_context(|| format!("replacing {}", path.display())));
    if written.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    written
}

fn read_optional(path: &Path) -> Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(text) => Ok(Some(text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

fn entries(issued: Option<&str>) -> usize {
    issued.map_or(0, |text| text.lines().filter(|line| !line.trim().is_empty()).count())
}

fn digest(text: Option<&str>) -> String {
    text.map_or_else(String::new, |text| {
        data_encoding::HEXLOWER.encode(ring::digest::digest(&ring::digest::SHA256, text.as_bytes()).as_ref())
    })
}

/// Fail unless `contents` holds the seeds of the account it names and of a store account, with those of an operator
/// and a system account and the server.conf, all three or none of them, and only files of an auth directory.
fn check_contents(contents: &Contents) -> Result<()> {
    for name in contents.files.keys() {
        if !names().any(|known| known == name) {
            bail!("an unknown file {name:?}");
        }
    }
    for (name, prefix) in seeds() {
        let Some(seed) = contents.files.get(name) else {
            if REQUIRED_SEEDS.iter().any(|(required, _)| *required == name) {
                bail!("no {name}");
            }
            continue;
        };
        let key = KeyPair::from_seed(seed.trim()).map_err(|e| anyhow!("{name}: {e}"))?.public_key();
        if !key.starts_with(prefix) || (name == ACCOUNT_SEED && key != contents.account) {
            bail!("{name} holds the key {key}, not that of the bus's {}", name.trim_end_matches(".nk"));
        }
    }
    let operator: Vec<&str> = OPERATOR_SEEDS.iter().map(|(name, _)| *name).chain([SERVER_CONF]).collect();
    let (held, missing): (Vec<&str>, Vec<&str>) = operator.iter().partition(|name| contents.files.contains_key(**name));
    if !held.is_empty() && !missing.is_empty() {
        bail!(
            "{} without {}: a self-hosted colony's backup holds all three or none",
            held.join(", "),
            missing.join(", ")
        );
    }
    Ok(())
}

/// Fail when `dir` holds any team file a restore would replace.
fn refuse_overwrite(dir: &Path) -> Result<()> {
    let there: Vec<&str> = names().filter(|name| dir.join(name).exists()).collect();
    if !there.is_empty() {
        bail!(
            "{} already holds auth files ({}): restore over them with --force, after backing them up if they may be \
             needed",
            dir.display(),
            there.join(", ")
        );
    }
    Ok(())
}

fn check_passphrase(passphrase: &str) -> Result<()> {
    if passphrase.trim().is_empty() {
        bail!("an empty passphrase protects nothing: give one");
    }
    Ok(())
}

/// How often a passphrase read from the terminal is asked for: twice to confirm it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Confirm {
    Once,
    Twice,
}

/// The passphrase: the first line of `file`, else [`PASSPHRASE_ENV`], else read from the terminal without echo,
/// [`Confirm::Twice`] to confirm it.
fn passphrase(file: Option<&Path>, confirm: Confirm) -> Result<String> {
    let passphrase = if let Some(file) = file {
        let text = fs::read_to_string(file).with_context(|| format!("reading {}", file.display()))?;
        text.lines().next().unwrap_or_default().to_owned()
    } else if let Some(passphrase) = std::env::var_os(PASSPHRASE_ENV) {
        passphrase.into_string().map_err(|_| anyhow!("{PASSPHRASE_ENV} is not valid UTF-8"))?
    } else {
        let otherwise = format!("give --passphrase-file FILE or set {PASSPHRASE_ENV}");
        let passphrase = read_hidden("passphrase", "passphrase", &otherwise)?;
        check_passphrase(&passphrase)?;
        if confirm == Confirm::Twice && read_hidden("passphrase again", "passphrase", &otherwise)? != passphrase {
            bail!("the passphrases differ");
        }
        passphrase
    };
    check_passphrase(&passphrase)?;
    Ok(passphrase)
}

/// A line read from the terminal without echo, after `label` on stderr: the `what` asked for, or, without a
/// terminal, an error saying to do `otherwise`.
pub(crate) fn read_hidden(label: &str, what: &str, otherwise: &str) -> Result<String> {
    use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
    use ratatui::crossterm::terminal;

    if !std::io::stdin().is_terminal() {
        bail!("no terminal to read the {what} from: {otherwise}");
    }
    eprint!("{label}: ");
    std::io::stderr().flush()?;
    terminal::enable_raw_mode().with_context(|| format!("reading the {what} from the terminal"))?;
    let read = (|| -> std::io::Result<Option<String>> {
        let mut line = String::new();
        loop {
            match event::read()? {
                Event::Key(key) if key.kind != KeyEventKind::Release => match key.code {
                    KeyCode::Enter => return Ok(Some(line)),
                    KeyCode::Char('c' | 'd') if key.modifiers.contains(KeyModifiers::CONTROL) => return Ok(None),
                    KeyCode::Esc => return Ok(None),
                    KeyCode::Backspace => {
                        line.pop();
                    }
                    KeyCode::Char(c) => line.push(c),
                    _ => {}
                },
                Event::Paste(text) => line.push_str(&text),
                _ => {}
            }
        }
    })();
    if let Err(e) = terminal::disable_raw_mode() {
        tracing::warn!("restoring the terminal: {e}");
    }
    eprintln!();
    match read {
        Ok(Some(line)) => Ok(line),
        Ok(None) => bail!("no {what} given"),
        Err(e) => Err(anyhow::Error::from(e).context(format!("reading the {what} from the terminal"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::age::Refused;
    use crate::credentials::issued::{self, Issued, Kind};
    use crate::credentials::revoke;

    const PASS: &str = "correct horse battery staple";
    /// A low work factor, for fast tests.
    const FAST: u8 = 10;

    fn team(root: &Path) -> PathBuf {
        let dir = root.join("auth");
        auth::init(&dir).unwrap();
        issued::record(&dir, &Issued::new(&KeyPair::new_user().public_key(), "dev-a", Kind::Ant, None).unwrap())
            .unwrap();
        dir
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        std::os::unix::fs::PermissionsExt::mode(&fs::metadata(path).unwrap().permissions()) & 0o777
    }

    #[cfg(not(unix))]
    fn mode(_: &Path) -> u32 {
        0o600
    }

    #[test]
    fn a_backup_restores_the_team_keys_elsewhere_only_with_its_passphrase() {
        let root = ants_test_support::scratch_dir("backup");
        let dir = team(&root);
        let file = root.join("team.age");
        let record = backup(&dir, &file, PASS, FAST).unwrap();
        assert_eq!((record.issued, mode(&file)), (1, 0o600));

        let elsewhere = root.join("restored");
        let e = restore(&elsewhere, &file, "wrong", Existing::Refuse).unwrap_err();
        assert_eq!(e.downcast_ref::<Refused>(), Some(&Refused::WrongPassphrase), "{e:#}");
        assert!(!elsewhere.exists());
        restore(&elsewhere, &file, PASS, Existing::Refuse).unwrap();
        for name in [OPERATOR_SEED, ACCOUNT_SEED, STORE_SEED, SYSTEM_SEED, SERVER_CONF, ISSUED] {
            assert_eq!(fs::read(elsewhere.join(name)).unwrap(), fs::read(dir.join(name)).unwrap(), "{name}");
        }
        assert_eq!(mode(&elsewhere.join(ACCOUNT_SEED)), 0o600);
        assert!(matches!(state(&elsewhere).unwrap(), State::Current(_)));

        let e = restore(&dir, &file, PASS, Existing::Refuse).unwrap_err();
        assert!(format!("{e:#}").contains("--force"), "{e:#}");
        auth::init(&root.join("other")).unwrap();
        fs::copy(root.join("other").join(ACCOUNT_SEED), dir.join(ACCOUNT_SEED)).unwrap();
        restore(&dir, &file, PASS, Existing::Replace).unwrap();
        assert_eq!(fs::read(dir.join(ACCOUNT_SEED)).unwrap(), fs::read(elsewhere.join(ACCOUNT_SEED)).unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn an_altered_backup_restores_nothing() {
        let root = ants_test_support::scratch_dir("backup-altered");
        let dir = team(&root);
        let file = root.join("team.age");
        backup(&dir, &file, PASS, FAST).unwrap();
        let mut lines: Vec<String> = fs::read_to_string(&file).unwrap().lines().map(str::to_owned).collect();
        let payload = lines.len() - 2;
        let line = &mut lines[payload];
        let flipped = if line.starts_with('A') { "B" } else { "A" };
        line.replace_range(..1, flipped);
        fs::write(&file, lines.join("\n")).unwrap();
        let elsewhere = root.join("restored");
        let e = restore(&elsewhere, &file, PASS, Existing::Refuse).unwrap_err();
        assert_eq!(e.downcast_ref::<Refused>(), Some(&Refused::Damaged), "{e:#}");
        assert!(!elsewhere.exists());
        assert!(backup(&dir, &file, " ", FAST).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn the_state_tells_keys_issued_or_revoked_since_the_last_backup() {
        let root = ants_test_support::scratch_dir("backup-state");
        let dir = team(&root);
        assert_eq!(state(&dir).unwrap(), State::None);
        let record = backup(&dir, &root.join("team.age"), PASS, FAST).unwrap();
        assert_eq!(state(&dir).unwrap(), State::Current(record.clone()));
        issued::record(&dir, &Issued::new(&KeyPair::new_user().public_key(), "dev-b", Kind::Ant, None).unwrap())
            .unwrap();
        assert_eq!(state(&dir).unwrap(), State::Behind { record: record.clone(), issued: 1, revoked: false });
        revoke::revoke(&dir, Some("dev-a"), &[]).unwrap();
        assert_eq!(state(&dir).unwrap(), State::Behind { record, issued: 1, revoked: true });
        let store = fs::read_to_string(dir.join(STORE_SEED)).unwrap();
        auth::write_secret(&dir.join(STORE_SEED), &auth::seed(&KeyPair::new_account()).unwrap()).unwrap();
        assert_eq!(state(&dir).unwrap(), State::None, "another store account");
        auth::write_secret(&dir.join(STORE_SEED), &store).unwrap();
        for name in [ACCOUNT_SEED, STORE_SEED, OPERATOR_SEED, SYSTEM_SEED, SERVER_CONF] {
            fs::remove_file(dir.join(name)).unwrap();
        }
        auth::init(&dir).unwrap();
        assert_eq!(state(&dir).unwrap(), State::None);
        fs::remove_dir_all(root).unwrap();
    }

    /// What `file` holds, decrypted.
    fn held(file: &Path) -> BTreeMap<String, String> {
        let plaintext = age::decrypt(&fs::read(file).unwrap(), PASS.as_bytes()).unwrap();
        serde_json::from_slice::<Contents>(&plaintext).unwrap().files
    }

    /// The auth directory of a colony on a shared cluster: its two seeds, issued credentials and a leaf node's trust.
    fn shared(root: &Path) -> PathBuf {
        let dir = root.join("shared");
        auth::init_shared(&dir).unwrap();
        issued::record(&dir, &Issued::new(&KeyPair::new_user().public_key(), "dev-a", Kind::Ant, None).unwrap())
            .unwrap();
        fs::write(dir.join(HOST_FILE), "revocation_url = \"https://host.example/revoke\"\n").unwrap();
        auth::write_secret(&dir.join(LEAF_OPERATOR_SEED), &auth::seed(&KeyPair::new_operator()).unwrap()).unwrap();
        auth::write_secret(&dir.join(LEAF_SYSTEM_SEED), &auth::seed(&KeyPair::new_account()).unwrap()).unwrap();
        fs::write(dir.join(LEAF_SERVER_CONF), "# leaf\n").unwrap();
        dir
    }

    #[test]
    fn the_backup_of_a_colony_on_a_shared_cluster_holds_its_two_seeds_and_restores_them() {
        let root = ants_test_support::scratch_dir("backup-shared");
        let dir = shared(&root);
        let file = root.join("colony.age");
        let record = backup(&dir, &file, PASS, FAST).unwrap();
        assert_eq!(record.issued, 1);
        let mut names: Vec<String> = held(&file).into_keys().collect();
        names.sort();
        let mut expected =
            [ACCOUNT_SEED, STORE_SEED, ISSUED, HOST_FILE, LEAF_OPERATOR_SEED, LEAF_SYSTEM_SEED, LEAF_SERVER_CONF];
        expected.sort();
        assert_eq!(names, expected, "no operator, system account or server.conf: the host holds them");

        let elsewhere = root.join("restored");
        restore(&elsewhere, &file, PASS, Existing::Refuse).unwrap();
        for name in expected {
            assert_eq!(fs::read(elsewhere.join(name)).unwrap(), fs::read(dir.join(name)).unwrap(), "{name}");
        }
        for name in [OPERATOR_SEED, SYSTEM_SEED, SERVER_CONF] {
            assert!(!elsewhere.join(name).exists(), "{name}");
        }
        assert_eq!(mode(&elsewhere.join(LEAF_OPERATOR_SEED)), 0o600);
        assert!(matches!(state(&elsewhere).unwrap(), State::Current(_)));
        assert!(auth::holds_colony(&elsewhere) && !auth::holds_operator(&elsewhere));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_self_hosted_colony_s_backup_holds_four_seeds_and_the_server_conf() {
        let root = ants_test_support::scratch_dir("backup-hosted");
        let dir = team(&root);
        let file = root.join("team.age");
        backup(&dir, &file, PASS, FAST).unwrap();
        let mut names: Vec<String> = held(&file).into_keys().collect();
        names.sort();
        let mut expected = [OPERATOR_SEED, SYSTEM_SEED, STORE_SEED, ACCOUNT_SEED, SERVER_CONF, ISSUED];
        expected.sort();
        assert_eq!(names, expected);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn restoring_a_shared_colony_s_backup_over_a_self_hosted_directory_removes_the_operator_files() {
        let root = ants_test_support::scratch_dir("backup-replace");
        let file = root.join("colony.age");
        let colony = shared(&root);
        backup(&colony, &file, PASS, FAST).unwrap();
        let dir = team(&root);
        restore(&dir, &file, PASS, Existing::Replace).unwrap();
        assert!(!auth::holds_operator(&dir));
        assert!(!dir.join(SERVER_CONF).exists() && !dir.join(OPERATOR_SEED).exists());
        assert_eq!(auth::account_key(&dir).unwrap(), auth::account_key(&colony).unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_backup_holding_a_part_of_the_operator_files_is_refused_both_ways() {
        let root = ants_test_support::scratch_dir("backup-partial");
        for gone in [OPERATOR_SEED, SYSTEM_SEED, SERVER_CONF] {
            let dir = team(&root);
            fs::remove_file(dir.join(gone)).unwrap();
            let file = root.join("partial.age");
            let e = backup(&dir, &file, PASS, FAST).unwrap_err();
            assert!(format!("{e:#}").contains("all three or none"), "{gone}: {e:#}");
            assert!(!file.exists());
            fs::remove_dir_all(&dir).unwrap();
        }

        let full = team(&root);
        let file = root.join("full.age");
        backup(&full, &file, PASS, FAST).unwrap();
        let mut files = held(&file);
        files.remove(OPERATOR_SEED);
        let account = auth::account_key(&full).unwrap();
        let contents = Contents { ants_backup: FORMAT, created_at: 0, account, files };
        let forged = root.join("forged.age");
        let encrypted = age::encrypt(&serde_json::to_vec(&contents).unwrap(), PASS.as_bytes(), FAST).unwrap();
        fs::write(&forged, encrypted).unwrap();
        let elsewhere = root.join("restored");
        let e = restore(&elsewhere, &forged, PASS, Existing::Refuse).unwrap_err();
        assert!(format!("{e:#}").contains("all three or none"), "{e:#}");
        assert!(!elsewhere.exists());
        fs::remove_dir_all(root).unwrap();
    }
}
