//! [`AdminOp::Add`]: add the order's ant to the config file the daemon serves, which starts it on the reload. The
//! daemon generates the ant's key, has `ants signer` sign it on the order ([`super::ask`]), writes the credentials
//! beside its host credentials and appends the ant's `[[ant]]` table, with the order's settings, its `name`, `creds`
//! and, unless the settings give one, a `workdir` of the ant's home, created. A comment above the table names the
//! order, so that the order taken again after the table was written, its outcome not stored, is applied without adding
//! the ant twice; the key waits in `<ant>.nk` beside the credentials until they are written, so that the signer is
//! asked about the same key again. On a machine running a leaf node ([`LeafNode`]), the uplink credentials sign the
//! request too, and the signer renews them to carry the ant, which the daemon has the leaf node use before listing the
//! ant. The ant takes over the sense data an ant of another name left in its home ([`crate::sense::take_over`]).
//! An order adding the assistant of a human (`assistant_of`, as `ants assistant enable --on` sends) has the
//! credentials checked as that human's assistant's, and, where the hub keeps shared settings ([`crate::profile::shared`]), the
//! order's shared settings written as the ant's record in place of any an earlier ant of the name left, so that the
//! assistant runs with the role and tool rules it was added with.

use std::path::{Path, PathBuf};

#[cfg(doc)]
use ants_proto::AdminOp;
use ants_proto::{AdminOrder, AdminOutcome, EnrollReply, Machine, SharedSettings, UserId, is_shared_field};
use anyhow::{Context as _, Result, anyhow, bail, ensure};
use async_nats::jetstream;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use nkeys::KeyPair;
use serde_json::{Map, Value, json};
use toml_edit::{ArrayOfTables, DocumentMut, Item, Table};

use super::ask::{SIGNER_WAIT, Uplink, ask};
use super::{ConfigFile, LeafNode, NO_CONFIG, Orders, Turn, applied, refused};
use crate::config::{self, edit::toml_value};
use crate::profile::shared::{self, Roles};
use crate::records::direct_kv::{DirectKv, Lookup};
use crate::secrets::creds;

/// Settings an order does not give: what the daemon sets itself, or what an ant added from a template has.
const NOT_GIVEN: [&str; 4] = ["creds", "template", "added_by", "builtin"];

pub(super) async fn apply(
    js: &jetstream::Context,
    identities: &DirectKv,
    orders: &Orders,
    turn: &Turn<'_>,
    order: &AdminOrder,
    settings: &Map<String, Value>,
    assistant_of: Option<&UserId>,
) -> AdminOutcome {
    let Some(config) = &orders.config else { return refused(order, NO_CONFIG) };
    let Some(host_creds) = &orders.creds else {
        return refused(order, "the machine has no host credentials to ask `ants signer` with");
    };
    let assisting = assistant_of.map(|human| (human, identities));
    match add(js, (orders, turn), (config, host_creds), order, settings, assisting).await {
        Ok(Added::Already) => applied(order, None),
        Ok(Added::Now { creds, key, uplink }) => {
            config.edited.notify_one();
            let mut result = json!({ "creds": creds, "key": key });
            if let Some(uplink) = uplink {
                result["uplink"] = Value::String(uplink);
            }
            applied(order, Some(result))
        }
        Err(e) => refused(order, &format!("{e:#}")),
    }
}

enum Added {
    /// By this order, taken before.
    Already,
    Now {
        creds: PathBuf,
        key: String,
        /// What came of renewing the uplink of the machine's leaf node to carry the ant.
        uplink: Option<String>,
    },
}

/// Add the order's ant to `config` with the host credentials at `host_creds`, with `assisting` the human it is to
/// assist and the bucket of shared settings, waiting for the signer aside in `turn`.
async fn add(
    js: &jetstream::Context,
    (orders, turn): (&Orders, &Turn<'_>),
    (config, host_creds): (&ConfigFile, &Path),
    order: &AdminOrder,
    settings: &Map<String, Value>,
    assisting: Option<(&UserId, &DirectKv)>,
) -> Result<Added> {
    let (path, accounts) = (&config.path, &orders.accounts);
    let ant = &order.ant;
    let mark = mark(order);
    let text = std::fs::read_to_string(path).with_context(|| format!("reading config {}", path.display()))?;
    if text.lines().any(|line| line.trim() == mark) {
        return Ok(Added::Already);
    }
    check_given(settings, ant)?;
    let loaded = config::load(path)?;
    if loaded.ants.iter().any(|a| a.name == *ant) {
        bail!("config {} lists {ant} already", path.display());
    }
    let dir = host_creds.parent().context("the host credentials are in no directory")?;
    let creds_path = dir.join(format!("{ant}.creds"));
    let (base, home) = (path.parent().unwrap_or(Path::new(".")), config::home_dir()?);
    let home_set = settings.get("home").map(|h| h.as_str().context("home is no string")).transpose()?;
    let ant_home = home_set
        .map_or_else(|| config::default_home(&home, ant.as_str()), |h| config::resolve(Path::new(h), base, &home));
    let workdir = match settings.get("workdir") {
        Some(_) => None,
        None => Some(ant_home.clone()),
    };
    let table = entry(ant, &creds_path, workdir.as_deref(), settings, &mark)?;
    // Before any key is asked for: the file must load with the entry, a workdir to create aside.
    let probe = entry(ant, &creds_path, workdir.as_ref().map(|_| base), settings, &mark)?;
    let probe = entry_text(&text, &probe);
    config::parse(&probe, &std::path::absolute(path)?, &home).context("the config with the ant added")?;
    let shared_fields: Map<String, Value> =
        settings.iter().filter(|(key, _)| is_shared_field(key)).map(|(k, v)| (k.clone(), v.clone())).collect();
    if assisting.is_some() {
        Roles::of(&shared_fields)?;
    }
    let leaf = || leaf_uplink(orders.leaf.as_ref());
    leaf()?;
    let seed_path = dir.join(format!("{ant}.nk"));
    let key = key_for(&creds_path, &seed_path, ant)?;
    let public_key = key.public_key();
    let signed =
        || async { turn.aside(sign(js, host_creds, leaf()?, accounts, order, ant, &public_key)).await }.boxed();
    let (jwt, renewal) = signed().await?;
    if let Some((human, _)) = assisting {
        let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap_or_default();
        ants_proto::verify_assistant_of(&jwt, accounts.iter().map(String::as_str), human, now)
            .with_context(|| format!("the signed credentials of {ant}, to assist {human}"))?;
    }
    let seed = key.seed().map_err(|e| anyhow!("the seed of {public_key}: {e}"))?;
    write_secret(&creds_path, &creds::text(&jwt, &seed))?;
    if let Some(workdir) = &workdir {
        std::fs::create_dir_all(workdir).with_context(|| format!("creating {}", workdir.display()))?;
    }
    // Before listing the ant, so its first connection finds the uplink carrying it.
    let uplink = match renewal {
        Some(renewal) => Some(renew(renewal, ant, signed).await.unwrap_or_else(|left| left.why)),
        None => None,
    };
    if let Some((_, identities)) = assisting
        && !matches!(identities.lookup(SharedSettings::key_of(ant)).await?, Lookup::NoBucket)
    {
        let mut record =
            SharedSettings::new(ant.clone(), shared_fields, orders.machine.clone(), Some(order.admin.clone()));
        shared::write(identities, &mut record, &shared::Signer::new(&jwt, key.clone()), None).await?;
        config.shared.store(record);
    }
    crate::sense::take_over(&ant_home, ant)?;
    config::append(path, &table)?;
    if let Err(e) = std::fs::remove_file(&seed_path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(path = %seed_path.display(), error = %e, "removing the key of an added ant");
    }
    Ok(Added::Now { creds: creds_path, key: public_key, uplink })
}

/// Check that an order may give `settings` to `ant`.
pub(super) fn check_given(settings: &Map<String, Value>, ant: &UserId) -> Result<()> {
    if let Some(key) = NOT_GIVEN.iter().find(|key| settings.contains_key(**key)) {
        bail!("the daemon sets {key} itself: an order does not give it");
    }
    if settings.get("name").is_some_and(|name| name.as_str() != Some(ant.as_str())) {
        bail!("the settings name another ant than {ant}");
    }
    Ok(())
}

/// The machine's leaf node, if it runs one, with its uplink.
pub(super) fn leaf_uplink(leaf: Option<&LeafNode>) -> Result<Option<(&LeafNode, Uplink)>> {
    let Some(leaf) = leaf.filter(|leaf| leaf.conf.exists()) else { return Ok(None) };
    let (machine, creds) = (leaf.uplink)(&leaf.conf)
        .with_context(|| format!("the configuration of the machine's leaf node {}", leaf.conf.display()))?;
    Ok(Some((leaf, Uplink { machine, creds })))
}

/// The leaf node of the machine, its machine and its uplink credentials as the signer renewed them to carry an ant.
pub(super) type Renewal<'a> = (&'a LeafNode, Machine, String);

/// Why the uplink credentials were left as they are.
pub(super) struct Left {
    pub(super) why: String,
    /// They changed since the signer was asked, as by `ants renew`: it renews them when asked again.
    pub(super) changed: bool,
}

impl Left {
    /// Why: an error, for the signer to be asked again, when they changed.
    pub(super) fn settled(self) -> Result<String> {
        ensure!(!self.changed, "the uplink credentials changed meanwhile: `ants signer` is asked again");
        Ok(self.why)
    }
}

/// Have `ants signer` sign `public_key` for `ant`, the ant `order` adds or the clone it makes, with the host
/// credentials at `host_creds`, and renew the uplink of `leaf`, if given, to carry it: the ant's user JWT, checked, and
/// the renewal, checked, for [`renew`].
pub(super) async fn sign<'a>(
    js: &jetstream::Context,
    host_creds: &Path,
    leaf: Option<(&'a LeafNode, Uplink)>,
    accounts: &[String],
    order: &AdminOrder,
    ant: &UserId,
    public_key: &str,
) -> Result<(String, Option<Renewal<'a>>)> {
    let uplink = leaf.as_ref().map(|(_, uplink)| uplink);
    let asked = uplink.map(Uplink::jwt).transpose()?;
    let (jwt, leaf_jwt) = match ask(js, host_creds, uplink, order, ant, public_key, SIGNER_WAIT).await? {
        EnrollReply::Approved { jwt, leaf_jwt, .. } => (jwt, leaf_jwt),
        EnrollReply::Rejected { reason, .. } => {
            bail!("`ants signer` refused the key: {}", reason.as_deref().unwrap_or("no reason given"))
        }
        EnrollReply::Retired { .. } => bail!("`ants signer` answered with a retirement"),
    };
    check_approval(&jwt, accounts, ant, public_key)?;
    let renewal = match (leaf.zip(asked), leaf_jwt) {
        (Some(((leaf, uplink), asked)), Some(renewed)) => {
            check_uplink(&renewed, accounts, &uplink.machine, &asked)?;
            Some((leaf, uplink.machine, renewed))
        }
        (Some(((_, uplink), _)), None) => {
            bail!("`ants signer` renewed no uplink credentials of the leaf node {} to carry {ant}", uplink.machine)
        }
        (None, _) => None,
    };
    Ok((jwt, renewal))
}

/// Have the leaf node use its uplink credentials of `renewal`, renewed to carry `ant`, or those `again` has the signer
/// renew while they change meanwhile: what came of it, or why it did not, said in the order's outcome. The ant is added
/// all the same, reaching only the ants of the machine until the uplink carries it.
pub(super) async fn renew<'a, 'f>(
    renewal: Renewal<'a>,
    ant: &UserId,
    again: impl Fn() -> BoxFuture<'f, Result<(String, Option<Renewal<'a>>)>>,
) -> Result<String, Left> {
    let mut renewed = use_renewed(renewal, ant).await;
    while let Err(Left { changed: true, .. }) = &renewed {
        match again().await {
            Ok((_, Some(renewal))) => renewed = use_renewed(renewal, ant).await,
            Ok((_, None)) => break,
            Err(e) => {
                tracing::warn!(%ant, error = format!("{e:#}"), "asking for the changed uplink credentials renewed");
                break;
            }
        }
    }
    renewed
}

async fn use_renewed((leaf, machine, renewed): Renewal<'_>, ant: &UserId) -> Result<String, Left> {
    let (renew, conf) = (leaf.renew, leaf.conf.clone());
    let renewed = tokio::task::spawn_blocking(move || renew(&conf, &renewed)).await.map_err(anyhow::Error::from);
    if matches!(renewed, Ok(Ok(Some(_)))) {
        crate::bus::pull_anew();
    }
    let (why, changed) = match renewed {
        Ok(Ok(Some(said))) => {
            return Ok(format!("the uplink credentials of {machine} were renewed to carry {ant}: {said}"));
        }
        Ok(Ok(None)) => {
            (format!("the uplink credentials of {machine} changed meanwhile and were left as they are"), true)
        }
        Ok(Err(e)) | Err(e) => {
            (format!("renewing the uplink credentials of {machine} to carry {ant} failed: {e:#}"), false)
        }
    };
    let why = format!(
        "{why}; until a human runs `ants auth leaf {machine} --add-ant {ant}` where the account key is, {ant} reaches \
         only the ants of this machine"
    );
    Err(Left { why, changed })
}

/// Check that `jwt`, the signer's renewal of `asked`, the uplink user JWT of `machine`'s leaf node, is the leaf node's
/// for the same key, which one of `accounts` signed.
pub(super) fn check_uplink(jwt: &str, accounts: &[String], machine: &Machine, asked: &str) -> Result<()> {
    let (claims, _) = ants_proto::verified_jwt(jwt).context("the renewed uplink credentials")?;
    if !accounts.contains(&claims.iss) {
        bail!(
            "the renewed uplink credentials are issued by {}, not by the account of the host credentials",
            claims.iss
        );
    }
    let key = ants_proto::verified_jwt(asked).context("the uplink credentials")?.0.sub;
    let name = format!("leaf-{machine}");
    if claims.sub != key || claims.name != name {
        bail!("the renewed uplink credentials are of {} ({}), not of {name} ({key})", claims.name, claims.sub);
    }
    Ok(())
}

/// Check that `jwt`, the signer's approval, is the user JWT of `ant` for `public_key`, which one of `accounts` signed.
fn check_approval(jwt: &str, accounts: &[String], ant: &UserId, public_key: &str) -> Result<()> {
    let (claims, _) = ants_proto::verified_jwt(jwt).context("the signed credentials")?;
    if !accounts.contains(&claims.iss) {
        bail!("the signed credentials are issued by {}, not by the account of the host credentials", claims.iss);
    }
    if claims.sub != public_key || claims.name != ant.as_str() {
        bail!("the signed credentials are of {} ({}), not of {ant} ({public_key})", claims.name, claims.sub);
    }
    Ok(())
}

/// The comment above the table of the ant added by `order`.
fn mark(order: &AdminOrder) -> String {
    format!("# added by {}'s order {}", order.admin, order.id)
}

/// Whether `line` is the comment above the table of an ant added by an order ([`mark`]), or cloned or moved by one
/// ([`super::clone`], [`super::moves`]).
pub(super) fn is_mark(line: &str) -> bool {
    let line = line.trim_end();
    line.strip_prefix("# added by ")
        .or_else(|| {
            let from = line.strip_prefix("# cloned from ").or_else(|| line.strip_prefix("# moved from "))?;
            from.split_once(" by ").map(|(_, rest)| rest)
        })
        .and_then(|rest| rest.rsplit_once("'s order "))
        .is_some_and(|(_, id)| id.parse::<ants_proto::Uuid>().is_ok())
}

/// The key to ask the signer about for `ant`: that of its credentials at `creds` if they are the ant's, else the one
/// waiting at `seed`, else a new one, kept there.
pub(super) fn key_for(creds: &Path, seed: &Path, ant: &UserId) -> Result<KeyPair> {
    if creds.exists() {
        let finding = creds::check(creds)?;
        if finding.name != ant.as_str() {
            bail!("{} are the credentials of {}, not of {ant}", creds.display(), finding.name);
        }
        return Ok(creds::load(creds, crate::secrets::keystore::os())?.1);
    }
    waiting_key(seed)
}

/// The key waiting at `seed`, else a new one, kept there.
pub(super) fn waiting_key(seed: &Path) -> Result<KeyPair> {
    match std::fs::read_to_string(seed) {
        Ok(text) => KeyPair::from_seed(text.trim()).map_err(|e| anyhow!("the key in {}: {e}", seed.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let key = KeyPair::new_user();
            write_secret(seed, &key.seed().map_err(|e| anyhow!("a new key: {e}"))?)?;
            Ok(key)
        }
        Err(e) => Err(e).with_context(|| format!("reading {}", seed.display())),
    }
}

/// The `[[ant]]` table of `ant` with `settings`, its credentials `creds` and `workdir` if given, below `mark`.
pub(super) fn entry(
    ant: &UserId,
    creds: &Path,
    workdir: Option<&Path>,
    settings: &Map<String, Value>,
    mark: &str,
) -> Result<String> {
    let path = |p: &Path| p.to_str().map(str::to_owned).with_context(|| format!("{} is not UTF-8", p.display()));
    let mut table = Table::new();
    table.insert("name", toml_edit::value(ant.as_str()));
    table.insert("creds", toml_edit::value(path(creds)?));
    if let Some(workdir) = workdir {
        table.insert("workdir", toml_edit::value(path(workdir)?));
    }
    for (key, value) in settings.iter().filter(|(key, _)| *key != "name") {
        table.insert(key, Item::Value(toml_value(value).with_context(|| key.clone())?));
    }
    table.decor_mut().set_prefix(format!("{mark}\n"));
    let mut tables = ArrayOfTables::new();
    tables.push(table);
    let mut doc = DocumentMut::new();
    doc.insert("ant", Item::ArrayOfTables(tables));
    Ok(doc.to_string())
}

/// `text` with `entry` appended, as [`config::append`] does.
pub(super) fn entry_text(text: &str, entry: &str) -> String {
    let mut text = text.to_owned();
    if !text.is_empty() {
        if !text.ends_with('\n') {
            text.push('\n');
        }
        text.push('\n');
    }
    text.push_str(entry);
    text
}

/// Write `contents` to `path`, readable by its owner only. The file is written beside it, then renamed over it: a
/// daemon killed meanwhile leaves `path` as it was, never empty or cut short, as a key or credentials read back after a
/// restart must be whole.
pub(super) fn write_secret(path: &Path, contents: &str) -> Result<()> {
    use std::io::Write as _;
    let mut new = path.as_os_str().to_owned();
    new.push(".new");
    let new = PathBuf::from(new);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let written = (|| {
        let mut file = options.open(&new)?;
        #[cfg(unix)]
        file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&new, path)
    })();
    written.with_context(|| format!("writing {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_secret_replaces_the_file_whole_and_only_its_owner_reads_it() {
        let dir = ants_test_support::scratch_dir("write-secret");
        let path = dir.join("dev-a.creds");
        std::fs::write(&path, "old credentials").unwrap();
        write_secret(&path, "new credentials").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new credentials");
        assert!(!dir.join("dev-a.creds.new").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        }
        ants_test_support::remove_scratch(&dir);
    }

    #[test]
    fn a_new_key_is_kept_whole_whatever_a_kill_left_beside_it() {
        let dir = ants_test_support::scratch_dir("waiting-key");
        let seed = dir.join("key.nk");
        // A daemon killed while writing a new key leaves only the file beside it.
        std::fs::write(dir.join("key.nk.new"), "").unwrap();
        let key = waiting_key(&seed).unwrap();
        assert_eq!(waiting_key(&seed).unwrap().public_key(), key.public_key(), "the key kept is read back");
        assert!(!dir.join("key.nk.new").exists());
        ants_test_support::remove_scratch(&dir);
    }
}
