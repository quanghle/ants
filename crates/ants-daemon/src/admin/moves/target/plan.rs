//! Checking that a machine can take an ant moving to it, before its source stops it ([`plan()`]), and how the ant is set
//! up there: the settings its source offers, as a plain `[[ant]]` table, with the order's over them. What they say of
//! its home or a path in it, they say of its new home.

use std::path::{Path, PathBuf};

use ants_proto::provider::normalize_remote;
use ants_proto::{AdminOp, AdminOrder, LeftWork, MoveOffer, MoveReport, NamedPath};
use anyhow::{Context as _, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::staged::Staged;
use crate::admin::add::{check_given, entry, entry_text, leaf_uplink};
use crate::admin::{NO_CONFIG, Orders};
use crate::config;

/// Settings of the source's that say nothing on another machine: how it reaches the bus, and what names the ant or
/// comes with a template.
const NOT_MOVED: [&str; 9] =
    ["name", "creds", "home", "nats", "js_domain", "template", "added_by", "allow_sets", "builtin"];

/// How a moving ant is set up on its new machine.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Plan {
    /// The settings of its `[[ant]]` table but its name and credentials.
    pub(super) settings: Map<String, Value>,
    pub(super) home: PathBuf,
    /// What the move's outcome says, as far as known.
    pub(super) report: MoveReport,
}

/// The comment above the table of the ant `order` moves here.
pub(super) fn mark(order: &AdminOrder) -> String {
    format!("# moved from {} by {}'s order {}", order.machine, order.admin, order.id)
}

/// Check that the machine can take the ant of `order`, which its source describes as `offer`.
pub(super) fn plan(orders: &Orders, order: &AdminOrder, offer: &MoveOffer) -> Result<Plan> {
    let AdminOp::Move { settings: given, ignore_missing, .. } = &order.op else { bail!("the order moves nothing") };
    let (ant, machine) = (&order.ant, &orders.machine);
    let path = &orders.config.as_ref().context(NO_CONFIG)?.path;
    let (base, user_home) = (path.parent().unwrap_or(Path::new(".")), config::home_dir()?);
    check_given(given, ant)?;
    if config::load(path)?.ants.iter().any(|a| a.name == *ant) {
        bail!("config {} lists {ant} already", path.display());
    }
    let creds = Staged::of(orders, order)?.creds;
    ensure!(!creds.exists(), "{machine} holds credentials of {ant} already: {}", creds.display());
    leaf_uplink(orders.leaf.as_ref())?;
    let home = match given.get("home") {
        Some(home) => config::resolve(Path::new(home.as_str().context("home is no string")?), base, &user_home),
        None => config::default_home(&user_home, ant.as_str()),
    };
    if std::fs::read_dir(&home).is_ok_and(|mut dir| dir.next().is_some()) {
        bail!("{ant}'s home {} holds files already", home.display());
    }

    let mut settings = offer.settings.clone();
    settings.retain(|key, _| !NOT_MOVED.contains(&key.as_str()));
    settings.values_mut().for_each(|value| rehome(value, &offer.home, &home));
    settings.extend(given.iter().filter(|(key, _)| *key != "name").map(|(k, v)| (k.clone(), v.clone())));
    let workdir = settings.get("workdir").and_then(Value::as_str).context("the ant has no workdir")?;
    let workdir = config::resolve(Path::new(workdir), base, &user_home);
    if !workdir.starts_with(&home) {
        check_workdir(&workdir, given.contains_key("workdir"), offer.origin.as_deref())?;
    }
    let missing = missing(offer, given, &home);
    if !missing.is_empty() && !ignore_missing {
        let missing: Vec<_> = missing.iter().map(|p| format!("{} ({})", p.path.display(), p.named_by)).collect();
        bail!("{ant}'s settings name paths missing on {machine}: {}", missing.join(", "));
    }
    check_settings(orders, order, &creds, &settings, if workdir.exists() { &workdir } else { base })?;

    let report = MoveReport {
        workdir: Some(workdir),
        home: Some(home.clone()),
        missing,
        left: offer.left.iter().map(|left| left_behind(left, offer, order)).collect(),
        size: offer.size,
        ..MoveReport::default()
    };
    Ok(Plan { settings, home, report })
}

/// Check that `workdir`, `given` by the order or else the source's, is here: the source's only as a checkout of `origin`,
/// as it is there.
fn check_workdir(workdir: &Path, given: bool, origin: Option<&str>) -> Result<()> {
    let origin = origin.and_then(normalize_remote);
    let here = workdir.is_dir();
    if here && (given || (origin.is_some() && crate::provider::context::repository(workdir) == origin)) {
        return Ok(());
    }
    let clone = origin.map_or_else(String::new, |origin| format!("clone {origin} there or "));
    let workdir = workdir.display();
    match (given, here) {
        (true, _) => bail!("there is no workdir {workdir}: {clone}name another"),
        (false, true) => bail!("{workdir} is no checkout of what the ant works on: {clone}name a workdir"),
        (false, false) => bail!("there is no workdir {workdir} as on the ant's machine: {clone}name a workdir"),
    }
}

/// The paths outside its home that the ant's settings name and the machine lacks, those the order replaces aside.
fn missing(offer: &MoveOffer, given: &Map<String, Value>, home: &Path) -> Vec<NamedPath> {
    let replaced = |named_by: &str| {
        (given.contains_key("env") && named_by.starts_with("env."))
            || (given.contains_key("harness") && named_by.starts_with("harness"))
    };
    let env = given.get("env").and_then(Value::as_object).into_iter().flatten();
    let set = env.filter_map(|(name, value)| {
        let path = PathBuf::from(value.as_str()?);
        (path.is_absolute() && !path.starts_with(home)).then(|| NamedPath { path, named_by: format!("env.{name}") })
    });
    let offered = offer.paths.iter().filter(|named| !replaced(&named.named_by)).cloned();
    offered.chain(set).filter(|named| !named.path.exists()).collect()
}

/// Check that the machine's config takes the ant with `settings`, which work in `workdir`, and that its harness is
/// installed.
fn check_settings(
    orders: &Orders,
    order: &AdminOrder,
    creds: &Path,
    settings: &Map<String, Value>,
    workdir: &Path,
) -> Result<()> {
    let path = &orders.config.as_ref().context(NO_CONFIG)?.path;
    let mut settings = settings.clone();
    settings.insert("workdir".to_owned(), Value::from(workdir.to_str().context("the workdir is not UTF-8")?));
    let text = std::fs::read_to_string(path).with_context(|| format!("reading config {}", path.display()))?;
    let text = entry_text(&text, &entry(&order.ant, creds, None, &settings, &mark(order))?);
    let loaded = config::parse(&text, &std::path::absolute(path)?, &config::home_dir()?)
        .with_context(|| format!("the config with {} added", order.ant))?;
    let ant = loaded.ants.into_iter().find(|a| a.name == order.ant).context("the ant is not listed")?;
    let harness = ant.into_config(&orders.nats, &loaded.harnesses)?.harness;
    let env: Vec<_> = harness.env.into_iter().collect();
    ensure!(
        harness.harness.locate(&env).is_some(),
        "the harness {} of {} is not installed on {}",
        harness.harness,
        order.ant,
        orders.machine
    );
    Ok(())
}

/// `left` as it is after the move, in the old home, which the source renames.
fn left_behind(left: &LeftWork, offer: &MoveOffer, order: &AdminOrder) -> LeftWork {
    let mut old_home = offer.home.clone().into_os_string();
    old_home.push(format!(".moved-{}", order.id));
    LeftWork { path: moved(&left.path, &offer.home, Path::new(&old_home)), ..left.clone() }
}

/// `path`, in `to` when it was in `from`.
fn moved(path: &Path, from: &Path, to: &Path) -> PathBuf {
    match path.strip_prefix(from) {
        Ok(inside) => to.components().chain(inside.components()).collect(),
        Err(_) => path.to_owned(),
    }
}

/// Have the strings of `value` that are paths in `from` be the ones in `to`.
fn rehome(value: &mut Value, from: &Path, to: &Path) {
    match value {
        Value::String(text) => {
            if let Some(path) = moved(Path::new(text), from, to).to_str() {
                *text = path.to_owned();
            }
        }
        Value::Array(items) => items.iter_mut().for_each(|item| rehome(item, from, to)),
        Value::Object(fields) => fields.values_mut().for_each(|field| rehome(field, from, to)),
        _ => {}
    }
}
