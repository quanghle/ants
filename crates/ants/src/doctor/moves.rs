//! Moves of ants between machines (`ants ant move`): those that got stuck, the ants an ended one keeps from being served
//! here, and the homes they left on this machine.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use ants_daemon::config::{self, Ant};
use ants_daemon::leaving::Marker;
use ants_proto::{MACHINES_BUCKET, Machine, MoveRecord, Uuid, subject};
use chrono::{DateTime, TimeDelta, Utc};

use super::{Check, Connected, NETWORK_TIMEOUT};
use crate::admin::orders::moves::{self, Move};
use crate::text::{short, since};

/// How long a move may go without getting further before a warning.
const STUCK: TimeDelta = TimeDelta::minutes(10);

/// The moves on the bus, and the homes left on this machine, `here`, which serves `ants`; `home` is the user's home
/// directory.
pub(super) async fn check_moves(
    connected: Option<&Connected>,
    ants: &[Ant],
    here: &Machine,
    home: Option<&Path>,
) -> Vec<Check> {
    let records = read(connected).await;
    let left = left_homes(records.as_deref().unwrap_or_default(), ants, here, home);
    let held = records.as_ref().map_or_default(|records| held(records, ants, here, home));
    let check = "moves";
    let checked = match records {
        Ok(records) => stuck(&moves::merged(records), Utc::now()),
        Err(why) => Check::skip(check, why),
    };
    std::iter::once(checked).chain(held).chain(left).collect()
}

/// The machines' records of their moves, else why they are unread.
async fn read(connected: Option<&Connected>) -> Result<Vec<MoveRecord>, String> {
    let connected = connected.ok_or("no connection to read the moves over")?;
    if !connected.rights.may_publish(&format!("$JS.API.DIRECT.GET.{}", subject::kv_stream(MACHINES_BUCKET))) {
        return Err(format!("the credentials may not read {MACHINES_BUCKET}"));
    }
    match tokio::time::timeout(NETWORK_TIMEOUT, moves::records(&connected.js)).await {
        Ok(read) => read.map_err(|e| format!("no moves read: {e:#}")),
        Err(_) => Err(format!("{MACHINES_BUCKET} unread within 5s")),
    }
}

/// A warning naming each move of `moves` in progress that neither machine got further with for [`STUCK`].
pub(super) fn stuck(moves: &[Move], now: DateTime<Utc>) -> Check {
    let check = "moves";
    let going: Vec<&Move> = moves.iter().filter(|m| m.in_progress()).collect();
    let stuck: Vec<String> = going
        .iter()
        .filter(|m| now - m.updated_at >= STUCK)
        .map(|m| {
            let [from, to] = m.sides().map(|(machine, stands)| format!("{machine} ({})", moves::step(stands)));
            let errors: String = m.errors().iter().map(|error| format!("; {error}")).collect();
            format!("{} from {from} to {to} for {}{errors}", m.ant, short(since(m.updated_at, now)))
        })
        .collect();
    if stuck.is_empty() {
        return Check::ok(check, format!("{} moves of ants between machines in progress, none stuck", going.len()));
    }
    Check::warn(
        check,
        format!("got no further: {}", stuck.join("; ")),
        vec![
            "start the daemons of both machines, as `ants machines` lists them, and see their logs: the move goes on by \
             itself"
                .to_owned(),
        ],
    )
}

/// A warning for each of `ants` that no daemon serves on this machine, `here`: its home is marked as leaving on a move
/// that `records` hold as ended, or not at all.
pub(super) fn held(records: &[MoveRecord], ants: &[Ant], here: &Machine, home: Option<&Path>) -> Vec<Check> {
    let going = |order| records.iter().any(|r| r.machine == *here && r.order.id == order && !r.step.ended());
    let check = |ant: &Ant| {
        let home = ant.home.clone().or_else(|| Some(config::default_home(home?, ant.name.as_str())))?;
        let marker = Marker::new(&home);
        if !marker.exists() || marker.order().is_some_and(going) {
            return None;
        }
        let detail = format!("{} is not served: its home is marked as leaving on a move that ended", ant.name);
        let fix = format!(
            "remove {} to have it served here, or its [[ant]] table if `ants machines` lists it on another machine",
            marker.path().display()
        );
        Some(Check::warn("moves", detail, vec![fix]))
    };
    ants.iter().filter_map(check).collect()
}

/// The homes moves left on the machine `here`, as its `records` name them and as `<home>.moved-<order>` beside the homes
/// of `ants` and the default ones under `home`.
pub(super) fn left_homes(records: &[MoveRecord], ants: &[Ant], here: &Machine, home: Option<&Path>) -> Option<Check> {
    let recorded = records.iter().filter(|r| r.machine == *here).filter_map(|r| r.left_home.clone());
    let mut left: BTreeSet<PathBuf> = recorded.filter(|home| home.is_dir()).collect();
    let default = home.map(|home| config::default_home(home, "ant"));
    let homes = ants.iter().filter_map(|ant| ant.home.clone()).chain(default);
    for beside in homes.filter_map(|home| Some(home.parent()?.to_owned())).collect::<BTreeSet<_>>() {
        let entries = std::fs::read_dir(&beside).into_iter().flatten().flatten().map(|entry| entry.path());
        left.extend(entries.filter(|path| left_by_move(path) && path.is_dir()));
    }
    if left.is_empty() {
        return None;
    }
    let homes: Vec<String> = left.iter().map(|home| home.display().to_string()).collect();
    let detail = format!("left here by moves, which the daemon removes 7 days after each: {}", homes.join(", "));
    Some(Check::ok("moved homes", detail))
}

/// Whether `path` is named as a move leaves an ant's old home: `<home>.moved-<order>`.
fn left_by_move(path: &Path) -> bool {
    let order = path.file_name().and_then(|name| name.to_str()?.rsplit_once(".moved-"));
    order.is_some_and(|(_, order)| order.parse::<Uuid>().is_ok())
}
