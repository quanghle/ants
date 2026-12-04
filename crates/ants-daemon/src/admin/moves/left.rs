//! What moves leave on a machine once they ended: the old home of an ant that moved away, named `<home>.moved-<order>`,
//! and the move's record. Both go [`KEPT_FOR`] after the move ended ([`sweep`]).

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_proto::{MoveRecord, Uuid};
use anyhow::{Context as _, Result, ensure};
use chrono::Utc;

use crate::admin::Orders;
use crate::records::direct_kv::DirectKv;

/// How long the home an ant left and the record of an ended move are kept.
pub(super) const KEPT_FOR: Duration = Duration::from_hours(7 * 24);
const SWEEP_EVERY: Duration = Duration::from_hours(1);

/// What `home` is named once its ant moved away on `order`.
pub(super) fn left_home(home: &Path, order: Uuid) -> PathBuf {
    let mut left = home.as_os_str().to_owned();
    left.push(suffix(order));
    left.into()
}

/// The home that [`left_home`] named `left`.
pub(super) fn home_of(left: &Path, order: Uuid) -> Result<PathBuf> {
    let name = left.file_name().and_then(|name| name.to_str()?.strip_suffix(&suffix(order)));
    let name = name.filter(|name| !name.is_empty() && left.is_absolute());
    Ok(left.with_file_name(name.with_context(|| format!("{} is no home left on order {order}", left.display()))?))
}

fn suffix(order: Uuid) -> String {
    format!(".moved-{order}")
}

/// Remove what the moves of the machine left once its time came, until dropped.
pub(super) async fn sweep(machines: &DirectKv, orders: &Orders) {
    let mut every = tokio::time::interval(SWEEP_EVERY);
    loop {
        every.tick().await;
        if let Err(e) = sweep_once(machines, orders).await {
            tracing::warn!(machine = %orders.machine, error = format!("{e:#}"), "removing what moves of ants left");
        }
    }
}

pub(super) async fn sweep_once(machines: &DirectKv, orders: &Orders) -> Result<()> {
    let over = |m: &MoveRecord| m.step.ended() && Utc::now() > m.updated_at + KEPT_FOR;
    let find = |moves: &mut Vec<MoveRecord>| moves.iter().filter(|m| over(m)).cloned().collect::<Vec<_>>();
    for MoveRecord { order, left_home, .. } in orders.moves.change(machines, &orders.machine, find).await? {
        if let Some(home) = left_home {
            let id = order.id;
            if let Err(e) = tokio::task::spawn_blocking(move || remove(&home, id)).await? {
                tracing::warn!(ant = %order.ant, error = format!("{e:#}"), "keeping the home of an ant that moved away");
                continue;
            }
        }
        orders.moves.change(machines, &orders.machine, |moves| moves.retain(|m| m.order.id != order.id)).await?;
    }
    Ok(())
}

/// Remove `home`, left on `order`, if it is still there.
fn remove(home: &Path, order: Uuid) -> Result<()> {
    home_of(home, order)?;
    match std::fs::symlink_metadata(home) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        found => ensure!(found?.is_dir(), "{} is no directory", home.display()),
    }
    std::fs::remove_dir_all(home).with_context(|| format!("removing {}", home.display()))?;
    tracing::info!(home = %home.display(), "removed the home of an ant that moved away");
    Ok(())
}

#[cfg(test)]
mod tests {
    use ants_proto::{AdminOp, AdminOrder, MACHINES_BUCKET, MoveStep};
    use ants_test_support::{NatsServer, human, scratch_dir};

    use super::*;
    use crate::admin::moves::stream::tests::orders;
    use crate::bus;

    #[test]
    fn only_a_home_left_on_the_order_is_removed() {
        let dir = scratch_dir("left-homes").canonicalize().unwrap();
        let (order, home) = (Uuid::now_v7(), dir.join("dev-a"));
        let left = left_home(&home, order);
        assert_eq!(home_of(&left, order).unwrap(), home);
        for kept in [&home, &left_home(&home, Uuid::now_v7()), &dir.join(suffix(order))] {
            std::fs::create_dir_all(kept).unwrap();
            assert!(remove(kept, order).is_err() && kept.is_dir());
        }
        assert!(remove(Path::new(left.file_name().unwrap()), order).is_err(), "relative");
        remove(&left, order).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&home, &left).unwrap();
            assert!(remove(&left, order).is_err() && home.is_dir(), "a link is not followed");
            std::fs::remove_file(&left).unwrap();
        }
        std::fs::create_dir_all(left.join("notes")).unwrap();
        remove(&left, order).unwrap();
        assert!(!left.exists() && home.is_dir());
    }

    #[tokio::test]
    async fn a_move_is_forgotten_with_its_old_home_a_week_after_it_ended() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus::connect(&server.url, None, None, &human(), "test").await.unwrap();
        crate::hub::init(&js, |_| true).await.unwrap();
        let machines = DirectKv::new(&js, None, MACHINES_BUCKET).await.unwrap();
        let orders = orders(&nkeys::KeyPair::new_account(), "m1");
        let home = server.dir().join("dev-a");
        let record = |step, ended: Duration| {
            let op = AdminOp::Move {
                to: "m2".parse().unwrap(),
                settings: Default::default(),
                check: false,
                ignore_missing: false,
            };
            let order =
                AdminOrder::new("alice".parse().unwrap(), orders.machine.clone(), "dev-a".parse().unwrap(), op, "");
            let left_home = left_home(&home, order.id);
            std::fs::create_dir_all(&left_home).unwrap();
            let moved = MoveRecord::new(order, orders.machine.clone());
            MoveRecord { step, left_home: Some(left_home), updated_at: Utc::now() - ended, ..moved }
        };
        let hour = Duration::from_hours(1);
        let gone = record(MoveStep::Done, KEPT_FOR + hour);
        let mut foreign = record(MoveStep::Done, KEPT_FOR + hour);
        foreign.left_home = Some(home.clone());
        std::fs::create_dir_all(&home).unwrap();
        let kept = [record(MoveStep::Done, KEPT_FOR - hour), record(MoveStep::Finishing, KEPT_FOR + hour), foreign];
        let all = [&[gone.clone()][..], &kept].concat();
        orders.moves.change(&machines, &orders.machine, |moves| *moves = all).await.unwrap();
        sweep_once(&machines, &orders).await.unwrap();
        let left = orders.moves.change(&machines, &orders.machine, |moves| moves.clone()).await.unwrap();
        assert_eq!(left, kept);
        assert!(!gone.left_home.unwrap().exists());
        assert!(kept.iter().all(|record| record.left_home.as_ref().unwrap().is_dir()));
    }
}
