//! Requests carrying an order to move an ant ([`AdminOp::Move`]), which the daemons of both its machines send.
//!
//! - The machine the ant moves to has its new key signed, once the one it leaves released it, as the ant's identity
//!   record says ([`AntIdentity::moved`]). Until the move is finished the ant holds its earlier key too, and the hub
//!   takes what it sends from the outboxes of both machines. Asking again after the ant was taken back, the machine has
//!   that key revoked and the ant dropped from its leaf node.
//! - The machine the ant left has the ant's earlier keys revoked, once the other adopted it
//!   ([`AntIdentity::arrived`]), and the ant dropped from its own leaf node. The ant keeps its team, channels, consumers
//!   and trail runs.
//!
//! Each request is decided anew, so one asked again gets the same answer while the move stands where it did. An order a
//! key was signed on stands from then on, as it did then: the move finishes even days later, when the admin's
//! credentials expired or were revoked.

use std::collections::BTreeSet;

use ants_daemon::profile::identity::Identity;
use ants_proto::{AdminOp, AdminOrder, AntIdentity, EnrollReply, EnrollRequest, Machine};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, Utc};

use super::{check_key, first, leave_leaf, listed, sign};
use crate::credentials::approver::Approver;
use crate::credentials::issued::{self, Issued, Kind};
use crate::credentials::{push, revoke};
use crate::signing::signer::live;

/// A request carrying a move order, which `machine` proved.
pub(super) struct Asked<'a> {
    pub approver: &'a Approver,
    pub url: &'a str,
    pub request: &'a EnrollRequest,
    pub order: &'a AdminOrder,
    pub machine: &'a Machine,
    pub revoked: &'a BTreeSet<String>,
}

impl Asked<'_> {
    /// What to answer it at `now`.
    pub(super) async fn decide(&self, now: DateTime<Utc>) -> Result<EnrollReply> {
        let Self { approver, request, order, machine, revoked, .. } = *self;
        let issued = issued::issued(&approver.dir)?;
        let signed = issued.iter().find(|i| i.order == Some(order.id) && i.name == request.ant.as_str());
        let at = match signed {
            Some(signed) => DateTime::from_timestamp(i64::try_from(signed.issued_at)?, 0).context("no such time")?,
            None => now,
        };
        order
            .verify(&order.subject(), [approver.account.as_str()], |key| signed.is_none() && revoked.contains(key), at)
            .context("the order")?;
        ensure!(order.ant == request.ant, "the order is about {}, not {}", order.ant, request.ant);
        let record = Identity::new(approver.hub(), approver.js_domain(), &order.ant).await?.read_kept().await?;
        match &order.op {
            _ if *machine == order.machine => self.left(&issued, signed, record).await,
            AdminOp::Move { to, .. } if to == machine => self.arriving(&issued, signed, record).await,
            op => bail!("the order is for {} to {}, not for {machine}", order.machine, op.describe()),
        }
    }

    /// Asked by the machine the ant moves to: sign the key, or, when it is `signed`, the one signed on the order, and the
    /// ant was taken back or the key revoked, leave the ant no right there.
    async fn arriving(
        &self,
        issued: &[Issued],
        signed: Option<&Issued>,
        record: Option<AntIdentity>,
    ) -> Result<EnrollReply> {
        let Self { approver, request, order, machine, revoked, .. } = *self;
        let (ant, key) = (&request.ant, request.public_key.as_str());
        // Another order under the id of one a key was signed on may be anyone's: the record says where the ant went.
        if let Some(to) = record.as_ref().and_then(|record| record.target_of(order.id)).filter(|to| *to != machine) {
            bail!("the order moves {ant} to {to}, not to {machine}");
        }
        let stands = record.map(|record| record.target_of(order.id).is_some());
        if let Some(signed) = signed.filter(|s| s.key == key && (stands == Some(false) || revoked.contains(key))) {
            return self.drop_keys(signed, signed, |k| k == key).await;
        }
        ensure!(stands == Some(true), "{} has not released {ant} on the order, or took it back", order.machine);
        check_key(issued, request, order, revoked)?;
        let mut held = live(&approver.dir)?;
        held.retain(|i| i.name == ant.as_str());
        ensure!(!held.is_empty(), "{ant} holds no live key: it was retired or revoked");
        if let Some(other) = held.iter().find(|i| !matches!(i.kind, Kind::Ant | Kind::Assistant)) {
            bail!("the bus holds credentials named {ant} that are no ant's (key {})", other.key);
        }
        // The machine an assistant runs on acts for its human, so only the human picks it, as on adding one.
        let human = held.iter().find_map(|i| i.assistant_of.as_ref());
        if let Some(human) = human.filter(|human| **human != order.admin) {
            bail!("only {human} moves {ant}, its assistant: the order is {}'s", order.admin);
        }
        sign(approver, request, order, machine, revoked, human).await
    }

    /// Asked by the machine the ant left: revoke the keys the ant held before `signed`, the one signed on the order,
    /// and their renewals.
    async fn left(
        &self,
        issued: &[Issued],
        signed: Option<&Issued>,
        record: Option<AntIdentity>,
    ) -> Result<EnrollReply> {
        let Self { approver, request, order, machine, .. } = *self;
        let (ant, key) = (&request.ant, request.public_key.as_str());
        let signed = signed.with_context(|| format!("no key of {ant} was signed on the order: it has not moved"))?;
        let new = first(issued, ant, &signed.key)?;
        let earlier = |key: &str| first(issued, ant, key).is_ok_and(|first| first < new);
        let asked = &issued[listed(issued, ant, key)?];
        ensure!(earlier(key), "{ant} got the key {key} no earlier than the one signed on the order");
        let adopted = record.is_some_and(|r| r.arrived_on(order.id));
        // None live: revoked by this order already, or by a human, who may have added the ant again since.
        if !adopted && live(&approver.dir)?.iter().any(|i| earlier(&i.key)) {
            bail!("{ant} has not arrived where the order moves it: its key on {machine} stays");
        }
        self.drop_keys(asked, signed, earlier).await
    }

    /// Revoke the ant's keys `gone` tells, pushing the account to the hub, and drop the ant, whose key on the machine
    /// is `asked`, from the machine's leaf node: the answer names those revoked since `signed` was.
    async fn drop_keys(&self, asked: &Issued, signed: &Issued, gone: impl Fn(&str) -> bool) -> Result<EnrollReply> {
        let Self { approver, url, request, machine, revoked, .. } = *self;
        let dir = approver.dir.as_path();
        let keys: Vec<String> = live(dir)?.into_iter().map(|i| i.key).filter(|key| gone(key)).collect();
        if !keys.is_empty() {
            revoke::revoke(dir, None, &keys)?;
        }
        let since = revoke::revoked(dir)?.into_iter().filter(|r| r.revoked_at >= signed.issued_at && gone(&r.key));
        let keys: Vec<String> = since.map(|r| r.key).collect();
        // Asked again as well, for a push that failed.
        let push_error =
            if keys.is_empty() { None } else { push::push_revocations(url, approver.js_domain(), dir).await.err() };
        let (leaf_jwt, leaf_error) = leave_leaf(approver, request, machine, asked, revoked).await;
        Ok(EnrollReply::Retired {
            ant: request.ant.clone(),
            public_key: request.public_key.clone(),
            revoked: keys,
            push_error: push_error.map(|e| format!("{e:#}")),
            leaf_jwt,
            leaf_error,
        })
    }
}
