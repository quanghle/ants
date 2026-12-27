//! A change to a channel's entry as a human makes it: `ants channel create`, `set`, `add` and `remove`, and in `ants
//! chat` the channel view's members editor and `/channel`. The same checks refuse it, and the same compare-and-set
//! update ([`super::update`]) writes it.

pub use ants_tui::channel::{Change, Changed, Manage, Managed};

use ants_proto::{ChannelEntry, ChannelId, Humans, JsDomain, TeamDirectory, UserId};
use anyhow::Result;
use async_nats::jetstream::{self, kv};

use crate::ants::colony;
use crate::people::humans::{self, Me};

pub(crate) trait ManageIo {
    async fn run(
        &self,
        js: &jetstream::Context,
        me: &Me,
        domain: Option<&JsDomain>,
        channel: &ChannelId,
    ) -> Result<Managed>;
}
impl ManageIo for Manage {
    /// Do it to `channel` as `me`, the teams read in JetStream domain `domain`.
    async fn run(
        &self,
        js: &jetstream::Context,
        me: &Me,
        domain: Option<&JsDomain>,
        channel: &ChannelId,
    ) -> Result<Managed> {
        let kv = super::open(js).await?;
        let (Self::Create(change) | Self::Change(change)) = self else {
            super::delete(&kv, channel).await?;
            let line = format!("deleted #{channel}; the posts to #{channel} stay in the stream");
            return Ok(Managed { line, warnings: Vec::new() });
        };
        let humans = humans::load(js, me).await;
        // A change removing members alone names no one a team could be.
        let removing = *change == Change { remove: change.remove.clone(), ..Change::default() };
        let teams = if removing { None } else { teams(js, domain).await };
        if let Self::Change(change) = self {
            let changed = change.write(js, &kv, channel, &humans, teams.as_ref()).await?;
            return Ok(Managed { line: super::describe(&changed.entry), warnings: changed.warnings });
        }
        change.check(channel, &humans, teams.as_ref())?;
        let mut entry = ChannelEntry::new(channel.clone());
        change.apply(&mut entry);
        super::create(&kv, &entry).await?;
        let named = entry.members.iter().chain(&entry.messenger).chain(&entry.owner);
        let ants: Vec<&UserId> = named.filter(|u| !humans.contains(u)).collect();
        let warnings = colony::unserved_warnings(js, &ants).await;
        Ok(Managed { line: format!("created {}", super::describe(&entry)), warnings })
    }
}

/// The team directory a change is checked against ([`Change::check`]): None when the bus keeps no teams, or, warned
/// of, when it cannot be read.
pub async fn teams(js: &jetstream::Context, js_domain: Option<&ants_proto::JsDomain>) -> Option<TeamDirectory> {
    crate::teams::read_of(js, js_domain).await.unwrap_or_else(|e| {
        tracing::warn!("not checking whether the users named are teams: {e:#}");
        None
    })
}

pub(crate) trait ChangeIo {
    async fn write(
        &self,
        js: &jetstream::Context,
        kv: &kv::Store,
        channel: &ChannelId,
        humans: &Humans,
        teams: Option<&TeamDirectory>,
    ) -> Result<Changed>;
}
impl ChangeIo for Change {
    /// Check the change and write it to the entry of `channel` in `kv`, the channels bucket, `humans` telling the
    /// humans from the ants and `teams` the teams.
    async fn write(
        &self,
        js: &jetstream::Context,
        kv: &kv::Store,
        channel: &ChannelId,
        humans: &Humans,
        teams: Option<&TeamDirectory>,
    ) -> Result<Changed> {
        self.check(channel, humans, teams)?;
        let (entry, (added, removed)) = super::update(kv, channel, |entry| self.apply(entry)).await?;
        let mut warnings: Vec<String> = Vec::new();
        for user in self.add.iter().filter(|u| !added.contains(u)) {
            warnings.push(format!("{user} is already a member of #{channel}"));
        }
        for user in self.remove.iter().filter(|u| !removed.contains(u)) {
            warnings.push(format!("{user} is no member of #{channel}"));
        }
        let named = self.members.iter().flatten().chain(&added);
        let named = named.chain(self.messenger.iter().flatten()).chain(self.owner.iter().flatten());
        let ants: Vec<&UserId> = named.filter(|u| !humans.contains(u)).collect();
        warnings.extend(colony::unserved_warnings(js, &ants).await);
        Ok(Changed { entry, added, removed, warnings })
    }
}
