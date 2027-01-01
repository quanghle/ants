//! What each kind of credentials may publish and subscribe to ([`Permissions`]), which `ants auth` puts in the user
//! JWTs it issues: a human's or an ant's, a human's web device's, an assistant's, a leaf node's uplink, a machine's
//! host connection, a webhook's, an observer's, and those of enrollment, bootstrap and the services, versioned by
//! [`PERMISSIONS_VERSION`].

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::subject::kv_stream;

mod assistant;
mod directory;
mod domain;
mod enrollment;
mod hooks;
mod host;
mod human;
mod leaf;
mod services;
mod user;
mod web;

pub use domain::js_domain_of;
pub use hooks::Destination;
pub use human::{CARD_KEYS, card_rights};
pub use leaf::LeafRole;
pub use services::{
    FORGE_CONSUMER, FORGE_CURSORS_BUCKET, FORGE_EVENTS, FORGE_INBOX, FORGE_REVOCATIONS, FORGE_STATE_BUCKET,
    FORGE_STREAM,
};
pub use web::{WEB_TAG, is_web};

/// Whether the permission subject `pattern` allows publishing `subject`, a permission subject too: token by token, `*`
/// standing for any one token and `>` for the rest.
fn covers(pattern: &str, subject: &str) -> bool {
    let mut subject = subject.split('.');
    for token in pattern.split('.') {
        match (token, subject.next()) {
            (">", Some(_)) => return true,
            ("*", Some(s)) if s != ">" => {}
            (t, Some(s)) if t == s => {}
            _ => return false,
        }
    }
    subject.next().is_none()
}

/// What acks the messages `consumer` of `stream` delivers, with nats-server's `js_ack_fc_v2`. The domain token
/// is `_` when the server holding the stream has none; either way credentials publish only in their own account.
fn ack_subject(stream: &str, consumer: &str) -> String {
    format!("$JS.ACK.*.*.{stream}.{consumer}.>")
}

/// What answers the v2 flow control of `stream` in JetStream domain `domain` (`*` for any).
fn flow_control_subject(domain: &str, stream: &str) -> String {
    format!("$JS.FC.{domain}.*.{stream}.>")
}

/// What the ordered consumers of `stream` need, behind listing and watching a KV bucket: creating one, first unnamed
/// (`CONSUMER.CREATE.<stream>`); answering its flow control; looking it up after an idle heartbeat when KV history or
/// keys may have lost an entry before delivery; and, when async-nats recreates it after a reconnect or missed
/// heartbeats, deleting the old one by name and creating the next under a name, with its filter when it has one
/// (`CONSUMER.CREATE.<stream>.<name>[.<filter>]`). The named form also lets the credentials create a durable consumer
/// of `stream`, which each stream's `max_consumers` bounds.
fn ordered_consumer_subjects(stream: &str) -> [String; 5] {
    [
        format!("$JS.API.CONSUMER.CREATE.{stream}"),
        format!("$JS.API.CONSUMER.CREATE.{stream}.>"),
        format!("$JS.API.CONSUMER.DELETE.{stream}.*"),
        format!("$JS.API.CONSUMER.INFO.{stream}.*"),
        flow_control_subject("*", stream),
    ]
}

/// Subjects a set of credentials may publish and subscribe to. Everything else is denied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Permissions {
    pub publish: Vec<String>,
    pub subscribe: Vec<String>,
}

impl Permissions {
    /// Whether they allow publishing `subject`: one of [`Permissions::publish`] covers it, token by token.
    pub fn publishes(&self, subject: &str) -> bool {
        self.publish.iter().any(|pattern| covers(pattern, subject))
    }

    /// Whether they allow subscribing to `subject`: one of [`Permissions::subscribe`] covers it, token by token.
    pub fn hears(&self, subject: &str) -> bool {
        self.subscribe.iter().any(|pattern| covers(pattern, subject))
    }
}

/// The version of the permissions `ants auth` gives credentials of every kind (ants, humans, webhooks, leaf node
/// uplinks, the channel manager, the keeper, enrollment), stamped into each user JWT it issues as the tag
/// [`PermissionsVersion::tag`]. A connection for normal operation requires this version; older
/// credentials must be manually renewed or reissued.
///
/// Bump it whenever the permissions of any role change: [`Permissions::for_user`], [`Permissions::for_web`],
/// [`Permissions::for_assistant`], [`Permissions::for_leaf`],
/// [`Permissions::for_webhook`], [`Permissions::for_channel_manager`], [`Permissions::for_keeper`],
/// [`Permissions::for_host`],
/// [`Permissions::for_enrollment`],
/// [`Permissions::for_enroll_approver`], [`Permissions::for_reactions_responder`], [`Permissions::for_trail_keeper`],
/// [`Permissions::for_team_keeper`], [`Permissions::for_task_keeper`], [`Permissions::for_forge`],
/// [`Permissions::for_directory_reader`], [`Permissions::for_account_holder`],
/// [`Permissions::for_device_revoker`], [`Permissions::for_server`]
/// or [`Permissions::with_js_domain`], or
/// the other claims `ants auth` puts in a
/// user JWT.
pub const PERMISSIONS_VERSION: PermissionsVersion = PermissionsVersion(10);

/// A version of the permissions `ants auth` gives ([`PERMISSIONS_VERSION`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(transparent)]
pub struct PermissionsVersion(pub u32);

impl PermissionsVersion {
    /// Prefix of the user JWT tag carrying the version.
    pub const TAG: &str = "ants-perms:";

    /// The user JWT tag carrying the version.
    pub fn tag(&self) -> String {
        format!("{}{}", Self::TAG, self.0)
    }

    /// The version among a user JWT's `tags`, if any.
    pub fn from_tags<'a>(tags: impl IntoIterator<Item = &'a str>) -> Option<Self> {
        tags.into_iter().find_map(|tag| tag.strip_prefix(Self::TAG)?.parse().ok().map(Self))
    }
}

impl fmt::Display for PermissionsVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests;
