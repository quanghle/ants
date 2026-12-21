//! Tests of the permissions each kind of credentials carries, one submodule per behaviour: renewals and ant requests,
//! JetStream domains, leaves and outboxes, assistants, webhooks and observers, and every bucket and subject's readers
//! and writers.

use chrono::Utc;

use super::*;
use crate::{
    ANTS_VERSION, AdminPayload, AntReply, AntRequest, AskedAnt, CancelReply, CancelRequest, ChainEntry, ChannelEntry,
    ChannelId, ChannelOp, DeviceId, ENROLL_INBOX, FILES_STREAM, HumanEntry, Humans, JsDomain, MAX_CHANNEL_DESCRIPTION,
    Machine, QueueRequest, Refusal, Role, SENSE_STREAM, SPARE_READERS, STREAM, Serving, ThreadId, UserId, Uuid,
    assisted_owner_key, assisted_withdrawal_key, p, spare_readers, subject,
};

mod assistants;
mod channels;
mod credentials;
mod domains;
mod humans;
mod keeper;
mod leaves;
mod settings;
mod stores;
mod streams;
mod tasks;
mod teams;
mod trails;
mod webhooks;

#[test]
fn the_server_can_get_and_drop_dead_letters_and_store_attachment_chunks() {
    let permissions = Permissions::for_server();
    assert!(permissions.publishes("$JS.API.STREAM.MSG.GET.ANTS"));
    assert!(permissions.publishes("$JS.API.STREAM.MSG.DELETE.ANTS"));
    assert!(permissions.publishes("$O.ants_files.C.alice.inbox.bob.alice.id"));
    assert!(permissions.hears("_INBOX.server.id"));
    assert!(permissions.hears("_INBOX.request.id"));
}
