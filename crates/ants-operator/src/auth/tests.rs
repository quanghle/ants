//! Tests of the bus's credentials against nats-server: the fixtures connecting as each user and watching for permission
//! violations, and the rights of each, one submodule per area.

use std::assert_matches;
use std::time::Duration;

use ants_daemon::bus;
use ants_daemon::channel::{Channels, Earlier, Reading, Threads};
use ants_daemon::colony::Registration;
use ants_daemon::config::registration::{GithubAccount, Grant};
use ants_daemon::daemon::Claims;
use ants_daemon::delivery::dead::{self, Attempt};
use ants_daemon::people::humans::Registry;
use ants_daemon::records::direct_kv::DirectKv;
use ants_daemon::records::owners;
use ants_daemon::secrets::creds::{Finding, Kind as CredsKind};
use ants_daemon::stream::notes;
use ants_proto::{
    ChannelEntry, ChannelId, ChannelPost, ColonyEntry, DeadLetter, Destination, Envelope, JsDomain, Machine, NotesPost,
    PERMISSIONS_VERSION, STREAM, ThreadId, attempt_key, chan_consumer, chan_reader, inbox_prefix, link_key,
    notes_consumer, session_key, subject,
};
use ants_test_support::user as p;
use async_nats::jetstream::AckKind;
use async_nats::{Client, jetstream};
use data_encoding::BASE64URL_NOPAD;
use futures::{StreamExt as _, TryStreamExt as _};
use nkeys::XKey;
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::uplink::allowed;
use super::*;
use crate::credentials::devices;
use crate::node::members::EnrollApprover;
use crate::test_support::{DENIAL, PATIENT, Server, denied, issue, issue_with};

mod channels;
mod credentials;
mod dead_letters;
mod directory;
mod forge;
mod forge_state;
mod machines;
mod private_exports;
mod reading;
mod records;
mod relayed;
mod roles;
mod server_conf;
mod services;
mod taskread;
mod tasks;
mod threads;
mod uplink;
mod web;

const WAIT: Duration = Duration::from_secs(5);

/// The server handles operations in order, so the next violation names the first denied one.
/// Returns once the server has registered the subscriptions of `js`'s client: async-nats' flush only writes them
/// out, so another client's publish could otherwise get there first, and be missed.
async fn subscribed(js: &jetstream::Context, user: &UserId) {
    bus::open_stream(js, user).await.unwrap();
}

async fn next_violation(client: &Client, errors: &mut mpsc::UnboundedReceiver<String>) -> String {
    client.flush().await.unwrap();
    timeout(WAIT, errors.recv()).await.expect("no violation").unwrap()
}

async fn connect_to(url: &str, creds: &Path, domain: Option<&JsDomain>, user: &UserId) -> jetstream::Context {
    let (_, mut js) = bus::connect(url, Some(creds), domain, user, "test").await.unwrap();
    js.set_timeout(PATIENT);
    js
}

/// The status and body of a GET to a test's metrics listener, once it is bound.
async fn scrape(addr: std::net::SocketAddr, path: &str) -> std::io::Result<(u16, String)> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    stream.write_all(format!("GET {path} HTTP/1.1\r\nHost: metrics\r\n\r\n").as_bytes()).await?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await?;
    let (head, body) = answer.split_once("\r\n\r\n").unwrap_or_else(|| panic!("GET {path}: {answer:?}"));
    Ok((head.split(' ').nth(1).unwrap().parse().unwrap(), body.to_owned()))
}
