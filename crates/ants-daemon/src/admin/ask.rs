//! Asking `ants signer`, with the machine's host credentials, to sign an added or cloned ant's key or revoke a retired
//! ant's, on the admin order carried out: an enrollment request carrying the order ([`EnrollRequest::order`]), sent
//! again every [`ENROLL_REPEAT`] until the signer answers for the key or the wait ends. Behind a leaf node, the request also
//! carries the uplink credentials, signed with their key too ([`EnrollRequest::leaf`]), for the signer to renew them.

use crate::bus::relayed;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_proto::{AdminOrder, ENROLL_REPEAT, EnrollLeaf, EnrollReply, EnrollRequest, Machine, UserId, subject};
use anyhow::{Context as _, Result, anyhow, bail};
use async_nats::jetstream;
use chrono::Utc;
use data_encoding::BASE64URL_NOPAD;
use futures::StreamExt as _;
use nkeys::KeyPair;

use crate::secrets::creds::Finding;
use crate::secrets::{creds, keystore};

/// How long the daemon waits for `ants signer` to answer.
pub(super) const SIGNER_WAIT: Duration = Duration::from_mins(2);

/// The uplink of the machine's leaf node: its machine name and the path of its credentials.
pub(super) struct Uplink {
    pub machine: Machine,
    pub creds: PathBuf,
}

impl Uplink {
    /// The user JWT of its credentials.
    pub(super) fn jwt(&self) -> Result<String> {
        Ok(self.load()?.0)
    }

    fn load(&self) -> Result<(String, KeyPair)> {
        creds::load(&self.creds, keystore::os())
            .with_context(|| format!("the uplink credentials of the leaf node {}", self.machine))
    }
}

/// Ask the signer about `public_key` for `ant`, the ant of `order` or the clone it makes, with the host credentials at
/// `host_creds`, and the credentials of `uplink` if given, waiting up to `wait`: its answer, approving, rejecting or
/// retiring the key. Fails when none comes.
pub(super) async fn ask(
    js: &jetstream::Context,
    host_creds: &Path,
    uplink: Option<&Uplink>,
    order: &AdminOrder,
    ant: &UserId,
    public_key: &str,
    wait: Duration,
) -> Result<EnrollReply> {
    let (jwt, key) = creds::load(host_creds, keystore::os())?;
    let uplink = uplink
        .map(|u| {
            let (jwt, key) = u.load()?;
            Ok::<_, anyhow::Error>((EnrollLeaf { machine: u.machine.clone(), jwt, signature: String::new() }, key))
        })
        .transpose()?;
    let client = js.client();
    let mut replies = relayed::subscribe(&client, subject::enroll_reply(ant)).await?;
    let (host, _) = ants_proto::verified_jwt(&jwt).context("the host credentials")?;
    let mut request = EnrollRequest::new(ant.clone(), public_key, host.name.trim_prefix("host-"));
    request.enrollment = jwt;
    request.order = Some(Box::new(order.clone()));
    let leaf_key = uplink.map(|(leaf, key)| {
        request.leaf = Some(leaf);
        key
    });
    let mut repeats = tokio::time::interval(ENROLL_REPEAT);
    let end = tokio::time::sleep(wait);
    tokio::pin!(end);
    loop {
        tokio::select! {
            _ = repeats.tick() => {
                request.sent_at = Utc::now();
                let signed = request.signed();
                let signature = key.sign(&signed).map_err(|e| anyhow!("signing the request: {e}"))?;
                request.signature = BASE64URL_NOPAD.encode(&signature);
                if let (Some(leaf), Some(key)) = (request.leaf.as_mut(), &leaf_key) {
                    let signature = key.sign(&signed).map_err(|e| anyhow!("signing the request: {e}"))?;
                    leaf.signature = BASE64URL_NOPAD.encode(&signature);
                }
                client.publish(request.subject(), serde_json::to_vec(&request)?.into()).await?;
                client.flush().await?;
            }
            msg = replies.next() => {
                let msg = msg.context("the NATS connection closed")?;
                match serde_json::from_slice::<EnrollReply>(&msg.payload) {
                    // A rejection of every key of the name is a human's of another request.
                    Ok(EnrollReply::Rejected { public_key: None, .. }) => {}
                    Ok(reply) if reply.ant() == ant && reply.answers(public_key) => {
                        let asked = request.leaf.as_ref().map(|leaf| leaf.jwt.as_str());
                        if !outdated(&reply, asked, ant) {
                            return Ok(reply);
                        }
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "ignoring a malformed enrollment answer"),
                }
            }
            () = &mut end => bail!(
                "no answer from `ants signer` in {}s: it is not running where the account key is, or its log says what \
                 it waits for",
                wait.as_secs()
            ),
        }
    }
}

/// Whether `reply` renews other uplink credentials than `asked`, answering a request sent before they changed.
fn outdated(reply: &EnrollReply, asked: Option<&str>, ant: &UserId) -> bool {
    let (EnrollReply::Approved { leaf_jwt, .. } | EnrollReply::Retired { leaf_jwt, .. }) = reply else { return false };
    leaf_jwt.as_deref().zip(asked).is_some_and(|(renewed, asked)| {
        // One that does not read is refused with what is wrong with it.
        Finding::renews_uplink(renewed, asked, ant).is_ok_and(|renews| !renews)
    })
}
