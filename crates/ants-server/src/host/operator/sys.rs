//! The operator's connection to the NATS server as a user of its system account: what pushes an account's JWT to the
//! server's full resolver, asks JetStream to purge an account's state, and deletes an account's claim.

use ants_daemon::bus::relayed;
use anyhow::{Context as _, Result, bail};
use nkeys::KeyPair;
use serde_json::{Value, json};

use crate::auth;
use crate::credentials::push;

const DELETE_REQUEST: &str = "$SYS.REQ.CLAIMS.DELETE";

/// How the server answered the deletion of accounts' claims.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Deleted {
    /// It deleted them (or no longer held them).
    Done,
    /// It refused: with the reason the server gave, or that no server answered, as when it does not allow deletion.
    Refused(String),
}

pub(crate) struct Sys {
    client: async_nats::Client,
}

impl Sys {
    /// Connect to the server at `url` as a short-lived user of the system account `system`.
    pub(crate) async fn connect(url: &str, system: &KeyPair) -> Result<Self> {
        let client = push::connect_with(url, &auth::system_creds_of(system)?).await?;
        Ok(Self { client })
    }

    /// Push `jwt`, the JWT of `account`, to the server and wait for it to say it stored it.
    pub(crate) async fn update(&self, account: &str, jwt: String) -> Result<()> {
        let server = self.client.server_info().server_name;
        push::update(&self.client, &server, account, jwt).await.map(drop)
    }

    /// Have JetStream purge what `account` stores, and wait for the answer: the files of its streams and buckets.
    pub(crate) async fn purge(&self, account: &str) -> Result<()> {
        let answer = relayed::request(&self.client, format!("$JS.API.ACCOUNT.PURGE.{account}"), "".into())
            .await
            .with_context(|| format!("asking JetStream to purge {account}"))?;
        let answer: Value = serde_json::from_slice(&answer.payload).context("unreadable answer to the purge")?;
        if let Some(error) = answer["error"]["description"].as_str() {
            bail!("JetStream refused to purge {account}: {error}");
        }
        if answer["initiated"] != true {
            bail!("JetStream did not purge {account}: {answer}");
        }
        Ok(())
    }

    /// Delete the claims of `accounts` from the server's full resolver, with a claim `signer`, a signing key of the
    /// operator, signed.
    pub(crate) async fn delete(&self, signer: &KeyPair, accounts: &[&str]) -> Result<Deleted> {
        let nats = json!({ "accounts": accounts, "type": "generic", "version": 2 });
        let claim = auth::signed(signer, &signer.public_key(), "ants-operator", nats, Some(auth::now()?), None)?;
        match relayed::request(&self.client, DELETE_REQUEST, claim.into()).await {
            Ok(answer) => {
                let answer: Value =
                    serde_json::from_slice(&answer.payload).context("unreadable answer to the deletion")?;
                match answer["error"]["description"].as_str() {
                    Some(error) => Ok(Deleted::Refused(error.to_owned())),
                    None => Ok(Deleted::Done),
                }
            }
            Err(e) if e.kind() == async_nats::RequestErrorKind::NoResponders => {
                Ok(Deleted::Refused("no server takes deletions (allow_delete is off)".to_owned()))
            }
            Err(e) => Err(e).context("asking the server to delete the accounts"),
        }
    }
}
