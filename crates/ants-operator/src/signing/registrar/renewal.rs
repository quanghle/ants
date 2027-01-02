//! Renewals of the credentials a registration granted, answered from the signer's own records alone: renewed while
//! their grant holds, else refused. GitHub is never asked, so a renewal works while GitHub is unreachable; a member
//! who left an organization or team loses access through revocation (the membership sweep or `ants-server auth revoke`).

use ants_daemon::config::registration::{GithubAccount, Grant};
use ants_proto::{RenewReply, RenewRequest};
use anyhow::Result;
use tokio::time::Instant;

use super::Registrar;
use crate::auth;
use crate::credentials::approver::Approver;
use crate::credentials::{issued, revoke};

impl Registrar<'_> {
    /// Answer the renewal request `msg` if it is one of credentials a registration granted ([`issued::registered`]):
    /// a repeat with the answer it had, a new one from the latest record of the credentials in the auth directory,
    /// renewing them under the GitHub user and grant recorded while the grant holds, else refusing. An organization or
    /// team grant holds until the credentials are revoked, which the revocations, read again for each request, show:
    /// those the signer's connection read may be older than a revocation by the sweep.
    pub async fn renewal(&mut self, approver: &Approver, msg: &async_nats::Message) -> Result<()> {
        let (request, current) = match approver.checked_renewal(msg) {
            Ok(checked) => checked,
            Err(e) => {
                tracing::warn!("ignoring a renewal request: {e:#}");
                return Ok(());
            }
        };
        let name = request.name.as_str();
        let revoked = revoke::revoked(self.dir)?;
        let revoked = revoked.iter().find(|r| r.key == current.sub || r.key == request.public_key);
        let key = (request.name.clone(), request.public_key.clone(), request.current.clone());
        if let Some(revoked) = revoked {
            let reason = if revoked.key == current.sub {
                format!("the credentials of {name} were revoked: register again with `ants login`")
            } else {
                format!("the new key {} is revoked: generate a new one", request.public_key)
            };
            let reply = self.refused(&request, reason);
            self.renewals.insert(key, (Instant::now(), reply.clone()));
            return approver.answer_renewal(&reply).await;
        }
        if let Some((_, reply)) = self.renewals.get(&key) {
            return approver.answer_renewal(reply).await;
        }
        let issued = issued::issued(self.dir)?;
        let Some(record) = issued::registered(&issued, &current.sub) else { return Ok(()) };
        let Some(grant) = record.grant.clone() else { return Ok(()) };
        let account = record.github.clone();
        let reply = match grant {
            Grant::Approval(_) => match account {
                Some(account) => match issued::standing_approval(&issued, name, account.id) {
                    Some(grant) => self.renewed(&request, Some(account), grant),
                    None => self.refused(
                        &request,
                        "the approval that registered the device was withdrawn: register it again with `ants login`"
                            .into(),
                    ),
                },
                None if record.withdrawn.is_none() => self.renewed(&request, None, grant),
                None => self.refused(
                    &request,
                    "the approval that registered the device was withdrawn: register it again with `ants login`".into(),
                ),
            },
            Grant::EmailDomain(domain) => self.refused(
                &request,
                format!(
                    "a verified email address in {domain} registered the device, which only signing in again \
                         shows: register it again with `ants login`"
                ),
            ),
            Grant::Org(_) | Grant::Team(_) => self.renewed(&request, account, grant),
        };
        self.renewals.insert(key, (Instant::now(), reply.clone()));
        approver.answer_renewal(&reply).await
    }

    /// The answer renewing the credentials of `request` for the GitHub user `account` under `grant`
    /// ([`auth::renew_registered`]), or refusing it.
    fn renewed(&self, request: &RenewRequest, account: Option<GithubAccount>, grant: Grant) -> RenewReply {
        let (login, why) =
            (account.as_ref().map_or("provider-free", |a| a.login.as_str()).to_owned(), grant.to_string());
        let renewed = match account {
            Some(account) => auth::renew_registered(
                self.dir,
                &request.current,
                &request.public_key,
                request.xkey.as_ref(),
                account,
                grant,
            ),
            None => auth::renew_local_registered(
                self.dir,
                &request.current,
                &request.public_key,
                request.xkey.as_ref(),
                grant,
            ),
        };
        match renewed {
            Ok(renewed) => {
                print_renewal(request, &format!("renewed: GitHub user {login}, {why}"));
                RenewReply::signed(&request.name, &request.public_key, renewed.jwt)
            }
            Err(e) => self.refused(request, format!("{e:#}")),
        }
    }

    /// The answer refusing to renew the credentials of `request`, and why.
    fn refused(&self, request: &RenewRequest, reason: String) -> RenewReply {
        print_renewal(request, &format!("refused: {reason}"));
        RenewReply::refused(&request.name, &request.public_key, reason)
    }
}

/// Print what the signer did with the renewal `request`.
fn print_renewal(request: &RenewRequest, what: &str) {
    println!("renewal of {} (new key {}, host {}): {what}", request.name, request.public_key, request.host);
}
