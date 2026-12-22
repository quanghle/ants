//! Renewals of the credentials of ants a manager added from a template ([`issued::templated`]): the ant's daemon asks
//! with its own key, before they expire (`crate::serve::renewing`), and the signer renews them while the signer's own
//! config file still has the template and lists the manager that added the ant. The new credentials are valid for the
//! template's `ttl` from now, and the earlier key is left to expire, never revoked, so a renewal costs no revocation.
//!
//! A refusal revokes nothing: running ants go on until their credentials expire, and a template or manager the
//! signer's config file lost, or a file that does not load now, only keeps them from being renewed until it is right
//! again.

use std::time::Duration;

use ants_proto::{RenewReply, RenewRequest};
use anyhow::Result;
use tokio::time::Instant;

use super::Signer;
use crate::auth;
use crate::credentials::approver::Approver;
use crate::credentials::issued;

/// How long the answer of a renewal is kept for the repeats of its request.
pub(super) const RENEWAL_KEPT: Duration = Duration::from_mins(10);

impl Signer<'_> {
    /// Answer the renewal request `msg` if it is one of an ant added from a template: a repeat with the answer it had,
    /// a new one by renewing the credentials while their template and manager stand, else refusing. Others' are left
    /// to those who answer them.
    pub(super) async fn renewal(&mut self, approver: &Approver, msg: &async_nats::Message) -> Result<()> {
        // The registrar warned of a request failing the check.
        let Ok((request, current)) = approver.checked_renewal(msg) else { return Ok(()) };
        self.renewals.retain(|_, (since, _)| since.elapsed() < RENEWAL_KEPT);
        let key = (request.name.clone(), request.public_key.clone());
        if let Some((_, reply)) = self.renewals.get(&key) {
            return approver.answer_renewal(reply).await;
        }
        let issued = issued::issued(self.dir)?;
        let Some(record) = issued::templated(&issued, &current.sub) else { return Ok(()) };
        let (Some(template), Some(manager)) = (&record.template, &record.added_by) else { return Ok(()) };
        let reply = match self.template_for(template, manager) {
            Ok(ttl) => match auth::renew_templated(self.dir, &request.current, &request.public_key, ttl) {
                Ok(renewed) => {
                    print_renewal(&request, &format!("renewed: template {template}, added by {manager}"));
                    RenewReply::signed(&request.name, &request.public_key, renewed.jwt)
                }
                Err(e) => refused(&request, format!("{e:#}")),
            },
            Err(why) => {
                // Not kept: the holder asks again, and the file may be right by then.
                let reply = refused(&request, why);
                return approver.answer_renewal(&reply).await;
            }
        };
        self.renewals.insert(key, (Instant::now(), reply.clone()));
        approver.answer_renewal(&reply).await
    }

    /// The `ttl` of `template` in the signer's config file, if it still lists `manager`; else why not.
    fn template_for(&self, template: &str, manager: &ants_proto::UserId) -> Result<Duration, String> {
        let templates = ants_daemon::config::signer_templates(self.options.config)
            .map_err(|e| format!("the signer's templates do not load: {e:#}: try again later"))?;
        let Some(t) = templates.iter().find(|t| t.name == template) else {
            return Err(format!("the signer's config has no ant template {template} any more"));
        };
        if !t.managers.contains(manager) {
            return Err(format!(
                "{manager} is no longer among the managers of template {template} in the signer's config"
            ));
        }
        Ok(t.ttl)
    }
}

/// The answer refusing to renew the credentials of `request`, and why.
fn refused(request: &RenewRequest, reason: String) -> RenewReply {
    print_renewal(request, &format!("refused: {reason}"));
    RenewReply::refused(&request.name, &request.public_key, reason)
}

/// Print what the signer did with the renewal `request`.
fn print_renewal(request: &RenewRequest, what: &str) {
    println!("renewal of {} (new key {}, host {}): {what}", request.name, request.public_key, request.host);
}
