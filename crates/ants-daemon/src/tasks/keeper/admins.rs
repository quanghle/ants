//! The keeper's check of an admin's proof on a request ([`AdminVerifier`]): input supplied with
//! [`TaskRequest::admin_proof`], or a person wait's answer an ant's daemon forwards as
//! [`TaskRequest::answer_evidence`]. The keeper verifies the admin's own signature against the bus's accounts and the
//! revocation records in [`DEVICES_BUCKET`]; a keeper without accounts, as one keeping the log of an open server,
//! takes no one for an admin.

#[cfg(doc)]
use ants_proto::DEVICES_BUCKET;
use ants_proto::{
    AdminProof, AdminProofError, Rights, Task, TaskChange, TaskOp, TaskRefusal, TaskRequest, UserId, WaitOutcome,
    revoked_device_key,
};
use anyhow::Result;
use chrono::{DateTime, Utc};

use crate::records::direct_kv::{DirectKv, Lookup};

/// What the keeper checks an admin's proof against: the bus's account public keys (`A...`) that sign its members'
/// credentials, and [`DEVICES_BUCKET`], read only for the revocation records of the proofs' keys.
#[derive(Clone)]
pub struct AdminVerifier {
    pub accounts: Vec<String>,
    pub devices: DirectKv,
}

/// The admin a request's proof shows, checked: none when it carries no proof, or why the proof fails.
pub(super) type Admin = Result<Option<UserId>, AdminProofError>;

/// Check the proof `request` carries at `now` with `verifier`: the admin who supplies input as the requester
/// ([`TaskRequest::verify_admin_proof`]), or who answered the person wait the request fires
/// ([`ants_proto::PersonAnswerEvidence::verify`]), whose binding to the task the caller checks. Revocation records
/// that cannot be read fail the proof, naming why, so a requester who needs none, as the board's owner, is answered.
pub(super) async fn check(verifier: Option<&AdminVerifier>, request: &TaskRequest, now: DateTime<Utc>) -> Admin {
    let (proof, evidence) = (request.admin_proof.as_ref(), request.answer_evidence.as_deref());
    let Some(proof) = proof.or(evidence.map(|e| &e.proof)) else { return Ok(None) };
    let Some(verifier) = verifier.filter(|v| !v.accounts.is_empty()) else {
        return Err(AdminProofError::NoAccounts);
    };
    let revoked = match revoked(&verifier.devices, proof).await {
        Ok(revoked) => revoked,
        Err(e) => {
            let error = format!("{e:#}");
            tracing::warn!(by = %request.by, error, "reading the revocation records for an admin proof");
            return Err(AdminProofError::Unchecked(error));
        }
    };
    let accounts = verifier.accounts.iter().map(String::as_str);
    let admin = match evidence {
        Some(evidence) => {
            if !matches!(
                &request.op,
                TaskOp::Change {
                    change: TaskChange::WaitFired { outcome: WaitOutcome::Answered, answered_by: Some(by), .. },
                    ..
                } if *by == evidence.from
            ) {
                return Err(AdminProofError::Malformed("the answer is not the admin's who the firing names"));
            }
            evidence.verify(accounts, |_| revoked, now)
        }
        None => request.verify_admin_proof(accounts, |_| revoked, now).expect("a proof"),
    };
    admin.map(|admin| Some(admin.id))
}

/// Whether the key of `proof` has a revocation record; a proof whose credentials name no user key fails its check
/// anyway.
async fn revoked(devices: &DirectKv, proof: &AdminProof) -> Result<bool> {
    let Some(key) = proof.signing_key() else { return Ok(false) };
    Ok(match devices.lookup(revoked_device_key(&key)).await? {
        Lookup::Value(_) => true,
        Lookup::NoValue | Lookup::NoBucket => false,
    })
}

/// Whether the requester of `request` may make its change of `task` ([`Rights::may_change_verified`]), with `admin`
/// the admin its proof showed, as long as the answer it forwards ends the person wait armed at `task`; refused naming
/// why that proof failed, when that is why.
pub(super) fn may_change(
    rights: &Rights<'_>,
    request: &TaskRequest,
    task: &Task,
    admin: &Admin,
) -> Result<(), TaskRefusal> {
    let TaskOp::Change { change, .. } = &request.op else { unreachable!("a change") };
    let admin = match (admin, &request.answer_evidence) {
        (Ok(Some(_)), Some(evidence)) => evidence.check_answers(task).map_or_else(Err, |()| admin.clone()),
        _ => admin.clone(),
    };
    rights
        .may_change_verified(&request.requester(), task, change, admin.as_ref().ok().and_then(Option::as_ref))
        .map_err(|refusal| explain(refusal, &admin))
}

/// `refusal`, naming why the requester's admin proof failed when that is why it is refused.
fn explain(refusal: TaskRefusal, admin: &Admin) -> TaskRefusal {
    match (refusal, admin) {
        (TaskRefusal::NotAllowed { by, what }, Err(e)) => {
            TaskRefusal::NotAllowed { by, what: format!("{what} (the admin proof: {e})") }
        }
        (refusal, _) => refusal,
    }
}
