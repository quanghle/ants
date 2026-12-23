//! The decisions others than a human make on a tool request, sent to the requester's inbox: those of the ants of its
//! escalate_to, and those of the humans' assistants, which count once their humans consent to them.

pub use ants_daemon::assistant_decisions::HeldAct;
use ants_daemon::bus::relayed::GuardedKv as _;
use ants_daemon::permission;
use ants_proto::{
    ActAnswer, ApprovalDecision, ApprovalRequest, AssistantGrant, Confirmations, HUMANS_BUCKET, PreAllow, UserId,
    Verdict, assistant_grant_key, confirmations_key, pre_allow_key,
};
use anyhow::{Context as _, Result};
use async_nats::jetstream;

/// What a human stored of its assistant and its consent to the assistant's acts, unverified.
#[derive(Debug, Default)]
struct Consent {
    assistant: Option<UserId>,
    confirmations: Option<Confirmations>,
    pre_allow: Option<PreAllow>,
}

impl Consent {
    /// What `human` stored in the humans bucket `kv`; nothing for what is missing or malformed.
    async fn read(kv: Option<&jetstream::kv::Store>, human: &UserId) -> Result<Self> {
        let Some(kv) = kv else { return Ok(Self::default()) };
        let grant: Option<AssistantGrant> = record(kv, &assistant_grant_key(human)).await?;
        Ok(Self {
            assistant: grant.and_then(|g| g.assistant),
            confirmations: record(kv, &confirmations_key(human)).await?,
            pre_allow: record(kv, &pre_allow_key(human)).await?,
        })
    }

    /// Whether the human consents to `held` on `request`, by an answer or a pre-allow rule standing before the request
    /// expired; None while it has not answered and no rule covers it.
    fn answer(&self, request: &ApprovalRequest, held: &HeldAct) -> Option<ActAnswer> {
        if held.sent_at >= request.expires_at || self.assistant.as_ref() != Some(&held.assistant) {
            return Some(ActAnswer::Deny);
        }
        let confirmed = self.confirmations.as_ref().filter(|c| c.issued_at < request.expires_at);
        if let Some(answer) = confirmed.and_then(|c| c.answer(&held.assistant, &held.act(request))) {
            return Some(answer);
        }
        let rules = self.pre_allow.as_ref().filter(|r| r.assistant == held.assistant);
        let covered =
            rules.is_some_and(|r| r.rules_for(&request.ant).any(|rule| permission::covers(rule, &request.tool)));
        (covered && held.verdict != Verdict::AllowAlways).then_some(ActAnswer::Confirm)
    }
}

/// The record under `key` in the humans bucket `kv`; none when missing or malformed.
pub(crate) async fn record<T: serde::de::DeserializeOwned>(kv: &jetstream::kv::Store, key: &str) -> Result<Option<T>> {
    let value = kv.guarded_get(key).await.with_context(|| format!("reading {key} in {HUMANS_BUCKET}"))?;
    Ok(value.and_then(|v| serde_json::from_slice(&v).ok()))
}

/// Of `held`, the decisions on `request` assistants made for their humans, the one its human consented to, as a
/// decision by the assistant for the human; and those still waiting for consent.
pub(super) async fn consented(
    js: &jetstream::Context,
    request: &ApprovalRequest,
    held: &[HeldAct],
) -> Result<(Option<(UserId, ApprovalDecision)>, Vec<HeldAct>)> {
    if held.is_empty() {
        return Ok((None, Vec::new()));
    }
    let kv = js.get_key_value(HUMANS_BUCKET).await.inspect_err(|e| tracing::debug!("{HUMANS_BUCKET} unread: {e}")).ok();
    let mut waiting = Vec::new();
    for act in held {
        match Consent::read(kv.as_ref(), &act.human).await?.answer(request, act) {
            Some(ActAnswer::Confirm) => {
                let decision =
                    request.decide(act.verdict).by(Some(act.human.clone())).on_behalf(Some(act.human.clone()));
                let decision = ApprovalDecision { decided_at: act.sent_at, ..decision };
                return Ok((Some((act.assistant.clone(), decision)), Vec::new()));
            }
            Some(ActAnswer::Deny) => {}
            None => waiting.push(act.clone()),
        }
    }
    Ok((None, waiting))
}

/// Who made `decision`, which `by` sent: `by`, or `by for <human>` when an assistant made it for its human.
pub(crate) fn deciders(by: &UserId, decision: &ApprovalDecision) -> String {
    match &decision.on_behalf_of {
        Some(human) => format!("{by} for {human}"),
        None => by.to_string(),
    }
}
