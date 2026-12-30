//! The HTTP chat's open tool requests: their sources, decisions, expiry and assistant consent.

use std::collections::{HashMap, HashSet};

use ants_proto::{ApprovalDecision, ApprovalRequest, ColonyEntry, Envelope, UserId, Uuid};
use ants_tui::tools::{HeldAct, State, Update};
use chrono::{DateTime, Utc};

type Key = (UserId, Uuid);

#[derive(Default)]
pub(super) struct Approvals {
    pub(super) open: HashMap<Key, ApprovalRequest>,
    ended: HashSet<Key>,
    chain: HashMap<Key, Vec<Envelope>>,
    assistants: HashMap<Key, Vec<HeldAct>>,
    denied: HashSet<(Key, UserId, DateTime<Utc>)>,
}

impl Approvals {
    pub fn request(&mut self, request: ApprovalRequest, human: &UserId, now: DateTime<Utc>) -> Vec<Update> {
        if request.human.as_ref() != Some(human) {
            return Vec::new();
        }
        let key = (request.ant.clone(), request.id);
        if let Some(at) = request.cancelled_at {
            return self.end(&key, request, State::Cancelled(at));
        }
        if self.ended.contains(&key) {
            return Vec::new();
        }
        if request.is_expired(now) {
            return self.end(&key, request, State::Expired);
        }
        if self.open.insert(key.clone(), request.clone()).is_some() {
            return Vec::new();
        }
        let mut updates = vec![Update::Pending(request.clone())];
        if let Some(acts) = self.assistants.get(&key) {
            let acts: Vec<_> = acts.iter().filter(|act| act.sent_at < request.expires_at).cloned().collect();
            if !acts.is_empty() {
                updates.push(Update::Held(request, acts));
            }
        }
        updates
    }

    pub fn decision(&mut self, decision: ApprovalDecision) -> Vec<Update> {
        let key = (decision.ant.clone(), decision.request_id);
        if let Some(request) = self.open.get(&key).cloned() {
            return self.end(&key, request, State::Decided(decision));
        }
        self.ended.insert(key);
        Vec::new()
    }

    pub fn envelope(&mut self, envelope: Envelope, human: &UserId, colony: &[ColonyEntry]) -> Vec<Update> {
        let Some(decision) = &envelope.approval else { return Vec::new() };
        if envelope.to != decision.ant {
            return Vec::new();
        }
        let key = (decision.ant.clone(), decision.request_id);
        if self.ended.contains(&key) {
            return Vec::new();
        }
        if let Some(for_human) = &envelope.on_behalf_of {
            if for_human != human {
                return Vec::new();
            }
            let act = HeldAct {
                human: human.clone(),
                assistant: envelope.from.clone(),
                verdict: decision.verdict,
                sent_at: envelope.sent_at,
            };
            return self.assistant(key, act);
        }
        if colony
            .iter()
            .find(|entry| entry.ant == key.0)
            .is_some_and(|entry| !envelope.is_from_chain(&entry.escalate_to))
        {
            return Vec::new();
        }
        let candidates = self.chain.entry(key.clone()).or_default();
        if candidates.iter().any(|old| old.id == envelope.id) {
            return Vec::new();
        }
        candidates.push(envelope);
        self.chain(&key, colony)
    }

    pub fn colony(&mut self, colony: &[ColonyEntry]) -> Vec<Update> {
        self.chain.retain(|key, envelopes| {
            let Some(entry) = colony.iter().find(|entry| entry.ant == key.0) else { return true };
            envelopes.retain(|envelope| envelope.is_from_chain(&entry.escalate_to));
            !envelopes.is_empty()
        });
        let keys: Vec<_> = self.chain.keys().cloned().collect();
        keys.into_iter().flat_map(|key| self.chain(&key, colony)).collect()
    }

    fn chain(&mut self, key: &Key, colony: &[ColonyEntry]) -> Vec<Update> {
        let Some(request) = self.open.get(key).cloned() else { return Vec::new() };
        let Some(entry) = colony.iter().find(|entry| entry.ant == key.0) else { return Vec::new() };
        let Some(envelopes) = self.chain.get(key) else { return Vec::new() };
        let decision = envelopes
            .iter()
            .filter(|envelope| envelope.sent_at < request.expires_at)
            .filter(|envelope| envelope.is_from_chain(&entry.escalate_to))
            .min_by_key(|envelope| envelope.sent_at)
            .and_then(|envelope| {
                envelope.chain_decision(&request, &entry.escalate_to).map(|decision| {
                    let decision = ApprovalDecision {
                        decided_at: envelope.approval.as_ref().map_or(decision.decided_at, |value| value.decided_at),
                        ..decision
                    };
                    (envelope.from.clone(), decision)
                })
            });
        let Some((by, decision)) = decision else { return Vec::new() };
        self.end(key, request, State::DecidedByAnt(by, decision))
    }

    pub fn held(
        &mut self,
        request: ApprovalRequest,
        acts: Vec<HeldAct>,
        human: &UserId,
        now: DateTime<Utc>,
    ) -> Vec<Update> {
        let mut request = request;
        if request.human.is_none() {
            request.human = Some(human.clone());
        }
        let mut updates = self.request(request.clone(), human, now);
        let key = (request.ant.clone(), request.id);
        for act in acts {
            if act.human == *human {
                updates.extend(self.assistant(key.clone(), act));
            }
        }
        updates
    }

    fn assistant(&mut self, key: Key, act: HeldAct) -> Vec<Update> {
        if self.denied.contains(&(key.clone(), act.assistant.clone(), act.sent_at)) {
            return Vec::new();
        }
        let Some(request) = self.open.get(&key) else {
            let acts = self.assistants.entry(key).or_default();
            if let Some(old) = acts.iter_mut().find(|old| old.assistant == act.assistant) {
                if old.sent_at < act.sent_at {
                    *old = act;
                }
            } else {
                acts.push(act);
            }
            return Vec::new();
        };
        if act.sent_at >= request.expires_at {
            return Vec::new();
        }
        let acts = self.assistants.entry(key.clone()).or_default();
        if let Some(old) = acts.iter_mut().find(|old| old.assistant == act.assistant) {
            if old.sent_at >= act.sent_at {
                return Vec::new();
            }
            *old = act;
        } else {
            acts.push(act);
        }
        vec![Update::Held(request.clone(), acts.clone())]
    }

    /// The decisions held on an open request, told again when the service offers them again.
    pub fn offered(&self, key: &Key) -> Option<Update> {
        let request = self.open.get(key)?;
        let acts = self.assistants.get(key).filter(|acts| !acts.is_empty())?;
        Some(Update::Held(request.clone(), acts.clone()))
    }

    pub fn assistants(&self) -> Vec<(Key, HeldAct)> {
        self.open
            .keys()
            .filter_map(|key| self.assistants.get(key).map(|acts| (key, acts)))
            .flat_map(|(key, acts)| acts.iter().cloned().map(|act| (key.clone(), act)))
            .collect()
    }

    pub fn consent(
        &mut self,
        key: &Key,
        act: &HeldAct,
        standing: Option<&UserId>,
        confirmations: Option<&ants_proto::Confirmations>,
        pre_allow: Option<&ants_proto::PreAllow>,
    ) -> Vec<Update> {
        let Some(request) = self.open.get(key).cloned() else { return Vec::new() };
        if !self.assistants.get(key).is_some_and(|acts| acts.contains(act)) {
            return Vec::new();
        }
        let action =
            ants_proto::Act::Decision { ant: request.ant.clone(), request_id: request.id, verdict: act.verdict };
        let confirmed = confirmations
            .filter(|record| record.issued_at < request.expires_at)
            .and_then(|record| record.answer(&act.assistant, &action));
        if standing != Some(&act.assistant) || confirmed == Some(ants_proto::ActAnswer::Deny) {
            if let Some(acts) = self.assistants.get_mut(key) {
                acts.retain(|held| held != act);
            }
            if confirmed == Some(ants_proto::ActAnswer::Deny) {
                self.denied.insert((key.clone(), act.assistant.clone(), act.sent_at));
            }
            let remaining = self.assistants.get(key).cloned().unwrap_or_default();
            if remaining.is_empty() {
                self.assistants.remove(key);
            }
            return vec![Update::Held(request, remaining)];
        }
        if confirmed != Some(ants_proto::ActAnswer::Confirm)
            && !pre_allow.is_some_and(|record| {
                record.assistant == act.assistant
                    && act.verdict != ants_proto::Verdict::AllowAlways
                    && record.rules_for(&request.ant).any(|rule| ants_client::tool_rules::covers(rule, &request.tool))
            })
        {
            return Vec::new();
        }
        let mut decision = request.decide(act.verdict).by(Some(act.human.clone())).on_behalf(Some(act.human.clone()));
        decision.decided_at = act.sent_at;
        self.end(key, request, State::DecidedByAnt(act.assistant.clone(), decision))
    }

    pub fn confirmed(&mut self, request: ApprovalRequest, act: HeldAct) -> Vec<Update> {
        let key = (request.ant.clone(), request.id);
        if !self.open.contains_key(&key) || act.sent_at >= request.expires_at {
            return Vec::new();
        }
        let mut decision = request.decide(act.verdict).by(Some(act.human.clone())).on_behalf(Some(act.human.clone()));
        decision.decided_at = act.sent_at;
        self.end(&key, request, State::DecidedByAnt(act.assistant, decision))
    }

    pub fn expire(&mut self, now: DateTime<Utc>) -> Vec<Update> {
        let due: Vec<_> = self
            .open
            .iter()
            .filter(|(_, request)| request.is_expired(now))
            .map(|(key, request)| (key.clone(), request.clone()))
            .collect();
        due.into_iter().flat_map(|(key, request)| self.end(&key, request, State::Expired)).collect()
    }

    pub fn next_expiry(&self, now: DateTime<Utc>) -> Option<std::time::Duration> {
        self.open
            .values()
            .map(|request| request.expires_at.signed_duration_since(now).to_std().unwrap_or_default())
            .min()
    }

    fn end(&mut self, key: &Key, request: ApprovalRequest, state: State) -> Vec<Update> {
        let open = self.open.remove(key).is_some();
        self.chain.remove(key);
        self.assistants.remove(key);
        self.denied.retain(|(of, _, _)| of != key);
        self.ended.insert(key.clone());
        if open { vec![Update::Resolved(request, state)] } else { Vec::new() }
    }
}
