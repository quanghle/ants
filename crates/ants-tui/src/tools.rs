//! Pure tool request state shared by chat and native hosts.
use ants_proto::{ApprovalDecision, ApprovalRequest, UserId, Verdict};
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use std::fmt::Write as _;
/// Where a request stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum State {
    Pending,
    /// A human's decision.
    Decided(ApprovalDecision),
    /// The decision of an ant of the requester's escalate_to, the one named; or of a human's assistant, named, for
    /// the human its `on_behalf_of` names, who consented to it.
    DecidedByAnt(UserId, ApprovalDecision),
    /// No decision in time; the ant rejected it.
    Expired,
    /// The prompt that asked was cancelled while it waited, at the time named: the harness was told so, and the
    /// request is gone.
    Cancelled(DateTime<Utc>),
}
/// What following the tool requests reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Update {
    /// A request waiting for a decision: pending when following started, or new since.
    Pending(ApprovalRequest),
    /// The decisions assistants made on a request reported pending for their humans, which wait for the humans'
    /// consent: all of them, in place of those reported before.
    Held(ApprovalRequest, Vec<HeldAct>),
    /// How a request reported pending ended: decided, expired, or gone with its cancelled prompt.
    Resolved(ApprovalRequest, State),
}
pub use ants_proto::api::HeldAct;
pub fn qualified(request: &ApprovalRequest) -> String {
    format!("{}/{}", request.ant, request.id)
}
pub fn deciders(by: &UserId, decision: &ApprovalDecision) -> String {
    match &decision.on_behalf_of {
        Some(human) => format!("{by} for {human}"),
        None => by.to_string(),
    }
}

/// A request id or ant/id, as the CLI takes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    pub ant: Option<UserId>,
    pub id: String,
}
impl Query {
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let (ant, id) = match text.trim().split_once('/') {
            Some((a, i)) => (Some(a.parse()?), i),
            None => (None, text.trim()),
        };
        Ok(Self { ant, id: id.to_owned() })
    }
}

pub fn select(requests: Vec<ApprovalRequest>, query: &Query) -> Result<ApprovalRequest> {
    const LISTED: usize = 10;
    let mut found: Vec<_> = requests.into_iter().filter(|r| query.matches(r)).collect();
    match found.len() {
        0 => bail!("no tool request {query}"),
        1 => Ok(found.remove(0)),
        n => {
            let mut names = found.iter().take(LISTED).map(qualified).collect::<Vec<_>>().join(", ");
            if n > LISTED {
                let _ = write!(names, " and {} more", n - LISTED);
            }
            bail!("{n} tool requests match {query}: {names}; give more of the id or name the ant as <ant>/<id>")
        }
    }
}

impl Query {
    pub fn matches(&self, request: &ApprovalRequest) -> bool {
        self.ant.as_ref().is_none_or(|p| *p == request.ant) && request.id.to_string().starts_with(&self.id)
    }
}
impl std::fmt::Display for Query {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(ant) = &self.ant { write!(f, "{ant}/{}", self.id) } else { f.write_str(&self.id) }
    }
}

use crate::text::left;
use ants_client::text::spelling;
fn command(request: &ApprovalRequest, verdict: Verdict) -> String {
    let id = qualified(request);
    match verdict {
        Verdict::AllowOnce => format!("ants tools approve {id}"),
        Verdict::AllowAlways => format!("ants tools approve {id} --always"),
        Verdict::Reject => format!("ants tools reject {id}"),
    }
}

/// The commands answering `request` with the verdicts it offers, separated by ` | `.
pub fn commands(request: &ApprovalRequest) -> String {
    request.options.iter().map(|v| command(request, *v)).collect::<Vec<_>>().join(" | ")
}

pub fn details(request: &ApprovalRequest, state: &State, now: DateTime<Utc>) -> String {
    let mut out = format!(
        "request  {}\nant      {}\nthread   {}\ntool     {}: {}\n",
        request.id, request.ant, request.thread_id, request.tool.kind, request.tool.title
    );
    for location in &request.tool.locations {
        let _ = writeln!(out, "file     {location}");
    }
    if let Some(input) = &request.tool.input {
        let _ = writeln!(out, "input    {input}");
    }
    if let Some(always) = request.label(Verdict::AllowAlways) {
        let _ = writeln!(out, "always   {always}");
    }
    let _ = writeln!(out, "asked    {}", request.requested_at.format("%Y-%m-%d %H:%M:%S"));
    let _ = match state {
        State::Pending => write!(out, "expires  in {}\nanswer   {}", left(request.expires_at, now), commands(request)),
        State::Decided(d) => {
            write!(out, "answered {} at {}", spelling(d.verdict), d.decided_at.format("%Y-%m-%d %H:%M:%S"))
        }
        State::DecidedByAnt(by, d) => {
            let (by, at) = (deciders(by, d), d.decided_at.format("%Y-%m-%d %H:%M:%S"));
            write!(out, "answered {} by {by} at {at}", spelling(d.verdict))
        }
        State::Expired => write!(out, "expired  at {}, rejected", request.expires_at.format("%Y-%m-%d %H:%M:%S")),
        State::Cancelled(at) => write!(out, "gone     at {}, its prompt cancelled", at.format("%Y-%m-%d %H:%M:%S")),
    };
    out
}
