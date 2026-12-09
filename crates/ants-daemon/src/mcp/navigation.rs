//! `navigate`: a trail run's navigator answers the run waiting on it ([`crate::trail::Trails::navigate`]), on the run's
//! thread, as the message waking it names the run ([`ants_proto::Envelope::navigates`]) or the ant's own runs tell. The
//! run's conductor takes the answer at once; a navigator that is another ant sends it in a
//! [`NoticeKind::Navigate`] notice on the run's thread to the conductor, whose refusal comes back there.

use ants_proto::{
    Envelope, Navigate, NavigateAction, NavigatorWake, NoticeKind, ThreadId, TrailName, UserId, move_reason,
};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, schemars, tool, tool_router};
use serde::Deserialize;
use serde_json::Value;

use super::Hub;
use super::tools::{Tools, text};

/// The name of the tool answering a run waiting on its navigator, which a narrowed thread's tool rules allow for the
/// turn of the message waking the navigator.
pub const NAVIGATE: &str = "navigate";
/// Why `navigate` is refused on a thread where no run waits on this ant.
const NOT_NAVIGATING: &str = "no trail run on this thread waits on this ant as its navigator: navigate answers the \
                              message waking a run's navigator, on the run's thread";

#[derive(Deserialize, schemars::JsonSchema)]
struct NavigateArgs {
    /// `go` enters a place; `detour` runs a saved trail first, then asks again with its result; `finish` ends the
    /// run; `take` and `refuse` decide the route change the run waits on.
    action: ActionArg,
    /// For go and detour: the saved trail to enter; for go, the leg's own trail without it.
    #[serde(default)]
    trail: Option<String>,
    /// For go and detour: the waypoint to enter the trail at; its start without it.
    #[serde(default)]
    at: Option<String>,
    /// For go and detour, the JSON input of the place (by default the fork's state, or the freehand place's input);
    /// for finish, the run's result.
    #[serde(default)]
    state: Option<Value>,
    /// The outcome the place left ended with: required leaving a freehand place that declares outcomes, one of them.
    #[serde(default)]
    outcome: Option<String>,
    /// Why, at most 500 characters: shown on the run's route and kept on the map.
    reason: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ActionArg {
    Go,
    Detour,
    Finish,
    Take,
    Refuse,
}

impl From<ActionArg> for NavigateAction {
    fn from(action: ActionArg) -> Self {
        match action {
            ActionArg::Go => Self::Go,
            ActionArg::Detour => Self::Detour,
            ActionArg::Finish => Self::Finish,
            ActionArg::Take => Self::Take,
            ActionArg::Refuse => Self::Refuse,
        }
    }
}

impl Hub {
    /// Answer the run on `thread` waiting on this ant as its navigator, as `args` say.
    async fn navigate(&self, thread: &ThreadId, args: NavigateArgs) -> Result<String, String> {
        let current = self.handling(thread);
        let (conductor, wake) = self.navigation_of(thread, current.as_ref()).ok_or(NOT_NAVIGATING)?;
        let trail = match args.trail.as_deref().map(str::trim).filter(|trail| !trail.is_empty()) {
            Some(name) => Some(name.parse::<TrailName>().map_err(|e| format!("trail {name:?}: {e}"))?),
            None => None,
        };
        let answer = Navigate {
            run: wake.run.clone(),
            since: wake.since,
            action: args.action.into(),
            trail,
            at: args.at.map(|at| at.trim().to_owned()).filter(|at| !at.is_empty()),
            state: args.state,
            outcome: args.outcome.map(|outcome| outcome.trim().to_owned()).filter(|outcome| !outcome.is_empty()),
            reason: move_reason(Some(&args.reason)).map_err(|e| format!("reason: {e}"))?.unwrap_or_default(),
        };
        answer.check()?;
        if conductor == self.ant {
            let trails = self.trails.get().ok_or("this ant conducts no trails: the bus keeps no trail runs")?;
            return trails.navigate(&self.ant, answer).await;
        }
        let run = answer.run.clone();
        let text =
            format!("[ants] {} navigates run {run}: {} {}: {}", self.ant, answer.action, answer.place(), answer.reason);
        let owner = current.as_ref().and_then(|current| current.owner.clone());
        let notice = Envelope::on_thread(thread.clone(), self.ant.clone(), conductor.clone(), text)
            .with_owner(owner)
            .as_notice(NoticeKind::Navigate);
        let notice = Envelope { navigate: Some(Box::new(answer)), ..notice };
        self.check_fits(&notice)?;
        self.send(&notice).await?;
        tracing::info!(%thread, %run, %conductor, "navigate sent to a run's conductor");
        Ok(format!(
            "Answered run {run} of {conductor}: its conductor takes the answer, and a refusal comes back on this thread."
        ))
    }

    /// The run on `thread` waiting on this ant as its navigator, and its conductor: as `current`, the message the thread
    /// handles, names it waking the navigator, else as this ant's own runs tell.
    pub(super) fn navigation_of(
        &self,
        thread: &ThreadId,
        current: Option<&Envelope>,
    ) -> Option<(UserId, NavigatorWake)> {
        if let Some(current) = current.filter(|current| current.thread_id == *thread)
            && let Some(wake) = current.navigates.as_deref()
        {
            return Some((current.from.clone(), wake.clone()));
        }
        let trails = self.trails.get()?;
        trails.navigating_on(thread, &self.ant).map(|wake| (self.ant.clone(), wake))
    }
}

#[tool_router(router = navigation_router, vis = "pub(super)")]
impl Tools {
    #[tool(
        description = "Answer a trail run waiting on this ant as its navigator, on the run's thread, as the message \
                       waking the navigator asks, always giving a `reason` (at most 500 characters), which the run's \
                       route and the trail map show. At a fork or a freehand place: `go` enters a place, saved trail \
                       `trail` at waypoint `at` (a waypoint of the leg's own trail without `trail`), with `state` as \
                       its input, by default the fork's state or the freehand place's input; `detour` runs saved trail \
                       `trail` first as a child run, after which the navigator is asked again with its result; \
                       `finish` ends the run with `state` as its result. Leaving a freehand place, worked in this ant's \
                       own turns, `outcome` names the outcome it ended with, one it declares. For a route change put to \
                       the navigator: `take` takes it as asked, `refuse` refuses it, the script going on with the \
                       step's answer. A run enters each place once; a move it cannot take is refused with why."
    )]
    async fn navigate(
        &self,
        Parameters(args): Parameters<NavigateArgs>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.navigate(&thread, args).await))
    }
}
