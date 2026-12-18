//! ACP client side: start harnesses over stdio, keep their sessions, and run prompts through them.

mod background;
mod catalog;
mod configure;
mod connection;
mod definition;
mod launch;
mod mcp;
mod mcp_sign_in;
pub(crate) mod native;
mod observe;
mod own_turn;
mod process;
mod session;
mod sign_in;
mod skills;
mod steer;

pub use background::Background;
pub(crate) use background::Work;
pub use catalog::{BUILTIN_HARNESSES, Harnesses, Unset, parse_definitions};
pub(crate) use definition::validate_env;
pub use definition::{Harness, Reported, Tools, allows_all};
#[cfg(test)]
pub(crate) use launch::{Connector, fakes};
pub use launch::{Launch, McpServers, McpSession};
pub use mcp::{McpHost, open_mcp, unreported_mcp};
pub use mcp_sign_in::{McpSignIn, McpSignIns};
pub(crate) use native::ProcessWatch;
pub use native::Protocol;
pub use own_turn::{OwnTurn, OwnTurns};
use process::one_of;
pub use process::{FusionTier, ModelSettings, on_path};
pub use session::{
    DEFAULT_MAX_TOOL_CALLS, DEFAULT_PROMPT_TIMEOUT, DEFAULT_STALL_CANCEL, DEFAULT_STALL_REPORT, Prompt, PromptLimits,
    Reply, Session, Spend, Steer, Steering, fork, probe, prompt_once,
};
pub use sign_in::{Handshake, Readiness, SignedOut, check, handshake};
pub use skills::Skills;
pub(crate) use steer::{SteerRequest, SteerResponse, advertise as advertise_steering};

#[cfg(test)]
mod tests;
