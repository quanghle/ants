//! What a human's client does with ants' wire, whatever it runs on: the CLI, `ants chat`, a page in a browser.
//!
//! Three parts, the first two with no I/O:
//! - what a client shows, derived from what it reads: the entries of stored messages ([`entry`], [`parser`]) with
//!   their attachments ([`attachments`]) and what a sealed one shows as ([`sealed`]), the messages a stream relayed,
//!   which a reader refuses ([`relayed`]), the human's inbox with what its read marker tells unread ([`inbox`]), what
//!   the entries tell of each thread ([`facts`]), the questions to humans no answer was read to ([`questions`]) and
//!   what waits on the human, its home ([`home`]), the teams with
//!   the changes a human makes of them ([`teams`]), the tasks as read from their stores ([`tasks`]), the threads a
//!   pull request is linked to ([`pulls`]), and a message's markdown as a tree safe to show ([`markdown`]);
//! - what a human sends ([`sending`]), and the requests of its reads and writes with the reading of their answers
//!   ([`requests`]), the last message of each key of a bucket among them ([`lasts`]);
//! - those reads and writes themselves ([`client`]), over an HTTP and event seam that names no runtime
//!   ([`api`]), and why one failed ([`error`]).
//!
//! Beside them, what the server of a page tells it of where to connect ([`site`]), and a device's credentials, their
//! registration and their renewal ([`device`]), and hosted accounts over HTTP ([`accounts`]).
//!
//! The crate builds natively and for `wasm32-unknown-unknown`. A binding, for a browser or another platform, wraps
//! [`client::Client`] and implements [`api::Api`]; nothing here names the binding's types.
//!
//! Each item has one path, through its module: the crate's root re-exports none.

pub mod accounts;
pub mod api;
pub mod attachments;
pub mod blockers;
pub mod client;
pub mod device;
pub mod entry;
pub mod error;
pub mod facts;
pub mod home;
pub mod inbox;
pub mod lasts;
pub mod markdown;
pub mod milestones;
pub mod parser;
pub mod pulls;
pub mod questions;
pub mod readiness;
pub mod relayed;
pub mod requests;
pub mod sealed;
pub mod search_filter;
pub mod sending;
pub mod site;
pub mod summaries;
pub mod tasks;
pub mod teams;
pub mod text;
pub mod thread;
pub mod tool_rules;
pub mod trails;

/// The user named `s`, for the crate's tests.
#[cfg(test)]
fn p(s: &str) -> ants_proto::UserId {
    s.parse().unwrap()
}

#[cfg(test)]
mod tests {
    //! Tests of what the crate may depend on: no NATS client, runtime, terminal or browser binding.

    #[test]
    fn the_manifest_names_no_nats_client_runtime_terminal_or_browser_binding() {
        let manifest = include_str!("../Cargo.toml");
        for name in ["async-nats", "tokio", "ratatui", "wasm-bindgen", "js-sys"] {
            assert!(!manifest.contains(name), "{name}");
        }
    }

    #[test]
    fn the_client_names_the_http_seam_not_the_old_transport() {
        let root = include_str!("lib.rs");
        assert!(root.contains("pub mod api;"));
        assert!(!root.lines().any(|line| line == "pub mod transport;"));
    }
}
