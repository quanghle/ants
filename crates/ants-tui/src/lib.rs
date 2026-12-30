//! The shared terminal UI of `ants chat`: its model, views, keys and commands behind a host seam.
//!
//! The host supplies reads, writes and live updates; the terminal and its local I/O belong to this crate.

#![expect(rustdoc::invalid_html_tags, reason = "clap help text names placeholders as <dir>")]

#[cfg(test)]
extern crate self as ants_test_support;
#[cfg(all(test, unix))]
pub use test_support::executable;
#[cfg(test)]
pub use test_support::{colony_entry, human, remove_scratch, scratch_dir, user};

pub mod acts;
pub mod ant;
pub mod approvals;
pub mod approvals_text;
pub mod armed;
pub mod assistant;
pub mod attach;
pub mod board;
pub mod cards;
pub mod catchup;
pub mod channel;
pub mod chat_loop;
pub mod clipboard;
pub mod cmd;
pub mod colonies;
pub mod colony;
pub mod command;
pub mod compact;
pub mod complete;
pub mod credentials;
pub mod dead;
pub mod dm;
pub mod exec;
pub mod faces;
pub mod find;
pub mod fold;
pub mod fold_keys;
pub mod forge;
pub mod frame;
pub mod held;
pub mod help;
pub mod history;
pub mod home;
pub mod host;
pub mod hyperlinks;
pub mod images;
pub mod input;
pub mod interrupt;
pub mod key;
pub mod keymap;
pub mod listed;
pub mod live;
pub mod markdown;
pub mod mcp;
pub mod memories;
pub mod milestones;
pub mod model;
pub mod mouse;
pub mod nav;
pub mod notices;
pub mod notify;
pub mod palette;
pub mod parity;
pub mod people;
pub mod progress;
pub mod question;
pub mod react;
pub mod reads;
pub mod remind;
pub mod screen;
pub mod search;
pub mod select;
pub mod settings;
pub mod snooze;
pub mod steps;
pub mod style;
pub mod team;
pub mod terminal;
#[cfg(test)]
mod test_support;
pub mod text;
pub mod thread;
pub mod timeline;
pub mod tools;
pub mod trail;
pub mod tree;
pub mod watched;
pub mod work;

/// The connection to the colony and, through it, to its hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    Connected,
    /// Lost since then; the host reconnects on its own.
    Down(chrono::DateTime<chrono::Utc>),
    /// The server is connected, but the hub has not answered since then; reads are retried on their own.
    Unreached(chrono::DateTime<chrono::Utc>),
}

pub mod avatars;
pub mod forward;
pub mod orders;
pub mod queue;
pub mod quiet;
pub mod search_filter;
pub mod spend;
pub mod tasks;
pub mod trails;
pub use ants_client::teams;
pub use ants_client::teams::change;

pub mod attachments;

pub const REDRAW: std::time::Duration = std::time::Duration::from_secs(1);
pub const TICK: std::time::Duration = std::time::Duration::from_millis(50);
