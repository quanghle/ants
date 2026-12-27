//! The shared terminal UI of `ants chat`: its model, views, keys and commands behind a host seam.
//!
//! The host supplies reads, writes and live updates; the terminal and its local I/O belong to this crate.

pub mod approvals_text;
pub mod armed;
pub mod colony;
pub mod command;
pub mod complete;
pub mod find;
pub mod fold;
pub mod history;
pub mod host;
pub mod input;
pub mod key;
pub mod keymap;
pub mod listed;
pub mod markdown;
pub mod model;
pub mod notices;
pub mod parity;
pub mod react;
pub mod screen;
pub mod select;
pub mod style;
pub mod terminal;
pub mod text;
pub mod timeline;

/// The connection to the colony and, through it, to its hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    Connected,
    /// Lost since then; the host reconnects on its own.
    Down(chrono::DateTime<chrono::Utc>),
    /// The server is connected, but the hub has not answered since then; reads are retried on their own.
    Unreached(chrono::DateTime<chrono::Utc>),
}
