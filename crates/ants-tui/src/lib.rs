//! The shared terminal UI of `ants chat`: its model, views, keys and commands behind a host seam.
//!
//! The host supplies reads, writes and live updates; the terminal and its local I/O belong to this crate.

pub mod command;
pub mod host;
pub mod input;
pub mod key;
pub mod markdown;
pub mod select;
pub mod style;
pub mod text;

/// The connection to the colony and, through it, to its hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    Connected,
    /// Lost since then; the host reconnects on its own.
    Down(chrono::DateTime<chrono::Utc>),
    /// The server is connected, but the hub has not answered since then; reads are retried on their own.
    Unreached(chrono::DateTime<chrono::Utc>),
}
