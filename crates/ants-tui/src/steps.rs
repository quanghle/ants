//! The reads of the trail runs reporting on the thread shown, with their steps ([`ants_client::trails`]), as status
//! updates are never stored: a run's thread opened after its steps ran shows them all the same. Each conductor keeps its
//! steps under the thread of their run ([`ants_proto::trail_thread_step_key`]), so a thread's read takes its own steps
//! alone.

use ants_client::trails::OnThread;
use ants_proto::{ThreadId, UserId};

/// The runs and steps read for the thread shown, by the thread they report on, or why they could not be.
pub struct Event(pub ThreadId, pub anyhow::Result<Vec<(ThreadId, OnThread)>>);

/// The thread whose runs the view shows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shown {
    pub thread: ThreadId,
    /// The ants on it, which may conduct runs reporting there.
    pub ants: Vec<UserId>,
    /// How many status updates told of those runs ([`ants_client::trails::Trails::heard`]).
    pub heard: u64,
}
