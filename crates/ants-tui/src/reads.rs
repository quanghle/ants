//! Shared chat read events.
use crate::board::Boards;
use ants_proto::{
    ChannelEntry, ChannelId, ChannelNotify, ChannelReadMarkers, Humans, Reaction, Reactions, ReadMarker, TeamDirectory,
    ThreadId, Uuid,
};
use anyhow::Result;
use std::collections::BTreeMap;
pub mod boards;
pub use crate::host::Mark;
pub use boards::BoardChanges;
pub type Levels = BTreeMap<ChannelId, ChannelNotify>;
type Directory = (Vec<ChannelEntry>, Humans);
/// Something read.
pub enum Read {
    Marker(Result<ReadMarker>),
    /// Which channel posts are read.
    ChannelMarkers(Result<ChannelReadMarkers>),
    /// The channel's posts were marked read, or not: the markers as changed.
    ChannelMarked(ChannelId, Result<ChannelReadMarkers>),
    /// Every channel, and the team's humans.
    Directory(Result<Directory>),
    /// The team directory; none on a bus without `ants_teams`.
    Teams(Result<Option<TeamDirectory>>),
    /// The task boards and their tasks, once read: never on a bus without them.
    Boards(Boards),
    /// The changed records of the task boards, or a failed read of an existing board.
    BoardChanges(BoardChanges),
    BoardsFailed(anyhow::Error),
    /// The human's notify levels of the channels.
    Levels(Levels),
    Marks(ants_proto::ThreadMarks),
    Reminders(ants_proto::Reminders),
    Done(ants_proto::ThreadDone),
    Undone(ThreadId),
    Title(ThreadId, String),
    Untitled(ThreadId),
    /// The thread's messages were marked read, or not.
    Marked(ThreadId, Result<()>),
    OpenMarked(ThreadId, Result<()>),
    /// The thread's messages were marked unread again, or not.
    Unmarked(ThreadId, Result<()>),
    /// The reactions to the messages watched, as read.
    Reactions(Vec<Uuid>, Reactions),
    /// The human reacted to the message so, or took the reaction back: whether that changed anything.
    Reacted(Uuid, Reaction, bool, Result<bool>),
}
