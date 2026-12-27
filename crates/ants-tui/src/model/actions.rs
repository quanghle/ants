//! The model's key destinations and actions; each host supplies its own execution and read payloads.

use ants_proto::{ApprovalRequest, ChannelId, Reaction, ThreadId, UserId, Uuid, Verdict};

use super::Change;
use crate::command::Quoted;
use crate::host::Mark;
use crate::{fold, timeline};

/// What the UI does for a key or a change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action<J, S, C, O, A, K, T> {
    /// Read the thread's history and mark its human inbox messages read.
    Open(ThreadId),
    /// Mark the human's inbox messages on the thread read on all its devices.
    MarkRead(ThreadId),
    /// Mark the human's inbox messages at these sequences unread again.
    MarkUnread(ThreadId, Vec<u64>),
    /// Mark the human's posts of a channel read on all its devices.
    MarkChannel(ChannelId, Mark),
    /// Read the reactions to these messages, and again every while.
    Reactions(Vec<Uuid>),
    /// Change how the human holds a thread, at the last message, post or note's sequence.
    Change(ThreadId, Change, u64),
    /// Copy the text to the terminal's clipboard.
    Copy(String),
    /// Hand the terminal back to the shell until job control resumes it.
    Suspend,
    /// Read again what may have missed changes.
    Refresh,
    /// Run the bar's job, for its text.
    Run(J, String),
    /// End this session and start it in the named colony.
    Switch(String),
    /// Store a decision on a tool request.
    Decide(Box<ApprovalRequest>, Verdict),
    /// Allow each of the tool requests once, in turn, as one batch.
    AllowAll(Vec<ApprovalRequest>),
    /// Edit the bar's text in the editor.
    Edit(String),
    /// Show the text in the pager, else in the editor.
    Page(String),
    /// React to the message, or take the reaction back.
    React(Uuid, Reaction, bool),
    /// Find matching messages, replacing a running search.
    Search(S),
    /// Cancel the prompt each ant runs on its thread.
    CancelSubtree(Vec<(UserId, ThreadId)>),
    /// Ask for a catch-up summary.
    Summarise(C),
    /// Answer a request for credentials.
    Credentials(O),
    /// Answer an admin order or a decision held for consent.
    Answer(A),
    /// Read an ant's settings or send an order changing them.
    Settings(K),
    /// Keep how the thread view shows tool calls.
    KeepTools(timeline::Tools),
    /// Keep the tab chosen in a channel's view.
    KeepChannelTab(ChannelId, T),
    /// Keep whether the nav and side panel show.
    KeepFolds(fold::Folds),
    Quit,
}

/// Where a view's key leads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum To<F, J, S, C, O, A, K, T> {
    Thread(ThreadId),
    /// A thread, shown at a message on it.
    Message(ThreadId, Uuid),
    Work(F),
    /// Answer a request at once with a verdict, or show it in full without one.
    Ask(ApprovalRequest, Option<Verdict>),
    /// The bar open on a note rejecting a request.
    Note(ApprovalRequest),
    AllowAll(Vec<ApprovalRequest>),
    React(Uuid),
    Tree(ThreadId),
    Ant(UserId),
    Team(UserId),
    Interrupt(ThreadId),
    Reply(ThreadId),
    /// The bar open on a reply quoting a message, mentioning its author when an ant.
    Quote(ThreadId, Quoted, Option<UserId>),
    Snooze(ThreadId),
    Remind(ThreadId, Option<Uuid>),
    Unremind(ThreadId),
    Unread(ThreadId, Option<u64>),
    Bar(String),
    /// The bar open on `/forward @` to forward the thread to an ant.
    Forward,
    Write,
    Tldr(ThreadId),
    Digest,
    Tools,
    Credentials,
    Held,
    /// Not another view: something to do.
    Do(Action<J, S, C, O, A, K, T>),
    /// Nothing done, for the reason the status line tells.
    Refused(String),
}
