//! Shared forwarded source.
use ants_client::entry::{Entry, Kind};
use ants_proto::*;
use anyhow::{Result, bail, ensure};
/// What a forward carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// A message, post or note, quoted with its author and attachments.
    Message(Box<Entry>),
    /// A thread, by its TL;DR.
    Thread(Box<ThreadSummary>),
}

impl Source {
    /// The thread forwarded from.
    pub fn thread(&self) -> &ThreadId {
        match self {
            Self::Message(entry) => &entry.thread_id,
            Self::Thread(tldr) => &tldr.thread_id,
        }
    }

    /// Why the source cannot be forwarded, if it cannot: a message needs an author and text that opened on this
    /// device.
    pub fn check(&self) -> Result<()> {
        let Self::Message(entry) = self else { return Ok(()) };
        let what = entry.id.map_or_else(|| format!("entry {}", entry.seq), |id| format!("message {id}"));
        ensure!(entry.kind.reopens() && !entry.forged, "{what} is no message, post or note to forward");
        ensure!(entry.from.is_some(), "{what} names no author");
        if entry.sealed.is_some_and(|s| s != ants_client::sealed::State::Opened) {
            bail!("{what} is sealed and does not open on this device: there is nothing to forward");
        }
        Ok(())
    }

    /// The text of the new thread's first message: `note`, if any, then the source quoted with where it comes from.
    pub fn text(&self, note: &str) -> String {
        let (head, body, listed) = match self {
            Self::Message(entry) => {
                let from = entry.from.as_ref().map_or("unknown", UserId::as_str);
                let place = match (&entry.channel, entry.kind) {
                    (Some(channel), Kind::Post) => format!(" in #{channel}"),
                    _ => String::new(),
                };
                let at = crate::thread::time(entry.stored_at);
                let head = format!("Forwarded from {from}{place} on thread {}, {at} UTC:", entry.thread_id);
                let listed = entry.attachments.iter().map(|l| format!("📎 {} (attached)", l.attachment.name)).collect();
                (head, entry.text.as_str(), listed)
            }
            Self::Thread(tldr) => {
                let at = crate::thread::time(tldr.at);
                (
                    format!("Forwarded thread {}, its TL;DR by {}, {at} UTC:", tldr.thread_id, tldr.by),
                    tldr.text.as_str(),
                    Vec::new(),
                )
            }
        };
        let quoted: Vec<String> = body
            .trim_end()
            .lines()
            .map(str::to_owned)
            .chain(listed)
            .map(|l| format!("> {l}").trim_end().to_owned())
            .collect();
        let forwarded = format!("{head}\n{}", quoted.join("\n"));
        match note.trim() {
            "" => forwarded,
            note => format!("{note}\n\n{forwarded}"),
        }
    }
}
