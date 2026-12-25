//! The legacy chat host: today's bus feed, reads, exec and watched views behind the shared seam.
//! Only `Run` reports a seam outcome so far; `Open`, marks and `React` still use their legacy read paths until
//! ants-jbg.18.7 wires their shared requests and outcomes. The remaining aggregate reads use `Part::Views`.

use ants_proto::{ChannelId, ThreadId, Uuid};
use ants_tui::host::{Host, Opening, Part, Request, Update, Wanted};

use super::exec::{self, Exec, Finished};
use super::reads::{self, Reads};
use super::watched::{ViewEvent, Watched};
use crate::live::{self, Feed};

pub struct BusHost {
    pub feed: Feed,
    pub reads: Reads,
    pub exec: Exec,
    pub watched: Watched,
    reactions: Vec<Uuid>,
}

pub enum Command {
    Run(exec::Job, String),
    Open(ThreadId),
    MarkRead(ThreadId),
    MarkUnread(ThreadId, Vec<u64>),
    MarkChannel(ChannelId, reads::Mark),
    React(Uuid, ants_proto::Reaction, bool),
}

pub enum BusRead {
    Feed(live::Event),
    Read(reads::Read),
    Finished(Finished),
    Viewed(ViewEvent),
}

impl BusHost {
    pub fn new(feed: Feed, reads: Reads, exec: Exec, watched: Watched) -> Self {
        Self { feed, reads, exec, watched, reactions: Vec::new() }
    }

    pub fn start(&mut self, command: Command) {
        Host::start(self, Request { id: Uuid::new_v4(), command });
    }
}

impl Host for BusHost {
    type Read = BusRead;
    type Command = Command;

    fn watch(&mut self, wanted: &[Wanted]) {
        if let Some(reactions) = changed_reactions(&self.reactions, wanted) {
            self.reactions = reactions.clone();
            self.reads.watch_reactions(reactions);
        }
    }

    fn start(&mut self, request: Request<Self::Command>) {
        match request.command {
            Command::Run(job, text) => self.exec.run_request(job, text, request.id),
            Command::Open(thread) => {
                self.feed.load_history(thread.clone(), true);
                self.reads.mark_read(thread);
            }
            Command::MarkRead(thread) => self.reads.mark_read(thread),
            Command::MarkUnread(thread, seqs) => self.reads.mark_unread(thread, seqs),
            Command::MarkChannel(channel, mark) => self.reads.mark_channel(channel, mark),
            Command::React(message, reaction, remove) => self.reads.react(message, reaction, remove),
        }
    }

    async fn next(&mut self) -> Update<Self::Read> {
        let (part, value) = tokio::select! {
            event = self.feed.next() => (Part::Feed, BusRead::Feed(event)),
            read = self.reads.next() => (read_part(&read), BusRead::Read(read)),
            finished = self.exec.next() => match finished {
                Finished::Requested(id, outcome) => {
                    let result = match &outcome.result {
                        Ok(done) => Ok(ants_tui::host::Outcome { lines: vec![done.line.clone()], warnings: done.warnings.clone(), refresh: Vec::new() }),
                        Err(e) => Err(format!("{e:#}")),
                    };
                    return Update::Outcome { id, result, detail: Some(BusRead::Finished(Finished::Requested(id, outcome))) };
                }
                finished => (Part::Commands, BusRead::Finished(finished)),
            },
            event = self.watched.next() => (Part::Views, BusRead::Viewed(event)),
        };
        Update::Read { part, opening: Opening(0), value }
    }
}

/// A shown thread or channel explicitly replaces its list, even when empty; other views leave the last one watched.
fn changed_reactions(current: &[Uuid], wanted: &[Wanted]) -> Option<Vec<Uuid>> {
    let mut shown = false;
    let mut reactions = Vec::new();
    for wanted in wanted {
        match &wanted.part {
            Part::Reactions(message) => {
                shown = true;
                reactions.push(*message);
            }
            Part::Thread(_) | Part::Channel(_) => shown = true,
            _ => {}
        }
    }
    (shown && current != reactions).then_some(reactions)
}

fn read_part(read: &reads::Read) -> Part {
    match read {
        reads::Read::Marker(_) => Part::Inbox,
        reads::Read::ChannelMarked(channel, _) => Part::Channel(channel.clone()),
        reads::Read::Marked(thread, _) | reads::Read::Unmarked(thread, _) => Part::Thread(thread.clone()),
        reads::Read::Reactions(messages, _) if messages.len() == 1 => Part::Reactions(messages[0]),
        reads::Read::Reacted(message, _, _, _) => Part::Reactions(*message),
        _ => Part::Views,
    }
}

#[cfg(test)]
mod tests {
    use ants_daemon::records::reactions::Reactions;
    use ants_proto::{ChannelPost, Reacted, Reaction};

    use super::*;
    use crate::test_support::live::{at, user};
    use crate::tui::model::Page;
    use crate::tui::test_support::{model, post};
    use crate::tui::{nav, thread};

    #[test]
    fn leaving_a_channel_keeps_its_posts_watched_and_notices_reactions_while_home_shows() {
        let ops = "ops".parse().unwrap();
        let first = ChannelPost::new(ops, user("bob"), "the site is down");
        let mut m = model();
        m.stored(vec![post(1, &first)], at(1));
        m.select(nav::Item::Channel(first.channel.clone()));
        let mut watched = Vec::new();
        if let Some(reactions) = changed_reactions(&watched, &m.wanted()) {
            watched = reactions;
        }
        assert_eq!(watched, [first.id]);
        let eyes: Reaction = "eyes".parse().unwrap();
        let read = |by: &str| -> Reactions { [(first.id, vec![Reacted::new(eyes.clone(), vec![user(by)])])].into() };
        m.read(reads::Read::Reactions(watched.clone(), read("bob")), at(2));
        m.select(nav::Item::Home);
        assert!(changed_reactions(&watched, &m.wanted()).is_none());
        m.read(reads::Read::Reactions(watched.clone(), read("dev-a")), at(3));
        assert!(
            m.data.activity.of(&first.channel).any(|event| event.at == at(3) && event.by.as_deref() == Some("dev-a"))
        );
        assert!(m.data.reactions.contains_key(&first.id));
        m.push(Page::Thread(thread::Page::new(first.thread_id.clone())));
        assert_eq!(changed_reactions(&watched, &m.wanted()), Some(Vec::new()));
        m.select(nav::Item::Channel(first.channel.clone()));
        assert_eq!(changed_reactions(&[], &m.wanted()), Some(vec![first.id]));
        m.select(nav::Item::Channel("empty".parse().unwrap()));
        assert_eq!(changed_reactions(&watched, &m.wanted()), Some(Vec::new()));
    }
}
