//! Tests of `/channel`: its words read as `ants channel create|set|add|remove|delete` reads them into a job from any
//! view, malformed ones refused on the status line, and the job creating, changing and deleting the channel as `ants
//! channel` does, telling the channel to read back for the nav.

use ants_proto::ChannelId;

use super::*;
use crate::channel::{Change, Manage};

#[test]
fn channel_runs_a_job_of_ants_channel_and_refuses_malformed_words_on_the_status_line() {
    let mut m = model();
    m.pages.push(Page::Thread(thread::Page::new(ants_proto::ThreadId::generate())));
    let text = "/channel create ops --member alice,@coder --owner dev-a";
    let ops: ChannelId = "ops".parse().unwrap();
    let change = Change {
        add: vec![user("alice"), user("coder")],
        messenger: Some(None),
        owner: Some(Some(user("dev-a"))),
        description: Some(None),
        ..Change::default()
    };
    let job = Job::ManageChannel { channel: ops, manage: Manage::Create(change) };
    m.ui.bar.set_text(text);
    assert_eq!(m.submit(text.to_owned(), at(0)), Some(Action::Run(job, text.into())));
    assert_eq!(m.ui.bar.status, Some(Status { text: "running…".into(), tone: Tone::Busy }));
    assert!(m.ui.bar.is_empty());

    for (typed, told) in [
        ("/channel create", "the following required arguments were not provided: <CHANNEL>"),
        ("/channel set ops", "nothing to change: give --member"),
        ("/channel delete ops now", "unexpected argument 'now' found"),
    ] {
        m.ui.bar.set_text(typed);
        assert_eq!(m.submit(typed.to_owned(), at(0)), None, "{typed}");
        let status = m.ui.bar.status.take().unwrap();
        assert!(status.tone == Tone::Error && status.text.starts_with(told), "{typed}: {status:?}");
        assert_eq!(m.ui.bar.text(), typed, "kept to correct");
    }
    m.ui.bar.set_text("/channel list");
    assert_eq!(m.submit("/channel list".to_owned(), at(0)), None);
    let status = m.ui.bar.status.take().unwrap();
    assert!(status.text.starts_with("usage: /channel create NAME"), "{status:?}");
    assert!(m.ui.bar.refused.is_some(), "the palette shows the usage refused");
}
