//! Native chat integration tests.
use super::*;
use crate::messages::attachments;
use crate::test_support::Server;
use crate::tui::test_support::png;
use ants_proto::{Envelope, Role, UserId};
use ratatui::layout::Size;
use std::collections::HashMap;

#[tokio::test]
async fn the_images_wanted_are_fetched_and_encoded_once() {
    let Some(server) = Server::start() else { return };
    let alice: UserId = "alice".parse().unwrap();
    let (_, js) = server.connect_as(&alice, Role::Human).await;
    js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
    let (shot, notes) = (server.dir().join("shot.png"), server.dir().join("broken.png"));
    std::fs::write(&shot, png(40, 40)).unwrap();
    std::fs::write(&notes, b"not an image").unwrap();
    let files = attachments::read_all(&[shot, notes]).unwrap();
    let mut message = Envelope::new(alice, "dev-a".parse().unwrap(), "see attached");
    message.attachments = attachments::references(&files);
    attachments::store(&js, &files, |id| message.attachment_handle(id)).await.unwrap();
    let listed = ants_client::attachments::listed_on(&message.subject(), &message.attachments);

    let mut io = Io::new(Picker::halfblocks(), js, None);
    assert!(io.want(&listed));
    assert!(!io.want(&listed), "asked once");
    let mut got = HashMap::new();
    for _ in 0..2 {
        let (handle, image) = io.next().await;
        got.insert(handle, image.map(|i| i.size()));
    }
    assert_eq!(got[&listed[0].handle], Some(Size::new(4, 2)));
    assert_eq!(got[&listed[1].handle], None, "the line alone");
    io.reset();
    assert!(io.want(&listed[..1]), "asked again");
}
