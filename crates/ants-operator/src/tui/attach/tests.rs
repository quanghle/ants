//! Native chat integration tests.
use super::*;
use crate::messages::attachments;
use crate::test_support::Server;
use ants_proto::{Envelope, Role, UserId};

#[tokio::test]
async fn an_attachment_opens_from_a_private_copy_and_saves_as_the_cli_does() {
    let Some(server) = Server::start() else { return };
    let alice: UserId = "alice".parse().unwrap();
    let (_, js) = server.connect_as(&alice, Role::Human).await;
    js.create_stream(ants_daemon::hub::files_config()).await.unwrap();
    let source = server.dir().join("report.txt");
    std::fs::write(&source, b"findings").unwrap();
    let files = attachments::read_all(std::slice::from_ref(&source)).unwrap();
    let mut message = Envelope::new(alice, "dev-a".parse().unwrap(), "see attached");
    message.attachments = attachments::references(&files);
    attachments::store(&js, &files, |id| message.attachment_handle(id)).await.unwrap();
    let [shown] = ants_client::attachments::listed_on(&message.subject(), &message.attachments).try_into().unwrap();

    let path = fetched(&js, None, &shown).await.unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), b"findings");
    let dir = path.parent().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(std::fs::metadata(dir).unwrap().permissions().mode() & 0o777, 0o700);
    }
    let again = fetched(&js, None, &shown).await.unwrap();
    assert_ne!(again.parent(), Some(dir), "each open has a directory of its own");
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(again.parent().unwrap());

    let out = server.dir().join("out");
    std::fs::create_dir(&out).unwrap();
    let line = save(&js, None, &shown, Some(&out)).await.unwrap();
    assert_eq!(line, format!("saved report.txt (8 B, text/plain) to {}", out.join("report.txt").display()));
    let gone = Listed { unavailable: Some("its id is repeated".into()), ..shown };
    assert!(save(&js, None, &gone, Some(&out)).await.unwrap_err().to_string().contains("is unavailable"));
}
#[cfg(not(windows))]
#[test]
fn the_viewer_is_that_of_the_system() {
    assert_eq!(opener_on("macos", || true), "open");
    assert_eq!(opener_on("linux", || true), "wslview");
    assert_eq!(opener_on("linux", || false), "xdg-open");
    assert_eq!(opener_on("freebsd", || false), "xdg-open");
}
