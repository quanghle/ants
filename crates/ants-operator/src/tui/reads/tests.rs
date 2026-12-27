//! Tests of native chat read markers and queued thread marks.

use super::*;
use crate::test_support::live::user;

#[tokio::test]
async fn an_open_mark_in_flight_does_not_drop_a_later_reopen() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let me = user("alice");
    let creds = server.creds_as(&me, ants_proto::Role::Human);
    let nats = crate::connection::Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (_, js) = nats.connect("test").await.unwrap();
    let mut reads = Reads::new(js, None, me, true);
    let thread = ThreadId::generate();
    reads.mark_open(thread.clone());
    reads.start_queued();
    assert_eq!(reads.marking_open.as_ref(), Some(&thread));
    reads.mark_open(thread.clone());
    reads.mark_open(thread.clone());
    assert_eq!(reads.to_mark.iter().filter(|(queued, open)| queued == &thread && *open).count(), 1);
}
