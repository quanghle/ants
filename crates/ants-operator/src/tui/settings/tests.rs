//! Native settings read tests.
use super::*;
use crate::test_support::live::user;
use ants_proto::Uuid;
#[tokio::test]
async fn an_applied_set_restarts_a_running_read_of_the_same_ant() {
    use std::{
        sync::Arc,
        sync::atomic::{AtomicBool, Ordering},
    };
    struct Dropped(Arc<AtomicBool>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let Some(server) = crate::test_support::Server::start() else { return };
    let creds = server.creds_as(&user("alice"), ants_proto::Role::Human);
    let nats = crate::connection::Nats::new(&server.url, Some(&creds), None, None).unwrap();
    let (_, js) = nats.connect("test").await.unwrap();
    let mut io = Io::new(&nats, js);
    let ant = user("dev-a");
    io.ask(Ask::Read(ant.clone()));
    let dropped = Arc::new(AtomicBool::new(false));
    let guard = Dropped(dropped.clone());
    io.read = Some(
        async move {
            let _guard = guard;
            std::future::pending().await
        }
        .boxed_local(),
    );
    let old = io.read.as_mut().unwrap();
    assert!(std::future::poll_fn(|cx| std::task::Poll::Ready(old.as_mut().poll(cx))).await.is_pending());
    io.set = Some({
        let ant = ant.clone();
        async move { Event::Sent(ant, Sent::Applied(Uuid::new_v4())) }.boxed_local()
    });
    assert!(matches!(io.next().await, Event::Sent(_, Sent::Applied(_))));
    assert_eq!(io.reading, Some(ant));
    assert!(dropped.load(Ordering::SeqCst), "an applied set must replace even a read already running");
    assert!(io.replaced().is_empty());
}
