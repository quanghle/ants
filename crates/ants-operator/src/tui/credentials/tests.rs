//! Native chat integration tests.
use super::*;
use crate::auth;
use crate::test_support::live::user;
use std::time::Duration;

#[tokio::test]
async fn where_the_account_key_is_the_io_hears_a_request_and_approves_it() {
    let Some(server) = crate::test_support::Server::start() else { return };
    let listen = Duration::from_millis(400);
    let (_, js) = server.connect_as(&user("alice"), ants_proto::Role::Human).await;
    let (mut elsewhere, holder) = Io::new(js.clone(), &server.url, None, Ok(server.dir().to_owned()), listen);
    assert!(matches!(holder, Holder::Elsewhere(why) if why.starts_with("not in")));
    assert!(matches!(elsewhere.next().await, Event::Registered(None)), "no signer recorded the account key");
    let team = server.dir().join("auth");
    let (mut io, holder) = Io::new(js, &server.url, None, Ok(team.clone()), listen);
    assert_eq!(holder, Holder::Here(team.clone()));
    let dev_c = user("dev-c");
    let creds = server.dir().join("enroll-dev-c.creds");
    auth::issue_enrollment(&team, &dev_c, Duration::from_secs(60), &creds).unwrap();
    let key = nkeys::KeyPair::new_user();
    let repeat = Duration::from_millis(100);
    let asking = crate::credentials::enroll::request(
        &server.url,
        crate::credentials::enroll::Enrollment::new(&creds, &dev_c, &key),
        repeat,
        std::future::pending(),
    );
    let approving = async {
        loop {
            match io.next().await {
                Event::Heard(Ok(asked)) if !asked.is_empty() => {
                    assert_eq!(asked[0].id(), (false, "dev-c".to_owned(), key.public_key()));
                    break;
                }
                Event::Heard(Ok(_)) => io.refresh(),
                Event::Heard(Err(e)) => panic!("{e}"),
                Event::Done(..) | Event::Registered(_) | Event::Holder(_) | Event::Challenge(_) => unreachable!(),
            }
        }
        assert!(io.order(Order::Approve(dev_c.clone(), key.public_key())));
        assert!(!io.order(Order::Reject(dev_c.clone(), key.public_key())), "one order at a time");
        loop {
            if let Event::Done(_, done) = io.next().await {
                return done;
            }
        }
    };
    let both = async { tokio::join!(asking, approving) };
    let (approval, done) = Box::pin(tokio::time::timeout(Duration::from_secs(10), both)).await.unwrap();
    assert!(approval.is_ok(), "{approval:?}");
    assert_eq!(done, Ok("dev-c approved".to_owned()));
}
