//! The HTTP API seam: no runtime, typed requests, errors and a droppable event stream.

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use ants_client::api::{Api, ApiError, Event, Events, HttpAnswer, HttpRequest, Pending};
use ants_proto::api::{Problem, Revoked};
use futures::executor::block_on;

struct Fake(Rc<Cell<bool>>);
struct Feed(Rc<Cell<bool>>);

impl Events for Feed {
    fn next(&mut self, _: Option<Duration>) -> Pending<'_, Result<Event, ApiError>> {
        Box::pin(async { Ok(Event::Api(ants_proto::api::Event::Revoked(Revoked { reason: "gone".into() }))) })
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

impl Api for Fake {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        Box::pin(async move {
            assert_eq!(request.method, "POST");
            assert_eq!(request.path, "/v1/colonies/a/messages");
            assert_eq!(request.headers, [("Idempotency-Key".to_owned(), "id".to_owned())]);
            assert_eq!(request.body, b"{}");
            Ok(HttpAnswer::new(
                403,
                br#"{"type":"about:blank","status":403,"title":"not_yours","code":"not_yours","detail":"not yours"}"#
                    .to_vec(),
            ))
        })
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        Box::pin(async move {
            assert_eq!(request.method, "GET");
            Ok(Box::new(Feed(self.0.clone())) as Box<dyn Events>)
        })
    }
}

#[test]
fn api_calls_map_answers_and_dropping_a_stream_ends_it() {
    let dropped = Rc::new(Cell::new(false));
    let api = Fake(dropped.clone());
    let request = HttpRequest::new("POST", "/v1/colonies/a/messages", b"{}".to_vec()).header("Idempotency-Key", "id");
    let answer = block_on(api.call(request)).unwrap();
    let problem: Problem = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(answer.problem().unwrap(), Some(problem.clone()));
    assert_eq!(problem.detail.as_deref(), Some("not yours"));
    assert_eq!(answer.status, 403);
    assert_eq!(HttpAnswer::new(200, b"{}".to_vec()).problem().unwrap(), None);
    assert!(HttpAnswer::new(403, b"not JSON".to_vec()).problem().is_err());
    let mut events = block_on(api.stream(HttpRequest::new("GET", "/v1/colonies/a/events", Vec::new()))).unwrap();
    assert_eq!(events.cursor(), None);
    assert!(
        matches!(block_on(events.next(None)).unwrap(), Event::Api(ants_proto::api::Event::Revoked(Revoked { reason })) if reason == "gone")
    );
    assert!(!dropped.get());
    drop(events);
    assert!(dropped.get());
}
