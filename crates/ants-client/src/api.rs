//! The sans-I/O HTTP and event seam used by a client's reads and writes. The node's old bus adapter uses the
//! explicit internal operations here until its domains move to HTTP.
//!
//! The futures are not `Send`: a browser's connection is not, and a native client awaits them on the thread that
//! holds its transport.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// What a call of an [`Api`] returns: a future the caller's own runtime drives.
pub type Pending<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// An HTTP call. The existing node adapter names its internal bus operations in `/_bus/`; these are not public API
/// routes and are removed as each domain moves to HTTP.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn new(method: impl Into<String>, path: impl Into<String>, body: impl Into<Vec<u8>>) -> Self {
        Self { method: method.into(), path: path.into(), headers: Vec::new(), body: body.into() }
    }

    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    pub(crate) fn bus(operation: &str, value: impl Serialize) -> Self {
        Self::new("POST", format!("/_bus/{operation}"), serde_json::to_vec(&value).unwrap())
    }

    /// Read an old node operation from an HTTP-shaped call. The server never accepts these paths.
    pub fn operation(&self) -> Option<Operation> {
        let (operation, body) = (self.path.strip_prefix("/_bus/")?, &self.body);
        Some(match operation {
            "connect" => Operation::Connect(serde_json::from_slice(body).ok()?),
            "publish" => Operation::Publish(serde_json::from_slice(body).ok()?),
            "subscribe" => Operation::Subscribe(serde_json::from_slice(body).ok()?),
            "request" => {
                let wait = self
                    .headers
                    .iter()
                    .find(|(name, _)| name == "X-Ants-Bus-Wait")
                    .and_then(|(_, value)| value.parse::<u64>().ok())
                    .map_or(crate::requests::REQUEST_WAIT, Duration::from_nanos);
                Operation::Request(serde_json::from_slice(body).ok()?, wait)
            }
            _ => return None,
        })
    }
}

/// The HTTP answer: status, headers and bytes. Bus adapters can retain their typed message in the same answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpAnswer {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// Why a native client's unsuccessful response body is incomplete, if it could not be read in full.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body_error: Option<String>,
}

impl HttpAnswer {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self { status, headers: Vec::new(), body: body.into(), body_error: None }
    }

    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// The last value of a header, without distinguishing ASCII case.
    pub fn header_value(&self, name: &str) -> Option<&str> {
        self.headers.iter().rfind(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.as_str())
    }

    /// An unsuccessful service response's RFC 9457 problem, without losing its status or body.
    pub fn problem(&self) -> Result<Option<ants_proto::api::Problem>, serde_json::Error> {
        if self.status < 400 {
            return Ok(None);
        }
        serde_json::from_slice(&self.body).map(Some)
    }

    /// An unsuccessful response, retaining its headers and body even when it is a typed problem.
    pub fn into_error(self) -> ApiError {
        match self.problem() {
            Ok(Some(problem)) => ApiError::Problem(Box::new(ApiProblem { problem, answer: self })),
            _ => ApiError::Http(Box::new(self)),
        }
    }

    pub(crate) fn message(message: &Message) -> Self {
        Self::new(200, serde_json::to_vec(message).unwrap())
    }

    pub(crate) fn as_message(&self) -> Result<Message, ApiError> {
        serde_json::from_slice(&self.body).map_err(|e| ApiError::Other(e.to_string()))
    }
}

/// The operations understood by the temporary internal bus adapter. They are not part of the public HTTP API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operation {
    Connect(Connect),
    Publish(Message),
    Subscribe(String),
    Request(Message, Duration),
}

/// An event from the service, or a message from the node's temporary bus adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Api(ants_proto::api::Event),
    Message(Message),
}

/// A stream that ends when dropped; each next call is driven by the caller's runtime.
pub trait Events {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Event, ApiError>>;
    /// The last event's opaque cursor, for a reconnect; bus adapters have none.
    fn cursor(&self) -> Option<&str> {
        None
    }
    /// Time since a native transport observed bytes, including SSE comments; other transports may omit it.
    fn since_activity(&self) -> Option<Duration> {
        None
    }
}

/// The HTTP seam: one call and one event stream. No client here connects to NATS or names a runtime.
pub trait Api {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>>;
    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>>;
    /// Whether this is a public HTTP adapter rather than the internal bus adapter.
    fn http(&self) -> bool {
        false
    }
}

/// Call a public route and decode its JSON, preserving typed service errors and absent responses.
pub async fn http_json(api: &dyn Api, request: HttpRequest) -> Result<Option<serde_json::Value>, ApiError> {
    http_json_mode(api, request, false).await
}

/// A required public route: a 404 is a typed error rather than an absent resource.
pub(crate) async fn http_json_required(
    api: &dyn Api,
    request: HttpRequest,
) -> Result<Option<serde_json::Value>, ApiError> {
    http_json_mode(api, request, true).await
}

async fn http_json_mode(
    api: &dyn Api,
    request: HttpRequest,
    required: bool,
) -> Result<Option<serde_json::Value>, ApiError> {
    let answer = api.call(request).await?;
    if answer.status == 404 && !required {
        return Ok(None);
    }
    if answer.status >= 400 {
        return Err(answer.into_error());
    }
    if answer.body.is_empty() {
        return Ok(Some(serde_json::Value::Null));
    }
    serde_json::from_slice(&answer.body).map(Some).map_err(|error| ApiError::Other(error.to_string()))
}

/// The internal adapter for node and test code that still speaks core NATS. It is not the public HTTP contract.
pub trait BusAdapter {
    fn connect(&self, options: Connect) -> Pending<'_, Result<(), ApiError>>;
    fn publish(&self, message: Message) -> Pending<'_, Result<(), ApiError>>;
    fn subscribe(&self, subject: String) -> Pending<'_, Result<Box<dyn Subscription>, ApiError>>;
    fn request(&self, message: Message, wait: Duration) -> Pending<'_, Result<Message, ApiError>>;
}

/// Run an adapter's call through the HTTP-shaped seam.
pub fn call(adapter: &impl BusAdapter, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
    match request.operation() {
        Some(Operation::Connect(options)) => {
            Box::pin(async move { adapter.connect(options).await.map(|()| HttpAnswer::new(200, Vec::new())) })
        }
        Some(Operation::Publish(message)) => {
            Box::pin(async move { adapter.publish(message).await.map(|()| HttpAnswer::new(200, Vec::new())) })
        }
        Some(Operation::Request(message, wait)) => {
            Box::pin(async move { adapter.request(message, wait).await.map(|message| HttpAnswer::message(&message)) })
        }
        _ => Box::pin(std::future::ready(Err(ApiError::Other("not a bus call".to_owned())))),
    }
}

/// Run an adapter's subscription through the HTTP-shaped seam.
pub fn stream(adapter: &impl BusAdapter, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
    let subject = match request.operation() {
        Some(Operation::Subscribe(subject)) => subject,
        _ => return Box::pin(std::future::ready(Err(ApiError::Other("not a bus stream".to_owned())))),
    };
    Box::pin(
        async move { adapter.subscribe(subject).await.map(|messages| Box::new(Messages(messages)) as Box<dyn Events>) },
    )
}

struct Messages(Box<dyn Subscription>);

impl Events for Messages {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Event, ApiError>> {
        Box::pin(async move { self.0.next(wait).await.map(Event::Message) })
    }
}

/// A core NATS message, as published or as received.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub subject: String,
    /// The subject answers go to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply: Option<String>,
    /// The headers, a name once per value, each name in the case the message carries it. The values of one name are
    /// in the order the message carries them, whatever the order of the names: a reader takes the last value of a
    /// name as the server's ([`Message::header_value`]), so an adapter whose NATS client keeps headers in a map
    /// hands on each name's values in the order the client read them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub payload: Vec<u8>,
    /// The status of a message the server sent in place of an answer (`404`, `408`, a batch's `204`), with its
    /// description.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl Message {
    /// A message of `payload` to `subject`.
    pub fn new(subject: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self { subject: subject.into(), payload: payload.into(), ..Self::default() }
    }

    /// The message with the header `name` added.
    #[must_use]
    pub fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.push((name.to_owned(), value.into()));
        self
    }

    /// The last value of the header named exactly `name`. nats-server tells header names apart by case and adds its
    /// own headers after those a message was stored with, so this is the server's value of a header it adds, never
    /// one a writer stored under the name or under another case of it.
    pub fn header_value(&self, name: &str) -> Option<&str> {
        self.headers.iter().rfind(|(header, _)| header == name).map(|(_, value)| value.as_str())
    }

    /// The first value of the header named exactly `name`: the one its writer stored, for a header the server adds
    /// none of.
    pub fn stored_header_value(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(header, _)| header == name).map(|(_, value)| value.as_str())
    }

    /// The names of its headers, one per value.
    pub fn header_names(&self) -> impl Iterator<Item = &str> + Clone {
        self.headers.iter().map(|(name, _)| name.as_str())
    }
}

/// How a client asks its transport to connect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Connect {
    /// The name the connection tells the server.
    pub name: String,
    /// The prefix of the connection's reply subjects ([`ants_proto::inbox_prefix`]): a user's rights let it hear
    /// answers under its own only, so a request under any other is refused.
    pub inbox_prefix: String,
}

/// Why a call of an [`Api`] failed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiError {
    /// Nothing listens on the subject of a request: no stream captures it, or the server has no JetStream.
    #[error("nobody answers")]
    NoResponders,
    #[error("no answer in time")]
    TimedOut,
    /// The connection, or the subscription, is closed.
    #[error("the connection is closed")]
    Closed,
    /// The server refused the call for want of a right.
    #[error("not permitted: {0}")]
    NotPermitted(String),
    /// A service's unsuccessful HTTP response.
    #[error("HTTP {}: {}", .0.problem.status, .0.problem.title)]
    Problem(Box<ApiProblem>),
    /// An unsuccessful HTTP response that is not an RFC 9457 problem, including a gateway's original answer.
    #[error("HTTP {}", .0.status)]
    Http(Box<HttpAnswer>),
    #[error("{0}")]
    Other(String),
}

/// An RFC 9457 problem and the original unsuccessful HTTP response, including retry headers and body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiProblem {
    pub problem: ants_proto::api::Problem,
    pub answer: HttpAnswer,
}

impl std::ops::Deref for ApiProblem {
    type Target = ants_proto::api::Problem;

    fn deref(&self) -> &Self::Target {
        &self.problem
    }
}

impl ApiError {
    /// The unsuccessful HTTP response, whether a typed problem or another upstream response.
    pub fn http_answer(&self) -> Option<&HttpAnswer> {
        match self {
            Self::Problem(problem) => Some(&problem.answer),
            Self::Http(answer) => Some(answer),
            _ => None,
        }
    }
}

/// The node's temporary bus-shaped view of the HTTP seam.
pub(crate) struct Bus<'a>(pub &'a dyn Api);

impl Bus<'_> {
    pub async fn connect(&self, options: Connect) -> Result<(), ApiError> {
        self.0.call(HttpRequest::bus("connect", options)).await.map(|_| ())
    }

    pub async fn publish(&self, message: Message) -> Result<(), ApiError> {
        self.0.call(HttpRequest::bus("publish", message)).await.map(|_| ())
    }

    pub async fn request(&self, message: Message, wait: Duration) -> Result<Message, ApiError> {
        let request = HttpRequest::bus("request", message).header("X-Ants-Bus-Wait", wait.as_nanos().to_string());
        self.0.call(request).await?.as_message()
    }

    pub async fn subscribe(&self, subject: String) -> Result<Box<dyn Subscription>, ApiError> {
        let events = self.0.stream(HttpRequest::bus("subscribe", subject)).await?;
        Ok(Box::new(Subscribed(events)))
    }
}

/// The node's temporary bus-shaped event reader.
pub trait Subscription {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Message, ApiError>>;
}

struct Subscribed(Box<dyn Events>);

impl Subscription for Subscribed {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Message, ApiError>> {
        Box::pin(async move {
            match self.0.next(wait).await? {
                Event::Message(message) => Ok(message),
                Event::Api(_) => Err(ApiError::Other("an HTTP event on a bus subscription".to_owned())),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_header_s_value_is_the_last_under_its_exact_name() {
        let message = Message::new("_INBOX.alice.x", "")
            .header("Nats-Sequence", "1")
            .header("nats-sequence", "2")
            .header("Nats-Sequence", "7")
            .header("NATS-SEQUENCE", "3");
        assert_eq!(message.header_value("Nats-Sequence"), Some("7"), "the last, as the server adds its own last");
        assert_eq!(message.header_value("nats-sequence"), Some("2"), "another case is another header");
        assert_eq!(message.header_value("Nats-Subject"), None);
        let names: Vec<&str> = message.header_names().collect();
        assert_eq!(names, ["Nats-Sequence", "nats-sequence", "Nats-Sequence", "NATS-SEQUENCE"], "one per value");
    }

    #[test]
    fn the_bus_adapter_keeps_its_operation_and_wait_inside_the_http_seam() {
        let message = Message::new("ants.test", "body");
        let request = HttpRequest::bus("request", &message).header("X-Ants-Bus-Wait", "2500000000");
        assert_eq!(request.operation(), Some(Operation::Request(message.clone(), Duration::from_millis(2500))));
        assert_eq!(HttpAnswer::message(&message).as_message().unwrap(), message);
        assert_eq!(HttpRequest::new("GET", "/v1/version", Vec::new()).operation(), None);
    }

    #[test]
    fn unsuccessful_http_answers_keep_their_headers_and_bodies_with_or_without_a_problem() {
        let raw = HttpAnswer::new(502, "gateway failed").header("X-Upstream", "first").header("x-upstream", "last");
        assert_eq!(raw.header_value("X-UPSTREAM"), Some("last"));
        let error = raw.clone().into_error();
        assert_eq!(error.http_answer(), Some(&raw));
        assert!(matches!(error, ApiError::Http(_)));
        assert_eq!(error.to_string(), "HTTP 502");
        assert_eq!(ApiError::Closed.http_answer(), None);

        let problem = ants_proto::api::Problem::new(ants_proto::api::ErrorCode::RateLimited);
        let raw = HttpAnswer::new(problem.status, serde_json::to_vec(&problem).unwrap()).header("Retry-After", "7");
        let error = raw.clone().into_error();
        assert_eq!(error.http_answer(), Some(&raw));
        assert!(matches!(error, ApiError::Problem(typed) if typed.problem == problem && typed.code == problem.code));
    }

    #[test]
    fn an_incomplete_http_body_keeps_its_diagnostic_without_changing_complete_answers() {
        let mut raw = HttpAnswer::new(502, "gateway").header("Retry-After", "7");
        assert!(serde_json::to_value(&raw).unwrap().get("body_error").is_none());
        raw.body_error = Some("HTTP response body timed out".to_owned());
        let error = raw.clone().into_error();
        assert_eq!(error.http_answer(), Some(&raw));
        assert_eq!(serde_json::from_value::<HttpAnswer>(serde_json::to_value(&raw).unwrap()).unwrap(), raw);
        assert_eq!(error.to_string(), "HTTP 502");
    }
}
