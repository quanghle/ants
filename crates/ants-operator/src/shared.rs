//! The shared client ([`ants_client::client::Client`]) on a connection the CLI made already ([`client`]): its reads
//! of what the keeper computes of the tasks go as the web client's do, through [`Link`].

use std::rc::Rc;
use std::time::Duration;

use ants_client::api::{
    Api, ApiError, BusAdapter, Connect, Events, HttpAnswer, HttpRequest, Message, Pending, Subscription,
};
use ants_client::client::{Client, Session};
use ants_client::device::Capabilities;
use ants_daemon::bus::relayed::{self, Heard};
use ants_proto::{JsDomain, Permissions, UserId};
use async_nats::client::RequestErrorKind;
use async_nats::{HeaderMap, Request};
use futures::StreamExt as _;

/// The shared client of the human of `nats` on `connection`, made by `nats` under its human's reply subjects; none
/// when the credentials may not ask the keeper for what it computes of the tasks on the human CLI's subjects
/// ([`capabilities`]).
pub fn client(nats: &crate::connection::Nats<'_>, connection: async_nats::Client, name: &str) -> Option<Client> {
    let human = nats.me.id.clone();
    let capabilities = capabilities(&human, nats.rights.permissions().as_ref(), nats.domain)?;
    let session = Session {
        human,
        domain: nats.domain.cloned(),
        account: nats.account.clone(),
        name: name.to_owned(),
        capabilities,
        web: false,
    };
    Some(Client::new(Rc::new(Link(connection)), session))
}

/// What credentials of `permissions` (none: no credentials, allowing everything) let the shared client of `human` do,
/// if that includes the reads of what the keeper computes: publishing the human CLI's request and hearing its reply.
fn capabilities(human: &UserId, permissions: Option<&Permissions>, domain: Option<&JsDomain>) -> Option<Capabilities> {
    let capabilities = permissions.map_or_else(Capabilities::all, |p| Capabilities::of(human, p, domain, None, false));
    capabilities.taskread.then_some(capabilities)
}

/// How long a publish or a subscription waits at most, as long as a read of the keeper waits for its answer: while the
/// connection is down, async-nats holds both until it is back.
const CALL_WAIT: Duration = ants_client::client::milestones::TASKREAD_WAIT;

/// `call`, failed as [`ApiError::TimedOut`] past [`CALL_WAIT`].
async fn bounded<T>(call: impl Future<Output = Result<T, ApiError>>) -> Result<T, ApiError> {
    tokio::time::timeout(CALL_WAIT, call).await.unwrap_or(Err(ApiError::TimedOut))
}

/// A client's [`Api`] over a connection already made: connecting again does nothing, and a subscription hears
/// and requests hear only what clients published ([`relayed::subscribe`]).
pub struct Link(pub async_nats::Client);

fn other(error: impl std::fmt::Display) -> ApiError {
    ApiError::Other(error.to_string())
}

fn headers_of(message: &Message) -> Option<HeaderMap> {
    if message.headers.is_empty() {
        return None;
    }
    let mut headers = HeaderMap::new();
    for (name, value) in &message.headers {
        headers.append(name.as_str(), value.as_str());
    }
    Some(headers)
}

fn received(message: async_nats::Message) -> Message {
    let headers = message.headers.iter().flat_map(HeaderMap::iter);
    Message {
        subject: message.subject.to_string(),
        reply: message.reply.map(|reply| reply.to_string()),
        headers: headers
            .flat_map(|(name, values)| values.iter().map(move |value| (name.to_string(), value.to_string())))
            .collect(),
        payload: message.payload.to_vec(),
        status: message.status.map(|status| status.as_u16()),
        description: message.description,
    }
}

impl BusAdapter for Link {
    fn connect(&self, _: Connect) -> Pending<'_, Result<(), ApiError>> {
        Box::pin(async { Ok(()) })
    }

    fn publish(&self, message: Message) -> Pending<'_, Result<(), ApiError>> {
        Box::pin(bounded(async move {
            let headers = headers_of(&message).unwrap_or_default();
            let Message { subject, reply, payload, .. } = message;
            let published = match reply {
                Some(reply) => self.0.publish_with_reply_and_headers(subject, reply, headers, payload.into()).await,
                None => self.0.publish_with_headers(subject, headers, payload.into()).await,
            };
            published.map_err(other)
        }))
    }

    fn subscribe(&self, subject: String) -> Pending<'_, Result<Box<dyn Subscription>, ApiError>> {
        Box::pin(bounded(async move {
            let heard = relayed::subscribe(&self.0, subject).await.map_err(other)?;
            // The server has the subscription before a request it is to hear the answer of goes out.
            self.0.flush().await.map_err(other)?;
            Ok(Box::new(Subscribed(heard)) as Box<dyn Subscription>)
        }))
    }

    fn request(&self, message: Message, wait: Duration) -> Pending<'_, Result<Message, ApiError>> {
        Box::pin(async move {
            let mut request = Request::new().payload(message.payload.clone().into()).timeout(Some(wait));
            if let Some(headers) = headers_of(&message) {
                request = request.headers(headers);
            }
            match self.0.send_request(message.subject, request).await {
                Ok(answer) if relayed::heard_relayed(&answer) => Err(other("the answer is a message a stream relayed")),
                Ok(answer) => Ok(received(answer)),
                Err(e) => Err(match e.kind() {
                    RequestErrorKind::NoResponders => ApiError::NoResponders,
                    RequestErrorKind::TimedOut => ApiError::TimedOut,
                    _ => other(e),
                }),
            }
        })
    }
}

impl Api for Link {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        ants_client::api::call(self, request)
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        ants_client::api::stream(self, request)
    }
}

struct Subscribed(Heard);

impl Subscription for Subscribed {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Message, ApiError>> {
        Box::pin(async move {
            let next = match wait {
                Some(wait) => tokio::time::timeout(wait, self.0.next()).await.map_err(|_| ApiError::TimedOut)?,
                None => self.0.next().await,
            };
            next.map(received).ok_or(ApiError::Closed)
        })
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{Role, subject};

    use super::*;

    fn alice() -> UserId {
        "alice".parse().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_held_while_the_connection_is_down_times_out() {
        let started = tokio::time::Instant::now();
        let held = bounded(std::future::pending::<Result<(), ApiError>>()).await;
        assert_eq!((held, started.elapsed()), (Err(ApiError::TimedOut), CALL_WAIT));
        assert_eq!(bounded(async { Ok(1) }).await, Ok(1));
    }

    #[test]
    fn the_client_reads_only_with_rights_to_ask_the_keeper_and_hear_its_answer() {
        assert!(capabilities(&alice(), None, None).is_some(), "no credentials allow everything");
        let human = Permissions::for_user(&alice(), Role::Human);
        let got = capabilities(&alice(), Some(&human), None).expect("a human's credentials read");
        assert_eq!(got, Capabilities::of(&alice(), &human, None, None, false), "only what they allow");
        let mut no_ask = human.clone();
        no_ask.publish.retain(|s| !s.starts_with("ants.taskread"));
        assert!(!no_ask.publishes(&subject::taskread_human(&alice())), "{:?}", no_ask.publish);
        assert_eq!(capabilities(&alice(), Some(&no_ask), None), None, "may not ask");
        let mut no_hear = human;
        no_hear.subscribe = vec!["ants.nothing".to_owned()];
        assert_eq!(capabilities(&alice(), Some(&no_hear), None), None, "may not hear the answer");
        let ant = Permissions::for_user(&"dev-a".parse().unwrap(), Role::Ant);
        assert_eq!(capabilities(&"dev-a".parse().unwrap(), Some(&ant), None), None, "an ant's credentials");
    }
}
