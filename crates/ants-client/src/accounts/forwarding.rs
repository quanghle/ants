//! Shared-origin forwarding and Apple's server-to-server notification.
//! Forward provider parameters verbatim. Never record the returned URL or payload.
use super::*;

pub const APPLE_ASSOCIATION: &str = "/.well-known/apple-developer-domain-association.txt";

pub struct AppleFile;
impl HttpRequest<AppleFile> {
    pub fn parse<'a>(&self, status: u16, body: &'a [u8]) -> Result<&'a str, AccountsError> {
        if status != 200 {
            return Err(AccountsError {
                status,
                kind: if status == 404 { AccountsErrorKind::NotFound } else { AccountsErrorKind::Unknown },
            });
        }
        std::str::from_utf8(body).map_err(|_| AccountsError { status, kind: AccountsErrorKind::Unknown })
    }
}

pub fn apple_association() -> HttpRequest<AppleFile> {
    request("GET", APPLE_ASSOCIATION, Value::Null)
}

pub fn apple_notification(payload: &str) -> HttpRequest<()> {
    post("/v1/webhooks/apple", json!({"payload":payload}))
}

pub enum Callback<'a> {
    Query(&'a str),
    Form(&'a [u8]),
}

pub fn callback(provider: Provider, input: Callback<'_>) -> HttpRequest<Redirect> {
    let path = format!("/auth/{}/callback", provider.name());
    match input {
        Callback::Query(query) => request("GET", format!("{path}?{query}"), Value::Null),
        Callback::Form(body) => HttpRequest {
            method: "POST",
            url: path,
            body: body.to_vec(),
            headers: vec![("Content-Type", "application/x-www-form-urlencoded".into())],
            response: PhantomData,
        },
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Redirect {
    Done(String),
    Error(AuthCallbackError),
}

impl HttpRequest<Redirect> {
    /// Check the entire redirect prefix against a configured origin with no path.
    pub fn parse_location(&self, status: u16, origin: &str, location: &str) -> Result<Redirect, AccountsError> {
        let invalid = AccountsError { status, kind: AccountsErrorKind::Unknown };
        if status == 303
            && let Some(path) = location.strip_prefix(origin.trim_end_matches('/'))
        {
            if let Some(code) = path.strip_prefix("/auth/done#code=")
                && !code.is_empty()
            {
                return Ok(Redirect::Done(code.into()));
            }
            if let Some(reason) = path.strip_prefix("/auth/error#reason=")
                && !reason.is_empty()
            {
                return Ok(Redirect::Error(AuthCallbackError::parse(reason)));
            }
        }
        Err(invalid)
    }
}
