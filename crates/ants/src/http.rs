//! The native HTTP and SSE adapter for the CLI's sans-I/O API seam.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ants_client::api::{Api, ApiError, Event, Events, HttpAnswer, HttpRequest, Pending};
use anyhow::{Context as _, Result, bail};
use http_body_util::{BodyExt as _, Full};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, Uri};
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio_rustls::{TlsConnector, rustls};

const ERROR_BODY_LIMIT: usize = 64 * 1024;
const ERROR_BODY_WAIT: Duration = Duration::from_secs(2);
const STREAM_OPEN_WAIT: Duration = Duration::from_secs(5);
const CALL_BODY_LIMIT: usize = 16 * 1024 * 1024;
const CALL_BODY_WAIT: Duration = Duration::from_secs(30);
const CALL_HEADER_WAIT: Duration = Duration::from_secs(5);
const QUEUE_HEADER_WAIT: Duration = Duration::from_secs(10);
const MEMORIES_HEADER_WAIT: Duration = Duration::from_secs(20);

#[derive(Clone)]
pub(crate) struct HttpApi {
    server: String,
    device: Option<(String, nkeys::KeyPair)>,
    clock: Arc<Mutex<Option<chrono::TimeDelta>>>,
}

impl HttpApi {
    pub(crate) fn url(&self) -> &str {
        &self.server
    }

    pub(crate) fn new(server: &str) -> Result<Self> {
        let uri: Uri = server.parse().context("invalid service URL")?;
        if uri.host().is_none()
            || !matches!(uri.scheme_str(), Some("http" | "https"))
            || uri.query().is_some()
            || server.contains('#')
        {
            bail!("the service URL must be http:// or https://");
        }
        Ok(Self { server: server.trim_end_matches('/').to_owned(), device: None, clock: Arc::new(Mutex::new(None)) })
    }

    pub(crate) fn with_device(mut self, jwt: String, key: nkeys::KeyPair) -> Self {
        self.device = Some((jwt, key));
        self
    }

    pub(crate) async fn version(&self) -> Result<ants_proto::api::Version> {
        let answer = self.call(HttpRequest::new("GET", "/v1/version", Vec::new())).await?;
        if let Some(problem) = answer.problem().context("invalid service problem")? {
            return Err(ApiError::Problem(Box::new(ants_client::api::ApiProblem { problem, answer })).into());
        }
        anyhow::ensure!(answer.status == 200, "service version answered HTTP {}", answer.status);
        serde_json::from_slice(&answer.body).context("invalid service version")
    }

    async fn send(
        &self,
        request: HttpRequest,
        header_wait: Duration,
        deadline: tokio::time::Instant,
    ) -> Result<Response<Incoming>> {
        let mut retried = false;
        loop {
            let header_deadline = (tokio::time::Instant::now() + header_wait).min(deadline);
            let response = tokio::time::timeout_at(header_deadline, self.send_once(request.clone()))
                .await
                .map_err(|_| ApiError::TimedOut)??;
            if response.status() != hyper::StatusCode::UNAUTHORIZED {
                return Ok(response);
            }
            let (mut answer, incoming) = answer(response);
            let wait = ERROR_BODY_WAIT.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            let (body, failure) = read_body(incoming, ERROR_BODY_LIMIT, wait).await;
            answer.body = body;
            answer.body_error = failure;
            if !retried
                && let Ok(Some(problem)) = answer.problem()
                && problem.code == ants_proto::api::ErrorCode::ClockSkew
                && let Some(time) = problem.server_time
            {
                let offset = time.signed_duration_since(chrono::Utc::now());
                *self.clock.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(offset);
                retried = true;
                continue;
            }
            return Err(answer.into_error().into());
        }
    }

    async fn send_once(&self, request: HttpRequest) -> Result<Response<Incoming>> {
        let uri: Uri = format!("{}{}", self.server, request.path).parse().context("invalid service URL")?;
        let host = uri.host().context("the service URL has no host")?;
        let port = uri.port_u16().unwrap_or(if uri.scheme_str() == Some("https") { 443 } else { 80 });
        let tcp = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect((connect_host(host), port)))
            .await
            .with_context(|| format!("connecting to service {}: timed out", self.server))?
            .with_context(|| format!("connecting to service {} ({host}:{port})", self.server))?;
        let mut builder = Request::builder()
            .method(Method::from_bytes(request.method.as_bytes())?)
            .uri(uri.path_and_query().map_or("/", |path| path.as_str()))
            .header("Host", uri.authority().context("the service URL has no authority")?.as_str());
        let content_type = request.headers.iter().any(|(name, _)| name.eq_ignore_ascii_case("content-type"));
        for (name, value) in request.headers {
            builder = builder.header(name, value);
        }
        if let Some((jwt, key)) = &self.device
            && request.path.starts_with("/v1/colonies/")
            && ants_proto::api::route(&request.method, &request.path)
                .is_some_and(|route| route.policy.auth == ants_proto::api::Auth::Device)
        {
            let offset = *self.clock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = chrono::Utc::now() + offset.unwrap_or_default();
            let timestamp = now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let nonce = uuid::Uuid::new_v4().to_string();
            let bytes =
                ants_proto::api::signing_bytes(&request.method, &request.path, &request.body, &timestamp, &nonce);
            let signature = data_encoding::BASE64URL_NOPAD.encode(&key.sign(&bytes)?);
            builder = builder
                .header("Authorization", format!("Ants-Device {jwt}"))
                .header("X-Ants-Timestamp", timestamp)
                .header("X-Ants-Nonce", nonce)
                .header("X-Ants-Signature", signature);
        }
        builder = builder.header("Ants-Protocol", ants_proto::api::PROTOCOL);
        if !request.body.is_empty() && !content_type {
            builder = builder.header("Content-Type", "application/json");
        }
        let request = builder.body(Full::new(Bytes::from(request.body)))?;
        if uri.scheme_str() == Some("https") {
            let tls = tls()?;
            let name = tls_name(host)?;
            let io = TokioIo::new(tls.connect(name, tcp).await?);
            let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
            tokio::spawn(conn);
            Ok(sender.send_request(request).await?)
        } else {
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp)).await?;
            tokio::spawn(conn);
            Ok(sender.send_request(request).await?)
        }
    }
}

fn connect_host(host: &str) -> &str {
    if let Some(inner) = host.strip_prefix('[').and_then(|host| host.strip_suffix(']'))
        && inner.contains(':')
    {
        inner
    } else {
        host
    }
}

fn tls_name(host: &str) -> Result<rustls::pki_types::ServerName<'static>> {
    Ok(rustls::pki_types::ServerName::try_from(connect_host(host).to_owned())?)
}

fn tls() -> Result<TlsConnector> {
    let mut roots = rustls::RootCertStore::empty();
    let native = rustls_native_certs::load_native_certs();
    let (added, _) = roots.add_parsable_certificates(native.certs);
    if added == 0 {
        bail!("no trusted CA certificates found: {:?}", native.errors);
    }
    #[expect(deprecated, reason = "keep an explicit ring provider without adding another TLS backend")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(config)))
}

impl Api for HttpApi {
    fn http(&self) -> bool {
        true
    }

    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + CALL_BODY_WAIT;
            let header_wait = if (request.method == "POST" && request.path.ends_with("/queue"))
                || (request.method == "GET" && request.path.contains("/ants/") && request.path.ends_with("/queue"))
            {
                QUEUE_HEADER_WAIT
            } else if request.method == "GET" && request.path.contains("/ants/") && request.path.ends_with("/memories")
            {
                MEMORIES_HEADER_WAIT
            } else {
                CALL_HEADER_WAIT
            };
            let response = self.send(request, header_wait, deadline).await.map_err(api_error)?;
            let (mut answer, body) = answer(response);
            let (limit, wait) = if answer.status >= 400 {
                (ERROR_BODY_LIMIT, ERROR_BODY_WAIT)
            } else {
                (CALL_BODY_LIMIT, CALL_BODY_WAIT)
            };
            let wait = wait.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            let (body, failure) = read_body(body, limit, wait).await;
            if answer.status < 400
                && let Some(failure) = failure
            {
                return Err(other(failure));
            }
            answer.body = body;
            if answer.status >= 400 {
                answer.body_error = failure;
            }
            Ok(answer)
        })
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + STREAM_OPEN_WAIT;
            let response = self.send(request, STREAM_OPEN_WAIT, deadline).await.map_err(api_error)?;
            if response.status() != hyper::StatusCode::OK {
                let (mut answer, body) = answer(response);
                let wait = ERROR_BODY_WAIT.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
                let (body, failure) = read_body(body, ERROR_BODY_LIMIT, wait).await;
                answer.body = body;
                answer.body_error = failure;
                return Err(answer.into_error());
            }
            Ok(Box::new(Stream {
                body: response.into_body(),
                pending: String::new(),
                partial: Vec::new(),
                cursor: None,
                activity: std::time::Instant::now(),
            }) as Box<dyn Events>)
        })
    }
}

fn answer(response: Response<Incoming>) -> (HttpAnswer, Incoming) {
    let (parts, body) = response.into_parts();
    let mut answer = HttpAnswer::new(parts.status.as_u16(), Vec::new());
    answer.headers = parts
        .headers
        .iter()
        .map(|(name, value)| (name.to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
        .collect();
    (answer, body)
}

async fn read_body(mut body: Incoming, limit: usize, wait: Duration) -> (Vec<u8>, Option<String>) {
    let mut bytes = Vec::new();
    let result = tokio::time::timeout(wait, async {
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(transport)?;
            if let Ok(data) = frame.into_data() {
                if data.len() > limit - bytes.len() {
                    bytes.extend_from_slice(&data[..limit - bytes.len()]);
                    return Err(other(format!("HTTP response body exceeded {limit} bytes")));
                }
                bytes.extend_from_slice(&data);
            }
        }
        Ok(())
    })
    .await;
    let failure = match result {
        Ok(Ok(())) => None,
        Ok(Err(failure)) => Some(failure.to_string()),
        Err(_) => Some("HTTP response body timed out".to_owned()),
    };
    (bytes, failure)
}

fn other(error: impl std::fmt::Display) -> ApiError {
    ApiError::Other(error.to_string())
}

fn transport(error: hyper::Error) -> ApiError {
    if transient_hyper(&error) { ApiError::Other(format!("transport: {error}")) } else { other(error) }
}

fn transient_hyper(error: &hyper::Error) -> bool {
    error.is_closed()
        || error.is_incomplete_message()
        || error.is_timeout()
        || error.is_canceled()
        || std::error::Error::source(error).is_some_and(|source| source.downcast_ref::<std::io::Error>().is_some())
}

fn api_error(error: anyhow::Error) -> ApiError {
    match error.downcast::<ApiError>() {
        Ok(error) => error,
        Err(error) => {
            if error.downcast_ref::<tokio::time::error::Elapsed>().is_some() {
                return ApiError::Other(format!("transport: {error:#}"));
            }
            if let Some(io) = error.downcast_ref::<std::io::Error>()
                && matches!(
                    io.kind(),
                    std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::ConnectionAborted
                        | std::io::ErrorKind::NotConnected
                        | std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::UnexpectedEof
                        | std::io::ErrorKind::Interrupted
                        | std::io::ErrorKind::WouldBlock
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::AddrNotAvailable
                        | std::io::ErrorKind::HostUnreachable
                        | std::io::ErrorKind::NetworkUnreachable
                )
            {
                return ApiError::Other(format!("transport: {error:#}"));
            }
            if let Some(hyper) = error.downcast_ref::<hyper::Error>()
                && transient_hyper(hyper)
            {
                return ApiError::Other(format!("transport: {error:#}"));
            }
            other(format!("{error:#}"))
        }
    }
}

struct Stream {
    body: Incoming,
    pending: String,
    partial: Vec<u8>,
    cursor: Option<String>,
    activity: std::time::Instant,
}

impl Events for Stream {
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Event, ApiError>> {
        Box::pin(async move {
            let next = async {
                loop {
                    if let Some((start, end)) = end_frame(&self.pending) {
                        let text = self.pending[..start].to_owned();
                        self.pending.drain(..end);
                        if let Some((event, cursor)) = frame(&text)? {
                            if let Some(cursor) = cursor {
                                self.cursor = Some(cursor);
                            }
                            return Ok(event);
                        }
                        continue;
                    }
                    let Some(frame) = self.body.frame().await else {
                        if !self.partial.is_empty() {
                            std::str::from_utf8(&self.partial).map_err(other)?;
                        }
                        return Err(ApiError::Closed);
                    };
                    let data = frame.map_err(transport)?.into_data().unwrap_or_default();
                    if !data.is_empty() {
                        self.activity = std::time::Instant::now();
                    }
                    self.partial.extend_from_slice(&data);
                    match std::str::from_utf8(&self.partial) {
                        Ok(text) => {
                            self.pending.push_str(text);
                            self.partial.clear();
                        }
                        Err(e) if e.error_len().is_none() => {
                            let valid = e.valid_up_to();
                            self.pending.push_str(std::str::from_utf8(&self.partial[..valid]).map_err(other)?);
                            self.partial.drain(..valid);
                        }
                        Err(e) => return Err(other(e)),
                    }
                }
            };
            if let Some(wait) = wait {
                tokio::time::timeout(wait, next).await.map_err(|_| ApiError::TimedOut)?
            } else {
                next.await
            }
        })
    }

    fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    fn since_activity(&self) -> Option<Duration> {
        Some(self.activity.elapsed())
    }
}

fn end_frame(pending: &str) -> Option<(usize, usize)> {
    ["\r\n\r\n", "\r\n\n", "\n\r\n", "\n\n"]
        .into_iter()
        .filter_map(|delimiter| pending.find(delimiter).map(|start| (start, start + delimiter.len())))
        .min_by_key(|(start, end)| (*start, std::cmp::Reverse(*end)))
}

fn frame(frame: &str) -> Result<Option<(Event, Option<String>)>, ApiError> {
    let mut event = None;
    let mut cursor = None;
    let mut data = Vec::new();
    for line in frame.lines() {
        if let Some(value) = line.strip_prefix("event:") {
            event = Some(value.trim_start());
        } else if let Some(value) = line.strip_prefix("id:") {
            cursor = Some(value.trim_start_matches(' ').to_owned());
        } else if let Some(value) = line.strip_prefix("data:") {
            data.push(value.trim_start());
        }
    }
    let Some(event) = event else { return Ok(None) };
    let data = data.join("\n");
    let event = serde_json::from_value(
        serde_json::json!({"event": event, "data": serde_json::from_str::<serde_json::Value>(&data).map_err(other)?}),
    )
    .map_err(other)?;
    Ok(Some((Event::Api(event), cursor)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};

    fn transcript_frames(value: &serde_json::Value) -> Vec<(Event, Option<String>)> {
        let mut frames = Vec::new();
        for frame in value.as_array().unwrap() {
            let mut text = String::new();
            if let Some(id) = frame["id"].as_str() {
                let _ = write!(text, "id: {id}\r\n");
            }
            let _ = write!(text, "event: {}\r\ndata: {}", frame["name"].as_str().unwrap(), frame["data"]["data"]);
            let (event, id) = super::frame(&text).unwrap().unwrap();
            assert_eq!(id.as_deref(), frame["id"].as_str());
            let expected: ants_proto::api::Event = serde_json::from_value(frame["data"].clone()).unwrap();
            assert_eq!(event, Event::Api(expected));
            frames.push((event, id));
        }
        frames
    }

    fn parse(frame: &str) -> Result<Option<Event>, ApiError> {
        super::frame(frame).map(|value| value.map(|(event, _)| event))
    }

    fn header<'a>(headers: &'a str, name: &str) -> Option<&'a str> {
        headers.lines().find_map(|line| {
            line.split_once(':').filter(|(key, _)| key.eq_ignore_ascii_case(name)).map(|(_, value)| value.trim())
        })
    }

    async fn request(socket: &mut (impl tokio::io::AsyncRead + Unpin)) -> (String, Vec<u8>) {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            bytes.push(socket.read_u8().await.unwrap());
        }
        let headers = String::from_utf8(bytes).unwrap();
        let length = header(&headers, "content-length").map_or(0, |value| value.parse().unwrap());
        let mut body = vec![0; length];
        socket.read_exact(&mut body).await.unwrap();
        (headers, body)
    }

    async fn close(socket: &mut TcpStream) {
        if let Err(error) = socket.shutdown().await {
            assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::NotConnected
                        | std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                ),
                "shutting down fake HTTP socket: {error}"
            );
        }
    }

    async fn chunk(socket: &mut TcpStream, data: &[u8]) -> std::io::Result<()> {
        socket.write_all(format!("{:x}\r\n", data.len()).as_bytes()).await?;
        socket.write_all(data).await?;
        socket.write_all(b"\r\n").await
    }

    #[tokio::test]
    async fn fake_http_requests_drain_only_the_declared_body() {
        let (mut client, mut server) = tokio::io::duplex(64);
        tokio::join!(
            async {
                client.write_all(b"POST / HTTP/1.1\r\ncOnTeNt-LeNgTh: 6\r\n\r\n").await.unwrap();
                client.write_all(b"\r\n").await.unwrap();
                client.write_all(b"\r\nxy!").await.unwrap();
                client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
            },
            async {
                let (headers, body) = request(&mut server).await;
                assert_eq!(header(&headers, "CONTENT-LENGTH"), Some("6"));
                assert_eq!(body, b"\r\n\r\nxy");
                assert_eq!(server.read_u8().await.unwrap(), b'!');
                let (headers, body) = request(&mut server).await;
                assert_eq!(header(&headers, "content-length"), None);
                assert!(body.is_empty());
            }
        );
    }

    #[test]
    fn parses_protocol_events_and_ignores_keepalives() {
        assert_eq!(parse(": keepalive").unwrap(), None);
        let frame = "event: revoked\ndata: {\"reason\":\"access ended\"}";
        assert_eq!(
            parse(frame).unwrap(),
            Some(Event::Api(ants_proto::api::Event::Revoked(ants_proto::api::Revoked {
                reason: "access ended".to_owned()
            })))
        );
        assert!(parse("event: revoked\ndata: not-json").is_err());
    }

    #[test]
    fn parses_opaque_sse_cursors_and_crlf_frames() {
        let (event, cursor) =
            frame("id: opaque-next\r\nevent: revoked\r\ndata: {\"reason\":\"access ended\"}").unwrap().unwrap();
        assert!(matches!(event, Event::Api(ants_proto::api::Event::Revoked(_))));
        assert_eq!(cursor.as_deref(), Some("opaque-next"));
        assert_eq!(frame("id: opaque-next\r\n: keepalive").unwrap(), None);
        assert_eq!(end_frame("ignored\r\n\r\nnext").unwrap(), (7, 11));
    }

    #[tokio::test]
    async fn windows_replays_recorded_reconnect_resync_and_revocation_transcripts() {
        use std::cell::RefCell;
        use std::collections::VecDeque;

        type Recorded = VecDeque<Vec<(Event, Option<String>)>>;
        struct Replay(RefCell<Recorded>, RefCell<Vec<HttpRequest>>);
        struct Feed(VecDeque<(Event, Option<String>)>, Option<String>);

        impl Api for Replay {
            fn call(&self, _: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
                unreachable!("watch opens streams only")
            }

            fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
                self.1.borrow_mut().push(request);
                let frames = self.0.borrow_mut().pop_front().expect("recorded connection");
                Box::pin(async move { Ok(Box::new(Feed(frames.into(), None)) as Box<dyn Events>) })
            }
        }

        impl Events for Feed {
            fn next(&mut self, _: Option<Duration>) -> Pending<'_, Result<Event, ApiError>> {
                let frame = self.0.pop_front();
                if let Some((_, id)) = &frame
                    && let Some(id) = id
                {
                    self.1 = Some(id.clone());
                }
                Box::pin(async move { frame.map(|(event, _)| event).ok_or(ApiError::Closed) })
            }

            fn cursor(&self) -> Option<&str> {
                self.1.as_deref()
            }
        }

        let vectors: serde_json::Value =
            serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
        let mut connections = VecDeque::from([vec![(
            Event::Api(ants_proto::api::Event::Snapshot(ants_proto::api::Snapshot {
                scope: ants_proto::api::Scope::new("messages").unwrap(),
                part: 0,
                last: true,
                watermark: 41,
                entities: Vec::new(),
                history: None,
            })),
            Some("opaque-1".into()),
        )]]);
        let mut opens = vec![serde_json::json!({})];
        for transcript in vectors["transcripts"].as_array().unwrap() {
            opens.push(transcript["open"].clone());
            connections.push_back(transcript_frames(&transcript["frames"]));
        }
        let api = Replay(RefCell::new(connections), RefCell::new(Vec::new()));
        let mut output = Vec::new();
        let args = ["--stream", "stream-1", "--scope", "messages", "--scope", "revocations"].map(str::to_owned);
        let error =
            crate::remote::stream_with(&api, "account", &"alice".parse().unwrap(), &args, "watch", &mut |value| {
                output.push(value.clone());
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("access revoked"), "{error}");
        assert_eq!(output.len(), 1, "duplicate reconnect revision was output");
        assert_eq!(output[0]["text"], "hello again");
        assert_eq!(api.1.borrow().len(), opens.len());
        for (request, open) in api.1.borrow().iter().zip(opens) {
            assert_eq!(request.method, "GET");
            assert_eq!(request.path, "/v1/colonies/account/events?stream=stream-1&scope=messages&scope=revocations");
            assert_eq!(
                request
                    .headers
                    .iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case("last-event-id"))
                    .map(|(_, v)| v.as_str()),
                open["last_event_id"].as_str()
            );
        }

        let reconnect = &vectors["transcripts"][0]["frames"][0]["data"];
        let resync = &vectors["transcripts"][1]["frames"][0]["data"];
        let mut replacement = vectors["transcripts"][1]["frames"][2]["data"].clone();
        replacement["data"]["entities"] = serde_json::json!([{
            "kind":"message", "key":"m", "rev":1, "body":reconnect["data"]["body"]
        }]);
        let revoked = &vectors["transcripts"][2]["frames"][0]["data"];
        let typed = |value: &serde_json::Value| Event::Api(serde_json::from_value(value.clone()).unwrap());
        let api = Replay(
            RefCell::new(VecDeque::from([
                vec![(typed(reconnect), Some("opaque-1".into()))],
                vec![(typed(resync), None), (typed(&replacement), Some("opaque-2".into()))],
                vec![(typed(revoked), None)],
            ])),
            RefCell::new(Vec::new()),
        );
        let mut output = Vec::new();
        let error =
            crate::remote::stream_with(&api, "account", &"alice".parse().unwrap(), &args, "watch", &mut |value| {
                output.push(value.clone());
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(error.to_string().contains("access revoked"), "{error}");
        assert_eq!(output.len(), 2, "resync did not reset the revision memory");
        assert_eq!(output[0], output[1]);
    }

    #[test]
    fn a_service_url_is_http_not_the_bus() {
        assert!(HttpApi::new("http://127.0.0.1:8425").is_ok());
        assert!(HttpApi::new("nats://127.0.0.1:4222").is_err());
    }

    #[test]
    fn tls_names_unbracket_ipv6_without_changing_dns_or_ipv4() {
        assert_eq!(connect_host("[::1]"), "::1");
        assert_eq!(connect_host("[2001:db8::1]"), "2001:db8::1");
        assert_eq!(connect_host("example.test"), "example.test");
        assert_eq!(connect_host("127.0.0.1"), "127.0.0.1");
        assert_eq!(connect_host("[example.test]"), "[example.test]");
        assert!(
            matches!(tls_name("[::1]").unwrap(), rustls::pki_types::ServerName::IpAddress(address) if std::net::IpAddr::from(address) == std::net::Ipv6Addr::LOCALHOST)
        );
        assert!(
            matches!(tls_name("127.0.0.1").unwrap(), rustls::pki_types::ServerName::IpAddress(address) if std::net::IpAddr::from(address) == std::net::Ipv4Addr::LOCALHOST)
        );
        assert!(
            matches!(tls_name("example.test").unwrap(), rustls::pki_types::ServerName::DnsName(name) if name.as_ref() == "example.test")
        );
    }

    fn ipv6_unavailable(error: &std::io::Error) -> bool {
        if matches!(
            error.kind(),
            std::io::ErrorKind::AddrNotAvailable
                | std::io::ErrorKind::Unsupported
                | std::io::ErrorKind::NetworkUnreachable
                | std::io::ErrorKind::NetworkDown
                | std::io::ErrorKind::PermissionDenied
        ) {
            return true;
        }
        #[cfg(unix)]
        if matches!(
            error.raw_os_error(),
            Some(
                libc::EAFNOSUPPORT
                    | libc::EPROTONOSUPPORT
                    | libc::ENOPROTOOPT
                    | libc::EADDRNOTAVAIL
                    | libc::ENETUNREACH
                    | libc::EACCES
                    | libc::EPERM
            )
        ) {
            return true;
        }
        #[cfg(windows)]
        if matches!(error.raw_os_error(), Some(10047 | 10043 | 10042 | 10049 | 10051 | 10013)) {
            return true;
        }
        false
    }

    #[test]
    fn ipv6_skips_only_known_unavailable_socket_errors() {
        assert!(ipv6_unavailable(&std::io::Error::from(std::io::ErrorKind::AddrNotAvailable)));
        #[cfg(unix)]
        {
            assert!(ipv6_unavailable(&std::io::Error::from_raw_os_error(libc::EAFNOSUPPORT)));
            assert!(!ipv6_unavailable(&std::io::Error::from_raw_os_error(libc::EBADF)));
        }
        #[cfg(windows)]
        {
            assert!(ipv6_unavailable(&std::io::Error::from_raw_os_error(10047)));
            assert!(!ipv6_unavailable(&std::io::Error::from_raw_os_error(10038)));
        }
    }

    #[tokio::test]
    async fn an_ipv6_loopback_request_preserves_brackets_in_the_http_host() {
        let listener = match TcpListener::bind("[::1]:0").await {
            Ok(listener) => listener,
            Err(error) if ipv6_unavailable(&error) => {
                eprintln!("IPv6 loopback unavailable: {error}");
                return;
            }
            Err(error) => panic!("binding IPv6 loopback: {error}"),
        };
        let address = listener.local_addr().unwrap();
        let authority = address.to_string();
        assert!(authority.starts_with('['));
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (request, body) = request(&mut socket).await;
            assert!(request.starts_with("GET /v1/version HTTP/1.1\r\n"));
            assert!(request.to_ascii_lowercase().contains(&format!("\r\nhost: {authority}\r\n")));
            assert!(body.is_empty());
            let body = r#"{"release":"0.17.0","protocol":1,"min_protocol":1,"server":"ipv6"}"#;
            let response =
                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&format!("http://{address}")).unwrap();
        assert_eq!(api.version().await.unwrap().server, "ipv6");
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn calls_and_streams_use_the_http_seam() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let fake = tokio::spawn(async move {
            for (path, content_type, body) in [
                (
                    "/v1/version",
                    "application/json",
                    r#"{"release":"0.17.0","protocol":1,"min_protocol":1,"server":"fake"}"#,
                ),
                (
                    "/v1/colonies/test/events",
                    "text/event-stream",
                    "id: opaque\r\nevent: revoked\r\ndata: {\"reason\":\"access ended\"}\r\n\r\n",
                ),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (request, request_body) = request(&mut socket).await;
                assert!(request.starts_with(&format!("GET {path} HTTP/1.1\r\n")));
                assert!(request.to_ascii_lowercase().contains("\r\nhost: "));
                assert!(request_body.is_empty());
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains(&format!("\r\nants-protocol: {}\r\n", ants_proto::api::PROTOCOL))
                );
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                close(&mut socket).await;
            }
        });
        let api = HttpApi::new(&server).unwrap();
        assert_eq!(api.version().await.unwrap().server, "fake");
        let mut events = api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.unwrap();
        assert_eq!(
            events.next(Some(Duration::from_secs(2))).await.unwrap(),
            Event::Api(ants_proto::api::Event::Revoked(ants_proto::api::Revoked { reason: "access ended".to_owned() }))
        );
        assert_eq!(events.cursor(), Some("opaque"));
        assert_eq!(events.next(None).await.unwrap_err(), ApiError::Closed);
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn a_stream_buffers_utf8_split_across_http_chunks() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            for chunk in [
                b"id: opaque\r\n".as_slice(),
                b"event: revoked\r\ndata: {\"reason\":\"caf\xc3",
                b"\xa9\"}\r\n",
                b"\r\n",
            ] {
                socket.write_all(format!("{:x}\r\n", chunk.len()).as_bytes()).await.unwrap();
                socket.write_all(chunk).await.unwrap();
                socket.write_all(b"\r\n").await.unwrap();
            }
            socket.write_all(b"0\r\n\r\n").await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let mut events = api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.unwrap();
        assert_eq!(
            events.next(Some(Duration::from_secs(2))).await.unwrap(),
            Event::Api(ants_proto::api::Event::Revoked(ants_proto::api::Revoked { reason: "caf\u{e9}".to_owned() }))
        );
        assert_eq!(events.cursor(), Some("opaque"));
        assert_eq!(events.next(None).await.unwrap_err(), ApiError::Closed);
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn an_unsuccessful_stream_returns_the_typed_service_problem() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            let body = r#"{"type":"about:blank","status":403,"title":"not_yours","code":"not_yours"}"#;
            let response =
                format!("HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let result = api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.err().unwrap();
        assert!(matches!(&result, ApiError::Problem(problem) if problem.code == ants_proto::api::ErrorCode::NotYours));
        assert_eq!(result.http_answer().unwrap().status, 403);
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn authenticated_calls_sign_the_exact_path_query_and_body_with_the_device_key() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let key = nkeys::KeyPair::new_user();
        let public = key.public_key();
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (headers, body) = request(&mut socket).await;
            assert!(headers.starts_with("POST /prefix/v1/colonies/test/messages?scope=task%3Aa-1 HTTP/1.1\r\n"));
            assert_eq!(header(&headers, "content-length"), Some("2"));
            assert_eq!(body, b"{}");
            let header = |name: &str| header(&headers, name).unwrap();
            let timestamp = header("x-ants-timestamp");
            let nonce = header("x-ants-nonce");
            let signature = header("x-ants-signature");
            let signing = ants_proto::api::signing_bytes(
                "POST",
                "/v1/colonies/test/messages?scope=task%3Aa-1",
                &body,
                timestamp,
                nonce,
            );
            let signature = data_encoding::BASE64URL_NOPAD.decode(signature.as_bytes()).unwrap();
            nkeys::KeyPair::from_public_key(&public).unwrap().verify(&signing, &signature).unwrap();
            assert!(header("authorization").starts_with("Ants-Device "));
            assert_eq!(header("idempotency-key"), "stable");
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&format!("{server}/prefix")).unwrap().with_device("jwt".into(), key);
        let request = HttpRequest::new("POST", "/v1/colonies/test/messages?scope=task%3Aa-1", b"{}".to_vec())
            .header("Idempotency-Key", "stable");
        let (answer, fake) = tokio::join!(api.call(request), fake);
        fake.unwrap();
        assert_eq!(answer.unwrap().body, b"{}");
    }

    #[tokio::test]
    async fn a_clock_skew_adopts_the_service_time_and_retries_with_the_same_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let key = nkeys::KeyPair::new_user();
        let public = key.public_key();
        let service_time = chrono::Utc::now() + chrono::Duration::hours(1);
        let fake = tokio::spawn(async move {
            let mut timestamps = Vec::new();
            for index in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (request, body) = request(&mut socket).await;
                assert!(body.is_empty());
                let header = |name: &str| header(&request, name).unwrap();
                let timestamp = header("x-ants-timestamp");
                let nonce = header("x-ants-nonce");
                let signature = header("x-ants-signature");
                let bytes = ants_proto::api::signing_bytes("GET", "/v1/colonies/test/session", &body, timestamp, nonce);
                let signature = data_encoding::BASE64URL_NOPAD.decode(signature.as_bytes()).unwrap();
                nkeys::KeyPair::from_public_key(&public).unwrap().verify(&bytes, &signature).unwrap();
                timestamps.push(chrono::DateTime::parse_from_rfc3339(timestamp).unwrap().to_utc());
                if index == 0 {
                    let body = serde_json::json!({"type":"about:blank","status":401,"title":"clock_skew","code":"clock_skew","server_time":service_time});
                    let body = body.to_string();
                    let response = format!(
                        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/problem+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket.write_all(response.as_bytes()).await.unwrap();
                } else {
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                        .await
                        .unwrap();
                }
                close(&mut socket).await;
            }
            assert!(timestamps[1].signed_duration_since(timestamps[0]).num_seconds() >= 3599);
        });
        let api = HttpApi::new(&server).unwrap().with_device("jwt".into(), key);
        let request = HttpRequest::new("GET", "/v1/colonies/test/session", Vec::new());
        assert_eq!(api.call(request).await.unwrap().status, 200);
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn unsuccessful_streams_retain_retry_headers_and_gateway_bodies() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let responses = [
            (
                429,
                "Too Many Requests",
                "7",
                r#"{"type":"about:blank","status":429,"title":"rate_limited","code":"rate_limited"}"#,
            ),
            (
                503,
                "Service Unavailable",
                "11",
                r#"{"type":"about:blank","status":503,"title":"unavailable","code":"unavailable"}"#,
            ),
            (502, "Bad Gateway", "13", "upstream gateway failed"),
        ];
        let fake = tokio::spawn(async move {
            for (status, reason, retry, body) in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                request(&mut socket).await;
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\nRetry-After: {retry}\r\nX-Upstream: edge\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                close(&mut socket).await;
            }
        });
        let api = HttpApi::new(&server).unwrap();
        for (status, retry, body) in
            [(429, "7", responses[0].3), (503, "11", responses[1].3), (502, "13", responses[2].3)]
        {
            let error =
                api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.err().unwrap();
            let raw = error.http_answer().unwrap();
            assert_eq!(raw.status, status);
            assert_eq!(raw.header_value("Retry-After"), Some(retry));
            assert_eq!(raw.header_value("x-upstream"), Some("edge"));
            assert_eq!(raw.body, body.as_bytes());
            if status == 502 {
                assert!(matches!(error, ApiError::Http(_)));
                assert!(error.to_string().contains("502"));
            } else {
                assert!(
                    matches!(error, ApiError::Problem(problem) if problem.status == status && problem.code.retry())
                );
            }
        }
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn an_endless_failed_stream_open_keeps_the_prefix_and_headers_and_times_out() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\nTransfer-Encoding: chunked\r\nRetry-After: 13\r\nX-Upstream: edge\r\n\r\n")
                .await
                .unwrap();
            chunk(&mut socket, b"gateway: ").await.unwrap();
            let mut ticks = tokio::time::interval(Duration::from_millis(100));
            ticks.tick().await;
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    _ = ticks.tick() => if chunk(&mut socket, b"x").await.is_err() { break; },
                }
            }
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let start = std::time::Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(6),
            api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())),
        )
        .await
        .unwrap()
        .err()
        .unwrap();
        let elapsed = start.elapsed();
        stop.send(()).unwrap();
        fake.await.unwrap();
        assert!(elapsed >= ERROR_BODY_WAIT && elapsed < Duration::from_secs(5), "{elapsed:?}");
        assert!(matches!(&error, ApiError::Http(_)));
        assert_eq!(error.to_string(), "HTTP 502");
        let raw = error.http_answer().unwrap();
        assert_eq!(raw.status, 502);
        assert_eq!(raw.header_value("retry-after"), Some("13"));
        assert_eq!(raw.header_value("x-upstream"), Some("edge"));
        assert!(raw.body.starts_with(b"gateway: "));
        assert!(raw.body.len() < ERROR_BODY_LIMIT);
        assert_eq!(raw.body_error.as_deref(), Some("HTTP response body timed out"));
    }

    #[tokio::test]
    async fn a_delayed_failed_stream_open_uses_the_deadline_from_the_request_start() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            tokio::time::sleep(Duration::from_secs(4)).await;
            socket
                .write_all(b"HTTP/1.1 502 Bad Gateway\r\nTransfer-Encoding: chunked\r\nRetry-After: 23\r\n\r\n")
                .await
                .unwrap();
            chunk(&mut socket, b"gateway").await.unwrap();
            stopped.await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let start = std::time::Instant::now();
        let error = tokio::time::timeout(
            STREAM_OPEN_WAIT + Duration::from_millis(750),
            api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())),
        )
        .await
        .expect("delayed failed headers must not restart the stream-open deadline")
        .err()
        .unwrap();
        assert!(start.elapsed() >= Duration::from_secs(4));
        let raw = error.http_answer().unwrap();
        assert_eq!(raw.status, 502);
        assert_eq!(raw.header_value("retry-after"), Some("23"));
        assert_eq!(raw.body, b"gateway");
        assert_eq!(raw.body_error.as_deref(), Some("HTTP response body timed out"));
        stop.send(()).unwrap();
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn a_delayed_401_keeps_its_status_headers_and_prefix_for_streams_and_calls() {
        for stream in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let server = format!("http://{}", listener.local_addr().unwrap());
            let (stop, stopped) = tokio::sync::oneshot::channel();
            let fake = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                request(&mut socket).await;
                tokio::time::sleep(Duration::from_secs(4)).await;
                socket
                    .write_all(b"HTTP/1.1 401 Unauthorized\r\nTransfer-Encoding: chunked\r\nRetry-After: 23\r\nX-Upstream: edge\r\n\r\n")
                    .await
                    .unwrap();
                chunk(&mut socket, b"partial").await.unwrap();
                stopped.await.unwrap();
                close(&mut socket).await;
            });
            let api = HttpApi::new(&server).unwrap();
            let start = std::time::Instant::now();
            let error = tokio::time::timeout(Duration::from_secs(7), async {
                if stream {
                    api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.err().unwrap()
                } else {
                    api.call(HttpRequest::new("GET", "/v1/version", Vec::new())).await.unwrap_err()
                }
            })
            .await
            .expect("delayed 401 must retain its own bounded body deadline");
            let elapsed = start.elapsed();
            if stream {
                assert!(elapsed >= Duration::from_millis(4900) && elapsed < Duration::from_millis(6500), "{elapsed:?}");
            } else {
                assert!(elapsed >= Duration::from_millis(5900) && elapsed < Duration::from_millis(7000), "{elapsed:?}");
            }
            let raw = error.http_answer().expect("delayed 401 must retain the HTTP answer");
            assert_eq!(raw.status, 401);
            assert_eq!(raw.header_value("retry-after"), Some("23"));
            assert_eq!(raw.header_value("x-upstream"), Some("edge"));
            assert_eq!(raw.body, b"partial");
            assert_eq!(raw.body_error.as_deref(), Some("HTTP response body timed out"));
            stop.send(()).unwrap();
            fake.await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_stream_open_without_response_headers_times_out() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (ready, received) = tokio::sync::oneshot::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            ready.send(()).unwrap();
            stopped.await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let (received, error) = tokio::join!(received, async {
            tokio::time::timeout(
                STREAM_OPEN_WAIT + Duration::from_secs(2),
                api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())),
            )
            .await
            .unwrap()
            .err()
            .unwrap()
        });
        received.unwrap();
        assert_eq!(error, ApiError::TimedOut);
        assert_eq!(error.http_answer(), None);
        stop.send(()).unwrap();
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn an_ordinary_call_without_response_headers_times_out() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (ready, received) = tokio::sync::oneshot::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            ready.send(()).unwrap();
            stopped.await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let (received, error) = tokio::join!(received, async {
            tokio::time::timeout(Duration::from_secs(6), api.call(HttpRequest::new("GET", "/v1/version", Vec::new())))
                .await
                .expect("ordinary HTTP calls must bound the wait for headers")
                .unwrap_err()
        });
        received.unwrap();
        assert_eq!(error, ApiError::TimedOut);
        assert_eq!(error.http_answer(), None);
        stop.send(()).unwrap();
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn an_ordinary_failed_call_with_a_stalled_body_keeps_the_prefix_and_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nTransfer-Encoding: chunked\r\nRetry-After: 19\r\nX-Upstream: edge\r\n\r\n")
                .await
                .unwrap();
            chunk(&mut socket, b"partial").await.unwrap();
            stopped.await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let answer =
            tokio::time::timeout(Duration::from_secs(4), api.call(HttpRequest::new("GET", "/v1/version", Vec::new())))
                .await
                .expect("ordinary failed bodies must have a deadline")
                .unwrap();
        assert_eq!(answer.status, 503);
        assert_eq!(answer.header_value("retry-after"), Some("19"));
        assert_eq!(answer.header_value("x-upstream"), Some("edge"));
        assert_eq!(answer.body, b"partial");
        assert_eq!(answer.body_error.as_deref(), Some("HTTP response body timed out"));
        stop.send(()).unwrap();
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn failed_streams_accept_exactly_the_bounded_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let fake = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            request(&mut socket).await;
            socket
                .write_all(
                    format!("HTTP/1.1 502 Bad Gateway\r\nContent-Length: {ERROR_BODY_LIMIT}\r\nRetry-After: 7\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(&vec![b'x'; ERROR_BODY_LIMIT]).await.unwrap();
            close(&mut socket).await;
        });
        let api = HttpApi::new(&server).unwrap();
        let error = api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.err().unwrap();
        let raw = error.http_answer().unwrap();
        assert_eq!(raw.status, 502);
        assert_eq!(raw.header_value("retry-after"), Some("7"));
        assert_eq!(raw.body, vec![b'x'; ERROR_BODY_LIMIT]);
        assert_eq!(raw.body_error, None);
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn failed_streams_and_calls_keep_only_the_bounded_prefix_and_a_broken_body_is_reported() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let fake = tokio::spawn(async move {
            for (status, kind) in [
                ("502 Bad Gateway", "oversize"),
                ("503 Service Unavailable", "oversize"),
                ("502 Bad Gateway", "broken"),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                request(&mut socket).await;
                socket
                    .write_all(
                        format!("HTTP/1.1 {status}\r\nTransfer-Encoding: chunked\r\nRetry-After: 17\r\n\r\n")
                            .as_bytes(),
                    )
                    .await
                    .unwrap();
                if kind == "oversize" {
                    let data = vec![b'x'; 4096];
                    for _ in 0..(ERROR_BODY_LIMIT / data.len() + 1) {
                        if chunk(&mut socket, &data).await.is_err() {
                            break;
                        }
                    }
                } else {
                    chunk(&mut socket, b"partial").await.unwrap();
                }
                close(&mut socket).await;
            }
        });
        let api = HttpApi::new(&server).unwrap();
        let stream = api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.err().unwrap();
        assert!(matches!(&stream, ApiError::Http(_)));
        let call = api.call(HttpRequest::new("GET", "/v1/version", Vec::new())).await.unwrap();
        for (raw, status) in [(stream.http_answer().unwrap(), 502), (&call, 503)] {
            assert_eq!(raw.status, status);
            assert_eq!(raw.header_value("Retry-After"), Some("17"));
            assert_eq!(raw.body, vec![b'x'; ERROR_BODY_LIMIT]);
            assert_eq!(raw.body_error, Some(format!("HTTP response body exceeded {ERROR_BODY_LIMIT} bytes")));
        }
        let broken = api.stream(HttpRequest::new("GET", "/v1/colonies/test/events", Vec::new())).await.err().unwrap();
        let raw = broken.http_answer().unwrap();
        assert_eq!(raw.status, 502);
        assert_eq!(raw.header_value("retry-after"), Some("17"));
        assert_eq!(raw.body, b"partial");
        assert!(raw.body_error.as_ref().is_some_and(|error| !error.is_empty()));
        fake.await.unwrap();
    }

    #[tokio::test]
    async fn successful_calls_allow_an_entire_attachment_and_refuse_oversized_bodies() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = format!("http://{}", listener.local_addr().unwrap());
        let fake = tokio::spawn(async move {
            for size in
                [usize::try_from(ants_proto::MAX_ATTACHMENT_SIZE).unwrap(), CALL_BODY_LIMIT, CALL_BODY_LIMIT + 1]
            {
                let (mut socket, _) = listener.accept().await.unwrap();
                request(&mut socket).await;
                socket
                    .write_all(
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n").as_bytes(),
                    )
                    .await
                    .unwrap();
                let data = vec![b'y'; 64 * 1024];
                for offset in (0..size).step_by(data.len()) {
                    if socket.write_all(&data[..data.len().min(size - offset)]).await.is_err() {
                        break;
                    }
                }
                close(&mut socket).await;
            }
        });
        let api = HttpApi::new(&server).unwrap();
        let path = "/v1/colonies/test/attachments/test";
        let answer = api.call(HttpRequest::new("GET", path, Vec::new())).await.unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body.len(), usize::try_from(ants_proto::MAX_ATTACHMENT_SIZE).unwrap());
        assert!(answer.body.iter().all(|byte| *byte == b'y'));
        assert_eq!(answer.body_error, None);
        let answer = api.call(HttpRequest::new("GET", path, Vec::new())).await.unwrap();
        assert_eq!(answer.status, 200);
        assert_eq!(answer.body.len(), CALL_BODY_LIMIT);
        assert!(answer.body.iter().all(|byte| *byte == b'y'));
        assert_eq!(answer.body_error, None);
        let error = api.call(HttpRequest::new("GET", path, Vec::new())).await.unwrap_err();
        assert_eq!(error.to_string(), format!("HTTP response body exceeded {CALL_BODY_LIMIT} bytes"));
        fake.await.unwrap();
    }
}
