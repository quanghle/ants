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

    async fn send(&self, request: HttpRequest) -> Result<Response<Incoming>> {
        let response = tokio::time::timeout(Duration::from_secs(15), self.send_once(request.clone()))
            .await
            .context("service headers timed out")??;
        if response.status() != hyper::StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| (name.to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
            .collect();
        let body = body(response.into_body()).await?;
        let answer = HttpAnswer { status, headers, body };
        if let Ok(Some(problem)) = answer.problem()
            && problem.code == ants_proto::api::ErrorCode::ClockSkew
            && let Some(time) = problem.server_time
        {
            let offset = time.signed_duration_since(chrono::Utc::now());
            *self.clock.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(offset);
            return tokio::time::timeout(Duration::from_secs(15), self.send_once(request))
                .await
                .context("service headers timed out")?;
        }
        Err(answer.into_error().into())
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
            let response = self.send(request).await.map_err(api_error)?;
            let status = response.status().as_u16();
            let headers = response
                .headers()
                .iter()
                .map(|(name, value)| (name.to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
                .collect();
            let body = body(response.into_body()).await.map_err(api_error)?;
            Ok(HttpAnswer { status, headers, body })
        })
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        Box::pin(async move {
            let response = self.send(request).await.map_err(api_error)?;
            if response.status() != hyper::StatusCode::OK {
                let status = response.status().as_u16();
                let headers = response
                    .headers()
                    .iter()
                    .map(|(name, value)| (name.to_string(), String::from_utf8_lossy(value.as_bytes()).into_owned()))
                    .collect();
                let body = body(response.into_body()).await.map_err(api_error)?;
                return Err(HttpAnswer { status, headers, body }.into_error());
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

fn other(error: impl std::fmt::Display) -> ApiError {
    ApiError::Other(error.to_string())
}

async fn body(body: Incoming) -> Result<Vec<u8>> {
    tokio::time::timeout(Duration::from_secs(15), body.collect())
        .await
        .context("service body timed out")?
        .map_err(transport)
        .map_err(anyhow::Error::from)
        .map(|body| body.to_bytes().to_vec())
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
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    fn parse(frame: &str) -> Result<Option<Event>, ApiError> {
        super::frame(frame).map(|value| value.map(|(event, _)| event))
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
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap();
            assert!(request.starts_with("GET /v1/version HTTP/1.1\r\n"));
            assert!(request.to_ascii_lowercase().contains(&format!("\r\nhost: {authority}\r\n")));
            let body = r#"{"release":"0.17.0","protocol":1,"min_protocol":1,"server":"ipv6"}"#;
            let response =
                format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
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
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                assert!(request.starts_with(&format!("GET {path} HTTP/1.1\r\n")));
                assert!(request.to_ascii_lowercase().contains("\r\nhost: "));
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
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
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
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
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let body = r#"{"type":"about:blank","status":403,"title":"not_yours","code":"not_yours"}"#;
            let response =
                format!("HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            socket.write_all(response.as_bytes()).await.unwrap();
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
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let headers = String::from_utf8(request).unwrap();
            let original = headers.clone();
            assert!(headers.starts_with("POST /prefix/v1/colonies/test/messages?scope=task%3Aa-1 HTTP/1.1\r\n"));
            let header = |name: &str| {
                original
                    .lines()
                    .find_map(|line| {
                        line.split_once(": ")
                            .filter(|(key, _)| key.eq_ignore_ascii_case(name))
                            .map(|(_, value)| value.to_owned())
                    })
                    .unwrap()
            };
            let timestamp = header("x-ants-timestamp");
            let nonce = header("x-ants-nonce");
            let signature = header("x-ants-signature");
            let signing = ants_proto::api::signing_bytes(
                "POST",
                "/v1/colonies/test/messages?scope=task%3Aa-1",
                b"{}",
                &timestamp,
                &nonce,
            );
            let signature = data_encoding::BASE64URL_NOPAD.decode(signature.as_bytes()).unwrap();
            nkeys::KeyPair::from_public_key(&public).unwrap().verify(&signing, &signature).unwrap();
            assert!(header("authorization").starts_with("Ants-Device "));
            assert_eq!(header("idempotency-key"), "stable");
            let body = b"{}";
            socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
            assert_eq!(body, b"{}");
        });
        let api = HttpApi::new(&format!("{server}/prefix")).unwrap().with_device("jwt".into(), key);
        let request = HttpRequest::new("POST", "/v1/colonies/test/messages?scope=task%3Aa-1", b"{}".to_vec())
            .header("Idempotency-Key", "stable");
        assert_eq!(api.call(request).await.unwrap().body, b"{}");
        fake.await.unwrap();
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
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let request = String::from_utf8(request).unwrap();
                let header = |name: &str| {
                    request
                        .lines()
                        .find_map(|line| {
                            line.split_once(": ")
                                .filter(|(key, _)| key.eq_ignore_ascii_case(name))
                                .map(|(_, value)| value.to_owned())
                        })
                        .unwrap()
                };
                let timestamp = header("x-ants-timestamp");
                let nonce = header("x-ants-nonce");
                let signature = header("x-ants-signature");
                let bytes = ants_proto::api::signing_bytes("GET", "/v1/colonies/test/session", b"", &timestamp, &nonce);
                let signature = data_encoding::BASE64URL_NOPAD.decode(signature.as_bytes()).unwrap();
                nkeys::KeyPair::from_public_key(&public).unwrap().verify(&bytes, &signature).unwrap();
                timestamps.push(chrono::DateTime::parse_from_rfc3339(&timestamp).unwrap().to_utc());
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
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\nRetry-After: {retry}\r\nX-Upstream: edge\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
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
}
