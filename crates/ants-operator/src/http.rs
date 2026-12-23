//! HTTP transport shared with the release updater, and operator-specific signing and form helpers.

use anyhow::Result;
use data_encoding::BASE64URL_NOPAD;
use hyper::Method;

pub use ants_release::http::fetch;
pub(crate) use ants_release::http::{
    Io, client_config, download, fetch_trusting, fetch_with_headers, parse_proxy, tls_connector,
    tls_connector_from_pem, tunnel,
};

/// The device-signed headers of an HTTP API request. The idempotency key is stable across retries of a mutation.
pub(crate) fn signed_headers(
    method: &Method,
    path: &str,
    body: &[u8],
    jwt: &str,
    key: &nkeys::KeyPair,
    idempotency: Option<&str>,
) -> Result<Vec<(&'static str, String)>> {
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let nonce = uuid::Uuid::new_v4().to_string();
    let signature = BASE64URL_NOPAD.encode(&key.sign(&ants_proto::api::signing_bytes(
        method.as_str(),
        path,
        body,
        &timestamp,
        &nonce,
    ))?);
    let mut headers = vec![
        ("authorization", format!("Ants-Device {jwt}")),
        ("x-ants-timestamp", timestamp),
        ("x-ants-nonce", nonce),
        ("x-ants-signature", signature),
    ];
    if let Some(id) = idempotency {
        headers.push(("idempotency-key", id.to_owned()));
    }
    Ok(headers)
}

/// `pairs` as an `application/x-www-form-urlencoded` body or query string.
pub(crate) fn form_encode(pairs: &[(&str, &str)]) -> String {
    let encode = |s: &str| {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => char::from(b).to_string(),
                b' ' => "+".to_owned(),
                b => format!("%{b:02X}"),
            })
            .collect::<String>()
    };
    pairs.iter().map(|(k, v)| format!("{}={}", encode(k), encode(v))).collect::<Vec<_>>().join("&")
}

/// The pairs of an `application/x-www-form-urlencoded` body or query string, in order; a malformed escape stays as
/// written, and bytes that are not UTF-8 become U+FFFD.
pub(crate) fn form_decode(form: &str) -> Vec<(String, String)> {
    fn decode(s: &str) -> String {
        let bytes = s.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            let escaped = (bytes[i] == b'%')
                .then(|| bytes.get(i + 1..i + 3))
                .flatten()
                .filter(|hex| hex.iter().all(u8::is_ascii_hexdigit))
                .and_then(|hex| u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok());
            match (bytes[i], escaped) {
                (_, Some(byte)) => {
                    out.push(byte);
                    i += 2;
                }
                (b'+', None) => out.push(b' '),
                (byte, None) => out.push(byte),
            }
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }
    form.split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (decode(key), decode(value))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_form_round_trips_through_its_encoding() {
        let pairs = [("redirect_uri", "https://x.example/cb?a=b&c=d"), ("scope", "openid email"), ("q", "ü+%")];
        let form = form_encode(&pairs);
        assert!(!form.contains("://") && !form.contains("ü"), "{form}");
        let decoded = form_decode(&form);
        let want: Vec<(String, String)> = pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        assert_eq!(decoded, want);
    }

    #[test]
    fn a_form_decodes_what_is_malformed_as_written() {
        let got = form_decode("a=%zz&b=%+1&c=%4&&d&e=%41%2");
        let pair = |k: &str, v: &str| (k.to_owned(), v.to_owned());
        assert_eq!(got, [pair("a", "%zz"), pair("b", "% 1"), pair("c", "%4"), pair("d", ""), pair("e", "A%2")]);
    }
}
