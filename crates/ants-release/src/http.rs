//! HTTPS downloads and the HTTP transport shared with operator commands.

mod transport;

pub use transport::{
    Io, client_config, download, fetch, fetch_trusting, fetch_with_headers, parse_proxy, tls_connector,
    tls_connector_from_pem, tunnel,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn review_proxy_url_and_no_proxy_match_the_operator_contract() {
        assert_eq!(parse_proxy("http://proxy:3128/").unwrap(), ("proxy:3128".into(), None));
        let (dial, auth) = parse_proxy("http://me:pw@proxy/").unwrap();
        assert_eq!(dial, "proxy:80");
        assert_eq!(auth, Some(format!("Basic {}", data_encoding::BASE64.encode(b"me:pw"))));
        assert!(parse_proxy("socks5://proxy:1080").unwrap_err().to_string().contains("expected http://"));
        assert!(transport::bypasses("API.GITHUB.COM", "*.github.com"));
        assert!(transport::bypasses("GitHub.com", "github.com"));
        assert!(transport::bypasses("[::1]", "::1"));
        assert!(!transport::bypasses("notgithub.com", "*.github.com"));
    }
}
