//! What a nats-server configuration says of its WebSocket listener, the one pages of the web client, hosted apart from
//! ants (ants-web), connect to ([`Listener::read`]), for `ants doctor`.
//!
//! nats-server checks the `Origin` header a browser sends with every WebSocket connection against the listener's
//! `allowed_origins`, and takes a connection without one, the CLI's or a leaf node's uplink, whatever they name. An
//! origin is a scheme, a host and a port, compared as written: `http://127.0.0.1:4280` and `http://localhost:4280`
//! are two origins.

use std::path::Path;

use super::conf::{entries, uncommented, unquote};

/// The WebSocket listener of a nats-server configuration.
#[derive(Debug, PartialEq, Eq)]
pub struct Listener {
    /// Its address, as written; empty when the block gives a `port` or none.
    pub listen: String,
    /// The origins of `allowed_origins`.
    pub origins: Vec<String>,
}

impl Listener {
    /// The listener of the configuration `text`, None without a `websocket` block.
    pub fn read(text: &str) -> Option<Self> {
        let text = uncommented(text);
        let (_, body) = entries(&text).into_iter().find(|(key, _)| ["websocket", "ws"].contains(key))?;
        let mut listener = Self { listen: String::new(), origins: Vec::new() };
        for (key, value) in entries(body) {
            match key {
                "listen" => listener.listen = unquote(value).to_owned(),
                "allowed_origins" | "allowed_origin" => {
                    let origins = value.split([',', '\n', ' ', '\t']).map(unquote).filter(|o| !o.is_empty());
                    listener.origins = origins.map(str::to_owned).collect();
                }
                _ => {}
            }
        }
        Some(listener)
    }
}

/// Whether the server of the nats-server configuration at `path` asks its clients for credentials: it, or a file it
/// includes, names an operator, accounts or an authorization.
pub fn authenticated(path: &Path) -> bool {
    fn names_auth(path: &Path, depth: u8) -> bool {
        let Ok(text) = std::fs::read_to_string(path) else { return false };
        let text = uncommented(&text);
        entries(&text).into_iter().any(|(key, value)| match key {
            "operator" | "operators" | "trusted_keys" | "accounts" | "authorization" => true,
            "include" if depth > 0 => {
                // nats-server joins an include to the including file's directory, even an absolute one.
                let included = unquote(value).trim_start_matches(['/', '\\']);
                path.parent().is_some_and(|dir| names_auth(&dir.join(included), depth - 1))
            }
            _ => false,
        })
    }
    names_auth(path, 4)
}

#[cfg(test)]
mod tests {
    //! Tests of the WebSocket listener read from a nats-server configuration: its address and origins as written,
    //! and the servers that ask for credentials.

    use ants_test_support::scratch_dir;

    use super::*;

    #[test]
    fn a_listener_is_read_with_its_address_and_origins_as_written() {
        let text = "jetstream { store_dir: \"/js\" }\nwebsocket {\n  listen: \"127.0.0.1:4281\"\n  no_tls: true\n  \
                    allowed_origins: [\"https://app.example\"]\n}\n";
        assert_eq!(
            Listener::read(text).unwrap(),
            Listener { listen: "127.0.0.1:4281".to_owned(), origins: vec!["https://app.example".to_owned()] }
        );
        let open = "websocket { port: 8080, no_tls: true } # allowed_origins: [\"https://app.example\"]\n";
        assert_eq!(Listener::read(open).unwrap().origins, Vec::<String>::new());
        let other = "ws {\n  listen: 127.0.0.1:8080\n  // allowed_origins: http://127.0.0.1:4280\n  \
                     allowed_origins = [\n    \"https://hub.example\",\n    'https://chat.example'\n  ]\n}\n";
        let named = vec!["https://hub.example".to_owned(), "https://chat.example".to_owned()];
        assert_eq!(Listener::read(other).unwrap(), Listener { listen: "127.0.0.1:8080".to_owned(), origins: named });
        assert_eq!(Listener::read("leafnodes {\n  websocket: 1\n}\nlisten: 1\n"), None, "not at the top level");
    }

    #[test]
    fn a_server_naming_an_operator_accounts_or_an_authorization_asks_for_credentials() {
        let dir = scratch_dir("web-authenticated");
        let conf = dir.join("nats.conf");
        let asks = |text: &str| {
            std::fs::write(&conf, text).unwrap();
            authenticated(&conf)
        };
        assert!(!asks("listen: 127.0.0.1:4222\njetstream {\n  store_dir: \"/js\"\n}\n"));
        assert!(!asks("# operator: x\nwebsocket {\n  authorization { token: x }\n}\n"), "the listener's own");
        assert!(asks("authorization {\n  token: x\n}\n"));
        assert!(asks("accounts: { A: { users: [] } }\n"));
        assert!(asks("operator: \"eyJ0\"\n"));
        std::fs::write(dir.join("server.conf"), "operator: \"eyJ0\"\nresolver: MEMORY\n").unwrap();
        assert!(asks("listen: 127.0.0.1:4222\ninclude \"server.conf\"\n"));
        assert!(asks("include '/server.conf'\n"), "joined to the configuration's directory");
        assert!(!asks("include \"missing.conf\"\n"));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
