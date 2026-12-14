//! Private listener policy and role enforcement on the operator RPC over loopback TLS.

use super::super::{config::Config, init, service::Operator};
use super::{certificates, private, serve};
use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore,
    pki_types::{PrivateKeyDer, pem::PemObject as _},
};

#[test]
fn private_bind_addresses() {
    for ip in ["127.0.0.1", "::1", "10.1.2.3", "172.31.0.1", "192.168.1.1", "fd00::1"] {
        assert!(private(ip.parse().unwrap()), "{ip}");
    }
    for ip in ["0.0.0.0", "::", "172.32.0.1", "192.0.2.1", "2001:db8::1", "fe80::1", "::ffff:192.0.2.1"] {
        assert!(!private(ip.parse().unwrap()), "{ip}");
    }
}
async fn request(addr: SocketAddr, dir: &Path, peer: Option<&str>) -> anyhow::Result<String> {
    let mut roots = RootCertStore::empty();
    roots.add(certificates(&dir.join("ca.pem"))?.remove(0))?;
    let builder = ClientConfig::builder().with_root_certificates(roots);
    let client = match peer {
        None => builder.with_no_client_auth(),
        Some(name) => builder.with_client_auth_cert(
            certificates(&dir.join(format!("{name}.pem")))?,
            PrivateKeyDer::from_pem_file(dir.join(format!("{name}.key")))?,
        )?,
    };
    let connector = TlsConnector::from(Arc::new(client));
    let mut stream = connector.connect("localhost".try_into()?, TcpStream::connect(addr).await?).await?;
    stream
        .write_all(b"GET /internal/v1/pending-root-deletes HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut status = [0; 12];
    stream.read_exact(&mut status).await?;
    Ok(String::from_utf8(status.to_vec())?)
}

#[tokio::test]
async fn only_assigned_clients_reach_rpc() {
    if !ants_test_support::have("openssl") {
        return;
    }
    let dir = ants_test_support::scratch_dir("operator-tls");
    let output = Command::new("sh")
        .current_dir(&dir)
        .args([
            "-ec",
            r#"
echo 'basicConstraints=critical,CA:TRUE' > root.ext
for name in ca server signer accounts unknown ambiguous; do
    openssl req -new -nodes -newkey rsa:2048 -subj "/CN=$name" -keyout "$name.key" -out req
    if test "$name" = ca; then
        openssl x509 -req -in req -signkey ca.key -extfile root.ext -out ca.pem
    else
        case "$name" in
            server) san=DNS:localhost ;;
            ambiguous) san=URI:urn:ants:accounts,URI:urn:ants:signer ;;
            *) san=URI:urn:ants:$name ;;
        esac
        echo "subjectAltName=$san" > leaf.ext
        openssl x509 -req -in req -CA ca.pem -CAkey ca.key -CAcreateserial -extfile leaf.ext -out "$name.pem"
    fi
done
"#,
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    init::offline(&init::Args::for_test(&dir, &dir.join("resolver"), &dir.join("js"))).unwrap();
    let path = dir.join("operator.toml");
    std::fs::write(
        &path,
        r#"
socket = "rpc.sock"
nats = "nats://127.0.0.1:4222"
[[peers]]
uid = 7
role = "signer"
[mtls]
listen = "127.0.0.1:0"
cert = "server.pem"
key = "server.key"
client_ca = "ca.pem"
peers = [{uri = "urn:ants:signer", role = "signer"}, {uri = "urn:ants:accounts", role = "accounts"}]
"#,
    )
    .unwrap();
    let config = Config::load(&path).unwrap();
    let operator = Operator::open(&config).unwrap();
    let mut tls = config.mtls.unwrap();
    let listener = tls.bind(&path).unwrap();
    let addr = listener.socket.local_addr().unwrap();
    let task = tokio::spawn(serve(Some(listener), operator));
    assert_eq!(request(addr, &dir, Some("accounts")).await.unwrap(), "HTTP/1.1 200");
    assert_eq!(request(addr, &dir, Some("signer")).await.unwrap(), "HTTP/1.1 403");
    for peer in [Some("unknown"), Some("ambiguous"), None] {
        assert!(request(addr, &dir, peer).await.is_err(), "{peer:?}");
    }
    tls.peers[0].uri = "urn:ants:accounts".into();
    assert!(tls.auth(&path).is_err());
    task.abort();
    let _ = task.await;
    ants_test_support::remove_scratch(&dir);
}
