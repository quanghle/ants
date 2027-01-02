//! `ants renew`: ask for the credentials of a file renewed, and use them once approved.

use std::path::PathBuf;

use ants_daemon::secrets::creds::Kind;
use ants_daemon::secrets::keystore;
use ants_proto::ENROLL_REPEAT;
use anyhow::{Context as _, Result, bail};
use nkeys::KeyPair;

use crate::auth;
use crate::connection::Connection;
use crate::credentials::keys;
use crate::credentials::renew::{Renewal, device_xkey, may_carry, reload, renewable, request, request_http, same_file};
use crate::node::leaf::uplink;

#[derive(clap::Args, Debug)]
pub(crate) struct RenewArgs {
    /// Credentials file to renew (default: --creds, the CLI's). Those of a leaf node's uplink need a human's in
    /// --creds to carry the request.
    pub(crate) file: Option<PathBuf>,
    /// Config file of the daemon to reload when one of its ants uses the file (default: active colony config, else ~/.ants/config.toml).
    #[arg(long, env = "ANTS_CONFIG")]
    pub(crate) config: Option<PathBuf>,
    /// Leaf configuration (default: the leaf inspected by the selected daemon config). Reconnect the uplink when
    /// the renewed file supplies its credentials.
    #[arg(long, value_name = "FILE")]
    pub(crate) leaf_config: Option<PathBuf>,
    /// The HTTP(S) service URL for a human device; defaults to the configured colony or CLI server.
    #[arg(long, value_name = "URL")]
    pub(crate) server: Option<String>,
}

/// Run `ants renew` with the global `--nats` and `--creds`: ask for the credentials of the file renewed, wait for
/// the approval, replace the file and reload the daemon or the leaf node using it.
pub(crate) async fn run(conn: &Connection<'_>, args: RenewArgs) -> Result<()> {
    let (nats, cli_creds) = (conn.nats, conn.creds);
    let path = match (&args.file, cli_creds) {
        (Some(file), _) => std::path::absolute(file)?,
        (None, Some(creds)) => std::path::absolute(creds)?,
        (None, None) => bail!("name the credentials file to renew: `ants renew FILE`"),
    };
    let (jwt, _) = auth::read_creds(&path)?;
    let (_, finding) = renewable(&path, &jwt)?;
    let config = crate::defaults::path()?;
    let selected =
        ants_daemon::config::CliDefaults::load_in(&config, crate::defaults::active().map(|v| v.name.as_str()))?;
    let server = args.server.as_deref().or(selected.server.as_deref());
    if let Some(server) = server.filter(|_| finding.kind == Kind::Human) {
        return renew_http(&path, &finding, server, args.config.as_deref(), args.leaf_config.as_deref()).await;
    }
    let carrier = match &finding.kind {
        Kind::Leaf { .. } => {
            let carrier = cli_creds.filter(|c| args.file.is_some() && !same_file(c, &path)).with_context(|| {
                format!(
                    "uplink credentials connect only as a leaf node: carry the request with a human's credentials, \
                     `ants renew {} --creds HUMAN.creds`",
                    path.display()
                )
            })?;
            std::path::absolute(carrier)?
        }
        _ => path.clone(),
    };
    may_carry(&path, &finding, &carrier, &auth::read_creds(&carrier)?.0)?;
    let approver = if finding.registered {
        "`ants-server signer` on the machine holding the account key answers for a device registered with `ants login`"
            .to_owned()
    } else {
        format!("approve with `ants-server enroll renew {}` on the machine holding the account key", finding.name)
    };
    let store = keystore::os();
    let xkey = device_xkey(&path, &finding, store)?;
    let ask = match (&finding.xkey, &xkey) {
        (None, Some(xkey)) => Some(auth::device_key(xkey)?),
        _ => None,
    };
    // The same key for each request: one it was signed for and did not use would stay live, held by no one.
    let user = KeyPair::new_user();
    loop {
        eprintln!(
            "asking to renew {} ({}) for the new key {}: {approver}; waiting (Ctrl-C stops)",
            finding.holder(),
            path.display(),
            user.public_key(),
        );
        let stop = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        let (asked, _) = auth::read_creds(&path)?;
        let renewal = Renewal { creds: &path, user: &user, xkey: ask.as_ref() };
        let jwt = request(nats, &carrier, renewal, store, ENROLL_REPEAT, stop).await?;
        if !matches!(finding.kind, Kind::Leaf { .. }) {
            keys::replace(&path, &jwt, &user, xkey.as_ref(), store, nats).await?;
            break;
        }
        if uplink::replace(&path, Some(&asked), &jwt, Some(&user))? {
            break;
        }
        eprintln!("{} changed meanwhile, as an ant came or went: asking again", path.display());
    }
    println!("{} renewed: {}, key {}", path.display(), finding.holder(), user.public_key());
    reload(&path, args.config.as_deref(), args.leaf_config.as_deref())
}

async fn renew_http(
    path: &std::path::Path,
    finding: &ants_daemon::secrets::creds::Finding,
    server: &str,
    config: Option<&std::path::Path>,
    leaf_config: Option<&std::path::Path>,
) -> Result<()> {
    let store = keystore::os();
    let xkey = device_xkey(path, finding, store)?;
    let ask = match (&finding.xkey, &xkey) {
        (None, Some(xkey)) => Some(auth::device_key(xkey)?),
        _ => None,
    };
    let user = KeyPair::new_user();
    let stop = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let jwt = request_http(server, Renewal { creds: path, user: &user, xkey: ask.as_ref() }, store, stop).await?;
    keys::replace(path, &jwt, &user, xkey.as_ref(), store, server).await?;
    println!("{} renewed: {}, key {}", path.display(), finding.holder(), user.public_key());
    if let Some(own) = crate::people::devices::Own::from_creds(Some(path))? {
        crate::people::devices::publish_http(server, path, &own, store).await?;
    }
    reload(path, config, leaf_config)
}
