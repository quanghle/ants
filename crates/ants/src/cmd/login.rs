//! `ants login`: a human registers a device over HTTP, asking `ants signer` through ants-server ([`LoginRequest`]).
//! The device's NKey and encryption key are generated here and their
//! seeds never leave the machine: they stay in memory while the request waits, and are written, to the `.creds` file
//! or the OS credential store, only once the signed user JWT binding both arrives, so a refusal, an expiry or Ctrl-C
//! leaves neither key nor file.
//!
//! The signer seals each answer to the request's one-off X25519 key ([`LoginReply`]): only this machine opens it.
//! A sign-in page is shown only when it is the device login page of the GitHub named by `--github-url`, and a JWT
//! is taken only when the selected colony account issued it to the device's key, for a human of the name asked for.
//!
//! With `--colony NAME` the device belongs to one of several colonies: its credentials go to
//! `~/.config/ants/colonies/NAME/` so that humans of the same name in two colonies never overwrite each other, the
//! config file's `[colonies.NAME]` names them, and credentials of another bus account are never replaced
//! ([`check_account`]).

use ants_client::device::registration;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::config;
use ants_daemon::config::colonies::Activate;
use ants_daemon::secrets::creds::{self, Finding, Kind, Seed};
use ants_daemon::secrets::keystore::{self, Store};
use ants_proto::{JsDomain, LOGIN_REPEAT, LoginAnswer, LoginReply, LoginRequest, UserId};
use anyhow::{Context as _, Result, anyhow, bail};
use chrono::Utc;
use data_encoding::BASE64URL_NOPAD;
use nkeys::{KeyPair, XKey};

use crate::credentials::devices;
#[cfg(test)]
use crate::credentials::issued;
use crate::credentials::keys;
use crate::{auth, defaults};

/// The GitHub whose device login page `ants login` shows by default.
pub use registration::GITHUB_URL;

#[derive(clap::Args, Debug)]
pub struct LoginArgs {
    /// List or decide pending registrations as an existing member.
    #[arg(value_enum)]
    pub operation: Option<LoginOperation>,
    /// The pending registration ID for approve or reject.
    #[arg(requires = "operation")]
    pub id: Option<String>,
    /// The HTTP(S) service URL; register without NATS bootstrap credentials.
    #[arg(long, value_name = "URL")]
    pub server: String,
    /// The colony account public key when the service serves several colonies.
    #[arg(long, value_name = "A...", requires = "server")]
    pub account: Option<String>,
    /// Request an admin device, approved with an explicit fresh grant.
    #[arg(long, requires = "server")]
    pub admin: bool,
    /// The human name to register the device for. A name already registered with the same GitHub user gets one more
    /// device; a name bound to another GitHub user is refused.
    #[arg(long, required_unless_present = "operation")]
    pub name: Option<UserId>,
    /// The privilege explicitly granted by approve: device, web or admin.
    #[arg(long, value_enum, value_name = "PRIVILEGE")]
    pub grant: Option<GrantArg>,
    /// The signer challenge when confirming an admin grant.
    #[arg(long, requires = "fresh_creds")]
    pub challenge: Option<String>,
    /// Distinct, previously bound admin credentials for fresh confirmation of an admin grant.
    #[arg(long, value_name = "FILE", requires = "challenge")]
    pub fresh_creds: Option<PathBuf>,
    /// The reason for rejecting a registration.
    #[arg(long)]
    pub reason: Option<String>,
    /// Print the pending registrations as JSON.
    #[arg(long)]
    pub json: bool,
    /// Stable UUID for in-process creation retries or retrying the same decision after a lost response.
    #[arg(long, value_name = "UUID")]
    pub idempotency_key: Option<uuid::Uuid>,
    /// A label for the device, such as "Quang's laptop", shown by `ants auth devices`.
    #[arg(long)]
    pub label: Option<String>,
    /// Keep the seeds in the OS credential store (macOS keychain, Linux Secret Service, Windows Credential Manager),
    /// never in a file: the credentials file names the stored keys once they read back.
    #[arg(long)]
    pub store_key: bool,
    /// The GitHub trusted to sign in at (https://HOST): a sign-in page is shown only when it is this GitHub's device
    /// login page, <URL>/login/device. Give a GitHub Enterprise Server's URL when the hub's `[registration]` names one.
    #[arg(long, value_name = "URL", default_value = GITHUB_URL)]
    pub github_url: String,
    /// With `--colony`: also make the colony the default one, which is done anyway where `[cli]` names neither a colony
    /// nor credentials yet.
    #[arg(long = "use")]
    pub use_it: bool,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum LoginOperation {
    List,
    Approve,
    Reject,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum GrantArg {
    Device,
    Web,
    Admin,
}

/// The colony of `ants login --colony`: its `[colonies]` table gets the credentials and the hub.
#[derive(Debug, Clone, Copy)]
pub struct InColony<'a> {
    pub name: &'a str,
    /// The JetStream domain to record, when `--js-domain` gave one.
    pub js_domain: Option<&'a JsDomain>,
    /// Whether to make it the default colony whatever `[cli]` names.
    pub activate: bool,
}

/// A registration to ask for, and where its credentials go.
pub struct Login<'a> {
    pub hub: &'a str,
    pub name: &'a UserId,
    pub label: Option<&'a str>,
    pub store_key: bool,
    /// Where the credentials are written.
    pub out: &'a Path,
    /// The config file whose `[cli]` gets the credentials and the hub when it names no credentials, or whose
    /// `[colonies]` gets the colony.
    pub config: &'a Path,
    /// The colony the device is registered in, if any.
    pub colony: Option<InColony<'a>>,
    /// The only sign-in page shown: the [`device_page`] of `--github-url`.
    pub device_page: &'a str,
    /// How often the request is repeated: [`LOGIN_REPEAT`].
    pub repeat: Duration,
}

/// Run `ants login`: register a device of `--name`, writing `<name>.creds` in `~/.config/ants/auth` and pointing the
/// config file's `[cli]` at them and at the hub when it names no credentials. In `colony` (`--colony`), the credentials
/// go to `~/.config/ants/colonies/<colony>` and `[colonies.<colony>]` names them.
pub async fn run(
    args: LoginArgs,
    colony: Option<&str>,
    js_domain: Option<&JsDomain>,
    creds: Option<&Path>,
) -> Result<()> {
    if let Some(operation) = args.operation {
        return decide(&args, operation, creds).await;
    }
    let name = args.name.as_ref().context("--name is required for registration")?;
    let dir = match colony {
        Some(name) => colony_dir(name)?,
        None => auth::default_dir()?,
    };
    let out = dir.join(format!("{}.creds", name));
    let config = defaults::path()?;
    let device_page = device_page(&args.github_url)?;
    let login = Login {
        hub: &args.server,
        name,
        label: args.label.as_deref(),
        store_key: args.store_key,
        out: &out,
        config: &config,
        colony: colony.map(|name| InColony { name, js_domain, activate: args.use_it }),
        device_page: &device_page,
        repeat: LOGIN_REPEAT,
    };
    let stop = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    register_http_key(&login, args.account.as_deref(), args.admin, keystore::os(), stop, args.idempotency_key).await
}

async fn decide(args: &LoginArgs, operation: LoginOperation, creds: Option<&Path>) -> Result<()> {
    use ants_proto::api::{RegistrationDecision, RegistrationDecisionKind, RegistrationPage};
    use hyper::Method;
    let creds = creds.context("provide existing member credentials with --creds or [cli] creds")?;
    let (jwt, key) = creds::load(creds, keystore::os())?;
    let claims = ants_proto::verified_jwt(&jwt)?.0;
    let colony = args.account.as_deref().unwrap_or(&claims.iss);
    let base = format!("/v1/colonies/{colony}/registrations");
    let (method, path, body) = match operation {
        LoginOperation::List => (Method::GET, base, Vec::new()),
        LoginOperation::Approve | LoginOperation::Reject => {
            let id = args.id.as_deref().context("give the registration ID")?;
            let decision = match operation {
                LoginOperation::Approve => match args
                    .grant
                    .context("--grant device, --grant web or --grant admin is required")?
                {
                    GrantArg::Device => {
                        RegistrationDecisionKind::Approve { grant: ants_proto::api::NonAdminGrant::Device }
                    }
                    GrantArg::Web => RegistrationDecisionKind::Approve { grant: ants_proto::api::NonAdminGrant::Web },
                    GrantArg::Admin if args.challenge.is_none() => {
                        RegistrationDecisionKind::RequestAdmin { grant: ants_proto::api::AdminGrant::Admin }
                    }
                    GrantArg::Admin => {
                        let challenge = args.challenge.as_deref().context("--challenge is required")?;
                        let path = args.fresh_creds.as_deref().context("--fresh-creds is required")?;
                        let (credentials, fresh) = creds::load(path, keystore::os())?;
                        let signature = BASE64URL_NOPAD.encode(
                            &fresh
                                .sign(&[b"ants-registration-fresh-v1\n".as_slice(), challenge.as_bytes()].concat())?,
                        );
                        RegistrationDecisionKind::ConfirmAdmin {
                            grant: ants_proto::api::AdminGrant::Admin,
                            challenge: challenge.into(),
                            proof: serde_json::json!({"credentials": credentials, "signature": signature}),
                        }
                    }
                },
                LoginOperation::Reject => {
                    RegistrationDecisionKind::Refuse { reason: args.reason.clone().context("--reason is required")? }
                }
                LoginOperation::List => unreachable!(),
            };
            (
                Method::POST,
                format!("{base}/{id}/decision"),
                serde_json::to_vec(&RegistrationDecision { id: id.into(), decision })?,
            )
        }
    };
    let id = args.idempotency_key.unwrap_or_else(uuid::Uuid::now_v7).to_string();
    let headers =
        crate::http::signed_headers(&method, &path, &body, &jwt, &key, (method == Method::POST).then_some(&id))?;
    let (status, reply) = crate::http::fetch(
        method.clone(),
        &format!("{}{path}", args.server.trim_end_matches('/')),
        &headers,
        (method == Method::POST).then_some(("application/json", body)),
        64 * 1024,
    )
    .await?;
    if !status.is_success() {
        bail!("registration decision failed: {status} {}", String::from_utf8_lossy(&reply));
    }
    if matches!(operation, LoginOperation::List) {
        let page: RegistrationPage = serde_json::from_slice(&reply)?;
        if args.json {
            println!("{}", serde_json::to_string(&page)?);
        } else {
            for entry in page.items {
                println!(
                    "{}\t{}\t{}\t{}\t{:?}\t{}",
                    entry.id,
                    entry.colony,
                    entry.name,
                    entry.fingerprint.as_deref().unwrap_or(&entry.public_key),
                    entry.privilege,
                    entry.github.map_or_else(String::new, |g| format!("GitHub {} ({})", g.login, g.id))
                );
            }
        }
    } else {
        println!("{}", String::from_utf8_lossy(&reply));
    }
    Ok(())
}

#[cfg(test)]
async fn register_http(
    login: &Login<'_>,
    account: Option<&str>,
    admin: bool,
    store: &dyn Store,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    register_http_key(login, account, admin, store, stop, None).await
}

async fn register_http_key(
    login: &Login<'_>,
    account: Option<&str>,
    admin: bool,
    store: &dyn Store,
    stop: impl Future<Output = ()>,
    idempotency: Option<uuid::Uuid>,
) -> Result<()> {
    use ants_proto::api::{NativeRegistration, RegistrationPoll, RegistrationRequest, RegistrationState, Version};
    use hyper::Method;
    auth::check_not_reserved(login.name)?;
    if let Some(label) = login.label {
        devices::check_label(label)?;
    }
    let base = login.hub.trim_end_matches('/');
    let (status, body) = crate::http::fetch(Method::GET, &format!("{base}/v1/version"), &[], None, 64 * 1024).await?;
    if !status.is_success() {
        bail!("ants-server at {base} did not answer version discovery: {status}");
    }
    let version: Version = serde_json::from_slice(&body)?;
    let account =
        account.map(str::to_owned).or(version.colony).context("the service names no colony; give --account A...")?;
    if !account.starts_with('A') {
        bail!("invalid colony account: {account}");
    }
    nkeys::KeyPair::from_public_key(&account).context("invalid colony account")?;
    if let Some(colony) = &login.colony {
        check_account(login, colony, &account)?;
    }
    let path = format!("/v1/colonies/{account}/registrations");
    let key = KeyPair::new_user();
    let xkey = XKey::new();
    let reply_key = XKey::new();
    let mut request = LoginRequest::new(login.name.clone(), key.public_key(), reply_key.public_key());
    request.label = login.label.map(str::to_owned);
    request.xkey = Some(auth::device_key(&xkey)?);
    let native = NativeRegistration { request: request.clone(), admin };
    request.signature = auth::sign(&key, &native.signed())?;
    let native = NativeRegistration { request, admin };
    let body = serde_json::to_vec(&RegistrationRequest::Native(native.clone()))?;
    let idempotency = idempotency.unwrap_or_else(uuid::Uuid::now_v7).to_string();
    let created = create_http(&format!("{base}{path}"), &idempotency, &body).await?;
    eprintln!("registration {}: waiting for an existing member to approve (Ctrl-C stops)", created.id);
    let mut shown = None;
    let mut interval = tokio::time::interval(login.repeat);
    let expiry = tokio::time::sleep((native.request.expires_at - Utc::now()).to_std().unwrap_or_default());
    tokio::pin!(expiry, stop);
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let (status, answer) = crate::http::fetch(Method::GET, &format!("{base}{path}/{}", created.id), &[], None, 64 * 1024).await?;
                if status == hyper::StatusCode::SERVICE_UNAVAILABLE { continue; }
                if !status.is_success() { bail!("registration polling failed: {status} {}", String::from_utf8_lossy(&answer)); }
                let poll: RegistrationPoll = serde_json::from_slice(&answer)?;
                match poll.state {
                    RegistrationState::Pending => continue,
                    RegistrationState::Refused { reason } => bail!("registration refused: {reason}"),
                    RegistrationState::Native { reply } => {
                        let payload = serde_json::to_vec(&reply)?;
                        let Some(answer) = open(&payload, &native.request, &reply_key)? else { continue; };
                        if shown.as_ref() == Some(&answer) { continue; }
                        match &answer {
                            LoginAnswer::Signed { jwt } => {
                                check_signed(jwt, &native.request, &account)?;
                                write(login, jwt, &key, &xkey, store).await?;
                                if let Some(own) = crate::people::devices::Own::from_creds(Some(login.out))?
                                    && let Err(error) = crate::people::devices::publish_http(login.hub, login.out, &own, store).await {
                                    eprintln!("warning: {error:#}");
                                }

                                println!("{}", login.out.display());
                                return use_in_config(login);
                            }
                            LoginAnswer::Refused { reason } => bail!("registration refused: {reason}"),
                            LoginAnswer::Verify { url, user_code, expires_at } => {
                                if !url.eq_ignore_ascii_case(login.device_page) { return Err(not_shown(login.device_page)); }
                                eprintln!("sign in at {url} and enter {user_code} before {expires_at}");
                            }
                            LoginAnswer::Waiting { login, reason } => eprintln!("signed in as {login}: {reason}"),
                        }
                        shown = Some(answer);
                    }
                    RegistrationState::Approved { .. } => bail!("native registration returned a web approval"),
                }
            }
            () = &mut expiry => bail!("registration expired without an answer"),
            () = &mut stop => bail!("stopped before an answer came"),
        }
    }
}

async fn create_http(url: &str, key: &str, body: &[u8]) -> Result<ants_proto::api::RegistrationCreated> {
    use hyper::{Method, StatusCode};
    let mut retry = tokio::time::interval(Duration::from_millis(100));
    let mut last = None;
    for _ in 0..3 {
        retry.tick().await;
        match crate::http::fetch(
            Method::POST,
            url,
            &[("idempotency-key", key.into())],
            Some(("application/json", body.to_vec())),
            64 * 1024,
        )
        .await
        {
            Ok((status, answer)) if status.is_success() => match serde_json::from_slice(&answer) {
                Ok(created) => return Ok(created),
                Err(error) => last = Some(anyhow!("invalid registration response: {error}")),
            },
            Ok((StatusCode::SERVICE_UNAVAILABLE, _))
            | Ok((StatusCode::BAD_GATEWAY, _))
            | Ok((StatusCode::GATEWAY_TIMEOUT, _)) => {
                last = Some(anyhow!("registration service is temporarily unavailable"));
            }
            Ok((status, answer)) => {
                bail!("ants-server refused registration: {status} {}", String::from_utf8_lossy(&answer))
            }
            Err(error) => last = Some(error),
        }
    }
    Err(last.unwrap_or_else(|| anyhow!("registration did not answer")))
}

/// Where the credentials of the colony `name` are kept: `~/.config/ants/colonies/<name>`.
fn colony_dir(name: &str) -> Result<PathBuf> {
    config::colonies::check_name(name)?;
    Ok(auth::default_dir()?.with_file_name("colonies").join(name))
}

/// Refuse a registration in the colony `colony.name` for `account` when the colony's
/// credentials in the config file, or a file at `login.out`, were signed by another bus account: such credentials
/// belong to another colony, and replacing them would leave the name pointing at a colony it never meant.
fn check_account(login: &Login<'_>, colony: &InColony<'_>, account: &str) -> Result<()> {
    let other = |creds: &Path| {
        crate::people::devices::account_of(Some(creds))
            .ok()
            .flatten()
            .filter(|issuer| issuer != account)
            .map(|issuer| (creds.to_owned(), issuer))
    };
    let profiles = config::colonies::Profiles::load(login.config)?;
    let listed = profiles.colonies.get(colony.name).and_then(|listed| other(&listed.creds));
    let Some((creds, issuer)) = listed.or_else(|| other(login.out)) else { return Ok(()) };
    bail!(check_account_message(colony.name, &creds, &issuer, account))
}

/// Why [`check_account`] refuses: the credentials at `creds` of the colony `name` are signed by the bus account
/// `issuer`, not by the selected colony account.
fn check_account_message(name: &str, creds: &Path, issuer: &str, account: &str) -> String {
    format!(
        "the colony {name} holds credentials {} signed by the bus account {issuer}, not by the account {account}: \
         another colony's; nothing was replaced. Take another name for this colony, or \
         `ants colony remove {name}` and remove the credentials file if the colony moved to another account",
        creds.display()
    )
}

/// The device login page of the GitHub at `github_url` ([`registration::device_page`]).
pub fn device_page(github_url: &str) -> Result<String> {
    registration::device_page(github_url).map_err(|e| anyhow!("--github-url {e}"))
}

/// Why a sign-in page other than `page` is not shown. The error never repeats the page sent, nor builds a
/// `--github-url` from it: a hostile hub could otherwise lead the person to its own page.
fn not_shown(page: &str) -> anyhow::Error {
    anyhow!(
        "the signer sent a sign-in page other than the device login page {page}: not shown; with a GitHub Enterprise \
         Server, run `ants login` again with --github-url set to the server's URL as known to the bus"
    )
}

/// The answer `payload` carries for `request`, opened with `reply_key` and the sender's key it names; None for an
/// answer to another request.
fn open(payload: &[u8], request: &LoginRequest, reply_key: &XKey) -> Result<Option<LoginAnswer>> {
    let reply: LoginReply = serde_json::from_slice(payload).context("a malformed answer")?;
    if reply.name != request.name || !reply.answers(&request.public_key) {
        return Ok(None);
    }
    let sender = XKey::from_public_key(&reply.sender).map_err(|e| anyhow!("the sender's key {}: {e}", reply.sender))?;
    let sealed = BASE64URL_NOPAD.decode(reply.sealed.as_bytes()).context("a sealed answer that is not base64url")?;
    let opened = reply_key.open(&sealed, &sender).map_err(|e| anyhow!("an answer that does not open: {e}"))?;
    Ok(Some(serde_json::from_slice(&opened).context("a malformed sealed answer")?))
}

/// Check that `jwt` is a human's, issued by `account` to `request`'s key for its name, binding its encryption key.
fn check_signed(jwt: &str, request: &LoginRequest, account: &str) -> Result<()> {
    let claims = auth::verified(jwt)?;
    if claims.iss != account {
        bail!("a JWT signed by {}, not by the colony account {account}", claims.iss);
    }
    if claims.sub != request.public_key || claims.name != request.name.as_str() {
        bail!("a JWT issued to {} ({}), not to {} ({})", claims.name, claims.sub, request.name, request.public_key);
    }
    let finding = Finding::from_jwt(jwt)?;
    if finding.kind != Kind::Human {
        bail!("a JWT of {}, not of a human", finding.holder());
    }
    if finding.xkey != request.xkey {
        bail!("a JWT that does not bind the device's encryption key");
    }
    Ok(())
}

/// Write the credentials of `jwt` for `key` and `xkey` to `login.out`, replacing any there; with `login.store_key` the
/// seeds go to `store`. Seeds the earlier credentials kept in `store` are deleted.
async fn write(login: &Login<'_>, jwt: &str, key: &KeyPair, xkey: &XKey, store: &dyn Store) -> Result<()> {
    let out = login.out;
    if let Some(dir) = out.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let earlier = std::fs::read_to_string(out).ok();
    if login.store_key {
        keys::write_http_stored(out, jwt, key, xkey, store)?;
    } else {
        auth::replace_creds(out, jwt, key, Some(xkey))?;
    }
    let Some(earlier) = earlier else { return Ok(()) };
    for seed in [creds::seed_of(&earlier), creds::xkey_of(&earlier)] {
        if let Some(Seed::Stored(stored)) = seed
            && let Err(e) = store.delete(stored)
        {
            eprintln!("warning: the earlier seed of {stored} stays in the OS credential store: {e:#}");
        }
    }
    if let Ok(finding) = Finding::from_creds(&earlier) {
        eprintln!(
            "replaced the earlier credentials of {} (key {}) in {}: they stay valid until they expire, or \
             `ants auth revoke --key {} --earlier` on the machine holding the account keys",
            finding.holder(),
            finding.key,
            out.display(),
            finding.key
        );
    }
    Ok(())
}

/// Point the config file's `[cli]` at the new credentials, and at the hub unless it names a server, when it names no
/// credentials ([`config::with_cli_login`]).
fn use_in_config(login: &Login<'_>) -> Result<()> {
    let out = std::path::absolute(login.out)?;
    let path = login.config;
    if let Some(colony) = &login.colony {
        let new = config::colonies::New {
            name: colony.name,
            nats: "",
            creds: &out,
            js_domain: colony.js_domain,
            auth_dir: None,
            config: None,
        };
        let activate = if colony.activate { Activate::Yes } else { Activate::IfUnset };
        config::colonies::add_http(path, &new, login.hub, activate)?;
    } else if let Some(text) = config::with_cli_http_login(path, login.hub, &out)? {
        if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        config::write(path, &text)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::{Arc, Mutex};

    use ants_daemon::secrets::keystore::Memory;
    use tokio::time::timeout;

    use super::*;
    use crate::signing::signer;
    use crate::test_support::Server;
    use crate::test_support::github::fake;

    const WAIT: Duration = Duration::from_secs(20);
    const REPEAT: Duration = Duration::from_millis(200);
    const PAGE: &str = "https://github.example/login/device";

    fn response(value: impl serde::Serialize) -> (u16, Vec<u8>) {
        (200, serde_json::to_vec(&value).unwrap())
    }

    fn signed_poll(request: &LoginRequest, jwt: &str) -> (u16, Vec<u8>) {
        let recipient = XKey::from_public_key(&request.reply_xkey).unwrap();
        let sender = XKey::new();
        let sealed =
            sender.seal(&serde_json::to_vec(&LoginAnswer::Signed { jwt: jwt.into() }).unwrap(), &recipient).unwrap();
        response(ants_proto::api::RegistrationPoll {
            id: "registration".into(),
            state: ants_proto::api::RegistrationState::Native {
                reply: LoginReply {
                    name: request.name.clone(),
                    public_key: request.public_key.clone(),
                    sender: sender.public_key(),
                    sealed: BASE64URL_NOPAD.encode(&sealed),
                },
            },
        })
    }

    /// A fake GitHub where the nth device flow is that of the nth of `users` (id, login), every one a member of acme:
    /// signed in at the second poll, or never for None.
    async fn github(users: &'static [Option<(u64, &'static str)>]) -> String {
        let flows = Arc::new(Mutex::new(0_usize));
        fake(Arc::new(move |what, auth, body| {
            let token = auth.and_then(|a| a.strip_prefix("Bearer tok-")).and_then(|n| n.parse::<usize>().ok());
            let user = token.and_then(|n| users.get(n).copied().flatten());
            match (what, user) {
                ("POST /login/device/code", _) => {
                    let mut flows = flows.lock().unwrap();
                    let n = *flows;
                    *flows += 1;
                    let interval = u8::from(users.get(n).copied().flatten().is_none());
                    (200, format!(r#"{{"device_code":"dc-{n}","user_code":"CODE-{n}","verification_uri":"{PAGE}","expires_in":900,"interval":{interval}}}"#))
                }
                ("POST /login/oauth/access_token", _) => {
                    let n = body.split('&').find_map(|kv| kv.strip_prefix("device_code=dc-")).unwrap();
                    match users.get(n.parse::<usize>().unwrap()).copied().flatten() {
                        Some(_) => (200, format!(r#"{{"access_token":"tok-{n}","token_type":"bearer","scope":"read:org"}}"#)),
                        None => (200, r#"{"error":"authorization_pending"}"#.to_owned()),
                    }
                }
                ("GET /user", Some((id, login))) => (200, format!(r#"{{"id":{id},"login":"{login}"}}"#)),
                ("GET /user/emails", Some(_)) => (200, "[]".to_owned()),
                ("GET /user/memberships/orgs/acme", Some(_)) => (200, r#"{"state":"active"}"#.to_owned()),
                _ => (404, r#"{"message":"Not Found"}"#.to_owned()),
            }
        }))
        .await
    }

    #[test]
    fn only_the_device_page_of_the_github_url_is_shown() {
        assert_eq!(device_page(GITHUB_URL).unwrap(), "https://github.com/login/device");
        assert_eq!(device_page("HTTPS://GHE.Example:8443/").unwrap(), "https://ghe.example:8443/login/device");
        for bad in
            ["http://ghe.example", "ghe.example", "https://", "https://ghe.example/login/device", "https://u@ghe"]
        {
            assert!(device_page(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn cli_registration_never_accepts_client_bootstrap_or_nats_flags() {
        use clap::Parser as _;
        assert!(
            crate::cli::Cli::try_parse_from([
                "ants",
                "login",
                "--server",
                "https://hub.example/ants",
                "--name",
                "alice",
            ])
            .is_ok()
        );
        for words in [
            vec!["list", "--json"],
            vec!["approve", "id", "--grant", "device", "--idempotency-key", "019ba6a3-0d94-7b6e-a4c1-6ad456276519"],
            vec!["reject", "id", "--reason", "not a member"],
        ] {
            let mut argv = vec!["ants", "login", "--server", "https://hub.example/ants"];
            argv.extend(words);
            assert!(crate::cli::Cli::try_parse_from(argv).is_ok());
        }
        for flag in ["--hub", "--bootstrap"] {
            let error = crate::cli::Cli::try_parse_from([
                "ants",
                "login",
                "--server",
                "https://hub.example/ants",
                "--name",
                "alice",
                flag,
                "unused",
            ])
            .err()
            .unwrap();
            assert_eq!(error.kind(), clap::error::ErrorKind::UnknownArgument, "{flag}: {error}");
        }
        assert!(crate::cli::Cli::try_parse_from(["ants", "login", "--name", "alice"]).is_err());
    }

    #[tokio::test]
    async fn a_lost_creation_response_retries_identical_body_and_key() {
        use ants_proto::api::{RegistrationCreated, RegistrationPendingState};
        let calls = Arc::new(Mutex::new(Vec::new()));
        let saved = calls.clone();
        let url = crate::test_support::github::api(Arc::new(move |_, _, headers, body| {
            let mut calls = saved.lock().unwrap();
            calls.push((headers["idempotency-key"].to_str().unwrap().to_owned(), body.to_vec()));
            if calls.len() == 1 {
                return (200, b"lost".to_vec());
            }
            (
                201,
                serde_json::to_vec(&RegistrationCreated {
                    id: "registration".into(),
                    state: RegistrationPendingState::Pending,
                })
                .unwrap(),
            )
        }))
        .await;
        let key = uuid::Uuid::now_v7().to_string();
        let result = create_http(&url, &key, b"the exact original request").await.unwrap();
        assert_eq!(result.id, "registration");
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0], calls[1]);
        assert_eq!(calls[0].0, key);
    }

    #[tokio::test]
    async fn http_login_pairs_without_bootstrap_and_persists_credentials_and_config() {
        use ants_proto::api::{RegistrationCreated, RegistrationPendingState, RegistrationRequest, Version};
        let dir = ants_test_support::scratch_dir("login-http");
        let team = dir.join("auth");
        auth::init(&team).unwrap();
        let account = auth::account_key(&team).unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let requests = received.clone();
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let polling = polls.clone();
        let signing = Arc::new(Mutex::new(team));
        let server = crate::test_support::github::api(Arc::new(move |method, path, headers, body| {
            if path == "/v1/version" {
                assert!(headers.is_empty() || !headers.contains_key("authorization"));
                return response(Version {
                    release: "0".into(),
                    protocol: 1,
                    min_protocol: 1,
                    server: "test".into(),
                    colony: Some(account.clone()),
                });
            }
            let path_prefix = format!("/v1/colonies/{account}/registrations");
            if path == path_prefix && method == "POST" {
                assert!(!headers.contains_key("authorization"));
                let RegistrationRequest::Native(native) = serde_json::from_slice(body).unwrap() else {
                    panic!("not native")
                };
                assert!(!native.admin);
                assert_eq!(native.request.name.as_str(), "alice");
                assert!(
                    auth::check_signature(&native.request.public_key, &native.signed(), &native.request.signature)
                        .is_ok()
                );
                let jwt = auth::Issue::new(
                    &signing.lock().unwrap(),
                    &native.request.name,
                    issued::Kind::Human,
                    ants_proto::Permissions::for_human_device(&native.request.name, false),
                )
                .for_key(&native.request.public_key, native.request.xkey.as_ref())
                .unwrap()
                .0;
                requests.lock().unwrap().push((native.request, jwt));
                return response(RegistrationCreated {
                    id: "registration".into(),
                    state: RegistrationPendingState::Pending,
                });
            }
            if path == format!("{path_prefix}/registration") {
                assert!(!headers.contains_key("authorization"));
                if polling.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 2 {
                    return (503, br#"{"code":"unavailable"}"#.to_vec());
                }
                let requests = requests.lock().unwrap();
                let (request, jwt) = &requests[0];
                return signed_poll(request, jwt);
            }
            assert_eq!(method, "PUT");
            assert!(path.contains("/device-keys/alice/"));
            assert!(headers.contains_key("x-ants-signature"));
            let entry: ants_proto::api::DeviceEntry = serde_json::from_slice(body).unwrap();
            assert_eq!(entry.jwt, requests.lock().unwrap()[0].1);
            response(entry)
        }))
        .await;
        let name = "alice".parse().unwrap();
        let (out, config, bootstrap) = (dir.join("alice.creds"), dir.join("config.toml"), dir.join("missing.creds"));
        let login = Login {
            hub: &server,
            name: &name,
            label: Some("laptop"),
            store_key: true,
            out: &out,
            config: &config,
            colony: None,
            device_page: PAGE,
            repeat: REPEAT,
        };
        let store = Memory::default();
        timeout(WAIT, register_http(&login, None, false, &store, pending())).await.unwrap().unwrap();
        assert!(!bootstrap.exists());
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert_eq!(received.lock().unwrap().len(), 1);
        let (jwt, key) = creds::load(&out, &store).unwrap();
        assert_eq!(jwt, received.lock().unwrap()[0].1);
        assert_eq!(key.public_key(), received.lock().unwrap()[0].0.public_key);
        let defaults = config::CliDefaults::load_in(&config, None).unwrap();
        assert_eq!(defaults.server.as_deref(), Some(server.as_str()));
        assert_eq!(defaults.creds.as_deref(), Some(out.as_path()));
        assert!(defaults.nats.is_none());
    }

    #[tokio::test]
    async fn http_login_refusals_expiry_and_missing_colony_leave_no_credentials() {
        use ants_proto::api::{RegistrationCreated, RegistrationPendingState, RegistrationState, Version};
        let dir = ants_test_support::scratch_dir("login-http-refusal");
        let account = KeyPair::new_account().public_key();
        let account_for_server = account.clone();
        let phase = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let response_phase = phase.clone();
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let polling = polls.clone();
        let server = crate::test_support::github::api(Arc::new(move |method, path, _, _| {
            if path == "/v1/version" {
                return response(Version {
                    release: "0".into(),
                    protocol: 1,
                    min_protocol: 1,
                    server: "test".into(),
                    colony: Some(account_for_server.clone()),
                });
            }
            if method == "POST" {
                return response(RegistrationCreated {
                    id: "registration".into(),
                    state: RegistrationPendingState::Pending,
                });
            }
            match response_phase.load(std::sync::atomic::Ordering::SeqCst) {
                0 => response(ants_proto::api::RegistrationPoll {
                    id: "registration".into(),
                    state: RegistrationState::Refused { reason: "not now".into() },
                }),
                1 => (410, br#"{"code":"gone"}"#.to_vec()),
                3 if polling.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 => {
                    (503, br#"{"code":"unavailable"}"#.to_vec())
                }
                3 => (410, br#"{"code":"gone"}"#.to_vec()),
                _ => response(ants_proto::api::RegistrationPoll {
                    id: "registration".into(),
                    state: RegistrationState::Pending,
                }),
            }
        }))
        .await;
        let name = "alice".parse().unwrap();
        let (out, config, bootstrap) = (dir.join("alice.creds"), dir.join("config.toml"), dir.join("missing.creds"));
        let login = Login {
            hub: &server,
            name: &name,
            label: None,
            store_key: false,
            out: &out,
            config: &config,
            colony: None,
            device_page: PAGE,
            repeat: REPEAT,
        };
        let store = Memory::default();
        let invalid = KeyPair::new_user().public_key();
        let error = register_http(&login, Some(&invalid), false, &store, pending()).await.unwrap_err();
        assert!(error.to_string().contains("invalid colony account"), "{error:#}");
        let error = register_http(&login, Some(&account), false, &store, pending()).await.unwrap_err();
        assert!(error.to_string().contains("not now"), "{error:#}");
        assert!(!out.exists() && !config.exists() && !bootstrap.exists());
        phase.store(1, std::sync::atomic::Ordering::SeqCst);
        let error = register_http(&login, Some(&account), false, &store, pending()).await.unwrap_err();
        assert!(error.to_string().contains("410"), "{error:#}");
        phase.store(3, std::sync::atomic::Ordering::SeqCst);
        let error = register_http(&login, Some(&account), false, &store, pending()).await.unwrap_err();
        assert!(error.to_string().contains("410"), "{error:#}");
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 2);
        phase.store(2, std::sync::atomic::Ordering::SeqCst);
        let expired = tokio::time::sleep(Duration::from_millis(20));
        let error = register_http(&login, Some(&account), false, &store, expired).await.unwrap_err();
        assert!(error.to_string().contains("stopped"), "{error:#}");
        assert!(!out.exists() && !config.exists());
    }

    /// A colony's credentials are never replaced by another bus account's credentials, and a registration in
    /// a colony is written to the config file's `[colonies]`, the default colony only where `[cli]` names none.
    #[test]
    fn a_colony_keeps_to_the_account_of_its_credentials() {
        let dir = ants_test_support::scratch_dir("login-colony");
        let (work, other) = (dir.join("work"), dir.join("other"));
        let (mine, theirs) = (dir.join("mine.creds"), dir.join("theirs.creds"));
        for (keys, out) in [(&work, &mine), (&other, &theirs)] {
            auth::init(keys).unwrap();
            let name = "alice".parse().unwrap();
            auth::Issue::new(keys, &name, issued::Kind::Human, ants_proto::Permissions::for_human_device(&name, false))
                .into_file(out)
                .unwrap();
        }
        let (mine_account, their_account) = (auth::account_key(&work).unwrap(), auth::account_key(&other).unwrap());
        assert_ne!(mine_account, their_account);
        let config = dir.join("config.toml");
        let out = dir.join("colonies/work/alice.creds");
        let alice: UserId = "alice".parse().unwrap();
        let login = |colony: Option<InColony<'static>>| Login {
            hub: "https://hub.work.example/ants",
            name: &alice,
            label: None,
            store_key: false,
            out: &out,
            config: &config,
            colony,
            device_page: PAGE,
            repeat: REPEAT,
        };
        let work_colony = InColony { name: "work", js_domain: None, activate: false };
        let (first, again) = (login(Some(work_colony)), login(Some(work_colony)));

        check_account(&first, &work_colony, &mine_account).unwrap();
        use_in_config(&first).unwrap();
        let profiles = config::colonies::Profiles::load(&config).unwrap();
        assert_eq!(profiles.default.as_deref(), Some("work"), "the first colony is the default");
        assert_eq!(profiles.colonies["work"].server.as_deref(), Some("https://hub.work.example/ants"));
        assert_eq!(profiles.colonies["work"].creds, std::path::absolute(&out).unwrap());

        std::fs::write(
            &config,
            format!("[colonies.work]\nserver = \"https://h\"\ncreds = {:?}\n", theirs.display().to_string()),
        )
        .unwrap();
        check_account(&again, &work_colony, &their_account).unwrap();
        let err = check_account(&again, &work_colony, &mine_account).unwrap_err().to_string();
        let expected = check_account_message("work", &theirs, &their_account, &mine_account);
        assert_eq!(err, expected);
        assert!(!err.contains("  "), "no runs of spaces: {err}");
        assert!(err.contains(&format!("not by the account {mine_account}")));

        std::fs::remove_file(&config).unwrap();
        std::fs::create_dir_all(out.parent().unwrap()).unwrap();
        std::fs::copy(&theirs, &out).unwrap();
        let err = check_account(&again, &work_colony, &mine_account).unwrap_err().to_string();
        assert!(err.contains(&out.display().to_string()), "a file of another account's is not replaced: {err}");

        std::fs::write(&config, "[cli]\ncreds = \"legacy.creds\"\n").unwrap();
        use_in_config(&again).unwrap();
        let profiles = config::colonies::Profiles::load(&config).unwrap();
        assert_eq!(profiles.default, None, "[cli] names credentials");
        assert!(profiles.colonies.contains_key("work"));
        use_in_config(&login(Some(InColony { activate: true, ..work_colony }))).unwrap();
        assert_eq!(config::colonies::Profiles::load(&config).unwrap().default.as_deref(), Some("work"), "--use");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn no_device_registers_under_a_reserved_name() {
        let dir = ants_test_support::scratch_dir("login-reserved");
        let (bootstrap, config) = (dir.join("bootstrap.creds"), dir.join("config.toml"));
        let name: UserId = "bootstrap".parse().unwrap();
        let login = Login {
            hub: "http://127.0.0.1:1",
            name: &name,
            label: None,
            store_key: false,
            out: &bootstrap,
            config: &config,
            colony: None,
            device_page: PAGE,
            repeat: REPEAT,
        };
        let err = register_http(&login, None, false, &Memory::default(), pending()).await.unwrap_err().to_string();
        assert!(err.contains("reserved for the public bootstrap credentials"), "{err}");
        let _ = std::fs::remove_dir_all(dir);
    }

    async fn registration_http(server: &Server, team: &Path, account: &str) -> (String, tokio::task::JoinHandle<()>) {
        let key = KeyPair::new_user();
        let jwt = auth::sign_server(team, None, &key.public_key()).unwrap();
        let creds = server.dir().join("http.creds");
        auth::write_creds(&creds, &jwt, &key).unwrap();
        let config = format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{account}\"\nstate_dir = {:?}\nnats = {:?}\ncreds = {:?}\n",
            server.dir().join("http-state").display().to_string(),
            server.url,
            creds.display().to_string()
        );
        let service = ants_server::Service::new(ants_server::Config::parse(&config).unwrap()).unwrap();
        let listener = service.bind().await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { service.accept(listener).await.unwrap() });
        (url, task)
    }

    async fn registration_ready(http: &str, account: &str) {
        let mut wait = tokio::time::interval(REPEAT);
        timeout(WAIT, async {
            loop {
                wait.tick().await;
                let (status, _) = crate::http::fetch(
                    hyper::Method::GET,
                    &format!("{http}/v1/colonies/{account}/registrations/ready"),
                    &[],
                    None,
                    1024,
                )
                .await
                .unwrap();
                if status == hyper::StatusCode::NOT_FOUND {
                    break;
                }
            }
        })
        .await
        .unwrap();
    }

    fn check_registration_key(jwt: &str, key: &KeyPair, finding: &Finding, account: &str) {
        let mut forged = LoginRequest::new("alice".parse().unwrap(), KeyPair::new_user().public_key(), "X");
        assert!(check_signed(jwt, &forged, account).unwrap_err().to_string().contains("not to alice"));
        forged.public_key = key.public_key();
        assert!(check_signed(jwt, &forged, "AOTHER").unwrap_err().to_string().contains("not by the colony account"));
        assert!(check_signed(jwt, &forged, account).unwrap_err().to_string().contains("encryption key"));
        forged.xkey = finding.xkey.clone();
        check_signed(jwt, &forged, account).unwrap();
    }

    fn check_stored_registration(path: &Path, store: &Memory) {
        let text = std::fs::read_to_string(path).unwrap();
        let Some(Seed::Stored(stored)) = creds::seed_of(&text) else { panic!("no stored seed: {text}") };
        assert!(store.get(stored).unwrap().is_some(), "the seed is in the store");
        let Some(Seed::Stored(stored)) = creds::xkey_of(&text) else { panic!("no stored xkey: {text}") };
        assert!(store.get(stored).unwrap().is_some(), "the encryption key seed is in the store");
        let xkey = creds::load_xkey(path, store).unwrap().unwrap();
        assert_eq!(Finding::from_creds(&text).unwrap().xkey, Some(auth::device_key(&xkey).unwrap()));
    }

    #[tokio::test]
    async fn outside_policy_is_listed_and_decided_through_the_member_cli() {
        use clap::Parser as _;
        let Some(server) = Server::start() else { return };
        let team = server.dir().join("auth");
        let github = github(&[Some((42, "octocat"))]).await;
        let config = server.dir().join("signer.toml");
        std::fs::write(&config, format!("[registration]\nclient_id = \"Iv1.test\"\norgs = [\"outside\"]\ngithub_url = \"{github}\"\napi_url = \"{github}\"\n")).unwrap();
        let account = auth::account_key(&team).unwrap();
        let (http, service) = registration_http(&server, &team, &account).await;
        let (serving_url, serving_team, serving_config) = (server.url.clone(), team.clone(), config.clone());
        let serving = tokio::spawn(async move {
            let options = signer::Options {
                config: &serving_config,
                approval_timeout: WAIT,
                reconnect: WAIT * 3,
                tick: REPEAT,
                metrics: None,
            };
            Box::pin(signer::serve(&serving_url, &serving_team, None, &options, |_, _| {}, pending())).await.unwrap();
        });
        registration_ready(&http, &account).await;
        let member = KeyPair::new_user();
        let name = "alice".parse().unwrap();
        let (jwt, _) = auth::Issue::new(
            &team,
            &name,
            issued::Kind::Human,
            ants_proto::Permissions::for_human_device(&name, false),
        )
        .for_key(&member.public_key(), None)
        .unwrap();
        let creds = server.dir().join("alice.creds");
        auth::write_creds(&creds, &jwt, &member).unwrap();
        let bob = "bob".parse().unwrap();
        let out = server.dir().join("bob.creds");
        let config = server.dir().join("cli.toml");
        let (registration_http, registration_account) = (http.clone(), account.clone());
        let registration = tokio::spawn(async move {
            let login = Login {
                hub: &registration_http,
                name: &bob,
                label: Some("laptop"),
                store_key: false,
                out: &out,
                config: &config,
                colony: None,
                device_page: PAGE,
                repeat: REPEAT,
            };
            register_http(&login, Some(&registration_account), false, &Memory::default(), pending()).await.unwrap();
        });
        let parse = |words: Vec<&str>| {
            let mut argv = vec!["ants", "login", "--server", &http];
            argv.extend(words);
            let crate::cli::Command::Login(args) = crate::cli::Cli::try_parse_from(argv).unwrap().command.unwrap()
            else {
                panic!("not login");
            };
            args
        };
        let list = parse(vec!["list", "--json"]);
        let pending = timeout(WAIT, async {
            let mut wait = tokio::time::interval(REPEAT);
            loop {
                wait.tick().await;
                let path = format!("/v1/colonies/{account}/registrations");
                let headers =
                    crate::http::signed_headers(&hyper::Method::GET, &path, &[], &jwt, &member, None).unwrap();
                let (status, body) =
                    crate::http::fetch(hyper::Method::GET, &format!("{http}{path}"), &headers, None, 64 * 1024)
                        .await
                        .unwrap();
                assert!(status.is_success());
                let page: ants_proto::api::RegistrationPage = serde_json::from_slice(&body).unwrap();
                if let Some(entry) = page.items.into_iter().find(|e| e.github.is_some()) {
                    break entry;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(pending.github.unwrap().login, "octocat");
        decide(&list, LoginOperation::List, Some(&creds)).await.unwrap();
        let approve = parse(vec!["approve", &pending.id, "--grant", "device"]);
        decide(&approve, LoginOperation::Approve, Some(&creds)).await.unwrap();
        timeout(WAIT, registration).await.unwrap().unwrap();
        let issued = issued::issued(&team).unwrap();
        let bob = issued.iter().find(|i| i.name == "bob").unwrap();
        assert_eq!(bob.github.as_ref().unwrap().id, 42);
        assert!(matches!(&bob.grant, Some(ants_daemon::config::registration::Grant::Approval(by)) if by == "alice"));
        serving.abort();
        service.abort();
    }

    #[tokio::test]
    async fn a_device_registers_with_the_signer_and_keeps_no_key_when_refused() {
        let Some(server) = Server::start() else { return };
        let team = server.dir().join("auth");
        let url = github(&[Some((1, "octocat")), Some((1, "octocat")), Some((1, "octocat")), None, None]).await;
        let signer_config = server.dir().join("signer.toml");
        std::fs::write(
            &signer_config,
            format!("[registration]\nclient_id = \"Iv1.test\"\norgs = [\"acme\"]\ngithub_url = \"{url}\"\napi_url = \"{url}\"\n"),
        )
        .unwrap();
        let account = auth::account_key(&team).unwrap();
        let (http, http_task) = registration_http(&server, &team, &account).await;
        let device = server.dir().join("device");
        let config = device.join("config.toml");
        let store = Memory::default();
        let alice: UserId = "alice".parse().unwrap();
        let bob: UserId = "bob".parse().unwrap();
        let (alice_out, again_out, bob_out) =
            (device.join("alice.creds"), device.join("alice-2.creds"), device.join("bob.creds"));
        let first = Login {
            hub: &http,
            name: &alice,
            label: Some("laptop"),
            store_key: false,
            out: &alice_out,
            config: &config,
            colony: None,
            device_page: PAGE,
            repeat: REPEAT,
        };

        let options = signer::Options {
            config: &signer_config,
            approval_timeout: WAIT,
            reconnect: WAIT * 3,
            tick: REPEAT,
            metrics: None,
        };
        let serving = Box::pin(signer::serve(&server.url, &team, None, &options, |_, _| {}, pending()));
        let asking = Box::pin(async {
            registration_ready(&http, &account).await;
            register_http(&first, Some(&account), false, &store, pending()).await.unwrap();
            let text = std::fs::read_to_string(first.out).unwrap();
            let finding = Finding::from_creds(&text).unwrap();
            assert_eq!((&finding.kind, finding.name.as_str()), (&Kind::Human, "alice"));
            let (jwt, key) = auth::read_creds(first.out).unwrap();
            assert_eq!(auth::verified(&jwt).unwrap().iss, account);
            assert_eq!(finding.key, key.public_key());
            let xkey = creds::load_xkey(first.out, &store).unwrap().expect("an encryption key seed in the file");
            assert_eq!(finding.xkey, Some(auth::device_key(&xkey).unwrap()), "the JWT binds the encryption key");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                assert_eq!(std::fs::metadata(first.out).unwrap().permissions().mode() & 0o777, 0o600);
            }
            let cli = config::CliDefaults::load(&config).unwrap();
            assert_eq!((cli.server.as_deref(), cli.creds.as_deref()), (Some(http.as_str()), Some(first.out)));
            let client = async_nats::ConnectOptions::with_credentials_file(first.out).await.unwrap();
            client.connect(&server.url).await.expect("the credentials authenticate at the hub");

            check_registration_key(&jwt, &key, &finding, &account);

            let again = Login { store_key: true, out: &again_out, ..first };
            register_http(&again, Some(&account), false, &store, pending()).await.unwrap();
            check_stored_registration(again.out, &store);
            assert_eq!(config::CliDefaults::load(&config).unwrap().creds.as_deref(), Some(first.out), "the CLI's stay");
            let devices = issued::issued(&team).unwrap().into_iter().filter(|i| i.name == "alice").count();
            assert_eq!(devices, 2, "a second device of alice");

            let refused = Login { name: &bob, out: &bob_out, ..first };
            let err =
                format!("{:#}", register_http(&refused, Some(&account), false, &store, pending()).await.unwrap_err());
            assert!(err.contains("refused") && err.contains("octocat is bound to alice"), "{err}");
            assert!(!refused.out.exists());

            let phished = Login { device_page: &device_page(GITHUB_URL).unwrap(), ..refused };
            let err =
                format!("{:#}", register_http(&phished, Some(&account), false, &store, pending()).await.unwrap_err());
            assert!(err.contains("not shown") && !err.contains("github.example"), "{err}");
            assert!(!phished.out.exists());

            let stopped = &refused;
            // A real wait: the request is sent and repeated, and the stop must come while no answer does.
            let err = register_http(stopped, Some(&account), false, &store, tokio::time::sleep(REPEAT * 5))
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("stopped"), "{err}");
            assert!(!stopped.out.exists());
            assert_eq!(std::fs::read_dir(&device).unwrap().count(), 3, "alice's two files and the config");
        });
        timeout(WAIT * 4, async {
            tokio::select! {
                r = serving => panic!("the signer stopped: {r:?}"),
                () = asking => {}
            }
        })
        .await
        .unwrap();
        http_task.abort();
    }
}
