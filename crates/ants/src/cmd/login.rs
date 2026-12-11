//! `ants login`: a human registers a device with a GitHub sign-in, asking `ants signer` on the hub with the team's
//! public bootstrap credentials ([`LoginRequest`]). The device's NKey and encryption key are generated here and their
//! seeds never leave the machine: they stay in memory while the request waits, and are written, to the `.creds` file
//! or the OS credential store, only once the signed user JWT binding both arrives, so a refusal, an expiry or Ctrl-C
//! leaves neither key nor file.
//!
//! The signer seals each answer to the request's one-off X25519 key ([`LoginReply`]): anyone holding the bootstrap
//! credentials hears it, and only this machine opens it. A sign-in page is shown only when it is the device login page
//! of the GitHub named by `--github-url`, and a JWT is taken only when the account of the bootstrap credentials issued
//! it to the device's key, for a human of the name asked for.
//!
//! With `--colony NAME` the device belongs to one of several colonies: its credentials go to
//! `~/.config/ants/colonies/NAME/` so that humans of the same name in two colonies never overwrite each other, the
//! config file's `[colonies.NAME]` names them, and credentials of another bus account than the bootstrap
//! credentials' are never replaced ([`check_account`]).

use ants_client::device::registration;
use ants_daemon::bus::relayed;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_daemon::config::colonies::Activate;
use ants_daemon::secrets::creds::{self, Finding, Kind, Seed};
use ants_daemon::secrets::keystore::{self, Store};
use ants_daemon::{bus, config};
use ants_proto::{BOOTSTRAP_USER, JsDomain, LOGIN_REPEAT, LoginAnswer, LoginReply, LoginRequest, UserId, subject};
use anyhow::{Context as _, Result, anyhow, bail};
use chrono::Utc;
use data_encoding::BASE64URL_NOPAD;
use futures::StreamExt as _;
use nkeys::{KeyPair, XKey};

use crate::credentials::devices;
#[cfg(test)]
use crate::credentials::issued;
use crate::credentials::keys::{self, Proven};
use crate::{auth, defaults};

/// The GitHub whose device login page `ants login` shows by default.
pub use registration::GITHUB_URL;

#[derive(clap::Args, Debug)]
pub struct LoginArgs {
    /// The hub's NATS server, where `ants signer` answers registrations (nats://, tls://, ws:// or wss://):
    /// registration never goes through a leaf node.
    #[arg(long, value_name = "URL")]
    pub hub: String,
    /// The human name to register the device for. A name already registered with the same GitHub user gets one more
    /// device; a name bound to another GitHub user is refused.
    #[arg(long)]
    pub name: UserId,
    /// A label for the device, such as "Quang's laptop", shown by `ants auth devices`.
    #[arg(long)]
    pub label: Option<String>,
    /// Keep the seeds in the OS credential store (macOS keychain, Linux Secret Service, Windows Credential Manager),
    /// never in a file: the credentials file names the stored keys, written once they read back and authenticate at
    /// the hub.
    #[arg(long)]
    pub store_key: bool,
    /// The bus's public bootstrap credentials, from `ants auth bootstrap` (default:
    /// ~/.config/ants/auth/bootstrap.creds).
    #[arg(long, value_name = "FILE")]
    pub bootstrap: Option<PathBuf>,
    /// The GitHub trusted to sign in at (https://HOST): a sign-in page is shown only when it is this GitHub's device
    /// login page, <URL>/login/device. Give a GitHub Enterprise Server's URL when the hub's `[registration]` names one.
    #[arg(long, value_name = "URL", default_value = GITHUB_URL)]
    pub github_url: String,
    /// With `--colony`: also make the colony the default one, which is done anyway where `[cli]` names neither a colony
    /// nor credentials yet.
    #[arg(long = "use")]
    pub use_it: bool,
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
    pub bootstrap: &'a Path,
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
pub async fn run(args: LoginArgs, colony: Option<&str>, js_domain: Option<&JsDomain>) -> Result<()> {
    let dir = match colony {
        Some(name) => colony_dir(name)?,
        None => auth::default_dir()?,
    };
    let bootstrap = args.bootstrap.unwrap_or_else(|| dir.join("bootstrap.creds"));
    let out = dir.join(format!("{}.creds", args.name));
    let config = defaults::path()?;
    let device_page = device_page(&args.github_url)?;
    let login = Login {
        hub: &args.hub,
        name: &args.name,
        label: args.label.as_deref(),
        store_key: args.store_key,
        bootstrap: &bootstrap,
        out: &out,
        config: &config,
        colony: colony.map(|name| InColony { name, js_domain, activate: args.use_it }),
        device_page: &device_page,
        repeat: LOGIN_REPEAT,
    };
    let stop = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    register(&login, keystore::os(), stop).await
}

/// Where the credentials of the colony `name` are kept: `~/.config/ants/colonies/<name>`.
fn colony_dir(name: &str) -> Result<PathBuf> {
    config::colonies::check_name(name)?;
    Ok(auth::default_dir()?.with_file_name("colonies").join(name))
}

/// Refuse a registration in the colony `colony.name` with the bootstrap credentials of `account` when the colony's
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
/// `issuer`, not by `account` of the bootstrap credentials.
fn check_account_message(name: &str, creds: &Path, issuer: &str, account: &str) -> String {
    format!(
        "the colony {name} holds credentials {} signed by the bus account {issuer}, not by the account {account} of \
         the bootstrap credentials: another colony's; nothing was replaced. Take another name for this colony, or \
         `ants colony remove {name}` and remove the credentials file if the colony moved to another account",
        creds.display()
    )
}

/// Register a device of `login.name`: ask until the signer answers with its credentials, a refusal, the request
/// expires or `stop` completes; then write the credentials, their seed in `store` with `login.store_key`, and set the
/// config file's `[cli]`.
pub async fn register(login: &Login<'_>, store: &dyn Store, stop: impl Future<Output = ()>) -> Result<()> {
    auth::check_not_reserved(login.name)?;
    if let Some(label) = login.label {
        devices::check_label(label)?;
    }
    bus::check_url(login.hub)?;
    let account = bootstrap_account(login.bootstrap)?;
    if let Some(colony) = &login.colony {
        check_account(login, colony, &account)?;
    }
    let key = KeyPair::new_user();
    let xkey = XKey::new();
    let reply_key = XKey::new();
    let mut request = LoginRequest::new(login.name.clone(), key.public_key(), reply_key.public_key());
    request.label = login.label.map(str::to_owned);
    request.xkey = Some(auth::device_key(&xkey)?);
    request.signature = auth::sign(&key, &request.signed())?;
    let bootstrap_user: UserId = BOOTSTRAP_USER.parse()?;
    let (client, _) =
        bus::connect_with(login.hub, Some(login.bootstrap), store, None, &bootstrap_user, "ants-login").await?;
    eprintln!(
        "asking ants signer at {} to register a device of {} (key {}); waiting (Ctrl-C stops)",
        login.hub,
        login.name,
        key.public_key()
    );
    let jwt = ask(&client, &request, &reply_key, &account, login, stop).await?;
    drop(client);
    write(login, &jwt, &key, &xkey, store).await?;
    let finding = Finding::from_jwt(&jwt)?;
    println!("{}", login.out.display());
    if let Some(device) = &finding.device {
        eprintln!("device {device} of {}", login.name);
    }
    use_in_config(login)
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

/// The account of the bootstrap credentials at `path`: the issuer of the JWTs `ants login` takes.
pub(crate) fn bootstrap_account(path: &Path) -> Result<String> {
    let get = || {
        format!(
            "reading the bootstrap credentials {}: get the bus's bootstrap.creds (`ants auth bootstrap` on the \
             machine holding the account keys) and give --bootstrap FILE",
            path.display()
        )
    };
    let (jwt, _) = auth::read_creds(path).with_context(get)?;
    let finding = Finding::from_jwt(&jwt).with_context(get)?;
    if finding.kind != Kind::Bootstrap {
        bail!("{} are the credentials of {}, not the bus's bootstrap credentials", path.display(), finding.holder());
    }
    Ok(auth::verified(&jwt).with_context(get)?.iss)
}

/// Repeat `request` every `login.repeat` until an answer opened with `reply_key` settles it, showing what it waits
/// for; fail at a refusal, a sign-in page other than `login.device_page`, the request's expiry or `stop`. Returns the
/// user JWT of the answer, checked to be `account`'s for the request's key ([`check_signed`]).
async fn ask(
    client: &async_nats::Client,
    request: &LoginRequest,
    reply_key: &XKey,
    account: &str,
    login: &Login<'_>,
    stop: impl Future<Output = ()>,
) -> Result<String> {
    let mut replies = relayed::subscribe(client, subject::login_reply(&request.name)).await?;
    let payload = serde_json::to_vec(&request)?;
    let left = (request.expires_at - Utc::now()).to_std().unwrap_or_default();
    let expiry = tokio::time::sleep(left);
    let mut repeats = tokio::time::interval(login.repeat);
    let mut shown: Option<LoginAnswer> = None;
    tokio::pin!(expiry, stop);
    loop {
        tokio::select! {
            _ = repeats.tick() => {
                client.publish(request.subject(), payload.clone().into()).await?;
                client.flush().await?;
            }
            msg = replies.next() => {
                let msg = msg.context("the NATS connection closed")?;
                let answer = match open(&msg.payload, request, reply_key) {
                    Ok(Some(answer)) => answer,
                    Ok(None) => continue,
                    Err(e) => {
                        tracing::warn!("ignoring a registration answer: {e:#}");
                        continue;
                    }
                };
                let line = match &answer {
                    LoginAnswer::Signed { jwt } => match check_signed(jwt, request, account) {
                        Ok(()) => return Ok(jwt.clone()),
                        Err(e) => {
                            tracing::warn!("ignoring a registration answer: {e:#}");
                            continue;
                        }
                    },
                    LoginAnswer::Refused { reason } => bail!("the registration of {} was refused: {reason}", request.name),
                    LoginAnswer::Verify { url, .. } if !url.eq_ignore_ascii_case(login.device_page) => {
                        return Err(not_shown(login.device_page));
                    }
                    _ if shown.as_ref() == Some(&answer) => continue,
                    LoginAnswer::Verify { user_code, expires_at, .. } => {
                        let until = expires_at.with_timezone(&chrono::Local).format("%H:%M");
                        let page = login.device_page;
                        format!("sign in to GitHub at {page} and enter the code {user_code} (before {until})")
                    }
                    LoginAnswer::Waiting { login, reason } => {
                        format!("signed in to GitHub as {login}: {reason}; waiting for a human of the bus to approve")
                    }
                };
                eprintln!("{line}");
                shown = Some(answer);
            }
            () = &mut expiry => bail!("the registration request of {} expired without an answer", request.name),
            () = &mut stop => bail!("stopped before an answer came"),
        }
    }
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
        bail!("a JWT signed by {}, not by the account {account} of the bootstrap credentials", claims.iss);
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
/// seeds go to `store`, proven at the hub. Seeds the earlier credentials kept in `store` are deleted.
async fn write(login: &Login<'_>, jwt: &str, key: &KeyPair, xkey: &XKey, store: &dyn Store) -> Result<()> {
    let out = login.out;
    if let Some(dir) = out.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }
    let earlier = std::fs::read_to_string(out).ok();
    if login.store_key {
        if keys::write_new_stored(out, jwt, key, Some(xkey), store, login.hub).await? == Proven::Unreached {
            eprintln!(
                "warning: the hub did not answer at {}, so the stored key {} has not authenticated yet",
                login.hub,
                key.public_key()
            );
        }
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
            nats: login.hub,
            creds: &out,
            js_domain: colony.js_domain,
            auth_dir: None,
            config: None,
        };
        let activate = if colony.activate { Activate::Yes } else { Activate::IfUnset };
        let added = config::colonies::add(path, &new, true, activate)?;
        let verb = if added.updated { "updated" } else { "added" };
        let act = if added.active {
            format!("ants commands now act as {} in it", login.name)
        } else {
            format!("`ants colony use {}` makes it the default", colony.name)
        };
        eprintln!("{verb} [colonies.{}] in {}: {act}", colony.name, path.display());
        return Ok(());
    }
    match config::with_cli_login(path, login.hub, &out)? {
        Some((text, nats)) => {
            if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
                std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
            }
            config::write(path, &text)?;
            let what = if nats { "creds and nats" } else { "creds" };
            eprintln!("set {what} of [cli] in {}: ants commands now act as {}", path.display(), login.name);
        }
        None => eprintln!(
            "[cli] in {} names other credentials, which stay the CLI's: use these with `ants --creds {} --nats {}`",
            path.display(),
            out.display(),
            login.hub
        ),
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

    /// A colony's credentials are never replaced by those of another bus account's bootstrap, and a registration in
    /// a colony is written to the config file's `[colonies]`, the default colony only where `[cli]` names none.
    #[test]
    fn a_colony_keeps_to_the_account_of_its_credentials() {
        let dir = ants_test_support::scratch_dir("login-colony");
        let (work, other) = (dir.join("work"), dir.join("other"));
        let (mine, theirs) = (dir.join("mine.creds"), dir.join("theirs.creds"));
        for (keys, bootstrap) in [(&work, &mine), (&other, &theirs)] {
            auth::init(keys).unwrap();
            auth::issue_bootstrap(keys, Duration::ZERO, bootstrap).unwrap();
        }
        let (mine_account, their_account) = (bootstrap_account(&mine).unwrap(), bootstrap_account(&theirs).unwrap());
        assert_ne!(mine_account, their_account);
        let config = dir.join("config.toml");
        let out = dir.join("colonies/work/alice.creds");
        let alice: UserId = "alice".parse().unwrap();
        let login = |colony: Option<InColony<'static>>| Login {
            hub: "wss://hub.work.example/nats",
            name: &alice,
            label: None,
            store_key: false,
            bootstrap: &mine,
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
        assert_eq!(profiles.colonies["work"].nats, "wss://hub.work.example/nats");
        assert_eq!(profiles.colonies["work"].creds, std::path::absolute(&out).unwrap());

        std::fs::write(
            &config,
            format!("[colonies.work]\nnats = \"nats://h\"\ncreds = {:?}\n", theirs.display().to_string()),
        )
        .unwrap();
        check_account(&again, &work_colony, &their_account).unwrap();
        let err = check_account(&again, &work_colony, &mine_account).unwrap_err().to_string();
        let expected = check_account_message("work", &theirs, &their_account, &mine_account);
        assert_eq!(err, expected);
        assert!(!err.contains("  "), "no runs of spaces: {err}");
        assert!(
            err.contains(&format!("not by the account {mine_account} of the bootstrap credentials: another colony's"))
        );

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
        let name: UserId = BOOTSTRAP_USER.parse().unwrap();
        let login = Login {
            hub: "nats://127.0.0.1:1",
            name: &name,
            label: None,
            store_key: false,
            bootstrap: &bootstrap,
            out: &bootstrap,
            config: &config,
            colony: None,
            device_page: PAGE,
            repeat: REPEAT,
        };
        let err = register(&login, &Memory::default(), pending()).await.unwrap_err().to_string();
        assert!(err.contains("reserved for the public bootstrap credentials"), "{err}");
        let _ = std::fs::remove_dir_all(dir);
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
        let bootstrap = server.dir().join("bootstrap.creds");
        auth::issue_bootstrap(&team, Duration::ZERO, &bootstrap).unwrap();
        let account = auth::account_key(&team).unwrap();
        let device = server.dir().join("device");
        let config = device.join("config.toml");
        let store = Memory::default();
        let alice: UserId = "alice".parse().unwrap();
        let bob: UserId = "bob".parse().unwrap();
        let (alice_out, again_out, bob_out) =
            (device.join("alice.creds"), device.join("alice-2.creds"), device.join("bob.creds"));
        let first = Login {
            hub: &server.url,
            name: &alice,
            label: Some("laptop"),
            store_key: false,
            bootstrap: &bootstrap,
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
            register(&first, &store, pending()).await.unwrap();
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
            assert_eq!((cli.nats.as_deref(), cli.creds.as_deref()), (Some(server.url.as_str()), Some(first.out)));
            let client = async_nats::ConnectOptions::with_credentials_file(first.out).await.unwrap();
            client.connect(&server.url).await.expect("the credentials authenticate at the hub");

            let mut forged = LoginRequest::new(alice.clone(), KeyPair::new_user().public_key(), "X");
            assert!(check_signed(&jwt, &forged, &account).unwrap_err().to_string().contains("not to alice"));
            forged.public_key = key.public_key();
            assert!(check_signed(&jwt, &forged, "AOTHER").unwrap_err().to_string().contains("not by the account"));
            assert!(check_signed(&jwt, &forged, &account).unwrap_err().to_string().contains("encryption key"));
            forged.xkey = finding.xkey.clone();
            check_signed(&jwt, &forged, &account).unwrap();

            let again = Login { store_key: true, out: &again_out, ..first };
            register(&again, &store, pending()).await.unwrap();
            let text = std::fs::read_to_string(again.out).unwrap();
            let Some(Seed::Stored(stored)) = creds::seed_of(&text) else { panic!("no stored seed: {text}") };
            assert!(store.get(stored).unwrap().is_some(), "the seed is in the store");
            let Some(Seed::Stored(stored)) = creds::xkey_of(&text) else { panic!("no stored xkey: {text}") };
            assert!(store.get(stored).unwrap().is_some(), "the encryption key seed is in the store");
            let xkey = creds::load_xkey(again.out, &store).unwrap().unwrap();
            assert_eq!(Finding::from_creds(&text).unwrap().xkey, Some(auth::device_key(&xkey).unwrap()));
            assert_eq!(config::CliDefaults::load(&config).unwrap().creds.as_deref(), Some(first.out), "the CLI's stay");
            let devices = issued::issued(&team).unwrap().into_iter().filter(|i| i.name == "alice").count();
            assert_eq!(devices, 2, "a second device of alice");

            let refused = Login { name: &bob, out: &bob_out, ..first };
            let err = format!("{:#}", register(&refused, &store, pending()).await.unwrap_err());
            assert!(err.contains("refused") && err.contains("octocat is bound to alice"), "{err}");
            assert!(!refused.out.exists());

            let phished = Login { device_page: &device_page(GITHUB_URL).unwrap(), ..refused };
            let err = format!("{:#}", register(&phished, &store, pending()).await.unwrap_err());
            assert!(err.contains("not shown") && !err.contains("github.example"), "{err}");
            assert!(!phished.out.exists());

            let stopped = &refused;
            // A real wait: the request is sent and repeated, and the stop must come while no answer does.
            let err = register(stopped, &store, tokio::time::sleep(REPEAT * 5)).await.unwrap_err().to_string();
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
    }
}
