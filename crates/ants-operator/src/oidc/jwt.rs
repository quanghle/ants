//! JSON Web Tokens signed by a provider: its published keys ([`Jwks`], cached by `kid`) and the check of a token's
//! signature (RS256 and ES256 only) and of its claims.

use std::sync::Mutex;

use anyhow::{Context as _, Result, bail};
use data_encoding::BASE64URL_NOPAD;
use hyper::http::Method;
use ring::signature::{self, UnparsedPublicKey};
use serde::Deserialize;
use serde_json::Value;

use super::MAX_ANSWER;

/// Largest token read: provider tokens are a few KiB.
const MAX_TOKEN: usize = 16 * 1024;

/// Clock skew allowed in `exp`, `nbf` and `iat`.
const LEEWAY: u64 = 60;

/// Shortest wait between two fetches of a provider's keys, so that tokens with made-up `kid`s cannot make the service
/// fetch them over and over.
const REFRESH_COOLDOWN: u64 = 60;

/// How long fetched keys are used before they are fetched again, so that a key the provider withdrew stops verifying.
const MAX_AGE: u64 = 6 * 60 * 60;

/// A public key of a JSON Web Key Set ([RFC 7517](https://www.rfc-editor.org/rfc/rfc7517)).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Jwk {
    pub kty: String,
    pub kid: Option<String>,
    pub alg: Option<String>,
    #[serde(rename = "use")]
    pub usage: Option<String>,
    /// RSA: the modulus and the public exponent, base64url.
    pub n: Option<String>,
    pub e: Option<String>,
    /// EC: the curve and the point's coordinates, base64url.
    pub crv: Option<String>,
    pub x: Option<String>,
    pub y: Option<String>,
}

#[derive(Deserialize)]
struct JwkSet {
    keys: Vec<Jwk>,
}

#[derive(Default)]
struct Cache {
    keys: Vec<Jwk>,
    /// When the keys were fetched, and when a fetch was last tried (seconds since the epoch).
    fetched_at: Option<u64>,
    tried_at: Option<u64>,
}

/// A provider's keys at `url`, cached by `kid`.
pub(crate) struct Jwks {
    url: String,
    cache: Mutex<Cache>,
    refresh: tokio::sync::Mutex<()>,
}

impl Jwks {
    pub(crate) fn new(url: &str) -> Self {
        Self { url: url.to_owned(), cache: Mutex::default(), refresh: tokio::sync::Mutex::default() }
    }

    /// The key `kid`, from the cache unless it is old, or the key is not in it and the keys were not fetched within the
    /// cooldown.
    pub(crate) async fn key(&self, kid: &str, now: u64) -> Result<Jwk> {
        let find = |cache: &Cache| {
            cache
                .keys
                .iter()
                .find(|k| k.kid.as_deref() == Some(kid) && k.usage.as_deref().is_none_or(|u| u == "sig"))
                .cloned()
        };
        let fresh = |cache: &Cache| cache.fetched_at.is_some_and(|at| now >= at && now - at < MAX_AGE);
        let cache = || self.cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        {
            let current = cache();
            if fresh(&current)
                && let Some(key) = find(&current)
            {
                return Ok(key);
            }
        }
        // Wait for an in-flight refresh before applying the cooldown to a miss.
        let _refresh = self.refresh.lock().await;
        let cached = {
            let mut current = cache();
            let key = find(&current);
            if (fresh(&current) && key.is_some())
                || current.tried_at.is_some_and(|at| now >= at && now - at < REFRESH_COOLDOWN)
            {
                return key.context("a token signed by a key the provider does not publish");
            }
            current.tried_at = Some(now);
            key
        };
        match (self.fetch().await, cached) {
            (Ok(keys), _) => {
                let mut cache = cache();
                cache.keys = keys;
                cache.fetched_at = Some(now);
                find(&cache).context("a token signed by a key the provider does not publish")
            }
            // The keys in hand still serve while the provider cannot be reached.
            (Err(_), Some(key)) => Ok(key),
            (Err(e), None) => Err(e),
        }
    }

    async fn fetch(&self) -> Result<Vec<Jwk>> {
        let (status, body) = super::fetch(Method::GET, &self.url, &[], None, MAX_ANSWER)
            .await
            .context("fetching the provider's keys")?;
        if !status.is_success() {
            bail!("the provider's keys: {status}");
        }
        Ok(serde_json::from_slice::<JwkSet>(&body).context("the provider's keys are not a JWK set")?.keys)
    }
}

/// What a token must say to be accepted.
pub(crate) struct Expect<'a> {
    /// The `iss` values the provider signs with.
    pub issuers: &'a [&'a str],
    /// The `aud` the token is for: our client id.
    pub audience: &'a str,
    /// The `nonce` of the sign-in, for an ID token.
    pub nonce: Option<&'a str>,
    /// Whether the token must carry `exp`: ID tokens must, Apple's notifications carry none.
    pub require_exp: bool,
    /// Seconds since the epoch.
    pub now: u64,
}

#[derive(Deserialize)]
struct Header {
    #[serde(default)]
    crit: Value,
    alg: String,
    kid: Option<String>,
}

/// The parts of a compact JWT: its header, the signed `header.payload` and the signature.
fn split(jwt: &str) -> Result<(Header, &str, Vec<u8>, &str)> {
    if jwt.len() > MAX_TOKEN {
        bail!("a token that is too long");
    }
    let mut parts = jwt.split('.');
    let (Some(header), Some(payload), Some(signature_part), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        bail!("a token that is not a compact JWT");
    };
    let header_json = BASE64URL_NOPAD.decode(header.as_bytes()).context("a token with a malformed header")?;
    let header: Header = serde_json::from_slice(&header_json).context("a token with a malformed header")?;
    if !header.crit.is_null() {
        bail!("unsupported critical JWT header");
    }
    let signature = BASE64URL_NOPAD.decode(signature_part.as_bytes()).context("a token with a malformed signature")?;
    let signed = &jwt[..jwt.len() - signature_part.len() - 1];
    Ok((header, signed, signature, payload))
}

/// The claims of `jwt` when a key of `jwks` signed it and they are what `expect` says.
pub(crate) async fn verify(jwks: &Jwks, jwt: &str, expect: &Expect<'_>) -> Result<Value> {
    let (header, ..) = split(jwt)?;
    let kid = header.kid.context("a token with no key id")?;
    let key = jwks.key(&kid, expect.now).await?;
    verify_with(&key, jwt, expect)
}

/// [`verify`] with the key in hand.
pub(crate) fn verify_with(key: &Jwk, jwt: &str, expect: &Expect<'_>) -> Result<Value> {
    let (header, signed, signature, payload) = split(jwt)?;
    check_signature(key, &header, signed.as_bytes(), &signature)?;
    let payload = BASE64URL_NOPAD.decode(payload.as_bytes()).context("a token with a malformed payload")?;
    let claims: Value = serde_json::from_slice(&payload).context("a token with a malformed payload")?;
    check_claims(&claims, expect)?;
    Ok(claims)
}

fn check_signature(key: &Jwk, header: &Header, signed: &[u8], signature: &[u8]) -> Result<()> {
    if key.usage.as_deref().is_some_and(|usage| usage != "sig") || key.alg.as_deref().is_some_and(|a| a != header.alg) {
        bail!("a key that does not sign with {}", header.alg);
    }
    let decode = |field: &Option<String>| {
        let field = field.as_deref().context("a key with a missing component")?;
        BASE64URL_NOPAD.decode(field.as_bytes()).context("a key with a malformed component")
    };
    let verified = match (header.alg.as_str(), key.kty.as_str()) {
        ("RS256", "RSA") => {
            let components = ring::rsa::PublicKeyComponents { n: decode(&key.n)?, e: decode(&key.e)? };
            components.verify(&signature::RSA_PKCS1_2048_8192_SHA256, signed, signature)
        }
        ("ES256", "EC") => {
            if key.crv.as_deref() != Some("P-256") {
                bail!("an EC key that is not on P-256");
            }
            let (x, y) = (decode(&key.x)?, decode(&key.y)?);
            if x.len() != 32 || y.len() != 32 {
                bail!("an EC key with a malformed point");
            }
            let point = [&[4u8][..], &x, &y].concat();
            UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, point).verify(signed, signature)
        }
        (alg, kty) => bail!("a token signed with {alg:?}, which a {kty} key cannot check: only RS256 and ES256"),
    };
    verified.map_err(|_| anyhow::anyhow!("a token whose signature is not the provider's"))
}

fn check_claims(claims: &Value, expect: &Expect<'_>) -> Result<()> {
    let number = |name: &str| {
        claims
            .get(name)
            .map(|v| v.as_f64().filter(|n| n.is_finite()).with_context(|| format!("invalid {name} claim")))
            .transpose()
    };
    let now = expect.now as f64;
    let leeway = LEEWAY as f64;
    let iss = claims.get("iss").and_then(Value::as_str).unwrap_or_default();
    if !expect.issuers.contains(&iss) {
        bail!("a token of another issuer");
    }
    let audiences: Vec<&str> = match claims.get("aud") {
        Some(Value::String(aud)) => vec![aud.as_str()],
        Some(Value::Array(auds)) => {
            auds.iter().map(Value::as_str).collect::<Option<_>>().context("invalid audience list")?
        }
        _ => Vec::new(),
    };
    if !audiences.contains(&expect.audience) {
        bail!("a token for another client");
    }
    if (audiences.len() > 1 || claims.get("azp").is_some())
        && claims.get("azp").and_then(Value::as_str) != Some(expect.audience)
    {
        bail!("a token authorized for another client");
    }
    match number("exp")? {
        Some(exp) if now > exp + leeway => bail!("a token that expired"),
        None if expect.require_exp => bail!("a token with no expiry"),
        _ => {}
    }
    if number("nbf")?.is_some_and(|nbf| nbf > now + leeway) || number("iat")?.is_some_and(|iat| iat > now + leeway) {
        bail!("a token from the future");
    }
    if let Some(nonce) = expect.nonce
        && (nonce.is_empty() || claims.get("nonce").and_then(Value::as_str) != Some(nonce))
    {
        bail!("a token for another sign-in (nonce)");
    }
    Ok(())
}
