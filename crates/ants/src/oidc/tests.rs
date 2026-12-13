//! Tests of the identity check: signed states and PKCE, ID tokens and the provider's keys, the Google, Apple and GitHub
//! flows against stub providers, and Apple's server-to-server notifications. The tokens are signed here with fresh ES256
//! keys and one fixed RS256 key of the tests, which guards nothing.

mod apple;
mod github;
mod jwt;
mod openid;
mod state;

use std::sync::{Arc, Mutex};

use data_encoding::{BASE64, BASE64URL_NOPAD};
use ring::rand::SystemRandom;
use ring::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair as _, RSA_PKCS1_SHA256, RsaKeyPair};
use serde_json::{Value, json};

use crate::http::form_decode;

/// A 2048-bit RSA key for tests only (PKCS#8, base64).
const RSA_PKCS8: &str = "MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQCv9PYpIsA7MmWWFqqUzPUOIAdKYpeTCj0tkLKnotXbaaP2EszVKQYXSnY4O7vBEr18r/KnTho/1DPBxWfWjeMx5yFkWOvQldz7Z0bYdve+rCq9zmPq/Ipb7EmPI43FflIlGf+b9bMp7BujtkdMwvY0FL7dClDY6N0f3A74cC5k812OPzYkroeAURpdhuxKP/eW4C8N/stIsvcfixW5olTJ0EC17kDRiG8OFKvzRR+5FwZtp2rwPeE7iqFrtQVZS+E45jeo59CYmOkRNHI7+ixayTYnMT+riZH0mQ3ueMXWA+OBQ02TEPpp1ChC613JUB8cJF8sI7l2mE2AoYX23E7LAgMBAAECggEAb9p7xUiXBMqTs2ZzR6ZGvZT0rX+hNVLT8yxBtbkY06MDHMF0vqiWe6XVIwgt4Z2FIUdELMDEhQDjafGQgd6up6FzI7Q3K+CompRbf+2YrfgKL6CM+etSFP9O/5QtYndbxsQRLlZxb1vtchPEnXJuSktJzX/qRwk40DD2v02o4HiZp0Mf8k6BAXT2KAJcPa7KoDu5eFygQa508K+x8EpZrpvNu43GmizEr4X4BSHmG6/IrUWIMc65sn5tykMlNHXilfYqmYm2VS2J0a8P8CcNTI9FviQAtQoi3vp/+ETZR81R1pUq5tQCgSoIfjgMGIFtx0DvDs7fiyV8wAZAt4xpWQKBgQDmbiL9O877vc0jbHQRxeaxWdlHC1GIf2P2iH2bsFJpNHHccH06R3rnmdvVYXbmOysQsBisNGxrvddhhfHwttMSv50BduEB54F+pztgBzTiousddqeXr1fSE93e1b3jq0arQEl8hvR/xM3Q3xXeYMDgEI1Wcd298Z4L4EaI2e4PBQKBgQDDe2Sk4L86c5wfUdCUelat6fV8zQzbwpmm757So4u40jyJpemMpPu/L5SHLw1qpZ/JS2XGSiuCJ3gMawA7K90dU0NlLj7fqIhSJxyYw7GF/ToZ6O4xWkj3G2AObpyBlBOM/d/L35YYetS+C0cFh0MXcZonXHkOY952wfSTB6AvjwKBgQCUk7VJ1ROL7IDl81sPzqwF9KoNjfW/bmx1HOLozRMGNMOp4HpOZqKPzPwbJOH2Z3ZIJ1NxTcgO3HSQtD4g+LE2aIiC1jUU9kHf+VJmg58M9wFkmQpM2slkclzf/q+WqexCJYx8l8P00l/m6sD+ByK2FtYbRAY3ICDJBY5VVTeTRQKBgQCQUw/xc0V8YFLKBNucY96PNIbch3+Q2NIcoBmApuLHp+CuN+KAxmZftz9Pt3uOW43nTlVr2uLYi09ky7M1/KKZvhmqIESnWISdMuc4GnN824MEEieaJHBukLWQsjW2rZ7pn56VpRPqKvXbAfSDrmPocSVBHlL6Pt3GjFiIHT81HQKBgAmmu+Juq5wPyBbYsDuQlTdS87LgAfByoBFUBN6OfdxthRRovvey3DVuL1deH9EHGwNE1StDkjLLC0IOVE7hkP7PlsTcnopJ4ZTtsVspAc2wYVAl7WuucS0WYO/1DvfkRFcQ4CTcrJVpZ9oIWVvuiKMIaLUf6zKyHKjwIJTlALo6";

const NOW: u64 = 1_800_000_000;

/// A signing key of a stub provider, with the `kid` its JWKS publishes it under.
pub(super) enum Key {
    Es(EcdsaKeyPair),
    Rs(RsaKeyPair),
}

pub(super) fn es_pkcs8() -> Vec<u8> {
    EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new()).unwrap().as_ref().to_vec()
}

pub(super) fn es_key() -> Key {
    let pair = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &es_pkcs8(), &SystemRandom::new()).unwrap();
    Key::Es(pair)
}

pub(super) fn rs_key() -> Key {
    Key::Rs(RsaKeyPair::from_pkcs8(&BASE64.decode(RSA_PKCS8.as_bytes()).unwrap()).unwrap())
}

impl Key {
    /// The JWK that publishes the key under `kid`.
    pub(super) fn jwk(&self, kid: &str) -> Value {
        let b64 = |bytes: &[u8]| BASE64URL_NOPAD.encode(bytes);
        match self {
            Self::Es(pair) => {
                let point = pair.public_key().as_ref();
                json!({"kty": "EC", "crv": "P-256", "kid": kid, "alg": "ES256", "use": "sig",
                    "x": b64(&point[1..33]), "y": b64(&point[33..65])})
            }
            Self::Rs(pair) => {
                let (n, e) = rsa_components(pair.public().as_ref());
                json!({"kty": "RSA", "kid": kid, "alg": "RS256", "use": "sig", "n": b64(&n), "e": b64(&e)})
            }
        }
    }

    /// A JWT of `claims` signed by the key, its header naming `kid`.
    pub(super) fn token(&self, kid: &str, claims: &Value) -> String {
        let alg = match self {
            Self::Es(_) => "ES256",
            Self::Rs(_) => "RS256",
        };
        self.token_with(&json!({"alg": alg, "kid": kid, "typ": "JWT"}), claims)
    }

    /// A JWT of `claims` under the header `header`, signed by the key whatever the header says.
    pub(super) fn token_with(&self, header: &Value, claims: &Value) -> String {
        let part = |value: &Value| BASE64URL_NOPAD.encode(value.to_string().as_bytes());
        let signed = format!("{}.{}", part(header), part(claims));
        let signature = match self {
            Self::Es(pair) => pair.sign(&SystemRandom::new(), signed.as_bytes()).unwrap().as_ref().to_vec(),
            Self::Rs(pair) => {
                let mut signature = vec![0; pair.public().modulus_len()];
                pair.sign(&RSA_PKCS1_SHA256, &SystemRandom::new(), signed.as_bytes(), &mut signature).unwrap();
                signature
            }
        };
        format!("{signed}.{}", BASE64URL_NOPAD.encode(&signature))
    }
}

/// The modulus and the exponent of a DER `RSAPublicKey`, without leading zeros.
fn rsa_components(der: &[u8]) -> (Vec<u8>, Vec<u8>) {
    /// The length at `der[at]` and where the content starts.
    fn length(der: &[u8], at: usize) -> (usize, usize) {
        match der[at] {
            n if n < 0x80 => (usize::from(n), at + 1),
            n => {
                let count = usize::from(n & 0x7f);
                (der[at + 1..=at + count].iter().fold(0, |len, b| len * 256 + usize::from(*b)), at + 1 + count)
            }
        }
    }
    let integer = |at: usize| {
        assert_eq!(der[at], 0x02);
        let (len, start) = length(der, at + 1);
        let bytes = der[start..start + len].iter().copied().skip_while(|b| *b == 0).collect::<Vec<_>>();
        (bytes, start + len)
    };
    assert_eq!(der[0], 0x30);
    let (_, body) = length(der, 1);
    let (n, next) = integer(body);
    (n, integer(next).0)
}

/// The claims of an ID token for `aud` from `iss` that expire in an hour.
pub(super) fn claims(iss: &str, aud: &str, nonce: &str, sub: &str) -> Value {
    json!({"iss": iss, "aud": aud, "sub": sub, "nonce": nonce, "iat": NOW, "exp": NOW + 3600})
}

/// What a stub provider got: each request as `METHOD /path?query`, its authorization header and its body.
pub(super) type Seen = Arc<Mutex<Vec<(String, Option<String>, String)>>>;

/// A stub provider on a local port that answers each request with `route`, and keeps the requests it got, each as
/// `METHOD /path?query`, its authorization header and its body.
pub(super) async fn stub(
    route: impl Fn(&str, &str, Option<&str>) -> (u16, String) + Send + Sync + 'static,
) -> (String, Seen) {
    let seen = Seen::default();
    let log = seen.clone();
    let url = crate::test_support::github::fake(Arc::new(move |what, auth, body| {
        log.lock().unwrap().push((what.to_owned(), auth.map(str::to_owned), body.to_owned()));
        route(what, body, auth)
    }))
    .await;
    (url, seen)
}

/// What `name` is in the form `body`.
pub(super) fn field(body: &str, name: &str) -> Option<String> {
    form_decode(body).into_iter().find(|(key, _)| key == name).map(|(_, value)| value)
}
