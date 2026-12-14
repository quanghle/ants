//! Browser navigation and one-time identity actions.
use super::*;

#[test]
fn navigation() {
    assert_eq!(
        start_url(Provider::Github, "U", "invite:x&y", Some("A")),
        "/v1/auth/start?provider=github&device_key=U&purpose=invite%3Ax%26y&colony=A&return_path=/auth/done"
    );
    assert_eq!(
        start_url(Provider::Apple, "U", "signin", None),
        "/v1/auth/start?provider=apple&device_key=U&purpose=signin&return_path=/auth/done"
    );
    use AuthCallbackError::*;
    for (reason, expected) in [
        ("expired_state", ExpiredState),
        ("invalid_state", InvalidState),
        ("cancelled", Cancelled),
        ("provider_error", ProviderError),
        ("rate_limited", RateLimited),
        ("future", Unknown("future".into())),
    ] {
        assert_eq!(AuthCallbackError::parse(reason), expected);
    }
}

#[test]
fn redemption() {
    let mut r = redeem("c", PROOF);
    check(&r, "POST", "/v1/auth/redeem", json!({"device_key":"U","redeem_code":"c","proof_signature":"-_8"}));
    assert!(matches!(ok(&r,credentials()),Redeem::Credentials(c) if c.colony=="A"));
    assert!(
        matches!(ok(&r,json!({"status":"needs_handle","signup_token":"s","invite_token":"i"})),Redeem::SignIn(SignIn::NeedsHandle{invite_token:Some(i),..}) if i=="i")
    );
    assert!(
        matches!(ok(&r,json!({"status":"no_colonies","person_id":ID,"handle":"amy","accounts_jwt":"j","expires_at":TIME})),Redeem::SignIn(SignIn::NoColonies{accounts_jwt,..}) if accounts_jwt=="j")
    );
    assert_eq!(r.signing_bytes("T", "N"), request_signing_bytes("POST", "/v1/auth/redeem", &r.body, "T", "N"));
    r.authorize("jwt", "T", "N", &[251, 255]);
    assert_eq!(
        r.headers,
        vec![
            ("Content-Type", "application/json".into()),
            ("Authorization", "Ants-Device jwt".into()),
            ("X-Ants-Timestamp", "T".into()),
            ("X-Ants-Nonce", "N".into()),
            ("X-Ants-Signature", "-_8".into())
        ]
    );
    assert!(matches!(ok(&r, json!({"status":"linked","provider":"google"})), Redeem::Action(Action::Linked { .. })));
    assert!(matches!(ok(&r, json!({"status":"deleted"})), Redeem::Action(Action::Deleted { colony: None })));
}

#[test]
fn invited_signup() {
    let r = signup("s", "amy", KeyProof { label: Some("web"), ..PROOF });
    check(
        &r,
        "POST",
        "/v1/auth/signup",
        json!({"signup_token":"s","handle":"amy","label":"web","device_key":"U","proof_signature":"-_8"}),
    );
    let answer = ok(
        &r,
        json!({"person_id":ID,"handle":"amy","personal":credentials(),"joined_colony":{"colony":"B","name":"blue","kind":"team","role":"member"}}),
    );
    assert_eq!(answer.joined_colony.unwrap().colony, "B");
}

#[test]
fn forwarding() {
    let r = callback(Provider::Apple, Callback::Form(b"code=abc"));
    assert_eq!(r.body, b"code=abc");
    assert_eq!(r.url, "/auth/apple/callback");
    let origin = "https://host";
    assert_eq!(r.parse_location(303, origin, "https://host/auth/done#code=c").unwrap(), Redirect::Done("c".into()));
    assert_eq!(
        r.parse_location(303, origin, "https://host/auth/error#reason=cancelled").unwrap(),
        Redirect::Error(AuthCallbackError::Cancelled)
    );
    assert!(r.parse_location(303, origin, "https://host.example/auth/done#code=c").is_err());
    check(&callback(Provider::Google, Callback::Query("state=x")), "GET", "/auth/google/callback?state=x", Value::Null);
    check(&apple_notification("jwt"), "POST", "/v1/webhooks/apple", json!({"payload":"jwt"}));
    assert_eq!(apple_association().parse(200, b"apple").unwrap(), "apple");
}
