//! Structured failures and unrecognized responses.
use super::*;

#[test]
fn failures() {
    use AccountsErrorKind::*;
    let failure = |status, body: Value| me().parse(status, body.to_string().as_bytes()).unwrap_err().kind;
    assert_eq!(
        failure(401, json!({"error":"clock_skew","server_time":TIME})),
        ClockSkew { server_time: TIME.parse().unwrap() }
    );
    assert_eq!(
        failure(409, json!({"error":"last_owner","colonies":[{"colony":"A","name":"blue"}]})),
        LastOwner { colonies: vec![ColonyRef { colony: "A".into(), name: "blue".into() }] }
    );
    assert_eq!(failure(403, json!({"error":"identity_mismatch"})), IdentityMismatch);
    assert_eq!(failure(409, json!({"error":"provider_already_linked"})), ProviderAlreadyLinked);
    assert_eq!(failure(401, json!({"error":"clock_skew"})), Unknown);
    assert_eq!(failure(400, json!({"error":"future"})), Unknown);
    assert_eq!(preview_invite("unknown").parse(404, b"").unwrap_err().kind, NotFound);
    assert_eq!(me().parse(200, b"oops").unwrap_err().status, 200);
}
