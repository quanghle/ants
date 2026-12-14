//! Pairing decisions and terminal polling.
use super::*;
#[test]
fn pairing() {
    let r = pair("U", "X", "desk", true, None, &[1]);
    check(
        &r,
        "POST",
        "/v1/pair",
        json!({"terminal_pub":"U","xkey":"X","label":"desk","requested_admin":true,"proof_signature":"AQ"}),
    );
    assert_eq!(ok(&r,json!({"pair_id":"p","user_code":"ABCD-EFGH","verification_url":"https://host/pair#code=ABCD-EFGH","expires_at":TIME,"poll_interval_secs":5})).poll_interval_secs,5);
    let lookup = lookup_pair("abcd-ef gh");
    check(&lookup, "GET", "/v1/pair/ABCDEFGH", Value::Null);
    assert!(
        ok(&lookup, json!({"pair_id":"p","fingerprint":"fp","label":"desk","requested_admin":true,"expires_at":TIME}))
            .requested_admin
    );
    let admin = approve_pair("p", "A", true);
    check(&admin, "POST", "/v1/pair/p/approve", json!({"colony":"A","admin":true}));
    assert!(
        matches!(admin.parse(202,br#"{"status":"needs_fresh_check","purpose":"fresh:pair:p"}"#).unwrap(),Action::NeedsFreshCheck{purpose} if purpose=="fresh:pair:p")
    );
    assert!(matches!(ok(&approve_pair("p", "A", false), json!({"status":"approved"})), Action::Approved));
    check(&deny_pair("p"), "POST", "/v1/pair/p/deny", json!({}));
}
#[test]
fn polling() {
    let r = poll_pair("p", "U", &[1]);
    check(&r, "POST", "/v1/pair/p/poll", json!({"terminal_pub":"U","proof_signature":"AQ"}));
    assert!(matches!(ok(&r, json!({"status":"expired"})), Poll::Expired));
    assert!(matches!(ok(&r, json!({"status":"pending"})), Poll::Pending));
    assert!(matches!(ok(&r, json!({"status":"denied"})), Poll::Denied));
    assert!(
        matches!(ok(&r,json!({"status":"approved","handle":"amy","credentials":credentials()})),Poll::Approved{credentials,..} if credentials.colony=="A")
    );
}
