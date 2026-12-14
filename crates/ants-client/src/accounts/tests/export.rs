//! Account key takeout and confirmation.
use super::*;
#[test]
fn export() {
    let r = begin_export("A", "X");
    check(&r, "POST", "/v1/colonies/A/export/begin", json!({"recipient_xkey":"X"}));
    assert_eq!(
        ok(
            &r,
            json!({"export_id":"e","user_code":"ABCD-EFGH","verification_url":"https://host/pair","expires_at":TIME})
        )
        .export_id,
        "e"
    );
    let r = fetch_export("A", "e");
    check(&r, "POST", "/v1/colonies/A/export/fetch", json!({"export_id":"e"}));
    assert_eq!(ok(&r, json!({"sealed_bundle":"box","confirm_challenge":"c"})).confirm_challenge, "c");
    check(
        &confirm_export("A", "e", &[1]),
        "POST",
        "/v1/colonies/A/export/confirm",
        json!({"export_id":"e","proof_signature":"AQ"}),
    );
}
