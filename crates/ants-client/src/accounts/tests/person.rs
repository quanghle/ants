//! Person-only access and per-colony devices.
use super::*;
#[test]
fn profile_and_devices() {
    let mut r = me();
    check(&r, "GET", "/v1/me", Value::Null);
    r.authorize("accounts_jwt", "T", "N", &[1]);
    assert_eq!(
        ok(
            &r,
            json!({"person_id":ID,"handle":"amy","providers":[{"provider":"github","linked_at":TIME}],"colonies":[]})
        )
        .providers[0]
            .provider,
        Provider::Github
    );
    let d = devices();
    check(&d, "GET", "/v1/devices", Value::Null);
    assert_eq!(ok(&d,json!([{"colony":"A","name":"amy","device_id":ID,"public_key":"U","kind":"web","admin":false,"label":"web","created_at":TIME,"expires_at":TIME}]))[0].public_key,"U");
    let revoke = revoke_device("A", "U");
    check(&revoke, "DELETE", "/v1/devices/A/U", Value::Null);
    revoke.parse(204, b"").unwrap();
}
#[test]
fn deletions() {
    let r = unlink_provider(Provider::Apple);
    check(&r, "DELETE", "/v1/providers/apple", Value::Null);
    assert!(matches!(
        ok(&r, json!({"status":"unlinked","provider":"apple"})),
        Action::Unlinked { provider: Provider::Apple }
    ));
    let r = delete_person();
    check(&r, "DELETE", "/v1/me", Value::Null);
    assert!(
        matches!(r.parse(202,br#"{"status":"needs_fresh_check","purpose":"fresh:delete-person"}"#).unwrap(),Action::NeedsFreshCheck{purpose} if purpose=="fresh:delete-person")
    );
}
