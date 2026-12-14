//! Colony keys, members and invitations.
use super::*;

#[test]
fn colony_keys() {
    for (r, path, body) in [
        (create_colony("blue", PROOF), "/v1/colonies", json!({"name":"blue","public_key":"U","proof_signature":"-_8"})),
        (enroll_web("A", PROOF), "/v1/colonies/A/devices/web", json!({"public_key":"U","proof_signature":"-_8"})),
        (accept_invite("a/b", PROOF), "/v1/invites/a%2Fb/accept", json!({"public_key":"U","proof_signature":"-_8"})),
    ] {
        check(&r, "POST", path, body);
        assert_eq!(ok(&r, credentials()).colony, "A");
    }
    let r = delete_colony("A");
    check(&r, "DELETE", "/v1/colonies/A", Value::Null);
    assert!(matches!(ok(&r,json!({"status":"deleted","colony":"A"})),Action::Deleted{colony:Some(c)} if c=="A"));
}

#[test]
fn roles() {
    let id = ID.parse().unwrap();
    let r = members("A");
    check(&r, "GET", "/v1/colonies/A/members", Value::Null);
    assert_eq!(ok(&r, json!([{"person_id":ID,"handle":"amy","role":"owner","joined_at":TIME}]))[0].person_id, id);
    check(
        &set_role("A", id, ColonyRole::Member),
        "PUT",
        &format!("/v1/colonies/A/members/{ID}/role"),
        json!({"role":"member"}),
    );
    check(&remove_member("A", id), "DELETE", &format!("/v1/colonies/A/members/{ID}"), Value::Null);
}

#[test]
fn invite_lifecycle() {
    let r = create_invite("A");
    check(&r, "POST", "/v1/colonies/A/invites", json!({}));
    assert_eq!(ok(&r, json!({"invite_id":"i","token":"t","expires_at":TIME,"max_uses":1})).token, "t");
    let list = invites("A");
    check(&list, "GET", "/v1/colonies/A/invites", Value::Null);
    assert_eq!(ok(&list, json!([{"invite_id":"i","uses":0,"expires_at":TIME,"max_uses":1}]))[0].invite_id, "i");
    let preview = preview_invite("t");
    check(&preview, "GET", "/v1/invites/t", Value::Null);
    for status in ["valid", "expired", "revoked", "used"] {
        assert_eq!(
            ok(&preview, json!({"colony":"A","name":"blue","inviter_handle":"amy","expires_at":TIME,"status":status}))
                .colony,
            "A"
        );
    }
    check(&withdraw_invite("A", "i"), "DELETE", "/v1/colonies/A/invites/i", Value::Null);
}
