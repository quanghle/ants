//! Fixed wire bytes, independent of the signing implementation.
use super::*;

#[test]
fn vectors() {
    assert_eq!(request_signing_bytes("post","/v1/x?q=1",b"abc","T","N"),b"ants-accounts-req-v1\nPOST\n/v1/x?q=1\nba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\nT\nN");
    assert_eq!(redeem_signing_bytes("code", "U"), b"ants-redeem-v1\ncode\nU");
    assert_eq!(colony_create_signing_bytes("team", "U", "T", "N"), b"ants-colony-create-v1\nteam\nU\nT\nN");
    assert_eq!(web_enroll_signing_bytes("A", "U", "T", "N"), b"ants-web-enroll-v1\nA\nU\nT\nN");
    assert_eq!(invite_accept_signing_bytes("tok", "U", "T", "N"), b"ants-invite-accept-v1\ntok\nU\nT\nN");
    assert_eq!(pair_signing_bytes("U", "X", "desk", true, Some("blue")), b"ants-pair-v1\nU\nX\ndesk\ntrue\nblue");
    assert_eq!(pair_poll_signing_bytes("id", "U"), b"ants-pair-poll-v1\nid\nU");
    assert_eq!(export_confirm_signing_bytes("id", "A", "challenge"), b"ants-export-confirm-v1\nid\nA\nchallenge");
}

#[test]
fn signup_proof() {
    assert_eq!(signup_signing_bytes("token", "alice", "U"), b"ants-signup-v1\ntoken\nalice\nU");
}
