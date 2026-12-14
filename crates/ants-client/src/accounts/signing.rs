//! Sign these bytes with the named key outside the client. No trailing newline.
use data_encoding::HEXLOWER;
use sha2::{Digest, Sha256};

pub fn request_signing_bytes(method: &str, path_and_query: &str, body: &[u8], timestamp: &str, nonce: &str) -> Vec<u8> {
    let digest = HEXLOWER.encode(&Sha256::digest(body));
    format!("ants-accounts-req-v1\n{}\n{path_and_query}\n{digest}\n{timestamp}\n{nonce}", method.to_ascii_uppercase())
        .into_bytes()
}

pub fn redeem_signing_bytes(code: &str, device_key: &str) -> Vec<u8> {
    format!("ants-redeem-v1\n{code}\n{device_key}").into_bytes()
}

pub fn signup_signing_bytes(token: &str, handle: &str, key: &str) -> Vec<u8> {
    format!("ants-signup-v1\n{token}\n{handle}\n{key}").into_bytes()
}

pub fn colony_create_signing_bytes(name: &str, key: &str, timestamp: &str, nonce: &str) -> Vec<u8> {
    format!("ants-colony-create-v1\n{name}\n{key}\n{timestamp}\n{nonce}").into_bytes()
}

pub fn web_enroll_signing_bytes(bus_pub: &str, key: &str, timestamp: &str, nonce: &str) -> Vec<u8> {
    format!("ants-web-enroll-v1\n{bus_pub}\n{key}\n{timestamp}\n{nonce}").into_bytes()
}

pub fn invite_accept_signing_bytes(token: &str, key: &str, timestamp: &str, nonce: &str) -> Vec<u8> {
    format!("ants-invite-accept-v1\n{token}\n{key}\n{timestamp}\n{nonce}").into_bytes()
}

pub fn pair_signing_bytes(
    terminal_pub: &str,
    xkey: &str,
    label: &str,
    requested_admin: bool,
    colony_hint: Option<&str>,
) -> Vec<u8> {
    format!("ants-pair-v1\n{terminal_pub}\n{xkey}\n{label}\n{requested_admin}\n{}", colony_hint.unwrap_or_default())
        .into_bytes()
}

pub fn pair_poll_signing_bytes(pair_id: &str, terminal_pub: &str) -> Vec<u8> {
    format!("ants-pair-poll-v1\n{pair_id}\n{terminal_pub}").into_bytes()
}
/// Sign with the exported account key after durable storage.
pub fn export_confirm_signing_bytes(export_id: &str, bus_pub: &str, challenge: &str) -> Vec<u8> {
    format!("ants-export-confirm-v1\n{export_id}\n{bus_pub}\n{challenge}").into_bytes()
}
