//! What a reader makes of a message sealed between two humans ([`State`]), and how one it does not open shows
//! ([`unopened`], [`unopened_text`]). The wire-compatible primitives seal and open with device keys supplied by the
//! caller; the directory of verified devices stays with the client that holds it.

use ants_proto::{
    Attachment, DeviceId, DeviceKey, Envelope, MAX_ATTACHMENT_SIZE, SEALED_VERSION, Sealed, SealedAttachment,
    SealedBody, SealedKey, SealedTitle, ThreadTitle, UserId,
};
use crypto_secretbox::aead::{Aead as _, AeadCore as _, KeyInit as _, OsRng};
use crypto_secretbox::{Key, Nonce, XSalsa20Poly1305};
use data_encoding::BASE64;
use nkeys::XKey;
use serde::{Deserialize, Serialize};
use sha2::Digest as _;

/// Size of a content key.
pub const KEY_LEN: usize = 32;
/// Size of the nonce prefixed to a sealed body.
pub const NONCE_LEN: usize = 24;
/// The shared content key type, without exposing the crypto dependency to callers.
pub type ContentKey = Key;

/// The outcome of opening a sealed message or title.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opening<B = SealedBody> {
    Opened(B),
    Unreadable,
    Forged(String),
}

impl<B> Opening<B> {
    pub fn state(&self) -> State {
        match self {
            Self::Opened(_) => State::Opened,
            Self::Unreadable => State::Unreadable,
            Self::Forged(_) => State::Forged,
        }
    }

    pub fn then<C>(self, check: impl FnOnce(B) -> Result<C, String>) -> Opening<C> {
        match self {
            Self::Opened(b) => check(b).map_or_else(Opening::Forged, Opening::Opened),
            Self::Unreadable => Opening::Unreadable,
            Self::Forged(why) => Opening::Forged(why),
        }
    }
}

/// Generate a fresh content key.
pub fn content_key() -> Key {
    XSalsa20Poly1305::generate_key(&mut OsRng)
}

fn sha256(bytes: &[u8]) -> String {
    data_encoding::HEXLOWER.encode(&sha2::Sha256::digest(bytes))
}

/// Seal the body and attachment references, leaving only routing information clear.
pub fn seal_envelope(
    envelope: &mut Envelope,
    key: &Key,
    attachments: Vec<Attachment>,
    device: DeviceId,
    xkey: &XKey,
    recipients: &[(DeviceId, &DeviceKey)],
) -> Result<(), String> {
    let body = SealedBody {
        from: envelope.from.clone(),
        to: envelope.to.clone(),
        thread_id: envelope.thread_id.clone(),
        id: envelope.id,
        text: std::mem::take(&mut envelope.text),
        title: envelope.title.take(),
        quote: envelope.quote.take(),
        attachments,
    };
    envelope.attachments = Vec::new();
    let plain = serde_json::to_vec(&body).map_err(|e| e.to_string())?;
    envelope.sealed = Some(Box::new(seal_plain(&plain, key, device, xkey, recipients)?));
    Ok(())
}

/// Seal a thread title for the same devices as its messages.
pub fn seal_title(
    title: &mut ThreadTitle,
    device: DeviceId,
    xkey: &XKey,
    recipients: &[(DeviceId, &DeviceKey)],
) -> Result<(), String> {
    let body = SealedTitle {
        thread_id: title.thread_id.clone(),
        by: title.by.clone(),
        title: std::mem::take(&mut title.title),
    };
    let plain = serde_json::to_vec(&body).map_err(|e| e.to_string())?;
    title.sealed = Some(Box::new(seal_plain(&plain, &content_key(), device, xkey, recipients)?));
    Ok(())
}

/// Seal plaintext under a content key for verified recipient devices.
pub fn seal_plain(
    plain: &[u8],
    key: &Key,
    device: DeviceId,
    xkey: &XKey,
    recipients: &[(DeviceId, &DeviceKey)],
) -> Result<Sealed, String> {
    let nonce = XSalsa20Poly1305::generate_nonce(&mut OsRng);
    let ciphertext = XSalsa20Poly1305::new(key).encrypt(&nonce, plain).map_err(|_| "sealing".to_owned())?;
    let keys = recipients
        .iter()
        .map(|(to, public)| {
            let recipient = XKey::from_public_key(public.as_str())
                .map_err(|e| format!("the encryption key {public} of device {to}: {e}"))?;
            let nonce = XSalsa20Poly1305::generate_nonce(&mut OsRng);
            let sealed = xkey
                .seal_with_nonce(key, &recipient, nonce)
                .map_err(|e| format!("sealing the key for device {to}: {e}"))?;
            Ok(SealedKey { device: *to, key: BASE64.encode(&sealed) })
        })
        .collect::<Result<_, String>>()?;
    Ok(Sealed { v: SEALED_VERSION, device, keys, body: BASE64.encode(&[nonce.as_slice(), &ciphertext].concat()) })
}

/// Open a sealed envelope and bind its body to the routing information on the envelope.
pub fn open_message(
    envelope: &Envelope,
    device: &DeviceId,
    xkey: &XKey,
    sender: Option<&DeviceKey>,
) -> Opening<(Key, SealedBody)> {
    let Some(sealed) = &envelope.sealed else { return Opening::Unreadable };
    open_plain(sealed, &envelope.from, device, xkey, sender).then(|(key, plain)| {
        let body: SealedBody = serde_json::from_slice(&plain).map_err(|_| "its body does not parse".to_owned())?;
        if (&body.from, &body.to, &body.thread_id, body.id)
            != (&envelope.from, &envelope.to, &envelope.thread_id, envelope.id)
        {
            return Err("its body names another message".to_owned());
        }
        Ok((key, body))
    })
}

/// Open the content key and plaintext of a sealed value sent by `from`.
pub fn open_plain(
    sealed: &Sealed,
    from: &UserId,
    device: &DeviceId,
    xkey: &XKey,
    sender: Option<&DeviceKey>,
) -> Opening<(Key, Vec<u8>)> {
    if sealed.v != SEALED_VERSION {
        return Opening::Unreadable;
    }
    let Some(entry) = sealed.key_for(device) else { return Opening::Unreadable };
    open_body(sealed, from, &entry.key, xkey, sender).map_or_else(Opening::Forged, Opening::Opened)
}

fn open_body(
    sealed: &Sealed,
    from: &UserId,
    key: &str,
    xkey: &XKey,
    sender: Option<&DeviceKey>,
) -> Result<(Key, Vec<u8>), String> {
    let sender = sender
        .ok_or_else(|| format!("the sending device {} of {from} has no verified encryption key", sealed.device))?;
    let sender = XKey::from_public_key(sender.as_str()).map_err(|e| e.to_string())?;
    let key = BASE64.decode(key.as_bytes()).map_err(|_| "its key is not base64".to_owned())?;
    let key = xkey.open(&key, &sender).map_err(|_| "its key does not open".to_owned())?;
    if key.len() != KEY_LEN {
        return Err("its key does not open".to_owned());
    }
    let body = BASE64.decode(sealed.body.as_bytes()).map_err(|_| "its body is not base64".to_owned())?;
    if body.len() < NONCE_LEN {
        return Err("its body does not open".to_owned());
    }
    let (nonce, ciphertext) = body.split_at(NONCE_LEN);
    let key = *Key::from_slice(&key);
    let plain = XSalsa20Poly1305::new(&key)
        .decrypt(Nonce::from_slice(nonce), ciphertext)
        .map_err(|_| "its body does not open".to_owned())?;
    Ok((key, plain))
}

/// Seal an attachment, retaining the supplied ID for retries and separating its private reference from stored metadata.
pub fn seal_attachment(
    key: &Key,
    reference: &Attachment,
    bytes: &[u8],
) -> Result<(Attachment, Attachment, Vec<u8>), String> {
    let nonce = XSalsa20Poly1305::generate_nonce(&mut OsRng);
    let ciphertext = XSalsa20Poly1305::new(key)
        .encrypt(&nonce, bytes)
        .map_err(|_| format!("sealing attachment {}", reference.name))?;
    let size = u64::try_from(ciphertext.len()).map_err(|e| e.to_string())?;
    if size > MAX_ATTACHMENT_SIZE {
        return Err(format!(
            "{} is {} bytes: sealed, an attachment is at most {} bytes; `--plaintext` sends it in the clear",
            reference.name,
            bytes.len(),
            MAX_ATTACHMENT_SIZE - SealedAttachment::OVERHEAD
        ));
    }
    let stored = Attachment {
        id: reference.id,
        name: SealedAttachment::STORED_NAME.into(),
        mime: Attachment::UNKNOWN_MIME.into(),
        size,
        sha256: sha256(&ciphertext),
        sealed: None,
    };
    let private = Attachment {
        size,
        sha256: stored.sha256.clone(),
        sealed: Some(SealedAttachment { nonce: BASE64.encode(&nonce) }),
        ..reference.clone()
    };
    Ok((private, stored, ciphertext))
}

/// Open attachment bytes only when their size and digest match the private reference.
pub fn open_attachment(key: &Key, reference: &Attachment, stored: &[u8]) -> Result<Vec<u8>, String> {
    let name = &reference.name;
    let sealing = reference.sealed.as_ref().ok_or_else(|| format!("attachment {name} is not sealed"))?;
    if u64::try_from(stored.len()).ok() != Some(reference.size) || sha256(stored) != reference.sha256 {
        return Err(format!("attachment {name} does not match its reference: it changed or is incomplete"));
    }
    let nonce = BASE64
        .decode(sealing.nonce.as_bytes())
        .ok()
        .filter(|n| n.len() == NONCE_LEN)
        .ok_or_else(|| format!("attachment {name} has no valid nonce: forged"))?;
    XSalsa20Poly1305::new(key)
        .decrypt(Nonce::from_slice(&nonce), stored)
        .map_err(|_| format!("attachment {name} does not open: forged"))
}

/// Open a thread title and bind it to its routing information.
pub fn open_title(title: &ThreadTitle, device: &DeviceId, xkey: &XKey, sender: Option<&DeviceKey>) -> Opening<String> {
    let Some(sealed) = &title.sealed else { return Opening::Unreadable };
    open_plain(sealed, &title.by, device, xkey, sender).then(|(_, plain)| {
        let body: SealedTitle = serde_json::from_slice(&plain).map_err(|_| "its body does not parse".to_owned())?;
        if (&body.thread_id, &body.by) != (&title.thread_id, &title.by) {
            return Err("its body names another title".to_owned());
        }
        Ok(body.title)
    })
}

/// What a reader makes of a sealed message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Opened,
    /// Not sealed for the reader's device, or not openable by this reader.
    Unreadable,
    /// Its key or body does not open with the verified key of the sending device it names, which has none, or its
    /// body disagrees with its envelope.
    Forged,
}

impl State {
    /// What a reader shows of a message it does not open.
    pub fn placeholder(self) -> &'static str {
        match self {
            Self::Opened => "",
            Self::Unreadable => "[sealed]",
            Self::Forged => "[forged]",
        }
    }
}

/// What a sealed message the device did not open reads in place of its text: one it has no key entry for was sent
/// before it had a key; None for one opened or not sealed.
pub fn unopened_text(sealed: Option<State>) -> Option<&'static str> {
    match sealed? {
        State::Opened => None,
        State::Unreadable => Some("[sealed] sent before this device had a key"),
        State::Forged => Some("[forged] does not open with the key of the device it names"),
    }
}

/// How the ciphertext of a message shows where nothing is opened, as on a dead letter.
pub fn size_note(sealed: &Sealed) -> String {
    format!("[sealed, {} bytes]", sealed.size())
}

/// `envelope`, sealed, as a reader that made `state` of it without opening it shows it: its text the placeholder of
/// the state ([`State::placeholder`]), with no title, quote or attachment, and no longer sealed.
#[must_use]
pub fn unopened(mut envelope: Envelope, state: State) -> Envelope {
    envelope.sealed = None;
    envelope.title = None;
    envelope.quote = None;
    envelope.attachments = Vec::new();
    envelope.text = state.placeholder().to_owned();
    envelope
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_opening_checks_sender_device_body_and_attachment_integrity() {
        let sender = XKey::new();
        let recipient = XKey::new();
        let wrong = XKey::new();
        let a = DeviceId::generate();
        let b = DeviceId::generate();
        let c = DeviceId::generate();
        let sender_key: DeviceKey = sender.public_key().parse().unwrap();
        let recipient_key: DeviceKey = recipient.public_key().parse().unwrap();
        let mut envelope = Envelope::on_thread(
            ants_proto::ThreadId::generate(),
            "alice".parse().unwrap(),
            "bob".parse().unwrap(),
            "private",
        );
        let key = content_key();
        let input = Attachment::new("private.txt", "text/plain", 7, sha256(b"private")).unwrap();
        let (reference, stored, ciphertext) = seal_attachment(&key, &input, b"private").unwrap();
        assert_eq!(stored.id, input.id);
        assert_eq!(stored.name, "sealed");
        assert_ne!(ciphertext, b"private");
        seal_envelope(&mut envelope, &key, vec![reference.clone()], a, &sender, &[(b, &recipient_key)]).unwrap();
        assert_eq!(envelope.text, "");
        assert!(envelope.attachments.is_empty());
        let wire = serde_json::to_vec(&envelope).unwrap();
        assert!(!String::from_utf8(wire).unwrap().contains("private"));
        let Opening::Opened((opened_key, body)) = open_message(&envelope, &b, &recipient, Some(&sender_key)) else {
            panic!("not opened")
        };
        assert_eq!(body.text, "private");
        assert_eq!(open_attachment(&opened_key, &reference, &ciphertext).unwrap(), b"private");
        assert!(matches!(open_message(&envelope, &c, &wrong, Some(&sender_key)), Opening::Unreadable));
        assert!(matches!(open_message(&envelope, &b, &recipient, None), Opening::Forged(_)));
        assert!(matches!(
            open_message(&envelope, &b, &recipient, Some(&wrong.public_key().parse().unwrap())),
            Opening::Forged(_)
        ));
        let mut forged = envelope.clone();
        forged.to = "carol".parse().unwrap();
        assert!(matches!(open_message(&forged, &b, &recipient, Some(&sender_key)), Opening::Forged(_)));
        assert!(open_attachment(&opened_key, &reference, b"changed").unwrap_err().contains("changed or is incomplete"));
        let mut changed = ciphertext;
        changed[0] ^= 1;
        assert!(open_attachment(&opened_key, &reference, &changed).unwrap_err().contains("changed or is incomplete"));
        let mut bad_nonce = reference;
        bad_nonce.sealed.as_mut().unwrap().nonce = "bad".into();
        assert!(open_attachment(&opened_key, &bad_nonce, stored.sha256.as_bytes()).is_err());
    }
}
