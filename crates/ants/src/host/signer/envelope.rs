//! The persisted key envelope. Each colony has its own data key, with independent authenticated records for its
//! bus and store seeds. Rotating the wrapping key touches only the encrypted data key.

use std::fs::{File, OpenOptions};
use std::io::{Read as _, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, anyhow, ensure};
use nkeys::KeyPair;
use ring::rand::{SecureRandom as _, SystemRandom};
use ring::{aead, hkdf};
use zeroize::Zeroizing;

const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 12;
const SALT_LEN: usize = 16;

pub(super) type Secret = Zeroizing<[u8; KEY_LEN]>;

pub(super) struct Kek {
    pub(super) id: u32,
    key: Secret,
}

fn key_file(path: &Path, id: u32) -> PathBuf {
    if id == 1 {
        return path.to_path_buf();
    }
    let mut filename = path.as_os_str().to_owned();
    filename.push(format!(".{id}"));
    filename.into()
}

pub(super) fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).map_err(|_| anyhow!("generating signer randomness"))?;
    Ok(bytes)
}

pub(super) fn init(path: &Path, id: u32) -> Result<()> {
    ensure!(id > 0, "KEK identifiers start at 1");
    let path = key_file(path, id);
    let key = Zeroizing::new(random::<KEY_LEN>()?);
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let scratch = parent.join(format!(".signer-kek-{}", data_encoding::HEXLOWER.encode(&random::<16>()?)));
    let mut file = OpenOptions::new().write(true).create_new(true).mode(0o400).open(&scratch)?;
    let result = (|| {
        file.write_all(key.as_ref())?;
        file.sync_all()?;
        std::fs::hard_link(&scratch, &path).with_context(|| format!("creating {}", path.display()))?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    let _ = std::fs::remove_file(&scratch);
    result
}

impl Kek {
    pub(super) fn load(path: &Path, id: u32) -> Result<Self> {
        let path = key_file(path, id);
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)
            .with_context(|| format!("opening {}", path.display()))?;
        let meta = file.metadata()?;
        ensure!(meta.is_file() && meta.mode() & 0o777 == 0o400, "{} needs mode 0400", path.display());
        let mut bytes = Zeroizing::new([0; KEY_LEN + 1]);
        let mut input = file.take((KEY_LEN + 1) as u64);
        input.read_exact(&mut bytes[..KEY_LEN])?;
        ensure!(input.read(&mut bytes[KEY_LEN..])? == 0, "{} needs 32 bytes", path.display());
        let mut key = Zeroizing::new([0; KEY_LEN]);
        key.copy_from_slice(&bytes[..KEY_LEN]);
        Ok(Self { id, key })
    }

    fn wrapping_key(&self, bus: &str, salt: &[u8]) -> Result<aead::LessSafeKey> {
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, salt).extract(self.key.as_ref());
        let info = [b"ants-hosted-signer-dek-v1\0".as_slice(), bus.as_bytes()];
        let okm = prk.expand(&info, &aead::CHACHA20_POLY1305).map_err(|_| anyhow!("deriving wrapping key"))?;
        let mut key = Zeroizing::new([0; KEY_LEN]);
        okm.fill(key.as_mut()).map_err(|_| anyhow!("deriving wrapping key"))?;
        cipher(&key)
    }

    fn aad(&self, bus: &str) -> Vec<u8> {
        [b"dek-v1\0".as_slice(), &self.id.to_be_bytes(), bus.as_bytes()].concat()
    }
}

fn cipher(key: &[u8; KEY_LEN]) -> Result<aead::LessSafeKey> {
    let key = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, key).map_err(|_| anyhow!("loading envelope key"))?;
    Ok(aead::LessSafeKey::new(key))
}

pub(super) struct Sealed {
    pub(super) nonce: [u8; NONCE_LEN],
    pub(super) bytes: Vec<u8>,
}

impl Sealed {
    fn new(key: &aead::LessSafeKey, aad: &[u8], plain: &[u8]) -> Result<Self> {
        let nonce = random()?;
        let mut bytes = Zeroizing::new(Vec::with_capacity(plain.len() + aead::CHACHA20_POLY1305.tag_len()));
        bytes.extend_from_slice(plain);
        let tag = key
            .seal_in_place_separate_tag(aead::Nonce::assume_unique_for_key(nonce), aead::Aad::from(aad), &mut bytes)
            .map_err(|_| anyhow!("sealing signer envelope"))?;
        bytes.extend_from_slice(tag.as_ref());
        Ok(Self { nonce, bytes: std::mem::take(&mut *bytes) })
    }

    fn open(&self, key: &aead::LessSafeKey, aad: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let mut bytes = Zeroizing::new(self.bytes.clone());
        let opened = key
            .open_in_place(aead::Nonce::assume_unique_for_key(self.nonce), aead::Aad::from(aad), &mut bytes)
            .map_err(|_| anyhow!("authenticating signer envelope"))?
            .len();
        bytes.truncate(opened);
        Ok(bytes)
    }
}

pub(super) struct Wrapped {
    pub(super) kek_id: u32,
    pub(super) salt: [u8; SALT_LEN],
    pub(super) dek: Sealed,
}

impl Wrapped {
    fn new(kek: &Kek, bus: &str, dek: &Secret) -> Result<Self> {
        let salt = random()?;
        let key = kek.wrapping_key(bus, &salt)?;
        Ok(Self { kek_id: kek.id, salt, dek: Sealed::new(&key, &kek.aad(bus), dek.as_ref())? })
    }

    fn open(&self, kek: &Kek, bus: &str) -> Result<Secret> {
        ensure!(self.kek_id == kek.id, "unexpected KEK identifier");
        let plain = self.dek.open(&kek.wrapping_key(bus, &self.salt)?, &kek.aad(bus))?;
        ensure!(plain.len() == KEY_LEN, "wrong data key length");
        let mut dek = Zeroizing::new([0; KEY_LEN]);
        dek.copy_from_slice(&plain);
        Ok(dek)
    }

    pub(super) fn rewrap(&self, old: &Kek, new: &Kek, bus: &str) -> Result<Self> {
        let dek = self.open(old, bus)?;
        Self::new(new, bus, &dek)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Bus,
    Store,
}

impl Kind {
    fn aad(self, bus: &str) -> Vec<u8> {
        let kind = match self {
            Self::Bus => b"bus".as_slice(),
            Self::Store => b"store".as_slice(),
        };
        [b"seed-v1\0".as_slice(), bus.as_bytes(), b"\0", kind].concat()
    }
}

pub(super) struct Envelope {
    pub(super) wrapped: Wrapped,
    pub(super) bus: Sealed,
    pub(super) store: Sealed,
}

impl Envelope {
    pub(super) fn new(kek: &Kek, bus: &KeyPair, store: &KeyPair) -> Result<Self> {
        let bus_pub = bus.public_key();
        let dek = Zeroizing::new(random()?);
        let key = cipher(&dek)?;
        let seal = |kind: Kind, pair: &KeyPair| {
            let seed = Zeroizing::new(crate::auth::seed(pair)?);
            Sealed::new(&key, &kind.aad(&bus_pub), seed.as_bytes())
        };
        Ok(Self {
            wrapped: Wrapped::new(kek, &bus_pub, &dek)?,
            bus: seal(Kind::Bus, bus)?,
            store: seal(Kind::Store, store)?,
        })
    }

    pub(super) fn key(&self, kek: &Kek, bus: &str, store: &str, kind: Kind) -> Result<KeyPair> {
        let (ciphertext, expected) = match kind {
            Kind::Bus => (&self.bus, bus),
            Kind::Store => (&self.store, store),
        };
        let dek = self.wrapped.open(kek, bus)?;
        let plain = ciphertext.open(&cipher(&dek)?, &kind.aad(bus))?;
        let seed = std::str::from_utf8(&plain).context("invalid seed encoding")?;
        let pair = KeyPair::from_seed(seed).map_err(|_| anyhow!("invalid account seed"))?;
        ensure!(pair.public_key() == expected, "the envelope does not match the account");
        Ok(pair)
    }
}
