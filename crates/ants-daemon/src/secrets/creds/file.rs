//! The text of a `.creds` file: its blocks, where its seeds are, and the keys loaded from it.

use std::path::Path;

use anyhow::{Context as _, Result, anyhow, bail};
use nkeys::{KeyPair, XKey};

use super::Finding;
#[cfg(test)]
use crate::secrets::keystore;
use crate::secrets::keystore::Store;
use ants_native::creds;

pub use ants_native::creds::Seed;
pub use ants_native::creds::{seed as seed_of, stored_text, text, xkey as xkey_of, xkey_block};

/// The text of the credentials file at `path`.
pub(super) fn read(path: &Path) -> Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("reading credentials {}", path.display()))
}

/// The user JWT of the credentials at `path`.
pub fn jwt(path: &Path) -> Result<String> {
    let text = read(path)?;
    creds_jwt(&text).map(str::to_owned).with_context(|| format!("no user JWT in {}", path.display()))
}

/// The user JWT of a `.creds` file's text: the line after the `BEGIN NATS USER JWT` marker.
pub(super) fn creds_jwt(creds: &str) -> Option<&str> {
    creds::jwt(creds)
}

/// The user JWT and key of the `.creds` file at `path`, whose seed is in the file or in `store`. A seed stored for
/// another key than the JWT's, or none, is an error, as is a store that cannot be read; none names the seed.
pub fn load(path: &Path, store: &dyn Store) -> Result<(String, KeyPair)> {
    load_pair(path, store, false)
}

pub(crate) fn load_current(path: &Path, store: &dyn Store) -> Result<(String, KeyPair)> {
    load_pair(path, store, true)
}

fn load_pair(path: &Path, store: &dyn Store, current: bool) -> Result<(String, KeyPair)> {
    let text = read(path)?;
    let jwt = creds_jwt(&text).with_context(|| format!("no user JWT in {}", path.display()))?;
    if current {
        super::require_current(jwt).with_context(|| format!("credentials {}", path.display()))?;
    }
    let key = match seed_of(&text) {
        Some(Seed::File(seed)) => {
            KeyPair::from_seed(seed).map_err(|e| anyhow!("the seed in {}: {e}", path.display()))?
        }
        Some(Seed::Stored(public)) => {
            let named = Finding::from_jwt(jwt).with_context(|| format!("credentials {}", path.display()))?.key;
            if named != public {
                bail!("{} name the stored key {public}, not the key {named} of their user JWT", path.display());
            }
            let seed = store
                .get(public)
                .with_context(|| {
                    format!("reading the seed of {} ({public}) from the OS credential store", path.display())
                })?
                .with_context(|| {
                    format!(
                        "the OS credential store holds no seed for {public}, which {} name: restore it from a backup \
                         of the store, or have the credentials issued again",
                        path.display()
                    )
                })?;
            let key = KeyPair::from_seed(seed.trim())
                .map_err(|e| anyhow!("the seed stored for {public} ({}): {e}", path.display()))?;
            if key.public_key() != public {
                bail!("the OS credential store holds the seed of another key under {public} ({})", path.display());
            }
            key
        }
        None => bail!("no seed in {}, nor the key of one in the OS credential store", path.display()),
    };
    Ok((jwt.to_owned(), key))
}

/// The encryption key of the `.creds` file at `path`, whose seed is in the file or in `store`, if its user JWT binds
/// one ([`ants_proto::DeviceKey::tag`]). A seed of another key than the JWT's, a missing seed, a seed the JWT does not bind and a
/// store that cannot be read are errors; none names the seed.
pub fn load_xkey(path: &Path, store: &dyn Store) -> Result<Option<XKey>> {
    let text = read(path)?;
    let bound = Finding::from_creds(&text).with_context(|| format!("credentials {}", path.display()))?.xkey;
    let (seed, bound) = match (xkey_of(&text), bound) {
        (None, None) => return Ok(None),
        (None, Some(bound)) => bail!(
            "no seed of the encryption key {bound} in {}, nor the key of one in the OS credential store",
            path.display()
        ),
        (Some(_), None) => bail!("{} hold an encryption key their user JWT does not bind", path.display()),
        (Some(Seed::File(seed)), Some(bound)) => (seed.to_owned(), bound),
        (Some(Seed::Stored(public)), Some(bound)) => {
            let seed = store
                .get(public)
                .with_context(|| format!("reading the encryption key seed of {} ({public})", path.display()))?
                .with_context(|| {
                    format!("the OS credential store holds no seed for {public}, which {} name", path.display())
                })?;
            (seed, bound)
        }
    };
    let key =
        XKey::from_seed(seed.trim()).map_err(|e| anyhow!("the encryption key seed of {}: {e}", path.display()))?;
    if key.public_key() != bound.as_str() {
        bail!("the encryption key seed of {} is not that of the key {bound} their user JWT binds", path.display());
    }
    Ok(Some(key))
}

#[cfg(test)]
mod tests {
    use ants_proto::{DeviceId, DeviceKey, PERMISSIONS_VERSION, Permissions, Role};
    use data_encoding::BASE64URL_NOPAD;

    use super::super::tests::{claims, p};
    use super::*;

    #[test]
    fn a_stored_seed_loads_only_for_the_key_its_jwt_names() {
        let dir = ants_test_support::scratch_dir("creds-load");
        let (path, store) = (dir.join("alice.creds"), keystore::Memory::default());
        let (user, other) = (KeyPair::new_user(), KeyPair::new_user());
        let (key, seed) = (user.public_key(), user.seed().unwrap());
        let tags = [PERMISSIONS_VERSION.tag(), DeviceId::generate().tag()];
        let mut named = claims("alice", &Permissions::for_user(&p("alice"), Role::Human), &tags, None);
        named["sub"] = key.clone().into();
        let jwt = format!("e30.{}.sig", BASE64URL_NOPAD.encode(named.to_string().as_bytes()));
        let load = |text: String| {
            std::fs::write(&path, text).unwrap();
            load(&path, &store).map(|(jwt, key)| (jwt, key.public_key())).map_err(|e| format!("{e:#}"))
        };

        assert_eq!(load(text(&jwt, &seed)), Ok((jwt.clone(), key.clone())));
        let err = load(stored_text(&jwt, &key)).unwrap_err();
        assert!(err.contains("holds no seed") && err.contains("backup"), "{err}");
        store.set(&key, &seed).unwrap();
        assert_eq!(load(stored_text(&jwt, &key)), Ok((jwt.clone(), key.clone())));
        let err = load(stored_text(&jwt, &other.public_key())).unwrap_err();
        assert!(err.contains("not the key"), "{err}");
        store.lock();
        let err = load(stored_text(&jwt, &key)).unwrap_err();
        assert!(err.contains("locked") && !err.contains(&seed), "{err}");
        store.unlock();
        store.set(&key, &other.seed().unwrap()).unwrap();
        let err = load(stored_text(&jwt, &key)).unwrap_err();
        assert!(err.contains("another key"), "{err}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_encryption_key_loads_only_as_the_jwt_binds_it() {
        let dir = ants_test_support::scratch_dir("creds-xkey");
        let (path, store) = (dir.join("alice.creds"), keystore::Memory::default());
        let (user, xkey, other) = (KeyPair::new_user(), XKey::new(), XKey::new());
        let (seed, xseed) = (user.seed().unwrap(), xkey.seed().unwrap());
        let jwt = |xkey: Option<&XKey>| {
            let mut tags = vec![PERMISSIONS_VERSION.tag(), DeviceId::generate().tag()];
            tags.extend(xkey.map(|x| x.public_key().parse::<DeviceKey>().unwrap().tag()));
            let mut named = claims("alice", &Permissions::for_user(&p("alice"), Role::Human), &tags, None);
            named["sub"] = user.public_key().into();
            format!("e30.{}.sig", BASE64URL_NOPAD.encode(named.to_string().as_bytes()))
        };
        let (bound, unbound) = (jwt(Some(&xkey)), jwt(None));
        let load = |text: String| {
            std::fs::write(&path, text).unwrap();
            load_xkey(&path, &store).map(|key| key.map(|key| key.public_key())).map_err(|e| format!("{e:#}"))
        };

        let file = text(&bound, &seed) + &xkey_block(Seed::File(&xseed));
        assert_eq!(xkey_of(&file), Some(Seed::File(xseed.as_str())));
        assert_eq!(seed_of(&file), Some(Seed::File(seed.as_str())), "the NKey seed stays the one nats tools read");
        assert_eq!(load(file), Ok(Some(xkey.public_key())));
        assert_eq!(load(text(&unbound, &seed)), Ok(None));
        let err = load(text(&bound, &seed)).unwrap_err();
        assert!(err.contains("no seed of the encryption key"), "{err}");
        let err = load(text(&unbound, &seed) + &xkey_block(Seed::File(&xseed))).unwrap_err();
        assert!(err.contains("does not bind"), "{err}");
        let err = load(text(&bound, &seed) + &xkey_block(Seed::File(&other.seed().unwrap()))).unwrap_err();
        assert!(err.contains("not that of the key") && !err.contains(&xseed), "{err}");

        let stored = stored_text(&bound, &user.public_key()) + &xkey_block(Seed::Stored(&xkey.public_key()));
        assert!(load(stored.clone()).unwrap_err().contains("holds no seed"));
        store.set(&xkey.public_key(), &xseed).unwrap();
        assert_eq!(load(stored), Ok(Some(xkey.public_key())));
        std::fs::remove_dir_all(dir).unwrap();
    }
}
