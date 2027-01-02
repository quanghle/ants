//! Platform reads of the existing Ants OS-store convention, with no unlock or consent interaction.

use crate::Error;

pub(crate) struct Os;

#[cfg(all(target_os = "linux", test))]
mod linux_tests;

impl super::Store for Os {
    fn get(&self, key: &str) -> Result<Option<String>, Error> {
        platform::get(key)
    }
}

#[cfg(target_os = "macos")]
mod platform {
    use std::sync::{Mutex, MutexGuard};

    use core_foundation::array::CFArray;
    use core_foundation::base::{Boolean, CFType, CFTypeRef, OSStatus, TCFType};
    use core_foundation::boolean::CFBoolean;
    use core_foundation::data::CFData;
    use core_foundation::dictionary::CFDictionary;
    use core_foundation::string::{CFString, CFStringRef};
    use security_framework_sys::base::{SecKeychainItemRef, SecKeychainRef, errSecItemNotFound};
    use security_framework_sys::item::{
        kSecAttrAccount, kSecAttrService, kSecClass, kSecClassGenericPassword, kSecMatchSearchList, kSecReturnData,
        kSecReturnRef, kSecUseAuthenticationUI,
    };
    use security_framework_sys::keychain::{
        SecKeychainGetUserInteractionAllowed, SecKeychainSetUserInteractionAllowed,
    };
    use security_framework_sys::keychain_item::SecItemCopyMatching;

    use super::Error;

    static INTERACTION: Mutex<()> = Mutex::new(());

    unsafe extern "C" {
        static kSecUseAuthenticationUIFail: CFStringRef;
        fn SecKeychainGetStatus(keychain: SecKeychainRef, status: *mut u32) -> OSStatus;
        fn SecKeychainItemCopyKeychain(item: SecKeychainItemRef, keychain: *mut SecKeychainRef) -> OSStatus;
    }

    pub(super) fn get(key: &str) -> Result<Option<String>, Error> {
        get_in(key, None)
    }

    fn get_in(key: &str, keychain: Option<&CFType>) -> Result<Option<String>, Error> {
        let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut interaction = Interaction::disable(&lock)?;
        let result = lookup(key, keychain);
        interaction.restore()?;
        result
    }

    struct Interaction<'a> {
        previous: Boolean,
        pending: bool,
        _lock: &'a MutexGuard<'a, ()>,
    }

    impl<'a> Interaction<'a> {
        fn disable(lock: &'a MutexGuard<'a, ()>) -> Result<Self, Error> {
            let mut previous = 0;
            // SAFETY: previous is a live Boolean output, protected by the process-wide interaction lock.
            if unsafe { SecKeychainGetUserInteractionAllowed(&mut previous) } != 0 {
                return Err(Error::Unavailable);
            }
            let mut interaction = Self { previous, pending: false, _lock: lock };
            if previous != 0 {
                // SAFETY: setting a Boolean is safe; the lock serializes all our legacy lookups.
                if unsafe { SecKeychainSetUserInteractionAllowed(0) } != 0 {
                    return Err(Error::Unavailable);
                }
                interaction.pending = true;
            }
            Ok(interaction)
        }

        fn restore(&mut self) -> Result<(), Error> {
            if self.pending {
                // SAFETY: the lock is still held and the previous value came from the framework.
                if unsafe { SecKeychainSetUserInteractionAllowed(self.previous) } != 0 {
                    return Err(Error::Unavailable);
                }
                self.pending = false;
            }
            Ok(())
        }
    }

    impl Drop for Interaction<'_> {
        fn drop(&mut self) {
            if self.pending {
                let _ = self.restore();
            }
        }
    }

    fn query(key: &str, keychain: Option<&CFType>, reference: bool) -> CFDictionary<CFString, CFType> {
        // SAFETY: callers pass only immutable framework CFString constants.
        let field = |value| unsafe { CFString::wrap_under_get_rule(value) };
        // SAFETY: these are immutable framework CFString constants, valid for the process lifetime.
        let mut pairs = unsafe {
            vec![
                (field(kSecClass), field(kSecClassGenericPassword).into_CFType()),
                (field(kSecAttrService), CFString::from_static_string(ants_native::SERVICE).into_CFType()),
                (field(kSecAttrAccount), CFString::new(key).into_CFType()),
                (field(if reference { kSecReturnRef } else { kSecReturnData }), CFBoolean::true_value().into_CFType()),
            ]
        };
        if !reference {
            // The legacy ref lookup needs to work while locked; the interaction guard covers it without this flag.
            // SAFETY: these are immutable framework CFString constants.
            pairs.push(unsafe { (field(kSecUseAuthenticationUI), field(kSecUseAuthenticationUIFail).into_CFType()) });
        }
        if let Some(keychain) = keychain {
            // SAFETY: kSecMatchSearchList is an immutable framework constant.
            let list = unsafe { field(kSecMatchSearchList) };
            pairs.push((list, CFArray::from_CFTypes(std::slice::from_ref(keychain)).into_CFType()));
        }
        CFDictionary::<CFString, CFType>::from_CFType_pairs(&pairs)
    }

    fn lookup(key: &str, keychain: Option<&CFType>) -> Result<Option<String>, Error> {
        let query = query(key, keychain, false);
        let mut result: CFTypeRef = std::ptr::null();
        // SAFETY: the query is a live CFDictionary; on success the returned CFData is owned and released below.
        let status = unsafe { SecItemCopyMatching(query.as_concrete_TypeRef(), &mut result) };
        if status == errSecItemNotFound {
            return Ok(None);
        }
        if status != 0 {
            return Err(failure(status, key, keychain));
        }
        if result.is_null() {
            return Err(Error::Unavailable);
        }
        // SAFETY: kSecReturnData requests CFData; SecItemCopyMatching returned an owned object on success.
        let data = unsafe { CFData::wrap_under_create_rule(result.cast()) };
        String::from_utf8(data.bytes().to_vec()).map(Some).map_err(|_| Error::Invalid)
    }

    fn failure(status: i32, key: &str, keychain: Option<&CFType>) -> Error {
        match status {
            // Cancellation can also report a legacy ACL or keychain lock; inspect the item before classifying.
            -128 | -25308 | -25293 | -60007 => auth_failure(key, keychain, true),
            -60008 => auth_failure(key, keychain, false),
            -25291 | -25307 => Error::Unavailable,
            _ => Error::Unavailable,
        }
    }

    fn unlocked(keychain: SecKeychainRef) -> Option<bool> {
        let mut status = 0;
        // SAFETY: keychain is a live reference (or null for default); status is a live u32 output.
        (unsafe { SecKeychainGetStatus(keychain, &mut status) } == 0).then_some(status & 1 != 0)
    }

    fn auth_failure(key: &str, keychain: Option<&CFType>, authorization: bool) -> Error {
        let query = query(key, keychain, true);
        let mut item: CFTypeRef = std::ptr::null();
        // SAFETY: query is live and a successful reference lookup returns an owned item, released below.
        let status = unsafe { SecItemCopyMatching(query.as_concrete_TypeRef(), &mut item) };
        if status != 0 || item.is_null() {
            return Error::Unavailable;
        }
        // SAFETY: the successful ref lookup returned an owned legacy keychain item.
        let item = unsafe { CFType::wrap_under_create_rule(item) };
        let mut keychain: SecKeychainRef = std::ptr::null_mut();
        // SAFETY: item is live; a successful call returns an owned keychain, released below.
        let status = unsafe { SecKeychainItemCopyKeychain(item.as_CFTypeRef().cast_mut().cast(), &mut keychain) };
        if status != 0 || keychain.is_null() {
            return Error::Unavailable;
        }
        // SAFETY: the successful lookup returned an owned keychain.
        let keychain = unsafe { CFType::wrap_under_create_rule(keychain.cast()) };
        match unlocked(keychain.as_CFTypeRef().cast_mut().cast()) {
            Some(true) if authorization => Error::Denied,
            Some(false) => Error::Locked,
            _ => Error::Unavailable,
        }
    }

    #[cfg(test)]
    mod tests {
        use std::ffi::CString;
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{Arc, mpsc};
        use std::time::{Duration, Instant};

        use core_foundation::array::CFArrayRef;
        use security_framework_sys::base::{SecAccessRef, SecKeychainRef, errSecSuccess};
        use security_framework_sys::item::{kSecUseKeychain, kSecValueData};
        use security_framework_sys::keychain::{SecKeychainCreate, SecKeychainUnlock};
        use security_framework_sys::keychain_item::SecItemAdd;

        use super::*;

        static NEXT: AtomicU64 = AtomicU64::new(0);
        static TEST: Mutex<()> = Mutex::new(());

        #[derive(Clone, Default)]
        struct Progress(Arc<Mutex<&'static str>>);

        impl Progress {
            fn set(&self, phase: &'static str) {
                *self.0.lock().unwrap() = phase;
            }

            fn get(&self) -> &'static str {
                *self.0.lock().unwrap()
            }
        }

        unsafe extern "C" {
            static kSecAttrAccess: CFStringRef;
            fn SecAccessCreate(descriptor: CFStringRef, trusted: CFArrayRef, access: *mut SecAccessRef) -> OSStatus;
            fn SecKeychainLock(keychain: SecKeychainRef) -> OSStatus;
            fn SecKeychainDelete(keychain: SecKeychainRef) -> OSStatus;
        }

        struct Keychain {
            path: PathBuf,
            keychain: CFType,
            progress: Progress,
        }

        impl Keychain {
            fn new(progress: &Progress) -> Self {
                let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut interaction = Interaction::disable(&lock).unwrap();
                progress.set("SecKeychainCreate");
                let path = std::env::temp_dir().join(format!(
                    "ants-device-keychain-{}-{}.keychain-db",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
                let path_string = CString::new(path.to_str().unwrap()).unwrap();
                let password = CString::new("ants-device-test-only").unwrap();
                let length = u32::try_from(password.as_bytes().len()).unwrap();
                let mut keychain: SecKeychainRef = std::ptr::null_mut();
                // SAFETY: the path and password are live C strings; creation returns an owned keychain.
                let status = unsafe {
                    SecKeychainCreate(
                        path_string.as_ptr(),
                        length,
                        password.as_ptr().cast(),
                        0,
                        std::ptr::null_mut(),
                        &mut keychain,
                    )
                };
                assert_eq!(status, errSecSuccess, "isolated keychain create");
                progress.set("SecKeychainUnlock");
                // SAFETY: successful creation returned an owned keychain.
                let keychain = unsafe { CFType::wrap_under_create_rule(keychain.cast()) };
                // SAFETY: the password is live and the keychain is owned.
                let status = unsafe {
                    SecKeychainUnlock(keychain.as_CFTypeRef().cast_mut().cast(), length, password.as_ptr().cast(), 1)
                };
                assert_eq!(status, errSecSuccess, "isolated keychain unlock");
                interaction.restore().unwrap();
                Self { path, keychain, progress: progress.clone() }
            }

            fn add(&self, key: &str, trusted: bool) {
                let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut interaction = Interaction::disable(&lock).unwrap();
                let mut allowed = 1;
                // SAFETY: allowed is a live Boolean output.
                assert_eq!(unsafe { SecKeychainGetUserInteractionAllowed(&mut allowed) }, errSecSuccess);
                assert_eq!(allowed, 0, "fixture must not prompt while adding legacy items");
                // SAFETY: these are immutable framework CFString constants.
                let field = |value| unsafe { CFString::wrap_under_get_rule(value) };
                let data = CFData::from_buffer(b"sentinel-seed");
                // SAFETY: these are immutable framework CFString constants, valid for the process lifetime.
                let mut pairs = unsafe {
                    vec![
                        (field(kSecClass), field(kSecClassGenericPassword).into_CFType()),
                        (field(kSecAttrService), CFString::from_static_string(ants_native::SERVICE).into_CFType()),
                        (field(kSecAttrAccount), CFString::new(key).into_CFType()),
                        (field(kSecValueData), data.into_CFType()),
                        (field(kSecUseKeychain), self.keychain.clone()),
                        // An empty trusted list would otherwise allow SecItemAdd to request consent.
                        (field(kSecUseAuthenticationUI), field(kSecUseAuthenticationUIFail).into_CFType()),
                    ]
                };
                if !trusted {
                    let trusted = CFArray::<CFType>::from_CFTypes(&[]);
                    let descriptor = CFString::from_static_string("ants-device test");
                    let mut access: SecAccessRef = std::ptr::null_mut();
                    self.progress.set("SecAccessCreate (empty trusted application list)");
                    // SAFETY: descriptor and trusted list are live; success returns an owned SecAccess reference.
                    let status = unsafe {
                        SecAccessCreate(descriptor.as_concrete_TypeRef(), trusted.as_concrete_TypeRef(), &mut access)
                    };
                    assert_eq!(status, errSecSuccess, "empty trusted application list");
                    // SAFETY: successful creation returned an owned access object.
                    let access = unsafe { CFType::wrap_under_create_rule(access.cast()) };
                    // SAFETY: kSecAttrAccess is an immutable framework constant.
                    pairs.push(unsafe { (field(kSecAttrAccess), access) });
                }
                let query = CFDictionary::<CFString, CFType>::from_CFType_pairs(&pairs);
                self.progress.set(if trusted { "SecItemAdd (trusted)" } else { "SecItemAdd (untrusted)" });
                // SAFETY: query is live; no result is requested.
                assert_eq!(unsafe { SecItemAdd(query.as_concrete_TypeRef(), std::ptr::null_mut()) }, errSecSuccess);
                interaction.restore().unwrap();
            }

            fn lock(&self) {
                let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut interaction = Interaction::disable(&lock).unwrap();
                self.progress.set("SecKeychainLock");
                // SAFETY: the keychain is live and owned by this fixture.
                assert_eq!(unsafe { SecKeychainLock(self.keychain.as_CFTypeRef().cast_mut().cast()) }, errSecSuccess);
                interaction.restore().unwrap();
            }

            fn state(&self) -> (OSStatus, u32) {
                let mut status = 0;
                // SAFETY: the fixture owns the keychain and status is a live output.
                let result =
                    unsafe { SecKeychainGetStatus(self.keychain.as_CFTypeRef().cast_mut().cast(), &mut status) };
                (result, status)
            }
        }

        impl Drop for Keychain {
            fn drop(&mut self) {
                let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let mut interaction = Interaction::disable(&lock);
                self.progress.set("SecKeychainDelete");
                // SAFETY: the keychain is still owned and live; deletion does not release its CF reference.
                let status = unsafe { SecKeychainDelete(self.keychain.as_CFTypeRef().cast_mut().cast()) };
                if status != errSecSuccess {
                    let _ = std::fs::remove_file(&self.path);
                }
                if let Ok(interaction) = &mut interaction {
                    let _ = interaction.restore();
                }
            }
        }

        #[test]
        fn no_interaction_lookup_reads_and_bounds_legacy_locked_and_untrusted_items() {
            let _test = TEST.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            bounded(exercise_keychain);
        }

        fn bounded(exercise: impl FnOnce(&Progress) + Send + 'static) {
            let progress = Progress::default();
            let worker_progress = progress.clone();
            let (tx, rx) = mpsc::channel();
            let worker = std::thread::spawn(move || {
                exercise(&worker_progress);
                let _ = tx.send(());
            });
            let timeout = Duration::from_secs(30);
            let start = Instant::now();
            match rx.recv_timeout(timeout) {
                Ok(()) => worker.join().unwrap(),
                Err(mpsc::RecvTimeoutError::Disconnected) => worker.join().unwrap(),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    panic!("keychain test exceeded {timeout:?} at {} (elapsed {:?})", progress.get(), start.elapsed());
                }
            }
        }

        fn exercise_keychain(progress: &Progress) {
            let keychain = Keychain::new(progress);
            let key = nkeys::KeyPair::new_user().public_key();
            let mut previous = 0;
            progress.set("SecKeychainGetUserInteractionAllowed (initial)");
            // SAFETY: previous is a live Boolean output.
            assert_eq!(unsafe { SecKeychainGetUserInteractionAllowed(&mut previous) }, errSecSuccess);
            assert_eq!(keychain.state().0, errSecSuccess);
            assert_ne!(keychain.state().1 & 1, 0);
            progress.set("get_in (missing)");
            assert_eq!(get_in(&key, Some(&keychain.keychain)), Ok(None));
            keychain.add(&key, true);
            progress.set("get_in (trusted)");
            assert_eq!(get_in(&key, Some(&keychain.keychain)), Ok(Some("sentinel-seed".to_owned())));
            let denied = nkeys::KeyPair::new_user().public_key();
            keychain.add(&denied, false);
            progress.set("get_in (untrusted)");
            raw_lookup("untrusted", &denied, &keychain);
            assert_eq!(get_in(&denied, Some(&keychain.keychain)), Err(Error::Denied));
            keychain.lock();
            assert_eq!(keychain.state().0, errSecSuccess);
            assert_eq!(keychain.state().1 & 1, 0);
            progress.set("get_in (locked)");
            raw_lookup("locked trusted", &key, &keychain);
            assert_eq!(get_in(&key, Some(&keychain.keychain)), Err(Error::Locked));
            progress.set("get_in (locked untrusted)");
            raw_lookup("locked untrusted", &denied, &keychain);
            assert_eq!(get_in(&denied, Some(&keychain.keychain)), Err(Error::Locked));
            let mut after = 0;
            // SAFETY: after is a live Boolean output.
            assert_eq!(unsafe { SecKeychainGetUserInteractionAllowed(&mut after) }, errSecSuccess);
            assert_eq!(after, previous);
            struct Restore(Boolean);
            impl Drop for Restore {
                fn drop(&mut self) {
                    // SAFETY: the value is the earlier framework Boolean, restored even when an assertion panics.
                    let _ = unsafe { SecKeychainSetUserInteractionAllowed(self.0) };
                }
            }
            let _restore = Restore(previous);
            // SAFETY: false is a valid Boolean for disabling optional UI.
            assert_eq!(unsafe { SecKeychainSetUserInteractionAllowed(0) }, errSecSuccess);
            progress.set("get_in (already disabled)");
            assert_eq!(get_in(&key, Some(&keychain.keychain)), Err(Error::Locked));
            // SAFETY: after is a live Boolean output.
            assert_eq!(unsafe { SecKeychainGetUserInteractionAllowed(&mut after) }, errSecSuccess);
            assert_eq!(after, 0);
        }

        fn raw_lookup(label: &str, key: &str, keychain: &Keychain) -> (OSStatus, OSStatus, Option<OSStatus>) {
            let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut interaction = Interaction::disable(&lock).unwrap();
            let mut data = std::ptr::null();
            let query_data = query(key, Some(&keychain.keychain), false);
            // SAFETY: the query and data output are live; the successful result is released below.
            let data_status = unsafe { SecItemCopyMatching(query_data.as_concrete_TypeRef(), &mut data) };
            if data_status == errSecSuccess && !data.is_null() {
                // SAFETY: a successful lookup returned an owned data object.
                unsafe { core_foundation::base::CFRelease(data) };
            }
            let mut item = std::ptr::null();
            let query_reference = query(key, Some(&keychain.keychain), true);
            // SAFETY: the query and item output are live; the successful result is released below.
            let reference_status = unsafe { SecItemCopyMatching(query_reference.as_concrete_TypeRef(), &mut item) };
            let mut item_keychain_status = None;
            if reference_status == errSecSuccess && !item.is_null() {
                let mut item_keychain = std::ptr::null_mut();
                // SAFETY: the reference was returned by a successful lookup; the keychain output is live.
                let status = unsafe { SecKeychainItemCopyKeychain(item.cast_mut().cast(), &mut item_keychain) };
                item_keychain_status = Some(status);
                if status == errSecSuccess && !item_keychain.is_null() {
                    // SAFETY: a successful copy returned an owned keychain.
                    unsafe { core_foundation::base::CFRelease(item_keychain.cast()) };
                }
                // SAFETY: a successful lookup returned an owned reference.
                unsafe { core_foundation::base::CFRelease(item) };
            }
            interaction.restore().unwrap();
            eprintln!(
                "{label}: data={data_status}, reference={reference_status}, item_keychain={item_keychain_status:?}, keychain={:?}",
                keychain.state()
            );
            (data_status, reference_status, item_keychain_status)
        }

        fn guarded_failure(status: OSStatus, key: &str, keychain: &Keychain) -> Error {
            let lock = INTERACTION.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut interaction = Interaction::disable(&lock).unwrap();
            let result = failure(status, key, Some(&keychain.keychain));
            interaction.restore().unwrap();
            result
        }

        #[test]
        fn canceled_lookup_uses_the_keychain_to_distinguish_locked_from_denied() {
            let _test = TEST.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            bounded(exercise_canceled);
        }

        fn exercise_canceled(progress: &Progress) {
            let keychain = Keychain::new(progress);
            let key = nkeys::KeyPair::new_user().public_key();
            keychain.add(&key, true);
            let denied = nkeys::KeyPair::new_user().public_key();
            keychain.add(&denied, false);
            assert_eq!(keychain.state().0, errSecSuccess);
            assert_ne!(keychain.state().1 & 1, 0);
            progress.set("raw_lookup (canceled trusted)");
            assert_eq!(
                raw_lookup("canceled trusted", &key, &keychain),
                (errSecSuccess, errSecSuccess, Some(errSecSuccess))
            );
            progress.set("failure (canceled unlocked)");
            assert_eq!(guarded_failure(-128, &key, &keychain), Error::Denied);
            assert_eq!(guarded_failure(-128, &denied, &keychain), Error::Denied);
            assert_eq!(guarded_failure(-128, "missing", &keychain), Error::Unavailable);
            keychain.lock();
            assert_eq!(keychain.state().0, errSecSuccess);
            assert_eq!(keychain.state().1 & 1, 0);
            progress.set("raw_lookup (canceled locked trusted)");
            assert_eq!(raw_lookup("canceled locked trusted", &key, &keychain).1, errSecSuccess);
            progress.set("failure (canceled locked)");
            assert_eq!(guarded_failure(-128, &key, &keychain), Error::Locked);
            assert_eq!(guarded_failure(-128, &denied, &keychain), Error::Locked);
            assert_eq!(guarded_failure(-25308, "missing", &keychain), Error::Unavailable);
            assert_eq!(guarded_failure(-60008, "missing", &keychain), Error::Unavailable);
            assert_eq!(guarded_failure(-25291, &key, &keychain), Error::Unavailable);
            assert_eq!(guarded_failure(-25307, &key, &keychain), Error::Unavailable);
            assert_eq!(guarded_failure(-1, &key, &keychain), Error::Unavailable);
        }
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    use dbus::Path;
    use dbus::arg::{Dict, Variant};
    use dbus::blocking::{Connection, Proxy};

    use super::Error;

    const ROOT: &str = "/org/freedesktop/secrets";
    const BUS: &str = "org.freedesktop.secrets";
    const IFACE: &str = "org.freedesktop.Secret";

    type Secret = (Path<'static>, Vec<u8>, Vec<u8>, String);
    type Secrets = HashMap<Path<'static>, Secret>;

    struct CollectionState {
        unlocked: bool,
        locked: bool,
    }

    pub(super) fn get(key: &str) -> Result<Option<String>, Error> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let connection = Connection::new_session().map_err(failure)?;
        get_in(&connection, key, deadline)
    }

    fn call<R: dbus::arg::ReadAll, A: dbus::arg::AppendAll>(
        connection: &Connection,
        path: &str,
        interface: &str,
        method: &str,
        args: A,
        deadline: Instant,
    ) -> Result<R, Error> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(Error::Unavailable);
        }
        let path = Path::new(path).map_err(|_| Error::Unavailable)?;
        Proxy::new(BUS, path, remaining, connection).method_call(interface, method, args).map_err(failure)
    }

    fn failure(error: dbus::Error) -> Error {
        match error.name().unwrap_or_default() {
            "org.freedesktop.Secret.Error.NoSuchObject" | "org.freedesktop.Secret.Error.NoSuchItem" => {
                Error::MissingKey
            }
            "org.freedesktop.Secret.Error.IsLocked" => Error::Locked,
            "org.freedesktop.DBus.Error.AccessDenied" | "org.freedesktop.Secret.Error.AccessDenied" => Error::Denied,
            _ => Error::Unavailable,
        }
    }

    fn property<R: dbus::arg::Arg + for<'a> dbus::arg::Get<'a> + 'static>(
        connection: &Connection,
        path: &str,
        interface: &str,
        member: &str,
        deadline: Instant,
    ) -> Result<R, Error> {
        let (value,): (Variant<R>,) =
            call(connection, path, "org.freedesktop.DBus.Properties", "Get", (interface, member), deadline)?;
        Ok(value.0)
    }

    fn collection_state(connection: &Connection, deadline: Instant) -> Result<CollectionState, Error> {
        let collections: Vec<Path<'static>> =
            property(connection, ROOT, &format!("{IFACE}.Service"), "Collections", deadline)?;
        let mut state = CollectionState { unlocked: false, locked: false };
        for collection in collections {
            if property::<bool>(connection, &collection, &format!("{IFACE}.Collection"), "Locked", deadline)? {
                state.locked = true;
            } else {
                state.unlocked = true;
            }
        }
        Ok(state)
    }

    pub(super) fn get_in(connection: &Connection, key: &str, deadline: Instant) -> Result<Option<String>, Error> {
        let state = collection_state(connection, deadline)?;
        if !state.unlocked {
            return if state.locked { Err(Error::Locked) } else { Ok(None) };
        }
        let attrs = Dict::new([("service", ants_native::SERVICE), ("account", key)]);
        let (unlocked, locked): (Vec<Path<'static>>, Vec<Path<'static>>) =
            call(connection, ROOT, &format!("{IFACE}.Service"), "SearchItems", (attrs,), deadline)?;
        if unlocked.len() + locked.len() > 1 {
            return Err(Error::Ambiguous);
        }
        if unlocked.is_empty() {
            return if !locked.is_empty() || collection_state(connection, deadline)?.locked {
                Err(Error::Locked)
            } else {
                Ok(None)
            };
        }
        let item = &unlocked[0];
        let (_output, session): (Variant<String>, Path<'static>) =
            call(connection, ROOT, &format!("{IFACE}.Service"), "OpenSession", ("plain", Variant("")), deadline)?;
        let items = [item.clone()];
        let result: Result<(Secrets,), Error> = call(
            connection,
            ROOT,
            &format!("{IFACE}.Service"),
            "GetSecrets",
            (items.as_slice(), session.clone()),
            deadline,
        );
        let close: Result<(), Error> = call(connection, &session, &format!("{IFACE}.Session"), "Close", (), deadline);
        let (secrets,) = result?;
        close?;
        if secrets.len() != 1 {
            return Err(Error::Unavailable);
        }
        let (returned, parameters, secret, _) = secrets.get(item).ok_or(Error::Unavailable)?;
        if returned != &session || !parameters.is_empty() {
            return Err(Error::Unavailable);
        }
        String::from_utf8(secret.clone()).map(Some).map_err(|_| Error::Invalid)
    }
}

#[cfg(windows)]
mod platform {
    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_NO_SUCH_LOGON_SESSION, ERROR_NOT_FOUND, GetLastError,
    };
    use windows_sys::Win32::Security::Credentials::{CRED_TYPE_GENERIC, CREDENTIALW, CredFree, CredReadW};

    use super::Error;

    pub(super) fn get(key: &str) -> Result<Option<String>, Error> {
        let target: Vec<_> = format!("ants:{key}").encode_utf16().chain([0]).collect();
        let mut credential: *mut CREDENTIALW = std::ptr::null_mut();
        // SAFETY: target is NUL-terminated and outlives the call; a successful read returns an owned credential.
        if unsafe { CredReadW(target.as_ptr(), CRED_TYPE_GENERIC, 0, &mut credential) } == 0 {
            // SAFETY: GetLastError has no preconditions; it reads the status of the failed call.
            return failure(unsafe { GetLastError() });
        }
        if credential.is_null() {
            return Err(Error::Unavailable);
        }
        // SAFETY: the API returned a credential; its blob is copied before freeing the owned allocation.
        let bytes = unsafe {
            let value = &*credential;
            let bytes = if value.CredentialBlob.is_null() || value.CredentialBlobSize == 0 {
                Ok(Vec::new())
            } else {
                usize::try_from(value.CredentialBlobSize)
                    .map(|length| std::slice::from_raw_parts(value.CredentialBlob, length).to_vec())
                    .map_err(|_| Error::Unavailable)
            };
            CredFree(credential.cast());
            bytes
        }?;
        String::from_utf8(bytes).map(Some).map_err(|_| Error::Invalid)
    }

    fn failure(status: u32) -> Result<Option<String>, Error> {
        match status {
            ERROR_NOT_FOUND => Ok(None),
            ERROR_NO_SUCH_LOGON_SESSION => Err(Error::Locked),
            ERROR_ACCESS_DENIED => Err(Error::Denied),
            _ => Err(Error::Unavailable),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use windows_sys::Win32::Security::Credentials::{CRED_PERSIST_SESSION, CredDeleteW, CredWriteW};

        #[test]
        fn credential_manager_reads_an_ants_format_entry_and_missing_after_cleanup() {
            let key = nkeys::KeyPair::new_user().public_key();
            let target: Vec<_> = format!("ants:{key}").encode_utf16().chain([0]).collect();
            let user: Vec<_> = key.encode_utf16().chain([0]).collect();
            let value = b"sentinel-seed";
            let credential = CREDENTIALW {
                Type: CRED_TYPE_GENERIC,
                TargetName: target.as_ptr().cast_mut(),
                UserName: user.as_ptr().cast_mut(),
                CredentialBlobSize: u32::try_from(value.len()).unwrap(),
                CredentialBlob: value.as_ptr().cast_mut(),
                Persist: CRED_PERSIST_SESSION,
                ..Default::default()
            };
            assert_eq!(get(&key), Ok(None));
            // SAFETY: target and user are NUL-terminated; the blob and structure live for the call.
            assert_ne!(unsafe { CredWriteW(&credential, 0) }, 0);
            let result = get(&key);
            // SAFETY: target is NUL-terminated and remains live for the call.
            assert_ne!(unsafe { CredDeleteW(target.as_ptr(), CRED_TYPE_GENERIC, 0) }, 0);
            assert_eq!(result, Ok(Some("sentinel-seed".to_owned())));
            assert_eq!(get(&key), Ok(None));
        }

        #[test]
        fn credential_manager_rejects_invalid_blob_and_cleans_up() {
            let key = nkeys::KeyPair::new_user().public_key();
            let target: Vec<_> = format!("ants:{key}").encode_utf16().chain([0]).collect();
            let user: Vec<_> = key.encode_utf16().chain([0]).collect();
            let value = b"\xffsentinel";
            let credential = CREDENTIALW {
                Type: CRED_TYPE_GENERIC,
                TargetName: target.as_ptr().cast_mut(),
                UserName: user.as_ptr().cast_mut(),
                CredentialBlobSize: u32::try_from(value.len()).unwrap(),
                CredentialBlob: value.as_ptr().cast_mut(),
                Persist: CRED_PERSIST_SESSION,
                ..Default::default()
            };
            assert_eq!(get(&key), Ok(None));
            // SAFETY: strings are NUL-terminated; the blob and structure live for the call.
            assert_ne!(unsafe { CredWriteW(&credential, 0) }, 0);
            let result = get(&key);
            // SAFETY: target remains NUL-terminated and live for the call.
            assert_ne!(unsafe { CredDeleteW(target.as_ptr(), CRED_TYPE_GENERIC, 0) }, 0);
            assert_eq!(result, Err(Error::Invalid));
            assert_eq!(get(&key), Ok(None));
        }

        #[test]
        fn credential_manager_maps_closed_failures_without_backend_text() {
            assert_eq!(failure(ERROR_NOT_FOUND), Ok(None));
            assert_eq!(failure(ERROR_NO_SUCH_LOGON_SESSION), Err(Error::Locked));
            assert_eq!(failure(ERROR_ACCESS_DENIED), Err(Error::Denied));
            assert_eq!(failure(0), Err(Error::Unavailable));
        }
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
mod platform {
    use super::Error;

    pub(super) fn get(_: &str) -> Result<Option<String>, Error> {
        Err(Error::Unsupported)
    }
}
