//! Credentials past `ants-server auth` issuing them: enrollment and renewal asked over NATS and the approver answering them,
//! the registry of issued keys and its listings, revoking them and pushing the account that carries the revocations,
//! seeds kept in the OS credential store, and the passphrase-encrypted backup of the account keys.

pub(crate) mod age;
pub(crate) mod approver;
pub(crate) mod backup;
pub mod devices;
pub(crate) mod enroll;
pub(crate) mod host;
pub mod issued;
pub(crate) mod keys;
pub(crate) mod listing;
pub mod push;
pub(crate) mod renew;
pub mod report;
pub mod revoke;

pub use host::check_url as check_revocation_url;
