//! The services of a shared host, subcommands of `ants host` built with the `host` feature: the operator-key service
//! ([`operator`]), the one that holds the key signing the NATS accounts of the colonies on the host, so no other
//! service of the host does.

pub(crate) mod operator;
