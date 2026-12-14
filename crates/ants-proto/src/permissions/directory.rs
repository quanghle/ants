//! Read-only access to the accounts bus for a registered service.

use super::{Permissions, ack_subject, flow_control_subject, kv_stream, ordered_consumer_subjects};
use crate::{Error, ids::valid_token};

impl Permissions {
    /// Read the shared directory, the service's credentials and one ordered feed of accounts events.
    /// The accounts consumer's JSON filters select events, not access rights. Credentials use a
    /// subject-filtered create request so the server enforces the service token. Use
    /// `AckPolicy::None` for that consumer. Only the accounts feed can be acknowledged.
    pub fn for_directory_reader(service_id: &str) -> Result<Self, Error> {
        if !valid_token(service_id) {
            return Err(Error::InvalidId { kind: "service", value: service_id.to_owned() });
        }
        let mut publish = Vec::new();
        for bucket in ["ants_directory_handles", "ants_directory_members", "ants_directory_colonies"] {
            let stream = kv_stream(bucket);
            publish.extend([
                format!("$JS.API.STREAM.INFO.{stream}"),
                format!("$JS.API.DIRECT.GET.{stream}"),
                format!("$JS.API.DIRECT.GET.{stream}.>"),
            ]);
            publish.extend(ordered_consumer_subjects(&stream));
        }

        let creds = kv_stream("ants_directory_creds");
        let filter = format!("$KV.ants_directory_creds.{service_id}.>");
        let feed = format!("dir-{service_id}");
        let reader = format!("{feed}-creds");
        let events = "ANTS_ACCOUNTS";
        publish.extend([
            format!("$JS.API.DIRECT.GET.{creds}.{filter}"),
            format!("$JS.API.CONSUMER.CREATE.{creds}.{reader}.{filter}"),
            format!("$JS.API.CONSUMER.CREATE.{events}.{feed}"),
            ack_subject(events, &feed),
            flow_control_subject("*", events),
        ]);
        for (stream, consumer) in [(creds.as_str(), reader), (events, feed)] {
            publish.push(format!("$JS.API.STREAM.INFO.{stream}"));
            for op in ["INFO", "DELETE", "MSG.NEXT"] {
                publish.push(format!("$JS.API.CONSUMER.{op}.{stream}.{consumer}"));
            }
        }
        Ok(Self { publish, subscribe: vec![format!("_INBOX.dir.{service_id}.>")] })
    }
}

#[cfg(test)]
mod tests {
    //! The reader cannot widen its service token or manage streams.

    use super::*;

    #[test]
    fn directory_reader_is_scoped_to_one_service() {
        for invalid in ["", "Hub", "a.b", "*", ">", "-hub", "a b", &"a".repeat(65)] {
            assert!(Permissions::for_directory_reader(invalid).is_err());
        }
        let rights = Permissions::for_directory_reader("hub-2").unwrap();
        assert_eq!(rights.subscribe, ["_INBOX.dir.hub-2.>"]);
        assert_eq!(rights.publish.len(), 34);
        for bucket in ["handles", "members", "colonies"] {
            let stream = format!("KV_ants_directory_{bucket}");
            assert!(rights.publishes(&format!("$JS.API.DIRECT.GET.{stream}")));
            assert!(rights.publishes(&format!("$JS.API.DIRECT.GET.{stream}.$KV.ants_directory_{bucket}.key")));
            for subject in ordered_consumer_subjects(&stream) {
                assert!(rights.publishes(&subject));
            }
        }
        assert!(rights.publishes("$JS.ACK._.hash.ANTS_ACCOUNTS.dir-hub-2.1.2.3"));
        assert!(rights.publishes("$JS.FC._.hash.ANTS_ACCOUNTS.id"));
        for denied in [
            "$JS.API.DIRECT.GET.KV_ants_directory_creds",
            "$JS.API.CONSUMER.CREATE.KV_ants_directory_creds.dir-hub-2-creds",
            "$JS.API.CONSUMER.MSG.NEXT.ANTS_ACCOUNTS.dir-other",
            "$JS.ACK._.hash.ANTS_ACCOUNTS.dir-other.1.2.3",
            "$JS.API.STREAM.CREATE.ANTS_ACCOUNTS",
            "$JS.API.STREAM.UPDATE.ANTS_ACCOUNTS",
            "$JS.API.STREAM.DELETE.ANTS_ACCOUNTS",
            "$JS.API.STREAM.PURGE.ANTS_ACCOUNTS",
            "$KV.ants_directory_creds.hub-2.key",
            "ants.accounts.person.key",
        ] {
            assert!(!rights.publishes(denied), "{denied}");
        }
    }
}
