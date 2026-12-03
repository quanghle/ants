//! Tests of the colony's settings: trails are required unless the colony's setting or the ant's own key says
//! optional; humans change the settings by compare-and-set; a daemon reads them anew at each attempt's start, with the
//! defaults on a bus without them and those last read while the bus does not answer.

use ants_proto::{ColonySettings, TrailExemption, TrailRule};
use ants_test_support::{NatsServer, user as p};

use super::*;
use crate::bus;

#[test]
fn any_switch_saying_optional_exempts_the_colony_s_first() {
    use TrailRule::{Optional, Required};
    assert_eq!(exemption(Required, Required), None, "required by default everywhere");
    assert_eq!(exemption(Optional, Required), Some(TrailExemption::Colony));
    assert_eq!(exemption(Required, Optional), Some(TrailExemption::Ant));
    assert_eq!(exemption(Optional, Optional), Some(TrailExemption::Colony));
    assert_eq!(exemption(TrailRule::default(), ColonySettings::default().trails), None);
}

#[tokio::test]
async fn a_daemon_reads_the_settings_a_human_sets_at_each_attempt_s_start() {
    let Some(mut server) = NatsServer::start() else { return };
    let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    let reader = Reader::open(&js, None).await.unwrap();
    assert_eq!(reader.current().await, ColonySettings::default(), "no bucket: the defaults");
    let kv = open(&js, None).await.unwrap();
    assert!(modify(&kv, &p("alice"), |_| ()).await.is_err(), "no bucket to write");

    js.create_stream(crate::hub::colony_settings_config()).await.unwrap();
    assert_eq!(reader.current().await.trails, TrailRule::Required, "no record: the defaults");
    let set = modify(&kv, &p("alice"), |s| s.trails = TrailRule::Optional).await.unwrap();
    assert_eq!((set.trails, set.by.clone()), (TrailRule::Optional, Some(p("alice"))));
    assert_eq!(reader.current().await, set, "read anew: the next attempt is exempt");

    let read = read(&kv).await.unwrap().unwrap();
    assert!(write(&kv, &ColonySettings::default(), read.last).await.unwrap());
    assert!(!write(&kv, &set, read.last).await.unwrap(), "a write on a stale read is refused");
    assert_eq!(reader.current().await.trails, TrailRule::Required, "switched back");
    let set = modify(&kv, &p("bob"), |s| s.trails = TrailRule::Optional).await.unwrap();
    assert_eq!(reader.current().await, set);

    server.stop();
    assert_eq!(reader.current().await, set, "the bus not answering: those last read");
}

#[tokio::test]
async fn a_record_no_reader_understands_requires_trails_and_is_left_as_it_is() {
    let Some(server) = NatsServer::start() else { return };
    let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
    js.create_stream(crate::hub::colony_settings_config()).await.unwrap();
    let kv = open(&js, None).await.unwrap();
    let later = br#"{"trails":"sometimes"}"#.to_vec();
    assert!(kv.update(ants_proto::COLONY_SETTINGS_KEY, later, 0).await.unwrap());
    assert_eq!(Reader::new(kv.clone()).current().await.trails, TrailRule::Required);
    let refused = modify(&kv, &p("alice"), |s| s.trails = TrailRule::Optional).await.unwrap_err();
    assert!(format!("{refused:#}").contains("the colony's settings"), "{refused:#}");
    assert!(read_or_default(&kv).await.is_err());
}
