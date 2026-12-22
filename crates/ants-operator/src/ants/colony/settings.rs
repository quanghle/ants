//! The colony's settings as `ants colony` shows them and `ants colony set` changes them
//! ([`ants_daemon::colony::settings`]).

use std::time::Duration;

use ants_daemon::colony::settings;
use ants_proto::{ColonySettings, JsDomain, TrailRule, UserId};
use anyhow::{Result, anyhow};
use async_nats::jetstream;
use chrono::{DateTime, Utc};

use crate::text::ago;

/// How long `ants colony` waits for the settings before listing the colony without them.
const READ_WAIT: Duration = Duration::from_secs(5);

/// The settings of `js` as they stand, the defaults on a bus without them; an error when they cannot be read in time.
pub async fn read(js: &jetstream::Context, domain: Option<&JsDomain>) -> Result<ColonySettings> {
    let kv = settings::open(js, domain).await?;
    match tokio::time::timeout(READ_WAIT, settings::read_or_default(&kv)).await {
        Ok(read) => read,
        Err(_) => Err(anyhow!("no answer within {READ_WAIT:?} reading the colony's settings")),
    }
}

/// Change the settings of `js` as `by`, a human: `trails` and the `navigator`, an ant or none, when given. Returns
/// them as stored.
pub async fn set(
    js: &jetstream::Context,
    domain: Option<&JsDomain>,
    by: &UserId,
    trails: Option<TrailRule>,
    navigator: Option<Option<UserId>>,
) -> Result<ColonySettings> {
    let kv = settings::open(js, domain).await?;
    settings::modify(&kv, by, |s| {
        if let Some(trails) = trails {
            s.trails = trails;
        }
        if let Some(navigator) = &navigator {
            s.navigator.clone_from(navigator);
        }
    })
    .await
}

/// The settings in one line: `colony settings: trails required …; runs navigated by their conductors (default)`, or
/// naming who set them, and when.
pub fn line(settings: &ColonySettings, now: DateTime<Utc>) -> String {
    let trails = match settings.trails {
        TrailRule::Required => "trails required: each ant's task attempts use a trail unless the ant or task is exempt",
        TrailRule::Optional => "trails optional: every ant's task attempts are exempt from the trail rule",
    };
    let set = match (&settings.by, settings.updated_at) {
        (Some(by), Some(at)) => format!("set by {by} {}", ago(at, now)),
        (Some(by), None) => format!("set by {by}"),
        (None, _) => "default".to_owned(),
    };
    let navigated = match &settings.navigator {
        Some(ant) => format!("runs navigated by {ant}"),
        None => "runs navigated by their conductors".to_owned(),
    };
    format!("colony settings: {trails}; {navigated} ({set})")
}

/// The settings as the one JSON object `ants colony --json` prints before the entries: `{"settings": {…}}`.
pub fn json(settings: &ColonySettings) -> Result<String> {
    Ok(serde_json::json!({ "settings": settings }).to_string())
}

#[cfg(test)]
mod tests {
    use ants_test_support::user as p;

    use super::*;

    #[test]
    fn the_line_says_what_holds_and_who_set_it() {
        let now = Utc::now();
        let default = line(&ColonySettings::default(), now);
        assert!(default.starts_with("colony settings: trails required") && default.ends_with("(default)"), "{default}");
        let set = ColonySettings {
            trails: TrailRule::Optional,
            navigator: Some(p("lead")),
            by: Some(p("alice")),
            updated_at: Some(now - chrono::TimeDelta::hours(3)),
        };
        let shown = line(&set, now);
        assert!(shown.contains("trails optional") && shown.ends_with("(set by alice 3h ago)"), "{shown}");
        assert!(shown.contains("; runs navigated by lead ("), "{shown}");
        assert!(default.contains("; runs navigated by their conductors ("), "{default}");
        let json: serde_json::Value = serde_json::from_str(&json(&set).unwrap()).unwrap();
        assert_eq!(
            (json["settings"]["trails"].as_str(), json["settings"]["by"].as_str()),
            (Some("optional"), Some("alice"))
        );
    }

    /// With the credentials each holds: a human sets them, an ant's daemon reads them and writes none.
    #[tokio::test]
    async fn a_human_sets_the_colony_s_settings_and_ants_read_them_only() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let human = ants_test_support::human();
        let (_, h_js) = server.connect(&human).await;
        h_js.create_stream(ants_daemon::hub::colony_settings_config()).await.unwrap();
        let (_, a_js) = server.connect(&p("dev-a")).await;
        let reader = settings::Reader::open(&a_js, None).await.unwrap();
        assert_eq!(read(&a_js, None).await.unwrap(), ColonySettings::default(), "no record: the defaults");

        let stored = set(&h_js, None, &human, Some(TrailRule::Optional), None).await.unwrap();
        assert_eq!((stored.trails, stored.by.as_ref()), (TrailRule::Optional, Some(&human)));
        assert_eq!(reader.current().await, stored, "the ant's daemon reads what the human set");
        assert_eq!(read(&h_js, None).await.unwrap(), stored);

        let dev_a = p("dev-a");
        let forged = set(&a_js, None, &dev_a, Some(TrailRule::Required), None);
        assert!(crate::test_support::denied(forged).await, "an ant writes none of them");
        assert_eq!(read(&h_js, None).await.unwrap().trails, TrailRule::Optional);
        let unchanged = set(&h_js, None, &human, None, None).await.unwrap();
        assert_eq!(unchanged.trails, TrailRule::Optional, "a change of nothing keeps what holds");
    }
}
