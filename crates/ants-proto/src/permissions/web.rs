//! What web credentials allow ([`Permissions::for_web`]): those of a human's device that is a page of the web client,
//! marked by the user JWT tag [`WEB_TAG`], with the rights the page's views use and no other of a human's.

use super::{Permissions, kv_stream};
#[cfg(doc)]
use crate::{ACCOUNT_HOLDER_KEY, PRESENCE_BUCKET, ReadMarker};
use crate::{
    COLONY_BUCKET, FORGE_EVENTS, HUMANS_BUCKET, IDENTITIES_BUCKET, MACHINES_BUCKET, OWNERS_BUCKET, READ_BUCKET, Role,
    STREAM, TASKS_BUCKET, TEAM_DIRECTORY_KEY, TEAMS_BUCKET, UserId, inbox_prefix, subject,
};

/// The user JWT tag of web credentials: a human's device that is a page of the web client, with the rights of
/// [`Permissions::for_web`] and never the admin role ([`crate::ADMIN_TAG`]).
pub const WEB_TAG: &str = "ants-web";

/// Whether a user JWT's `tags` carry [`WEB_TAG`], in either case.
pub fn is_web<'a>(tags: impl IntoIterator<Item = &'a str>) -> bool {
    tags.into_iter().any(|tag| tag.eq_ignore_ascii_case(WEB_TAG))
}

impl Permissions {
    /// What the web credentials of `human` allow, the same for every human: what the views of the web client send
    /// and read, each by a request of core NATS, and nothing else of a human's rights ([`Permissions::for_user`] in
    /// [`Role::Human`]).
    ///
    /// It sends on every inbox as itself ([`subject::inbox_from`]) and under no other sender; records the owner of
    /// the threads it messages an ant on ([`OWNERS_BUCKET`]); reads the stream's messages by direct gets naming no
    /// subject, in batches; reads and puts, by compare-and-set, its own [`ReadMarker`] and no channel reads; puts its
    /// own devices' presence ([`PRESENCE_BUCKET`]) and reads none; puts its own entry among the humans
    /// ([`HUMANS_BUCKET`]), as a human's first connection does, and reads every human's entry and assistant grant
    /// there by direct gets naming their key, its own grant naming whom an unaddressed message goes to, writing none;
    /// reads the colony's entries ([`COLONY_BUCKET`]) by batched direct gets of the last of each, as no consumer lists
    /// them; reads the team directory ([`TEAMS_BUCKET`]) by direct gets naming no subject and puts it by
    /// compare-and-set under its one key, [`TEAM_DIRECTORY_KEY`], reading the ants' identity records
    /// ([`IDENTITIES_BUCKET`]) by direct gets naming no subject to check a team's members and name; asks for its
    /// own renewal; reads the task log ([`TASKS_BUCKET`]) by direct gets naming no subject, which a pull request's
    /// linked threads are resolved from; and asks the daemon serving an ant for its core and provider memories ([`subject::memories`]), as
    /// any human may, which is no admin order; and reads the hub's ants version, the one record
    /// [`ACCOUNT_HOLDER_KEY`] of [`MACHINES_BUCKET`] by a direct get naming its subject, never the bucket's other
    /// records. It hears its reply inboxes, the messages to it and those sent under its
    /// name, every ant's status, the answers to its renewal, those to memories requests ([`subject::memoried`]) and
    /// the events of the forge ([`FORGE_EVENTS`]), which a reader takes only as the forge published them.
    ///
    /// It gets no stream info, creates, updates and purges no stream or bucket, deletes no message, creates no
    /// consumer, sets up no leaf outbox and publishes in none, writes no channel's, other human's or machine's
    /// record, and sends no admin order. A view added to the page adds the rights it needs here, under a new
    /// [`super::PERMISSIONS_VERSION`].
    pub fn for_web(human: &UserId) -> Self {
        let (read, humans) = (kv_stream(READ_BUCKET), kv_stream(HUMANS_BUCKET));
        let marker = subject::read_marker(human);
        let entry = subject::human_entry(human);
        let publish = vec![
            subject::inbox_from(human),
            subject::kv(OWNERS_BUCKET, "*.*"),
            format!("$JS.API.DIRECT.GET.{STREAM}"),
            format!("$JS.API.DIRECT.GET.{read}.{marker}"),
            marker,
            subject::presence_of(human),
            format!("$JS.API.DIRECT.GET.{humans}.>"),
            entry,
            format!("$JS.API.DIRECT.GET.{}", kv_stream(COLONY_BUCKET)),
            format!("$JS.API.DIRECT.GET.{}", kv_stream(TEAMS_BUCKET)),
            subject::kv(TEAMS_BUCKET, TEAM_DIRECTORY_KEY),
            format!("$JS.API.DIRECT.GET.{}", kv_stream(IDENTITIES_BUCKET)),
            format!("$JS.API.DIRECT.GET.{}", kv_stream(TASKS_BUCKET)),
            format!("$JS.API.DIRECT.GET.{}.{}", kv_stream(MACHINES_BUCKET), subject::account_holder()),
            subject::renew(human.as_str()),
            subject::ALL_MEMORIES_REQUESTS.to_owned(),
        ];
        let subscribe = vec![
            format!("{}.>", inbox_prefix(human)),
            subject::inbox_of(human),
            subject::inbox_from(human),
            subject::ALL_STATUS.to_owned(),
            subject::renew_reply(human.as_str()),
            subject::ALL_MEMORIES_REPLIES.to_owned(),
            FORGE_EVENTS.to_owned(),
        ];
        Self { publish, subscribe }
    }

    /// What the credentials of a device of `human` allow: a web device's ([`Permissions::for_web`]) when `web`, else
    /// a human's ([`Permissions::for_user`] in [`Role::Human`]).
    pub fn for_human_device(human: &UserId, web: bool) -> Self {
        if web { Self::for_web(human) } else { Self::for_user(human, Role::Human) }
    }
}

#[cfg(test)]
mod tests {
    //! Tests of web credentials' rights: the views' requests and nothing else of a human's.

    use super::super::covers;
    use super::*;
    use crate::{JsDomain, Machine, Role, ThreadId, assistant_grant_key, p};

    #[test]
    fn web_credentials_hold_only_rights_of_a_human_s() {
        let alice = p("alice");
        let (web, human) = (Permissions::for_web(&alice), Permissions::for_user(&alice, Role::Human));
        // The one exception: a human reads the machines by batched gets naming no subject, never one naming a key.
        let hub_version = "$JS.API.DIRECT.GET.KV_ants_machines.$KV.ants_machines._account";
        for right in web.publish.iter().filter(|right| *right != hub_version) {
            assert!(human.publish.iter().any(|have| covers(have, right)), "{right} is no right of a human's");
        }
        assert!(web.publish.iter().any(|right| right == hub_version));
        for right in &web.subscribe {
            assert!(human.subscribe.iter().any(|have| covers(have, right)), "{right} is no right of a human's");
        }
        assert!(!crate::writes_human_entries(web.publish.iter().map(String::as_str)));
    }

    #[test]
    #[expect(clippy::too_many_lines, reason = "the page's every right, and every right it is refused, listed whole")]
    fn web_credentials_allow_what_the_page_s_views_use_and_nothing_else() {
        let alice = p("alice");
        let web = Permissions::for_web(&alice);
        assert_eq!(
            web.publish,
            [
                "ants.inbox.*.alice",
                "$KV.ants_owners.*.*",
                "$JS.API.DIRECT.GET.ANTS",
                "$JS.API.DIRECT.GET.KV_ants_read.$KV.ants_read.alice",
                "$KV.ants_read.alice",
                "$KV.ants_presence.alice.>",
                "$JS.API.DIRECT.GET.KV_ants_humans.>",
                "$KV.ants_humans.alice",
                "$JS.API.DIRECT.GET.KV_ants_colony",
                "$JS.API.DIRECT.GET.KV_ants_teams",
                "$KV.ants_teams.directory",
                "$JS.API.DIRECT.GET.KV_ants_identities",
                "$JS.API.DIRECT.GET.KV_ants_tasks",
                "$JS.API.DIRECT.GET.KV_ants_machines.$KV.ants_machines._account",
                "ants.renew.alice",
                "ants.memories.*",
            ]
        );
        assert_eq!(
            web.subscribe,
            [
                "_INBOX.alice.>",
                "ants.inbox.alice.>",
                "ants.inbox.*.alice",
                "ants.status.*.*",
                "ants.renew.alice.reply",
                "ants.memoried.*",
                "ants.forge.>",
            ]
        );
        let (m1, thread): (Machine, ThreadId) = ("m1".parse().unwrap(), "t1".parse().unwrap());
        let (dev_a, bob) = (p("dev-a"), p("bob"));
        let refused = [
            "$JS.API.INFO".to_owned(),
            "$JS.API.STREAM.INFO.ANTS".to_owned(),
            "$JS.API.STREAM.CREATE.ANTS".to_owned(),
            "$JS.API.STREAM.UPDATE.ANTS".to_owned(),
            "$JS.API.STREAM.DELETE.ANTS".to_owned(),
            "$JS.API.STREAM.PURGE.ANTS".to_owned(),
            "$JS.API.STREAM.MSG.DELETE.ANTS".to_owned(),
            "$JS.API.STREAM.MSG.GET.ANTS".to_owned(),
            "$JS.API.CONSUMER.CREATE.ANTS".to_owned(),
            "$JS.API.CONSUMER.CREATE.ANTS.x.ants.inbox.alice.>".to_owned(),
            "$JS.API.STREAM.CREATE.KV_ants_read".to_owned(),
            "$JS.API.STREAM.UPDATE.KV_ants_humans".to_owned(),
            "$JS.API.STREAM.PURGE.KV_ants_presence".to_owned(),
            "$JS.API.STREAM.INFO.KV_ants_colony".to_owned(),
            "$JS.API.CONSUMER.CREATE.KV_ants_colony".to_owned(),
            "$JS.API.STREAM.CREATE.KV_ants_teams".to_owned(),
            "$JS.API.STREAM.UPDATE.KV_ants_teams".to_owned(),
            "$JS.API.STREAM.DELETE.KV_ants_teams".to_owned(),
            "$JS.API.STREAM.PURGE.KV_ants_teams".to_owned(),
            "$JS.API.STREAM.MSG.DELETE.KV_ants_teams".to_owned(),
            "$JS.API.CONSUMER.CREATE.KV_ants_teams".to_owned(),
            "$JS.API.STREAM.UPDATE.KV_ants_identities".to_owned(),
            "$JS.API.DIRECT.GET.KV_ants_machines".to_owned(),
            "$JS.API.DIRECT.GET.KV_ants_machines.$KV.ants_machines.m1".to_owned(),
            "$JS.API.DIRECT.GET.KV_ants_machines.$KV.ants_machines._account.x".to_owned(),
            "$JS.API.STREAM.INFO.KV_ants_machines".to_owned(),
            "$JS.API.CONSUMER.CREATE.KV_ants_machines".to_owned(),
            "$KV.ants_machines._account".to_owned(),
            "$JS.API.STREAM.DELETE.KV_ants_humans".to_owned(),
            "$KV.ants_teams.other".to_owned(),
            subject::kv(IDENTITIES_BUCKET, "dev-a"),
            subject::colony(&dev_a),
            format!("$JS.API.STREAM.CREATE.{}", crate::OUTBOX_STREAM),
            format!("$JS.m1.API.STREAM.CREATE.{}", crate::OUTBOX_STREAM),
            format!("$JS.API.STREAM.UPDATE.{}", crate::INTAKE_STREAM),
            subject::outbox(&subject::inbox(&dev_a, &alice)).unwrap(),
            crate::owner_outbox(&thread, &dev_a),
            subject::channel_entry(&"ops".parse().unwrap()),
            subject::human_entry(&bob),
            format!("$KV.{HUMANS_BUCKET}.{}", assistant_grant_key(&alice)),
            subject::machine_record(&m1),
            subject::admin_order(&m1, &dev_a),
            subject::inbox(&dev_a, &bob),
            subject::webhook_inbox(&dev_a, &alice),
            subject::notes(&thread, &alice),
            subject::chan(&"ops".parse().unwrap(), &alice),
            subject::read_marker(&bob),
            subject::channel_reads(&alice),
            format!("$JS.API.DIRECT.GET.KV_ants_read.{}", subject::read_marker(&bob)),
            format!("$KV.{}.bob.d1.inbox", crate::PRESENCE_BUCKET),
            subject::approval_decision(&dev_a, &crate::Uuid::now_v7()),
            subject::cancel(&dev_a, &thread),
            subject::renew("bob"),
            subject::renew("leaf-m1"),
            subject::memoried(&dev_a),
            format!("ants.memories.{dev_a}.{bob}"),
        ];
        for subject in &refused {
            assert!(!web.publish.iter().any(|have| covers(have, subject)), "{subject} is allowed");
        }
        for subject in [subject::ALL, ">", "_INBOX.bob.>", "ants.inbox.bob.dev-a", "$JS.API.>", "ants.renew.bob.reply"]
        {
            assert!(!web.subscribe.iter().any(|have| covers(have, subject)), "hears {subject}");
        }
    }

    #[test]
    fn web_credentials_read_the_task_log_by_direct_gets_and_nothing_else_of_the_tasks() {
        let alice = p("alice");
        let web = Permissions::for_web(&alice);
        let allowed = |subject: &str| web.publish.iter().any(|have| covers(have, subject));
        assert!(allowed("$JS.API.DIRECT.GET.KV_ants_tasks"));
        for refused in [
            "$JS.API.STREAM.INFO.KV_ants_tasks",
            "$JS.API.CONSUMER.CREATE.KV_ants_tasks",
            "$JS.API.DIRECT.GET.KV_ants_boards",
            "$JS.API.DIRECT.GET.KV_ants_task_queue",
            "$KV.ants_tasks.sq.1rm",
        ] {
            assert!(!allowed(refused), "{refused} is allowed");
        }
        assert!(!allowed(&subject::taskadm_human(&alice)));
    }

    #[test]
    fn web_credentials_hear_the_forge_s_events_and_never_publish_or_read_its_state() {
        let web = Permissions::for_web(&p("alice"));
        assert!(web.hears("ants.forge.ants.pull.1") && web.hears("ants.forge.ants.main"));
        for subject in [
            "ants.forge.ants.pull.1",
            "$KV.ants_forge_state.pull.1",
            "$JS.API.DIRECT.GET.KV_ants_forge_state",
            "$JS.API.CONSUMER.CREATE.ANTS_FORGE",
        ] {
            assert!(!web.publishes(subject), "{subject} is allowed");
        }
        assert!(!web.hears("$KV.ants_forge_state.pull.1"));
    }

    #[test]
    fn web_credentials_are_the_same_for_every_human_and_take_a_hub_s_domain() {
        let renamed = |p: Permissions| -> Vec<String> {
            p.publish.into_iter().chain(p.subscribe).map(|s| s.replace("bob", "alice")).collect()
        };
        assert_eq!(renamed(Permissions::for_web(&p("bob"))), renamed(Permissions::for_web(&p("alice"))));

        let hub: JsDomain = "hub".parse().unwrap();
        let plain = Permissions::for_web(&p("alice"));
        let in_domain = plain.clone().with_js_domain(Some(&hub));
        assert_eq!(in_domain.subscribe, plain.subscribe);
        let added: Vec<&str> = in_domain.publish[plain.publish.len()..].iter().map(String::as_str).collect();
        assert_eq!(
            added,
            [
                "$JS.hub.API.$KV.ants_owners.*.*",
                "$JS.hub.API.DIRECT.GET.ANTS",
                "$JS.hub.API.DIRECT.GET.KV_ants_read.$KV.ants_read.alice",
                "$JS.hub.API.$KV.ants_read.alice",
                "$JS.hub.API.$KV.ants_presence.alice.>",
                "$JS.hub.API.DIRECT.GET.KV_ants_humans.>",
                "$JS.hub.API.$KV.ants_humans.alice",
                "$JS.hub.API.DIRECT.GET.KV_ants_colony",
                "$JS.hub.API.DIRECT.GET.KV_ants_teams",
                "$JS.hub.API.$KV.ants_teams.directory",
                "$JS.hub.API.DIRECT.GET.KV_ants_identities",
                "$JS.hub.API.DIRECT.GET.KV_ants_tasks",
                "$JS.hub.API.DIRECT.GET.KV_ants_machines.$KV.ants_machines._account",
            ]
        );
    }

    #[test]
    fn only_the_web_tag_marks_web_credentials() {
        assert!(is_web(["ants-perms:1", "ants-web"]));
        assert!(is_web(["ANTS-WEB"]));
        assert!(!is_web(["ants-web:x", "ants-webhook", "ants-device:x"]));
    }
}
