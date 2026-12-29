//! The keeper: what its credentials allow and withhold, its reserved name, inbox and version key, and the inbox of
//! the four services it runs, which `ants enroll` and the signer's account holder no longer share.

use super::*;
use crate::{KEEPER_INBOX, inbox_prefix, keeper_serving_key};

fn may(perms: &Permissions, s: &str) -> bool {
    perms.publish.iter().any(|have| covers(have, s))
}

fn hears(perms: &Permissions, s: &str) -> bool {
    perms.subscribe.iter().any(|have| covers(have, s))
}

#[test]
fn the_keeper_is_a_reserved_name_with_an_inbox_and_a_version_key_of_its_own() {
    assert_eq!(UserId::keeper().as_str(), "keeper");
    assert!(UserId::keeper().is_reserved());
    assert_ne!(UserId::keeper(), UserId::signer());
    assert_eq!(KEEPER_INBOX, inbox_prefix(&UserId::keeper()));
    assert_eq!(keeper_serving_key(), "keeper.serve");
    assert_eq!(subject::keeper_serving(), "$KV.ants_webhooks.keeper.serve");
    assert_ne!(subject::keeper_serving(), subject::channel_manager_serving());
    assert!(PERMISSIONS_VERSION >= PermissionsVersion(4), "the keeper came with version 4");
}

#[test]
fn the_keeper_hears_what_its_four_services_hear_and_renews_itself() {
    let keeper = Permissions::for_keeper(true);
    for service in [
        Permissions::for_reactions_responder(),
        Permissions::for_trail_keeper(),
        Permissions::for_team_keeper(),
        Permissions::for_task_keeper(),
    ] {
        for s in &service.publish {
            assert!(keeper.publish.contains(s), "{s} missing from the keeper's publish");
        }
        for s in &service.subscribe {
            assert!(keeper.subscribe.contains(s), "{s} missing from the keeper's subscribe");
        }
    }
    let finding = format!("$JS.API.CONSUMER.INFO.ANTS.{}", crate::inbox_consumer(&UserId::keeper()));
    for s in ["ants.renew.keeper", "$KV.ants_webhooks.keeper.serve", finding.as_str()] {
        assert!(may(&keeper, s), "the keeper may not publish {s}: {:?}", keeper.publish);
    }
    assert!(hears(&keeper, "ants.renew.keeper.reply"));
    assert!(hears(&keeper, "_INBOX.keeper.reply") && !hears(&keeper, "_INBOX._enroll.reply"));
    assert!(!hears(&keeper, "ants.renew.dev-a.reply") && !may(&keeper, "ants.renew.dev-a"));
    let mut seen = std::collections::HashSet::new();
    assert!(keeper.publish.iter().all(|s| seen.insert(s)), "a subject is listed twice");
}

#[test]
fn the_keeper_holds_no_right_of_the_signer_beyond_its_services() {
    let keeper = Permissions::for_keeper(true);
    let dev = p("dev-a");
    for s in [
        "$KV.ants_devices.revoked.k",
        "$KV.ants_devices.dev-a.assistant",
        "$JS.API.STREAM.UPDATE.ANTS",
        "$JS.API.STREAM.UPDATE.KV_ants_links",
        "$JS.API.STREAM.UPDATE.ANTS_FILES",
        &subject::enroll_reply(&dev),
        &subject::renew_reply(dev.as_str()),
        &subject::antreq_reply(&dev),
        &subject::login_reply(&dev),
    ] {
        assert!(!may(&keeper, s), "the keeper may publish {s}");
    }
    for s in [subject::enroll(&dev), subject::login(&dev), subject::antreq(&dev), subject::renew(dev.as_str())] {
        assert!(!hears(&keeper, &s), "the keeper hears {s}");
    }
    assert!(!may(&keeper, &subject::account_holder()), "the keeper holds no account holder's right");
    let signer = Permissions::for_enroll_approver();
    assert!(!hears(&signer, "_INBOX.keeper.reply"), "the enroll approver's inbox is its own");
}

#[test]
fn only_a_keeper_on_the_hub_keeps_the_buckets_held_in_memory() {
    let (hub, leaf) = (Permissions::for_keeper(true), Permissions::for_keeper(false));
    let keeps = [
        "$JS.API.INFO",
        "$JS.API.STREAM.CREATE.KV_ants_colony",
        "$JS.API.STREAM.UPDATE.KV_ants_colony",
        "$JS.API.STREAM.CREATE.KV_ants_presence",
        "$JS.API.STREAM.UPDATE.KV_ants_presence",
    ];
    for s in keeps {
        assert!(hub.publish.iter().any(|have| have == s), "{s} missing from the hub keeper's");
        assert!(!may(&leaf, s), "{s} on a leaf keeper's");
    }
    let bucket = Permissions::for_bucket_keeper();
    assert!(leaf.publish.iter().all(|s| hub.publish.contains(s)));
    assert_eq!(hub.publish.len(), leaf.publish.len() + bucket.publish.len());
    assert_eq!(hub.subscribe, leaf.subscribe);
}

#[test]
fn the_keepers_services_reply_inside_the_keepers_inbox_and_notices_come_from_the_keeper() {
    for (kind, service) in [
        ("reactions responder", Permissions::for_reactions_responder()),
        ("trail keeper", Permissions::for_trail_keeper()),
        ("team keeper", Permissions::for_team_keeper()),
        ("task keeper", Permissions::for_task_keeper()),
    ] {
        assert!(service.subscribe.iter().any(|s| s == &format!("{KEEPER_INBOX}.>")), "{kind}");
        assert!(!service.subscribe.iter().any(|s| s == &format!("{ENROLL_INBOX}.>")), "{kind}");
    }
    let tasks = Permissions::for_task_keeper();
    assert!(may(&tasks, "ants.inbox.dev-a.keeper"), "a forge notice from the keeper");
    assert!(!may(&tasks, "ants.inbox.dev-a.signer"), "none from the signer");
    assert!(may(&tasks, "$JS.API.STREAM.INFO.KV_ants_boards"), "the board-only watch opens its bucket");
    assert!(may(&tasks, "$JS.API.CONSUMER.CREATE.KV_ants_boards"), "the board-only watch creates its consumer");
    assert!(may(&tasks, "$JS.API.DIRECT.GET.KV_ants_forge_cursors"), "the private evidence scan batches direct gets");
    assert!(may(&tasks, "$JS.API.DIRECT.GET.KV_ants_colony.$KV.ants_colony.dev-a"), "an exact reviewer entry");
    assert!(!may(&tasks, "$JS.API.DIRECT.GET.KV_ants_colony"), "no whole-colony read");
    assert!(!may(&tasks, "$KV.ants_colony.dev-a"), "no colony entry write");
    // An ant hears it as any message of another user.
    assert!(hears(&Permissions::for_user(&p("dev-a"), Role::Ant), "ants.inbox.dev-a.keeper"));
}

#[test]
fn humans_read_the_version_the_keeper_runs() {
    let read = "$JS.API.DIRECT.GET.KV_ants_webhooks.$KV.ants_webhooks.keeper.serve";
    assert!(Permissions::for_user(&crate::human(), Role::Human).publish.iter().any(|s| s == read));
    let ant = Permissions::for_user(&p("dev-a"), Role::Ant);
    assert!(!may(&ant, read) && !may(&ant, "$KV.ants_webhooks.keeper.serve"));
    assert!(!may(&Permissions::for_user(&crate::human(), Role::Human), "$KV.ants_webhooks.keeper.serve"));
}

#[test]
fn the_http_service_has_the_task_keepers_explicit_bus_and_reply_rights() {
    let server = Permissions::for_server();
    let task = Permissions::for_task_keeper();
    for subject in &task.publish {
        assert!(server.publish.iter().any(|have| have == subject || covers(have, subject)), "{subject}");
    }
    for subject in &task.subscribe {
        assert!(server.subscribe.iter().any(|have| have == subject || covers(have, subject)), "{subject}");
    }
    assert!(may(&server, "$KV.ants_tasks.demo.abc"));
    assert!(may(&server, "$KV.ants_task_queue.alice.demo.abc"));
    assert!(hears(&server, "ants.taskadm.alice.person"));
}

#[test]
fn the_standalone_task_keeper_reads_admin_revocations_but_writes_none() {
    let key = "$JS.API.DIRECT.GET.KV_ants_devices.$KV.ants_devices.revoked.*";
    let keeper = Permissions::for_keeper(false);
    assert!(may(&keeper, &key.replace('*', "UABC")));
    assert!(Permissions::for_task_keeper().publish.contains(&key.to_owned()));
    assert!(!may(&keeper, "$KV.ants_devices.revoked.UABC"));
}
