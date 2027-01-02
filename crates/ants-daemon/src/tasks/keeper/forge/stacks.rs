//! The keeper reads required pull request parents and root conflicts without calling a forge.

use std::collections::{BTreeSet, VecDeque};

use ants_proto::forge::{BLOCKER_CONFLICT, ForgePull, ForgePullUrl, ResultPull, ResultStackEvidence};
use chrono::TimeDelta;

use super::Cache;
use super::state::{FRESH, State};
use crate::records::direct_kv::DirectKv;

pub(crate) async fn read(tasks: &DirectKv, urls: &[String]) -> anyhow::Result<ResultStackEvidence> {
    read_cached(&Cache::default(), tasks, urls).await
}

pub(in crate::tasks::keeper) async fn read_cached(
    cache: &Cache,
    tasks: &DirectKv,
    urls: &[String],
) -> anyhow::Result<ResultStackEvidence> {
    if urls.is_empty() {
        return Ok(ResultStackEvidence::default());
    }
    let Some((state, now)) = cache.read_at(tasks).await? else {
        return Ok(ResultStackEvidence { unknown: Some("no forge state on the bus".to_owned()), ..Default::default() });
    };
    evidence(&state, now, urls)
}

fn evidence(state: &State, now: chrono::DateTime<chrono::Utc>, urls: &[String]) -> anyhow::Result<ResultStackEvidence> {
    let Some((_, meta)) = state.active() else {
        return Ok(ResultStackEvidence {
            unknown: Some("no active forge announcement".to_owned()),
            ..Default::default()
        });
    };
    if !(TimeDelta::zero()..FRESH).contains(&(now - meta.put_at)) {
        return Ok(ResultStackEvidence {
            unknown: Some("the forge announcement is stale".to_owned()),
            ..Default::default()
        });
    }
    let mut evidence = ResultStackEvidence::default();
    if urls.len() > 256 {
        evidence.unknown = Some("more than 256 result pull requests; stack evidence is incomplete".to_owned());
    }
    let mut seen = BTreeSet::new();
    let mut queue: VecDeque<_> = urls.iter().take(256).cloned().collect();
    while let Some(url) = queue.pop_front() {
        let Some(parsed) = ForgePullUrl::parse(&url) else {
            evidence.unknown = Some(format!("invalid result pull request URL: {url}"));
            continue;
        };
        let url = format!("{}/{}/{}#{}", parsed.origin, parsed.account, parsed.repo, parsed.number);
        if !seen.insert(url.clone()) {
            continue;
        }
        if !parsed.origin.eq_ignore_ascii_case(&meta.base_url) {
            evidence.unknown = Some("a result is on another forge; its stack is unknown".to_owned());
            continue;
        }
        let Some(pull) = state.pull(&parsed.account, &parsed.repo, parsed.number) else {
            evidence.unknown = Some(format!("the forge state lacks pull request {url}"));
            continue;
        };
        let parent = parent(pull);
        if parent.is_none() && pull.parent.is_some() {
            evidence.unknown = Some(format!("invalid required parent for pull request {url}"));
        }
        if let Some(parent) = &parent {
            queue.push_back(parent.clone());
        }
        evidence.pulls.push(ResultPull {
            url,
            state: pull.state,
            parent,
            conflict: pull
                .blockers
                .iter()
                .find(|b| b.kind == BLOCKER_CONFLICT && !b.is_transient())
                .map(|b| b.text.clone()),
        });
    }
    Ok(evidence)
}

fn parent(pull: &ForgePull) -> Option<String> {
    if let Some(parent) = pull.parent.as_deref().and_then(|parent| reference(pull, parent)) {
        return Some(parent);
    }
    pull.blockers.iter().find_map(|b| {
        let kind = b.kind.to_ascii_lowercase();
        let text = b.text.to_ascii_lowercase();
        if matches!(kind.as_str(), "stack" | "parent" | "behind" | "base")
            || text.contains("waiting for #")
            || text.contains("depends on #")
            || text.contains("blocked by #")
            || text.contains("stacked on #")
            || text.contains("stacked behind #")
            || text.contains("parent #")
        {
            return reference(pull, &b.text);
        }
        None
    })
}

fn reference(pull: &ForgePull, text: &str) -> Option<String> {
    if let Some(parsed) = ForgePullUrl::parse(text) {
        return Some(format!("{}/{}/{}#{}", parsed.origin, parsed.account, parsed.repo, parsed.number));
    }
    for word in text.split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '#' | '/' | ':' | '.' | '-')) {
        let Some(number) = word.strip_prefix('#').and_then(|n| n.parse::<u64>().ok()) else {
            if let Some(parsed) = ForgePullUrl::parse(word) {
                return Some(format!("{}/{}/{}#{}", parsed.origin, parsed.account, parsed.repo, parsed.number));
            }
            continue;
        };
        if number != 0 && number != pull.pull {
            return Some(format!("{}/{}#{number}", pull.base_url, pull.repo));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::keeper::tests::bus_with_board;
    use ants_proto::forge::{ForgeBlocker, ForgeMeta};
    use ants_test_support::NatsServer;
    use chrono::Utc;

    fn fixture(number: u64, parent: Option<&str>, blocker: Option<(&str, &str)>) -> ForgePull {
        let mut value = serde_json::json!({
            "source":"s1","at":"2026-12-21T00:00:00Z","base_url":"https://hub.example","repo":"quang/ants",
            "pull":number,"url":format!("https://hub.example/quang/ants#{number}"),"head":"abc1234","state":"open",
            "blockers":[],"reviews":[],
        });
        if let Some(parent) = parent {
            value["parent"] = parent.into();
        }
        if let Some((kind, text)) = blocker {
            value["blockers"] = serde_json::json!([ForgeBlocker {
                kind: kind.to_owned(),
                act: true,
                text: text.to_owned(),
                detail: None,
            }]);
        }
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn parent_references_are_bounded_to_the_forge_and_repository() {
        let pull = fixture(157, Some("#156"), None);
        assert_eq!(parent(&pull).as_deref(), Some("https://hub.example/quang/ants#156"));
        let pull = fixture(157, None, Some(("stack", "waiting for #156")));
        assert_eq!(parent(&pull).as_deref(), Some("https://hub.example/quang/ants#156"));
        let pull = fixture(157, None, Some(("check", "waiting for #156")));
        assert_eq!(parent(&pull).as_deref(), Some("https://hub.example/quang/ants#156"));
        let pull = fixture(157, None, Some(("check", "test failed at #156")));
        assert_eq!(parent(&pull), None);
        let pull = fixture(157, Some("#157"), None);
        assert_eq!(parent(&pull), None);
    }

    #[tokio::test]
    async fn reads_the_required_chain_and_missing_evidence_without_a_forge_call() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        let urls = ["157", "156", "140", "138"].map(|n| format!("https://hub.example/quang/ants#{n}"));
        assert!(read(&stores.tasks, &urls).await.unwrap().unknown.is_some());
        crate::hub::apply(
            &js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
        for (n, parent, blocker) in [
            (157, Some("#156"), None),
            (156, None, Some(("stack", "waiting for #140"))),
            (140, Some("#138"), None),
            (138, None, Some(("conflict", "conflicts with main"))),
        ] {
            kv.put(format!("pull.quang.ants.{n}"), serde_json::to_vec(&fixture(n, parent, blocker)).unwrap().into())
                .await
                .unwrap();
        }
        let evidence = read(&stores.tasks, &urls[..1]).await.unwrap();
        assert_eq!(evidence.unknown, None);
        assert_eq!(evidence.pulls.len(), 4);
        assert_eq!(evidence.pulls.iter().map(|p| p.url.as_str()).collect::<Vec<_>>(), urls);
        assert_eq!(evidence.pulls[3].conflict.as_deref(), Some("conflicts with main"));
        kv.purge("pull.quang.ants.138").await.unwrap();
        let evidence = read(&stores.tasks, &urls[..1]).await.unwrap();
        assert!(evidence.unknown.unwrap().contains("#138"));
        assert_eq!(evidence.pulls.len(), 3);
    }

    #[tokio::test]
    async fn keeper_readers_share_incremental_forge_state() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        crate::hub::apply(
            &js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
        kv.put(
            "rename.old",
            serde_json::to_vec(&ants_proto::forge::ForgeRename {
                source: "s1".to_owned(),
                old: "old".to_owned(),
                new: "quang".to_owned(),
            })
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
        for n in 1..=64 {
            kv.put(format!("pull.quang.ants.{n}"), serde_json::to_vec(&fixture(n, None, None)).unwrap().into())
                .await
                .unwrap();
        }
        let urls = ["https://hub.example/quang/ants#1".to_owned()];
        let cache = Cache::default();
        let (first, forge) = tokio::join!(
            read_cached(&cache, &stores.tasks, &urls),
            super::super::BusForge::read(&cache, &stores.tasks)
        );
        let first = first.unwrap();
        let _ = forge.unwrap();
        assert_eq!(first.pulls.len(), 1);
        let initial = cache.rows().await;
        assert_eq!(initial, 67, "one whole read and one rename for the second caller");
        let snapshot = cache.snapshot().await;
        let again = read_cached(&cache, &stores.tasks, &urls).await.unwrap();
        assert_eq!(again.pulls.len(), 1);
        let _forge = super::super::BusForge::read(&cache, &stores.tasks).await.unwrap();
        let task = serde_json::from_value(serde_json::json!({
            "id":"sq-1","title":"Fix","kind":"task","priority":2,"state":"waiting","attempts":1,"misses":0,
            "created_by":"hudson","created_at":"2026-12-10T08:00:00Z","updated_at":"2026-12-10T09:30:00Z",
            "wait":{"kind":"review","on":"abc1234","deadline":"2026-12-11T09:00:00Z","fence":5,"set_at":"2026-12-10T09:30:00Z"},
        })).unwrap();
        let wake =
            super::super::wake_evidence(&cache, &stores.tasks, &task, &[], &urls[0], "abc1234", false).await.unwrap();
        assert!(wake.fresh_at_head);
        let second = cache.rows().await;
        assert_eq!(second - initial, 3);
        assert!(std::sync::Arc::ptr_eq(&snapshot, &cache.snapshot().await));
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, Some("#2"), None)).unwrap().into()).await.unwrap();
        let changed = read_cached(&cache, &stores.tasks, &urls).await.unwrap();
        assert_eq!(changed.pulls.len(), 2);
        assert_eq!(cache.rows().await - second, 2);
        assert!(!std::sync::Arc::ptr_eq(&snapshot, &cache.snapshot().await));
    }

    #[tokio::test]
    async fn recreated_forge_buckets_reset_the_shared_cursor() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        let create = || {
            crate::hub::apply(
                &js,
                &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
            )
        };
        create().await.unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, None, None)).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.2", serde_json::to_vec(&fixture(2, None, None)).unwrap().into()).await.unwrap();
        let cache = Cache::default();
        let urls = ["https://hub.example/quang/ants#1".to_owned()];
        assert_eq!(read_cached(&cache, &stores.tasks, &urls).await.unwrap().pulls.len(), 1);
        js.delete_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        create().await.unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, Some("#3"), None)).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.3", serde_json::to_vec(&fixture(3, None, None)).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.4", serde_json::to_vec(&fixture(4, None, None)).unwrap().into()).await.unwrap();
        let latest = cache.read(&stores.tasks).await.unwrap().unwrap();
        assert!(latest.pull("quang", "ants", 1).unwrap().parent.is_some());
        assert!(latest.pull("quang", "ants", 2).is_none());
        assert!(latest.pull("quang", "ants", 4).is_some());
        js.delete_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        assert!(cache.read(&stores.tasks).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn restored_stream_with_same_creation_and_lower_sequence_starts_from_zero() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        crate::hub::apply(
            &js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, None, None)).unwrap().into()).await.unwrap();
        let cache = Cache::default();
        assert!(cache.read(&stores.tasks).await.unwrap().unwrap().pull("quang", "ants", 1).is_some());
        kv.purge("pull.quang.ants.1").await.unwrap();
        cache.restored(&stores.tasks, 1).await.unwrap();
        assert!(cache.snapshot().await.pull("quang", "ants", 1).is_none());
        assert!(cache.read(&stores.tasks).await.unwrap().unwrap().pull("quang", "ants", 1).is_none());
    }

    #[tokio::test]
    async fn an_announcement_put_after_the_stream_head_is_not_stale() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        crate::hub::apply(
            &js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, None, None)).unwrap().into()).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        let urls = ["https://hub.example/quang/ants#1".to_owned()];
        let cache = Cache::default();
        cache.pause_after_head();
        let reading = read_cached(&cache, &stores.tasks, &urls);
        let publishing = async {
            let head = cache.head_reached().await;
            let direct = DirectKv::whole(&js, None, ants_proto::FORGE_STATE_BUCKET).await.unwrap();
            ants_test_support::eventually_within(
                std::time::Duration::from_secs(10),
                "a later NATS clock",
                async || direct.server_now().await.unwrap() > head,
            )
            .await;
            kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
            cache.resume();
        };
        let (read, ()) =
            tokio::time::timeout(std::time::Duration::from_secs(10), async { tokio::join!(reading, publishing) })
                .await
                .unwrap();
        let read = read.unwrap();
        assert_eq!(read.unknown, None);
        assert_eq!(read.pulls.len(), 1);
    }

    #[tokio::test]
    async fn failed_refresh_fails_each_caller_without_applying_partial_entries() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        crate::hub::apply(
            &js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = js.get_key_value(ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap().into()).await.unwrap();
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, None, None)).unwrap().into()).await.unwrap();
        let cache = Cache::default();
        let urls = ["https://hub.example/quang/ants#1".to_owned()];
        read_cached(&cache, &stores.tasks, &urls).await.unwrap();
        let old = cache.snapshot().await;
        kv.put("pull.quang.ants.1", serde_json::to_vec(&fixture(1, Some("#2"), None)).unwrap().into()).await.unwrap();
        cache.fail_after_entries();
        assert!(read_cached(&cache, &stores.tasks, &urls).await.is_err());
        assert!(std::sync::Arc::ptr_eq(&old, &cache.snapshot().await));
        cache.fail_refresh();
        assert!(super::super::BusForge::read(&cache, &stores.tasks).await.is_err());
        let task = serde_json::from_value(serde_json::json!({
            "id":"sq-1","title":"Fix","kind":"task","priority":2,"state":"waiting","attempts":1,"misses":0,
            "created_by":"hudson","created_at":"2026-12-10T08:00:00Z","updated_at":"2026-12-10T09:30:00Z",
            "wait":{"kind":"review","on":"abc1234","deadline":"2026-12-11T09:00:00Z","fence":5,"set_at":"2026-12-10T09:30:00Z"},
        })).unwrap();
        cache.fail_refresh();
        assert!(
            super::super::wake_evidence(&cache, &stores.tasks, &task, &[], &urls[0], "abc1234", false).await.is_err()
        );
        assert!(old.pull("quang", "ants", 1).unwrap().parent.is_none());
        let latest = read_cached(&cache, &stores.tasks, &urls).await.unwrap();
        assert!(latest.unknown.unwrap().contains("#2"));
    }

    #[tokio::test]
    async fn daily_rebuild_removes_expired_terminal_keys_without_blocking_readers() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus_with_board(&server).await;
        let stores = crate::tasks::Stores::open(&js, None).await.unwrap();
        crate::hub::apply(
            &js,
            &crate::hub::Finding { object: crate::hub::Object::ForgeState, problem: crate::hub::Problem::Missing },
        )
        .await
        .unwrap();
        let kv = DirectKv::whole(&js, None, ants_proto::FORGE_STATE_BUCKET).await.unwrap();
        let meta = ForgeMeta {
            base_url: "https://hub.example".to_owned(),
            covered: Utc::now(),
            account: "quang".to_owned(),
            boards_covered: None,
            ci_recurrence: None,
        };
        kv.put("meta.s1", serde_json::to_vec(&meta).unwrap()).await.unwrap();
        let mut pull = fixture(1, None, None);
        pull.state = ants_proto::forge::ForgePullState::Landed;
        kv.put_for("pull.quang.ants.1", serde_json::to_vec(&pull).unwrap(), std::time::Duration::from_secs(1))
            .await
            .unwrap();
        let cache = Cache::default();
        let old = cache.read(&stores.tasks).await.unwrap().unwrap();
        assert!(old.pull("quang", "ants", 1).is_some());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while kv.get("pull.quang.ants.1").await.unwrap().is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        cache.due().await;
        let current = cache.read(&stores.tasks).await.unwrap().unwrap();
        assert_eq!(current.pull("quang", "ants", 1).unwrap().state, ants_proto::forge::ForgePullState::Landed);
        cache.fail_rebuild();
        assert!(cache.rebuild_if_due(&stores.tasks).await.is_err());
        assert!(std::sync::Arc::ptr_eq(&current, &cache.snapshot().await));
        assert_eq!(
            cache.snapshot().await.pull("quang", "ants", 1).unwrap().state,
            ants_proto::forge::ForgePullState::Landed
        );
        cache.due().await;
        cache.rebuild_if_due(&stores.tasks).await.unwrap();
        assert!(cache.read(&stores.tasks).await.unwrap().unwrap().pull("quang", "ants", 1).is_none());
        assert!(old.pull("quang", "ants", 1).is_some());
    }
}
