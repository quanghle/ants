//! The signer reads required pull request parents and root conflicts without calling a forge.

use std::collections::{BTreeSet, VecDeque};

use ants_proto::forge::{BLOCKER_CONFLICT, ForgePull, ForgePullUrl, ResultPull, ResultStackEvidence};
use chrono::TimeDelta;

use super::state::{FRESH, State};
use crate::records::direct_kv::{DirectKv, Lookup};

pub(crate) async fn read(tasks: &DirectKv, urls: &[String]) -> anyhow::Result<ResultStackEvidence> {
    if urls.is_empty() {
        return Ok(ResultStackEvidence::default());
    }
    let kv = tasks.whole_bucket(ants_proto::FORGE_STATE_BUCKET).await?;
    if matches!(kv.lookup("meta.probe").await?, Lookup::NoBucket) {
        return Ok(ResultStackEvidence { unknown: Some("no forge state on the bus".to_owned()), ..Default::default() });
    }
    let mut state = State::default();
    state.refresh(&kv).await?;
    let now = tasks.server_now().await?;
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
}
