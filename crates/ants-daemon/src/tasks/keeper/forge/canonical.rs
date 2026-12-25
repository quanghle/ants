//! The one form of a pull request of the colony's forge that a task stores: `BASE/ACCOUNT/REPO#N`, the form the forge's
//! state and notices name it by. A wait or a link naming such a pull request in the form of a GitHub or Forgejo page
//! (`BASE/ACCOUNT/REPO/pulls/N`, `/pull/N`) is stored in it, one the forge cannot hold is refused with why. The
//! syntax alone decides: the forge is not asked, so a repository that is well-formed but not on the forge is stored as
//! named, and its wait ends as `cannot_fire` once the forge's announcement covers it ([`super::waits`]). A wait naming a
//! pull request or a check run in the forge's own form on another origin is refused, as it could never fire: armed, it
//! would end as `cannot_fire` at once, and an ant arming it again on each wake would be woken in a loop.

use ants_proto::forge::{ForgePullUrl, ForgeRunUrl, canonical_pull as pull, origin_ok};
use ants_proto::{Link, Task, TaskChange, WaitKind};

use crate::tasks::waits::checker::pull_request::{PullRef, is_result};

/// The origin of `url`, its scheme and host lowercased, and what follows the host's slash.
fn split(url: &str) -> Option<(String, &str)> {
    let (scheme, rest) = url.trim().split_once("://")?;
    let (host, path) = rest.split_once('/')?;
    let origin = format!("{}://{}", scheme.to_ascii_lowercase(), host.to_ascii_lowercase());
    origin_ok(&origin).then_some((origin, path))
}

/// `change` with the URL of the colony's forge's pull request it names, if any, in its stored form: none when `change`
/// names no pull request of the forge, or already as stored. `forge` is the origin the forge announced, none while it
/// has announced none, as on a colony with no forge, where every URL stays as named.
pub(in crate::tasks::keeper) fn change(change: &TaskChange, forge: Option<&str>) -> Result<Option<TaskChange>, String> {
    let Some(forge) = forge else { return Ok(None) };
    Ok(match change {
        TaskChange::WaitSet { wait } if wait.kind == WaitKind::PullRequest => {
            let Some(on) = wait.on.as_deref() else { return Ok(None) };
            if ForgePullUrl::parse(on).is_some_and(|url| !url.origin.eq_ignore_ascii_case(forge)) {
                return Err(elsewhere(on.trim(), "pull request", forge, "ACCOUNT/REPO#N"));
            }
            pull(on, forge)?.map(|url| {
                let mut wait = wait.clone();
                wait.on = Some(url);
                TaskChange::WaitSet { wait }
            })
        }
        TaskChange::WaitSet { wait } if wait.kind == WaitKind::CiRun => {
            let on = wait.on.as_deref().unwrap_or_default();
            if ForgeRunUrl::parse(on).is_some_and(|run| !run.origin.eq_ignore_ascii_case(forge)) {
                return Err(elsewhere(on.trim(), "check run", forge, "ACCOUNT/REPO/runs/ID"));
            }
            None
        }
        TaskChange::Linked { link: Link::PullRequest { url, merged, .. } } => pull(url, forge)?.map(|url| {
            let number = url.rsplit('#').next().and_then(|n| n.parse().ok());
            TaskChange::Linked { link: Link::PullRequest { url, number, merged: merged.clone() } }
        }),
        _ => None,
    })
}

/// Why a wait on `url`, a `what` in the form of the colony's forge (`form` after its origin) on another origin than
/// `forge`'s, is refused.
fn elsewhere(url: &str, what: &str, forge: &str, form: &str) -> String {
    format!(
        "{url} is not on this colony's forge ({forge}), so a wait on it could never fire: name the {what} on the \
         forge as {forge}/{form}, or one of GitHub or Forgejo by the URL of its page"
    )
}

/// MCP cannot see the announcement. Confirm a result page belongs to the forge before
/// treating a repeated link as satisfied or accepting a page outside the ordinary parsers.
pub(in crate::tasks::keeper) fn already_linked(
    task: &Task,
    requested: &TaskChange,
    stored: Option<&TaskChange>,
) -> Result<bool, String> {
    let TaskChange::Linked { link: Link::PullRequest { url, merged: None, .. } } = requested else {
        return Ok(false);
    };
    if let Some(TaskChange::Linked { link: Link::PullRequest { url, .. } }) = stored {
        return Ok(is_result(task, url));
    }
    if PullRef::parse(url).is_none() && forge_page(url) {
        return Err(format!("{url} is not a pull request page of the announced forge"));
    }
    Ok(false)
}

/// A possible page of the bus forge. Only the keeper knows whether its origin was announced.
pub(crate) fn forge_page(url: &str) -> bool {
    split(url).is_some_and(|(origin, path)| {
        path.split('/').nth(2).is_some_and(|part| matches!(part, "pull" | "pulls"))
            && matches!(pull(url, &origin), Ok(Some(_)))
    })
}

/// A result linked before the announcement may still name the page on the forge's origin.
pub(super) fn linked_pull(url: &str, origin: &str) -> Option<ForgePullUrl> {
    ForgePullUrl::parse(url).or_else(|| ForgePullUrl::parse(&pull(url, origin).ok()??))
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use ants_proto::{Link, WaitSpec};

    use super::*;

    const FORGE: &str = "https://hub.example";

    fn wait(on: Option<&str>) -> TaskChange {
        TaskChange::WaitSet {
            wait: WaitSpec {
                review_target: None,
                kind: WaitKind::PullRequest,
                on: on.map(str::to_owned),
                deadline: Utc::now() + chrono::TimeDelta::hours(1),
            },
        }
    }

    fn on(change: &TaskChange) -> Option<&str> {
        match change {
            TaskChange::WaitSet { wait } => wait.on.as_deref(),
            _ => None,
        }
    }

    #[test]
    fn each_form_of_a_pull_request_of_the_forge_is_stored_as_account_repo_and_number() {
        for form in [
            "https://hub.example/quang/ants/pulls/7",
            "https://hub.example/quang/ants/pull/7",
            "https://hub.example/quang/ants/pulls/7/files",
            "https://hub.example/quang/ants/pulls/7?w=1",
            "https://hub.example/quang/ants/pulls/7#issuecomment-1",
            "https://hub.example/quang/ants/pulls/7/files#diff-1",
            " HTTPS://Hub.Example/quang/ants/pulls/7 ",
        ] {
            let stored = change(&wait(Some(form)), Some(FORGE)).unwrap().unwrap();
            assert_eq!(on(&stored), Some("https://hub.example/quang/ants#7"), "{form}");
        }
        assert_eq!(change(&wait(Some("https://hub.example/quang/ants#7")), Some(FORGE)), Ok(None), "stored already");
    }

    #[test]
    fn a_link_is_stored_in_the_same_form_with_its_number() {
        let link =
            Link::PullRequest { url: "https://hub.example/quang/ants/pulls/12".to_owned(), number: None, merged: None };
        let stored = change(&TaskChange::Linked { link }, Some(FORGE)).unwrap().unwrap();
        let expected =
            Link::PullRequest { url: "https://hub.example/quang/ants#12".to_owned(), number: Some(12), merged: None };
        assert_eq!(stored, TaskChange::Linked { link: expected });
    }

    #[test]
    fn a_pull_request_the_forge_cannot_hold_is_refused_with_the_form_to_name() {
        for wrong in [
            "https://hub.example/ants#7",
            "https://hub.example/Quang/ants/pulls/7",
            "https://hub.example/quang/an ts/pulls/7",
            "https://hub.example/quang/ants/pulls/0",
            "https://hub.example/quang/ants/pulls/07",
            "https://hub.example/quang/ants/pulls/x",
            "https://hub.example/quang/ants/issues/7",
            "https://hub.example/quang/ants#7a",
            "https://hub.example/quang/ants",
        ] {
            let why = change(&wait(Some(wrong)), Some(FORGE)).unwrap_err();
            assert!(why.contains("https://hub.example/ACCOUNT/REPO#N"), "{wrong}: {why}");
        }
    }

    #[test]
    fn a_wait_in_the_forges_form_on_another_origin_is_refused_as_it_could_never_fire() {
        let run = |on: &str| {
            let mut run = wait(Some(on));
            if let TaskChange::WaitSet { wait } = &mut run {
                wait.kind = WaitKind::CiRun;
            }
            run
        };
        for (other, form) in [
            (wait(Some("https://forge.elsewhere.example/quang/ants#1")), "https://hub.example/ACCOUNT/REPO#N"),
            (wait(Some("http://hub.example/quang/ants#1")), "https://hub.example/ACCOUNT/REPO#N"),
            (wait(Some("https://hub.example:8443/quang/ants#1")), "https://hub.example/ACCOUNT/REPO#N"),
            (run("https://elsewhere.example/quang/ants/runs/R1-1"), "https://hub.example/ACCOUNT/REPO/runs/ID"),
        ] {
            let why = change(&other, Some(FORGE)).unwrap_err();
            assert!(why.contains("is not on this colony's forge (https://hub.example)"), "{other:?}: {why}");
            assert!(why.contains(form), "{other:?}: {why}");
        }
        let stored = change(&wait(Some("HTTPS://Hub.Example/quang/ants#1")), Some(FORGE)).unwrap().unwrap();
        assert_eq!(on(&stored), Some("https://hub.example/quang/ants#1"), "the forge's origin in any case");
        assert_eq!(change(&run("https://hub.example/quang/ants/runs/R1-1"), Some(FORGE)), Ok(None));
        let github = "https://github.com/quang/ants/actions/runs/1";
        assert_eq!(change(&run(github), Some(FORGE)), Ok(None));
        assert_eq!(change(&wait(Some("https://forge.elsewhere.example/quang/ants#1")), None), Ok(None));
    }

    #[test]
    fn other_hosts_other_waits_and_a_colony_with_no_forge_are_left_as_named() {
        let pulls = "https://hub.example/quang/ants/pulls/7";
        assert_eq!(change(&wait(Some("https://dev.example.net/quang/ants/pulls/7")), Some(FORGE)), Ok(None));
        assert_eq!(change(&wait(Some("https://github.com/quang/ants/pull/7")), Some(FORGE)), Ok(None));
        assert_eq!(change(&wait(Some(pulls)), None), Ok(None));
        assert_eq!(change(&wait(None), Some(FORGE)), Ok(None));
        let mut other = wait(Some(pulls));
        if let TaskChange::WaitSet { wait } = &mut other {
            wait.kind = WaitKind::CiRun;
        }
        assert_eq!(change(&other, Some(FORGE)), Ok(None));
    }
}
