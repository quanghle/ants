//! A run's wait on its navigator, as a human's client tells it ([`NavigationWait`]): why it waits (a goal start, a
//! fork with its outcome, a freehand place, a route change asked), on which navigator, since when, and whether the navigator was
//! woken or its detour is under way.

use ants_proto::{MAX_MOVE_REASON, NavigationKind, NavigationWait, one_line};

/// Why the run waits: `to choose where it starts, for its goal`, `at a fork with outcome bug`, `at a freehand place`,
/// or `to take or refuse the detour to bisect dev-a asked: flaky test`.
pub fn why(wait: &NavigationWait) -> String {
    match wait.navigation.kind {
        NavigationKind::Start => "to choose where it starts, for its goal".to_owned(),
        NavigationKind::Fork => match &wait.outcome {
            Some(outcome) => format!("at a fork with outcome {outcome}"),
            None => "at a fork".to_owned(),
        },
        NavigationKind::Freehand => "at a freehand place".to_owned(),
        NavigationKind::Request => match &wait.change {
            Some(change) => format!(
                "to take or refuse the {} to {} {} asked: {}",
                change.kind.as_str(),
                change.place(),
                change.by,
                one_line(&change.reason, MAX_MOVE_REASON)
            ),
            None => "to take or refuse a route change".to_owned(),
        },
    }
}

/// How the navigator stands on the wait: `woken`, `not woken yet`, or `its detour, run …, under way`.
pub fn woken(wait: &NavigationWait) -> String {
    match &wait.navigation.detour {
        Some(run) => format!("its detour, run {run}, under way"),
        None if wait.navigation.woken => "woken".to_owned(),
        None => "not woken yet".to_owned(),
    }
}

/// The wait in a line, `asked` when its navigator was asked as the caller writes it (`3m ago`): `waits on its
/// navigator dev-a at a fork with outcome bug, asked 3m ago, woken`.
pub fn line(wait: &NavigationWait, asked: &str) -> String {
    format!("waits on its navigator {} {}, asked {asked}, {}", wait.navigation.navigator, why(wait), woken(wait))
}

/// The wait in a word, for a column of a listing: `start`, `fork`, `freehand` or `request`.
pub fn marker(wait: &NavigationWait) -> &'static str {
    wait.navigation.kind.as_str()
}

#[cfg(test)]
mod tests {
    use ants_proto::{AskedChange, ChangeKind, Navigation, RunId};
    use chrono::Utc;

    use super::*;

    fn wait(kind: NavigationKind) -> NavigationWait {
        let navigation = Navigation {
            kind,
            navigator: "nav-a".parse().unwrap(),
            leg: 0,
            call: Some(3),
            since: Utc::now(),
            woken: true,
            detour: None,
        };
        NavigationWait { navigation, outcome: None, change: None }
    }

    #[test]
    fn a_wait_tells_why_on_whom_and_how_its_navigator_stands() {
        let fork = NavigationWait { outcome: Some("bug".to_owned()), ..wait(NavigationKind::Fork) };
        assert_eq!(
            line(&fork, "3m ago"),
            "waits on its navigator nav-a at a fork with outcome bug, asked 3m ago, woken"
        );
        assert_eq!(marker(&fork), "fork");
        let mut freehand = wait(NavigationKind::Freehand);
        freehand.navigation.woken = false;
        assert_eq!(why(&freehand), "at a freehand place");
        assert_eq!(woken(&freehand), "not woken yet");
        let detour = RunId::generate();
        freehand.navigation.detour = Some(detour.clone());
        assert_eq!(woken(&freehand), format!("its detour, run {detour}, under way"));
        let change = AskedChange {
            kind: ChangeKind::Detour,
            trail: Some("bisect".parse().unwrap()),
            at: None,
            by: "dev-a".parse().unwrap(),
            reason: "flaky\ntest".to_owned(),
        };
        let request = NavigationWait { change: Some(change), ..wait(NavigationKind::Request) };
        assert_eq!(why(&request), "to take or refuse the detour to bisect dev-a asked: flaky test");
        assert_eq!(why(&wait(NavigationKind::Request)), "to take or refuse a route change");
        let start = wait(NavigationKind::Start);
        assert_eq!(
            line(&start, "1m ago"),
            "waits on its navigator nav-a to choose where it starts, for its goal, asked 1m ago, woken"
        );
        assert_eq!(marker(&start), "start");
    }
}
