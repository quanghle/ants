//! Tests of trail ratings and the finder: ratings' checks, wire form and weights, query matching, evidence, summaries,
//! and how saved trails rank for a task.

use chrono::TimeDelta;

use super::*;
use crate::p;

const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

const CHECKER: &str = "Seen 2026-12-10: waits of kind pull_request on anthub links (https://anthub.quangle.net/quang/ants-web/pulls/10, /pulls/4, /pulls/12; tasks web-wxb, web-c8k, web-2uo) were accepted and sat for over an hour, web-c8k after its PR had merged. PullRef::parse (crates/ants-daemon/src/tasks/waits/checker/pull_request.rs) takes any host with /pulls/N as Forgejo; the trail pr-blocked then fails on every check against an API anthub does not have, the error logged at debug only and the check retried with backoff until the deadline (one to three days). Meanwhile review waits refused the same links, so ants fell back to waiting on a person.

Wanted: a wait on a pull request whose host does not answer as Forgejo (or GitHub) ends at once as cannot fire, with the reason told on the thread, so the ant chooses another wait (a command polling anthub pr show) at once; repeated check failures are told, not only logged at debug. hub-p95.5 adds anthub pull requests as a real kind of wait; this bug keeps waits honest until then and for any other unknown forge.";

const SHARDS: &str = "quang (2026-12-10). The ants test check is the longest CI step on anthub: median 29 min running (p90 33), and with queueing a pull request takes a median 39 min to go green (p90 80). It is mostly waiting, not computing: during runs the 8-vCPU runner VMs show a load under 1. The check runs cargo test with RUST_TEST_THREADS=2 and CARGO_BUILD_JOBS=2, and its e2e and timing tests spend most of the time in fixed sleeps and timeouts (ants-dw8).

Runners now: anthub-ci-01..06 plus anthub-ci-az1/az2 (8 runners on label anthub-linux-amd64, each also with a process on anthub-linux-light). The merge queue for ants runs at depth 3, so gate jobs take more runners too.

Do:
- Split [check.test] into shards (anthub sets SHARD=i/n; README of anthub, 'shards'), for example 3, partitioning the test binaries (or the e2e suites) so each shard does a similar share of the wall time. Measure from the runner logs, which print start and finish times.
- Keep every test run exactly once across the shards. A test added later must land in some shard automatically, not be silently skipped (for example, a hash of the binary name, or a default shard for whatever no list names).
- Coordinate with PR #21 (CARGO_BUILD_JOBS 3 / RUST_TEST_THREADS 8; deny on the light label) rather than conflict with it. Say whether higher thread counts make the timing tests flaky on the runners.
- Each shard compiles the tests again. Report the compile share, so the shard count is chosen knowingly.

Reproduce a shard locally with: anthub ci run test --shard 2/3.";

fn common(script: &str) -> String {
    let line = script.lines().find(|line| line.starts_with("    \"description\": ")).unwrap();
    serde_json::from_str(line.split_once(": ").unwrap().1.trim_end_matches(',')).unwrap()
}

fn corpus() -> Vec<(String, String, Option<String>)> {
    let mut corpus = vec![
        ("code-change".to_owned(), common(include_str!("../../../../../contrib/skills/ants-common-trails/trails/code-change.py")), None),
        ("ci-config-change".to_owned(), common(include_str!("../../../../../contrib/skills/ants-common-trails/trails/ci-config-change.py")), None),
        ("solid-pr-gate".to_owned(), "Read-only Solid 2.0 check before requesting solid-squid reviews. Target Anthub quang/solid-squid with {pr: N} or {url: 'https://anthub.quangle.net/quang/solid-squid#N'}; add head: FULL_SHA to require that exact head. {branch: NAME} checks a pushed branch without a PR. Conflicting targets or heads fail without a report. A fresh reader loads solid-2.0 and reports file:line findings verified by a skeptic. Checks .ts/.tsx under packages/*/src and apps/demo/src; skips at 10 changed lines or fewer. Not a substitute for peer or architecture review.".to_owned(), Some("Resolve and pin the Anthub solid-squid PR number or URL (or pushed branch), then read its Solid 2.0 diff and verify findings. Fails without a report if the requested, resolved, or reviewed target/head disagree.".to_owned())),
        ("solid-pr-handoff".to_owned(), "Read-only author handoff. Anthub open (default) {pr, task?, thread?, closing?}: give a PR number or https://anthub.quangle.net/quang/solid-squid#N. Resolves the exact PR and full SHA, requires its live owning task, and pins solid-pr-gate to the same URL and SHA when over 10 eligible lines change. No review wait on failed or stale evidence. Spec-changing PRs use the manual Anthub handoff. Only the owning task thread declares the wait. Legacy Forgejo only: closeout {author, closing} checks live tasks and head waits; merge {pr} reports approvals, CI and mergeability. Posts, approves and merges nothing.".to_owned(), None),
        ("docs-change".to_owned(), "Make a small docs, README or spec change and open the PR with its Spec line. Args: task (required), repo, files, spec, branch, ant, checker. Edits, has a second step check every link, anchor, path, flag and command the edited text names against the repository, then opens the pull request. Outcome: done (pr_url), broken (the checker's findings after two rounds), head-moved or step-failed.".to_owned(), None),
        ("review-pr".to_owned(), "Review a pull request or the code of a review task and post the verdict. Args: pr (number or URL, required), repo, task, head, ant, skeptic, check_waits (6). Reads the task and design, reviews the diff while it reads CI on the exact head (one non-blocking current-state recheck if pending) and only when CI is missing or failed runs the repository's whole check locally, its check script as is (no CI or FORAGE_CHECK_NOLOCK, so its own lock applies), detached and one at a time per machine (steps wait on its exit file up to 8 minutes each, check_waits times), a skeptic tries to refute each blocking finding, then posts approve or changes as the reviewer's own account. Outcome: approve or changes (reason, head, url; the conductor closes the review task with it), checks-unfinished (with pending: CI still running, or the detached local run's log and exit file, to wait on and run again), retry (head drift), not-posted or step-failed.".to_owned(), None),
        ("answer-review".to_owned(), "Answer the changes a review requested on the attempt's own pull request. Args: pr (required), repo, ant, max_items (12). Collects each ask at the current head, addresses each (changed, answered or declined with a reason), runs the repository's check on the exact head (CI's when it already passed there, else locally, one at a time per machine), pushes, replies on each comment, asks the reviewers again and keeps the merge armed. Outcome: done (head, replied), nothing-to-answer, check-failed, partial (remaining asks or review work) or step-failed.".to_owned(), None),
    ];
    for n in 0..10 {
        corpus.push((format!("filler-{n}"), "Run a task and check the pull request".to_owned(), None));
    }
    corpus
}

fn day(n: i64) -> DateTime<Utc> {
    "2026-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::days(n)
}

fn name(trail: &str) -> TrailName {
    trail.parse().unwrap()
}

fn rating(trail: &str, outcome: RatingOutcome, task: &str, at: i64) -> TrailRating {
    TrailRating {
        trail: name(trail),
        conductor: p("dev-a"),
        run: RunId::generate(),
        outcome,
        task: task.to_owned(),
        why: "it did".to_owned(),
        script: SHA.to_owned(),
        untrusted: false,
        at: day(at),
    }
}

fn finder(query: &str, trails: &[(&str, &str)]) -> Finder<()> {
    let mut finder = Finder::new(Query::new(query), day(10));
    for (trail, description) in trails {
        finder.trail(name(trail), description, Some(SHA.to_owned()), ());
    }
    finder
}

fn names<T>(found: &[Found<T>]) -> Vec<&str> {
    found.iter().map(|found| found.name.as_str()).collect()
}

#[test]
fn a_rating_is_checked_against_its_key_and_bounds() {
    let good = rating("review-changes", RatingOutcome::Worked, "review a PR", 0);
    let key = good.key();
    assert_eq!(key, format!("review-changes.dev-a.{}", good.run));
    good.check_key(&key).unwrap();
    assert!(matches!(good.check_key(&format!("review-changes.dev-b.{}", good.run)), Err(Error::ForeignRating { .. })));
    let broken = [
        TrailRating { task: " ".to_owned(), ..good.clone() },
        TrailRating { task: "t".repeat(MAX_RATING_TASK + 1), ..good.clone() },
        TrailRating { why: String::new(), ..good.clone() },
        TrailRating { why: "w".repeat(MAX_RATING_WHY + 1), ..good.clone() },
        TrailRating { script: SHA.to_uppercase(), ..good.clone() },
        TrailRating { script: SHA[1..].to_owned(), ..good },
    ];
    for rating in broken {
        assert!(matches!(rating.check(), Err(Error::InvalidRating(_))), "{rating:?}");
    }
}

#[test]
fn outcomes_read_and_write_as_lowercase_words() {
    for outcome in RatingOutcome::ALL {
        assert_eq!(outcome.to_string().parse::<RatingOutcome>().unwrap(), outcome);
        assert_eq!(serde_json::to_value(outcome).unwrap(), outcome.as_str());
    }
    assert!("good".parse::<RatingOutcome>().is_err());
}

#[test]
fn an_old_rating_or_one_of_another_script_weighs_half() {
    let rating = rating("t", RatingOutcome::Worked, "x", 0);
    assert_eq!(rating.weight(Some(SHA), day(89)), 1.0);
    assert_eq!(rating.weight(Some(SHA), day(91)), 0.5);
    assert_eq!(rating.weight(Some("other"), day(1)), 0.5);
    assert_eq!(rating.weight(Some("other"), day(91)), 0.5);
    assert_eq!(rating.weight(None, day(1)), 0.5);
}

#[test]
fn a_query_matches_texts_sharing_two_of_its_stemmed_words_or_all_of_fewer() {
    let query = Query::new("Reviewing the Rust changes");
    assert!(query.matches("review a change"));
    assert!(query.matches("rust reviews"));
    assert!(!query.matches("review a pull request"));
    assert!(query.matches_trail(&name("review-changes"), "every changed file"));
    assert!(Query::new("deploys").matches("deploying the site"));
    assert!(!Query::new("deploys").matches("the site"));
    assert!(Query::new("the").is_empty());
    assert!(!Query::new("the").matches("the"), "a query without words matches no text");
    assert!(!Query::new("CI").matches_trail(&name("ci"), "run CI"));
}

#[test]
fn evidence_adds_worked_to_alpha_failed_to_beta_and_partly_half_to_each() {
    let mut finder = finder("review rust changes", &[("review-changes", "")]);
    finder.rating(rating("review-changes", RatingOutcome::Worked, "review rust changes", 9));
    finder.rating(rating("review-changes", RatingOutcome::Failed, "review rust changes", 9));
    finder.rating(rating("review-changes", RatingOutcome::Partly, "review rust changes", 9));
    finder.rating(TrailRating {
        script: "f".repeat(64),
        ..rating("review-changes", RatingOutcome::Worked, "rust changes", 9)
    });
    finder.rating(rating("review-changes", RatingOutcome::Failed, "write the docs", 9));
    let evidence = &finder.trails[&name("review-changes")];
    assert_eq!((evidence.alpha, evidence.beta), (3.0, 2.5));
    assert_eq!(evidence.matching.counts, Counts { worked: 2, partly: 1, failed: 1 });
}

#[test]
fn a_summary_keeps_the_latest_ratings_newest_first() {
    let mut summary = RatingSummary::default();
    for at in [3, 1, 5, 2, 4] {
        summary.add(rating("t", RatingOutcome::Worked, &format!("task {at}"), at));
    }
    let ats: Vec<_> = summary.latest.iter().map(|rating| rating.at).collect();
    assert_eq!(ats, [day(5), day(4), day(3)]);
    assert_eq!(summary.counts.total(), 5);
    let json = serde_json::to_value(&summary).unwrap();
    assert_eq!((json["worked"].as_u64(), json["latest"].as_array().map(Vec::len)), (Some(5), Some(3)));
}

#[test]
fn trails_match_by_name_description_or_a_rated_task() {
    let mut search =
        finder("rust review", &[("rust-review", ""), ("checker", "Review Rust code"), ("lint", ""), ("docs", "")]);
    search.rating(rating("lint", RatingOutcome::Worked, "a rust review of the parser", 1));
    search.rating(rating("docs", RatingOutcome::Worked, "write the docs", 1));
    search.rating(rating("gone", RatingOutcome::Worked, "rust review", 1));
    let found = search.rank(&ThreadId::generate(), MAX_FIND_TRAILS);
    let mut found = names(&found);
    found.sort_unstable();
    assert_eq!(found, ["checker", "lint", "rust-review"]);
    let mut wordless = finder("CI", &[("ci", "run CI"), ("b", "")]);
    wordless.rating(rating("b", RatingOutcome::Worked, "CI", 1));
    assert!(wordless.rank(&ThreadId::generate(), MAX_FIND_TRAILS).is_empty(), "a query without words finds none");
}

#[test]
fn a_trail_with_no_rating_on_a_matching_task_is_worth_exploring() {
    let mut finder = finder("rust review", &[("rust-review", ""), ("rust-check", "review")]);
    finder.rating(rating("rust-check", RatingOutcome::Worked, "rust review", 1));
    finder.rating(rating("rust-review", RatingOutcome::Worked, "deploy", 1));
    let found = finder.rank(&ThreadId::generate(), MAX_FIND_TRAILS);
    let exploring: Vec<_> = found.iter().map(|found| (found.name.as_str(), found.exploring())).collect();
    assert!(exploring.contains(&("rust-review", true)) && exploring.contains(&("rust-check", false)));
}

#[test]
fn a_search_ranks_the_same_on_a_thread_and_a_new_trail_leaves_the_draws_of_others() {
    let thread = ThreadId::generate();
    let trails = [("a-review", ""), ("b-review", ""), ("c-review", ""), ("d-review", "")];
    let draws = |found: Vec<Found<()>>| -> BTreeMap<String, f64> {
        found.into_iter().map(|found| (found.name.to_string(), found.draw)).collect()
    };
    let first = draws(finder("review", &trails).rank(&thread, MAX_FIND_TRAILS));
    assert_eq!(first, draws(finder("reviews", &trails).rank(&thread, MAX_FIND_TRAILS)));
    let mut more = trails.to_vec();
    more.push(("e-review", ""));
    let with_more = draws(finder("review", &more).rank(&thread, MAX_FIND_TRAILS));
    assert!(first.iter().all(|(trail, draw)| with_more[trail] == *draw));
    let limited = finder("review", &trails).rank(&thread, 2);
    assert_eq!(limited.len(), 2);
    assert!(limited[0].draw >= limited[1].draw);
}

#[test]
fn a_trail_that_mostly_worked_outranks_one_that_mostly_failed() {
    let mut wins = 0;
    for _ in 0..200 {
        let mut finder = finder("rust review", &[("good-review", "rust"), ("bad-review", "rust")]);
        for n in 0..10 {
            let (good, bad) = if n == 0 {
                (RatingOutcome::Failed, RatingOutcome::Worked)
            } else {
                (RatingOutcome::Worked, RatingOutcome::Failed)
            };
            finder.rating(rating("good-review", good, "rust review", 9));
            finder.rating(rating("bad-review", bad, "rust review", 9));
        }
        if finder.rank(&ThreadId::generate(), 1)[0].name.as_str() == "good-review" {
            wins += 1;
        }
    }
    assert!(wins >= 190, "{wins} of 200");
}

#[test]
fn a_trail_serves_a_task_its_description_matches_with_more_worked_than_failed() {
    assert!(serves(true, &Counts { worked: 2, partly: 0, failed: 1 }));
    assert!(!serves(true, &Counts { worked: 1, partly: 3, failed: 1 }));
    assert!(!serves(false, &Counts { worked: 5, partly: 0, failed: 0 }));
    assert_eq!(Counts { worked: 3, partly: 1, failed: 0 }.rate(), Some(0.875));
    assert_eq!(Counts::default().rate(), None);
}

#[test]
fn a_rating_dated_ahead_of_now_counts_for_nothing() {
    let mut finder = finder("review rust changes", &[("review-changes", "")]);
    finder.rating(rating("review-changes", RatingOutcome::Worked, "review rust changes", 9));
    finder.rating(rating("review-changes", RatingOutcome::Worked, "review rust changes", 400));
    let within = TrailRating {
        at: day(10) + TRAIL_CLOCK_SKEW,
        ..rating("review-changes", RatingOutcome::Failed, "review rust changes", 0)
    };
    assert!(within.dated(day(10)) && !within.dated(day(10) - TimeDelta::seconds(1)));
    finder.rating(within);
    let evidence = &finder.trails[&name("review-changes")];
    assert_eq!(evidence.matching.counts, Counts { worked: 1, partly: 0, failed: 1 });
    assert_eq!((evidence.alpha, evidence.beta), (2.0, 2.0));
}

#[test]
fn a_summary_counts_the_ratings_of_untrusted_runs() {
    let mut summary = RatingSummary::default();
    summary.add(TrailRating { untrusted: true, ..rating("deploy", RatingOutcome::Worked, "ship it", 1) });
    summary.add(rating("deploy", RatingOutcome::Failed, "ship it", 2));
    assert_eq!((summary.counts.total(), summary.untrusted), (2, 1));
    assert!(!summary.latest[0].untrusted && summary.latest[1].untrusted, "the latest first");
    let json = serde_json::to_value(&summary.latest[0]).unwrap();
    assert!(json.get("untrusted").is_none(), "a trusted run's rating names no mark: {json}");
}

#[test]
fn a_trail_whose_own_text_fits_outranks_one_found_through_ratings_whatever_their_draws() {
    let task = "Flaky test of the pull request gate: review the failing run and fix the intermittent test";
    for _ in 0..50 {
        let mut finder = finder(
            task,
            &[
                ("fix-flaky-test", "Fixes a flaky test or an intermittent failure"),
                ("diff-check", "Checks a diff before approval"),
                ("lint", "Runs the linter"),
            ],
        );
        for _ in 0..30 {
            finder.rating(rating("diff-check", RatingOutcome::Worked, "review the pull request and test its run", 9));
        }
        let found = finder.rank(&ThreadId::generate(), MAX_FIND_TRAILS);
        assert_eq!(names(&found), ["fix-flaky-test", "diff-check"]);
    }
}

#[test]
fn rare_stems_outrank_common_stems_even_with_many_successful_ratings() {
    let task = "fix a flaky test: race, run review";
    for _ in 0..30 {
        let mut finder = finder(task, &[("fix-flaky-test", "find the race"), ("gate", "fix test run review")]);
        for i in 0..10 {
            finder.trail(name(&format!("check-{i}")), "fix test run review", None, ());
        }
        for _ in 0..30 {
            finder.rating(rating("gate", RatingOutcome::Worked, task, 9));
        }
        let found = finder.rank(&ThreadId::generate(), MAX_FIND_TRAILS);
        assert_eq!(found[0].name.as_str(), "fix-flaky-test");
        assert!(names(&found).contains(&"gate"));
    }
}

fn owns(texts: &[&str]) -> Vec<BTreeSet<String>> {
    texts.iter().map(|text| Query::own_words(&name("t"), text)).collect()
}

#[test]
fn a_trail_covering_the_rare_words_of_a_search_is_closer_than_one_covering_generic_ones() {
    let mut texts = vec!["Fixes a flaky test, finds the race", "Fix test run review diff"];
    texts.extend(["fix test run review"; 10]);
    let fits = Query::new("fix a flaky test: race, run review").fits(&owns(&texts));
    assert_eq!(fits[0], Fit::Close, "flaky and race weigh much, and are covered");
    assert_eq!(fits[1], Fit::Described, "fix test run review are in every text, and weigh little");
}

#[test]
fn a_trail_covering_seven_tenths_of_the_best_coverage_is_close_and_one_covering_less_is_not() {
    let texts = ["alpha beta gamma delta kappa", "alpha beta gamma", "delta kappa", "sigma"];
    let query = Query::new("alpha beta gamma delta kappa sigma");
    assert_eq!(query.fits(&owns(&texts)), [Fit::Close, Fit::Described, Fit::Described, Fit::Rated]);
    let texts = ["alpha beta gamma delta kappa", "alpha beta gamma delta", "alpha beta gamma", "kappa"];
    assert_eq!(query.fits(&owns(&texts)), [Fit::Close, Fit::Close, Fit::Described, Fit::Rated]);

    let words = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel", "india", "juliet"];
    let mut texts = vec![words.join(" "), words.join(" ")];
    for count in [7, 6] {
        for n in 0..words.len() {
            texts.push(words.iter().cycle().skip(n).take(count).copied().collect::<Vec<_>>().join(" "));
        }
    }
    let texts: Vec<_> = texts.iter().map(String::as_str).collect();
    let fits = Query::new(&words.join(" ")).fits(&owns(&texts));
    assert!(fits[2..12].iter().all(|fit| *fit == Fit::Close), "each word has the same weight; 7 of 10 are close");
    assert!(fits[12..].iter().all(|fit| *fit == Fit::Described), "6 of 10 are not close");
}

#[test]
fn a_search_no_text_shares_two_words_with_has_no_close_fit() {
    assert_eq!(Query::new("alpha beta").fits(&owns(&["alpha", "beta", "gamma"])), [Fit::Rated; 3]);
    assert_eq!(Query::new("alpha beta").fits(&[]), Vec::<Fit>::new());
    assert_eq!(Query::default().fits(&owns(&["alpha beta"])), [Fit::Rated]);
}

#[test]
fn a_short_search_is_covered_by_a_text_sharing_all_of_it() {
    let fits = Query::new("review").fits(&owns(&["Reviews a diff", "Deploys"]));
    assert_eq!(fits, [Fit::Close, Fit::Rated]);
}

#[test]
fn url_boilerplate_does_not_make_an_unrelated_trail_fit() {
    let text = "Review https://anthub.quangle.net/quang/ants-web/pulls/10 and \
                https://github.com/owner/solid-squid#N, not https://forge.example/api/v1/version.";
    let query = Query::new(text);
    for word in ["review", "anthub", "ant", "web", "pull", "github", "solid", "squid", "forg", "api", "version"] {
        assert!(query.words.contains(word), "{word} missing: {:?}", query.words);
    }
    for word in ["http", "https", "quangl", "quang", "net", "com", "owner", "exampl"] {
        assert!(!query.words.contains(word), "{word} should not match: {:?}", query.words);
    }
    assert!(Query::new("https://forge.example/api/v1/version").matches("API version"));
    assert!(!Query::new("https://forge.example/api/v1/version").matches("https://other.example/owner/repo"));
    assert_eq!(Query::new("HTTPS://forge.example/api/v1/version"), Query::new("https://forge.example/api/v1/version"));
}

#[test]
fn plain_forge_repository_urls_omit_the_account_but_keep_the_service_and_repository() {
    for (url, expected) in [
        ("https://anthub.quangle.net/quang/ants", "anthub ants"),
        ("https://anthub.quangle.net/quang/ants/", "anthub ants"),
        ("https://github.com/quanghle/ants-web", "github ants web"),
        ("https://www.github.com/owner/solid-squid/", "github solid squid"),
        ("https://github.com/owner/repo?tab=readme", "github repo"),
        ("https://forge.example/api/v1/version", "forg api version"),
        ("https://forge.example/owner/repo", "forg owner repo"),
    ] {
        assert_eq!(Query::new(url), Query::new(expected), "{url}");
    }
    assert!(!Query::new("https://anthub.quangle.net/quang/ants").matches("quang"));
    assert!(!Query::new("https://github.com/quanghle/ants-web").matches("quanghle"));
}

#[test]
fn deployed_diagnostic_checker_and_sharding_bodies_find_their_trails_and_places() {
    use crate::{Place, TrailMap};

    let corpus = corpus();
    for (task, target) in [(CHECKER, "code-change"), (SHARDS, "ci-config-change")] {
        let mut finder = finder(task, &[]);
        let map = TrailMap::new(day(10));
        let mut places = Vec::new();
        for (name, description, place_description) in &corpus {
            finder.trail(name.parse().unwrap(), description, Some(SHA.to_owned()), ());
            let place = if place_description.is_some() {
                Place { trail: name.parse().unwrap(), at: Some("gate".to_owned()) }
            } else {
                Place { trail: name.parse().unwrap(), at: None }
            };
            places.push((place, place_description.as_deref().unwrap_or(description)));
        }
        for _ in 0..30 {
            finder.rating(rating("solid-pr-gate", RatingOutcome::Worked, task, 9));
            finder.rating(rating("solid-pr-handoff", RatingOutcome::Worked, task, 9));
        }
        let query = Query::new(task);
        let own: Vec<_> =
            corpus.iter().map(|(name, description, _)| Query::own_words(&name.parse().unwrap(), description)).collect();
        let fits = query.fits(&own);
        let target_at = corpus.iter().position(|(name, _, _)| name == target).unwrap();
        assert_eq!(fits[target_at], Fit::Close, "{target} should fit the work, not just its ratings");
        for thread in ["ranking-regression".parse().unwrap(), "another-ranking-regression".parse().unwrap()] {
            let found = finder.clone().rank(&thread, 5);
            assert!(names(&found).contains(&target), "saved: {target} missing: {:?}", names(&found));
            let starts = map.starts(places.iter().map(|(place, description)| (place, *description)), &query, &thread);
            let starts: Vec<_> = starts.iter().take(5).map(|start| start.summary.edge.to.trail.as_str()).collect();
            assert!(starts.contains(&target), "places: {target} missing: {starts:?}");
        }
    }
}
