//! Tests of a trail's meta: its literal shape, its places and their checks, and syntax errors.

use super::*;

const META: &str = r#"meta = {"name": "review", "description": "Reviews files", "phases": ["scan", "check"]}
"#;

#[test]
fn the_literal_meta_is_read_without_running_the_script() {
    let script = format!("{META}raise ValueError('never run')\n");
    let meta = check(&script).unwrap();
    assert_eq!(meta.name, "review");
    assert_eq!(meta.description, "Reviews files");
    assert_eq!(meta.phases, ["scan", "check"]);
}

#[test]
fn route_changes_default_to_auto_and_take_only_auto_ask_or_off() {
    let meta =
        |extra: &str| check(&format!("meta = {{\"name\": \"a\", \"description\": \"b\", \"phases\": []{extra}}}\n"));
    assert_eq!(meta("").unwrap().route_changes, RouteChanges::Auto);
    assert_eq!(meta(", \"route_changes\": \"ask\"").unwrap().route_changes, RouteChanges::Ask);
    let e = meta(", \"route_changes\": \"often\"").unwrap_err().to_string();
    assert!(e.contains("route_changes \"often\""), "{e}");
}

#[test]
fn a_script_without_a_literal_meta_first_is_refused() {
    for script in [
        "x = 1\n",
        "import asyncio\nmeta = {\"name\": \"a\", \"description\": \"b\", \"phases\": []}\n",
        "meta = dict(name=\"a\", description=\"b\", phases=[])\n",
        "meta = {\"name\": NAME, \"description\": \"b\", \"phases\": []}\n",
        "meta = {\"name\": \"a\", \"description\": \"b\"}\n",
        "meta = {\"name\": \"a\", \"description\": \"b\", \"phases\": [1]}\n",
        "meta = {\"name\": \"a b\", \"description\": \"b\", \"phases\": []}\n",
        "meta = {\"name\": \"a\", \"description\": \"b\", \"phases\": [], \"extra\": 1}\n",
        "",
    ] {
        assert!(matches!(check(script), Err(TrailError::Meta(_))), "{script:?}: {:?}", check(script));
    }
}

#[test]
fn a_syntax_error_names_the_script_line() {
    let script = format!("{META}\nx = (\n");
    let Err(TrailError::Syntax(error)) = check(&script) else { panic!("{:?}", check(&script)) };
    assert!(error.contains(r#"File "trail.py", line 4"#), "{error}");
    assert!(error.ends_with("SyntaxError: unexpected EOF while parsing"), "{error}");
}

const WAYPOINTS: &str = r#"meta = {
    "name": "fix",
    "description": "Fixes",
    "phases": [],
    "waypoints": {
        "triage": {"description": "Sorts the issue", "takes": "the issue", "outcomes": {"bug": "a bug", "question": "a question"}},
        "patch": {"description": "Patches the bug"},
        "report": {"description": "Reports to the issue", "freehand": "Write what was found to the issue."},
    },
}
"""Triage, then patch."""
import json
from asyncio import gather
LABELS = ["bug", "chore"]
LIMIT: int = 3
class Plan:
    steps = [1, 2]
def label(text):
    return text
async def triage(state):
    return await agent("triage")
async def patch(state, retries=1, *, draft=False):
    pass
pass
"#;

/// The line a statement put after `import json` in [`WAYPOINTS`] is on.
const AFTER_IMPORT: usize = 13;

fn refused(script: &str) -> String {
    match check(script) {
        Err(TrailError::Meta(why)) => why,
        other => panic!("{script}: {other:?}"),
    }
}

/// A trail of meta's `waypoints` and then `defs`.
fn with(waypoints: &str, defs: &str) -> String {
    format!("meta = {{\"name\": \"a\", \"description\": \"\", \"phases\": [], \"waypoints\": {waypoints}}}\n{defs}")
}

/// A trail of one place, `go`, of `spec`, an async def.
fn go(spec: &str) -> String {
    with(&format!("{{\"go\": {spec}}}"), "async def go(state):\n    pass\n")
}

#[test]
fn places_are_read_in_order_with_the_meta_and_the_first_is_the_start() {
    let meta = check(WAYPOINTS).unwrap();
    assert_eq!(meta.waypoints().collect::<Vec<_>>(), ["triage", "patch", "report"]);
    assert_eq!(meta.entry(None), Ok(Some("triage")));
    assert_eq!(meta.entry(Some("patch")), Ok(Some("patch")));
    assert_eq!(
        meta.entry(Some("review")),
        Err("trail fix has no waypoint \"review\"; its waypoints are triage, patch, report".to_owned())
    );
    let triage = meta.place(None).unwrap();
    assert_eq!(meta.place(Some("triage")), Some(triage), "the start is the first place");
    assert_eq!((triage.description.as_str(), triage.takes.as_deref()), ("Sorts the issue", Some("the issue")));
    assert_eq!(triage.outcomes.keys().collect::<Vec<_>>(), ["bug", "question"]);
    assert_eq!(triage.outcomes["bug"], "a bug");
    let report = meta.place(Some("report")).unwrap();
    assert_eq!(report.freehand.as_deref(), Some("Write what was found to the issue."));
    assert!(meta.place(Some("patch")).unwrap().freehand.is_none() && meta.place(Some("review")).is_none());

    let plain = check(&format!("{META}x = 1\n")).unwrap();
    assert_eq!(plain.waypoints().count(), 0);
    assert_eq!(plain.entry(None), Ok(None));
    assert!(plain.entry(Some("x")).unwrap_err().contains("is entered only at its start"));
    let start = PlaceSpec { description: "Reviews files".to_owned(), ..PlaceSpec::default() };
    assert_eq!(plain.places, [TrailPlace { at: None, spec: start }], "its start alone, described by the meta");
}

#[test]
fn an_outcome_is_one_its_place_declares() {
    let meta = check(WAYPOINTS).unwrap();
    assert_eq!(meta.check_outcome(Some("triage"), "bug"), Ok(()));
    assert_eq!(meta.check_outcome(None, "question"), Ok(()));
    assert_eq!(
        meta.check_outcome(Some("triage"), "chore"),
        Err("declares no outcome \"chore\"; its outcomes are bug, question".to_owned())
    );
    assert_eq!(
        meta.check_outcome(Some("patch"), "done"),
        Err("declares no outcomes, so none named \"done\"".to_owned())
    );
    assert!(meta.check_outcome(Some("review"), "done").unwrap_err().contains("is no place of trail fix"));

    let outcomes = r#", "outcomes": {"approved": "merge it", "changes": "fix it first"}"#;
    let plain = check(&META.replacen("]}", &format!("]{outcomes}}}"), 1)).unwrap();
    assert_eq!(plain.check_outcome(None, "approved"), Ok(()));
    assert_eq!(
        plain.check_outcome(None, "merged"),
        Err("declares no outcome \"merged\"; its outcomes are approved, changes".to_owned())
    );
}

#[test]
fn a_freehand_place_names_no_def_and_a_scripted_one_its_async_def() {
    let freehand = r#"{"go": {"description": "Goes", "freehand": "Go there."}}"#;
    assert!(check(&with(freehand, "")).unwrap().place(Some("go")).unwrap().freehand.is_some());
    let error = refused(&with(freehand, "async def go(state):\n    pass\n"));
    assert!(error.contains("\"go\" is a freehand place, which names no def"), "{error}");
    let error = refused(&with(r#"{"go": {"description": "Goes"}}"#, ""));
    assert!(error.contains("names no top-level async def; a place no script runs gives \"freehand\""), "{error}");
    assert!(enter(WAYPOINTS, "report").unwrap_err().contains("fix@report is a freehand place, which no script runs"));
    assert!(enter(WAYPOINTS, "patch").unwrap().ends_with("\nawait patch(args)\n"));
}

#[test]
fn a_waypoint_without_its_async_def_or_listed_twice_or_misnamed_is_refused() {
    let place = r#"{"description": "Goes"}"#;
    let one = |defs: &str| with(&format!("{{\"go\": {place}}}"), defs);
    let many: Vec<String> = (0..=MAX_WAYPOINTS).map(|i| format!("\"w{i}\": {place}")).collect();
    let cases = [
        (one("async def other(state):\n    pass\n"), "names no top-level async def"),
        (one("def go(state):\n    pass\n"), "names a def, not an async def"),
        (one("class C:\n    async def go(state):\n        pass\n"), "names no top-level async def"),
        (one("async def go():\n    pass\n"), "takes one argument"),
        (one("async def go(a, b):\n    pass\n"), "takes one argument"),
        (one("async def go(state, *, how):\n    pass\n"), "takes one argument"),
        (with(&format!("{{\"go\": {place}, \"go\": {place}}}"), ""), "declares waypoint \"go\" twice"),
        (with(r#"["go"]"#, ""), "waypoints is a literal dict of places by waypoint"),
        (with("{}", ""), "declares no place: leave it out"),
        (with(&format!("{{{}}}", many.join(", ")), ""), "a trail has at most 32"),
    ];
    for (script, why) in cases {
        let error = refused(&script);
        assert!(error.contains(why), "{script}: {error}");
    }
    for name in ["", "a b", "1go", "__go", "go-on", "café"] {
        let error = refused(&with(&format!("{{{name:?}: {place}}}"), ""));
        assert!(error.contains("is no Python name"), "{name:?}: {error}");
    }
}

#[test]
fn a_place_is_a_literal_described_dict_of_known_keys_and_bounded_outcomes() {
    let many: Vec<String> = (0..=ants_proto::MAX_PLACE_OUTCOMES).map(|i| format!("\"o{i}\": \"means\"")).collect();
    let many = format!(r#"{{"description": "Goes", "outcomes": {{{}}}}}"#, many.join(", "));
    for (spec, why) in [
        (r#""Goes""#, "\"go\" is a literal dict"),
        ("{}", "\"go\" lacks a description"),
        (r#"{"description": " "}"#, "\"go\" lacks a description"),
        (r#"{"description": DESCRIPTION}"#, "\"go\"'s description is a literal string"),
        (r#"{"description": "Goes", "how": "fast"}"#, "\"go\" has no key \"how\""),
        (r#"{"description": "Goes", "takes": 1}"#, "\"go\"'s takes is a literal string"),
        (r#"{"description": "Goes", "outcomes": ["ok"]}"#, "\"go\"'s outcomes is a literal dict"),
        (r#"{"description": "Goes", "outcomes": {"ok": 1}}"#, "\"go\"'s outcomes is a literal dict"),
        (r#"{"description": "Goes", "outcomes": {"ok": "a", "ok": "b"}}"#, "names outcome \"ok\" twice"),
        (r#"{"description": "Goes", "outcomes": {"not ok": "a"}}"#, "its outcome \"not ok\" is no name"),
        (r#"{"description": "Goes", "outcomes": {"ok": "a\nb"}}"#, "outcome ok's meaning is one line"),
        (r#"{"description": "Goes\nthere"}"#, "its description is one line"),
        (many.as_str(), "it declares 17 outcomes; a place has at most 16"),
    ] {
        let error = refused(&go(spec));
        assert!(error.starts_with("meta's waypoint \"go\"") && error.contains(why), "{spec}: {error}");
    }
    let error = refused(&with(r#"{"go": {"description": "Goes", "freehand": ""}}"#, ""));
    assert!(error.contains("its freehand instructions have 1-4000 characters"), "{error}");
    let good =
        go(r#"{"description": "Goes " "on", "takes": "where", "outcomes": {"there": "arrived", "lost-2": "not"}}"#);
    let meta = check(&good).unwrap();
    assert_eq!(meta.place(Some("go")).unwrap().description, "Goes on", "implicit concatenation is literal too");
}

#[test]
fn outcomes_beside_the_description_are_for_a_trail_without_waypoints_alone() {
    let error = refused(&with(r#"{"go": {"description": "Goes"}}, "outcomes": {"ok": "fine"}"#, ""));
    assert!(error.contains("a trail with waypoints declares the outcomes of each in its own"), "{error}");
    let error = refused(&META.replacen("]}", r#"], "outcomes": {"bad name": "x"}}"#, 1));
    assert!(error.starts_with("meta's outcomes: its outcome \"bad name\" is no name"), "{error}");
    let error = refused(&META.replacen("]}", r#"], "outcomes": "ok"}"#, 1));
    assert!(error.starts_with("meta's outcomes is a literal dict"), "{error}");
}

#[test]
fn a_trail_with_waypoints_holds_no_steps_at_its_top_level() {
    for statement in [
        "await agent('a')",
        "x = await agent('a')",
        "if args:\n    LIMIT = 1",
        "for i in range(2):\n    pass",
        "log('hi')",
        "async def go(state, x=await agent('a')):\n    pass",
        "async def go(state, *, x=await agent('a')):\n    pass",
        "@deco(await agent('a'))\nasync def go(state):\n    pass",
        "@deco(await agent('a'))\nclass C:\n    pass",
    ] {
        let script = WAYPOINTS.replacen("import json\n", &format!("import json\n{statement}\n"), 1);
        let error = refused(&script);
        assert!(
            error.starts_with(&format!("line {AFTER_IMPORT}: a trail with waypoints holds only")),
            "{statement}: {error}"
        );
    }
    for statement in [
        "def go(x: await agent('a')):\n    pass",
        "def go(x) -> await agent('a'):\n    pass",
        "class C(await agent('a')):\n    pass",
        "class C(metaclass=await agent('a')):\n    pass",
        "class C:\n    x = await agent('a')",
        "class C:\n    def go(self, x=await agent('a')):\n        pass",
        "class C:\n    if True:\n        def go(self, x=await agent('a')):\n            pass",
    ] {
        let script = WAYPOINTS.replacen("import json\n", &format!("import json\n{statement}\n"), 1);
        assert!(check(&script).is_err(), "{statement}");
    }
    for statement in [
        "@deco(LIMIT)\nasync def helper(state, x=LIMIT, *, y: int = 2) -> dict:\n    return await agent('a')",
        "@deco\nclass C:\n    async def go(self, x=[1]):\n        await agent('a')",
    ] {
        let script = WAYPOINTS.replacen("import json\n", &format!("import json\n{statement}\n"), 1);
        assert!(check(&script).is_ok(), "{statement}: {:?}", check(&script));
    }
}
