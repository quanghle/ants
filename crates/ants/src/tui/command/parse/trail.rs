//! What `/trail` asks of the saved trails and the runs of trails, read from the words after it as `ants trail` reads
//! its arguments.

use ants_proto::{RatingOutcome, ThreadId, TrailLimits, UserId};
use clap::builder::TypedValueParser as _;
use serde_json::Value;

use super::{first_word, flags, subcommand};
use crate::trails::LimitArgs;
use crate::trails::map::MapArgs;
use crate::trails::runs::Pick;
use crate::tui::trail::{Job, Source};

/// What `/trail` asks of the saved trails and the runs of trails, as `ants trail` does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trail {
    /// Start a run of the saved trail, or for the goal, `source` names with `args`, a JSON value, on `conductor`, else
    /// whom a message naming no one goes to, under `limits`, reporting on `thread`, else a new one, once confirmed.
    Run {
        source: Source,
        conductor: Option<UserId>,
        args: Option<Value>,
        limits: TrailLimits,
        thread: Option<OnThread>,
    },
    /// What asks nothing of the view shown.
    Job(Job),
}

/// The thread `/trail run --thread` names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OnThread {
    /// A thread, by its id or a start of one, as `/goto` takes it.
    Id(String),
    /// The thread most recently active among those read: `last`.
    Last,
    /// The thread slash commands act on, the open one, else the one selected: `here`.
    Here,
}

impl std::str::FromStr for OnThread {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "last" => Ok(Self::Last),
            "here" => Ok(Self::Here),
            id if id.parse::<ThreadId>().is_ok() => Ok(Self::Id(id.to_owned())),
            id => Err(format!("{id} is no thread id, start of one, `last` or `here`")),
        }
    }
}

/// What `/trail`'s `args` ask, or why not: None for its usage.
pub(super) fn read(args: &str) -> Result<Trail, Option<String>> {
    let error = |e: &dyn std::fmt::Display| Some(e.to_string());
    match first_word(args) {
        ("list", "") => Ok(Trail::Job(Job::List)),
        ("show", what) if !what.is_empty() && !what.contains(char::is_whitespace) => {
            what.to_ascii_lowercase().parse().map(|what| Trail::Job(Job::Show(what))).map_err(|e| error(&e))
        }
        ("tips", rest) => flags("/trail tips", rest).map(|args| Trail::Job(Job::Tips(args))),
        ("runs", "") => Ok(Trail::Job(Job::Runs)),
        ("run", rest) if !rest.is_empty() => run(rest),
        ("stop", run) if !run.is_empty() && !run.contains(char::is_whitespace) => {
            run.parse().map(|run| Trail::Job(Job::Stop(run))).map_err(|e: String| Some(e))
        }
        ("resume", rest) if !rest.is_empty() => resume(rest),
        ("map", "") => Ok(Trail::Job(Job::Map(MapArgs::default()))),
        ("map", rest) => match first_word(rest) {
            ("pin" | "ban" | "unpin", _) => subcommand("/trail map", rest).map(|mark| Trail::Job(Job::Mark(mark))),
            _ => flags("/trail map", rest).map(|args| Trail::Job(Job::Map(args))),
        },
        ("place", rest) if !rest.is_empty() => {
            subcommand("/trail place", rest).map(|place| Trail::Job(Job::Place(place)))
        }
        ("credit", rest) if !rest.is_empty() => {
            let CreditArgs { run, outcome, why } = flags("/trail credit", rest)?;
            Ok(Trail::Job(Job::Credit { run, outcome, why }))
        }
        _ => Err(None),
    }
}

/// The run `/trail run`'s `args` ask for: the trail's name, unless `--goal` gives the run's goal instead, then the
/// conductor and the options of `ants trail run` in any order, then the script's args; None for its usage.
fn run(args: &str) -> Result<Trail, Option<String>> {
    let error = |e: &dyn std::fmt::Display| Some(e.to_string());
    let (name, rest) = match first_word(args) {
        (word, _) if word.starts_with(['-', '@']) => (None, args),
        (name, rest) => (Some(name.parse().map_err(|e| error(&e))?), rest),
    };
    let (Options { conductor, limits, thread, goal }, rest) = options(rest, true)?;
    let source = match (name, goal) {
        (Some(name), None) => Source::Saved(name),
        (None, Some(goal)) => Source::Goal(ants_proto::check_goal(&goal).map_err(|e| Some(format!("--goal: {e}")))?),
        (Some(_), Some(_)) => return Err(Some(format!("{GOAL} takes the place of a trail's name"))),
        (None, None) => return Err(Some("name a trail to run, or --goal".to_owned())),
    };
    let limits = limits.over(TrailLimits::DEFAULT).map_err(|e| error(&e))?;
    let args = match rest {
        "" => None,
        json => Some(crate::trails::start::json_args(json).map_err(|e| Some(format!("ARGS {e}")))?),
    };
    Ok(Trail::Run { source, conductor, args, limits, thread })
}

/// The resume `/trail resume`'s `args` ask for: the run, then the options of `ants trail resume` naming limits; None
/// for its usage.
fn resume(args: &str) -> Result<Trail, Option<String>> {
    let (run, rest) = first_word(args);
    let run = run.parse().map_err(|e: String| Some(e))?;
    let (Options { limits, .. }, rest) = options(rest, false)?;
    if !rest.is_empty() {
        return Err(None);
    }
    limits.over(TrailLimits::DEFAULT).map_err(|e| Some(e.to_string()))?;
    Ok(Trail::Job(Job::Resume { run, limits }))
}

/// What `/trail credit` takes, as `ants trail credit` does.
#[derive(clap::Args, Debug)]
struct CreditArgs {
    run: Pick,
    outcome: RatingOutcome,
    #[arg(long)]
    why: Option<String>,
}

/// The options of `/trail run`, else of `/trail resume`.
#[derive(Default)]
struct Options {
    conductor: Option<UserId>,
    limits: LimitArgs,
    thread: Option<OnThread>,
    goal: Option<String>,
}

/// `--goal` as an error names it.
const GOAL: &str = "'--goal <GOAL>'";

/// The options at the start of `rest`, in any order, and the text after them: the limits `ants trail run` and `ants
/// trail resume` take, and for `/trail run` (`run`) its conductor, thread and goal too. A value quoted with `'` or `"`,
/// as a goal of several words is, goes up to its closing quote.
fn options(mut rest: &str, run: bool) -> Result<(Options, &str), Option<String>> {
    let error = |e: &dyn std::fmt::Display| Some(e.to_string());
    let mut options = Options::default();
    loop {
        let (word, after) = first_word(rest);
        if let Some(ant) = word.strip_prefix('@').filter(|_| run) {
            if options.conductor.is_some() {
                return Err(None);
            }
            options.conductor = Some(ant.parse().map_err(|e| error(&e))?);
            rest = after;
            continue;
        }
        let Some(flag) = rest.strip_prefix("--").filter(|_| word.starts_with("--")) else { break };
        let end = flag.find(|c: char| c == '=' || c.is_whitespace()).unwrap_or(flag.len());
        let option = &flag[..end];
        let (value, after) = match flag[end..].strip_prefix('=') {
            Some(given) => quoted(given),
            None => quoted(flag[end..].trim_start()),
        };
        let placeholder = match option {
            "steps" | "at-once" | "turns" | "explore" => "N",
            "wall" => "DUR",
            "autopilot" => "on|off",
            "thread" if run => "THREAD",
            "goal" if run => "GOAL",
            _ if run => return Err(Some(format!("no option --{option}: /trail run takes {RUN_OPTIONS}"))),
            _ => return Err(Some(format!("no option --{option}: /trail resume takes {RESUME_OPTIONS}"))),
        };
        let shown = format!("'--{option} <{placeholder}>'");
        if value.is_empty() {
            return Err(Some(format!("a value is required for {shown} but none was supplied")));
        }
        let invalid = |e: &dyn std::fmt::Display| Some(format!("invalid value '{value}' for {shown}: {e}"));
        let limits = &mut options.limits;
        let given = match option {
            "steps" => once(&mut limits.steps, value.parse().map_err(|e| invalid(&e))?),
            "at-once" => once(&mut limits.at_once, value.parse().map_err(|e| invalid(&e))?),
            "turns" => once(&mut limits.turns, value.parse().map_err(|e| invalid(&e))?),
            "wall" => once(&mut limits.wall, ants_proto::duration::parse(value).map_err(|e| invalid(&e))?),
            "explore" => once(&mut limits.explore, value.parse().map_err(|e| invalid(&e))?),
            "autopilot" => once(&mut limits.autopilot, on_off(value).map_err(|e| invalid(&e))?),
            "goal" => once(&mut options.goal, value.to_owned()),
            _ => once(&mut options.thread, value.parse().map_err(|e| invalid(&e))?),
        };
        if !given {
            return Err(Some(format!("{shown} is given twice")));
        }
        rest = after;
    }
    Ok((options, rest))
}

/// The options `/trail run` takes, as `ants trail run` names them.
const RUN_OPTIONS: &str = "--goal, --steps, --at-once, --turns, --wall, --explore, --autopilot and --thread";

/// The options `/trail resume` takes, as `ants trail resume` names them.
const RESUME_OPTIONS: &str = "--steps, --at-once, --turns, --wall, --explore and --autopilot";

/// The value at the start of `text` and the text after it: up to the closing quote of a value opening with `'` or
/// `"`, else its first word.
fn quoted(text: &str) -> (&str, &str) {
    let closed = text.strip_prefix(['\'', '"']).and_then(|inner| {
        let end = inner.find(text.chars().next()?)?;
        Some((&inner[..end], inner[end + 1..].trim_start()))
    });
    closed.unwrap_or_else(|| first_word(text))
}

/// `value` as `ants trail run --autopilot` reads it, with clap's parser of a switch's words: on or off, yes or no, …
fn on_off(value: &str) -> Result<bool, &'static str> {
    let command = clap::Command::new("/trail");
    let parsed = clap::builder::BoolishValueParser::new().parse_ref(&command, None, std::ffi::OsStr::new(value));
    parsed.map_err(|_| "on or off")
}

/// Set `slot` to `value` unless set already: whether it was not.
fn once<T>(slot: &mut Option<T>, value: T) -> bool {
    slot.replace(value).is_none()
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::test_support::live::user;
    use crate::trails::{Shown, TipsArgs};
    use crate::tui::command::parse::{Command, Slash, parse};

    #[test]
    fn trail_lists_and_shows_trails_and_lists_starts_stops_and_resumes_runs() {
        let trail = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Trail(trail))) => trail,
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(trail("/trail list"), Trail::Job(Job::List));
        assert_eq!(trail("/trail show review"), Trail::Job(Job::Show(Shown::Trail("review".parse().unwrap()))));
        assert_eq!(trail("/trail show 0190AB"), Trail::Job(Job::Show(Shown::Trail("0190ab".parse().unwrap()))));
        let run = "0190aaaa-0000-7000-8000-000000000001";
        assert_eq!(trail(&format!("/trail show {run}")), Trail::Job(Job::Show(Shown::Run(run.parse().unwrap()))));
        assert_eq!(trail("/trail runs"), Trail::Job(Job::Runs));
        let run = |conductor: Option<&str>, args| Trail::Run {
            source: Source::Saved("review".parse().unwrap()),
            conductor: conductor.map(user),
            args,
            limits: TrailLimits::DEFAULT,
            thread: None,
        };
        assert_eq!(trail("/trail run review"), run(None, None));
        assert_eq!(trail("/TRAIL run review @lead"), run(Some("lead"), None));
        let args = Some(serde_json::json!({"files": ["a.rs", "b.rs"]}));
        assert_eq!(trail(r#"/trail run review @lead {"files": ["a.rs", "b.rs"]}"#), run(Some("lead"), args.clone()));
        assert_eq!(trail(r#"/trail run review {"files": ["a.rs", "b.rs"]}"#), run(None, args));
        assert_eq!(trail("/trail stop 0190AB"), Trail::Job(Job::Stop("0190ab".parse().unwrap())));
        let resume = Trail::Job(Job::Resume { run: "0190ab".parse().unwrap(), limits: LimitArgs::default() });
        assert_eq!(trail("/trail resume 0190ab"), resume);
        let usage = "usage: /trail list | show NAME|RUN | tips NAME [--key KEY] [--all] | tips NAME --retire ID \
                     [--writer ANT] | runs | run NAME [@ANT] [--steps N] [--at-once N] [--turns N] [--wall DUR] \
                     [--explore N] [--autopilot on|off] [--thread THREAD] [ARGS] | run --goal GOAL [@ANT] [--steps N] \
                     [--at-once N] [--turns N] [--wall DUR] [--explore N] [--autopilot on|off] [--thread THREAD] \
                     [ARGS] | stop RUN | resume RUN [--steps N] [--at-once N] [--turns N] [--wall DUR] [--explore N] \
                     [--autopilot on|off] | credit RUN worked|partly|failed [--why REASON] | map [PLACE] [--outcome OUTCOME] | map \
                     pin|ban EDGE [--why REASON] | map pin|ban FROM TO [--outcome OUTCOME] [--why REASON] | map unpin \
                     EDGE | map unpin FROM TO [--outcome OUTCOME] | place retire PLACE [--why REASON] | place restore \
                     PLACE";
        for refused in [
            "/trail",
            "/trail tips",
            "/trail runs all",
            "/trail run",
            "/trail stop",
            "/trail stop a b",
            "/trail resume",
            "/trail resume 0190ab now",
            "/trail resume 0190ab @lead",
            "/trail list all",
            "/trail show",
            "/trail credit",
            "/trail place",
        ] {
            assert_eq!(parse(refused).unwrap_err(), usage, "{refused}");
        }
        assert_eq!(parse("/trail show a b").unwrap_err(), usage);
        assert!(parse("/trail show Not_A_Name").unwrap_err().contains("trail name"));
        assert!(parse("/trail run Not_A_Name").unwrap_err().contains("trail name"));
        assert!(parse("/trail run review {files").unwrap_err().starts_with("ARGS not JSON"));
        assert!(parse("/trail run review @Lead").is_err());
        assert!(parse("/trail stop review").unwrap_err().contains("hex digits"));

        let tips =
            |name: &str| TipsArgs { name: name.parse().unwrap(), key: None, all: false, retire: None, writer: None };
        assert_eq!(trail("/trail tips deploy"), Trail::Job(Job::Tips(tips("deploy"))));
        let keyed = TipsArgs { key: Some("build image".to_owned()), all: true, ..tips("deploy") };
        assert_eq!(trail(r#"/trail tips deploy --key "build image" --all"#), Trail::Job(Job::Tips(keyed)));
        let retire = TipsArgs { retire: Some("abcdefgh".parse().unwrap()), ..tips("deploy") };
        assert_eq!(trail("/trail tips deploy --retire abcdefgh"), Trail::Job(Job::Tips(retire)));
        assert!(parse("/trail tips deploy --retire abcdefgh --all").unwrap_err().contains("cannot be used with"));
        assert!(parse("/trail tips deploy --json").unwrap_err().contains("--json"));
        assert!(parse("/trail tips Not_A_Name").unwrap_err().contains("trail name"));
    }

    #[test]
    fn trail_map_lists_marks_and_retires_as_ants_trail_map_and_place_do_and_credit_credits_a_run() {
        use crate::trails::map::{EdgeName, MapCommand, PlaceCommand};
        let trail = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Trail(Trail::Job(job)))) => job,
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(trail("/trail map"), Job::Map(MapArgs::default()));
        let args = MapArgs { place: Some("triage@classify".parse().unwrap()), outcome: Some("bug".to_owned()) };
        assert_eq!(trail("/trail map triage@classify --outcome bug"), Job::Map(args));
        let edge = EdgeName {
            edge: "triage@classify".to_owned(),
            to: Some("fix".parse().unwrap()),
            outcome: Some("bug".to_owned()),
        };
        let why = Some("bugs go to fix".to_owned());
        assert_eq!(
            trail(r#"/trail map pin triage@classify fix --outcome bug --why "bugs go to fix""#),
            Job::Mark(MapCommand::Pin { edge: edge.clone(), why })
        );
        assert_eq!(
            trail("/trail map ban triage@classify fix --outcome bug"),
            Job::Mark(MapCommand::Ban { edge, why: None })
        );
        let by_id = EdgeName { edge: "0123456789abcdef".to_owned(), to: None, outcome: None };
        assert_eq!(trail("/trail map unpin 0123456789abcdef"), Job::Mark(MapCommand::Unpin { edge: by_id }));
        assert_eq!(
            trail("/trail place retire fix --why merged"),
            Job::Place(PlaceCommand::Retire { place: "fix".parse().unwrap(), why: Some("merged".to_owned()) })
        );
        assert_eq!(
            trail("/trail place restore fix"),
            Job::Place(PlaceCommand::Restore { place: "fix".parse().unwrap() })
        );
        assert_eq!(
            trail("/trail credit 0190AB partly --why slow"),
            Job::Credit {
                run: "0190ab".parse().unwrap(),
                outcome: RatingOutcome::Partly,
                why: Some("slow".to_owned())
            }
        );
        for refused in [
            "/trail map Triage",
            "/trail map fix --json",
            "/trail map pin",
            "/trail place retire",
            "/trail place drop fix",
            "/trail credit 0190ab fine",
        ] {
            assert!(parse(refused).is_err(), "{refused}");
        }
    }

    #[test]
    fn trail_run_takes_the_limits_and_thread_of_ants_trail_run_before_its_args() {
        let trail = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Trail(trail))) => trail,
            other => panic!("{text}: {other:?}"),
        };
        let limits = TrailLimits { steps: 10, concurrency: 2, turns: 2000, wall_secs: 7200, ..TrailLimits::DEFAULT };
        assert_eq!(
            trail(r#"/trail run review --steps 10 --at-once=2 @lead --turns 2000 --wall 2h --thread 0190AB [1, -2]"#),
            Trail::Run {
                source: Source::Saved("review".parse().unwrap()),
                conductor: Some(user("lead")),
                args: Some(serde_json::json!([1, -2])),
                limits,
                thread: Some(OnThread::Id("0190ab".into())),
            }
        );
        let thread = |text: &str| match trail(text) {
            Trail::Run { thread, limits, .. } => (thread, limits.steps),
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(thread("/trail run review --thread last"), (Some(OnThread::Last), 50));
        assert_eq!(thread("/trail run review --thread=HERE --steps 500"), (Some(OnThread::Here), 500));
        for (refused, why) in [
            ("/trail run review --steps 0", "--steps must be more than 0"),
            ("/trail run review --at-once 17", "--at-once is over the most a run may take, 16"),
            ("/trail run review --turns 2001", "--turns is over the most a run may take, 2000"),
            ("/trail run review --wall 8d", "--wall is over the most a run may take, 7d"),
            ("/trail run review --steps ten", "invalid value 'ten' for '--steps <N>': invalid digit found in string"),
            ("/trail run review --wall", "a value is required for '--wall <DUR>' but none was supplied"),
            ("/trail run review --steps 2 --steps=3", "'--steps <N>' is given twice"),
            (
                "/trail run review --thread a.b",
                "invalid value 'a.b' for '--thread <THREAD>': a.b is no thread id, start of one, `last` or `here`",
            ),
            (
                "/trail run review --yes",
                "no option --yes: /trail run takes --goal, --steps, --at-once, --turns, --wall, --explore, --autopilot \
                 and --thread",
            ),
            ("/trail run review --explore 11", "--explore is over the most a run may take, 10"),
            ("/trail run review --explore -1", "invalid value '-1' for '--explore <N>': invalid digit found in string"),
            ("/trail run review --autopilot maybe", "invalid value 'maybe' for '--autopilot <on|off>': on or off"),
            ("/trail run review --autopilot on --autopilot=off", "'--autopilot <on|off>' is given twice"),
        ] {
            assert_eq!(parse(refused).unwrap_err(), why, "{refused}");
        }
        assert!(parse("/trail run review @lead @dev-a").unwrap_err().starts_with("usage: /trail"));
        assert!(parse("/trail run review {} --steps 2").unwrap_err().starts_with("ARGS not JSON"));

        let explored = |text: &str| match trail(text) {
            Trail::Run { limits, .. } => (limits.explore, limits.autopilot),
            other => panic!("{text}: {other:?}"),
        };
        assert_eq!(explored("/trail run review"), (2, true), "the defaults of ants trail run");
        assert_eq!(explored("/trail run review --explore 0 --autopilot off"), (0, false));
        assert_eq!(explored("/trail run review --explore=10 --autopilot=ON"), (10, true));
        assert_eq!(explored("/trail run review --autopilot no"), (2, false), "the words of clap's switches");
    }

    #[test]
    fn trail_run_takes_a_goal_in_place_of_a_trail_quoted_with_its_options_in_any_order() {
        let trail = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Trail(trail))) => trail,
            other => panic!("{text}: {other:?}"),
        };
        let goal = |goal: &str, conductor: Option<&str>, args, limits| Trail::Run {
            source: Source::Goal(goal.to_owned()),
            conductor: conductor.map(user),
            args,
            limits,
            thread: None,
        };
        let triage = "triage the new issues";
        assert_eq!(
            trail(r#"/trail run --goal "triage the new issues""#),
            goal(triage, None, None, TrailLimits::DEFAULT)
        );
        assert_eq!(trail("/trail run --goal triage"), goal("triage", None, None, TrailLimits::DEFAULT));
        let limits = TrailLimits { steps: 20, explore: 4, autopilot: false, ..TrailLimits::DEFAULT };
        assert_eq!(
            trail(r#"/trail run @lead --steps 20 --goal='triage the new issues' --explore 4 --autopilot off {"a": 1}"#),
            goal(triage, Some("lead"), Some(serde_json::json!({"a": 1})), limits)
        );
        assert_eq!(
            trail(r#"/trail run --goal " it's  spaced  " @lead"#),
            goal("it's  spaced", Some("lead"), None, TrailLimits::DEFAULT),
            "trimmed, as ants trail run --goal trims it"
        );
        for (refused, why) in [
            ("/trail run review --goal triage", "'--goal <GOAL>' takes the place of a trail's name"),
            ("/trail run @lead --steps 2", "name a trail to run, or --goal"),
            ("/trail run --goal", "a value is required for '--goal <GOAL>' but none was supplied"),
            ("/trail run --goal ' '", "--goal: the goal is empty: say in a line what the run is for"),
            ("/trail run --goal a --goal b", "'--goal <GOAL>' is given twice"),
        ] {
            assert_eq!(parse(refused).unwrap_err(), why, "{refused}");
        }
        let long = format!("/trail run --goal '{}'", "g".repeat(ants_proto::MAX_MAP_GOAL + 1));
        assert!(parse(&long).unwrap_err().starts_with("--goal: the goal has 301 characters"));
        assert!(parse(r#"/trail run --goal "unclosed quote"#).unwrap_err().starts_with("ARGS not JSON"));
    }

    #[test]
    fn trail_resume_takes_the_limits_of_ants_trail_resume_after_its_run() {
        let resume = |text: &str| match parse(text) {
            Ok(Command::Slash(Slash::Trail(Trail::Job(Job::Resume { run, limits })))) => (run.to_string(), limits),
            other => panic!("{text}: {other:?}"),
        };
        let limits = LimitArgs {
            steps: Some(100),
            at_once: Some(2),
            turns: Some(400),
            wall: Some(Duration::from_hours(48)),
            ..LimitArgs::default()
        };
        assert_eq!(
            resume("/trail resume 0190AB --turns 400 --wall=2d --steps 100 --at-once 2"),
            ("0190ab".into(), limits)
        );
        let turns = LimitArgs { turns: Some(2000), ..LimitArgs::default() };
        assert_eq!(resume("/trail resume 0190ab --turns=2000"), ("0190ab".into(), turns));
        let explored = LimitArgs { explore: Some(0), autopilot: Some(true), ..LimitArgs::default() };
        assert_eq!(resume("/trail resume 0190ab --autopilot on --explore=0"), ("0190ab".into(), explored));
        for (refused, why) in [
            ("/trail resume 0190ab --explore 11", "--explore is over the most a run may take, 10"),
            (
                "/trail resume 0190ab --autopilot",
                "a value is required for '--autopilot <on|off>' but none was supplied",
            ),
            (
                "/trail resume 0190ab --goal triage",
                "no option --goal: /trail resume takes --steps, --at-once, --turns, --wall, --explore and --autopilot",
            ),
            ("/trail resume 0190ab --steps 0", "--steps must be more than 0"),
            ("/trail resume 0190ab --steps 501", "--steps is over the most a run may take, 500"),
            ("/trail resume 0190ab --wall 8d", "--wall is over the most a run may take, 7d"),
            ("/trail resume 0190ab --turns", "a value is required for '--turns <N>' but none was supplied"),
            ("/trail resume 0190ab --wall 2d --wall=3d", "'--wall <DUR>' is given twice"),
            (
                "/trail resume 0190ab --thread last",
                "no option --thread: /trail resume takes --steps, --at-once, --turns, --wall, --explore and --autopilot",
            ),
            (
                "/trail resume 0190ab --follow",
                "no option --follow: /trail resume takes --steps, --at-once, --turns, --wall, --explore and --autopilot",
            ),
        ] {
            assert_eq!(parse(refused).unwrap_err(), why, "{refused}");
        }
        assert!(parse("/trail resume --steps 2").unwrap_err().contains("hex digits"));
    }
}
