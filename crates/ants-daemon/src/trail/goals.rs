//! Goal starts: a run started for a goal ([`ants_proto::TrailSource::Goal`]) has no place yet. Until its navigator
//! chooses its first ([`super::navigation`]), the run holds a run of [`WAITING`], a script whose one place is freehand,
//! so it never computes, holding the run's input for the first place to take; the run's route is empty and it waits
//! on its navigator for its start ([`ants_proto::NavigationKind::Start`]).

use ants_proto::{MAX_TRAIL_ARGS, TrailLimits};
use ants_trail::{Run, Session};
use serde_json::Value;

use super::engine_limits;

/// The script a run for a goal holds while it waits for its first place.
const WAITING: &str = r#"meta = {
    "name": "goal",
    "description": "A run for a goal, waiting for its navigator to choose its first place",
    "phases": [],
    "waypoints": {
        "start": {
            "description": "Where a run for a goal waits for its first place",
            "freehand": "Choose the run's first place for its goal and go there with navigate.",
        },
    },
}
"#;

/// The run a run for a goal holds while it waits for its first place, `args` its input, and its session as JSON;
/// refused over [`MAX_TRAIL_ARGS`] bytes of input.
pub(super) fn waiting(args: Value, limits: &TrailLimits) -> Result<(Run, String), String> {
    let size = serde_json::to_vec(&args).map_or(usize::MAX, |args| args.len());
    if size > MAX_TRAIL_ARGS {
        return Err(format!("the arguments have {size} bytes of JSON; a run takes at most {MAX_TRAIL_ARGS}"));
    }
    let engine = Run::at_place(WAITING, Some("start"), args, engine_limits(limits)).map_err(|e| e.to_string())?;
    let session = serde_json::to_string(engine.state()).map_err(|e| e.to_string())?;
    Ok((engine, session))
}

/// Whether `session` is that of a run for a goal waiting for its first place ([`waiting`]).
pub(super) fn waits(session: &Session) -> bool {
    session.script() == WAITING
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_run_for_a_goal_holds_its_input_in_a_place_no_script_runs() {
        let (engine, session) = waiting(json!({"issue": 7}), &TrailLimits::DEFAULT).unwrap();
        assert_eq!(engine.freehand(), Some("start"), "it never computes");
        assert_eq!(engine.state().args(), &json!({"issue": 7}));
        assert!(waits(engine.state()));
        let restored: Session = serde_json::from_str(&session).unwrap();
        assert!(waits(&restored), "told apart once stored");
        let big = Value::String("x".repeat(MAX_TRAIL_ARGS));
        assert!(waiting(big, &TrailLimits::DEFAULT).unwrap_err().contains("bytes of JSON"));
    }
}
