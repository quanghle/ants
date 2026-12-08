//! The places a trail's meta declares: its `"waypoints"`, a literal dict of place specs by waypoint, in order, or the
//! `"outcomes"` of the start of a trail without waypoints.

use std::collections::BTreeMap;

use ants_proto::{PlaceSpec, TrailPlace};
use ruff_python_ast::Expr;

use super::MAX_WAYPOINTS;

const PLACE: &str = r#"a place is `{"description": "...", "takes": "...", "outcomes": {"name": "what it means"}}`, with "freehand": "instructions" in place of an async def for a place no script runs"#;

/// The places of meta's `"waypoints"`, `expr`, in the order the dict literal lists them.
pub(super) fn waypoints(expr: &Expr) -> Result<Vec<TrailPlace>, String> {
    let Expr::Dict(dict) = expr else {
        return Err(
            r#"meta's waypoints is a literal dict of places by waypoint, as `"waypoints": {"classify": {"description": "..."}}`"#
                .to_owned(),
        );
    };
    if dict.items.is_empty() {
        return Err("meta's waypoints declares no place: leave it out for a trail entered only at its start".to_owned());
    }
    if dict.items.len() > MAX_WAYPOINTS {
        return Err(format!("meta declares {} waypoints; a trail has at most {MAX_WAYPOINTS}", dict.items.len()));
    }
    let mut places: Vec<TrailPlace> = Vec::new();
    for item in &dict.items {
        let Some(Expr::StringLiteral(key)) = &item.key else {
            return Err("meta's waypoints are named by literal strings".to_owned());
        };
        let waypoint = key.value.to_str();
        let mut chars = waypoint.chars();
        let named = chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
            && !waypoint.starts_with("__");
        if !named {
            return Err(format!(
                "meta's waypoint {waypoint:?} is no Python name of letters, digits and '_' not starting with a digit or \"__\""
            ));
        }
        if places.iter().any(|place| place.at.as_deref() == Some(waypoint)) {
            return Err(format!("meta declares waypoint {waypoint:?} twice"));
        }
        let spec = place(&item.value, waypoint)?;
        places.push(TrailPlace { at: Some(waypoint.to_owned()), spec });
    }
    Ok(places)
}

/// The place `expr` declares for `waypoint`: described, its other keys known, everything literal and within the bounds
/// of [`PlaceSpec::check`].
fn place(expr: &Expr, waypoint: &str) -> Result<PlaceSpec, String> {
    let of = format!("meta's waypoint {waypoint:?}");
    let Expr::Dict(dict) = expr else {
        return Err(format!("{of} is a literal dict: {PLACE}"));
    };
    let mut spec = PlaceSpec::default();
    for item in &dict.items {
        let Some(Expr::StringLiteral(key)) = &item.key else {
            return Err(format!("{of} has keys of literal strings: {PLACE}"));
        };
        let key = key.value.to_str();
        let text = || match &item.value {
            Expr::StringLiteral(s) => Ok(s.value.to_str().to_owned()),
            _ => Err(format!("{of}'s {key} is a literal string")),
        };
        match key {
            "description" => spec.description = text()?,
            "takes" => spec.takes = Some(text()?),
            "outcomes" => spec.outcomes = outcomes(&item.value, &format!("{of}'s outcomes"))?,
            "freehand" => spec.freehand = Some(text()?),
            other => return Err(format!("{of} has no key {other:?}: {PLACE}")),
        }
    }
    if spec.description.trim().is_empty() {
        return Err(format!("{of} lacks a description saying what the place is for: {PLACE}"));
    }
    spec.check().map_err(|why| format!("{of}: {why}"))?;
    Ok(spec)
}

/// The outcomes `expr`, a literal dict of what each outcome means by its name, declares; `of` names it for telling.
pub(super) fn outcomes(expr: &Expr, of: &str) -> Result<BTreeMap<String, String>, String> {
    const SHAPE: &str = r#"a literal dict of what each outcome means by its name, as `{"bug": "a bug to fix"}`"#;
    let Expr::Dict(dict) = expr else {
        return Err(format!("{of} is {SHAPE}"));
    };
    let mut outcomes = BTreeMap::new();
    for item in &dict.items {
        let (Some(Expr::StringLiteral(name)), Expr::StringLiteral(meaning)) = (&item.key, &item.value) else {
            return Err(format!("{of} is {SHAPE}"));
        };
        let name = name.value.to_str();
        if outcomes.insert(name.to_owned(), meaning.value.to_str().to_owned()).is_some() {
            return Err(format!("{of} names outcome {name:?} twice"));
        }
    }
    Ok(outcomes)
}
