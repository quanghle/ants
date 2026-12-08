//! A trail's script: its literal meta, read without running it, and the prelude every script runs after.

use ants_proto::{PlaceSpec, RouteChanges, TrailPlace};
use monty::MontyRun;
use monty_types::{CompileOptions, MontyException, StackFrame};
use ruff_python_ast::visitor::{Visitor, walk_comprehension, walk_expr, walk_stmt};
use ruff_python_ast::{Comprehension, Expr, Stmt, StmtFor, StmtFunctionDef, StmtWith};
use ruff_text_size::Ranged as _;
use serde::{Deserialize, Serialize};

/// The file name a trail's frames carry in tracebacks.
pub const SCRIPT_NAME: &str = "trail.py";
/// Most waypoints a trail's meta lists.
const MAX_WAYPOINTS: usize = 32;
const PRELUDE_NAME: &str = "<prelude>";

/// The trail API, defined before the script runs. The `__ants_*` externals are answered by the worker: agent, human,
/// trail, goto and fork suspend the run on a future, phase and log return at once; a watcher's command, read_file, bd and
/// thread suspend it too, and only a watcher's script may call them ([`ants_proto::TrailFunction::watches`]).
const PRELUDE: &str = r#"import asyncio

async def agent(prompt, ant=None, capability=None, team=None, schema=None, label=None, tips=None):
    request = {"prompt": prompt, "ant": ant, "capability": capability, "team": team, "schema": schema, "label": label, "tips": tips}
    return await __ants_agent({k: v for k, v in request.items() if v is not None})

async def human(questions):
    return await __ants_human({"questions": questions})

async def trail(name, args=None):
    request = {"name": name, "args": args}
    return await __ants_trail({k: v for k, v in request.items() if v is not None})

async def goto(trail=None, at=None, state=None, outcome=None, reason=None):
    request = {"trail": trail, "at": at, "state": state, "outcome": outcome, "reason": reason}
    return await __ants_goto({k: v for k, v in request.items() if v is not None})

async def fork(outcome, state=None):
    request = {"outcome": outcome, "state": state}
    return await __ants_fork({k: v for k, v in request.items() if v is not None})

async def command(command):
    return await __ants_command({"command": command})

async def read_file(path):
    return await __ants_read_file({"path": path})

async def bd(*args):
    return await __ants_bd({"args": [str(arg) for arg in args]})

async def thread(id=None):
    request = {"id": id}
    return await __ants_thread({k: v for k, v in request.items() if v is not None})

def phase(title):
    __ants_phase(str(title))

def log(text):
    __ants_log(str(text))

def parallel(*coroutines):
    return asyncio.gather(*coroutines)

async def __ants_through(item, stages):
    for stage in stages:
        item = await stage(item)
    return item

def pipeline(items, *stages):
    return asyncio.gather(*[__ants_through(item, stages) for item in items])

"#;

/// The script's inputs, in this order.
pub(crate) const INPUTS: [&str; 12] = [
    "args",
    "__ants_agent",
    "__ants_human",
    "__ants_trail",
    "__ants_goto",
    "__ants_fork",
    "__ants_phase",
    "__ants_log",
    "__ants_command",
    "__ants_read_file",
    "__ants_bd",
    "__ants_thread",
];

/// A trail's description, the literal `meta = {"name": …, "description": …, "phases": […], "waypoints": {…}}` it
/// starts with, `"waypoints"` optional.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    /// Letters, digits, `-` and `_`.
    pub name: String,
    pub description: String,
    pub phases: Vec<String>,
    /// The places a run enters the trail at, in the order meta declares them, the first its start: its waypoints,
    /// each a top-level async def awaited with the leg's input or a freehand place; for a trail without waypoints,
    /// entered only at its start, the script's top level, its start alone, described by the meta's description with
    /// the outcomes of meta's `"outcomes"`.
    pub places: Vec<TrailPlace>,
    /// How the trail takes route changes the ants answering its steps ask for: meta's `"route_changes"`, `"auto"`
    /// when not given.
    #[serde(default)]
    pub route_changes: RouteChanges,
}

impl Meta {
    /// The trail's waypoints, in order; none for a trail entered only at its start.
    pub fn waypoints(&self) -> impl Iterator<Item = &str> {
        self.places.iter().filter_map(|place| place.at.as_deref())
    }

    /// The waypoint a run entering the trail at `at` enters: `at`, one of its waypoints, else its start, its first
    /// waypoint. None for a trail without waypoints, entered at its start.
    pub fn entry<'a>(&'a self, at: Option<&'a str>) -> Result<Option<&'a str>, String> {
        let name = &self.name;
        match at {
            None => Ok(self.waypoints().next()),
            Some(at) if self.waypoints().any(|w| w == at) => Ok(Some(at)),
            Some(at) if self.waypoints().next().is_none() => {
                Err(format!("trail {name} has no waypoints, so no waypoint {at:?}: it is entered only at its start"))
            }
            Some(at) => Err(format!(
                "trail {name} has no waypoint {at:?}; its waypoints are {}",
                self.waypoints().collect::<Vec<_>>().join(", ")
            )),
        }
    }

    /// The place a run entering the trail at `at` is at: the waypoint `at`, else the trail's start. None for a
    /// waypoint the trail lacks.
    pub fn place(&self, at: Option<&str>) -> Option<&PlaceSpec> {
        let place = match at {
            None => self.places.first(),
            Some(at) => self.places.iter().find(|place| place.at.as_deref() == Some(at)),
        };
        place.map(|place| &place.spec)
    }

    /// Whether the place a run entered at `at` ([`Meta::place`]) declares `outcome`; why not, said of the place for the
    /// caller to name it (`place fix@triage {why}`), with the outcomes it declares: `declares no outcome "chore"; its
    /// outcomes are bug, question`.
    pub fn check_outcome(&self, at: Option<&str>, outcome: &str) -> Result<(), String> {
        let Some(place) = self.place(at) else {
            return Err(format!("is no place of trail {}", self.name));
        };
        if place.outcomes.contains_key(outcome) {
            return Ok(());
        }
        if place.outcomes.is_empty() {
            return Err(format!("declares no outcomes, so none named {outcome:?}"));
        }
        Err(format!("declares no outcome {outcome:?}; its outcomes are {}", place.outcome_names()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TrailError {
    /// Monty cannot compile the script: the SyntaxError traceback, with the script's line numbers.
    #[error("{0}")]
    Syntax(String),
    #[error("{0}")]
    Meta(String),
}

/// Checks that a script compiles and starts with its literal meta, its waypoints, if any, defined and its top level
/// then holding only definitions, and returns the meta. No type checking.
pub fn check(script: &str) -> Result<Meta, TrailError> {
    compile(script).map_err(|e| TrailError::Syntax(render(e)))?;
    meta(script).map_err(TrailError::Meta)
}

/// The program entering `script` at `waypoint`: its top level, then the waypoint awaited with `args`, whose result
/// is the program's. Refused unless the script's meta lists `waypoint`, a place no freehand one.
pub(crate) fn enter(script: &str, waypoint: &str) -> Result<String, String> {
    let meta = meta(script)?;
    meta.entry(Some(waypoint))?;
    if meta.place(Some(waypoint)).is_some_and(|place| place.freehand.is_some()) {
        return Err(freehand(&meta.name, waypoint));
    }
    // On a line past the script's, so its lines keep their numbers in tracebacks.
    Ok(format!("{script}\nawait {waypoint}(args)\n"))
}

/// Compiles the prelude and the script as one program.
pub(crate) fn compile(script: &str) -> Result<MontyRun, MontyException> {
    let inputs = INPUTS.iter().map(|&name| name.to_owned()).collect();
    MontyRun::new(format!("{PRELUDE}{script}"), SCRIPT_NAME, inputs, CompileOptions::default())
}

/// The traceback of an exception, its frames numbered as in the script, the prelude's named apart.
pub(crate) fn render(exception: MontyException) -> String {
    let offset = u32::try_from(PRELUDE.lines().count()).unwrap_or(u32::MAX);
    let frames = exception
        .traceback()
        .iter()
        .map(|frame| {
            let mut frame: StackFrame = frame.clone();
            if frame.filename == SCRIPT_NAME {
                if frame.start.line > offset {
                    frame.start.line -= offset;
                    frame.end.line = frame.end.line.saturating_sub(offset);
                } else {
                    PRELUDE_NAME.clone_into(&mut frame.filename);
                }
            }
            frame
        })
        .collect();
    let (kind, message) = (exception.exc_type(), exception.message().map(str::to_owned));
    MontyException::with_traceback(kind, message, frames).to_string().trim_end().to_owned()
}

/// Why a run cannot enter `trail` at `waypoint`, a freehand place.
pub(crate) fn freehand(trail: &str, waypoint: &str) -> String {
    format!("{trail}@{waypoint} is a freehand place, which no script runs: its navigator works it in its own turns")
}

fn meta(script: &str) -> Result<Meta, String> {
    const SHAPE: &str = r#"a trail starts with `meta = {"name": "...", "description": "...", "phases": ["..."]}`"#;
    let parsed = ruff_python_parser::parse_module(script).map_err(|e| e.to_string())?;
    let body = &parsed.syntax().body;
    let Some(Stmt::Assign(assign)) = body.first() else {
        return Err(SHAPE.to_owned());
    };
    let [Expr::Name(target)] = assign.targets.as_slice() else {
        return Err(SHAPE.to_owned());
    };
    let Expr::Dict(dict) = assign.value.as_ref() else {
        return Err(SHAPE.to_owned());
    };
    if target.id.as_str() != "meta" {
        return Err(SHAPE.to_owned());
    }
    let (mut name, mut description, mut phases, mut waypoints) = (None, None, None, Vec::new());
    let (mut outcomes, mut route_changes) = (None, RouteChanges::default());
    for item in &dict.items {
        let Some(Expr::StringLiteral(key)) = &item.key else {
            return Err(format!("{SHAPE}: its keys are literal strings"));
        };
        match key.value.to_str() {
            "name" => name = Some(string(&item.value, "name")?),
            "description" => description = Some(string(&item.value, "description")?),
            "phases" => phases = Some(strings(&item.value, "phases")?),
            "waypoints" => waypoints = places::waypoints(&item.value)?,
            "outcomes" => outcomes = Some(places::outcomes(&item.value, "meta's outcomes")?),
            "route_changes" => {
                let given = string(&item.value, "route_changes")?;
                route_changes = RouteChanges::parse(&given).ok_or_else(|| {
                    format!("meta's route_changes {given:?} is none of \"auto\", \"ask\" and \"off\"")
                })?;
            }
            other => return Err(format!("meta has no key {other:?}: {SHAPE}")),
        }
    }
    let (Some(name), Some(description), Some(phases)) = (name, description, phases) else {
        return Err(format!("meta lacks a key: {SHAPE}"));
    };
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        return Err(format!("meta's name {name:?} is not made of letters, digits, '-' and '_'"));
    }
    let places = if waypoints.is_empty() {
        let start = PlaceSpec { outcomes: outcomes.unwrap_or_default(), ..PlaceSpec::default() };
        start.check().map_err(|why| format!("meta's outcomes: {why}"))?;
        vec![TrailPlace { at: None, spec: PlaceSpec { description: description.clone(), ..start } }]
    } else {
        if outcomes.is_some() {
            return Err("a trail with waypoints declares the outcomes of each in its own \"outcomes\", none in meta's"
                .to_owned());
        }
        self::waypoints(script, body, &waypoints)?;
        waypoints
    };
    Ok(Meta { name, description, phases, places, route_changes })
}

/// Checks a trail's waypoints against its script: each scripted place the name of a top-level `async def` taking one
/// argument, the state, each freehand place the name of no top-level def, at the top level of a script holding nothing
/// a run entering it at a waypoint should not run again: its meta, imports, definitions and constants.
fn waypoints(script: &str, body: &[Stmt], waypoints: &[TrailPlace]) -> Result<(), String> {
    for place in waypoints {
        let waypoint = place.at.as_deref().unwrap_or_default();
        let defined = body.iter().rev().find_map(|stmt| match stmt {
            Stmt::FunctionDef(def) if def.name.as_str() == waypoint => Some(def),
            _ => None,
        });
        match defined {
            None if place.freehand() => {}
            Some(_) if place.freehand() => {
                return Err(format!(
                    "meta's waypoint {waypoint:?} is a freehand place, which names no def: its navigator works it in \
                     its own turns; drop def {waypoint}() or the place's \"freehand\""
                ));
            }
            None => {
                return Err(format!(
                    "meta's waypoint {waypoint:?} names no top-level async def; a place no script runs gives \
                     \"freehand\" instructions instead"
                ));
            }
            Some(def) if !def.is_async => {
                return Err(format!("meta's waypoint {waypoint:?} names a def, not an async def"));
            }
            Some(def) if !takes_one(def) => {
                return Err(format!(
                    "waypoint {waypoint}() takes one argument, the state, as `async def {waypoint}(state)`"
                ));
            }
            Some(_) => {}
        }
    }
    let awaits = |stmt: &Stmt| {
        let mut visitor = StepVisitor::default();
        visitor.visit_stmt(stmt);
        visitor.seen_await
    };
    for stmt in &body[1..] {
        let kept = match stmt {
            Stmt::Import(_) | Stmt::ImportFrom(_) | Stmt::Pass(_) => true,
            Stmt::FunctionDef(_) | Stmt::ClassDef(_) | Stmt::Assign(_) | Stmt::AnnAssign(_) => !awaits(stmt),
            Stmt::Expr(expr) => matches!(expr.value.as_ref(), Expr::StringLiteral(_)),
            _ => false,
        };
        if !kept {
            let line = script[..stmt.start().to_usize()].matches('\n').count() + 1;
            return Err(format!(
                "line {line}: a trail with waypoints holds only its meta, imports, definitions and constants at its \
                 top level, its steps in its waypoints"
            ));
        }
    }
    Ok(())
}

/// Finds an await in what a statement computes where it stands: of a def, its decorators, defaults and annotations,
/// not its body; of a class, its decorators, bases, keywords and body.
#[derive(Default)]
struct StepVisitor {
    seen_await: bool,
}

impl<'a> Visitor<'a> for StepVisitor {
    fn visit_stmt(&mut self, stmt: &'a Stmt) {
        match stmt {
            Stmt::FunctionDef(def) => {
                for decorator in &def.decorator_list {
                    self.visit_decorator(decorator);
                }
                if let Some(type_params) = &def.type_params {
                    self.visit_type_params(type_params);
                }
                self.visit_parameters(&def.parameters);
                if let Some(returns) = &def.returns {
                    self.visit_annotation(returns);
                }
            }
            Stmt::With(StmtWith { is_async: true, .. }) | Stmt::For(StmtFor { is_async: true, .. }) => {
                self.seen_await = true;
            }
            _ => walk_stmt(self, stmt),
        }
    }

    fn visit_expr(&mut self, expr: &'a Expr) {
        match expr {
            Expr::Await(_) => self.seen_await = true,
            _ => walk_expr(self, expr),
        }
    }

    fn visit_comprehension(&mut self, comprehension: &'a Comprehension) {
        if comprehension.is_async {
            self.seen_await = true;
        } else {
            walk_comprehension(self, comprehension);
        }
    }
}

/// Whether a def takes exactly one argument without a default, a positional one.
fn takes_one(def: &StmtFunctionDef) -> bool {
    let parameters = &def.parameters;
    let positional = parameters.posonlyargs.iter().chain(&parameters.args);
    positional.filter(|p| p.default.is_none()).count() == 1 && parameters.kwonlyargs.iter().all(|p| p.default.is_some())
}

fn string(expr: &Expr, key: &str) -> Result<String, String> {
    match expr {
        Expr::StringLiteral(s) => Ok(s.value.to_str().to_owned()),
        _ => Err(format!("meta's {key} is a literal string")),
    }
}

fn strings(expr: &Expr, key: &str) -> Result<Vec<String>, String> {
    let (Expr::List(ruff_python_ast::ExprList { elts, .. }) | Expr::Tuple(ruff_python_ast::ExprTuple { elts, .. })) =
        expr
    else {
        return Err(format!("meta's {key} is a literal list of strings"));
    };
    elts.iter().map(|e| string(e, key)).collect()
}

mod places;

#[cfg(test)]
mod tests;
