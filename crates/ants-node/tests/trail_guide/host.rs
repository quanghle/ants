//! What the tests running the trail examples of the authoring guide (contrib/skills/ants-trails/SKILL.md and the files
//! of its `examples/`), of docs/trails.md and the saved trails of contrib/skills/ants-common-trails (the scripts of its
//! `trails/`, each with the args its section of SKILL.md gives) share: the examples, a fake host's answers to their
//! steps, and a fake navigator choosing where a run goes from a fork or a freehand place.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use ants_proto::{CallAnswer, TrailFunction};
use ants_trail::{Call, Meta};
use serde_json::{Map, Value, json};

pub const GUIDE: &str = include_str!("../../../../contrib/skills/ants-trails/SKILL.md");
pub const DOCS: &str = include_str!("../../../../docs/trails.md");
pub const COMMON: &str = include_str!("../../../../contrib/skills/ants-common-trails/SKILL.md");

/// The files of the directory `dir` of the skill `skill` with the extension `extension`, each with its text, by name.
fn skill_files(skill: &str, dir: &str, extension: &str) -> Vec<(PathBuf, String)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contrib/skills").join(skill).join(dir);
    let entries = std::fs::read_dir(&dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
    let mut paths: Vec<PathBuf> = entries.map(|entry| entry.unwrap().path()).collect();
    paths.sort();
    for path in &paths {
        assert!(path.extension().is_some_and(|ext| ext == extension), "{} is no .{extension} file", path.display());
    }
    paths.into_iter().map(|path| (path.clone(), std::fs::read_to_string(&path).unwrap())).collect()
}

/// The examples of the authoring guide: those of SKILL.md, then those of each file of its `examples/`, which its
/// section Examples links.
pub fn guide_examples() -> Vec<(String, Value)> {
    let mut all = examples(GUIDE);
    for (path, text) in skill_files("ants-trails", "examples", "md") {
        let file = path.file_name().unwrap().to_string_lossy().into_owned();
        assert!(GUIDE.contains(&format!("(examples/{file})")), "the guide's Examples link no {file}");
        let found = examples(&text);
        assert!(!found.is_empty(), "{file} holds no example");
        all.extend(found);
    }
    all
}

/// The saved trails of ants-common-trails: the script of each file of its `trails/`, named as its trail, with the args
/// of the section of SKILL.md named as the trail, which quotes the trail's description and links the file.
pub fn common_trails() -> Vec<(String, Value)> {
    let scripts = skill_files("ants-common-trails", "trails", "py");
    let sections: Vec<&str> = COMMON.split("\n## ").skip(1).collect();
    let mut trails = Vec::new();
    for (path, script) in scripts {
        let meta = ants_trail::check(&script).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        let name = &meta.name;
        assert_eq!(path.file_stem().unwrap().to_string_lossy(), name.as_str(), "a trail's file is named as the trail");
        let section = sections.iter().find(|section| section.lines().next() == Some(name.as_str()));
        let section = section.unwrap_or_else(|| panic!("SKILL.md has no section {name}"));
        assert!(section.contains(&format!("(trails/{name}.py)")), "the section {name} links no trails/{name}.py");
        assert!(
            section.lines().any(|line| line.strip_prefix("> ") == Some(meta.description.as_str())),
            "the section {name} quotes another description"
        );
        let args = blocks(section).into_iter().find(|(lang, _)| *lang == "json");
        let (_, args) = args.unwrap_or_else(|| panic!("the section {name} gives no args"));
        let args = serde_json::from_str(&args).unwrap_or_else(|e| panic!("args of {name}: {e}"));
        trails.push((script, args));
    }
    trails
}

/// A fenced block of the guide: its language and its text.
pub fn blocks(markdown: &str) -> Vec<(&str, String)> {
    let mut blocks = Vec::new();
    let mut open: Option<(&str, String)> = None;
    for line in markdown.lines() {
        match (open.take(), line.strip_prefix("```")) {
            (None, Some(lang)) => open = Some((lang.trim(), String::new())),
            (Some(block), Some(_)) => blocks.push(block),
            (Some((lang, mut text)), None) => {
                text.push_str(line);
                text.push('\n');
                open = Some((lang, text));
            }
            (None, None) => {}
        }
    }
    assert!(open.is_none(), "a document has an unclosed fenced block");
    blocks
}

/// Each python block that is a whole trail, its first statement its meta, with its args, the json block right after
/// it, if any; a block of a few lines quoted from a trail is left out.
pub fn examples(markdown: &str) -> Vec<(String, Value)> {
    let blocks = blocks(markdown);
    let mut examples = Vec::new();
    for (i, (lang, script)) in blocks.iter().enumerate() {
        if *lang != "python" || !script.starts_with("meta = ") {
            continue;
        }
        let args = match blocks.get(i + 1) {
            Some(("json", args)) => serde_json::from_str(args).unwrap_or_else(|e| panic!("args of {script}: {e}")),
            _ => Value::Null,
        };
        examples.push((script.clone(), args));
    }
    examples
}

/// Where the fake navigator takes a run whose place of trail `trail` ended with an outcome meaning `meaning`, the
/// examples' scripts by name in `scripts`: to the first place the meaning names, an example by its name (`fix`,
/// `triage@report`) or a waypoint of `trail` (`answer`); none when it names none, the navigator then finishing the run.
pub fn navigate(scripts: &HashMap<String, String>, trail: &str, meaning: &str) -> Option<(String, Option<String>)> {
    let meta = |name: &str| scripts.get(name).map(|script| ants_trail::check(script).unwrap());
    let has = |meta: &Meta, at: &str| meta.waypoints().any(|waypoint| waypoint == at);
    for word in meaning.split(|c: char| !(c.is_ascii_alphanumeric() || "@-_".contains(c))) {
        let (name, at) = word.split_once('@').map_or((word, None), |(name, at)| (name, Some(at)));
        if let Some(named) = meta(name)
            && at.is_none_or(|at| has(&named, at))
        {
            return Some((name.to_owned(), at.map(str::to_owned)));
        }
        if at.is_none() && meta(trail).is_some_and(|own| has(&own, word)) {
            return Some((trail.to_owned(), Some(word.to_owned())));
        }
    }
    None
}

/// The outcome the fake navigator leaves a freehand place with, its first declared, with what it means; none for a
/// place declaring none.
pub fn freehand_outcome(meta: &Meta, at: Option<&str>) -> Option<(String, String)> {
    let place = meta.place(at)?;
    place.outcomes.iter().next().map(|(outcome, meaning)| (outcome.clone(), meaning.clone()))
}

/// The result of a run the fake navigator finishes with `state`: the state, or the outcome its place ended with when
/// it holds none.
pub fn finished(state: Value, outcome: &str) -> Value {
    if state.is_null() { json!(outcome) } else { state }
}

/// FNV-1a: the fake host's answers depend only on what a step asks.
pub fn hash(seed: u64, text: &str) -> u64 {
    text.bytes().fold(seed ^ 0xcbf2_9ce4_8422_2325, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3))
}

/// A value of the shape `schema` describes; arrays hold 0 to 2 items, and strings come from a small set, so a loop
/// asking for new ones runs dry.
fn fake(schema: &Value, name: &str, seed: u64) -> Value {
    if let Some(choices) = schema["enum"].as_array() {
        return choices[usize::try_from(seed).unwrap_or_default() % choices.len()].clone();
    }
    let kind = match &schema["type"] {
        Value::String(kind) => kind.as_str(),
        Value::Array(kinds) => kinds.first().and_then(Value::as_str).unwrap_or("string"),
        _ => "string",
    };
    match kind {
        "object" => {
            let properties = schema["properties"].as_object().cloned().unwrap_or_default();
            let object: Map<String, Value> =
                properties.iter().map(|(key, property)| (key.clone(), fake(property, key, hash(seed, key)))).collect();
            Value::Object(object)
        }
        "array" => (0..seed % 3).map(|i| fake(&schema["items"], name, hash(seed, &i.to_string()))).collect(),
        "integer" => json!(seed % 100),
        "number" => json!(f64::from(u32::try_from(seed % 1000).unwrap_or_default()) / 10.0),
        "boolean" => json!(seed.is_multiple_of(2)),
        "null" => Value::Null,
        _ => json!(format!("{name} {}", seed % 4)),
    }
}

/// A value of the shape `schema` describes as a step that went well would answer it: flags true (a claim refuted
/// false), counts of failures zero, the lists a trail reads one item long, the others empty, a choice its first.
fn cheerful(schema: &Value, name: &str) -> Value {
    if let Some(choices) = schema["enum"].as_array() {
        return choices[0].clone();
    }
    match schema["type"].as_str().unwrap_or("string") {
        "object" => {
            let properties = schema["properties"].as_object().cloned().unwrap_or_default();
            Value::Object(properties.iter().map(|(key, property)| (key.clone(), cheerful(property, key))).collect())
        }
        "array" if name == "requested" => json!(["reviewers 1"]),
        "array" if name == "replied" => json!(["id 1"]),
        "array" if ["items", "reviewers", "ran", "files"].contains(&name) => {
            vec![cheerful(&schema["items"], name)].into()
        }
        "array" => json!([]),
        "integer" => json!(if name == "failures" { 0 } else { 100 }),
        "number" => json!(1.5),
        "boolean" => json!(name != "real" && name != "held" && name != "checks_pending"),
        _ => json!(format!("{name} 1")),
    }
}

/// The fake host's answer to a step, after checking the step is one the real host takes; a step with a schema is
/// answered as a step that went well would when `well`.
pub fn answer(example: &str, call: &Call, well: bool) -> CallAnswer {
    let args = call.args.as_object().unwrap_or_else(|| panic!("{example}: step args {}", call.args));
    match call.function {
        TrailFunction::Agent => {
            for key in args.keys() {
                assert!(
                    ["prompt", "ant", "capability", "schema", "label", "tips"].contains(&key.as_str()),
                    "{example}: {key}"
                );
            }
            let prompt = args["prompt"].as_str().unwrap_or_else(|| panic!("{example}: prompt {}", call.args));
            assert!(!prompt.trim().is_empty(), "{example}: an empty prompt");
            for key in ["ant", "capability", "label", "tips"] {
                assert!(args.get(key).is_none_or(Value::is_string), "{example}: {key} {}", call.args);
            }
            if let Some(key) = args.get("tips").and_then(Value::as_str) {
                ants_proto::check_tip_key(key).unwrap_or_else(|e| panic!("{example}: tips {key:?}: {e}"));
            }
            let label = args.get("label").and_then(Value::as_str).unwrap_or("step");
            CallAnswer::Ok(match args.get("schema") {
                Some(schema) => {
                    assert!(schema.is_object(), "{example}: schema {schema}");
                    if well { cheerful(schema, label) } else { fake(schema, label, hash(0, prompt)) }
                }
                None => json!(format!("reply to {label}")),
            })
        }
        TrailFunction::Human => {
            let questions = args["questions"].as_array().unwrap_or_else(|| panic!("{example}: {}", call.args));
            assert!((1..=4).contains(&questions.len()), "{example}: {} questions", questions.len());
            let lines: Vec<(String, String)> = questions
                .iter()
                .map(|q| {
                    let text = q["question"].as_str().unwrap_or_else(|| panic!("{example}: question {q}"));
                    assert!((1..=500).contains(&text.chars().count()), "{example}: question {text:?}");
                    let options = q["options"].as_array().unwrap_or_else(|| panic!("{example}: options {q}"));
                    assert!((2..=9).contains(&options.len()), "{example}: {} options", options.len());
                    let labels: Vec<&str> = options
                        .iter()
                        .map(|o| o.as_str().or_else(|| o["label"].as_str()).unwrap_or_else(|| panic!("{example}: {o}")))
                        .collect();
                    let header = q.get("header").map(|h| h.as_str().unwrap_or_else(|| panic!("{example}: {h}")));
                    assert!(header.is_none_or(|h| h.chars().count() <= 12), "{example}: header {header:?}");
                    let title = header.unwrap_or(text).to_owned();
                    (title, labels[0].to_owned())
                })
                .collect();
            CallAnswer::Ok(json!(match lines.as_slice() {
                [(_, label)] => label.clone(),
                lines => lines.iter().map(|(title, label)| format!("{title}: {label}")).collect::<Vec<_>>().join("\n"),
            }))
        }
        TrailFunction::Trail
        | TrailFunction::Goto
        | TrailFunction::Fork
        | TrailFunction::Command
        | TrailFunction::ReadFile
        | TrailFunction::Bd
        | TrailFunction::Thread => unreachable!("{example}: the route answers {:?}", call.function),
    }
}
