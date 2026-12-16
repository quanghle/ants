//! The JSON a step's reply carries for an agent() call given `schema=`, and its check against that schema: a small
//! subset of JSON Schema (`type`, `properties`, `required`, `items`, `enum` and `additionalProperties: false`), enough
//! to tell an ant what shape to reply in and to name what its reply got wrong.

use std::cell::Cell;
use std::io::Read;

use serde::Deserialize;
use serde_json::{Map, Value};

/// The JSON of `text` matching `schema`: all of it when it is JSON, else the last of the JSON objects and arrays found
/// in it ([`values`]) that matches. A harness's reply is all the text of its turn run together, so its answer may come
/// with remarks before it, after it or both, and those remarks may quote JSON (fenced or not). A value nested deeper
/// than a run takes ([`ants_trail::MAX_DEPTH`]) matches nothing. Else why the last value found does not match.
pub(super) fn reply_json(text: &str, schema: &Value) -> Result<Value, String> {
    let candidates = match serde_json::from_str::<Value>(text.trim()) {
        Ok(value) => vec![value],
        Err(e) => {
            let found = values(text);
            if found.is_empty() {
                return Err(format!("the reply is no JSON ({e})"));
            }
            found
        }
    };
    let several = candidates.len() > 1;
    let mut last_why = None;
    for value in candidates.into_iter().rev() {
        let checked = ants_trail::check_depth(&value)
            .map_err(|e| format!("the reply's JSON is refused: {e}"))
            .and_then(|()| check(schema, &value));
        match checked {
            Ok(()) => return Ok(value),
            Err(why) => {
                last_why.get_or_insert(why);
            }
        }
    }
    let why = last_why.unwrap_or_default();
    Err(if several { format!("no JSON value of the reply matches; the last: {why}") } else { why })
}

/// How many bytes, as a multiple of a reply's length, [`values`] parses in all at most, past [`SCAN_FLOOR`]: a reply
/// full of brackets that open no value it can read costs a few passes over it, not one per bracket.
const SCAN_FACTOR: usize = 4;
const SCAN_FLOOR: usize = 64 * 1024;

/// The JSON objects and arrays of `text`, in order, none nested in another: from each `{` or `[` not inside a value
/// found before it, the value that starts there, if any. Stops once it has parsed its budget of bytes
/// ([`SCAN_FACTOR`]), so a reply whose brackets mostly open nothing it can read may lose its last values.
fn values(text: &str) -> Vec<Value> {
    let budget = text.len().saturating_mul(SCAN_FACTOR).max(SCAN_FLOOR);
    let read = Cell::new(0);
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(offset) = text[from..].find(['{', '[']) {
        if read.get() >= budget {
            break;
        }
        let start = from + offset;
        let before = read.get();
        let mut de = serde_json::Deserializer::from_reader(Counted { rest: &text.as_bytes()[start..], read: &read });
        match Value::deserialize(&mut de) {
            // A value read whole ends with its closing bracket, the last byte read.
            Ok(value) => {
                from = start + (read.get() - before);
                found.push(value);
            }
            Err(_) => from = start + 1,
        }
    }
    found
}

/// Bytes of a reply read one call at a time, counting them in `read`.
struct Counted<'a> {
    rest: &'a [u8],
    read: &'a Cell<usize>,
}

impl Read for Counted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.rest.read(buf)?;
        self.read.set(self.read.get() + n);
        Ok(n)
    }
}

/// Whether `value` matches `schema`; else the first mismatch, naming where it is (`$` for the whole value).
pub(super) fn check(schema: &Value, value: &Value) -> Result<(), String> {
    at(schema, value, "$")
}

fn at(schema: &Value, value: &Value, path: &str) -> Result<(), String> {
    let Some(schema) = schema.as_object() else { return Ok(()) };
    if let Some(types) = schema.get("type") {
        let types: Vec<&str> = match types {
            Value::String(one) => vec![one.as_str()],
            Value::Array(many) => many.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        if !types.is_empty() && !types.iter().any(|t| is(t, value)) {
            return Err(format!("{path} is {}, not {}", kind(value), types.join(" or ")));
        }
    }
    if let Some(Value::Array(allowed)) = schema.get("enum")
        && !allowed.contains(value)
    {
        let allowed: Vec<String> = allowed.iter().map(Value::to_string).collect();
        return Err(format!("{path} is {value}, not one of {}", allowed.join(", ")));
    }
    if let Value::Object(object) = value {
        object_at(schema, object, path)?;
    }
    if let (Value::Array(items), Some(item)) = (value, schema.get("items")) {
        for (i, value) in items.iter().enumerate() {
            at(item, value, &format!("{path}[{i}]"))?;
        }
    }
    Ok(())
}

fn object_at(schema: &Map<String, Value>, object: &Map<String, Value>, path: &str) -> Result<(), String> {
    let properties = schema.get("properties").and_then(Value::as_object);
    if let Some(Value::Array(required)) = schema.get("required")
        && let Some(missing) = required.iter().filter_map(Value::as_str).find(|key| !object.contains_key(*key))
    {
        return Err(format!("{path} has no {missing:?}"));
    }
    for (key, value) in object {
        match properties.and_then(|properties| properties.get(key)) {
            Some(property) => at(property, value, &format!("{path}.{key}"))?,
            None if schema.get("additionalProperties") == Some(&Value::Bool(false)) => {
                return Err(format!("{path} has {key:?}, which the schema does not take"));
            }
            None => {}
        }
    }
    Ok(())
}

fn is(kind: &str, value: &Value) -> bool {
    match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "number" => value.is_number(),
        "integer" => value.is_i64() || value.is_u64() || value.as_f64().is_some_and(|f| f.fract() == 0.0),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => true,
    }
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{check, reply_json};

    #[test]
    fn reply_json_takes_the_whole_text_or_a_value_in_it() {
        let any = json!({});
        assert_eq!(reply_json(" {\"a\": 1} ", &any).unwrap(), json!({"a": 1}));
        let fenced = "Here it is:\n```json\n{\"a\": [1, 2]}\n```\nand more.";
        assert_eq!(reply_json(fenced, &any).unwrap(), json!({"a": [1, 2]}));
        assert!(reply_json("no JSON here", &any).unwrap_err().contains("the reply is no JSON"));
        assert!(reply_json("```json\nnot json\n```", &any).unwrap_err().contains("the reply is no JSON"));
    }

    #[test]
    fn reply_json_refuses_json_nested_deeper_than_a_run_takes() {
        let nested = |depth: usize| format!("{}1{}", "[".repeat(depth), "]".repeat(depth));
        assert!(reply_json(&nested(ants_trail::MAX_DEPTH), &json!({})).is_ok());
        let deeper = reply_json(&nested(ants_trail::MAX_DEPTH + 1), &json!({})).unwrap_err();
        assert!(deeper.contains("more than 100 deep"), "{deeper}");
    }

    /// A claude-code ant's reply is every text of its turn run together: remarks made around tool calls, before and
    /// after the JSON answer, quoting JSON or fencing it. Read as a whole, it was "no JSON (expected value at line 1
    /// column 1)" on every try.
    #[test]
    fn reply_json_takes_the_last_value_matching_among_the_turns_remarks() {
        let plan = json!({"type": "object", "required": ["plan"]});
        let any = json!({});
        let one = json!({"plan": "x {y}"});
        let before = "The worktree is on an old commit; I'll fetch main first.{\"plan\":\"x {y}\"}\n";
        assert_eq!(reply_json(before, &plan).unwrap(), one);
        let after = "{\"plan\":\"x {y}\"}Posted it. Now the task: [ants] done.";
        assert_eq!(reply_json(after, &plan).unwrap(), one);
        let both = "Reading [ants] notes {first}.{\"plan\":\"x {y}\"}Done, with ```sh\nls\n``` run.";
        assert_eq!(reply_json(both, &plan).unwrap(), one);
        let fenced_after_a_fenced_remark = "I'll run:\n```sh\nls\n```\nDone.\n```json\n{\"a\": 1}\n```";
        assert_eq!(reply_json(fenced_after_a_fenced_remark, &any).unwrap(), json!({"a": 1}));
        let bare_after_a_fenced_remark = "Earlier output:\n```json\n{\"old\": true}\n```\nNow {\"a\": 1}";
        assert_eq!(reply_json(bare_after_a_fenced_remark, &any).unwrap(), json!({"a": 1}));
        let schema_quoted_after = "{\"plan\": \"p\"}\nThe schema was ```json\n{\"type\": \"object\"}\n```";
        assert_eq!(reply_json(schema_quoted_after, &plan).unwrap(), json!({"plan": "p"}));
        let fence_in_json = "Done.{\"plan\": \"run ```sh\\nls\\n``` first\"}";
        assert_eq!(reply_json(fence_in_json, &plan).unwrap(), json!({"plan": "run ```sh\nls\n``` first"}));
        let pasted_code = format!("Read {}.{{\"plan\": \"p\"}}", "fn f() { [0][0] } {x ".repeat(400));
        assert_eq!(reply_json(&pasted_code, &plan).unwrap(), json!({"plan": "p"}));
        let wrong = reply_json("Counted {\"n\": 1} then {\"m\": 2}.", &plan).unwrap_err();
        assert!(wrong.starts_with("no JSON value of the reply matches; the last: $ has no \"plan\""), "{wrong}");
    }

    /// Brackets that open nothing readable, each running deep before failing, cost a few passes over the reply in all.
    #[test]
    fn values_parse_a_bounded_number_of_bytes() {
        let hostile = format!("{}x]", format!("[{}", " ".repeat(1000)).repeat(1000));
        let started = std::time::Instant::now();
        assert!(reply_json(&hostile, &json!({})).is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
    }

    #[test]
    fn check_names_the_first_mismatch_by_its_path() {
        let schema = json!({
            "type": "object",
            "required": ["name", "tags"],
            "additionalProperties": false,
            "properties": {
                "name": {"type": "string"},
                "size": {"type": ["integer", "null"]},
                "tags": {"type": "array", "items": {"enum": ["a", "b"]}},
            },
        });
        assert_eq!(check(&schema, &json!({"name": "x", "size": 3, "tags": ["a"]})), Ok(()));
        assert_eq!(check(&schema, &json!({"name": "x", "size": null, "tags": []})), Ok(()));
        assert_eq!(check(&schema, &json!([])), Err("$ is an array, not object".to_owned()));
        assert_eq!(check(&schema, &json!({"name": "x"})), Err("$ has no \"tags\"".to_owned()));
        assert_eq!(check(&schema, &json!({"name": 1, "tags": []})), Err("$.name is a number, not string".to_owned()));
        assert_eq!(
            check(&schema, &json!({"name": "x", "tags": ["a", "c"]})),
            Err("$.tags[1] is \"c\", not one of \"a\", \"b\"".to_owned())
        );
        assert_eq!(
            check(&schema, &json!({"name": "x", "tags": [], "more": 1})),
            Err("$ has \"more\", which the schema does not take".to_owned())
        );
        assert_eq!(
            check(&schema, &json!({"name": "x", "size": 1.5, "tags": []})).unwrap_err(),
            "$.size is a number, not integer or null"
        );
    }
}
