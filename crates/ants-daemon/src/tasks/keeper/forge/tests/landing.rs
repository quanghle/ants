//! The commits a `landed` event tells: read as far as valid, none from any other kind.

use serde_json::json;

use super::*;

fn landing(kind: &str, extra: serde_json::Value) -> Event {
    let mut event = json!({
        "id": "e1", "kind": kind, "source": "s", "sequence": 1, "base_url": "https://h", "url": "https://h/r#7",
        "repo": "r", "pull": 7,
    });
    event.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    serde_json::from_value(event).unwrap()
}

fn merged(extra: serde_json::Value) -> Option<(Option<String>, Option<String>)> {
    landing("landed", extra).merged().map(|m| (m.head, m.merge))
}

#[test]
fn a_landing_tells_the_commits_it_names_when_they_are_hex() {
    let (head, merge) = (Some("ba5eba11".to_owned()), Some("f00dcafe".to_owned()));
    assert_eq!(merged(json!({"head": "ba5eba11", "merge_sha": "f00dcafe"})), Some((head.clone(), merge.clone())));
    assert_eq!(merged(json!({"merge_sha": "f00dcafe"})), Some((None, merge)), "an event with no head");
    assert_eq!(merged(json!({"head": "ba5eba11"})), Some((head, None)));
    assert_eq!(merged(json!({"head": "not hex", "merge_sha": ""})), None, "nothing valid is nothing told");
    assert_eq!(merged(json!({"head": null})), None);
    assert_eq!(merged(json!({})), None);
    assert!(landing("ready", json!({"head": "ba5eba11"})).merged().is_none(), "only a landing merges");
}
