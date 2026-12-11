//! A forge's event is read only from the subject and the message ID it fits, as the contract has them, and a kind or a
//! field the contract does not know is ignored.

use serde_json::{Value, json};

use super::*;

const ID: Option<&str> = Some("01JF0000000000000000000001");

fn event(repo: &str, url: &str) -> ForgeEvent {
    serde_json::from_value(json!({
        "id": "01JF0000000000000000000001", "kind": "pushed", "source": "src", "sequence": 1,
        "base_url": "https://anthub.quangle.net", "repo": repo, "pull": 12, "url": url,
        "branch": "b", "author": "hudson",
    }))
    .unwrap()
}

fn with(extra: Value) -> ForgeEvent {
    let mut event = json!({
        "id": "01JF0000000000000000000001", "kind": "ready", "source": "src", "sequence": 1,
        "base_url": "https://hub.example", "repo": "quang/ants", "pull": 12, "url": "https://hub.example/quang/ants#12",
    });
    event.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    serde_json::from_value(event).unwrap()
}

#[test]
fn the_wire_names_of_the_stream_and_its_subjects_are_those_of_the_permissions() {
    assert_eq!(crate::FORGE_EVENTS, format!("{PREFIX}>"));
}

#[test]
fn full_name_is_read_with_the_plain_repo_in_the_subject() {
    let e = event("quang/ants", "https://anthub.quangle.net/quang/ants#12");
    e.check("ants.forge.ants.pull.12", ID).unwrap();
    assert!(e.check("ants.forge.quang/ants.pull.12", ID).is_err());
    assert!(e.check("ants.forge.other.pull.12", ID).is_err());
    assert_eq!(e.subject().unwrap().to_string(), "ants.forge.ants.pull.12");
}

#[test]
fn plain_repo_is_still_read() {
    event("ants", "https://anthub.quangle.net/ants#12").check("ants.forge.ants.pull.12", ID).unwrap();
}

#[test]
fn url_must_carry_the_name_the_event_gives() {
    let e = event("quang/ants", "https://anthub.quangle.net/ants#12");
    assert!(e.check("ants.forge.ants.pull.12", ID).is_err());
}

#[test]
fn invalid_names_are_refused() {
    for repo in ["quang/", "/ants", "a/b/c", "Quang/ants", "quang/an ts", ""] {
        let e = event(repo, &format!("https://anthub.quangle.net/{repo}#12"));
        let last = repo.rsplit('/').next().unwrap();
        assert!(e.check(&format!("ants.forge.{last}.pull.12"), ID).is_err(), "{repo:?}");
    }
}

#[test]
fn an_event_of_the_main_branch_has_no_pull_request_and_no_thread() {
    let main = |extra: Value| {
        let mut json = json!({
            "id": "01JF0000000000000000000001", "kind": "landed", "source": "src", "sequence": 1,
            "base_url": "https://hub.example", "repo": "quang/ants", "url": "https://hub.example/quang/ants",
        });
        json.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        serde_json::from_value::<ForgeEvent>(json).unwrap()
    };
    main(json!({})).check("ants.forge.ants.main", ID).unwrap();
    assert!(main(json!({})).check("ants.forge.ants.pull.1", ID).is_err());
    let threaded = main(json!({"thread": ThreadId::generate()}));
    assert!(threaded.check("ants.forge.ants.main", ID).is_err(), "a main event names a task thread");
}

#[test]
fn the_message_id_the_source_the_sequence_and_the_url_are_checked() {
    let subject = "ants.forge.ants.pull.12";
    with(json!({})).check(subject, ID).unwrap();
    assert!(with(json!({})).check(subject, None).is_err());
    assert!(with(json!({})).check(subject, Some("other")).is_err());
    for bad in [json!({"id": ""}), json!({"id": "a b"}), json!({"id": "a\nb"})] {
        let id = bad["id"].as_str().unwrap().to_owned();
        assert!(with(bad).check(subject, Some(&id)).is_err(), "{id:?}");
    }
    for source in ["", "a.b", "a b"] {
        assert!(with(json!({"source": source})).check(subject, ID).is_err(), "{source:?}");
    }
    assert!(with(json!({"sequence": 0})).check(subject, ID).is_err());
    assert!(with(json!({"pull": 0})).check("ants.forge.ants.pull.0", ID).is_err());
    for base in ["hub.example", "https://hub.example/", "https://github.com", "https://u@hub.example", "ftp://x"] {
        let url = format!("{base}/quang/ants#12");
        assert!(with(json!({"base_url": base, "url": url})).check(subject, ID).is_err(), "{base:?}");
    }
    assert!(with(json!({"url": "https://hub.example/quang/ants#13"})).check(subject, ID).is_err());
    assert!(with(json!({"url": "https://other.example/quang/ants#12"})).check(subject, ID).is_err());
}

#[test]
fn the_thread_must_be_the_one_of_the_pull_branch() {
    let thread = ThreadId::generate();
    let subject = "ants.forge.ants.pull.12";
    let pushed =
        |branch: String| with(json!({"kind": "pushed", "branch": branch, "author": "dev-a", "thread": thread}));
    pushed(format!("ants/dev-a/{thread}")).check(subject, ID).unwrap();
    assert!(pushed(format!("ants/dev-b/{thread}")).check(subject, ID).is_err());
    assert!(pushed("main".to_owned()).check(subject, ID).is_err());
    with(json!({"kind": "ready", "thread": thread})).check(subject, ID).unwrap();
}

#[test]
fn a_subject_is_built_and_parsed_back() {
    for (subject, text) in [
        (ForgeSubject::main("ants").unwrap(), "ants.forge.ants.main"),
        (ForgeSubject::pull("ants", 7).unwrap(), "ants.forge.ants.pull.7"),
        (ForgeSubject::pull("a-b_c", 1).unwrap(), "ants.forge.a-b_c.pull.1"),
    ] {
        assert_eq!(subject.to_string(), text);
        assert_eq!(ForgeSubject::parse(text).unwrap(), subject);
        assert_eq!(text.parse::<ForgeSubject>().unwrap(), subject);
    }
}

#[test]
fn a_subject_of_another_form_is_refused() {
    for subject in [
        "",
        "ants.forge.",
        "ants.forge.ants",
        "ants.forge.ants.main.x",
        "ants.forge.ants.pull",
        "ants.forge.ants.pull.0",
        "ants.forge.ants.pull.07",
        "ants.forge.ants.pull.+7",
        "ants.forge.ants.pull.7.8",
        "ants.forge.Ants.main",
        "ants.forge.quang/ants.main",
        "ants.forge..main",
        "ants.forge.ants.branch.main",
        "ants.inbox.ants.main",
    ] {
        assert!(ForgeSubject::parse(subject).is_err(), "{subject:?}");
    }
    assert!(ForgeSubject::main("").is_err());
    assert!(ForgeSubject::main("a.b").is_err());
    assert!(ForgeSubject::pull("ants", 0).is_err());
}

#[test]
fn an_event_is_read_from_its_payload() {
    let payload = serde_json::to_vec(&with(json!({}))).unwrap();
    assert!(ForgeEvent::read(&payload, "ants.forge.ants.pull.12", ID).is_ok());
    assert!(matches!(ForgeEvent::read(b"{", "ants.forge.ants.pull.12", ID), Err(ForgeError::Unreadable(_))));
    assert!(matches!(ForgeEvent::read(&payload, "ants.forge.ants.main", ID), Err(ForgeError::Event(_))));
}

#[test]
fn an_unknown_kind_and_an_unknown_field_are_ignored() {
    let other = with(json!({"kind": "merged_twice", "extra": 1}));
    assert_eq!(other.change, ForgeChange::Other);
    let review = with(json!({"kind": "reviewed", "reviewer": "rauru", "verdict": "comment"}));
    assert!(matches!(review.change, ForgeChange::Reviewed { verdict: ForgeReviewVerdict::Other, .. }));
}

#[test]
fn a_landing_tells_the_commits_it_names_when_they_are_hex() {
    let merged = |extra: Value| {
        let mut value = extra;
        value["kind"] = json!("landed");
        with(value).merged().map(|m| (m.head, m.merge))
    };
    let (head, merge) = (Some("ba5eba11".to_owned()), Some("f00dcafe".to_owned()));
    assert_eq!(merged(json!({"head": "ba5eba11", "merge_sha": "f00dcafe"})), Some((head.clone(), merge.clone())));
    assert_eq!(merged(json!({"merge_sha": "f00dcafe"})), Some((None, merge)), "an event with no head");
    assert_eq!(merged(json!({"head": "ba5eba11"})), Some((head, None)));
    assert_eq!(merged(json!({"head": "not hex", "merge_sha": ""})), None, "nothing valid is nothing told");
    assert_eq!(merged(json!({"head": null})), None);
    assert_eq!(merged(json!({})), None);
    assert!(with(json!({"kind": "ready", "head": "ba5eba11"})).merged().is_none(), "only a landing merges");
}

#[test]
fn only_a_change_of_the_pull_branch_has_an_author() {
    let pushed = with(json!({"kind": "pushed", "branch": "b", "author": "dev-a"}));
    assert_eq!(pushed.pull_author().map(|(branch, author)| (branch, author.to_string())), Some(("b", "dev-a".into())));
    assert!(with(json!({"kind": "commented", "author": "dev-a", "body": "x"})).pull_author().is_none());
}
