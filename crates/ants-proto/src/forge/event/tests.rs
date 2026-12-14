//! A forge's event is read only from the subject and the message ID it fits, as the contract has them, and a kind or a
//! field the contract does not know is ignored.

use serde_json::{Value, json};

use super::*;

const ID: Option<&str> = Some("01JF0000000000000000000001");

fn event(repo: &str, url: &str) -> ForgeEvent {
    serde_json::from_value(json!({
        "id": "01JF0000000000000000000001", "kind": "pushed", "source": "src", "sequence": 1,
        "base_url": "https://anthub.quangle.net", "repo": repo, "pull": 12, "url": url,
        "branch": "b", "author": "quang/hudson",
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
fn the_subject_carries_the_account_and_the_repository() {
    let e = event("quang/ants", "https://anthub.quangle.net/quang/ants#12");
    e.check("ants.forge.quang.ants.pull.12", ID).unwrap();
    assert!(e.check("ants.forge.ants.pull.12", ID).is_err(), "the plain repository is no subject");
    assert!(e.check("ants.forge.quang/ants.pull.12", ID).is_err());
    assert!(e.check("ants.forge.other.ants.pull.12", ID).is_err(), "the same repository of another account");
    assert!(e.check("ants.forge.quang.other.pull.12", ID).is_err());
    assert_eq!(e.subject().unwrap().to_string(), "ants.forge.quang.ants.pull.12");
    assert_eq!(e.account_repo().unwrap(), ("quang", "ants"));
}

#[test]
fn a_plain_repo_is_refused() {
    let e = event("ants", "https://anthub.quangle.net/ants#12");
    assert!(e.check("ants.forge.ants.pull.12", ID).is_err());
    assert!(e.check("ants.forge.quang.ants.pull.12", ID).is_err());
    assert!(e.account_repo().is_err());
}

#[test]
fn url_must_carry_the_name_the_event_gives() {
    let e = event("quang/ants", "https://anthub.quangle.net/ants#12");
    assert!(e.check("ants.forge.quang.ants.pull.12", ID).is_err());
    let e = event("quang/ants", "https://anthub.quangle.net/other/ants#12");
    assert!(e.check("ants.forge.quang.ants.pull.12", ID).is_err());
}

#[test]
fn invalid_names_are_refused() {
    for repo in ["quang/", "/ants", "a/b/c", "Quang/ants", "quang/an ts", ""] {
        let e = event(repo, &format!("https://anthub.quangle.net/{repo}#12"));
        let last = repo.rsplit('/').next().unwrap();
        assert!(e.check(&format!("ants.forge.quang.{last}.pull.12"), ID).is_err(), "{repo:?}");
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
    main(json!({})).check("ants.forge.quang.ants.main", ID).unwrap();
    assert!(main(json!({})).check("ants.forge.quang.ants.pull.1", ID).is_err());
    let threaded = main(json!({"thread": ThreadId::generate()}));
    assert!(threaded.check("ants.forge.quang.ants.main", ID).is_err(), "a main event names a task thread");
}

#[test]
fn the_message_id_the_source_the_sequence_and_the_url_are_checked() {
    let subject = "ants.forge.quang.ants.pull.12";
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
    assert!(with(json!({"pull": 0})).check("ants.forge.quang.ants.pull.0", ID).is_err());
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
    let subject = "ants.forge.quang.ants.pull.12";
    let pushed =
        |branch: String| with(json!({"kind": "pushed", "branch": branch, "author": "quang/dev-a", "thread": thread}));
    pushed(format!("ants/dev-a/{thread}")).check(subject, ID).unwrap();
    assert!(pushed(format!("ants/dev-b/{thread}")).check(subject, ID).is_err());
    assert!(
        pushed(format!("ants/quang/dev-a/{thread}")).check(subject, ID).is_err(),
        "the branch names the member alone"
    );
    assert!(pushed("main".to_owned()).check(subject, ID).is_err());
    with(json!({"kind": "ready", "thread": thread})).check(subject, ID).unwrap();
}

#[test]
fn a_subject_is_built_and_parsed_back() {
    for (subject, text) in [
        (ForgeSubject::main("quang", "ants").unwrap(), "ants.forge.quang.ants.main"),
        (ForgeSubject::pull("quang", "ants", 7).unwrap(), "ants.forge.quang.ants.pull.7"),
        (ForgeSubject::pull("a_b", "a-b_c", 1).unwrap(), "ants.forge.a_b.a-b_c.pull.1"),
    ] {
        assert_eq!(subject.to_string(), text);
        assert_eq!(ForgeSubject::parse(text).unwrap(), subject);
        assert_eq!(text.parse::<ForgeSubject>().unwrap(), subject);
    }
}

#[test]
fn an_account_or_a_repository_named_as_a_keyword_of_the_subject_is_read_by_position() {
    for (text, subject) in [
        ("ants.forge.quang.pull.pull.3", ForgeSubject::pull("quang", "pull", 3).unwrap()),
        ("ants.forge.quang.main.main", ForgeSubject::main("quang", "main").unwrap()),
        ("ants.forge.quang.main.pull.3", ForgeSubject::pull("quang", "main", 3).unwrap()),
        ("ants.forge.pull.pull.pull.3", ForgeSubject::pull("pull", "pull", 3).unwrap()),
        ("ants.forge.main.main.main", ForgeSubject::main("main", "main").unwrap()),
    ] {
        assert_eq!(subject.to_string(), text);
        assert_eq!(ForgeSubject::parse(text).unwrap(), subject);
    }
    assert!(ForgeSubject::parse("ants.forge.quang.pull.3").is_err(), "a repository named pull with no number or main");
    assert!(ForgeSubject::parse("ants.forge.quang.main").is_err());
}

#[test]
fn a_subject_of_another_form_is_refused() {
    for subject in [
        "",
        "ants.forge.",
        "ants.forge.ants",
        "ants.forge.ants.main",
        "ants.forge.ants.pull.7",
        "ants.forge.quang.ants",
        "ants.forge.quang.ants.main.x",
        "ants.forge.quang.ants.pull",
        "ants.forge.quang.ants.pull.0",
        "ants.forge.quang.ants.pull.07",
        "ants.forge.quang.ants.pull.+7",
        "ants.forge.quang.ants.pull.7.8",
        "ants.forge.quang.Ants.main",
        "ants.forge.Quang.ants.main",
        "ants.forge.quang/ants.main",
        "ants.forge..ants.main",
        "ants.forge.quang..main",
        "ants.forge.quang.ants.branch.main",
        "ants.inbox.quang.ants.main",
    ] {
        assert!(ForgeSubject::parse(subject).is_err(), "{subject:?}");
    }
    assert!(ForgeSubject::main("quang", "").is_err());
    assert!(ForgeSubject::main("", "ants").is_err());
    assert!(ForgeSubject::main("quang", "a.b").is_err());
    assert!(ForgeSubject::main("a.b", "ants").is_err());
    assert!(ForgeSubject::pull("quang", "ants", 0).is_err());
}

#[test]
fn an_event_is_read_from_its_payload() {
    let payload = serde_json::to_vec(&with(json!({}))).unwrap();
    assert!(ForgeEvent::read(&payload, "ants.forge.quang.ants.pull.12", ID).is_ok());
    assert!(matches!(ForgeEvent::read(b"{", "ants.forge.quang.ants.pull.12", ID), Err(ForgeError::Unreadable(_))));
    assert!(matches!(ForgeEvent::read(&payload, "ants.forge.quang.ants.main", ID), Err(ForgeError::Event(_))));
}

#[test]
fn an_unknown_kind_and_an_unknown_field_are_ignored() {
    let other = with(json!({"kind": "merged_twice", "extra": 1}));
    assert_eq!(other.change, ForgeChange::Other);
    let review = with(json!({"kind": "reviewed", "reviewer": "quang/rauru", "verdict": "comment"}));
    assert!(matches!(review.change, ForgeChange::Reviewed { verdict: ForgeReviewVerdict::Other, .. }));
}

#[test]
fn an_urgent_mark_is_read_with_its_actor() {
    for on in [true, false] {
        let urgent = with(json!({"kind": "urgent", "on": on, "actor": "quang/hudson"}));
        assert_eq!(urgent.change, ForgeChange::Urgent { on });
        assert_eq!(urgent.actor.as_ref().map(ToString::to_string).as_deref(), Some("quang/hudson"));
    }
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
    let pushed = with(json!({"kind": "pushed", "branch": "b", "author": "quang/dev-a"}));
    assert_eq!(
        pushed.pull_author().map(|(branch, author)| (branch, author.to_string())),
        Some(("b", "quang/dev-a".into()))
    );
    assert!(with(json!({"kind": "commented", "author": "quang/dev-a", "body": "x"})).pull_author().is_none());
}

#[test]
fn a_member_is_always_named_with_its_account() {
    let actor = with(json!({"actor": "quang/rauru"})).actor.unwrap();
    assert_eq!((actor.account(), actor.member().as_str()), ("quang", "rauru"));
    assert!(with(json!({})).actor.is_none(), "a server's action names no actor");
    for bad in [json!({"actor": "rauru"}), json!({"actor": "Quang/rauru"}), json!({"actor": "quang/"})] {
        let mut event = json!({
            "id": "01JF0000000000000000000001", "kind": "ready", "source": "src", "sequence": 1,
            "base_url": "https://hub.example", "repo": "quang/ants", "url": "https://hub.example/quang/ants",
        });
        event.as_object_mut().unwrap().extend(bad.as_object().unwrap().clone());
        assert!(serde_json::from_value::<ForgeEvent>(event).is_err(), "{bad}");
    }
    for kind in [
        json!({"kind": "pushed", "branch": "b", "author": "dev-a"}),
        json!({"kind": "reviewed", "reviewer": "rauru", "verdict": "approve"}),
        json!({"kind": "commented", "author": "riju", "body": "x"}),
    ] {
        let mut event = json!({
            "id": "01JF0000000000000000000001", "source": "src", "sequence": 1,
            "base_url": "https://hub.example", "repo": "quang/ants", "url": "https://hub.example/quang/ants",
        });
        event.as_object_mut().unwrap().extend(kind.as_object().unwrap().clone());
        assert!(serde_json::from_value::<ForgeEvent>(event).is_err(), "{kind}");
    }
}

#[test]
fn forge_account_events_validates_the_account_and_limits_the_wildcard_to_it() {
    assert_eq!(ForgeSubject::account_events("my-account_1").unwrap(), "ants.forge.my-account_1.>");
    for account in ["", "quang.ants", "*", ">", "quang.*", "quang.>", "a/b", "a b"] {
        assert!(ForgeSubject::account_events(account).is_err(), "{account:?}");
    }
}
