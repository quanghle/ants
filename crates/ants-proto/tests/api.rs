//! The HTTP/SSE wire, cursor codec and generated document stay in sync with shared vectors.

use std::collections::BTreeSet;

use ants_proto::api::*;
use data_encoding::BASE64URL_NOPAD;
use serde_json::{Value, json};

fn principal() -> CursorPrincipal {
    CursorPrincipal { kind: "human".into(), name: "alice".into(), device: Some("dev-1".into()) }
}

#[test]
fn whole_map_proposals_route_is_distinct_from_place_and_edge_reads() {
    let path = "/v1/colonies/A/trail-map/proposals";
    let proposal_route = route("GET", path).expect("whole-map proposal route");
    assert_eq!((proposal_route.request, proposal_route.answer), (None, "TrailMapProposalPage"));
    assert_eq!(proposal_route.policy.capability, Some(Capability::TrailsRead));
    assert!(proposal_route.allows(Some(Role::Web)) && proposal_route.allows(Some(Role::Ant)));
    assert!(!proposal_route.allows(Some(Role::Forge)));
    assert!(proposal_route.errors.contains(&ErrorCode::Unavailable));
    assert!(proposal_route.errors.contains(&ErrorCode::InvalidCursor));
    let document = openapi();
    let operation = &document["paths"]["/v1/colonies/{c}/trail-map/proposals"]["get"];
    for name in ["from", "place", "outcome", "cursor", "limit"] {
        assert!(operation["parameters"].as_array().unwrap().iter().any(|v| v["name"] == name), "{name}");
    }
    assert_eq!(
        operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/TrailMapProposalPage"
    );
    let proposal = json!({"ant":"nav","dream":3,"finding":"3.1","kind":"pave","places":[{"trail":"removed","at":"fix"}],"summary":"script it","state":"proposed","reason":"because","since":"2026-01-01T00:00:00Z","humans":true});
    assert!(validate("TrailMapProposalPage", &json!({"items":[proposal]})).is_empty());
    assert!(!validate("TrailMapProposalPage", &json!({"items":[{"ant":"nav","dream":3}]})).is_empty());
    assert_eq!(route("GET", "/v1/colonies/A/trail-map/places/removed%40fix").unwrap().answer, "TrailMapPlace");
    assert_eq!(route("GET", "/v1/colonies/A/trail-map").unwrap().answer, "TrailMapPage");
    assert_eq!(
        document["components"]["schemas"]["TrailMapPlace"]["properties"]["proposals"]["items"]["$ref"],
        "#/components/schemas/TrailMapProposal"
    );
}

fn source(kind: &str) -> Position {
    Position { pos: 42, source: CursorSource { kind: kind.into(), incarnation: "source-1".into() } }
}
fn key() -> &'static [u8] {
    b"0123456789abcdef0123456789abcdef"
}

fn released_protocol() -> u32 {
    let document: Value = serde_json::from_str(include_str!("../../../api/openapi.json")).unwrap();
    document["info"]["x-ants-protocol"].as_u64().unwrap().try_into().unwrap()
}

#[test]
fn board_questions_and_ranked_tips_are_scoped_public_pages() {
    let questions = route("GET", "/v1/colonies/A/boards/ants/questions").unwrap();
    assert_eq!(questions.answer, "BoardQuestionPage");
    assert_eq!(questions.policy.capability, Some(Capability::TasksRead));
    assert_eq!(questions.scopes, &["board:<b>", "messages"]);
    assert_eq!(
        questions.policy.roles,
        &[Role::Human, Role::Admin, Role::Web, Role::AssistantOf, Role::Keeper, Role::Server]
    );
    assert!(questions.errors.contains(&ErrorCode::InvalidCursor));
    let tips = route("GET", "/v1/colonies/A/trails/review/tips").unwrap();
    assert_eq!(tips.answer, "TrailTipPage");
    assert!(tips.policy.roles.contains(&Role::Ant));
    let doc = openapi();
    assert_eq!(
        doc["paths"]["/v1/colonies/{c}/boards/{b}/questions"]["get"]["x-ants-scopes"],
        json!(["board:<b>", "messages"])
    );
    let tip_op = &doc["paths"]["/v1/colonies/{c}/trails/{name}/tips"]["get"];
    for name in ["key", "all", "cursor", "limit"] {
        assert!(tip_op["parameters"].as_array().unwrap().iter().any(|v| v["name"] == name), "{name}");
    }
    let row = json!({"trail":"review","id":"tip","writer":"dev-a","text":"check","run":"019a7d2e-0000-7000-8000-000000000007","script":"old","written_at":"2026-01-01T00:00:00Z","status":"voted wrong","live":false,"older_script":true,"score":-2.0,"last_used":"2026-01-01T00:00:00Z","helpful":0,"stale":0,"wrong":2,"votes":[]});
    assert!(validate("TrailTipPage", &json!({"items":[row]})).is_empty());
    assert!(!validate("TrailTipPage", &json!({"items":[{"status":"live"}]})).is_empty());
    let open = json!({"id":"019a7d2e-0000-7000-8000-000000000007","seq":2,"at":"2026-01-01T00:00:00Z","thread":"thread","from":"dev-a","to":"alice","questions":{"questions":[]}});
    assert!(validate("BoardQuestionPage", &json!({"items":[open]})).is_empty());
}

#[test]
fn whole_map_proposals_are_a_scoped_public_page_with_the_proposal_wire() {
    let path = "/v1/colonies/{c}/trail-map/proposals";
    let route = route("GET", "/v1/colonies/A/trail-map/proposals").unwrap();
    assert_eq!((route.answer, route.request), ("TrailMapProposalPage", None));
    assert_eq!(route.policy.capability, Some(Capability::TrailsRead));
    assert_eq!(route.scopes, &["trail-runs"]);
    assert!(route.allows(Some(Role::Web)) && route.allows(Some(Role::Ant)));
    assert!(!route.allows(Some(Role::Forge)));
    assert!(route.errors.contains(&ErrorCode::Unavailable) && route.errors.contains(&ErrorCode::InvalidCursor));
    let doc = openapi();
    let op = &doc["paths"][path]["get"];
    assert_eq!(
        op["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/TrailMapProposalPage"
    );
    for name in ["from", "place", "outcome", "cursor", "limit"] {
        assert!(op["parameters"].as_array().unwrap().iter().any(|v| v["name"] == name), "{name}");
    }
    let item = json!({"ant":"nav","dream":3,"finding":"3.1","kind":"pave","places":[{"trail":"removed","at":"fix"}],"summary":"script it","state":"proposed","reason":"because","since":"2026-01-01T00:00:00Z","humans":true});
    assert!(validate("TrailMapProposalPage", &json!({"items":[item]})).is_empty());
    assert!(!validate("TrailMapProposalPage", &json!({"items":[{"ant":"nav","dream":3}]})).is_empty());
}

#[test]
fn sse_declares_repeated_following_selectors_on_the_colony_route_only() {
    let document = openapi();
    let colony = &document["paths"]["/v1/colonies/{c}/events"]["get"];
    let following = colony["parameters"].as_array().unwrap().iter().find(|param| param["name"] == "following").unwrap();
    assert_eq!(following["in"], "query");
    assert_eq!(following["required"], false);
    assert_eq!(following["style"], "form");
    assert_eq!(following["explode"], true);
    assert_eq!(following["schema"]["type"], "array");
    assert_eq!(following["schema"]["maxItems"], 2);
    assert_eq!(following["schema"]["uniqueItems"], true);
    assert_eq!(following["schema"]["items"]["enum"], json!(["inbox", "approvals"]));
    let host = &document["paths"]["/v1/host/directory/events"]["get"];
    assert!(!host["parameters"].as_array().unwrap().iter().any(|param| param["name"] == "following"));
}

#[test]
fn the_test_protocol_feature_only_advances_the_current_protocol() {
    let release = released_protocol();
    assert_eq!(PROTOCOL, if cfg!(feature = "test-protocol-next") { release + 1 } else { release });
    assert_eq!(openapi()["info"]["x-ants-min-protocol"], MIN_PROTOCOL);
    assert_eq!(openapi()["info"]["x-ants-protocol"], release);
}

#[test]
fn queue_union_keeps_withdrawal_distinct_from_inspection() {
    use ants_proto::{CancelRequest, QueueRequest, ThreadId, UserId, Uuid};
    let ant: UserId = "dev-a".parse().unwrap();
    let by: UserId = "alice".parse().unwrap();
    let thread: ThreadId = "thread".parse().unwrap();
    let withdrawal = CancelRequest::new(ant.clone(), thread, by.clone()).withdrawing(Uuid::now_v7());
    let value = serde_json::to_value(&withdrawal).unwrap();
    let operation: QueueOperation = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(operation, QueueOperation::Cancel(withdrawal));
    assert_eq!(serde_json::to_value(operation).unwrap(), value);
    let inspection = QueueRequest::new(ant, by);
    let operation: QueueOperation = serde_json::from_value(serde_json::to_value(&inspection).unwrap()).unwrap();
    assert_eq!(operation, QueueOperation::Queue(inspection));
}

#[test]
fn public_team_owner_and_repair_operations_are_typed() {
    let document = openapi();
    let root = "/v1/colonies/{c}/teams";
    let general = route("POST", "/v1/colonies/A/teams").unwrap();
    assert_eq!(general.request, Some("TeamAdminRequest"));
    assert!(general.allows(Some(Role::Ant)));
    let directory = route("GET", "/v1/colonies/A/teams").unwrap();
    let preview = route("GET", "/v1/colonies/A/teams/repair").unwrap();
    assert_eq!(preview.answer, "TeamAdminOutcome");
    assert!(preview.allows(Some(Role::Human)) && preview.allows(Some(Role::Web)));
    assert!(preview.allows(Some(Role::Ant)) && preview.allows(Some(Role::AssistantOf)));
    assert_eq!(preview.policy, directory.policy);
    for path in [root.to_owned(), format!("{root}/repair")] {
        let errors = document["paths"][path.as_str()]["get"]["responses"]["409"]["x-ants-codes"].as_array().unwrap();
        assert!(errors.contains(&json!("refused")), "{path}: {errors:?}");
    }
    let repair = route("POST", "/v1/colonies/A/teams/repair").unwrap();
    assert_eq!((repair.request, repair.answer), (Some("TeamAdminRequest"), "TeamAdminReply"));
    assert!(!repair.allows(Some(Role::Ant)));
    assert!(document["paths"][format!("{root}/repair")]["get"]["responses"]["200"]["headers"].get("ETag").is_some());
    let owner = json!({"op":"set_owner","owner":"alice"});
    let clear = json!({"op":"clear_owner"});
    let repair = json!({"op":"repair","apply":true});
    assert!(validate("TeamOp", &owner).is_empty());
    assert!(validate("TeamOp", &clear).is_empty());
    assert!(validate("TeamOp", &repair).is_empty());
    assert!(!validate("TeamOp", &json!({"op":"set_owner","owner":3})).is_empty());
    assert!(!validate("TeamOp", &json!({"op":"repair"})).is_empty());
    let reply = json!({"outcome":"repair","last":3,"broken":["a rule broke"],"applied":true});
    assert!(validate("TeamAdminOutcome", &reply).is_empty());
    assert!(!validate("TeamAdminOutcome", &json!({"outcome":"repair","last":3,"applied":true})).is_empty());
}

#[test]
fn colony_routes_and_scopes_include_humans_identities_and_the_ant_queue() {
    let events = route("GET", "/v1/colonies/account/events").unwrap();
    for (name, kind) in [("humans", EntityKind::Human), ("identities", EntityKind::Identity)] {
        assert!(events.allows_scope(Role::Human, name));
        assert!(events.allows_scope(Role::Ant, name));
        assert!(!events.allows_scope(Role::Forge, name));
        let scope = Scope::new(name).unwrap();
        assert_eq!(scope.as_str(), name);
        assert!(
            openapi()["paths"]["/v1/colonies/{c}/events"]["get"]["x-ants-scopes"][name]
                .as_array()
                .unwrap()
                .contains(&json!(kind))
        );
    }
    for (path, answer) in [("/humans", "HumanPage"), ("/identities", "IdentityPage"), ("/ants/dev-a/queue", "AntQueue")]
    {
        let route = route("GET", &format!("/v1/colonies/account{path}")).unwrap();
        assert_eq!(route.answer, answer);
        assert!(route.allows(Some(Role::Human)));
        assert!(!route.allows(Some(Role::Forge)));
        if path.ends_with("/queue") {
            assert!(route.allows(Some(Role::Admin)));
            assert!(!route.allows(Some(Role::Ant)));
            assert!(!route.allows(Some(Role::Web)));
            assert!(route.scopes.is_empty());
        } else {
            assert_eq!(route.scopes, [if path == "/humans" { "humans" } else { "identities" }]);
        }
    }
    let moves = openapi()["paths"]["/v1/colonies/{c}/events"]["get"]["x-ants-scopes"]["admin:<machine>"].clone();
    assert!(moves.as_array().unwrap().contains(&json!("moves")));
    let mut firing =
        json!({"name":"nightly","when":"every 1h","to":{"ant":"dev-a"},"trail":null,"catch_up":false,"next":null});
    assert!(serde_json::from_value::<ants_proto::ListedSchedule>(firing.clone()).unwrap().last_due.is_none());
    firing["last_due"] = json!("2026-12-23T12:00:00Z");
    assert_eq!(
        serde_json::from_value::<ants_proto::ListedSchedule>(firing).unwrap().last_due.unwrap().to_rfc3339(),
        "2026-12-23T12:00:00+00:00"
    );
}

#[test]
fn dead_letter_page_exposes_stream_sequences_and_preserves_the_flattened_wire() {
    let dead = ants_proto::DeadLetter::of_payload(
        "dev-a".parse().unwrap(),
        ants_proto::LogSeq::of_stream(8),
        3,
        "bad",
        b"bad",
    );
    let mut flat = serde_json::to_value(&dead).unwrap();
    flat["seq"] = json!(42);
    let page = json!({"items":[flat], "next_cursor":"42"});
    assert!(validate("DeadLetterPage", &page).is_empty(), "{:?}", validate("DeadLetterPage", &page));
    assert!(!validate("DeadLetterPage", &json!({"items":[{"seq":0,"ant":"dev-a"}]})).is_empty());
    let page: Page<DeadLetterRow> = serde_json::from_value(page).unwrap();
    assert_eq!(page.items[0].seq, 42);
    assert_eq!(page.items[0].dead, dead);
    let document = openapi();
    let operation = &document["paths"]["/v1/colonies/{c}/dead"]["get"];
    assert_eq!(
        operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/DeadLetterPage"
    );
    assert!(operation["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "cursor"));
    assert!(operation["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "limit"));
    assert!(operation["responses"]["400"]["x-ants-codes"].as_array().unwrap().contains(&json!("invalid_cursor")));
    assert_eq!(
        document["paths"]["/v1/colonies/{c}/dead/{id}/drop"]["post"]["responses"]["204"]["description"],
        "The dead letter held no envelope"
    );
    let policy = route("GET", "/v1/colonies/account/dead").unwrap().policy;
    assert!(policy.roles.contains(&Role::Human) && policy.roles.contains(&Role::Ant));
    assert!(policy.roles.contains(&Role::Web));
}

fn validate(name: &str, instance: &Value) -> Vec<String> {
    let document = openapi();
    let schema = json!({"$schema":"https://json-schema.org/draft/2020-12/schema","$ref":format!("#/components/schemas/{name}"),"components":{"schemas":document["components"]["schemas"]}});
    let validator = jsonschema::validator_for(&schema).unwrap();
    validator.iter_errors(instance).map(|e| e.to_string()).collect()
}

#[test]
fn thread_state_events_validate_the_raw_wire_bodies() {
    use ants_proto::{
        LogSeq, Reminders, ThreadDone, ThreadId, ThreadMarks, ThreadSnoozes, ThreadSummary, ThreadTitle, UserId,
    };

    let thread = ThreadId::generate();
    let human: UserId = "alice".parse().unwrap();
    let ant: UserId = "dev-a".parse().unwrap();
    let title = ThreadTitle::new(thread.clone(), "Live title", human.clone()).unwrap();
    let summary = ThreadSummary {
        thread_id: thread.clone(),
        text: "Live summary".into(),
        by: ant,
        asker: human.clone(),
        at: chrono::Utc::now(),
        upto: LogSeq::of_stream(1),
        tokens: 2,
    };
    let done = ThreadDone::new(thread.clone(), human, LogSeq::of_stream(1));
    let bodies = [
        (format!("title.{thread}"), serde_json::to_value(title).unwrap()),
        (format!("summary.{thread}"), serde_json::to_value(summary).unwrap()),
        (format!("done.{thread}"), serde_json::to_value(done).unwrap()),
        ("reminders".into(), serde_json::to_value(Reminders::default()).unwrap()),
        ("snoozes".into(), serde_json::to_value(ThreadSnoozes::default()).unwrap()),
        ("marks".into(), serde_json::to_value(ThreadMarks::default()).unwrap()),
    ];
    for (key, body) in bodies {
        let entity = Entity { kind: EntityKind::ThreadState, key: key.clone(), rev: 1, body: Some(body.clone()) };
        let change = Change {
            scope: "thread-states:alice".parse().unwrap(),
            kind: EntityKind::ThreadState,
            key,
            rev: 1,
            op: ChangeOp::Put,
            body: Some(body),
        };
        assert!(validate("Entity", &serde_json::to_value(entity).unwrap()).is_empty());
        assert!(validate("Change", &serde_json::to_value(change).unwrap()).is_empty());
    }
    let wrong = json!({"kind":"thread_state","key":format!("title.{thread}"),"rev":1,"body":{"title":"not wrapped","thread_id":thread}});
    assert!(!validate("Entity", &wrong).is_empty());
    assert!(!validate("Change", &json!({"scope":"thread-states:alice","kind":"thread_state","key":format!("title.{thread}"),"rev":1,"op":"put","body":{"title":"not wrapped","thread_id":thread}})).is_empty());
}

#[test]
fn public_board_writes_declare_roles_schemas_and_revisions() {
    let root = "/v1/colonies/{c}/boards";
    let item = format!("{root}/{{b}}");
    let document = openapi();
    for (method, path, request) in [
        ("POST", root.to_owned(), Some("BoardWrite")),
        ("PUT", item.clone(), Some("BoardWrite")),
        ("POST", format!("{item}/pause"), None),
        ("POST", format!("{item}/resume"), None),
    ] {
        let route = route(method, &path).unwrap();
        assert_eq!((route.request, route.answer), (request, "Board"));
        assert_eq!(route.policy.roles, &[Role::Human, Role::Admin, Role::Server]);
        assert_eq!(route.scopes, &["boards"]);
        let op = &document["paths"][path][method.to_ascii_lowercase()];
        assert_eq!(op["responses"]["200"]["headers"]["ETag"]["schema"], json!({"type":"string"}));
        assert!(op["responses"]["409"]["x-ants-codes"].as_array().unwrap().contains(&json!("conflict")));
        assert!(
            op["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .any(|p| p["name"] == "Idempotency-Key" && p["required"] == true)
        );
        if method == "PUT" {
            assert!(op["parameters"].as_array().unwrap().iter().any(|p| p["name"] == "If-Match"));
        }
    }
    for value in [
        json!({"prefix":"a","title":"A","team":"team"}),
        json!({"title":"A","description":null,"reviews":[],"channel":null}),
    ] {
        assert!(validate("BoardWrite", &value).is_empty(), "{value}");
    }
    for value in [
        json!({"prefix":3}),
        json!({"reviews":"bad"}),
        json!({"channel":3}),
        json!({"title":null}),
        json!({"owner":null}),
        json!({"title":""}),
        json!({"title":"a".repeat(201)}),
        json!({"description":"a".repeat(4001)}),
    ] {
        assert!(!validate("BoardWrite", &value).is_empty(), "{value}");
    }
    assert_eq!(
        document["paths"][root]["post"]["requestBody"]["content"]["application/json"]["schema"]["allOf"][1]["required"],
        json!(["prefix", "title", "team"])
    );
}

#[test]
fn admin_order_history_route_and_page_preserve_optional_decision() {
    let path = "/v1/colonies/{c}/ants/{name}/orders";
    let route = route("GET", path).unwrap();
    assert_eq!(route.answer, "AdminOrderPage");
    assert_eq!(route.policy.roles, &[Role::Human, Role::Admin, Role::Server]);
    let document = openapi();
    let operation = &document["paths"][path]["get"];
    assert_eq!(
        operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/AdminOrderPage"
    );
    for name in ["cursor", "limit"] {
        assert!(operation["parameters"].as_array().unwrap().iter().any(|param| param["name"] == name));
    }
    assert!(operation["responses"]["400"]["x-ants-codes"].as_array().unwrap().contains(&json!("invalid_cursor")));
    let id = ants_proto::Uuid::now_v7();
    let mut item = json!({"id":id,"machine":"mini","ant":"worker","state":"pending"});
    assert!(validate("AdminOrderPage", &json!({"items":[item]})).is_empty());
    item["decided_at"] = json!("2026-12-23T12:00:00Z");
    assert!(validate("AdminOrderPage", &json!({"items":[item]})).is_empty());
    assert!(!validate("AdminOrderPage", &json!({"items":[{"id":id,"machine":"mini","ant":"worker"}]})).is_empty());
}

#[test]
fn task_history_route_uses_task_read_roles_and_a_typed_cursor_page() {
    let path = "/v1/colonies/{c}/tasks/{id}/history";
    let history_route = route("GET", "/v1/colonies/account/tasks/demo-a/history").unwrap();
    assert_eq!(history_route.path, path);
    assert_eq!(history_route.answer, "TaskHistoryPage");
    assert_eq!(history_route.policy, route("GET", "/v1/colonies/{c}/tasks/{id}").unwrap().policy);
    assert_eq!(history_route.scopes, &["task:<id>"]);
    for role in
        [Role::Human, Role::Admin, Role::Web, Role::AssistantOf, Role::Ant, Role::Forge, Role::Keeper, Role::Server]
    {
        assert!(history_route.allows(Some(role)), "{role:?}");
    }
    for role in [Role::Signer, Role::Webhook, Role::Observer, Role::DirectoryReader, Role::Host] {
        assert!(!history_route.allows(Some(role)), "{role:?}");
    }
    let document = openapi();
    let operation = &document["paths"][path]["get"];
    assert_eq!(
        operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/TaskHistoryPage"
    );
    assert_eq!(
        document["components"]["schemas"]["TaskHistoryPage"]["properties"]["items"]["items"]["$ref"],
        "#/components/schemas/TaskHistoryItem"
    );
    assert_eq!(document["components"]["schemas"]["TaskHistoryItem"]["required"], json!(["seq", "event"]));
    let params = operation["parameters"].as_array().unwrap();
    assert!(params.iter().any(|param| param["name"] == "cursor"));
    assert!(params.iter().any(|param| param["name"] == "limit" && param["schema"]["maximum"] == 500));
    assert!(operation["responses"]["400"]["x-ants-codes"].as_array().unwrap().contains(&json!("invalid_cursor")));
    assert_eq!(operation["responses"]["404"]["x-ants-code"], "not_found");
    assert_eq!(operation["responses"]["503"]["x-ants-code"], "unavailable");
    let event = ants_proto::TaskEvent {
        task: "demo-a".parse().unwrap(),
        by: "alice".parse().unwrap(),
        at: chrono::Utc::now(),
        fence: None,
        request: None,
        change: ants_proto::TaskChange::Created { draft: ants_proto::TaskDraft::new("first", 2) },
    };
    let task = ants_proto::Task::apply(None, &event).unwrap();
    let page = TaskHistoryPage {
        task,
        last: 1,
        items: vec![(1, event.clone()).into()],
        events: vec![(1, event)],
        next_cursor: Some("opaque".into()),
    };
    let value = serde_json::to_value(page).unwrap();
    assert!(validate("TaskHistoryPage", &value).is_empty());
    let mut bad = value.clone();
    bad["items"][0]["seq"] = json!(0);
    assert!(!validate("TaskHistoryPage", &bad).is_empty());
    let mut bad = value;
    bad["items"][0].as_object_mut().unwrap().remove("event");
    assert!(!validate("TaskHistoryPage", &bad).is_empty());
    assert!(!validate("TaskHistoryPage", &json!({"items":[]})).is_empty());
}

#[test]
fn public_avatar_and_move_routes_declare_typed_shapes_and_distinguish_reset() {
    let avatar = "/v1/colonies/{c}/ants/{name}/avatar";
    let moves = "/v1/colonies/{c}/ants/moves";
    let moves_alias = "/v1/colonies/{c}/moves";
    for (method, path, request, answer) in [
        ("GET", avatar, None, "AntIdentity"),
        ("PUT", avatar, Some("AvatarRequest"), "AntIdentity"),
        ("GET", moves, None, "MovePage"),
        ("GET", moves_alias, None, "MovePage"),
    ] {
        let route = route(method, path).unwrap();
        assert_eq!(route.request, request);
        assert_eq!(route.answer, answer);
    }
    assert_eq!(route("GET", "/v1/colonies/account/ants/moves").unwrap().path, moves);
    assert_eq!(route("GET", "/v1/colonies/account/moves").unwrap().path, moves_alias);
    assert_eq!(route("GET", moves_alias).unwrap().policy, route("GET", moves).unwrap().policy);
    assert_eq!(route("GET", moves_alias).unwrap().scopes, route("GET", moves).unwrap().scopes);
    assert_eq!(route("GET", "/v1/colonies/account/ants/dev-a/avatar").unwrap().path, avatar);
    assert!(route("PUT", avatar).unwrap().allows(Some(Role::Human)));
    assert!(!route("PUT", avatar).unwrap().allows(Some(Role::Web)));
    for path in [moves, moves_alias] {
        assert!(route("GET", path).unwrap().allows(Some(Role::Human)));
        assert!(route("GET", path).unwrap().allows(Some(Role::Admin)));
        assert!(!route("GET", path).unwrap().allows(Some(Role::Web)));
    }
    assert!(route("GET", avatar).unwrap().allows(Some(Role::Web)));
    let document = openapi();
    for method in ["get", "put"] {
        assert_eq!(
            document["paths"][avatar][method]["responses"]["200"]["headers"]["ETag"]["schema"],
            json!({"type":"string"})
        );
    }
    for path in [moves, moves_alias] {
        let operation = &document["paths"][path]["get"];
        assert_eq!(
            operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/MovePage"
        );
        assert!(operation["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "limit"));
        assert_eq!(operation["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "name"), path == moves);
    }
    for value in [json!({}), json!({"seed":null}), json!({"color":"red"}), json!({"seed":"new","color":null})] {
        assert!(validate("AvatarRequest", &value).is_empty(), "{value}");
        let request: ants_proto::AvatarRequest = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(request).unwrap(), value);
    }
    assert!(!validate("AvatarRequest", &json!({"color":3})).is_empty());
    let request: ants_proto::AvatarRequest = serde_json::from_value(json!({"seed":null})).unwrap();
    assert_eq!(request.seed, Some(None));
    assert_eq!(request.color, None);
}

#[test]
fn trail_detail_map_rating_and_tip_routes_declare_authorization_and_wire_shapes() {
    let document = openapi();
    let root = "/v1/colonies/{c}";
    for (method, path, request, answer) in [
        ("GET", "/trails/{name}", None, "SavedTrail"),
        ("GET", "/trail-map", None, "TrailMapPage"),
        ("POST", "/trail-map/edges", Some("TrailMapMarkRequest"), "TrailMapMarkReply"),
        ("PUT", "/trail-map/edges/{id}", Some("TrailMapMarkRequest"), "TrailMapMarkReply"),
        ("POST", "/trail-map/edges/{id}/pin", Some("TrailMapMarkRequest"), "TrailMapMarkReply"),
        ("POST", "/trail-map/edges/{id}/ban", Some("TrailMapMarkRequest"), "TrailMapMarkReply"),
        ("POST", "/trail-map/edges/{id}/unpin", Some("TrailMapMarkRequest"), "TrailMapMarkReply"),
        ("PUT", "/trail-map/places/{place}", Some("TrailMapPlaceRequest"), "TrailMapPlaceReply"),
        ("POST", "/trail-map/places/{place}/retire", Some("TrailMapPlaceActionRequest"), "TrailMapPlaceReply"),
        ("POST", "/trail-map/places/{place}/restore", Some("TrailMapPlaceActionRequest"), "TrailMapPlaceReply"),
        ("GET", "/trails/{name}/ratings", None, "TrailRatingPage"),
        ("POST", "/trail-runs/{id}/rate", Some("TrailRateRequest"), "TrailRateReply"),
        ("POST", "/trails/{name}/tips/{id}/retire", Some("TipRetireRequest"), "TrailTip"),
    ] {
        let route = route(method, &format!("{root}{path}")).unwrap();
        assert_eq!((route.request, route.answer), (request, answer));
        assert!(!route.allows(Some(Role::Forge)));
        assert!(!route.allows(Some(Role::Observer)));
        let op = &document["paths"][format!("{root}{path}")][method.to_ascii_lowercase()];
        assert_eq!(
            op["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            format!("#/components/schemas/{answer}")
        );
        if let Some(request) = request {
            assert_eq!(
                op["requestBody"]["content"]["application/json"]["schema"]["$ref"],
                format!("#/components/schemas/{request}")
            );
            let optional = request == "TipRetireRequest"
                || request == "TrailMapPlaceActionRequest"
                || (method == "POST" && matches!(path.rsplit('/').next(), Some("pin" | "ban" | "unpin")));
            assert_eq!(op["requestBody"]["required"], !optional, "{method} {path}");
        }
        if path.contains("trail-map") || path.ends_with("/retire") {
            assert!(route.allows(Some(Role::Human)));
            assert!(route.allows(Some(Role::Admin)));
            assert!(route.allows(Some(Role::Server)));
            assert!(!route.allows(Some(Role::Ant)) || method == "GET");
            assert!(!route.allows(Some(Role::Web)) || method == "GET");
        }
        if path.ends_with("/rate") {
            assert!(route.allows(Some(Role::Ant)));
            assert!(!route.allows(Some(Role::Human)));
        }
    }
    assert!(
        document["paths"][format!("{root}/trails/{{name}}")]["get"]["responses"]["200"]["headers"]
            .get("ETag")
            .is_some()
    );
    assert!(
        document["paths"][format!("{root}/trail-map")]["get"]["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .any(|param| param["name"] == "from")
    );
    assert!(
        document["paths"][format!("{root}/trails/{{name}}/tips/{{id}}/retire")]["post"]["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .any(|param| param["name"] == "writer")
    );
    assert!(validate("TrailMapMarkRequest", &json!({"edge":{"to":{"trail":"fix"}},"mark":"pinned"})).is_empty());
    assert!(validate("TrailMapMarkRequest", &json!({"from":"start","to":"fix","mark":"pinned"})).is_empty());
    assert!(!validate("TrailMapMarkRequest", &json!({"mark":"wrong"})).is_empty());
    assert!(
        validate(
            "TrailRateRequest",
            &json!({"id":"00000000-0000-4000-8000-000000000001","outcome":"worked","task":"test","why":"passed"})
        )
        .is_empty()
    );
    assert!(!validate("TrailRateRequest", &json!({"outcome":"worked","task":"test","why":"passed"})).is_empty());
}

#[test]
fn trail_run_journal_pending_children_and_map_place_routes_are_scoped_public_reads() {
    let root = "/v1/colonies/{c}";
    let document = openapi();
    for (path, answer, scope) in [
        ("/trail-runs/{id}/journal", "TrailJournalPage", "trail-run:<id>"),
        ("/trail-runs/{id}/pending", "TrailRunPending", "trail-run:<id>"),
        ("/trail-runs/{id}/children", "TrailRunPage", "trail-run:<id>"),
        ("/trail-map/places/{place}", "TrailMapPlace", "trail-runs"),
    ] {
        let route = route("GET", &format!("{root}{path}")).unwrap();
        assert_eq!((route.answer, route.request), (answer, None));
        assert_eq!(route.scopes, &[scope]);
        assert_eq!(route.policy.capability, Some(Capability::TrailsRead));
        assert!(route.allows(Some(Role::Web)));
        assert!(!route.allows(Some(Role::Forge)));
        assert!(!route.allows(Some(Role::Observer)));
        let op = &document["paths"][format!("{root}{path}")]["get"];
        assert_eq!(
            op["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            format!("#/components/schemas/{answer}")
        );
        assert_eq!(op["responses"]["404"]["x-ants-code"], "not_found");
        if path.ends_with("/journal") || path.ends_with("/children") {
            assert!(op["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "cursor"));
            assert!(op["responses"]["400"]["x-ants-codes"].as_array().unwrap().contains(&json!("invalid_cursor")));
        }
        if path.contains("/places/") {
            assert!(op["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "outcome"));
            assert!(op["responses"]["200"].get("headers").is_none());
        }
    }
    assert!(validate("TrailRunPending", &json!({"pending":[],"queued":[]})).is_empty());
    assert!(!validate("TrailRunPending", &json!({"pending":[]})).is_empty());
    assert_eq!(
        document["components"]["schemas"]["TrailRunPending"]["properties"]["changes"]["items"]["$ref"],
        "#/components/schemas/HeldChange"
    );
    let held = json!({"call":4,"by":"dev","thread":"thread","change":{"kind":"switch_and_return","trail":"fix",
        "at":"patch","state":{"key":"value"},"return_at":"back","reason":"held reason"}});
    assert!(validate("TrailRunPending", &json!({"pending":[],"queued":[],"changes":[held]})).is_empty());
    assert!(!validate("TrailRunPending", &json!({"pending":[],"queued":[],"changes":[{"call":4}]})).is_empty());
    let pending: TrailRunPending = serde_json::from_value(json!({"pending":[],"queued":[]})).unwrap();
    assert!(pending.changes.is_empty());
    assert!(!validate("TrailMapPlace", &json!({"place":{"trail":"demo"},"description":"x","tips":[]})).is_empty());
}

#[test]
fn thread_trail_runs_route_policy_and_wire_keep_an_ordered_root() {
    let path = "/v1/colonies/account/threads/thread/trail-runs";
    let route = route("GET", path).unwrap();
    assert_eq!(route.answer, "ThreadTrailRuns");
    assert_eq!(route.policy.capability, Some(Capability::TrailsRead));
    assert_eq!(route.scopes, &["trail-runs"]);
    for role in [Role::Human, Role::Admin, Role::Web, Role::AssistantOf, Role::Ant, Role::Keeper, Role::Server] {
        assert!(route.allows(Some(role)), "{role:?}");
    }
    for role in [Role::Forge, Role::Observer, Role::Webhook] {
        assert!(!route.allows(Some(role)), "{role:?}");
    }
    let document = openapi();
    let operation = &document["paths"]["/v1/colonies/{c}/threads/{t}/trail-runs"]["get"];
    assert_eq!(
        operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ThreadTrailRuns"
    );
    assert_eq!(operation["parameters"].as_array().unwrap().len(), 2);
    assert_eq!(operation["parameters"][0]["name"], "c");
    assert_eq!(operation["parameters"][1]["name"], "t");
    assert!(operation["responses"]["200"]["headers"].get("ETag").is_none());
    assert!(operation["responses"]["403"]["x-ants-codes"].as_array().unwrap().contains(&json!("capability_missing")));
    assert!(validate("ThreadTrailRuns", &json!({"items":[{"thread":"thread","runs":[],"steps":[]}]})).is_empty());
    assert!(!validate("ThreadTrailRuns", &json!({"items":[{"thread":"thread","steps":[]}]})).is_empty());
    let step = json!({"run":"run","conductor":"lead","call":1,"to":"child","thread":"step","stage":"started","at":"2026-12-23T12:00:00Z"});
    let step_of = json!({"run":"run","conductor":"lead","trail":"fix","thread":"thread"});
    assert!(
        validate("ThreadTrailRuns", &json!({"items":[{"thread":"thread","runs":[],"steps":[step],"step_of":step_of}]}))
            .is_empty()
    );
    assert!(!validate("ThreadTrailStep", &json!({"run":"run","conductor":"lead","call":1,"to":"child","thread":"step","stage":"wrong","at":"2026-12-23T12:00:00Z"})).is_empty());
}

#[test]
fn trail_map_action_bodies_are_optional_but_put_retirement_is_explicit() {
    for request in [json!({}), json!({"why":"because"}), json!({"retired":true}), json!({"retired":false})] {
        assert!(validate("TrailMapPlaceActionRequest", &request).is_empty(), "{request}");
        assert!(serde_json::from_value::<TrailMapPlaceActionRequest>(request).is_ok());
    }
    for request in [json!({"retired":null}), json!({"retired":"true"})] {
        assert!(!validate("TrailMapPlaceActionRequest", &request).is_empty(), "{request}");
        assert!(serde_json::from_value::<TrailMapPlaceActionRequest>(request).is_err());
    }
    for request in [json!({}), json!({"why":"because"}), json!({"retired":null})] {
        assert!(!validate("TrailMapPlaceRequest", &request).is_empty(), "{request}");
        assert!(serde_json::from_value::<TrailMapPlaceRequest>(request).is_err());
    }
    for retired in [true, false] {
        let request = json!({"retired":retired});
        assert!(validate("TrailMapPlaceRequest", &request).is_empty(), "{request}");
        assert!(serde_json::from_value::<TrailMapPlaceRequest>(request).is_ok());
    }
}

fn snapshot(name: &str) -> Value {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/snapshots")
        .join(format!("wire_snapshots__{name}.snap"));
    let text = std::fs::read_to_string(file).unwrap();
    serde_json::from_str(snapshot_payload(&text).expect("snapshot missing YAML/JSON delimiter")).unwrap()
}

fn snapshot_payload(text: &str) -> Option<&str> {
    let (_, mut remaining) = text.split_once('\n')?;
    while let Some((line, rest)) = remaining.split_once('\n') {
        if matches!(line, "---" | "---\r") {
            return Some(rest);
        }
        remaining = rest;
    }
    None
}

#[test]
fn snapshot_payload_preserves_lf_and_crlf_payloads() {
    let payload = "{\n  \"text\": \"escaped\\\\r\\\\n and literal ---\"\n}\n";
    let expected = serde_json::from_str::<Value>(payload).unwrap();
    for eol in ["\n", "\r\n"] {
        let text = format!("---{eol}source: fixture{eol}---{eol}{}", payload.replace('\n', eol));
        let body = snapshot_payload(&text).unwrap();
        assert_eq!(body, payload.replace('\n', eol));
        assert_eq!(serde_json::from_str::<Value>(body).unwrap(), expected);
    }
    let mixed = "---\r\nsource: fixture\n---\r\n{\"ok\":true}\n";
    assert_eq!(snapshot_payload(mixed), Some("{\"ok\":true}\n"));
}

#[test]
fn snapshot_payload_requires_a_standalone_delimiter() {
    for text in [
        "",
        "---\nsource: fixture\n",
        "---\nsource: fixture\n---",
        "---\nsource: fixture\n---not\n{}",
        "---\r\nsource: fixture\r\n---not\r\n{}",
        "---\nsource: fixture\n ---\n{}",
        "---\nsource: fixture\n--- \n{}",
    ] {
        assert_eq!(snapshot_payload(text), None, "{text:?}");
    }
}

#[test]
fn emitted_schemas_validate_owning_wire_snapshots_and_reject_ambiguous_events() {
    for (name, snapshots) in [
        ("Envelope", &["envelope_message", "envelope_full"][..]),
        ("TaskRequest", &["task_request", "task_request_answer_evidence", "task_request_webhook"][..]),
        ("Task", &["task"][..]),
        ("ColonyEntry", &["colony_entry"][..]),
        ("ReadMarker", &["read_marker"][..]),
        ("ChannelAdminRequest", &["channel_admin_request"][..]),
        ("ChannelWrite", &["channel_write", "channel_write_clear"][..]),
        ("TeamAdminRequest", &["team_admin_request"][..]),
        ("ReactionsRequest", &["reactions_request"][..]),
        ("QueueRequest", &["queue_request"][..]),
        ("MemoriesRequest", &["memories_request"][..]),
        ("AdminOrder", &[][..]),
        ("TrailRequest", &["trail_requests"][..]),
        ("SaveTrailRequest", &[][..]),
    ] {
        for file in snapshots {
            let value = snapshot(file);
            if value.is_array() {
                for value in value.as_array().unwrap() {
                    assert!(validate(name, value).is_empty(), "{name}/{file}: {:?}", validate(name, value));
                }
            } else {
                assert!(validate(name, &value).is_empty(), "{name}/{file}: {:?}", validate(name, &value));
            }
        }
    }
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
    for vector in vectors["events"].as_array().unwrap() {
        assert!(validate("Event", &vector["data"]).is_empty(), "{vector}: {:?}", validate("Event", &vector["data"]));
    }
    for row in vectors["transcript"].as_array().unwrap() {
        assert!(validate("Event", &row["receive"]).is_empty(), "{row}: {:?}", validate("Event", &row["receive"]));
    }
    let home_event = json!({"event":"snapshot","data":{"scope":"home:alice","part":0,"last":true,"watermark":5,"entities":[{"kind":"home","key":"alice","rev":5,"body":vectors["home"]}]}});
    assert!(validate("Event", &home_event).is_empty(), "{:?}", validate("Event", &home_event));
    let mut bad = vectors["events"][2]["data"].clone();
    bad["data"]["body"] = json!({"kind":"message","id":"fake"});
    assert!(!validate("Event", &bad).is_empty());
    bad["data"].as_object_mut().unwrap().remove("body");
    assert!(validate("Event", &bad).is_empty());
    bad["data"]["op"] = json!("delete");
    assert!(validate("Event", &bad).is_empty());
    bad["data"]["body"] = json!({"anything":true});
    assert!(!validate("Event", &bad).is_empty());
    let task = openapi()["components"]["schemas"]["TaskRequest"].clone();
    assert!(!task["required"].as_array().unwrap().contains(&json!("last")));
    assert!(task["properties"].get("last").is_some());
    assert!(!openapi()["components"]["schemas"]["Task"]["properties"].as_object().unwrap().is_empty());
}

#[test]
fn message_pages_declare_and_decode_each_stored_record_shape() {
    let document = openapi();
    let page = &document["components"]["schemas"]["MessagePage"];
    assert_eq!(page["properties"]["items"]["items"]["$ref"], "#/components/schemas/SequencedMessage");
    for name in ["InboxItem", "InboxPage", "SequencedMessagePage"] {
        assert!(document["components"]["schemas"].get(name).is_none(), "{name}");
    }
    for path in [
        "/v1/colonies/{c}/messages",
        "/v1/colonies/{c}/threads/{t}/messages",
        "/v1/colonies/{c}/channels/{name}/messages",
        "/v1/colonies/{c}/inbox",
    ] {
        assert_eq!(
            document["paths"][path]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/MessagePage"
        );
    }
    assert!(!validate("MessagePage", &json!({"items":[{"seq":4,"id":"missing"}]})).is_empty());
    let variants = document["components"]["schemas"]["Message"]["anyOf"].as_array().unwrap();
    for name in [
        "Envelope",
        "ChannelPost",
        "NotesPost",
        "ApprovalRequest",
        "ApprovalDecision",
        "DeadLetter",
        "Timeline",
        "AdminOrder",
    ] {
        assert!(variants.iter().any(|variant| variant["$ref"] == format!("#/components/schemas/{name}")), "{name}");
    }
    let post = ants_proto::ChannelPost::new("ops".parse().unwrap(), "dev-a".parse().unwrap(), "message");
    let mut sequenced = serde_json::to_value(&post).unwrap();
    sequenced["seq"] = json!(4);
    assert!(validate("MessagePage", &json!({"items":[sequenced]})).is_empty());
    let page: Page<SequencedMessage> = serde_json::from_value(json!({"items":[sequenced]})).unwrap();
    assert_eq!(page.items[0].seq, 4);
    assert!(matches!(&page.items[0].message, Message::Channel(value) if value.as_ref() == &post));
    assert!(page.items[0].stored_at.is_none());
    let value = json!({"items":[post]});
    assert!(!validate("MessagePage", &value).is_empty());
    assert!(serde_json::from_value::<Page<SequencedMessage>>(value).is_err());
    let mut sequenced = serde_json::to_value(&post).unwrap();
    sequenced["seq"] = json!(4);
    sequenced["stored_at"] = json!("2026-12-24T18:00:00Z");
    assert!(validate("MessagePage", &json!({"items":[sequenced]})).is_empty());
    let page: Page<SequencedMessage> = serde_json::from_value(json!({"items":[sequenced]})).unwrap();
    assert_eq!(page.items[0].stored_at.unwrap().to_rfc3339(), "2026-12-24T18:00:00+00:00");
}

fn signed_home() -> (String, Home) {
    signed_home_with_tags(&[ants_proto::AssistantOf::tag(&"alice".parse().unwrap())])
}

fn signed_home_with_tags(tags: &[String]) -> (String, Home) {
    use data_encoding::BASE64URL_NOPAD;
    use nkeys::KeyPair;
    let account = KeyPair::new_account();
    let device = KeyPair::new_user();
    let assistant = KeyPair::new_user();
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-20T15:32:13Z").unwrap().to_utc();
    let jwt = |key: &KeyPair, name: &str, tags: &[String]| {
        let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
        let body = BASE64URL_NOPAD.encode(
            json!({"sub":key.public_key(),"iss":account.public_key(),"name":name,"nats":{"type":"user","tags":tags}})
                .to_string()
                .as_bytes(),
        );
        let signed = format!("{header}.{body}");
        format!("{signed}.{}", BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
    };
    let device_id = ants_proto::DeviceId::generate();
    let mut grant = ants_proto::AssistantGrant::new(
        "alice".parse().unwrap(),
        Some("dev-a".parse().unwrap()),
        now,
        jwt(&device, "alice", &[device_id.tag()]),
    );
    grant.signature = BASE64URL_NOPAD.encode(&device.sign(&grant.signed()).unwrap());
    let record = ants_proto::AssistantRecord { jwt: jwt(&assistant, "dev-a", tags) };
    let evidence = HomeEvidence {
        grant: Lookup::Present {
            key: "alice.assistant".into(),
            revision: 1,
            value: BASE64URL_NOPAD.encode(&serde_json::to_vec(&grant).unwrap()),
        },
        record: Lookup::Present {
            key: "dev-a.assistant".into(),
            revision: 2,
            value: BASE64URL_NOPAD.encode(&serde_json::to_vec(&record).unwrap()),
        },
        key_status: KeyStatus::Unrevoked { key: assistant.public_key(), revision: 3, epoch: 3 },
        authorization_epoch: 3,
    };
    (
        account.public_key(),
        Home {
            colony: "A".into(),
            human: "alice".into(),
            epoch: 2,
            revision: 5,
            authorization_epoch: 3,
            observed_at: now,
            basis: AssistantBasis::Included { ant: "dev-a".into(), key: assistant.public_key() },
            count: Some(0),
            items: vec![],
            evidence,
        },
    )
}

#[test]
fn signed_directory_vectors_validate_and_verify() {
    use ants_proto::accounts::{ColonyEntry, ColonyEvent, ColonyKind, ColonyState, SignedRecord};
    let key = nkeys::KeyPair::new_user();
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-20T15:32:13Z").unwrap().to_utc();
    let colony = ColonyEntry {
        colony: "A_BUS".into(),
        name: "studio".into(),
        kind: ColonyKind::Team,
        state: ColonyState::Active,
    };
    let record = SignedRecord::sign(&key, 2, now, colony).unwrap();
    let value = serde_json::to_value(&record).unwrap();
    assert!(validate("AccountColony", &value).is_empty(), "{:?}", validate("AccountColony", &value));
    assert!(
        SignedRecord::<ColonyEntry>::verify_slice(&serde_json::to_vec(&value).unwrap(), &[&key.public_key()]).is_ok()
    );
    assert!(!validate("ColonyEntry", &value).is_empty());
    let snapshot = snapshot("colony_entry");
    let snapshot_text = include_str!("snapshots/wire_snapshots__colony_entry.snap");
    for text in [snapshot_text.to_owned(), snapshot_text.replace('\n', "\r\n")] {
        let value: Value = serde_json::from_str(snapshot_payload(&text).unwrap()).unwrap();
        assert_eq!(value, snapshot);
        assert!(validate("ColonyEntry", &value).is_empty());
    }
    let event = Lifecycle(
        SignedRecord::sign(
            &key,
            3,
            now,
            LifecycleEvent::Colony(ColonyEvent::ColonyCreated {
                colony: "A_BUS".into(),
                name: "studio".into(),
                kind: ColonyKind::Team,
            }),
        )
        .unwrap(),
    );
    let value = serde_json::to_value(&event).unwrap();
    assert!(validate("Lifecycle", &value).is_empty(), "{:?}", validate("Lifecycle", &value));
    let wire = serde_json::to_vec(&value).unwrap();
    assert_eq!(SignedRecord::<LifecycleEvent>::verify_slice(&wire, &[&key.public_key()]).unwrap(), event.0);
    let stream = json!({"event":"change","data":{"scope":"accounts-directory","kind":"lifecycle","key":"event","rev":3,"op":"put","body":value}});
    assert!(validate("Event", &stream).is_empty(), "{:?}", validate("Event", &stream));
    let vectors = include_str!("../../../api/vectors/events.json");
    let lf: Value = serde_json::from_str(vectors).unwrap();
    let crlf = vectors.replace('\n', "\r\n");
    for text in [vectors, crlf.as_str()] {
        let vectors: Value = serde_json::from_str(text).unwrap();
        assert_eq!(vectors, lf);
        let directory = &vectors["directory"];
        let pinned = directory["key"].as_str().unwrap();
        let record = serde_json::to_vec(&directory["record"]).unwrap();
        let event = serde_json::to_vec(&directory["event"]).unwrap();
        assert!(SignedRecord::<ColonyEntry>::verify_slice(&record, &[pinned]).is_ok());
        assert!(SignedRecord::<LifecycleEvent>::verify_slice(&event, &[pinned]).is_ok());
        let mut changed = directory["record"].clone();
        changed["payload"]["name"] = json!("changed");
        assert!(SignedRecord::<ColonyEntry>::verify_slice(&serde_json::to_vec(&changed).unwrap(), &[pinned]).is_err());
        let mut changed = directory["event"].clone();
        changed["payload"]["name"] = json!("changed");
        assert!(
            SignedRecord::<LifecycleEvent>::verify_slice(&serde_json::to_vec(&changed).unwrap(), &[pinned]).is_err()
        );
        assert!(validate("AccountColony", &directory["record"]).is_empty());
        assert!(validate("Lifecycle", &directory["event"]).is_empty());
        let stream = json!({"event":"change","data":{"scope":"accounts-directory","kind":"lifecycle","key":"event","rev":3,"op":"put","body":directory["event"]}});
        assert!(validate("Event", &stream).is_empty());
    }
}

#[test]
fn home_evidence_fences_exclusion_unavailability_and_independent_verification() {
    let (account, home) = signed_home();
    let now = home.observed_at;
    assert_eq!(home.available_count(&account, now), Ok(Some(0)));
    assert!(validate("Home", &serde_json::to_value(&home).unwrap()).is_empty());
    let mut bad = home.clone();
    bad.evidence.key_status = KeyStatus::Unrevoked { key: "Uwrong".into(), revision: 3, epoch: 3 };
    assert!(bad.verify(&account, now).is_err());
    assert!(bad.available_count(&account, now).is_err());
    bad = home.clone();
    bad.evidence.key_status = KeyStatus::Unrevoked {
        key: match &home.basis {
            AssistantBasis::Included { key, .. } => key.clone(),
            _ => unreachable!(),
        },
        revision: 3,
        epoch: 4,
    };
    assert!(bad.verify(&account, now).is_err());
    bad = home.clone();
    bad.authorization_epoch = 4;
    assert!(bad.verify(&account, now).is_err());
    bad = home.clone();
    bad.evidence.key_status = KeyStatus::Revoked {
        key: match &home.basis {
            AssistantBasis::Included { key, .. } => key.clone(),
            _ => unreachable!(),
        },
        revision: 3,
        epoch: 3,
    };
    assert_eq!(bad.verify(&account, now), Ok(AssistantBasis::Excluded));
    assert_eq!(bad.available_count(&account, now), Ok(None));
    bad.basis = AssistantBasis::Excluded;
    bad.count = Some(7);
    assert_eq!(bad.available_count(&account, now), Ok(Some(7)));
    bad = home.clone();
    bad.evidence.grant = Lookup::Absent { key: "alice.assistant".into(), revision: 1 };
    bad.evidence.record = Lookup::NotQueried;
    bad.evidence.key_status = KeyStatus::NotQueried;
    bad.basis = AssistantBasis::Excluded;
    bad.count = None;
    assert_eq!(bad.verify(&account, now), Ok(AssistantBasis::Excluded));
    assert_eq!(bad.available_count(&account, now), Ok(None));
    bad.count = Some(7);
    assert_eq!(bad.available_count(&account, now), Ok(Some(7)));
    for bytes in [b"not JSON".as_slice(), b"{}", br#"{"human":"alice"}"#] {
        bad.evidence.grant =
            Lookup::Present { key: "alice.assistant".into(), revision: 2, value: BASE64URL_NOPAD.encode(bytes) };
        assert_eq!(bad.verify(&account, now), Ok(AssistantBasis::Excluded));
        assert_eq!(bad.available_count(&account, now), Ok(Some(7)));
        bad.evidence.record = Lookup::Absent { key: "asst.assistant".into(), revision: 2 };
        assert!(bad.verify(&account, now).is_err());
        bad.evidence.record = Lookup::NotQueried;
        bad.evidence.key_status = KeyStatus::Unavailable { key: "Uwrong".into() };
        assert!(bad.verify(&account, now).is_err());
        bad.evidence.key_status = KeyStatus::NotQueried;
    }
    bad.evidence.grant = Lookup::Present { key: "alice.assistant".into(), revision: 3, value: "!".into() };
    assert_eq!(bad.verify(&account, now), Err("invalid evidence encoding"));
    bad.evidence.grant =
        Lookup::Present { key: "bob.assistant".into(), revision: 3, value: BASE64URL_NOPAD.encode(b"{}") };
    assert_eq!(bad.verify(&account, now), Err("invalid grant lookup"));
    bad.evidence.grant = Lookup::Unavailable { key: "alice.assistant".into() };
    bad.basis = AssistantBasis::Unavailable;
    assert_eq!(bad.verify(&account, now), Ok(AssistantBasis::Unavailable));
    assert!(validate("Home", &serde_json::to_value(&bad).unwrap()).is_empty());
    for tags in [vec![], vec![ants_proto::AssistantOf::tag(&"bob".parse().unwrap())]] {
        let (divergent_account, mut divergent) = signed_home_with_tags(&tags);
        let included = divergent.basis.clone();
        divergent.basis = AssistantBasis::Excluded;
        divergent.count = Some(7);
        divergent.evidence.key_status = KeyStatus::NotQueried;
        assert_eq!(divergent.verify(&divergent_account, now), Ok(AssistantBasis::Excluded));
        assert_eq!(divergent.available_count(&divergent_account, now), Ok(Some(7)));
        divergent.basis = included;
        assert_eq!(divergent.available_count(&divergent_account, now), Ok(None));
        divergent.basis = AssistantBasis::Unavailable;
        assert_eq!(divergent.available_count(&divergent_account, now), Ok(None));
    }
    let mut changed = home.clone();
    changed.revision += 1;
    assert_eq!(changed.evidence, home.evidence);
    assert_eq!(changed.available_count(&account, now), Ok(Some(0)));
}

#[test]
fn generated_openapi_matches_checked_in_document_and_all_references_resolve() {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../api/openapi.json");
    let document = openapi();
    let mut sorted = document.clone();
    sorted.sort_all_objects();
    assert_eq!(serde_json::to_string(&document).unwrap(), serde_json::to_string(&sorted).unwrap());
    let rendered = format!("{}\n", serde_json::to_string_pretty(&document).unwrap());
    if std::env::var_os("ANTS_WRITE_API").is_some() {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &rendered).unwrap();
    }
    let checked = std::fs::read_to_string(file)
        .expect("run ANTS_WRITE_API=1 cargo test -p ants-proto --test api to generate the document");
    assert_eq!(checked, rendered, "OpenAPI drift: run ANTS_WRITE_API=1 cargo test -p ants-proto --test api");
    assert_eq!(document["info"]["x-ants-protocol"], released_protocol());
    assert!(document["paths"]["/v1/version"]["get"]["responses"].get("426").is_none());
    assert_eq!(document["paths"]["/v1/colonies/{c}/events"]["get"]["x-ants-scopes"]["home:<human>"], json!(["home"]));
    messaging_openapi(&document);
    assert_eq!(document["paths"]["/v1/host/directory/events"]["get"]["security"], json!([{"directory":[]}]));
    let colony = &document["paths"]["/v1/colonies/{c}/events"]["get"];
    assert!(colony["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "c" && v["required"] == true));
    assert!(colony["responses"]["400"]["x-ants-codes"].as_array().unwrap().contains(&json!("invalid_cursor")));
    for status in ["429", "503"] {
        assert!(colony["responses"][status]["headers"].get("Retry-After").is_some());
    }
    let host = &document["paths"]["/v1/host/directory/events"]["get"];
    assert!(!host["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "scope"));
    for route in ["/v1/colonies/{c}/threads/{t}/title", "/v1/colonies/{c}/threads/{t}/summary"] {
        assert!(document["paths"][route]["get"]["responses"]["404"]["headers"]["ETag"].is_object());
        assert!(document["paths"][route]["put"]["responses"]["200"]["headers"]["ETag"].is_object());
    }
    let forge = &document["paths"]["/v1/colonies/{c}/forge/events"]["post"];
    assert!(forge["responses"]["200"]["content"].get("application/json").is_some());
    assert!(forge["responses"]["200"]["content"].get("text/event-stream").is_none());
    assert!(!forge["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "stream"));
    let redemption = &document["paths"]["/v1/colonies/{c}/registrations/{id}/redeem"]["post"];
    assert!(redemption.get("security").is_none());
    let boards = &document["paths"]["/v1/colonies/{c}/boards"]["get"];
    assert!(boards["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "cursor"));
    assert!(boards["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "limit"));
    assert!(document["paths"]["/v1/colonies/{c}/messages/{id}"]["get"]["responses"].get("410").is_some());
    assert!(document["paths"]["/v1/colonies/{c}/attachments"]["post"]["responses"].get("413").is_some());
    assert!(document["paths"]["/v1/colonies/{c}/attachments/{id}"]["get"]["responses"].get("410").is_some());
    assert!(
        document["paths"]["/v1/colonies/{c}/ants/{name}"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
            ["$ref"]
            == "#/components/schemas/ColonyEntry"
    );
    assert!(
        document["components"]["schemas"]["AccountColony"]["properties"]["payload"]["$ref"]
            == "#/components/schemas/AccountColonyEntry"
    );
    for (name, component) in document["components"]["schemas"].as_object().unwrap() {
        assert!(!name.is_empty(), "{component}");
    }
    fn refs(value: &Value, document: &Value) {
        match value {
            Value::Object(map) => {
                for (key, value) in map {
                    if key == "$ref" {
                        let path = value.as_str().unwrap();
                        assert!(document.pointer(path.strip_prefix('#').unwrap()).is_some(), "{path}");
                    }
                    refs(value, document);
                }
            }
            Value::Array(array) => {
                for value in array {
                    refs(value, document);
                }
            }
            _ => {}
        }
    }
    refs(&document, &document);
    let mut unique = BTreeSet::new();
    for route in ROUTES {
        assert!(unique.insert((route.method, route.path)), "{route:?}");
        assert!(document["paths"][route.path][route.method.to_ascii_lowercase()].is_object(), "{route:?}");
        assert!(route.errors.iter().all(|code| ErrorCode::ALL.contains(code)));
        let operation = &document["paths"][route.path][route.method.to_ascii_lowercase()];
        if let Some(params) = operation.get("parameters").and_then(Value::as_array) {
            let mut names = BTreeSet::new();
            for param in params {
                assert!(
                    names.insert((param["in"].as_str().unwrap(), param["name"].as_str().unwrap())),
                    "{route:?}: {param}"
                );
            }
        }
    }
}

fn messaging_openapi(document: &Value) {
    let events = &document["paths"]["/v1/colonies/{c}/events"]["get"];
    assert_eq!(events["x-ants-scopes"]["read-marks:<human>"], json!(["read_marker", "channel_read_markers"]));
    assert_eq!(events["x-ants-scopes"]["reactions"], json!(["reaction"]));
    assert!(!events["x-ants-scope-roles"]["read-marks"].as_array().unwrap().contains(&json!("ant")));
    let channel = &document["paths"]["/v1/colonies/{c}/channel-marks/{human}"];
    assert!(channel["put"]["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "If-Match"));
    assert_eq!(
        channel["get"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ChannelReadMarkers"
    );
    let reactions = &document["paths"]["/v1/colonies/{c}/reactions"]["get"];
    assert!(
        reactions["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| { v["name"] == "message" && v["required"] == true && v["schema"]["maxItems"] == 100 })
    );
    assert!(document["paths"]["/v1/colonies/{c}/threads/{t}/links"]["get"]["responses"].get("200").is_some());
}

#[test]
fn routes_and_policy_match_the_v5_surfaces() {
    for suffix in ["pre-allow", "confirmations"] {
        let path = format!("/v1/colonies/A/humans/alice/assistant/{suffix}");
        assert_eq!(route("GET", &path).unwrap().policy.row, None);
        assert_eq!(route("PUT", &path).unwrap().policy.row, Some(ants_proto::api::RowRule::Human));
    }
    let held = route("GET", "/v1/colonies/A/humans/alice/assistant/held").unwrap();
    assert_eq!(held.policy.row, Some(ants_proto::api::RowRule::Human));
    let alice: ants_proto::UserId = "alice".parse().unwrap();
    let web = ants_proto::Permissions::for_web(&alice);
    assert_eq!(
        route("PUT", "/v1/colonies/A/read-marks/alice").unwrap().allows(Some(Role::Web)),
        web.publishes(&ants_proto::subject::read_marker(&alice))
    );
    assert_eq!(
        route("POST", "/v1/colonies/A/reactions").unwrap().allows(Some(Role::Web)),
        web.publishes(&ants_proto::subject::react(&alice))
    );
    assert_eq!(
        route("POST", "/v1/colonies/A/teams").unwrap().allows(Some(Role::Web)),
        web.publishes(&ants_proto::subject::kv(ants_proto::TEAMS_BUCKET, ants_proto::TEAM_DIRECTORY_KEY))
    );
    assert!(web.publishes(&ants_proto::subject::taskread_web(&alice)));
    assert!(route("GET", "/v1/version").unwrap().allows(None));
    assert!(route("GET", "/v1/colonies/A/events?stream=1").unwrap().allows(Some(Role::Web)));
    assert!(route("GET", "/v1/colonies/A/tasks/t-1").unwrap().allows(Some(Role::Web)));
    assert!(!route("POST", "/v1/colonies/A/tasks/requests").unwrap().allows(Some(Role::Web)));
    assert!(!route("POST", "/v1/colonies/A/reactions").unwrap().allows(Some(Role::Web)));
    assert!(route("POST", "/v1/colonies/A/teams").unwrap().allows(Some(Role::Web)));
    assert!(route("PUT", "/v1/colonies/A/read-marks/alice").unwrap().allows(Some(Role::Web)));
    assert!(!route("PUT", "/v1/colonies/A/read-marks/alice").unwrap().allows(Some(Role::Forge)));
    assert!(route("POST", "/v1/colonies/A/admin-orders").unwrap().allows(Some(Role::Admin)));
    assert!(!route("POST", "/v1/colonies/A/admin-orders").unwrap().allows(Some(Role::Web)));
    assert!(!route("GET", "/v1/host/directory/events").unwrap().allows(Some(Role::Forge)));
    assert!(route("GET", "/v1/host/directory/events").unwrap().allows(Some(Role::DirectoryReader)));
    assert!(!route("GET", "/v1/colonies/A/events").unwrap().allows(Some(Role::DirectoryReader)));
    let stream = route("GET", "/v1/colonies/A/events").unwrap();
    assert!(stream.allows(Some(Role::Forge)));
    assert!(stream.allows_scope(Some(Role::Forge), "revocations"));
    assert!(!stream.allows_scope(Some(Role::Forge), "messages"));
    assert!(!stream.allows_scope(Some(Role::Human), "revocations"));
    assert!(stream.allows_scope(Some(Role::Server), "revocations"));
    assert!(stream.allows_scope(Some(Role::Web), "home:alice"));
    assert!(!stream.allows_scope(Some(Role::Web), "home:"));
    assert!(route("POST", "/v1/colonies/A/registrations").unwrap().allows(None));
    assert!(route("POST", "/v1/colonies/A/registrations/1/redeem").unwrap().allows(None));
    assert_eq!(
        route("GET", "/v1/colonies/{c}/home/{human}").unwrap().path(&[("c", "A"), ("human", "alice")]),
        "/v1/colonies/A/home/alice"
    );
}

#[test]
fn messaging_metadata_channels_notifications_and_search_have_explicit_policies() {
    let routes = |method, path| route(method, path).unwrap();
    assert_eq!(routes("GET", "/v1/colonies/A/messages/search").path, "/v1/colonies/{c}/messages/search");
    assert_eq!(routes("GET", "/v1/colonies/A/threads/search").path, "/v1/colonies/{c}/threads/{t}");
    assert_eq!(routes("GET", "/v1/colonies/A/threads/search").answer, "ThreadMetadata");
    assert_eq!(routes("GET", "/v1/colonies/A/threads/search/title").answer, "ThreadTitle");
    assert_eq!(routes("GET", "/v1/colonies/A/threads/t1").path, "/v1/colonies/{c}/threads/{t}");
    assert!(routes("GET", "/v1/colonies/A/threads/t1/title").allows(Some(Role::Ant)));
    assert!(!routes("PUT", "/v1/colonies/A/threads/t1/title").allows(Some(Role::Ant)));
    assert!(routes("PUT", "/v1/colonies/A/threads/t1/title").allows(Some(Role::AssistantOf)));
    assert!(!routes("GET", "/v1/colonies/A/threads/t1/summary").allows(Some(Role::Ant)));
    assert!(routes("GET", "/v1/colonies/A/threads/t1/summary").allows(Some(Role::Web)));
    assert!(!routes("PUT", "/v1/colonies/A/threads/t1/summary").allows(Some(Role::Web)));
    assert!(routes("GET", "/v1/colonies/A/channels").allows(Some(Role::Ant)));
    for method in ["POST", "PUT", "DELETE"] {
        let path = if method == "POST" { "/v1/colonies/A/channels" } else { "/v1/colonies/A/channels/ops" };
        let operation = routes(method, path);
        assert_eq!(operation.policy.row, None);
        assert_eq!(operation.policy.capability, None);
        assert_eq!(operation.scopes, ["channels"]);
        for role in Role::ALL {
            assert_eq!(
                operation.allows(Some(role)),
                matches!(role, Role::Human | Role::Admin | Role::Server),
                "{method}: {role:?}"
            );
        }
    }
    assert!(routes("POST", "/v1/colonies/A/channels/ops/admin").allows(Some(Role::Ant)));
    assert!(routes("POST", "/v1/colonies/A/channels/ops/admin").allows(Some(Role::AssistantOf)));
    assert!(routes("GET", "/v1/colonies/A/notifications/alice").allows(Some(Role::Web)));
    assert!(!routes("PUT", "/v1/colonies/A/notifications/alice").allows(Some(Role::Web)));
    assert!(!routes("PUT", "/v1/colonies/A/notifications/alice").allows(Some(Role::AssistantOf)));
    assert!(routes("GET", "/v1/colonies/A/messages/search").errors.contains(&ErrorCode::InvalidCursor));
    assert!(routes("GET", "/v1/colonies/A/threads").errors.contains(&ErrorCode::InvalidCursor));
    assert!(routes("GET", "/v1/colonies/A/notifications/alice").errors.contains(&ErrorCode::NotYours));
    let document = openapi();
    let params = document["paths"]["/v1/colonies/{c}/messages"]["get"]["parameters"].as_array().unwrap();
    assert!(!params.iter().any(|param| param["name"] == "from"));
    let params = document["paths"]["/v1/colonies/{c}/messages/search"]["get"]["parameters"].as_array().unwrap();
    for name in ["from", "to", "channel", "type", "grep", "since", "until"] {
        assert!(params.iter().any(|param| param["name"] == name), "{name}");
    }
    assert!(!params.iter().any(|param| param["name"] == "kind" || param["name"] == "kinds"));
    assert!(document["paths"]["/v1/colonies/{c}/threads/{t}"]["get"]["responses"]["200"].get("headers").is_none());
    assert!(document["paths"]["/v1/colonies/{c}/threads/{t}/title"]["delete"]["responses"].get("204").is_some());
    let channel_create = &document["paths"]["/v1/colonies/{c}/channels"]["post"];
    let schema = &channel_create["requestBody"]["content"]["application/json"]["schema"]["allOf"];
    assert_eq!(schema[0]["$ref"], "#/components/schemas/ChannelWrite");
    assert_eq!(schema[1]["required"], json!(["channel"]));
    assert_eq!(schema[1]["properties"]["channel"]["$ref"], "#/components/schemas/ChannelId");
    let channel = &document["paths"]["/v1/colonies/{c}/channels/{name}"];
    assert_eq!(
        channel["put"]["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/ChannelWrite"
    );
    assert!(channel["put"]["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "If-Match"));
    assert!(channel["delete"]["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "If-Match"));
    assert!(channel["delete"]["responses"].get("204").is_some());
    assert!(channel["delete"]["responses"].get("200").is_none());
    assert!(channel["put"]["responses"]["200"]["headers"].get("ETag").is_some());
    assert!(validate("ChannelWrite", &json!({"channel":"ops","members":[],"owner":null})).is_empty());
    assert!(validate("ChannelWrite", &json!({"channel":"ops","members":null})).is_empty());
    assert!(validate("ChannelWrite", &json!({"channel":"ops","description":null})).is_empty());
    assert!(!validate("ChannelWrite", &json!({"channel":"ops","description":5})).is_empty());
}

#[test]
fn admin_order_outcome_reads_allow_humans_without_changing_writes() {
    let get = route("GET", "/v1/colonies/A/admin-orders/id").unwrap();
    let post = route("POST", "/v1/colonies/A/admin-orders").unwrap();
    assert_eq!(get.policy.roles, &[Role::Human, Role::Admin, Role::Server]);
    assert_eq!(get.policy.row, None);
    assert_eq!(get.policy.capability, None);
    assert_eq!(post.policy.roles, &[Role::Admin, Role::Server]);
    assert_eq!(post.policy.row, Some(RowRule::SelfOnly));
    assert_eq!(post.policy.capability, Some(Capability::Admin));
    for role in Role::ALL {
        assert_eq!(get.allows(Some(role)), matches!(role, Role::Human | Role::Admin | Role::Server));
        assert_eq!(post.allows(Some(role)), matches!(role, Role::Admin | Role::Server));
    }
    let document = openapi();
    assert_eq!(
        document["paths"]["/v1/colonies/{c}/admin-orders/{id}"]["get"]["x-ants-policy"],
        json!({"auth":"device","roles":["human","admin","server"],"row":null,"capability":null})
    );
    assert_eq!(
        document["paths"]["/v1/colonies/{c}/admin-orders"]["post"]["x-ants-policy"],
        json!({"auth":"device","roles":["admin","server"],"row":"self_only","capability":"admin"})
    );
}

#[test]
fn cursor_vectors_and_binding_fences() {
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/cursors.json")).unwrap();
    let codec = CursorCodec::new(&[key(), b"11111111111111111111111111111111"]).unwrap();
    let cursor = Cursor {
        v: 1,
        epoch: 2,
        colony: "A".into(),
        scopes: [("messages".into(), source("js")), ("home:alice".into(), source("sql"))].into(),
        server: "S".into(),
        principal: principal(),
    };
    let token = codec.colony(&cursor).unwrap();
    assert_eq!(token, vectors["colony"]);
    assert_eq!(codec.decode_colony(&token, "S", "A", &principal()).unwrap(), cursor);
    assert!(codec.decode_colony(&token, "S", "B", &principal()).is_err());
    assert!(codec.decode_colony(&token, "T", "A", &principal()).is_err());
    assert!(
        codec
            .decode_colony(&token, "S", "A", &CursorPrincipal { device: Some("dev-2".into()), ..principal() })
            .is_err()
    );
    assert!(codec.decode_colony(&format!("{token}="), "S", "A", &principal()).is_err());
    let mut bytes = data_encoding::BASE64URL_NOPAD.decode(token.as_bytes()).unwrap();
    bytes[0] ^= 1;
    assert!(codec.decode_colony(&data_encoding::BASE64URL_NOPAD.encode(&bytes), "S", "A", &principal()).is_err());
    let host = HostCursor {
        v: 1,
        host: "H".into(),
        epoch: 3,
        reader: "R".into(),
        scopes: [("accounts-directory".into(), source("host"))].into(),
        server: "S".into(),
        service: "F".into(),
        namespace: "host".into(),
    };
    let token = codec.host(&host).unwrap();
    assert_eq!(token, vectors["host"]);
    assert_eq!(codec.decode_host(&token, "S", "H", "F", "R").unwrap(), host);
    assert!(codec.decode_host(&token, "S", "H", "G", "R").is_err());
    assert!(codec.decode_host(&token, "S", "H", "F", "Q").is_err());
    assert!(codec.decode_colony(&token, "S", "H", &principal()).is_err());
    assert!(CursorCodec::new(&[]).is_err());
    assert!(CursorCodec::new(&[b"short"]).is_err());
    let old = CursorCodec::new(&[b"11111111111111111111111111111111"]).unwrap();
    let old_token = old.colony(&cursor).unwrap();
    assert_eq!(codec.decode_colony(&old_token, "S", "A", &principal()).unwrap(), cursor);
}

#[test]
fn signing_vectors_are_canonical_and_ordered() {
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/signing.json")).unwrap();
    for vector in vectors.as_array().unwrap() {
        let path = vector["path"].as_str().unwrap();
        assert!(canonical_path(path), "{path}");
        assert_eq!(
            data_encoding::HEXLOWER.encode(&signing_bytes(
                vector["method"].as_str().unwrap(),
                path,
                vector["body"].as_str().unwrap().as_bytes(),
                vector["timestamp"].as_str().unwrap(),
                vector["nonce"].as_str().unwrap()
            )),
            vector["signed_hex"]
        );
    }
    assert_eq!(encode_query("task:a-1"), "task%3Aa-1");
    assert!(!canonical_path("/v1/events?scope=task:a-1"));
    assert!(!canonical_path("/v1/events?scope=task%3aa-1"));
    assert!(canonical_path("/v1/colonies/A/forge/state/key%3Avalue"));
    assert!(!canonical_path("/v1/events?scope=%FF"));
    assert!(!canonical_path("/v1/events?scope=task%3Aa-1&scope"));
}

#[test]
fn event_errors_and_home_vectors_keep_their_wire_shape() {
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
    for vector in vectors["events"].as_array().unwrap() {
        let event: Event = serde_json::from_value(vector["data"].clone()).unwrap();
        assert_eq!(event.name(), vector["name"]);
        assert_eq!(event.carries_id(), vector["id"]);
        assert_eq!(serde_json::to_value(&event).unwrap(), vector["data"]);
        let frame = event.frame(Some("opaque")).unwrap();
        assert!(frame.starts_with(&format!("event: {}\ndata: ", event.name())));
        assert_eq!(frame.contains("id: opaque\n"), event.carries_id());
    }
    for (code, status) in vectors["errors"].as_object().unwrap() {
        let parsed: ErrorCode = serde_json::from_value(json!(code)).unwrap();
        assert_eq!(parsed.name(), code);
        assert_eq!(u64::from(parsed.status()), status.as_u64().unwrap());
        let problem = Problem::new(parsed);
        assert_eq!(problem.status, parsed.status());
        assert_eq!(serde_json::to_value(problem).unwrap()["code"], *code);
    }
    assert!(Scope::new("home:alice").unwrap().home_human() == Some("alice"));
    assert!(Scope::new("status").unwrap().ephemeral());
    assert!(Scope::new("reactions").unwrap().ephemeral());
    assert!(!Scope::new("read-marks:alice").unwrap().ephemeral());
    assert!(Scope::new("read-marks:").is_err());
    assert!(Scope::new("home:").is_err());
    assert!(scopes(&["messages"; MAX_SCOPES + 1]).is_err());
    assert!(serde_json::from_value::<Scope>(json!("invalid")).is_err());
    assert_eq!(Problem::version(0, 2, 1).fix.as_deref(), Some("ants update (or reload the page)"));
    assert_eq!(Problem::version(3, 2, 1).fix.as_deref(), Some("ants-server update (hub first)"));
    let home: Home = serde_json::from_value(vectors["home"].clone()).unwrap();
    assert_eq!(serde_json::to_value(&home).unwrap(), vectors["home"]);
    assert_eq!(home.available_count(vectors["home_account"].as_str().unwrap(), home.observed_at), Ok(Some(0)));
    for case in vectors["home_cases"].as_array().unwrap() {
        let mut value = serde_json::to_value(&home).unwrap();
        if case["basis"] == "excluded" {
            value["basis"] = json!({"kind":"excluded"});
        }
        if case["basis"] == "unavailable" {
            value["basis"] = json!({"kind":"unavailable"});
        }
        if case.get("count").is_some() {
            value["count"] = case["count"].clone();
        }
        if value["count"].is_null() {
            value.as_object_mut().unwrap().remove("count");
        }
        for field in ["grant", "record", "key_status"] {
            if case.get(field).is_some() {
                value["evidence"][field] = case[field].clone();
            }
        }
        if let Some(revision) = case.get("revision") {
            value["revision"] = revision.clone();
        }
        assert!(validate("Home", &value).is_empty(), "{case}: {:?}", validate("Home", &value));
        let changed: Home = serde_json::from_value(value).unwrap();
        if case.get("valid") == Some(&json!(false)) {
            assert!(changed.verify(vectors["home_account"].as_str().unwrap(), home.observed_at).is_err());
            assert!(changed.available_count(vectors["home_account"].as_str().unwrap(), home.observed_at).is_err());
        } else if case["name"] == "zero" || case["name"] == "reconnect" || case["name"] == "evidence_only_revision" {
            assert_eq!(
                changed.available_count(vectors["home_account"].as_str().unwrap(), home.observed_at),
                Ok(Some(0))
            );
        } else if case["name"] == "early_exclusion" || case["name"] == "revoked" {
            assert_eq!(
                changed.verify(vectors["home_account"].as_str().unwrap(), home.observed_at),
                Ok(AssistantBasis::Excluded)
            );
            assert_eq!(
                changed.available_count(vectors["home_account"].as_str().unwrap(), home.observed_at),
                Ok(Some(7))
            );
        } else if case["name"] == "unavailable" {
            assert_eq!(
                changed.verify(vectors["home_account"].as_str().unwrap(), home.observed_at),
                Ok(AssistantBasis::Unavailable)
            );
        } else if case["name"] == "late_response" {
            assert!(changed.revision < home.revision);
        }
    }
    assert_eq!(
        Home { basis: AssistantBasis::Unavailable, ..home }
            .available_count(vectors["home_account"].as_str().unwrap(), home.observed_at),
        Ok(None)
    );
    let refusal = Refusal::Task { reason: ants_proto::TaskRefusal::NoLog };
    let value = serde_json::to_value(&refusal).unwrap();
    assert_eq!(value["reason"]["refusal"], "no_log");
    assert_eq!(serde_json::from_value::<Refusal>(value).unwrap(), refusal);
}

#[test]
fn stream_policy_and_operation_contracts_are_explicit() {
    let doc = openapi();
    let colony = &doc["paths"]["/v1/colonies/{c}/events"]["get"];
    let host = &doc["paths"]["/v1/host/directory/events"]["get"];
    let forge = &doc["paths"]["/v1/colonies/{c}/forge/events"]["post"];
    for op in [colony, host] {
        assert!(op["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "stream"));
        assert!(op["responses"]["400"]["x-ants-codes"].as_array().unwrap().contains(&json!("invalid_cursor")));
    }
    assert!(colony["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "c" && v["required"] == true));
    assert!(host["parameters"].as_array().unwrap().iter().all(|v| v["name"] != "scope" && v["name"] != "c"));
    assert!(forge["responses"]["200"]["content"].get("application/json").is_some());
    assert!(forge["responses"]["200"]["content"].get("text/event-stream").is_none());
    assert!(forge.get("parameters").is_none_or(|v| v.as_array().unwrap().iter().all(|v| v["name"] != "stream")));
    assert!(forge["responses"]["429"]["headers"].get("Retry-After").is_some());
    assert!(forge["responses"]["503"]["headers"].get("Retry-After").is_some());
    for (name, component) in [
        ("TaskRequest", "TaskRequest"),
        ("TaskDraft", "TaskDraft"),
        ("TaskChange", "TaskChange"),
        ("Attachment", "Attachment"),
    ] {
        assert!(
            doc["components"]["schemas"][component].get("properties").is_some()
                || doc["components"]["schemas"][component].get("oneOf").is_some(),
            "{name}"
        );
    }
    let task = &doc["components"]["schemas"]["TaskRequest"];
    assert!(task["required"].as_array().unwrap().contains(&json!("id")));
    assert!(task["required"].as_array().unwrap().contains(&json!("by")));
    assert!(task["required"].as_array().unwrap().contains(&json!("op")));
    assert!(task["properties"].get("last").is_some());
    assert!(doc["components"]["schemas"]["TaskOp"].get("oneOf").is_some());
    assert!(doc["components"]["schemas"]["Attachment"]["required"].as_array().unwrap().contains(&json!("sha256")));
    assert!(doc["components"]["schemas"]["Envelope"]["required"].as_array().unwrap().contains(&json!("sent_at")));
    assert!(doc["components"]["schemas"]["ForgeEvent"]["properties"].get("source").is_some());
    assert!(doc["components"]["schemas"]["ForgeChange"].get("oneOf").is_some());
    let web = &doc["paths"]["/v1/colonies/{c}/registrations"]["post"];
    assert_eq!(
        web["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/RegistrationRequest"
    );
    let redeem = &doc["paths"]["/v1/colonies/{c}/registrations/{id}/redeem"]["post"];
    assert!(redeem.get("security").is_none());
    assert!(!redeem["parameters"].as_array().unwrap().iter().any(|v| v["name"] == "Idempotency-Key"));
    for route in [web, &doc["paths"]["/v1/colonies/{c}/registrations/{id}/decision"]["post"]] {
        assert!(
            route["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["name"] == "Idempotency-Key" && v["required"] == true)
        );
    }
    assert_eq!(
        redeem["requestBody"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/WebRedemption"
    );
    assert_eq!(
        redeem["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/WebCredentials"
    );
    let registration = &doc["components"]["schemas"]["RegistrationRequest"];
    assert!(registration["properties"].get("reply_xkey").is_none());
    let web_redemption = &doc["components"]["schemas"]["WebRedemption"];
    assert!(web_redemption["required"].as_array().unwrap().contains(&json!("signature")));
    assert!(web_redemption["required"].as_array().unwrap().contains(&json!("challenge")));
    assert!(doc["components"]["schemas"]["Change"]["properties"]["body"].get("oneOf").is_none());
    assert!(doc["components"]["schemas"]["Entity"]["properties"]["body"].get("oneOf").is_none());
}

fn assistant_policy_matches_v5(
    alice: &ants_proto::UserId,
    human: &ants_proto::Permissions,
    ant: &ants_proto::Permissions,
    web: &ants_proto::Permissions,
) {
    let assistant = ants_proto::Permissions::for_assistant(&"dev-a".parse().unwrap(), alice);
    for (suffix, key) in [
        ("", ants_proto::assistant_grant_key(alice)),
        ("/pre-allow", ants_proto::pre_allow_key(alice)),
        ("/confirmations", ants_proto::confirmations_key(alice)),
    ] {
        let path = format!("/v1/colonies/A/humans/alice/assistant{suffix}");
        let read = route("GET", &path).unwrap();
        let write = route("PUT", &path).unwrap();
        let key = ants_proto::subject::kv_get(ants_proto::HUMANS_BUCKET, &key);
        for (role, permissions) in
            [(Role::Human, human), (Role::Ant, ant), (Role::AssistantOf, &assistant), (Role::Web, web)]
        {
            assert_eq!(read.allows(Some(role)), permissions.publishes(&key), "{path}: {role:?}");
            assert_eq!(write.allows(Some(role)), role == Role::Human, "{path}: {role:?}");
        }
    }
    let held = route("GET", "/v1/colonies/A/humans/alice/assistant/held").unwrap();
    for (role, permissions) in
        [(Role::Human, human), (Role::Ant, ant), (Role::AssistantOf, &assistant), (Role::Web, web)]
    {
        let machines = format!("$JS.API.DIRECT.GET.{}", ants_proto::subject::kv_stream(ants_proto::MACHINES_BUCKET));
        let inbox = format!("$JS.API.DIRECT.GET.{}", ants_proto::STREAM);
        assert_eq!(
            held.allows(Some(role)),
            permissions.publishes(&machines) && permissions.publishes(&inbox),
            "{role:?}"
        );
    }
    for path in ["/v1/colonies/A/spend", "/v1/colonies/A/spend/dev-a"] {
        let spend = route("GET", path).unwrap();
        for (role, permissions) in
            [(Role::Human, human), (Role::Ant, ant), (Role::AssistantOf, &assistant), (Role::Web, web)]
        {
            let thread = ants_proto::subject::kv_get(ants_proto::SESSIONS_BUCKET, "*.*.spend");
            let day = ants_proto::subject::kv_get(ants_proto::SESSIONS_BUCKET, "*.day.*");
            let listing =
                format!("$JS.API.STREAM.INFO.{}", ants_proto::subject::kv_stream(ants_proto::SESSIONS_BUCKET));
            assert_eq!(
                spend.allows(Some(role)),
                permissions.publishes(&thread) && permissions.publishes(&day) && permissions.publishes(&listing),
                "{role:?}"
            );
        }
    }
}

#[test]
fn policy_matches_independent_v5_rights_and_scope_restrictions() {
    let alice: ants_proto::UserId = "alice".parse().unwrap();
    let web = ants_proto::Permissions::for_web(&alice);
    let human = ants_proto::Permissions::for_user(&alice, ants_proto::Role::Human);
    let ant = ants_proto::Permissions::for_user(&alice, ants_proto::Role::Ant);
    let forge = ants_proto::Permissions::for_forge();
    assistant_policy_matches_v5(&alice, &human, &ant, &web);
    for (method, path, subject) in [
        ("PUT", "/v1/colonies/A/read-marks/alice", ants_proto::subject::read_marker(&alice)),
        ("POST", "/v1/colonies/A/reactions", ants_proto::subject::react(&alice)),
        (
            "POST",
            "/v1/colonies/A/teams",
            ants_proto::subject::kv(ants_proto::TEAMS_BUCKET, ants_proto::TEAM_DIRECTORY_KEY),
        ),
        ("PUT", "/v1/colonies/A/trails/example", ants_proto::subject::kv(ants_proto::TRAILS_BUCKET, "example")),
        ("GET", "/v1/colonies/A/tasks/t-1", "$JS.API.DIRECT.GET.KV_ants_tasks".into()),
        (
            "GET",
            "/v1/colonies/A/home/alice",
            ants_proto::subject::kv_get(ants_proto::THREADS_BUCKET, ants_proto::reminders_key(&alice)),
        ),
    ] {
        let route = route(method, path).unwrap();
        for (role, permissions) in [(Role::Web, &web), (Role::Human, &human), (Role::Ant, &ant), (Role::Forge, &forge)]
        {
            if role == Role::Ant && path.ends_with("alice") && path.contains("home") {
                continue;
            }

            let allowed = if role == Role::Ant && path.ends_with("example") {
                permissions.publishes(&ants_proto::subject::save_trail(&alice))
            } else if role == Role::Ant && path.ends_with("teams") {
                permissions.publishes(&ants_proto::subject::teamadm(&alice))
            } else if role == Role::Human && path.ends_with("reactions") {
                permissions.publishes(&ants_proto::subject::kv(ants_proto::REACTIONS_BUCKET, "alice.>"))
            } else {
                permissions.publishes(&subject)
            };
            if role == Role::Forge && path.contains("read-marks") {
                continue;
            }
            if role == Role::Forge && path.contains("home") {
                continue;
            }
            assert_eq!(route.allows(Some(role)), allowed, "{method} {path}: {role:?}");
        }
    }
    assert!(!route("GET", "/v1/colonies/A/events").unwrap().allows(Some(Role::DirectoryReader)));
    let events = route("GET", "/v1/colonies/A/events").unwrap();
    assert!(events.allows(Some(Role::Forge)));
    assert!(events.allows_scope(Role::Forge, "revocations"));
    assert!(events.allows_scope(Role::Server, "revocations"));
    assert!(!events.allows_scope(Role::Signer, "revocations"));
    assert!(!events.allows_scope(Role::Web, "presence"));
    assert!(events.allows_scope(Role::Web, "thread-states:alice"));
    assert!(!events.allows_scope(Role::Web, "accounts-directory"));
    assert!(events.allows_scope_for(Role::Web, "home:alice", "alice", None));
    assert!(!events.allows_scope_for(Role::Web, "home:bob", "alice", None));
    for role in Role::ALL {
        assert_eq!(events.allows_scope(role, "revocations"), matches!(role, Role::Forge | Role::Server), "{role:?}");
    }
    assert!(route("GET", "/v1/colonies/A/registrations").unwrap().allows(Some(Role::Web)));
    assert!(route("POST", "/v1/colonies/A/registrations/reg/decision").unwrap().allows(Some(Role::Web)));
}

#[test]
fn sse_requires_cursors_and_home_evidence_never_implies_zero() {
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
    let mut home: Home = serde_json::from_value(vectors["home"].clone()).unwrap();
    let account = vectors["home_account"].as_str().unwrap();
    let now = home.observed_at;
    for event in &vectors["events"].as_array().unwrap()[..4] {
        let event: Event = serde_json::from_value(event["data"].clone()).unwrap();
        if event.carries_id() {
            assert!(event.frame(None).is_err());
        } else {
            assert!(event.frame(None).is_ok());
        }
    }
    assert_eq!(home.available_count(account, now), Ok(Some(0)));
    let key = match &home.basis {
        AssistantBasis::Included { key, .. } => key.clone(),
        _ => unreachable!(),
    };
    home.evidence.key_status = KeyStatus::Revoked { key: key.clone(), revision: 3, epoch: 3 };
    assert_eq!(home.available_count(account, now), Ok(None));
    home.evidence.key_status = KeyStatus::Unavailable { key: key.clone() };
    assert_eq!(home.available_count(account, now), Ok(None));
    home.evidence.key_status = KeyStatus::Unrevoked { key: "UOTHER".into(), revision: 3, epoch: 3 };
    assert!(home.available_count(account, now).is_err());
    home.evidence.key_status = KeyStatus::Unrevoked { key: key.clone(), revision: 3, epoch: 4 };
    assert!(home.available_count(account, now).is_err());
    home.evidence.key_status = KeyStatus::Unrevoked { key, revision: 4, epoch: 3 };
    assert_eq!(home.available_count(account, now), Ok(Some(0)));
    home.evidence.grant = Lookup::Absent { key: "alice.assistant".into(), revision: 1 };
    assert!(home.available_count(account, now).is_err());
    home.evidence.record = Lookup::NotQueried;
    home.evidence.key_status = KeyStatus::NotQueried;
    let home = Home { basis: AssistantBasis::Excluded, count: Some(0), ..home };
    assert_eq!(home.available_count(account, now), Ok(Some(0)));
    assert_eq!(
        Home { basis: AssistantBasis::Unavailable, count: Some(0), ..home }.available_count(account, now),
        Ok(None)
    );
}

#[test]
fn sse_transcripts_and_web_registration_proofs_replay() {
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
    let transcript = vectors["transcripts"].as_array().unwrap();
    assert!(transcript.iter().any(|v| v["name"] == "reconnect"));
    assert!(transcript.iter().any(|v| v["name"] == "resync"));
    assert!(transcript.iter().any(|v| v["name"] == "revocation"));
    for transcript in transcript {
        for frame in transcript["frames"].as_array().unwrap() {
            let event: Event = serde_json::from_value(frame["data"].clone()).unwrap();
            assert_eq!(event.name(), frame["name"]);
            assert_eq!(event.frame(frame["id"].as_str()).is_ok(), !event.carries_id() || frame["id"].is_string());
        }
    }
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-20T15:32:13Z").unwrap().to_utc();
    assert_eq!(
        registration_signing_bytes("A", "reg", "alice", "UKEY", "challenge", now).unwrap(),
        b"ants-web-registration-v1\nA\nreg\nalice\nweb\nUKEY\nchallenge\n1797780733"
    );
    assert!(registration_signing_bytes("A\nB", "reg", "alice", "UKEY", "challenge", now).is_none());
    assert!(RegistrationDecision::allows(true, false));
    assert!(!RegistrationDecision::allows(true, true));
    assert!(RegistrationDecision::allows(false, true));
    let web = json!({"name":"alice","public_key":"UKEY","web":true});
    assert!(matches!(serde_json::from_value::<RegistrationRequest>(web).unwrap(), RegistrationRequest::Web(_)));
    let mut native =
        serde_json::to_value(ants_proto::LoginRequest::new("alice".parse().unwrap(), "UKEY", "XKEY")).unwrap();
    native["web"] = json!(true);
    assert!(!validate("RegistrationRequest", &native).is_empty());
    assert!(serde_json::from_value::<RegistrationRequest>(native).is_err());
    assert!(
        serde_json::from_value::<WebRegistration>(
            json!({"name":"alice","public_key":"UKEY","web":true,"reply_xkey":"XKEY"})
        )
        .is_err()
    );
    assert!(
        serde_json::from_value::<WebRegistration>(json!({"name":"alice","public_key":"UKEY","web":false})).is_err()
    );
    assert!(matches!(
        serde_json::from_value::<RegistrationPoll>(json!({"id":"reg","state":"pending"})).unwrap().state,
        RegistrationState::Pending
    ));
    let proof: Value = serde_json::from_str(include_str!("../../../api/vectors/registration.json")).unwrap();
    let now = chrono::DateTime::parse_from_rfc3339(proof["expiry"].as_str().unwrap()).unwrap().to_utc();
    let signed = registration_signing_bytes(
        proof["colony"].as_str().unwrap(),
        proof["registration"].as_str().unwrap(),
        proof["human"].as_str().unwrap(),
        proof["key"].as_str().unwrap(),
        proof["challenge"].as_str().unwrap(),
        now,
    )
    .unwrap();
    assert_eq!(signed, proof["signed"].as_str().unwrap().as_bytes());
    let key = nkeys::KeyPair::from_public_key(proof["key"].as_str().unwrap()).unwrap();
    let signature = data_encoding::BASE64URL_NOPAD.decode(proof["signature"].as_str().unwrap().as_bytes()).unwrap();
    assert!(key.verify(&signed, &signature).is_ok());
    assert!(key.verify(b"another proof", &signature).is_err());
}

#[test]
fn registration_receipts_polling_and_decisions_are_usable_from_openapi() {
    let document = openapi();
    let operation = |method: &str, path: &str| &document["paths"][path][method];
    let schema = |operation: &Value, response: bool| {
        let location = if response {
            &operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
        } else {
            &operation["requestBody"]["content"]["application/json"]["schema"]["$ref"]
        };
        location.as_str().unwrap().rsplit('/').next().unwrap().to_owned()
    };
    let check = |schema: &str, value: &Value| {
        assert!(validate(schema, value).is_empty(), "{schema}: {value}: {:?}", validate(schema, value));
    };
    let reject = |schema: &str, value: &Value| {
        assert!(!validate(schema, value).is_empty(), "{schema}: {value}");
    };
    let create = operation("post", "/v1/colonies/{c}/registrations");
    let poll = operation("get", "/v1/colonies/{c}/registrations/{id}");
    let list = operation("get", "/v1/colonies/{c}/registrations");
    let decide = operation("post", "/v1/colonies/{c}/registrations/{id}/decision");
    assert!(create["responses"]["200"]["headers"].get("Location").is_some());
    assert_eq!(schema(create, true), "RegistrationCreated");
    assert_eq!(schema(poll, true), "RegistrationPoll");
    assert!(
        poll["parameters"].as_array().unwrap().iter().any(|param| param["name"] == "id" && param["required"] == true)
    );
    assert!(
        decide["parameters"].as_array().unwrap().iter().any(|param| param["name"] == "id" && param["required"] == true)
    );
    assert!(
        list["parameters"]
            .as_array()
            .unwrap()
            .iter()
            .any(|param| param["name"] == "state" && param["schema"]["enum"] == json!(["pending"]))
    );
    let proof: Value = serde_json::from_str(include_str!("../../../api/vectors/registration.json")).unwrap();
    let id = proof["registration"].as_str().unwrap();
    for request in [
        json!({"name":"alice","public_key":proof["key"],"web":true}),
        serde_json::to_value(ants_proto::LoginRequest::new(
            "alice".parse().unwrap(),
            proof["key"].as_str().unwrap(),
            "XKEY",
        ))
        .unwrap(),
    ] {
        check(&schema(create, false), &request);
        let receipt = json!({"id":id,"state":"pending"});
        check(&schema(create, true), &receipt);
        let receipt: RegistrationCreated = serde_json::from_value(receipt).unwrap();
        assert_eq!(receipt.state, RegistrationPendingState::Pending);
        let status = json!({"id":receipt.id,"state":"pending"});
        let receipt: RegistrationPoll = serde_json::from_value(status).unwrap();
        assert_eq!(receipt.state, RegistrationState::Pending);
        let status = serde_json::to_value(&receipt).unwrap();
        check(&schema(poll, true), &status);
        assert_eq!(
            route("GET", "/v1/colonies/A/registrations/reg").unwrap().path(&[("c", "A"), ("id", &receipt.id)]),
            "/v1/colonies/A/registrations/reg"
        );
        reject(&schema(poll, true), &json!({"state":"pending"}));
    }
    for (privilege, grant) in [("device", "device"), ("web", "web"), ("admin", "admin")] {
        let summary = json!({"id":id,"colony":"A","name":"alice","public_key":proof["key"],"privilege":privilege});
        let page = json!({"items":[summary]});
        check(&schema(list, true), &page);
        let page: Page<RegistrationPending> = serde_json::from_value(page).unwrap();
        let listed = &page.items[0];
        assert_eq!(listed.id, id);
        assert_eq!(listed.colony, "A");
        assert_eq!(listed.public_key, proof["key"]);
        let mut decision = if grant == "admin" {
            json!({"id":listed.id,"decision":"request_admin","grant":"admin"})
        } else {
            json!({"id":listed.id,"decision":"approve","grant":grant})
        };
        check(&schema(decide, false), &decision);
        let parsed: RegistrationDecision = serde_json::from_value(decision.clone()).unwrap();
        assert_eq!(parsed.id, listed.id);
        let accepted = json!({"id":listed.id,"state":"accepted"});
        check(&schema(decide, true), &accepted);
        if grant == "admin" {
            let challenge = json!({"colony":"A","human":"alice","device":"dev-1","id":listed.id,"name":"alice","public_key":proof["key"],"grant":"admin","challenge":"fresh","expires_at":proof["expiry"]});
            let reply = json!({"state":"challenge","challenge":challenge});
            check(&schema(decide, true), &reply);
            let reply: RegistrationDecisionReply = serde_json::from_value(reply).unwrap();
            let RegistrationDecisionReply::Challenge { challenge } = reply else { panic!("not a challenge") };
            decision = json!({"id":challenge.id,"decision":"confirm_admin","grant":challenge.grant,"challenge":challenge.challenge,"proof":{"fresh":true}});
            check(&schema(decide, false), &decision);
            let mut missing = decision;
            missing.as_object_mut().unwrap().remove("proof");
            reject(&schema(decide, false), &missing);
        } else {
            let mut wrong = decision;
            wrong["grant"] = json!("admin");
            reject(&schema(decide, false), &wrong);
        }
    }
    registration_polling_and_redemption_share_the_receipt(&document, &proof, id);
}

#[test]
fn registration_routes_document_the_statuses_returned_by_the_signer() {
    let document = openapi();
    let root = "/v1/colonies/{c}/registrations";
    let paths =
        [root.to_owned(), format!("{root}/{{id}}"), format!("{root}/{{id}}/decision"), format!("{root}/{{id}}/redeem")];
    let responses = |path: &str, method: &str| &document["paths"][path][method]["responses"];
    let codes = |response: &Value| {
        response["x-ants-codes"]
            .as_array()
            .cloned()
            .unwrap_or_else(|| response.get("x-ants-code").into_iter().cloned().collect())
    };
    let create = responses(&paths[0], "post");
    assert_eq!(
        create["201"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/RegistrationCreated"
    );
    assert_eq!(create["201"]["headers"]["Location"], create["200"]["headers"]["Location"]);
    assert_eq!(
        create["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/RegistrationCreated"
    );
    for code in ["conflict", "idempotency_conflict"] {
        assert!(codes(&create["409"]).contains(&json!(code)), "{create}");
    }
    for (path, method) in
        [(&paths[0], "post"), (&paths[0], "get"), (&paths[1], "get"), (&paths[2], "post"), (&paths[3], "post")]
    {
        let operation = responses(path, method);
        for status in ["400", "404", "413", "429", "503"] {
            assert!(operation.get(status).is_some(), "{method} {path}: {status}");
        }
        assert!(operation.get("426").is_some(), "{method} {path}: 426");
    }
    for (path, method, statuses) in [
        (
            &paths[0],
            "post",
            json!({"400":["invalid_request"],"404":["not_found"],"409":["conflict","idempotency_conflict"],"413":["payload_too_large"],"426":["version_mismatch"],"429":["rate_limited"],"503":["unavailable"]}),
        ),
        (
            &paths[0],
            "get",
            json!({"400":["invalid_request"],"401":["unauthenticated","bad_signature","clock_skew","replayed","expired","revoked"],"403":["forbidden"],"404":["not_found"],"409":["fenced"],"413":["payload_too_large"],"426":["version_mismatch"],"429":["rate_limited"],"503":["unavailable"]}),
        ),
        (
            &paths[1],
            "get",
            json!({"400":["invalid_request"],"404":["not_found"],"410":["gone"],"413":["payload_too_large"],"426":["version_mismatch"],"429":["rate_limited"],"503":["unavailable"]}),
        ),
        (
            &paths[2],
            "post",
            json!({"400":["invalid_request"],"401":["unauthenticated","bad_signature","clock_skew","replayed","expired","revoked"],"403":["forbidden"],"404":["not_found"],"409":["idempotency_conflict","fenced"],"410":["gone"],"413":["payload_too_large"],"426":["version_mismatch"],"429":["rate_limited"],"503":["unavailable"]}),
        ),
        (
            &paths[3],
            "post",
            json!({"400":["invalid_request"],"403":["forbidden"],"404":["not_found"],"413":["payload_too_large"],"426":["version_mismatch"],"429":["rate_limited"],"503":["unavailable"]}),
        ),
    ] {
        let responses = responses(path, method);
        for (status, expected) in statuses.as_object().unwrap() {
            assert_eq!(&codes(&responses[status]), expected.as_array().unwrap(), "{method} {path}: {status}");
        }
        assert_eq!(
            responses.as_object().unwrap().len(),
            statuses.as_object().unwrap().len() + if path == &paths[0] && method == "post" { 2 } else { 1 }
        );
    }
    for path in [&paths[1], &paths[2]] {
        let method = if path == &paths[1] { "get" } else { "post" };
        assert!(codes(&responses(path, method)["410"]).contains(&json!("gone")), "{method} {path}");
    }
    assert!(codes(&responses(&paths[2], "post")["409"]).contains(&json!("idempotency_conflict")));
    assert!(codes(&responses(&paths[3], "post")["403"]).contains(&json!("forbidden")));
    assert!(responses(&paths[3], "post").get("409").is_none());
    assert!(responses(&paths[3], "post").get("410").is_none());
    assert!(responses(&paths[0], "get").get("410").is_none());
}

fn registration_polling_and_redemption_share_the_receipt(document: &Value, proof: &Value, id: &str) {
    let operation = |method: &str, path: &str| &document["paths"][path][method];
    let schema = |operation: &Value, response: bool| {
        let location = if response {
            &operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"]
        } else {
            &operation["requestBody"]["content"]["application/json"]["schema"]["$ref"]
        };
        location.as_str().unwrap().rsplit('/').next().unwrap().to_owned()
    };
    let check = |schema: &str, value: &Value| {
        assert!(validate(schema, value).is_empty(), "{schema}: {value}: {:?}", validate(schema, value));
    };
    let reject = |schema: &str, value: &Value| {
        assert!(!validate(schema, value).is_empty(), "{schema}: {value}");
    };
    let poll = operation("get", "/v1/colonies/{c}/registrations/{id}");
    let list = operation("get", "/v1/colonies/{c}/registrations");
    let decide = operation("post", "/v1/colonies/{c}/registrations/{id}/decision");
    let redeem = operation("post", "/v1/colonies/{c}/registrations/{id}/redeem");
    let page = json!({"items":[{"id":id,"colony":"A","name":"alice","public_key":proof["key"]}]});
    reject(&schema(list, true), &page);
    let refusal = json!({"id":id,"decision":"refuse","reason":"not a member"});
    check(&schema(decide, false), &refusal);
    let refused = json!({"id":id,"state":"refused","reason":"not a member"});
    check(&schema(poll, true), &refused);
    assert!(matches!(
        serde_json::from_value::<RegistrationPoll>(refused).unwrap().state,
        RegistrationState::Refused { reason } if reason == "not a member"
    ));
    let native = json!({"id":id,"state":"native","reply":{"name":"alice","public_key":proof["key"],"sender":"XSIGNER","sealed":"sealed"}});
    check(&schema(poll, true), &native);
    assert!(matches!(
        serde_json::from_value::<RegistrationPoll>(native).unwrap().state,
        RegistrationState::Native { .. }
    ));
    let web = json!({"id":id,"state":"approved","challenge":proof["challenge"],"expires_at":1797780733});
    check(&schema(poll, true), &web);
    let web: RegistrationPoll = serde_json::from_value(web).unwrap();
    let RegistrationState::Approved { challenge, expires_at } = web.state else { panic!("not approved") };
    let expiry = chrono::DateTime::from_timestamp(expires_at, 0).unwrap();
    assert_eq!(
        registration_signing_bytes("A", &web.id, "alice", proof["key"].as_str().unwrap(), &challenge, expiry).unwrap(),
        proof["signed"].as_str().unwrap().as_bytes()
    );
    let redemption = json!({"challenge":challenge,"signature":proof["signature"]});
    check(&schema(redeem, false), &redemption);
    let redemption: WebRedemption = serde_json::from_value(redemption).unwrap();
    assert_eq!(redemption.challenge, challenge);
    reject(&schema(redeem, false), &json!({"id":web.id,"challenge":challenge}));
}

#[test]
fn owning_wire_fixtures_match_the_generated_schemas() {
    let fixture: Value = serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
    for event in fixture["events"].as_array().unwrap() {
        let event: Event = serde_json::from_value(event["data"].clone()).unwrap();
        let data = serde_json::to_value(&event).unwrap();
        assert!(validate("Event", &data).is_empty(), "{data}");
    }
    let attachment = ants_proto::Attachment::new("a.txt", "text/plain", 1, "a".repeat(64)).unwrap();
    assert!(validate("Attachment", &serde_json::to_value(attachment).unwrap()).is_empty());
    let draft = ants_proto::TaskDraft::new("task", 2);
    assert!(validate("TaskDraft", &serde_json::to_value(draft).unwrap()).is_empty());
    let change = ants_proto::TaskChange::Prioritized { priority: 1 };
    assert!(validate("TaskChange", &serde_json::to_value(change).unwrap()).is_empty());
}

#[test]
fn registration_creation_and_pending_list_expose_the_immutable_approval_flow() {
    let doc = openapi();
    let create = &doc["paths"]["/v1/colonies/{c}/registrations"]["post"]["responses"]["200"]["content"]["application/json"]
        ["schema"]["$ref"];
    assert_eq!(create, "#/components/schemas/RegistrationCreated");
    let list = &doc["paths"]["/v1/colonies/{c}/registrations"]["get"]["responses"]["200"]["content"]["application/json"]
        ["schema"]["$ref"];
    assert_eq!(list, "#/components/schemas/RegistrationPage");
    let pending = json!({"id":"opaque","colony":"A","name":"alice","public_key":"UKEY","privilege":"web"});
    assert!(validate("RegistrationPending", &pending).is_empty(), "{:?}", validate("RegistrationPending", &pending));
    assert!(validate("RegistrationPage", &json!({"items":[pending]})).is_empty());
    assert!(!validate("RegistrationPending", &json!({"id":"opaque","name":"alice","public_key":"UKEY"})).is_empty());
    assert!(
        !validate(
            "RegistrationPending",
            &json!({"id":"opaque","colony":"A","name":"alice","public_key":"UKEY","privilege":"unknown"})
        )
        .is_empty()
    );
    assert!(validate("RegistrationCreated", &json!({"id":"opaque","state":"pending"})).is_empty());
    for invalid in [
        json!({"id":"opaque"}),
        json!({"state":"pending"}),
        json!({"id":"opaque","state":"unknown"}),
        json!({"id":"opaque","state":"approved"}),
        json!({"id":"opaque","name":"alice","public_key":"UKEY","sender":"XKEY","sealed":"sealed"}),
    ] {
        assert!(!validate("RegistrationCreated", &invalid).is_empty(), "{invalid}");
        assert!(serde_json::from_value::<RegistrationCreated>(invalid).is_err());
    }
    assert!(!validate("RegistrationPoll", &json!({"id":"opaque","state":"approved"})).is_empty());
    assert!(!validate("RegistrationPoll", &json!({"id":"opaque","state":"unknown"})).is_empty());
    let native = serde_json::to_value(ants_proto::LoginRequest::new("alice".parse().unwrap(), "UKEY", "XKEY")).unwrap();
    let mut admin = native.clone();
    admin["admin"] = json!(true);
    assert!(validate("RegistrationRequest", &admin).is_empty());
    assert!(validate("RegistrationRequest", &native).is_empty());
    let mut invalid = json!({"name":"alice","public_key":"UKEY","web":true,"admin":true});
    assert!(!validate("RegistrationRequest", &invalid).is_empty());
    invalid["admin"] = json!(false);
    assert!(!validate("RegistrationRequest", &invalid).is_empty());
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/registration.json")).unwrap();
    for (name, component) in [
        ("created", "RegistrationCreated"),
        ("pending", "RegistrationPending"),
        ("approved", "RegistrationState"),
        ("redemption", "WebRedemption"),
        ("native_created", "RegistrationCreated"),
        ("native_pending", "RegistrationPending"),
        ("admin_pending", "RegistrationPending"),
        ("decision", "RegistrationDecision"),
    ] {
        assert!(validate(component, &vectors[name]).is_empty(), "{name}: {:?}", validate(component, &vectors[name]));
    }
    let web = serde_json::from_value::<RegistrationCreated>(vectors["created"].clone()).unwrap();
    assert_eq!(web.id, "reg");
    assert_eq!(web.state, RegistrationPendingState::Pending);
    let native = serde_json::from_value::<RegistrationCreated>(vectors["native_created"].clone()).unwrap();
    assert_eq!(native.id, "native-reg");
    assert_eq!(native.state, RegistrationPendingState::Pending);
    let native = ants_proto::LoginRequest::new("alice".parse().unwrap(), "UKEY", "XKEY");
    let ordinary = NativeRegistration { request: native.clone(), admin: false };
    assert_eq!(ordinary.signed(), native.signed());
    let admin = NativeRegistration { request: native.clone(), admin: true };
    assert_eq!(admin.signed(), [b"ants-api-registration-admin-v1\n".as_slice(), &native.signed()].concat());
    assert_ne!(admin.signed(), native.signed());
    let request = serde_json::to_value(&admin).unwrap();
    let back: RegistrationRequest = serde_json::from_value(request).unwrap();
    let pending = RegistrationPending::new("opaque".into(), "A".into(), back);
    assert_eq!(pending.id, "opaque");
    assert_eq!(pending.colony, "A");
    assert_eq!(pending.privilege, RegistrationPrivilege::Admin);
    assert_eq!(
        pending.fingerprint.as_deref(),
        Some("4ab2c1734b4d1a7fc1e6b5b873a6777d2320e85de055ded5b4f7e3209b7662e9")
    );
    let web =
        serde_json::from_value::<RegistrationRequest>(json!({"name":"alice","public_key":"UKEY","web":true})).unwrap();
    assert_eq!(RegistrationPending::new("opaque".into(), "A".into(), web).privilege, RegistrationPrivilege::Web);
    assert_eq!(
        RegistrationPending::key_fingerprint(vectors["key"].as_str().unwrap()),
        vectors["pending"]["fingerprint"]
    );
}

#[test]
fn queue_http_and_sse_share_the_keeper_task_due_record() {
    let doc = openapi();
    let queue = &doc["paths"]["/v1/colonies/{c}/queue/{holder}"]["get"];
    assert_eq!(
        queue["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/QueuePage"
    );
    assert_eq!(doc["paths"]["/v1/colonies/{c}/events"]["get"]["x-ants-scopes"]["queue:<holder>"], json!(["queue"]));
    let due = json!({"task":"ants-abc","holder":{"kind":"ant","ant":"dev-a"},"reason":"ready","priority":2,"created_at":"2026-12-20T15:32:13Z","since":"2026-12-20T15:32:13Z"});
    assert!(validate("TaskDue", &due).is_empty(), "{:?}", validate("TaskDue", &due));
    assert!(validate("QueuePage", &json!({"items":[due]})).is_empty());
    let event = json!({"event":"change","data":{"scope":"queue:dev-a","kind":"queue","key":"dev-a.ants.abc","rev":2,"op":"put","body":due}});
    assert!(validate("Event", &event).is_empty(), "{:?}", validate("Event", &event));
    assert!(!validate("QueuePage", &json!({"items":[{"id":"message","kind":"message"}]})).is_empty());
    let vectors: Value = serde_json::from_str(include_str!("../../../api/vectors/events.json")).unwrap();
    assert!(validate("TaskDue", &vectors["queue"]["due"]).is_empty());
    assert!(validate("QueuePage", &vectors["queue"]["page"]).is_empty());
    assert!(validate("Event", &vectors["queue"]["event"]).is_empty());
    let due: ants_proto::TaskDue = serde_json::from_value(vectors["queue"]["due"].clone()).unwrap();
    assert_eq!(due.key(), "dev-a.ants.abc");
    assert!(due.is_due());
    let event: Event = serde_json::from_value(vectors["queue"]["event"].clone()).unwrap();
    assert!(event.carries_id());
}

#[test]
fn every_device_route_documents_the_fence_of_a_replaced_role() {
    let doc = openapi();
    for route in ROUTES {
        let conflict = &doc["paths"][route.path][route.method.to_ascii_lowercase()]["responses"]["409"];
        let fenced = conflict["x-ants-code"] == "fenced"
            || conflict["x-ants-codes"].as_array().is_some_and(|codes| codes.contains(&json!("fenced")));
        match route.policy.auth {
            Auth::Device => assert!(fenced, "{} {}", route.method, route.path),
            Auth::Directory => assert!(!fenced, "{} {}", route.method, route.path),
            _ => {}
        }
    }
}

#[test]
fn review_blockers_are_one_read_selected_by_board_and_task() {
    let doc = openapi();
    let read = &doc["paths"]["/v1/colonies/{c}/review-blockers"]["get"];
    let selectors: Vec<_> = read["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|param| param["in"] == "query")
        .map(|param| (param["name"].as_str().unwrap(), param["schema"]["$ref"].as_str().unwrap(), &param["required"]))
        .collect();
    assert_eq!(
        selectors,
        [
            ("board", "#/components/schemas/BoardPrefix", &Value::Null),
            ("task", "#/components/schemas/TaskId", &Value::Null)
        ]
    );
    let ok = &read["responses"]["200"];
    assert_eq!(ok["content"]["application/json"]["schema"]["$ref"], "#/components/schemas/TaskReadReply");
    // The evidence has no revision and no event tells of its change: neither is promised.
    assert!(ok.get("headers").is_none() && read.get("x-ants-scopes").is_none(), "{read}");
    let why = &doc["paths"]["/v1/colonies/{c}/tasks/{id}/why"]["get"];
    assert_eq!(read["x-ants-policy"], why["x-ants-policy"]);
    assert!(doc["paths"].as_object().unwrap().keys().all(|path| !path.contains("stacks")));
}

#[test]
fn attachments_bind_signed_message_subject_and_transfer_raw_bytes() {
    let doc = openapi();
    let upload = &doc["paths"]["/v1/colonies/{c}/attachments"]["post"];
    let download = &doc["paths"]["/v1/colonies/{c}/attachments/{id}"]["get"];
    assert_eq!(
        upload["requestBody"]["content"]["application/octet-stream"]["schema"]["$ref"],
        "#/components/schemas/AttachmentBytes"
    );
    assert_eq!(
        upload["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/Attachment"
    );
    assert_eq!(
        download["responses"]["200"]["content"]["application/octet-stream"]["schema"]["$ref"],
        "#/components/schemas/AttachmentBytes"
    );
    assert_eq!(
        download["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
        "#/components/schemas/Attachment"
    );
    for op in [upload, download] {
        let params = op["parameters"].as_array().unwrap();
        assert!(params.iter().any(|v| v["name"] == "message" && v["in"] == "query" && v["required"] == true));
    }
    for name in ["id", "name", "mime"] {
        assert!(
            upload["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v["name"] == name && v["in"] == "query" && v["required"] == true),
            "{name}"
        );
    }
    assert!(download["responses"]["200"]["headers"].get("Content-Type").is_some());
    assert!(download["responses"]["200"]["headers"].get("Ants-Attachment-Name").is_some());
    assert!(download["responses"]["200"]["headers"].get("Ants-Attachment-Type").is_some());
    assert!(download["responses"]["200"]["headers"].get("Content-Digest").is_some());
    assert!(download["responses"]["200"]["headers"].get("Digest").is_none());
    assert!(download["responses"]["200"]["headers"].get("Content-Length").is_some());
    let binary = &doc["components"]["schemas"]["AttachmentBytes"];
    assert_eq!(binary["type"], "string");
    assert_eq!(binary["format"], "binary");
    let vector: Value = serde_json::from_str(include_str!("../../../api/vectors/attachments.json")).unwrap();
    let id = vector["id"].as_str().unwrap().parse().unwrap();
    for binding in vector["bindings"].as_array().unwrap() {
        let message = binding["message"].as_str().unwrap();
        let handle = attachment_handle(message, id).unwrap();
        assert_eq!(handle.to_string(), binding["handle"]);
        assert_eq!(handle.message_subject(), message);
    }
    assert!(attachment_handle("ants.dead.alice", id).is_none());
    assert!(attachment_handle("ants.inbox.dev-a.alice.webhook", id).is_none());
    assert!(attachment_handle("ants.inbox.dev-a.alice.extra", id).is_none());
    for name in ["upload", "download"] {
        assert!(canonical_path(vector[name].as_str().unwrap()), "{name}");
    }
    assert_eq!(
        format!(
            "{}?id={id}&message={}&name={}&mime={}",
            route("POST", "/v1/colonies/A/attachments").unwrap().path(&[("c", "A")]),
            encode_query("ants.inbox.dev-a.alice"),
            encode_query("a.txt"),
            encode_query("text/plain")
        ),
        vector["upload"]
    );
    let reference: ants_proto::Attachment = serde_json::from_value(vector["reference"].clone()).unwrap();
    assert!(reference.check().is_ok());
    assert!(validate("Attachment", &vector["reference"]).is_empty());
    let bytes = data_encoding::HEXLOWER.decode(vector["bytes_hex"].as_str().unwrap().as_bytes()).unwrap();
    use sha2::{Digest, Sha256};
    assert_eq!(data_encoding::HEXLOWER.encode(&Sha256::digest(&bytes)), reference.sha256);
    assert_eq!(format!("sha-256=:{}:", data_encoding::BASE64.encode(&Sha256::digest(&bytes))), vector["digest"]);
    let sealed = &vector["sealed"];
    let stored: ants_proto::Attachment = serde_json::from_value(sealed["stored"].clone()).unwrap();
    let reference: ants_proto::Attachment = serde_json::from_value(sealed["reference"].clone()).unwrap();
    assert_eq!(stored.sha256, reference.sha256);
    assert_eq!(stored.name, "sealed");
    assert_eq!(stored.mime, "application/octet-stream");
    assert!(stored.sealed.is_none());
    assert!(reference.sealed.is_some());
    assert!(validate("Attachment", &sealed["stored"]).is_empty());
    assert!(validate("Attachment", &sealed["reference"]).is_empty());
    use crypto_secretbox::{KeyInit, XSalsa20Poly1305, aead::Aead};
    let key = data_encoding::HEXLOWER.decode(sealed["key_hex"].as_str().unwrap().as_bytes()).unwrap();
    let nonce = data_encoding::BASE64.decode(reference.sealed.as_ref().unwrap().nonce.as_bytes()).unwrap();
    let cipher = XSalsa20Poly1305::new(key.as_slice().into());
    let ciphertext = cipher.encrypt(nonce.as_slice().into(), bytes.as_slice()).unwrap();
    assert_eq!(data_encoding::HEXLOWER.encode(&ciphertext), sealed["ciphertext_hex"]);
    assert_eq!(data_encoding::HEXLOWER.encode(&Sha256::digest(&ciphertext)), stored.sha256);
    assert_eq!(ciphertext.len() as u64, stored.size);
    assert_eq!(cipher.decrypt(nonce.as_slice().into(), ciphertext.as_slice()).unwrap(), bytes);
}
