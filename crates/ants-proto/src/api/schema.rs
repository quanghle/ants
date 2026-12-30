//! The generated OpenAPI document, checked against `api/openapi.json`.

use std::collections::{BTreeMap, BTreeSet};

use schemars::{JsonSchema, schema_for};
use serde_json::{Value, json};

use super::{EntityKind, ErrorCode, Event, Home, HomeEvidence, Problem, ROUTES, Refusal, Scope, Session, Version};

/// Render OpenAPI 3.1 with JSON Schema 2020-12 schemas and the SSE scope extension.
pub fn openapi() -> Value {
    let mut components = initial_components();
    let mut paths = BTreeMap::new();
    for route in ROUTES {
        let mut operation = json!({
            "operationId": operation_id(route.method, route.path),
            "responses": responses(route.answer, route.errors),
        });
        if route.events() {
            operation["x-ants-scopes"] =
                json!(route.scopes.iter().map(|scope| (scope, kinds(scope))).collect::<BTreeMap<_, _>>());
            if route.path.starts_with("/v1/colonies/") {
                operation["x-ants-scope-roles"] = json!({
                    "default":route.policy.roles.iter().filter(|role| **role != super::Role::Forge).collect::<Vec<_>>(),
                    "presence":route.policy.roles.iter().filter(|role| !matches!(**role, super::Role::Forge | super::Role::Web)).collect::<Vec<_>>(),
                    "read-marks":super::routes::MARK_MUTATE,
                    "revocations":["forge","server"]
                });
            }
            operation["responses"]["200"] = json!({"description":"SSE events", "content":{"text/event-stream":{"schema":{"$ref":"#/components/schemas/Event"}}}});
            let mut params = path_parameters(route.path);
            params.extend([
                json!({"name":"Ants-Protocol","in":"header","schema":{"type":"integer"}}),
                json!({"name":"Ants-Version","in":"header","schema":{"type":"string"}}),
                json!({"name":"stream","in":"query","required":true,"schema":{"type":"string"}}),
                json!({"name":"Last-Event-ID","in":"header","schema":{"type":"string"}}),
            ]);
            if route.path.starts_with("/v1/colonies/") {
                params.push(json!(
                    {"name":"scope","in":"query","required":true,"style":"form","explode":true,"schema":{"type":"array","maxItems":32,"items":{"$ref":"#/components/schemas/Scope"}}}
                ));
                params.push(json!(
                    {"name":"following","in":"query","required":false,"style":"form","explode":true,"description":"Keep the human device present while the stream is open; may select inbox and approvals together.","schema":{"type":"array","maxItems":2,"items":{"type":"string","enum":["inbox","approvals"]},"uniqueItems":true}}
                ));
            }
            operation["parameters"] = json!(params);
        } else {
            let params = route_parameters(route);
            if !params.is_empty() {
                operation["parameters"] = json!(params);
            }
        }
        if matches!(route.policy.auth, super::Auth::Device | super::Auth::Directory) {
            let scheme = match route.policy.auth {
                super::Auth::Directory => "directory",
                _ => "device",
            };
            operation["security"] = json!([{scheme:[]}]);
        }
        operation["x-ants-policy"] = json!({"auth":route.policy.auth,"roles":route.policy.roles,"row":route.policy.row,"capability":route.policy.capability});
        operation_metadata(route, &mut operation);
        if matches!(route.method, "POST" | "PUT" | "DELETE") && !route.path.ends_with("/registrations/{id}/redeem") {
            operation["parameters"] = {
                let mut params = operation["parameters"].as_array().cloned().unwrap_or_default();
                params.push(json!({"name":"Idempotency-Key","in":"header","required":true,"schema":{"type":"string","format":"uuid"}}));
                if route.method == "PUT"
                    || (route.method == "DELETE"
                        && (route.path.ends_with("/title")
                            || route.path.ends_with("/summary")
                            || route.path == "/v1/colonies/{c}/channels/{name}"))
                {
                    params.push(json!({"name":"If-Match","in":"header","schema":{"type":"string"}}));
                }
                params.into()
            };
        }
        if let Some(name) = route.request {
            legacy(name, &mut components);
            let media = if attachment_upload(route) { "application/octet-stream" } else { "application/json" };
            let required = name != "TipRetireRequest"
                && name != "TrailMapPlaceActionRequest"
                && !(route.method == "POST"
                    && route.path.starts_with("/v1/colonies/{c}/trail-map/edges/{id}/")
                    && matches!(route.path.rsplit('/').next(), Some("pin" | "ban" | "unpin")));
            let mut schema = json!({"$ref":format!("#/components/schemas/{name}")});
            if route.method == "POST" && route.path == "/v1/colonies/{c}/channels" {
                schema = json!({"allOf":[schema, {"type":"object","required":["channel"],"properties":{"channel":{"$ref":"#/components/schemas/ChannelId"}}}]});
            }
            if route.method == "POST" && route.path == "/v1/colonies/{c}/boards" {
                schema = json!({"allOf":[schema, {"type":"object","required":["prefix","title","team"]}]});
            }
            operation["requestBody"] = json!({"required":required,"content":{(media):{"schema":schema}}});
        }
        attachment_operation(route, &mut operation);
        legacy(route.answer, &mut components);
        unique_parameters(route, &operation);
        let item = paths.entry(route.path).or_insert_with(|| json!({}));
        item[route.method.to_ascii_lowercase()] = operation;
    }
    event_bodies(&mut components);
    let mut document = json!({
        "openapi":"3.1.1",
        "info":{"title":"ants API","version":crate::ANTS_VERSION,"x-ants-protocol":super::RELEASE_PROTOCOL,"x-ants-min-protocol":super::MIN_PROTOCOL},
        "paths":paths,
        "components":{"schemas":components,"securitySchemes":{
            "device":{"type":"apiKey","in":"header","name":"Authorization","description":"Ants-Device <user JWT>, plus signed timestamp, nonce and signature"},
            "directory":{"type":"apiKey","in":"header","name":"Authorization","description":"Ants-Directory <reader JWT>, plus signed timestamp, nonce and signature"}
        }}
    });
    document.sort_all_objects();
    document
}

fn route_parameters(route: &super::Route) -> Vec<Value> {
    let mut params = path_parameters(route.path);
    if route.answer.ends_with("Page") {
        page_parameters(route.path, &mut params);
    }
    thread_parameters(route.path, &mut params);
    extra_parameters(route, &mut params);
    trail_parameters(route.path, &mut params);
    params
}

fn trail_parameters(path: &str, params: &mut Vec<Value>) {
    if path.ends_with("/trails/{name}/tips") {
        params.push(json!({"name":"key","in":"query","schema":{"type":"string","minLength":1},"description":"Only tips under this exact tip key; trail-wide tips have no key."}));
        params.push(json!({"name":"all","in":"query","schema":{"type":"boolean","default":false},"description":"Include retired tips after live tips."}));
    }
    if path.ends_with("/trail-map") || path.ends_with("/trail-map/proposals") {
        if let Some(limit) = params.iter_mut().find(|param| param["name"] == "limit") {
            limit["schema"]["maximum"] = json!(1000);
        }
        params.push(json!({"name":"from","in":"query","schema":{"type":"string"},"description":"A place or start; place is an alias."}));
        params.push(json!({"name":"place","in":"query","schema":{"type":"string"},"description":"Alias for from."}));
        params.push(json!({"name":"outcome","in":"query","schema":{"type":"string"}}));
    }
    if path.ends_with("/tips/{id}/retire") {
        params.push(json!({"name":"writer","in":"query","schema":{"type":"string"},"description":"Disambiguates tips with the same id."}));
    }
    if path.ends_with("/trail-map/places/{place}") {
        params.push(json!({"name":"outcome","in":"query","schema":{"type":"string"},"description":"An outcome the saved place declares."}));
    }
}

fn spend_parameters(params: &mut Vec<Value>) {
    params.push(json!({"name":"days","in":"query","schema":{"type":"integer","minimum":1,"maximum":366},"description":"UTC days through today, default 7; exclusive of thread."}));
    params.push(json!({"name":"thread","in":"query","schema":{"type":"string"},"description":"Thread id (or the exact selector supported by the CLI); exclusive of days."}));
}

fn page_parameters(path: &str, params: &mut Vec<Value>) {
    params.push(json!({"name":"cursor","in":"query","schema":{"type":"string"}}));
    let mut limit = json!({"name":"limit","in":"query","schema":{"type":"integer","minimum":1}});
    if path.ends_with("/dead") {
        limit["schema"]["maximum"] = json!(1000);
    }
    if path.ends_with("/tasks/{id}/history") {
        limit["schema"]["maximum"] = json!(500);
    }
    params.push(limit);
    message_parameters(path, params);
}

fn message_parameters(path: &str, params: &mut Vec<Value>) {
    if path.ends_with("/threads/{t}/messages") {
        params.push(json!({"name":"after","in":"query","schema":{"type":"string"}}));
    }
    if path.ends_with("/messages") || path.ends_with("/inbox") {
        params.push(json!({"name":"before","in":"query","schema":{"type":"string","format":"uuid"}}));
    }
    if path.ends_with("/messages/search") {
        for name in ["from", "to", "channel", "grep", "since", "until"] {
            params.push(json!({"name":name,"in":"query","schema":{"type":"string"}}));
        }
        params.push(json!({"name":"type","in":"query","style":"form","explode":true,"schema":{"type":"array","items":{"type":"string","enum":["message","escalation","mention","post","note","approval","decision","dead"]}}}));
    }
}

/// The keeper's missing-review evidence, which has no revision to answer as an `ETag`.
fn review_blockers(route: &super::Route) -> bool {
    route.path == "/v1/colonies/{c}/review-blockers"
}

fn review_selectors(route: &super::Route, params: &mut Vec<Value>) {
    if !review_blockers(route) {
        return;
    }
    params.extend([
        json!({"name":"board","in":"query","description":"Only the tasks of this board.","schema":{"$ref":"#/components/schemas/BoardPrefix"}}),
        json!({"name":"task","in":"query","description":"Only this task, on `board` when both are given.","schema":{"$ref":"#/components/schemas/TaskId"}}),
    ]);
}

fn thread_parameters(path: &str, params: &mut Vec<Value>) {
    if path.ends_with("/threads") {
        for name in ["ant", "owner", "grep", "since"] {
            params.push(json!({"name":name,"in":"query","schema":{"type":"string"}}));
        }
        for name in ["escalated", "pinned", "archived"] {
            params.push(json!({"name":name,"in":"query","schema":{"type":"boolean"}}));
        }
    }
}

fn extra_parameters(route: &super::Route, params: &mut Vec<Value>) {
    if route.path.ends_with("/reactions") && route.method == "GET" {
        params.push(json!({"name":"message","in":"query","required":true,"style":"form","explode":true,"schema":{"type":"array","minItems":1,"maxItems":super::MAX_REACTION_MESSAGES,"items":{"type":"string","format":"uuid"}},"description":"Readable message IDs; repeated to request several, at most 100 per request. Batch larger lists."}));
    }
    if route.path.ends_with("/ants/moves") {
        params.push(json!({"name":"name","in":"query","schema":{"type":"string","enum":["moves"]},"description":"Select the colony entry of an ant literally named moves instead of listing moves."}));
    }
    if route.path.ends_with("/milestones/{id}") || route.path.ends_with("/ants/{name}/memories") {
        params.push(json!({"name":"cursor","in":"query","schema":{"type":"string"}}));
    }
    review_selectors(route, params);
    if route.path.ends_with("/registrations") && route.method == "GET" {
        params.push(json!({"name":"state","in":"query","schema":{"type":"string","enum":["pending"]}}));
    }
    if route.path.ends_with("/device-keys") {
        params.push(json!({"name":"human","in":"query","schema":{"type":"string"}}));
    }
    if route.path.ends_with("/spend") || route.path.ends_with("/spend/{ant}") {
        spend_parameters(params);
    }
}

fn attachment_upload(route: &super::Route) -> bool {
    route.method == "POST" && route.path == "/v1/colonies/{c}/attachments"
}

fn attachment_download(route: &super::Route) -> bool {
    route.method == "GET" && route.path == "/v1/colonies/{c}/attachments/{id}"
}

fn attachment_operation(route: &super::Route, operation: &mut Value) {
    if !attachment_upload(route) && !attachment_download(route) {
        return;
    }
    let mut params = operation["parameters"].as_array().cloned().unwrap_or_default();
    params.push(json!({"name":"message","in":"query","required":true,"description":"The full owning wire subject: ants.inbox.<to>.<from>, ants.notes.<thread>.<from> or ants.chan.<channel>.<from>.","schema":{"type":"string"}}));
    if attachment_upload(route) {
        params.extend([
            json!({"name":"id","in":"query","required":true,"description":"The UUIDv7 attachment id, also supplied as Idempotency-Key.","schema":{"type":"string","format":"uuid"}}),
            json!({"name":"name","in":"query","required":true,"description":"The stored file name, sealed for sealed messages.","schema":{"type":"string","minLength":1,"maxLength":255}}),
            json!({"name":"mime","in":"query","required":true,"description":"The lowercase stored media type, application/octet-stream for sealed messages.","schema":{"type":"string","maxLength":127}}),
        ]);
    } else {
        operation["responses"]["200"]["content"]["application/octet-stream"] =
            json!({"schema":{"$ref":"#/components/schemas/AttachmentBytes"}});
        operation["responses"]["200"]["headers"] = json!({
            "Content-Type":{"schema":{"type":"string","const":"application/octet-stream"}},
            "Content-Disposition":{"schema":{"type":"string","const":"attachment"}},
            "X-Content-Type-Options":{"schema":{"type":"string","const":"nosniff"}},
            "Ants-Attachment-Name":{"schema":{"type":"string"},"description":"The stored name, percent-encoded when not ASCII; never a directory."},
            "Ants-Attachment-Type":{"schema":{"type":"string"},"description":"The stored lowercase MIME, application/octet-stream when sealed."},
            "Content-Digest":{"schema":{"type":"string"},"description":"RFC 9530 sha-256=:<standard padded base64 digest>:"},
            "Content-Length":{"schema":{"type":"integer","minimum":0,"maximum":crate::MAX_ATTACHMENT_SIZE}},
            "ETag":{"schema":{"type":"string"}}
        });
    }
    operation["parameters"] = json!(params);
}

fn operation_metadata(route: &super::Route, operation: &mut Value) {
    if !route.events() && !route.scopes.is_empty() {
        operation["x-ants-scopes"] = json!(route.scopes);
    }
    if route.method == "GET"
        && !route.events()
        && !route.answer.ends_with("Page")
        && route.path != "/v1/version"
        && route.path != "/v1/colonies/{c}/threads/{t}"
        && !route.path.ends_with("/threads/{t}/links")
        && !route.path.ends_with("/reactions")
        && route.path != "/v1/colonies/{c}/threads/{t}/trail-runs"
        && !route.path.ends_with("/assistant/held")
        && !route.path.ends_with("/trail-runs/{id}/pending")
        && !(route.path.ends_with("/trail-map/places/{place}") && route.method == "GET")
        && !review_blockers(route)
    {
        operation["responses"]["200"]["headers"] = json!({"ETag":{"schema":{"type":"string"}}});
    }
    if route.method == "PUT" && (route.assistant() || route.path.ends_with("/ants/{name}/avatar")) {
        operation["responses"]["200"]["headers"] = json!({"ETag":{"schema":{"type":"string"}}});
    }
    if route.path.ends_with("/threads/{t}/title") || route.path.ends_with("/threads/{t}/summary") {
        if route.method == "GET" {
            operation["responses"]["404"]["headers"] = json!({
                "ETag":{"schema":{"type":"string"},"description":"The missing key's quoted revision: 0 when never written, or the delete tombstone's revision."}
            });
        } else if route.method == "PUT" {
            operation["responses"]["200"]["headers"] = json!({"ETag":{"schema":{"type":"string"}}});
        }
    }
    if route.path == "/v1/colonies/{c}/channels/{name}" && route.method == "PUT"
        || route.path == "/v1/colonies/{c}/channels" && route.method == "POST"
        || route.path == "/v1/colonies/{c}/boards" && route.method == "POST"
        || route.path == "/v1/colonies/{c}/boards/{b}" && route.method == "PUT"
        || matches!(route.path, "/v1/colonies/{c}/boards/{b}/pause" | "/v1/colonies/{c}/boards/{b}/resume")
    {
        operation["responses"]["200"]["headers"] = json!({"ETag":{"schema":{"type":"string"}}});
    }
    if matches!(route.path, "/v1/colonies/{c}/boards/{b}/pause" | "/v1/colonies/{c}/boards/{b}/resume") {
        operation["parameters"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"If-Match","in":"header","schema":{"type":"string"}}));
    }
    if route.method == "DELETE"
        && (route.path.ends_with("/title")
            || route.path.ends_with("/summary")
            || route.path == "/v1/colonies/{c}/channels/{name}"
            || route.path.ends_with("/done"))
    {
        operation["responses"].as_object_mut().unwrap().remove("200");
        operation["responses"]["204"] = json!({"description":"Deleted"});
    }
    if route.method == "POST" && route.path == "/v1/colonies/{c}/registrations" {
        let location = json!({
            "Location":{"schema":{"type":"string"},"description":"The polling path for the opaque registration id in the body"}
        });
        operation["responses"]["200"]["description"] = json!("Identical creation while retained");
        operation["responses"]["200"]["headers"] = location.clone();
        operation["responses"]["201"] = json!({
            "description":"Created",
            "headers":location,
            "content":{"application/json":{"schema":{"$ref":"#/components/schemas/RegistrationCreated"}}}
        });
    }
    if route.method == "POST" && route.path == "/v1/colonies/{c}/dead/{id}/drop" {
        operation["responses"]["204"] = json!({"description":"The dead letter held no envelope"});
    }
}

fn unique_parameters(route: &super::Route, operation: &Value) {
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

fn initial_components() -> BTreeMap<String, Value> {
    let mut components = BTreeMap::new();
    add::<Version>(&mut components);
    add::<Session>(&mut components);
    add::<Problem>(&mut components);
    add::<ErrorCode>(&mut components);
    add::<Refusal>(&mut components);
    add::<Event>(&mut components);
    add::<super::Snapshot>(&mut components);
    add::<super::Change>(&mut components);
    add::<super::ResyncRequired>(&mut components);
    add::<super::Revoked>(&mut components);
    add::<super::Entity>(&mut components);
    add::<EntityKind>(&mut components);
    add::<Scope>(&mut components);
    add::<Home>(&mut components);
    add::<HomeEvidence>(&mut components);
    add::<super::HomeItem>(&mut components);
    add::<super::HomeReason>(&mut components);
    add::<super::AssistantBasis>(&mut components);
    add::<super::KeyStatus>(&mut components);
    add::<super::Lookup<String>>(&mut components);
    add::<crate::AssistantGrant>(&mut components);
    add::<crate::AssistantRecord>(&mut components);
    add::<crate::PreAllow>(&mut components);
    add::<crate::Confirmations>(&mut components);
    add::<super::AssistantStanding>(&mut components);
    add::<super::AssistantHeld>(&mut components);
    add::<super::AssistantDecision>(&mut components);
    add::<super::Spent>(&mut components);
    add::<super::SpendDay>(&mut components);
    add::<super::SpendThread>(&mut components);
    add::<super::SpendReport>(&mut components);
    add::<super::ThreadSpendReport>(&mut components);
    add::<super::CursorPrincipal>(&mut components);
    add::<super::Role>(&mut components);
    add::<super::Capability>(&mut components);
    add::<super::Decision>(&mut components);
    components.insert("AttachmentBytes".into(), json!({"type":"string","format":"binary"}));
    add::<super::RegistrationRequest>(&mut components);
    if let Some(native) = components.get_mut("RegistrationRequest").unwrap()["anyOf"].get_mut(1) {
        native["allOf"] = json!([{"not":{"required":["web"],"properties":{"web":{"const":true}}}}]);
    }
    add::<super::RegistrationCreated>(&mut components);
    add::<super::RegistrationPendingState>(&mut components);
    add::<super::RegistrationPending>(&mut components);
    add::<super::RegistrationGithub>(&mut components);
    add::<super::RegistrationPoll>(&mut components);
    add::<super::RegistrationState>(&mut components);
    add::<super::WebRegistration>(&mut components);
    add::<super::WebRedemption>(&mut components);
    add::<super::WebCredentials>(&mut components);
    add::<super::RegistrationPrivilege>(&mut components);
    add::<super::RegistrationDecision>(&mut components);
    add::<super::RegistrationDecisionKind>(&mut components);
    add::<super::NonAdminGrant>(&mut components);
    add::<super::AdminGrant>(&mut components);
    add::<super::RegistrationDecisionReply>(&mut components);
    add::<super::RegistrationChallenge>(&mut components);
    add::<crate::forge::ForgeChange>(&mut components);
    legacy_components(&mut components);
    components
}

fn event_bodies(components: &mut BTreeMap<String, Value>) {
    for kind in EntityKind::ALL {
        legacy(kind.schema(), components);
    }
    for (name, component) in components {
        if name == "Entity" || name == "Change" {
            component["oneOf"] = json!(EntityKind::ALL.iter().map(|kind| {
                let mut variant = json!({
                    "properties":{"kind":{"const":kind},"body":{"$ref":format!("#/components/schemas/{}", kind.schema())}},
                    "required": ["kind"]
                });
                if kind == &EntityKind::ThreadState {
                    variant["allOf"] = json!([
                        {"if":{"properties":{"key":{"pattern":"^title\\."}},"required":["key"]},"then":{"properties":{"body":{"$ref":"#/components/schemas/ThreadTitle"}}}},
                        {"if":{"properties":{"key":{"pattern":"^summary\\."}},"required":["key"]},"then":{"properties":{"body":{"$ref":"#/components/schemas/ThreadSummary"}}}},
                        {"if":{"properties":{"key":{"pattern":"^done\\."}},"required":["key"]},"then":{"properties":{"body":{"$ref":"#/components/schemas/ThreadDone"}}}},
                        {"if":{"properties":{"key":{"pattern":"^(reminders|snoozes|marks)(\\.|$)"}},"required":["key"]},"then":{"properties":{"body":{"$ref":"#/components/schemas/ThreadStateBody"}}}}
                    ]);
                }
                variant
            }).collect::<Vec<_>>());
            if name == "Change" {
                component["allOf"] =
                    json!([{"if":{"properties":{"op":{"const":"delete"}}},"then":{"not":{"required":["body"]}}}]);
            }
        }
    }
}

fn legacy_components(components: &mut BTreeMap<String, Value>) {
    add::<crate::Envelope>(components);
    add::<crate::TaskRequest>(components);
    add::<crate::TaskReadRequest>(components);
    add::<crate::AdminOrder>(components);
    add::<crate::AdminOrderItem>(components);
    add::<crate::ChannelAdminRequest>(components);
    add::<crate::ThreadDone>(components);
    add::<crate::ThreadTitle>(components);
    add::<crate::ThreadSummary>(components);
    add::<super::ThreadState>(components);
    add::<super::ThreadListItem>(components);
    add::<super::ThreadTitleSuggestion>(components);
    add::<super::ThreadMetadata>(components);
    add::<crate::TeamAdminRequest>(components);
    add::<crate::TrailRequest>(components);
    add::<crate::SaveTrailRequest>(components);
    add::<super::TrailScriptRequest>(components);
    add::<crate::ReactionsRequest>(components);
    add::<crate::ReactionEntry>(components);
    add::<crate::Reacted>(components);
    add::<crate::QueueRequest>(components);
    add::<crate::MemoriesRequest>(components);
    add::<crate::LoginRequest>(components);
    add::<crate::RenewRequest>(components);
    add::<crate::StatusEvent>(components);
    add::<crate::Presence>(components);
    add::<crate::TaskRefusal>(components);
    add::<crate::Refusal>(components);
    add::<crate::TeamRefusal>(components);
}

fn add<T: JsonSchema>(components: &mut BTreeMap<String, Value>) {
    add_named::<T>(&T::schema_name(), components);
}

fn add_named<T: JsonSchema>(name: &str, components: &mut BTreeMap<String, Value>) {
    let schema = schema_for!(T);
    let value = serde_json::to_value(schema).expect("schema is JSON");
    if let Some(defs) = value.get("$defs").and_then(Value::as_object) {
        for (key, value) in defs {
            let mut value = value.clone();
            rewrite_refs(&mut value);
            insert_component(components, key, value);
        }
    }
    let mut root = value;
    root.as_object_mut().expect("schema is an object").remove("$defs");
    root.as_object_mut().expect("schema is an object").remove("$schema");
    rewrite_refs(&mut root);
    insert_component(components, name, root);
}

fn insert_component(components: &mut BTreeMap<String, Value>, name: &str, value: Value) {
    if let Some(existing) = components.get(name) {
        let mut left = existing.clone();
        let mut right = value.clone();
        for schema in [&mut left, &mut right] {
            if schema.get("title").and_then(Value::as_str) == Some(name) {
                schema.as_object_mut().unwrap().remove("title");
            }
        }
        assert_eq!(left, right, "conflicting schema definitions for {name}");
        if existing.get("title").is_none() && value.get("title").and_then(Value::as_str) == Some(name) {
            components.insert(name.to_owned(), value);
        }
    } else {
        components.insert(name.to_owned(), value);
    }
}

fn rewrite_refs(value: &mut Value) {
    match value {
        Value::String(text) if text.starts_with("#/$defs/") => {
            *text = text.replacen("#/$defs/", "#/components/schemas/", 1);
        }
        Value::Object(object) => {
            for value in object.values_mut() {
                rewrite_refs(value);
            }
        }
        Value::Array(array) => {
            for value in array {
                rewrite_refs(value);
            }
        }
        _ => {}
    }
}

fn legacy(name: &str, components: &mut BTreeMap<String, Value>) {
    if components.contains_key(name) {
        return;
    }
    macro_rules! page {
        ($item:ty) => {
            add_named::<super::Page<$item>>(name, components)
        };
    }
    match name {
        "BoardWrite" => {
            add::<crate::BoardWrite>(components);
            let properties = &mut components.get_mut(name).unwrap()["properties"];
            for (field, wire) in [("prefix", "BoardPrefix"), ("team", "UserId"), ("owner", "UserId")] {
                properties[field] = json!({"$ref":format!("#/components/schemas/{wire}")});
            }
            properties["title"] = json!({"type":"string","minLength":1,"maxLength":crate::MAX_TASK_TITLE});
            properties["description"] = json!({"type":["string","null"],"maxLength":crate::MAX_TASK_ACCEPTANCE});
            properties["reviews"]["maxItems"] = json!(crate::MAX_REVIEW_RULES);
        }
        "MessagePage" => page!(super::SequencedMessage),
        "DeadLetterPage" => page!(super::DeadLetterRow),
        "DeadLetterRow" => add::<super::DeadLetterRow>(components),
        "ThreadPage" => page!(super::ThreadListItem),
        "ChannelPage" => page!(crate::ChannelEntry),
        "ThreadLinks" => add_named::<Vec<super::ThreadLink>>(name, components),
        "MessageReactions" => add_named::<super::MessageReactions>(name, components),
        "BoardPage" => page!(crate::Board),
        "TaskPage" => page!(crate::Task),
        "BoardQuestionPage" => page!(crate::OpenQuestion),
        "QueuePage" => page!(crate::TaskDue),
        "TaskHistoryPage" => add::<super::TaskHistoryPage>(components),
        "TaskHistoryItem" => add::<super::TaskHistoryItem>(components),
        "TrailPage" => page!(crate::SavedTrail),
        "TrailTipPage" => page!(crate::RankedTip),
        "TrailRatingPage" => page!(crate::TrailRating),
        "TrailRunPage" => page!(crate::TrailRun),
        "TrailJournalPage" => page!(crate::JournalEntry),
        "TrailRunPending" => add::<super::TrailRunPending>(components),
        "TrailMapPlace" => add::<super::TrailMapPlace>(components),
        "TrailMapProposalPage" => page!(super::TrailMapProposal),
        "ColonyPage" => page!(crate::ColonyEntry),
        "AdminOrderPage" => page!(crate::AdminOrderItem),
        "MovePage" => page!(crate::Move),
        "HumanPage" => page!(crate::HumanEntry),
        "IdentityPage" => page!(crate::AntIdentity),
        "MachinePage" => add::<super::MachinePage>(components),
        "AntQueue" => add::<super::AntQueue>(components),
        "AntSharedSettings" => add::<super::AntSharedSettings>(components),
        "RegistrationPage" => page!(super::RegistrationPending),
        "DeviceKeyPage" => page!(super::DeviceEntry),
        "SpendPage" => add_named::<super::SpendPage>(name, components),
        "AccountHandle" => add_named::<crate::accounts::SignedRecord<crate::accounts::HandleEntry>>(name, components),
        "AccountColony" => add_named::<crate::accounts::SignedRecord<crate::accounts::ColonyEntry>>(name, components),
        "AccountMembership" => {
            add_named::<crate::accounts::SignedRecord<crate::accounts::ColonyMembership>>(name, components);
        }
        "ServiceCreds" => add_named::<crate::accounts::SignedRecord<crate::accounts::ServiceCreds>>(name, components),
        _ => wire(name, components),
    }
}

fn wire(name: &str, components: &mut BTreeMap<String, Value>) {
    macro_rules! wire { ($($name:literal => $ty:ty),* $(,)?) => { match name { $($name => add::<$ty>(components),)* _ => panic!("unregistered wire schema {name}"), } }; }
    wire! {
            "Message" => super::Message, "WritableMessage" => super::WritableMessage,
            "DeadLetter" => crate::DeadLetter,
            "QueueOperation" => super::QueueOperation, "QueueOperationReply" => super::QueueOperationReply,
            "Envelope" => crate::Envelope, "TaskRequest" => crate::TaskRequest, "TaskReadRequest" => crate::TaskReadRequest,
            "TaskReadReply" => crate::TaskReadReply, "TaskReply" => crate::TaskReply, "Task" => crate::Task,
            "Board" => crate::Board, "BoardWrite" => crate::BoardWrite, "ReadMarker" => crate::ReadMarker,
            "ChannelReadMarkers" => crate::ChannelReadMarkers, "ThreadLink" => super::ThreadLink,
            "AdminOrder" => crate::AdminOrder,
            "AdminOutcome" => crate::AdminOutcome, "ChannelAdminRequest" => crate::ChannelAdminRequest,
            "ChannelAdminReply" => crate::ChannelAdminReply, "TeamAdminRequest" => crate::TeamAdminRequest,
            "TeamAdminReply" => crate::TeamAdminReply, "TeamAdminOutcome" => crate::TeamAdminOutcome,
            "ReactionsRequest" => crate::ReactionsRequest,
            "ReactionsReply" => crate::ReactionsReply, "QueueRequest" => crate::QueueRequest,
            "QueueReply" => crate::QueueReply, "QueuedMessage" => crate::QueuedMessage,
            "MemoriesRequest" => crate::MemoriesRequest, "MemoriesReply" => crate::MemoriesReply,
            "LoginRequest" => crate::LoginRequest, "LoginReply" => crate::LoginReply,
            "RenewRequest" => crate::RenewRequest, "RenewReply" => crate::RenewReply,
            "TrailRequest" => crate::TrailRequest, "TrailReply" => crate::TrailReply,
            "SaveTrailRequest" => crate::SaveTrailRequest, "SaveTrailReply" => crate::SaveTrailReply,
            "TrailScriptRequest" => super::TrailScriptRequest,
            "SavedTrail" => crate::SavedTrail, "TrailRun" => crate::TrailRun, "TrailTip" => crate::TrailTip,
            "TrailMapPage" => super::TrailMapPage, "TrailMapMarkRequest" => super::TrailMapMarkRequest,
            "TrailMapMarkReply" => super::TrailMapMarkReply, "TrailMapPlaceRequest" => super::TrailMapPlaceRequest,
            "TrailMapPlaceActionRequest" => super::TrailMapPlaceActionRequest,
            "TrailMapPlaceReply" => super::TrailMapPlaceReply, "TrailRateRequest" => super::TrailRateRequest,
            "TrailRateReply" => super::TrailRateReply, "TipRetireRequest" => super::TipRetireRequest,
            "ThreadTrailRuns" => super::ThreadTrailRuns,
            "ColonyEntry" => crate::ColonyEntry, "HumanEntry" => crate::HumanEntry, "TeamDirectory" => crate::TeamDirectory,
            "AntIdentity" => crate::AntIdentity, "Moves" => crate::Moves, "AvatarRequest" => crate::AvatarRequest,
            "ChannelEntry" => crate::ChannelEntry, "ChannelWrite" => crate::ChannelWrite, "MachineRecord" => crate::MachineRecord,
            "ThreadTitle" => crate::ThreadTitle, "ThreadSummary" => crate::ThreadSummary,
            "ThreadMetadata" => super::ThreadMetadata, "NotifyPrefs" => crate::NotifyPrefs,
            "ColonySettings" => crate::ColonySettings, "Attachment" => crate::Attachment,
            "Reminders" => crate::Reminders, "ThreadSnoozes" => crate::ThreadSnoozes,
            "ThreadMarks" => crate::ThreadMarks, "ThreadDone" => crate::ThreadDone, "ThreadState" => super::ThreadState,
            "ThreadStateBody" => super::ThreadStateBody,
            "MilestoneSnapshot" => crate::MilestoneSnapshot, "MilestoneListSnapshot" => crate::MilestoneListSnapshot,
            "DeviceRevocation" => crate::DeviceRevocation, "ForgeEvent" => crate::forge::ForgeEvent,
            "ForgeState" => super::ForgeState, "WebRedemption" => super::WebRedemption,
            "WebCredentials" => super::WebCredentials, "Health" => super::Health, "DeviceEntry" => super::DeviceEntry,
            "RegistrationDecision" => super::RegistrationDecision, "Decision" => super::Decision,
            "Lifecycle" => super::Lifecycle,
    }
}

fn path_parameters(path: &str) -> Vec<Value> {
    path.split('/')
        .filter_map(|part| part.strip_prefix('{')?.strip_suffix('}'))
        .map(|name| {
            if name == "id" && path.contains("/dead/{id}/") {
                json!({"name":name,"in":"path","required":true,"schema":{"type":"integer","minimum":1}})
            } else {
                json!({"name":name,"in":"path","required":true,"schema":{"type":"string"}})
            }
        })
        .collect()
}

fn operation_id(method: &str, path: &str) -> String {
    let mut id = method.to_ascii_lowercase();
    for part in path.split('/').skip(2) {
        if part.is_empty() {
            continue;
        }
        id.push('_');
        let part = part.trim_matches(['{', '}']).replace('-', "_");
        id.push_str(&part);
    }
    id
}

fn responses(answer: &str, errors: &[ErrorCode]) -> Value {
    let mut responses = json!({"200":{"description":"Success","content":{"application/json":{"schema":{"$ref":format!("#/components/schemas/{answer}")}}}}});
    for code in ErrorCode::ALL.iter().filter(|code| errors.contains(code)) {
        let status = code.status().to_string();
        if let Some(existing) = responses.get_mut(&status) {
            let mut codes =
                existing["x-ants-codes"].as_array().cloned().unwrap_or_else(|| vec![existing["x-ants-code"].clone()]);
            codes.push(json!(code.name()));
            existing["x-ants-codes"] = json!(codes);
        } else {
            responses[&status] = json!({"description":"Problem","content":{"application/problem+json":{"schema":{"$ref":"#/components/schemas/Problem"}}},"x-ants-code":code.name()});
        }
    }
    for status in ["429", "503"] {
        if let Some(response) = responses.get_mut(status) {
            response["headers"] = json!({"Retry-After":{"schema":{"type":"integer","minimum":0},"description":"Seconds before retrying"}});
        }
    }
    responses
}

impl EntityKind {
    const ALL: &[Self] = &[
        Self::Message,
        Self::ReadMarker,
        Self::ChannelReadMarkers,
        Self::Reaction,
        Self::ThreadState,
        Self::Home,
        Self::Task,
        Self::Board,
        Self::Queue,
        Self::Milestone,
        Self::Trail,
        Self::TrailRun,
        Self::TrailProgress,
        Self::TrailTip,
        Self::Ant,
        Self::Human,
        Self::Identity,
        Self::Team,
        Self::Channel,
        Self::Machine,
        Self::Settings,
        Self::AdminOrder,
        Self::Moves,
        Self::Revocation,
        Self::Forge,
        Self::Device,
        Self::AccountHandle,
        Self::AccountColony,
        Self::AccountMembership,
        Self::ServiceCreds,
        Self::Lifecycle,
    ];

    fn schema(self) -> &'static str {
        match self {
            Self::Message => "Message",
            Self::ReadMarker => "ReadMarker",
            Self::ChannelReadMarkers => "ChannelReadMarkers",
            Self::Reaction => "ReactionEntry",
            Self::ThreadState => "ThreadStateBody",
            Self::Home => "Home",
            Self::Task => "Task",
            Self::Board => "Board",
            Self::Queue => "TaskDue",
            Self::Milestone => "MilestoneSnapshot",
            Self::Trail => "SavedTrail",
            Self::TrailRun => "TrailRun",
            Self::TrailProgress => "StatusEvent",
            Self::TrailTip => "TrailTip",
            Self::Ant => "ColonyEntry",
            Self::Human => "HumanEntry",
            Self::Identity => "AntIdentity",
            Self::Team => "TeamDirectory",
            Self::Channel => "ChannelEntry",
            Self::Machine => "MachineRecord",
            Self::Settings => "ColonySettings",
            Self::AdminOrder => "AdminOutcome",
            Self::Moves => "Moves",
            Self::Revocation => "DeviceRevocation",
            Self::Forge => "ForgeEvent",
            Self::Device => "DeviceEntry",
            Self::AccountHandle => "AccountHandle",
            Self::AccountColony => "AccountColony",
            Self::AccountMembership => "AccountMembership",
            Self::ServiceCreds => "ServiceCreds",
            Self::Lifecycle => "Lifecycle",
        }
    }
}

fn kinds(scope: &str) -> Vec<EntityKind> {
    use EntityKind::*;
    match scope.split(':').next().unwrap_or(scope) {
        "messages" | "thread" | "channel" | "inbox" => vec![Message],
        "read-marks" => vec![ReadMarker, ChannelReadMarkers],
        "reactions" => vec![Reaction],
        "thread-states" => vec![ThreadState],
        "board" | "task" => vec![Task],
        "boards" => vec![Board],
        "queue" => vec![Queue],
        "milestones" | "milestone" => vec![Milestone],
        "trail-runs" | "trail-run" => vec![TrailRun, TrailProgress],
        "colony" => vec![Ant, Human, Machine, Settings],
        "humans" => vec![Human],
        "identities" => vec![Identity],
        "teams" => vec![Team],
        "channels" => vec![Channel],
        "admin" => vec![AdminOrder, Moves],
        "revocations" => vec![Revocation],
        "home" => vec![Home],
        "accounts-directory" => vec![AccountHandle, AccountColony, AccountMembership, ServiceCreds, Lifecycle],
        _ => vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_identical_components_are_allowed() {
        let mut components = BTreeMap::new();
        insert_component(&mut components, "Type", json!({"type":"string"}));
        insert_component(&mut components, "Type", json!({"type":"string"}));
        assert_eq!(components.len(), 1);
    }

    #[test]
    #[should_panic(expected = "conflicting schema definitions for Type")]
    fn distinct_components_with_the_same_name_are_rejected() {
        let mut components = BTreeMap::new();
        insert_component(&mut components, "Type", json!({"type":"string"}));
        insert_component(&mut components, "Type", json!({"type":"integer"}));
    }
}
