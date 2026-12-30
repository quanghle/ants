//! Tests of a client's reads and writes over a transport in memory ([`Server`]), which stores, acks and answers as
//! a nats-server with JetStream does for what a human's client asks: a window read page by page with what a reader
//! skips and refuses, a send with its owner's record and the stream's ack, the read marker moved by compare-and-set
//! against another device, and what is heard live.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::time::Duration;

use ants_proto::{NoticeKind, Role, StatusUpdate};
use data_encoding::BASE64URL_NOPAD;
use futures::executor::block_on;
use nkeys::KeyPair;

use super::*;
use crate::api::{Api, ApiError, BusAdapter, Events, HttpAnswer, HttpRequest, Pending};
use crate::entry::Kind;
use crate::error::ErrorKind;
use crate::p;
use crate::sealed::State;

fn public_trail_held_change() -> ants_proto::HeldChange {
    use ants_proto::{ChangeKind, HeldChange, RouteChange, ThreadId};
    HeldChange {
        call: 3,
        by: p("dev"),
        thread: ThreadId::generate(),
        change: RouteChange {
            kind: ChangeKind::SwitchAndReturn,
            trail: Some("fix".parse().unwrap()),
            at: Some("patch".into()),
            state: None,
            return_at: Some("back".into()),
            reason: "held reason".into(),
            run: None,
        },
        answer: None,
    }
}

#[test]
fn public_trail_details_keep_typed_paths_pages_and_missing_runs() {
    use ants_proto::api::{TrailMapPlace, TrailRunPending};
    use ants_proto::{CallAnswer, HeldChange, JournalEntry, RunId, TrailFunction};

    let held = public_trail_held_change();
    struct Http(Rc<RefCell<Vec<HttpRequest>>>, HeldChange);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let body = if request.path.contains("019a7d2e-0000-7000-8000-000000000099") {
                return Box::pin(async move {
                    Ok(HttpAnswer::new(404, br#"{"code":"not_found","title":"not found","status":404}"#.to_vec()))
                });
            } else if request.path.ends_with("/journal") {
                serde_json::to_vec(&serde_json::json!({"items":[{"call":1,"function":"agent","args":{},"answer":{"ok":1}}],"next_cursor":"next"})).unwrap()
            } else if request.path.ends_with("cursor=next") && request.path.contains("journal") {
                serde_json::to_vec(
                    &serde_json::json!({"items":[{"call":2,"function":"agent","args":{},"answer":{"ok":2}}]}),
                )
                .unwrap()
            } else if request.path.ends_with("/children") {
                br#"{"items":[]}"#.to_vec()
            } else if request.path.ends_with("/pending") {
                serde_json::to_vec(&TrailRunPending { changes: vec![self.1.clone()], ..Default::default() }).unwrap()
            } else {
                serde_json::to_vec(&TrailMapPlace {
                    place: "demo@fix".parse().unwrap(),
                    description: "fix it".into(),
                    tips: vec![],
                    proposals: vec![],
                })
                .unwrap()
            };
            Box::pin(async move { Ok(HttpAnswer::new(200, body)) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no bus")
        }
    }
    let calls = Rc::new(RefCell::new(Vec::new()));
    let client = Client::new(
        Rc::new(Http(calls.clone(), held.clone())),
        Session {
            human: p("alice"),
            domain: None,
            account: Some("A".into()),
            name: "cli".into(),
            capabilities: crate::device::Capabilities::all(),
            web: true,
        },
    );
    let run = RunId::generate();
    let journal = block_on(client.trail_journal(&run)).unwrap().unwrap();
    assert_eq!(
        journal,
        vec![
            JournalEntry {
                call: 1,
                function: TrailFunction::Agent,
                args: serde_json::json!({}),
                answer: CallAnswer::Ok(serde_json::json!(1))
            },
            JournalEntry {
                call: 2,
                function: TrailFunction::Agent,
                args: serde_json::json!({}),
                answer: CallAnswer::Ok(serde_json::json!(2))
            },
        ]
    );
    assert!(block_on(client.trail_children(&run)).unwrap().unwrap().is_empty());
    assert_eq!(
        block_on(client.trail_pending(&run)).unwrap(),
        Some(TrailRunPending { changes: vec![held], ..Default::default() })
    );
    assert_eq!(
        block_on(client.trail_map_place(&"demo@fix".parse().unwrap(), Some("bug"))).unwrap().unwrap().description,
        "fix it"
    );
    assert_eq!(
        calls.borrow().iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
        [
            format!("/v1/colonies/A/trail-runs/{run}/journal"),
            format!("/v1/colonies/A/trail-runs/{run}/journal?cursor=next"),
            format!("/v1/colonies/A/trail-runs/{run}/children"),
            format!("/v1/colonies/A/trail-runs/{run}/pending"),
            "/v1/colonies/A/trail-map/places/demo%40fix?outcome=bug".to_owned(),
        ]
    );
    let missing = "019a7d2e-0000-7000-8000-000000000099".parse().unwrap();
    assert!(block_on(client.trail_pending(&missing)).unwrap().is_none());
}

#[test]
fn public_http_board_questions_and_ranked_tips_follow_all_pages_without_bus() {
    #[derive(Default)]
    struct Http(Rc<RefCell<Vec<HttpRequest>>>);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let body = if request.path.contains("cursor=next") {
                br#"{"items":[]}"#.to_vec()
            } else if request.path.contains("cursor=repeat") {
                br#"{"items":[],"next_cursor":"repeat"}"#.to_vec()
            } else if request.path.contains("cursor=missing") {
                return Box::pin(async { Ok(HttpAnswer::new(404, br#"{"code":"not_found"}"#.to_vec())) });
            } else if request.path.contains("missing") {
                br#"{"items":[],"next_cursor":"missing"}"#.to_vec()
            } else if request.path.contains("repeat") {
                br#"{"items":[],"next_cursor":"repeat"}"#.to_vec()
            } else {
                br#"{"items":[],"next_cursor":"next"}"#.to_vec()
            };
            Box::pin(async move { Ok(HttpAnswer::new(200, body)) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no bus")
        }
    }
    let http = Http::default();
    let calls = http.0.clone();
    let client = Client::new(
        Rc::new(http),
        Session {
            human: p("alice"),
            domain: None,
            account: Some("A".into()),
            name: "cli".into(),
            capabilities: crate::device::Capabilities::all(),
            web: false,
        },
    );
    assert!(block_on(client.board_questions(&"ants".parse().unwrap())).unwrap().is_empty());
    assert!(block_on(client.trail_tips(&"review".parse().unwrap(), Some("key & one"), true)).unwrap().is_empty());
    assert!(block_on(client.trail_tips(&"repeat".parse().unwrap(), None, false)).is_err());
    assert!(block_on(client.board_questions(&"missing".parse().unwrap())).is_err());
    assert_eq!(
        calls.borrow().iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
        [
            "/v1/colonies/A/boards/ants/questions",
            "/v1/colonies/A/boards/ants/questions?cursor=next",
            "/v1/colonies/A/trails/review/tips?key=key%20%26%20one&all=true",
            "/v1/colonies/A/trails/review/tips?key=key%20%26%20one&all=true&cursor=next",
            "/v1/colonies/A/trails/repeat/tips",
            "/v1/colonies/A/trails/repeat/tips?cursor=repeat",
            "/v1/colonies/A/boards/missing/questions",
            "/v1/colonies/A/boards/missing/questions?cursor=missing",
        ]
    );
}

#[test]
fn public_trail_map_proposals_follow_pages_and_preserve_failures() {
    use ants_proto::api::TrailMapProposal;
    use serde_json::json;

    struct Http(Rc<RefCell<Vec<HttpRequest>>>, bool);
    impl Api for Http {
        fn http(&self) -> bool {
            self.1
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let (status, value) = if request.path.contains("outcome=missing") {
                (404, json!({"type":"about:blank","code":"not_found","title":"not found","status":404}))
            } else if request.path.contains("outcome=failed") {
                (503, json!({"type":"about:blank","code":"unavailable","title":"unavailable","status":503}))
            } else if request.path.contains("outcome=repeat") {
                (200, json!({"items":[],"next_cursor":"repeat"}))
            } else if request.path.contains("cursor=next") {
                (200, json!({"items":[]}))
            } else {
                let item = TrailMapProposal {
                    ant: p("nav"),
                    dream: 3,
                    proposal: ants_proto::MapProposal {
                        finding: "3.1".into(),
                        kind: ants_proto::ProposalKind::Pave,
                        places: vec!["removed@fix".parse().unwrap()],
                        summary: "script it".into(),
                        state: ants_proto::ProposalState::Proposed,
                        reason: Some("because".into()),
                        since: "2026-01-01T00:00:00Z".parse().unwrap(),
                        humans: true,
                    },
                };
                (200, json!({"items":[item],"next_cursor":"next"}))
            };
            Box::pin(async move { Ok(HttpAnswer::new(status, serde_json::to_vec(&value).unwrap())) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no bus")
        }
    }
    let calls = Rc::new(RefCell::new(Vec::new()));
    let client = Client::new(
        Rc::new(Http(calls.clone(), true)),
        Session {
            human: p("alice"),
            domain: None,
            account: Some("A".into()),
            name: "cli".into(),
            capabilities: crate::device::Capabilities::all(),
            web: true,
        },
    );
    let all = block_on(client.trail_map_proposals(None, None)).unwrap();
    assert_eq!((all.len(), all[0].ant.as_str(), all[0].dream), (1, "nav", 3));
    assert_eq!(all[0].proposal.state, ants_proto::ProposalState::Proposed);
    assert_eq!(all[0].proposal.places[0].to_string(), "removed@fix");
    let from = crate::trails::map::Leaving::Place("demo@fix".parse().unwrap());
    assert_eq!(block_on(client.trail_map_proposals(Some(&from), Some("bug & more"))).unwrap(), all);
    assert_eq!(block_on(client.trail_map_proposals(Some(&crate::trails::map::Leaving::Start), None)).unwrap(), all);
    assert!(matches!(
        block_on(client.trail_map_proposals(None, Some("failed"))).unwrap_err().kind,
        ErrorKind::Api(ApiError::Problem(problem)) if problem.problem.code == ants_proto::api::ErrorCode::Unavailable
    ));
    assert!(matches!(
        block_on(client.trail_map_proposals(None, Some("missing"))).unwrap_err().kind,
        ErrorKind::Api(ApiError::Problem(problem)) if problem.problem.code == ants_proto::api::ErrorCode::NotFound
    ));
    assert!(block_on(client.trail_map_proposals(None, Some("repeat"))).is_err());
    let bus = Client::new(Rc::new(Http(calls.clone(), false)), client.session().clone());
    assert!(matches!(
        block_on(bus.trail_map_proposals(None, None)).unwrap_err().kind,
        ErrorKind::Invalid(reason) if reason == "trail map proposals require HTTP"
    ));
    assert_eq!(
        calls.borrow().iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
        [
            "/v1/colonies/A/trail-map/proposals",
            "/v1/colonies/A/trail-map/proposals?cursor=next",
            "/v1/colonies/A/trail-map/proposals?from=demo%40fix&outcome=bug%20%26%20more",
            "/v1/colonies/A/trail-map/proposals?from=demo%40fix&outcome=bug%20%26%20more&cursor=next",
            "/v1/colonies/A/trail-map/proposals?from=start",
            "/v1/colonies/A/trail-map/proposals?from=start&cursor=next",
            "/v1/colonies/A/trail-map/proposals?outcome=failed",
            "/v1/colonies/A/trail-map/proposals?outcome=missing",
            "/v1/colonies/A/trail-map/proposals?outcome=repeat",
            "/v1/colonies/A/trail-map/proposals?outcome=repeat&cursor=repeat",
        ]
    );
}

#[test]
fn public_http_client_routes_task_and_team_reads_without_bus_operations() {
    #[derive(Default)]
    struct Http(Rc<RefCell<Vec<HttpRequest>>>);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }

        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let body = if request.path.ends_with("/teams") {
                serde_json::to_vec(&ants_proto::TeamDirectory::default()).unwrap()
            } else if request.path.ends_with("/ants") {
                br#"{"items":[],"next_cursor":"next"}"#.to_vec()
            } else {
                b"{\"items\":[]}".to_vec()
            };
            Box::pin(async move { Ok(HttpAnswer::new(200, body).header("ETag", "\"7\"")) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("public reads must not subscribe to the bus")
        }
    }
    let http = Http::default();
    let calls = http.0.clone();
    let client = Client::new(
        Rc::new(http),
        Session {
            human: p("alice"),
            domain: None,
            account: Some("A".into()),
            name: "cli".into(),
            capabilities: crate::device::Capabilities::all(),
            web: false,
        },
    );
    block_on(client.connect()).unwrap();
    assert!(block_on(client.boards()).unwrap().is_empty());
    let teams = block_on(client.teams()).unwrap();
    assert!(teams.directory.teams.is_empty());
    assert_eq!(teams.revision, 7);
    assert!(block_on(client.colony()).unwrap().is_empty());
    assert_eq!(
        calls.borrow().iter().map(|r| r.path.as_str()).collect::<Vec<_>>(),
        ["/v1/colonies/A/boards", "/v1/colonies/A/teams", "/v1/colonies/A/ants", "/v1/colonies/A/ants?cursor=next"]
    );
}

#[test]
fn public_http_team_owner_and_repair_keep_revisions_and_typed_refusals() {
    use ants_proto::{TeamAdminOutcome, TeamAdminReply, TeamAdminRequest, TeamOp, TeamRefusal};

    struct Http(Rc<RefCell<Vec<HttpRequest>>>);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let answer = if request.method == "GET" && request.path.ends_with("/teams/repair") {
                HttpAnswer::new(
                    200,
                    serde_json::to_vec(&TeamAdminOutcome::Repair {
                        last: 12,
                        broken: vec!["member listed twice".to_owned()],
                        applied: false,
                    })
                    .unwrap(),
                )
            } else if request.method == "GET" {
                HttpAnswer::new(200, serde_json::to_vec(&ants_proto::TeamDirectory::default()).unwrap())
                    .header("ETag", "\"12\"")
            } else {
                assert_eq!(
                    request.headers.iter().find(|(name, _)| name == "Idempotency-Key").unwrap().1,
                    serde_json::from_slice::<TeamAdminRequest>(&request.body).unwrap().id.to_string()
                );
                let asked: TeamAdminRequest = serde_json::from_slice(&request.body).unwrap();
                assert_eq!(asked.last, 12);
                let outcome = match &asked.ops[0] {
                    TeamOp::SetOwner { owner } if owner.as_str() == "ghost" => {
                        let problem = ants_proto::api::Problem::new(ants_proto::api::ErrorCode::Refused);
                        let problem = ants_proto::api::Problem {
                            refusal: Some(ants_proto::api::Refusal::Team {
                                reason: TeamRefusal::UnknownHuman { name: p("ghost") },
                            }),
                            ..problem
                        };
                        return Box::pin(
                            async move { Ok(HttpAnswer::new(409, serde_json::to_vec(&problem).unwrap())) },
                        );
                    }
                    TeamOp::Repair { apply: true } => TeamAdminOutcome::Repair {
                        last: 13,
                        broken: vec!["member listed twice".to_owned()],
                        applied: true,
                    },
                    _ => TeamAdminOutcome::Applied { last: 12, changed: Vec::new() },
                };
                HttpAnswer::new(
                    200,
                    serde_json::to_vec(&TeamAdminReply { request_id: asked.id, ant: asked.ant, outcome }).unwrap(),
                )
            };
            Box::pin(async move { Ok(answer) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no stream")
        }
    }
    let calls = Rc::new(RefCell::new(Vec::new()));
    let client = Client::new(
        Rc::new(Http(calls.clone())),
        Session {
            human: p("alice"),
            domain: None,
            account: Some("A".into()),
            name: "cli".into(),
            capabilities: crate::device::Capabilities::all(),
            web: false,
        },
    );
    let request = TeamAdminRequest::new(p("alice"), p("eng"), vec![TeamOp::SetOwner { owner: p("ghost") }], 12);
    assert_eq!(
        block_on(client.team_admin(request)),
        Err(crate::teams::TeamError::Refused(TeamRefusal::UnknownHuman { name: p("ghost") }))
    );
    let preview = block_on(client.team_repair(false)).unwrap();
    assert!(matches!(preview, TeamAdminOutcome::Repair { last: 12, applied: false, .. }));
    let applied = block_on(client.team_repair(true)).unwrap();
    assert!(matches!(applied, TeamAdminOutcome::Repair { last: 13, applied: true, .. }));
    let calls = calls.borrow();
    assert_eq!(
        calls.iter().map(|request| (request.method.as_str(), request.path.as_str())).collect::<Vec<_>>(),
        [
            ("POST", "/v1/colonies/A/teams"),
            ("GET", "/v1/colonies/A/teams/repair"),
            ("GET", "/v1/colonies/A/teams/repair"),
            ("POST", "/v1/colonies/A/teams/repair"),
        ]
    );
}

#[test]
fn public_http_pages_fail_on_later_404_or_repeated_cursor() {
    struct Http(bool);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            let status = if request.path.contains("cursor=") && self.0 { 404 } else { 200 };
            Box::pin(async move { Ok(HttpAnswer::new(status, br#"{"items":[],"next_cursor":"next"}"#.to_vec())) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no stream")
        }
    }
    for missing in [true, false] {
        let client = Client::new(
            Rc::new(Http(missing)),
            Session {
                human: p("alice"),
                domain: None,
                account: Some("A".into()),
                name: "cli".into(),
                capabilities: crate::device::Capabilities::all(),
                web: false,
            },
        );
        let error = block_on(client.boards()).unwrap_err();
        assert!(matches!(error.kind, ErrorKind::Invalid(_)));
        assert!(error.to_string().contains(if missing { "not found" } else { "repeated" }));
    }
}

#[test]
fn public_http_task_reads_the_history_pages_and_refuses_repeated_or_missing_pages() {
    use ants_proto::{Task, TaskChange, TaskDraft, TaskEvent, api::TaskHistoryPage};
    struct Http {
        requests: Rc<RefCell<Vec<String>>>,
        failure: Option<&'static str>,
    }
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.requests.borrow_mut().push(request.path.clone());
            let second = request.path.contains("cursor=");
            if self.failure == Some("missing") && second {
                return Box::pin(async { Ok(HttpAnswer::new(404, b"{}".to_vec())) });
            }
            let event = |change| TaskEvent {
                task: "demo-a".parse().unwrap(),
                by: p("alice"),
                at: "2026-12-23T12:00:00Z".parse().unwrap(),
                fence: None,
                request: None,
                change,
            };
            let first = event(TaskChange::Created { draft: TaskDraft::new("first", 2) });
            let task = Task::apply(None, &first).unwrap();
            let second_event = event(TaskChange::Noted { note: "later".into() });
            let task = Task::apply(Some(&task), &second_event).unwrap();
            let page = TaskHistoryPage {
                task,
                last: 2,
                items: if second { vec![(2, second_event.clone()).into()] } else { vec![(1, first.clone()).into()] },
                events: if second { vec![(2, second_event)] } else { vec![(1, first)] },
                next_cursor: if !second || self.failure == Some("repeat") { Some("next".into()) } else { None },
            };
            Box::pin(async move { Ok(HttpAnswer::new(200, serde_json::to_vec(&page).unwrap())) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no stream")
        }
    }
    for failure in [None, Some("missing"), Some("repeat")] {
        let requests = Rc::new(RefCell::new(Vec::new()));
        let client = Client::new(
            Rc::new(Http { requests: requests.clone(), failure }),
            Session {
                human: p("alice"),
                domain: None,
                account: Some("A".into()),
                name: "cli".into(),
                capabilities: crate::device::Capabilities::all(),
                web: false,
            },
        );
        let id = "demo-a".parse().unwrap();
        let result = block_on(client.task(&id));
        match failure {
            None => {
                let history = result.unwrap().unwrap();
                assert_eq!(history.task.id, id);
                assert_eq!(history.last, 2);
                assert!(!history.history_unavailable);
                assert_eq!(history.events.iter().map(|(seq, _)| *seq).collect::<Vec<_>>(), [1, 2]);
            }
            Some("missing") => assert!(result.unwrap_err().to_string().contains("not found")),
            Some("repeat") => assert!(result.unwrap_err().to_string().contains("repeated")),
            _ => unreachable!(),
        }
        assert_eq!(
            *requests.borrow(),
            ["/v1/colonies/A/tasks/demo-a/history", "/v1/colonies/A/tasks/demo-a/history?cursor=next"]
        );
    }
}

#[test]
fn public_http_send_stores_attachments_before_publishing_the_envelope() {
    #[derive(Default)]
    struct Http(Rc<RefCell<Vec<HttpRequest>>>);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let body = if request.path.ends_with("/messages") {
                let message: ants_proto::api::WritableMessage = serde_json::from_slice(&request.body).unwrap();
                serde_json::to_vec(&message).unwrap()
            } else {
                b"{}".to_vec()
            };
            Box::pin(async move { Ok(HttpAnswer::new(200, body)) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no stream")
        }
    }
    let http = Http::default();
    let calls = http.0.clone();
    let client = Client::new(
        Rc::new(http),
        Session {
            human: p("alice"),
            domain: None,
            account: Some("A".into()),
            name: "cli".into(),
            capabilities: crate::device::Capabilities::all(),
            web: false,
        },
    );
    let attachment = ants_proto::Attachment::new("a.txt", "text/plain", 3, "0".repeat(64)).unwrap();
    let sent = block_on(client.send_with_attachments(
        Send { to: Some(p("dev-a")), text: "x".into(), ..Send::default() },
        vec![(attachment.clone(), b"abc".to_vec())],
    ))
    .unwrap();
    assert_eq!(sent.envelope.attachments.as_slice(), std::slice::from_ref(&attachment));
    let requests = calls.borrow();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].path.contains("attachments?id="));
    assert!(requests[0].path.contains("message=ants.inbox.dev-a.alice"));
    assert_eq!(requests[0].body, b"abc");
    assert_eq!(requests[0].headers.iter().find(|(k, _)| k == "Idempotency-Key").unwrap().1, attachment.id.to_string());
    assert!(requests[1].path.ends_with("/messages"));
}

#[test]
fn public_http_send_refuses_to_publish_after_attachment_failure_and_reuses_prepared_ids() {
    struct Http(Rc<RefCell<Vec<HttpRequest>>>, bool);
    impl Api for Http {
        fn http(&self) -> bool {
            true
        }
        fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
            self.0.borrow_mut().push(request.clone());
            let fail = self.1 && request.path.contains("attachments?");
            let body = if request.path.ends_with("/messages") { request.body } else { Vec::new() };
            Box::pin(async move { Ok(HttpAnswer::new(if fail { 503 } else { 200 }, body)) })
        }
        fn stream(&self, _: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
            panic!("no stream")
        }
    }
    let calls = Rc::new(RefCell::new(Vec::new()));
    let client = |fail| {
        Client::new(
            Rc::new(Http(calls.clone(), fail)),
            Session {
                human: p("alice"),
                domain: None,
                account: Some("A".into()),
                name: "cli".into(),
                capabilities: crate::device::Capabilities::all(),
                web: false,
            },
        )
    };
    let envelope = sending::compose(
        &p("alice"),
        p("bob"),
        Send { id: Some(Uuid::now_v7()), text: "private".into(), ..Send::default() },
    )
    .unwrap();
    let attachment = ants_proto::Attachment::new("a.txt", "text/plain", 3, "0".repeat(64)).unwrap();
    assert!(
        block_on(client(true).http_send_envelope(envelope.clone(), vec![(attachment.clone(), b"abc".to_vec())]))
            .is_err()
    );
    assert_eq!(calls.borrow().len(), 1);
    assert!(calls.borrow()[0].path.contains("attachments?"));
    calls.borrow_mut().clear();
    for _ in 0..2 {
        assert_eq!(
            block_on(client(false).http_send_envelope(envelope.clone(), vec![(attachment.clone(), b"abc".to_vec())]))
                .unwrap()
                .id,
            envelope.id
        );
    }
    let calls = calls.borrow();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[0].path, calls[2].path);
    assert_eq!(calls[1].body, calls[3].body);
}

/// A message a stream of the [`Server`] stored.
struct Kept {
    stream: String,
    seq: u64,
    subject: String,
    headers: Vec<(String, String)>,
    payload: Vec<u8>,
    /// When the stream stored it, by default a second of 2026-11-20 10:00 told by its sequence.
    time: Option<String>,
}

#[derive(Default)]
struct Inner {
    connected: Vec<Connect>,
    kept: Vec<Kept>,
    /// The subscriptions, each a subject and where its messages wait.
    subscribed: Vec<(String, Rc<RefCell<VecDeque<Message>>>)>,
    /// The subjects of every direct get and publish asked for, in order.
    asked: Vec<String>,
    unavailable: Option<String>,
    /// What another device does to the read marker of `alice` right after it is next read.
    racing: VecDeque<ReadMarker>,
    /// The time the next message stored is stored at, once.
    next_time: Option<String>,
    /// How many messages the batched direct gets of the streams answered with.
    served: std::cell::Cell<usize>,
}

/// A server in memory: the `ANTS` stream over `ants.>`, a stream per bucket over `$KV.<bucket>.>`, of which the
/// owners' keeps the first message per subject, and core subscriptions. Its JetStream is in the domain `hub`.
#[derive(Clone, Default)]
struct Server(Rc<RefCell<Inner>>);

const API: &str = "$JS.hub.API.";

fn matches(pattern: &str, subject: &str) -> bool {
    let (mut pattern, mut subject) = (pattern.split('.'), subject.split('.'));
    loop {
        match (pattern.next(), subject.next()) {
            (Some(">"), Some(_)) => return true,
            (Some(want), Some(token)) if want == "*" || want == token => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn stream_of(subject: &str) -> Option<String> {
    if subject.starts_with("ants.") {
        return Some("ANTS".to_owned());
    }
    let bucket = subject.strip_prefix("$KV.")?.split('.').next()?;
    Some(format!("KV_{bucket}"))
}

fn refusal(err_code: u32, description: &str) -> Vec<u8> {
    serde_json::json!({ "error": { "code": 400, "err_code": err_code, "description": description } })
        .to_string()
        .into_bytes()
}

impl Inner {
    fn deliver(&self, message: &Message) {
        for (pattern, queue) in &self.subscribed {
            if matches(pattern, &message.subject) {
                queue.borrow_mut().push_back(message.clone());
            }
        }
    }

    fn last_seq(&self, stream: &str) -> u64 {
        self.kept.iter().filter(|k| k.stream == stream).map(|k| k.seq).max().unwrap_or(0)
    }

    /// Store `message` as its stream would, answering with the ack or the refusal; none when no stream captures it.
    fn store(&mut self, message: &Message) -> Option<Vec<u8>> {
        let subject = message.subject.strip_prefix(API).unwrap_or(&message.subject).to_owned();
        let stream = stream_of(&subject)?;
        let on_subject = |k: &&Kept| k.stream == stream && k.subject == subject;
        let last = self.kept.iter().filter(on_subject).map(|k| k.seq).max().unwrap_or(0);
        if let Some(expected) = message.header_value("Nats-Expected-Last-Subject-Sequence")
            && expected.parse() != Ok(last)
        {
            return Some(refusal(10071, &format!("wrong last sequence: {last}")));
        }
        let id = message.header_value("Nats-Msg-Id");
        let same_id = |k: &Kept| {
            k.stream == stream && id.is_some() && k.headers.iter().any(|(n, v)| n == "Nats-Msg-Id" && Some(&**v) == id)
        };
        if let Some(first) = self.kept.iter().find(|k| same_id(k)) {
            let ack = serde_json::json!({ "stream": stream, "domain": "hub", "seq": first.seq, "duplicate": true });
            return Some(ack.to_string().into_bytes());
        }
        if stream == "KV_ants_owners" && last > 0 {
            return Some(refusal(10077, "maximum messages per subject exceeded"));
        }
        let seq = self.last_seq(&stream) + 1;
        let (headers, payload) = (message.headers.clone(), message.payload.clone());
        let time = self.next_time.take();
        self.kept.push(Kept { stream: stream.clone(), seq, subject, headers, payload, time });
        Some(serde_json::json!({ "stream": stream, "domain": "hub", "seq": seq }).to_string().into_bytes())
    }

    /// `kept` as a direct get answers with it on `reply`.
    fn got(kept: &Kept, reply: &str) -> Message {
        let mut answer = Message::new(reply, kept.payload.clone());
        answer.headers = kept.headers.clone();
        answer
            .header("Nats-Stream", kept.stream.clone())
            .header("Nats-Subject", kept.subject.clone())
            .header("Nats-Sequence", kept.seq.to_string())
            .header(
                "Nats-Time-Stamp",
                kept.time.clone().unwrap_or_else(|| format!("2026-11-20T10:00:{:02}Z", kept.seq % 60)),
            )
    }

    /// Answer a batched direct get of `stream` on its reply subject.
    fn batch(&self, stream: &str, get: &Message) {
        let request: serde_json::Value = serde_json::from_slice(&get.payload).unwrap();
        let reply = get.reply.as_deref().unwrap();
        let (from, filter) = (request["seq"].as_u64().unwrap_or(1), request["next_by_subj"].as_str().unwrap());
        let batch = request["batch"].as_u64().unwrap() as usize;
        let since = request["start_time"].as_str().map(|time| time.parse::<DateTime<Utc>>().unwrap());
        let stamp = |k: &Kept| {
            k.time
                .clone()
                .unwrap_or_else(|| format!("2026-11-20T10:00:{:02}Z", k.seq % 60))
                .parse::<DateTime<Utc>>()
                .unwrap()
        };
        let found: Vec<&Kept> = self
            .kept
            .iter()
            .filter(|k| k.stream == stream && k.seq >= from && matches(filter, &k.subject))
            .filter(|k| since.is_none_or(|since| stamp(k) >= since))
            .collect();
        if found.is_empty() {
            self.deliver(&Message { status: Some(404), ..Message::new(reply, "") });
            return;
        }
        for kept in found.iter().take(batch) {
            self.served.set(self.served.get() + 1);
            self.deliver(&Self::got(kept, reply));
        }
        let end = Message { status: Some(204), description: Some("EOB".into()), ..Message::new(reply, "") };
        let pending = found.len().saturating_sub(batch);
        let end = end.header("Nats-Num-Pending", pending.to_string());
        self.deliver(&end.header("Nats-Last-Sequence", self.last_seq(stream).to_string()));
    }
}

impl Server {
    /// Store `payload` on `subject` as another client's publish.
    fn put(&self, subject: &str, payload: impl Into<Vec<u8>>) -> u64 {
        self.put_with(Message::new(subject, payload))
    }

    fn put_with(&self, message: Message) -> u64 {
        let ack = self.0.borrow_mut().store(&message).expect("a stream captures it");
        serde_json::from_slice::<serde_json::Value>(&ack).unwrap()["seq"].as_u64().expect("stored")
    }

    fn send(&self, envelope: &Envelope) -> u64 {
        self.put(&envelope.subject(), serde_json::to_vec(envelope).unwrap())
    }

    /// Store `payload` on `subject` at `time`, as another client's publish stored then.
    fn put_at(&self, time: &str, subject: &str, payload: impl Into<Vec<u8>>) -> u64 {
        self.0.borrow_mut().next_time = Some(time.to_owned());
        self.put(subject, payload)
    }

    /// Publish `message` live, as another client does.
    fn say(&self, message: Message) {
        self.0.borrow().deliver(&message);
    }

    /// The value last put under `subject` of a bucket.
    fn value(&self, subject: &str) -> Option<String> {
        let inner = self.0.borrow();
        let kept = inner.kept.iter().rfind(|k| k.subject == subject)?;
        Some(String::from_utf8(kept.payload.clone()).unwrap())
    }

    fn asked(&self, what: &str) -> usize {
        self.0.borrow().asked.iter().filter(|subject| subject.contains(what)).count()
    }
}

impl BusAdapter for Server {
    fn connect(&self, options: Connect) -> Pending<'_, Result<(), ApiError>> {
        self.0.borrow_mut().connected.push(options);
        Box::pin(std::future::ready(Ok(())))
    }

    fn publish(&self, message: Message) -> Pending<'_, Result<(), ApiError>> {
        let mut inner = self.0.borrow_mut();
        inner.asked.push(message.subject.clone());
        let batch = message.subject.strip_prefix(&format!("{API}DIRECT.GET.")).filter(|stream| !stream.contains('.'));
        if let Some(stream) = batch {
            let stream = stream.to_owned();
            inner.batch(&stream, &message);
        } else if let (Some(answer), Some(reply)) = (inner.store(&message), &message.reply) {
            inner.deliver(&Message::new(reply.clone(), answer));
        }
        inner.deliver(&message);
        Box::pin(std::future::ready(Ok(())))
    }

    fn subscribe(&self, subject: String) -> Pending<'_, Result<Box<dyn Subscription>, ApiError>> {
        let queue = Rc::new(RefCell::new(VecDeque::new()));
        self.0.borrow_mut().subscribed.push((subject, queue.clone()));
        Box::pin(std::future::ready(Ok(Box::new(Queue(queue)) as Box<dyn Subscription>)))
    }

    fn request(&self, message: Message, _wait: Duration) -> Pending<'_, Result<Message, ApiError>> {
        let mut inner = self.0.borrow_mut();
        inner.asked.push(message.subject.clone());
        let answer = match message.subject.strip_prefix(API).and_then(|rest| rest.strip_prefix("DIRECT.GET.KV_")) {
            Some(get) => {
                let subject = get.split_once('.').map_or("", |(_, subject)| subject);
                if inner.unavailable.as_deref() == Some(subject) {
                    return Box::pin(std::future::ready(Ok(Message { status: Some(503), ..Message::default() })));
                }
                let found = inner.kept.iter().rfind(|k| k.subject == subject).map(|kept| Inner::got(kept, "reply"));
                if let (true, Some(marker)) = (subject == "$KV.ants_read.alice", inner.racing.pop_front()) {
                    let moved = Message::new(subject, serde_json::to_vec(&marker).unwrap());
                    inner.store(&moved);
                }
                Ok(found.unwrap_or_else(|| Message { status: Some(404), ..Message::default() }))
            }
            None => match inner.store(&message) {
                Some(answer) => Ok(Message::new("reply", answer)),
                None => Err(ApiError::NoResponders),
            },
        };
        Box::pin(std::future::ready(answer))
    }
}

struct Queue(Rc<RefCell<VecDeque<Message>>>);

impl Subscription for Queue {
    /// The next message waiting. With none, a wait runs out at once, and a subscription waited on for good is closed,
    /// so no test hangs.
    fn next(&mut self, wait: Option<Duration>) -> Pending<'_, Result<Message, ApiError>> {
        let closed = if wait.is_some() { ApiError::TimedOut } else { ApiError::Closed };
        Box::pin(std::future::ready(self.0.borrow_mut().pop_front().ok_or(closed)))
    }
}

fn alice_on(server: &Server, account: Option<String>) -> Client {
    let domain = Some("hub".parse().unwrap());
    let capabilities = crate::device::Capabilities::all();
    let session = Session { human: p("alice"), domain, account, name: "ants-web".into(), capabilities, web: true };
    Client::new(Rc::new(server.clone()), session)
}

fn alice() -> (Server, Client) {
    let server = Server::default();
    let client = alice_on(&server, None);
    (server, client)
}

fn ask(text: &str) -> Send {
    Send { text: text.into(), ..Send::default() }
}

#[test]
fn the_hub_s_version_is_the_account_holder_s_when_there_is_one_and_none_otherwise_without_failing() {
    let (server, client) = alice();
    assert_eq!(block_on(client.hub_version()), None, "no signer recorded a holder");
    let holder = |version: &str| {
        serde_json::json!({
            "machine": "keybox", "hostname": "keybox.lan", "version": version, "updated_at": "2026-12-10T00:00:00Z",
        })
        .to_string()
    };
    server.put("$KV.ants_machines._account", holder("0.12.0"));
    assert_eq!(block_on(client.hub_version()).as_deref(), Some("0.12.0"));
    assert_eq!(
        server.asked("DIRECT.GET.KV_ants_machines.$KV.ants_machines._account"),
        2,
        "by direct gets naming the one key, in the hub's domain"
    );
    server.put("$KV.ants_machines._account", holder(""));
    assert_eq!(block_on(client.hub_version()), None, "a record naming no version");
    server.put("$KV.ants_machines._account", "not json");
    assert_eq!(block_on(client.hub_version()), None, "a record that is no holder's");
}

#[test]
fn credentials_that_may_not_read_the_hub_s_version_ask_nothing() {
    let server = Server::default();
    server.put("$KV.ants_machines._account", "{}");
    let capabilities = crate::device::Capabilities { hub_version_read: false, ..crate::device::Capabilities::all() };
    let session =
        Session { human: p("alice"), domain: None, account: None, name: "ants-web".into(), capabilities, web: true };
    let client = Client::new(Rc::new(server.clone()), session);
    assert_eq!(block_on(client.hub_version()), None);
    assert_eq!(server.asked("ants_machines"), 0);
}

#[test]
fn a_client_connects_under_the_reply_subjects_of_its_human() {
    let (server, client) = alice();
    block_on(client.connect()).unwrap();
    let expected = Connect { name: "ants-web".into(), inbox_prefix: "_INBOX.alice".into() };
    assert_eq!(server.0.borrow().connected, [expected]);
}

#[test]
fn a_send_records_the_thread_s_owner_and_is_sent_once_the_stream_acks_it() {
    let (server, client) = alice();
    let sent = block_on(client.send(Send { to: Some(p("dev-a")), ..ask("fix it") })).unwrap();
    let Sent { envelope, unaddressed, ack, owner_unrecorded } = &sent;
    assert_eq!((unaddressed, owner_unrecorded), (&None, &None));
    assert_eq!((ack.stream.as_str(), ack.seq, ack.duplicate), ("ANTS", 1, false));
    assert_eq!((envelope.owner.as_ref(), envelope.to.as_str()), (Some(&p("alice")), "dev-a"));
    let thread = &envelope.thread_id;
    assert_eq!(server.value(&format!("$KV.ants_owners.{thread}.dev-a")).as_deref(), Some("alice"));
    let asked = server.0.borrow().asked.clone();
    let expected = [format!("{API}$KV.ants_owners.{thread}.dev-a"), "ants.inbox.dev-a.alice".to_owned()];
    assert_eq!(asked, expected, "the owner first");
    let stored: Envelope = serde_json::from_str(&server.value("ants.inbox.dev-a.alice").unwrap()).unwrap();
    assert_eq!(&stored, envelope);

    // A reply waiting its turn on the thread: the owner's first record stays, and the stream keeps both messages.
    let later = Send { to: Some(p("dev-a")), thread: Some(thread.clone()), queue: true, ..ask("then the docs") };
    let later = block_on(client.send(later)).unwrap();
    assert_eq!((later.ack.seq, later.envelope.queue, &later.owner_unrecorded), (2, true, &None));
    assert_eq!(&later.envelope.thread_id, thread);

    // With no stream to store it, nothing is sent.
    let nowhere = Client::new(Rc::new(Nowhere), client.session().clone());
    let failed = block_on(nowhere.send(Send { to: Some(p("dev-a")), ..ask("anyone?") })).unwrap_err();
    let unanswered = Error::api("sending the message", ApiError::NoResponders);
    assert_eq!(failed, unanswered);
    assert_eq!(failed.to_string(), "sending the message: nobody answers");
    assert!(matches!(block_on(client.send(ask(" "))).unwrap_err().kind, ErrorKind::Invalid(_)), "no text");
}

impl Api for Server {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        crate::api::call(self, request)
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        crate::api::stream(self, request)
    }
}

/// A server with no JetStream.
struct Nowhere;

impl BusAdapter for Nowhere {
    fn connect(&self, _: Connect) -> Pending<'_, Result<(), ApiError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn publish(&self, _: Message) -> Pending<'_, Result<(), ApiError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn subscribe(&self, _: String) -> Pending<'_, Result<Box<dyn Subscription>, ApiError>> {
        Box::pin(std::future::ready(Err(ApiError::Closed)))
    }

    fn request(&self, _: Message, _: Duration) -> Pending<'_, Result<Message, ApiError>> {
        Box::pin(std::future::ready(Err(ApiError::NoResponders)))
    }
}

impl Api for Nowhere {
    fn call(&self, request: HttpRequest) -> Pending<'_, Result<HttpAnswer, ApiError>> {
        crate::api::call(self, request)
    }

    fn stream(&self, request: HttpRequest) -> Pending<'_, Result<Box<dyn Events>, ApiError>> {
        crate::api::stream(self, request)
    }
}

/// A team's account and a device of `alice` its account signed, to sign her grants with.
struct Team {
    account: KeyPair,
    device: KeyPair,
}

impl Team {
    fn new() -> Self {
        Self { account: KeyPair::new_account(), device: KeyPair::new_user() }
    }

    fn record(&self, key: &KeyPair, human: &str, expires: u64) -> Vec<u8> {
        let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
        let claims = serde_json::json!({
            "sub": key.public_key(), "iss": self.account.public_key(), "name": "pa", "exp": expires,
            "nats": { "type": "user", "tags": [ants_proto::AssistantOf::tag(&p(human))] },
        });
        let body = BASE64URL_NOPAD.encode(claims.to_string().as_bytes());
        let signature = BASE64URL_NOPAD.encode(&self.account.sign(format!("{header}.{body}").as_bytes()).unwrap());
        serde_json::to_vec(&ants_proto::AssistantRecord { jwt: format!("{header}.{body}.{signature}") }).unwrap()
    }

    fn grant(&self, assistant: Option<&str>) -> AssistantGrant {
        self.grant_at(assistant, Utc::now())
    }

    fn grant_at(&self, assistant: Option<&str>, issued_at: chrono::DateTime<Utc>) -> AssistantGrant {
        let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
        let device = ants_proto::DeviceId::generate();
        let claims = serde_json::json!({
            "sub": self.device.public_key(), "iss": self.account.public_key(), "name": "alice",
            "nats": { "type": "user", "tags": [device.tag()] },
        });
        let body = BASE64URL_NOPAD.encode(claims.to_string().as_bytes());
        let signature = BASE64URL_NOPAD.encode(&self.account.sign(format!("{header}.{body}").as_bytes()).unwrap());
        let jwt = format!("{header}.{body}.{signature}");
        let mut grant = AssistantGrant::new(p("alice"), assistant.map(p), issued_at, jwt);
        grant.signature = BASE64URL_NOPAD.encode(&self.device.sign(&grant.signed()).unwrap());
        grant
    }
}

#[test]
fn a_message_naming_no_one_goes_to_the_assistant_while_its_grant_stands_else_to_the_messenger() {
    let (server, team) = (Server::default(), Team::new());
    let client = alice_on(&server, Some(team.account.public_key()));
    let sent = block_on(client.send(ask("what is up?"))).unwrap();
    let messenger = Recipient { to: UserId::messenger(), assistant_of: None };
    assert_eq!(sent.unaddressed.as_ref(), Some(&messenger), "no grant");
    assert_eq!(sent.envelope.subject(), "ants.inbox.system-messenger.alice");

    let key = "$KV.ants_humans.alice.assistant";
    server.put(key, serde_json::to_vec(&team.grant(Some("pa"))).unwrap());
    let sent = block_on(client.send(ask("and now?"))).unwrap();
    let assistant = Recipient { to: p("pa"), assistant_of: Some(p("alice")) };
    assert_eq!(sent.unaddressed.as_ref(), Some(&assistant));
    assert_eq!(sent.envelope.to, p("pa"));
    let owner = format!("$KV.ants_owners.{}.pa", sent.envelope.thread_id);
    assert_eq!(server.value(&owner).as_deref(), Some("alice"));

    // A grant another team's account vouches for, one withdrawn, and a reader with no account to verify by.
    let stranger = alice_on(&server, Some(Team::new().account.public_key()));
    assert_eq!(block_on(stranger.assistant()), None);
    assert_eq!(block_on(alice_on(&server, None).assistant()), None);
    assert_eq!(block_on(client.assistant()), Some(p("pa")));
    server.put(key, serde_json::to_vec(&team.grant(None)).unwrap());
    assert_eq!(block_on(client.assistant()), None, "withdrawn");
    assert_eq!(block_on(client.send(ask("still there?"))).unwrap().unaddressed, Some(messenger));
}

#[test]
fn a_window_is_read_page_by_page_skipping_what_is_no_message_and_refusing_what_a_stream_relayed() {
    let (server, client) = alice();
    let (alice, dev_a) = (p("alice"), p("dev-a"));
    let asked = block_on(client.send(Send { to: Some(dev_a.clone()), ..ask("fix it") })).unwrap().envelope;
    let reply = asked.reply(dev_a.clone(), "done", Role::Human).unwrap();
    let reply_seq = server.send(&reply);
    // On the human's inbox: no envelope, an ack a stream relayed there, and a message stored as a direct get answered.
    server.put(&reply.subject(), "not json");
    server.put(&reply.subject(), r#"{"stream":"ANTS","seq":2}"#);
    let mut forged = Envelope::on_thread(asked.thread_id.clone(), dev_a.clone(), alice.clone(), "psst");
    forged.notice = Some(NoticeKind::GaveUp);
    let relayed = Message::new(forged.subject(), serde_json::to_vec(&forged).unwrap());
    server
        .put_with(relayed.header("Nats-Stream", "KV_x").header("Nats-Subject", "$KV.x.y").header("Nats-Sequence", "1"));
    let mut notice = Envelope::on_thread(asked.thread_id.clone(), dev_a.clone(), alice.clone(), "signed out");
    notice.notice = Some(NoticeKind::SignedOut);
    let notice_seq = server.send(&notice);
    let mut sealed = Envelope::new(p("bob"), alice.clone(), "");
    let device = ants_proto::DeviceId::generate();
    let body = ants_proto::Sealed { v: 1, device, keys: Vec::new(), body: "AAAA".into() };
    sealed.sealed = Some(Box::new(body));
    let sealed_seq = server.send(&sealed);
    // Outside the inboxes, and enough of the ant's chatter for a second batch.
    server.put("ants.notes.t1.dev-a", "{}");
    for i in 0..300 {
        server.send(&Envelope::on_thread(asked.thread_id.clone(), dev_a.clone(), p("dev-b"), format!("step {i}")));
    }

    let mut reader = client.reader(Window::default());
    assert_eq!(server.asked("DIRECT.GET.ANTS"), 0, "nothing is read before a page is asked for");
    let first = block_on(reader.next()).unwrap();
    assert_eq!((first.skipped, first.relayed, first.done), (1, 2, false));
    assert_eq!(first.entries.len(), 256 - 3);
    let texts: Vec<&str> = first.entries.iter().take(5).map(|e| e.text.as_str()).collect();
    assert_eq!(texts, ["fix it", "done", "signed out", "[sealed]", "step 0"]);
    let (shown, system) = (&first.entries[3], &first.entries[2]);
    assert_eq!((shown.seq, shown.sealed, shown.kind), (sealed_seq, Some(State::Unreadable), Kind::Message));
    assert_eq!((system.seq, system.notice), (notice_seq, Some(NoticeKind::SignedOut)), "a system line");
    assert_eq!(first.next_seq, first.entries.last().unwrap().seq + 1);

    let second = block_on(reader.next()).unwrap();
    assert_eq!((second.entries.len(), second.skipped, second.relayed, second.done), (51, 0, 0, true));
    assert_eq!(second.entries.last().unwrap().text, "step 299");
    let end = block_on(reader.next()).unwrap();
    assert!(end.done && end.entries.is_empty());
    assert_eq!(server.asked("DIRECT.GET.ANTS"), 2, "one get per page, and none once done");

    // What was stored since is read on from where the window ended, and what came before a sequence up to it.
    let more = Envelope::on_thread(asked.thread_id.clone(), dev_a, alice.clone(), "one more thing");
    let more_seq = server.send(&more);
    let mut on = client.reader(Window { from_seq: Some(end.next_seq), ..Window::default() });
    let page = block_on(on.next()).unwrap();
    assert_eq!((page.entries.len(), page.entries[0].seq, page.done), (1, more_seq, true));
    let mut before = client.reader(Window { until_seq: Some(reply_seq), ..Window::default() });
    let page = block_on(before.next()).unwrap();
    assert_eq!((page.entries.len(), page.done), (2, true));
    let mut everything = client.reader(Window { scope: Scope::Everything, until_seq: Some(9), ..Window::default() });
    let page = block_on(everything.next()).unwrap();
    assert_eq!((page.entries.len(), page.skipped, page.relayed), (5, 2, 2), "the note is no entry");
    let mut nothing = client.reader(Window { from_seq: Some(more_seq + 1), ..Window::default() });
    let page = block_on(nothing.next()).unwrap();
    assert!(page.done && page.entries.is_empty());

    // The human's unread messages by thread, and none once read.
    let unread = inbox::unread_by_thread(Some(&ReadMarker::default()), &alice, first.entries.iter());
    assert_eq!(unread.get(&asked.thread_id), Some(&vec![reply_seq, notice_seq]));
    assert_eq!(unread.get(&sealed.thread_id), Some(&vec![sealed_seq]));
}

#[test]
fn reading_marks_read_on_every_device_by_compare_and_set() {
    let (server, client) = alice();
    assert_eq!(block_on(client.marker()).unwrap(), Marked::default(), "no marker yet");
    let read = MarkRead { seqs: vec![2, 3], start: Some(1), inbox: vec![2, 3, 5] };
    let marked = block_on(client.mark_read(read)).unwrap();
    assert_eq!((marked.marker.below.get(), marked.revision), (3, 1));
    assert_eq!(server.value("$KV.ants_read.alice").as_deref(), Some(r#"{"below":3}"#));
    assert_eq!(block_on(client.marker()).unwrap(), marked);

    // Another device marks message 9 read between this one's read of the marker and its put: both marks stay.
    let theirs = ReadMarker {
        below: ants_proto::LogSeq::of_stream(3),
        read: [ants_proto::LogSeq::of_stream(9)].into(),
        ..ReadMarker::default()
    };
    server.0.borrow_mut().racing.push_back(theirs);
    let marked = block_on(client.mark_read(MarkRead { seqs: vec![5], ..MarkRead::default() })).unwrap();
    assert_eq!(marked.marker.read.iter().map(|seq| seq.get()).collect::<Vec<_>>(), [5, 9]);
    assert_eq!(marked.revision, 3);
    assert!(!inbox::unread(Some(&marked.marker), 9) && inbox::unread(Some(&marked.marker), 6));

    let unmarked = block_on(client.mark_unread(vec![2])).unwrap();
    assert!(inbox::unread(Some(&unmarked.marker), 2));
    assert_eq!(block_on(client.mark_read(MarkRead::default())).unwrap(), unmarked, "nothing to mark");

    // A marker that keeps moving is given up on.
    let moving = (0..inbox::CONFLICTS as u64)
        .map(|n| ReadMarker { below: ants_proto::LogSeq::of_stream(100 + n), ..ReadMarker::default() });
    server.0.borrow_mut().racing.extend(moving);
    let failed = block_on(client.mark_read(MarkRead { seqs: vec![200], ..MarkRead::default() })).unwrap_err();
    assert_eq!(failed, Error { what: "marking read".into(), kind: ErrorKind::Conflict });
    // One that does not parse is refused rather than overwritten.
    server.put("$KV.ants_read.alice", "not json");
    let malformed = block_on(client.marker()).unwrap_err();
    assert_eq!(malformed.what, "reading the read marker");
    assert!(matches!(malformed.kind, ErrorKind::Malformed(_)), "{malformed:?}");
}

#[test]
fn live_updates_are_taken_only_as_their_subjects_name_them() {
    let (server, client) = alice();
    let (dev_a, thread): (UserId, ThreadId) = (p("dev-a"), "t1".parse().unwrap());
    let mut status = block_on(client.status(thread.clone())).unwrap();
    let mut inbox = block_on(client.inbox()).unwrap();
    let working =
        StatusEvent::new(dev_a.clone(), thread.clone(), StatusUpdate::State { state: ants_proto::State::Working });
    let idle = StatusEvent::new(dev_a.clone(), thread, StatusUpdate::State { state: ants_proto::State::Idle });
    let json = |event: &StatusEvent| serde_json::to_vec(event).unwrap();
    server.say(Message::new("ants.status.dev-b.t1", json(&working)));
    server.say(Message::new(working.subject(), json(&working)).header("Nats-Stream", "ANTS"));
    server.say(Message::new("ants.status.dev-a.t2", json(&working)));
    server.say(Message::new(working.subject(), json(&working)));
    server.say(Message::new(idle.subject(), json(&idle)));
    assert_eq!(block_on(status.next()).unwrap(), working, "the forged and the relayed ones are passed over");
    assert_eq!(block_on(status.next()).unwrap(), idle);
    let ended = Error::api("following the thread's ants", ApiError::Closed);
    assert_eq!(block_on(status.next()).unwrap_err(), ended);

    let reply = Envelope::new(dev_a, p("alice"), "done");
    let payload = serde_json::to_vec(&reply).unwrap();
    server.say(Message::new("ants.inbox.alice.dev-b", payload.clone()));
    server.say(Message::new(reply.subject(), "not json"));
    server.say(Message::new("ants.inbox.bob.dev-a", payload.clone()));
    server.say(Message::new(reply.subject(), payload));
    assert_eq!(block_on(inbox.next()).unwrap(), reply);
    assert!(block_on(inbox.next()).is_err());
}

#[test]
fn a_pull_request_s_forge_events_are_taken_only_as_the_forge_published_them() {
    let (server, client) = alice();
    let mut feed = block_on(client.forge_pull("quang", "ants", 12)).unwrap();
    let event = |id: &str, pull: u64| {
        serde_json::to_vec(&serde_json::json!({
            "id": id, "kind": "ready", "source": "src", "sequence": 1, "base_url": "https://hub.example",
            "repo": "quang/ants", "pull": pull, "url": format!("https://hub.example/quang/ants#{pull}"),
        }))
        .unwrap()
    };
    let (subject, id) = ("ants.forge.quang.ants.pull.12", "01JF0000000000000000000001");
    let said = |payload: Vec<u8>, id: &str| Message::new(subject, payload).header("Nats-Msg-Id", id);
    server.say(Message::new("ants.forge.quang.ants.pull.13", event(id, 13)).header("Nats-Msg-Id", id));
    server.say(said(event(id, 12), id).header("Nats-Stream", "ANTS_FORGE"));
    server.say(Message { reply: Some("$JS.ACK.x".into()), ..said(event(id, 12), id) });
    server.say(said(event(id, 12), "other"));
    server.say(Message::new(subject, event(id, 12)));
    server.say(said(event(id, 13), id));
    server.say(said(b"not json".to_vec(), id));
    server.say(said(event(id, 12), id));
    let heard = block_on(feed.next()).unwrap();
    assert_eq!((heard.id.as_str(), heard.pull), (id, Some(12)));
    let ended = Error::api("following the pull request", ApiError::Closed);
    assert_eq!(block_on(feed.next()).unwrap_err(), ended, "nothing else was taken");

    assert!(matches!(block_on(client.forge_pull("quang", "a.b", 1)), Err(Error { kind: ErrorKind::Invalid(_), .. })));
    assert!(matches!(block_on(client.forge_pull("quang", "ants", 0)), Err(Error { kind: ErrorKind::Invalid(_), .. })));
}

#[test]
fn forge_account_yields_only_valid_hints_for_the_selected_account() {
    let (server, client) = alice();
    let mut feed = block_on(client.forge_account("quang")).unwrap();
    let inner = server.0.borrow();
    let [(filter, queue)] = inner.subscribed.as_slice() else { panic!("expected one subscription") };
    assert_eq!(filter, "ants.forge.quang.>");
    let queue = queue.clone();
    drop(inner);

    let event = |account: &str, repo: &str, pull: Option<u64>, kind: &str| {
        let repository = format!("{account}/{repo}");
        let (subject, link) = match pull {
            Some(number) => (format!("ants.forge.{account}.{repo}.pull.{number}"), format!("#{number}")),
            None => (format!("ants.forge.{account}.{repo}.main"), String::new()),
        };
        let mut payload = serde_json::json!({
            "id": "event-1", "kind": kind, "source": "src", "sequence": 1, "base_url": "https://hub.example",
            "repo": repository, "url": format!("https://hub.example/{repository}{link}"),
        });
        if let Some(number) = pull {
            payload["pull"] = number.into();
        }
        if kind == "checks" {
            payload["checks"] = serde_json::json!([{ "name": "build", "state": "failure" }]);
        }
        Message::new(subject, serde_json::to_vec(&payload).unwrap()).header("Nats-Msg-Id", "event-1")
    };

    // Model a transport that delivers messages outside the requested filter.
    queue.borrow_mut().extend([
        event("other", "ants", Some(12), "ready"),
        event("quang-test", "ants", Some(12), "ready"),
        Message { subject: "ants.status.dev-a.t1".into(), ..event("quang", "ants", Some(12), "ready") },
    ]);
    let ready = event("quang", "ants", Some(12), "ready");
    server.say(ready.clone().header("Nats-Stream", "ANTS_FORGE"));
    server.say(Message { reply: Some("$JS.ACK.x".into()), ..ready.clone() });
    server.say(Message::new(ready.subject.as_str(), ready.payload.clone()).header("Nats-Msg-Id", "other"));
    server.say(Message::new(ready.subject.as_str(), "not json").header("Nats-Msg-Id", "event-1"));
    server.say(Message { subject: "ants.forge.quang.ants.pull.13".into(), ..ready.clone() });

    server.say(event("quang", "ants", None, "checks"));
    server.say(ready);
    server.say(event("quang", "web", Some(42), "queued"));
    server.say(event("quang", "other", Some(73), "future_kind"));

    for expected in [
        serde_json::json!({ "account": "quang", "repo": "ants" }),
        serde_json::json!({ "account": "quang", "repo": "ants", "pull": 12 }),
        serde_json::json!({ "account": "quang", "repo": "web", "pull": 42 }),
        serde_json::json!({ "account": "quang", "repo": "other", "pull": 73 }),
    ] {
        let hint = block_on(feed.next()).unwrap();
        assert_eq!(serde_json::to_value(&hint).unwrap(), expected);
        assert_eq!(serde_json::from_value::<ForgeHint>(expected).unwrap(), hint);
    }
    assert!(matches!(block_on(feed.next()).unwrap_err().kind, ErrorKind::Api(_)));

    assert_eq!(Rc::strong_count(&queue), 3, "the feed owns the transport's subscription");
    drop(feed);
    assert_eq!(Rc::strong_count(&queue), 2, "dropping the feed drops the transport's subscription");
}

#[test]
fn forge_feeds_reject_unsupported_credentials_and_invalid_accounts_without_subscribing() {
    let (server, client) = alice();
    let mut session = client.session().clone();
    session.capabilities.forge_read = false;
    let blind = Client::new(Rc::new(server.clone()), session);
    assert!(matches!(block_on(blind.forge_account("quang")), Err(Error { kind: ErrorKind::Invalid(_), .. })));
    assert!(matches!(block_on(blind.forge_pull("quang", "ants", 1)), Err(Error { kind: ErrorKind::Invalid(_), .. })));
    assert!(matches!(block_on(client.forge_account("quang.*")), Err(Error { kind: ErrorKind::Invalid(_), .. })));
    assert!(server.0.borrow().subscribed.is_empty());
}

mod threads;

#[test]
fn home_reads_the_humans_entries_and_only_the_current_assistants_marks_and_snoozes() {
    use ants_proto::{Reminder, Reminders, ThreadDone, ThreadMarks};

    let (server, team) = (Server::default(), Team::new());
    let client = alice_on(&server, Some(team.account.public_key()));
    let thread: ThreadId = "t1".parse().unwrap();
    let now = Utc::now();
    assert_eq!(block_on(client.thread_done(&thread)).unwrap(), None);
    let done = ThreadDone::new(thread.clone(), p("alice"), ants_proto::LogSeq::of_stream(7));
    server.put("$KV.ants_threads.done.t1", serde_json::to_vec(&done).unwrap());
    let state = block_on(client.thread_done(&thread)).unwrap().unwrap();
    assert!(state.holds(ants_proto::LogSeq::of_stream(7)) && !state.holds(ants_proto::LogSeq::of_stream(8)));

    let mut marks = ThreadMarks::default();
    marks.pin(&thread);
    server.put("$KV.ants_threads.marks.alice.pa", serde_json::to_vec(&marks).unwrap());
    let mut reminders = Reminders::default();
    reminders.remind(&thread, Reminder { at: now, due: now, message: None, note: "call".into(), pushed: false });
    server.put("$KV.ants_threads.reminders.alice", serde_json::to_vec(&reminders).unwrap());
    let mut assisted = Reminders::default();
    assisted.snoozed.snooze(&thread, now, now + chrono::TimeDelta::hours(1));
    server.put("$KV.ants_threads.reminders.alice.pa", serde_json::to_vec(&assisted).unwrap());
    assert_eq!(block_on(client.reminders(now)).unwrap(), reminders);
    assert!(!block_on(client.thread_marks()).unwrap().marked(&thread));
    let grant = "$KV.ants_humans.alice.assistant";
    let designation = |at| serde_json::to_vec(&team.grant_at(Some("pa"), at)).unwrap();
    let older = designation(now - chrono::TimeDelta::seconds(2));
    server.put(grant, older.clone());
    let key = KeyPair::new_user();
    let record = "$KV.ants_devices.pa.assistant";
    let ignored = || {
        assert!(!block_on(client.thread_marks()).unwrap().marked(&thread));
        assert_eq!(block_on(client.reminders(now)).unwrap(), reminders);
    };
    ignored();
    let future = u64::try_from(now.timestamp()).unwrap() + 3600;
    server.put(record, team.record(&key, "bob", future));
    ignored();
    server.put(record, team.record(&key, "alice", 1));
    ignored();
    server.put(record, Team::new().record(&key, "alice", future));
    ignored();
    server.put(record, team.record(&key, "alice", future));
    assert!(block_on(client.thread_marks()).unwrap().marked(&thread));
    let combined = block_on(client.reminders(now)).unwrap();
    assert_eq!(combined.remind, reminders.remind);
    assert_eq!(combined.snoozed, assisted.snoozed);
    let revoked = format!("$KV.ants_devices.revoked.{}", key.public_key());
    for unavailable in [grant, record, &revoked] {
        server.0.borrow_mut().unavailable = Some(unavailable.to_owned());
        assert!(block_on(client.thread_marks()).is_err());
        assert!(block_on(client.reminders(now)).is_err());
    }
    server.0.borrow_mut().unavailable = None;
    server.put(&revoked, "{}");
    ignored();
    server.put(record, team.record(&KeyPair::new_user(), "alice", future));
    let withdrawal = team.grant_at(None, now - chrono::TimeDelta::seconds(1));
    server.put(grant, serde_json::to_vec(&withdrawal).unwrap());
    assert_eq!(block_on(client.clone().reminders(now)).unwrap(), reminders);
    server.put(grant, older);
    assert!(!block_on(client.thread_marks()).unwrap().marked(&thread));
    assert_eq!(block_on(client.reminders(now)).unwrap(), reminders);
    server.put(grant, designation(now));
    assert!(block_on(client.thread_marks()).unwrap().marked(&thread));
    assert_eq!(block_on(client.reminders(now)).unwrap().snoozed, assisted.snoozed);
    server.put("$KV.ants_threads.marks.alice", "bad json");
    assert!(block_on(client.thread_marks()).is_err());
}

#[test]
fn missing_home_rights_send_no_requests() {
    let human = p("alice");
    let hub: JsDomain = "hub".parse().unwrap();
    for domain in [None, Some(&hub)] {
        let full = ants_proto::Permissions::for_web(&human).with_js_domain(domain);
        let api = crate::requests::api(domain);
        let required: Vec<_> = full
            .publish
            .iter()
            .filter(|s| {
                s.starts_with(&api)
                    && ["KV_ants_threads.", "KV_ants_devices.", "KV_ants_humans."]
                        .iter()
                        .any(|bucket| s.contains(bucket))
            })
            .collect();
        assert_eq!(required.len(), 8);
        for missing in required {
            let mut partial = full.clone();
            partial.publish.retain(|s| s != missing);
            let capabilities = Capabilities::of(&human, &partial, domain, None, true);
            assert!(!capabilities.home_read, "{missing}");
            let server = Server::default();
            let session = Session {
                human: human.clone(),
                domain: domain.cloned(),
                account: None,
                name: "ants-web".into(),
                capabilities,
                web: true,
            };
            let client = Client::new(Rc::new(server.clone()), session);
            assert!(block_on(client.thread_marks()).is_err());
            assert!(block_on(client.reminders(Utc::now())).is_err());
            assert!(block_on(client.thread_done(&"t1".parse().unwrap())).is_err());
            assert!(server.0.borrow().asked.is_empty());
        }
    }
}

#[test]
fn a_grant_without_an_account_cannot_be_verified_for_home() {
    let (server, client) = alice();
    let grant = "$KV.ants_humans.alice.assistant";
    assert!(block_on(client.thread_marks()).is_ok());
    server.put(grant, serde_json::to_vec(&Team::new().grant(Some("pa"))).unwrap());
    assert!(block_on(client.thread_marks()).is_err());
    assert!(block_on(client.reminders(Utc::now())).is_err());
    assert_eq!(server.asked("ants_devices"), 0);
}
