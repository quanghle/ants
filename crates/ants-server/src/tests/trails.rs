//! Real signed HTTP trail routes and resumable progress against isolated JetStream.

use super::*;
use ants_proto::{RunId, TrailAction, TrailRequest};
use chrono::DateTime;
use std::time::Duration;

struct TrailHttpFixture {
    f: Fixture,
    js: async_nats::jetstream::Context,
    address: std::net::SocketAddr,
    key: KeyPair,
    jwt: String,
    now: DateTime<Utc>,
}

#[tokio::test]
async fn thread_trail_runs_reads_the_bus_view_and_refuses_invalid_or_unavailable_reads() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let mut f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let thread = ants_proto::ThreadId::generate();
    let path = f.path(&format!("/threads/{thread}/trail-runs"));
    let (js, kv) = thread_trail_bucket(&mut f, &nats, &path, &jwt, &key, &thread).await;
    let lead = "lead".parse().unwrap();
    let child = "child".parse().unwrap();
    let other: ants_proto::UserId = "other".parse().unwrap();
    let root = RunId::generate();
    let mut record = run_record(root.clone(), Utc::now());
    record.conductor = lead;
    record.thread = thread.clone();
    let fresh = RunId::generate();
    let mut fresh_record = run_record(fresh.clone(), Utc::now());
    fresh_record.conductor = "lead".parse().unwrap();
    fresh_record.thread = thread.clone();
    let own = ants_proto::ThreadId::generate();
    let nested = ants_proto::ThreadId::generate();
    let at = Utc::now();
    let marker = |run: &RunId, call, to, run_thread: &ants_proto::ThreadId| ants_proto::TrailStepThread {
        run: run.clone(),
        call,
        to,
        run_thread: run_thread.clone(),
        label: Some(format!("step-{call}")),
        phase: None,
    };
    let put = async |key: String, value: serde_json::Value| {
        kv.put(key, serde_json::to_vec(&value).unwrap().into()).await.unwrap();
    };
    put(record.key(), serde_json::to_value(&record).unwrap()).await;
    put(fresh_record.key(), serde_json::to_value(&fresh_record).unwrap()).await;
    put(
        ants_proto::trail_runs_index_key(&record.conductor),
        serde_json::to_value(ants_proto::TrailRunIndex { runs: vec![root.clone(), fresh.clone()] }).unwrap(),
    )
    .await;
    put(
        ants_proto::trail_thread_step_key(&record.conductor, &thread, &own),
        serde_json::to_value(marker(&root, 1, "child".parse().unwrap(), &thread)).unwrap(),
    )
    .await;
    put(
        ants_proto::trail_step_key(&record.conductor, &own),
        serde_json::to_value(marker(&root, 1, "child".parse().unwrap(), &thread)).unwrap(),
    )
    .await;
    let journal = ants_proto::JournalEntry {
        call: 2,
        function: ants_proto::TrailFunction::Human,
        args: json!([]),
        answer: ants_proto::CallAnswer::Error("failed".into()),
    };
    put(ants_proto::trail_call_key(&record.conductor, &root, 2), serde_json::to_value(&journal).unwrap()).await;
    let failed = ants_proto::ThreadId::generate();
    put(
        ants_proto::trail_thread_step_key(&record.conductor, &thread, &failed),
        serde_json::to_value(marker(&root, 2, "child".parse().unwrap(), &thread)).unwrap(),
    )
    .await;
    let answered = ants_proto::ThreadId::generate();
    let journal = ants_proto::JournalEntry { call: 3, answer: ants_proto::CallAnswer::Ok(json!(null)), ..journal };
    put(ants_proto::trail_call_key(&record.conductor, &root, 3), serde_json::to_value(&journal).unwrap()).await;
    put(
        ants_proto::trail_thread_step_key(&record.conductor, &thread, &answered),
        serde_json::to_value(marker(&root, 3, "child".parse().unwrap(), &thread)).unwrap(),
    )
    .await;
    let dropped = ants_proto::ThreadId::generate();
    let replacement = ants_proto::ThreadId::generate();
    for step in [&dropped, &replacement] {
        put(
            ants_proto::trail_thread_step_key(&record.conductor, &thread, step),
            serde_json::to_value(marker(&root, 4, "child".parse().unwrap(), &thread)).unwrap(),
        )
        .await;
    }
    let deeper = ants_proto::ThreadId::generate();
    let at_depth = thread_trail_nested(&kv, &own, &nested, &deeper, &child, &other, at).await;
    let read = async |filter: String| thread_trail_bus_read(&js, filter).await;
    let expected = ants_client::trails::read_on(
        read,
        &["lead".parse().unwrap(), "child".parse().unwrap(), "other".parse().unwrap(), "fourth".parse().unwrap()],
        &thread,
    )
    .await
    .unwrap();
    thread_trail_relay(&f, &js, &kv, &path, &jwt, &key).await;
    let (status, _, value) = f.signed("GET", &path, &jwt, &key, b"").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let actual: api::ThreadTrailRuns = serde_json::from_value(value).unwrap();
    thread_trail_asserts(&actual, &expected, &dropped, &replacement, &nested, &at_depth, &deeper);
    let own_path = f.path(&format!("/threads/{own}/trail-runs"));
    let own_value = f.signed("GET", &own_path, &jwt, &key, b"").await.2;
    assert_eq!(own_value["items"][0]["step_of"]["run"], root.as_str());
    assert_eq!(own_value["items"][0]["step_of"]["label"], "step-1");
    thread_trail_refusals(&f, &jwt, &key, &thread).await;
}

async fn thread_trail_nested(
    kv: &async_nats::jetstream::kv::Store,
    own: &ants_proto::ThreadId,
    nested: &ants_proto::ThreadId,
    deeper: &ants_proto::ThreadId,
    child: &ants_proto::UserId,
    other: &ants_proto::UserId,
    at: DateTime<Utc>,
) -> ants_proto::TrailRun {
    let marker = |run: &RunId, call, to, run_thread: &ants_proto::ThreadId| ants_proto::TrailStepThread {
        run: run.clone(),
        call,
        to,
        run_thread: run_thread.clone(),
        label: Some(format!("step-{call}")),
        phase: None,
    };
    let put = async |key: String, value: serde_json::Value| {
        kv.put(key, serde_json::to_vec(&value).unwrap().into()).await.unwrap();
    };
    let mut nested_record = run_record(RunId::generate(), at);
    nested_record.conductor = child.clone();
    nested_record.thread = own.clone();
    put(nested_record.key(), serde_json::to_value(&nested_record).unwrap()).await;
    put(
        ants_proto::trail_runs_index_key(&nested_record.conductor),
        serde_json::to_value(ants_proto::TrailRunIndex { runs: vec![nested_record.run.clone()] }).unwrap(),
    )
    .await;
    put(
        ants_proto::trail_thread_step_key(&nested_record.conductor, own, nested),
        serde_json::to_value(marker(&nested_record.run, 1, "other".parse().unwrap(), own)).unwrap(),
    )
    .await;
    let mut at_depth = run_record(RunId::generate(), at);
    at_depth.conductor = "other".parse().unwrap();
    at_depth.thread = nested.clone();
    put(at_depth.key(), serde_json::to_value(&at_depth).unwrap()).await;
    put(
        ants_proto::trail_thread_step_key(&at_depth.conductor, nested, deeper),
        serde_json::to_value(marker(&at_depth.run, 1, "fourth".parse().unwrap(), nested)).unwrap(),
    )
    .await;
    let mut beyond = run_record(RunId::generate(), at);
    beyond.conductor = "fourth".parse().unwrap();
    beyond.thread = deeper.clone();
    put(beyond.key(), serde_json::to_value(&beyond).unwrap()).await;
    put(
        ants_proto::trail_runs_index_key(&beyond.conductor),
        serde_json::to_value(ants_proto::TrailRunIndex { runs: vec![beyond.run.clone()] }).unwrap(),
    )
    .await;
    let mut unrelated = run_record(RunId::generate(), at);
    unrelated.conductor = other.clone();
    unrelated.thread = ants_proto::ThreadId::generate();
    put(unrelated.key(), serde_json::to_value(&unrelated).unwrap()).await;
    put(
        ants_proto::trail_runs_index_key(&unrelated.conductor),
        serde_json::to_value(ants_proto::TrailRunIndex { runs: vec![at_depth.run.clone(), unrelated.run.clone()] })
            .unwrap(),
    )
    .await;
    at_depth
}

fn thread_trail_asserts(
    actual: &api::ThreadTrailRuns,
    expected: &[(ants_proto::ThreadId, ants_client::trails::OnThread)],
    dropped: &ants_proto::ThreadId,
    replacement: &ants_proto::ThreadId,
    nested: &ants_proto::ThreadId,
    at_depth: &ants_proto::TrailRun,
    deeper: &ants_proto::ThreadId,
) {
    assert_eq!(
        actual.items.iter().map(|item| &item.thread).collect::<Vec<_>>(),
        expected.iter().map(|(thread, _)| thread).collect::<Vec<_>>()
    );
    assert_eq!(actual.items[0].runs.len(), 2);
    assert_eq!(actual.items[0].steps.iter().find(|step| step.call == 1).unwrap().stage, ants_proto::StepStage::Started);
    assert_eq!(actual.items[0].steps.iter().find(|step| step.call == 2).unwrap().stage, ants_proto::StepStage::Failed);
    assert_eq!(
        actual.items[0].steps.iter().find(|step| step.call == 3).unwrap().stage,
        ants_proto::StepStage::Answered
    );
    assert_eq!(
        actual.items[0].steps.iter().find(|step| &step.thread == dropped).unwrap().stage,
        ants_proto::StepStage::Dropped
    );
    assert_eq!(
        actual.items[0].steps.iter().find(|step| &step.thread == replacement).unwrap().stage,
        ants_proto::StepStage::Started
    );
    assert_eq!(actual.items[1].runs[0].conductor.as_str(), "child");
    assert_eq!(&actual.items[1].steps[0].thread, nested);
    assert_eq!(&actual.items[2].thread, nested);
    assert_eq!(actual.items[2].runs[0].run, at_depth.run);
    assert!(!actual.items.iter().any(|item| &item.thread == deeper));
    for (item, (_, on)) in actual.items.iter().zip(expected) {
        assert_eq!(item.runs, on.runs.iter().cloned().map(Into::into).collect::<Vec<_>>());
        assert_eq!(item.steps, on.steps.iter().cloned().map(Into::into).collect::<Vec<_>>());
    }
}

async fn thread_trail_bucket(
    f: &mut Fixture,
    nats: &ants_test_support::NatsServer,
    path: &str,
    jwt: &str,
    key: &KeyPair,
    thread: &ants_proto::ThreadId,
) -> (async_nats::jetstream::Context, async_nats::jetstream::kv::Store) {
    let (status, _, value) = f.signed("GET", path, jwt, key, b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    f.with_bus(nats).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let (status, _, value) = f.signed("GET", path, jwt, key, b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let empty = f.signed("GET", path, jwt, key, b"").await;
    assert_eq!(empty.0, StatusCode::OK);
    assert_eq!(empty.2, json!({"items":[{"thread":thread,"runs":[],"steps":[]}]}));
    assert!(empty.1.get("etag").is_none());
    (js, kv)
}

async fn thread_trail_bus_read(
    js: &async_nats::jetstream::Context,
    filter: String,
) -> anyhow::Result<Vec<ants_client::trails::Put>> {
    use ants_daemon::bus::relayed::{Gets, Got};
    let filter = ants_proto::subject::kv(ants_proto::TRAIL_RUNS_BUCKET, &filter);
    let mut gets = Gets::open(
        js,
        &ants_proto::subject::kv_stream(ants_proto::TRAIL_RUNS_BUCKET),
        filter,
        ants_client::requests::Position::all(),
    )
    .await?;
    let mut entries = std::collections::BTreeMap::new();
    loop {
        match gets.next().await.map_err(|error| anyhow::anyhow!("{error:?}"))? {
            Got::Stored(stored) => {
                let key = ants_proto::subject::kv_key(ants_proto::TRAIL_RUNS_BUCKET, &stored.subject).unwrap();
                let deleted = stored
                    .headers
                    .iter()
                    .any(|(name, value)| name == "KV-Operation" && matches!(value.as_str(), "DEL" | "PURGE"));
                entries.insert(key.to_owned(), if deleted { None } else { Some((stored.payload, stored.stored_at)) });
            }
            Got::More | Got::Relayed { .. } => {}
            Got::End => break,
        }
    }
    Ok(entries
        .into_iter()
        .filter_map(|(key, put)| put.map(|(value, at)| ants_client::trails::Put { key, value, at }))
        .collect())
}

async fn thread_trail_relay(
    f: &Fixture,
    js: &async_nats::jetstream::Context,
    kv: &async_nats::jetstream::kv::Store,
    path: &str,
    jwt: &str,
    key: &KeyPair,
) {
    let baseline = f.signed("GET", path, jwt, key, b"").await;
    assert_eq!(baseline.0, StatusCode::OK, "{}", baseline.2);
    let relay_key = ants_proto::trail_runs_index_key(&"ant-7".parse().unwrap());
    let relay_value = serde_json::to_vec(&ants_proto::TrailRunIndex { runs: Vec::new() }).unwrap();
    kv.put(relay_key.clone(), relay_value.clone().into()).await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Stream", "KV_ants_trail_runs");
    headers.insert("Nats-Subject", ants_proto::subject::kv(ants_proto::TRAIL_RUNS_BUCKET, &relay_key));
    headers.insert("Nats-Sequence", "1");
    js.publish_with_headers(
        ants_proto::subject::kv(ants_proto::TRAIL_RUNS_BUCKET, &relay_key),
        headers,
        relay_value.into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    let relayed = f.signed("GET", path, jwt, key, b"").await;
    assert_eq!(relayed.0, StatusCode::OK, "{}", relayed.2);
    assert_eq!(relayed.2, baseline.2);
    assert!(relayed.1.get("etag").is_none());
}

async fn thread_trail_refusals(f: &Fixture, jwt: &str, key: &KeyPair, thread: &ants_proto::ThreadId) {
    let path = f.path(&format!("/threads/{thread}/trail-runs?unknown=yes"));
    let (status, _, value) = f.signed("GET", &path, jwt, key, b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_request")));
    let path = f.path("/threads/bad!/trail-runs");
    assert_eq!(f.signed("GET", &path, jwt, key, b"").await.0, StatusCode::BAD_REQUEST);
    let path = f.path(&format!("/threads/{thread}/trail-runs"));
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    assert_eq!(f.signed("GET", &path, &web_jwt, &web, b"").await.0, StatusCode::OK);
    let forge = KeyPair::new_user();
    let forge_jwt = f.jwt(&forge, "forge", "forge");
    let (status, _, value) = f.signed("GET", &path, &forge_jwt, &forge, b"").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::FORBIDDEN, Some("forbidden")));
    let (status, _, value) =
        call_at(f.address, hyper::Request::builder().uri(&path).body(Body::new(Empty::<Bytes>::new())).unwrap()).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::UNAUTHORIZED, Some("unauthenticated")));
}

#[test]
fn trail_route_idempotency_distinguishes_map_operations_and_tip_writers() {
    assert!(crate::trail_route("/v1/colonies/A/trail-map/edges/new"));
    assert!(!crate::trail_route("/v1/colonies/A/threads/t/trail-runs"));
    assert_ne!(
        crate::trail_body("/v1/colonies/A/trail-map/edges/id/pin", b"{}"),
        crate::trail_body("/v1/colonies/A/trail-map/edges/id/ban", b"{}")
    );
    assert_ne!(
        crate::trail_body("/v1/colonies/A/trails/t/tips/tip/retire?writer=dev-a", b""),
        crate::trail_body("/v1/colonies/A/trails/t/tips/tip/retire?writer=dev-b", b"")
    );
    assert_eq!(
        crate::trail_body("/v1/colonies/A/trails/t/tips/tip/retire?writer=dev-a", b""),
        crate::trail_body("/v1/colonies/A/trails/t/tips/tip/retire?writer=dev-a", b"")
    );
}

#[tokio::test]
async fn trail_routes_read_saved_runs_and_refuse_foreign_controls() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let service_jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("server.creds");
    credentials(&creds, &service_jwt, &server);
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    for bucket in [
        ants_proto::TRAILS_BUCKET,
        ants_proto::TRAIL_RUNS_BUCKET,
        ants_proto::TRAIL_TIPS_BUCKET,
        ants_proto::TRAIL_MAP_BUCKET,
        ants_proto::TRAIL_RATINGS_BUCKET,
    ] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        f.account.public_key(),
        f.state.display(),
        nats.url,
        creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = service.clone();
    let task = tokio::spawn(async move { serving.accept(listener).await.unwrap() });
    let h = TrailHttpFixture { f, js, address, key, jwt, now: Utc::now() };
    saved_trail_routes(&h).await;
    map_edge_routes(&h).await;
    map_place_routes(&h).await;
    tip_routes(&h).await;
    run_routes(&h).await;
    run_details_and_map_place_reads(&h).await;
    whole_map_proposals(&h).await;
    map_proposal_errors(&h).await;
    task.abort();
}

async fn map_proposal_records(h: &TrailHttpFixture) {
    use ants_proto::{MapEdge, MapProposal, MapProposals, ProposalKind, ProposalState};

    let store = h.js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let proposal = |finding: &str, kind, places: &[&str], state, humans| MapProposal {
        finding: finding.into(),
        kind,
        places: places.iter().map(|place| place.parse().unwrap()).collect(),
        summary: format!("summary {finding}"),
        state,
        reason: (state != ProposalState::Open).then(|| "because".into()),
        since: h.now,
        humans,
    };
    let held = |ant: &str, dream, proposals| MapProposals { ant: ant.parse().unwrap(), dream, at: h.now, proposals };
    let put = async |held: MapProposals| {
        store.put(held.key(), serde_json::to_vec(&held).unwrap().into()).await.unwrap();
    };
    put(held(
        "nav",
        7,
        vec![
            proposal("7.1", ProposalKind::Pave, &["new-place@fix"], ProposalState::Proposed, true),
            proposal("7.2", ProposalKind::UnusedPlaces, &["removed@old"], ProposalState::Open, false),
        ],
    ))
    .await;
    put(held(
        "dev-b",
        8,
        vec![
            proposal("8.1", ProposalKind::MergePlaces, &["http-trail", "removed@old"], ProposalState::Deferred, false),
            proposal("8.2", ProposalKind::Pave, &["waypoint-trail@fix"], ProposalState::Open, false),
        ],
    ))
    .await;
    let edge = MapEdge {
        from: Some("http-trail".parse().unwrap()),
        outcome: Some("bug".into()),
        to: "waypoint-trail@fix".parse().unwrap(),
    };
    let mark = ants_proto::MapMark {
        edge: edge.clone(),
        mark: ants_proto::EdgeMark::Pinned,
        by: "alice".parse().unwrap(),
        why: None,
        at: h.now,
    };
    store.put(ants_proto::trail_map_mark_key(&edge), serde_json::to_vec(&mark).unwrap().into()).await.unwrap();
}

async fn whole_map_proposals(h: &TrailHttpFixture) {
    use ants_proto::{ProposalKind, ProposalState};

    map_proposal_records(h).await;
    let f = &h.f;
    let key = &h.key;
    let jwt = &h.jwt;
    let read = async |tail: &str| {
        let path = f.path(tail);
        let (status, _, value) = call_at(h.address, signed("GET", &path, jwt, key, b"")).await;
        (status, value)
    };
    let (status, value) = read("/trail-map/proposals").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let page: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    fn ids(page: &api::Page<api::TrailMapProposal>) -> Vec<&str> {
        page.items.iter().map(|item| item.proposal.finding.as_str()).collect()
    }
    assert_eq!(ids(&page), ["7.1", "1.1", "8.2", "1.1", "7.2", "8.1"]);
    assert_eq!((page.items[0].ant.as_str(), page.items[0].dream), ("nav", 7));
    assert_eq!(
        (page.items[0].proposal.state, page.items[0].proposal.reason.as_deref()),
        (ProposalState::Proposed, Some("because"))
    );
    assert!(page.items[0].proposal.humans);
    let (status, value) = read("/trail-map/proposals?place=removed%40old").await;
    assert_eq!(status, StatusCode::OK);
    let scoped: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    assert_eq!(ids(&scoped), ["7.2", "8.1"]);
    let (status, value) = read("/trail-map/proposals?place=detail-trail").await;
    assert_eq!(status, StatusCode::OK);
    let scoped: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    assert_eq!(ids(&scoped), ["1.1"]);
    assert_eq!(scoped.items[0].proposal.kind, ProposalKind::Pave);
    let (status, value) = read("/trail-map/proposals?outcome=bug").await;
    assert_eq!(status, StatusCode::OK);
    let scoped: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    assert_eq!(ids(&scoped), ["8.2", "8.1"]);
    let (status, value) = read("/trail-map/proposals?outcome=absent").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["items"], json!([]));
    let (status, value) = read("/trail-map/proposals?from=start&outcome=bug").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["items"], json!([]));
    let (status, value) = read("/trail-map/proposals?from=http-trail&outcome=bug").await;
    assert_eq!(status, StatusCode::OK);
    let scoped: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    assert_eq!(ids(&scoped), ["8.2", "8.1"]);
    let (status, value) = read("/trail-map/proposals?limit=1").await;
    assert_eq!(status, StatusCode::OK);
    let first: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    assert_eq!(ids(&first), ["7.1"]);
    let cursor = first.next_cursor.unwrap();
    let (status, value) = read(&format!("/trail-map/proposals?limit=1&cursor={cursor}")).await;
    assert_eq!(status, StatusCode::OK);
    let next: api::Page<api::TrailMapProposal> = serde_json::from_value(value).unwrap();
    assert_eq!(ids(&next), ["1.1"]);
}

async fn map_proposal_errors(h: &TrailHttpFixture) {
    let f = &h.f;
    let key = &h.key;
    let jwt = &h.jwt;
    let read = async |tail: &str| {
        let path = f.path(tail);
        let (status, _, value) = call_at(h.address, signed("GET", &path, jwt, key, b"")).await;
        (status, value)
    };
    for query in [
        "from=bad!",
        "place=bad%",
        "outcome=bad!",
        "from=http-trail&place=http-trail",
        "outcome=bug&outcome=other",
        "limit=0",
        "cursor=!",
    ] {
        assert_eq!(read(&format!("/trail-map/proposals?{query}")).await.0, StatusCode::BAD_REQUEST, "{query}");
    }
    let web = KeyPair::new_user();
    let web_jwt = f.jwt(&web, "alice", "web");
    let path = f.path("/trail-map/proposals");
    assert_eq!(call_at(h.address, signed("GET", &path, &web_jwt, &web, b"")).await.0, StatusCode::OK);
    let forge = KeyPair::new_user();
    let forge_jwt = f.jwt(&forge, "forge", "forge");
    assert_eq!(call_at(h.address, signed("GET", &path, &forge_jwt, &forge, b"")).await.0, StatusCode::FORBIDDEN);
    h.js.delete_key_value(ants_proto::TRAILS_BUCKET).await.unwrap();
    let (status, value) = read("/trail-map/proposals").await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert!(!value["items"].as_array().unwrap().is_empty());
    let (status, value) = read("/trail-map/proposals?outcome=bug").await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    h.js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAILS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    h.js.delete_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    for tail in ["/trail-map/proposals", "/trail-map/proposals?outcome=bug", "/trail-map/proposals?from=http-trail"] {
        let (status, value) = read(tail).await;
        assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")), "{tail}");
    }
    h.js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAIL_MAP_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    let (status, value) = read("/trail-map/proposals").await;
    assert_eq!((status, &value["items"]), (StatusCode::OK, &json!([])));
}

async fn run_details_and_map_place_reads(h: &TrailHttpFixture) {
    use ants_proto::{CallAnswer, JournalEntry, TrailFunction};

    let f = &h.f;
    let kv = h.js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let run = RunId::generate();
    let record = run_record(run.clone(), h.now);
    kv.put(&record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let journal = f.path(&format!("/trail-runs/{run}/journal"));
    let pending = f.path(&format!("/trail-runs/{run}/pending"));
    let children = f.path(&format!("/trail-runs/{run}/children"));
    let web = KeyPair::new_user();
    let jwt = f.jwt(&web, "alice", "web");
    for path in [&journal, &pending, &children] {
        let (status, _, value) = call_at(h.address, signed("GET", path, &jwt, &web, b"")).await;
        assert_eq!(status, StatusCode::OK, "{path}: {value}");
        if path == &pending {
            assert_eq!(value, json!({"pending":[],"queued":[],"changes":[]}));
        } else {
            assert_eq!(value["items"], json!([]));
        }
    }
    let mut entry = JournalEntry {
        call: 2,
        function: TrailFunction::Agent,
        args: json!({"prompt":"second"}),
        answer: CallAnswer::Ok(json!(2)),
    };
    for (call, key) in [
        (2, ants_proto::trail_call_key(&record.conductor, &run, 2)),
        (1, ants_proto::trail_call_key(&record.conductor, &run, 1)),
    ] {
        entry.call = call;
        kv.put(&key, serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    }
    let other = RunId::generate();
    let unrelated = ants_proto::trail_call_key(&record.conductor, &other, 0);
    kv.put(&unrelated, serde_json::to_vec(&entry).unwrap().into()).await.unwrap();
    let malformed = ants_proto::trail_call_key(&record.conductor, &run, 3);
    kv.put(&malformed, b"broken".as_slice().into()).await.unwrap();
    run_pending_children_and_finished_reads(h, &run, record).await;
    map_place_detail_reads(h, &run).await;
}

async fn run_pending_children_and_finished_reads(h: &TrailHttpFixture, run: &RunId, mut record: ants_proto::TrailRun) {
    let f = &h.f;
    let kv = h.js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let journal = f.path(&format!("/trail-runs/{run}/journal"));
    let pending = f.path(&format!("/trail-runs/{run}/pending"));
    let children = f.path(&format!("/trail-runs/{run}/children"));
    let web = KeyPair::new_user();
    let jwt = f.jwt(&web, "alice", "web");
    kv.put(ants_proto::trail_session_key(&record.conductor, run), b"broken".as_slice().into()).await.unwrap();
    let (status, _, value) = call_at(h.address, signed("GET", &pending, &jwt, &web, b"")).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    let session = run_pending_session(h.now);
    kv.put(ants_proto::trail_session_key(&record.conductor, run), serde_json::to_vec(&session).unwrap().into())
        .await
        .unwrap();
    kv.put(
        ants_proto::trail_dump_key(&record.conductor, run, session.dump.as_deref().unwrap()),
        b"opaque dump".as_slice().into(),
    )
    .await
    .unwrap();
    let (status, _, value) = call_at(h.address, signed("GET", &journal, &jwt, &web, b"")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|v| v["call"].as_u64().unwrap()).collect::<Vec<_>>(),
        [1, 2]
    );
    let (status, _, value) = call_at(h.address, signed("GET", &pending, &jwt, &web, b"")).await;
    assert_eq!(
        (status, value["pending"][0]["call"].as_u64(), value["queued"][0]["call"].as_u64()),
        (StatusCode::OK, Some(4), Some(5))
    );
    assert!(value.get("session").is_none() && value.get("dump").is_none());
    assert_eq!(value["changes"], json!(session.changes));
    assert_eq!(value["changes"][0]["change"]["kind"], "switch_and_return");
    assert_eq!(value["changes"][0]["change"]["return_at"], "back");
    assert_eq!(value["changes"][0]["change"]["state"], json!({"key":"value"}));
    let child = run_pending_children(h, run, &record).await;
    let (status, _, value) = call_at(h.address, signed("GET", &children, &jwt, &web, b"")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        value["items"].as_array().unwrap().iter().map(|v| v["run"].as_str().unwrap()).collect::<Vec<_>>(),
        [child.run.as_str()]
    );
    record.state = ants_proto::RunState::Stopped { by: "dev-a".parse().unwrap() };
    kv.put(&record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let (status, _, value) = call_at(h.address, signed("GET", &pending, &jwt, &web, b"")).await;
    assert_eq!((status, value["pending"][0]["call"].as_u64()), (StatusCode::OK, Some(4)));
    record.state = ants_proto::RunState::Done { result: json!(null) };
    record.ended_at = Some(h.now);
    kv.put(&record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let (status, _, value) = call_at(h.address, signed("GET", &pending, &jwt, &web, b"")).await;
    assert_eq!(
        (status, &value["pending"], &value["queued"], &value["changes"]),
        (StatusCode::OK, &json!([]), &json!([]), &json!([]))
    );
    let (status, _, value) = call_at(h.address, signed("GET", &journal, &jwt, &web, b"")).await;
    assert_eq!((status, value["items"].as_array().unwrap().len()), (StatusCode::OK, 2));
    for route in ["journal", "pending", "children"] {
        let path = f.path(&format!("/trail-runs/{}/{}", RunId::generate(), route));
        assert_eq!(call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await.0, StatusCode::NOT_FOUND);
        let path = f.path(&format!("/trail-runs/bad!/{route}"));
        assert_eq!(call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await.0, StatusCode::BAD_REQUEST);
    }
}

fn run_pending_session(now: chrono::DateTime<Utc>) -> ants_proto::TrailSession {
    use ants_proto::{PendingCall, QueuedCall, TrailFunction, TrailSession};
    TrailSession {
        session: "opaque session never exposed".into(),
        dump: Some("f".repeat(64)),
        pending: vec![PendingCall {
            call: 4,
            function: TrailFunction::Agent,
            args: json!({"prompt":"pending"}),
            to: "dev-a".parse().unwrap(),
            thread: ants_proto::ThreadId::generate(),
            message: Uuid::new_v4(),
            sent_at: now,
            sent: true,
            turn_budget: 3,
            retries: 0,
            asked: false,
            phase: None,
        }],
        queued: vec![QueuedCall {
            call: 5,
            function: TrailFunction::Human,
            args: json!({"questions":[]}),
            phase: None,
        }],
        anew: vec![],
        changes: vec![ants_proto::HeldChange {
            call: 4,
            by: "dev-a".parse().unwrap(),
            thread: ants_proto::ThreadId::generate(),
            change: ants_proto::RouteChange {
                kind: ants_proto::ChangeKind::SwitchAndReturn,
                trail: Some("held-trail".parse().unwrap()),
                at: Some("fix".into()),
                state: Some(json!({"key":"value"})),
                return_at: Some("back".into()),
                reason: "held change reason".into(),
                run: None,
            },
            answer: None,
        }],
    }
}

async fn run_pending_children(
    h: &TrailHttpFixture,
    run: &RunId,
    record: &ants_proto::TrailRun,
) -> ants_proto::TrailRun {
    use ants_proto::TrailParent;
    let kv = h.js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let other = RunId::generate();
    let mut child = run_record(RunId::generate(), h.now);
    child.parent = Some(TrailParent { run: run.clone(), call: 2, origin_thread: record.thread.clone() });
    kv.put(&child.key(), serde_json::to_vec(&child).unwrap().into()).await.unwrap();
    let mut foreign = run_record(RunId::generate(), h.now);
    foreign.conductor = "dev-b".parse().unwrap();
    foreign.parent = child.parent.clone();
    kv.put(&foreign.key(), serde_json::to_vec(&foreign).unwrap().into()).await.unwrap();
    let mut unrelated = run_record(RunId::generate(), h.now);
    unrelated.parent = Some(TrailParent { run: other, call: 2, origin_thread: record.thread.clone() });
    kv.put(&unrelated.key(), serde_json::to_vec(&unrelated).unwrap().into()).await.unwrap();
    child
}

async fn map_place_detail_reads(h: &TrailHttpFixture, run: &RunId) {
    use ants_proto::{MapProposal, MapProposals, ProposalKind, ProposalState};

    let f = &h.f;
    let web = KeyPair::new_user();
    let jwt = f.jwt(&web, "alice", "web");
    let map = h.js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let store = h.js.get_key_value(ants_proto::TRAILS_BUCKET).await.unwrap();
    let saved = ants_proto::SavedTrail {
        name: "detail-trail".parse().unwrap(),
        description: "trail description".into(),
        phases: vec![],
        places: vec![],
        script: "1".into(),
        saved_by: ants_proto::Saver::Human { user: "alice".parse().unwrap() },
        saved_from: None,
        saved_at: h.now,
    };
    store.put("detail-trail", serde_json::to_vec(&saved).unwrap().into()).await.unwrap();
    let place = ants_proto::Place { trail: saved.name.clone(), at: None };
    let tip_store = h.js.get_key_value(ants_proto::TRAIL_TIPS_BUCKET).await.unwrap();
    let tip = ants_proto::TrailTip {
        trail: saved.name.clone(),
        id: ants_proto::TipId::generate(),
        writer: "dev-a".parse().unwrap(),
        text: "fork hint".into(),
        tip_key: Some(ants_proto::fork_tip_key(&place)),
        run: run.clone(),
        script: ants_proto::script_sha256(&saved.script),
        written_at: h.now,
        retired: None,
    };
    tip_store.put(tip.key(), serde_json::to_vec(&tip).unwrap().into()).await.unwrap();
    let mut unrelated_tip = tip.clone();
    unrelated_tip.id = ants_proto::TipId::generate();
    unrelated_tip.tip_key = Some("another".into());
    tip_store.put(unrelated_tip.key(), serde_json::to_vec(&unrelated_tip).unwrap().into()).await.unwrap();
    let proposal = |kind, places| MapProposal {
        finding: "1.1".into(),
        kind,
        places,
        summary: "proposal".into(),
        state: ProposalState::Open,
        reason: None,
        since: h.now,
        humans: false,
    };
    let proposals = MapProposals {
        ant: "dev-a".parse().unwrap(),
        dream: 1,
        at: h.now,
        proposals: vec![
            proposal(ProposalKind::Pave, vec![place.clone()]),
            proposal(ProposalKind::UnusedPlaces, vec!["elsewhere".parse().unwrap()]),
        ],
    };
    map.put(proposals.key(), serde_json::to_vec(&proposals).unwrap().into()).await.unwrap();
    let path = f.path("/trail-map/places/detail-trail");
    let (status, _, value) = call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await;
    assert_eq!((status, value["description"].as_str()), (StatusCode::OK, Some("trail description")));
    assert_eq!(value["proposals"].as_array().unwrap().len(), 1);
    assert_eq!(value["proposals"][0]["kind"], "pave");
    assert_eq!(value["tips"], json!([tip]));
    let mut waypoint = saved.clone();
    waypoint.name = "waypoint-trail".parse().unwrap();
    waypoint.places = vec![ants_proto::TrailPlace {
        at: Some("fix".into()),
        spec: ants_proto::PlaceSpec {
            description: "fix it".into(),
            outcomes: [("bug".into(), "a bug".into())].into(),
            ..Default::default()
        },
    }];
    store.put("waypoint-trail", serde_json::to_vec(&waypoint).unwrap().into()).await.unwrap();
    let path = f.path("/trail-map/places/waypoint-trail%40fix?outcome=bug");
    let (status, _, value) = call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await;
    assert_eq!((status, value["description"].as_str()), (StatusCode::OK, Some("fix it")));
    for query in ["outcome=wrong", "outcome=bug&outcome=wrong", "outcome=bug%"] {
        let path = f.path(&format!("/trail-map/places/waypoint-trail%40fix?{query}"));
        assert_eq!(call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await.0, StatusCode::BAD_REQUEST);
    }
    for (place, expected) in [
        ("missing", StatusCode::NOT_FOUND),
        ("bad!", StatusCode::BAD_REQUEST),
        ("detail-trail@missing", StatusCode::BAD_REQUEST),
        ("detail-trail?outcome=bad!", StatusCode::BAD_REQUEST),
    ] {
        let path = f.path(&format!("/trail-map/places/{place}"));
        assert_eq!(call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await.0, expected, "{place}");
    }
    for query in ["place=detail-trail%", "from=detail-trail%zz", "outcome=bug%"] {
        let path = f.path(&format!("/trail-map?{query}"));
        assert_eq!(call_at(h.address, signed("GET", &path, &jwt, &web, b"")).await.0, StatusCode::BAD_REQUEST);
    }
}

async fn saved_trail_routes(h: &TrailHttpFixture) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let js = &h.js;
    let now = h.now;
    let path = f.path("/trails");
    let (status, _, value) = call_at(address, signed("GET", &path, jwt, key, b"")).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value, json!({"items":[]}));
    let trail = ants_proto::SavedTrail {
        name: "service-trail".parse().unwrap(),
        description: "A service trail".into(),
        phases: vec![],
        places: vec![],
        script: "1".into(),
        saved_by: ants_proto::Saver::Human { user: "alice".parse().unwrap() },
        saved_from: None,
        saved_at: now,
    };
    let store = js.get_key_value(ants_proto::TRAILS_BUCKET).await.unwrap();
    let rev = store.put("service-trail", serde_json::to_vec(&trail).unwrap().into()).await.unwrap();
    let detail = f.path("/trails/service-trail");
    let (status, headers, value) = call_at(address, signed("GET", &detail, jwt, key, b"")).await;
    assert_eq!((status, value["script"].as_str()), (StatusCode::OK, Some("1")));
    assert_eq!(headers[header::ETAG].to_str().unwrap(), rev.to_string());
    for name in ["missing", "bad!", "00000000-0000-4000-8000-000000000001"] {
        let (status, _, value) =
            call_at(address, signed("GET", &f.path(&format!("/trails/{name}")), jwt, key, b"")).await;
        assert_eq!(
            (status, value["code"].as_str()),
            if name == "missing" {
                (StatusCode::NOT_FOUND, Some("not_found"))
            } else {
                (StatusCode::BAD_REQUEST, Some("invalid_request"))
            }
        );
    }
    let (status, _, value) = call_at(address, signed("GET", &path, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["name"].as_str()), (StatusCode::OK, Some("service-trail")));
    let mut saved = trail.clone();
    saved.name = "http-trail".parse().unwrap();
    let save = ants_proto::SaveTrailRequest::new(
        "alice".parse().unwrap(),
        ants_proto::TrailChange::Save { trail: saved, last: None },
    );
    let body = serde_json::to_vec(&save).unwrap();
    let path = f.path("/trails/http-trail");
    let mut req = signed("PUT", &path, jwt, key, &body);
    req.headers_mut().insert("idempotency-key", save.id.to_string().parse().unwrap());
    let (status, _, value) = call_at(address, req).await;
    assert_eq!((status, value["outcome"]["outcome"].as_str()), (StatusCode::OK, Some("done")));
    let mut req = signed("PUT", &path, jwt, key, &body);
    req.headers_mut().insert("idempotency-key", save.id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["outcome"]["outcome"], "done");
    let path = f.path("/trails/http-trail/tips");
    let (status, _, value) = call_at(address, signed("GET", &path, jwt, key, b"")).await;
    assert_eq!((status, value["items"].as_array().unwrap().len()), (StatusCode::OK, 0));
    let map = f.path("/trail-map");
    let (status, _, value) = call_at(address, signed("GET", &map, jwt, key, b"")).await;
    assert_eq!((status, value["items"].as_array().unwrap().len()), (StatusCode::OK, 0));
    for query in ["limit=0", "limit=1001", "limit=1&limit=2", "cursor=!", "outcome=bad!", "from=bad!"] {
        let path = f.path(&format!("/trail-map?{query}"));
        assert_eq!(call_at(address, signed("GET", &path, jwt, key, b"")).await.0, StatusCode::BAD_REQUEST);
    }
}

async fn map_edge_routes(h: &TrailHttpFixture) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let js = &h.js;
    let map = f.path("/trail-map");
    let edge = ants_proto::MapEdge {
        from: None,
        outcome: None,
        to: ants_proto::Place { trail: "http-trail".parse().unwrap(), at: None },
    };
    let mark = json!({"edge":edge,"mark":"pinned","why":"start here"});
    let body = serde_json::to_vec(&mark).unwrap();
    let path = f.path("/trail-map/edges/new");
    let mut req = signed("PUT", &path, jwt, key, &body);
    let id = Uuid::new_v4();
    req.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::OK);
    let mut req = signed("PUT", &path, jwt, key, &body);
    req.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["mark"]["mark"], "pinned");
    let (status, _, value) = call_at(address, signed("GET", &map, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["pinned"].as_bool()), (StatusCode::OK, Some(true)));
    let map_store = js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let stored = map_store.guarded_entry(&ants_proto::trail_map_mark_key(&edge)).await.unwrap().unwrap();
    let stored: ants_proto::MapMark = serde_json::from_slice(&stored.value).unwrap();
    assert_eq!((stored.edge, stored.mark), (edge.clone(), ants_proto::EdgeMark::Pinned));
    let edge_path = f.path(&format!("/trail-map/edges/{}", edge.id()));
    for (action, expected) in [("pin", "pinned"), ("ban", "banned"), ("pin", "pinned")] {
        let path = format!("{edge_path}/{action}");
        let mut req = signed("POST", &path, jwt, key, b"");
        req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
        let (status, _, value) = call_at(address, req).await;
        assert_eq!((status, value["mark"]["mark"].as_str()), (StatusCode::OK, Some(expected)));
        assert_eq!(value["mark"]["why"], json!(null));
    }
    let path = format!("{edge_path}/ban");
    assert_repeated(
        address,
        ("POST", &path),
        jwt,
        key,
        b"{\"mark\":\"pinned\"}",
        Uuid::new_v4(),
        (StatusCode::BAD_REQUEST, "invalid_request"),
    )
    .await;
    let invalid = json!({"mark":"pinned","why":"x".repeat(501)});
    let mut req = signed("PUT", &edge_path, jwt, key, &serde_json::to_vec(&invalid).unwrap());
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::BAD_REQUEST);
    assert_repeated(
        address,
        ("PUT", &edge_path),
        jwt,
        key,
        b"",
        Uuid::new_v4(),
        (StatusCode::BAD_REQUEST, "invalid_request"),
    )
    .await;
    let ban = json!({"mark":"banned"});
    let mut req = signed("PUT", &edge_path, jwt, key, &serde_json::to_vec(&ban).unwrap());
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["mark"]["mark"], "banned");
    let (status, _, value) = call_at(address, signed("GET", &map, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["banned"].as_bool()), (StatusCode::OK, Some(true)));
    let path = format!("{edge_path}/unpin");
    let mut req = signed("POST", &path, jwt, key, b"");
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["mark"], json!(null));
}

async fn map_place_routes(h: &TrailHttpFixture) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let map = f.path("/trail-map");
    let place = f.path("/trail-map/places/http-trail");
    let retire = json!({"retired":true,"why":"not yet"});
    let mut req = signed("PUT", &place, jwt, key, &serde_json::to_vec(&retire).unwrap());
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["retired"]["place"]["trail"], "http-trail");
    let (status, _, value) = call_at(address, signed("GET", &map, jwt, key, b"")).await;
    assert_eq!((status, value["retired"][0]["place"]["trail"].as_str()), (StatusCode::OK, Some("http-trail")));
    let mut req = signed("PUT", &place, jwt, key, b"{\"retired\":false}");
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["retired"], json!(null));
    for body in [&b""[..], &b"{\"why\":\"because\"}"[..], &b"{\"retired\":null}"[..]] {
        assert_repeated(
            address,
            ("PUT", &place),
            jwt,
            key,
            body,
            Uuid::new_v4(),
            (StatusCode::BAD_REQUEST, "invalid_request"),
        )
        .await;
    }
    for (action, body, expected) in [
        ("retire", &b""[..], Some(None)),
        ("restore", &b"{\"why\":\"restored\"}"[..], None),
        ("retire", &b"{\"why\":\"later\"}"[..], Some(Some("later"))),
        ("restore", &b""[..], None),
    ] {
        let path = format!("{place}/{action}");
        let mut req = signed("POST", &path, jwt, key, body);
        req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
        let (status, _, value) = call_at(address, req).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        match expected {
            Some(why) => {
                assert_eq!(value["retired"]["place"]["trail"], "http-trail");
                assert_eq!(value["retired"]["why"], json!(why));
            }
            None => assert_eq!(value["retired"], json!(null)),
        }
    }
    for (action, body) in [
        ("retire", &b"{\"retired\":false}"[..]),
        ("restore", &b"{\"retired\":true}"[..]),
        ("retire", &b"{\"retired\":null}"[..]),
    ] {
        let path = format!("{place}/{action}");
        assert_repeated(
            address,
            ("POST", &path),
            jwt,
            key,
            body,
            Uuid::new_v4(),
            (StatusCode::BAD_REQUEST, "invalid_request"),
        )
        .await;
    }
}

async fn tip_routes(h: &TrailHttpFixture) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let js = &h.js;
    let now = h.now;
    let map = f.path("/trail-map");
    let place = f.path("/trail-map/places/http-trail");
    let retire = json!({"retired":true,"why":"not yet"});
    let ratings = f.path("/trails/http-trail/ratings");
    let (status, _, value) = call_at(address, signed("GET", &ratings, jwt, key, b"")).await;
    assert_eq!((status, value["items"].as_array().unwrap().len()), (StatusCode::OK, 0));
    let tip_store = js.get_key_value(ants_proto::TRAIL_TIPS_BUCKET).await.unwrap();
    let tip_id = ants_proto::TipId::generate();
    for writer in ["dev-a", "dev-b"] {
        let tip = ants_proto::TrailTip {
            trail: "http-trail".parse().unwrap(),
            id: tip_id.clone(),
            writer: writer.parse().unwrap(),
            text: format!("tip by {writer}"),
            tip_key: (writer == "dev-b").then(|| "review".to_owned()),
            run: RunId::generate(),
            script: ants_proto::script_sha256(if writer == "dev-b" { "1" } else { "old" }),
            written_at: now,
            retired: None,
        };
        tip_store.put(tip.key(), serde_json::to_vec(&tip).unwrap().into()).await.unwrap();
        if writer == "dev-b" {
            let vote = ants_proto::TipVote {
                voter: "dev-c".parse().unwrap(),
                verdict: ants_proto::TipVerdict::Helpful,
                reason: Some("verified".into()),
                text: tip.text_sha256(),
                script: Some(tip.script.clone()),
                at: now,
            };
            tip_store.put(tip.vote_key(&vote.voter), serde_json::to_vec(&vote).unwrap().into()).await.unwrap();
        }
    }
    let tip_path = f.path(&format!("/trails/http-trail/tips/{tip_id}/retire"));
    assert_repeated(address, ("POST", &tip_path), jwt, key, b"", Uuid::new_v4(), (StatusCode::CONFLICT, "conflict"))
        .await;
    let ant_key = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant_key, "dev-a", "ant");
    let mut req = signed("PUT", &place, &ant_jwt, &ant_key, &serde_json::to_vec(&retire).unwrap());
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::FORBIDDEN);
    let web_key = KeyPair::new_user();
    let web_jwt = f.jwt(&web_key, "alice", "web");
    assert_eq!(call_at(address, signed("GET", &map, &web_jwt, &web_key, b"")).await.0, StatusCode::OK);
    let mut req = signed("PUT", &place, &web_jwt, &web_key, &serde_json::to_vec(&retire).unwrap());
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::FORBIDDEN);
    let mut req = signed("POST", &tip_path, &ant_jwt, &ant_key, b"");
    req.headers_mut().insert("idempotency-key", Uuid::new_v4().to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::FORBIDDEN);
    let tip_path = format!("{tip_path}?writer=dev-a");
    let mut req = signed("POST", &tip_path, jwt, key, b"");
    let tip_request = Uuid::new_v4();
    req.headers_mut().insert("idempotency-key", tip_request.to_string().parse().unwrap());
    let (status, _, value) = call_at(address, req).await;
    assert_eq!((status, value["retired"]["by"].as_str()), (StatusCode::OK, Some("alice")));
    let mut req = signed("POST", &tip_path, jwt, key, b"");
    req.headers_mut().insert("idempotency-key", tip_request.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["writer"], "dev-a");
    assert!(
        tip_store
            .guarded_entry(&ants_proto::trail_tip_retired_key(
                &"http-trail".parse().unwrap(),
                &"dev-a".parse().unwrap(),
                &tip_id
            ))
            .await
            .unwrap()
            .is_some()
    );
    tip_filters(h).await;
}

async fn tip_filters(h: &TrailHttpFixture) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let tips = f.path("/trails/http-trail/tips");
    let (status, _, value) = call_at(address, signed("GET", &tips, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["writer"].as_str()), (StatusCode::OK, Some("dev-b")));
    assert_eq!(value["items"][0]["status"], "live");
    assert_eq!(value["items"][0]["older_script"], false);
    assert_eq!(value["items"][0]["helpful"], 1);
    assert_eq!(value["items"][0]["votes"][0]["voter"], "dev-c");
    let all = f.path("/trails/http-trail/tips?all=true&limit=1");
    let (status, _, value) = call_at(address, signed("GET", &all, jwt, key, b"")).await;
    assert_eq!((status, value["items"].as_array().unwrap().len()), (StatusCode::OK, 1));
    let next = format!("{all}&cursor={}", value["next_cursor"].as_str().unwrap());
    let (status, _, value) = call_at(address, signed("GET", &next, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["status"].as_str()), (StatusCode::OK, Some("retired by alice")));
    assert_eq!(value["items"][0]["live"], false);
    assert_eq!(value["items"][0]["older_script"], true);
    let keyed = f.path("/trails/http-trail/tips?key=review&all=true");
    let (_, _, value) = call_at(address, signed("GET", &keyed, jwt, key, b"")).await;
    assert_eq!(value["items"][0]["writer"], "dev-b");
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    let keyed = f.path("/trails/http-trail/tips?key=other&all=true");
    let (_, _, value) = call_at(address, signed("GET", &keyed, jwt, key, b"")).await;
    assert_eq!(value["items"], json!([]));
    let invalid = f.path("/trails/http-trail/tips?all=wrong");
    assert_eq!(call_at(address, signed("GET", &invalid, jwt, key, b"")).await.0, StatusCode::BAD_REQUEST);
}

async fn run_routes(h: &TrailHttpFixture) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let js = &h.js;
    let now = h.now;
    let ant_key = KeyPair::new_user();
    let ant_jwt = f.jwt(&ant_key, "dev-a", "ant");
    let ratings = f.path("/trails/http-trail/ratings");
    let run = RunId::generate();
    let path = f.path(&format!("/trail-runs/{run}"));
    let (status, _, value) = call_at(address, signed("GET", &path, jwt, key, b"")).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::NOT_FOUND, Some("not_found")));
    let mut record = run_record(run.clone(), now);
    record.state = ants_proto::RunState::Done { result: json!(null) };
    record.ended_at = Some(now);
    record.route.push(ants_proto::TrailLeg {
        trail: Some("http-trail".parse().unwrap()),
        local: false,
        at: None,
        phases: vec![],
        script: "1".into(),
        args: json!(null),
        first_call: 0,
        started_at: now,
        steps: 0,
        via: ants_proto::LegVia::default(),
        outcome: None,
    });
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let rev = kv.put(&record.key(), serde_json::to_vec(&record).unwrap().into()).await.unwrap();
    let (status, headers, value) = call_at(address, signed("GET", &path, jwt, key, b"")).await;
    assert_eq!((status, value["run"].as_str()), (StatusCode::OK, Some(run.as_str())));
    assert_eq!(headers[header::ETAG].to_str().unwrap(), rev.to_string());
    let list = f.path("/trail-runs?limit=1");
    let (status, _, value) = call_at(address, signed("GET", &list, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["run"].as_str()), (StatusCode::OK, Some(run.as_str())));
    let rate_path = f.path(&format!("/trail-runs/{run}/rate"));
    let rate = api::TrailRateRequest {
        id: Uuid::new_v4(),
        outcome: ants_proto::RatingOutcome::Worked,
        task: "test routes".into(),
        why: "passed".into(),
    };
    let rate_body = serde_json::to_vec(&rate).unwrap();
    let mut req = signed("POST", &rate_path, jwt, key, &rate_body);
    req.headers_mut().insert("idempotency-key", rate.id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::FORBIDDEN);
    let mut req = signed("POST", &rate_path, &ant_jwt, &ant_key, &rate_body);
    req.headers_mut().insert("idempotency-key", rate.id.to_string().parse().unwrap());
    let (status, _, value) = call_at(address, req).await;
    assert_eq!((status, value["trails"][0].as_str()), (StatusCode::OK, Some("http-trail")));
    let mut req = signed("POST", &rate_path, &ant_jwt, &ant_key, &rate_body);
    req.headers_mut().insert("idempotency-key", rate.id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.2["trails"][0], "http-trail");
    let (status, _, value) = call_at(address, signed("GET", &ratings, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["outcome"].as_str()), (StatusCode::OK, Some("worked")));
    let mut replacement = rate.clone();
    replacement.id = Uuid::new_v4();
    replacement.outcome = ants_proto::RatingOutcome::Failed;
    let mut req = signed("POST", &rate_path, &ant_jwt, &ant_key, &serde_json::to_vec(&replacement).unwrap());
    req.headers_mut().insert("idempotency-key", replacement.id.to_string().parse().unwrap());
    assert_eq!(call_at(address, req).await.0, StatusCode::OK);
    let (status, _, value) = call_at(address, signed("GET", &ratings, jwt, key, b"")).await;
    assert_eq!((status, value["items"][0]["outcome"].as_str()), (StatusCode::OK, Some("failed")));
    assert_eq!(value["items"].as_array().unwrap().len(), 1);
    let rating_store = js.get_key_value(ants_proto::TRAIL_RATINGS_BUCKET).await.unwrap();
    let rating = rating_store
        .guarded_entry(&ants_proto::trail_rating_key(&"http-trail".parse().unwrap(), &"dev-a".parse().unwrap(), &run))
        .await
        .unwrap()
        .unwrap();
    let stored: ants_proto::TrailRating = serde_json::from_slice(&rating.value).unwrap();
    assert_eq!(stored.outcome, ants_proto::RatingOutcome::Failed);
    let map_store = js.get_key_value(ants_proto::TRAIL_MAP_BUCKET).await.unwrap();
    let credit = map_store
        .guarded_entry(&ants_proto::trail_map_credit_key(&"dev-a".parse().unwrap(), &run))
        .await
        .unwrap()
        .unwrap();
    let credit: ants_proto::MapCredit = serde_json::from_slice(&credit.value).unwrap();
    assert_eq!(credit.source, ants_proto::CreditSource::Own);
    foreign_controls(h, run).await;
}

async fn foreign_controls(h: &TrailHttpFixture, run: RunId) {
    let f = &h.f;
    let jwt = &h.jwt;
    let key = &h.key;
    let address = h.address;
    let path = f.path(&format!("/trail-runs/{run}/stop"));
    let request = TrailRequest::new("dev-a".parse().unwrap(), "bob".parse().unwrap(), TrailAction::Stop { run });
    let body = serde_json::to_vec(&request).unwrap();
    assert_repeated(address, ("POST", &path), jwt, key, &body, request.id, (StatusCode::FORBIDDEN, "not_yours")).await;
    assert_repeated(
        address,
        ("DELETE", &f.path("/trails/missing")),
        jwt,
        key,
        b"",
        Uuid::new_v4(),
        (StatusCode::NOT_FOUND, "not_found"),
    )
    .await;
}

async fn assert_repeated(
    address: std::net::SocketAddr,
    request: (&str, &str),
    jwt: &str,
    key: &KeyPair,
    body: &[u8],
    id: Uuid,
    expected: (StatusCode, &str),
) {
    for _ in 0..2 {
        let mut req = signed(request.0, request.1, jwt, key, body);
        req.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
        let (actual, _, value) = call_at(address, req).await;
        assert_eq!((actual, value["code"].as_str()), (expected.0, Some(expected.1)));
    }
}

fn run_record(run: RunId, now: DateTime<Utc>) -> ants_proto::TrailRun {
    ants_proto::TrailRun {
        run,
        conductor: "dev-a".parse().unwrap(),
        route: vec![],
        returns: vec![],
        detours: vec![],
        navigation: None,
        goal: None,
        explored: 0,
        owner: Some("alice".parse().unwrap()),
        thread: ants_proto::ThreadId::generate(),
        parent: None,
        spends_from: None,
        grants: vec![],
        origin: ants_proto::provider::Origin {
            by: ants_proto::provider::Starter::Human { user: "alice".parse().unwrap() },
            channel: None,
        },
        untrusted_task: false,
        work_branch: None,
        limits: ants_proto::TrailLimits::DEFAULT,
        state: ants_proto::RunState::Running,
        phase: None,
        steps: 0,
        turns: 0,
        started_at: now,
        updated_at: now,
        ended_at: None,
        last_end_at: None,
        rated_at: None,
        stopped_at: None,
    }
}

#[tokio::test]
async fn trail_scopes_snapshot_replay_and_revoke() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-runs&scope=trail-run%3Arun"));
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", "bad".parse().unwrap());
    let (status, _, value) = f.call(req).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::BAD_REQUEST, Some("invalid_cursor")));
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", "bad".parse().unwrap());
    assert_eq!(f.call(req).await.2["code"], "invalid_cursor");
    let path = f.path(&format!("/events?stream={stream}&scope=trail-runs&scope=forbidden"));
    assert_eq!(f.signed("GET", &path, &jwt, &key, b"").await.0, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn drain_ends_open_trail_sse_without_waiting_for_keepalives() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let creds = f.state.join("server.creds");
    credentials(&creds, &f.jwt(&server, "server", "server"), &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    progress_bucket(&js).await;
    let service = progress_service(&f, &nats, &creds);
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepting = service.clone();
    let accept = tokio::spawn(async move { accepting.accept(listener).await.unwrap() });
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-runs"));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let mut response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(initial_event(response.body_mut()).await.1, "snapshot");
    let colony = service.colony(&f.account.public_key()).unwrap();
    let who = principal(&f, &key, &jwt);
    assert!(colony.has_stream(&who, stream));
    let draining = service.clone();
    let drain = tokio::spawn(async move { draining.drain().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        assert!(response.body_mut().frame().await.is_none());
        drain.await.unwrap();
    })
    .await
    .expect("drain must close an active trail SSE response");
    assert!(connection.await.unwrap().is_ok());
    ants_test_support::eventually("trail drain unregisters its stream", async || !colony.has_stream(&who, stream))
        .await;
    accept.abort();
}

#[tokio::test]
async fn trail_run_snapshots_filter_progress_and_replay_after_reconnect() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let service_jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("server.creds");
    credentials(&creds, &service_jwt, &server);
    let client = async_nats::connect(&nats.url).await.unwrap();
    let js = async_nats::jetstream::new(client);
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
    let config = Config::parse(&format!(
        "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
        f.account.public_key(),
        f.state.display(),
        nats.url,
        creds.display()
    ))
    .unwrap();
    let service = Service::new(config).unwrap();
    let listener = service.bind().await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = service.clone();
    let task = tokio::spawn(async move { serving.accept(listener).await.unwrap() });
    let kv = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await.unwrap();
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread,
        ants_proto::StatusUpdate::Phase { run: run.clone(), phase: "review".into() },
    );
    let key_name = format!("server.progress.{run}.phase");
    let rev = kv.put(&key_name, serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-run%3A{run}"));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    let frame = frame.into_data().unwrap();
    let frame = std::str::from_utf8(frame.as_ref()).unwrap();
    assert!(frame.contains("event: snapshot"), "{frame}");
    assert!(frame.contains("trail_progress"), "{frame}");
    let cursor = frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap();
    let codec = crate::trails::cursor_codec(&service.colony(&f.account.public_key()).unwrap()).unwrap();
    let decoded = codec
        .decode_colony(
            cursor,
            &crate::trails::server_id(&service.colony(&f.account.public_key()).unwrap()),
            &f.account.public_key(),
            &principal(&f, &key, &jwt).cursor(),
        )
        .unwrap();
    assert_eq!(decoded.scopes[&format!("trail-run:{run}")].pos, rev);
    drop(body);
    connection.abort();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        event.thread_id,
        ants_proto::StatusUpdate::Phase { run: run.clone(), phase: "report".into() },
    );
    let next = kv.put(&key_name, serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let mut req = signed("GET", &path, &jwt, &key, b"");
    req.headers_mut().insert("last-event-id", cursor.parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(req).await.unwrap();
    let mut body = response.into_body();
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    let frame = frame.into_data().unwrap();
    let frame = std::str::from_utf8(frame.as_ref()).unwrap();
    assert!(frame.contains("event: change"), "{frame}");
    assert!(frame.contains("report"), "{frame}");
    assert!(frame.contains(&format!("\"rev\":{next}")), "{frame}");
    drop(body);
    connection.abort();
    let colony = service.colony(&f.account.public_key()).unwrap();
    let who = principal(&f, &key, &jwt);
    ants_test_support::eventually("trail body drops its registration", async || !colony.has_stream(&who, stream)).await;
    trail_revocation(&service, &f, &key, &jwt, &run).await;
    task.abort();
}

async fn trail_revocation(service: &Service, f: &Fixture, key: &KeyPair, jwt: &str, run: &RunId) {
    let colony = service.colony(&f.account.public_key()).unwrap();
    let who = principal(f, key, jwt);
    let stream = Uuid::new_v4();
    let path = f.path(&format!("/events?stream={stream}&scope=trail-run%3A{run}"));
    let request = signed("GET", &path, jwt, key, b"");
    let response = service.trail_events(&path, request.headers(), &who, &colony, Vec::new()).await.unwrap();
    assert!(colony.has_stream(&who, stream));
    let mut body = response.into_body();
    colony
        .revoke(ants_proto::DeviceRevocation {
            key: key.public_key(),
            revoked_at: u64::try_from(Utc::now().timestamp()).unwrap(),
            ..Default::default()
        })
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    assert_eq!(frame.into_data().unwrap(), "event: revoked\ndata: {\"reason\":\"revoked\"}\n\n");
    assert!(body.frame().await.is_none());
    assert!(!colony.has_stream(&who, stream));
}

#[tokio::test]
async fn mixed_messaging_and_trail_snapshots_share_a_cursor_and_replay_without_skipping() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let server = KeyPair::new_user();
    let service_jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("mixed.creds");
    credentials(&creds, &service_jwt, &server);
    let (service, address, task) = messaging_service(&f, &nats, &creds).await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    let kv = js
        .create_key_value(async_nats::jetstream::kv::Config {
            bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
            history: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let approval = ants_proto::ApprovalRequest::new(
        "dev-a".parse().unwrap(),
        thread.clone(),
        ants_proto::ToolCall::default(),
        Vec::new(),
        Duration::from_secs(60),
    );
    let decision = approval.decide(ants_proto::Verdict::AllowOnce);
    let publish = async |subject: String, body: &serde_json::Value| {
        js.publish(subject, serde_json::to_vec(body).unwrap().into()).await.unwrap().await.unwrap().sequence
    };
    let approval_seq = publish(approval.subject(), &serde_json::to_value(&approval).unwrap()).await;
    let decision_seq = publish(decision.subject(), &serde_json::to_value(&decision).unwrap()).await;
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread.clone(),
        ants_proto::StatusUpdate::Phase { run: run.clone(), phase: "review".into() },
    );
    kv.put(&format!("server.progress.{run}.phase"), serde_json::to_vec(&event).unwrap().into()).await.unwrap();
    let stream = Uuid::new_v4();
    let path = f.path(&format!(
        "/events?stream={stream}&scope=thread-states%3Aalice&scope=thread%3A{thread}&scope=trail-run%3A{run}"
    ));
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(signed("GET", &path, &jwt, &key, b"")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first = next_frame(&mut body).await;
    let second = next_frame(&mut body).await;
    let third = next_frame(&mut body).await;
    assert!(first.contains("thread-states:alice"), "{first}");
    assert!(second.contains(&format!("thread:{thread}")), "{second}");
    assert!(third.contains("trail_progress"), "{third}");
    assert_mixed_thread_entities(&second, &approval, approval_seq, &decision, decision_seq);
    let codec = service.colony(&f.account.public_key()).unwrap().cursor_codec().unwrap();
    let cursor = |frame: &str| frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap().to_owned();
    let decoded = codec
        .decode_colony(&cursor(&first), "ants-server", &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    assert!(decoded.scopes.contains_key("thread-states:alice"));
    let decoded = codec
        .decode_colony(&cursor(&second), "ants-server", &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    assert!(decoded.scopes.contains_key("thread-states:alice"));
    assert!(decoded.scopes.contains_key(&format!("thread:{thread}")));
    assert!(!decoded.scopes.contains_key(&format!("trail-run:{run}")));
    let decoded = codec
        .decode_colony(&cursor(&third), "ants-server", &f.account.public_key(), &principal(&f, &key, &jwt).cursor())
        .unwrap();
    assert!(decoded.scopes.contains_key("thread-states:alice"));
    assert!(decoded.scopes.contains_key(&format!("thread:{thread}")));
    assert!(decoded.scopes.contains_key(&format!("trail-run:{run}")));
    let generic = api::Cursor { server: service.state.server.clone(), ..decoded };
    let token = service.state.cursor.colony(&generic).unwrap();
    drop(body);
    let path = f.path(&format!(
        "/events?stream={}&scope=thread-states%3Aalice&scope=thread%3A{thread}&scope=trail-run%3A{run}",
        Uuid::new_v4()
    ));
    let mut request = signed("GET", &path, &jwt, &key, b"");
    request.headers_mut().insert("last-event-id", token.parse().unwrap());
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let reconnect = tokio::spawn(conn);
    let response = sender.send_request(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    reconnect.abort();
    connection.abort();
    task.abort();
}

fn assert_mixed_thread_entities(
    frame: &str,
    approval: &ants_proto::ApprovalRequest,
    approval_seq: u64,
    decision: &ants_proto::ApprovalDecision,
    decision_seq: u64,
) {
    let data = frame.lines().find_map(|line| line.strip_prefix("data: ")).unwrap();
    let data: serde_json::Value = serde_json::from_str(data).unwrap();
    let entities = data["entities"].as_array().unwrap();
    assert_eq!(entities.len(), 2);
    assert_eq!(entities[0]["key"], approval.id.to_string());
    assert_eq!(entities[0]["rev"], approval_seq);
    assert_eq!(entities[0]["body"], serde_json::to_value(approval).unwrap());
    assert_eq!(entities[1]["key"], format!("dec10000-0000-0000-0000-{decision_seq:012x}"));
    assert_eq!(entities[1]["rev"], decision_seq);
    assert_eq!(entities[1]["body"], serde_json::to_value(decision).unwrap());
    assert_ne!(entities[0]["key"], entities[1]["key"]);
}

#[tokio::test]
async fn durable_progress_survives_service_restart_and_redelivers_after_a_failed_kv_write() {
    let Some(nats) = ants_test_support::NatsServer::start() else { return };
    let f = Fixture::new().await;
    let server = KeyPair::new_user();
    let jwt = f.jwt(&server, "server", "server");
    let creds = f.state.join("durable.creds");
    credentials(&creds, &jwt, &server);
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    js.create_stream(ants_daemon::hub::stream_config()).await.unwrap();
    progress_bucket(&js).await;
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = |phase: &str| {
        ants_proto::StatusEvent::new(
            "dev-a".parse().unwrap(),
            thread.clone(),
            ants_proto::StatusUpdate::Phase { run: run.clone(), phase: phase.into() },
        )
    };
    publish_progress(&js, &event("before")).await;
    let service = progress_service(&f, &nats, &creds);
    service.start_progress().await.unwrap();
    let key = format!("server.progress.{run}.phase");
    ants_test_support::eventually("progress published while the service was down", async || {
        stored_phase(&js, &key).await.as_deref() == Some("before")
    })
    .await;
    service.progress.get().unwrap().abort();
    publish_progress(&js, &event("during")).await;
    let service = progress_service(&f, &nats, &creds);
    service.start_progress().await.unwrap();
    ants_test_support::eventually("progress published during service restart", async || {
        stored_phase(&js, &key).await.as_deref() == Some("during")
    })
    .await;
    js.delete_stream(ants_proto::subject::kv_stream(ants_proto::TRAIL_RUNS_BUCKET)).await.unwrap();
    publish_progress(&js, &event("after-failure")).await;
    let stream = js.get_stream(ants_proto::STREAM).await.unwrap();
    let mut consumer: async_nats::jetstream::consumer::PullConsumer =
        stream.get_consumer("trail-progress-service").await.unwrap();
    ants_test_support::eventually("the failed KV write remains unacked", async || {
        consumer.info().await.unwrap().num_ack_pending > 0
    })
    .await;
    assert!(stored_phase(&js, &key).await.is_none());
    progress_bucket(&js).await;
    ants_test_support::eventually("the failed KV write is retried and acknowledged", async || {
        stored_phase(&js, &key).await.as_deref() == Some("after-failure")
            && consumer.info().await.unwrap().num_ack_pending == 0
    })
    .await;
    service.progress.get().unwrap().abort();
}

fn progress_service(f: &Fixture, nats: &ants_test_support::NatsServer, creds: &std::path::Path) -> Service {
    Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{}\"\ncreds = \"{}\"",
            f.account.public_key(),
            f.state.display(),
            nats.url,
            creds.display()
        ))
        .unwrap(),
    )
    .unwrap()
}

async fn progress_bucket(js: &async_nats::jetstream::Context) {
    js.create_key_value(async_nats::jetstream::kv::Config {
        bucket: ants_proto::TRAIL_RUNS_BUCKET.into(),
        history: 10,
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn publish_progress(js: &async_nats::jetstream::Context, event: &ants_proto::StatusEvent) {
    let subject = event.trail_progress_subject().unwrap();
    let id = Uuid::new_v4().to_string();
    ants_daemon::bus::store(js, subject, event, &id).await.unwrap();
}

async fn stored_phase(js: &async_nats::jetstream::Context, key: &str) -> Option<String> {
    let Ok(kv) = js.get_key_value(ants_proto::TRAIL_RUNS_BUCKET).await else { return None };
    let value = kv.guarded_get(key).await.ok()??;
    let event = serde_json::from_slice::<ants_proto::StatusEvent>(&value).ok()?;
    match event.update {
        ants_proto::StatusUpdate::Phase { phase, .. } => Some(phase),
        _ => None,
    }
}

async fn next_frame(body: &mut hyper::body::Incoming) -> String {
    let frame = tokio::time::timeout(Duration::from_secs(3), body.frame()).await.unwrap().unwrap().unwrap();
    String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap()
}

#[tokio::test]
async fn replay_frames_do_not_advance_later_scopes_before_their_events() {
    let f = Fixture::new().await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let principal = principal(&f, &key, &jwt);
    let colony = f.service.colony(&f.account.public_key()).unwrap();
    let codec = crate::trails::cursor_codec(&colony).unwrap();
    let source = api::CursorSource { kind: "js".into(), incarnation: "source".into() };
    let a = api::Scope::new("trail-run:a").unwrap();
    let b = api::Scope::new("trail-run:b").unwrap();
    let old = api::Cursor {
        v: api::CursorCodec::VERSION,
        epoch: colony.restore_epoch(),
        colony: colony.key.clone(),
        scopes: [
            (a.to_string(), api::Position { pos: 1, source: source.clone() }),
            (b.to_string(), api::Position { pos: 1, source: source.clone() }),
        ]
        .into(),
        server: crate::trails::server_id(&colony),
        principal: principal.cursor(),
    };
    let events = [(&a, 8), (&b, 9)]
        .into_iter()
        .map(|(scope, rev)| {
            api::Event::Change(api::Change {
                scope: scope.clone(),
                kind: api::EntityKind::TrailRun,
                key: "run".into(),
                rev,
                op: api::ChangeOp::Delete,
                body: None,
            })
        })
        .collect();
    let positions = [
        (a.to_string(), api::Position { pos: 8, source: source.clone() }),
        (b.to_string(), api::Position { pos: 9, source: source.clone() }),
    ]
    .into();
    let frames =
        crate::trails::initial_frames(events, &positions, Some(&old), &source, &codec, &colony, &principal).unwrap();
    let decode = |frame: &str| {
        codec
            .decode_colony(
                frame.lines().find_map(|line| line.strip_prefix("id: ")).unwrap(),
                &crate::trails::server_id(&colony),
                &colony.key,
                &principal.cursor(),
            )
            .unwrap()
    };
    let first = decode(&frames[1]);
    assert_eq!(first.scopes[b.as_str()].pos, 1);
    let second = decode(&frames[0]);
    assert_eq!(second.scopes[b.as_str()].pos, 9);
}

#[test]
fn trail_progress_filters_unrelated_status_and_preserves_step_identity() {
    let run = RunId::generate();
    let thread = ants_proto::ThreadId::generate();
    let event = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread.clone(),
        ants_proto::StatusUpdate::Step {
            run: run.clone(),
            call: 3,
            label: Some("review".into()),
            phase: None,
            to: "dev-b".parse().unwrap(),
            step_thread: thread.clone(),
            stage: ants_proto::StepStage::Started,
        },
    );
    assert_eq!(ants_client::trails::progress_run(&event), Some(&run));
    let value = serde_json::to_vec(&event).unwrap();
    let key = format!("server.progress.{run}.step.3.{thread}");
    let (kind, id, body) = crate::trails::entity(&key, Some(&value)).unwrap();
    assert_eq!((kind, id), (api::EntityKind::TrailProgress, format!("{run}.step.3.{thread}")));
    assert_eq!(body.unwrap()["call"], 3);
    let unrelated = ants_proto::StatusEvent::new(
        "dev-a".parse().unwrap(),
        thread,
        ants_proto::StatusUpdate::State { state: ants_proto::State::Working },
    );
    assert!(ants_client::trails::progress_run(&unrelated).is_none());
}

async fn call_at(address: std::net::SocketAddr, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
    let (mut sender, conn) = http1::handshake(TokioIo::new(TcpStream::connect(address).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = tokio::time::timeout(Duration::from_secs(3), sender.send_request(request)).await.unwrap().unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = response.collect().await.unwrap().to_bytes();
    let value = if body.is_empty() { Value::Null } else { serde_json::from_slice(&body).unwrap() };
    connection.abort();
    (status, headers, value)
}
