//! Public board writes store their effects, enforce roles and revisions, and reach board snapshots and events.

use super::*;
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::{Board, BoardPause, ChannelEntry, HumanEntry, Team, TeamDirectory};

async fn call(
    port: u16,
    caller: (&str, &KeyPair),
    method: &str,
    path: &str,
    body: &Value,
    id: Uuid,
    revision: Option<&str>,
) -> (StatusCode, HeaderMap, Value) {
    let (jwt, key) = caller;
    let data = serde_json::to_vec(body).unwrap();
    let mut request = signed(method, path, jwt, key, &data);
    request.headers_mut().insert("idempotency-key", id.to_string().parse().unwrap());
    if let Some(revision) = revision {
        request.headers_mut().insert("if-match", revision.parse().unwrap());
    }
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let response = sender.send_request(request).await.unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let data = response.collect().await.unwrap().to_bytes();
    connection.abort();
    (status, headers, serde_json::from_slice(&data).unwrap())
}

async fn fixture()
-> Option<(Fixture, ants_test_support::NatsServer, async_nats::jetstream::Context, u16, JoinHandle<()>)> {
    let nats = ants_test_support::NatsServer::start()?;
    let f = Fixture::new().await;
    let js = async_nats::jetstream::new(async_nats::connect(&nats.url).await.unwrap());
    task_stores(&js).await;
    for bucket in [ants_proto::CHANNELS_BUCKET] {
        js.create_key_value(async_nats::jetstream::kv::Config {
            bucket: bucket.into(),
            history: 5,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let (port, running) = task_service(&f, &nats.url).await;
    Some((f, nats, js, port, running))
}

async fn fresh_service(f: &Fixture, url: &str) -> (u16, JoinHandle<()>) {
    let (port, running, _) = fresh_service_with_state(f, url).await;
    (port, running)
}

async fn fresh_service_with_state(f: &Fixture, url: &str) -> (u16, JoinHandle<()>, Service) {
    let port = ants_test_support::free_port();
    let service = Service::new(
        Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:{port}\"\ncolony = \"{}\"\nstate_dir = \"{}\"\nnats = \"{url}\"\ncreds = \"{}\"",
            f.account.public_key(),
            f.state.join(format!("retry-{}", Uuid::now_v7())).display(),
            f.state.join("task.creds").display(),
        ))
        .unwrap(),
    )
    .unwrap();
    let clone = service.clone();
    let running = tokio::spawn(async move { Box::pin(clone.run()).await.unwrap() });
    ants_test_support::eventually("fresh board service", async || {
        TcpStream::connect(("127.0.0.1", port)).await.is_ok()
    })
    .await;
    (port, running, service)
}

fn team(name: &str, members: &[&str]) -> Team {
    let mut team = Team::unled(name.parse().unwrap(), "alice".parse().unwrap());
    team.members = members.iter().map(|name| name.parse().unwrap()).collect();
    team
}

async fn references(js: &async_nats::jetstream::Context) {
    let teams = DirectKv::whole(js, None, ants_proto::TEAMS_BUCKET).await.unwrap();
    let directory = TeamDirectory { teams: vec![team("team", &["dev-a"]), team("other", &["dev-b"])] };
    teams.put(ants_proto::TEAM_DIRECTORY_KEY, serde_json::to_vec(&directory).unwrap()).await.unwrap();
    for name in ["alice", "bob"] {
        let human = HumanEntry::new(name.parse().unwrap());
        let kv = DirectKv::whole(js, None, ants_proto::HUMANS_BUCKET).await.unwrap();
        kv.put(name, serde_json::to_vec(&human).unwrap()).await.unwrap();
    }
    for name in ["dev-a", "dev-b"] {
        let kv = DirectKv::whole(js, None, ants_proto::IDENTITIES_BUCKET).await.unwrap();
        kv.put(name, b"{}".to_vec()).await.unwrap();
    }
    let kv = DirectKv::whole(js, None, ants_proto::CHANNELS_BUCKET).await.unwrap();
    for name in ["work", "other"] {
        let channel = ChannelEntry::new(name.parse().unwrap());
        kv.put(name, serde_json::to_vec(&channel).unwrap()).await.unwrap();
    }
}

async fn stored(js: &async_nats::jetstream::Context, prefix: &str) -> (Option<Board>, u64) {
    let kv = DirectKv::whole(js, None, ants_proto::BOARDS_BUCKET).await.unwrap();
    let (value, rev) = kv.lookup_last(prefix).await.unwrap();
    match value {
        Lookup::Value(value) => (Some(serde_json::from_slice(&value).unwrap()), rev),
        Lookup::NoValue => (None, rev),
        Lookup::NoBucket => panic!("missing boards"),
    }
}

fn create() -> Value {
    json!({"prefix":"new","title":"New","team":"team","description":"Description","reviews":[{"aspect":"code","by":{"kind":"ant","ant":"dev-a"}}],"channel":"work"})
}

#[tokio::test]
async fn public_board_writes_store_create_set_pause_and_resume_and_reach_sse() {
    let Some((f, _nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let (mut sender, conn) =
        http1::handshake(TokioIo::new(TcpStream::connect(("127.0.0.1", port)).await.unwrap())).await.unwrap();
    let connection = tokio::spawn(conn);
    let stream = format!("{}?stream={}&scope=boards", f.path("/events"), Uuid::now_v7());
    let mut events = sender.send_request(signed("GET", &stream, &jwt, &key, b"")).await.unwrap();
    assert_eq!(events.status(), StatusCode::OK);
    assert_eq!(task_event(events.body_mut()).await.0, "retry");
    let (_, initial) = task_event(events.body_mut()).await;
    assert_eq!(initial["scope"], "boards");
    let path = f.path("/boards");
    let (status, headers, value) = call(port, (&jwt, &key), "POST", &path, &create(), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (board, rev) = stored(&js, "new").await;
    let board = board.unwrap();
    assert_eq!(serde_json::to_value(&board).unwrap(), value);
    assert_eq!(headers["etag"], format!("\"{rev}\""));
    assert_eq!((board.owner.as_str(), board.created_by.as_str(), board.paused), ("alice", "alice", None));
    assert_eq!(board.description.as_deref(), Some("Description"));
    assert_eq!(board.reviews[0].aspect, "code");
    let (_, event) = task_event(events.body_mut()).await;
    assert_eq!((event["scope"].as_str(), event["key"].as_str()), (Some("boards"), Some("new")));
    assert_eq!(event["body"], value);
    let (status, _, list) = call(port, (&jwt, &key), "GET", &path, &json!({}), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(list["items"].as_array().unwrap().contains(&value));
    let path = f.path("/boards/new");
    let (status, headers, detail) = call(port, (&jwt, &key), "GET", &path, &json!({}), Uuid::now_v7(), None).await;
    assert_eq!(
        (status, headers["etag"].to_str().unwrap(), detail),
        (StatusCode::OK, format!("\"{rev}\"").as_str(), value.clone())
    );
    let channel = DirectKv::whole(&js, None, ants_proto::CHANNELS_BUCKET).await.unwrap();
    let Lookup::Value(value) = channel.lookup("work").await.unwrap() else { panic!("missing channel") };
    let channel: ChannelEntry = serde_json::from_slice(&value).unwrap();
    assert!(channel.members.iter().any(|member| member.as_str() == "dev-a"));

    let set = json!({"prefix":"new","title":"Renamed","team":"other","owner":"bob","description":null,"reviews":[],"channel":null});
    let (status, headers, value) =
        call(port, (&jwt, &key), "PUT", &path, &set, Uuid::now_v7(), Some(&format!("\"{rev}\""))).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (edited, edited_rev) = stored(&js, "new").await;
    let edited = edited.unwrap();
    assert!(edited_rev > rev);
    assert_eq!(headers["etag"], format!("\"{edited_rev}\""));
    assert_eq!(serde_json::to_value(&edited).unwrap(), value);
    assert_eq!((edited.title.as_str(), edited.team.as_str(), edited.owner.as_str()), ("Renamed", "other", "bob"));
    assert_eq!((edited.description, edited.reviews, edited.channel), (None, vec![], None));
    assert_eq!((edited.created_by, edited.created_at), (board.created_by, board.created_at));
    assert_eq!(task_event(events.body_mut()).await.1["body"], value);
    let (status, _, value) =
        call(port, (&jwt, &key), "PUT", &path, &json!({"title":"Again"}), Uuid::now_v7(), Some(&format!("\"{rev}\"")))
            .await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::CONFLICT, Some("conflict")));
    assert_eq!(stored(&js, "new").await.1, edited_rev);

    for (action, paused) in [("pause", true), ("resume", false)] {
        let path = f.path(&format!("/boards/new/{action}"));
        let (status, headers, value) = call(port, (&jwt, &key), "POST", &path, &json!({}), Uuid::now_v7(), None).await;
        assert_eq!(status, StatusCode::OK, "{value}");
        let (board, rev) = stored(&js, "new").await;
        let board = board.unwrap();
        assert_eq!(serde_json::to_value(&board).unwrap(), value);
        assert_eq!(headers["etag"], format!("\"{rev}\""));
        assert_eq!(board.paused.is_some(), paused);
        if let Some(BoardPause { by, .. }) = board.paused {
            assert_eq!(by.as_str(), "alice");
        }
        assert_eq!(task_event(events.body_mut()).await.1["body"], value);
    }
    connection.abort();
    running.abort();
    let _ = running.await;
}

#[tokio::test]
async fn public_board_writes_refuse_invalid_roles_references_and_states_without_stored_changes() {
    let Some((f, _nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/boards");
    for body in [
        json!({}),
        json!({"prefix":"new","title":"New"}),
        json!({"prefix":"BAD","title":"New","team":"team"}),
        json!({"prefix":"new","title":"","team":"team"}),
        json!({"prefix":"new","title":"a\nb","team":"team"}),
        json!({"prefix":"new","title":"New","team":"missing"}),
        json!({"prefix":"new","title":"New","team":"team","owner":"missing"}),
        json!({"prefix":"new","title":"New","team":"team","description":"a\n\u{1b}"}),
        json!({"prefix":"new","title":"New","team":"team","channel":"missing"}),
        json!({"prefix":"new","title":"New","team":"team","reviews":[{"aspect":"BAD","by":{"kind":"ant","ant":"dev-a"}}]}),
        json!({"prefix":"new","title":"New","team":"team","reviews":[{"aspect":"code","by":{"kind":"ant","ant":"missing"}}]}),
        json!({"prefix":"new","title":"New","team":"team","reviews":[{"aspect":"code","by":{"kind":"human","human":"missing"}}]}),
        json!({"prefix":"new","title":"New","team":"team","reviews":[{"aspect":"code","by":{"kind":"team","team":"missing"}}]}),
        json!({"prefix":"new","title":"New","team":"team","reviews":[{"aspect":"code","by":{"kind":"ant","ant":"dev-a"},"alternate":{"kind":"ant","ant":"dev-a"}}]}),
    ] {
        let (status, _, value) = call(port, (&jwt, &key), "POST", &path, &body, Uuid::now_v7(), None).await;
        assert!(matches!(status, StatusCode::BAD_REQUEST | StatusCode::CONFLICT), "{body}: {status} {value}");
        assert_eq!(stored(&js, "new").await, (None, 0), "{body}");
    }
    assert_eq!(call(port, (&jwt, &key), "POST", &path, &create(), Uuid::now_v7(), None).await.0, StatusCode::OK);
    let (before, rev) = stored(&js, "new").await;
    for (method, path, body) in [
        ("POST", f.path("/boards"), create()),
        ("PUT", f.path("/boards/new"), json!({})),
        ("PUT", f.path("/boards/new"), json!({"prefix":"other","title":"Bad"})),
        ("PUT", f.path("/boards/new"), json!({"title":"Bad","team":"missing"})),
        ("PUT", f.path("/boards/new"), json!({"owner":"missing"})),
        ("PUT", f.path("/boards/new"), json!({"channel":"missing"})),
        ("PUT", f.path("/boards/new"), json!({"reviews":[{"aspect":"code","by":{"kind":"ant","ant":"missing"}}]})),
        ("PUT", f.path("/boards/missing"), json!({"title":"Bad"})),
        ("POST", f.path("/boards/new/resume"), json!({})),
        ("POST", f.path("/boards/missing/pause"), json!({})),
    ] {
        let (status, _, value) = call(port, (&jwt, &key), method, &path, &body, Uuid::now_v7(), None).await;
        assert!(
            matches!(status, StatusCode::BAD_REQUEST | StatusCode::NOT_FOUND | StatusCode::CONFLICT),
            "{body}: {status} {value}"
        );
        assert_eq!(stored(&js, "new").await, (before.clone(), rev));
    }
    assert_eq!(
        call(port, (&jwt, &key), "POST", &f.path("/boards/new/pause"), &json!({}), Uuid::now_v7(), None).await.0,
        StatusCode::OK
    );
    let (before, rev) = stored(&js, "new").await;
    assert_eq!(
        call(port, (&jwt, &key), "POST", &f.path("/boards/new/pause"), &json!({}), Uuid::now_v7(), None).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(stored(&js, "new").await, (before, rev));
    for (role, name) in
        [("web", "alice"), ("ant", "dev-a"), ("assistant", "pa"), ("forge", "forge"), ("signer", "signer")]
    {
        let key = KeyPair::new_user();
        let jwt = f.jwt(&key, name, role);
        for (method, path, body) in [
            ("POST", f.path("/boards"), json!({"prefix":"forbidden","title":"No","team":"team"})),
            ("PUT", f.path("/boards/new"), json!({"title":"No"})),
            ("POST", f.path("/boards/new/resume"), json!({})),
        ] {
            let (status, _, value) = call(port, (&jwt, &key), method, &path, &body, Uuid::now_v7(), None).await;
            assert_eq!((status, value["code"].as_str()), (StatusCode::FORBIDDEN, Some("forbidden")), "{role}");
        }
    }
    assert_eq!(stored(&js, "new").await.1, rev);
    assert_eq!(stored(&js, "forbidden").await, (None, 0));
    running.abort();
    let _ = running.await;
}

#[tokio::test]
async fn public_board_writes_replay_lost_replies_conflict_reuse_and_concurrent_changes() {
    let Some((f, _nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/boards");
    let id = Uuid::now_v7();
    let body = create();
    let (status, headers, value) = call(port, (&jwt, &key), "POST", &path, &body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let rev = headers["etag"].to_str().unwrap().to_owned();
    let before = stored(&js, "new").await;
    let (status, headers, again) = call(port, (&jwt, &key), "POST", &path, &body, id, None).await;
    assert_eq!((status, headers["etag"].to_str().unwrap(), again), (StatusCode::OK, rev.as_str(), value.clone()));
    assert_eq!(stored(&js, "new").await, before);
    assert_eq!(
        call(port, (&jwt, &key), "POST", &path, &json!({"prefix":"conflict","title":"No","team":"team"}), id, None)
            .await
            .0,
        StatusCode::CONFLICT
    );
    let path = f.path("/boards/new");
    let body = json!({"title":"Set"});
    let id = Uuid::now_v7();
    let (status, _, value) = call(port, (&jwt, &key), "PUT", &path, &body, id, Some(&rev)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let after = stored(&js, "new").await;
    let (status, _, again) = call(port, (&jwt, &key), "PUT", &path, &body, id, Some(&rev)).await;
    assert_eq!((status, again), (StatusCode::OK, value.clone()));
    assert_eq!(stored(&js, "new").await, after);
    assert_eq!(
        call(port, (&jwt, &key), "POST", &f.path("/boards/new/pause"), &json!({}), id, None).await.0,
        StatusCode::CONFLICT
    );
    let (status, _, value) =
        call(port, (&jwt, &key), "PUT", &path, &json!({"title":"Later"}), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(call(port, (&jwt, &key), "PUT", &path, &body, id, Some(&rev)).await.0, StatusCode::OK);
    let current = stored(&js, "new").await.1;
    let (a_body, b_body, revision) = (json!({"title":"A"}), json!({"title":"B"}), format!("\"{current}\""));
    let (a, b) = tokio::join!(
        call(port, (&jwt, &key), "PUT", &path, &a_body, Uuid::now_v7(), Some(&revision)),
        call(port, (&jwt, &key), "PUT", &path, &b_body, Uuid::now_v7(), Some(&revision))
    );
    assert!(matches!((a.0, b.0), (StatusCode::OK, StatusCode::CONFLICT) | (StatusCode::CONFLICT, StatusCode::OK)));
    assert!(["A", "B"].contains(&stored(&js, "new").await.0.unwrap().title.as_str()));
    running.abort();
    let _ = running.await;
}

#[tokio::test]
async fn public_board_writes_recover_latest_markers_and_preserve_fields_and_explicit_owners() {
    let Some((f, nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let human = KeyPair::new_user();
    let jwt = f.jwt(&human, "alice", "human");
    let id = Uuid::now_v7();
    let body = json!({"prefix":"new","title":"New","team":"team","owner":"bob","description":"keep","reviews":[{"aspect":"code","by":{"kind":"team","team":"team"}}]});
    let (status, _, value) = call(port, (&jwt, &human), "POST", &f.path("/boards"), &body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let original = stored(&js, "new").await;
    let (port, retry_service) = fresh_service(&f, &nats.url).await;
    let (status, headers, repeated) = call(port, (&jwt, &human), "POST", &f.path("/boards"), &body, id, None).await;
    assert_eq!((status, repeated), (StatusCode::OK, value.clone()));
    assert_eq!(headers["etag"], format!("\"{}\"", original.1));
    assert_eq!(stored(&js, "new").await, original);
    assert_eq!(original.0.as_ref().unwrap().owner.as_str(), "bob");
    let old = format!("\"{}\"", original.1);
    let set = json!({"title":"Changed"});
    let id = Uuid::now_v7();
    let (status, _, value) = call(port, (&jwt, &human), "PUT", &f.path("/boards/new"), &set, id, Some(&old)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let edited = stored(&js, "new").await;
    assert_eq!(edited.0.as_ref().unwrap().description.as_deref(), Some("keep"));
    assert_eq!(edited.0.as_ref().unwrap().reviews, original.0.as_ref().unwrap().reviews);
    let (port, fresh) = fresh_service(&f, &nats.url).await;
    let (status, headers, repeated) =
        call(port, (&jwt, &human), "PUT", &f.path("/boards/new"), &set, id, Some(&old)).await;
    assert_eq!((status, repeated), (StatusCode::OK, value));
    assert_eq!(headers["etag"], format!("\"{}\"", edited.1));
    assert_eq!(stored(&js, "new").await, edited);
    let changed = json!({"title":"Conflicting reuse"});
    assert_eq!(
        call(port, (&jwt, &human), "PUT", &f.path("/boards/new"), &changed, id, None).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(stored(&js, "new").await, edited);

    let server = KeyPair::new_user();
    let jwt = f.jwt(&server, "server", "server");
    let body = json!({"prefix":"server","title":"Server","team":"team"});
    assert_eq!(
        call(port, (&jwt, &server), "POST", &f.path("/boards"), &body, Uuid::now_v7(), None).await.0,
        StatusCode::BAD_REQUEST
    );
    let body = json!({"prefix":"server","title":"Server","team":"team","owner":"bob"});
    let (status, _, value) = call(port, (&jwt, &server), "POST", &f.path("/boards"), &body, Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(stored(&js, "server").await.0.unwrap().owner.as_str(), "bob");
    for handle in [running, retry_service, fresh] {
        handle.abort();
        let _ = handle.await;
    }
}

#[tokio::test]
async fn public_board_recovery_scopes_retry_markers_to_each_authenticated_device() {
    let Some((f, nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let first = KeyPair::new_user();
    let first_jwt = f.jwt(&first, "alice", "human");
    let second = KeyPair::new_user();
    let second_jwt = f.jwt(&second, "alice", "human");
    let path = f.path("/boards/new");
    let (status, _, value) =
        call(port, (&first_jwt, &first), "POST", &f.path("/boards"), &create(), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let pause = f.path("/boards/new/pause");
    let id = Uuid::now_v7();
    let (status, _, value) = call(port, (&first_jwt, &first), "POST", &pause, &json!({}), id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let paused = stored(&js, "new").await;
    assert!(paused.0.as_ref().unwrap().paused.is_some());
    let (port, second_service) = fresh_service(&f, &nats.url).await;
    let (status, _, value) = call(port, (&second_jwt, &second), "POST", &pause, &json!({}), id, None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::CONFLICT, Some("conflict")));
    assert_eq!(stored(&js, "new").await, paused);
    let (status, _, value) =
        call(port, (&first_jwt, &first), "POST", &f.path("/boards/new/resume"), &json!({}), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");

    let id = Uuid::now_v7();
    let first_body = json!({"title":"First"});
    let (status, _, value) = call(port, (&first_jwt, &first), "PUT", &path, &first_body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let first_revision = stored(&js, "new").await.1;
    let (port, third_service) = fresh_service(&f, &nats.url).await;
    let second_body = json!({"title":"Second"});
    let (status, headers, value) = call(port, (&second_jwt, &second), "PUT", &path, &second_body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let (board, revision) = stored(&js, "new").await;
    assert_eq!(board.unwrap().title, "Second");
    assert!(revision > first_revision);
    assert_eq!(headers["etag"], format!("\"{revision}\""));

    let (port, fourth_service) = fresh_service(&f, &nats.url).await;
    let (status, headers, value) = call(port, (&first_jwt, &first), "PUT", &path, &second_body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let new_revision = stored(&js, "new").await.1;
    assert!(new_revision > revision);
    assert_eq!(headers["etag"], format!("\"{new_revision}\""));
    let (port, fifth_service) = fresh_service(&f, &nats.url).await;
    let (status, headers, value) = call(port, (&first_jwt, &first), "PUT", &path, &second_body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], format!("\"{new_revision}\""));
    assert_eq!(stored(&js, "new").await.1, new_revision);

    for handle in [running, second_service, third_service, fourth_service, fifth_service] {
        handle.abort();
        let _ = handle.await;
    }
}

#[tokio::test]
async fn public_board_recovery_scopes_creation_and_stale_set_to_the_credential() {
    let Some((f, nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let alice = KeyPair::new_user();
    let alice_jwt = f.jwt(&alice, "alice", "human");
    let other_device = KeyPair::new_user();
    let other_jwt = f.jwt(&other_device, "alice", "human");
    let bob = KeyPair::new_user();
    let bob_jwt = f.jwt(&bob, "bob", "human");
    let body = create();
    let id = Uuid::now_v7();
    let (status, headers, value) = call(port, (&alice_jwt, &alice), "POST", &f.path("/boards"), &body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let created = stored(&js, "new").await;
    let old = headers["etag"].to_str().unwrap().to_owned();

    let (other, other_service) = fresh_service(&f, &nats.url).await;
    let (status, _, value) =
        call(other, (&other_jwt, &other_device), "POST", &f.path("/boards"), &body, id, None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::CONFLICT, Some("conflict")));
    assert_eq!(stored(&js, "new").await, created);
    let stream = js.get_stream(ants_proto::subject::kv_stream(ants_proto::BOARDS_BUCKET)).await.unwrap();
    let message = stream.get_last_raw_message_by_subject("$KV.ants_boards.new").await.unwrap();
    let message_id = message.headers.get(async_nats::header::NATS_MESSAGE_ID).unwrap().as_str();
    assert!(message_id.contains(&alice.public_key()));
    assert!(!message_id.contains(&other_device.public_key()));
    let (retry, retry_service) = fresh_service(&f, &nats.url).await;
    let (status, headers, value) = call(retry, (&alice_jwt, &alice), "POST", &f.path("/boards"), &body, id, None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], old);
    assert_eq!(stored(&js, "new").await, created);

    let path = f.path("/boards/new");
    let id = Uuid::now_v7();
    let body = json!({"title":"Alice"});
    let (status, headers, value) = call(port, (&alice_jwt, &alice), "PUT", &path, &body, id, Some(&old)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let alice_revision = headers["etag"].to_str().unwrap().to_owned();
    let edited = stored(&js, "new").await;
    let (status, _, value) = call(other, (&bob_jwt, &bob), "PUT", &path, &body, id, Some(&old)).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::CONFLICT, Some("conflict")));
    assert_eq!(stored(&js, "new").await, edited);
    let (status, headers, value) = call(retry, (&alice_jwt, &alice), "PUT", &path, &body, id, Some(&old)).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers["etag"], alice_revision);
    assert_eq!(stored(&js, "new").await, edited);
    for handle in [running, other_service, retry_service] {
        handle.abort();
        let _ = handle.await;
    }
}

#[tokio::test]
async fn public_board_retry_uses_one_snapshot_between_own_and_exact_marker_checks() {
    let Some((f, nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let alice = KeyPair::new_user();
    let jwt = f.jwt(&alice, "alice", "human");
    let bob = KeyPair::new_user();
    let bob_jwt = f.jwt(&bob, "bob", "human");
    let path = f.path("/boards/new");
    let (status, headers, value) =
        call(port, (&jwt, &alice), "POST", &f.path("/boards"), &create(), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let initial = headers["etag"].to_str().unwrap().to_owned();
    let id = Uuid::now_v7();
    let body = json!({"title":"Alice"});
    let (status, headers, first) = call(port, (&jwt, &alice), "PUT", &path, &body, id, Some(&initial)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let original = stored(&js, "new").await;
    assert_eq!(headers["etag"], format!("\"{}\"", original.1));

    let (retry_port, retry_service, service) = fresh_service_with_state(&f, &nats.url).await;
    let (reached, proceed) = service.state.set_board_gate("marker");
    let retry = {
        let (path, body, jwt, alice) = (path.clone(), body.clone(), jwt.clone(), alice.clone());
        tokio::spawn(async move { call(retry_port, (&jwt, &alice), "PUT", &path, &body, id, None).await })
    };
    reached.await.unwrap();
    let changed = json!({"title":"Bob"});
    let (status, headers, value) = call(port, (&bob_jwt, &bob), "PUT", &path, &changed, Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let latest = stored(&js, "new").await;
    assert_eq!(latest.0.as_ref().unwrap().title, "Bob");
    assert!(latest.1 > original.1);
    assert_eq!(headers["etag"], format!("\"{}\"", latest.1));
    proceed.send(()).unwrap();
    let (status, headers, value) = retry.await.unwrap();
    assert_eq!((status, value), (StatusCode::OK, first));
    assert_eq!(headers["etag"], format!("\"{}\"", original.1));
    assert_eq!(stored(&js, "new").await, latest);

    let (fresh, fresh_service) = fresh_service(&f, &nats.url).await;
    let (status, _, value) = call(fresh, (&jwt, &alice), "PUT", &path, &body, id, Some(&initial)).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::CONFLICT, Some("conflict")));
    assert_eq!(stored(&js, "new").await, latest);
    for handle in [running, retry_service, fresh_service] {
        handle.abort();
        let _ = handle.await;
    }
}

#[tokio::test]
async fn public_board_retry_reloads_own_inflight_write_after_snapshot() {
    let Some((f, nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let path = f.path("/boards/new");
    let (status, headers, value) =
        call(port, (&jwt, &key), "POST", &f.path("/boards"), &create(), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let initial = headers["etag"].to_str().unwrap().to_owned();
    let (retry_port, retry_service, service) = fresh_service_with_state(&f, &nats.url).await;
    let (reached, proceed) = service.state.set_board_gate("snapshot");
    let id = Uuid::now_v7();
    let body = json!({"title":"Own write"});
    let retry = {
        let (path, body, jwt, key, initial) = (path.clone(), body.clone(), jwt.clone(), key.clone(), initial.clone());
        tokio::spawn(async move { call(retry_port, (&jwt, &key), "PUT", &path, &body, id, Some(&initial)).await })
    };
    reached.await.unwrap();
    let (status, headers, first) = call(port, (&jwt, &key), "PUT", &path, &body, id, Some(&initial)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let stored = stored(&js, "new").await;
    assert_eq!(stored.0.as_ref().unwrap().title, "Own write");
    assert_eq!(headers["etag"], format!("\"{}\"", stored.1));
    assert_ne!(headers["etag"], initial);
    proceed.send(()).unwrap();
    let (status, headers, value) = retry.await.unwrap();
    assert_eq!((status, value), (StatusCode::OK, first));
    assert_eq!(headers["etag"], format!("\"{}\"", stored.1));
    assert_eq!(self::stored(&js, "new").await, stored);
    for handle in [running, retry_service] {
        handle.abort();
        let _ = handle.await;
    }
}

#[tokio::test]
async fn public_board_writes_refuse_missing_stores_and_failed_writes() {
    let Some((f, _nats, js, port, running)) = fixture().await else { return };
    references(&js).await;
    let key = KeyPair::new_user();
    let jwt = f.jwt(&key, "alice", "human");
    let collection = f.path("/boards");
    let path = f.path("/boards/new");
    let (status, _, value) = call(port, (&jwt, &key), "POST", &collection, &create(), Uuid::now_v7(), None).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    let before = stored(&js, "new").await;
    let channel = json!({"prefix":"missing","title":"Missing","team":"team","channel":"work"});
    js.delete_stream(ants_proto::subject::kv_stream(ants_proto::CHANNELS_BUCKET)).await.unwrap();
    let (status, _, value) = call(port, (&jwt, &key), "POST", &collection, &channel, Uuid::now_v7(), None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    assert_eq!(stored(&js, "new").await, before);
    let teams = DirectKv::whole(&js, None, ants_proto::TEAMS_BUCKET).await.unwrap();
    assert!(teams.get(ants_proto::TEAM_DIRECTORY_KEY).await.unwrap().is_some());
    js.delete_stream(ants_proto::subject::kv_stream(ants_proto::TEAMS_BUCKET)).await.unwrap();
    let (status, _, value) = call(port, (&jwt, &key), "PUT", &path, &json!({"title":"No"}), Uuid::now_v7(), None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    assert_eq!(stored(&js, "new").await, before);
    let mut stream = js.get_stream(ants_proto::subject::kv_stream(ants_proto::BOARDS_BUCKET)).await.unwrap();
    let mut config = stream.info().await.unwrap().config.clone();
    config.sealed = true;
    js.update_stream(&config).await.unwrap();
    let (status, _, value) =
        call(port, (&jwt, &key), "POST", &f.path("/boards/new/pause"), &json!({}), Uuid::now_v7(), None).await;
    assert_eq!((status, value["code"].as_str()), (StatusCode::SERVICE_UNAVAILABLE, Some("unavailable")));
    assert_eq!(stored(&js, "new").await, before);
    running.abort();
    let _ = running.await;
}
