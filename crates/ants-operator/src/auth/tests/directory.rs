//! A service reads one ordered accounts feed and only its own credentials on a real server.

use super::*;
use crate::credentials::issued::Kind;
use async_nats::jetstream::{
    consumer::{AckPolicy, DeliverPolicy, pull},
    stream,
};

#[tokio::test]
async fn directory_reader_preserves_stream_order_and_cannot_write() {
    // The colony store does not export ants.accounts.>. Use local JetStream for this ACL test
    // until the dedicated accounts-bus and accounts-store pair is available.
    let Some(server) = Server::start_with_team_jetstream() else { return };
    let issue_creds = |name: &str, rights: Permissions| {
        let path = server.dir().join(format!("{name}.creds"));
        issue_with(&server.dir().join("auth"), &p(name), Kind::Forge, rights, &path).unwrap();
        path
    };
    let writer = issue_creds("writer", Permissions { publish: vec![">".into()], subscribe: vec![">".into()] });
    let admin = connect_to(&server.url, &writer, None, &p("writer")).await;
    admin
        .create_stream(stream::Config {
            name: "ANTS_ACCOUNTS".into(),
            subjects: vec!["ants.accounts.>".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    let bucket = admin
        .create_key_value(jetstream::kv::Config { bucket: "ants_directory_creds".into(), ..Default::default() })
        .await
        .unwrap();
    bucket.put("other.A", "other".into()).await.unwrap();
    bucket.put("anthub.A", "own".into()).await.unwrap();
    let handles = admin
        .create_key_value(jetstream::kv::Config { bucket: "ants_directory_handles".into(), ..Default::default() })
        .await
        .unwrap();
    handles.put("alice", "person".into()).await.unwrap();
    for subject in [
        "ants.accounts.colony.A",
        "ants.accounts.service.other.A",
        "ants.accounts.service.anthub.A",
        "ants.accounts.colony.B",
        "ants.accounts.person.P",
    ] {
        admin.publish(subject, "event".into()).await.unwrap().await.unwrap();
    }

    let creds = issue_creds("anthub", Permissions::for_directory_reader("anthub").unwrap());
    let (client, mut errors) = server.watched_prefix("_INBOX.dir.anthub", &creds).await;
    let js = jetstream::new(client.clone());
    let handles = js.get_key_value("ants_directory_handles").await.unwrap();
    assert_eq!(handles.get("alice").await.unwrap().unwrap(), "person");
    let keys: Vec<String> = timeout(WAIT, handles.keys().await.unwrap().try_collect()).await.unwrap().unwrap();
    assert_eq!(keys, ["alice"]);
    let stream = js.get_stream("ANTS_ACCOUNTS").await.unwrap();
    let feed = stream
        .create_consumer(pull::Config {
            durable_name: Some("dir-anthub".into()),
            filter_subjects: vec![
                "ants.accounts.colony.>".into(),
                "ants.accounts.person.>".into(),
                "ants.accounts.service.anthub.>".into(),
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    let mut messages = feed.messages().await.unwrap();
    for seq in [1, 3, 4, 5] {
        let msg = timeout(WAIT, messages.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(msg.info().unwrap().stream_sequence, seq);
        msg.double_ack().await.unwrap();
    }
    let kv = js.get_key_value("ants_directory_creds").await.unwrap();
    assert_eq!(kv.get("anthub.A").await.unwrap().unwrap(), "own");
    let creds_stream = js.get_stream("KV_ants_directory_creds").await.unwrap();
    let own = creds_stream
        .create_consumer(pull::Config {
            durable_name: Some("dir-anthub-creds".into()),
            ack_policy: AckPolicy::None,
            deliver_policy: DeliverPolicy::LastPerSubject,
            filter_subject: "$KV.ants_directory_creds.anthub.>".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut entries = own.messages().await.unwrap();
    let entry = timeout(WAIT, entries.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(entry.payload, "own");

    let outside = "_INBOX.dir.other.x";
    let _subscription = client.subscribe(outside).await.unwrap();
    let error = next_violation(&client, &mut errors).await;
    assert!(error.contains(outside), "{error}");
    for subject in [
        "ants.accounts.colony.A",
        "$KV.ants_directory_handles.alice",
        "$KV.ants_directory_creds.anthub.A",
        "$JS.API.STREAM.PURGE.ANTS_ACCOUNTS",
        "$JS.API.DIRECT.GET.KV_ants_directory_creds.$KV.ants_directory_creds.other.A",
        "$JS.API.CONSUMER.CREATE.KV_ants_directory_creds.dir-anthub-creds.$KV.ants_directory_creds.other.A",
    ] {
        client.publish(subject, "{}".into()).await.unwrap();
        let error = next_violation(&client, &mut errors).await;
        assert!(error.contains(subject), "{error}");
    }
}
