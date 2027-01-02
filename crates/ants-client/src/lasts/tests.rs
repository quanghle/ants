//! Tests of a read of each key's last message: it asks for the filter's last messages in batches, each after the one
//! before and all as of the sequence the first was answered as of; a relayed last message is told with its subject;
//! a filter matching more subjects than one get may is listed and asked for by name, a share at a time, as of the
//! sequence it was listed at; and a stream's info listing subjects is read, its refusal told.

use super::*;
use crate::error::ErrorKind;

fn got(subject: &str, seq: u64) -> Message {
    Message::new("_INBOX.alice.x", "{}")
        .header("Nats-Stream", "KV_ants_tasks")
        .header("Nats-Subject", subject)
        .header("Nats-Sequence", seq.to_string())
        .header("Nats-Time-Stamp", "2026-12-01T10:00:00Z")
}

fn end(pending: u64, upto: u64) -> Message {
    Message { status: Some(204), ..Message::new("_INBOX.alice.x", "") }
        .header("Nats-Num-Pending", pending.to_string())
        .header("Nats-Last-Sequence", "0")
        .header("Nats-UpTo-Sequence", upto.to_string())
}

fn request(read: &Lasts) -> serde_json::Value {
    serde_json::from_slice(&read.message(None, "KV_ants_tasks", "_INBOX.alice.r".into()).unwrap().payload).unwrap()
}

#[test]
fn the_last_messages_are_asked_for_in_batches_as_of_the_first_answer_s_sequence() {
    let mut read = Lasts::new("$KV.ants_tasks.sq.>");
    let hub: JsDomain = "hub".parse().unwrap();
    let first = read.message(Some(&hub), "KV_ants_tasks", "_INBOX.alice.r".into()).unwrap();
    assert_eq!(first.subject, "$JS.hub.API.DIRECT.GET.KV_ants_tasks");
    let expected = serde_json::json!({ "multi_last": ["$KV.ants_tasks.sq.>"], "batch": 256, "max_bytes": 4 << 20 });
    assert_eq!(request(&read), expected);

    let LastGot::Stored(stored) = read.take(got("$KV.ants_tasks.sq.a", 7)).unwrap() else { panic!("stored") };
    assert_eq!((stored.seq, stored.subject.as_str()), (7, "$KV.ants_tasks.sq.a"));
    let relayed = got("$KV.ants_tasks.sq.b", 9).header("Nats-Stream", "ANTS");
    let relayed =
        Message { headers: [relayed.headers.clone(), got("$KV.ants_tasks.sq.b", 9).headers].concat(), ..relayed };
    assert_eq!(read.take(relayed).unwrap(), LastGot::Relayed { seq: 9, subject: "$KV.ants_tasks.sq.b".into() });
    assert_eq!(read.take(end(3, 40)).unwrap(), LastGot::Ended);
    assert_eq!(read.upto(), Some(40));
    let next = request(&read);
    assert_eq!((next["seq"].as_u64(), next["up_to_seq"].as_u64()), (Some(10), Some(40)), "after the last had");

    read.take(got("$KV.ants_tasks.sq.c", 12)).unwrap();
    assert_eq!(read.take(end(0, 40)).unwrap(), LastGot::Ended);
    assert!(read.is_done() && read.request().is_none());
}

#[test]
fn nothing_stored_ends_the_read_with_no_sequence() {
    let mut read = Lasts::new("$KV.ants_tasks.sq.>");
    let nothing = Message { status: Some(404), description: Some("No Results".into()), ..Message::default() };
    assert_eq!(read.take(nothing).unwrap(), LastGot::Ended);
    assert!(read.is_done());
    assert_eq!(read.upto(), None);
}

#[test]
fn a_pinned_snapshot_keeps_its_head_when_subjects_are_listed_later() {
    let mut read = Lasts::new("$KV.ants_tasks.>").through(30);
    assert_eq!(request(&read)["up_to_seq"], 30);
    let many = Message { status: Some(413), ..Message::default() };
    assert_eq!(read.take(many).unwrap(), LastGot::TooMany);
    read.listed(vec!["$KV.ants_tasks.sq.a".into()], 60);
    assert_eq!(request(&read)["up_to_seq"], 30);
    assert_eq!(read.take(end(0, 30)).unwrap(), LastGot::Ended);
    assert_eq!(read.upto(), Some(30));
}

#[test]
fn too_many_subjects_are_listed_then_asked_for_by_name_a_share_at_a_time() {
    let mut read = Lasts::new("$KV.ants_tasks.>");
    let many = Message { status: Some(413), description: Some("Too Many Results".into()), ..Message::default() };
    assert_eq!(read.take(many).unwrap(), LastGot::TooMany);
    assert!(read.request().is_none(), "nothing is asked until they are listed");

    let subjects: Vec<String> = (0..MULTI_LAST_MAX + 5).map(|n| format!("$KV.ants_tasks.sq.t{n:05}")).collect();
    read.listed(subjects.iter().rev().cloned().collect(), 5000);
    let first = request(&read);
    assert_eq!(first["multi_last"].as_array().unwrap().len(), MULTI_LAST_MAX);
    assert_eq!(first["multi_last"][0], subjects[0].as_str());
    assert_eq!((first.get("seq"), first["up_to_seq"].as_u64()), (None, Some(5000)));
    read.take(got(&subjects[0], 12)).unwrap();
    read.take(end(0, 5000)).unwrap();

    let second = request(&read);
    assert_eq!(second["multi_last"].as_array().unwrap().len(), 5);
    assert_eq!((second.get("seq"), second["up_to_seq"].as_u64()), (None, Some(5000)), "from the start, as of 5000");
    let nothing = Message { status: Some(404), ..Message::default() };
    assert_eq!(read.take(nothing).unwrap(), LastGot::Ended, "none of the share had a message by then");
    assert!(read.is_done());

    let mut listed = Lasts::new("$KV.ants_tasks.>");
    listed.listed(vec!["$KV.ants_tasks.sq.a".into()], 3);
    let refused = Message { status: Some(413), ..Message::default() };
    assert!(matches!(listed.take(refused).unwrap_err().kind, ErrorKind::Status { status: 413, .. }), "not twice");
    let mut none = Lasts::new("$KV.ants_tasks.>");
    none.listed(Vec::new(), 3);
    assert!(none.is_done());
    assert_eq!(none.upto(), Some(3));
}

#[test]
fn a_refusal_of_the_get_is_told() {
    let mut read = Lasts::new("$KV.ants_tasks.>");
    let refused = Message { status: Some(400), description: Some("Bad Request".into()), ..Message::default() };
    assert!(matches!(read.take(refused).unwrap_err().kind, ErrorKind::Status { status: 400, .. }));
}

#[test]
fn a_stream_s_info_lists_its_subjects_with_its_last_sequence() {
    let hub: JsDomain = "hub".parse().unwrap();
    let info = subjects_info(Some(&hub), "KV_ants_tasks", "$KV.ants_tasks.>", 100_000);
    assert_eq!(info.subject, "$JS.hub.API.STREAM.INFO.KV_ants_tasks");
    let request: serde_json::Value = serde_json::from_slice(&info.payload).unwrap();
    assert_eq!(request, serde_json::json!({ "subjects_filter": "$KV.ants_tasks.>", "offset": 100_000 }));

    let page = r#"{"type":"io.nats.jetstream.api.v1.stream_info_response","total":2,"offset":0,"limit":100000,
        "config":{"name":"KV_ants_tasks"},"state":{"messages":30,"last_seq":31,
        "subjects":{"$KV.ants_tasks.sq.a":12,"$KV.ants_tasks.sq.b":18}}}"#;
    let listed = subjects_listed("listing", &Message::new("r", page)).unwrap();
    assert_eq!((listed.total, listed.state.last_seq), (2, 31));
    assert_eq!(listed.subjects(), ["$KV.ants_tasks.sq.a", "$KV.ants_tasks.sq.b"]);
    let empty = r#"{"config":{"name":"KV_ants_tasks"},"state":{"messages":0,"last_seq":0}}"#;
    assert_eq!(subjects_listed("listing", &Message::new("r", empty)).unwrap().subjects(), Vec::<String>::new());
    let refused = r#"{"error":{"code":404,"err_code":10059,"description":"stream not found"}}"#;
    let refusal = subjects_listed("listing", &Message::new("r", refused)).unwrap_err();
    assert!(matches!(refusal.kind, ErrorKind::Refused { code: 404, err_code: 10059, .. }));
}
