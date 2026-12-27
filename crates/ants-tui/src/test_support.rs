//! Fixtures the tests of the full-screen views share: a model, channel posts, tool calls and images, the screen drawn,
//! keys pressed and text typed, and a channel shown.

pub(crate) mod colony;
pub(crate) mod live;
pub(crate) mod render;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use ants_client::entry::{Entry, Kind, ToolCall};
use ants_proto::{
    ChannelEntry, ChannelId, ChannelPost, HumanEntry, Humans, ReadMarker, StatusEvent, StatusUpdate, ThreadId, Uuid,
    subject,
};
use chrono::{DateTime, Utc};
use image::{DynamicImage, ImageFormat, RgbImage};
use ratatui_image::picker::Picker;
use ratatui_image::protocol::Protocol;

use crate::images::encode;
use crate::live::State;
use crate::model::{Action, Focus, Key, Model, Page};
use crate::reads::Read;
use crate::test_support::colony::entry;
use crate::test_support::live::{at, message};
use crate::test_support::render::rendered;
use crate::{frame, nav};
use ants_client::parser::Parser;

pub fn user(name: &str) -> ants_proto::UserId {
    name.parse().expect("a user name")
}

pub fn human() -> ants_proto::UserId {
    user("human")
}

pub fn colony_entry(ant: &str, machine: &str) -> ants_proto::ColonyEntry {
    let now = Utc::now();
    ants_proto::ColonyEntry {
        ant: user(ant),
        machine: machine.to_owned(),
        instance: "run-1".to_owned(),
        harness: "copilot".to_owned(),
        agent: None,
        capabilities: Vec::new(),
        whoami: None,
        profile: None,
        sense_unkept: None,
        workdir: None,
        started_at: now,
        heartbeat_at: now,
        activity: ants_proto::Activity::Idle,
        handling: 0,
        harnesses: 0,
        escalate_to: Vec::new(),
        turn_budget: ants_proto::DEFAULT_TURN_BUDGET,
        sage: None,
        version: ants_proto::ANTS_VERSION.to_owned(),
        perms: ants_proto::PERMISSIONS_VERSION,
        signed_out: None,
        limited: None,
        spend_cap: None,
        failing: None,
        unserved: None,
        accepting: None,
        fallback: None,
        memory_low: None,
        max_held: None,
        dispatch: None,
        model: None,
        paused: None,
        drift: Vec::new(),
        mcp: false,
        wake_telemetry: None,
        silent: None,
        stopping: None,
        refusing_since: None,
    }
}

pub fn scratch_dir(name: &str) -> PathBuf {
    static DIRS: AtomicUsize = AtomicUsize::new(0);
    let n = DIRS.fetch_add(1, Ordering::Relaxed);
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/test-tmp")
        .join(format!("{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub fn remove_scratch(dir: &Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    loop {
        match std::fs::remove_dir_all(dir) {
            Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty && std::time::Instant::now() < deadline => {
                std::thread::yield_now();
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            result => return result.unwrap(),
        }
    }
}

#[cfg(unix)]
pub fn executable(path: &Path, contents: &str) {
    use std::io::Write as _;
    let mut child = std::process::Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(path)
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(contents.as_bytes()).unwrap();
    assert!(child.wait().unwrap().success(), "writing {}", path.display());
}

/// The model of alice, with bob a human too and nothing read yet.
pub(crate) fn model() -> Model {
    let mut m = Model::new(State::new(user("alice"), Duration::from_hours(24)), "hub:4222".to_owned());
    m.data.marker = Some(ReadMarker::default());
    let humans = ["alice", "bob"].map(|h| (h, HumanEntry::new(user(h))));
    m.data.humans = Some(Humans::from_entries(humans));
    m
}

/// The entry of `post`, stored at sequence `seq`.
pub(crate) fn post(seq: u64, post: &ChannelPost) -> Entry {
    let payload = serde_json::to_vec(post).unwrap();
    let subject = subject::chan(&post.channel, &post.from);
    Parser::default().entry(seq, at(seq.cast_signed()), &subject, &payload).unwrap()
}

/// What `ant` tells of its tool call `id` on `thread` at second `secs`, in `status`.
pub(crate) fn tool(
    thread: &ThreadId,
    ant: &str,
    id: &str,
    title: Option<&str>,
    status: &str,
    secs: i64,
) -> StatusEvent {
    let update = StatusUpdate::Tool {
        id: id.to_owned(),
        title: title.map(str::to_owned),
        tool_kind: Some("execute".to_owned()),
        status: Some(status.to_owned()),
        paths: (status == "in_progress").then(|| vec![format!("src/{id}.rs")]),
    };
    StatusEvent { at: at(secs), ..StatusEvent::new(user(ant), thread.clone(), update) }
}

/// The entry of a call stored on `ant`'s timeline for `message`, started at second `started`.
pub(crate) fn stored(
    seq: u64,
    thread: &ThreadId,
    ant: &str,
    message: Uuid,
    id: &str,
    status: &str,
    started: i64,
) -> Entry {
    let mut entry = self::message(seq, thread, ant, "alice", "cargo test");
    entry.kind = Kind::Tool;
    entry.id = None;
    entry.to = None;
    entry.stored_at = at(started);
    entry.tool = Some(ToolCall {
        call_id: id.to_owned(),
        message,
        tool_kind: Some("execute".to_owned()),
        status: Some(status.to_owned()),
        duration_ms: Some(3100),
        paths: vec!["Cargo.toml".to_owned()],
    });
    entry
}

/// A PNG `width` by `height` pixels.
pub(crate) fn png(width: u32, height: u32) -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    let image = DynamicImage::from(RgbImage::from_pixel(width, height, image::Rgb([200, 40, 40])));
    image.write_to(&mut bytes, ImageFormat::Png).unwrap();
    bytes.into_inner()
}

/// The image in `bytes` encoded as halfblocks, at 10 by 20 pixels a cell.
pub(crate) fn halfblocks(bytes: &[u8]) -> Protocol {
    encode(&Picker::halfblocks(), bytes).unwrap()
}

/// The screen `m` draws at `now` on a terminal `width` by `height`.
pub(crate) fn screen(m: &Model, width: u16, height: u16, now: DateTime<Utc>) -> String {
    rendered(width, height, |f| frame::draw(f, m, now))
}

/// Press `keys` in turn at second 1: where the last one led.
pub(crate) fn keys(m: &mut Model, keys: impl IntoIterator<Item = Key>) -> Option<Action> {
    keys.into_iter().fold(None, |_, key| m.key(key, at(1)))
}

/// Type `text` at second 1, a line break as Shift-Enter: where its last key led.
pub(crate) fn typed(m: &mut Model, text: &str) -> Option<Action> {
    keys(m, text.chars().map(|c| if c == '\n' { Key::Newline } else { Key::Char(c) }))
}

/// Alice's model showing #ops, described as `description`, which dev-a owns, with dev-m its messenger, bob a member
/// and carol a human not in it; the ants of `colony` in the colony.
pub(crate) fn ops(description: &str, colony: &[&str]) -> Model {
    let ops: ChannelId = "ops".parse().unwrap();
    let mut m = model();
    let channel = ChannelEntry {
        members: ["alice", "dev-a", "bob", "dev-m"].map(user).to_vec(),
        messenger: Some(user("dev-m")),
        owner: Some(user("dev-a")),
        description: Some(description.to_owned()),
        ..ChannelEntry::new(ops.clone())
    };
    let humans = Humans::from_entries(["alice", "bob", "carol"].map(|h| (h, HumanEntry::new(user(h)))));
    m.read(Read::Directory(Ok((vec![channel], humans))), at(0));
    m.data.live.colony(colony.iter().map(|a| entry(a, 60, 5, at(0))).collect(), at(0));
    m.select(nav::Item::Channel(ops));
    m.focus = Focus::View;
    m
}

/// The channel page `m` shows, drawn on a terminal `width` by `height` at second 61.
pub(crate) fn channel_screen(m: &Model, width: u16, height: u16) -> String {
    let Page::Channel(page) = m.page() else { panic!("not the channel") };
    rendered(width, height, |f| page.draw(f, f.area(), m, at(61), true))
}
