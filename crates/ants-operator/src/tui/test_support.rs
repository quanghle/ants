//! Fixtures the tests of the full-screen views share: a model, channel posts, tool calls and images, the screen drawn,
//! keys pressed and text typed, and a channel shown.

use std::io::Cursor;
use std::time::Duration;

use super::frame;
use super::model::Model;
use crate::live::State;
use crate::test_support::live::{at, user};
use crate::test_support::render::rendered;
use crate::threads::thread::Parser;
use ants_client::entry::Entry;
use ants_proto::{ChannelPost, HumanEntry, Humans, ReadMarker, subject};
use chrono::{DateTime, Utc};
use image::{DynamicImage, ImageFormat, RgbImage};

/// The model of alice, with bob a human too and nothing read yet.
pub(super) fn model() -> Model {
    let mut m = Model::new(State::new(user("alice"), Duration::from_hours(24)), "hub:4222".to_owned());
    m.data.marker = Some(ReadMarker::default());
    let humans = ["alice", "bob"].map(|h| (h, HumanEntry::new(user(h))));
    m.data.humans = Some(Humans::from_entries(humans));
    m
}

/// The entry of `post`, stored at sequence `seq`.
pub(super) fn post(seq: u64, post: &ChannelPost) -> Entry {
    let payload = serde_json::to_vec(post).unwrap();
    let subject = subject::chan(&post.channel, &post.from);
    Parser::default().entry(seq, at(seq.cast_signed()), &subject, &payload).unwrap()
}

/// A PNG `width` by `height` pixels.
pub(super) fn png(width: u32, height: u32) -> Vec<u8> {
    let mut bytes = Cursor::new(Vec::new());
    let image = DynamicImage::from(RgbImage::from_pixel(width, height, image::Rgb([200, 40, 40])));
    image.write_to(&mut bytes, ImageFormat::Png).unwrap();
    bytes.into_inner()
}

/// The screen `m` draws at `now` on a terminal `width` by `height`.
pub(super) fn screen(m: &Model, width: u16, height: u16, now: DateTime<Utc>) -> String {
    rendered(width, height, |f| frame::draw(f, m, now))
}
