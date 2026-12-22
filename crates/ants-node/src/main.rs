//! The worker node and its legacy operator commands.

#![cfg_attr(
    all(any(test, debug_assertions), target_os = "macos"),
    allow(linker_messages, reason = "a debug binary's unwind tables outgrow what ld64 encodes compactly (16 MB)")
)]

fn main() -> anyhow::Result<()> {
    ants_node::entry()
}
