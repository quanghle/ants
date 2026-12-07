//! Monty's versioned CBOR dumps inside the worker's JSON protocol and the daemon's JSON session records.

use std::fmt::Display;
use std::ops::Range;

use data_encoding::BASE64;
use monty::{Dump, ResolveFutures, RunProgress, Session, SessionRef};
use monty_types::ResourceLimits;
use serde_json::value::{RawValue, to_raw_value};

use crate::trail::SCRIPT_NAME;

const MAGIC: &[u8] = b"MONTY\0";

#[derive(Debug, thiserror::Error)]
pub(super) enum DumpError {
    #[error("cannot dump the session: {0}")]
    Monty(#[from] monty::DumpEncodeError),
    #[error("cannot dump the session: {0}")]
    Json(#[from] serde_json::Error),
    #[error("the dumped session of {size} bytes passes the limit of {max} bytes")]
    TooLarge { size: usize, max: usize },
}

/// Caps the stored JSON string, including the quotes, before encoding it.
pub(super) fn dump(progress: &RunProgress, max: usize) -> Result<Box<RawValue>, DumpError> {
    let bytes = monty::dump(SCRIPT_NAME, None, &[], SessionRef::Running(progress))?;
    let size = BASE64.encode_len(bytes.len()) + 2;
    if size > max {
        return Err(DumpError::TooLarge { size, max });
    }
    Ok(to_raw_value(&BASE64.encode(&bytes))?)
}

/// Restores a trusted dump with this request's limits, leaving all other tracker and interpreter state intact.
pub(super) fn restore(snapshot: &RawValue, limits: &ResourceLimits) -> Result<ResolveFutures, String> {
    fn unreadable(e: impl Display) -> String {
        format!("unreadable snapshot: {e}")
    }

    let encoded = serde_json::from_str::<&str>(snapshot.get()).map_err(unreadable)?;
    let mut bytes = BASE64.decode(encoded.as_bytes()).map_err(unreadable)?;
    let version = bytes
        .strip_prefix(MAGIC)
        .and_then(<[u8]>::first_chunk)
        .map(|&version| u16::from_le_bytes(version))
        .ok_or_else(|| unreadable("not a Monty dump"))?;
    if version != monty::DUMP_VERSION {
        return Err(unreadable(format_args!("Monty dump version {version} does not match {}", monty::DUMP_VERSION)));
    }

    let replaced = if let Some(range) = limits_range(&bytes) {
        minicbor_serde::from_slice::<ResourceLimits>(&bytes[range.clone()]).map_err(unreadable)?;
        let limits = minicbor_serde::to_vec(limits).map_err(unreadable)?;
        bytes.splice(range, limits);
        true
    } else {
        false
    };

    let dump = Dump::load(&bytes).map_err(unreadable)?;
    if let Session::Running(progress) = dump.state
        && let RunProgress::ResolveFutures(waiting) = *progress
    {
        return if replaced { Ok(waiting) } else { Err(unreadable("the resource limits could not be replaced")) };
    }
    Err("the snapshot is not a suspended session".to_owned())
}

/// Monty lends no mutable tracker while futures are pending. Find just the limits' CBOR value to replace it;
/// the surrounding dump, including byte strings and version framing, is passed intact to Monty's loader.
fn limits_range(bytes: &[u8]) -> Option<Range<usize>> {
    let mut decoder = minicbor_serde::Deserializer::new(bytes).into_decoder();
    decoder.set_position(MAGIC.len() + size_of::<u16>());
    for key in ["state", "Running", "ResolveFutures", "heap", "tracker", "limits"] {
        let mut found = false;
        for _ in 0..decoder.map().ok()?? {
            if decoder.str().ok()? == key {
                found = true;
                break;
            }
            decoder.skip().ok()?;
        }
        if !found {
            return None;
        }
    }
    let start = decoder.position();
    decoder.skip().ok()?;
    Some(start..decoder.position())
}
