//! Fixture argument parsing: every selection is deliberate and cannot be overwritten.

use std::path::PathBuf;

use ants_device::{Error, Source};

pub(crate) fn parse(mut args: impl Iterator<Item = String>) -> Result<(Source, String, Option<u32>), Error> {
    let (mut file, mut config, mut colony, mut origin, mut protocol) = (None, None, None, None, None);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--creds" => set(&mut file, PathBuf::from(value(&mut args)?))?,
            "--config" => set(&mut config, PathBuf::from(value(&mut args)?))?,
            "--colony" => set(&mut colony, value(&mut args)?)?,
            "--origin" => set(&mut origin, value(&mut args)?)?,
            "--protocol" => set(&mut protocol, value(&mut args)?.parse().map_err(|_| Error::Invalid)?)?,
            _ => return Err(Error::Invalid),
        }
    }
    if file.is_some() && (config.is_some() || colony.is_some()) {
        return Err(Error::Invalid);
    }
    if colony.is_some() && config.is_none() {
        return Err(Error::Invalid);
    }
    let source = match (file, config) {
        (Some(file), None) => Source::File(file),
        (None, Some(config)) => Source::Managed { config, colony },
        _ => return Err(Error::Absent),
    };
    Ok((source, origin.ok_or(Error::InvalidOrigin)?, protocol))
}

fn value(args: &mut impl Iterator<Item = String>) -> Result<String, Error> {
    let value = args.next().ok_or(Error::Invalid)?;
    if value.is_empty() {
        return Err(Error::Invalid);
    }
    Ok(value)
}

fn set<T>(slot: &mut Option<T>, value: T) -> Result<(), Error> {
    if slot.is_some() {
        return Err(Error::Invalid);
    }
    *slot = Some(value);
    Ok(())
}
