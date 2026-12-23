//! Standalone Anthub consumer fixture: selects and signs locally; it never sends anything.

use ants_device::{Error, select, sign_in};

#[path = "consumer/args.rs"]
mod consumer_args;

fn main() {
    if let Err(error) = run() {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Error> {
    let (source, origin, protocol) = consumer_args::parse(std::env::args().skip(1))?;
    let selection = select(source)?;
    let _proof = sign_in(&selection, &origin, protocol)?;
    println!("signed");
    Ok(())
}
