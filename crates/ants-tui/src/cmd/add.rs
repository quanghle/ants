//! Shared add arguments.
use ants_proto::*;
use std::time::Duration;
#[derive(clap::Args, Debug)]
pub struct Args {
    pub name: UserId,
    /// The machine to run the ant on.
    #[arg(long = "on", value_name = "MACHINE")]
    pub on: Machine,
    #[command(flatten)]
    pub options: Box<crate::cmd::AntOptions>,
    /// How long to wait for the daemon's outcome (a duration such as 90s, 10m or 1h).
    #[arg(long, value_name = "DURATION", default_value = "3m", value_parser = ants_proto::duration::parse)]
    pub wait: Duration,
}
