//! Shared clone arguments.
use ants_proto::*;
use std::time::Duration;
#[derive(clap::Args, Debug)]
pub struct Args {
    #[arg()]
    pub src: UserId,
    pub new: UserId,
    /// The machine running SRC (default: the one that last recorded serving it).
    #[arg(long)]
    pub machine: Option<Machine>,
    #[command(flatten)]
    pub options: Box<crate::cmd::AntOptions>,
    /// How long to wait for the daemon's outcome (a duration such as 90s, 10m or 1h).
    #[arg(long, value_name = "DURATION", default_value = "40m", value_parser = ants_proto::duration::parse)]
    pub wait: Duration,
}
