//! Shared admin move values.
pub mod moves {
    #[derive(clap::Args, Debug)]
    pub struct Args {
        #[arg(value_parser=crate::cmd::parse_ant)]
        pub ant: UserId,
        #[arg(long, value_name = "MACHINE")]
        pub to: Machine,
        #[command(flatten)]
        pub options: Box<crate::cmd::AntOptions>,
        #[arg(long)]
        pub machine: Option<Machine>,
        #[arg(long)]
        pub check: bool,
        #[arg(long)]
        pub ignore_missing: bool,
        #[arg(long, value_parser=ants_proto::duration::parse)]
        pub wait: Option<Duration>,
    }

    use ants_proto::{Machine, UserId};
    use serde_json::{Map, Value};
    use std::time::Duration;
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Order {
        pub ant: UserId,
        pub to: Machine,
        pub machine: Option<Machine>,
        pub settings: Map<String, Value>,
        pub check: bool,
        pub ignore_missing: bool,
        pub wait: Duration,
    }
    pub use ants_proto::{Move, Stands};
    pub fn step(stands: Option<&Stands>) -> &'static str {
        stands.map_or("not taken", |stands| stands.step.as_str())
    }
    pub fn merged(records: Vec<ants_proto::MoveRecord>) -> Vec<Move> {
        ants_proto::merge_moves(records)
    }
}
pub mod add {
    pub use crate::cmd::add::Args;
    /// The settings of an `[[ant]]` table that `options` give; name and an empty workdir are omitted.
    pub fn settings(
        name: &ants_proto::UserId,
        options: &crate::cmd::AntOptions,
    ) -> anyhow::Result<serde_json::Map<String, serde_json::Value>> {
        let mut s = options.settings()?;
        s.remove("name");
        if s.get("workdir").and_then(serde_json::Value::as_str) == Some("") {
            s.remove("workdir");
        }
        let _ = name;
        Ok(s)
    }
}
pub mod clone {
    pub use crate::cmd::clone::Args;
}

impl moves::Args {
    pub fn order(self) -> anyhow::Result<moves::Order> {
        let settings = add::settings(&self.ant, &self.options)?;
        Ok(moves::Order {
            ant: self.ant,
            to: self.to,
            machine: self.machine,
            settings,
            check: self.check,
            ignore_missing: self.ignore_missing,
            wait: self.wait.unwrap_or(std::time::Duration::from_mins(40)),
        })
    }
}
