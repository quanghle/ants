//! Shared avatar identities and terminal depth.
use ants_proto::{AntIdentity, UserId};
use std::collections::BTreeMap;
use std::io::IsTerminal as _;
pub type Identities = BTreeMap<UserId, AntIdentity>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Depth {
    /// None: `NO_COLOR` is set, or the output is no terminal.
    Plain,
    /// The 256-colour palette.
    Palette,
    /// 24-bit colour, as `COLORTERM` tells.
    True,
}

impl Depth {
    /// The colours standard output shows.
    pub fn stdout() -> Self {
        let no_color = std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty());
        if no_color || !std::io::stdout().is_terminal() {
            return Self::Plain;
        }
        Self::of_colorterm(std::env::var("COLORTERM").ok().as_deref())
    }

    fn of_colorterm(colorterm: Option<&str>) -> Self {
        match colorterm {
            Some("truecolor" | "24bit") => Self::True,
            _ => Self::Palette,
        }
    }
}
