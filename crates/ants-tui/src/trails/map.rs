//! Shared trail map grammar.
use ants_client::trails::map::Leaving;
use ants_proto::*;
#[derive(clap::Args, Debug, Clone, Default, PartialEq, Eq)]
pub struct MapArgs {
    /// Only the edges leaving this place, `trail@waypoint` or `trail`, or `start` for the start of runs, with their
    /// latest reasons, the places they enter and the tips left at that fork.
    #[arg(value_name = "PLACE")]
    pub place: Option<Leaving>,
    /// Only the edges taken after the place left ended with this outcome.
    #[arg(long, value_name = "OUTCOME", value_parser = outcome)]
    pub outcome: Option<String>,
}
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct EdgeName {
    /// The edge's id, as `ants trail map` lists it; or, with TO, the place it leaves: `trail@waypoint`, `trail`, or
    /// `start` for the start of runs.
    #[arg(value_name = "EDGE")]
    pub edge: String,
    /// The place the edge enters, after the place it leaves.
    #[arg(value_name = "TO")]
    pub to: Option<Place>,
    /// With TO, the outcome the place left ended with; none for an edge of moves naming none.
    #[arg(long, value_name = "OUTCOME", requires = "to", value_parser = outcome)]
    pub outcome: Option<String>,
}
#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum MapCommand {
    /// Pin an edge of the trail map: searches (find_trails with from) and navigators rank it first, whatever its
    /// credits; pinning it again replaces the mark, a ban too. An edge no run took yet may be pinned by FROM TO,
    /// places of the colony's saved trails. Needs a human's credentials.
    Pin {
        #[command(flatten)]
        edge: EdgeName,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// Ban an edge of the trail map: searches and navigators rank it last, whatever its credits; banning it again
    /// replaces the mark, a pin too. Needs a human's credentials.
    Ban {
        #[command(flatten)]
        edge: EdgeName,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// Lift the pin or the ban of an edge of the trail map: it ranks by its credits again. Needs a human's credentials.
    Unpin {
        #[command(flatten)]
        edge: EdgeName,
    },
}
#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum PlaceCommand {
    /// Retire a place of the trail map: searches and navigators offer it no more, neither the edges into it nor as a
    /// start, while `ants trail map` still lists them, marked; runs whose scripts go there still do. Retiring it again
    /// replaces the reason. Needs a human's credentials.
    Retire {
        /// The place, `trail@waypoint` or `trail`, of a trail the colony saved.
        place: Place,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// Restore a place retired: searches and navigators offer it again. Needs a human's credentials.
    Restore {
        /// The place, `trail@waypoint` or `trail`.
        place: Place,
    },
}
fn outcome(s: &str) -> Result<String, String> {
    if ants_proto::is_outcome_name(s) {
        Ok(s.to_owned())
    } else {
        Err(format!("{s:?} is no outcome's name: letters, digits, '-' and '_'"))
    }
}
