//! Shared trail map grammar.
use ants_client::trails::map::Leaving;
use ants_proto::*;
use std::fmt::Write as _;

/// The shared edge columns for either a bus listing or a public map edge.
pub fn row(summary: &EdgeSummary, id: &str, rate: Option<f64>, now: chrono::DateTime<chrono::Utc>) -> [String; 8] {
    [
        summary.edge.to_string(),
        id.to_owned(),
        summary.runs.to_string(),
        summary.credited.to_string(),
        format!("{}/{}/{}", summary.credits.worked, summary.credits.partly, summary.credits.failed),
        rate.map_or_else(|| "-".to_owned(), |rate| format!("{:.0}%", rate * 100.0)),
        summary.last_used.map_or_else(|| "-".to_owned(), |at| crate::text::ago(at, now)),
        ants_client::trails::map::marks(summary).join(", "),
    ]
}

/// A public map page as a text table, including edge marks and the latest reasons.
pub fn render(page: &ants_proto::api::TrailMapPage, now: chrono::DateTime<chrono::Utc>) -> String {
    let mut out = if page.edges.is_empty() {
        "no edges on the trail map".to_owned()
    } else {
        format!("{} edges", page.edges.len())
    };
    if !page.edges.is_empty() {
        let mut rows =
            vec![["EDGE", "ID", "RUNS", "CREDITED", "W/P/F", "WORKED", "LAST", "MARKS"].map(str::to_owned).to_vec()];
        for edge in &page.edges {
            rows.push(row(&edge.summary, &edge.id, edge.rate, now).to_vec());
        }
        out.push('\n');
        out.push_str(&crate::text::columns(&rows));
        let reasons = page
            .edges
            .iter()
            .flat_map(|edge| edge.summary.reasons.iter().map(move |reason| (edge, reason)))
            .collect::<Vec<_>>();
        if !reasons.is_empty() {
            out.push_str("\n\nlatest reasons:");
        }
        for (edge, reason) in reasons {
            let _ = writeln!(
                out,
                "\n  {}: {} {}: {}",
                edge.summary.edge,
                ants_client::trails::map::reason(reason),
                crate::text::ago(reason.at, now),
                ants_proto::one_line(&reason.reason, 200)
            );
        }
    }
    if !page.retired.is_empty() {
        out.push_str("\n\nretired places, which searches and navigators no longer offer:");
    }
    for retired in &page.retired {
        let why = retired.why.as_deref().map_or_default(|why| format!(": {}", ants_proto::one_line(why, 200)));
        let _ = writeln!(out, "\n  {}, by {} {}{why}", retired.place, retired.by, crate::text::ago(retired.at, now));
    }
    out
}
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
