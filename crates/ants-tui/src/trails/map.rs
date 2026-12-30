//! Shared trail map grammar.
use crate::text::{ago, one_line};
use ants_client::trails::map::{
    Leaving, Listed,
    proposals::{self, Proposed},
};
use ants_proto::*;
use chrono::{DateTime, Utc};
use std::fmt::Write as _;

const EXCERPT: usize = 100;
const PROPOSAL_EXCERPT: usize = 300;

/// The common map evidence supplied by either host.
#[derive(Debug, Clone, Copy)]
pub struct Shown<'a> {
    pub args: &'a MapArgs,
    pub edges: &'a [Listed],
    pub retired: &'a [PlaceRetired],
    pub places: &'a [(Place, String)],
    pub tips: &'a [[String; 4]],
    pub proposals: &'a [Proposed],
}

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

impl Shown<'_> {
    /// Where the edges shown leave from and after which outcome: `leaving triage@classify after outcome bug`.
    pub fn scope(&self) -> String {
        let mut scope = self.args.place.as_ref().map_or_default(|from| format!(" leaving {from}"));
        if let Some(outcome) = &self.args.outcome {
            let _ = write!(scope, " after outcome {outcome}");
        }
        scope
    }

    /// The line `/trail map` tells it in: how many edges, marked or of removed trails, how many places retired, and the
    /// proposals of the ants' dreams.
    pub fn summary(&self) -> String {
        let count = |n: usize, one: &str, many: &str| if n == 1 { format!("1 {one}") } else { format!("{n} {many}") };
        let proposed = if self.proposals.is_empty() {
            String::new()
        } else {
            format!("; {}", count(self.proposals.len(), "proposal", "proposals"))
        };
        if self.edges.is_empty() {
            return format!("no edges on the trail map{}{proposed}", self.scope());
        }
        let mut line = format!("{}{}", count(self.edges.len(), "edge", "edges"), self.scope());
        let pinned = self.edges.iter().filter(|e| e.summary.pinned).count();
        let banned = self.edges.iter().filter(|e| e.summary.banned).count();
        let removed = self.edges.iter().filter(|e| e.summary.removed).count();
        for (n, what) in [(pinned, "pinned"), (banned, "banned"), (removed, "of removed trails")] {
            if n > 0 {
                let _ = write!(line, ", {n} {what}");
            }
        }
        if !self.retired.is_empty() {
            let _ = write!(line, "; {} retired", count(self.retired.len(), "place", "places"));
        }
        line.push_str(&proposed);
        line
    }
}

/// What `ants trail map` prints of `shown` at `now`: how many edges, a row per edge, and given a place, the latest
/// reasons, the places entered and the tips left at the fork, plus `place PLACE: description` for a saved selected
/// place; then the places retired, and the proposals of the ants' dreams touching the places shown.
pub fn render(shown: &Shown<'_>, now: DateTime<Utc>) -> String {
    let mut out = shown.summary();
    if !shown.edges.is_empty() {
        let header = ["EDGE", "ID", "RUNS", "CREDITED", "W/P/F", "WORKED", "LAST", "MARKS"].map(str::to_owned);
        let rows: Vec<[String; 8]> = std::iter::once(header)
            .chain(shown.edges.iter().map(|listed| row(&listed.summary, &listed.id, listed.rate, now)))
            .collect();
        out.push('\n');
        out.push_str(&crate::text::columns(&rows));
    }
    if shown.args.place.is_some() {
        let reasons: Vec<String> = shown
            .edges
            .iter()
            .flat_map(|listed| listed.summary.reasons.iter().map(move |reason| (&listed.summary.edge, reason)))
            .map(|(edge, reason)| {
                let why = one_line(&reason.reason, EXCERPT);
                format!("  {edge}: {} {}: {why}", ants_client::trails::map::reason(reason), ago(reason.at, now))
            })
            .collect();
        if !reasons.is_empty() {
            out.push_str("\n\nlatest reasons:\n");
            out.push_str(&reasons.join("\n"));
        }
        let mut entered: Vec<&Place> = shown.edges.iter().map(|listed| &listed.summary.edge.to).collect();
        entered.dedup();

        if !entered.is_empty() {
            out.push_str("\n\nplaces entered:");
            for place in entered {
                let described = shown.places.iter().find(|(known, _)| known == place);
                let described = described.map_or_else(|| "no longer saved".to_owned(), |(_, d)| one_line(d, EXCERPT));
                let _ = write!(out, "\n  {place}: {described}");
            }
        }
    }
    if let Some(Leaving::Place(place)) = &shown.args.place
        && let Some((_, description)) = shown.places.iter().find(|(known, _)| known == place)
    {
        let _ = write!(out, "\n\nplace {place}: {}", one_line(description, EXCERPT));
    }
    if let Some(Leaving::Place(place)) = &shown.args.place
        && !shown.tips.is_empty()
    {
        let key = fork_tip_key(place);
        let _ = write!(out, "\n\ntips left at this fork, which `ants trail tips {} --key {key}` lists:\n", place.trail);
        out.push_str(
            &crate::text::columns(shown.tips).lines().map(|line| format!("  {line}")).collect::<Vec<_>>().join("\n"),
        );
    }
    if !shown.retired.is_empty() {
        out.push_str("\n\nretired places, which searches and navigators no longer offer:");
        for retired in shown.retired {
            let why = retired.why.as_deref().map_or_default(|why| format!(": {}", one_line(why, EXCERPT)));
            let _ = write!(out, "\n  {}, by {} {}{why}", retired.place, retired.by, ago(retired.at, now));
        }
    }
    if !shown.proposals.is_empty() {
        out.push_str("\n\npaving and pruning proposals of the ants' dreams:");
        for proposed in shown.proposals {
            let proposal = &proposed.proposal;
            let _ = write!(out, "\n  {}: {}", proposal.kind, one_line(&proposal.summary, PROPOSAL_EXCERPT));
            let why = proposal.reason.as_deref().map_or_default(|why| format!(": {}", one_line(why, PROPOSAL_EXCERPT)));
            let (standing, since) = (proposals::standing(proposed), ago(proposal.since, now));
            let _ = write!(out, "\n    {standing} {since}, finding {}{why}", proposal.finding);
            let saved = |place: &Place| shown.places.iter().any(|(known, _)| known.trail == place.trail);
            let removed: Vec<String> =
                proposal.places.iter().filter(|place| !saved(place)).map(ToString::to_string).collect();
            if !removed.is_empty() {
                let _ = write!(out, "\n    of removed trails: {}", removed.join(", "));
            }
        }
        out.push_str(
            "\nonly the ant answers its finding (sense_dream); a human carries out a proposal with `ants trail save \
             FILE`, `ants trail rm NAME`, `ants trail place retire PLACE` or `ants trail map pin EDGE`",
        );
    }
    out.push('\n');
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_place_renders_description_fork_tips_and_proposals_without_inventing_empty_data() {
        let place: Place = "review@fix".parse().unwrap();
        let args = MapArgs { place: Some(Leaving::Place(place.clone())), outcome: None };
        let places = [(place.clone(), "fix description".into())];
        let tips = [["abcdefgh".into(), "dev".into(), "+2".into(), "fork hint".into()]];
        let proposal = Proposed {
            ant: "dev".parse().unwrap(),
            dream: 1,
            proposal: MapProposal {
                finding: "1.1".into(),
                kind: ProposalKind::Pave,
                places: vec![place],
                summary: "paving idea".into(),
                state: ProposalState::Open,
                reason: None,
                since: Utc::now(),
                humans: false,
            },
        };
        let shown =
            Shown { args: &args, edges: &[], retired: &[], places: &places, tips: &tips, proposals: &[proposal] };
        let text = render(&shown, Utc::now());
        for evidence in [
            "review@fix",
            "fix description",
            "tips left at this fork",
            "fork:review@fix",
            "fork hint",
            "+2",
            "paving idea",
            "open with dev",
            "1 proposal",
        ] {
            assert!(text.contains(evidence), "{text}");
        }
        let empty =
            Shown { args: &MapArgs::default(), edges: &[], retired: &[], places: &[], tips: &[], proposals: &[] };
        let text = render(&empty, Utc::now());
        assert_eq!(text, "no edges on the trail map\n");
    }

    #[test]
    fn undeclared_waypoints_are_not_described_or_labeled_as_removed_trails() {
        let place: Place = "review".parse().unwrap();
        let old: Place = "review@old".parse().unwrap();
        let gone: Place = "gone@old".parse().unwrap();
        let edge = |to: &Place| Listed {
            summary: EdgeSummary {
                edge: MapEdge { from: Some(place.clone()), outcome: None, to: to.clone() },
                runs: 1,
                credited: 0,
                credits: Default::default(),
                last_used: None,
                pinned: false,
                banned: false,
                retired: false,
                removed: false,
                reasons: vec![],
            },
            id: "edge".into(),
            rate: None,
        };
        let edges = [edge(&old), edge(&gone)];
        let args = MapArgs { place: Some(Leaving::Place(place.clone())), outcome: None };
        let places = [(place.clone(), "review description".into())];
        let proposal = Proposed {
            ant: "dev".parse().unwrap(),
            dream: 1,
            proposal: MapProposal {
                finding: "1.1".into(),
                kind: ProposalKind::Pave,
                places: vec![old, gone],
                summary: "old proposal".into(),
                state: ProposalState::Open,
                reason: None,
                since: Utc::now(),
                humans: false,
            },
        };
        let shown =
            Shown { args: &args, edges: &edges, retired: &[], places: &places, tips: &[], proposals: &[proposal] };
        let text = render(&shown, Utc::now());
        for evidence in [
            "review@old: no longer saved",
            "gone@old: no longer saved",
            "place review: review description",
            "of removed trails: gone@old",
        ] {
            assert!(text.contains(evidence), "{text}");
        }
        assert!(!text.contains("of removed trails: review@old"), "{text}");
    }
}
