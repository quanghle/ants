//! The colony's saved trails and the seeded map: the trails the runs take, synthetic trails of many places, and
//! moves and credits of synthetic runs of many other conductors put straight into the map's bucket, with the edges
//! leaving the fork's place that autopilot follows (a proven one and a pinned one) and one it leaves to the navigator.

use std::collections::HashMap;

use ants_daemon::records::direct_kv::DirectKv;
use ants_proto::{
    CreditSource, EdgeMark, MapCredit, MapEdge, MapMark, MapMove, MoveKind, Mover, Place, RatingOutcome, RunId,
    SavedTrail, Saver, TRAIL_MAP_BUCKET, TRAILS_BUCKET, UserId, subject,
};
use chrono::{DateTime, Utc};
use serde::Serialize;

use super::world::Rng;

/// Synthetic trails, each of [`WAYPOINTS`] places.
pub const SYNTHETIC_TRAILS: usize = 20;
pub const WAYPOINTS: usize = 5;
/// Conductors of the seeded runs.
const SEEDED_CONDUCTORS: usize = 30;
/// Most messages published before their acks are awaited.
const IN_FLIGHT: usize = 256;

pub const TRIAGE: &str = r#"meta = {
    "name": "triage",
    "description": "Triages an issue",
    "phases": [],
    "waypoints": {
        "classify": {
            "description": "Tells a bug from a question or a chore",
            "takes": "the issue",
            "outcomes": {"bug": "a bug to fix", "question": "a question to answer", "chore": "a chore to do"},
        },
    },
}

async def classify(issue):
    kind = await agent(f"classify {issue}", ant="dev")
    await fork(kind, state={"issue": issue})
"#;

const FIX: &str = r#"meta = {"name": "fix", "description": "Fixes a bug", "phases": []}
await agent(f"fix {args['issue']}", ant="dev")
"#;

const ANSWER: &str = r#"meta = {"name": "answer", "description": "Answers a question", "phases": []}
await agent(f"answer {args['issue']}", ant="dev")
"#;

const PROBE: &str = r#"meta = {"name": "probe", "description": "Looks around first", "phases": []}
await agent(f"probe {args['issue']}", ant="ops")
"#;

/// The script of synthetic trail `n`: [`WAYPOINTS`] places, each ending ok or retry.
fn synthetic(n: usize) -> String {
    let places: Vec<String> = (0..WAYPOINTS)
        .map(|w| {
            format!(
                "\"w{w}\": {{\"description\": \"step {w} of synthetic trail {n}\", \"outcomes\": {{\"ok\": \"it \
                 worked\", \"retry\": \"try again\"}}}}"
            )
        })
        .collect();
    let functions: String = (0..WAYPOINTS).map(|w| format!("\nasync def w{w}(x):\n    return x\n")).collect();
    format!(
        "meta = {{\"name\": \"{}\", \"description\": \"synthetic trail {n}\", \"phases\": [], \"waypoints\": {{{}}}}}\n{functions}",
        synthetic_name(n),
        places.join(", ")
    )
}

pub fn synthetic_name(n: usize) -> String {
    format!("s{n:02}")
}

/// Place `w` of synthetic trail `n`.
pub fn synthetic_place(n: usize, w: usize) -> Place {
    format!("{}@w{w}", synthetic_name(n)).parse().unwrap()
}

pub fn place(text: &str) -> Place {
    text.parse().unwrap()
}

/// Save the runs' trails and the synthetic ones for the colony, as the human.
pub async fn save_trails(js: &async_nats::jetstream::Context) {
    let kv = DirectKv::new(js, None, TRAILS_BUCKET).await.unwrap();
    let mut scripts = vec![
        ("triage".to_owned(), TRIAGE.to_owned()),
        ("fix".to_owned(), FIX.to_owned()),
        ("answer".to_owned(), ANSWER.to_owned()),
        ("probe".to_owned(), PROBE.to_owned()),
    ];
    scripts.extend((0..SYNTHETIC_TRAILS).map(|n| (synthetic_name(n), synthetic(n))));
    for (name, script) in scripts {
        let meta = ants_trail::check(&script).unwrap_or_else(|e| panic!("{name}: {e:?}"));
        let trail = SavedTrail {
            name: name.parse().unwrap(),
            description: meta.description.clone(),
            phases: Vec::new(),
            places: meta.places,
            script,
            saved_by: Saver::Human { user: ants_test_support::human() },
            saved_from: None,
            saved_at: Utc::now(),
        };
        kv.put(&name, serde_json::to_vec(&trail).unwrap()).await.unwrap();
    }
}

/// What the seeding put: how many records, and how many seeded runs took each edge leaving the fork's place.
pub struct Seeded {
    pub records: usize,
    pub from_classify: HashMap<MapEdge, u32>,
}

/// Records published to the map's bucket, their acks awaited [`IN_FLIGHT`] at a time.
struct Publisher<'a> {
    js: &'a async_nats::jetstream::Context,
    acks: Vec<async_nats::jetstream::context::PublishAckFuture>,
    records: usize,
}

impl Publisher<'_> {
    async fn put(&mut self, key: &str, record: &impl Serialize) {
        let payload = serde_json::to_vec(record).unwrap();
        let ack = self.js.publish(subject::kv(TRAIL_MAP_BUCKET, key), payload.into()).await.unwrap();
        self.acks.push(ack);
        self.records += 1;
        if self.acks.len() >= IN_FLIGHT {
            self.flush().await;
        }
    }

    async fn flush(&mut self) {
        for ack in self.acks.drain(..) {
            ack.await.unwrap();
        }
    }
}

/// A seeded run's move into leg `leg`, along `edge`.
fn seeded_move(conductor: &UserId, run: &RunId, leg: u32, edge: MapEdge, at: DateTime<Utc>, reason: bool) -> MapMove {
    let (kind, by) = if edge.from.is_none() {
        (MoveKind::Start, Mover::Script)
    } else {
        (MoveKind::Fork, Mover::Ant { ant: conductor.clone() })
    };
    MapMove {
        conductor: conductor.clone(),
        run: run.clone(),
        leg,
        edge,
        kind,
        by,
        reason: reason.then(|| format!("seeded reason {leg}")),
        at,
        untrusted: false,
        goal: None,
    }
}

fn credit(conductor: &UserId, run: &RunId, outcome: RatingOutcome, source: CreditSource) -> MapCredit {
    MapCredit {
        conductor: conductor.clone(),
        run: run.clone(),
        outcome,
        source,
        by: conductor.clone(),
        task: None,
        why: Some("seeded".to_owned()),
        at: Utc::now(),
    }
}

/// Seed the map with about `records` records: synthetic runs of [`SEEDED_CONDUCTORS`] conductors through the
/// synthetic places, most of them credited, and the runs that took edges leaving triage@classify: after bug to fix,
/// six credited worked, proven for autopilot; after question to answer, two, one worked and one failed, left to the
/// navigator; after question to synthetic places, uncredited; and a human's pin of the edge after chore to fix.
pub async fn seed_map(js: &async_nats::jetstream::Context, records: usize, rng: &mut Rng) -> Seeded {
    let conductors: Vec<UserId> =
        (0..SEEDED_CONDUCTORS).map(|n| ants_test_support::user(&format!("seed-{n:02}"))).collect();
    let mut publisher = Publisher { js, acks: Vec::new(), records: 0 };
    let mut from_classify = HashMap::new();
    let classify = place("triage@classify");
    let edge =
        |outcome: &str, to: Place| MapEdge { from: Some(classify.clone()), outcome: Some(outcome.to_owned()), to };
    let mut classified = vec![(edge("bug", place("fix")), Some(RatingOutcome::Worked)); 6];
    classified.push((edge("question", place("answer")), Some(RatingOutcome::Worked)));
    classified.push((edge("question", place("answer")), Some(RatingOutcome::Failed)));
    for n in 0..10 {
        classified.push((edge("question", synthetic_place(n, 0)), None));
    }
    let now = Utc::now();
    for (taken, outcome) in classified {
        let conductor = &conductors[rng.below(conductors.len())];
        let run = RunId::generate();
        let at = now - chrono::Duration::hours(1 + rng.below(24 * 60) as i64);
        let start = MapEdge { from: None, outcome: None, to: classify.clone() };
        publisher
            .put(
                &seeded_move(conductor, &run, 0, start.clone(), at, false).key(),
                &seeded_move(conductor, &run, 0, start, at, false),
            )
            .await;
        let leg = seeded_move(conductor, &run, 1, taken.clone(), at, true);
        publisher.put(&leg.key(), &leg).await;
        if let Some(outcome) = outcome {
            let credit = credit(conductor, &run, outcome, CreditSource::Task);
            publisher.put(&credit.key(), &credit).await;
        }
        *from_classify.entry(taken).or_insert(0) += 1;
    }
    let pin = MapMark {
        edge: edge("chore", place("fix")),
        mark: EdgeMark::Pinned,
        by: ants_test_support::human(),
        why: Some("chores are fixes".to_owned()),
        at: now,
    };
    publisher.put(&pin.key(), &pin).await;

    while publisher.records < records {
        let conductor = &conductors[rng.below(conductors.len())];
        let run = RunId::generate();
        let at = now - chrono::Duration::minutes(1 + rng.below(80 * 24 * 60) as i64);
        let legs = 2 + rng.below(3);
        let mut from: Option<Place> = None;
        for leg in 0..legs {
            let to = synthetic_place(rng.below(SYNTHETIC_TRAILS), rng.below(WAYPOINTS));
            let outcome = from.as_ref().map(|_| if rng.below(3) == 0 { "retry" } else { "ok" }.to_owned());
            let edge = MapEdge { from: from.take(), outcome, to: to.clone() };
            let taken = seeded_move(conductor, &run, u32::try_from(leg).unwrap(), edge, at, rng.below(2) == 0);
            publisher.put(&taken.key(), &taken).await;
            from = Some(to);
        }
        if rng.below(10) < 7 {
            let outcome = [RatingOutcome::Worked, RatingOutcome::Partly, RatingOutcome::Failed][rng.below(3)];
            let source = if rng.below(2) == 0 { CreditSource::Own } else { CreditSource::Task };
            let credit = credit(conductor, &run, outcome, source);
            publisher.put(&credit.key(), &credit).await;
        }
    }
    publisher.flush().await;
    Seeded { records: publisher.records, from_classify }
}
