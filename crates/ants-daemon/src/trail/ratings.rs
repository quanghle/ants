//! The ratings conductors give their runs' saved trails, in [`TRAIL_RATINGS_BUCKET`]: each ant puts only its own, under
//! keys naming it, and reads every trail's by direct gets naming no subject; and the searches ranking the saved trails
//! by them ([`Trails::find`]). Nothing is cached: each search reads the bucket anew and folds it as it comes, as does
//! the reading of the colony's saved trails with their ratings counted for a sage's review packet ([`colony_rated`]),
//! and without their scripts for a dream's findings on the trail map ([`colony_saved`]).

use std::collections::BTreeMap;

use ants_proto::{
    Counts, CreditSource, Finder, Found, JsDomain, Query, RatingOutcome, SavedTrail, Saver, TRAIL_RATINGS_BUCKET,
    TRAILS_BUCKET, ThreadId, TrailName, TrailRating, TrailRun, UserId, route_trails, serves,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;
use chrono::Utc;

use super::Trails;
use super::saved::SavedEntry;
use crate::records::direct_kv::DirectKv;

/// The ratings of the colony's trails. Cheap to clone.
#[derive(Clone)]
pub struct Ratings {
    ant: UserId,
    kv: DirectKv,
}

impl Ratings {
    /// The ratings in [`TRAIL_RATINGS_BUCKET`], put as `ant`, without a request: whether the bucket exists shows on the
    /// first read or write. `js_domain` is the domain `js` was made for ([`crate::bus::jetstream`]).
    pub async fn new(js: &jetstream::Context, js_domain: Option<&JsDomain>, ant: UserId) -> Result<Self> {
        Ok(Self { ant, kv: DirectKv::whole(js, js_domain, TRAIL_RATINGS_BUCKET).await?.past_relays() })
    }

    /// Store `rating`, one of this ant's runs, under its key, replacing an earlier rating of the run and trail.
    pub async fn put(&self, rating: &TrailRating) -> Result<()> {
        rating.check()?;
        if rating.conductor != self.ant {
            bail!("{} rates only its own runs, not {}'s", self.ant, rating.conductor);
        }
        let key = rating.key();
        self.kv.put(&key, serde_json::to_vec(rating)?).await.with_context(|| format!("storing rating {key}"))?;
        crate::monitoring::metrics::ant(&self.ant).rated(rating.outcome);
        Ok(())
    }

    /// The rating under `key`, if one is stored there and reads.
    pub async fn get(&self, key: &str) -> Result<Option<TrailRating>> {
        let Some(value) = self.kv.get(key).await? else { return Ok(None) };
        let rating: Option<TrailRating> = serde_json::from_slice(&value).ok();
        Ok(rating.filter(|rating| rating.check_key(key).is_ok()))
    }

    /// Hand `each` every rating of `trail`, or of every trail, that reads, as last put.
    pub async fn fold(&self, trail: Option<&TrailName>, mut each: impl FnMut(TrailRating)) -> Result<()> {
        let filter = trail.map_or_else(|| ">".to_owned(), |trail| format!("{trail}.>"));
        self.kv
            .scan(&filter, |key, value| match serde_json::from_slice::<TrailRating>(value) {
                Ok(rating) if rating.check_key(key).is_ok() => each(rating),
                _ => tracing::debug!(key, "skipping a trail rating that does not read"),
            })
            .await
            .context("reading the trail ratings")
    }
}

/// The colony's saved trails in [`TRAILS_BUCKET`], not this machine's local ones, each with its ratings counted by
/// outcome, those of trails no longer saved and those dated ahead ([`TrailRating::dated`]) left out. Fails when either
/// bucket cannot be read.
pub async fn colony_rated(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Vec<(SavedTrail, Counts)>> {
    let mut trails: BTreeMap<_, _> = colony_saved(js, js_domain)
        .await?
        .into_iter()
        .map(|trail| (trail.name.clone(), (trail, Counts::default())))
        .collect();
    let now = Utc::now();
    DirectKv::whole(js, js_domain, TRAIL_RATINGS_BUCKET)
        .await?
        .scan(">", |key, value| match serde_json::from_slice::<TrailRating>(value) {
            Ok(rating) if rating.check_key(key).is_ok() && rating.dated(now) => {
                if let Some((_, counts)) = trails.get_mut(&rating.trail) {
                    counts.add(rating.outcome);
                }
            }
            _ => tracing::debug!(key, "skipping a trail rating that does not read"),
        })
        .await
        .context("reading the trail ratings")?;
    Ok(trails.into_values().collect())
}

/// The colony's saved trails in [`TRAILS_BUCKET`], not this machine's local ones, their scripts left out: what a dream
/// reads of them. A trail that does not read is left out; fails when the bucket cannot be read.
pub async fn colony_saved(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Vec<SavedTrail>> {
    let mut trails = Vec::new();
    DirectKv::whole(js, js_domain, TRAILS_BUCKET)
        .await?
        .scan(">", |key, value| match serde_json::from_slice::<SavedTrail>(value) {
            Ok(trail) if trail.check_key(key).is_ok() => trails.push(SavedTrail { script: String::new(), ..trail }),
            _ => tracing::debug!(key, "skipping a saved trail that does not read"),
        })
        .await
        .context("reading the saved trails of the colony")?;
    Ok(trails)
}

/// What rating a run did.
pub struct Rated {
    /// The saved trails rated.
    pub trails: Vec<RatedTrail>,
    /// The trails the run took that are no longer saved, left unrated.
    pub unsaved: Vec<TrailName>,
}

/// A saved trail a run's rating rated.
pub struct RatedTrail {
    pub trail: TrailName,
    /// The outcome of the rating of the run it replaced, if any.
    pub replaced: Option<RatingOutcome>,
    /// Whether the trail was saved from the run's script rather than taken by the run.
    pub saved_from: bool,
}

impl Trails {
    /// The ratings of the colony's trails, read and put under the ant's credentials.
    pub fn ratings(&self) -> &Ratings {
        &self.inner.ratings
    }

    /// Every saved trail the conductor may run, the colony's and the machine's.
    pub async fn saved_trails(&self) -> Result<Vec<SavedEntry>, String> {
        self.inner.saved.all().await
    }

    /// Rate each saved trail run `run` took, ended or stopped, and each the colony saved from its script, as
    /// `outcome` for `task`, because of `why`: one rating per trail, replacing an earlier rating of the run. A trail
    /// taken is rated of the script the run ran, one saved from the run of its script now; a trail taken but no longer
    /// saved is not rated, nor one saved from the run by another than its conductor. A rating of an untrusted run says
    /// so ([`TrailRating::untrusted`]). The run is credited on the trail map with its rating too ([`Trails::credit`]),
    /// unless its task's outcome credited it already.
    pub async fn rate(&self, run: &TrailRun, outcome: RatingOutcome, task: &str, why: &str) -> Result<Rated, String> {
        let at = Utc::now();
        let saved = self.saved_trails().await?;
        let (mut trails, mut unsaved): (Vec<(TrailName, String, bool)>, Vec<TrailName>) = (Vec::new(), Vec::new());
        for (trail, script) in route_trails(run) {
            if saved.iter().any(|entry| entry.name == trail) {
                trails.push((trail, script, false));
            } else {
                unsaved.push(trail);
            }
        }
        for saved in saved {
            let by_conductor = matches!(&saved.saver, Some(Saver::Ant { user }) if *user == run.conductor);
            if by_conductor
                && saved.saved_from.as_ref() == Some(&run.run)
                && !trails.iter().any(|(name, ..)| *name == saved.name)
            {
                trails.push((saved.name, saved.script, true));
            }
        }
        let ratings: Vec<(TrailRating, bool)> = trails
            .into_iter()
            .map(|(trail, script, saved_from)| {
                let rating = TrailRating {
                    trail,
                    conductor: self.inner.ant.clone(),
                    run: run.run.clone(),
                    outcome,
                    task: task.trim().to_owned(),
                    why: why.trim().to_owned(),
                    script,
                    untrusted: !run.origin.trusted(),
                    at,
                };
                (rating, saved_from)
            })
            .collect();
        for (rating, _) in &ratings {
            rating.check().map_err(|e| e.to_string())?;
        }
        let store = &self.inner.ratings;
        let mut rated = Vec::new();
        if !unsaved.is_empty() {
            tracing::info!(run = %run.run, ?unsaved, "not rating trails no longer saved");
        }
        for (rating, saved_from) in ratings {
            let key = rating.key();
            let earlier = store.get(&key).await.map_err(|e| format!("reading rating {key}: {e:#}"))?;
            store.put(&rating).await.map_err(|e| format!("{e:#}"))?;
            rated.push(RatedTrail {
                trail: rating.trail,
                replaced: earlier.map(|earlier| earlier.outcome),
                saved_from,
            });
        }
        self.holding(&run.run, true, self.record_rating(run, at))
            .await
            .expect("waited for the run's changes")
            .map_err(|e| format!("storing the run's rating: {e:#}"))?;
        if let Err(e) = self.credit(run, outcome, CreditSource::Own, Some(task), Some(why)).await {
            tracing::warn!(run = %run.run, error = e, "crediting a rated run on the trail map");
        }
        Ok(Rated { trails: rated, unsaved })
    }

    /// Remember a successful rating at run level, even when no saved trail was rated. Serialize the update with the
    /// slot's writes so that an ending pass cannot overwrite it.
    async fn record_rating(&self, run: &TrailRun, at: chrono::DateTime<Utc>) -> Result<()> {
        let slot = super::locked(&self.inner.runs).get(&run.run).cloned();
        if let Some(slot) = slot {
            let _held = slot.writes.lock().await;
            let mut header = slot.header();
            if !same_rating_generation(&header, run) || header.rated_at.is_some_and(|earlier| earlier >= at) {
                return Ok(());
            }
            header.rated_at = Some(at);
            self.inner.store.put_header(&header).await?;
            slot.book().header.rated_at = Some(at);
        } else {
            let mut header =
                self.inner.store.header(&run.run).await?.with_context(|| format!("no run {} to rate", run.run))?;
            if !same_rating_generation(&header, run) || header.rated_at.is_some_and(|earlier| earlier >= at) {
                return Ok(());
            }
            header.rated_at = Some(at);
            self.inner.store.put_header(&header).await?;
        }
        Ok(())
    }

    /// The saved trails for `task`, ranked as a search on `thread` ranks them ([`Finder`]), at most `limit`.
    pub async fn find(&self, task: &str, thread: &ThreadId, limit: usize) -> Result<Vec<Found<SavedEntry>>, String> {
        let trails = self.saved_trails().await?;
        let mut finder = Finder::new(Query::new(task), Utc::now());
        for trail in trails {
            let (name, description, script) = (trail.name.clone(), trail.description.clone(), trail.script.clone());
            finder.trail(name, &description, Some(script), trail);
        }
        self.inner.ratings.fold(None, |rating| finder.rating(rating)).await.map_err(|e| format!("{e:#}"))?;
        Ok(finder.rank(thread, limit))
    }

    /// The saved trails that already serve `task` ([`serves`]): those whose name and description match it with more of
    /// their ratings on matching tasks worked than failed, ranked as a search on `thread` ranks them.
    pub async fn serving(&self, task: &str, thread: &ThreadId) -> Result<Vec<Found<SavedEntry>>, String> {
        let query = Query::new(task);
        let mut found = self.find(task, thread, usize::MAX).await?;
        found.retain(|found| serves(query.matches_trail(&found.name, &found.item.description), &found.matching.counts));
        Ok(found)
    }

    /// The saved trails whose name and description match `description` with more of all their ratings, those dated
    /// ahead left out, worked than failed, best first, at most `limit`, each with its counts: those a run of a script so described could take.
    pub async fn well_rated(&self, description: &str, limit: usize) -> Result<Vec<(TrailName, Counts)>, String> {
        let query = Query::new(description);
        let mut found = Vec::new();
        for trail in self.saved_trails().await? {
            if !query.matches_trail(&trail.name, &trail.description) {
                continue;
            }
            let (mut counts, now) = (Counts::default(), Utc::now());
            let read = self.inner.ratings.fold(Some(&trail.name), |rating| {
                if rating.dated(now) {
                    counts.add(rating.outcome);
                }
            });
            let read = read.await;
            read.map_err(|e| format!("{e:#}"))?;
            if serves(true, &counts) {
                found.push((trail.name, counts));
            }
        }
        found.sort_by(|(a, x), (b, y)| {
            let rate = |c: &Counts| c.rate().unwrap_or_default();
            rate(y).total_cmp(&rate(x)).then(y.total().cmp(&x.total())).then_with(|| a.cmp(b))
        });
        found.truncate(limit);
        Ok(found)
    }
}

/// Whether `header` still stands at the end or stop `rated` was read at, rather than a resume or later end.
fn same_rating_generation(header: &TrailRun, rated: &TrailRun) -> bool {
    if rated.ended_at.is_some() {
        header.ended_at == rated.ended_at
    } else if rated.stopped_at.is_some() {
        header.stopped_at == rated.stopped_at
    } else {
        true
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{RunId, script_sha256};
    use ants_test_support::NatsServer;
    use chrono::{DateTime, Duration};

    use super::*;
    use crate::bus;

    fn trail(name: &str, description: &str) -> SavedTrail {
        SavedTrail {
            name: name.parse().unwrap(),
            description: description.to_owned(),
            phases: Vec::new(),
            places: Vec::new(),
            script: "agent('build')".to_owned(),
            saved_by: Saver::Human { user: ants_test_support::human() },
            saved_from: None,
            saved_at: Utc::now(),
        }
    }

    fn rating(trail: &str, outcome: RatingOutcome, at: DateTime<Utc>) -> TrailRating {
        TrailRating {
            trail: trail.parse().unwrap(),
            conductor: "dev-a".parse().unwrap(),
            run: RunId::generate(),
            outcome,
            task: "deploy the site".to_owned(),
            why: "it did".to_owned(),
            script: script_sha256("an older script"),
            untrusted: false,
            at,
        }
    }

    #[tokio::test]
    async fn stored_trail_ratings_and_replacements_count_but_refusals_do_not() {
        use crate::monitoring::metrics::{self, Source as _};

        let Some(server) = NatsServer::start() else { return };
        let conductor: UserId = "metrics-rating".parse().unwrap();
        let (_, js) = bus::connect(&server.url, None, None, &conductor, "test").await.unwrap();
        js.create_stream(crate::hub::trail_ratings_config()).await.unwrap();
        let _serving = metrics::ant(&conductor).serving();
        let ratings = Ratings::new(&js, None, conductor.clone()).await.unwrap();
        let mut rated = TrailRating { conductor, ..rating("deploy", RatingOutcome::Worked, Utc::now()) };
        ratings.put(&rated).await.unwrap();
        rated.outcome = RatingOutcome::Partly;
        ratings.put(&rated).await.unwrap();
        rated.outcome = RatingOutcome::Failed;
        rated.why.clear();
        assert!(ratings.put(&rated).await.is_err());

        let mut out = metrics::Exposition::default();
        metrics::Daemon.render(&mut out);
        let text = out.into_string();
        for (outcome, count) in [("worked", 1), ("partly", 1), ("failed", 0)] {
            let line = format!("ants_trail_ratings_total{{ant=\"metrics-rating\",outcome=\"{outcome}\"}} {count}");
            assert!(text.lines().any(|sample| sample == line), "missing {line}\n{text}");
        }
    }

    #[tokio::test]
    async fn the_colony_s_saved_trails_are_read_with_every_rating_of_a_saved_one_counted_whole() {
        let Some(server) = NatsServer::start() else { return };
        let (_, js) = bus::connect(&server.url, None, None, &ants_test_support::human(), "test").await.unwrap();
        let missing = colony_rated(&js, None).await.unwrap_err();
        assert!(format!("{missing:#}").contains("reading the saved trails of the colony"), "{missing:#}");
        js.create_stream(crate::hub::trails_config()).await.unwrap();
        let unrated = colony_rated(&js, None).await.unwrap_err();
        assert!(format!("{unrated:#}").contains("reading the trail ratings"), "{unrated:#}");
        js.create_stream(crate::hub::trail_ratings_config()).await.unwrap();
        assert!(colony_rated(&js, None).await.unwrap().is_empty());

        let trails = DirectKv::whole(&js, None, TRAILS_BUCKET).await.unwrap();
        for saved in [trail("deploy", "Deploy the site."), trail("notes", ""), trail("gone", "")] {
            trails.put(saved.name.as_str(), serde_json::to_vec(&saved).unwrap()).await.unwrap();
        }
        trails.put("broken", b"not a trail".to_vec()).await.unwrap();
        trails.put("elsewhere", serde_json::to_vec(&trail("deploy", "Under another key.")).unwrap()).await.unwrap();
        let ratings = DirectKv::whole(&js, None, TRAIL_RATINGS_BUCKET).await.unwrap();
        let (now, old) = (Utc::now(), Utc::now() - Duration::days(120));
        for rated in [
            rating("deploy", RatingOutcome::Worked, now),
            rating("deploy", RatingOutcome::Worked, old),
            rating("deploy", RatingOutcome::Partly, now),
            rating("deploy", RatingOutcome::Failed, now + Duration::hours(1)),
            rating("gone", RatingOutcome::Failed, now),
            rating("never-saved", RatingOutcome::Worked, now),
        ] {
            ratings.put(rated.key(), serde_json::to_vec(&rated).unwrap()).await.unwrap();
        }
        let misplaced = rating("deploy", RatingOutcome::Failed, now);
        ratings
            .put(format!("deploy.dev-a.{}", RunId::generate()), serde_json::to_vec(&misplaced).unwrap())
            .await
            .unwrap();
        ratings.put(format!("deploy.dev-b.{}", RunId::generate()), b"not a rating".to_vec()).await.unwrap();
        trails.delete("gone").await.unwrap();

        let read = colony_rated(&js, None).await.unwrap();
        let counted: Vec<_> =
            read.iter().map(|(trail, counts)| (trail.name.as_str(), trail.description.as_str(), *counts)).collect();
        assert_eq!(
            counted,
            [
                ("deploy", "Deploy the site.", Counts { worked: 2, partly: 1, failed: 0 }),
                ("notes", "", Counts::default())
            ],
            "an older script's and an old rating counted whole; one dated ahead, a removed trail's and entries that do \
             not read left out"
        );
    }
}
