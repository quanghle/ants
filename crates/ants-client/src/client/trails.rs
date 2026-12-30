//! Public trail run details and saved map places, read without the bus.

use ants_proto::api::{Page, TrailMapPlace, TrailRunPending};
use ants_proto::{JournalEntry, RunId, TrailRun};

use super::Client;
use crate::error::Error;

impl Client {
    /// The journal of `run`, in call order across all service pages.
    pub async fn trail_journal(&self, run: &RunId) -> Result<Option<Vec<JournalEntry>>, Error> {
        if !self.http() {
            return Err(Error::invalid("reading the trail journal", "trail journal requires HTTP"));
        }
        let tail = format!("trail-runs/{}/journal", ants_proto::api::encode_query(run.as_str()));
        self.trail_page("reading the trail journal", &tail).await
    }

    /// Calls a live run is waiting for or has queued, never its opaque session.
    pub async fn trail_pending(&self, run: &RunId) -> Result<Option<TrailRunPending>, Error> {
        if !self.http() {
            return Err(Error::invalid("reading pending trail calls", "pending trail calls require HTTP"));
        }
        self.public(
            "reading pending trail calls",
            "GET",
            &format!("trail-runs/{}/pending", ants_proto::api::encode_query(run.as_str())),
            None::<&()>,
            None,
        )
        .await
    }

    /// Children of `run` selected by both conductor and parent.
    pub async fn trail_children(&self, run: &RunId) -> Result<Option<Vec<TrailRun>>, Error> {
        if !self.http() {
            return Err(Error::invalid("reading trail children", "trail children require HTTP"));
        }
        let tail = format!("trail-runs/{}/children", ants_proto::api::encode_query(run.as_str()));
        self.trail_page("reading trail children", &tail).await
    }

    async fn trail_page<T: serde::de::DeserializeOwned>(
        &self,
        what: &str,
        tail: &str,
    ) -> Result<Option<Vec<T>>, Error> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let path = match &cursor {
                Some(cursor) => format!("{tail}?cursor={}", ants_proto::api::encode_query(cursor)),
                None => tail.to_owned(),
            };
            let page: Option<Page<T>> = self.public(what, "GET", &path, None::<&()>, None).await?;
            let Some(page) = page else {
                return if cursor.is_some() { Err(Error::invalid(what, "service route not found")) } else { Ok(None) };
            };
            all.extend(page.items);
            if page.next_cursor.as_ref().is_some_and(|next| !seen.insert(next.clone())) {
                return Err(Error::invalid(what, "service returned a repeated page cursor"));
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        Ok(Some(all))
    }

    /// Description, fork tips and matching proposals of a saved place; `outcome` is validated when given.
    pub async fn trail_map_place(
        &self,
        place: &ants_proto::Place,
        outcome: Option<&str>,
    ) -> Result<Option<TrailMapPlace>, Error> {
        if !self.http() {
            return Err(Error::invalid("reading a trail map place", "trail map places require HTTP"));
        }
        let place = ants_proto::api::encode_query(&place.to_string());
        let path = match outcome {
            Some(outcome) => format!("trail-map/places/{place}?outcome={}", ants_proto::api::encode_query(outcome)),
            None => format!("trail-map/places/{place}"),
        };
        self.public("reading a trail map place", "GET", &path, None::<&()>, None).await
    }
}
