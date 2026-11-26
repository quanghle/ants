//! The prompts in flight on the threads of the ants a process serves, which sense lists in the brief of each other
//! thread of the ant ([`ants_sense::Prompts`]): held while each prompt runs, with the plan its harness last reported.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ants_proto::{PlanStep, ThreadId, UserId};
use ants_sense::{IN_FLIGHT_CHARS, InFlight, Prompts};

use crate::sync::MutexExt as _;

/// The prompts in flight of each ant, by the number each took as it started; clones share them.
#[derive(Clone, Default)]
pub(crate) struct Running(Arc<Mutex<Served>>);

#[derive(Default)]
struct Served {
    next: u64,
    ants: BTreeMap<UserId, BTreeMap<u64, InFlight>>,
}

impl Prompts for Running {
    fn in_flight(&self, ant: &UserId) -> Vec<InFlight> {
        self.0.locked().ants.get(ant).map_or_default(|prompts| prompts.values().cloned().collect())
    }
}

impl Running {
    /// Hold a prompt of `ant` on `thread` in flight from now until the guard drops, handling a message from `from`
    /// whose text is `text`, of which it keeps the start.
    pub(crate) fn start(&self, ant: &UserId, thread: &ThreadId, from: &UserId, text: &str) -> Prompting {
        let text = text.chars().take(IN_FLIGHT_CHARS + 1).collect();
        let prompt = InFlight {
            thread: thread.clone(),
            from: from.clone(),
            text,
            started: chrono::Utc::now(),
            plan: Vec::new(),
        };
        let mut served = self.0.locked();
        let id = served.next;
        served.next += 1;
        served.ants.entry(ant.clone()).or_default().insert(id, prompt);
        Prompting { running: self.clone(), ant: ant.clone(), id }
    }
}

/// A prompt held in flight until dropped ([`Running::start`]).
pub(crate) struct Prompting {
    running: Running,
    ant: UserId,
    id: u64,
}

impl Prompting {
    /// The harness reported `plan` for the prompt.
    pub(crate) fn planned(&self, plan: &[PlanStep]) {
        if let Some(prompt) =
            self.running.0.locked().ants.get_mut(&self.ant).and_then(|prompts| prompts.get_mut(&self.id))
        {
            prompt.plan = plan.to_vec();
        }
    }
}

impl Drop for Prompting {
    fn drop(&mut self) {
        let mut served = self.running.0.locked();
        if let Some(prompts) = served.ants.get_mut(&self.ant) {
            prompts.remove(&self.id);
            if prompts.is_empty() {
                served.ants.remove(&self.ant);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prompt_is_in_flight_with_its_plan_until_its_guard_drops() {
        let running = Running::default();
        let (ant, other): (UserId, UserId) = ("dev-a".parse().unwrap(), "dev-b".parse().unwrap());
        let thread: ThreadId = "019a7d2c-0000-7000-8000-000000000001".parse().unwrap();
        let long = "x".repeat(IN_FLIGHT_CHARS * 2);
        let first = running.start(&ant, &thread, &other, &long);
        let second = running.start(&ant, &thread, &other, "Again");
        let plan = [PlanStep { content: "Open the PR".into(), status: "in_progress".into() }];
        first.planned(&plan);
        let shown = running.in_flight(&ant);
        assert_eq!(shown.len(), 2);
        assert_eq!((shown[0].text.chars().count(), shown[0].plan.as_slice()), (IN_FLIGHT_CHARS + 1, &plan[..]));
        assert!(shown[1].plan.is_empty() && running.in_flight(&other).is_empty());
        drop(first);
        assert_eq!(running.in_flight(&ant).iter().map(|p| p.text.as_str()).collect::<Vec<_>>(), ["Again"]);
        drop(second);
        assert!(running.in_flight(&ant).is_empty() && running.0.locked().ants.is_empty());
    }
}
