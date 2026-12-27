//! Shared queue presentation.
pub use ants_proto::Waiting;
use ants_proto::{UserId, WakeCapacityHold};
pub fn state(m: &Waiting) -> String {
    if m.running {
        return "running".to_owned();
    }
    if let Some(hold) = m.harness_wait {
        let reason = match hold {
            WakeCapacityHold::PoolAtCapacity => "harness pool at capacity",
            WakeCapacityHold::WatchedBackground => "watched background work holds a harness",
            WakeCapacityHold::SpendCap => "daily spend cap (resets at 00:00 UTC)",
        };
        return format!("waiting for a harness: {reason}");
    }
    if let Some(by) = &m.withdrawn_by {
        return format!(
            "withdrawn by {}",
            match &m.withdrawn_for {
                Some(human) => format!("{human} via {by}"),
                None => by.to_string(),
            }
        );
    }
    let place = if m.ahead == 0 { "next".to_owned() } else { format!("{} ahead", m.ahead) };
    if m.started {
        format!("{place}, awaiting redelivery (started; not withdrawable)")
    } else if let Some(held) = m.held {
        format!("{place}, held for {held}")
    } else if m.retry {
        format!("{place}, awaiting a retry after a failed attempt")
    } else if m.redelivery {
        format!("{place}, awaiting redelivery")
    } else if m.delivered && m.ahead == 0 {
        "waiting for a harness".to_owned()
    } else if m.delivered {
        place
    } else {
        format!("{place}, in the stream")
    }
}
/// Why no daemon answered.
pub fn unanswered(ant: &UserId) -> String {
    format!("no daemon serving {ant} answered within 5s")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ants_proto::{ThreadId, Uuid};

    #[test]
    fn a_withdrawal_names_the_human_whose_assistant_withdrew_it() {
        let mut waiting = Waiting {
            id: Uuid::now_v7(),
            thread_id: ThreadId::generate(),
            from: "ant".parse().unwrap(),
            channel: None,
            sent_at: chrono::Utc::now(),
            seq: 1,
            running: false,
            harness_wait: None,
            ahead: 0,
            delivered: false,
            redelivery: false,
            retry: false,
            held: None,
            started: false,
            withdrawn_by: Some("assistant".parse().unwrap()),
            withdrawn_for: Some("human".parse().unwrap()),
        };
        assert_eq!(state(&waiting), "withdrawn by human via assistant");
        waiting.withdrawn_for = None;
        assert_eq!(state(&waiting), "withdrawn by assistant");
    }
}
