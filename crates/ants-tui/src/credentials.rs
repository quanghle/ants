//! Credentials asked for: the enrollment requests of machines running `ants add --enroll` and the renewal requests of
//! `ants renew`, and device registrations over HTTP. The bus host listens only where the account key is on this
//! machine; the HTTP host lists registrations for the authenticated human and relays signed decisions.

use std::path::PathBuf;

use ants_proto::api::{RegistrationChallenge, RegistrationDecisionKind, RegistrationPending, RegistrationPrivilege};
use ants_proto::{AccountHolder, EnrollRequest, RenewRequest, UserId};
use anyhow::Result;
use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span, Text};

use super::input::Input;
use super::listed::{Listed, Shown};
use super::model::{Action, Data, Key, Model, To};
use super::style;

use crate::text::ago;

/// Where the bus's account key is, which alone hears and answers the requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Holder {
    /// In this auth directory, on this machine.
    Here(PathBuf),
    /// Not on this machine: not in this auth directory, or no auth directory, for this reason.
    Elsewhere(String),
    /// The HTTP service lists registrations for the authenticated member.
    Remote,
}

/// A request heard.
#[derive(Debug, Clone, PartialEq)]
pub enum Asked {
    /// An ant's machine asks for its first credentials (`ants add --enroll`).
    Enroll(EnrollRequest),
    /// A holder of credentials asks for them renewed, for a new key (`ants renew`).
    Renew(RenewRequest),
    /// A device registration, and when it was first seen here (the public listing has no timestamp).
    Device(RegistrationPending, DateTime<Utc>),
}

/// What a request is, as the selection keeps it: whether it is a renewal, the name and the asking key.
pub type Id = (bool, String, String);

impl Asked {
    pub fn id(&self) -> Id {
        match self {
            Self::Enroll(r) => (false, r.ant.to_string(), r.public_key.clone()),
            Self::Renew(r) => (true, r.name.clone(), r.public_key.clone()),
            Self::Device(r, _) => (false, r.name.to_string(), r.id.clone()),
        }
    }

    /// The ant or other name the credentials are for.
    pub fn name(&self) -> String {
        self.id().1
    }

    pub fn sent_at(&self) -> DateTime<Utc> {
        match self {
            Self::Enroll(r) => r.sent_at,
            Self::Renew(r) => r.sent_at,
            Self::Device(_, seen) => *seen,
        }
    }

    /// What is asked, from where, in a line.
    pub fn describe(&self) -> String {
        match self {
            Self::Enroll(r) => {
                let leaf = r.leaf.as_ref().map_or_default(|l| format!(" through the leaf node of {}", l.machine));
                let host_creds =
                    r.host_creds.as_ref().map_or_default(|h| format!(", with the host credentials of {}", h.machine));
                format!("{} asks to enroll from host {}{leaf}, key {}{host_creds}", r.ant, r.host, short(&r.public_key))
            }
            Self::Renew(r) => format!(
                "{} asks for its credentials renewed from host {}, new key {}",
                r.name,
                r.host,
                short(&r.public_key)
            ),
            Self::Device(r, _) => format!(
                "{} asks for {} on colony {}, key {} · fingerprint {}{}",
                r.name,
                match r.privilege {
                    RegistrationPrivilege::Device => "device",
                    RegistrationPrivilege::Web => "web",
                    RegistrationPrivilege::Admin => "admin",
                },
                r.colony,
                short(&r.public_key),
                r.fingerprint.as_deref().unwrap_or("unknown"),
                r.label.as_ref().map_or_else(String::new, |label| format!(" · {label}"))
            ),
        }
    }

    /// The order the key `a` (approve or renew) or `r` (reject, enrollments only) gives on the request.
    fn order(&self, reject: bool) -> Option<Order> {
        match (self, reject) {
            (Self::Enroll(r), false) => Some(Order::Approve(r.ant.clone(), r.public_key.clone())),
            (Self::Enroll(r), true) => Some(Order::Reject(r.ant.clone(), r.public_key.clone())),
            (Self::Renew(r), false) => Some(Order::Renew(r.name.clone(), r.public_key.clone())),
            (Self::Renew(_), true) => None,
            (Self::Device(r, _), false) => {
                let grant = match r.privilege {
                    RegistrationPrivilege::Device => ants_proto::api::NonAdminGrant::Device,
                    RegistrationPrivilege::Web => ants_proto::api::NonAdminGrant::Web,
                    RegistrationPrivilege::Admin => {
                        return Some(Order::Device(
                            r.id.clone(),
                            RegistrationDecisionKind::RequestAdmin { grant: ants_proto::api::AdminGrant::Admin },
                        ));
                    }
                };
                Some(Order::Device(r.id.clone(), RegistrationDecisionKind::Approve { grant }))
            }
            (Self::Device(r, _), true) => Some(Order::Device(
                r.id.clone(),
                RegistrationDecisionKind::Refuse { reason: "refused in ants chat".into() },
            )),
        }
    }
}

/// The start of a public key, enough to tell machines apart.
fn short(key: &str) -> String {
    key.chars().take(12).chain("…".chars()).collect()
}

/// An answer to a request, as `ants enroll approve`, `reject` and `renew` give it: the name and the asking key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Order {
    Approve(UserId, String),
    Reject(UserId, String),
    Renew(String, String),
    /// A signed decision relayed unchanged for a registration.
    Device(String, RegistrationDecisionKind),
    /// Confirm an admin grant with a distinct device's credentials file, after a challenge.
    Fresh(String, String, PathBuf),
}

impl Order {
    /// The order, as the key `y` confirms it.
    pub fn describe(&self) -> String {
        match self {
            Self::Approve(ant, key) => format!("approve {ant} for key {}", short(key)),
            Self::Reject(ant, key) => format!("reject {ant} for key {}", short(key)),
            Self::Renew(name, key) => format!("renew the credentials of {name} for key {}", short(key)),
            Self::Device(id, RegistrationDecisionKind::Approve { .. }) => format!("approve registration {id}"),
            Self::Device(id, RegistrationDecisionKind::Refuse { .. }) => format!("refuse registration {id}"),
            Self::Device(id, RegistrationDecisionKind::RequestAdmin { .. }) => {
                format!("request admin approval for {id}")
            }
            Self::Device(id, RegistrationDecisionKind::ConfirmAdmin { .. }) => format!("confirm admin for {id}"),
            Self::Fresh(id, _, path) => format!("confirm admin for {id} with {}", path.display()),
        }
    }
}

/// The requests heard, and how the latest gathering and order went.
#[derive(Debug, Default)]
pub struct Heard {
    /// Where the account key is; unknown until the UI looked.
    pub holder: Option<Holder>,
    pub asked: Vec<Asked>,
    /// When the requests were last gathered, or why that failed.
    pub read: Option<Result<DateTime<Utc>, String>>,
    /// The order being carried out.
    pub busy: Option<Order>,
    /// Where `ants signer` recorded the account key to be, read when it is not on this machine.
    pub recorded: Option<AccountHolder>,
    pub challenge: Option<RegistrationChallenge>,
    /// The registration whose decision was last confirmed, if it returned a challenge.
    pub challenged: Option<String>,
}

impl Heard {
    /// The requests for `name`.
    pub fn of<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Asked> {
        self.asked.iter().filter(move |a| a.name() == name)
    }

    /// The requests heard, as home's line counts them; else, with the account key on another machine, which one;
    /// None when neither is known.
    pub fn line(&self) -> Option<Line<'static>> {
        if self.asked.is_empty() {
            let elsewhere = matches!(self.holder, Some(Holder::Elsewhere(_)));
            let recorded = self.recorded.as_ref().filter(|_| elsewhere)?;
            let text = format!(
                "requests for credentials are answered on machine {}, where the bus's account key is",
                recorded.machine
            );
            return Some(Line::styled(text, style::dim()));
        }
        let names: Vec<String> = self
            .asked
            .iter()
            .map(|a| match a {
                Asked::Enroll(r) => format!("{} (enroll)", r.ant),
                Asked::Renew(r) => format!("{} (renewal)", r.name),
                Asked::Device(r, _) => format!("{} (registration)", r.name),
            })
            .collect();
        let text = format!("{} asking for credentials: {} · c lists them", self.asked.len(), names.join(", "));
        Some(Line::styled(text, Style::new().fg(style::PENDING)))
    }

    pub fn take(&mut self, event: Event, now: DateTime<Utc>) -> Option<Result<String, String>> {
        match event {
            Event::Holder(holder) => {
                self.holder = Some(holder);
                None
            }
            Event::Heard(Ok(asked)) => {
                self.asked = asked;
                self.read = Some(Ok(now));
                None
            }
            Event::Heard(Err(e)) => {
                self.read = Some(Err(e));
                None
            }
            Event::Registered(recorded) => {
                self.recorded = recorded;
                None
            }
            Event::Challenge(challenge) => {
                self.busy = None;
                self.challenged = Some(challenge.id.clone());
                self.challenge = Some(challenge);
                None
            }
            Event::Done(order, done) => {
                if self.busy.as_ref() == Some(&order) {
                    self.busy = None;
                }
                if done.is_ok() {
                    let answered = match &order {
                        Order::Approve(ant, key) | Order::Reject(ant, key) => (false, ant.to_string(), key.clone()),
                        Order::Renew(name, key) => (true, name.clone(), key.clone()),
                        Order::Device(id, _) | Order::Fresh(id, _, _) => {
                            if matches!(&order, Order::Device(_, RegistrationDecisionKind::RequestAdmin { .. })) {
                                return Some(done);
                            }
                            self.asked.retain(|a| !matches!(a, Asked::Device(r, _) if r.id == *id));
                            if self.challenged.as_ref() == Some(id) {
                                self.challenge = None;
                                self.challenged = None;
                            }
                            return Some(done);
                        }
                    };
                    self.asked.retain(|a| a.id() != answered);
                }
                Some(done)
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct Page {
    /// The requests, and the order the next `y` gives.
    list: Listed<Id, Order>,
    fresh: Option<Input>,
}

impl Page {
    pub const ARMED_KEYS: &str = "y confirms the order above · any other key leaves the request waiting";

    /// Drop the confirmation asked for, if any: whether there was one.
    pub fn disarm(&mut self) -> bool {
        if self.fresh.take().is_some() { true } else { self.list.disarm() }
    }

    /// The keys of the order `a` or `r` asked to confirm, while it waits.
    pub fn prompt(&self) -> Option<&'static str> {
        if self.fresh.is_some() {
            Some("Enter confirms with this distinct credentials file · Esc cancels")
        } else {
            self.list.armed().map(|_| Self::ARMED_KEYS)
        }
    }

    fn ids(asked: &[Asked]) -> Vec<Id> {
        asked.iter().map(Asked::id).collect()
    }

    pub fn key(&mut self, key: Key, data: &Data, now: DateTime<Utc>) -> Option<To> {
        let heard = &data.credentials;
        if let Some(fresh) = &mut self.fresh {
            match key {
                Key::Esc => self.fresh = None,
                Key::Enter => {
                    let path = PathBuf::from(fresh.text());
                    self.fresh = None;
                    if let Some(challenge) = &heard.challenge
                        && !path.as_os_str().is_empty()
                    {
                        return Some(To::Do(Action::Credentials(Order::Fresh(
                            challenge.id.clone(),
                            challenge.challenge.clone(),
                            path,
                        ))));
                    }
                }
                key => _ = fresh.key(key),
            }
            return None;
        }
        if key == Key::Char('f')
            && let Some(challenge) = &heard.challenge
        {
            if challenge.expires_at > now
                && heard.asked.iter().any(|asked| matches!(asked, Asked::Device(r, _) if r.id == challenge.id))
            {
                self.fresh = Some(Input::default());
            }
            return None;
        }
        let asked = |at: usize, reject| heard.asked.get(at).and_then(|a| a.order(reject));
        let order = self.list.key(key, &Self::ids(&heard.asked), heard.busy.is_some(), asked)?;
        Some(To::Do(Action::Credentials(order)))
    }

    pub fn typed(&mut self, key: Key, data: &Data) -> Option<Option<To>> {
        self.fresh.as_ref()?;
        Some(self.key(key, data, Utc::now()))
    }

    pub fn paste(&mut self, line: &str) -> bool {
        let Some(fresh) = &mut self.fresh else { return false };
        fresh.insert_str(line);
        true
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, model: &Model, now: DateTime<Utc>, focused: bool) {
        let data = &model.data;
        let heard = &data.credentials;
        let mut about = Vec::new();
        match &heard.holder {
            None => about.push(Line::styled("looking for the bus's account key…", style::dim())),
            Some(Holder::Remote) => {
                about.push(Line::raw("The service lists device registrations; signed decisions are relayed to the signer. An admin grant needs fresh authentication from a distinct device."));
                if let Some(challenge) = &heard.challenge {
                    about.push(Line::styled(
                        format!(
                            "admin challenge for {}: f enters a distinct credentials file; expires {}",
                            challenge.id, challenge.expires_at
                        ),
                        style::dim(),
                    ));
                }
            }
            Some(Holder::Elsewhere(why)) => {
                let there = match &heard.recorded {
                    Some(recorded) => {
                        let host = if recorded.hostname.is_empty() {
                            String::new()
                        } else {
                            format!(" (host {})", recorded.hostname)
                        };
                        let ago = crate::text::short(crate::text::since(recorded.updated_at, now));
                        format!("machine {}{host}, as `ants-server signer` there recorded {ago} ago", recorded.machine)
                    }
                    None => "the machine holding it, where `ants-server auth init` ran (`ants-server signer` running there records \
                             its name)"
                        .to_owned(),
                };
                about.push(Line::raw(format!(
                    "The bus's account key is not on this machine ({why}), and only it hears and answers the \
                     requests: approve them on {there}, with `ants-server enroll list` and `ants-server enroll approve ANT`, or \
                     `ants-server enroll renewals` and `ants-server enroll renew NAME`, or `ants-server enroll renew --auto` running there."
                )));
            }
            Some(Holder::Here(dir)) => {
                let read = match &heard.read {
                    None => format!("listening for requests with the account key in {}…", dir.display()),
                    Some(Ok(at)) => {
                        format!("heard with the account key in {}, listening {}s, {}", dir.display(), 15, ago(*at, now))
                    }
                    Some(Err(e)) => format!("listening for requests: {e}"),
                };
                about.push(Line::styled(read, style::dim()));
            }
        }
        let rows: Vec<Text> = heard
            .asked
            .iter()
            .map(|a| {
                let (label, color) = match a {
                    Asked::Enroll(_) => ("enroll", Color::Green),
                    Asked::Renew(_) => ("renew", Color::Blue),
                    Asked::Device(_, _) => ("device", Color::Cyan),
                };
                let keys = match a {
                    Asked::Enroll(_) => "a approve · r reject",
                    Asked::Renew(_) => "a renew",
                    Asked::Device(r, _) if r.privilege == RegistrationPrivilege::Admin => {
                        "a request admin · r reject · f fresh credentials after challenge"
                    }
                    Asked::Device(_, _) => "a approve · r reject",
                };
                Text::from(vec![
                    Line::from(vec![
                        Span::styled(format!("{label:<8}"), Style::new().fg(color)),
                        Span::raw(a.describe()),
                        Span::styled(format!("  {}", ago(a.sent_at(), now)), style::dim()),
                    ]),
                    Line::styled(format!("        {keys}"), style::dim()),
                ])
            })
            .collect();
        let shown = Shown {
            title: format!(" Credentials asked for ({}) ", heard.asked.len()),
            about,
            busy: heard.busy.as_ref(),
            describe: Order::describe,
            empty: matches!(heard.holder, Some(Holder::Here(_) | Holder::Remote)).then_some("no requests heard"),
            rows,
            keys: &Self::ids(&heard.asked),
            viewport: super::mouse::Viewport::Credentials,
        };
        self.list.draw(frame, area, &model.ui.mouse, shown, focused, |frame, area, mouse, id, rows, at, focused| {
            super::mouse::list(frame, area, mouse, id, rows, at, focused);
        });
        if let Some(fresh) = &self.fresh {
            let text = fresh.caret(usize::from(area.width.saturating_sub(2)));
            frame.render_widget(
                ratatui::widgets::Paragraph::new(text).block(style::block(" distinct credentials file ".into(), true)),
                area,
            );
        }
    }
}

/// What a gathering or an order brought.
pub enum Event {
    Heard(Result<Vec<Asked>, String>),
    Holder(Holder),
    /// Where `ants signer` recorded the account key to be, read where it is not on this machine.
    Registered(Option<AccountHolder>),
    Challenge(RegistrationChallenge),
    /// What carrying the order out did, or why it failed.
    Done(Order, Result<String, String>),
}

/// The connection with credentials the account key signs, short-lived, and when it was made.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Focus;
    use crate::nav;
    use crate::test_support::live::{at, user};
    use crate::test_support::{model, screen};

    fn enrolling(ant: &str, key: &str) -> Asked {
        Asked::Enroll(EnrollRequest {
            ant: user(ant),
            public_key: key.to_owned(),
            host: "m2".to_owned(),
            sent_at: at(1),
            enrollment: String::new(),
            signature: String::new(),
            leaf: None,
            order: None,
            host_creds: None,
        })
    }

    fn renewing(name: &str, key: &str) -> Asked {
        Asked::Renew(RenewRequest { sent_at: at(2), ..RenewRequest::new(name, key, "laptop") })
    }

    #[test]
    fn requests_heard_show_on_home_and_the_ant_and_y_confirms_the_answer() {
        let mut m = model();
        m.data.live.colony(vec![crate::test_support::colony::entry("dev-a", 60, 2, at(2))], at(2));
        m.data.credentials.holder = Some(Holder::Here(PathBuf::from("/team")));
        let heard = vec![enrolling("dev-c", "UCKEYOFDEVC00"), renewing("dev-a", "UAKEYOFDEVA00")];
        assert_eq!(m.data.credentials.take(Event::Heard(Ok(heard)), at(3)), None);
        let shown = screen(&m, 140, 30, at(3));
        assert!(shown.contains("2 asking for credentials: dev-c (enroll), dev-a (renewal) · c lists them"), "{shown}");

        m.select(nav::Item::Ant(user("dev-a")));
        let shown = screen(&m, 140, 30, at(3));
        assert!(shown.contains("dev-a asks for its credentials renewed from host laptop"), "{shown}");

        m.select(nav::Item::Home);
        m.focus = Focus::View;
        m.key(Key::Char('c'), at(3));
        assert_eq!(m.page().name(), "credentials");
        let shown = screen(&m, 140, 30, at(3));
        assert!(shown.contains("enroll  dev-c asks to enroll from host m2, key UCKEYOFDEVC0…"), "{shown}");
        assert!(shown.contains("a approve · r reject") && shown.contains("a renew"), "{shown}");
        assert!(shown.contains("a approve · r reject · Esc back · ↑↓ select"), "{shown}");

        assert_eq!(m.key(Key::Char('y'), at(3)), None, "y alone confirms nothing");
        m.key(Key::Char('a'), at(3));
        let shown = screen(&m, 140, 30, at(3));
        assert!(
            shown.contains("y to approve dev-c for key UCKEYOFDEVC0…") && shown.contains(Page::ARMED_KEYS),
            "{shown}"
        );
        m.key(Key::Char('n'), at(3));
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "any other key disarms");
        m.key(Key::Char('r'), at(3));
        let reject = Order::Reject(user("dev-c"), "UCKEYOFDEVC00".to_owned());
        assert_eq!(m.key(Key::Char('y'), at(3)), Some(Action::Credentials(reject.clone())));
        assert!(screen(&m, 140, 30, at(3)).contains("reject dev-c for key UCKEYOFDEVC0……"), "the order runs");
        m.key(Key::Char('a'), at(3));
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "one order at a time");

        m.credentials_event(Event::Done(reject, Ok("dev-c rejected".to_owned())), at(4));
        assert!(screen(&m, 140, 30, at(4)).contains("dev-c rejected"), "the outcome is a notice");
        assert_eq!(m.data.credentials.asked, [renewing("dev-a", "UAKEYOFDEVA00")], "the request answered goes");
        assert!(m.data.credentials.busy.is_none());
        m.key(Key::Char('r'), at(4));
        assert_eq!(m.key(Key::Char('y'), at(4)), None, "a renewal is not rejected");
        m.key(Key::Char('a'), at(4));
        let renew = Order::Renew("dev-a".to_owned(), "UAKEYOFDEVA00".to_owned());
        assert_eq!(m.key(Key::Char('y'), at(4)), Some(Action::Credentials(renew.clone())));
        m.credentials_event(Event::Done(renew, Err("renew: refused".to_owned())), at(5));
        assert_eq!(m.data.credentials.asked.len(), 1, "a failed order leaves the request");
    }

    #[test]
    fn without_the_account_key_the_page_tells_where_requests_are_answered() {
        let mut m = model();
        m.data.credentials.holder = Some(Holder::Elsewhere("not in /home/a/.config/ants/auth".to_owned()));
        m.focus = Focus::View;
        m.key(Key::Char('c'), at(1));
        let shown = screen(&m, 140, 30, at(1));
        assert!(
            shown.contains("The bus's account key is not on this machine (not in /home/a/.config/ants/auth)"),
            "{shown}"
        );
        assert!(
            shown.contains("`ants-server enroll approve ANT`") && shown.contains("where `ants-server auth init` ran"),
            "{shown}"
        );
        assert_eq!(m.key(Key::Char('a'), at(1)), None);
        assert!(!screen(&m, 140, 30, at(1)).contains("y to"), "nothing to answer");
        assert_eq!(m.data.credentials.line(), None, "home says nothing of an unknown machine");

        let recorded = AccountHolder {
            machine: "keybox".parse().unwrap(),
            hostname: "keybox.lan".to_owned(),
            version: String::new(),
            updated_at: at(1),
        };
        m.credentials_event(Event::Registered(Some(recorded)), at(1));
        let shown = screen(&m, 140, 30, at(1) + chrono::Duration::minutes(3));
        assert!(
            shown.contains(
                "approve them on machine keybox (host keybox.lan), as `ants-server signer` there recorded 3m ago"
            ),
            "{shown}"
        );
        assert!(!shown.contains("auth init"), "{shown}");
        m.key(Key::Esc, at(1));
        let shown = screen(&m, 140, 30, at(1));
        assert!(
            shown.contains("requests for credentials are answered on machine keybox, where the bus's account key is"),
            "{shown}"
        );
    }

    #[test]
    fn remote_registrations_approve_refuse_and_request_a_distinct_admin_device() {
        let mut m = model();
        m.data.credentials.holder = Some(Holder::Remote);
        let registration = |privilege| RegistrationPending {
            id: "registration".into(),
            colony: "colony".into(),
            name: user("alice"),
            public_key: "UPUBLICKEY000".into(),
            fingerprint: Some("012345".into()),
            xkey: None,
            privilege,
            label: Some("laptop".into()),
            github: None,
        };
        m.data
            .credentials
            .take(Event::Heard(Ok(vec![Asked::Device(registration(RegistrationPrivilege::Admin), at(1))])), at(1));
        m.focus = Focus::View;
        m.key(Key::Char('c'), at(1));
        assert!(screen(&m, 140, 30, at(1)).contains("fingerprint 012345 · laptop"));
        m.key(Key::Char('a'), at(1));
        assert_eq!(
            m.key(Key::Char('y'), at(1)),
            Some(Action::Credentials(Order::Device(
                "registration".into(),
                RegistrationDecisionKind::RequestAdmin { grant: ants_proto::api::AdminGrant::Admin }
            )))
        );
        let challenge = RegistrationChallenge {
            colony: "colony".into(),
            human: user("alice"),
            device: "device".into(),
            id: "registration".into(),
            name: user("alice"),
            public_key: "UPUBLICKEY000".into(),
            xkey: None,
            grant: ants_proto::api::AdminGrant::Admin,
            challenge: "challenge".into(),
            expires_at: at(2),
        };
        m.credentials_event(Event::Challenge(challenge), at(1));
        m.key(Key::Char('f'), at(1));
        m.key(Key::Char('/'), at(1));
        assert_eq!(
            m.key(Key::Enter, at(1)),
            Some(Action::Credentials(Order::Fresh("registration".into(), "challenge".into(), PathBuf::from("/"))))
        );
        m.credentials_event(
            Event::Done(
                Order::Fresh("registration".into(), "challenge".into(), PathBuf::from("/")),
                Err("failed".into()),
            ),
            at(1),
        );
        m.key(Key::Char('r'), at(1));
        assert_eq!(
            m.key(Key::Char('y'), at(1)),
            Some(Action::Credentials(Order::Device(
                "registration".into(),
                RegistrationDecisionKind::Refuse { reason: "refused in ants chat".into() }
            )))
        );
    }
}
