//! What the human's assistant did for it that waits for its consent: the admin orders machines' daemons hold, gathered
//! every while as `ants assistant confirm` lists them, and the decisions on tool requests their ants hold, as following
//! the tool requests tells them (`crate::tools::follow`). Counted on home, and listed on the page `o` opens there,
//! where `a` confirms the selected one and `r` denies it once `y` gives the answer, as `ants assistant confirm ACT`
//! (with `--deny`) does.

use ants_client::text::spelling;
use ants_proto::{Act, ActAnswer, AdminOrder, ApprovalRequest, ORDER_HOLD, UserId, Uuid};
use chrono::{DateTime, Utc};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span, Text};

use super::listed::{Listed, Shown};
use super::model::{Action, Data, Key, Model, To};
use super::style;
use crate::text::ago;
use crate::tools::{self, HeldAct};

/// A decision the human's assistant made for it on a tool request, which the request's ant holds until the human
/// consents or the request expires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub request: ApprovalRequest,
    pub act: HeldAct,
}

/// What waits for the human's consent.
#[derive(Debug, Clone, PartialEq)]
pub enum Item {
    Order(Box<AdminOrder>),
    Decision(Box<Decision>),
}

// An order's values are JSON, whose equality is total.
impl Eq for Item {}

impl Item {
    pub fn id(&self) -> Uuid {
        match self {
            Self::Order(order) => order.id,
            Self::Decision(decision) => decision.request.id,
        }
    }

    /// The assistant that sent it.
    pub fn assistant(&self) -> &UserId {
        match self {
            Self::Order(order) => &order.admin,
            Self::Decision(decision) => &decision.act.assistant,
        }
    }

    fn sent_at(&self) -> DateTime<Utc> {
        match self {
            Self::Order(order) => order.sent_at,
            Self::Decision(decision) => decision.act.sent_at,
        }
    }

    pub fn expires_at(&self) -> DateTime<Utc> {
        match self {
            Self::Order(order) => order.sent_at + ORDER_HOLD,
            Self::Decision(decision) => decision.request.expires_at,
        }
    }

    /// Whether `other` is the same: the same order, or the same decision on the same request.
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Order(a), Self::Order(b)) => a.id == b.id,
            (Self::Decision(a), Self::Decision(b)) => a == b,
            _ => false,
        }
    }

    /// As the command line names it: `MACHINE/ANT/ID` for an order, `ANT/ID` for a decision.
    pub fn qualified(&self) -> String {
        match self {
            Self::Order(o) => Act::Order { machine: o.machine.clone(), ant: o.ant.clone(), id: o.id }.qualified(),
            Self::Decision(decision) => tools::qualified(&decision.request),
        }
    }

    pub fn act(&self) -> Act {
        match self {
            Self::Order(order) => Act::Order { machine: order.machine.clone(), ant: order.ant.clone(), id: order.id },
            Self::Decision(decision) => decision.act.act(&decision.request),
        }
    }

    /// What it is, in a few words: `pause of dev-a on m1`, `allow-once on dev-a's execute`.
    fn what(&self) -> String {
        match self {
            Self::Order(o) => format!("{} of {} on {}", o.op.describe(), o.ant, o.machine),
            Self::Decision(d) => {
                format!("{} on {}'s {}", spelling(d.act.verdict), d.request.ant, d.request.tool.kind)
            }
        }
    }

    /// Whom it is from, and what it is: `pa's order m1/dev-a/<id> (pause)`, `pa's allow-once on request dev-a/<id>
    /// (execute: git push)`.
    fn describe(&self) -> String {
        match self {
            Self::Order(order) => format!("{}'s order {} ({})", order.admin, self.qualified(), order.op.describe()),
            Self::Decision(d) => format!(
                "{}'s {} on request {} ({}: {})",
                d.act.assistant,
                spelling(d.act.verdict),
                self.qualified(),
                d.request.tool.kind,
                d.request.tool.title.lines().next().unwrap_or_default()
            ),
        }
    }
}

/// What waits for the human's consent, oldest first: the orders held for it, and the decisions its assistant made on
/// the pending tool requests.
pub fn items(data: &Data) -> Vec<Item> {
    let me = data.me();
    let mut items: Vec<Item> = data.held.orders.iter().map(|order| Item::Order(Box::new(order.clone()))).collect();
    items.extend(data.held.decisions.iter().filter_map(|decision| {
        let Act::Decision { verdict, .. } = decision.act else { return None };
        Some(Item::Decision(Box::new(Decision {
            request: decision.request.clone(),
            act: HeldAct {
                human: me.clone(),
                assistant: decision.assistant.clone(),
                verdict,
                sent_at: decision.sent_at,
            },
        })))
    }));
    for request in &data.live.approvals {
        let acts = data.live.held.get(&(request.ant.clone(), request.id)).into_iter().flatten();
        let more = acts
            .filter(|act| {
                act.human == *me
                    && !items
                        .iter()
                        .any(|item| matches!(item, Item::Decision(d) if d.request.id == request.id && &d.act == *act))
            })
            .map(|act| Item::Decision(Box::new(Decision { request: request.clone(), act: act.clone() })))
            .collect::<Vec<_>>();
        items.extend(more);
    }
    items.sort_by_key(Item::sent_at);
    items
}

/// What assistants decided on `request`: live updates plus the service's snapshot for the human.
pub fn acts(data: &Data, request: &ApprovalRequest) -> Vec<HeldAct> {
    let mut acts = data.live.held.get(&(request.ant.clone(), request.id)).cloned().unwrap_or_default();
    for decision in &data.held.decisions {
        if decision.request.ant == request.ant
            && decision.request.id == request.id
            && let Act::Decision { verdict, .. } = decision.act
        {
            let act = HeldAct {
                human: data.me().clone(),
                assistant: decision.assistant.clone(),
                verdict,
                sent_at: decision.sent_at,
            };
            if !acts.contains(&act) {
                acts.push(act);
            }
        }
    }
    acts
}

/// What waits for an answer, as home's line counts it; None when nothing does.
pub fn line(data: &Data) -> Option<Line<'static>> {
    let waiting: Vec<Item> = items(data).into_iter().filter(|item| data.held.answer(item).is_none()).collect();
    let first = waiting.first()?;
    let orders = waiting.iter().filter(|item| matches!(item, Item::Order(_))).count();
    let noun = match (orders, waiting.len() - orders) {
        (1, 0) => "order",
        (_, 0) => "orders",
        (0, 1) => "decision",
        (0, _) => "decisions",
        _ => "orders and decisions",
    };
    let what: Vec<String> = waiting.iter().map(Item::what).collect();
    let text = format!(
        "{} {noun} of {} wait{} for confirmation: {} · o lists them",
        waiting.len(),
        first.assistant(),
        if waiting.len() == 1 { "s" } else { "" },
        what.join(", ")
    );
    Some(Line::styled(text, Style::new().fg(style::PENDING)))
}

/// An answer to what waits for the human's consent, as the key `y` gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    pub held: Item,
    pub answer: ActAnswer,
}

impl Answer {
    /// The answer, as the key `y` gives it: `confirm pa's order m1/dev-a/<id> (pause)`.
    pub fn describe(&self) -> String {
        let verb = match self.answer {
            ActAnswer::Confirm => "confirm",
            ActAnswer::Deny => "deny",
        };
        format!("{verb} {}", self.held.describe())
    }
}

/// The time left until `expires`, in days and hours past a day.
fn left(expires: DateTime<Utc>, now: DateTime<Utc>) -> String {
    let delta = expires - now;
    match delta.num_days() {
        0 => crate::text::left(expires, now),
        days => format!("{days}d{:02}h", delta.num_hours() % 24),
    }
}

/// The orders held for the human, how the latest gathering went, and the answers to them and to the decisions held.
#[derive(Debug, Default)]
pub struct Held {
    /// Oldest first.
    pub orders: Vec<AdminOrder>,
    /// The service's latest snapshot of held decisions, separate from live approval updates.
    decisions: Vec<ants_proto::api::AssistantDecision>,
    /// When the orders were last gathered, or why that failed.
    pub read: Option<Result<DateTime<Utc>, String>>,
    /// The answer being recorded.
    pub busy: Option<Answer>,
    /// The answers recorded: the daemon holding an order, or the ant holding a decision, decides it soon after, and
    /// drops it.
    answered: Vec<Answer>,
}

impl Held {
    /// The answer recorded to `item`, if any.
    fn answer(&self, item: &Item) -> Option<ActAnswer> {
        self.answered.iter().find(|a| a.held.same(item)).map(|a| a.answer)
    }

    /// Forget the answers to decisions no longer waiting among `items`, decided or expired since.
    pub fn settled(&mut self, items: &[Item]) {
        self.answered.retain(|a| matches!(a.held, Item::Order(_)) || items.iter().any(|item| a.held.same(item)));
    }

    pub fn take(&mut self, event: Event, now: DateTime<Utc>) -> Option<Result<String, String>> {
        match event {
            Event::Gathered(Ok(held)) => {
                self.decisions = held.decisions;
                self.take(Event::Read(Ok(held.orders)), now)
            }
            Event::Gathered(Err(error)) => self.take(Event::Read(Err(error)), now),
            Event::Read(Ok(orders)) => {
                self.answered.retain(|a| match &a.held {
                    Item::Order(order) => orders.iter().any(|o| o.id == order.id),
                    Item::Decision(_) => true,
                });
                self.orders = orders;
                self.read = Some(Ok(now));
                None
            }
            Event::Read(Err(e)) => {
                self.read = Some(Err(e));
                None
            }
            Event::Done(answer, done) => {
                if self.busy.as_ref() == Some(&*answer) {
                    self.busy = None;
                }
                if done.is_ok() {
                    self.answered.push(*answer);
                }
                Some(done)
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct Page {
    /// What is held, and the answer the next `y` gives.
    list: Listed<Uuid, Answer>,
}

impl Page {
    pub const ARMED_KEYS: &str = "y gives the answer above · any other key leaves it held";

    /// Drop the confirmation asked for, if any: whether there was one.
    pub fn disarm(&mut self) -> bool {
        self.list.disarm()
    }

    /// The keys of the answer `a` or `r` asked to confirm, while it waits.
    pub fn prompt(&self) -> Option<&'static str> {
        self.list.armed().map(|_| Self::ARMED_KEYS)
    }

    fn ids(items: &[Item]) -> Vec<Uuid> {
        items.iter().map(Item::id).collect()
    }

    pub fn key(&mut self, key: Key, data: &Data, _: DateTime<Utc>) -> Option<To> {
        let held = &data.held;
        let items = items(data);
        let asked = |at: usize, deny| {
            let answer = if deny { ActAnswer::Deny } else { ActAnswer::Confirm };
            items.get(at).filter(|item| held.answer(item).is_none()).map(|item| Answer { held: item.clone(), answer })
        };
        let answer = self.list.key(key, &Self::ids(&items), held.busy.is_some(), asked)?;
        Some(To::Do(Action::Answer(answer)))
    }

    pub fn draw(&self, frame: &mut Frame, area: Rect, model: &Model, now: DateTime<Utc>, focused: bool) {
        let data = &model.data;
        let held = &data.held;
        let items = items(data);
        let read = match &held.read {
            None => "gathering the orders held for confirmation…".to_owned(),
            Some(Ok(at)) => format!(
                "orders of the assistant held by the machines' daemons until confirmed, for {} days at most, \
                 gathered {}; its decisions on tool requests, held by their ants until the requests expire",
                ORDER_HOLD.num_days(),
                ago(*at, now)
            ),
            Some(Err(e)) => format!("gathering the held orders: {e}"),
        };
        let about = vec![Line::styled(read, style::dim())];
        let rows: Vec<Text> = items
            .iter()
            .map(|item| {
                let order = matches!(item, Item::Order(_));
                let status = match held.answer(item) {
                    Some(ActAnswer::Confirm) => {
                        let then = if order { "to be carried out" } else { "to take effect" };
                        Span::styled(format!("confirmed, {then}"), Style::new().fg(style::CONNECTED))
                    }
                    Some(ActAnswer::Deny) => {
                        let then = if order { "to be refused" } else { "to be dropped" };
                        Span::styled(format!("denied, {then}"), Style::new().fg(style::ERROR))
                    }
                    None => Span::styled("a confirm · r deny", style::dim()),
                };
                let (kind, what) = match item {
                    Item::Order(o) => {
                        (o.op.kind(), format!("{} ordered {} of {} on {}", o.admin, o.op.describe(), o.ant, o.machine))
                    }
                    Item::Decision(d) => (
                        "tool",
                        format!(
                            "{} chose {} on {}'s {}: {}",
                            d.act.assistant,
                            spelling(d.act.verdict),
                            d.request.ant,
                            d.request.tool.kind,
                            d.request.tool.title.lines().next().unwrap_or_default()
                        ),
                    ),
                };
                let when = format!("  {} · expires in {}", ago(item.sent_at(), now), left(item.expires_at(), now));
                Text::from(vec![
                    Line::from(vec![
                        Span::styled(format!("{kind:<8}"), Style::new().fg(Color::Yellow)),
                        Span::raw(what),
                        Span::styled(when, style::dim()),
                    ]),
                    Line::from(vec![Span::styled(format!("        {} · ", item.qualified()), style::dim()), status]),
                ])
            })
            .collect();
        let shown = Shown {
            title: format!(" Held for confirmation ({}) ", items.len()),
            about,
            busy: held.busy.as_ref(),
            describe: Answer::describe,
            empty: matches!(held.read, Some(Ok(_))).then_some("nothing held"),
            rows,
            keys: &Self::ids(&items),
            viewport: super::mouse::Viewport::Held,
        };
        self.list.draw(frame, area, &model.ui.mouse, shown, focused, |frame, area, mouse, id, rows, at, focused| {
            super::mouse::list(frame, area, mouse, id, rows, at, focused);
        });
    }
}

/// What a gathering or an answer brought.
pub enum Event {
    Read(Result<Vec<AdminOrder>, String>),
    Gathered(Result<ants_proto::api::AssistantHeld, String>),
    /// What recording the answer did, or why it failed.
    Done(Box<Answer>, Result<String, String>),
}

/// The gatherings of the held orders and the answers.
#[cfg(test)]
mod tests {
    use ants_proto::{AdminOp, Verdict};

    use super::*;
    use crate::model::Focus;
    use crate::test_support::live::{at, user};
    use crate::test_support::{model, screen};
    use crate::tools::Update;

    fn order(op: AdminOp, ant: &str, sent: i64) -> AdminOrder {
        let order =
            AdminOrder::new(user("pa"), "m1".parse().unwrap(), user(ant), op, "").on_behalf(Some(user("alice")));
        AdminOrder { sent_at: at(sent), ..order }
    }

    #[test]
    fn held_orders_show_on_home_and_y_gives_the_answer() {
        let mut m = model();
        let (pause, restart) = (order(AdminOp::Pause, "dev-a", 1), order(AdminOp::Restart { now: false }, "dev-b", 2));
        assert_eq!(m.data.held.take(Event::Read(Ok(vec![pause.clone(), restart.clone()])), at(3)), None);
        let shown = screen(&m, 140, 30, at(3));
        assert!(
            shown.contains(
                "2 orders of pa wait for confirmation: pause of dev-a on m1, restart of dev-b on m1 · o lists"
            ),
            "{shown}"
        );

        m.focus = Focus::View;
        m.key(Key::Char('o'), at(3));
        assert_eq!(m.page().name(), "held for confirmation");
        let shown = screen(&m, 140, 30, at(3));
        assert!(shown.contains("pa ordered pause of dev-a on m1") && shown.contains("expires in 6d23h"), "{shown}");
        assert!(shown.contains(&format!("m1/dev-a/{} · a confirm · r deny", pause.id)), "{shown}");
        assert!(shown.contains("a confirm · r deny · Esc back · ↑↓ select"), "{shown}");

        assert_eq!(m.key(Key::Char('y'), at(3)), None, "y alone gives no answer");
        m.key(Key::Char('a'), at(3));
        let shown = screen(&m, 140, 30, at(3));
        let confirm = Answer { held: Item::Order(Box::new(pause.clone())), answer: ActAnswer::Confirm };
        assert!(shown.contains(&format!("y to {}", confirm.describe())) && shown.contains(Page::ARMED_KEYS), "{shown}");
        m.key(Key::Char('n'), at(3));
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "any other key disarms");
        m.key(Key::Down, at(3));
        m.key(Key::Char('r'), at(3));
        let deny = Answer { held: Item::Order(Box::new(restart)), answer: ActAnswer::Deny };
        assert_eq!(m.key(Key::Char('y'), at(3)), Some(Action::Answer(deny.clone())));
        assert_eq!(m.data.held.busy, Some(deny.clone()));
        m.key(Key::Char('a'), at(3));
        assert_eq!(m.key(Key::Char('y'), at(3)), None, "one answer at a time");

        m.held_event(Event::Done(Box::new(deny), Ok("denied: pa's order … is refused".to_owned())), at(4));
        assert!(screen(&m, 140, 30, at(4)).contains("denied: pa's order … is refused"), "the outcome is a notice");
        assert!(m.data.held.busy.is_none());
        let shown = screen(&m, 140, 30, at(4));
        assert!(shown.contains("denied, to be refused"), "{shown}");
        m.key(Key::Char('r'), at(4));
        assert_eq!(m.key(Key::Char('y'), at(4)), None, "an order answered is not answered again");

        m.key(Key::Up, at(4));
        m.key(Key::Char('a'), at(4));
        assert_eq!(m.key(Key::Char('y'), at(4)), Some(Action::Answer(confirm.clone())));
        m.held_event(Event::Done(Box::new(confirm), Err("refused".to_owned())), at(5));
        assert_eq!(
            m.data.held.answer(&Item::Order(Box::new(pause.clone()))),
            None,
            "a failed answer leaves the order waiting"
        );

        m.held_event(Event::Read(Ok(vec![pause])), at(6));
        assert!(m.data.held.answered.is_empty(), "the order the daemon decided goes");
        m.key(Key::Esc, at(6));
        let shown = screen(&m, 140, 30, at(6));
        assert!(shown.contains("1 order of pa waits for confirmation: pause of dev-a on m1 · o lists them"), "{shown}");
    }

    /// The decisions pa made for alice on pending tool requests wait with its orders, oldest first, counted on home;
    /// `r` then `y` denies one, shown answered until the ant drops it. A decision for another human is not alice's
    /// to answer.
    #[test]
    fn the_assistant_s_decisions_on_tool_requests_wait_with_its_orders() {
        let mut m = model();
        let request = |title: &str, sent: i64| ApprovalRequest {
            requested_at: at(sent),
            expires_at: at(sent + 300),
            ..crate::test_support::live::request("dev-a", title, vec![Verdict::AllowOnce])
        };
        let act = |human: &str, sent: i64| HeldAct {
            human: user(human),
            assistant: user("pa"),
            verdict: Verdict::AllowOnce,
            sent_at: at(sent),
        };
        let (push, rm, pause) = (request("git push", 2), request("rm -rf build", 4), order(AdminOp::Pause, "dev-b", 1));
        m.data.held.take(Event::Read(Ok(vec![pause.clone()])), at(5));
        for (request, acts) in [(&push, vec![act("alice", 3)]), (&rm, vec![act("bob", 5)])] {
            m.take(crate::live::Event::Approval(Update::Pending(request.clone())), at(5));
            m.take(crate::live::Event::Approval(Update::Held(request.clone(), acts)), at(5));
        }
        let decision = Item::Decision(Box::new(Decision { request: push.clone(), act: act("alice", 3) }));
        assert_eq!(
            items(&m.data),
            [Item::Order(Box::new(pause.clone())), decision.clone()],
            "bob's is for bob to answer"
        );
        let shown = screen(&m, 140, 30, at(6));
        let line = "2 orders and decisions of pa wait for confirmation: pause of dev-b on m1, allow-once on dev-a's \
                    execute";
        assert!(shown.contains(line), "{shown}");
        assert!(shown.contains("pa chose allow-once for alice: o lists it"), "the request's card: {shown}");

        m.focus = Focus::View;
        m.key(Key::Char('o'), at(6));
        let shown = screen(&m, 140, 30, at(6));
        assert!(shown.contains("tool    pa chose allow-once on dev-a's execute: git push"), "{shown}");
        assert!(shown.contains("expires in 4m56s"), "{shown}");
        assert!(shown.contains(&format!("dev-a/{} · a confirm · r deny", push.id)), "{shown}");
        m.key(Key::Down, at(6));
        m.key(Key::Char('r'), at(6));
        let deny = Answer { held: decision.clone(), answer: ActAnswer::Deny };
        let shown = screen(&m, 140, 30, at(6));
        let described = format!("deny pa's allow-once on request dev-a/{} (execute: git push)", push.id);
        assert!(shown.contains(&format!("y to {described}")), "{shown}");
        assert_eq!(m.key(Key::Char('y'), at(6)), Some(Action::Answer(deny.clone())));
        m.held_event(Event::Done(Box::new(deny), Ok("denied".to_owned())), at(7));
        let shown = screen(&m, 140, 30, at(7));
        assert!(shown.contains("denied, to be dropped"), "{shown}");
        m.key(Key::Char('a'), at(7));
        assert_eq!(m.key(Key::Char('y'), at(7)), None, "a decision answered is not answered again");

        m.held_event(Event::Read(Ok(vec![pause.clone()])), at(8));
        assert_eq!(m.data.held.answer(&decision), Some(ActAnswer::Deny), "gathering the orders keeps it");
        m.take(crate::live::Event::Approval(Update::Held(push, Vec::new())), at(8));
        assert!(m.data.held.answered.is_empty(), "the decision dropped goes, its answer with it");
        assert_eq!(items(&m.data), [Item::Order(Box::new(pause))]);
    }
}
