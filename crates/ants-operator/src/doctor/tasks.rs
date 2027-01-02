//! Tasks: whether the keeper in `ants-server serve` answers each ant's task changes and the CLI's human's, whether the
//! credentials asking carry the task board's rights at all, what the boards hold that nothing moves: a board whose
//! team has no lead (so no clocks) or that names a channel that does not exist, tasks assigned to ants no daemon
//! serves, and the stalled and overdue tasks; and the
//! trail rule switched off, by the colony's settings or an ant's config here, or skipped by an ant in most of its
//! recent attempts at tasks of untrusted origin, the only ones that may skip it ([`trail_findings`]).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use ants_client::tasks::StoredTask;
use ants_daemon::config::Ant;
use ants_daemon::secrets::creds;
use ants_daemon::tasks::leads::Clocks;
use ants_daemon::tasks::{Stores, keeper};
use ants_proto::{
    Assignee, AttemptEnd, BOARDS_BUCKET, Board, ChannelId, ColonyEntry, ColonySettings, FORGE_STATE_BUCKET, Requester,
    TASK_QUEUE_BUCKET, TASKS_BUCKET, Task, TaskChange, TaskDue, TaskOp, TaskOutcome, TaskRefusal, TaskRequest,
    TaskState, TeamDirectory, TrailRule, UserId, subject,
};
use chrono::{DateTime, Utc};

use super::server::{Unreached, connect};
use super::{Check, Connected, NETWORK_TIMEOUT, Setup};
use crate::people::humans::{Me, Rights};

/// How many task ids a finding names; the rest are counted.
const LISTED: usize = 5;
/// How many of an ant's latest attempts closed done under the trail rule the doctor weighs for skips.
const RECENT_ATTEMPTS: usize = 20;
/// The fewest such attempts that tell an ant skipping the trail most of the time.
const FEWEST_ATTEMPTS: usize = 4;
/// How many reasons for no trail a finding quotes.
const REASONS: usize = 3;

/// What renews the credentials at `path`, as their own check names it: over NATS when they may be, else on the machine
/// holding the account keys.
fn renewal(path: &Path) -> Vec<String> {
    let now = crate::auth::now().unwrap_or_default();
    match creds::check(path) {
        Ok(finding) if finding.renewable(now) => finding.renew_over_nats(path),
        Ok(finding) => finding.renew(),
        Err(_) => Vec::new(),
    }
}

/// The warning of credentials at `path`, of `holder`, lacking the right to ask the keeper on `asks`: the server drops
/// each task change they ask, whatever `ants-server serve` does.
pub(super) fn lacking(check: String, holder: &str, path: &Path, asks: &str) -> Check {
    Check::warn(
        check,
        format!(
            "the credentials of {holder} ({}) lack the task board's rights (asking the keeper on {asks}, reading \
             {TASKS_BUCKET}, {BOARDS_BUCKET} and {TASK_QUEUE_BUCKET}), so the server drops each task change asked \
             with them, whatever ants-server serve does; renew the credentials",
            path.display()
        ),
        renewal(path),
    )
}

/// The request noting on a task of a board no bus has, as `by`: the keeper refuses it without writing anything (as no
/// such board, or no log when the bus keeps none).
fn probe(by: &Requester) -> TaskRequest {
    let op = TaskOp::Change {
        task: "doctorprobe-none".parse().expect("a task id"),
        change: TaskChange::Noted { note: "ants doctor".to_owned() },
    };
    TaskRequest::new(by, op)
}

/// What the keeper's answer to [`probe`] within `wait`, asked for `asker`, tells.
fn answered(check: String, answer: anyhow::Result<Option<TaskOutcome>>, wait: Duration, asker: &str) -> Check {
    match answer {
        Ok(Some(TaskOutcome::Refused { refusal: TaskRefusal::NoLog })) => Check::warn(
            check,
            format!("ants-server answers, but the bus keeps no {TASKS_BUCKET}: task changes fail"),
            vec!["ants-server init".to_owned()],
        ),
        Ok(Some(TaskOutcome::Refused {
            refusal: refusal @ (TaskRefusal::Expired | TaskRefusal::Unreadable { .. } | TaskRefusal::Invalid { .. }),
        })) => Check::warn(check, format!("ants-server refuses {asker} task changes: {refusal}"), Vec::new()),
        Ok(Some(_)) => Check::ok(check, "ants-server answers task changes"),
        Ok(None) => Check::warn(
            check,
            format!("nothing answers {asker} task changes within {}s: task changes fail", wait.as_secs()),
            vec!["ants-server serve with [server] colony, nats and creds (issue ants-server auth server)".to_owned()],
        ),
        Err(e) => Check::skip(check, format!("asking: {e:#}")),
    }
}

/// Whether the keeper in `ants-server serve` answers each ant's task changes: asked as the ant, where its daemon connects
/// ([`probe`]). Credentials lacking the right to ask are told apart, naming their renewal, as the server drops what
/// they ask whether a keeper runs or not. An ant without credentials, on an open server, asks no one: its daemon keeps
/// the log itself.
pub(super) async fn check_task_changes(ants: &[Ant], setup: &Setup, wait: Duration) -> Vec<Check> {
    futures::future::join_all(ants.iter().map(|ant| check_ant_task_changes(ant, setup, wait))).await
}

async fn check_ant_task_changes(ant: &Ant, setup: &Setup, wait: Duration) -> Check {
    let check = format!("ant {} task changes", ant.name);
    let Some(creds) = &ant.creds else {
        return Check::ok(check, "no credentials, so an open server: the daemon keeps the task log itself");
    };
    let asks = subject::taskadm(&ant.name);
    if Rights::from_creds(Some(creds)).is_ok_and(|rights| !rights.may_publish(&asks)) {
        return lacking(check, &format!("ant {}", ant.name), creds, &asks);
    }
    let url = ant.nats.as_deref().unwrap_or(&setup.nats);
    let client = match connect(url, Some(creds), &ant.name).await {
        Ok(client) => client,
        Err(Unreached::Refused(e) | Unreached::Unreachable(e) | Unreached::NoKey(e) | Unreached::Other(e)) => {
            return Check::skip(check, format!("not connected to {url} as {}: {e}", ant.name));
        }
    };
    let answer = keeper::request_within(&client, &probe(&Requester::Ant(ant.name.clone())), wait).await;
    answered(check, answer, wait, "the ant's")
}

/// Whether the CLI's human `me`, with credentials at `creds`, may ask the keeper for task changes and read the task
/// log, and whether the keeper answers. Nothing to check without credentials: on an open server the CLI keeps the log
/// itself.
async fn check_human_task_changes(
    connected: Option<&Connected>,
    me: Option<&Me>,
    creds: Option<&Path>,
    wait: Duration,
) -> Vec<Check> {
    const CHECK: &str = "task changes";
    let (Some(connected), Some(me), Some(creds)) = (connected, me, creds) else { return Vec::new() };
    let asks = subject::taskadm_human(&me.id);
    if !connected.rights.may_publish(&asks) || !connected.rights.may_publish(&read_tasks()) {
        return vec![lacking(CHECK.to_owned(), &format!("human {}", me.id), creds, &asks)];
    }
    let answer = keeper::request_within(&connected.js.client(), &probe(&Requester::Human(me.id.clone())), wait).await;
    vec![answered(CHECK.to_owned(), answer, wait, "the human's")]
}

/// The subject reading the task log by direct gets, the one way a human's credentials read it.
fn read_tasks() -> String {
    format!("$JS.API.DIRECT.GET.{}", subject::kv_stream(TASKS_BUCKET))
}

/// Whether the CLI's human `me` may ask for task changes and the keeper answers ([`check_human_task_changes`]), what
/// the boards hold that nothing moves ([`check_boards`]), by the clocks of a lead's daemon here: every ant of a config
/// file shares its `[clocks]`; and the trail rule as the colony's settings, the config of `ants` and the attempts on
/// the boards show it ([`trail_findings`]).
pub(super) async fn check_tasks(
    connected: Option<&Connected>,
    me: Option<&Me>,
    setup: &Setup,
    ants: &[Ant],
) -> Vec<Check> {
    let clocks = ants.first().map_or_else(Clocks::default, |ant| ant.clocks);
    let (human, (boards, tasks), settings) = tokio::join!(
        check_human_task_changes(connected, me, setup.creds.as_deref(), NETWORK_TIMEOUT),
        check_boards(connected, setup, &clocks),
        read_settings(connected, setup)
    );
    let forge = check_forge_state(connected, setup, tasks.as_deref()).await;
    let switches: Vec<(&UserId, TrailRule)> = ants.iter().map(|ant| (&ant.name, ant.trails)).collect();
    let trails = trail_findings(settings, &switches, tasks.as_deref());
    [human, boards, forge, trails].concat()
}

/// Whether the forge's announcement `meta.<source>` is fresh while a task of `tasks`, when read, is parked on a wait
/// for a pull request or check run of the forge: the read of the bucket is made only then, so a colony with no forge
/// or no such wait sees no check ([`forge_findings`]).
async fn check_forge_state(connected: Option<&Connected>, setup: &Setup, tasks: Option<&[StoredTask]>) -> Vec<Check> {
    let parked: Vec<&str> = tasks
        .unwrap_or_default()
        .iter()
        .map(|s| &s.task)
        .filter(|t| keeper::parked_on_forge(t))
        .map(|t| t.id.as_str())
        .collect();
    let Some(connected) = connected.filter(|_| !parked.is_empty()) else { return Vec::new() };
    if !forge_reads().iter().all(|subject| connected.rights.may_publish(subject)) {
        return vec![Check::skip(FORGE_CHECK, "the credentials may not read the forge's state")];
    }
    let read = keeper::announcement(&connected.js, setup.js_domain.as_ref());
    let announced = match tokio::time::timeout(NETWORK_TIMEOUT, read).await {
        Ok(read) => read.map_err(|e| format!("{e:#}")),
        Err(_) => Err(format!("no answer within {}s", NETWORK_TIMEOUT.as_secs())),
    };
    forge_findings(&parked, announced)
}

const FORGE_CHECK: &str = "forge state";

/// The subjects the read of the forge's announcement publishes to: batched direct gets naming no subject, and the
/// stream info answering with the server's time.
pub(super) fn forge_reads() -> [String; 2] {
    let stream = subject::kv_stream(FORGE_STATE_BUCKET);
    [format!("$JS.API.DIRECT.GET.{stream}"), format!("$JS.API.STREAM.INFO.{stream}")]
}

/// What the forge's `announced` announcement tells while the tasks `parked` (ids) wait on its pull requests or check
/// runs: a warning when it is stale, as then the keeper judges no key missing as gone, so a wait on a pull request or
/// check run the forge pruned never fires, and the forge, which puts it again at each start and each time it covers
/// more, is not running or not reaching the bus; ok when fresh; nothing when the colony has none.
pub(super) fn forge_findings(parked: &[&str], announced: Result<Option<keeper::Announcement>, String>) -> Vec<Check> {
    match announced {
        Ok(Some(forge)) if forge.is_stale() => vec![Check::warn(
            FORGE_CHECK,
            format!(
                "the forge's announcement meta.{} ({}) was stored {} ago; parked on its pull requests or \
                 check runs: {}. A pull request or check run missing from the forge's state is never judged gone, so a \
                 wait on one the forge pruned or never had does not fire, and a wait on one the state holds changes \
                 only when the forge puts the change",
                forge.source,
                forge.base_url,
                crate::text::short(forge.age),
                counted(parked, "task"),
            ),
            vec![
                "run the forge (anthub serve) where it reaches the colony's bus; its logs say why it does not"
                    .to_owned(),
            ],
        )],
        Ok(Some(forge)) => vec![Check::ok(
            FORGE_CHECK,
            format!("the forge's announcement meta.{} was stored {} ago", forge.source, crate::text::short(forge.age)),
        )],
        Ok(None) => Vec::new(),
        Err(why) => vec![Check::skip(FORGE_CHECK, format!("the forge's announcement is not read: {why}"))],
    }
}

/// The colony's settings, read with the CLI's credentials, or why not.
async fn read_settings(connected: Option<&Connected>, setup: &Setup) -> Result<ColonySettings, String> {
    let connected = connected.ok_or("the hub is not reached")?;
    crate::ants::colony::settings::read(&connected.js, setup.js_domain.as_ref()).await.map_err(|e| format!("{e:#}"))
}

/// What the boards hold that nothing moves, read with the CLI's credentials ([`findings`]), by the clocks `clocks`;
/// and the tasks read, None when they could not be.
async fn check_boards(
    connected: Option<&Connected>,
    setup: &Setup,
    clocks: &Clocks,
) -> (Vec<Check>, Option<Vec<StoredTask>>) {
    const CHECK: &str = "boards";
    let Some(connected) = connected else { return (vec![Check::skip(CHECK, "the hub is not reached")], None) };
    if !connected.rights.may_publish(&read_tasks()) {
        return (vec![Check::skip(CHECK, "the credentials may not read the task log")], None);
    }
    let read = async {
        let stores = Stores::open(&connected.js, setup.js_domain.as_ref()).await?;
        let (boards, read) = crate::tasks::read_all(&stores).await?;
        let directory = crate::teams::read(&stores.teams).await?.unwrap_or_default();
        let entries = entries(&stores, &boards, &read.tasks).await;
        let channels = if boards.iter().any(|b| b.channel.is_some()) { channels(&connected.js).await } else { None };
        anyhow::Ok((boards, read.tasks, directory, entries, channels))
    };
    match tokio::time::timeout(NETWORK_TIMEOUT * 2, read).await {
        Ok(Ok((boards, tasks, directory, entries, channels))) => {
            let colony = connected.colony.as_ref().ok().map(Vec::as_slice);
            let channels = channels.as_deref();
            let look =
                Look { boards: &boards, tasks: &tasks, directory: &directory, entries: &entries, colony, channels };
            (findings(&look, clocks, Utc::now()), Some(tasks))
        }
        Ok(Err(e)) => (vec![Check::skip(CHECK, format!("no boards read: {e:#}"))], None),
        Err(_) => (vec![Check::skip(CHECK, "no boards read within 10s")], None),
    }
}

/// The trail rule switched off or worked around, as warnings: the colony's `settings` saying trails optional; each
/// ant of `switches` (an ant served here and its config's `trails` key) saying so; and, of `tasks` when read, each ant
/// whose latest [`RECENT_ATTEMPTS`] attempts closed done under the rule (at least [`FEWEST_ATTEMPTS`]) gave
/// `no_trail` (allowed only at a task of untrusted origin) more than half the time, quoting the first [`REASONS`]
/// reasons. As a task's log keeps its latest attempt in its last record, the attempts weighed are those of the
/// boards' tasks. Else one check saying the rule holds.
pub(super) fn trail_findings(
    settings: Result<ColonySettings, String>,
    switches: &[(&UserId, TrailRule)],
    tasks: Option<&[StoredTask]>,
) -> Vec<Check> {
    const CHECK: &str = "trail rule";
    let mut checks = Vec::new();
    match &settings {
        Ok(settings) if settings.trails == TrailRule::Optional => checks.push(Check::warn(
            CHECK,
            format!(
                "the colony's settings say trails optional{}: every ant's task attempts are exempt from the trail \
                 rule, whatever each ant's config says",
                settings.by.as_ref().map_or_default(|by| format!(" (set by {by})"))
            ),
            vec!["ants colony set --trails required, unless every ant is to work without trails".to_owned()],
        )),
        Ok(_) => {}
        Err(why) => checks.push(Check::skip(CHECK, format!("the colony's settings are not read: {why}"))),
    }
    for (ant, _) in switches.iter().filter(|(_, rule)| *rule == TrailRule::Optional) {
        checks.push(Check::warn(
            format!("ant {ant} trails"),
            format!("the config says trails = \"optional\": the task attempts of {ant} are exempt from the trail rule"),
            vec![format!("ants ant set {ant} trails=required, unless {ant} is to work without trails")],
        ));
    }
    let mut by_ant: BTreeMap<&UserId, Vec<&ants_proto::Attempt>> = BTreeMap::new();
    let untrusted = tasks.unwrap_or_default().iter().filter(|s| s.task.untrusted);
    for attempt in untrusted.filter_map(|s| s.task.attempt.as_ref()) {
        let done = attempt.ended.as_ref().is_some_and(|e| e.end == AttemptEnd::Done);
        if done && attempt.trails.is_required() {
            by_ant.entry(&attempt.ant).or_default().push(attempt);
        }
    }
    for (ant, mut attempts) in by_ant {
        attempts.sort_by_key(|a| std::cmp::Reverse(a.ended.as_ref().map(|e| e.at)));
        attempts.truncate(RECENT_ATTEMPTS);
        let skips: Vec<&ants_proto::NoTrail> = attempts.iter().filter_map(|a| a.no_trail.as_ref()).collect();
        if attempts.len() < FEWEST_ATTEMPTS || skips.len() * 2 <= attempts.len() {
            continue;
        }
        let reasons: Vec<String> = skips
            .iter()
            .take(REASONS)
            .map(|skip| format!("\"{}\"", crate::text::one_line(&skip.reason, 120)))
            .collect();
        checks.push(Check::warn(
            format!("ant {ant} trail skips"),
            format!(
                "{ant} gave no_trail in {} of its latest {} attempts at tasks of untrusted origin closed done under \
                 the trail rule, as: {}",
                skips.len(),
                attempts.len(),
                reasons.join("; ")
            ),
            vec!["save a trail for the work that recurs (ants trail save FILE), so a saved trail serves it".to_owned()],
        ));
    }
    if checks.is_empty() {
        let skips = if tasks.is_some() {
            ", and no ant skipped it in most of its recent attempts at untrusted tasks on the boards"
        } else {
            ""
        };
        checks.push(Check::ok(CHECK, format!("trails required by the colony and every ant served here{skips}")));
    }
    checks
}

/// The channels of the bus, None when they cannot be read.
async fn channels(js: &async_nats::jetstream::Context) -> Option<Vec<ChannelId>> {
    let read = async { crate::channel::list(&crate::channel::open(js).await?).await };
    match read.await {
        Ok(entries) => Some(entries.into_iter().map(|e| e.channel).collect()),
        Err(e) => {
            tracing::debug!("not reading the channels: {e:#}");
            None
        }
    }
}

/// The queue's entries of the holders of the tasks of `boards`, as a lead's daemon reads them for its clocks: their
/// teams, the assignees of their open tasks and the ants of their live attempts. A holder whose entries cannot be read
/// is left out.
async fn entries(stores: &Stores, boards: &[Board], tasks: &[StoredTask]) -> Vec<TaskDue> {
    let mut holders: BTreeSet<UserId> = boards.iter().map(|b| b.team.clone()).collect();
    for task in tasks.iter().map(|s| &s.task).filter(|t| !t.state.is_closed()) {
        holders.extend(task.assignee.as_ref().map(|a| a.user().clone()));
        holders.extend(task.live_attempt().map(|a| a.ant.clone()));
    }
    let mut entries = Vec::new();
    for holder in holders {
        match stores.due(&holder).await {
            Ok(due) => entries.extend(due),
            Err(e) => tracing::debug!(%holder, "not reading the queue: {e:#}"),
        }
    }
    entries
}

/// What the doctor reads of the boards.
pub(super) struct Look<'a> {
    pub boards: &'a [Board],
    pub tasks: &'a [StoredTask],
    pub directory: &'a TeamDirectory,
    /// The queue's entries of the tasks' holders.
    pub entries: &'a [TaskDue],
    /// The colony's entries, when read.
    pub colony: Option<&'a [ColonyEntry]>,
    /// The channels of the bus, when read.
    pub channels: Option<&'a [ChannelId]>,
}

/// The open tasks whose assignees no daemon serves or whose live dispatching ant has a silent prompt.
fn assignee_findings(check: &str, tasks: &[&Task], colony: &[ColonyEntry], now: DateTime<Utc>) -> Vec<Check> {
    use ants_client::readiness::{Drain, Hold};
    let mut assignees: BTreeMap<&UserId, Vec<&str>> = BTreeMap::new();
    for task in tasks {
        if let Some(Assignee::Ant { ant }) = &task.assignee {
            assignees.entry(ant).or_default().push(task.id.as_str());
        }
    }
    let (mut unserved, mut silent) = (Vec::new(), Vec::new());
    for (ant, ids) in assignees {
        match ants_client::readiness::hold_of(ant, colony, now) {
            Some(
                Hold::Offline { .. } | Hold::Unserved { drain: None | Some(Drain::ReloadOverdue | Drain::Removal), .. },
            ) => {
                unserved.push(Check::warn(
                    check,
                    format!("{} assigned to {ant}, which no daemon serves, waiting", counted(&ids, "open task")),
                    vec![format!("serve {ant}, or `ants task assign ID WHO` to another")],
                ));
            }
            Some(Hold::Silent { .. }) => {
                let quiet = colony
                    .iter()
                    .filter(|e| e.ant == *ant && ants_daemon::colony::is_live(e, now))
                    .max_by_key(|e| e.heartbeat_at)
                    .filter(|e| e.dispatches())
                    .and_then(|e| e.silent.as_ref());
                if let Some(quiet) = quiet {
                    let silence = crate::text::short(crate::text::since(quiet.since, now));
                    silent.push(Check::warn(
                        check,
                        format!(
                            "{} assigned to {ant}, whose prompt on thread {} has shown no progress for {silence}",
                            counted(&ids, "open task"),
                            quiet.thread
                        ),
                        vec![format!(
                            "`ants queue {ant}` shows the prompt, `ants cancel {ant} {}` cancels it, or `ants task assign ID WHO` \
                             to another",
                            quiet.thread
                        )],
                    ));
                }
            }
            _ => {}
        }
    }
    unserved.extend(silent);
    unserved
}

/// What is wrong with the boards of `look` at `now`, a check per board and finding: a team with no lead, nor any team
/// above it, whose tasks get no clocks, stalls, digest or owner's notices; a channel named that does not exist, when
/// the channels were read, so the threads of its tasks start as their ants' own; open tasks assigned to an ant no
/// daemon serves or whose live dispatching ant has a silent prompt, when the colony was read; stalled tasks; and tasks
/// past their clock in `clocks` not stalled yet, which no lead's daemon stalls. Else one check counting the boards and
/// their open tasks.
pub(super) fn findings(look: &Look<'_>, clocks: &Clocks, now: DateTime<Utc>) -> Vec<Check> {
    let mut checks = Vec::new();
    let mut open = 0;
    for board in look.boards {
        let check = format!("board {}", board.prefix);
        let tasks: Vec<_> = look
            .tasks
            .iter()
            .map(|s| &s.task)
            .filter(|t| t.id.board() == board.prefix && !t.state.is_closed())
            .collect();
        open += tasks.len();
        if look.directory.lead_of(&board.team).is_err() {
            checks.push(Check::warn(
                &check,
                format!(
                    "team {} has no lead, nor has any team above it: the board's tasks get no clocks, no stalls, no \
                     lead's digest and no owner's notices, which only a lead's daemon runs",
                    board.team
                ),
                vec![format!("ants team set {} --lead ANT", board.team)],
            ));
        }
        if let (Some(channel), Some(channels)) = (&board.channel, look.channels)
            && !channels.contains(channel)
        {
            checks.push(Check::warn(
                &check,
                format!(
                    "the board names #{channel}, which does not exist: the threads of its tasks start as their ants' \
                     own"
                ),
                vec![
                    format!("ants channel create {channel}"),
                    format!("ants board set {} --channel CHANNEL, or --no-channel", board.prefix),
                ],
            ));
        }
        if let Some(colony) = look.colony {
            checks.extend(assignee_findings(&check, &tasks, colony, now));
        }
        let stalled: Vec<&str> =
            tasks.iter().filter(|t| t.state == TaskState::Stalled).map(|t| t.id.as_str()).collect();
        let mut overdue: Vec<&str> = look
            .entries
            .iter()
            .filter(|d| clocks.overdue(d).is_some_and(|(at, _)| at <= now))
            .filter_map(|d| tasks.iter().find(|t| t.id == d.task && t.state != TaskState::Stalled))
            .map(|t| t.id.as_str())
            .collect();
        overdue.sort_unstable();
        overdue.dedup();
        if !stalled.is_empty() {
            checks.push(Check::warn(
                &check,
                format!("{}: nothing starts a stalled task again by itself", counted(&stalled, "stalled task")),
                vec![format!(
                    "`ants board show {}` says why each stalled; `ants task assign ID WHO` starts one again",
                    board.prefix
                )],
            ));
        }
        if !overdue.is_empty() {
            checks.push(Check::warn(
                &check,
                format!(
                    "{} past the clock, not stalled: no daemon of a lead of team {} or above runs the clocks",
                    counted(&overdue, "task"),
                    board.team
                ),
                vec![format!("serve the lead of team {} (`ants team show` names it)", board.team)],
            ));
        }
    }
    if checks.is_empty() {
        let detail = match look.boards.len() {
            0 => "no boards".to_owned(),
            n => format!(
                "{n} board{}, {open} open task{}: each team with a lead, each channel named existing, no task \
                 stalled, overdue or assigned to an ant no daemon serves",
                plural(n),
                plural(open)
            ),
        };
        checks.push(Check::ok("boards", detail));
    }
    checks
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

/// `ids` counted as `what`, the first [`LISTED`] named: `2 stalled tasks (sq-1, sq-2)`.
fn counted(ids: &[&str], what: &str) -> String {
    let mut named = ids.iter().take(LISTED).copied().collect::<Vec<_>>().join(", ");
    if ids.len() > LISTED {
        let _ = write!(named, " and {} more", ids.len() - LISTED);
    }
    format!("{} {what}{} ({named})", ids.len(), plural(ids.len()))
}
