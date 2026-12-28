//! The status line `ants ask` and `ants post` keep on stderr while they wait for replies on a terminal: where each
//! ant stands on the thread, from its live status updates ([`StatusEvent`]). Other output clears it first, so what
//! is printed stays clean; off a terminal nothing is shown.

use std::io::{IsTerminal as _, Write as _};
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError};
use std::sync::{Mutex, OnceLock, mpsc};
use std::time::Duration;

use ants_daemon::sync::MutexExt as _;
use ants_proto::StatusEvent;
use futures::StreamExt as _;

const CLEAR: &str = "\r\x1b[2K";

/// The status line: its text, and whether it is on the screen now.
static LINE: Mutex<(Option<String>, bool)> = Mutex::new((None, false));

/// Whether a status line suits this run: stderr is a terminal, and the credentials are a human's, which may read
/// every ant's status.
pub fn wanted(human: bool) -> bool {
    human && std::io::stderr().is_terminal()
}

fn show(text: String) {
    let mut line = LINE.locked();
    if text.is_empty() {
        drop(line);
        return clear();
    }
    let mut stderr = std::io::stderr().lock();
    _ = write!(stderr, "{CLEAR}{text}");
    _ = stderr.flush();
    *line = (Some(text), true);
}

/// Take the status line off the screen until the next update, before printing something else.
pub fn clear() {
    let mut line = LINE.locked();
    if line.1 {
        let mut stderr = std::io::stderr().lock();
        _ = write!(stderr, "{CLEAR}");
        _ = stderr.flush();
    }
    *line = (None, false);
}

/// Log lines kept instead of written while `ants dash` holds the terminal ([`hold_logs`]).
static HELD: Mutex<Option<Vec<String>>> = Mutex::new(None);
/// Serializes tests that replace process-global held logs.
#[cfg(test)]
pub(crate) static TEST_HELD: Mutex<()> = Mutex::new(());
/// How many of the latest log lines are kept.
const HELD_MAX: usize = 100;

/// Keep log lines instead of writing them to stderr, until [`release_logs`]; those already kept stay.
pub fn hold_logs() {
    HELD.locked().get_or_insert_with(Vec::new);
}

/// Write log lines to stderr again; returns those kept meanwhile.
pub fn release_logs() -> Vec<String> {
    HELD.locked().take().unwrap_or_default()
}

/// The latest log line kept, if any.
pub fn last_held_log() -> Option<String> {
    HELD.locked().as_ref().and_then(|held| held.last().cloned())
}

/// The log lines on their way to the thread writing them, once [`write_logs_apart`] started it.
static APART: OnceLock<Option<SyncSender<Apart>>> = OnceLock::new();
/// How many log lines wait for the thread writing them before the next one waits for room.
const APART_MAX: usize = 1024;
/// How many bytes of waiting log lines the thread writes at once.
const APART_BATCH: usize = 64 * 1024;
/// How long the end of the process waits for the log lines still to be written ([`flush_logs`]).
const FLUSH_WAIT: Duration = Duration::from_secs(1);
/// The name of the thread writing the log lines.
const LOG_THREAD: &str = "ants-log";

enum Apart {
    Line(Vec<u8>),
    /// Answered once every line before it is written.
    Flush(mpsc::Sender<()>),
}

/// Write log lines to stderr from a thread of their own from now on, for `ants daemon`: a write to stderr, a
/// terminal or a pipe read late, would otherwise hold the thread logging, the runtime's one thread, for the time of
/// the system call. A panic writes the lines waiting first; the end of the process waits for them ([`flush_logs`]).
pub fn write_logs_apart() {
    APART.get_or_init(|| {
        let (lines, apart) = mpsc::sync_channel(APART_MAX);
        let thread = std::thread::Builder::new().name(LOG_THREAD.to_owned()).stack_size(64 * 1024);
        thread.spawn(move || write_apart(&apart, &mut std::io::stderr())).ok()?;
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            flush_logs();
            hook(info);
        }));
        Some(lines)
    });
}

/// Write the log lines `apart` brings to `out` until every sender is gone, those waiting together.
fn write_apart(apart: &Receiver<Apart>, out: &mut impl std::io::Write) {
    let mut batch = Vec::new();
    while let Ok(mut next) = apart.recv() {
        loop {
            match next {
                Apart::Line(line) => batch.extend_from_slice(&line),
                Apart::Flush(done) => {
                    _ = out.write_all(&batch).and_then(|()| out.flush());
                    batch.clear();
                    _ = done.send(());
                }
            }
            if batch.len() >= APART_BATCH {
                break;
            }
            match apart.try_recv() {
                Ok(more) => next = more,
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        _ = out.write_all(&batch);
        batch.clear();
    }
}

/// Wait, a second at most, for the log lines handed to the thread writing them ([`write_logs_apart`]) to be written.
pub fn flush_logs() {
    let Some(Some(lines)) = APART.get() else { return };
    // A panic of the writing thread itself would wait for it.
    if std::thread::current().name() == Some(LOG_THREAD) {
        return;
    }
    let (done, written) = mpsc::channel();
    if lines.send(Apart::Flush(done)).is_ok() {
        _ = written.recv_timeout(FLUSH_WAIT);
    }
}

/// Stderr for log lines: the status line goes off the screen before one and comes back after it.
pub fn log_writer() -> LogWriter {
    LogWriter { hid: false }
}

pub struct LogWriter {
    hid: bool,
}

impl std::io::Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Some(held) = HELD.locked().as_mut() {
            held.extend(String::from_utf8_lossy(buf).lines().map(str::to_owned));
            let over = held.len().saturating_sub(HELD_MAX);
            held.drain(..over);
            return Ok(buf.len());
        }
        if let Some(Some(lines)) = APART.get()
            && lines.send(Apart::Line(buf.to_vec())).is_ok()
        {
            return Ok(buf.len());
        }
        if !self.hid {
            self.hid = true;
            let mut line = LINE.locked();
            if line.1 {
                _ = write!(std::io::stderr(), "{CLEAR}");
                line.1 = false;
            }
        }
        std::io::stderr().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        std::io::stderr().flush()
    }
}

impl Drop for LogWriter {
    fn drop(&mut self) {
        let mut line = LINE.locked();
        if let (Some(text), false) = &*line {
            let mut stderr = std::io::stderr().lock();
            _ = write!(stderr, "{CLEAR}{text}");
            _ = stderr.flush();
            line.1 = true;
        }
    }
}

pub use ants_tui::progress::{Stand, Status};

/// Columns of the terminal, as `COLUMNS` tells, else 80.
fn width() -> usize {
    std::env::var("COLUMNS").ok().and_then(|c| c.parse().ok()).filter(|&c| c > 1).unwrap_or(80) - 1
}

/// The status line, shown while it lives; dropping it takes the line off the screen.
pub struct Shown(tokio::task::JoinHandle<()>);

impl Drop for Shown {
    fn drop(&mut self) {
        self.0.abort();
        clear();
    }
}

/// Show `status` and keep it current with the updates `sub` brings, until the returned [`Shown`] drops. With
/// `interrupt`, Ctrl-C takes the line off before ending the process as interrupted.
pub fn start(mut sub: ants_daemon::bus::relayed::Heard, mut status: Status, interrupt: bool) -> Shown {
    show(status.line(width()));
    Shown(tokio::spawn(async move {
        let ctrl_c = async {
            if interrupt {
                _ = tokio::signal::ctrl_c().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(ctrl_c);
        loop {
            let msg = tokio::select! {
                () = &mut ctrl_c => {
                    clear();
                    std::process::exit(130);
                }
                msg = sub.next() => match msg {
                    Some(msg) => msg,
                    None => return,
                },
            };
            let Ok(event) = serde_json::from_slice::<StatusEvent>(&msg.payload) else { continue };
            if event.check_subject(&msg.subject).is_ok() {
                status.apply(&event);
                show(status.line(width()));
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ants_proto::{State, StatusUpdate, UserId, Uuid, WakeCapacityHold};

    #[test]
    fn log_lines_written_apart_come_out_in_order_by_a_flush() {
        let (lines, apart) = mpsc::sync_channel(APART_MAX);
        let out = std::thread::spawn(move || {
            let mut out = Vec::new();
            write_apart(&apart, &mut out);
            out
        });
        let (done, written) = mpsc::channel();
        for line in ["one\n", "two\n"] {
            lines.send(Apart::Line(line.as_bytes().to_vec())).unwrap();
        }
        lines.send(Apart::Flush(done)).unwrap();
        written.recv_timeout(Duration::from_secs(10)).unwrap();
        lines.send(Apart::Line(b"three\n".to_vec())).unwrap();
        drop(lines);
        assert_eq!(String::from_utf8(out.join().unwrap()).unwrap(), "one\ntwo\nthree\n");
    }

    #[test]
    fn log_lines_held_before_the_screen_opens_stay_held_with_those_after() {
        use std::io::Write as _;
        let _guard = TEST_HELD.locked();
        hold_logs();
        log_writer().write_all(b"connected\n").unwrap();
        hold_logs();
        log_writer().write_all(b"drawn\n").unwrap();
        assert_eq!(release_logs(), ["connected", "drawn"]);
        assert_eq!(release_logs(), Vec::<String>::new());
    }

    fn line(status: &mut Status, updates: impl IntoIterator<Item = StatusUpdate>) -> String {
        let (ant, thread): (UserId, ants_proto::ThreadId) = ("dev-b".parse().unwrap(), "t1".parse().unwrap());
        for update in updates {
            status.apply(&StatusEvent::new(ant.clone(), thread.clone(), update));
        }
        status.line(200)
    }

    fn state(state: State) -> StatusUpdate {
        StatusUpdate::State { state }
    }

    fn tool(title: Option<&str>, status: &str) -> StatusUpdate {
        let title = title.map(str::to_owned);
        StatusUpdate::Tool { id: "c1".to_owned(), title, tool_kind: None, status: Some(status.to_owned()), paths: None }
    }

    #[test]
    fn the_line_follows_the_ant_through_its_prompt() {
        let dev_b: UserId = "dev-b".parse().unwrap();
        let mut status = Status::new(vec![]).with(dev_b.clone(), Stand::Waiting);
        assert_eq!(line(&mut status, []), "dev-b: waiting");
        assert_eq!(line(&mut status, [state(State::Working)]), "dev-b: working");
        assert_eq!(line(&mut status, [tool(Some("cargo\n  test"), "pending")]), "dev-b: running cargo test");
        assert_eq!(line(&mut status, [tool(None, "in_progress")]), "dev-b: running cargo test");
        assert_eq!(line(&mut status, [tool(None, "completed")]), "dev-b: working");
        let id: Uuid = "1a2b3c4d-0000-0000-0000-000000000000".parse().unwrap();
        let asks = [StatusUpdate::Approval { request_id: id }, state(State::WaitingApproval)];
        assert_eq!(
            line(&mut status, asks),
            "dev-b: waiting for approval: ants tools approve dev-b/1a2b3c4d (or reject)"
        );
        assert_eq!(line(&mut status, [StatusUpdate::Message { text: "ok".to_owned() }]), "dev-b: writing");
        assert_eq!(line(&mut status, [state(State::SignedOut)]).split(':').nth(1), Some(" harness signed out"));
        assert_eq!(line(&mut status, [state(State::Working)]), "dev-b: working");
        assert_eq!(line(&mut status, [state(State::Idle)]), "", "an idle ant leaves the line");

        let unserved = Status::new(vec![]).with(dev_b, Stand::Unserved);
        assert_eq!(unserved.line(200), "dev-b: not served: the message waits for a daemon");
        assert_eq!(unserved.line(10), "dev-b: no…");
    }

    #[test]
    fn a_queued_message_ignores_the_prompts_before_it_until_its_turn() {
        let (mine, other) = (Uuid::now_v7(), Uuid::now_v7());
        let queued = |message, ahead| StatusUpdate::Queued { message, ahead };
        let mut status = Status::new(vec![mine]);
        assert_eq!(line(&mut status, [state(State::Working), queued(other, 1)]), "dev-b: working");
        assert_eq!(line(&mut status, [queued(mine, 2)]), "dev-b: queued behind 2");
        let before = [tool(Some("make"), "pending"), state(State::Idle), state(State::Working), queued(mine, 1)];
        assert_eq!(line(&mut status, before), "dev-b: queued behind 1");
        assert_eq!(line(&mut status, [state(State::SignedOut)]), "dev-b: harness signed out, queued behind 1");
        assert_eq!(line(&mut status, [state(State::Working)]), "dev-b: queued behind 1");
        assert_eq!(line(&mut status, [queued(mine, 0)]), "dev-b: waiting");
        assert_eq!(line(&mut status, [state(State::Working)]), "dev-b: working");
        assert_eq!(line(&mut status, [state(State::Failed)]), "dev-b: attempt failed, may be retried");
    }

    #[test]
    fn harness_waits_name_the_hold_without_claiming_the_prompt_runs() {
        let (mine, other) = (Uuid::now_v7(), Uuid::now_v7());
        let wait = |message, hold| StatusUpdate::HarnessWait { message, hold };
        let mut status = Status::new(vec![mine]);
        assert_eq!(line(&mut status, [wait(other, Some(WakeCapacityHold::PoolAtCapacity))]), "");
        assert_eq!(line(&mut status, [wait(mine, None)]), "dev-b: waiting for a harness");
        assert_eq!(
            line(&mut status, [wait(mine, Some(WakeCapacityHold::PoolAtCapacity))]),
            "dev-b: waiting for a harness: pool at capacity"
        );
        assert_eq!(
            line(&mut status, [wait(mine, Some(WakeCapacityHold::WatchedBackground))]),
            "dev-b: waiting for a harness: watched background work holds a slot"
        );
        assert_eq!(
            line(&mut status, [wait(mine, Some(WakeCapacityHold::SpendCap))]),
            "dev-b: waiting for a harness: daily spend cap (resets at 00:00 UTC)"
        );
        assert_eq!(status.busy().count(), 0);
        assert_eq!(line(&mut status, [state(State::Working)]), "dev-b: working");
        assert_eq!(status.busy().count(), 1);
    }

    #[test]
    fn updates_after_an_idle_that_tell_no_stand_leave_the_line_empty() {
        let (dev_b, thread): (UserId, ants_proto::ThreadId) = ("dev-b".parse().unwrap(), "t1".parse().unwrap());
        let escalation = ants_proto::Escalation::new(dev_b, thread, ants_proto::EscalationReason::Asked);
        let after = [
            StatusUpdate::Queued { message: Uuid::now_v7(), ahead: 0 },
            StatusUpdate::Queued { message: Uuid::now_v7(), ahead: 2 },
            StatusUpdate::Plan { steps: vec![] },
            StatusUpdate::Escalated { to: "alice".parse().unwrap(), escalation },
            StatusUpdate::Decided {
                request_id: Uuid::now_v7(),
                verdict: ants_proto::Verdict::Reject,
                by: ants_proto::DecidedBy::Expiry,
                decider: None,
                via: None,
            },
        ];
        let mut status = Status::new(vec![]);
        assert_eq!(line(&mut status, [state(State::Working), state(State::Idle)]), "");
        for update in after {
            assert_eq!(line(&mut status, [update.clone()]), "", "{update:?} after the idle");
        }
        assert_eq!(status.busy().count(), 0);

        let mine = Uuid::now_v7();
        let mut status = Status::new(vec![mine]);
        let queued = StatusUpdate::Queued { message: mine, ahead: 1 };
        assert_eq!(line(&mut status, [state(State::Idle), queued]), "dev-b: queued behind 1", "the message sent shows");
    }
}
