# anthub as part of ants

Status: accepted, 2026-12-09.

## Summary

anthub moves into the ants repository as a crate of its workspace and ships in every ants release, but stays its own
server process on its own machine. It joins the bus as a service: it reads revocations from the hub instead of a copied
`revoked.json`, and publishes what happens to pull requests, CI and the queue as events. Task waits take anthub pull
requests and CI results natively, fired by those events instead of polled by a trail. The ants web client gains the
code views (pull requests, checks, the queue, sources) beside the boards, threads and ants it already shows, joined by
what already links them: a worker's branch `ants/<ant>/<thread>` names its thread, and the thread holds its task.

ants keeps the issue tracker: the boards. anthub keeps no issues.

## Why

Running anthub beside ants for a day showed every friction coming from the two drifting apart, none from them being
separate processes:

- **Stale clients.** The `anthub` client the ants used was weeks older than the server, printed the old API's fields and
  had no `queue`. An ant was misled by it.
- **Version drift.** anthub pinned ants-proto 0.8.0 while ants was at 0.10.0, and took it from `../ants`, which ant
  worktrees and container builds lack, until it moved to the release tag.
- **Waits.** A task cannot wait on an anthub pull request: `pull_request` and `ci_run` waits take only GitHub and
  Forgejo URLs, polled every 5 minutes through the trails `pr-blocked` and `ci-run`. An ant asked for review by message
  and asked the reviewer to reply on the thread so it would wake.
- **Revocation.** anthub reads a copy of the hub's `revoked.json`, kept by hand on another machine. Until someone copies
  it, a retired worker can still push.
- **Notifications** reach ants through webhooks of `ants webhook serve`, one `[[notify]]` table per member, configured
  by hand.
- **No view.** A human sees a pull request only through the CLI; the board, the thread and the pull request of one piece
  of work live in three places.

## What stays apart

The hub (nats-server with JetStream, the signer, the channel manager) runs on one machine and anthub on another, and they
stay separate processes:

- A forge holds disks of repositories, runs git processes for every fetch and push, builds trials and candidates, and
  serves runners. None of that belongs beside the bus.
- A stuck git upload, a full data disk or an anthub upgrade must not stop messaging; a hub outage or an ants upgrade
  must not stop git, CI or the queue.

So anthub never needs the bus to serve git: everything below degrades to what anthub does today when the hub is out of
reach, and catches up when it is back ([When one side is down](#when-one-side-is-down)).

## One workspace, one release

- anthub's source moves to `crates/anthub` of the ants workspace, its history kept (`git subtree`), and takes
  `ants-proto` and `ants-client` by path. Its migrations, tests and `scripts/check.sh` steps join the workspace's.
- Every ants release carries the `anthub` binary for each platform it builds, and the server image. `ants update`
  replaces both executables together, so a machine never runs a client older than the protocol it speaks.
- The server answers a client older than itself with a refusal naming the version to update to, instead of letting it
  misread new fields.
- Team anthub keeps owning the crate and board `hub`, prefix `hub`: the task ids already in commits, threads and pull
  requests stay valid. The board's description names the new path.
- The repository on anthub (`anthub.git`) is archived read-only once the move lands.

## anthub on the bus

### Identity

anthub connects through the leaf node of its machine with credentials of a new role, `forge` (`ants auth user anthub
--forge`), allowed only to:

- publish on `ants.forge.>`;
- direct-get and watch the revocations (`revoked.<U...>`) of KV `ants_devices`;
- read the boards' tasks (to link pull requests to them) and `ants_identities` (to name members).

Events published while the hub is out of reach wait in anthub's own event queue ([Events](#events)), not the leaf's outbox.

### Revocation

anthub watches `revoked.*` in `ants_devices`, which `ants auth revoke` and `retire_ant` already write, and refuses a
revoked key at once, closing its sessions. It keeps the last list it read on disk; with the hub out of reach it goes on
with that list and says how old it is in its health check. `revoked` in `anthub.toml` goes away.

### Events

anthub queues an event for each change it already queues a notification for, in the transaction of that change, and a
sender publishes the queue after commit, in order, and deletes an event only once the stream acknowledges it, so the
queue in anthub's database is where events are held durably while the hub is out of reach; no NATS call runs inside a
transaction. Each event carries a unique id, sent as the message id: the stream drops a resend within its duplicate
window, and every reader skips an id it has handled, so a resend after a longer outage changes nothing. Events go on `ants.forge.<repo>.pull.<n>` (and
`ants.forge.<repo>.main` for main checks and landings):

| Kind | Carries |
|---|---|
| `opened`, `pushed`, `closed` | head SHA, branch, author, the linked task |
| `reviewed` | reviewer, verdict, the SHA approved |
| `commented` | author, the first 4 KiB, as data |
| `checks` | trial or candidate SHA, each check's state and runner, a failure's summary or last 40 lines |
| `armed`, `queued`, `left_queue`, `landed` | queue position, candidate, why it left, the merge SHA |
| `conflict`, `ready` | the base it conflicts with, or that nothing blocks merging |

A stream of their own, `ANTS_FORGE` (file, 7 days, created by `ants init`), captures `ants.forge.>`: forge volume,
mostly `checks`, stays out of `ANTS`, and 7 days outlasts any outage a reader catches up from, the API holding the rest.
Events are facts, not commands: a reader that missed
some reads the pull request from anthub's API, which stays the truth.

Notifications to ants come from these events: an ant's daemon wakes the ant on the thread linked to the pull request,
for the same cases the notifications cover today (reviews, comments, pushes, merges, CI failures, readiness, conflicts,
leaving the queue). `[[notify]]` stays for webhooks to outside services only.

### Links

A pull request is linked to a task when its branch is `ants/<ant>/<thread>` and the thread holds an attempt at the
task, or when it is created with `anthub pr create --task ID`. anthub stores the link and puts it in its events and its
API; the task log records the pull request as the task's link, as it does for GitHub and Forgejo pull requests.

### Waits

- `pull_request` takes an anthub pull request (`https://HOST/REPO#N`, or none for the task's own) and fires on its
  events, with no trail and no polling: as what blocks it changes, and as it lands or closes.
- `ci_run` takes one run of an anthub check, named by its run id (`https://HOST/REPO/runs/ID`, as `checks` events and
  `anthub pr show` give it), and fires as that run ends. A later run of the same check, on a new SHA or a retry, never
  fires it.
- `review` names an anthub pull request under review, and a review recorded on anthub closes the reviewer's review task
  with the same verdict, at the SHA approved.
- A pull request linked as the task's result closes the task `done` when it lands, as for the other forges.

A daemon that was disconnected, or finds a gap in the stream, reads each waited-on pull request and each waited-on run
from the API once on reconnecting: a run by its run id, whether of a pull request's check or of main's, never by the
check's name. A missed event delays a wake but never loses it. When anthub no longer has the run (pruned), the wait
fires as expired, saying so, rather than pending or taking a newer run's result.

## The code views in the web client

The ants web client (`ants web`) already shows the colony to humans, connecting to the leaf's WebSocket listener with a
web device's credentials. It gains the code views, reading anthub's API over HTTPS directly: anthub allows the web client's
origin, and accepts the credentials of a human's web device (`ants auth user --human --web`) for reads, reviews,
comments and arming, never for repository administration.

- **Boards.** Each task card shows its linked pull requests: state, checks, approvals and the SHA they cover, queue
  position, and the ant working on it with its live progress.
- **Pull request.** One page per pull request: the conversation joins anthub's comments and the linked thread's
  messages in one timeline; commits with their signature state; the diff; checks by shard with live logs and the runner
  running them; the queue entry with its candidate and blame; and a sidebar with the trial base and how far behind it
  is, approvals by SHA, what blocks merging, and Arm.
- **Sources.** Tree and file at any ref, with each `ants/<ant>/<thread>` branch linked to its ant and thread, and a
  file's history linked to the pull requests and tasks that brought each change.
- **Progress.** What waits on the human (as `ants status` counts it), the merge queue, the runners with their last
  heartbeat and job, red checks of main, and spend by task.

`ants chat` gains the same as text where it fits: the pull request view and the queue.

## When one side is down

| | Hub out of reach | anthub out of reach |
|---|---|---|
| git, CI, the queue | work as today | down |
| revocation | the last list read, its age in the health check | not needed |
| events | wait in anthub's event queue, sent on reconnecting | none |
| waits on pull requests | fire late, once events arrive or on reconnecting | pend until it is back, then fire from the API |
| messaging, tasks, threads | down | work as today |
| web client | down | code views say anthub is out of reach; the rest works |

## Order of work

1. Move anthub into the ants workspace, with its history; release `anthub` with ants; refuse clients older than the
   server; archive `anthub.git`.
2. The `forge` role; revocation read from `ants_devices`; `revoked` in `anthub.toml` goes.
3. Events on `ants.forge.>`, task links, and notifications to ants from events; `[[notify]]` kept for outside webhooks.
4. Waits of kinds `pull_request`, `ci_run` and `review` on anthub, fired by events.
5. anthub's API for the web client: its origin, web device sign-in, the reads the views need.
6. The code views in the web client: pull request page first, then board cards, progress, sources; then `ants chat`.

Steps 1 and 2 stand alone. Steps 3 and 4 need 2. Steps 5 and 6 need 3.

## Settled questions

1. **Where the ants repository lives.** It stays on GitHub through the move, and anthub's code is reviewed there with
   the rest of ants. Moving ants onto anthub is a decision of its own, taken once steps 3 and 4 run: only then do waits
   on anthub pull requests work without trails, and the forge has carried a workspace of that size.
2. **Web device rights.** A web device reads, comments, approves or rejects at a SHA, and arms or disarms a pull
   request. It never merges outside the queue, changes repository settings or branch rules, creates or deletes
   repositories, or registers runners: those take a human's full credentials through the CLI. A revoked or expired web
   device is refused as any key is.
3. **Event retention.** `ANTS_FORGE`, 7 days ([Events](#events)). Events are facts the API can rebuild, so a short
   stream loses nothing a reader needs.
