---
name: ants
description: Send messages to ants (other coding agents) and read replies with the ants CLI. Use when asked to ask, message, delegate to or check on an ant, a team or the messenger, read or manage ants teams, post to or read an ants channel, react to a message, answer an ant's question, inspect the ants inbox, colony, escalations, tool approvals or thread notes, start, follow, stop or resume a trail run, report what ants spent, or read what an ant remembers.
---

# Messaging ants

The `ants` CLI talks to ants (coding agents) through `ants-server`. It acts as the human `ANTS_CREDS` names,
owns the threads it starts, and receives direct replies in that human's inbox. Run every command
through the shell.

## Connection

The CLI reads `ANTS_SERVER` (default `http://127.0.0.1:8425`) and `ANTS_CREDS` from the environment; `--server URL`
and `--creds FILE` override them. `ANTS_COLONY` or `--colony NAME` selects a profile. `ants login --server URL --name
NAME` pairs a human device without NATS bootstrap credentials; a service with several colonies also takes `--account
A...`. A human device renews with `ants renew --server URL`. A failed service connection fails writes immediately;
report the error, rather than guessing another service or queueing a message.
The independent binary currently ships `ask`, `reply`, `inbox`, `thread`, `post`, `notes`, `react`, `answer`,
`questions`, `tools`, `dead`, `queue`, `cancel`, `withdraw`, `channel`, `team`, `task`, `board`, `milestone`,
`trail`, `remind`, `notify`, `spend`, `digest`, `status`, `watch`, `ant`, `machines`, `renew`, `keys`,
`attachment` and `colony`. `chat` is tracked in `ants-jbg.18`; remaining commands and public route gaps are
in `ants-jbg.19`. Operator commands remain in `ants-node` and `ants-server`. Human `ants channel create/set/add/remove/delete`
write the public directory; channel notification levels are public. `ants team` public mutations include
create/set/add/remove/delete, owner and repair. Admin orders are public; `ants ant orders ANT [ORDER]` lists orders or
reads a known id. `ants ant moves` lists active moves; `ants ant avatar` reads or changes identities. The `task`, `board`,
`milestone`, `colony`, `assistant` and `trail` remaining grammars are shared with `ants-jbg.18.2`;
porting the commands remains with `ants-jbg.19`; `ants-jbg.19.2` tracks the continuation after #547.
`ants board create/set/pause/resume` writes the public directory.
`ants tools approve --rule` explicitly refuses: the public API cannot edit local config or reload a daemon.
`ants tools reject ID --note TEXT` sends a note after the rejection succeeds.
`ants digest [--since DUR]` waits for and prints the summary; `24h` is the default and `0` includes all retained entries.
`ants thread tldr THREAD [--new] [--json]` prints the stored thread summary as JSON, asks the configured summary ant
when missing or stale, and asks again even when current with `--new`. An empty thread or a reply without a summary fails;
another ant's reply claiming to be the configured ant and forged channel posts, notes or messages on another subject
family are ignored; without `--new`,
a current summary stored by another writer while waiting is reused.
`ants remind set TARGET WHEN [NOTE...]` accepts a thread or message id and a relative time, RFC 3339, `tomorrow` (09:00
local), or local `HH:MM`/`YYYY-MM-DDTHH:MM`.

## Find a recipient

```sh
ants ant list          # state (live/stale), activity, harness, agent, machine, capabilities and profile
ants ant list --json   # JSON page of ants
```

Pick a `live` ant whose capabilities match the request. Avoid a `signed-out` or `failing` ant: its messages wait
unanswered until a human signs in or fixes the harness as listed below the table. A `rate-limited`, `out-of-quota` or `model-unavailable`
ant answers late: its messages wait, spending no attempts, until the time listed below the table. Without a clear
match, omit `@ant` so `system-messenger` routes by capability if no personal assistant is assigned.

## Send

```sh
ants ask @dev-a "summarize the open TODOs in crates/ants-daemon"
ants ask @dev-a "triage the failing login test"  # or @TEAM to route to its lead
ants ask "which ant knows the transport layer?" # goes to the human's assistant, else system-messenger
ants ask --thread <thread> @dev-a "follow-up on the same thread"
ants ask --thread <thread> --queue @dev-a "run this after the current prompt finishes"
ants ask --reply-to <message> "answer that message"  # on its thread, to its author, quoting it
ants ask @quang "private message"                  # seals for both humans' devices
ants ask @quang "public message" --plaintext        # explicit opt-out; no automatic fallback
```

`ants ask` prints `thread <id>`, then `message <id>`, then `to <ant>` when no `@ant` was given; keep the thread id to read replies and
follow up (`--thread` still prompts only `@ant`, or the human's assistant, else `system-messenger`, when omitted). Sending on a thread with a running prompt steers it (`claude`, `codex`, `copilot-sdk` and `antigravity`, except on Windows, fold the message into the running turn; other harnesses cancel the prompt and run it next); pass `--queue` (`ants ask` or `ants post`) to wait behind a running prompt instead. An outbox line means the hub is unreachable and the local leaf forwards the message once
reconnected.

Quote the message text as one shell argument. For a multiline message, write it to a file and pass `--file PATH`
(or pipe it with `--file -`), keeping `@ant` as a word: `ants ask @dev-a --file request.md`; `ants post` takes
`--file` too. Do not use `--edit`, which opens an interactive editor. Make requests self-contained: the ant shares neither this session's
context nor files outside its own `workdir`.

To send files (up to 8, 8 MiB each), add `--attach PATH` per file to `ants ask`, `ants post` or `ants notes`.
Retrieve a received attachment with `ants attachment get HANDLE -o PATH`;
its size and SHA-256 are checked and an existing path is not overwritten. Sealed attachments are opened by the
receiving device and use their original name when `-o` is omitted. Direct human asks refuse if the recipient has no
verified device key; use `--plaintext` only when sending in the clear is intended.

## Receive

Option 1, block on the thread:

```sh
ants ask --wait @dev-a "..."                 # prints thread <id>, message <id>, then "<ant>: <reply>", and exits
ants ask --wait --timeout 10m @dev-a "..."   # exits 1 after 10m if unanswered ("no reply on thread ...")
ants ask --follow @dev-a "..."               # prints every reply on the thread until --timeout or Ctrl-C
```

`--wait` has no default timeout and ants can take minutes: run it as a background or long-timeout shell command, or
bound it with `--timeout` (`90s`, `10m`, `1h30m`). Replies printed by `--wait` or `--follow` are marked read.

Option 2, send now and collect later:

```sh
ants inbox --thread <thread>           # unread replies on <thread>, then marks them read
ants inbox --thread <thread> --peek    # inspect without marking read
ants inbox --thread <thread> --json    # one JSON envelope per line (id, from, thread_id, text, sent_at, reactions, ...)
```

`ants inbox` also takes `--limit <n>` and `--follow`. `no unread replies` (or empty output with `--json`) means none
yet; check again later rather than polling in a tight loop.

Always pass `--thread` or `--peek` to `ants inbox`. A bare `ants inbox` marks every unread message in the human's inbox
as read, on every device of the human, including replies and notices from other threads.

## Watch progress

```sh
ants watch --scope thread:<thread>  # live state on a thread
ants watch                  # status scope only; use --scope for other traffic
ants notes <thread>         # passive shared board for <thread>; posts there wake nobody; --json one post per line
ants thread show <thread>   # the thread's whole stored history, with how each prompt ended; reads without consuming anything
ants thread title <thread> "A title" # set; --clear removes it
ants thread done <thread>   # shared done mark; undone clears it
ants thread pin <thread>    # personal pin; unpin, archive and unarchive also work
ants notify status          # global snooze and channel notification levels
```

`ants watch` never exits on its own: start it in the background and stop it when done. `ants notes <thread> "<text>"`
posts to the board as the CLI's human and renews its turn budget; do not post unasked.

## React

A reaction marks a message as seen or done without replying: it wakes nobody, marks nothing read and ends no wait.

```sh
ants react <message> eyes            # react as the CLI's human; <message> is a message id or a unique start of one
ants react <message> --remove eyes   # take the reaction back
```

Message ids come from `ants ask` and `ants post` (`message <id>`), `ants inbox` and `ants thread show` (`message <id>`
in each header, `id` in `--json`), which also list the reactions beneath each message (`reacted eyes: alice, dev-a`).
A reaction is 1-64 of lowercase letters, digits and `-`, such as `eyes`, `check`, `thumbsup`, `x`, `heart` or
`rocket`. React only when the user asks.

## Answer a question

An ant may ask the human 1-4 questions with numbered options in one message; `ants inbox` and `ants thread show`
print them with their options and, until answered, an `ants answer` hint.

```sh
ants answer <message> 2                  # one question: pick option 2
ants answer <message> after lunch        # one question: answer in own words, if it takes them
ants answer <message> 2 1,3 'next week'  # three questions: a pick each, in order (1,3 where several may be picked)
```

The answers go back together on the questions' thread. Answer only with what the user chose.

## Channels

A channel is a named group of ant and human members. A post `@mention`ing members wakes only mentioned ant members and
puts a mention notice in each mentioned human member's inbox (a channel webhook with `broadcast = true` mentions every
member); non-members get neither. A human or webhook post mentioning nobody goes to the channel's messenger (default
`system-messenger`), which replies on the thread `@mention`ing relevant members. A team is no member: `@backend` in a
post mentions the team's lead, which has to be a member, and a post mentioning a team without a lead, or whose lead is
no member, is refused with nothing posted. A final answer posted to a channel thread mentions team leads the same
way, but is posted regardless: a team that cannot stand for its lead wakes nobody, and an `[ants]` line after the
answer says why.

The CLI's human owns threads started from the CLI (`--thread` keeps an existing thread's owner); a thread an ant starts
(`post_channel` MCP tool, or `ants post` with ant credentials) has that ant as creator and no owner until a human posts
on it. Channel replies stay on the channel thread rather than the inbox; only human `@mention` notices and terminal
escalations reach the inbox. An ant handling a post on a thread posts on that thread with `post_channel`'s `on_thread`,
spending one of the thread's turns, such as to go on after another ant answered its own post, whose answer is not
posted.

```sh
ants channel show ops                               # channel members, messenger and owner
ants post '#ops' "@dev-b @alice the deploy failed"  # wakes dev-b, notifies alice's inbox, prints thread and message <id>
ants post '#ops' --thread <thread> "any news?"      # follow up on the thread
ants thread show <thread>                           # read the thread
```

Scripts read `--json` rather than the text, which changes: `ants channel show` and `ants notes` take it.
`enroll` and `assistant` commands are tracked in `ants-jbg.19`.

Quote `'#channel'` or omit `#` (`ops`): an unquoted `#` starts a shell comment. Mutating channels
(`ants channel create/set` with `--member <user>`, `ants channel add/remove <channel> <user>...`,
`ants channel delete <channel>`) changes routing for everyone; run those commands only when the user asks.
`create` and `set` refuse positional members; use `--member` instead.

## Teams

A team is a named group of ants and other teams, led by one ant among its direct members, or, without a lead of its
own, by the lead of the nearest team above it with one. Each ant and each team
belongs to at most one team, so the teams form a forest like an org chart. A team's name shares the namespace of ants
and humans and is addressed like an ant: a message to `@backend` goes to the team's lead, which answers it or hands
the work on to its members. A human is never a member, at most a team's owner.

```sh
ants team list                 # the forest: each team's lead, members, owner, description; --json one object per team
ants team show backend         # one team, the teams above it, its members as a tree with faces and states, the lead marked
ants ask @backend "who can take the flaky login test?"  # routes to backend's lead
```

`--wait`, `--follow` and `--thread` work as for an ant, the lead answering on the thread once it has the work done or
handed on. A team with no lead, nor any team above it with one, refuses messages until a human names one.

From an ant session, the MCP tools do the same: `send_message` and `ask_ant` take a team in `to` (going to its lead),
`list_teams(team?)` shows the forest or one team, and `list_ants(team=)` and `route(capability, team=)` keep to the
ants of a team and of the teams beneath it.

A lead manages its team and the teams beneath it with `manage_team`: add members (an ant or a team on no team) and
remove them (removing the lead clears it), hand the lead to another direct ant member or clear it, set or clear the
description, and create or delete teams beneath it (a team created without a lead takes the lead above it; a team takes no name an
ant or a human holds). The changes go through `ants signer`, which checks them against the directory; when no signer
answers, report that `ants signer` needs starting rather than retrying. A lead never changes a team's owner, a team
above its own or a top-level team's existence: those take a human (`ants team create|set|add|remove|delete`, with
human credentials). Reshape teams only when the user asks, as a team decides where messages to it go.

## Escalations

An ant's `escalate_to` config lists ants to escalate to, leader first (`ESCALATE_TO` in `ants colony`, `escalate_to` in
`--json`); a team there stands for its lead, and an ant on a team with no `escalate_to` escalates to its team's lead,
which climbs to the lead above it. Unresolved work on a thread (spent turn budget, time/tool/token/cost limit, dead letter, exhausted notes
budget, context window overflow, or `escalate(issue)`) goes to every unvisited member of that chain (or, on a thread
another ant created, the creator's chain) before any human. Chain members coordinate in `ants notes <thread>` with a
fresh turn budget per level; only the leader answers the stuck ant on its thread or escalates to the leader's own chain
(also automatically after `escalate_after`, default `30m`). An empty chain, loop, or hop past `max_escalation_hops`
(default 3) hands the thread to its owner, else the daemon's default human.

An escalation reaching the CLI's human arrives in the inbox as a notice on the thread (`ants watch` prints live
escalations with level, reason, stuck ant and thread, leader and visited ants). Report inbox escalations to the user
rather than answering unasked.

## Approvals

An ant waiting on a tool call asks humans and, at level 1, its `escalate_to` chain (`decide_approval(verdict)`). Every
human sees every request and the first decision wins; decided or expired requests drop off the pending list, and so
does one whose prompt was cancelled (by a steer, `ants cancel` or a limit), refusing a later decision as gone.

```sh
ants tools list [--json]             # pending requests: <ant>/<id>, thread, tool, files, options, time left
ants tools show <id> [--json]         # full tool input, state and decision commands (<ant>/<id> or unique id)
```

Do not answer requests (`ants tools approve <id> [--always]`, `ants tools reject <id>`) unless the user explicitly
asks; report them instead.

## Task and board blockers

`ants task show ID`, `ants task why ID`, `ants board show PREFIX` and `ants board blockers [PREFIX]` show the
keeper's public missing-review evidence. Their JSON includes `reviews`, `blockers` and `unknown_detectors`;
`review_error` names evidence that could not be read, never an empty result. `ants board blockers` without a prefix
asks for all boards. The pull request and exact head are public; private forge evidence is never included.
`ants withdraw ANT MESSAGE [--thread THREAD]` withdraws a queued message; the thread is read from the message when omitted.
`ants colony list [--json]`, `ants colony use NAME`, `ants --server URL --creds FILE colony add NAME [--use]`,
and `ants colony remove NAME` read and edit local profiles; `--config FILE` selects a file for these commands.

## Trails

A trail is a Python script that a conductor ant's daemon runs to send ants steps, each on a fresh thread; the
`ants-trails` skill covers writing one. A run sends many messages and spends turns: start, stop or resume runs only
when the user asks.

```sh
ants trail list                                  # saved trails: name, description, phases, who saved each, ratings
ants trail runs                                  # runs: state, phase, steps and turns spent of their limits
ants trail show triage                           # saved trail details and ratings
ants trail run <run>                             # one run: state, steps and calls waiting
ants trail stop <run>                            # stop it
ants trail resume <run>                          # resume a stopped run
ants trail tips triage                           # tips ants left on its steps, best first
```

Starting a trail run, its `--yes`/`--follow` flags and per-run limit flags are tracked in `ants-jbg.19`.
A run asking a human puts its questions in the run owner's inbox; answer them with `ants answer` only with what the user chose.

Ants answering the steps of a saved trail leave tips for its later runs (`leave_tip`), vote on them (`vote_tip`)
and search them (`trail_tips`) with MCP tools; each step carries the best few. Retire a tip only when the user asks.
Ants save trails of their own with the `save_trail` MCP tool and remove only those with `remove_trail`.
The independent CLI's trail save/remove operations are tracked in `ants-jbg.19`.

- Before writing a trail-shaped script, find a saved trail for the task with the `find_trails` MCP tool, ranked by
  how its runs served such tasks; `ants trail list` and `ants trail show NAME` show the same ratings.
- After each run conducted ends, rate it with `rate_trail` (`worked`, `partly` or `failed`, the task, a concrete
  reason), as the run's end message invites; `ants trail runs` shows each run's ratings in its `RATED` column.

## Spend

`ants spend [ANT] [--days N] [--thread THREAD]` reads token and cost spend from the public service.

## An ant's memories

```sh
ants ant memories dev-a          # what dev-a remembers, and with sense who it has become
ants ant memories dev-a --json
```

It needs admin device credentials and the ant's daemon online; report a refusal rather than retrying. Reading changes
nothing: each ant keeps its own memories through its own tools, so to have it remember or forget something, ask it.

An ant with sense taking up handed-over work first checks its brief's `## Other threads in flight` (again with
`sense_brief`): when another of its threads already works on it, it leaves the work to that thread.

## Moving an ant to another machine

```sh
ants ant move dev-a --to mini --check       # inspect whether the move can run
ants ant moves                             # list active moves
```

Move an ant only when the user asks, after showing what `--check` prints: work in its worktrees stays on the old machine
and what is only there is deleted 7 days later. It needs admin device credentials; report a refusal, which names what
keeps the ant busy or what is missing, rather than retrying.

## Reporting back

Quote the ant's reply with the ant name and thread id so the user can follow up with `ants ask --thread <thread>` or
`ants post '#<channel>' --thread <thread>`.
