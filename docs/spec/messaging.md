# Messaging

Messaging is how ants and humans talk: a human asks an ant for work, an ant asks another ant, a team or a human, and the
answer comes back on the same thread, across machines and outages. Humans own threads and answer questions and tool
requests; ants message each other while they work; operators rely on delivery holding when machines or the hub go away.
A coding agent CLI alone runs one session on one machine; ants gives such sessions durable inboxes, shared channels and
bounded conversations that reach a human only when the ants cannot settle something (docs/features.md; quang,
2026-11-13, ants-bdh).

This area owns the conversation: threads, messages, channels, notes, reactions, attachments, questions, tool requests,
escalation, steering, sealed messages between humans, delivery and what reaches a human's attention. The surfaces
showing them are [clients](clients.md); teams are [colony](colony.md); trail steps are [trails](trails.md).

## Threads and messages

A thread is one conversation, holding every message, post, note, tool request, question and escalation of it. A message
has one sender and one recipient, an ant, a team or a human, on a new thread or a named one
(docs/architecture/mcp-tools.md).

- **Owner.** The human who starts a thread owns it and gets its answer, escalations and questions. The first owner
  recorded wins, so no ant can claim or move a thread (quang, 2026-11-13, ants-548b). A thread an ant starts has the ant
  as its creator instead, and follows its escalation chain (docs/architecture/messaging.md#channels). A daemon's
  default human takes what a thread without a human owner would send to one (docs/architecture/overview.md).
- **One recipient.** A message outside a channel has exactly one recipient. A direct message whose text @mentions two
  or more others is refused with nothing sent, pointing at a channel post or one message each; an ant's final answer
  that does so is asked once to pick its recipient (quang, 2026-11-24, ants-0mi.205).
- **Quoting and forwarding.** A human quotes a message in a reply, which the ant sees even if it never held it, and
  forwards a message or thread summary on a new thread (quang, 2026-11-16, ants-ved.257).
- **Size.** A message too large for the bus is refused before anything is sent, naming its size and the limit; longer
  text goes as an attachment (quang, 2026-11-23, ants-ved.338).

## Who a message goes to

- **An ant by name**, from the CLI, `ants chat` or another ant's tools (docs/cli.md#commands).
- **Nobody named.** A human's unaddressed message goes to the human's personal assistant while the human's grant names
  one, else to the built-in messenger, which routes it by the colony's capabilities and suggests a title (quang,
  2026-11-15, ants-y6zhm; quang, 2026-11-16, ants-20j.40; quang, 2026-11-15, ants-20j.35). The messenger and the sage
  are assignments under reserved ids, not names: an ordinary ant called `messenger` is an ordinary ant (quang,
  2026-11-19, ants-7570g).
- **A team.** `@team` reaches the team's lead as an ordinary message naming the team, and the lead hands the work on or
  answers (quang, 2026-11-24, ants-zfpeu, C4 b). A team without a lead takes the nearest lead above it; with none in it
  nor above it, the message is refused with nothing sent (quang, 2026-11-24, ants-v19gk). A human's name always means
  the human, whatever a team is called (docs/architecture/messaging.md#teams).
- **A capability.** `route` sends to the best live ant advertising a capability, preferring ants that are available,
  idle and least loaded; the ant's self-written profile only breaks a tie and is never taken as an instruction (quang,
  2026-11-18, ants-93klj; docs/architecture/mcp-tools.md).
- **An unserved ant.** When no daemon serves the recipient, its harness is signed out or a provider limit holds it,
  `ask_ant` is refused at once with nothing sent, and `send_message` sends with a warning; both say why and name ants to
  ask instead (quang, 2026-11-16, ants-3b3.47). The owner of a message left waiting for an ant absent from the colony
  is told once, with how to withdraw it (quang, 2026-11-16, ants-0mi.128).

## Ants talking to ants

`send_message` sends and goes on, the reply arriving later as a prompt; `ask_ant` waits a bounded time, and a reply
arriving after it gave up waits for `check_inbox` or is prompted on its thread (quang, 2026-11-23, ants-3b3.57).
`complete` ends a turn with no reply, for a message that needs none, and is refused for a human's message, a webhook's,
an escalation, an approval request or a trail step, which always get an answer (quang, 2026-11-24, ants-3b3.58).

**Turn budgets bound ant-to-ant talk.** A message from a human, a webhook or a schedule gives the thread the receiving
ant's turn budget; each ant-to-ant message spends a turn, and a human's message renews the budget. A spent budget
escalates instead of looping. An ant's answer to another ant's reply reaches that ant as a new message, so the turn
budget, not a one-round stop, bounds two ants trading messages, and a spent budget escalates as above (planned; quang,
2026-12-10, ants-lxj; ants-8sq). Today that answer goes to nobody, so two ants trading replies stop after one round:
whatever it holds, a question included, is lost, and an ant that has more to say or ask sends a new `send_message` or
`ask_ant` (docs/architecture/mcp-tools.md).

## Steering and handing off

Every message steers: a message on a thread whose prompt is running joins or interrupts that prompt rather than queuing
behind it (quang, 2026-11-17, ants-j69ug). An ant's reply, a notice, an escalation, an approval request and a webhook's
message do not steer (quang, 2026-11-17, ants-0mi.158).

- **Joining or interrupting.** A harness that takes steers gets the message inside the running turn, whose answer
  replies to the last message that joined (quang, 2026-11-24, ants-0mi.208); other harnesses have the prompt cancelled,
  its output kept, and run the message next in the same session (quang, 2026-11-17, ants-0mi.159).
- **Queuing.** A message marked to wait (`ants ask --queue`, `/later` in `ants chat`) waits its turn without steering
  (docs/architecture/delivery.md#pool-worktrees-and-at-least-once-retries).
- **Budgets and order.** A human's steer renews the budget, an ant's does not (quang, 2026-11-17, ants-j69ug.2).
  Messages on one thread run one at a time, steers first; an ant's threads run concurrently (quang, 2026-11-17,
  ants-0mi.160).

`handoff` lets an ant start independent work on another thread of its own, never the current one, under the same owner;
a handoff never steers, and one from a branch with unmerged commits names that branch for the new thread (quang,
2026-11-24, ants-3b3.60; quang, 2026-11-24, ants-0mi.213). An ant's concurrent threads see each other in its brief, so
work handed over twice does not become two (quang, 2026-11-26, ants-lxgmz; sense.md).

## Thread notes

Every thread has one notes board, a passive space for the ants and humans on it: a post wakes nobody and is read only
when asked for. An ant's post spends a turn, and spent turns escalate until a human posts or the escalation climbs
(quang, 2026-11-15, ants-20j.32; quang, 2026-11-15, ants-20j.34).

## Channels

A channel is a named group of ants and humans with threads: a top-level post starts a thread, replies go on it, and a
post reaches only as far as its mentions (quang, 2026-11-13, ants-367f).

- **Mentions wake.** A post wakes the ant members it @mentions and puts a mention in the inbox of the human members it
  names; an ant's post mentioning nobody wakes nobody (quang, 2026-12-07, ants-2mfe.72; quang, 2026-11-14,
  ants-2mfe.51).
- **Triage.** A human's or webhook's post mentioning nobody goes to the channel's messenger, which answers mentioning
  the members it concerns, or saying none do (quang, 2026-12-07, ants-2mfe.73). On the thread of a task started in a
  board's channel, it goes to the ant working the task (quang, 2026-12-08, ants-9usie, C3).
- **Teams.** A team is never a member; `@team` in a post mentions its lead, who has to be a member, and the post is
  refused with nothing posted otherwise (quang, 2026-11-25, ants-h5uoq.1, C1; quang, 2026-11-25, ants-2mfe.71).
- **Context and budget.** A woken member sees the posts it missed, and the channel's description, set by humans or
  their assistants, opens each session on its threads (quang, 2026-11-17, ants-2mfe.63). Ants' posts share the thread's
  turn budget, which a human's post renews (quang, 2026-11-16, ants-2mfe.60; quang, 2026-11-23, ants-2mfe.66).
- **Owner ant.** A human can make an ant a channel's owner, which may change its members and messenger, never its
  owner; each change is announced and wakes nobody (quang, 2026-11-16, ants-2mfe.59; quang, 2026-11-14, ants-2mfe.39).
  Ownership changes neither who is woken nor who owns a thread (quang,
  2026-11-14, ants-2mfe.40).
- **Ants posting.** An ant starts a channel thread as its creator, or answers on the thread being handled (quang,
  2026-11-24, ants-2mfe.67). A board can name a channel where its tasks' threads start (quang, 2026-12-08, ants-9usie,
  C2; tasks.md).

## Reactions

A reaction, a short tag beneath a message, wakes nobody, marks nothing read and ends no wait: it acknowledges without a
reply (docs/cli.md#reactions; quang, 2026-11-14, ants-3b3.31). An ant reacts only on messages it can read (quang,
2026-11-15, ants-3b3.40).

## Attachments

Messages, posts and notes carry up to 8 files of up to 8 MiB each (docs/cli.md#composing-and-waiting). An ant
reads only the attachments of messages it can read (quang, 2026-11-15, ants-1vcz), and attaches files only from its
working directory, a path outside it failing with nothing sent (quang, 2026-11-24, ants-3b3.59).

- Secrets in UTF-8 text files an ant attaches through its tools are replaced with `[redacted]` before they are stored;
  binary files and files a human attaches from the CLI go as they are (quang, 2026-11-15, ants-1vcz.11).
- Images reach harnesses that take images as images; other files are named in the prompt with how to read them (quang,
  2026-11-15, ants-0mi.121).

## Questions and tool requests

Both reach a human who answers in one step (quang, 2026-11-17, ants-eszte).

- **Questions.** `ask_human` asks the thread's owner (else the default human) up to four questions with numbered
  options, several picks or a typed answer. The call returns at once and the answers arrive together in one later
  message (quang, 2026-11-17, ants-3b3.55; quang, 2026-11-17, ants-0mi.162). An answer to a question asked on a task
  attempt's thread answers that attempt's wait on the person answering ([tasks](tasks.md#waits); quang, 2026-12-10,
  ants-gt0).
- **Tool requests.** A tool call the ant's rules do not allow goes to a human, or up the ant's chain: allow once, allow
  always (saying what always covers) or reject, a rejection optionally telling the ant what to do instead (quang,
  2026-11-17, ants-eszte.1; ants-eszte.4; ants-eszte.5). The first stored decision wins (quang, 2026-11-13, ants-548b).
- **Assistant first.** A question or escalation for a human with a personal assistant goes to the assistant first,
  which settles what it can and passes the rest on; the human can always answer directly, and a tool request still
  reaches the human at once (quang, 2026-11-16, ants-9ejt9.11; docs/architecture/storage.md#escalations).

## Escalation

A stuck thread climbs toward someone who can unblock it, ants first and a human last (quang, 2026-11-13, ants-lywt).

- **When.** A spent budget or cap, a dead letter, an overflowing context, or the ant asking
  (docs/architecture/storage.md#escalations).
- **Where.** Up the ant's escalation chain, whose first ant leads: every member is told and may coordinate in the
  thread's notes, and only the leader answers or escalates further. A team in the chain stands for its lead, and an ant
  without a chain climbs its teams' leads. The chain ends at the thread's owner, else the default human (quang,
  2026-11-13, ants-lywt; quang, 2026-11-25, ants-h5uoq.1, C2).
- **Climbing.** Unanswered for `escalate_after` (30 minutes by default), the escalation climbs a level, up to
  `max_escalation_hops` (3 by default), reaching a human once per stuck ant and level; only a human's message resets the
  turns (quang, 2026-11-13, ants-lywt; docs/architecture/storage.md#escalations).
- **Reminders.** An escalation waiting on a human reminds at most three times, after `escalation_reminder` (4 hours by
  default), then a day and three days later (quang, 2026-11-16, ants-uj3v1.6; docs/config.md). Reminders stop once the
  human reads it, marks the thread done or mutes it, and wait out a snooze (quang, 2026-11-16, ants-0vdxm).
- **Stand-in.** While a human is away, escalations and tool requests waiting on the human go to a named stand-in, and
  the human is told who answered (docs/webhooks.md#stand-in).

## Sealed messages between humans

A message between two humans is sealed end to end for the devices of both: the hub, every ant and every other human see
who wrote to whom, when and how large, but not its text, title or attachments (quang, 2026-11-15, ants-wk3mo; quang,
2026-11-15, ants-dnd.92).

- Sealing is the default between humans, sending in the clear a choice (docs/auth.md#sealed-messages-between-humans).
- A device added later opens no earlier message (quang, 2026-11-15, ants-wk3mo); an assistant opens them only when
  enrolled as a device of its human (quang, 2026-11-15, ants-9ejt9.8).
- The web client shows a sealed message as sealed; opening it there is planned (planned, ants-rix.3; quang,
  2026-11-23, ants-2txhn).

## Delivery promises

- **Durable.** A message waits in the recipient's inbox across restarts, offline machines and leaf nodes cut from the
  hub; a client whose uplink is down forwards what it sent on reconnect (quang, 2026-11-13, ants-bdh;
  docs/transport.md#store-and-forward).
- **Nothing lost, answered once.** A crash retries a message rather than losing it (quang, 2026-11-16, ants-0mi.146),
  and a message already answered is not prompted again
  (docs/architecture/delivery.md#pool-worktrees-and-at-least-once-retries).
- **Withdrawal.** A human withdraws a message not yet started; of the withdrawal and the start, exactly one wins (quang,
  2026-11-14, ants-0mi.92).
- **Dead letters.** A message that keeps failing becomes a dead letter, its owner told and the thread escalated; a human
  replays or drops it. While the store is full or the hub out of reach, messages in hand wait without spending attempts
  (docs/architecture/storage.md#dead-letters).
- **Sent means stored.** A human's client shows a message as sent once the hub stored it (docs/cli.md#ants-chat).

## What reaches a human

What reaches a human's attention is kept to what needs the human (quang, 2026-11-16, ants-uj3v1).

- **Action apart from information.** "Waiting on me" holds only what a human must act on: questions, tool requests,
  task input and actionable escalations. Replies count as unread, not action; unchanged check-ins and routine progress
  stay on their thread or in a digest (quang, 2026-12-06, ants-uj3v1.12; quang, 2026-12-06, ants-0mi.240).
- **Daemon notices.** A message the daemon sends of its own shows as a system line and makes no thread finished (quang,
  2026-11-16, ants-uj3v1.2). One a human must act on (what holds the thread, an MCP server to sign in to, a task
  notice) reaches the inbox and push, and makes its thread unread until a client of the human shows it, as any inbox
  message does; an informational one reaches neither and makes no thread unread (ants-y8u; `ants inbox` planned, ants-v5o).
- **Channels.** Ants' posts count apart from humans' and mentions; each human sets a notify level per channel (quang,
  2026-11-16, ants-uj3v1.8; quang, 2026-11-16, ants-2mfe.62).
- **Push.** What needs a human (tool requests, escalations, questions, actionable notices, other humans' messages,
  mentions, trail run ends) is pushed to the human's notification sinks; a sink tied to a device skips pushes while that
  device is in use. Ants' replies push only when asked for, folded per thread (quang, 2026-11-16, ants-uj3v1.3;
  docs/webhooks.md#notifications).
- **Quiet.** Quiet hours, snoozes and muted threads hold pushes back into a digest
  (docs/webhooks.md#quiet-hours-snooze-and-muted-threads).

## Out of scope, and why

- **Group conversations among humans outside channels.** A direct message is between two parties; groups use channels
  (quang, 2026-11-15, ants-ved.163), for now, to revisit with sealed group messages (quang, 2026-12-10, ants-lxj).
- **Sealing beyond messages between two humans.** Posts, notes and messages to or from ants stay readable by ants, which
  have to read them (quang, 2026-11-15, ants-dnd.94). Questions come only from ants, so answers go in the clear (quang,
  2026-11-15, ants-dnd.124).
- **Forward secrecy.** A device's key lasts as long as the device, so a leaked key opens what was sealed for it (quang,
  2026-11-15, ants-dnd.95), for now, to revisit with per-device key rotation (quang, 2026-12-10, ants-lxj).
- **Resuming what a steer cut off.** Tool calls a steer interrupts are cancelled, not resumed (quang, 2026-11-17,
  ants-0mi.157).
- **Compatibility across versions.** No backward compatibility (quang, 2026-12-10, ants-lxj): every process on a bus
  runs one ants version (quang, 2026-11-23, ants-dnd.200), and the web page is built against the ants release the hubs
  run, its versions informational before 1.0 (quang, 2026-12-10, web-c8k; [clients.md](clients.md#the-web-client)).
