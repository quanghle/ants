# Asking a standing change request's reviewer again

Planned for ants-93y. [Reviews and rulings](../spec/tasks.md#reviews-and-rulings) governs the decision (ants-93y.1).
A forge holds a pull request until each reviewer who asked for changes answers again. The board's policy asks one
reviewer per aspect and never looks at who that is, so a round can end approved while the merge stays blocked.
A review wait at a new head therefore asks the policy's reviewers and each reviewer whose request still stands.

[Missing first reviews](first-review.md) stay a separate decision. A standing request still ends their episode and
suppresses automatic dispatch: only the author's explicit wait says the answer is ready. A push alone asks nobody.

## Evidence

`ForgePull.reviews` is enough. No field is added to the forge contract, and no provider release comes first. Its
meaning in [the contract](forge-waits.md#state-types-and-kv-keys-ants_protoforge-tracked-in-ants-snm) becomes a
guarantee of the provider:

- It holds the latest effective verdict of every reviewer, uncut, written in one value with `head` and `blockers`. A
  dismissed verdict is left out. A cut `body` cuts no entry.
- On an open pull, an entry whose `verdict` is `changes` blocks the merge, whatever its `sha`, until that reviewer's
  next verdict or a dismissal. No other entry blocks as a change request. An `approve` entry does not prove that the
  approval counts.
- `sha` is the head the reviewer read, in full. A verdict is accepted only for the head current when it is posted.

Anthub already does this: `latest_reviews_in` in its `src/pulls.rs` selects each author's last verdict without a limit,
`read_pull` in `src/forge_state.rs` reads it in the transaction that computes the blockers, and `review_blockers` blocks
on the same rows. It has no dismissal today; whether to add one is hub-piy, so nothing here may depend on it.
**hub-n2s** pins the guarantee with provider tests and its docs.

A request **stands** at head H when the pull is open at H and an entry is `changes` with another full `sha`. One made
at H itself is the author's to answer: nobody is asked, and the forge's notice has told the author. It blocks the merge
all the same, so [the wake](#how-the-authors-wait-ends) names it too. Since a verdict names the current head, a record
at H holds every request that can stand at H. The set only shrinks while H is the head, so an older record of H can ask
for one review too many but never miss one.

| Record | Standing requests |
| --- | --- |
| At H, active source, open, full object IDs | Known, possibly none |
| A `changes` entry whose `sha` is not a full object ID | Unknown for that reviewer, known for the others |
| No announcement, no pull, another head or source | No round: the wait is refused, as `review_head` does today |
| Pull request off the colony's forge | Not read: the policy alone, with no notice |

The third row stays a refusal because the policy's reviews cannot be planned either without the author and last pusher.
The author learns of it at once and repeats the wait. As the spec says, evidence can be unknown only once the forge has
published the pull at that head with both. Never read `blockers` text for this, and never take unknown for none.
`review_status.changes_requested`, once published (hub-stq), is computed from the same entries and adds nothing.

## Identity

`ForgeReview.reviewer` is a qualified `ForgeMember`. Resolve account renames, then take its local user as
`forge::local` does: a member of another account is no user of the colony, whatever its name.

One re-review exists per task, pull request, head and reviewer. It is a child of the task, of kind `review`, reused over
later heads by `ReviewAsked` as a policy review is, so each head's ask and verdict stay in one log. Also as for a policy
review, one closed as failed is not reused: a later head gets a new child. Three fields are added to the task records in
`ants-proto`, all omitted when empty (**ants-93y.3** adds them):

- `ReviewOf.standing: Option<ForgeMember>`: the reviewer whose request this child asks about. Its `aspect` is
  `re-review`, for people to read. Every lookup of a policy aspect (`review_for`, `verdict_at`, `verdict_for_target`
  and `aspects` in `first_review.rs`) skips a child with `standing`, so a policy aspect of that name cannot match it.
- `Wait.standing: Vec<ForgeMember>`: whom this round asks beyond the policy.
- `Wait.gaps: Vec<ReviewGap>`: what this round does not ask, each a policy aspect or a `ForgeMember` with a reason: an
  aspect with no eligible reviewer, a standing reviewer who cannot be asked, or one whose evidence is unknown.

The keeper alone sets the last two, in the write that arms the wait and pins `on`, and replaces whatever a request
carried. The wait needs them because the author's daemon judges the round from the task log, without forge evidence.
The children are appended after the wait. Without the list, a round whose policy reviews were already approved at H
would fire before the re-review exists.

## Planning a round

In `Keeper::review_request`, after `review_head`:

1. Read the standing requests of the record that gave the head.
2. Plan the policy (`Round::plan_with`), giving it the standing members that [team rules](#team-rules) prefer.
3. Keep each reviewer who has an open re-review at H, whatever changed since it was asked. Drop each other one who has
   a policy review at H, open, closed or about to be opened. That review answers for both. If it closed on the board
   alone, the wake below still names the request.
4. Split the rest into those who can be asked and those who [cannot](#a-reviewer-who-cannot-be-asked).
5. Store the first group in `Wait.standing`, sorted, and the second in `Wait.gaps` with the unknown reviewers. Check the
   round for cycles with the children of the first group included.
6. An aspect with no eligible reviewer goes to `Wait.gaps` when step 5 found somebody to ask. When it found nobody,
   the wait is refused with every reason, as today.

A follow-up on the armed wait plans only the aspects outside `Wait.gaps`, so a recorded gap never ends the round.
`Keeper::review` runs one as soon as the wait is stored and at each repair, and turns every obstacle into `CannotFire`.
The gaps stay as they were when the wait was armed. If another aspect loses its reviewer later, the wait still ends as
`CannotFire` with the reason, as today, and the author's next wait records that aspect as a gap by step 6. An aspect
that gains a reviewer is asked at the next wait too.

The reply to `task_wait` lists the gaps, so the author knows of them as the round starts and not only as it ends.

`follow_up` then creates or renews one child per listed member, after the policy's children, by the same guarded
append. Its title reads `Re-review by NAME of TASK: TITLE`. Its body names the commit the request was made at, asks
whether it is answered at H, and says that only this reviewer's verdict on the pull request clears it. Reassigning
the child changes who is due for it, not whose verdict clears it: the standing member's verdict still closes it.
Its assignment does not make it another policy aspect when it is reassigned to a policy reviewer.

A round on a later head runs the same steps on that head's record. A second wait at the same head shares the round:
open children cover, closed ones keep their verdict. A push during the wait wakes the author to ask again, as today.

**Late evidence.** While a review wait is armed, a forge pass that sees its pull change calls `Keeper::review` for the
task. `follow_up` asks the members of `Wait.standing`, unless the round has [moved](#the-rounds-pull-request), and any
other the record at H now names. It adds and never removes. Such a child carries the wait's `set_at` as its `round`,
which is how the wait counts it. If the wait fires first, the member is asked at the author's next wait.

**A re-review nobody needs any more.** Without a rule it would stay due to its reviewer until the parent closes: neither
the forge pass nor `check_review_result` accepts a verdict on a child whose head is not the pull's. The keeper closes
an open child with `standing` as failed, with the reason `no longer needed:` and why, in three cases:

| Case | Decided |
| --- | --- |
| Its pull request is closed or landed, or is no longer the one `review_target` gives | Follow-up; forge pass if no wait is armed |
| A record at the current head H shows that the member's request does not stand | Forge pass and follow-up |
| Its head is not H, and the armed wait at H does not select its member | Follow-up |

The second covers a member who approved H, asked for changes again at H, or had the request dismissed. A verdict of
theirs at the child's own head closes it by that verdict instead, even when the pull is closed or landed in the same
pass. The third covers a member whom the policy picked at H, or who can no longer be asked. It needs a plan, so until
the author waits again the child stays open. Unknown evidence and a missing record close nothing.

A follow-up first asks the wait's own members and only then closes, and neither path closes the child of a listed member
before it is renewed to H. Otherwise a member approving H between the two writes would leave the round waiting for a
child that never comes. `stale_pull_request` skips children with `standing`: a re-review never moves to another pull
request. No case takes back a question asked at H unless its request is gone, and a request that is gone cannot stand
at H again. Only a pull request linked again, or a branch moved back to an older head, can meet such a closed child,
which then needs reopening like any failed review.

### Team rules

A team rule picks a member whose request stands over any other, so that one review serves both (quang, 2026-12-25,
ants-93y.1). `Round::for_aspects` gets the standing members as local users and ranks the eligible peers of a team rule
by: a standing request, then kept from before, then the fewest open reviews, then the name. With no standing member in
the team, it plans as it does today.

Its first loop runs before any ranking and keeps the reviewer of an open child whichever head that child is from. For a
team rule it now depends on the child's head:

| The rule's child | Its reviewer |
| --- | --- |
| At H, open with a reviewer, or closed with a verdict | Kept, as today. A standing member gets a re-review |
| From an older head, open, its reviewer standing and eligible | Kept |
| From an older head, open, another eligible member standing and free | That member, even over a live attempt |
| From an older head, open, no such member | Kept, as today |
| From an older head, closed or open in the pool, or none | By the rank above |

A member is free when no named rule and no other aspect of the round has them. So the named rules are settled before a
team rule gives up its open child, and a rule whose standing member is taken falls back to keeping its reviewer. The
change of reviewer is the `reviewer` of `ReviewAsked`, which already releases the old reviewer's attempt: that attempt
was reading a head that can no longer merge. Named rules and pooled reviews at H stay as they are.

A standing member who is not eligible is skipped here and goes through step 4 like any other, so the report names them
and the aspect goes to the next in rank. Of several standing members, each team rule takes one, in policy order, and
step 3 leaves the others for re-reviews that cover no aspect.

Two kinds of standing member are not given to the rule, because they are already asked apart from the policy: one with a
re-review at H on the round's pull request, and, in a follow-up of a round that has not moved, one in `Wait.standing`.
Otherwise a load that changed after the wait was armed
could move the aspect from the member it was planned for to one who also gets a re-review. If the rest of the rank still
picks such a member, they hold both, and one verdict on the forge closes both.

## How the author's wait ends

`verdict_for_target` selects the policy's children, except the aspects in `Wait.gaps`, and the children with
`standing` at the wait's head and on the [round's pull request](#the-rounds-pull-request) whose member is in
`Wait.standing` or whose `round` is this wait's. A listed member with no child yet keeps the round open, unless the
round has moved. The wait fires when every selected child is closed, or at the first that asks for changes or fails. The
rule that reviewers of a round are distinct stays on the policy's children.

A verdict on the forge closes the child as it closes a policy review. If the request is dismissed during the round, the
child closes as `no longer needed: the change request was dismissed`. A policy review of that member stays open. The
author's wait then fires through the existing rule, and its line carries that reason, so it does not read as a review
that failed. That may cost the author one turn while policy reviews are open. It is rare and needs no third kind of
ending. The next wait shares the policy reviews still open and does not list the member, so the closed child holds
nothing back. A child closed at an older head is outside the wait and wakes nobody.

**What the wake says.** A user's daemon cannot read the forge's state
([colony-blockers.md](colony-blockers.md#problem-and-invariants)), so the keeper adds this. When it applies a
`WaitFired` to a review wait, whatever the outcome, it reads the pull and puts these lines before the verdicts, where a
cut output keeps them:

- each reviewer whose request stands at H, with why: not asked and the reason, or asked and what the board says, such
  as `approved on the board only: post the verdict on the pull request`;
- each reviewer whose request was made at H itself, in the round or not: `asked for changes at this head: answer them
  and push a new head`, or the board-only line above if the board holds their approval of H. No re-review is made for
  them. This replaces any stored gap for that reviewer, including a foreign reviewer or the head's last pusher who
  could not be asked before. A request still at an older head retains its gap and remedy. Without the current-head
  line, a round of approvals would read as ready to merge while an outsider's request blocks it;
- each reviewer whose evidence is unknown, or all of them when the record is gone, at another head or its announcement
  is stale;
- each aspect in `Wait.gaps`, with its remedy.

They name the time the forge's record covers, since a verdict given a moment ago may not be in it yet.

For the same reason the author's daemon must not read the forge to find the round's pull request. `on_review` does so
today when the task links two pull requests or more. **ants-0cv** (#575) ends that: the keeper records the pull request
in `Wait.review_target` as it arms the wait. `standing` and `gaps` join it, written by the same keeper write.

### The round's pull request

A round can move while its wait is armed: its pull request closes unlanded and another linked one is open at H, or a
newer one at H is linked. The follow-up then moves the policy's children to the pull request `review_target` gives, in
the same round. A re-review stays behind, since its question is about the pull request its reviewer blocked.

The author's daemon takes the round's pull request from the first of these that exists:

1. the policy's children of this wait's round at its head, as `verdict_for` chooses among them in #575;
2. `Wait.review_target`;
3. the latest link.

A child with `standing` never supplies it, so `verdict_for` skips such children there. It carries the wait's round too,
and one left behind would otherwise hold the round on a pull request with no policy review, until the deadline.

The round has moved once its pull request is not `Wait.review_target`. The keeper compares the one `review_target`
gives. From then on `Wait.standing` and the members in `Wait.gaps` count for nothing: they are about the pull request
the wait was armed on. Who stands on the new one comes from its own record at H, as late evidence. The aspects in
`Wait.gaps` stay gaps. The wake reads the record of the round's pull request.

A follow-up moves the policy's children first, then asks, then closes the re-reviews left behind, so that their close
cannot end the round. If every aspect is in `Wait.gaps`, no child can carry the move. The follow-up then ends the wait
as `CannotFire`, saying that the pull request under review changed and to wait on review again.

## A reviewer who cannot be asked

| Reviewer | What happens |
| --- | --- |
| Held, at its cap, offline or silent | Asked. Its own clock stalls and the lead's digest names it |
| Task dispatch off (`dispatch = false`) | Not asked: reported |
| Retired, or no ant or human of this colony | Not asked: reported |
| The task's worker, the pull request's author or the last pusher of H | Not asked: reported |

The keeper decides the last three rows itself. Its `disabled_reviewers` (ants-6h6) reads an ant's colony entry by exact
key for `dispatch`, and a missing entry means on. Give it the standing members too, and add no other permission.
`is_ant` and `is_human` tell the second (a revoked ant has no identity record), the task and the pull tell the last.
Unlike a policy aspect, whose review goes to the board's pool when its reviewer has dispatch off, a re-review is never
pooled: nobody else can clear the request.

Nobody is asked instead. The other reviews go ahead, and the author reads the reason in the reply to `task_wait` and
in the wake.

**For the lead**, the keeper keeps an `unasked` entry in the task's private `first_review` record: an episode ID, when
it began, pull request, H, its own alert receipts, and what this round could not ask:

- each standing reviewer who was not asked, with the reason;
- each policy aspect with no eligible reviewer, with its remedy, whenever the record at H has a `changes` entry. Such an
  entry ends the first-review episode, even when it was made at H, so nothing else would tell the lead. With no such
  entry the aspect stays with that episode.

The entry is written by the plan, before the wait is answered, so a refused wait reports too. `project` turns it into a
`ReviewBlocker` with cause `reviewer_unavailable`, beside that of the first-review episode; neither ends the other. It
reaches the blocked-work views, the digest and the blocker ledger as a missing first review does, with three
differences:

- An entry alerts the board's lead at once from when it first holds an unasked reviewer, and lists its aspects too.
  The spec's ten minutes are for a missing review, and here the reviewer is known and cannot answer. Each later lead
  in the chain follows after one more `escalate_after`, as for a stall, or never when that is unset. The clock is the
  server time since that moment, computed when read, so no pass writes to advance it. `claim`, `project` and
  `review_tier` skip the threshold for such an entry, and keep doing so if its last reviewer's line ends first.
- An entry that has held only aspects is a missing review: it is shown and alerted only after more than ten minutes of
  verified time, with the accounting, threshold and tiers of the first-review episode unchanged. Its time starts with
  the entry. If an unasked reviewer joins it, the rule above applies from then, and no lead already alerted hears again.
- The episode is per task, pull request and head. A changed reason, reviewer or aspect updates the line and alerts
  nobody again.

A reviewer's line ends when the request no longer stands or the reviewer is asked. An aspect's line ends when it has an
eligible reviewer or no `changes` entry is left. The entry ends with its last line, or when H is no longer the head or
the pull is closed or landed. The next safe action follows the reason:

| Reason | Next safe action |
| --- | --- |
| Dispatch off | Turn it on |
| Last pusher of H | Another member pushes a new head |
| The task's worker | Another ant takes the task |
| Foreign | Ask them on the pull request: they can still answer there |
| Retired | Dismiss the request where the forge allows it. Otherwise the lead may decide on a replacement pull request |
| The pull request's author | Not expected: Anthub refuses an author's own verdict. Ask who runs the forge |
| Aspect without an eligible reviewer | Set a named alternate or add an eligible team peer |

A replacement pull request drops a live objection from view, so it is never the first advice for someone who can still
answer. The report says that its description must link the unanswered request, for its reviewers to see.

Each forge pass compares the entry with the evidence and writes only a change or, for aspects alone, their verified
time. Nothing retries. If a reviewer's reason goes away while the author's wait is armed, the late-evidence rule asks
them. An aspect is asked at the author's next wait.

A lead who reassigns a re-review cannot clear the request that way: `check_result` takes a verdict on a child with
`standing` from that member alone. Its rule that a round's reviewers are distinct compares policy children only, as in
the wait: a member may hold a re-review and a policy review at H when the policy changed in between, and one verdict of
theirs on the forge closes both. A failed re-review at H needs an authorized reopening, and a repeated wait at H is
refused naming it, as for a policy review.

## Restart, races and holds

The round's state is all in the task log. A keeper that stops after arming the wait finds the list in it and appends
the children still missing: `review_all` already revisits armed review waits. A lost append rereads the log and plans
again. A request that goes away before its child exists still gets the child, which the next forge pass closes as no
longer needed. The report to the lead is written conditionally on the record's revision, and its episode ID is derived
from the task, pull request and head, so a repeat after a restart finds it.

Board pause, milestone focus, depth and a board without a policy apply to the round as today. Re-reviews never
approve, arm or merge, and never ask for a review the author did not request.

## Surfaces

- `ants task show`, the `task` tool, `ants chat` and the web client show the child under its parent as any review,
  with `re-review by NAME`. JSON carries `standing` on the review, and `standing` and `gaps` on the wait.
- The digest's heading `First approval missing:` becomes `Reviews missing:`, as it now holds both causes.
- An author who parks on the pull request instead is already woken by, or refused over, the forge's `asks for changes`
  blocker. When that request was made at another head, the text adds: `wait on review to ask them again`.
- `docs/tasks.md` and `contrib/skills/ants-tasks` say that a review wait at a new head asks these reviewers too, so
  authors file no re-review by hand.
- No new command, MCP tool, admin order, doctor check or setting.

## Order of work

Nothing here waits for a release. `ants-93y.3` changes the two task records, the keeper and the texts in one pull
request, and states the `reviews` guarantee on the field in `ants-proto`. Anthub serves that guarantee now, so hub-n2s
can land before or after it. The read of `dispatch` has landed (ants-6h6). ants-0cv lands first, for
`Wait.review_target`. The colony's keepers and daemons upgrade together: an older daemon would judge a round by the
policy alone, which is today's behavior.

## Tests

Keeper tests, on decoded forge records:

- A request by a reviewer outside the policy, with the policy's reviewer approving first: the wait stays armed.
- A request by the policy's own named reviewer: one review. Closed on the board alone, the wake names the request.
- A team rule, one member standing: they get the aspect over the member kept from before and over the least loaded, with
  one review and no re-review. Dispatch off, or the last pusher: skipped and reported, the aspect to the next in rank.
- Two standing members of the team: one aspect, one re-review. The loads swap between the wait and its follow-up, or the
  keeper restarts there: the same two children. The one kept from before is one of the two: they keep the aspect.
- A team child open from an older head with another member, with and without a live attempt: it moves to the standing
  member once, the attempt released. Open or approved at H: it stays, and the standing member gets a re-review.
- The team's standing member is also named by another rule: that rule has them, and the team's open child stays.
- Two standing reviewers and one request made at H: two re-reviews, none for the third.
- Three heads with changes asked at each: one child per reviewer, asked three times.
- Policy reviews already approved at H before the wait: no firing between the wait and the child's append.
- A request replaced by an approval, and one dismissed: closed by verdict, and closed as no longer needed, the wake
  giving that reason and the next wait sharing the open policy reviews.
- A re-review open at H1, then H2 pushed: the reviewer approves H2, or asks for changes there, before the author waits:
  closed on the forge pass, nobody woken. The policy picks them at H2, they pushed H2 or have dispatch off: closed at
  the author's wait. They approve H2 between the wait and the renewal: renewed, then closed by that verdict.
- Pull requests 1 and 2 linked, both open at H, the wait armed on 2 and A's re-review there approved. 2 closes unlanded:
  the policy's reviews move to 1, A is not asked there, and the wait fires once they close. The same with A's re-review
  still open: closed after the move, without firing. The same with A listed but not yet asked: no child is made.
- That move with a request of B standing on 1: B gets a re-review on 1, and the wait counts it. With A standing on both:
  A gets a second child, on 1. With every aspect in `Wait.gaps`: `CannotFire`, naming the change.
- Another pull request linked while a re-review is open: closed, not moved. A missing record or short `sha`: left open.
- Dispatch turned off after the question was asked at H: the re-review stays. The policy changed to name the same
  reviewer there: both reviews stay, one verdict on the forge closes both, and the wait fires.
- A stop after the wait, after one child of two, and after a lost append: the same children once.
- The reviewer has dispatch off, is retired, of another account with a local namesake, the worker, or the last pusher
  of H: nobody asked, the other reviews made, one lead alert per head over many passes, a second wait and a restart,
  and none at resolution.
- The last pusher's request at the next head, pushed by another member: asked, and the report ended.
- No eligible policy reviewer: with a standing request the re-review is asked and the aspect named to the author, and to
  the lead after ten verified minutes. The follow-up and a repair leave that wait armed. With only a request made at H,
  refused, and the lead told after the ten minutes. With no request, refused, and left to the first-review episode.
- A second aspect losing its reviewer after the wait is armed: `CannotFire`, and the next wait records the gap.
- The lead chain, with an unasked reviewer: the board's lead at once, the next after `escalate_after`, nobody else when
  it is unset. With aspects only: nothing shown or alerted at ten verified minutes, one alert just after, and time
  without verified evidence not counted. A reviewer joining such an entry: alerted at once, but no lead twice.
- The advice for a foreign reviewer names the pull request. That for a retired one asks for the link.
- A short `sha`: the policy's reviews and the other requests are asked, the reply and the wake say unknown. The full
  `sha` arriving during the wait adds the child, and after it does not.
- The wake: a request still standing after an approval on the board, a stale announcement, a deadline, a cut output.
- A reviewer outside the round asks for changes at H, before the wait or during it, and the policy's reviewers approve:
  the wake names the request as made at this head, and no re-review is made. Replaced by an approval: not named.
- Another source and a missing record: refused. Off the forge: the policy alone, no notice.
- A lead's verdict on a reassigned re-review: refused.
- `first_review.rs`: a child with `standing` covers no aspect, even in a policy with an aspect named `re-review`.
