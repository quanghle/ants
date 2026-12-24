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
- An entry whose `verdict` is `changes` blocks the merge, whatever its `sha`, until that reviewer's next verdict or a
  dismissal. No other entry blocks as a change request.
- `sha` is the head the reviewer read, in full. A verdict is accepted only for the head current when it is posted.

Anthub already does this: `latest_reviews_in` in its `src/pulls.rs` selects each author's last verdict without a limit,
`read_pull` in `src/forge_state.rs` reads it in the transaction that computes the blockers, and `review_blockers`
blocks on the same rows. It has no dismissal today. **hub-n2s** pins the guarantee with provider tests and its docs.

A request **stands** at head H when the pull is open at H and an entry is `changes` with another full `sha`. One made
at H itself is the author's to answer: nobody is asked, and the forge's notice has told the author. Since a verdict
names the current head, a record at H holds every request that can stand at H. The set only shrinks while H is the
head, so an older record of H can ask for one review too many but never miss one.

| Record | Standing requests |
| --- | --- |
| At H, active source, open, full object IDs | Known, possibly none |
| A `changes` entry whose `sha` is not a full object ID | Unknown for that reviewer, known for the others |
| No announcement, no pull, another head or source | No round: the wait is refused, as `review_head` does today |
| Pull request off the colony's forge | Not read: the policy alone, with no notice |

The third row stays a refusal because the policy's reviews cannot be planned either without the author and last pusher.
The author learns of it at once and repeats the wait. Never read `blockers` text for this, and never take unknown for
none. `review_status.changes_requested`, once published (hub-stq), is computed from the same entries and adds nothing.

## Identity

`ForgeReview.reviewer` is a qualified `ForgeMember`. Resolve account renames, then take its local user as
`forge::local` does: a member of another account is no user of the colony, whatever its name.

One re-review exists per task, pull request, head and reviewer. It is a child of the task, of kind `review`, reused
over later heads by `ReviewAsked` as a policy review is, so each head's ask and verdict stay in one log. Three fields
are added to the task records in `ants-proto`, all omitted when empty (**ants-93y.3** adds them):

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
2. Plan the policy (`Round::plan`).
3. Drop from the standing list each reviewer who has a policy review at H, open, closed or about to be opened. That
   review answers for both. If it closed on the board alone, the wake below still names the request.
4. Split the rest into those who can be asked and those who [cannot](#a-reviewer-who-cannot-be-asked).
5. Store the first group in `Wait.standing`, sorted, and the second in `Wait.gaps` with the unknown reviewers. Check the
   round for cycles with the children of the first group included.
6. An aspect with no eligible reviewer goes to `Wait.gaps` when step 5 found somebody to ask. When it found nobody,
   the wait is refused with every reason, as today.

The reply to `task_wait` lists the gaps, so the author knows of them as the round starts and not only as it ends.

`follow_up` then creates or renews one child per listed member, after the policy's children, by the same guarded
append. Its title reads `Re-review by NAME of TASK: TITLE`. Its body names the commit the request was made at, asks
whether it is answered at H, and says that only this reviewer's verdict on the pull request clears it.

A round on a later head runs the same steps on that head's record. A second wait at the same head shares the round:
open children cover, closed ones keep their verdict. A push during the wait wakes the author to ask again, as today.

**Late evidence.** While a review wait is armed, a forge pass that sees its pull change calls `Keeper::review` for the
task. `follow_up` asks the members of `Wait.standing` and any other the record at H now names. It adds and never
removes. Such a child carries the wait's `set_at` as its `round`, which is how the wait counts it. If the wait fires
first, the member is asked at the author's next wait.

**Team rules** (open, quang on #566). If he prefers a blocking member of the team, the rank in `Round::for_aspects`
becomes: kept from before, then a standing request, then the fewest open reviews. Otherwise it stays as it is, and the
blocking member gets a re-review beside the policy's pick. Nothing else here depends on the answer.

## How the author's wait ends

`verdict_for_target` selects the policy's children, except the aspects in `Wait.gaps`, and the children with
`standing` at the wait's head and pull request whose member is in `Wait.standing` or whose `round` is this wait's. A
listed member with no child yet keeps the round open. The wait fires when every selected child is closed, or at the
first that asks for changes or fails. The rule that reviewers of a round are distinct stays on the policy's children.

A verdict on the forge closes the child as it closes a policy review. If instead the request goes away (a record at H,
the member's entry gone or no longer `changes`, and no verdict of theirs at H), the keeper closes the child as failed
with the reason `no longer needed: the change request was dismissed`. A policy review of that member stays open. The
author's wait then fires through the existing rule. That may cost the author one turn while policy reviews are open. It
is rare and needs no third kind of ending. A new wait does not list the member, so the closed child holds nothing back.

**What the wake says.** A user's daemon cannot read the forge's state
([colony-blockers.md](colony-blockers.md#problem-and-invariants)), so the keeper adds this. When it applies a
`WaitFired` to a review wait, whatever the outcome, it reads the pull and puts these lines before the verdicts, where a
cut output keeps them:

- each reviewer whose request stands at H, with why: not asked and the reason, or asked and what the board says, such
  as `approved on the board only: post the verdict on the pull request`;
- each reviewer whose evidence is unknown, or all of them when the record is gone, at another head or its announcement
  is stale;
- each aspect in `Wait.gaps`, with its remedy.

They name the time the forge's record covers, since a verdict given a moment ago may not be in it yet.

For the same reason the author's daemon must not read the forge to find the round's pull request. `on_review` does so
today through `review_target` when the task links two pull requests or more (ants-0cv).

## A reviewer who cannot be asked

| Reviewer | What happens |
| --- | --- |
| Held, at its cap, offline or silent | Asked. Its own clock stalls and the lead's digest names it |
| Task dispatch off (`dispatch = false`) | Not asked: reported |
| Retired, or no ant or human of this colony | Not asked: reported |
| The task's worker, the pull request's author or the last pusher of H | Not asked: reported |

The keeper decides the last three rows itself. **ants-6h6** (#563) gives it an exact-key read of an ant's colony entry
for `dispatch`, and a missing entry means on. Use its helper and add no other permission. `is_ant` and `is_human` tell
the second (a revoked ant has no identity record), the task and the pull tell the last. Unlike a policy aspect, whose
review goes to the board's pool when its reviewer has dispatch off, a re-review is never pooled: nobody else can clear
the request.

Nobody is asked instead. The other reviews go ahead, and the author reads the reason in the reply to `task_wait` and
in the wake. For the lead, the keeper keeps a `standing` entry in the task's private `first_review` record: an episode
ID, pull request, H, each unasked reviewer with its reason, and its own alert receipts. It is written by the plan,
before the wait is answered, so a refused wait reports too. `project` turns it into a `ReviewBlocker` with cause
`standing_reviewer_unavailable`, which reaches the blocked-work views, the digest and the blocker ledger as a missing
first review does, with three differences:

- It needs no ten-minute threshold: the reason is proven when it is written. `claim` and `project` skip the check.
- The episode is per task, pull request and head. A changed reason or reviewer updates the line and alerts nobody again.
- It is judged beside the first-review episode, which a request for changes ends, and neither ends the other.

The entry ends when H is no longer the head, the pull closes, or no unasked reviewer's request stands. The next safe
action follows the reason: turn dispatch on (dispatch off), another member pushes a new head (last pusher), another
ant takes the task (worker), or the request is dismissed where the forge allows it, else a replacement pull request is
opened (retired or foreign).

Each forge pass compares the entry with the evidence and writes only on a change, so nothing retries. If the reason
goes away while the author's wait is armed, the late-evidence rule asks the reviewer.

A lead who reassigns a re-review cannot clear the request that way: `check_result` takes a verdict on a child with
`standing` from that member alone. A failed re-review at H needs an authorized reopening, and a repeated wait at H is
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
can land before or after it. ants-6h6 lands first, for its read of `dispatch`. The colony's keepers and daemons
upgrade together: an older daemon would judge a round by the policy alone, which is today's behavior.

## Tests

Keeper tests, on decoded forge records:

- A request by a reviewer outside the policy, with the policy's reviewer approving first: the wait stays armed.
- A request by the policy's own named reviewer: one review. Closed on the board alone, the wake names the request.
- Two standing reviewers and one request made at H: two re-reviews, none for the third.
- Three heads with changes asked at each: one child per reviewer, asked three times.
- Policy reviews already approved at H before the wait: no firing between the wait and the child's append.
- A request replaced by an approval, and one dismissed: closed by verdict, and closed as no longer needed.
- A stop after the wait, after one child of two, and after a lost append: the same children once.
- The reviewer has dispatch off, is retired, of another account with a local namesake, the worker, or the last pusher
  of H: nobody asked, the other reviews made, one lead alert per head over many passes, a second wait and a restart,
  and none at resolution.
- The last pusher's request at the next head, pushed by another member: asked, and the report ended.
- No eligible policy reviewer: with a standing request the re-review is asked and the aspect named. With none, refused.
- A short `sha`: the policy's reviews and the other requests are asked, the reply and the wake say unknown. The full
  `sha` arriving during the wait adds the child, and after it does not.
- The wake: a request still standing after an approval on the board, a stale announcement, a deadline, a cut output.
- Another source and a missing record: refused. Off the forge: the policy alone, no notice.
- A lead's verdict on a reassigned re-review: refused.
- `first_review.rs`: a child with `standing` covers no aspect, even in a policy with an aspect named `re-review`.
