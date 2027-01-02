# Detecting a missing first review

Planned for ants-d4i.2. [Reviews and rulings](../spec/tasks.md#reviews-and-rulings) governs the decision.
The keeper answers two questions separately. Does this result still need its first approval at this head?
Which policy aspects lack an open review? Only a verified yes and a verified omission start a gap.

## Where to judge

In `tasks/keeper/forge/waits.rs`, keep `Standing::short` and its edge-triggered wake. It needs an earlier
approval lost to a push. Its `asked` searches across tasks by target, accepts absent heads and matches prefixes.
Neither predicate establishes first-review coverage. Keep [forge waits](forge-waits.md) working even when
the new evidence is unavailable. Do not broaden the armed pull/CI wait loop or synthesize a wait.

Add a pure `forge::first_review::assess` and run it in `Engine::pass` after catch-up, link repairs and verdict
closures, on a consistent view. Retry a raced pass first. Reuse the forge watch, keeper wake and tick, including
the initial full pass. Wake on task, review, board and milestone changes too. Scan open tasks with
`Task::unlanded_result()`, plus previously tracked tasks to catch removals. Index review children by parent
and aspect once per pass. The idle detector's `linked_pulls` filters for an unarmed merge episode and would
discard the cases needed here. No tracing, lead subscription, live attempt or armed wait gates this scan.

Use the latest result link exactly as completion does. Ignore references, older links, forge-supplied task
hints and review/decision tasks. Never fall back to an older open PR when the latest closes. Normalize page
and hash forms with `canonical::linked_pull`, resolve active account renames as for `Target::resolved` and
key by task ID, origin, resolved account, repository, number and full lowercase head. Preserve identity across
a proven rename. Replacing a link with an alias changes no round. Different tasks sharing a PR stay separate.

## Inputs and provider boundary

Use one refreshed `State`, the caught-up board view and NATS server time. Require the active source, matching
origin, validated key and pull, and `0 <= now - meta.put_at < FRESH` (five minutes). Use `meta.covered` for
the local account and the minimum with required `boards_covered` for a foreign account. Require this
watermark to be fresh by the same bounds and past the result link's server storage time. Bound verified
time by that watermark. A missing pull, unreadable view, unavailable clock, wrong source, incomplete catch-up
or unresolved alias is unknown. A missing key does not prove closure. Neither `ForgePull.at` nor a local
clock measures coverage. A fresh closed or landed state suffices to resolve without open-only fields.

For open pulls require the provider's full object ID, compared exactly ignoring hex case. A syntactically
valid `is_commit_sha` can be abbreviated. Never promote a prefix to exact. `ForgePull.blockers` has
`BLOCKER_REVIEW`, but presence alone cannot distinguish zero approvals from one of two. `reviews` names who asks for
changes ([re-reviews](re-review.md#evidence)), not whether an approval still counts at this head. `readiness()`
describes merge eligibility and arming. None establishes draft status. Checking mergeability, empty lists, reviewer
names, review bodies and other prose cannot fill these gaps.

Add an optional typed `ForgePull.review_status` in `ants-proto::forge`, published atomically with the pull.
The provider owns merge policy. Agree the projection with Anthub in **hub-stq** before publication.
The proposed fields are as follows.

| Field | Meaning at this pull revision |
| --- | --- |
| `head` | Full Git object ID (40 or 64 hex digits), equal to the pull head |
| `draft` | Explicit draft state |
| `approval_blocked` | Approval is required and outstanding, independently of CI and queue consent |
| `approved`, `changes_requested` | Any effective verdict of each kind after supersession and dismissal |
| `lost_approval` | An earlier approval lost to a push, distinguishing re-review from initial review |
| `approval_only` | Approval is the sole forge blocker, with all other gates known clear |

Use optional booleans with no false defaults. Omitted or malformed projection, wrong head or contradictory
facts yield unknown for the affected decisions. Isolate decode failure as for merge readiness.
`ForgePull.blockers` is advisory for this assessment. The wire carries no proof of completeness, even
when no transient marker appears. Only `review_status` establishes approval policy and sole-blocker
status. Never infer, override or veto either from list contents, length or text. This leaves existing
wait judgments unchanged. Unknown sole-blocker status prevents timer qualification only. Unknown history leaves
the re-review label unknown, without hiding a proven current gap. No extra reviewer roster is needed.
Release the contract from Ants first. Anthub pins it and tests publication. Ants consumes only the bus.
The keeper and fixture tests can land independently, with no positive inference from an absent projection.

## Decision table

Return the key when known, evidence revisions and coverage time, disposition and reason, missing, covered
and uncertain aspects, prior approval loss and sole-blocker evidence. Apply each conclusive ending even
when an unrelated field is unknown. An observed push ends the old head before judging the new one.

Gap rows assume a fresh open latest result, approval blocked, no effective verdict and no hold,
with automatic merge armed or disarmed.

| Evidence | Decision |
| --- | --- |
| Task closed, result removed, replaced or landed, or PR closed | End old episode |
| Board paused, applicable review freeze or draft | Held, end and suppress all three consumers |
| Effective changes requested, at any head, even alongside an approval | Return to author ([re-review](re-review.md)), end |
| First effective approval despite other obligations | End episode, retain remaining obligations |
| Approval no longer blocks | End |
| Required evidence stale, missing or ambiguous | Unknown, suspend affected decisions |
| Named Anthub reviewers only, no Ants review or armed wait | Gap immediately, even during CI |
| Same, earlier approval lost on push | Gap for re-review at new head, preserve existing short wake |
| Every required aspect has an open current child | Covered, end |
| Some covered, another missing or failed | Gap for missing aspects only, keep failure reason |
| Board known to have no policy | Gap with no-policy reason, no invented reviewer |

Use `Board.paused` and factor the parent-based test from `MilestonePolicy::evaluate_review` for a prospective
review. A frozen focus allows its own tasks, P0, exceptions and attempts started before freeze. Applying
the parent's ordinary scheduling rank would give different answers. Require recorded review-preventing
holds. Capacity, ineligibility, silence, timer waits and disarmed merge supply none.

For each current `Board.reviews` rule match a direct child of kind review by `ReviewOf.aspect`, canonical
`pull_request` and exact `head`. The logical round is the result key above. `ReviewOf.round` timestamps
a wait and cannot identify this round across automatic and explicit requests. A proven other PR or
different head contributes nothing. A potentially matching child with missing target, missing head or
ambiguous prefix makes that aspect unknown. A disjoint valid prefix proves a different head. An open
match covers even while waiting. A failed match has no verdict and remains missing pending authorized
reopening. A done child cannot count as open or substitute for an effective forge verdict. Treat a matching unconfirmed
verdict as uncertain until reconciled. Keep ambiguity local. A proven gap
elsewhere can proceed, but never declare full coverage with an uncertain aspect.

## Persistence and consumers

Keep one revisioned keeper record per task in private KV, separate from the wait engine's volatile `seen`.
On first verified gap allocate an episode ID by conditional write. Store the key, current assessment,
per-aspect obstacles and input revisions, verified duration, last continuous sample, timer evidence and
delivery receipts. Keep an ended generation until pending effects are fenced out. A later gap at the same
key gets a new ID. Changes of missing subset, owner or cause alone keep the episode. Failed-child retry
authority belongs to the child even across episode boundaries.

Count only intervals between continuous verified gap samples in the same episode. Use the advance of
covered time, bounded by server elapsed time and starting no earlier than first detection. Break continuity
on uncertainty, watch gaps, source change, clock regression, freshness expiry or restart. Save accumulated
duration, reset the baseline on recovery and resume the same ID unless an ending was observed.

Persist two independent stream cursors with each tracked task's episode in the same conditional write.
Initialize both at the snapshot boundaries used for first detection. On every pass, including restart,
capture upper bounds and replay revisions after each cursor through its bound in stream order.

- In `TASKS_BUCKET`, replay task, review, milestone and focus transitions against their historical state.
- In `BOARDS_BUCKET`, read the full history for the tracked board prefix in that interval. Share the
  read across tasks on the board. Board writes bypass the task log. Any revision with `Board.paused`
  set ends the episode and fences pending effects even if the latest revision already shows a resume.

Never compare sequence numbers across streams. Apply proven endings before considering a new episode
from the caught-up view. A resume permits a fresh assessment. Never dispatch from intermediate replay
states. On incomplete history or ambiguous ordering affecting a decision, suspend that decision and
retain the last proven cursors for retry. A failed conditional write advances neither cursor. Recheck
the board revision alongside the task and forge inputs before effects.

Serialize with keeper mutations. Compare task view sequence, policy and child revisions, forge source,
pull revision, aliases and watermark before committing. Refresh and reassess before effects, including
replay of pending work. On changed evidence or a lost conditional write reread and retry. Separate streams
cannot give an atomic forge and task transaction. Bind work to the checked head, invalidate on the next
observed change and never carry coverage to another head. Reserve durable effect IDs by episode and kind
before delivery and retry the same ID through a deduplicating receiver after a crash.

Skip an unchanged task's store read and conditional write when its own revision, board, policy, review children,
forge evidence and verified watermark still agree; a new keeper session still resets its sampling baseline.
An unrelated task or forge key does not invalidate that record. Dispatch likewise reuses a known obstacle only
when its board, task, head and reviewer inputs still match; a changed eligibility input is reconsidered.

- **ants-d4i.3** owns assessment and live reconciliation. Test the projection through real wire fixtures.
  No assignment, wait change or notification here.
- **ants-lls** immediately plans verified omissions, even during CI. Route automatic and explicit review
  requests through one serialized round operation in `tasks/reviews.rs`. Reuse the matching child per
  aspect, including after a partial write. Do not renew on wait timestamp alone. Preserve existing waits,
  policy, independence, capacity and milestone checks. Plan each aspect independently so a refusal
  on one cannot abort the rest. Use account-qualified author and last pusher
  evidence. Unknown required pusher blocks assignment. Persist obstacles even without a child, expose
  reason and remedy to author and lead, and retry only on changed obstacle inputs. Never reopen a failed
  child automatically, approve, arm, merge or waive checks. Reassess after dispatch.
- **ants-m5m** projects one blocker into board and lead digest strictly after 600 verified seconds.
  Update owner, task, PR, head, duration, cause and safe next action in place. Alert once per episode,
  clear on resolution and show unknown or held outside counts. Exclude approval-blocked pulls from idle
  merge reporting. Reuse the [blocker ledger](colony-blockers.md) delivery path and add a missing-review kind to
  `ants-client` for both views. The public read projects no forge input; board blockers additionally expose
  `pull_request` and `head` as structured fields. The lead's alert is claimed in the private episode and copied
  to the shared ledger as `missing_review:TASK` and the episode; a ledger read resolves the route on a verified ending.
  The board lead is eligible immediately after qualification; ancestors follow the same escalation interval as
  stalls, measured in verified time beyond the threshold. The private claim and ledger also retain the published
  digest ID and stable cause/action so a restarted lead can replace an unread changed entry without alerting again.
- **ants-ynm** samples at each timer setting under the attempt fence. Prove exactly one open result
  (deduplicate aliases and check all result links), same episode and approval alone blocking at both
  settings. Persist the first wait revision, actual firing and immediately following setting with their
  evidence. Reject replacement, intervening waits, different attempts, separate schedules and unknowns.
  Never reconstruct a missed sample from current state. After dispatch recheck the first qualifying pair.
  If still missing, prompt once on the author's thread with PR, head and review wait or obstacle remedy.
  Preserve timer and unrelated work. Independent timers with identical evidence can still qualify.

## Surfaces and tests

Detection is internal. CLI, `ants chat`, web and MCP consume the existing blocked-work and task views
through the reporting and dispatch changes. No client reinterprets forge history. No new admin order,
doctor check or MCP tool is needed. The consumer changes update [task guidance](../tasks.md) and
`contrib/skills/ants-tasks` with review waits and failed-review recovery.

Table-test the pure assessor with fixed server time, a real task set and decoded forge state. Drive
`Engine::pass` in keeper tests for #435 and #443 with no wait, timer only and armed PR wait, each merge
setting and checking CI. Assert the stored assessment and unchanged author wait. Exercise alias links,
two parents sharing a PR, missing and abbreviated commits, failed and partial rounds, freeze exceptions,
foreign coverage, stale boundary, source swap, push, closure and lost repair races. Retain the existing
never-approved short-wake negative test.

Decode a pull with only a running check in the blocker list and no transient marker. With
`approval_blocked=true`, `approval_only=false` and otherwise verified missing review, assert an immediate
gap and no timer qualification. Remove the projection and assert unknown. In a second fixture, persist a
gap, pause and resume the board between passes without any task event, then run the next pass both live
and after restart. Assert the old ID ends, its pending effects stay fenced, and the same head starts a
new ID at zero duration. Replaying after a failed write must produce only one committed successor.

For consumers inject restart between reservation and delivery,
concurrent explicit dispatch, a verified 600 versus 601 seconds with downtime excluded, and timer
replacement versus actual firing. Assert one child per aspect and one alert and prompt per episode.
