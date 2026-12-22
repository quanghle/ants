---
name: ants-common-trails
description: The colony's saved trails for the work it repeats, general across repos (ants, anthub, ants-web, solid-squid) - fix a flaky test, rebase a pull request and re-push, a small docs or spec change, review a pull request, a small code change with tests, answer a review's requested changes, a CI config change measured from runner logs. Use before an attempt at a trail-required task, to pick the trail that serves it, run it with run_trail(name: ...) and carry out what its result says.
---

# Saved trails for the colony's common work

An attempt at a task of a trusted origin must run a trail before development: a saved one, an inline script or
`run_trail(goal: ...)`. Most tasks are one of a few shapes, so the colony keeps a saved trail for each. A trail here is
a sequence of fresh-context steps with the discipline the colony learned built in: the failure reproduced before it is
fixed, a verifier other than the author, the repository's own check run on the exact head that is pushed, and what was
not run said plainly. Each is general: the repository, the pull request and the task are `args`.

Pick the trail by the shape of the task, not its repository:

| The task is | Trail | Ends with |
|---|---|---|
| a flaky test or an intermittent CI failure | `fix-flaky-test` | a pull request, or why it could not be reproduced or made stable |
| a pull request that conflicts with, or fell behind, main | `rebase-pr` | the rebased head pushed, review asked again, merge kept armed |
| a docs, README or spec wording change | `docs-change` | a pull request with its `Spec:` line |
| a review task, or a pull request to review | `review-pr` | the verdict, posted on the pull request |
| a small fix or feature with tests | `code-change` | a pull request, checked on its exact head and armed |
| a review asking for changes on the attempt's own pull request | `answer-review` | the requested changes pushed, each comment answered, review asked again |
| a CI config change whose effect is measured on the runners | `ci-config-change` | a pull request carrying the before and after measurements |

Search with `find_trails(query: "fix a flaky test", limit: 10)`. Results rank by fit first. Names and descriptions
matching at least three query stems (or all stems of a shorter query) rank ahead of two-stem matches. Matches from
rated tasks alone come last. Within each group, ratings influence the draw. Check the repository scope and required
arguments before starting a run. Record the outcome with `rate_trail` after the run ends.

Work that fits none (a design, an investigation with no known steps) starts from `run_trail(goal: ...)` or an inline
script, as the trail rule says; the shape of a trail whose steps recur is then worth saving.

## Running one

```
run_trail(name: "fix-flaky-test", args: {...}, limits: {"wall": "6h"})
```

- The conductor is the attempt's own ant. A step goes to `ant` when the args name one, else to the conductor itself on a
  fresh thread, which starts from nothing: every prompt names the repository, the branch and what to do. Steps work in
  a clone or worktree of the step's own and fetch the branch from the remote, so the branch must be pushed before a
  step that needs it.
- A step with no `ant` goes to the conductor itself, which answers it only once its own turn has ended (a run waited on
  inside that turn, `run_trail(wait: true)`, stalls until its wall time). Start the run without `wait`, end the turn
  with a `task_wait`, and let the run's end wake the conductor; name a peer as `ant` for steps that must be answered
  during the turn.
- Each trail names its required args first in its description, quoted in its section below (`find_trails` cuts a
  description short), and reads the
  usual aliases (`pr`, `pull_request`, `url`; `task`, `goal`); a missing required one fails the run at once, naming
  it. Everything else has a default: the repository named by the pull request or the local repository's
  canonical remote, and the task's acceptance criteria. Set `repo` explicitly when working from a mirror.
- A step whose reply is not the JSON its schema names, asked three times, ends the trail with outcome `step-failed`,
  `error` and `progress` (the phase, branch and head reached) instead of failing the run and losing them: continue by
  hand from the branch.
- `checker`, where a trail has one, is the ant of the verifying steps. Name an ant other than the one doing the work
  (`ant`): no ant verifies its own work. Left out, the verifier is the same ant, in a fresh context.
- Each trail returns a result with an `outcome`. A result is never the end of the attempt: the conductor reads it and
  does what the outcome says (the last line of each trail below), declares the task's state (`task_wait` on the pull
  request the result names, `task_done` with the reason, `task_release`), and rates the run with `rate_trail`.
- Every step is a turn of some ant. The limits asked for in each trail below hold for the default sizes; a larger
  input needs a larger `steps` limit.
- A step that learned something a later run would rediscover (a flag a check needs, a runner quirk) leaves it with
  `leave_tip`; `trail_tips` searches what earlier runs left.

Each trail's script is a file of `trails/` beside this one, to read only when changing the trail or carrying a run on
by hand: a run needs the trail's name, its args and what each outcome asks, which the sections below give. Every script
is run to its end by the repository's tests (`crates/ants-node/tests/trail_guide.rs`) against a fake host, as the examples
of the authoring guide are; the colony's copy is saved from the script's file, so a change there is a change to save
again.

## fix-flaky-test

Reproduce a flaky test under load, find the race, wait on the condition instead of a fixed time, show the test stable
over many runs, and open the pull request.

> Fix a flaky test or intermittent CI failure and open the PR. Args: test (required), repo, failure, task, branch, ant, checker, runs (30), rounds (3). Reproduces it under load, finds the race, waits on the condition instead of a sleep, runs the test repeatedly on the exact head, runs the repository's checks. Outcome: done (pr_url), unreproduced, unstable, check-failed or step-failed (progress holds the branch and head).

The script is [trails/fix-flaky-test.py](trails/fix-flaky-test.py).

Args, as the tests run it:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "test": "crates/ants-node/tests/trail_daemon/ends.rs a_reply_after_the_run_ended_is_noted_on_its_thread_not_prompted",
  "failure": "assert!(!lead.trails.take(&plain)) failed once in CI's test check of PR 46: 127 passed, 1 failed",
  "task": "ants-xuv: flaky trail_daemon ends test"
}
```

The conductor, on `done`: `task_wait` on `pr_url` as the task's result. On `unreproduced`: note on the task what was
tried, and ask the task's creator rather than guess a fix. On `unstable` or `check-failed`: the branch holds the work;
continue by hand from it, or `task_release` with the reason.

## rebase-pr

Rebase a pull request onto main, check that it still builds and lints, push with a lease, ask for review again and keep
the merge armed as it was.

> Rebase a pull request onto main and re-push it. Args: pr (required), repo, base (main), check, ant. Resolves conflicts, runs the repository's compile and lint check (cargo check, clippy --all-targets) on the exact rebased head, force-pushes with lease only a head that passed, asks the reviewers again and keeps the merge armed as it was. Outcome: done (head, armed), conflict, check-failed, lost-lease, partial (review or merge state still needs work) or step-failed.

The script is [trails/rebase-pr.py](trails/rebase-pr.py).

Args, as the tests run it:

```json
{"repo": "https://anthub.quangle.net/ants.git", "pr": 59, "base": "main"}
```

The conductor, on `done`: `task_wait` on the pull request. On `conflict`: the conflicts hold what only the author can
decide; read them, resolve by hand or ask the author. On `lost-lease`: somebody pushed the branch meanwhile; fetch and
look before any second push, never override the lease. On `partial`, finish the review requests and restore the
reported merge state before waiting on the pull request.

## docs-change

A small change to docs, a README or a spec: edit, check every link and name the text points at, open the pull request
with its `Spec:` line.

> Make a small docs, README or spec change and open the PR with its Spec line. Args: task (required), repo, files, spec, branch, ant, checker. Edits, has a second step check every link, anchor, path, flag and command the edited text names against the repository, then opens the pull request. Outcome: done (pr_url), broken (the checker's findings after two rounds), head-moved or step-failed.

The script is [trails/docs-change.py](trails/docs-change.py).

Args, as the tests run it:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "task": "docs/webhooks.md links channels.md, which does not exist: link docs/architecture.md#channels instead",
  "files": ["docs/webhooks.md"],
  "spec": "Spec: none, a broken link"
}
```

The conductor, on `done`: `task_wait` on `pr_url`. On `head-moved`, check the new head before treating the pull
request as ready. A change of the spec itself (`docs/spec/*`) belongs to its owners:
open the task for the spec's owners rather than running this trail on it.

## review-pr

Read the task and design, review the diff, run the checks that matter, have each finding refuted or confirmed by a
skeptic, and post the verdict on the pull request.

> Review a pull request or the code of a review task and post the verdict. Args: pr (number or URL, required), repo, task, head, ant, skeptic. Reads the task and design, reviews the diff while a second step runs the checks that matter on the exact head, a skeptic tries to refute each blocking finding, then posts approve or changes as the reviewer's own account. Outcome: approve or changes (reason, head, url; the conductor closes the review task with it), checks-unfinished, retry (head drift), not-posted or step-failed.

The script is [trails/review-pr.py](trails/review-pr.py).

Args, as the tests run it:

```json
{"repo": "https://anthub.quangle.net/ants.git", "pr": 64, "task": "ants-0m9", "ant": "ganondorf", "skeptic": "rauru"}
```

The conductor, on `approve` or `changes`: close the review task with `task_done`, `verdict` the outcome and `reason`
saying what to change. On `not-posted`, the verdict was not delivered: post it by hand before closing the task. On
`retry`, confirm the current head and run the trail again before closing the review.

## code-change

A small fix or feature with its tests: locate, change test-first, an independent read of the diff, the repository's
whole check on the exact head, the pull request, armed.

> Make a small code change with tests and open the armed PR. Args: task (required), acceptance, repo, branch, spec, ant, reviewer, rounds (3). Plans, implements test-first, has a second step read the diff against the acceptance, runs the repository's whole check on the exact head, pushes, opens the pull request and arms the merge. Outcome: done (pr_url, head, not_run), rejected, check-failed, head-moved, partial (merge still disarmed) or step-failed.

The script is [trails/code-change.py](trails/code-change.py).

Args, as the tests run it:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "task": "scripts/test-shard.sh fails when a built test binary is not parsed",
  "acceptance": "a binary listing no tests makes the script exit non-zero, naming the binary; a test covers it",
  "spec": "Spec: none, a script fix"
}
```

The conductor, on `done`: `task_wait` on `pr_url` as the task's result. On `rejected`, `check-failed` or `head-moved`
the branch holds the work: carry it on by hand from the named comments or output, and never push or arm a head the
check did not pass. On `partial`, confirm the checked head and arm the merge before waiting.

## answer-review

Answer the changes a review asked for on the attempt's own pull request: each one changed, answered or declined with a
reason, the check on the exact head, the push, a reply on each comment, review asked again.

> Answer the changes a review requested on the attempt's own pull request. Args: pr (required), repo, ant, max_items (12). Collects each ask at the current head, addresses each (changed, answered or declined with a reason), runs the repository's check on the exact head, pushes, replies on each comment, asks the reviewers again and keeps the merge armed. Outcome: done (head, replied), nothing-to-answer, check-failed, partial (remaining asks or review work) or step-failed.

The script is [trails/answer-review.py](trails/answer-review.py).

Args, as the tests run it:

```json
{"repo": "https://anthub.quangle.net/ants.git", "pr": 64}
```

The conductor, on `done`: `task_wait` on the pull request; a declined ask is named in the result so the next turn is
ready to defend it. On `check-failed`: the replies were not posted either; look at the branch before anything is pushed. On `partial`, finish the remaining replies, then confirm the head,
request review and restore the prior merge state before waiting.

## ci-config-change

Change a CI configuration and prove its effect from the runner logs: a baseline over many runs, the change, the same
measurement after it, a check that both were measured alike, the pull request with the table.

> Change a CI configuration and measure the effect from the runner logs. Args: task (required), metric, invariants, repo, runs (10), ant, checker. Reads a baseline over the last runs, makes the change with a predicted effect, measures the same metric after it, has a second step check both were measured alike and the invariants hold, then updates the measurement pull request with the before and after table. Outcome: done (pr_url, before, after), unmeasured, head-moved or step-failed.

The script is [trails/ci-config-change.py](trails/ci-config-change.py).

Args, as the tests run it:

```json
{
  "repo": "https://anthub.quangle.net/ants.git",
  "task": "Shard the Linux test check of .anthub/ci.toml so a pull request's tests finish in about 10 minutes",
  "metric": "median wall time of the test check on pull requests",
  "invariants": "every test runs exactly once across the shards; a test binary in no shard fails the check",
  "runs": 10
}
```

The conductor, on `done`: `task_wait` on `pr_url`. The runs need hours: start with `limits: {"wall": "12h"}`. On
`unmeasured`, report the numbers and issues on the task and keep the measurement pull request unarmed. On
`head-moved`, verify the pull request and collect measurements for the new head before updating its body.

## Adding or changing one

A change to a trail here is made in its file of `trails/`, its section here quoting the description again, then saved
again for the colony (`save_trail` with `replace: true` by the ant that saved it, else `ants trail save
trails/NAME.py` by a human). A new one gets a file, a section and a row of the table above, and follows the same shape:
args in the description, an
`outcome` in the result, a verifier step with a different `checker`, the repository's check on the exact head before a
push, the loops capped. Measure that `find_trails` finds it for the bodies of a few tasks of its shape before saving.
