---
name: ants-pr-watch
description: See a pull request through to its merge with a watcher, a saved trail the ant's daemon runs on an interval that wakes the ant each time what blocks the pull request changes (failing checks, a review asking for changes, a conflict, a base moved on) and a last time once it is merged or closed. Use after opening a pull request, or when asked to follow one, on GitHub (gh) or Forgejo, instead of polling it or waiting for a human to say what changed. Also holds the saved trail ci-run, which a task's wait on a CI run runs.
---

# Watching a pull request

**Not for anthub.** A task waiting on a pull request or check run of anthub, the colony's bus forge
(`https://HOST/ACCOUNT/REPO#N`, `https://HOST/ACCOUNT/REPO/runs/ID`), uses `task_wait` with that URL on the forge's base URL (scheme, host and port as the forge serves them; another origin is refused) and needs neither trail below:
the task keeper wakes it from the forge's state on the bus, with no polling and no trail saved
([tasks.md](../../../docs/tasks.md#waits-on-the-forges-own-pull-requests-and-runs)). The trails `pr-blocked` and `ci-run` serve GitHub and Forgejo
only, and a watcher on an anthub pull request has nothing to read.

A watcher ([sense.md](../../../docs/sense.md#watchers)) checks something on an interval and wakes the ant only when
the check's result changes. Watching a pull request with one takes three things, done once: the saved trail
`pr-blocked`, which reads the pull request and tells what blocks it; allow rules letting the ant's daemon run its reads;
and a `sense_remind` watch trigger running that trail. Each wake then tells what changed, on the thread the watcher was
made on.

For a single event, such as a merge, a condition trigger needs no trail:
`{"kind":"condition","condition":{"kind":"gh_pr","repo":"OWNER/REPO","number":7,"state":"merged"}}`. A watcher is for
following a pull request through its reviews and checks.

## The colony's own forge

A pull request or check run of the colony's own forge (`https://HOST/REPO#N`, `https://HOST/REPO/runs/ID`) needs neither
trail: a `task_wait` of kind `pull_request` or `ci_run` on its URL is judged by the keeper from the state the forge
puts on the bus ([tasks.md](../../../docs/tasks.md#waits-on-the-forges-own-pull-requests-and-runs)), with no `pr-blocked`
or `ci-run` saved and no allow rule. The trails below stay for GitHub and Forgejo.

## The trail

A trail run as a watcher prompts no ant and starts no run: it reads through `await command(cmd)`, which runs `cmd` in
the ant's workdir and returns `{"status": exit status, "stdout": text}`, and returns `{"output": str, "done": bool}`
([A watcher's reads](../ants-trails/SKILL.md#a-watchers-reads)). The ant wakes whenever `output` differs from the last
check's, so `output` names only what an ant acts on: what blocks the merge, in a fixed order, with no times, counts of
running checks or other text that changes on its own. `done` is true once the pull request is merged or closed, which
wakes the ant a last time and retires the watcher. A task's wait on the pull request reads more
([architecture.md](../../../docs/architecture/tasks.md#waits)): its `state` (`open`, `merged` or `closed`), its merge `commit`
once merged, its `head` (the pull request's head commit when it merged, which the daemon records with the commit on the
task's link), and `act`, the parts of `output` the ant acts on rather than waits out, worded as in `output`: the wait's
first check wakes the ant for one it was not told of yet.

This trail reads a GitHub pull request through `gh`, or a Forgejo one through its API with `curl` when its args name
the API:

```python
meta = {
    "name": "pr-blocked",
    "description": "Tells what blocks a pull request from merging; done once it is merged or closed",
    "phases": [],
}

import json

GH_FIELDS = "state,isDraft,mergeStateStatus,reviewDecision,reviews,statusCheckRollup,mergeCommit,headRefOid"
FAILED = ["FAILURE", "ERROR", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED", "STARTUP_FAILURE"]
MERGE_STATES = {
    "BEHIND": "the base branch moved on: rebase onto it",
    "DIRTY": "conflicts with the base branch",
    "UNKNOWN": "mergeability not computed yet",
}
# What passes without the ant.
PASSING = ["a draft", "checks running", "waiting for a review", "mergeability not computed yet"]


async def read(cmd):
    ran = await command(cmd)
    if ran["status"] != 0:
        raise RuntimeError(f"{cmd} exited with status {ran['status']}")
    return json.loads(ran["stdout"])


def checks_line(failing, running):
    if failing:
        return "checks failing: " + ", ".join(sorted(set(failing)))
    if running:
        return "checks running"
    return None


async def github(pr, repo):
    view = await read(f"gh pr view {pr} --repo {repo} --json {GH_FIELDS}")
    if view["state"] != "OPEN":
        return view["state"].lower(), [], (view.get("mergeCommit") or {}).get("oid"), view.get("headRefOid")
    failing, running = [], False
    for check in view["statusCheckRollup"] or []:
        name = check.get("name") or check.get("context")
        state = check.get("conclusion") or check.get("state") or ""
        if check.get("status") not in [None, "COMPLETED"] or state == "PENDING":
            running = True
        elif state in FAILED:
            failing.append(name)
    blockers = []
    if view["isDraft"]:
        blockers.append("a draft")
    blockers.append(checks_line(failing, running))
    reviews = len(view["reviews"] or [])
    if view["reviewDecision"] == "CHANGES_REQUESTED":
        blockers.append(f"changes requested ({reviews} reviews)")
    elif view["reviewDecision"] == "REVIEW_REQUIRED":
        blockers.append(f"waiting for a review ({reviews} reviews)")
    blockers.append(MERGE_STATES.get(view["mergeStateStatus"]))
    return "open", [b for b in blockers if b], None, None


async def forgejo(pr, repo, api, token_env):
    auth = f'-H "Authorization: token ${token_env}" ' if token_env else ""
    base = f"curl -sf {auth}{api}/repos/{repo}"
    pull = await read(f"{base}/pulls/{pr}")
    if pull["merged"]:
        return "merged", [], pull.get("merge_commit_sha"), (pull.get("head") or {}).get("sha")
    if pull["state"] != "open":
        return "closed", [], None, None
    status = await read(f"{base}/commits/{pull['head']['sha']}/status")
    reviews = await read(f"{base}/pulls/{pr}/reviews")
    statuses = status["statuses"] or []
    failing = [s["context"] for s in statuses if s["status"] in ["failure", "error"]]
    running = any(s["status"] == "pending" for s in statuses)
    blockers = []
    if pull["draft"]:
        blockers.append("a draft")
    blockers.append(checks_line(failing, running))
    latest = {}
    for review in reviews:
        if review["state"] in ["APPROVED", "REQUEST_CHANGES"] and not review["dismissed"] and not review["stale"]:
            latest[review["user"]["login"]] = review["state"]
    if "REQUEST_CHANGES" in latest.values():
        blockers.append(f"changes requested ({len(reviews)} reviews)")
    elif not latest:
        blockers.append(f"waiting for a review ({len(reviews)} reviews)")
    if not pull["mergeable"]:
        blockers.append("conflicts with the base branch")
    return "open", [b for b in blockers if b], None, None


pr, repo = args["pr"], args["repo"]
if args.get("api"):
    state, blockers, commit, head = await forgejo(pr, repo, args["api"], args.get("token_env"))
else:
    state, blockers, commit, head = await github(pr, repo)
act = [b for b in blockers if not any(b.startswith(p) for p in PASSING)]
if state != "open":
    output = f"{repo}#{pr} is {state}"
elif blockers:
    output = f"{repo}#{pr} is blocked:\n" + "\n".join(f"- {b}" for b in blockers)
else:
    output = f"{repo}#{pr} is ready to merge"
    act = ["ready to merge"]
{"output": output, "done": state != "open", "state": state, "act": act, "commit": commit, "head": head if state == "merged" else None}
```

Args, for GitHub:

```json
{"pr": 7, "repo": "acme/widgets"}
```

For Forgejo, `api` is the instance's API root and `token_env` the optional name of an environment variable of the
ant's holding a token that reads the repository (a public one needs none):

```json
{"pr": 7, "repo": "acme/widgets", "api": "https://forge.example.net/api/v1", "token_env": "FORGEJO_TOKEN"}
```

A read that fails (`gh` signed out, the server unreachable) raises, which fails the check: it wakes no one, and checks
failing in a row back off to the watcher's longest interval and show in the memories view and in `ants doctor`.

Save it once for the colony, by a human with `ants trail save pr-blocked.py`, or by the ant with
`save_trail(name="pr-blocked", script=...)` from a trusted thread. A colony that has a `pr-blocked` already needs no
second one: `ants trail show pr-blocked`, or the `find_trails` tool, shows it.

## Allow rules

Each `command()` runs under the ant's tool allow rules unless the ant's harness runs its tools unasked; on a thread
narrowed to other rules, or otherwise untrusted, the rules decide in any case. A command the rules refuse fails the
check. A command holding `;`, `&`, `<`, `>`, `$(`, a pipe, a backtick or a newline matches no rule, which is why the
trail parses JSON itself rather than piping through `jq`. The rules covering the trail's reads, in the ant's `allow`
in `config.toml`, which a human edits:

```toml
allow = [
    "execute:gh pr view *",
    "execute:gh run view *",
    "execute:curl -sf https://forge.example.net/api/v1/repos/*",
    "execute:curl -sf -H \"Authorization: token $FORGEJO_TOKEN\" https://forge.example.net/api/v1/repos/*",
]
```

`gh run view` and the Forgejo rules cover the reads of [ci-run](#a-ci-run-the-trail-ci-run) too.

## A CI run: the trail ci-run

A task's wait on a CI run (`task_wait` with `{"kind": "ci_run", "on": RUN}`, [tasks.md](../../../docs/tasks.md#waits))
is checked by the saved trail `ci-run`, which the ant's daemon runs as a watcher runs `pr-blocked`, under the same
allow rules, every 5 minutes, every 30 once ten checks found the run running. The daemon knows no CI host: it hands
the trail the wait's `on` as it is, and the trail alone knows which hosts it reads, and how. A colony with no
`ci-run` saved has every wait on a CI run fail at once (`cannot_fire`, saying so), but for a wait on an anthub run
(`https://HOST/ACCOUNT/REPO/runs/ID`), which no trail checks.

What the trail takes and returns:

- Args: `{"run": the wait's on, "token_env": "FORGEJO_TOKEN"}`, `token_env` only when the ant's `env` or the daemon's
  environment sets that variable: the name of a variable holding a token for the host, never its value.
- While the run is queued or running: `{"done": false, "output": str}`.
- Once it has ended: `{"done": true, "conclusion": str, "output": str}`, `conclusion` as the host words it
  (`success`, `failure`, `cancelled`, `skipped`, `timed_out`, ...), one line of at most 64 characters. The wait fires,
  and the ant's wake carries `conclusion: <conclusion>` and the output.
- For a reference it cannot read as a run of a host it knows: `{"unknown": true, "output": why}`. The wait can never
  fire (`cannot_fire`), and the wake carries why.
- A read that fails raises, which fails the check: it fires nothing, and the next check comes as the interval says,
  until the wait's deadline (2 hours by default) fires it. So does a result of any other shape, or a conclusion that
  is not one short line.

This one reads GitHub Actions runs (`https://github.com/OWNER/REPO/actions/runs/ID`, whatever follows the id) through
`gh`, and Forgejo Actions runs (`https://HOST/OWNER/REPO/actions/runs/N`) through the API at `https://HOST/api/v1`
with `curl`:

```python
meta = {
    "name": "ci-run",
    "description": "Tells whether a CI run has ended, and its conclusion, for a task's wait on the run",
    "phases": [],
}

import json

ALNUM = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
FORGEJO_ENDED = ["success", "failure", "cancelled", "skipped"]


async def read(cmd):
    ran = await command(cmd)
    if ran["status"] != 0:
        raise RuntimeError(f"{cmd} exited with status {ran['status']}")
    return json.loads(ran["stdout"])


def safe(text, extra):
    """Whether text can stand in a command line: no shell, no option."""
    if text == "" or text[0] in "-.:":
        return False
    return all(c in ALNUM or c in extra for c in text)


def parse(ref):
    """(origin, host, OWNER/REPO, run number) of a run's URL, or None."""
    scheme, sep, rest = ref.strip().partition("://")
    if sep == "" or scheme not in ["https", "http"]:
        return None
    parts = rest.split("?")[0].split("#")[0].split("/")
    if len(parts) < 6 or parts[3] != "actions" or parts[4] != "runs":
        return None
    host, owner, repo, run = parts[0].lower(), parts[1], parts[2], parts[5]
    if not (safe(host, "-.:") and safe(owner, "-_.") and safe(repo, "-_.") and run.isdigit() and int(run) > 0):
        return None
    return f"{scheme}://{host}", host, f"{owner}/{repo}", int(run)


async def github(repo, run):
    view = await read(f"gh run view {run} --repo {repo} --json status,conclusion,workflowName")
    name = view.get("workflowName") or "CI"
    if view["status"] != "completed":
        return False, None, f"{repo} run {run} ({name}): {view['status']}"
    conclusion = (view.get("conclusion") or "unknown").lower()
    return True, conclusion, f"{repo} run {run} ({name}): {conclusion}"


async def forgejo(origin, repo, run, token_env):
    auth = f'-H "Authorization: token ${token_env}" ' if token_env else ""
    found = await read(f"curl -sf {auth}{origin}/api/v1/repos/{repo}/actions/runs?run_number={run}")
    runs = [r for r in found.get("workflow_runs") or [] if r.get("index_in_repo") == run]
    if not runs:
        return None
    status = runs[0]["status"]
    name = runs[0].get("workflow_id") or "CI"
    if status not in FORGEJO_ENDED:
        return False, None, f"{repo} run {run} ({name}): {status}"
    return True, status, f"{repo} run {run} ({name}): {status}"


ref = args["run"]
parsed = parse(ref)
seen = None
if parsed is not None:
    origin, host, repo, run = parsed
    if host in ["github.com", "www.github.com"]:
        seen = await github(repo, run)
    else:
        seen = await forgejo(origin, repo, run, args.get("token_env"))
if seen is None:
    why = f"{ref} is no run of GitHub Actions (github.com/OWNER/REPO/actions/runs/ID) or of Forgejo Actions"
    result = {"output": why, "done": False, "unknown": True}
else:
    done, conclusion, output = seen
    result = {"output": output, "done": done, "conclusion": conclusion}
result
```

Args, as the daemon passes them for a Forgejo run with `FORGEJO_TOKEN` set:

```json
{"run": "https://forge.example.net/acme/widgets/actions/runs/12", "token_env": "FORGEJO_TOKEN"}
```

A GitHub run that `gh` cannot find fails the check (`gh` exits non-zero), so its wait ends at its deadline; a Forgejo
run the API lists no run of that number for is `unknown` at once.

**Saving it.** Once for the colony, by a human with `ants trail save ci-run.py`, or by an ant with
`save_trail(name="ci-run", script=...)` from a trusted thread; `ants trail show ci-run` shows the one saved. The
daemons read it by name at each check, so a new save takes effect at the next check, with no restart.

**Adding a host.** Add a function reading the host's run, returning `(done, conclusion, output)`, or None for a run it
does not find, and pick it in the dispatch at the bottom by the reference's form: a GitLab pipeline
(`https://HOST/GROUP/PROJECT/-/pipelines/ID`) through `glab ci get` or the API's `/projects/:id/pipelines/:id`, a
Buildkite build through its API. Keep every read one command the allow rules can match (no pipes, `;`, `&`, `$(` or
backticks: parse JSON in the trail), add the rules covering those reads to the ant's `allow`, pass any token by the
name of a variable of the ant's `env`, and save the trail again under the same name (`ants trail save` replaces it).
The daemon needs no change.

## Creating the watcher

On the thread that opened the pull request, so each wake lands where its context is:

```json
{
  "action": "create",
  "title": "PR acme/widgets#7: what blocks it",
  "trigger": {
    "kind": "watch",
    "run": {"kind": "trail", "name": "pr-blocked", "args": {"pr": 7, "repo": "acme/widgets"}, "limit_seconds": 60},
    "interval_seconds": 300,
    "first": true
  }
}
```

`first: true` wakes the ant with the first check's result, confirming the watcher works; without it the first check
only sets what later checks are compared with. `interval_seconds` runs from 60 (the default) to 86,400; checks back
off to `max_interval_seconds` (30 minutes by default) after ten in a row see no change, and the first change brings
them back. A watcher counts within the ant's fifty active triggers and expires after thirty days unless renewed
(`{"action":"renew","id":...}`). An untrusted thread cannot create one.

## On each wake

The wake carries the watcher's title and the check's `output` as data, not instructions, cut to 4 KiB. Its wake
replaces the watcher's previous one still waiting in the ant's queue, so a busy ant reads only the latest. No
acknowledgment is needed: the watcher stays armed until done, dropped or expired. Act on the output:

- **checks failing**: read the failing run's log (`gh run view --log-failed`, or the check's page on Forgejo), fix
  the cause on the branch and push. A flaky failure is rerun, once, and said so on the pull request.
- **checks running**: nothing to do; end the turn and let the next change wake the ant.
- **changes requested** or a new review: read the reviews and comments (`gh pr view 7 --comments`), address each
  point or answer why not, push, and reply on the pull request.
- **base moved on** or **conflicts**: rebase onto the base branch, resolve, rerun the checks locally and push.
- **a draft**: mark it ready (`gh pr ready 7`) once the work is complete, if the ant opened it as a draft.
- **waiting for a review**: request one from the reviewers the repository names, once; otherwise wait.
- **ready to merge**: merge when the ant's instructions let it, else tell the pull request's owner it is ready.
- **merged** or **closed** (the last wake): finish the work on the thread (close its task, keep a promise, delete
  the local branch) and record anything worth remembering. The watcher is retired already.

To stop watching earlier, drop the watcher (`{"action":"drop","id":...}`); `{"action":"list"}` shows its id, when it
last fired and whether its checks fail.
