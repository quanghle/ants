meta = {
    "name": "ci-config-change",
    "description": "Change a CI configuration and measure the effect from the runner logs, such as test sharding or splitting test binaries. Measures wall time, median and p90 before and after. Args: task (required), metric, invariants, repo, runs (10), ant, checker. Reads a baseline over the last runs, makes the change with a predicted effect, measures the same metric after it, has a second step check both were measured alike and the invariants hold, then updates the measurement pull request with the before and after table. Outcome: done (pr_url, before, after), unmeasured, head-moved or step-failed.",
    "phases": ["baseline", "change", "measure", "judge", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
N = {"type": "integer"}
X = {"type": "number"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


BASELINE = obj({"metric": S, "unit": S, "n": N, "median": X, "p90": X, "failures": N, "where_time_goes": S, "method": S})
CHANGED = obj({"branch": S, "head": S, "hypothesis": S, "predicted": S, "pr": N, "pr_url": S})
MEASURED = obj({"head": S, "metric": S, "unit": S, "n": N, "median": X, "p90": X, "failures": N, "flakes": LIST, "method": S})
JUDGED = obj({"ok": B, "issues": LIST})
PUBLISHED = obj({"head": S, "pr": N, "pr_url": S})

A = args or {}
PROGRESS = {}


def arg(names, default=None):
    for name in names:
        if A.get(name) is not None:
            return A[name]
    return default


def need(names):
    value = arg(names)
    if value is None:
        raise RuntimeError(f"needs the arg {names[0]} (also read as {', '.join(names[1:]) or 'no other name'}); got {', '.join(list(A.keys()))}")
    return value


def at(name):
    PROGRESS["phase"] = name
    phase(name)


def shape(schema):
    return "Reply with one JSON object and nothing else (no prose, no code fence), with the keys " + ", ".join(list(schema["properties"].keys())) + "."


async def ask(prompt, ant=None, schema=None, label=None, tips=None):
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


task = need(["task", "goal"])
metric = arg(["metric"], "the wall time of the check the task names")
invariants = arg(["invariants"], "every check still runs and no test is skipped")
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
runs = A.get("runs", 10)
ant = A.get("ant")
checker = A.get("checker", ant)
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout. Follow the "
    "repository's AGENTS.md. On anthub `anthub ci log` prints the log of a pull request or main check, `anthub ci "
    "rerun` builds a fresh trial, `anthub queue` shows the merge queue; runner logs carry start and finish times. "
    "Say plainly what you measured and how, and what you did not.\n"
)


async def run():
    at("baseline")
    before = await ask(
        HOW + f"The task: {task}\nMeasure the baseline of {metric} from the runner logs of the last {runs} runs of the "
        "check (pull request runs and main alike, queueing reported apart from running time): the median and p90, how "
        "many runs failed, and where the time goes (per job, step or test binary). Reply with the numbers, the unit and "
        "the method (which runs, which log lines) so a second measurement can repeat it exactly. Change nothing.",
        ant=ant,
        schema=BASELINE,
        label="baseline",
        tips="baseline",
    )

    at("change")
    changed = await ask(
        HOW + f"The task: {task}\nThe baseline of {metric}: median {before['median']} {before['unit']}, p90 {before['p90']}, "
        f"time goes: {before['where_time_goes']}\nChange the CI configuration to meet the task, on a new branch, "
        f"keeping: {invariants}. State the hypothesis and the effect you predict on {metric}. Commit and push; "
        "open an unarmed measurement pull request so CI can run on the change. State that the data are pending. "
        "Reply with the branch, full head, hypothesis, prediction, pull request number and URL.",
        ant=ant,
        schema=CHANGED,
        label="change",
        tips="change",
    )

    PROGRESS["branch"], PROGRESS["head"] = changed["branch"], changed["head"]
    PROGRESS["pr_url"] = changed["pr_url"]
    if changed["pr"] <= 0 or not changed["pr_url"]:
        return {"outcome": "unmeasured", "issues": ["No measurement pull request"], "before": before}
    at("measure")
    after = await ask(
        HOW + f"Measure the effect of branch {changed['branch']} at head {changed['head']} on {metric}: get {runs} "
        f"runs of the check on exactly that head for pull request {changed['pr']} ({changed['pr_url']}). On Anthub use "
        f"`anthub ci rerun {changed['pr']}` and read each trial log before rerunning. Verify the PR head for each "
        "trial and report the full head measured. Read the logs "
        f"by this method: {before['method']}. Reply with the same numbers as the baseline, the failures, and each flaky "
        "failure (test and line) that is not in the baseline's failures. If you cannot get the runs, say so in the method. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
        ant=ant,
        schema=MEASURED,
        label="measure",
        tips="measure",
    )

    if after["head"] != changed["head"]:
        return {"outcome": "head-moved", "expected": changed["head"], "reported": after["head"], "pr_url": changed["pr_url"]}

    at("judge")
    judged = await ask(
        HOW + f"Judge a measurement of {metric}. Before: {before}. After: {after}. Branch {changed['branch']} at "
        f"{changed['head']}, change: {changed['hypothesis']}\nCheck that both were measured the same way (same runs "
        f"kind, same log lines, queueing apart), that {runs} runs back each, that no new flaky failure hides in the "
        f"after, and that the invariants hold on the branch: {invariants}. Reply with ok and each issue.",
        ant=checker,
        schema=JUDGED,
        label="judge",
        tips="judge",
    )
    if not judged["ok"] or before["n"] < runs or after["n"] < runs:
        return {"outcome": "unmeasured", "issues": judged["issues"], "before": before, "after": after, "pr_url": changed["pr_url"]}

    at("publish")
    done = await ask(
        HOW + f"Update the body of measurement pull request {changed['pr']} ({changed['pr_url']}) for {task}. "
        f"Confirm its full head is {changed['head']} before editing. On Anthub use `anthub pr edit {changed['pr']} --body-file FILE`. "
        f"Before: {before}\nAfter: {after}\nThe "
        f"body carries a table of {metric} before and after (median, p90, n, failures), the method, the runs' links, "
        f"the hypothesis ({changed['hypothesis']}), the flaky failures seen ({', '.join(after['flakes']) or 'none'}) and "
        "what was not measured. End it with the line the repository's pull requests carry for the spec. Reply with the "
        "head, PR number and URL.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if done["head"] != changed["head"] or done["pr"] != changed["pr"]:
        return {"outcome": "head-moved", "expected": changed["head"], "reported": done["head"],
                "pr_url": changed["pr_url"], "reported_pr": done["pr"]}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": done["head"], "before": before, "after": after}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
