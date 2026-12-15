meta = {
    "name": "code-change",
    "description": "Make a small code change with tests and open the armed PR. Args: task (required), acceptance, repo, branch, spec, ant, reviewer, rounds (3). Plans, implements test-first, has a second step read the diff against the acceptance, runs the repository's whole check on the exact head, pushes, opens the pull request and arms the merge. Outcome: done (pr_url, head, not_run), rejected, check-failed, head-moved, partial (merge still disarmed) or step-failed.",
    "phases": ["plan", "change", "check", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


PLAN = obj({"files": LIST, "tests": LIST, "docs": LIST, "plan": S})
CHANGED = obj({"branch": S, "head": S, "tests_added": LIST, "summary": S})
READ = obj({"approved": B, "comments": S})
CHECKED = obj({"head": S, "passed": B, "not_run": S, "output": S})
PUBLISHED = obj({"head": S, "pr_url": S, "armed": B})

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
acceptance = arg(["acceptance"], "the acceptance the task states: read it")
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
ant = A.get("ant")
reviewer = A.get("reviewer", ant)
rounds = A.get("rounds", 3)
spec = A.get("spec") or "the Spec line the repository's pull requests carry"
branch = A.get("branch") or "a new branch named for the change"
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout, and fetch "
    "branches from the remote. Follow the repository's AGENTS.md for building, checking, branching, committing, "
    "docs and opening pull requests; on anthub `anthub pr create` opens one and `anthub pr merge N --squash` arms the "
    "merge. Say plainly what you ran and what you did not.\n"
)


async def run():
    at("plan")
    plan = await ask(
        HOW + f"The task: {task}\nAcceptance: {acceptance}\nLocate the code to change, the tests that cover it or "
        "should, and the docs that describe it. Reply with the files, the tests to add or change, the docs to update "
        "and a short plan. Change nothing.",
        ant=ant,
        schema=PLAN,
        label="plan",
        tips="plan",
    )

    at("change")
    comments = "none yet"
    changed = None
    for n in range(1, rounds + 1):
        changed = await ask(
            HOW + f"Implement the task on {branch}: {task}\nAcceptance: {acceptance}\nPlan: {plan['plan']} "
            f"(files {', '.join(plan['files'])}; tests {', '.join(plan['tests'])}; docs {', '.join(plan['docs'])})\n"
            f"Review comments of an earlier round to address: {comments}\nWrite the test first and see it fail for the "
            "reason the task names, then change the code until it passes; update the docs the change touches. Commit "
            "and push. Reply with the branch, the head you pushed, the tests added and a summary.",
            ant=ant,
            schema=CHANGED,
            label=f"change {n}",
            tips="change",
        )
        PROGRESS["branch"], PROGRESS["head"] = changed["branch"], changed["head"]
        read = await ask(
            HOW + f"Read the diff of branch {changed['branch']} at exactly {changed['head']} against main as a reviewer, "
            f"with no part in writing it. The task: {task}\nAcceptance: {acceptance}\nApprove only if the diff does what "
            "the task says and no more, the tests would fail without the change, and the docs agree with the code. "
            "Reply with approved and, if not, what to change.",
            ant=reviewer,
            schema=READ,
            label=f"read {n}",
            tips="read",
        )
        if read["approved"]:
            break
        comments = read["comments"]
    if not read["approved"]:
        return {"outcome": "rejected", "branch": changed["branch"], "comments": comments}

    at("check")
    head = changed["head"]
    checked = None
    for n in range(1, 3):
        checked = await ask(
            HOW + f"Run the repository's whole check (the one its AGENTS.md says to run before finishing, as CI runs it) on branch "
            f"{changed['branch']} at exactly {head}. If it fails because of this change, fix it in a new commit and "
            "run the whole check again; push nothing. Reply with the head you end on, whether the check exited 0 on it, "
            "which checks it skipped or you could not run and why, and the last lines of its output. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
            ant=ant,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        head = checked["head"]
        if checked["passed"]:
            break
    if not checked["passed"]:
        return {"outcome": "check-failed", "head": head, "output": checked["output"]}

    at("publish")
    done = await ask(
        HOW + f"Branch {changed['branch']} at exactly {head} passed the repository's check. Push it if it is not pushed, "
        f"open the pull request for the task: {task}\nIn the body say what changed and why, the tests added, and what "
        f"was not run: {checked['not_run']}. End it with {spec}. Arm the merge. If the branch is not at {head} on the "
        "remote after your push, say so in the head you report. Reply with the head on the remote, the pull request's URL "
        "and whether the merge is armed.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if done["head"] != head:
        return {"outcome": "head-moved", "checked": head, "pushed": done["head"]}
    if not done["armed"]:
        return {"outcome": "partial", "pr_url": done["pr_url"], "head": head, "remaining": "arm the merge"}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": head, "armed": done["armed"], "not_run": checked["not_run"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
