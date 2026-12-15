meta = {
    "name": "docs-change",
    "description": "Make a small docs, README or spec change and open the PR with its Spec line. Args: task (required), repo, files, spec, branch, ant, checker. Edits, has a second step check every link, anchor, path, flag and command the edited text names against the repository, then opens the pull request. Outcome: done (pr_url), broken (the checker's findings after two rounds), head-moved or step-failed.",
    "phases": ["edit", "check", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


EDITED = obj({"branch": S, "head": S, "files": LIST, "summary": S})
CHECKED = obj({"head": S, "ok": B, "broken": LIST})
PUBLISHED = obj({"head": S, "pr_url": S, "checks_run": S})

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
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
ant = A.get("ant")
checker = A.get("checker", ant)
spec = A.get("spec") or "Spec: none, a docs change"
scope = f" Edit only {', '.join(A['files'])}." if A.get("files") else ""
branch = A.get("branch") or "a new branch named for the change"
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout. Follow the "
    "repository's AGENTS.md: its docs rules (wording, pronouns, wrapping) and how pull requests are opened. A pull "
    "request that is not itself spec work leaves docs/spec/* to the spec's owners. Say plainly what you ran and what you did not.\n"
)


async def run():
    at("edit")
    broken = "none yet"
    edited = None
    checked = None
    for n in range(1, 3):
        edited = await ask(
            HOW + f"The task: {task}\n{scope} Make the smallest edit that does what the task asks, on {branch}; where "
            "the text states a fact (a flag, a default, a path, a behaviour), read the code and confirm it first. Commit and "
            f"push. Problems found by the earlier check, to fix: {broken}\n"
            "Reply with the branch, the head you pushed and the files changed.",
            ant=ant,
            schema=EDITED,
            label=f"edit {n}",
            tips="edit",
        )
        at("check")
        checked = await ask(
            HOW + f"Check the documentation edit on branch {edited['branch']} at exactly {edited['head']} (git diff against "
            f"main): for every relative link and anchor in the changed files confirm the target file and heading exist; "
            "for every path, command, flag, config key and default the changed text names, confirm it in the code or "
            "the other docs; run the repository's doc checks if its AGENTS.md names any (cargo doc, a link checker). "
            f"The task was: {task}. Also list every part of the task the edit leaves undone. Change no code. Reply with "
            "the head you checked, whether all is well, and one line for each problem (file, line, what is wrong).",
            ant=checker,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        PROGRESS["branch"], PROGRESS["head"] = edited["branch"], edited["head"]
        if checked["ok"] and checked["head"] == edited["head"]:
            break
        broken = "; ".join(checked["broken"]) or "the check ran at another head than the edit's"
    if not (checked["ok"] and checked["head"] == edited["head"]):
        return {"outcome": "broken", "branch": edited["branch"], "broken": checked["broken"]}

    at("publish")
    done = await ask(
        HOW + f"Open a pull request for branch {edited['branch']} at exactly {edited['head']}, whose edit is: {edited['summary']}\n"
        f"The task: {task}\nIn the body say what changed and why, and end it with the line `{spec}` (or the line the "
        "repository's convention asks for). Run the repository's checks that cover docs before opening. Reply with the "
        "head, the pull request's URL and the checks you ran.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    if done["head"] != edited["head"]:
        return {"outcome": "head-moved", "checked": edited["head"], "reported": done["head"], "pr_url": done["pr_url"]}
    return {"outcome": "done", "pr_url": done["pr_url"], "head": done["head"], "files": edited["files"], "checks_run": done["checks_run"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
