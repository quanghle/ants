meta = {
    "name": "rebase-pr",
    "description": "Rebase a pull request onto main and re-push it. Args: pr (required), repo, base (main), check, ant. Resolves conflicts, runs the repository's compile and lint check (cargo check, clippy --all-targets) on the exact rebased head, force-pushes with lease only a head that passed, asks the reviewers again and keeps the merge armed as it was. Outcome: done (head, armed), conflict, check-failed, lost-lease, partial (review or merge state still needs work) or step-failed.",
    "phases": ["inspect", "rebase", "check", "push"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


INSPECTED = obj({"branch": S, "head": S, "base_head": S, "armed": B, "reviewers": LIST})
REBASED = obj({"head": S, "conflicts": LIST, "resolved": B, "summary": S})
CHECKED = obj({"head": S, "passed": B, "fixed": S, "output": S})
PUSHED = obj({"pushed": B, "head": S, "requested": LIST, "armed": B, "note": S})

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


pr = need(["pr", "pull_request", "pr_url", "url", "number"])
repo = arg(["repo"], "the repository the pull request belongs to (its URL, else the canonical remote specified by the local repository's instructions)")
base = A.get("base", "main")
ant = A.get("ant")
check = A.get("check") or "the repository's own check (cargo check and cargo clippy --all-targets for Rust, or what its AGENTS.md names)"
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout. Follow the "
    "repository's AGENTS.md for building and checking. On anthub use `anthub pr show N`, `anthub pr comment`, "
    "`anthub pr merge N --squash` (arms; --cancel disarms), `anthub pr create -r REVIEWER`; elsewhere the forge's CLI. "
    "Say plainly what you ran and what you did not.\n"
)


async def run():
    at("inspect")
    pull = await ask(
        HOW + f"Read pull request {pr}: its branch, its head commit, the head of {base} now, whether its merge is armed "
        "for the queue, and who reviewed or was asked to review it. Change nothing.",
        ant=ant,
        schema=INSPECTED,
        label="inspect",
        tips="inspect",
    )

    at("rebase")
    rebased = await ask(
        HOW + f"Rebase branch {pull['branch']} (pull request {pr}, head {pull['head']}) onto {base} at {pull['base_head']} "
        "in your own worktree. Resolve each conflict keeping what both sides meant: a field, enum variant, flag or "
        "table row a merged pull request added must stay beside this one's. Never drop the pull request's change to "
        "make a conflict go away. Do not push. Reply with the rebased head (git rev-parse HEAD), the files that "
        "conflicted, whether all were resolved, and what each resolution kept.",
        ant=ant,
        schema=REBASED,
        label="rebase",
        tips="rebase",
    )
    if not rebased["resolved"]:
        return {"outcome": "conflict", "conflicts": rebased["conflicts"], "summary": rebased["summary"]}

    at("check")
    head = rebased["head"]
    checked = None
    for n in range(1, 3):
        checked = await ask(
            HOW + f"Check the rebased branch {pull['branch']} at exactly {head}: run {check} on it, tests of the touched "
            "crates included. A rebase breaks what a merged pull request changed under it (a struct field added, an API "
            "renamed, a doc table): fix such breakage in a new commit on the rebased branch, do not push, and run the "
            "check again until it passes. Reply with the head you end on, whether the check exited 0 on it, what you fixed "
            "and the last lines of the output. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
            ant=ant,
            schema=CHECKED,
            label=f"check {n}",
            tips="check",
        )
        head = checked["head"]
        PROGRESS["head"] = head
        if checked["passed"]:
            break
    if not checked["passed"]:
        return {"outcome": "check-failed", "head": head, "output": checked["output"]}

    at("push")
    pushed = await ask(
        HOW + f"Push branch {pull['branch']} at exactly {head} with `git push --force-with-lease=<branch>:{pull['head']}` "
        f"(the lease is the head pull request {pr} had: refuse to overwrite anything else), then ask {', '.join(pull['reviewers']) or 'the reviewers'} "
        f"to review again on pull request {pr}"
        + (", and arm the merge again as it was armed before (it disarms on a push)." if pull["armed"] else ", leaving the merge disarmed as it was.")
        + " Reply with whether the push went through, the head now on the remote, who was asked, whether the merge is armed, and a note.",
        ant=ant,
        schema=PUSHED,
        label="push",
        tips="push",
    )
    if not pushed["pushed"]:
        return {"outcome": "lost-lease", "note": pushed["note"]}
    if pushed["head"] != head:
        return {"outcome": "check-failed", "head": pushed["head"], "output": f"pushed {pushed['head']}, checked {head}"}
    missing = [reviewer for reviewer in pull["reviewers"] if reviewer not in pushed["requested"]]
    if missing or not pushed["requested"] or pushed["armed"] != pull["armed"]:
        return {"outcome": "partial", "head": head, "missing_reviewers": missing,
                "requested": pushed["requested"], "armed": pushed["armed"], "want_armed": pull["armed"]}
    return {"outcome": "done", "head": pushed["head"], "armed": pushed["armed"], "requested": pushed["requested"], "fixed": checked["fixed"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
