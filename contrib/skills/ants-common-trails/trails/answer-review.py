meta = {
    "name": "answer-review",
    "description": "Answer the changes a review requested on the attempt's own pull request. Args: pr (required), repo, ant, max_items (12). Collects each ask at the current head, addresses each (changed, answered or declined with a reason), runs the repository's check on the exact head, pushes, replies on each comment, asks the reviewers again and keeps the merge armed. Outcome: done (head, replied), nothing-to-answer, check-failed, partial (remaining asks or review work) or step-failed.",
    "phases": ["collect", "address", "check", "push"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


COLLECTED = obj(
    {
        "branch": S,
        "head": S,
        "reviewers": LIST,
        "armed": B,
        "items": {
            "type": "array",
            "items": obj(
                {
                    "id": S,
                    "by": S,
                    "kind": {"type": "string", "enum": ["code", "docs", "test", "question", "disagree"]},
                    "ask": S,
                    "where": S,
                }
            ),
        },
    }
)
ADDRESSED = obj({"head": S, "action": {"type": "string", "enum": ["changed", "answered", "declined"]}, "reply": S})
CHECKED = obj({"head": S, "passed": B, "not_run": S, "output": S})
PUSHED = obj({"pushed": B, "head": S, "replied": LIST})
REVIEWED = obj({"head": S, "requested": LIST, "armed": B})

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
ant = A.get("ant")
cap = A.get("max_items", 12)
HOW = (
    f"The repository is {repo}; pull request {pr} is this ant's own. Work in your own clone or worktree, never "
    "another step's checkout. Follow the repository's AGENTS.md. On anthub use `anthub pr show N` (discussion and "
    "verdicts), `anthub pr comment N BODY [--path P --line L]`, `anthub pr merge N --squash`, `anthub pr create`. Say "
    "plainly what you ran and what you did not.\n"
)


async def run():
    at("collect")
    got = await ask(
        HOW + f"Read pull request {pr}: its branch, its head, who reviewed it and every change or question a reviewer "
        "asked at that head that no later commit or reply answers (a rejection's reasons and each line comment). Reply "
        "with the branch, the head, the reviewers, whether the merge is armed, and one item per ask: an id (the "
        "comment's or a number), who asked, the kind (code, docs, test, question, or disagree for one you think is "
        "wrong), what is asked and where. Change nothing.",
        ant=ant,
        schema=COLLECTED,
        label="collect",
        tips="collect",
    )
    items = got["items"]
    if not items:
        return {"outcome": "nothing-to-answer", "head": got["head"]}
    batch = items[:max(0, cap)]
    if not batch:
        return {"outcome": "partial", "head": got["head"], "remaining": [i["id"] for i in items]}

    at("address")
    head = got["head"]
    done = []
    for i in batch:
        r = await ask(
            HOW + f"On branch {got['branch']} at exactly {head} (fetch it), address this ask of {i['by']} on pull request {pr} "
            f"({i['kind']}, {i['where']}): {i['ask']}\nIf it is right, make the change in a new commit, with a test when "
            "it changes behaviour, and push nothing. If it is a question, answer it from the code. If you think it "
            "is wrong, decline it with a reason a reader can check, and make no change. Reply with the head you end on, "
            "the action (changed, answered or declined) and the reply to post under the comment.",
            ant=ant,
            schema=ADDRESSED,
            label=f"address {i['id']}",
            tips="address",
        )
        head = r["head"]
        PROGRESS["head"] = head
        done.append({**i, "action": r["action"], "reply": r["reply"]})

    at("check")
    checked = None
    for n in range(1, 3):
        checked = await ask(
            HOW + f"Run the repository's whole check (as its AGENTS.md says, as CI runs it) on branch {got['branch']} at "
            f"exactly {head}. If it fails because of the changes, fix it in a new commit and run it again; push nothing. "
            "Reply with the head you end on, whether the check exited 0 on it, what it skipped or you could not run, "
            "and the last lines of its output. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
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

    at("push")
    replies = "\n".join([f"- {d['id']} ({d['by']}, {d['action']}): {d['reply']}" for d in done])
    pushed = await ask(
        HOW + f"Push branch {got['branch']} at exactly {head} (a plain push: only new commits sit on the reviewed head), "
        f"then post each of these replies under its comment on pull request {pr}:\n{replies}\n"
        "Leave review requests and merge arming to the next step. Reply with whether the push went through, "
        "the head now on the remote and the IDs of the asks you replied to.",
        ant=ant,
        schema=PUSHED,
        label="push",
        tips="push",
    )
    if not pushed["pushed"] or pushed["head"] != head:
        return {"outcome": "check-failed", "head": pushed["head"], "output": f"checked {head}, remote has {pushed['head']}"}
    replies_posted = [i["id"] for i in batch if i["id"] in pushed["replied"]]
    remaining = [i["id"] for i in items if i["id"] not in replies_posted]
    result = {"head": head, "replied": replies_posted,
              "declined": [d["id"] for d in done if d["action"] == "declined"]}
    if remaining:
        return {**result, "outcome": "partial", "remaining": remaining}

    reviewed = await ask(
        HOW + f"Verify pull request {pr} is still at {head}. Only at that head, ask "
        f"{', '.join(got['reviewers']) or 'the reviewers'} to review again"
        + (" and restore merge arming." if got["armed"] else " and leave the merge disarmed.")
        + " Report the current head, who was asked, and whether the merge is armed.",
        ant=ant,
        schema=REVIEWED,
        label="request-review",
        tips="push",
    )
    missing = [reviewer for reviewer in got["reviewers"] if reviewer not in reviewed["requested"]]
    if reviewed["head"] != head or missing or not reviewed["requested"] or reviewed["armed"] != got["armed"]:
        return {**result, "outcome": "partial", "reported": reviewed["head"], "missing_reviewers": missing,
                "requested": reviewed["requested"], "armed": reviewed["armed"], "want_armed": got["armed"]}
    return {**result, "outcome": "done", "armed": reviewed["armed"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
