meta = {
    "name": "review-pr",
    "description": "Review a pull request or the code of a review task and post the verdict. Args: pr (number or URL, required), repo, task, head, ant, skeptic. Reads the task and design, reviews the diff while a second step runs the checks that matter on the exact head, a skeptic tries to refute each blocking finding, then posts approve or changes as the reviewer's own account. Outcome: approve or changes (reason, head, url; the conductor closes the review task with it), checks-unfinished, retry (head drift), not-posted or step-failed.",
    "phases": ["understand", "review", "verify", "verdict"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


UNDERSTOOD = obj({"goal": S, "acceptance": LIST, "design": S, "head": S, "risks": LIST})
FINDINGS = obj(
    {
        "head": S,
        "findings": {
            "type": "array",
            "items": obj(
                {
                    "file": S,
                    "line": {"type": "integer"},
                    "issue": S,
                    "severity": {"type": "string", "enum": ["blocker", "important", "nit"]},
                }
            ),
        }
    }
)
RAN = obj({"head": S, "ran": LIST, "failures": LIST, "not_run": S, "complete": B})
VERDICT = obj({"real": B, "reason": S})
POSTED = obj({"posted": B, "head": S, "url": S})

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
repo = arg(["repo"], "the repository the pull request URL names, else the canonical remote specified by the local repository's instructions")
ant = A.get("ant")
skeptic = A.get("skeptic", ant)
reviewed = f" It belongs to task {A['task']} (read it with the task tool)." if A.get("task") else ""
HOW = (
    f"The repository is {repo}; pull request {pr}.{reviewed} Work in your own clone or worktree and fetch the "
    "pull request's branch from the remote. On anthub use `anthub pr show N`, `anthub pr diff N`, `anthub pr comment N "
    "BODY [--path P --line L]`, `anthub pr approve N --commit HEAD`, `anthub pr reject N BODY --commit HEAD`. Say plainly what you read, ran and did not.\n"
)


async def run():
    at("understand")
    known = await ask(
        HOW + "Read the pull request's description, the task it serves and its acceptance, and any design or spec it "
        "cites (docs, spec, an architect's note). Reply with the goal, each acceptance point, the design in a few "
        "sentences, the head commit under review and the risks that deserve a close look. Change nothing.",
        ant=ant,
        schema=UNDERSTOOD,
        label="understand",
        tips="understand",
    )
    head = A.get("head") or known["head"]

    at("review")
    reviewing = ask(
        HOW + f"Review the diff of pull request {pr} at exactly {head}. Goal: {known['goal']}\nAcceptance: "
        f"{'; '.join(known['acceptance'])}\nDesign: {known['design']}\nLook first at: {'; '.join(known['risks'])}\n"
        "Report only defects that change behaviour, break the acceptance or the design, break a rule of the "
        "repository's AGENTS.md, or leave a missing test; each with file, line in the new file, one sentence on what "
        "goes wrong, and a severity: blocker (cannot merge as is), important, or nit. Report the full commit reviewed. Reply with an empty list when "
        "the change is sound.",
        ant=ant,
        schema=FINDINGS,
        label="diff",
        tips="diff",
    )
    running = ask(
        HOW + f"Run the checks that matter for pull request {pr} at exactly {head}: the tests of the crates or packages "
        "it touches, the linter, the doc build, and any script it adds or changes, each as the repository's CI runs "
        "it. Reply with the head you ran on, each check run, each failure with its first lines, and the checks you did "
        "not run and why. Set complete to true only when every check you started has exited. Change nothing. This can take half an hour: run it in the foreground with a long timeout, or start it detached and poll until it exits, and reply only once it has exited; an earlier reply is wrong. ",
        ant=skeptic,
        schema=RAN,
        label="checks",
        tips="checks",
    )
    found, ran = await parallel(reviewing, running)
    PROGRESS["head"] = head
    if found["head"] != head or ran["head"] != head:
        return {"outcome": "retry", "head": head, "reviewed": found["head"], "checked": ran["head"]}

    at("verify")

    async def verify(f):
        where = f"{f['file']}:{f['line']}"
        try:
            v = await ask(
                HOW + f"A reviewer claims a defect at {where} in pull request {pr} at {head}: {f['issue']}\n"
                "Read the code and try to refute the claim. Set real to true only if the defect holds, and say why.",
                ant=skeptic,
                schema=VERDICT,
                label=f"verify {where}",
                tips="verify",
            )
        except RuntimeError as e:
            return {**f, "real": True, "reason": f"not verified, kept: {e}"}
        return {**f, "real": v["real"], "reason": v["reason"]}

    weighty = [f for f in found["findings"] if f["severity"] != "nit"]
    nits = [f for f in found["findings"] if f["severity"] == "nit"]
    checked = await parallel(*[verify(f) for f in weighty])
    standing = [f for f in checked if f["real"]]
    log(f"{len(standing)} of {len(weighty)} findings stand, {len(nits)} nits, {len(ran['failures'])} failed checks")

    at("verdict")
    if not ran["complete"]:
        return {"outcome": "checks-unfinished", "head": head, "ran": ran["ran"], "not_run": ran["not_run"], "findings": standing}
    verdict = "changes" if standing or ran["failures"] else "approve"
    reason = "; ".join([f"{f['file']}:{f['line']} {f['issue']}" for f in standing] + ran["failures"])
    if not reason:
        reason = f"checked at {head}: {'; '.join(ran['ran'])}"
    posted = await ask(
        HOW + f"Post your verdict on pull request {pr} first, as your own account, at head {head}: {verdict}. "
        f"Reasons: {reason}\nNits to mention, not blocking: {'; '.join([f['file'] + ':' + str(f['line']) + ' ' + f['issue'] for f in nits]) or 'none'}\n"
        f"Checks not run: {ran['not_run']}\nComment each finding on its line with `anthub pr comment`, then "
        + (f"`anthub pr reject N BODY --commit {head}` (use the reasons as BODY)" if verdict == "changes" else f"`anthub pr approve N --commit {head}`")
        + " (it approves the commit reviewed: confirm the head is still the one you reviewed). Reply with whether it "
        "was posted, the head it was posted at and the URL.",
        ant=ant,
        schema=POSTED,
        label="post",
        tips="post",
    )
    if posted["head"] != head:
        return {"outcome": "retry", "head": head, "reported": posted["head"], "url": posted["url"]}
    if not posted["posted"]:
        return {"outcome": "not-posted", "verdict": verdict, "reason": reason}
    return {"outcome": verdict, "reason": reason, "head": posted["head"], "url": posted["url"], "findings": standing}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        return {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}


await guarded()
