meta = {
    "name": "review-pr",
    "description": "Review a pull request or the code of a review task and post the verdict. Args: pr (number or URL, required), repo, task, head, ant, skeptic, check_waits (6). Reads the task and design, reviews the diff while it reads CI on the exact head (one non-blocking current-state recheck if pending) and only when CI is missing or failed runs the repository's whole check locally, its check script as is (no CI or FORAGE_CHECK_NOLOCK, so its own lock applies), detached and one at a time per machine (steps wait on its exit file up to 8 minutes each, check_waits times), a skeptic tries to refute each blocking finding, then posts approve or changes as the reviewer's own account. Outcome: approve or changes (reason, head, url; the conductor closes the review task with it), checks-unfinished (with pending: CI still running, or the detached local run's log and exit file, to wait on and run again), retry (head drift), not-posted or step-failed.",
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
STARTED = obj({"head": S, "started": B, "workdir": S, "log": S, "exit_file": S, "ran": LIST, "not_run": S})
CI = obj({"head": S, "state": {"type": "string", "enum": ["success", "failure", "pending", "missing"]}, "checks": LIST, "failures": LIST})
POLLED = obj({"exited": B, "exit_code": {"type": "integer"}, "ran": LIST, "failures": LIST, "not_run": S})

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


def sha(text):
    words = str(text).split()
    return words[0] if words else ""


def pr_number(value):
    parts = str(value).split("?")[0].split("/")
    parts = [part for path in parts for part in path.split("#")]
    for part in reversed(parts):
        if not part:
            continue
        numeric = True
        for c in part:
            if c not in "0123456789":
                numeric = False
                break
        if numeric:
            return part
    return "pr"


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
POLLS = int(A.get("check_waits", 6))
reviewed = f" It belongs to task {A['task']} (read it with the task tool)." if A.get("task") else ""
HOW = (
    f"The repository is {repo}; pull request {pr}.{reviewed} Work in your own clone or worktree and fetch the "
    "pull request's branch from the remote. On anthub use `anthub pr show N`, `anthub pr diff N`, `anthub pr comment N "
    "BODY [--path P --line L]`, `anthub pr approve N --commit HEAD`, `anthub pr reject N BODY --commit HEAD`. Say plainly what you read, ran and did not.\n"
)


DETACH = (
    "Never run the checks in the foreground of your turn, and never make one tool call that waits longer than two "
    "minutes: a build can queue behind the machine's check slots (`scripts/check-slot.sh --status` lists them) for "
    "half an hour, and a turn that shows no progress for ten minutes is escalated. "
)

ONE_AT_A_TIME = (
    "Run at most one whole check on this machine at a time. "
    "Call the repository's check script as is, as its AGENTS.md names it, never its commands by hand in its place: "
    "set no CI, FORAGE_CHECK_NOLOCK or other variable that makes it skip its own lock or slot (forage's "
    "scripts/check.sh serialises whole runs machine-wide on ~/.cache/forage/check.lock and skips it only under CI or "
    "FORAGE_CHECK_NOLOCK=1), so the repository's own lock applies; a lock this trail adds goes on top of it, never "
    "instead of it. "
    "If the repository has `scripts/check-slot.sh`, its check "
    "takes a machine-wide slot itself (or run it under that script, as its AGENTS.md says). Otherwise the script "
    "first takes the machine-wide lock /tmp/ants-trail-check.lock, waiting while another check holds it and "
    "releasing it on exit: `L=/tmp/ants-trail-check.lock; until mkdir $L 2>/dev/null; do p=$(cat $L/pid 2>/dev/null); "
    "[ -n \"$p\" ] && ! kill -0 $p 2>/dev/null && rm -rf $L; sleep 30; done; echo $$ > $L/pid; trap 'rm -rf $L' "
    "EXIT`. "
)


def ci_prompt(head):
    return (
        HOW + f"Read the CI status of pull request {pr} at exactly {head}; run no check yourself and change nothing. On "
        "anthub `anthub --json pr show N` gives head_sha, ci and checks (each with its name and state), and "
        "`anthub ci log N --check NAME` a check's log; on GitHub `gh pr view N --json headRefOid,statusCheckRollup`. "
        "Reply with the head the CI reports on as head, and state: success when every check succeeded on that head, "
        "failure when one failed (failures: each failed check with the first lines of its log that say why), pending "
        "while one still queues or runs, missing when the repository runs no CI on pull requests or none reported on "
        "that head. checks: each check as `name: state`."
    )


async def checks(head):
    """CI's checks on the exact head when CI reports them; the repository's whole check run locally, detached and one
    at a time per machine, only when CI is missing or failed."""
    ci = await ask(ci_prompt(head), ant=skeptic, schema=CI, label="ci", tips="ci")
    if ci["state"] == "pending" and sha(ci["head"]) == head:
        ci = await ask(
            ci_prompt(head) + " This is one non-blocking current-state query: read the CI status once now, then reply "
            "at once with what it reports, including pending if it still runs. Do not sleep, wait, poll repeatedly, "
            "or post progress notes.",
            ant=skeptic,
            schema=CI,
            label="ci wait 1",
            tips="ci-wait",
        )
    PROGRESS["ci"] = {"state": ci["state"], "head": ci["head"]}
    if sha(ci["head"]) != head:
        return {"head": ci["head"], "ran": [], "failures": [], "not_run": f"CI reports on {ci['head']}", "complete": True}
    if ci["state"] == "success":
        return {"head": head, "ran": [f"CI at {head}: " + "; ".join(ci["checks"])], "failures": [], "not_run": "no local check: CI passed on the exact head", "complete": True}
    if ci["state"] == "pending":
        return {
            "head": head, "ran": [], "failures": [], "complete": False,
            "not_run": f"CI still running at {head}: " + "; ".join(ci["checks"]),
            "pending": {"ci": f"pull request {pr} at {head}"},
        }
    ci_failed = ci["failures"] if ci["state"] == "failure" else []
    why = ("CI failed at the head: " + "; ".join(ci_failed)) if ci_failed else "CI reported no checks on the head"
    log(f"{why}; running the repository's whole check locally")
    work = f"/tmp/review-{pr_number(pr)}-{head}"
    started = await ask(
        HOW + DETACH + ONE_AT_A_TIME + f"{why}. Start the repository's whole check (such as `scripts/check.sh`, as its "
        f"AGENTS.md says, as CI runs it) for pull request {pr} at exactly {head}, detached, then reply at once. If "
        f"{work} already holds a check of that head that runs or ended, reply with it instead of "
        "starting another. Else make a worktree of that commit outside your thread's own worktree (such as "
        f"`git worktree add --detach {work} {head}` from your clone), so it outlives this turn. Write "
        "one shell script there that runs the check with the log going to a file and then writes the exit status to "
        "an exit file (`...; status=$?; echo $status > EXIT; exit $status`), and start it detached so it survives the end of your turn: on macmini64 "
        "use `~/.local/bin/ants-build /bin/bash <script>` (it prints the directory with output.log and exit); elsewhere "
        "use `setsid nohup /bin/bash <script> &`. A detached shell gets no login PATH, so the script sets the PATH it "
        "needs (with `~/.ants/bin`, where nats-server lives). Reply with the head, whether the check started (or runs "
        "already), the worktree, the log, "
        "the exit file, the commands the script runs (ran) and the checks left out and why (not_run). Change nothing "
        "in the pull request.",
        ant=skeptic,
        schema=STARTED,
        label="checks",
        tips="checks",
    )
    if not started["started"]:
        return {"head": started["head"], "ran": [], "failures": ci_failed, "not_run": "local check not started: " + started["not_run"], "complete": False}
    PROGRESS["checks"] = {"log": started["log"], "exit_file": started["exit_file"], "workdir": started["workdir"]}
    for n in range(POLLS):
        got = await ask(
            HOW + DETACH + f"The whole check of pull request {pr} at {head} runs detached in {started['workdir']} (it "
            f"may first wait for the machine's one check at a time): commands {'; '.join(started['ran'])}; log "
            f"{started['log']}; exit file {started['exit_file']}. Wait for the exit file in pieces of at most two "
            "minutes each (a short sleep-and-test, or a monitor with a two-minute timeout), each followed by a "
            "one-line note of where the log stands, for at most eight minutes in all, then reply. Set exited to true "
            "only once the exit file exists, with its status as exit_code (-1 while it runs). On a non-zero status "
            "read the log and list each failing check with its first lines, saying whether it lies in code the "
            "pull request touches. "
            "Report the checks that ran and those that did not, and why. Change nothing.",
            ant=skeptic,
            schema=POLLED,
            label=f"checks wait {n + 1}",
            tips="checks-wait",
        )
        if got["exited"]:
            failures = got["failures"]
            if got["exit_code"] != 0 and not failures:
                failures = [f"checks exited {got['exit_code']}; log {started['log']}"]
            ran = [f"CI at {head}: " + "; ".join(ci["checks"])] if ci["checks"] else []
            not_run = got["not_run"] or started["not_run"]
            if ci_failed and not failures:
                not_run = f"CI failed at {head} ({'; '.join(ci_failed)}) but the local check passed: not counted, rerun CI. " + not_run
            return {"head": started["head"], "ran": ran + (got["ran"] or started["ran"]), "failures": failures, "not_run": not_run, "complete": True}
        log(f"local check still running after wait {n + 1} of {POLLS}: {got['not_run']}")
    return {
        "head": started["head"],
        "ran": started["ran"],
        "failures": [],
        "not_run": f"{why}; the local check still runs detached after {POLLS} waits of up to 8 minutes: log {started['log']}, exit file {started['exit_file']} in {started['workdir']}",
        "complete": False,
        "pending": {"log": started["log"], "exit_file": started["exit_file"], "workdir": started["workdir"]},
    }


async def run():
    at("understand")
    known = await ask(
        HOW + "Read the pull request's description, the task it serves and its acceptance, and any design or spec it "
        "cites (docs, spec, an architect's note). Reply with the goal, each acceptance point, the design in a few "
        "sentences, the head commit under review (its full hash alone) and the risks that deserve a close look. Change nothing.",
        ant=ant,
        schema=UNDERSTOOD,
        label="understand",
        tips="understand",
    )
    head = sha(A.get("head") or known["head"])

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
    running = checks(head)
    found, ran = await parallel(reviewing, running)
    PROGRESS["head"] = head
    if sha(found["head"]) != head or sha(ran["head"]) != head:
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
        return {"outcome": "checks-unfinished", "head": head, "ran": ran["ran"], "not_run": ran["not_run"], "pending": ran.get("pending"), "findings": standing}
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
    if sha(posted["head"]) != head:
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
