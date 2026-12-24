meta = {
    "name": "code-change",
    "description": "Make a small code change with tests and publish the PR, armed unless held, checks are unresolved or publication is explicitly unarmed. Fixes bugs in a daemon, checker or wait with a focused unit test. Args: task (required), task_id, acceptance, repo, branch, spec, ant, reviewer, rounds (3), arm (true). Plans, implements test-first, retries an exact-head review that has no verdict, reuses exact-head CI or runs the repository's whole check one at a time, honors no-push holds, reads task notes and PR discussion, and disarms on holds or head drift. Pending required checks may arm only when the forge enforces them before merge. Outcome: done (pr_url, head, not_run), unarmed, held, checks-unresolved, rejected, no-verdict, check-failed, head-moved, partial or step-failed.",
    "phases": ["plan", "change", "check", "publish"],
}

S = {"type": "string"}
B = {"type": "boolean"}
LIST = {"type": "array", "items": S}


def obj(props):
    return {"type": "object", "properties": props, "required": list(props.keys())}


PLAN = obj({"files": LIST, "tests": LIST, "docs": LIST, "plan": S})
CHANGED = obj({"branch": S, "head": S, "pushed": B, "checkout": S, "holds": LIST, "tests_added": LIST, "summary": S})
READ = obj({"head": S, "approved": B, "comments": S})
CHECKED = obj({"head": S, "passed": B, "not_run": S, "output": S})
PUBLISHED = obj({"head": S, "pr_url": S, "merge_state": {"type": "string", "enum": ["disarmed", "armed", "unknown"]},
                 "holds": LIST, "errors": LIST})
ARMED = obj({"head": S, "armed": B, "checked": B, "held": B, "checks_passed": B, "checks_pending": B,
             "checks_enforced": B, "holds": LIST, "errors": LIST})
DISARMED = obj({"head": S, "armed": B, "errors": LIST})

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
    if label is not None:
        PROGRESS["step"] = label
    return await agent(prompt + "\n" + shape(schema), ant=ant, schema=schema, label=label, tips=tips)


async def disarm(pr_url):
    result = await ask(
        HOW + f"On pull request {pr_url}, disarm the merge now (anthub: `anthub pr merge N --cancel`), "
        "and verify that it is disarmed. Do not arm it. Report the current head, whether it is still armed, "
        "and any errors; if the merge state cannot be read, report armed true conservatively.",
        ant=ant,
        schema=DISARMED,
        label="disarm",
        tips="publish",
    )
    PROGRESS["pr_url"] = pr_url
    PROGRESS["merge_state"] = "armed" if result["armed"] else "disarmed"
    return result


task = need(["task", "goal"])
task_id = A.get("task_id") or task
acceptance = arg(["acceptance"], "the acceptance the task states: read it")
repo = arg(["repo"], "the local repository's canonical remote as specified by its instructions")
ant = A.get("ant")
reviewer = A.get("reviewer", ant)
rounds = A.get("rounds", 3)
spec = A.get("spec") or "the Spec line the repository's pull requests carry"
branch = A.get("branch") or "a new branch named for the change"
arm = arg(["arm", "arm_merge", "auto_merge"], True)
if arm is not True and arm is not False:
    raise RuntimeError("arm must be true or false")
HOW = (
    f"The repository is {repo}. Work in your own clone or worktree, never another step's checkout unless a hold "
    "explicitly provides a shared checkout, and fetch branches from the remote. Follow the repository's AGENTS.md "
    "for building, checking, branching, committing, "
    "docs and opening pull requests; on anthub `anthub pr create` opens one. Say plainly what you ran and what you "
    "did not.\n"
)

ONE_AT_A_TIME = (
    "First read CI on this exact head: if it is already the head of a pull request or pushed branch whose CI passed "
    "on it (on anthub `anthub --json pr show N` gives head_sha and ci), that is the check: run nothing locally, say "
    "so in not_run and reply passed. Otherwise "
    "run the whole check locally, at most one on this machine at a time and never a second of your own beside it. "
    "Call the repository's check script as is, as its AGENTS.md names it, never its commands by hand in its place: "
    "set no CI, FORAGE_CHECK_NOLOCK or other variable that makes it skip its own lock or slot (forage's "
    "scripts/check.sh serialises whole runs machine-wide on ~/.cache/forage/check.lock and skips it only under CI or "
    "FORAGE_CHECK_NOLOCK=1), so the repository's own lock applies; a lock this trail adds goes on top of it, never "
    "instead of it. "
    "If "
    "the repository has `scripts/check-slot.sh`, its check takes a machine-wide slot itself (or run it under that "
    "script, as its AGENTS.md says). Otherwise take the machine-wide lock /tmp/ants-trail-check.lock first, waiting "
    "while another check holds it and releasing it on exit, in the script that runs the check: "
    "`L=/tmp/ants-trail-check.lock; until mkdir $L 2>/dev/null; do p=$(cat $L/pid 2>/dev/null); [ -n \"$p\" ] && "
    "! kill -0 $p 2>/dev/null && rm -rf $L; sleep 30; done; echo $$ > $L/pid; trap 'rm -rf $L' EXIT`. "
)

HOLDS = (
    "Read the latest task notes (the task tool's show action, or `ants task show` if the board ID is known; "
    "if recent events omit notes, use `ants task history ID`) and the PR discussion: on anthub use `anthub pr show N` "
    "(including approvals, rejections, review bodies and line comments); elsewhere use the forge's equivalent. "
    "Read recent notes and discussion, including any later explicit lift of a hold by its holder or someone "
    "authorized to clear it. An open hold says do not arm, merge or push, to stay unarmed, wait for a person's "
    "decision, or equivalent; it is not cleared by an approval, silence or passage of time. Report each still-open "
    "hold with its source and text in holds. "
)


def same_head(said, head):
    said = (said or "").strip().lower()
    return bool(said) and (said == head.lower() or (len(said) >= 7 and head.lower().startswith(said)))


async def verdict(changed, n):
    for attempt in range(1, 3):
        try:
            read = await ask(
                HOW + f"Read the diff of branch {changed['branch']} at exactly {changed['head']} against main as a "
                f"reviewer, with no part in writing it. The task: {task}\nAcceptance: {acceptance}\n"
                f"{checkout(changed)}"
                "Approve only if the diff does what the task says and no more, the tests would fail without the change, "
                "and the docs agree with the code. Reply with the head you read, approved and, if not, what to change. "
                "If the read cannot be finished, reply approved false and say why.",
                ant=reviewer,
                schema=READ,
                label=f"read {n}" + ("" if attempt == 1 else f" again {attempt}"),
                tips="read",
            )
        except RuntimeError as e:
            log(f"read {n}, attempt {attempt}: no verdict, the step failed: {str(e)[:600]}")
            continue
        if not same_head(read["head"], changed["head"]):
            log(f"read {n}, attempt {attempt}: no verdict, the read names head {read['head']}, not {changed['head']}")
            continue
        return read
    log(f"read {n}: no verdict for {changed['head']} after 2 attempts; stopping before the check, the merge not armed")
    return None


def checkout(changed):
    if not changed["pushed"] and changed["checkout"]:
        return (f"The branch was not pushed: {', '.join(changed['holds'])}. "
                f"Use the shared checkout {changed['checkout']} at that exact head (the explicit exception for a "
                "no-push hold); if inaccessible, report why "
                "rather than push or claim approval. ")
    return ""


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
            "reason the task names, then change the code until it passes; update the docs the change touches. "
            f"Before the first push, read holds for task {task} (task ID: {task_id}). {HOLDS}"
            "If either source cannot be read, do not push; report that in holds and summary. "
            "Only a hold that forbids pushing stops the push: commit without pushing and give a checkout path accessible "
            "to later steps (the same machine and ant). Any other hold, including 'open the PR but stay unarmed', "
            "does not stop pushing: push, then open the PR disarmed if publication is reached. Reply with the branch, "
            "exact committed head, whether it was pushed (true if this step pushed or it was already remote at the "
            "exact head; false if only local), checkout path when only local, open holds, tests added and a summary.",
            ant=ant,
            schema=CHANGED,
            label=f"change {n}",
            tips="change",
        )
        PROGRESS["branch"], PROGRESS["head"] = changed["branch"], changed["head"]
        PROGRESS["holds"] = changed["holds"]
        read = await verdict(changed, n)
        if read is None:
            return {"outcome": "no-verdict", "branch": changed["branch"], "head": changed["head"], "progress": PROGRESS}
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
            HOW + ONE_AT_A_TIME + f"Run the repository's whole check (the one its AGENTS.md says to run before finishing, as CI runs it) on branch "
            f"{changed['branch']} at exactly {head}. {checkout(changed)}"
            "If it fails because of this change, fix it in a new commit and "
            "run the whole check again; push nothing. Reply with the head you end on, whether the check exited 0 on it, "
            "which checks it skipped or you could not run and why, and the last lines of its output. This can take "
            "half an hour: use the repository's detached check policy when it says to, or run in the foreground with "
            "a long timeout; reply only once it has exited. ",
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

    at("publish")
    done = await ask(
        HOW + f"Branch {changed['branch']} at exactly {head} passed the repository's check. {checkout(changed)}"
        f"Read the latest task notes for {task} (task ID: {task_id}) and the PR discussion of an existing pull "
        "request for this branch before publication, if it exists (on anthub `anthub pr list --json` and "
        f"`anthub pr show N`). {HOLDS}If either source cannot be read, do not push; report that in errors. If an open hold is "
        "found, disarm an existing merge with `anthub pr merge N --cancel`. Only a hold that forbids pushing stops "
        "the push; a hold like 'open the PR but stay unarmed' does not. If an earlier no-push hold remains open, "
        "do not push; a checked head already remote can still open an unarmed PR. Otherwise push a branch not yet "
        "remote or fast-forward an ancestor (never overwrite a different head), and verify the remote. "
        f"Open the pull request for the task: {task}\nIn the body say what changed and "
        f"why, the tests added, and what was not run: {checked['not_run']}. End it with {spec}. "
        "Open it without arming the merge: do not pass any merge-arming flags to create; if it already exists, reuse it. "
        "If the forge auto-arms it, explicitly disarm immediately (anthub: `anthub pr merge N --cancel`) and verify "
        "the state. Do not arm or re-arm in this step. "
        "If the branch is not at the checked head on the remote after your push, say so in the head you report; "
        "never arm after head drift, and disarm an existing merge for a different head. "
        "Reply with the head on the remote, the pull request's URL, the merge state (disarmed, armed or unknown) "
        "the still-open holds and any errors (empty when none); if no remote head exists, use an empty head.",
        ant=ant,
        schema=PUBLISHED,
        label="publish",
        tips="publish",
    )
    publish_errors = done["errors"]
    if done["pr_url"]:
        PROGRESS["pr_url"] = done["pr_url"]
    PROGRESS["merge_state"] = done["merge_state"]
    PROGRESS["holds"] = done["holds"]
    PROGRESS["held"] = bool(done["holds"])
    publication = {"pr_url": done["pr_url"], "head": head, "held": bool(done["holds"]), "holds": done["holds"],
                   "errors": publish_errors}
    if done["holds"] and done["pr_url"] and done["merge_state"] != "disarmed":
        disarmed = await disarm(done["pr_url"])
        publication["errors"] = publish_errors + disarmed["errors"]
        if disarmed["head"] != head:
            publication["pushed"] = disarmed["head"]
        if disarmed["armed"]:
            if not disarmed["errors"]:
                publication["errors"] = publication["errors"] + ["merge still armed after disarm"]
            return {**publication, "outcome": "partial", "armed": True, "remaining": "disarm the merge"}
        publication["armed"] = False
    if done["holds"]:
        return {**publication, "outcome": "held", "pushed": publication.get("pushed", done["head"]),
                "remaining": "resolve open holds before publishing or arming"}
    if not done["pr_url"] and done["head"] != head:
        return {**publication, "outcome": "head-moved", "checked": head, "pushed": done["head"],
                "remaining": "open or locate the pull request"}
    if not done["pr_url"]:
        return {**publication, "outcome": "partial", "remaining": "open or locate the pull request"}
    if done["merge_state"] != "disarmed":
        disarmed = await disarm(done["pr_url"])
        publish_errors = publish_errors + disarmed["errors"]
        drift = {}
        if disarmed["head"] != head:
            drift = {"checked": head, "pushed": disarmed["head"]}
        if disarmed["armed"]:
            if not disarmed["errors"]:
                publish_errors = publish_errors + ["merge still armed after disarm"]
            return {**drift, "outcome": "partial", "pr_url": done["pr_url"], "head": head, "armed": True,
                    "remaining": "disarm the merge", "errors": publish_errors}
        if drift:
            return {**drift, "outcome": "head-moved", "pr_url": done["pr_url"], "head": head, "armed": False,
                    "errors": publish_errors}
    if done["head"] != head:
        return {"outcome": "head-moved", "checked": head, "pushed": done["head"], "head": head, "pr_url": done["pr_url"],
                "errors": publish_errors}

    merge = await ask(
        HOW + f"On pull request {done['pr_url']} for task {task} (task ID: {task_id}), verify the PR is still at "
        f"exactly {head}. {HOLDS}Set held true if any remains. Report checked true only if both task "
        "notes and PR discussion were read and the merge state is known; false if any is unavailable or ambiguous. "
        "Report checks_passed true only when the PR checks for this exact head are green, or none are configured. "
        "Report checks_pending true only when required checks are pending but none failed or are unknown; "
        "checks_enforced true only when the forge is known to prevent merging while required checks are pending or "
        "failed (Anthub enforces them). Pending required checks are safe to arm only when enforced; failed or unknown "
        "checks are never safe to arm. Do not arm if either source could not be read, checks are unresolved, or the "
        "head moved. If a hold is still open, either source could not be read, checks are unresolved, or the head "
        "moved, disarm if the merge is armed (anthub: "
        "`anthub pr merge N --cancel`). "
        + ("If the head matches, both sources were checked, neither has an open hold and checks passed or pending checks are enforced, Arm the merge (anthub: `anthub pr merge N --squash`). " if arm else "Publication is explicitly unarmed: leave the merge disarmed; disarm if it is already armed. Do not arm it. ")
        + "If it is not possible to read or change the merge state, report that in errors and do not claim it is disarmed; "
        "if its state cannot be read, report armed true conservatively and checked false. "
        "Reply with the current head, whether the merge is armed after any action, whether both sources were checked, "
        "whether a hold is open, whether the PR checks passed, are pending and are enforced, the still-open holds and "
        "any errors (each empty only when none).",
        ant=ant,
        schema=ARMED,
        label="arm",
        tips="publish",
    )
    held = merge["held"] or len(merge["holds"]) > 0
    PROGRESS["merge_state"] = "armed" if merge["armed"] else "disarmed"
    PROGRESS["held"] = held
    PROGRESS["holds"] = merge["holds"]
    result = {"pr_url": done["pr_url"], "head": head, "armed": merge["armed"], "checked": merge["checked"],
              "held": held, "checks_passed": merge["checks_passed"], "checks_pending": merge["checks_pending"],
              "checks_enforced": merge["checks_enforced"], "holds": merge["holds"],
              "errors": publish_errors + merge["errors"]}
    checks_safe = merge["checks_passed"] or (merge["checks_pending"] and merge["checks_enforced"])
    moved = merge["head"] != head
    if moved:
        result = {**result, "checked_head": head, "reported": merge["head"]}
    if merge["armed"] and (held or not merge["checked"] or not checks_safe or moved or not arm):
        disarmed = await disarm(done["pr_url"])
        result["armed"] = disarmed["armed"]
        result["errors"] = result["errors"] + disarmed["errors"]
        if disarmed["armed"] and not disarmed["errors"]:
            result["errors"] = result["errors"] + ["merge still armed after disarm"]
        if disarmed["head"] != head:
            moved = True
            result = {**result, "checked_head": head, "reported": disarmed["head"]}
    if result["armed"] and (held or not merge["checked"] or not checks_safe or moved or not arm):
        return {**result, "outcome": "partial", "remaining": "disarm the merge"}
    if moved:
        return {**result, "outcome": "head-moved"}
    if held:
        return {**result, "outcome": "held", "remaining": "resolve open holds before arming"}
    if not merge["checked"]:
        return {**result, "outcome": "partial", "remaining": "read task notes and PR discussion before arming"}
    if not checks_safe:
        return {**result, "outcome": "checks-unresolved", "remaining": "wait for checks on the exact head before arming"}
    if not arm:
        return {**result, "outcome": "unarmed", "remaining": "merge left disarmed by request"}
    if not result["armed"]:
        return {**result, "outcome": "partial", "remaining": "arm the merge"}
    return {**result, "outcome": "done", "not_run": checked["not_run"]}


async def guarded():
    try:
        return await run()
    except RuntimeError as e:
        step = PROGRESS.get("step")
        errors = [str(e)]
        result = {"outcome": "step-failed", "error": str(e), "progress": PROGRESS}
        if step not in ["publish", "arm", "disarm"]:
            return result
        pr_url = PROGRESS.get("pr_url")
        if not pr_url:
            if step == "publish":
                PROGRESS["merge_state"] = "unknown"
                return {**result, "armed": True, "held": bool(PROGRESS.get("holds", [])),
                        "holds": PROGRESS.get("holds", []), "errors": errors,
                        "remaining": "locate the pull request; it may exist and may be armed, then disarm if armed"}
            return result
        if step == "arm":
            PROGRESS["merge_state"] = "unknown"
        result = {**result, "pr_url": pr_url, "armed": PROGRESS.get("merge_state") != "disarmed",
                  "held": bool(PROGRESS.get("holds", [])), "holds": PROGRESS.get("holds", []), "errors": errors}
        try:
            recovered = await disarm(pr_url)
        except RuntimeError as retry:
            errors.append(str(retry))
        else:
            errors.extend(recovered["errors"])
            result["armed"] = recovered["armed"]
            if not recovered["armed"]:
                PROGRESS["step"] = step
                result["errors"] = errors
                return result
            if not recovered["errors"]:
                errors.append("merge still armed after disarm")
        PROGRESS["step"] = step
        return {**result, "outcome": "partial", "armed": True, "errors": errors,
                "remaining": "disarm the merge"}


await guarded()
