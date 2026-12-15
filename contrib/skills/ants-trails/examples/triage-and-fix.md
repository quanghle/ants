# Triage an issue, through a fix and back: a small map

`triage` classifies an issue and forks: its `classify` place ends with the outcome `bug` or `question`, and the run's
navigator chooses where it goes next, reading the places' descriptions, the map's edges from `triage@classify` and the
tips left at that fork. A bug usually goes on in `fix`, which reproduces it, patches it under review and rejoins
`triage` at its `report` waypoint: `triage@classify -[bug]-> fix@reproduce -> fix@patch -> triage@report`. A question
usually goes to `answer`, a freehand place: the navigator answers it in its own turns, then goes on to `report`,
`triage@classify -[question]-> triage@answer -[answered]-> triage@report`. Each outcome's meaning says where it usually
goes, for the navigator to weigh against the map. The patch-review loop is a `for` loop inside `patch`, under a round
cap.

```python
meta = {
    "name": "triage",
    "description": "Classifies an issue, forks to fix a bug or answer a question, and reports on the issue",
    "phases": ["classify", "report"],
    "waypoints": {
        "classify": {
            "description": "Classifies an issue as a bug or a question, summarized in one sentence",
            "takes": "repo, issue",
            "outcomes": {
                "bug": "the code misbehaves: fix, or another trail that fixes bugs, takes it",
                "question": "the issue asks how to use the code: answer takes it",
            },
        },
        "answer": {
            "description": "Answers a question from the repository's docs",
            "takes": "repo, issue, summary",
            "outcomes": {"answered": "the answer is written: report posts it"},
            "freehand": "Answer the question the summary asks from the docs of the repository at repo. Then go to "
            "report with the state taken here, adding the answer as outcome.",
        },
        "report": {
            "description": "Comments on the issue with the outcome, closing it when the outcome settles it",
            "takes": "repo, issue, summary, and outcome, what the run came to",
        },
    },
}

ISSUE = {
    "type": "object",
    "properties": {"kind": {"type": "string", "enum": ["bug", "question"]}, "summary": {"type": "string"}},
    "required": ["kind", "summary"],
}


async def classify(args):
    phase("classify")
    issue = await agent(
        f"Read issue {args['issue']} of the repository at {args['repo']}. Classify it as a bug (the code "
        "misbehaves) or a question (how to use it), and summarize it in one sentence.",
        schema=ISSUE,
        label="classify",
    )
    await fork(issue["kind"], state={**args, "summary": issue["summary"]})


async def report(args):
    phase("report")
    outcome = args.get("outcome", f"Answered on the issue's thread: {args['summary']}")
    await agent(
        f"Comment on issue {args['issue']} of the repository at {args['repo']} with this outcome, and close the "
        f"issue if the outcome settles it:\n{outcome}",
        label="report",
    )
    return {"issue": args["issue"], "outcome": outcome}
```

Args:

```json
{"repo": "/src/app", "issue": 7}
```

```python
meta = {
    "name": "fix",
    "description": "Reproduces a bug, patches it under review, and reports back to the triage trail",
    "phases": ["reproduce", "patch"],
    "waypoints": {
        "reproduce": {
            "description": "Writes a failing test that reproduces a bug",
            "takes": "repo, issue, summary",
            "outcomes": {"reproduced": "a failing test shows the bug", "unreproduced": "no test shows it yet"},
        },
        "patch": {
            "description": "Patches the bug under review, at most three rounds",
            "takes": "repo, issue, summary, test",
            "outcomes": {"fixed": "a reviewer approved the patch", "unfixed": "no approval after three rounds"},
        },
    },
}

REPRODUCED = {
    "type": "object",
    "properties": {"reproduced": {"type": "boolean"}, "test": {"type": "string"}},
    "required": ["reproduced", "test"],
}

REVIEW = {
    "type": "object",
    "properties": {"approved": {"type": "boolean"}, "comments": {"type": "string"}},
    "required": ["approved", "comments"],
}


async def reproduce(args):
    phase("reproduce")
    found = await agent(
        f"Write a failing test that reproduces this bug, issue {args['issue']} of the repository at {args['repo']}: "
        f"{args['summary']}\nReply with whether the test reproduced it, and the test's name.",
        capability="rust",
        schema=REPRODUCED,
        label="reproduce",
    )
    if not found["reproduced"]:
        outcome = "Could not reproduce the bug; more detail is needed."
        await goto("triage", at="report", state={**args, "outcome": outcome}, outcome="unreproduced")
    await goto(at="patch", state={**args, "test": found["test"]}, outcome="reproduced")


async def patch(args):
    phase("patch")
    comments = "none yet"
    for n in range(1, 4):
        branch = await agent(
            f"Fix issue {args['issue']} of the repository at {args['repo']} on branch fix-{args['issue']}, so that "
            f"test {args['test']} passes: {args['summary']}\nAddress these review comments: {comments}\n"
            "Commit, and reply with the branch only.",
            capability="rust",
            label=f"patch {n}",
        )
        review = await agent(
            f"Review branch {branch} of the repository at {args['repo']}, a fix of issue {args['issue']}. "
            "Approve it only if it fixes the bug without breaking anything else.",
            capability="review",
            schema=REVIEW,
            label=f"review {n}",
        )
        if review["approved"]:
            await goto("triage", at="report", state={**args, "outcome": f"Fixed on branch {branch}."}, outcome="fixed")
        comments = review["comments"]
    log(f"no approval after 3 rounds: {comments}")
    outcome = f"Not fixed yet; the review still asks: {comments}"
    await goto("triage", at="report", state={**args, "outcome": outcome}, outcome="unfixed")
```

Args:

```json
{"repo": "/src/app", "issue": 413, "summary": "A draft saved twice is duplicated."}
```
