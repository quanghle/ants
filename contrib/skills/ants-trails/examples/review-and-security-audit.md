# Review with a security detour

`review` lists a pull request's findings. When one bears on security, the run goes on in `security-audit`, which
models the threats, has each checked by the shared `verify` trail ([verify.md](verify.md)) and rejoins `review` at its `verdict` waypoint:
`review@findings -> security-audit@model -> security-audit@confirm -> review@verdict`. The audit runs once: a second
would enter `security-audit@model` again, which the run refuses.

```python
meta = {
    "name": "review",
    "description": "Reviews a pull request, detouring through a security audit when a finding bears on security",
    "phases": ["findings", "verdict"],
    "waypoints": {
        "findings": {
            "description": "Lists the defects of a pull request, each marked when it bears on security",
            "takes": "repo, pr",
            "outcomes": {"security": "a finding bears on security: an audit follows", "plain": "none does"},
        },
        "verdict": {
            "description": "Posts the review, requesting changes while a finding or a confirmed threat stands",
            "takes": "repo, pr, findings, threats",
        },
    },
}

FINDINGS = {
    "type": "object",
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"issue": {"type": "string"}, "security": {"type": "boolean"}},
                "required": ["issue", "security"],
            },
        },
    },
    "required": ["findings"],
}


async def findings(args):
    phase("findings")
    found = await agent(
        f"Review pull request {args['pr']} of the repository at {args['repo']}. Report each defect in one sentence, "
        "and whether it bears on security: authentication, injection, secrets or permissions.",
        capability="review",
        schema=FINDINGS,
        label="findings",
    )
    issues = [f["issue"] for f in found["findings"]]
    if any(f["security"] for f in found["findings"]):
        await goto("security-audit", state={**args, "findings": issues}, outcome="security")
    return await verdict({**args, "findings": issues, "threats": []})


async def verdict(args):
    phase("verdict")
    listed = "\n".join(f"- {issue}" for issue in args["findings"]) or "none"
    threats = "\n".join(f"- {t['claim']}: {t['reason']}" for t in args["threats"]) or "none"
    await agent(
        f"Post a review of pull request {args['pr']} of the repository at {args['repo']}: request changes if a "
        f"finding or threat below stands, else approve.\nFindings:\n{listed}\nConfirmed threats:\n{threats}",
        capability="review",
        label="verdict",
    )
    return {"pr": args["pr"], "findings": args["findings"], "threats": args["threats"]}
```

Args:

```json
{"repo": "/src/app", "pr": 80}
```

```python
meta = {
    "name": "security-audit",
    "description": "Models the threats of a review's findings, verifies each, and returns to the review's verdict",
    "phases": ["threat model", "confirm"],
    "waypoints": {
        "model": {"description": "Models the threats a review's findings point to", "takes": "repo, pr, findings"},
        "confirm": {
            "description": "Has each threat verified, and returns the confirmed ones to the review's verdict",
            "takes": "repo, pr, findings, threats",
        },
    },
}

THREATS = {
    "type": "object",
    "properties": {"threats": {"type": "array", "items": {"type": "string"}}},
    "required": ["threats"],
}


async def model(args):
    phase("threat model")
    listed = "\n".join(f"- {issue}" for issue in args["findings"])
    found = await agent(
        f"Threat-model pull request {args['pr']} of the repository at {args['repo']} given these review findings:\n"
        f"{listed}\nReply with each concrete threat in one sentence naming the code at risk.",
        capability="security",
        schema=THREATS,
        label="threat model",
    )
    await goto(at="confirm", state={**args, "threats": found["threats"]})


async def check(repo, threat):
    try:
        return await trail("verify", {"repo": repo, "claim": threat})
    except RuntimeError as e:
        log(f"unverified, kept: {threat}: {e}")
        return {"claim": threat, "real": True, "reason": "not verified"}


async def confirm(args):
    phase("confirm")
    verdicts = await parallel(*[check(args["repo"], threat) for threat in args["threats"]])
    confirmed = [v for v in verdicts if v["real"]]
    log(f"{len(confirmed)} of {len(verdicts)} threats confirmed")
    await goto("review", at="verdict", state={**args, "threats": confirmed})
```

Args:

```json
{"repo": "/src/app", "pr": 80, "findings": ["The session token is compared with ==, not in constant time."]}
```
