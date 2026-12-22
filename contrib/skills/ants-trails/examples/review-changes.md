# Review every changed file, with adversarial verify

A reviewer ant reviews each file; a skeptic ant tries to refute each finding as soon as its file's review arrives. The
pipeline gives each file its own pace; within a file, `parallel` verifies the file's findings at once. Each step's
label names its file, but its tip key stays `"review"` or `"verify"`, so every review, in this run and later ones,
carries the tips left on any earlier review.

```python
meta = {
    "name": "review-changes",
    "description": "Reviews each changed file, then has a second ant try to refute every finding",
    "phases": ["review", "report"],
}

FINDINGS = {
    "type": "object",
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"line": {"type": "integer"}, "issue": {"type": "string"}},
                "required": ["line", "issue"],
            },
        },
    },
    "required": ["findings"],
}

VERDICT = {
    "type": "object",
    "properties": {"real": {"type": "boolean"}, "reason": {"type": "string"}},
    "required": ["real", "reason"],
}

repo, branch = args["repo"], args["branch"]
files = args["files"]
limit = args.get("max_files", 20)
if len(files) > limit:
    log(f"reviewing the first {limit} of {len(files)} files; skipped: {', '.join(files[limit:])}")
    files = files[:limit]


async def review(path):
    try:
        found = await agent(
            f"Review the change to {path} on branch {branch} of the repository at {repo} "
            f"(git diff main...{branch} -- {path}). Report only defects that change behaviour, "
            "each with its line in the new file and one sentence on what goes wrong.",
            ant=args["reviewer"],
            schema=FINDINGS,
            label=f"review {path}",
            tips="review",
        )
    except RuntimeError as e:
        log(f"no review of {path}: {e}")
        return []
    return [{"path": path, "line": f["line"], "issue": f["issue"]} for f in found["findings"]]


async def verify(finding):
    where = f"{finding['path']}:{finding['line']}"
    try:
        verdict = await agent(
            f"A reviewer claims a defect at {where} on branch {branch} of the repository at {repo}: "
            f"{finding['issue']}\nRead the code and try to refute the claim. "
            "Set real to true only if the defect holds, and give the reason.",
            ant=args["skeptic"],
            schema=VERDICT,
            label=f"verify {where}",
            tips="verify",
        )
    except RuntimeError as e:
        log(f"could not verify {where}: {e}")
        return {**finding, "real": None, "reason": str(e)}
    return {**finding, "real": verdict["real"], "reason": verdict["reason"]}


async def verify_all(findings):
    return await parallel(*[verify(f) for f in findings])


phase("review")
checked = [f for per_file in await pipeline(files, review, verify_all) for f in per_file]
phase("report")
confirmed = [f for f in checked if f["real"] is True]
unverified = [f for f in checked if f["real"] is None]
refuted = len(checked) - len(confirmed) - len(unverified)
log(f"{len(confirmed)} confirmed, {refuted} refuted, {len(unverified)} unverified")
{"confirmed": confirmed, "unverified": unverified}
```

Args:

```json
{
  "repo": "/src/ants",
  "branch": "trails",
  "files": ["crates/ants-trail/src/run.rs", "crates/ants-trail/src/worker.rs", "crates/ants-node/src/lib.rs"],
  "reviewer": "dev-a",
  "skeptic": "dev-b"
}
```
