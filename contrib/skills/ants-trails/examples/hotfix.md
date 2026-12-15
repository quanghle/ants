# A loop the run refuses

`hotfix` patches a bug, then checks the patch at its `check` waypoint. A rejected patch cannot go back to `patch`, a
waypoint the run entered already: the goto raises, and `check` asks a human instead. A loop meant to retry belongs in
one waypoint, as `fix`'s `patch` in [triage-and-fix.md](triage-and-fix.md).

```python
meta = {
    "name": "hotfix",
    "description": "Patches a production bug and has the patch checked, asking a human when the check rejects it",
    "phases": ["patch", "check"],
    "waypoints": {
        "patch": {
            "description": "Patches a production bug on a new branch off the release",
            "takes": "repo, release, bug, dev, reviewer, and the comments of a rejected check",
        },
        "check": {
            "description": "Has the patch checked, asking a human when the check rejects it",
            "takes": "patch's args, and the patch's branch",
            "outcomes": {"approved": "safe to ship today", "rejected": "a human decides what follows"},
        },
    },
}

CHECK = {
    "type": "object",
    "properties": {"approved": {"type": "boolean"}, "comments": {"type": "string"}},
    "required": ["approved", "comments"],
}


async def patch(args):
    phase("patch")
    branch = await agent(
        f"Patch this production bug of the repository at {args['repo']} on a new branch off {args['release']}: "
        f"{args['bug']}\nAddress these review comments, if any: {args.get('comments', 'none')}\n"
        "Commit, and reply with the branch only.",
        ant=args["dev"],
        label="patch",
    )
    await goto(at="check", state={**args, "branch": branch})


async def check(args):
    phase("check")
    review = await agent(
        f"Check branch {args['branch']} of the repository at {args['repo']}, a hotfix of: {args['bug']}\n"
        "Approve it only if it fixes the bug and is safe to ship today.",
        ant=args["reviewer"],
        schema=CHECK,
        label="check",
    )
    if review["approved"]:
        return {"branch": args["branch"], "approved": True}
    try:
        await goto(at="patch", state={**args, "comments": review["comments"]})
    except RuntimeError as e:
        log(f"no second patch: {e}")
    choice = await human([
        {
            "question": f"The check rejected hotfix branch {args['branch']}: {review['comments']}",
            "header": "Hotfix",
            "options": [
                {"label": "take over", "description": "a human finishes the branch"},
                {"label": "drop", "description": "the fix waits for the next release"},
            ],
            "free_text": False,
        }
    ])
    return {"branch": args["branch"], "approved": False, "decision": choice}
```

Args:

```json
{
  "repo": "/src/app",
  "release": "release-2024.6",
  "bug": "Checkout fails for carts holding a gift card.",
  "dev": "dev-a",
  "reviewer": "dev-b"
}
```
