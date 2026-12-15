# Ask the owner before acting

A plan goes to the run's thread as a note, the owner approves it or not, and only then does a step apply it. The apply
step starts with no context, so its prompt carries the plan.

```python
meta = {
    "name": "plan-and-apply",
    "description": "Drafts a plan for a change, asks the run's owner to approve it, then applies it",
    "phases": ["plan", "approve", "apply"],
}

repo, change = args["repo"], args["change"]

phase("plan")
plan = await agent(
    f"Draft a step-by-step plan for this change in the repository at {repo}: {change}\n"
    "Change nothing yet; reply with the plan only.",
    ant=args["ant"],
    label="plan",
)
log(plan)

phase("approve")
choice = await human([
    {
        "question": f"Apply the plan noted on this run's thread for: {change}",
        "header": "Plan",
        "options": [
            {"label": "apply", "description": "a step applies the plan on a new branch"},
            {"label": "stop", "description": "the run ends with nothing changed"},
        ],
        "free_text": False,
    }
])

if choice == "apply":
    phase("apply")
    report = await agent(
        f"Apply this plan in the repository at {repo} on a new branch and commit; "
        f"reply with the branch and what changed.\n\nChange: {change}\n\nPlan:\n{plan}",
        ant=args["ant"],
        label="apply",
    )
else:
    report = None
    log("the owner stopped the run; nothing applied")
{"applied": report is not None, "plan": plan, "report": report}
```

Args:

```json
{"repo": "/src/ants", "change": "rename the retired term persona to ant in docs/", "ant": "dev-a"}
```
