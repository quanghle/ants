# Handle an incident

`incident` diagnoses an incident. A bad deploy goes on in `rollback`, which asks the run's owner before rolling back
and rejoins `incident` at its `postmortem` waypoint: `incident@diagnose -> rollback -> incident@postmortem`. A bad
config change is reverted within the leg, which then goes on at `postmortem` too.

```python
meta = {
    "name": "incident",
    "description": "Diagnoses an incident, rolls back a bad deploy or reverts a bad config, then writes the postmortem",
    "phases": ["diagnose", "postmortem"],
    "waypoints": {
        "diagnose": {
            "description": "Finds what caused an incident, reverting a bad config change itself",
            "takes": "service, alert",
            "outcomes": {
                "deploy": "the last deploy caused it: a rollback follows",
                "config": "a config change caused it, reverted here",
                "unknown": "no cause found",
            },
        },
        "postmortem": {
            "description": "Writes the incident's postmortem",
            "takes": "service, alert, cause, detail, action",
        },
    },
}

CAUSE = {
    "type": "object",
    "properties": {
        "cause": {"type": "string", "enum": ["deploy", "config", "unknown"]},
        "detail": {"type": "string"},
    },
    "required": ["cause", "detail"],
}


async def diagnose(args):
    phase("diagnose")
    found = await agent(
        f"Diagnose this incident of service {args['service']}: {args['alert']}\nSay whether the last deploy, a "
        "config change or something else caused it, and what points to it.",
        capability="ops",
        schema=CAUSE,
        label="diagnose",
    )
    state = {**args, "cause": found["cause"], "detail": found["detail"]}
    if found["cause"] == "deploy":
        await goto("rollback", state=state)
    action = "none: the cause is unknown"
    if found["cause"] == "config":
        action = await agent(
            f"Revert the config change of service {args['service']} that caused this: {found['detail']}\n"
            "Reply with what was reverted.",
            capability="ops",
            label="revert config",
        )
    await goto(at="postmortem", state={**state, "action": action})


async def postmortem(args):
    phase("postmortem")
    text = await agent(
        f"Write the postmortem of the incident of service {args['service']}: alert {args['alert']}, cause "
        f"{args['cause']} ({args['detail']}), action taken: {args['action']}. Reply with its text.",
        label="postmortem",
    )
    return {"cause": args["cause"], "action": args["action"], "postmortem": text}
```

Args:

```json
{"service": "checkout", "alert": "error rate over 5% for 7 minutes since 14:02"}
```

```python
meta = {
    "name": "rollback",
    "description": "Rolls a service back to its previous release once the run's owner approves",
    "phases": ["approve", "roll back"],
}

phase("approve")
choice = await human([
    {
        "question": f"Roll {args['service']} back to its previous release? The last deploy caused: {args['detail']}",
        "header": "Rollback",
        "options": [
            {"label": "roll back", "description": "a step rolls the service back now"},
            {"label": "hold", "description": "nothing changes, and the postmortem says so"},
        ],
        "free_text": False,
    }
])
action = "none: the rollback was held"
if choice == "roll back":
    phase("roll back")
    action = await agent(
        f"Roll service {args['service']} back to its previous release and check it is healthy; "
        "reply with the release it runs now.",
        capability="ops",
        label="roll back",
    )
await goto("incident", at="postmortem", state={**args, "action": action})
```

Args:

```json
{
  "service": "checkout",
  "alert": "error rate over 5% for 7 minutes since 14:02",
  "cause": "deploy",
  "detail": "release 2024.6.3 at 14:00 changed the payment client"
}
```
