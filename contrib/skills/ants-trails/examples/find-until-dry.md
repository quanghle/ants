# Loop until dry

Discovery repeats, each round told what earlier rounds found, until a round brings nothing new or the round cap
stops it.

```python
meta = {
    "name": "find-until-dry",
    "description": "Lists the problems of an area round after round until a round finds nothing new",
    "phases": ["search", "report"],
}

ITEMS = {
    "type": "object",
    "properties": {"items": {"type": "array", "items": {"type": "string"}}},
    "required": ["items"],
}

area, rounds = args["area"], args.get("max_rounds", 5)
known = []
dry = False

phase("search")
for n in range(1, rounds + 1):
    already = "\n".join(f"- {item}" for item in known) or "(none yet)"
    found = await agent(
        f"List problems in {area} of the repository at {args['repo']}: dead code, missing tests, "
        f"unclear error messages. Leave out these, found already:\n{already}\n"
        "Reply with each new problem as one line naming its file; an empty list when nothing new is left.",
        capability=args.get("capability"),
        schema=ITEMS,
        label=f"search round {n}",
    )
    new = [item for item in found["items"] if item not in known]
    log(f"round {n}: {len(new)} new")
    if not new:
        dry = True
        break
    known.extend(new)

phase("report")
if not dry:
    log(f"stopped after {rounds} rounds while rounds still found problems; more may remain")
{"problems": known, "dry": dry}
```

Args:

```json
{"repo": "/src/ants", "area": "crates/ants-daemon/src/sense.rs", "max_rounds": 4}
```
