# Upgrade a dependency

`upgrade` bumps a dependency, migrates the code only when the bump breaks the build, then runs the tests:
`upgrade@bump -> upgrade@migrate -> upgrade@test`, or `upgrade@bump -> upgrade@test`. A license change detours
through `license-review`, a trail asking the run's owner, whose answer comes back to the step.

```python
meta = {
    "name": "upgrade",
    "description": "Upgrades a dependency: bumps it, migrates the code when the bump breaks the build, then tests",
    "phases": ["bump", "migrate", "test"],
    "waypoints": {
        "bump": {
            "description": "Bumps the dependency on a new branch and builds it",
            "takes": "repo, crate, version, license, dev",
            "outcomes": {
                "builds": "the bump builds: the tests come next",
                "breaks": "the build fails: a migration comes first",
                "refused": "the run's owner refused the new license",
            },
        },
        "migrate": {
            "description": "Migrates the code until the bumped dependency builds",
            "takes": "bump's args, and the build's errors",
        },
        "test": {
            "description": "Runs the tests on the upgrade branch",
            "takes": "bump's args",
            "outcomes": {"passed": "the upgrade is done", "failed": "tests fail on the upgrade branch"},
        },
    },
}

BUMP = {
    "type": "object",
    "properties": {"builds": {"type": "boolean"}, "license": {"type": "string"}, "errors": {"type": "string"}},
    "required": ["builds", "license", "errors"],
}

TESTS = {
    "type": "object",
    "properties": {"passed": {"type": "boolean"}, "failures": {"type": "string"}},
    "required": ["passed", "failures"],
}


async def bump(args):
    phase("bump")
    bumped = await agent(
        f"On a new branch of the repository at {args['repo']}, bump {args['crate']} to {args['version']} and "
        "build. Reply with whether it builds, the new version's license (an SPDX id) and the build errors.",
        ant=args["dev"],
        schema=BUMP,
        label="bump",
    )
    if bumped["license"] != args["license"]:
        review = {"crate": args["crate"], "from": args["license"], "to": bumped["license"]}
        if await trail("license-review", review) != "accept":
            return {"upgraded": False, "why": f"license {bumped['license']} not accepted"}
    state = {**args, "errors": bumped["errors"]}
    if not bumped["builds"]:
        await goto(at="migrate", state=state)
    await goto(at="test", state=state)


async def migrate(args):
    phase("migrate")
    await agent(
        f"Read the changelog of {args['crate']} {args['version']}, and migrate the code of the repository at "
        f"{args['repo']} on its upgrade branch until it builds. The build failed with:\n{args['errors']}",
        ant=args["dev"],
        label="migrate",
    )
    await goto(at="test", state=args)


async def test(args):
    phase("test")
    tested = await agent(
        f"Run the tests of the repository at {args['repo']} on the branch upgrading {args['crate']} to "
        f"{args['version']}. Reply with whether they pass and the failures.",
        ant=args["dev"],
        schema=TESTS,
        label="test",
    )
    return {"upgraded": tested["passed"], "failures": tested["failures"]}
```

Args:

```json
{"repo": "/src/app", "crate": "serde_yaml", "version": "0.10.0", "license": "MIT", "dev": "dev-a"}
```

```python
meta = {
    "name": "license-review",
    "description": "Asks the run's owner whether a dependency's new license is acceptable",
    "phases": [],
    "outcomes": {"accept": "the upgrade goes on", "reject": "the upgrade stops"},
}

answer = await human([
    {
        "question": f"{args['crate']} moves from the {args['from']} license to {args['to']}. Accept it?",
        "header": "License",
        "options": [
            {"label": "accept", "description": "the upgrade goes on"},
            {"label": "reject", "description": "the upgrade stops"},
        ],
        "free_text": False,
    }
])
answer
```

Args:

```json
{"crate": "serde_yaml", "from": "MIT", "to": "BUSL-1.1"}
```
