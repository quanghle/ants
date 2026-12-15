# A shared verifier

`verify` is one skeptic step, a trail of its own so that any trail verifies a claim with
`await trail("verify", {"repo": ..., "claim": ...})`, each call a child run on its own thread.

```python
meta = {
    "name": "verify",
    "description": "Has a skeptic try to refute one claim about a repository, and says whether it holds",
    "phases": [],
    "outcomes": {"real": "the claim holds", "refuted": "the skeptic refuted the claim"},
}

VERDICT = {
    "type": "object",
    "properties": {"real": {"type": "boolean"}, "reason": {"type": "string"}},
    "required": ["real", "reason"],
}

verdict = await agent(
    f"Someone claims this about the repository at {args['repo']}: {args['claim']}\n"
    "Read the code and try to refute the claim. Set real to true only if it holds, and give the reason.",
    capability="review",
    schema=VERDICT,
    label="verify",
)
{"claim": args["claim"], "real": verdict["real"], "reason": verdict["reason"]}
```

Args:

```json
{"repo": "/src/app", "claim": "src/auth.rs compares the session token with ==, leaking its length in time."}
```
