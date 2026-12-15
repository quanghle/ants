# Research a question across sources, then synthesize

Each source is searched on its own; the synthesis needs every source's notes, so `parallel` is the barrier here.

```python
meta = {
    "name": "research",
    "description": "Researches a question in several sources at once, then writes one answer citing them",
    "phases": ["gather", "synthesize"],
}

NOTES = {
    "type": "object",
    "properties": {
        "relevant": {"type": "boolean"},
        "notes": {"type": "string"},
        "citations": {"type": "array", "items": {"type": "string"}},
    },
    "required": ["relevant", "notes", "citations"],
}

question = args["question"]


async def gather(source):
    try:
        found = await agent(
            f"Research this question using only {source}: {question}\n"
            "Reply with notes on what this source says and a citation (path, URL or issue id) for each claim. "
            "Set relevant to false when the source says nothing about the question.",
            capability=args.get("capability"),
            schema=NOTES,
            label=f"research {source}",
        )
    except RuntimeError as e:
        log(f"no notes from {source}: {e}")
        return None
    return {"source": source, **found}


phase("gather")
results = await parallel(*[gather(source) for source in args["sources"]])
notes = [r for r in results if r is not None and r["relevant"]]
silent = [r["source"] for r in results if r is not None and not r["relevant"]]
if silent:
    log(f"nothing on the question in {', '.join(silent)}")

phase("synthesize")
if notes:
    gathered = "\n\n".join(
        f"From {n['source']}:\n{n['notes']}\nCitations: {', '.join(n['citations'])}" for n in notes
    )
    answer = await agent(
        "Answer this question from the research notes below, citing them; say where the sources disagree "
        f"and what stays open.\n\nQuestion: {question}\n\n{gathered}",
        label="synthesize",
    )
else:
    answer = None
    log("no source had anything on the question")
{"question": question, "answer": answer, "sources": [n["source"] for n in notes]}
```

Args:

```json
{
  "question": "How does a trail run survive a daemon restart?",
  "sources": [
    "the docs/ folder of the repository at /src/ants",
    "the bd issue tracker of /src/ants (bd search)",
    "the code of crates/ants-trail in /src/ants"
  ],
  "capability": "rust"
}
```
