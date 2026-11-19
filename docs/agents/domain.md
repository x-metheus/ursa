# Domain docs

Ursa uses multiple domain contexts. Before exploring the code, start with the [glossary index](../glossary/README.md) and read the glossary for each context the task touches.

Read the architecture decision records (ADRs) that apply to the task in both locations.

- Repository-wide decisions live in `docs/adr/`, including decisions that govern multiple contexts.
- For a decision scoped to one context, use its **Context ADR directory** in the glossary index.

If an ADR directory is absent, continue with the task. The `domain-modeling` skill creates it when the first decision is recorded.

Use terms from the owning context's glossary in issues, specs, design proposals, and test names. If a concept is missing, check how that context's code refers to it and flag terms that need clarification for `domain-modeling`.

If a proposal conflicts with an existing ADR, cite its path and number, identify the conflict, and explain why the decision is worth revisiting.
