# GitHub Issues

Publish issues and specs to `x-metheus/ursa`. Run `gh` from the repository. Before creating the first issue in a session, verify that `gh repo view --json nameWithOwner --jq .nameWithOwner` returns `x-metheus/ursa`.

**PRs as a request surface: no.**

## Common operations

| Operation | Command |
| --- | --- |
| Publish an issue or spec | `gh issue create --title "Issue title" --body-file issue.md` |
| Read an issue and its discussion | `gh issue view N --json number,title,body,labels,comments` |
| List open issues | `gh issue list --state open` (add `--label LABEL` to filter) |
| Add or remove a label | `gh issue edit N --add-label LABEL` or `gh issue edit N --remove-label LABEL` |
| Close with a reason | Record the reason with `gh issue comment N --body-file comment.md`, then run `gh issue close N` |

## Parent issues and dependencies

When splitting a spec, create each child issue with `gh issue create --parent PARENT`. To link an existing child, use `gh issue edit PARENT --add-sub-issue CHILD`.

If CHILD depends on BLOCKER, record the dependency with `gh issue edit CHILD --add-blocked-by BLOCKER`. Check dependencies with `gh issue view CHILD --json blockedBy`. Work can start once every blocker is closed.

If native relationships are unavailable, record the parent with `Part of #N` and any blockers with `Blocked by: #N` at the top of the child issue body.

## Wayfinder

Label the map issue `wayfinder:map`. Label each child by type using `wayfinder:research`, `wayfinder:prototype`, `wayfinder:grilling`, or `wayfinder:task`.

In map order, select the first open, unassigned child whose blockers are all closed. Claim it with `gh issue edit N --add-assignee @me`. When finished, comment on the issue, close it, and add the conclusion and issue link to the map’s `Decisions-so-far` section.
