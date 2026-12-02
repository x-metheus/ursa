# Ursa

## Agent skills

### Issue tracker

Track issues and specs in GitHub Issues for `x-metheus/ursa`. To create, read, or update an issue, see [Issue tracker](docs/agents/issue-tracker.md).

### Triage labels

Use the five default status labels when triaging issues. See [Triage labels](docs/agents/triage-labels.md).

### Domain docs

Ursa uses multiple domain contexts. Before exploring the code or proposing a design change, find the relevant glossaries in the [glossary index](docs/glossary/README.md) and follow [Domain docs](docs/agents/domain.md).

## Engineering conventions

- **No backward compatibility**: Cut over directly to the target schema, wire format, and API. Delete obsolete fields, migration branches, and legacy-format tests when evolving behavior.
- **Minimal dependencies and features**: Declare new crates with `default-features = false` and enable only required features. Match existing major versions and shared backends already in `Cargo.lock` (such as `reqwest`, `base64`, and the `rustls` crypto provider) to avoid duplicate compilations. Remove unused crates, components, and one-off `examples/` when their callers go away.
- **Parallel worktree build hygiene**: Iterate with `cargo check` or targeted test filters, then run full validation before finishing. Keep the lightweight `[profile.dev]` settings in `Cargo.toml`; pass `CARGO_PROFILE_DEV_DEBUG=2` ad hoc when full DWARF symbols are needed.
