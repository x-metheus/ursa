# Ursa reinstall backup

`reinstall-backup.json` lists the original local branches and Git stash commits. It also lists each worktree and its original HEAD. The backup commit retains these Git objects on GitHub.

After cloning Ursa, run `git show origin/backup/reinstall-20261203-142410z:reinstall-backup.json` from the clone. Use the commit IDs in the manifest to recreate local branches (`git branch <branch> <commit>`) and worktrees (`git worktree add <path> <branch>`). The live `main` branch can advance independently of this snapshot.

To inspect changes saved from a dirty worktree, use `git diff <head> <snapshot_commit>`. For a clean checkout starting at that worktree's original HEAD, `git restore --source=<snapshot_commit> --worktree -- .` restores the saved files. `git restore --source=<staged_commit> --staged -- .` additionally restores its staged state. Files ignored by Git are outside this backup.

To restore a stash entry to a new stash list, use `git stash store <commit>`.
