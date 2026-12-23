# Next steps

Where each line of work left off. Work items live in GitHub issues; this file points at them.
Maintained by /checkpoint: one thread per branch, pruned when the branch merges.

## At a glance

- docs-get-started-desc: PR #6. Next, merge once CI passes.
- main: v0.0.2 released. Next, move mcpkit's draft PR (panyam/mcpkit#1818) onto v0.0.2.
- This run: #4 closed by PR #5 (merged), v0.0.2 tagged and released

## Across threads

- v0.0.2 changed the Log contract (IDs apart from cursors, inclusive reads, `Rules`, Version).
  NOTES.md "IDs apart from cursors" says why. v0.0.1 data doesn't migrate.

## docs-get-started-desc

- **Last touched**: 2026-12-23 11:55 (Srirams-MacBook-Pro:~/newstack/eventkit/docs-desc)
- **Ticket**: PR #6
- **Why**: the Get started description still said "read after a cursor" after v0.0.2.
- **Where it stopped**: PR open, one-line change; `make docsite-exercise` passes locally.
- **Next action**: merge when `test` and `docsite` pass, then remove the `docs-desc` worktree.

## main

- **Last touched**: 2026-12-23 11:55 (Srirams-MacBook-Pro:~/newstack/eventkit/main)
- **Ticket**: #4 (closed by PR #5); release v0.0.2
- **Why**: mcpkit and chakra both move onto eventkit's Log.
- **Where it stopped**: v0.0.2 tagged for the core, `redis/` and `gorm/`; GitHub release published.
- **Next action**: rebase panyam/mcpkit#1818 onto v0.0.2. A comment on #1818 already asks for it.
- **Open questions**: should a minted cursor start above a writer's highest cursor in a mixed
  stream? Today `InOrder` can reject minted ones there, and the Cursors page says to pick one
  source per stream. No issue yet; file one if a caller hits it.
- Later: chakra's live tail (panyam/chakra#683) can use one stream per run with
  `EncodeUint64(seq)`.
