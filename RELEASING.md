# Releasing

The three modules are tagged together: `vX.Y.Z` for the core, `redis/vX.Y.Z` and `gorm/vX.Y.Z`
for the satellites. On `main` each satellite requires the core at a placeholder version and
replaces it with `../`. A tagged satellite must require a tagged core, with no replace.

1. Tag and push the core: `git tag vX.Y.Z && git push origin vX.Y.Z`.
2. On a release commit, remove the `replace` line from `redis/go.mod` and `gorm/go.mod`, and set
   their core require to `vX.Y.Z`. Run `GOWORK=off GOFLAGS=-mod=mod go mod tidy` in each, then
   `make test`.
3. Tag that commit `redis/vX.Y.Z` and `gorm/vX.Y.Z`, and push both tags.
4. On `main`, put the replaces back. Leave the core require at `vX.Y.Z`.
5. Publish a GitHub release for `vX.Y.Z` that lists all three tags.
