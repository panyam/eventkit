.PHONY: test test-race lint tidy testpg hooks prepush ci ci-test

# Every module: the core, then redis and gorm. Redis tests use miniredis, and gorm tests use
# SQLite, so nothing here needs Docker.
test:
	scripts/each-module.sh go test ./...

# The race detector over every module. CI runs this one.
test-race:
	scripts/each-module.sh go test -race -count=1 -timeout 300s ./...

lint:
	scripts/each-module.sh go vet ./...

# After changing a module's imports. Satellites point at the core through a replace.
tidy:
	scripts/each-module.sh go mod tidy

# The gorm suite against a real Postgres in Docker, and the redis suite against a real Redis.
testpg:
	scripts/testpg.sh

# local-ci's pre-push hook (scripts/local-ci). It runs make prepush, or make ci when the repo's
# CI_MODE is local.
hooks:
	scripts/local-ci install-hook

prepush: test

# CI lives in scripts/ci.sh. Each GitHub job runs one make ci-<group>.
ci:
	scripts/ci.sh all
ci-test:
	scripts/ci.sh $(@:ci-%=%)
