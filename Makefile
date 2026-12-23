.PHONY: test test-race lint tidy testpg docsite-build docsite-serve docsite-exercise docsite-check hooks prepush ci ci-test ci-docsite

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

# The docs site in docs/site, its own module, so the library's go.mod doesn't require s3gen.
# docs/site/README.md describes it.
docsite-build:
	cd docs/site && go run . -build

docsite-serve:
	cd docs/site && EVENTKIT_DOCS_ENV=dev go run .

# Builds into a temp dir, then fails on a broken internal link, a Go block that doesn't compile,
# or an API name that no longer exists.
docsite-exercise:
	cd docs/site && go test -race -count=1 ./... && go run . -exercise

# docsite-diet's budgets on every page written for the site: prose share, table cells, paragraph
# length, ticket numbers, diagrams. The READMEs it renders are measured and never fail.
docsite-check:
	python3 scripts/docsite-audit.py docs/site --check

# local-ci's pre-push hook (scripts/local-ci). It runs make prepush, or make ci when the repo's
# CI_MODE is local.
hooks:
	scripts/local-ci install-hook

prepush: test

# CI lives in scripts/ci.sh. Each GitHub job runs one make ci-<group>.
ci:
	scripts/ci.sh all
ci-test ci-docsite:
	scripts/ci.sh $(@:ci-%=%)
