GO            ?= go
# golangci-lint is the only tool to install (make check-tools tells you what
# is missing); CI pins the same version.
GOLANGCI_LINT ?= golangci-lint
GOLANGCI_LINT_MOD     := github.com/golangci/golangci-lint/v2
# Keep in sync with the golangci-lint-action version in .github/workflows/ci.yml.
GOLANGCI_LINT_VERSION := v2.15.0
GOLANGCI_LINT_INSTALL := https://golangci-lint.run/docs/welcome/install/
# git-cliff writes CHANGELOG.md from the git history (cliff.toml).
GIT_CLIFF     ?= git-cliff
# mockery regenerates the mocks, only when the repository has a .mockery.yaml.
MOCKERY       ?= mockery
COVERPROFILE  ?= coverage.out
# The integration tests start containers (Redpanda, RabbitMQ) and push
# messages through them: they need more than go test's default 10 minutes
# only on a slow machine, but the limit is explicit.
INTEGRATION_TIMEOUT ?= 600s

.DEFAULT_GOAL := help
# Workflow targets (task, ci, generate) chain their steps as prerequisites,
# which make runs left to right. .NOTPARALLEL keeps that order under make -j:
# go already builds and tests in parallel on its own.
.NOTPARALLEL:
.PHONY: help task ci generate go-generate check-tools check-golangci-lint test cover lint lint-fix fmt fmt-check mod-check test-integration tidy changelog changelog-unreleased mocks clean

help: ## Show available targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*## "}{printf "  %-20s %s\n",$$1,$$2}'

task: generate tidy lint-fix fmt ci ## Before a commit: generate, tidy, fix, format, then run ci (edits files)

ci: mod-check fmt-check lint cover ## All checks, read-only: mod-check, fmt-check, lint, cover (same as CI)

generate: go-generate mocks ## go generate ./... + regenerate mocks (when .mockery.yaml exists)

go-generate: ## go generate ./...
	$(GO) generate ./...

check-tools: check-golangci-lint ## Check golangci-lint: missing → error with how to install it; other version → warning

check-golangci-lint:
	@bash scripts/check-tool.sh GOLANGCI_LINT $(GOLANGCI_LINT) $(GOLANGCI_LINT_MOD) $(GOLANGCI_LINT_VERSION) "$(GOLANGCI_LINT_INSTALL)"

test: ## Run all tests with the race detector
	$(GO) test -race -count=1 ./...

cover: ## Run tests with a coverage summary
	$(GO) test -race -count=1 -covermode=atomic -coverprofile=$(COVERPROFILE) ./...
	$(GO) tool cover -func=$(COVERPROFILE) | tail -1

lint: check-golangci-lint ## go vet + golangci-lint
	$(GO) vet ./...
	$(GOLANGCI_LINT) run ./...

lint-fix: check-golangci-lint ## go fix + golangci-lint --fix (edits files)
	$(GO) fix ./...
	$(GOLANGCI_LINT) run --fix ./...

fmt: check-golangci-lint ## Format the code (gofumpt + gci)
	$(GOLANGCI_LINT) fmt ./...

fmt-check: check-golangci-lint ## Fail if any file is not formatted
	$(GOLANGCI_LINT) fmt --diff ./...

mod-check: ## Fail if go.mod/go.sum need tidying (read-only, needs go 1.23+), then verify
	$(GO) mod tidy -diff
	$(GO) mod verify

test-integration: ## Integration tests (TestIntegration*, build tag integration; needs Docker)
	$(GO) test -race -count=1 -timeout=$(INTEGRATION_TIMEOUT) -tags integration -run '^TestIntegration' ./...

tidy: ## go mod tidy + verify
	$(GO) mod tidy && $(GO) mod verify

changelog: ## Regenerate CHANGELOG.md from the git history (git-cliff)
	$(GIT_CLIFF) -o CHANGELOG.md

changelog-unreleased: ## Preview the next release's changelog section (git-cliff)
	$(GIT_CLIFF) --unreleased

# Extras: targets only this repository has.

# foo's mocks target always runs mockery; this repository has no mocks today,
# so it is a no-op until a .mockery.yaml is added.
mocks: ## Regenerate mocks with mockery (skipped when .mockery.yaml is absent)
	@if [ -f .mockery.yaml ]; then $(MOCKERY); else echo "no .mockery.yaml: no mocks to generate"; fi

print-%: # make print-COVERPROFILE: print a variable
	@echo '$($*)'

clean: ## Remove build artefacts
	rm -f coverage.out coverage.txt
