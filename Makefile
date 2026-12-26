SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help
.NOTPARALLEL:
unexport CDPATH

GO                  ?= go
GOLANGCI_LINT       ?= golangci-lint
GINKGO              ?= $(GO) run github.com/onsi/ginkgo/v2/ginkgo
GINKGO_FLAGS        ?= --race --covermode=atomic
GOVULNCHECK_VERSION ?= v1.11.0
GOVULNCHECK         ?= $(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
COVERPROFILE        ?= coverprofile.out
GOWORK_STANDALONE   ?= off
SUBMODULES          := pkg/drivers/redisstream pkg/drivers/nats pkg/drivers/kafka pkg/drivers/amqp pkg/drivers/sql pkg/drivers/googlecloud pkg/drivers/aws pkg/contrib/otel
SKIP_ROOT_PKGS      := pkg/drivers/redisstream,pkg/drivers/nats,pkg/drivers/kafka,pkg/drivers/amqp,pkg/drivers/sql,pkg/drivers/googlecloud,pkg/drivers/aws,pkg/contrib/otel
MAKE_CMD            := $(MAKE)
ROOT_DIR            := $(CURDIR)

##@ General

.PHONY: help
help: ## Display this categorized help message
	@awk 'BEGIN {FS = ":.*## "; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z0-9_-]+:.*## / { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

.PHONY: all
all: check ## Run the full read-only verification suite (alias for check)

.PHONY: clean
clean: ## Remove generated test and coverage artifacts
	rm -f -- "$(COVERPROFILE)" coverage.txt
	@cov_dir=$$(dirname -- "$(COVERPROFILE)"); \
	cov_file=$$(basename -- "$(COVERPROFILE)"); \
	for mod in $(SUBMODULES); do \
		rm -f -- "$$mod/coverage.txt"; \
		if [[ "$(COVERPROFILE)" == */* ]]; then \
			slug="$${mod//\//_}"; \
			rm -f -- "$${cov_dir%/}/$${slug}-$${cov_file}"; \
		else \
			rm -f -- "$$mod/$(COVERPROFILE)"; \
		fi; \
	done

##@ Pre-commit (Mutating)

.PHONY: fix
fix: ## Apply Go automated fixes and modernizers (go fix)
	$(GO) fix ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) fix ./...); \
	done

.PHONY: fmt
fmt: ## Format Go files using .golangci.yml formatters (gofmt, gofumpt, goimports)
	$(GOLANGCI_LINT) fmt ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GOLANGCI_LINT) fmt -c "$(ROOT_DIR)/.golangci.yml" ./...); \
	done

.PHONY: tidy
tidy: ## Tidy Go module dependencies (go.mod / go.sum)
	GOWORK=$(GOWORK_STANDALONE) $(GO) mod tidy
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && GOWORK=$(GOWORK_STANDALONE) $(GO) mod tidy); \
	done

.PHONY: pre-commit
pre-commit: fix fmt ## Run source-mutating pre-commit tasks in order (fix, then fmt)

##@ Quality Gates (Read-Only)

.PHONY: vet
vet: ## Run Go static analysis (go vet)
	$(GO) vet ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) vet ./...); \
	done

.PHONY: fmt-check
fmt-check: ## Verify formatting matches .golangci.yml without modifying files
	$(GOLANGCI_LINT) fmt --diff ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GOLANGCI_LINT) fmt --diff -c "$(ROOT_DIR)/.golangci.yml" ./...); \
	done

.PHONY: fix-check
fix-check: ## Verify no pending go fix rewrites exist without modifying files
	$(GO) fix -diff ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) fix -diff ./...); \
	done

.PHONY: mod-check
mod-check: ## Verify module checksums and go.mod/go.sum tidiness without modifying files
	GOWORK=$(GOWORK_STANDALONE) $(GO) mod verify
	GOWORK=$(GOWORK_STANDALONE) $(GO) mod tidy -diff
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && GOWORK=$(GOWORK_STANDALONE) $(GO) mod verify && GOWORK=$(GOWORK_STANDALONE) $(GO) mod tidy -diff); \
	done

.PHONY: lint
lint: ## Run golangci-lint linters configured in .golangci.yml
	$(GOLANGCI_LINT) run ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GOLANGCI_LINT) run -c "$(ROOT_DIR)/.golangci.yml" ./...); \
	done

.PHONY: test
test: ## Run Ginkgo test suites with race detector and exact 100% statement coverage
	@cov_dir=$$(dirname -- "$(COVERPROFILE)"); \
	cov_file=$$(basename -- "$(COVERPROFILE)"); \
	mkdir -p -- "$$cov_dir"; \
	abs_cov_dir=$$(CDPATH= cd -- "$$cov_dir" && pwd); \
	rm -f -- "$(COVERPROFILE)"; \
	$(GINKGO) run $(GINKGO_FLAGS) --skip-package=$(SKIP_ROOT_PKGS) --output-dir="$$abs_cov_dir" --coverprofile="$$cov_file" ./...; \
	test -f "$(COVERPROFILE)" || { echo "Error: $(COVERPROFILE) was not generated" >&2; exit 1; }; \
	awk -f "$(ROOT_DIR)/scripts/check-coverage.awk" "$(COVERPROFILE)" >&2; \
	for mod in $(SUBMODULES); do \
		if [[ "$(COVERPROFILE)" == */* ]]; then \
			slug="$${mod//\//_}"; \
			mod_out_dir="$$abs_cov_dir"; \
			mod_cov_file="$${slug}-$${cov_file}"; \
			mod_cov="$${abs_cov_dir%/}/$${mod_cov_file}"; \
		else \
			mod_out_dir="."; \
			mod_cov_file="$$cov_file"; \
			mod_cov="$$mod/$$cov_file"; \
		fi; \
		rm -f -- "$$mod_cov"; \
		(cd "$$mod" && $(GINKGO) run $(GINKGO_FLAGS) --output-dir="$$mod_out_dir" --coverprofile="$$mod_cov_file" ./...); \
		test -f "$$mod_cov" || { echo "Error: $$mod_cov was not generated" >&2; exit 1; }; \
		awk -f "$(ROOT_DIR)/scripts/check-coverage.awk" "$$mod_cov" >&2; \
	done

.PHONY: build-check
build-check: ## Cross-compile (linux/darwin/windows, CGO_ENABLED=0) across root and submodules
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...
	GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && \
			GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./... && \
			GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./... && \
			GOOS=windows GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...); \
	done

.PHONY: check
check: vet fmt-check fix-check mod-check lint test ## Run all offline read-only quality gates
