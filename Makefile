# Pinned tools run without modifying either library module.
GOLANGCI_LINT := github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
GOFUMPT := mvdan.cc/gofumpt@v0.12.0
GOIMPORTS := golang.org/x/tools/cmd/goimports@v0.54.0
GOVULNCHECK := golang.org/x/vuln/cmd/govulncheck@v1.11.0
GOSEC := github.com/securego/gosec/v2/cmd/gosec@v2.30.0
STATICCHECK := honnef.co/go/tools/cmd/staticcheck@v0.8.2
GOCYCLO := github.com/fzipp/gocyclo/cmd/gocyclo@v0.6.0
GORELEASE := golang.org/x/exp/cmd/gorelease@v0.0.0-20261113113407-e3970619a1a4
GOCYCLO_OVER ?= 30
GOCOGNIT := github.com/uudashr/gocognit/cmd/gocognit@v1.3.0
GOCOGNIT_OVER ?= 30
NILAWAY := go.uber.org/nilaway/cmd/nilaway@v0.0.0-20261213234709-e1d86f105b6d
UBER_GUIDE ?= uber-go-guide
UBERLINT := github.com/aagumin/uberlint/cmd/uberlint@v0.1.10
# uberlint's x/tools cannot decode Go 1.27 export data. Match the vet driver and tool.
UBERLINT_GO := GOTOOLCHAIN=go1.26.12 go
MODULES := memcached memcachedotel
CRITICAL_COVERAGE_MIN ?= 80
TOOLS := $(GOIMPORTS) $(GOFUMPT) $(GOVULNCHECK) $(GOSEC) $(GOLANGCI_LINT) \
	$(STATICCHECK) $(GOCYCLO) $(GORELEASE) $(GOCOGNIT) $(NILAWAY)

.PHONY: lint fmt fmt-check imports imports-check vet gosec staticcheck gocyclo \
	test test-memcached-1639 test-386 coverage vuln gorelease check \
	bench-micro clean memcachedotel-test memcachedotel-lint memcachedotel-vuln

.PHONY: tools tools-install mod-verify cognit nilaway uber-guide uberlint security race \
	coverage-critical fmt-strict fmt-strict-check check-strict

lint:
	@go run $(GOLANGCI_LINT) config verify --config .golangci.yml
	@echo "Running golangci-lint (core)"
	@cd memcached && go run $(GOLANGCI_LINT) run ./...
	@echo "Running golangci-lint (memcachedotel)"
	@cd memcachedotel && go run $(GOLANGCI_LINT) run ./...

tools-install:
	@set -e; for tool in $(TOOLS); do go install "$$tool"; done

tools:
	@set -e; for tool in $(TOOLS); do \
		name=$${tool##*/}; name=$${name%@*}; \
		command -v "$$name" || { echo "Missing $$name; run make tools-install and check PATH"; exit 1; }; \
	done

mod-verify:
	@set -e; for mod in $(MODULES); do (cd "$$mod" && go mod verify); done

fmt:
	@go run $(GOLANGCI_LINT) fmt $(addprefix ./,$(MODULES))
	@echo "Running gofumpt"
	@go run $(GOFUMPT) -l -w .

fmt-check:
	@echo "Checking gofumpt"
	@go run $(GOLANGCI_LINT) fmt --diff $(addprefix ./,$(MODULES))
	@out=$$(go run $(GOFUMPT) -l .) || exit 1; if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

imports:
	@echo "Running goimports"
	@go run $(GOIMPORTS) -local github.com/EyJunge1/go-memcached -l -w .

imports-check:
	@echo "Checking goimports"
	@out=$$(go run $(GOIMPORTS) -local github.com/EyJunge1/go-memcached -l .) || exit 1; if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

vet:
	@echo "Running go vet (core)"
	@cd memcached && go vet ./...
	@echo "Running go vet (memcachedotel)"
	@cd memcachedotel && go vet ./...

gosec:
	@echo "Running gosec (core)"
	@# G401/G501: Ketama/libmemcached continuum digests require MD5 (not crypto).
	@cd memcached && go run $(GOSEC) -exclude=G401,G501 ./...
	@echo "Running gosec (memcachedotel)"
	@cd memcachedotel && go run $(GOSEC) -exclude=G401,G501 ./...

staticcheck:
	@echo "Running staticcheck (core)"
	@cd memcached && go run $(STATICCHECK) ./...
	@echo "Running staticcheck (memcachedotel)"
	@cd memcachedotel && go run $(STATICCHECK) ./...

gocyclo:
	@echo "Running gocyclo (over $(GOCYCLO_OVER))"
	@go run $(GOCYCLO) -over $(GOCYCLO_OVER) -ignore '_test\.go' \
		./memcached ./memcachedotel

test:
	@echo "Running tests (core)"
	@cd memcached && go test -v -race ./...
	@echo "Running tests (memcachedotel)"
	@cd memcachedotel && go test -v -race ./...

test-memcached-1639:
	@test -n "$$MEMCACHED_1_6_39" || { echo 'Set MEMCACHED_1_6_39 to an installed memcached 1.6.39 binary'; exit 1; }
	@cd memcached && go test -v -race -count=1 -run 'Memcached1639' .

test-386:
	@echo "Running tests GOARCH=386 (core + memcachedotel, no race)"
	@if [ "$$(go env GOHOSTOS)" = "linux" ]; then \
		( cd memcached && GOARCH=386 CGO_ENABLED=0 go test ./... ); \
		( cd memcachedotel && GOARCH=386 CGO_ENABLED=0 go test ./... ); \
	else \
		echo "host is $$(go env GOHOSTOS)/$$(go env GOHOSTARCH); cross-compile linux/386 only"; \
		( cd memcached && GOOS=linux GOARCH=386 CGO_ENABLED=0 go test -c -o /tmp/go-memcached-386.test . && rm -f /tmp/go-memcached-386.test ); \
		( cd memcachedotel && GOOS=linux GOARCH=386 CGO_ENABLED=0 go test -c -o /tmp/memcachedotel-386.test . && rm -f /tmp/memcachedotel-386.test ); \
	fi

memcachedotel-test:
	@cd memcachedotel && go test -v -race ./...

memcachedotel-lint:
	@cd memcachedotel && go run $(GOLANGCI_LINT) run ./...

memcachedotel-vuln:
	@cd memcachedotel && go run $(GOVULNCHECK) ./...

coverage:
	@echo "Running tests with coverage (core)"
	@cd memcached && go test -v -race -coverprofile=coverage.txt -covermode=atomic ./...
	@go tool cover -html=memcached/coverage.txt -o coverage.html
	@echo "Running tests with coverage (memcachedotel)"
	@cd memcachedotel && go test -v -race -coverprofile=coverage.txt -covermode=atomic ./...

vuln:
	@echo "Running govulncheck (core)"
	@cd memcached && go run $(GOVULNCHECK) ./...
	@echo "Running govulncheck (memcachedotel)"
	@cd memcachedotel && go run $(GOVULNCHECK) ./...

# gorelease diffs HEAD and rejects a dirty worktree. Copy the tree without
# .git so the working tree is checked, including uncommitted API edits.
# The OTel report uses the declared core dependency, not the local replace.
# Until v1.0.0 is on the proxy, gorelease infers the base. On PRs and main,
# compatibility findings are a report, not a gate; tool failures still fail CI.
# Use Bash for pipefail; /bin/sh on Ubuntu is dash.
gorelease: SHELL := /bin/bash
gorelease:
	@set -euo pipefail; \
	export GOWORK=off; \
	src=$$(pwd); \
	tmp=$$(mktemp -d); \
	trap 'rm -rf "$$tmp"' EXIT; \
	tar -C "$$src" --exclude .git --exclude coverage.txt --exclude coverage.html -cf - . | tar -C "$$tmp" -xf -; \
	v1pin() { \
		local versions; \
		versions=$$(go list -m -versions "$$1") || return; \
		if printf '%s\n' "$$versions" | tr ' ' '\n' | grep -qx v1.0.0; then \
			printf '%s\n' -base=v1.0.0; \
		fi; \
	}; \
	echo "Running gorelease (core)"; \
	base=$$(v1pin github.com/EyJunge1/go-memcached/memcached); \
	if [ -n "$$base" ]; then echo "core base $$base"; else echo "core: v1.0.0 is not on the proxy yet"; fi; \
	( cd "$$tmp/memcached" && go run $(GORELEASE) $$base ); \
	echo "Running gorelease (memcachedotel)"; \
	base=$$(v1pin github.com/EyJunge1/go-memcached/memcachedotel); \
	if [ -n "$$base" ]; then echo "memcachedotel base $$base"; else echo "memcachedotel: v1.0.0 is not on the proxy yet"; fi; \
	( cd "$$tmp/memcachedotel" && \
		go mod edit -dropreplace=github.com/EyJunge1/go-memcached/memcached && \
		go mod tidy && \
		go run $(GORELEASE) $$base )

security: gosec
race: test

coverage-critical:
	@set -e; for mod in $(MODULES); do \
		out=$$(cd "$$mod" && go test -count=1 -cover ./...) || { echo "$$out"; exit 1; }; \
		printf '%s\n' "$$out" | awk '/coverage:/ {print; for(i=1;i<NF;i++) if ($$i=="coverage:") {found=1; if ($$(i+1)+0 < $(CRITICAL_COVERAGE_MIN)) low=1}} END {if(!found || low) {print "Coverage missing or below $(CRITICAL_COVERAGE_MIN)%"; exit 1}}'; \
	done

cognit:
	@go run $(GOCOGNIT) -exact-recursion -over $(GOCOGNIT_OVER) -ignore '_test\.go$$' $(addprefix ./,$(MODULES))

nilaway:
	@status=0; for mod in $(MODULES); do \
		(cd "$$mod" && go run $(NILAWAY) -include-pkgs=github.com/EyJunge1/go-memcached/$$mod \
			-include-errors-in-files="$$PWD" -pretty-print=false -print-full-file-path ./...) || status=1; \
	done; exit $$status

# Vet includes internal and external tests without linting generated test mains.
uberlint:
	@set -eu; tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	GOBIN="$$tmp" $(UBERLINT_GO) install $(UBERLINT); \
	status=0; for mod in $(MODULES); do \
		echo "Running uberlint ($$mod)"; \
		(cd "$$mod" && $(UBERLINT_GO) vet -vettool="$$tmp/uberlint" ./...) || status=1; \
		echo "Running uberlint ($$mod, race)"; \
		(cd "$$mod" && $(UBERLINT_GO) vet -race -vettool="$$tmp/uberlint" ./...) || status=1; \
	done; exit $$status

uber-guide:
	@status=0; for mod in $(MODULES); do \
		(cd "$$mod" && $(UBER_GUIDE) -uberguide ./...) || status=1; \
		(cd "$$mod" && $(UBER_GUIDE) -uberguide -review -test=false ./...) || status=1; \
	done; exit $$status

fmt-strict:
	@go run $(GOLANGCI_LINT) fmt -E golines $(addprefix ./,$(MODULES))
	@go run $(GOFUMPT) -extra -w $(MODULES)

fmt-strict-check:
	@go run $(GOLANGCI_LINT) fmt -E golines --diff $(addprefix ./,$(MODULES))
	@out=$$(go run $(GOFUMPT) -extra -l $(MODULES)) || exit 1; test -z "$$out" || { echo "$$out"; exit 1; }

.PHONY: lint-strict
lint-strict:
	@set -e; for mod in $(MODULES); do (cd "$$mod" && go run $(GOLANGCI_LINT) run -E gocognit ./...); done

check-strict: cognit nilaway fmt-strict-check lint-strict

check: mod-verify fmt-check imports-check vet lint uberlint security staticcheck gocyclo race coverage-critical vuln gorelease

bench-micro:
	@echo "Running offline ProtocolBuilder microbenchmarks"
	@cd memcached && go test -run=^$$ -bench=^BenchmarkProtocolBuilder -benchmem ./

clean:
	@echo "Cleaning build artifacts"
	@rm -f coverage.txt coverage.html memcached/coverage.txt memcachedotel/coverage.txt
	@cd memcached && go clean -testcache
	@cd memcachedotel && go clean -testcache
