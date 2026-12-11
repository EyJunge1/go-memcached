# Go tool pins (latest as of update).
GOLANGCI_LINT := github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
GOFUMPT := mvdan.cc/gofumpt@v0.12.0
GOIMPORTS := golang.org/x/tools/cmd/goimports@v0.52.0
GOVULNCHECK := golang.org/x/vuln/cmd/govulncheck@v1.9.0
GOSEC := github.com/securego/gosec/v2/cmd/gosec@v2.30.0
STATICCHECK := honnef.co/go/tools/cmd/staticcheck@v0.8.2
GOCYCLO := github.com/fzipp/gocyclo/cmd/gocyclo@v0.6.0
GORELEASE := golang.org/x/exp/cmd/gorelease@v0.0.0-20261113113407-e3970619a1a4
GOCYCLO_OVER ?= 30

.PHONY: lint fmt fmt-check imports imports-check vet gosec staticcheck gocyclo \
	test test-memcached-1639 test-386 coverage vuln gorelease check \
	bench-micro clean memcachedotel-test memcachedotel-lint memcachedotel-vuln

lint:
	@echo "Running golangci-lint (core)"
	@cd memcached && go run $(GOLANGCI_LINT) run ./...
	@echo "Running golangci-lint (memcachedotel)"
	@cd memcachedotel && go run $(GOLANGCI_LINT) run ./...

fmt:
	@echo "Running gofumpt"
	@go run $(GOFUMPT) -l -w .

fmt-check:
	@echo "Checking gofumpt"
	@out=$$(go run $(GOFUMPT) -l .); if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

imports:
	@echo "Running goimports"
	@go run $(GOIMPORTS) -local github.com/EyJunge1/go-memcached -l -w .

imports-check:
	@echo "Checking goimports"
	@out=$$(go run $(GOIMPORTS) -local github.com/EyJunge1/go-memcached -l .); if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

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

check: fmt-check imports-check vet lint gosec staticcheck gocyclo test vuln gorelease

bench-micro:
	@echo "Running offline ProtocolBuilder microbenchmarks"
	@cd memcached && go test -run=^$$ -bench=^BenchmarkProtocolBuilder -benchmem ./

clean:
	@echo "Cleaning build artifacts"
	@rm -f coverage.txt coverage.html memcached/coverage.txt memcachedotel/coverage.txt
	@cd memcached && go clean -testcache
	@cd memcachedotel && go clean -testcache
