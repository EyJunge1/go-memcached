MODULES := memcached memcachedotel
CRITICAL_COVERAGE_MIN ?= 85
GOCYCLO_OVER ?= 28
GOCOGNIT_OVER ?= 30
UBER_GUIDE ?= uber-go-guide
# Resolve in the tools module, but run in the directory being checked.
tool = "$$(go -C "$(CURDIR)/tools" tool -n $(1))"

.PHONY: lint fmt fmt-check imports imports-check vet gosec staticcheck gocyclo \
	test test-memcached-1639 test-386 coverage vuln gorelease check \
	bench-micro clean memcachedotel-test memcachedotel-lint memcachedotel-vuln

.PHONY: tools tools-install mod-verify cognit nilaway uber-guide uberlint security race \
	coverage-critical fmt-strict fmt-strict-check check-strict

lint:
	@$(call tool,golangci-lint) config verify --config .golangci.yml
	@echo "Running golangci-lint (core)"
	@cd memcached && $(call tool,golangci-lint) run ./...
	@echo "Running golangci-lint (memcachedotel)"
	@cd memcachedotel && $(call tool,golangci-lint) run ./...

tools-install: tools

tools:
	@go -C tools build tool


.PHONY: fix fix-check
fix:
	@set -e; for mod in $(MODULES); do go -C "$$mod" fix ./...; done
	@$(MAKE) fmt

fix-check:
	@set -e; for mod in $(MODULES); do go -C "$$mod" fix -diff ./...; done

mod-verify:
	@set -e; for mod in tools $(MODULES); do \
		go -C "$$mod" mod tidy -diff && go -C "$$mod" mod verify || exit 1; \
	done

fmt: imports
	@$(call tool,golangci-lint) fmt $(addprefix ./,$(MODULES))
	@echo "Running gofumpt"
	@$(call tool,gofumpt) -extra -l -w .

fmt-check:
	@echo "Checking gofumpt"
	@$(call tool,golangci-lint) fmt --diff $(addprefix ./,$(MODULES))
	@out=$$($(call tool,gofumpt) -extra -l .) || exit 1; if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

imports:
	@echo "Running goimports"
	@$(call tool,goimports) -local github.com/EyJunge1/go-memcached -l -w .

imports-check:
	@echo "Checking goimports"
	@out=$$($(call tool,goimports) -local github.com/EyJunge1/go-memcached -l .) || exit 1; if [ -n "$$out" ]; then echo "$$out"; exit 1; fi

vet:
	@echo "Running go vet (core)"
	@cd memcached && go vet ./... && go vet -race ./...
	@echo "Running go vet (memcachedotel)"
	@cd memcachedotel && go vet ./... && go vet -race ./...

gosec:
	@echo "Running gosec (core)"
	@cd memcached && $(call tool,gosec) -tests -nosec-require-rules -nosec-require-justification ./...
	@echo "Running gosec (memcachedotel)"
	@cd memcachedotel && $(call tool,gosec) -tests -nosec-require-rules -nosec-require-justification ./...

staticcheck:
	@echo "Running staticcheck (core)"
	@cd memcached && $(call tool,staticcheck) -checks=all ./...
	@echo "Running staticcheck (memcachedotel)"
	@cd memcachedotel && $(call tool,staticcheck) -checks=all ./...

gocyclo:
	@echo "Running gocyclo (over $(GOCYCLO_OVER))"
	@$(call tool,gocyclo) -over $(GOCYCLO_OVER) -ignore '_test\.go' \
		./memcached ./memcachedotel

test:
	@echo "Running tests (core)"
	@cd memcached && go test -race -shuffle=on -count=1 ./...
	@echo "Running tests (memcachedotel)"
	@cd memcachedotel && go test -race -shuffle=on -count=1 ./...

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
	@cd memcachedotel && go test -race -shuffle=on -count=1 ./...

memcachedotel-lint:
	@cd memcachedotel && $(call tool,golangci-lint) run ./...

memcachedotel-vuln:
	@cd memcachedotel && $(call tool,govulncheck) -test ./...

coverage:
	@echo "Running tests with coverage (core)"
	@cd memcached && go test -v -race -coverprofile=coverage.txt -covermode=atomic ./...
	@go tool cover -html=memcached/coverage.txt -o coverage.html
	@echo "Running tests with coverage (memcachedotel)"
	@cd memcachedotel && go test -v -race -coverprofile=coverage.txt -covermode=atomic ./...

vuln:
	@echo "Running govulncheck (core)"
	@cd memcached && $(call tool,govulncheck) -test ./...
	@echo "Running govulncheck (memcachedotel)"
	@cd memcachedotel && $(call tool,govulncheck) -test ./...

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
	tar -C "$$src" --exclude .git --exclude profiles --exclude coverage.txt --exclude coverage.html -cf - . | tar -C "$$tmp" -xf -; \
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
	( cd "$$tmp/memcached" && $(call tool,gorelease) $$base ); \
	echo "Running gorelease (memcachedotel)"; \
	base=$$(v1pin github.com/EyJunge1/go-memcached/memcachedotel); \
	if [ -n "$$base" ]; then echo "memcachedotel base $$base"; else echo "memcachedotel: v1.0.0 is not on the proxy yet"; fi; \
	( cd "$$tmp/memcachedotel" && \
		go mod edit -dropreplace=github.com/EyJunge1/go-memcached/memcached && \
		go mod tidy && \
		$(call tool,gorelease) $$base )

security: gosec
race: test

coverage-critical:
	@set -e; for mod in $(MODULES); do \
		out=$$(cd "$$mod" && go test -count=1 -cover ./...) || { echo "$$out"; exit 1; }; \
		printf '%s\n' "$$out" | awk '/coverage:/ {print; for(i=1;i<NF;i++) if ($$i=="coverage:") {found=1; if ($$(i+1)+0 < $(CRITICAL_COVERAGE_MIN)) low=1}} END {if(!found || low) {print "Coverage missing or below $(CRITICAL_COVERAGE_MIN)%"; exit 1}}'; \
	done

cognit:
	@$(call tool,gocognit) -exact-recursion -over $(GOCOGNIT_OVER) -ignore '_test\.go$$' $(addprefix ./,$(MODULES))

nilaway:
	@status=0; for mod in $(MODULES); do \
		(cd "$$mod" && $(call tool,nilaway) -include-pkgs=github.com/EyJunge1/go-memcached/$$mod \
			-include-errors-in-files="$$PWD" -pretty-print=false -print-full-file-path ./...) || status=1; \
	done; exit $$status

# Vet includes internal and external tests without linting generated test mains.
uberlint:
	@set -eu; tool=$$(go -C tools tool -n uberlint); \
	status=0; for mod in $(MODULES); do \
		echo "Running uberlint ($$mod)"; \
		(cd "$$mod" && go vet -vettool="$$tool" ./...) || status=1; \
		echo "Running uberlint ($$mod, race)"; \
		(cd "$$mod" && go vet -race -vettool="$$tool" ./...) || status=1; \
	done; exit $$status

uber-guide:
	@status=0; for mod in $(MODULES); do \
		(cd "$$mod" && $(UBER_GUIDE) -uberguide ./...) || status=1; \
		(cd "$$mod" && $(UBER_GUIDE) -uberguide -review -test=false ./...) || status=1; \
	done; exit $$status

.PHONY: lint-strict
fmt-strict: fmt
fmt-strict-check: fmt-check
lint-strict: lint
check-strict: check

check: mod-verify betteralign check-pointer fix-check cognit nilaway fmt-check imports-check vet lint uberlint security staticcheck gocyclo race coverage-critical vuln gorelease

.PHONY: betteralign check-pointer check-pointer-strict check-asan check-msan escape
betteralign:
	@set -e; for mod in $(MODULES); do \
		(cd "$$mod" && $(call tool,betteralign) ./...); \
	done

check-pointer: TEST_FLAGS := -gcflags=all=-d=checkptr=1
check-asan: TEST_FLAGS := -asan
check-msan: TEST_FLAGS := -msan
check-pointer check-asan check-msan:
	@set -e; for mod in $(MODULES); do go -C "$$mod" test -count=1 $(TEST_FLAGS) ./...; done

# Level 2 changes escape decisions; target the unsafe buffer paths, not allocation budgets.
check-pointer-strict:
	go -C memcached test -count=1 -gcflags=all=-d=checkptr=2 -run='Alias|Overlap|Destination|BytePool' .

escape:
	@set -e; for mod in $(MODULES); do go -C "$$mod" build -gcflags=-m=2 ./...; done

PROFILE_BENCH ?= ^BenchmarkSharedStreamMetaParallelGet$$
PROFILE_TIME ?= 2s
.PHONY: profile-cpu profile-memory profile-mutex profile-block trace
profile-cpu: PROFILE_FLAG := -cpuprofile
profile-memory: PROFILE_FLAG := -memprofile
profile-mutex: PROFILE_FLAG := -mutexprofile
profile-block: PROFILE_FLAG := -blockprofile
trace: PROFILE_FLAG := -trace
profile-cpu profile-memory profile-mutex profile-block trace:
	@mkdir -p profiles
	go -C memcached test -run='^$$' -bench='$(PROFILE_BENCH)' -benchtime=$(PROFILE_TIME) \
		-o "$(CURDIR)/profiles/$@.test" $(PROFILE_FLAG)="$(CURDIR)/profiles/$@.out" .

# Keep the expensive suites out of the per-commit path.
.PHONY: check-all check-stress check-fuzz check-perf
STRESS_COUNT ?= 10
FUZZ_TIME ?= 15s
BENCH_BASE ?= HEAD
BENCH_COUNT ?= 10
BENCH_TIME ?= 200ms
BENCH_PATTERN ?= ^BenchmarkProtocolBuilder

check-all: check
	@$(MAKE) check-pointer-strict
	@$(MAKE) check-stress
	@$(MAKE) check-fuzz
	@$(MAKE) check-perf

check-stress:
	@set -eu; \
	for mod in $(MODULES); do \
		go -C "$$mod" test -race -shuffle=on -cpu=1,2,4,8 -count=2 ./...; \
	done; \
	tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	go -C memcached test -race -c -o "$$tmp/core.test" .; \
	cd memcached; \
	$(call tool,stress) -p 2 -count $(STRESS_COUNT) -timeout 2m -failfast \
		"$$tmp/core.test" -test.shuffle=on -test.run=Concurrent

check-fuzz:
	@set -eu; \
	targets=$$(go -C memcached test -list '^Fuzz' .); \
	found=false; \
	for target in $$targets; do \
		case "$$target" in Fuzz*) ;; *) continue ;; esac; \
		found=true; echo "Fuzzing $$target"; \
		go -C memcached test -run='^$$' -fuzz="^$$target"'$$' -fuzztime=$(FUZZ_TIME) .; \
	done; \
	$$found || { echo 'No fuzz targets found'; exit 1; }

# Compare a trusted git revision with the working tree, without switching branches.
check-perf: SHELL := /bin/bash
check-perf:
	@set -euo pipefail; \
	go -C memcached test -count=1 -run='Allocs|Allocations' .; \
	tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	git --no-pager archive --format=tar "$(BENCH_BASE)" memcached | tar -xf - -C "$$tmp"; \
	bench() { \
		go -C "$$1" test -run='^$$' -bench='$(BENCH_PATTERN)' -benchmem \
			-benchtime=$(BENCH_TIME) -count=$(BENCH_COUNT) . > "$$2" || { cat "$$2"; return 1; }; \
		grep -q '^Benchmark' "$$2" || { echo "No benchmarks in $$1"; return 1; }; \
	}; \
	echo 'Comparing $(BENCH_BASE) with working tree'; \
	bench "$$tmp/memcached" "$$tmp/base.txt"; \
	bench memcached "$$tmp/current.txt"; \
	$(call tool,benchstat) "base=$$tmp/base.txt" "current=$$tmp/current.txt"

bench-micro:
	@echo "Running offline ProtocolBuilder microbenchmarks"
	@cd memcached && go test -run=^$$ -bench=^BenchmarkProtocolBuilder -benchmem ./

clean:
	@echo "Cleaning build artifacts"
	@rm -f coverage.txt coverage.html memcached/coverage.txt memcachedotel/coverage.txt
	@for name in profile-cpu profile-memory profile-mutex profile-block trace; do \
		rm -f "profiles/$$name.test" "profiles/$$name.out"; \
	done
	@cd memcached && go clean -testcache
	@cd memcachedotel && go clean -testcache
