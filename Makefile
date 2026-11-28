.PHONY: all build test test-verbose test-examples test-concurrency test-script-wasm test-script-wasm-heavy test-coverage lint fmt vet tidy clean run-server run-runner install-hooks \
        check-go check-proto-tools proto proto-check proto-tools fetch-protoc \
        env-up env-down env-reset env-logs env-migrate env-ready test-integration test-integration-required test-g0-evidence-required test-g1-evidence-required print-g0-evidence-validator release-summary evidence-image-digests test-perf perf-sample test-soak \
        test-workflows test-workflows-required test-workflows-stress \
        pin-audit pin-audit-strict pin-audit-selftest sbom sbom-validate \
        web-install web-lint web-typecheck web-test web-test-coverage web-check-boundaries web-check-production-fixtures web-build web-e2e web-e2e-preview web-ci web-all validate-openapi \
        gen-sdks check-sdks

GO ?= go
GIT ?= git
GOTOOLCHAIN := go1.26.0
export GOTOOLCHAIN
GO_VERSION := 1.26.0
SCRIPT_PACKAGE_ROOT := ./node/internal/code/script
SCRIPT_JS_PACKAGES := $(SCRIPT_PACKAGE_ROOT) $(SCRIPT_PACKAGE_ROOT)/js
WASM_PACKAGE := $(SCRIPT_PACKAGE_ROOT)/wasm
# WASM tests compile several real guests. Run the package once in an isolated
# process so those guests are built once, with a dedicated watchdog for CI hosts.
# Measured 2026-09-17 on an 8-core host: the full -race package needs ~1425s
# (~24m) even with the machine otherwise idle-ish, so 15m sat below the cost and
# fired as a false watchdog. 45m is headroom for slower/noisier CI hosts, not a
# budget to fill. docs/TESTING.md carries the measurement.
WASM_TEST_TIMEOUT ?= 45m
INTEGRATION_PACKAGE := ./test/integration
INTEGRATION_TEST_SHARDS := 4
COVERAGE_PROFILE ?= coverage.out
PROTOC_VERSION := 35.1
PROTOC_GEN_GO_VERSION := v1.36.11
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2
PROTOC_GEN_GO_VERSION_NO_V := $(patsubst v%,%,$(PROTOC_GEN_GO_VERSION))
PROTOC_GEN_GO_GRPC_VERSION_NO_V := $(patsubst v%,%,$(PROTOC_GEN_GO_GRPC_VERSION))
# Pinned protoc binary fetched by `make fetch-protoc`; check-proto-tools,
# proto, and proto-check prefer this over whatever protoc is on PATH so
# generation stays reproducible across host package managers.
PROTOC_TOOLCHAIN_DIR := bin/protoc-$(PROTOC_VERSION)
PROTOC_BIN := $(PROTOC_TOOLCHAIN_DIR)/bin/protoc

# ── Toolchain baseline ─────────────────────────────────────────────────────────

check-go:
	@mod_version="$$($(GO) list -m -f '{{.GoVersion}}')"; \
	if [ "$$mod_version" != "$(GO_VERSION)" ]; then \
		echo "ERROR: go.mod declares go $$mod_version, expected $(GO_VERSION)"; \
		exit 1; \
	fi; \
	go_version="$$($(GO) env GOVERSION)"; \
	if [ "$$go_version" != "go$(GO_VERSION)" ]; then \
		echo "ERROR: Go toolchain $$go_version, expected go$(GO_VERSION)"; \
		exit 1; \
	fi; \
	gtoolchain="$$($(GO) env GOTOOLCHAIN)"; \
	if [ "$$gtoolchain" != "go$(GO_VERSION)" ]; then \
		echo "ERROR: GOTOOLCHAIN=$$gtoolchain, expected go$(GO_VERSION)"; \
		exit 1; \
	fi; \
	echo "Go toolchain OK: module go $$mod_version, toolchain $$go_version, GOTOOLCHAIN=$$gtoolchain"

# ── Build ──────────────────────────────────────────────────────────────────────

all: build

build: check-go
	$(GO) build -o bin/server ./cmd/server
	$(GO) build -o bin/runner ./cmd/runner

build-server: check-go
	$(GO) build -o bin/server ./cmd/server

build-runner: check-go
	$(GO) build -o bin/runner ./cmd/runner

# ── Test ───────────────────────────────────────────────────────────────────────

# Discover every top-level integration test and run the root package in serial
# shards so each race-enabled process keeps its own 10-minute timeout budget.
# Descendant utility packages are outside the root test binary and run once
# after the shards, preserving the coverage of ./test/integration/....
define RUN_INTEGRATION_TEST_SHARDS
set -eu; \
set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
: "$${XFLOW_TEST_KAFKA_BROKERS:=localhost:$${KAFKA_PORT:-9092}}"; \
export XFLOW_TEST_REDIS_ADDR XFLOW_TEST_KAFKA_BROKERS; \
if [ "$(1)" = "required" ]; then \
	export XFLOW_REQUIRE_REDIS_INTEGRATION=1; \
	export XFLOW_REQUIRE_MYSQL_INTEGRATION=1; \
	export XFLOW_REQUIRE_KAFKA_INTEGRATION=1; \
fi; \
case "$(INTEGRATION_TEST_SHARDS)" in ''|*[!0-9]*|0) echo "ERROR: INTEGRATION_TEST_SHARDS must be a positive integer" >&2; exit 1;; esac; \
integration_list="$$($(GO) test -tags=integration $(INTEGRATION_PACKAGE) -count=1 -list '^(Test|Fuzz|Example)')" || exit 1; \
integration_tests="$$(printf '%s\n' "$$integration_list" | awk '/^(Test|Fuzz|Example)/')"; \
if [ -z "$$integration_tests" ]; then echo "ERROR: no runnable integration tests discovered" >&2; exit 1; fi; \
integration_test_count="$$(printf '%s\n' "$$integration_tests" | awk 'NF { count++ } END { print count + 0 }')"; \
tmpdir="$$(mktemp -d "$${TMPDIR:-/tmp}/xflow-integration-shards.XXXXXX")"; \
trap 'rm -rf "$$tmpdir"' EXIT HUP INT TERM; \
printf '%s\n' "$$integration_tests" | sort > "$$tmpdir/discovered"; \
: > "$$tmpdir/assigned"; \
assigned=0; \
shard=0; \
while [ "$$shard" -lt "$(INTEGRATION_TEST_SHARDS)" ]; do \
	shard_tests="$$(printf '%s\n' "$$integration_tests" | awk -v shard="$$shard" -v shards="$(INTEGRATION_TEST_SHARDS)" \
		'((NR - 1) % shards) == shard { printf "%s%s", separator, $$0; separator = "|" } END { print "" }')"; \
	if [ -z "$$shard_tests" ]; then echo "ERROR: integration test shard $$shard is empty" >&2; exit 1; fi; \
	shard_count="$$(printf '%s\n' "$$shard_tests" | awk -F '|' '{ print NF }')"; \
	assigned=$$((assigned + shard_count)); \
	printf '%s\n' "$$shard_tests" | tr '|' '\n' >> "$$tmpdir/assigned"; \
	echo "==> integration tests: shard $$((shard + 1))/$(INTEGRATION_TEST_SHARDS) ($$shard_count tests, serialized, 10m timeout)"; \
	$(GO) test -tags=integration -race -count=1 -timeout 600s $(2) $(INTEGRATION_PACKAGE) -run="^($$shard_tests)$$"; \
	shard=$$((shard + 1)); \
done; \
sort "$$tmpdir/assigned" > "$$tmpdir/assigned.sorted"; \
if [ "$$assigned" -ne "$$integration_test_count" ] || ! cmp -s "$$tmpdir/discovered" "$$tmpdir/assigned.sorted"; then \
	echo "ERROR: integration shards did not assign every discovered test exactly once ($$assigned/$$integration_test_count)" >&2; \
	exit 1; \
fi; \
root_package="$$($(GO) list -tags=integration $(INTEGRATION_PACKAGE))"; \
child_packages="$$($(GO) list -tags=integration $(INTEGRATION_PACKAGE)/... | awk -v root="$$root_package" '$$0 != root')"; \
if [ -n "$$child_packages" ]; then \
	echo "==> integration descendant packages (once, serialized, 10m timeout)"; \
	$(GO) test -p=1 -tags=integration -race -count=1 -timeout 600s $(2) $$child_packages; \
fi; \
echo "==> integration assignment verified: $$integration_test_count tests exactly once across $(INTEGRATION_TEST_SHARDS) shards"
endef

# Splits an already-computed `all_packages` into `packages` (the parallel
# fan-out) and `redis_packages` (serialized), given `script_package`.
#
# Packages that reach the real Redis at XFLOW_TEST_REDIS_ADDR must not run
# concurrently with each other: rstate's freshRealRedis calls FlushDB, which is
# global to the database, so a neighbour package loses its keys mid-test. With
# the address exported, running the five of them concurrently failed 5 of 10
# trials (trigger lock renew, timeout key processing, control-plane runner
# directory); at -p=1 it failed 0 of 10. The set is detected rather than listed
# so a new real-Redis package cannot silently reopen the hole, and intersected
# with `go list ./...` so build-tagged packages (integration, perf, soak) drop
# out of an untagged run instead of failing `go list`.
define SPLIT_TEST_PACKAGES
module="$$($(GO) list -m)" || exit 1; \
redis_dirs="$$(grep -rl XFLOW_TEST_REDIS_ADDR --include='*.go' \
	--exclude-dir=.git --exclude-dir=node_modules --exclude-dir=.claude . \
	| xargs -n1 dirname | sort -u | sed 's|^\./||')"; \
if [ -z "$$redis_dirs" ]; then echo "ERROR: no package reads XFLOW_TEST_REDIS_ADDR; the serial-group detector is stale" >&2; exit 1; fi; \
redis_candidates="$$(printf '%s\n' "$$redis_dirs" | sed "s|^|$$module/|" | tr '\n' ' ')"; \
redis_packages="$$(printf '%s\n' "$$all_packages" | awk -v redis="$$redis_candidates" \
	'BEGIN { n = split(redis, r, " "); for (i = 1; i <= n; i++) if (r[i] != "") keep[r[i]] = 1 } $$0 in keep')"; \
if [ -z "$$redis_packages" ]; then echo "ERROR: found real-Redis dirs ($$redis_dirs) but none is a package in this build; the module path or their build tags changed" >&2; exit 1; fi; \
packages="$$(printf '%s\n' "$$all_packages" | awk -v script_package="$$script_package" -v redis="$$redis_candidates" \
	'BEGIN { n = split(redis, r, " "); for (i = 1; i <= n; i++) if (r[i] != "") skip[r[i]] = 1 } \
	 $$0 != script_package && $$0 != script_package "/js" && $$0 != script_package "/wasm" && !($$0 in skip)')" || exit 1; \
if [ -z "$$packages" ]; then echo "ERROR: ordinary test package list is empty" >&2; exit 1; fi
endef

# The script seam and WASM packages compile several real wasip1 guests. Running
# them in the same package fan-out as the rest of ./... can starve their bounded
# execution contexts under -race. The default test target runs ordinary packages
# first and deliberately leaves the heavyweight WASM regression to its focused gate.
define RUN_ORDINARY_TEST_PACKAGES
all_packages="$$($(GO) list ./...)" || exit 1; \
script_package="$$($(GO) list $(SCRIPT_PACKAGE_ROOT))" || exit 1; \
$(call SPLIT_TEST_PACKAGES); \
$(GO) test $$packages -race -count=1 -timeout 5m $(1) && \
$(GO) test -p=1 $$redis_packages -race -count=1 -timeout 5m $(1)
endef

# Default feedback gate: WASM remains in test-script-wasm and the CI coverage gate.
test: check-go
	@$(call RUN_ORDINARY_TEST_PACKAGES,)
	$(GO) test -p=1 $(SCRIPT_JS_PACKAGES) -race -count=1 -timeout 5m

test-verbose: check-go
	@$(call RUN_ORDINARY_TEST_PACKAGES,-v)
	$(GO) test -p=1 $(SCRIPT_JS_PACKAGES) -race -count=1 -timeout 5m -v

test-examples: check-go
	$(GO) test ./sdk/examples/ -race -count=1 -v -timeout 30s

# Concurrency stress suite. Gated behind the `concurrency` build tag so the
# default `make test` stays fast. The tag only adds files, so each package's
# ordinary real-Redis tests run here too: -p=1 for the same reason the ordinary
# fan-out serializes them, and -count=3 widens the window rstate's FlushDB would
# otherwise wipe.
test-concurrency: check-go
	$(GO) test -p=1 -tags=concurrency ./backend/providers/local/ ./backend/providers/distributed/... -race -count=3 -timeout 5m

# Group entry-admission stress suite. Gated behind the `stress` build tag, so
# like test-concurrency it stays out of the default `make test`. It needs no
# external infrastructure (in-process local backend) and finishes in under a
# second; the tag exists to keep the default package list stable, not because
# the suite is expensive.
test-stress: check-go
	$(GO) test -tags=stress ./test/stress/... -race -count=1 -timeout 5m

# Focused script-engine regression suite. Package execution is serialized so
# the node-layer seam and wazero compilation do not compete for CPU under -race.
# The WASM package runs once in its own process, so TestMain builds its guests once.
test-script-wasm: check-go
	$(GO) test -p=1 $(SCRIPT_JS_PACKAGES) -race -count=1 -timeout 5m
	$(GO) test -p=1 $(WASM_PACKAGE) -race -count=1 -timeout $(WASM_TEST_TIMEOUT)

# wasm-heavy is a SEPARATE target for the heavy guest-integration set, deliberately
# NOT part of test-script-wasm, test-coverage, or make test.
#
# Why separate: the default WASM package run has to stay fast and green — it is
# a per-change feedback gate (and the CI coverage gate), so it cannot carry a
# suite whose cost is dominated by building and driving several real wasip1
# guests. The heavy guest-integration set needs its own budget rather than a
# larger shared watchdog: one package-wide `-timeout` would have to grow for the
# heavy set, which silently removes the watchdog from the ordinary tests that
# share that binary. WS2 tags those files with `//go:build wasmheavy`; the tag
# only ADDS files to this configuration, so the ordinary run below is unaffected.
# The tag is also vetted in the `vet` target, because tagged files are invisible
# to `go vet ./...` and `go build ./...`.
#
# The target REFUSES to run when nothing carries the tag. `go test -tags=X` with
# no tagged files is not an error — it runs the ordinary package — so an empty
# tagged set would leave this gate reporting success for heavy work it never
# did, under a budget that hides the difference. That is the silent-rot failure
# the `vet` target's comment records for test/stress, one layer up.
# The heavy build COMPILES IN the ordinary package (the tag only adds files), so
# when tagged tests land this budget must exceed WASM_TEST_TIMEOUT; size it from
# a measured heavy run, not from this default.
WASM_HEAVY_TEST_TIMEOUT ?= 60m

test-script-wasm-heavy: check-go
	@set -eu; \
	tagged="$$(grep -rl -e 'go:build.*wasmheavy' -e '+build.*wasmheavy' --include='*.go' $(WASM_PACKAGE) 2>/dev/null | sort)"; \
	if [ -z "$$tagged" ]; then \
		echo "ERROR: no file in $(WASM_PACKAGE) carries the wasmheavy build tag." >&2; \
		echo "       This gate runs the heavy guest-integration set; with nothing tagged it would" >&2; \
		echo "       run the ORDINARY package under the heavy budget and report success for work" >&2; \
		echo "       it never did. Failing here instead of passing over nothing." >&2; \
		echo "       Fix: tag the heavy guest tests with '//go:build wasmheavy'." >&2; \
		exit 1; \
	fi; \
	echo "==> wasm-heavy tagged files: $$(printf '%s\n' "$$tagged" | awk 'NF { count++ } END { print count + 0 }')"; \
	$(GO) test -p=1 -tags=wasmheavy $(WASM_PACKAGE) -race -count=1 -timeout $(WASM_HEAVY_TEST_TIMEOUT)

# Generate one atomic coverage profile without reintroducing full-repository
# package fan-out for the heavyweight script/WASM packages. The WASM package is
# executed once in an isolated process and its profile is merged with the others.
# The merged profile is validated before it atomically replaces the requested file.
test-coverage: check-go
	@set -eu; \
	profile="$(COVERAGE_PROFILE)"; \
	if [ -z "$$profile" ]; then echo "ERROR: COVERAGE_PROFILE must not be empty" >&2; exit 1; fi; \
	profile_dir="$$(dirname "$$profile")"; \
	if [ ! -d "$$profile_dir" ]; then echo "ERROR: coverage output directory does not exist: $$profile_dir" >&2; exit 1; fi; \
	rm -f "$$profile"; \
	tmpdir="$$(mktemp -d "$${TMPDIR:-/tmp}/xflow-coverage.XXXXXX")"; \
	merged=""; \
	cleanup() { rm -rf "$$tmpdir"; if [ -n "$$merged" ]; then rm -f "$$merged"; fi; }; \
	trap cleanup EXIT HUP INT TERM; \
	merged="$$(mktemp "$$profile_dir/.xflow-coverage.XXXXXX")"; \
	all_packages="$$($(GO) list ./...)"; \
	script_package="$$($(GO) list $(SCRIPT_PACKAGE_ROOT))"; \
	$(call SPLIT_TEST_PACKAGES); \
	ordinary_profile="$$tmpdir/ordinary.out"; \
	redis_profile="$$tmpdir/redis.out"; \
	script_profile="$$tmpdir/script-js.out"; \
	echo "==> coverage: ordinary packages (5m timeout)"; \
	$(GO) test $$packages -race -count=1 -timeout 5m -covermode=atomic -coverprofile="$$ordinary_profile"; \
	echo "==> coverage: real-Redis packages (serialized, 5m timeout)"; \
	$(GO) test -p=1 $$redis_packages -race -count=1 -timeout 5m -covermode=atomic -coverprofile="$$redis_profile"; \
	echo "==> coverage: script/JS packages (serialized, 5m timeout)"; \
	$(GO) test -p=1 $(SCRIPT_JS_PACKAGES) -race -count=1 -timeout 5m -covermode=atomic -coverprofile="$$script_profile"; \
	wasm_profile="$$tmpdir/wasm.out"; \
	echo "==> coverage: WASM package (single isolated run, $(WASM_TEST_TIMEOUT) timeout)"; \
	$(GO) test -p=1 $(WASM_PACKAGE) -race -count=1 -timeout $(WASM_TEST_TIMEOUT) \
		-covermode=atomic -coverprofile="$$wasm_profile"; \
	if ! awk ' \
		function invalid() { failed = 1; exit 1 } \
		FNR == 1 { if ($$0 != "mode: atomic") invalid(); next } \
		NF != 3 { invalid() } \
		{ \
			location = $$1; statements = $$2; count = $$3; \
			if ((location in statement_count) && statement_count[location] != statements) invalid(); \
			if (!(location in statement_count)) { order[++blocks] = location; statement_count[location] = statements } \
			coverage_count[location] += count; \
		} \
		END { \
			if (failed) exit 1; \
			print "mode: atomic"; \
			for (i = 1; i <= blocks; i++) { \
				location = order[i]; \
				printf "%s %s %.0f\n", location, statement_count[location], coverage_count[location]; \
			} \
		}' "$$ordinary_profile" "$$redis_profile" "$$script_profile" "$$wasm_profile" > "$$merged"; then \
		echo "ERROR: coverage profiles are malformed or have incompatible blocks" >&2; \
		exit 1; \
	fi; \
	$(GO) tool cover -func="$$merged" > "$$tmpdir/summary.txt"; \
	mv "$$merged" "$$profile"; \
	merged=""; \
	echo "==> coverage summary"; \
	tail -n 1 "$$tmpdir/summary.txt"

# ── Code quality ───────────────────────────────────────────────────────────────

lint:
	# --build-tags soak makes the standalone soak harness package visible to
	# the linter (it is excluded from the default build config). Pre-existing
	# issues surfaced by broader tags (integration/perf) are out of scope here.
	golangci-lint run --build-tags soak ./...

fmt:
	go fmt ./...

vet: check-go
	go vet ./...
	# Build-tagged files are excluded from the default build config, so
	# `go vet ./...` above cannot see them and `go build ./...` cannot either.
	# Without one pass per tag a tagged suite rots silently: test/stress
	# stopped compiling at 92bd8fb (an unused import left behind when the
	# durable group suspend subsystem was removed) and nothing reported it,
	# because no Makefile target and no workflow ever built that package.
	# Add a pass here whenever you introduce a build tag.
	go vet -tags=integration ./test/integration/...
	go vet -tags=perf ./test/perf/...
	go vet -tags=soak ./test/soak/...
	go vet -tags=stress ./test/stress/...
	go vet -tags=concurrency ./backend/providers/local/ ./backend/providers/distributed/...
	go vet -tags=wasmheavy $(WASM_PACKAGE)

tidy:
	go mod tidy

# ── Run ────────────────────────────────────────────────────────────────────────

run-server:
	XFLOW_REDIS_ADDR=$(or $(REDIS_ADDR),localhost:6379) \
	XFLOW_HTTP_ADDR=$(or $(HTTP_ADDR),:8080) \
	go run ./cmd/server

# --allow-plaintext is required, not optional: this target dials the local
# run-server above over an unencrypted link, and the runner refuses to start on
# one rather than ship its token in the clear. Without it this target exits
# immediately with "refusing to start". The token stays on loopback here.
run-runner:
	XFLOW_REDIS_ADDR=$(or $(REDIS_ADDR),localhost:6379) \
	go run ./cmd/runner --allow-plaintext

# ── Database ───────────────────────────────────────────────────────────────────

# Apply the xflow schema to a running MySQL instance.
# Usage: make db-migrate DSN="user:pass@tcp(localhost:3306)/xflow?parseTime=true"
db-migrate:
	@if [ -z "$(DSN)" ]; then echo "Usage: make db-migrate DSN=<mysql-dsn>"; exit 1; fi
	mysql "$(DSN)" < db/xflow_schema.sql

# ── Protobuf / gRPC ──────────────────────────────────────────────────────────

# Install the pinned protoc Go plugins (run once). Requires Go 1.25.x.
proto-tools: check-go
	$(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	$(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

# Download and checksum-verify the pinned protoc binary into bin/, so
# proto/proto-check/check-proto-tools stay reproducible regardless of
# whatever protoc a host package manager (e.g. Homebrew) currently offers.
# Idempotent: skips the download if the pinned binary is already present.
# Checksums via sha256sum (GNU coreutils) or shasum (macOS/BSD), whichever
# exists; with neither the target aborts rather than installing unverified.
fetch-protoc:
	@if [ -x "$(PROTOC_BIN)" ] && [ "$$($(PROTOC_BIN) --version)" = "libprotoc $(PROTOC_VERSION)" ]; then \
		echo "protoc $(PROTOC_VERSION) already present at $(PROTOC_BIN)"; \
		exit 0; \
	fi; \
	os="$$(uname -s)"; arch="$$(uname -m)"; \
	case "$$os-$$arch" in \
		Darwin-arm64) plat=osx-aarch_64; sha=193289af0470c6a1aada357d4fba0bbf8d78bfaac8b5e42ca30af2ef75583de2 ;; \
		Darwin-x86_64) plat=osx-x86_64; sha=537d73604a344ded6fc94e98e07e529d4fe3e4a0b09e59905353950fafc2a1f7 ;; \
		Linux-x86_64) plat=linux-x86_64; sha=6930ebf62bd4ea607b98fff052596c6ee564b9835b4ce172c75a3f53ae9d91b7 ;; \
		Linux-aarch64) plat=linux-aarch_64; sha=01bf9d08808c7f96678b63f4bd8efa559bb4f83d5a7a270d5edaf507f9d5d9cf ;; \
		*) echo "ERROR: no pinned protoc $(PROTOC_VERSION) binary known for $$os-$$arch"; exit 1 ;; \
	esac; \
	set -e; \
	tmp="$$(mktemp -d)"; trap 'rm -rf "$$tmp"' EXIT; \
	url="https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/protoc-$(PROTOC_VERSION)-$$plat.zip"; \
	echo "Fetching $$url"; \
	curl -fsSL -o "$$tmp/protoc.zip" "$$url"; \
	if command -v sha256sum >/dev/null 2>&1; then \
		echo "$$sha  $$tmp/protoc.zip" | sha256sum -c -; \
	elif command -v shasum >/dev/null 2>&1; then \
		echo "$$sha  $$tmp/protoc.zip" | shasum -a 256 -c -; \
	else \
		echo "ERROR: need sha256sum or shasum to verify the download; refusing to install unverified protoc"; \
		exit 1; \
	fi; \
	rm -rf $(PROTOC_TOOLCHAIN_DIR); \
	mkdir -p $(PROTOC_TOOLCHAIN_DIR); \
	unzip -oq "$$tmp/protoc.zip" -d $(PROTOC_TOOLCHAIN_DIR); \
	chmod +x $(PROTOC_BIN); \
	echo "protoc $(PROTOC_VERSION) installed at $(PROTOC_BIN)"

# Validate protoc and Go plugin versions. protoc 35.1 reports as "libprotoc 35.1"
# while generated Go headers render it as "protoc v7.35.1". Prefers the
# pinned binary from `make fetch-protoc` over PATH when present.
check-proto-tools:
	@protoc_bin="$(PROTOC_BIN)"; [ -x "$$protoc_bin" ] || protoc_bin=protoc; \
	protoc_version="$$($$protoc_bin --version 2>/dev/null || true)"; \
	if [ "$$protoc_version" != "libprotoc $(PROTOC_VERSION)" ]; then \
		echo "ERROR: protoc ($$protoc_bin) $$protoc_version, expected libprotoc $(PROTOC_VERSION)"; \
		echo "Run 'make fetch-protoc' to install the pinned binary into bin/."; \
		exit 1; \
	fi; \
	gen_go_version="$$(protoc-gen-go --version 2>/dev/null | awk '{print $$2}')"; \
	case "$$gen_go_version" in \
		$(PROTOC_GEN_GO_VERSION)|$(PROTOC_GEN_GO_VERSION_NO_V)) ;; \
		*) echo "ERROR: protoc-gen-go $$gen_go_version, expected $(PROTOC_GEN_GO_VERSION)"; exit 1 ;; \
	esac; \
	gen_grpc_version="$$(protoc-gen-go-grpc --version 2>/dev/null | awk '{print $$2}')"; \
	case "$$gen_grpc_version" in \
		$(PROTOC_GEN_GO_GRPC_VERSION)|$(PROTOC_GEN_GO_GRPC_VERSION_NO_V)) ;; \
		*) echo "ERROR: protoc-gen-go-grpc $$gen_grpc_version, expected $(PROTOC_GEN_GO_GRPC_VERSION)"; exit 1 ;; \
	esac; \
	echo "Protobuf tools OK: $$protoc_version ($$protoc_bin), protoc-gen-go $$gen_go_version, protoc-gen-go-grpc $$gen_grpc_version"

# Regenerate gRPC stubs from .proto sources. Requires pinned protoc + plugins on PATH.
proto: check-proto-tools
	@protoc_bin="$(PROTOC_BIN)"; [ -x "$$protoc_bin" ] || protoc_bin=protoc; \
	"$$protoc_bin" \
		--go_out=. --go_opt=module=github.com/xbcio/xflow \
		--go-grpc_out=. --go-grpc_opt=module=github.com/xbcio/xflow \
		service/protocol/runnerpb/runner.proto

# Non-destructive generated-code check: render into a temp dir and compare with
# checked-in stubs without touching service/protocol/runnerpb/*.pb.go.
proto-check: check-proto-tools
	@set -e; \
	protoc_bin="$(PROTOC_BIN)"; [ -x "$$protoc_bin" ] || protoc_bin=protoc; \
	tmp="$$(mktemp -d)"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	"$$protoc_bin" \
		--go_out="$$tmp" --go_opt=module=github.com/xbcio/xflow \
		--go-grpc_out="$$tmp" --go-grpc_opt=module=github.com/xbcio/xflow \
		service/protocol/runnerpb/runner.proto; \
	diff -u service/protocol/runnerpb/runner.pb.go "$$tmp/service/protocol/runnerpb/runner.pb.go"; \
	diff -u service/protocol/runnerpb/runner_grpc.pb.go "$$tmp/service/protocol/runnerpb/runner_grpc.pb.go"

# ── Git hooks ──────────────────────────────────────────────────────────────────

install-hooks:
	cp scripts/hooks/commit-msg .git/hooks/commit-msg
	chmod +x .git/hooks/commit-msg
	@echo "git hooks installed"

# ── Clean ──────────────────────────────────────────────────────────────────────

clean:
	rm -rf bin/

# ── Test environment (podman) ────────────────────────────────────────────────
ENV_FILE := $(wildcard test/env/.env)
ENV_FLAG := $(if $(ENV_FILE),--env-file $(ENV_FILE),)
COMPOSE  := podman compose -f test/env/docker-compose.yml $(ENV_FLAG)

env-up:
	@$(COMPOSE) up -d
env-down:
	@$(COMPOSE) down
env-ready:
	@echo "Waiting for Redis, MySQL, and Kafka readiness..."
	@bash test/env/wait-ready.sh
env-reset:
	@$(COMPOSE) down -v
env-logs:
	@$(COMPOSE) logs -f
env-migrate:
	@bash test/env/migrate.sh

# ── Integration / perf tests (gated by build tags) ───────────────────────────
# test-integration skips when Redis/MySQL/Kafka are unavailable (local dev).
# test-integration-required fails the job when deps are missing — use in CI so a
# skipped dependency cannot be mistaken for a passing gate (A0, 2026-07-18 §6.3).
# R7: Redis, MySQL, and Kafka are all required so a missing dependency on any
# integration surface (sqlstore / distributed / queue) fails rather than skips.
test-integration: check-go
	@$(call RUN_INTEGRATION_TEST_SHARDS,optional,)

test-integration-required: check-go
	@$(call RUN_INTEGRATION_TEST_SHARDS,required,-json)

# test-g0-evidence-required is the single P0-G0 A0/A3 real-evidence entry
# (spec §9). It builds ONE fixed test binary, runs the A0/A3 required manifest
# directly from that binary (so os.Args[0] is stable and its digest can be
# recomputed), records raw ledger fragments stamped with real test-time source
# provenance, then runs the independent verifier. The verifier recomputes
# source provenance from the SAME binary path and the SAME git tree and compares
# to the recorder's stamped values; only on PASS does it atomically publish the
# final artifact + digest. A0/A3 do not depend on Kafka, so
# XFLOW_REQUIRE_KAFKA_INTEGRATION is intentionally NOT set (Kafka unavailability
# must not cause a skip). Redis (6380) + MySQL (3306) are required.
#
# JSON capture: the prebuilt test binary does not accept `go test`'s `-json`
# driver flag (only `-test.*` flags). `go tool test2json` runs the binary
# directly and converts its `-test.v` stream into the GoTestEvent JSON the
# verifier parses; test2json's exit code mirrors the binary's, so a non-zero
# suite exit fails the target before the verifier runs.
G0_TEST_BIN := test/integration/testdata/xflow-g0.test
G0_RAW_DIR  := test/integration/testdata/evidence
# G0_JSON is the `go test -json` stream. It MUST live OUTSIDE G0_RAW_DIR so
# MergeRawEnvelopes (which scans G0_RAW_DIR for *.json fragments) does not try
# to parse the go-test stream as an evidence fragment.
G0_JSON     := test/integration/testdata/g0-evidence.json
EVIDENCE_CANDIDATE_SHA ?=
# Release-harness inputs for the schema-v3 `release` block. Everything else in
# that block (tag, toolchain pins, GOOS/GOARCH, Go version) is recomputed by the
# verifier from git, the pinned toolchain files and the runtime, so it cannot be
# set here. These four can: only the harness knows the images the gate ran
# against, when it started, and who vouches for the result.
#
# EVIDENCE_CONTAINER_IMAGES is empty by default and derived from
# test/env/docker-compose.yml by scripts/evidence-images.sh, which also
# best-effort resolves registry digests from a local docker/podman daemon and
# marks them resolved=false when it cannot. Set it explicitly to record digests
# observed elsewhere: component=reference[@sha256:<digest>] joined by ';'.
EVIDENCE_CONTAINER_IMAGES ?=
# The default is a real, named gap, not a placeholder: a G0 artifact is
# scheduling-reliability evidence for a candidate and does not establish G2.
# Override with EVIDENCE_UNVERIFIED_SCOPE="..." to declare more (or, on a
# candidate that has closed these, to replace them).
EVIDENCE_UNVERIFIED_SCOPE ?= G2 HA / multi-namespace acceptance is not established by this artifact; real CI artifact checkout and external release signoff remain outstanding
EVIDENCE_GATE_NAME ?= g0
EVIDENCE_GATE_COMMAND ?= make test-g0-evidence-required
# Who vouches for this evidence. Both empty records an UNSIGNED artifact: the
# gate still publishes (the evidence is mechanically valid), but the release
# record derived from it refuses to exist without a signature — see
# `make release-summary`.
REVIEWER ?=
RE_RUNNER ?=
export G0_TEST_BIN G0_RAW_DIR G0_JSON EVIDENCE_CANDIDATE_SHA \
       EVIDENCE_CONTAINER_IMAGES EVIDENCE_UNVERIFIED_SCOPE EVIDENCE_GATE_NAME EVIDENCE_GATE_COMMAND \
       REVIEWER RE_RUNNER

define G0_EVIDENCE_VALIDATE_PY
import datetime
import hashlib
import json
import pathlib
import re
import sys
import uuid


SCHEMA_VERSION = 3
# v2 artifacts predate the `release` block. They stay readable so a historical
# generation is not retroactively invalidated, but every artifact this target
# publishes is v3 and must carry the block. The acceptance set is therefore a
# version-dispatched contract, never a weakened one: a v2 artifact is checked by
# exactly the checks it was always checked by, and a v3 artifact by strictly
# more.
LEGACY_SCHEMA_VERSIONS = (2,)
REQUIRED_GO_VERSION = "go$(GO_VERSION)"
TAG_KINDS = ("none", "lightweight", "annotated")
SHA256_DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
EXACT_VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+")
PLATFORM = re.compile(r"[a-z0-9_]+")


def fail(message):
    print("ERROR: G0 artifact validation failed: " + message, file=sys.stderr)
    raise SystemExit(1)


def exact_keys(value, expected, field):
    if not isinstance(value, dict):
        fail(field + " must be an object")
    actual = set(value)
    expected = set(expected)
    if actual != expected:
        fail(field + " fields mismatch: missing=" + repr(sorted(expected - actual)) + " extra=" + repr(sorted(actual - expected)))
    return value


def nonempty(value, field):
    if not isinstance(value, str) or not value.strip():
        fail(field + " must be a non-empty string")
    return value


def timestamp(value, field):
    if not isinstance(value, str) or not value.endswith("Z"):
        fail(field + " must be UTC RFC3339 with a trailing Z")
    text = value[:-1]
    if "." in text:
        text = text.split(".", 1)[0]
    try:
        parsed = datetime.datetime.strptime(text, "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        fail(field + " must be RFC3339")
    # The Go zero time (0001-01-01T00:00:00Z) is what an unset field marshals
    # to; accepting it would let a missing harness timestamp read as a real one.
    if parsed.year < 2000:
        fail(field + " is not a real timestamp")
    return parsed


def validate_release(release, schema_version):
    if not isinstance(release, dict):
        fail("release must be an object at schema_version " + str(schema_version))
    exact_keys(release, {
        "gate", "tag", "tag_kind", "go_version", "node_version", "pnpm_version",
        "os", "arch", "container_images", "attestation", "unverified_scope",
    }, "release")

    gate = exact_keys(release.get("gate"), {
        "name", "command", "started_at", "finished_at", "exit_code", "duration_seconds",
    }, "release.gate")
    nonempty(gate.get("name"), "release.gate.name")
    nonempty(gate.get("command"), "release.gate.command")
    started_at = timestamp(gate.get("started_at"), "release.gate.started_at")
    finished_at = timestamp(gate.get("finished_at"), "release.gate.finished_at")
    if finished_at <= started_at:
        fail("release.gate.finished_at must be after release.gate.started_at")
    exit_code = gate.get("exit_code")
    if type(exit_code) is not int or exit_code != 0:
        fail("release.gate.exit_code must be integer zero")
    if exit_code != document["suite"]["exit_code"]:
        fail("release.gate.exit_code must equal suite.exit_code")
    duration = gate.get("duration_seconds")
    if type(duration) not in (int, float) or type(duration) is bool or duration <= 0:
        fail("release.gate.duration_seconds must be a positive number")

    tag_kind = release.get("tag_kind")
    if tag_kind not in TAG_KINDS:
        fail("release.tag_kind must be one of " + repr(list(TAG_KINDS)))
    tag = release.get("tag")
    if not isinstance(tag, str):
        fail("release.tag must be a string")
    if tag_kind == "none":
        if tag != "":
            fail("release.tag must be empty when release.tag_kind is none")
    else:
        if tag == "":
            fail("release.tag must be non-empty when release.tag_kind is " + tag_kind)
        if re.fullmatch(r"[^\s-][^\s]*", tag) is None:
            fail("release.tag must be a plausible git tag name")

    if release.get("go_version") != REQUIRED_GO_VERSION:
        fail("release.go_version must equal " + REQUIRED_GO_VERSION)
    for field in ("node_version", "pnpm_version"):
        value = release.get(field)
        if not isinstance(value, str) or EXACT_VERSION.fullmatch(value) is None:
            fail("release." + field + " must be an exact x.y.z version")
    for field in ("os", "arch"):
        value = release.get(field)
        if not isinstance(value, str) or PLATFORM.fullmatch(value) is None:
            fail("release." + field + " must be a platform identifier")

    images = release.get("container_images")
    if not isinstance(images, list) or not images:
        fail("release.container_images must be a non-empty array")
    components = set()
    for index, image in enumerate(images):
        field = "release.container_images[" + str(index) + "]"
        exact_keys(image, {"component", "reference", "digest", "resolved"}, field)
        component = nonempty(image.get("component"), field + ".component")
        if component in components:
            fail(field + ".component " + component + " is declared more than once")
        components.add(component)
        nonempty(image.get("reference"), field + ".reference")
        resolved = image.get("resolved")
        if not isinstance(resolved, bool):
            fail(field + ".resolved must be a boolean")
        digest = image.get("digest")
        if not isinstance(digest, str):
            fail(field + ".digest must be a string")
        if resolved and SHA256_DIGEST.fullmatch(digest) is None:
            fail(field + ".digest must be sha256:<64 lowercase hex> when resolved is true")
        if not resolved and digest != "":
            fail(field + ".digest must be empty when resolved is false; an unresolved image is not a pinned one")

    attestation = exact_keys(release.get("attestation"), {"reviewer", "re_runner", "signed_off"}, "release.attestation")
    reviewer = attestation.get("reviewer")
    re_runner = attestation.get("re_runner")
    if not isinstance(reviewer, str) or not isinstance(re_runner, str):
        fail("release.attestation.reviewer and re_runner must be strings")
    if not isinstance(attestation.get("signed_off"), bool):
        fail("release.attestation.signed_off must be a boolean")
    if attestation["signed_off"] != (reviewer != "" and re_runner != ""):
        fail("release.attestation.signed_off must be true exactly when reviewer and re_runner are both set")

    scope = release.get("unverified_scope")
    if not isinstance(scope, list) or not scope:
        fail("release.unverified_scope must be a non-empty array: an artifact that declares nothing uncovered claims to cover everything")
    seen = set()
    for index, entry in enumerate(scope):
        if not isinstance(entry, str) or not entry.strip():
            fail("release.unverified_scope[" + str(index) + "] must be a non-empty string")
        if entry in seen:
            fail("release.unverified_scope declares " + repr(entry) + " more than once")
        seen.add(entry)


artifact_path = pathlib.Path(sys.argv[1])
digest_path = pathlib.Path(sys.argv[2])
candidate_sha = sys.argv[3]
try:
    artifact_bytes = artifact_path.read_bytes()
    document = json.loads(artifact_bytes)
except Exception as exc:
    fail("cannot parse final JSON: " + str(exc))
if not isinstance(document, dict):
    fail("top-level JSON must be an object")
if type(document.get("schema_version")) is not int or document["schema_version"] not in (SCHEMA_VERSION,) + LEGACY_SCHEMA_VERSIONS:
    fail("schema_version must be integer 2 or 3")
run_id = document.get("run_id")
try:
    parsed_run_id = uuid.UUID(run_id)
except (AttributeError, TypeError, ValueError):
    fail("run_id must be a canonical RFC 4122 UUIDv4")
if parsed_run_id.version != 4 or parsed_run_id.variant != uuid.RFC_4122 or str(parsed_run_id) != run_id:
    fail("run_id must be a canonical RFC 4122 UUIDv4")
verification = document.get("verification")
if not isinstance(verification, dict):
    fail("verification must be an object")
for field in ("passed", "source_recomputed", "suite_recomputed"):
    if verification.get(field) is not True:
        fail("verification." + field + " must be true")
if verification.get("errors", []) != []:
    fail("verification.errors must be empty")
source = document.get("source")
if not isinstance(source, dict):
    fail("source must be an object")
if source.get("commit_sha") != candidate_sha:
    fail("source.commit_sha does not match candidate SHA")
if source.get("relevant_tree_clean") is not True:
    fail("source.relevant_tree_clean must be true")
suite = document.get("suite")
if not isinstance(suite, dict):
    fail("suite must be an object")
for field in ("exit_code", "skip_count", "dropped_runtime_events"):
    value = suite.get(field)
    if type(value) is not int or value != 0:
        fail("suite." + field + " must be integer zero")
for field in ("required_rows", "observed_rows"):
    value = suite.get(field)
    if type(value) is not int or value != 20:
        fail("suite." + field + " must be integer 20")
derived = document.get("derived_observations")
if not isinstance(derived, list) or len(derived) != 20:
    fail("derived_observations must contain exactly 20 rows")
expected_a0 = {
    "CommitThenFlushBeforeDelivery",
    "ReportAckLoss",
    "ReportRequestLoss",
    "QueueHandoff",
    "OSKillSIGKILL",
}
expected_a3_fixtures = {
    "transient_then_success",
    "transient_retry_exhausted",
    "permanent_no_retry",
    "business_error_no_retry",
    "error_port_retry_exhausted",
}
expected_a3_topologies = {"local", "server-runner", "cluster-durable"}
expected_a3 = {(fixture, topology) for fixture in expected_a3_fixtures for topology in expected_a3_topologies}
observed_a0 = set()
observed_a3 = set()
for index, row in enumerate(derived):
    if not isinstance(row, dict):
        fail("derived_observations[" + str(index) + "] must be an object")
    kind = row.get("kind")
    if kind == "a0_scenario":
        scenario = row.get("scenario")
        if not isinstance(scenario, str) or not scenario:
            fail("derived_observations[" + str(index) + "].scenario must be non-empty")
        if row.get("fixture") not in (None, "") or row.get("topology") not in (None, ""):
            fail("a0_scenario rows must not declare fixture or topology")
        if scenario in observed_a0:
            fail("duplicate a0_scenario row " + scenario)
        observed_a0.add(scenario)
    elif kind == "a3_matrix_row":
        fixture = row.get("fixture")
        topology = row.get("topology")
        if not isinstance(fixture, str) or not fixture or not isinstance(topology, str) or not topology:
            fail("derived_observations[" + str(index) + "] must declare fixture and topology")
        if row.get("scenario") not in (None, ""):
            fail("a3_matrix_row rows must not declare scenario")
        key = (fixture, topology)
        if key in observed_a3:
            fail("duplicate a3_matrix_row (" + fixture + ", " + topology + ")")
        observed_a3.add(key)
    else:
        fail("derived_observations[" + str(index) + "].kind is not a required evidence kind")
if observed_a0 != expected_a0:
    fail("a0_scenario set mismatch: missing=" + repr(sorted(expected_a0 - observed_a0)) + " extra=" + repr(sorted(observed_a0 - expected_a0)))
if observed_a3 != expected_a3:
    fail("a3_matrix_row set mismatch: missing=" + repr(sorted(expected_a3 - observed_a3)) + " extra=" + repr(sorted(observed_a3 - expected_a3)))
environment = document.get("environment")
if not isinstance(environment, dict):
    fail("environment must be an object")
for field in ("redis_version", "mysql_version"):
    value = environment.get(field)
    if not isinstance(value, str) or not value.strip():
        fail("environment." + field + " must be non-empty")
# release (schema v3): required at v3, and validated whenever present so a v2
# artifact that carries a partial block cannot smuggle one past the gate.
# The Go verifier recomputes this block and enforces the identical contract
# (test/integration/internal/evidence/release.go); validator_conformance_test.go
# runs both against the same fixtures so the two cannot drift apart.
release = document.get("release")
if document["schema_version"] >= SCHEMA_VERSION or isinstance(release, dict):
    validate_release(release, document["schema_version"])
expected_digest = hashlib.sha256(artifact_bytes).hexdigest() + "\n"
try:
    actual_digest = digest_path.read_text(encoding="ascii")
except Exception as exc:
    fail("cannot read SHA-256 sidecar: " + str(exc))
if actual_digest != expected_digest:
    fail("SHA-256 sidecar does not exactly match independently recomputed JSON digest")
endef
export G0_EVIDENCE_VALIDATE_PY

# print-g0-evidence-validator prints the G0 artifact validator with this
# Makefile's variables already expanded. It exists so the schema-conformance
# test in test/integration/internal/evidence runs the SAME program the gate
# runs, rather than a copy that drifts from it — the failure this prevents is a
# validator that accepts a field the Go verifier rejects (or the reverse).
print-g0-evidence-validator:
	@printf '%s\n' "$$G0_EVIDENCE_VALIDATE_PY"

test-g0-evidence-required: check-go
	@set -eu; \
	set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	export XFLOW_TEST_REDIS_ADDR; \
	test_bin="$${G0_TEST_BIN:-}"; \
	raw_dir="$${G0_RAW_DIR:-}"; \
	json_path="$${G0_JSON:-}"; \
	expected_candidate_sha="$${EVIDENCE_CANDIDATE_SHA:-}"; \
	if [ -z "$$test_bin" ]; then echo "ERROR: G0_TEST_BIN must not be empty" >&2; exit 1; fi; \
	if [ -z "$$json_path" ]; then echo "ERROR: G0_JSON must not be empty" >&2; exit 1; fi; \
	if [ -z "$$raw_dir" ]; then echo "ERROR: G0_RAW_DIR must not be empty" >&2; exit 1; fi; \
	raw_dir_guard="$$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$$raw_dir")"; \
	if [ "$$raw_dir_guard" = "/" ]; then echo "ERROR: G0_RAW_DIR must not resolve to /" >&2; exit 1; fi; \
	candidate_sha="$$($(GIT) rev-parse --verify HEAD)" || { echo "ERROR: cannot resolve G0 candidate HEAD" >&2; exit 1; }; \
	if [ -z "$$candidate_sha" ]; then echo "ERROR: empty G0 candidate SHA" >&2; exit 1; fi; \
	if [ -n "$$expected_candidate_sha" ] && [ "$$candidate_sha" != "$$expected_candidate_sha" ]; then \
		echo "ERROR: G0 HEAD $$candidate_sha does not match EVIDENCE_CANDIDATE_SHA $$expected_candidate_sha" >&2; \
		exit 1; \
	fi; \
	pre_status="$$($(GIT) status --porcelain=v1 --untracked-files=all)" || { echo "ERROR: cannot inspect worktree before G0 evidence" >&2; exit 1; }; \
	if [ -n "$$pre_status" ]; then \
		echo "ERROR: worktree is dirty before G0 evidence (candidate $$candidate_sha)" >&2; \
		printf '%s\n' "$$pre_status" >&2; \
		exit 1; \
	fi; \
	echo "==> G0 candidate SHA: $$candidate_sha (full worktree clean)"; \
	set -a; if [ -f test/env/.env ]; then . ./test/env/.env; fi; set +a; \
	: "Resolve the release-harness inputs BEFORE the 15-minute run so a broken"; \
	: "harness surfaces now instead of as a verifier failure afterwards"; \
	gate_started_at="$$(date -u +%Y-%m-%dT%H:%M:%SZ)" || { echo "ERROR: cannot read the gate start time" >&2; exit 1; }; \
	python3 -c 'import datetime,sys; datetime.datetime.strptime(sys.argv[1], "%Y-%m-%dT%H:%M:%SZ")' "$$gate_started_at" \
		|| { echo "ERROR: gate start time $$gate_started_at is not UTC RFC3339" >&2; exit 1; }; \
	if [ -z "$$EVIDENCE_CONTAINER_IMAGES" ]; then \
		EVIDENCE_CONTAINER_IMAGES="$$(./scripts/evidence-images.sh)" \
			|| { echo "ERROR: cannot derive the container image list from test/env/docker-compose.yml" >&2; exit 1; }; \
	fi; \
	if [ -z "$$EVIDENCE_CONTAINER_IMAGES" ]; then \
		echo "ERROR: EVIDENCE_CONTAINER_IMAGES is empty; the G0 artifact must record the images the gate ran against" >&2; \
		exit 1; \
	fi; \
	if [ -z "$$EVIDENCE_UNVERIFIED_SCOPE" ]; then \
		echo "ERROR: EVIDENCE_UNVERIFIED_SCOPE is empty; an artifact that declares nothing uncovered claims to cover everything" >&2; \
		exit 1; \
	fi; \
	echo "==> G0 gate identity: $$EVIDENCE_GATE_NAME ($$EVIDENCE_GATE_COMMAND) started $$gate_started_at"; \
	echo "==> G0 container images: $$EVIDENCE_CONTAINER_IMAGES"; \
	tmpdir="$$(mktemp -d "$${TMPDIR:-/tmp}/xflow-g0-evidence.XXXXXX")"; \
	run_test_bin="$$tmpdir/xflow-g0.test"; \
	run_raw_dir="$$tmpdir/raw"; \
	run_json="$$tmpdir/g0-events.json"; \
	verify_out="$$tmpdir/verified"; \
	binary_stage=""; json_stage=""; artifact_stage=""; digest_stage=""; \
	cleanup() { \
		rm -rf -- "$$tmpdir"; \
		for stage in "$$binary_stage" "$$json_stage" "$$artifact_stage" "$$digest_stage"; do \
			if [ -n "$$stage" ]; then rm -f -- "$$stage"; fi; \
		done; \
	}; \
	trap cleanup EXIT; \
	trap 'exit 129' HUP INT TERM; \
	mkdir -p -- "$$run_raw_dir" "$$verify_out"; \
	echo "==> building fixed test binary"; \
	$(GO) test -c -tags=integration -race -o "$$run_test_bin" ./test/integration/; \
	echo "==> running A0/A3 required manifest"; \
	rc=0; \
	XFLOW_REQUIRE_REDIS_INTEGRATION=1 \
	XFLOW_REQUIRE_MYSQL_INTEGRATION=1 \
	XFLOW_G0_EVIDENCE_RUN_ID=$$(python3 -c "import uuid; print(uuid.uuid4())" 2>/dev/null || uuidgen | tr 'A-F' 'a-f') \
	XFLOW_G0_EVIDENCE_RAW_DIR="$$run_raw_dir" \
	XFLOW_G0_TEST_BIN="$$run_test_bin" \
	$(GO) tool test2json -p github.com/xbcio/xflow/test/integration "$$run_test_bin" \
		-test.run '^TestA0FaultMatrix$$|^TestA0OSKillSIGKILLRecovery$$|^TestActionErrorParityMatrix$$|^TestHTTPActionErrorParity$$|^TestGRPCActionErrorParity$$|^TestScriptFunctionActionParity$$|^TestOnErrorActionParity$$|^TestDatabaseActionErrorParity$$' \
		-test.timeout=900s -test.v > "$$run_json" || rc=$$?; \
	if [ $$rc -ne 0 ]; then echo "test suite failed (exit $$rc)"; cat "$$run_json"; exit 1; fi; \
	echo "==> running independent verifier"; \
	$(GO) run ./test/integration/cmd/evidence-verify \
		-in "$$run_json" -raw "$$run_raw_dir" -binary "$$run_test_bin" -out "$$verify_out" \
		-gate-name "$$EVIDENCE_GATE_NAME" \
		-gate-command "$$EVIDENCE_GATE_COMMAND" \
		-gate-started-at "$$gate_started_at" \
		-container-images "$$EVIDENCE_CONTAINER_IMAGES" \
		-reviewer "$${REVIEWER:-}" \
		-re-runner "$${RE_RUNNER:-}" \
		-unverified-scope "$$EVIDENCE_UNVERIFIED_SCOPE"; \
	artifact_list="$$(find "$$verify_out" -maxdepth 1 -type f -name 'evidence-*.json' ! -name '*.diagnostic.json' -print)"; \
	artifact_count="$$(printf '%s\n' "$$artifact_list" | awk 'NF { count++ } END { print count + 0 }')"; \
	if [ "$$artifact_count" -ne 1 ]; then \
		echo "ERROR: verifier produced $$artifact_count final G0 artifacts, expected exactly 1" >&2; \
		exit 1; \
	fi; \
	artifact="$$artifact_list"; \
	digest="$${artifact%.json}.sha256"; \
	if [ ! -s "$$digest" ]; then echo "ERROR: G0 verifier digest missing or empty: $$digest" >&2; exit 1; fi; \
	python3 -c "$$G0_EVIDENCE_VALIDATE_PY" "$$artifact" "$$digest" "$$candidate_sha"; \
	post_sha="$$($(GIT) rev-parse --verify HEAD)" || { echo "ERROR: cannot resolve HEAD after G0 evidence" >&2; exit 1; }; \
	if [ "$$post_sha" != "$$candidate_sha" ]; then \
		echo "ERROR: HEAD changed during G0 evidence (candidate=$$candidate_sha current=$$post_sha)" >&2; \
		exit 1; \
	fi; \
	post_status="$$($(GIT) status --porcelain=v1 --untracked-files=all)" || { echo "ERROR: cannot inspect worktree after G0 evidence" >&2; exit 1; }; \
	if [ -n "$$post_status" ]; then \
		echo "ERROR: worktree became dirty during G0 evidence (candidate $$candidate_sha)" >&2; \
		printf '%s\n' "$$post_status" >&2; \
		exit 1; \
	fi; \
	mkdir -p -- "$$raw_dir"; \
	artifact_name="$$(python3 -c 'import os,sys; print(os.path.basename(sys.argv[1]))' "$$artifact")"; \
	digest_name="$$(python3 -c 'import os,sys; print(os.path.basename(sys.argv[1]))' "$$digest")"; \
	artifact_dest="$$raw_dir/$$artifact_name"; \
	digest_dest="$$raw_dir/$$digest_name"; \
	binary_dir="$$(dirname "$$test_bin")"; json_dir="$$(dirname "$$json_path")"; \
	mkdir -p -- "$$binary_dir" "$$json_dir"; \
	binary_stage="$$(mktemp "$$binary_dir/.xflow-g0-bin.XXXXXX")"; \
	json_stage="$$(mktemp "$$json_dir/.xflow-g0-events.XXXXXX")"; \
	artifact_stage="$$(mktemp "$$raw_dir/.xflow-g0-artifact.XXXXXX")"; \
	digest_stage="$$(mktemp "$$raw_dir/.xflow-g0-digest.XXXXXX")"; \
	cp "$$run_test_bin" "$$binary_stage"; chmod 0755 "$$binary_stage"; \
	cp "$$run_json" "$$json_stage"; chmod 0644 "$$json_stage"; \
	cp "$$artifact" "$$artifact_stage"; chmod 0644 "$$artifact_stage"; \
	cp "$$digest" "$$digest_stage"; chmod 0644 "$$digest_stage"; \
	: "Publish the validated JSON last as the commit marker for this G0 set"; \
	rm -f -- "$$artifact_dest"; \
	mv -f -- "$$binary_stage" "$$test_bin"; binary_stage=""; \
	mv -f -- "$$json_stage" "$$json_path"; json_stage=""; \
	mv -f -- "$$digest_stage" "$$digest_dest"; digest_stage=""; \
	mv -f -- "$$artifact_stage" "$$artifact_dest"; artifact_stage=""; \
	echo "artifact: $$artifact_dest"; \
	echo "digest:   $$digest_dest"; \
	echo "==> G0 evidence artifact published"

# test-g1-evidence-required is the single focused P0-G1 evidence entry. It
# requires real Redis + MySQL and a stable, completely clean candidate worktree.
# The producer report and go-test event stream are first validated independently.
# Each successful run is then published as immutable, UUID-named generation
# files using create-only same-filesystem links. G1_MANIFEST is atomically
# replaced last and is the sole authoritative commit marker; G1_REPORT and
# G1_EVENTS are non-authoritative compatibility aliases. An interrupted
# publication therefore leaves the previous manifest and every generation it
# references intact.
# The target intentionally does not manage containers, migrations, or Kafka.
G1_REPORT ?= test/integration/testdata/g1_e2e_report.json
G1_EVENTS ?= test/integration/testdata/g1_e2e_events.json
G1_MANIFEST ?= test/integration/testdata/g1_e2e_manifest.json
export G1_REPORT G1_EVENTS G1_MANIFEST

define G1_EVIDENCE_VALIDATE_PY
import datetime
import json
import pathlib
import re
import sys
import uuid


SCHEMA_VERSION = 1
# 这里是严格相等，而 Go 侧 g1ValidateArtifactForMode 是 goVersionAtLeast（>=）——
# 两者不矛盾，因为前置条件不同：本校验只在 make test-g0-evidence-required 里跑，
# 而那个 target 依赖 check-go，check-go 已经把 GOVERSION/GOTOOLCHAIN/go.mod 三处
# 全部钉死等于 go$(GO_VERSION)，所以此处取不到别的值，严格相等是纵深防御。
# Go 侧要放宽，是因为 go test 直跑没有这道钉子。
# 值必须由 Makefile 顶部的 GO_VERSION 变量派生（本行不写 make 变量语法：define 块的
# 注释同样会被 make 展开，写了就会在生成的 Python 里变成一个失去指代的裸版本号）。
# 写死字面量的话，改 GO_VERSION 时 check-go 会跟着走而这里不会，于是 check-go 先打印
# "Go toolchain OK"，再由本校验以看不懂的理由失败。
REQUIRED_GO_VERSION = "go$(GO_VERSION)"
REQUIRED_METRICS = {
    "xflow_lease_acquire_duration_seconds",
    "xflow_audit_reconcile_scan_total",
    "xflow_audit_reconcile_settled_total",
}
REQUIRED_SPANS = {
    "xflow.workflow.execute",
    "xflow.task.dispatch",
    "xflow.task.execute",
    "xflow.task.report",
    "xflow.task.commit",
}
EXPECTED_AUTHZ_ROWS = [
    {"scenario": "workflow_submit_allow", "operation": "workflow.create", "route": "POST /v1/workflows/execute", "token": "full-A", "scope": "workflow", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "workflow_submit_no_execution_scope_allow", "operation": "workflow.create", "route": "POST /v1/workflows/execute", "token": "noexec-A", "scope": "workflow", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "workflow_entry_invoke_allow", "operation": "workflow.create", "route": "POST /v1/workflows/execute", "token": "full-A", "scope": "workflow", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "execution_inspect_allow", "operation": "execution.read", "route": "GET /v1/executions/{id}", "token": "full-A", "scope": "execution", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "execution_inspect_scope_deny", "operation": "execution.read", "route": "GET /v1/executions/{id}", "token": "noexec-A", "scope": "", "expected": 403, "got": 403, "decision": "deny"},
    {"scenario": "execution_inspect_cross_namespace_idor", "operation": "execution.read", "route": "GET /v1/executions/{id}", "token": "full-B (cross-namespace)", "scope": "execution", "expected": 404, "got": 404, "decision": "deny"},
    {"scenario": "execution_signal_allow", "operation": "execution.signal", "route": "POST /v1/executions/{id}/signals", "token": "full-A", "scope": "execution", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "execution_signal_scope_deny", "operation": "execution.signal", "route": "POST /v1/executions/{id}/signals", "token": "noexec-A", "scope": "", "expected": 403, "got": 403, "decision": "deny"},
    {"scenario": "execution_revoke_allow", "operation": "execution.revoke", "route": "DELETE /v1/executions/{id}/signals/{name}", "token": "full-A", "scope": "execution", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "execution_revoke_scope_deny", "operation": "execution.revoke", "route": "DELETE /v1/executions/{id}/signals/{name}", "token": "noexec-A", "scope": "", "expected": 403, "got": 403, "decision": "deny"},
    {"scenario": "execution_cancel_allow", "operation": "execution.cancel", "route": "POST /v1/executions/{id}/cancel", "token": "full-A", "scope": "execution", "expected": 200, "got": 200, "decision": "allow"},
    {"scenario": "execution_cancel_scope_deny", "operation": "execution.cancel", "route": "POST /v1/executions/{id}/cancel", "token": "noexec-A", "scope": "", "expected": 403, "got": 403, "decision": "deny"},
]


def fail(message):
    print("ERROR: G1 report validation failed: " + message, file=sys.stderr)
    raise SystemExit(1)


def exact_keys(value, expected, field):
    if not isinstance(value, dict):
        fail(field + " must be an object")
    actual = set(value)
    expected = set(expected)
    if actual != expected:
        fail(field + " fields mismatch: missing=" + repr(sorted(expected - actual)) + " extra=" + repr(sorted(actual - expected)))
    return value


def nonempty(value, field):
    if not isinstance(value, str) or not value.strip():
        fail(field + " must be a non-empty string")
    return value


def integer(document, field, minimum=None, maximum=None, prefix=""):
    value = document.get(field)
    name = prefix + field
    if type(value) is not int:
        fail(name + " must be an integer")
    if minimum is not None and value < minimum:
        fail(name + " must be >= " + str(minimum))
    if maximum is not None and value > maximum:
        fail(name + " must be <= " + str(maximum))
    return value


def valid_sha(value, field):
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{40}", value) is None:
        fail(field + " must be a full lowercase 40-hex commit SHA")
    return value


def valid_run_id(value, field):
    try:
        parsed = uuid.UUID(value)
    except (AttributeError, TypeError, ValueError):
        fail(field + " must be a canonical UUIDv4")
    if parsed.version != 4 or str(parsed) != value:
        fail(field + " must be a canonical UUIDv4")
    return value


def exact_string_set(value, expected, field):
    if not isinstance(value, list) or any(not isinstance(item, str) or not item for item in value):
        fail(field + " must be an array of non-empty strings")
    if len(value) != len(expected) or set(value) != set(expected):
        fail(field + " must contain exactly " + repr(sorted(expected)) + " without duplicates")


report_path = pathlib.Path(sys.argv[1])
candidate_sha = valid_sha(sys.argv[2], "candidate SHA")
run_id = valid_run_id(sys.argv[3], "expected run ID")
try:
    document = json.loads(report_path.read_bytes())
except Exception as exc:
    fail("cannot parse structured report: " + str(exc))
exact_keys(document, {
    "schema_version", "run_id", "generated_at", "go_version", "os",
    "commit_sha", "full_worktree_clean", "redis_addr", "mysql_dsn_host",
    "runtime", "authz_matrix", "trace_graph", "approval_dag",
    "audit_reconcile", "dead_letter", "metrics_scrape", "idempotency_report",
}, "top-level report")
if document.get("schema_version") != SCHEMA_VERSION:
    fail("schema_version must equal " + str(SCHEMA_VERSION))
if document.get("run_id") != run_id:
    fail("run_id does not match the Make-issued run ID")
valid_run_id(document.get("run_id"), "run_id")
if document.get("commit_sha") != candidate_sha:
    fail("commit_sha does not match candidate SHA")
valid_sha(document.get("commit_sha"), "commit_sha")
if document.get("full_worktree_clean") is not True:
    fail("full_worktree_clean must be true")
generated_at = document.get("generated_at")
try:
    datetime.datetime.strptime(generated_at, "%Y-%m-%dT%H:%M:%SZ")
except (TypeError, ValueError):
    fail("generated_at must be UTC RFC3339 with a trailing Z")
if document.get("go_version") != REQUIRED_GO_VERSION:
    fail("go_version must equal " + REQUIRED_GO_VERSION)
os_name = nonempty(document.get("os"), "os")
if "/" not in os_name or os_name.startswith("/") or os_name.endswith("/"):
    fail("os must identify GOOS/GOARCH")

runtime = exact_keys(document.get("runtime"), {
    "redis_endpoint", "redis_version", "mysql_network", "mysql_endpoint",
    "mysql_database", "mysql_server_version",
}, "runtime")
for field in runtime:
    nonempty(runtime.get(field), "runtime." + field)
if document.get("redis_addr") != runtime.get("redis_endpoint"):
    fail("redis_addr must exactly match runtime.redis_endpoint")
if document.get("mysql_dsn_host") != runtime.get("mysql_endpoint"):
    fail("mysql_dsn_host must exactly match runtime.mysql_endpoint")

rows = document.get("authz_matrix")
if not isinstance(rows, list) or len(rows) != len(EXPECTED_AUTHZ_ROWS):
    fail("authz_matrix must contain exactly 12 required rows")
expected_by_scenario = {row["scenario"]: row for row in EXPECTED_AUTHZ_ROWS}
observed_by_scenario = {}
for index, row in enumerate(rows):
    exact_keys(row, EXPECTED_AUTHZ_ROWS[0].keys(), "authz_matrix[" + str(index) + "]")
    if type(row.get("expected")) is not int or type(row.get("got")) is not int:
        fail("authz_matrix[" + str(index) + "] expected/got must be integers")
    scenario = nonempty(row.get("scenario"), "authz_matrix[" + str(index) + "].scenario")
    if scenario in observed_by_scenario:
        fail("authz_matrix has duplicate scenario " + scenario)
    observed_by_scenario[scenario] = row
if set(observed_by_scenario) != set(expected_by_scenario):
    fail("authz_matrix scenario set does not exactly match the 12-row contract")
for scenario, expected in expected_by_scenario.items():
    if observed_by_scenario[scenario] != expected:
        fail("authz_matrix scenario " + scenario + " metadata does not match the required contract")

trace = exact_keys(document.get("trace_graph"), {
    "spans_present", "one_trace_id", "dispatch_parented_to_submit",
    "commit_parented_to_report", "namespace_a_one_trace_id",
    "namespace_a_dispatch_parented_to_submit",
    "namespace_a_commit_parented_to_report", "cross_namespace_carrier_isolated",
}, "trace_graph")
exact_string_set(trace.get("spans_present"), REQUIRED_SPANS, "trace_graph.spans_present")
for field in set(trace) - {"spans_present"}:
    if trace.get(field) is not True:
        fail("trace_graph." + field + " must be true")

approval = exact_keys(document.get("approval_dag"), {
    "multi_signal_quorum", "timer_fired", "cancel", "cyclic_reset", "repeat_signal_409",
}, "approval_dag")
for field, value in approval.items():
    if value != "pass":
        fail("approval_dag." + field + " must equal pass")

audit = exact_keys(document.get("audit_reconcile"), {
    "admission_rows", "outcome_rows", "reconciled_by_worker",
    "idempotent_outcome_appends", "sweeps_to_settle", "fault_matrix_pass",
}, "audit_reconcile")
admission_rows = integer(audit, "admission_rows", 1, prefix="audit_reconcile.")
outcome_rows = integer(audit, "outcome_rows", 1, prefix="audit_reconcile.")
reconciled_rows = integer(audit, "reconciled_by_worker", 1, prefix="audit_reconcile.")
integer(audit, "sweeps_to_settle", 1, 256, prefix="audit_reconcile.")
if outcome_rows != admission_rows or reconciled_rows != admission_rows:
    fail("audit_reconcile row counts must be equal and non-zero")
if audit.get("idempotent_outcome_appends") is not True or audit.get("fault_matrix_pass") is not True:
    fail("audit_reconcile idempotency and fault matrix must pass")

dead_letter = exact_keys(document.get("dead_letter"), {
    "seeded", "replay_outcome", "receipt_audit_id_set", "durable_projection_rows",
}, "dead_letter")
if dead_letter.get("seeded") is not True or dead_letter.get("replay_outcome") != "replayed" or dead_letter.get("receipt_audit_id_set") is not True:
    fail("dead_letter seed, replay, and receipt checks must pass")
if integer(dead_letter, "durable_projection_rows", prefix="dead_letter.") != 1:
    fail("dead_letter.durable_projection_rows must equal 1")

metrics = exact_keys(document.get("metrics_scrape"), {
    "scraped", "counters_observed", "required_families", "observed_families", "missing_families",
}, "metrics_scrape")
if metrics.get("scraped") is not True:
    fail("metrics_scrape.scraped must be true")
for field in ("counters_observed", "required_families", "observed_families"):
    exact_string_set(metrics.get(field), REQUIRED_METRICS, "metrics_scrape." + field)
if metrics.get("missing_families") != []:
    fail("metrics_scrape.missing_families must be an empty array")

idempotency = exact_keys(document.get("idempotency_report"), {
    "repeat_signal_outcome", "duplicate_report_outcome",
    "handler_side_effects_assertion", "independent_executions_for_same_def",
    "invocation_level_idempotency_key", "handler_invocations", "business_rows",
    "idempotency_key", "host_fence_outcome",
}, "idempotency_report")
if idempotency.get("repeat_signal_outcome") != "409":
    fail("idempotency_report.repeat_signal_outcome must equal 409")
fence_outcomes = {"duplicate_terminal", "stale_token", "execution_inactive"}
host_fence = idempotency.get("host_fence_outcome")
if host_fence not in fence_outcomes or idempotency.get("duplicate_report_outcome") != host_fence:
    fail("idempotency_report host fence outcomes must match an allowed terminal fence")
if idempotency.get("independent_executions_for_same_def") is not True:
    fail("idempotency_report.independent_executions_for_same_def must be true")
if idempotency.get("invocation_level_idempotency_key") != "not implemented (out of G1 scope)":
    fail("idempotency_report.invocation_level_idempotency_key has an unexpected claim")
if idempotency.get("idempotency_key") != "execution_id+node_name (UNIQUE constraint)":
    fail("idempotency_report.idempotency_key has an unexpected contract")
handler_invocations = integer(idempotency, "handler_invocations", 2, prefix="idempotency_report.")
business_rows = integer(idempotency, "business_rows", prefix="idempotency_report.")
if business_rows != 1:
    fail("idempotency_report.business_rows must equal 1")
expected_assertion = (
    "handler_invocations=" + str(handler_invocations) + ", business_rows=" + str(business_rows) +
    " (idempotent receiver keyed by execution_id+node_name; host fence=" + host_fence + ")"
)
if idempotency.get("handler_side_effects_assertion") != expected_assertion:
    fail("idempotency_report.handler_side_effects_assertion must exactly match measured values")
endef
export G1_EVIDENCE_VALIDATE_PY

define G1_EVIDENCE_EVENTS_VALIDATE_PY
import json
import pathlib
import sys


def fail(message):
    print("ERROR: G1 event validation failed: " + message, file=sys.stderr)
    raise SystemExit(1)


events_path = pathlib.Path(sys.argv[1])
expected_package = sys.argv[2]
run_id = sys.argv[3]
test_name = "TestG1ProductionE2E"
marker = "xflow-g1-evidence-run-id=" + run_id
try:
    lines = events_path.read_text(encoding="utf-8").splitlines()
except Exception as exc:
    fail("cannot read event stream: " + str(exc))
if not lines:
    fail("event stream is empty")
test_runs = []
test_passes = []
package_passes = []
marker_positions = []
for line_number, line in enumerate(lines, 1):
    if not line.strip():
        continue
    try:
        event = json.loads(line)
    except Exception as exc:
        fail("line " + str(line_number) + " is not JSON: " + str(exc))
    if not isinstance(event, dict):
        fail("line " + str(line_number) + " must be a JSON object")
    action = event.get("Action")
    if not isinstance(action, str) or not action:
        fail("line " + str(line_number) + " Action must be non-empty")
    if action == "build-output":
        import_path = event.get("ImportPath")
        if not isinstance(import_path, str) or not import_path:
            fail("line " + str(line_number) + " build-output ImportPath must be non-empty")
        output = event.get("Output")
        if not isinstance(output, str):
            fail("line " + str(line_number) + " build-output Output must be a string")
        continue
    if action == "build-fail":
        fail("line " + str(line_number) + " contains forbidden Action=build-fail")
    if event.get("Package") != expected_package:
        fail("line " + str(line_number) + " Package does not match " + expected_package)
    if action in {"skip", "fail"}:
        fail("line " + str(line_number) + " contains forbidden Action=" + action)
    test = event.get("Test")
    if test == test_name and action == "run":
        test_runs.append(line_number)
    if test == test_name and action == "pass":
        test_passes.append(line_number)
    if test in (None, "") and action == "pass":
        package_passes.append(line_number)
    output = event.get("Output", "")
    if output is not None and not isinstance(output, str):
        fail("line " + str(line_number) + " Output must be a string when present")
    marker_count = output.count(marker) if isinstance(output, str) else 0
    if marker_count:
        if test != test_name or action != "output":
            fail("run ID marker must be an output event for " + test_name)
        marker_positions.extend([line_number] * marker_count)
if len(test_runs) != 1 or len(test_passes) != 1:
    fail(test_name + " must have exactly one run and one pass event")
if len(package_passes) != 1:
    fail("package must have exactly one package-level pass event")
if len(marker_positions) != 1:
    fail("run ID marker must occur exactly once")
if not (test_runs[0] < marker_positions[0] < test_passes[0] < package_passes[0]):
    fail("run, marker, test pass, and package pass events are out of order")
endef
export G1_EVIDENCE_EVENTS_VALIDATE_PY

define G1_EVIDENCE_MANIFEST_PY
import hashlib
import json
import pathlib
import re
import sys
import uuid


KIND = "xflow.g1-evidence"
SCHEMA_VERSION = 1
BINDING_VERSION = "xflow-g1-evidence-v2"


def fail(message):
    print("ERROR: G1 manifest generation failed: " + message, file=sys.stderr)
    raise SystemExit(1)


def safe_basename(value, field):
    if not isinstance(value, str) or not value or value in {".", ".."} or "/" in value or "\\" in value or pathlib.Path(value).name != value:
        fail(field + " must be a safe relative basename")
    return value


def valid_sha(value):
    if re.fullmatch(r"[0-9a-f]{40}", value) is None:
        fail("candidate SHA must be full lowercase 40-hex")


def valid_run_id(value):
    try:
        parsed = uuid.UUID(value)
    except (TypeError, ValueError):
        fail("run ID must be a canonical UUIDv4")
    if parsed.version != 4 or str(parsed) != value:
        fail("run ID must be a canonical UUIDv4")


def artifact(path, name):
    raw = pathlib.Path(path).read_bytes()
    return {"path": safe_basename(name, "artifact path"), "size": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


output, candidate_sha, run_id, report_path, events_path, report_name, events_name, package = sys.argv[1:]
valid_sha(candidate_sha)
valid_run_id(run_id)
report = artifact(report_path, report_name)
events = artifact(events_path, events_name)
if report["path"] == events["path"]:
    fail("report and events basenames must differ")
bound = {
    "kind": KIND,
    "schema_version": SCHEMA_VERSION,
    "run_id": run_id,
    "candidate_sha": candidate_sha,
    "test": {"package": package, "name": "TestG1ProductionE2E", "exit_code": 0},
    "report": report,
    "events": events,
}
binding_material = dict(bound)
binding_material["binding_version"] = BINDING_VERSION
canonical = json.dumps(binding_material, sort_keys=True, separators=(",", ":")).encode("utf-8")
document = dict(bound)
document["binding"] = {"version": BINDING_VERSION, "sha256": hashlib.sha256(canonical).hexdigest()}
pathlib.Path(output).write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
endef
export G1_EVIDENCE_MANIFEST_PY

define G1_EVIDENCE_MANIFEST_VALIDATE_PY
import hashlib
import json
import pathlib
import re
import sys
import uuid


KIND = "xflow.g1-evidence"
SCHEMA_VERSION = 1
BINDING_VERSION = "xflow-g1-evidence-v2"


def fail(message):
    print("ERROR: G1 manifest validation failed: " + message, file=sys.stderr)
    raise SystemExit(1)


def exact_keys(value, expected, field):
    if not isinstance(value, dict) or set(value) != set(expected):
        fail(field + " fields do not match the manifest schema")
    return value


def safe_basename(value, field):
    if not isinstance(value, str) or not value or value in {".", ".."} or "/" in value or "\\" in value or pathlib.Path(value).name != value:
        fail(field + " must be a safe relative basename")
    return value


def valid_sha(value, field, length):
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{" + str(length) + r"}", value) is None:
        fail(field + " has an invalid lowercase hexadecimal digest")


def valid_run_id(value):
    try:
        parsed = uuid.UUID(value)
    except (AttributeError, TypeError, ValueError):
        fail("run_id must be a canonical UUIDv4")
    if parsed.version != 4 or str(parsed) != value:
        fail("run_id must be a canonical UUIDv4")


def validate_artifact(root, descriptor, field):
    exact_keys(descriptor, {"path", "size", "sha256"}, field)
    name = safe_basename(descriptor.get("path"), field + ".path")
    size = descriptor.get("size")
    if type(size) is not int or size < 0:
        fail(field + ".size must be a non-negative integer")
    valid_sha(descriptor.get("sha256"), field + ".sha256", 64)
    candidate = root / name
    if candidate.is_symlink() or not candidate.is_file():
        fail(field + " generation file is missing or not a regular file")
    resolved = candidate.resolve(strict=True)
    if resolved.parent != root:
        fail(field + " generation file escapes the manifest directory")
    raw = resolved.read_bytes()
    if len(raw) != size:
        fail(field + " size mismatch")
    if hashlib.sha256(raw).hexdigest() != descriptor.get("sha256"):
        fail(field + " digest mismatch")
    return resolved


manifest_path = pathlib.Path(sys.argv[1])
root = pathlib.Path(sys.argv[2]).resolve()
expected_candidate = sys.argv[3]
expected_run_id = sys.argv[4]
expected_package = sys.argv[5]
try:
    document = json.loads(manifest_path.read_bytes())
except Exception as exc:
    fail("cannot parse manifest: " + str(exc))
exact_keys(document, {"kind", "schema_version", "run_id", "candidate_sha", "test", "report", "events", "binding"}, "manifest")
if document.get("kind") != KIND or document.get("schema_version") != SCHEMA_VERSION:
    fail("kind or schema_version mismatch")
valid_run_id(document.get("run_id"))
if document.get("run_id") != expected_run_id:
    fail("run_id does not match expected run")
valid_sha(document.get("candidate_sha"), "candidate_sha", 40)
if document.get("candidate_sha") != expected_candidate:
    fail("candidate_sha does not match expected candidate")
test = exact_keys(document.get("test"), {"package", "name", "exit_code"}, "test")
if test != {"package": expected_package, "name": "TestG1ProductionE2E", "exit_code": 0}:
    fail("test identity or exit code mismatch")
report_path = validate_artifact(root, document.get("report"), "report")
events_path = validate_artifact(root, document.get("events"), "events")
if report_path == events_path:
    fail("report and events must reference different generation files")
binding = exact_keys(document.get("binding"), {"version", "sha256"}, "binding")
if binding.get("version") != BINDING_VERSION:
    fail("binding.version mismatch")
valid_sha(binding.get("sha256"), "binding.sha256", 64)
bound = {key: document[key] for key in ("kind", "schema_version", "run_id", "candidate_sha", "test", "report", "events")}
bound["binding_version"] = BINDING_VERSION
canonical = json.dumps(bound, sort_keys=True, separators=(",", ":")).encode("utf-8")
if hashlib.sha256(canonical).hexdigest() != binding.get("sha256"):
    fail("binding digest mismatch")
print(str(report_path))
print(str(events_path))
endef
export G1_EVIDENCE_MANIFEST_VALIDATE_PY

test-g1-evidence-required: check-go
	@set -eu; \
	set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	export XFLOW_TEST_REDIS_ADDR; \
	export XFLOW_REQUIRE_REDIS_INTEGRATION=1; \
	export XFLOW_REQUIRE_MYSQL_INTEGRATION=1; \
	unset XFLOW_REQUIRE_KAFKA_INTEGRATION; \
	final_report="$${G1_REPORT:-}"; \
	final_events="$${G1_EVENTS:-}"; \
	final_manifest="$${G1_MANIFEST:-}"; \
	expected_candidate_sha="$${EVIDENCE_CANDIDATE_SHA:-}"; \
	if [ -z "$$final_report" ]; then echo "ERROR: G1_REPORT must not be empty" >&2; exit 1; fi; \
	if [ -z "$$final_events" ]; then echo "ERROR: G1_EVENTS must not be empty" >&2; exit 1; fi; \
	if [ -z "$$final_manifest" ]; then echo "ERROR: G1_MANIFEST must not be empty" >&2; exit 1; fi; \
	report_key="$$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$$final_report")"; \
	events_key="$$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$$final_events")"; \
	manifest_key="$$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1]))' "$$final_manifest")"; \
	if [ "$$report_key" = "$$events_key" ] || [ "$$report_key" = "$$manifest_key" ] || [ "$$events_key" = "$$manifest_key" ]; then \
		echo "ERROR: G1_REPORT, G1_EVENTS, and G1_MANIFEST must be different paths" >&2; \
		exit 1; \
	fi; \
	report_dir_key="$$(python3 -c 'import os,sys; print(os.path.realpath(os.path.dirname(sys.argv[1]) or "."))' "$$final_report")"; \
	events_dir_key="$$(python3 -c 'import os,sys; print(os.path.realpath(os.path.dirname(sys.argv[1]) or "."))' "$$final_events")"; \
	manifest_dir_key="$$(python3 -c 'import os,sys; print(os.path.realpath(os.path.dirname(sys.argv[1]) or "."))' "$$final_manifest")"; \
	if [ "$$report_dir_key" != "$$events_dir_key" ] || [ "$$report_dir_key" != "$$manifest_dir_key" ]; then \
		echo "ERROR: G1_REPORT, G1_EVENTS, and G1_MANIFEST must share one canonical directory" >&2; \
		exit 1; \
	fi; \
	candidate_sha="$$($(GIT) rev-parse --verify HEAD)" || { echo "ERROR: cannot resolve G1 candidate HEAD" >&2; exit 1; }; \
	python3 -c 'import re,sys; raise SystemExit(0 if re.fullmatch(r"[0-9a-f]{40}", sys.argv[1]) else 1)' "$$candidate_sha" || { echo "ERROR: G1 candidate SHA must be full lowercase 40-hex" >&2; exit 1; }; \
	if [ -n "$$expected_candidate_sha" ] && [ "$$candidate_sha" != "$$expected_candidate_sha" ]; then \
		echo "ERROR: G1 HEAD $$candidate_sha does not match EVIDENCE_CANDIDATE_SHA $$expected_candidate_sha" >&2; \
		exit 1; \
	fi; \
	pre_status="$$($(GIT) status --porcelain=v1 --untracked-files=all)" || { echo "ERROR: cannot inspect worktree before G1 evidence" >&2; exit 1; }; \
	if [ -n "$$pre_status" ]; then \
		echo "ERROR: worktree is dirty before G1 evidence (candidate $$candidate_sha)" >&2; \
		printf '%s\n' "$$pre_status" >&2; \
		exit 1; \
	fi; \
	run_id="$$(python3 -c 'import uuid; print(uuid.uuid4())')"; \
	echo "==> G1 candidate SHA: $$candidate_sha (full worktree clean)"; \
	echo "==> G1 evidence run ID: $$run_id"; \
	tmpdir="$$(mktemp -d "$${TMPDIR:-/tmp}/xflow-g1-evidence.XXXXXX")"; \
	report_stage=""; events_stage=""; manifest_stage=""; alias_report_stage=""; alias_events_stage=""; \
	cleanup() { \
		rm -rf -- "$$tmpdir"; \
		for stage in "$$report_stage" "$$events_stage" "$$manifest_stage" "$$alias_report_stage" "$$alias_events_stage"; do \
			if [ -n "$$stage" ]; then rm -f -- "$$stage"; fi; \
		done; \
	}; \
	trap cleanup EXIT; \
	trap 'exit 129' HUP INT TERM; \
	events="$$tmpdir/g1-test-events.json"; \
	report="$$tmpdir/g1-e2e-report.json"; \
	integration_package="$$($(GO) list -tags=integration $(INTEGRATION_PACKAGE))"; \
	if [ -z "$$integration_package" ]; then echo "ERROR: empty G1 integration package identity" >&2; exit 1; fi; \
	echo "==> G1 required evidence: TestG1ProductionE2E (real Redis + MySQL)"; \
	rc=0; \
	XFLOW_G1_REPORT_PATH="$$report" XFLOW_G1_CANDIDATE_SHA="$$candidate_sha" XFLOW_G1_RUN_ID="$$run_id" \
	$(GO) test -json -tags=integration -race -count=1 -timeout 600s \
		-run '^TestG1ProductionE2E$$' $(INTEGRATION_PACKAGE) > "$$events" || rc=$$?; \
	cat "$$events"; \
	if [ "$$rc" -ne 0 ]; then \
		echo "ERROR: G1 required evidence test failed (exit $$rc)" >&2; \
		exit "$$rc"; \
	fi; \
	if [ ! -s "$$report" ]; then \
		echo "ERROR: G1 temporary structured report missing or empty" >&2; \
		exit 1; \
	fi; \
	python3 -c "$$G1_EVIDENCE_EVENTS_VALIDATE_PY" "$$events" "$$integration_package" "$$run_id"; \
	python3 -c "$$G1_EVIDENCE_VALIDATE_PY" "$$report" "$$candidate_sha" "$$run_id"; \
	post_sha="$$($(GIT) rev-parse --verify HEAD)" || { echo "ERROR: cannot resolve HEAD after G1 evidence" >&2; exit 1; }; \
	if [ "$$post_sha" != "$$candidate_sha" ]; then \
		echo "ERROR: HEAD changed during G1 evidence (candidate=$$candidate_sha current=$$post_sha)" >&2; \
		exit 1; \
	fi; \
	post_status="$$($(GIT) status --porcelain=v1 --untracked-files=all)" || { echo "ERROR: cannot inspect worktree after G1 evidence" >&2; exit 1; }; \
	if [ -n "$$post_status" ]; then \
		echo "ERROR: worktree became dirty during G1 evidence (candidate $$candidate_sha)" >&2; \
		printf '%s\n' "$$post_status" >&2; \
		exit 1; \
	fi; \
	artifact_dir="$$(dirname "$$final_manifest")"; \
	mkdir -p -- "$$artifact_dir"; \
	generation_prefix="g1-evidence-$$run_id"; \
	generation_report_name="$$generation_prefix.report.json"; \
	generation_events_name="$$generation_prefix.events.json"; \
	generation_report="$$artifact_dir/$$generation_report_name"; \
	generation_events="$$artifact_dir/$$generation_events_name"; \
	if [ -e "$$generation_report" ] || [ -e "$$generation_events" ]; then \
		echo "ERROR: immutable G1 generation already exists for run $$run_id" >&2; \
		exit 1; \
	fi; \
	report_stage="$$(mktemp "$$artifact_dir/.xflow-g1-generation-report.XXXXXX")"; \
	events_stage="$$(mktemp "$$artifact_dir/.xflow-g1-generation-events.XXXXXX")"; \
	manifest_stage="$$(mktemp "$$artifact_dir/.xflow-g1-manifest.XXXXXX")"; \
	alias_report_stage="$$(mktemp "$$artifact_dir/.xflow-g1-report-alias.XXXXXX")"; \
	alias_events_stage="$$(mktemp "$$artifact_dir/.xflow-g1-events-alias.XXXXXX")"; \
	cp "$$report" "$$report_stage"; chmod 0644 "$$report_stage"; \
	cp "$$events" "$$events_stage"; chmod 0644 "$$events_stage"; \
	cp "$$report" "$$alias_report_stage"; chmod 0644 "$$alias_report_stage"; \
	cp "$$events" "$$alias_events_stage"; chmod 0644 "$$alias_events_stage"; \
	python3 -c 'import os,sys; os.link(sys.argv[1], sys.argv[2]); os.unlink(sys.argv[1])' "$$report_stage" "$$generation_report"; report_stage=""; \
	python3 -c 'import os,sys; os.link(sys.argv[1], sys.argv[2]); os.unlink(sys.argv[1])' "$$events_stage" "$$generation_events"; events_stage=""; \
	python3 -c "$$G1_EVIDENCE_MANIFEST_PY" "$$manifest_stage" "$$candidate_sha" "$$run_id" \
		"$$generation_report" "$$generation_events" "$$generation_report_name" "$$generation_events_name" "$$integration_package"; \
	chmod 0644 "$$manifest_stage"; \
	python3 -c "$$G1_EVIDENCE_MANIFEST_VALIDATE_PY" "$$manifest_stage" "$$artifact_dir" "$$candidate_sha" "$$run_id" "$$integration_package" >/dev/null; \
	mv -f -- "$$alias_report_stage" "$$final_report"; alias_report_stage=""; \
	mv -f -- "$$alias_events_stage" "$$final_events"; alias_events_stage=""; \
	: "Publish the manifest last; never remove the previous commit marker first"; \
	mv -f -- "$$manifest_stage" "$$final_manifest"; manifest_stage=""; \
	generation_paths="$$(python3 -c "$$G1_EVIDENCE_MANIFEST_VALIDATE_PY" "$$final_manifest" "$$artifact_dir" "$$candidate_sha" "$$run_id" "$$integration_package")"; \
	published_report="$$(printf '%s\n' "$$generation_paths" | sed -n '1p')"; \
	published_events="$$(printf '%s\n' "$$generation_paths" | sed -n '2p')"; \
	python3 -c "$$G1_EVIDENCE_VALIDATE_PY" "$$published_report" "$$candidate_sha" "$$run_id"; \
	python3 -c "$$G1_EVIDENCE_EVENTS_VALIDATE_PY" "$$published_events" "$$integration_package" "$$run_id"; \
	echo "==> G1 immutable report published: $$published_report"; \
	echo "==> G1 immutable events published: $$published_events"; \
	echo "==> G1 report alias published: $$final_report"; \
	echo "==> G1 event alias published: $$final_events"; \
	echo "==> G1 manifest published: $$final_manifest"; \
	echo "==> G1 evidence bundle committed for run $$run_id"

# ── Release record ─────────────────────────────────────────────────────────────

# Every evidence artifact this repository produces is gitignored, so a fresh
# clone cannot tell current evidence from historical evidence and a release
# claim rests on files the reader does not have. release-summary derives the ONE
# tracked record from those artifacts: small, reviewable, non-sensitive, and
# checkable against the artifact it came from (the G0 SHA-256 sidecar and the G1
# canonical binding digest are both recomputed, both gates must name the same
# candidate SHA, and an unsigned gate run is refused).
#
# The destination is release/evidence-summary.json: a release record, next to
# nothing else, deliberately distinct from docs/design/RELEASE-GATES.md, which
# is the policy the record is judged against. The format is a contract —
# docs/references/release-summary-format.md.
#
# Run it after `make test-g0-evidence-required REVIEWER=<name> RE_RUNNER=<name>`
# (and `make test-g1-evidence-required` when G1 evidence is in scope).
RELEASE_SUMMARY ?= release/evidence-summary.json

release-summary:
	@./scripts/release-summary.sh \
		--out "$(RELEASE_SUMMARY)" \
		--g0-dir "$(G0_RAW_DIR)" \
		--g1-manifest "$(G1_MANIFEST)"

# evidence-image-digests prints a ready-to-paste EVIDENCE_CONTAINER_IMAGES value
# with registry digests resolved from a local docker/podman daemon. The G0
# target resolves them itself when the daemon is present; this target is for the
# cases where it is not (CI, a remote host, a digest observed elsewhere).
evidence-image-digests:
	@./scripts/evidence-images.sh --format make

# ── Supply chain (plan §9 F) ───────────────────────────────────────────────────
#
# pin-audit checks that every reference this repository reaches out to at
# build/CI/release time is pinned to something immutable and machine-checkable:
# Actions `uses:` at a 40-hex SHA, container images at an @sha256: digest, and
# CI/Makefile tool installs at an explicit version.
#
# SCOPE, because a gate that overstates itself is worse than none: this is a
# SOURCE-TEXT audit. It proves a human wrote an immutable reference into a
# tracked file. It verifies no signature, does not confirm a SHA belongs to the
# tag beside it, and does not confirm a digest names the image someone believes
# it names. All three need network or keys. scripts/pin-audit.sh says so in its
# header, and docs/references/supply-chain-pins.md carries the same list.
#
# A mutable reference is not automatically a failure: it must be DECLARED in
# scripts/pins-allowlist.txt with a reason, an owner and an expiry. That split is
# deliberate — pin-audit stays green so it can run in ordinary CI, and
# pin-audit-strict is the release gate that fails on every declared gap. It
# FAILS TODAY, on 10 declared references, and keeps failing until the image
# digests are pinned or the dated justification is re-signed. An entry past its
# `expires` is a hard failure in both modes.
#
# Neither target is on `test`, `vet`, or any aggregate: a release gate that is
# expected to fail must not be able to break the default local loop.
pin-audit:
	@./scripts/pin-audit.sh

pin-audit-strict:
	@./scripts/pin-audit.sh --strict

# pin-audit-selftest proves the auditor can actually fail. A check never observed
# failing is indistinguishable from one that always passes; secret-scan.yml makes
# the same argument for gitleaks (`.github/workflows/secret-scan.yml:45-49`,
# where a sweep for internal addresses once "came back clean against a tree that
# provably contained them"). It builds throwaway fixtures in $TMPDIR — never
# under .tmp/, which sibling test runs own — and asserts each defect class is
# reported, each correctly pinned reference is not, and an untrustworthy
# inventory is refused rather than guessed at.
pin-audit-selftest:
	@./scripts/pin-audit-selftest.sh

# sbom emits a CycloneDX 1.5 SBOM for the Go module dependency graph — the part
# of the supply chain that is fully knowable offline (go list -m all, go mod
# graph, go.sum, the module cache). CycloneDX over SPDX because its `dependencies`
# array carries the graph directly and its `bom-ref`/`purl` pair is the join key
# container scanners already consume; scripts/sbom.sh states the full rationale.
#
# WHAT IT IS NOT — a Go-module SBOM is NOT a container/OS-package SBOM. It sees
# no base image, no dpkg/rpm/apk, no npm/pnpm tree, and no signatures. Those are
# recorded in the document's own `xflow:not-covered` properties, in
# docs/references/sbom.md, and in the printed summary.
#
# Output goes to release/, which is NOT gitignored, so `make sbom` makes
# `git status --porcelain` non-empty. The G0/G1 evidence targets require an empty
# worktree before AND after (Makefile:841/:921, :1502/:1546) — so like
# release-summary, this is a POST-gate step. Run it after
# `make test-g0-evidence-required` / `make test-g1-evidence-required`, never
# before. SBOM_OUT overrides the path.
SBOM_OUT ?= release/xflow-sbom.cdx.json
# Set SBOM_FETCH_HASHES=1 to run `go mod download all` first so every component
# gets a real SHA-256 of its module zip. Needs module-proxy access; without it,
# components keep only the go.sum h1 dirhash and the document says so, because
# the two are different objects and are never presented as the same thing.
SBOM_FETCH_HASHES ?=

sbom:
	@args="--out $(SBOM_OUT)"; \
	if [ -n "$(SBOM_FETCH_HASHES)" ]; then args="$$args --fetch-hashes"; fi; \
	./scripts/sbom.sh $$args

# sbom-validate parses the generated document back and checks the CycloneDX 1.5
# requirements a consumer actually trips over: required/enumerated fields,
# well-formed purls, unique bom-refs, every dependsOn target resolving, hash alg
# and digest-length agreement, and DAG acyclicity. That last one has teeth —
# Go's module graph is cyclic and CycloneDX forbids cycles, so it is a real check
# on scripts/sbom.sh rather than a formality.
#
# It also runs the drift check (`--against-repo`): the document's module set must
# equal `go list -m all` right now, because a stale SBOM is worse than none —
# it is read as current.
#
# Honest limit, printed on every run: a STRUCTURAL pass is not a full
# JSON-Schema pass. Full validation runs only when a validator is installed;
# scripts/sbom-validate.sh names which one it looked for and what installing it
# would enable rather than silently downgrading. Set SBOM_SCHEMA=<path> to pass
# the schema, and SBOM_STRICT=1 to also fail when the document is stale.
SBOM_STRICT ?=
SBOM_SCHEMA ?=
# SBOM_SELFTEST=1 proves the validator can FAIL. It mutates a copy of the
# document, one defect at a time (16 of them: bad bomFormat, dangling bom-refs,
# a duplicate bom-ref, a bad hash alg, a digest of the wrong length, an
# introduced dependency cycle, ...), re-invokes the validator through its
# ordinary CLI on each, and includes the unmutated copy as a negative control.
# A validator that has never rejected anything is indistinguishable from one
# that checks nothing.
SBOM_SELFTEST ?=

sbom-validate:
	@args="--sbom $(SBOM_OUT)"; \
	if [ -n "$(SBOM_STRICT)" ]; then args="$$args --against-repo"; fi; \
	if [ -n "$(SBOM_SCHEMA)" ]; then args="$$args --schema $(SBOM_SCHEMA)"; fi; \
	if [ -n "$(SBOM_SELFTEST)" ]; then args="$$args --selftest"; fi; \
	./scripts/sbom-validate.sh $$args

test-perf: check-go
	@set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	: "$${XFLOW_TEST_KAFKA_BROKERS:=localhost:$${KAFKA_PORT:-9092}}"; \
	export XFLOW_TEST_REDIS_ADDR XFLOW_TEST_KAFKA_BROKERS; \
	$(GO) test -tags=perf -bench=. -benchtime=2s -timeout 30m ./test/perf/...

# ── Workflow QA suite (test/workflows, three complexity tiers) ───────────────
# Every test these two targets select begins with TestWorkflow, so the pattern
# is exact rather than an enumeration that drifts when a tier gains a test.
WORKFLOW_TEST_PATTERN := '^TestWorkflow'

# test-workflows runs the functional-completeness suite: node and trigger
# coverage assertions, the three tier journeys through the production
# server+runner topology, and the five trigger firing suites. Requires
# `make env-up` — Redis for every tier, MySQL for the high tier, Kafka for the
# Kafka trigger.
#
# It is not folded into test-integration's shard set because it is a distinct
# surface (the QA definitions under test/workflows) rather than an engine
# contract test, and because it wants one process with all three dependencies
# present instead of a shard budget.
#
# XFLOW_REQUIRE_* is deliberately unset: a missing dependency skips its tier
# (a local dev convenience). CI should use the -required variant.
test-workflows: check-go
	@set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	: "$${XFLOW_TEST_KAFKA_BROKERS:=localhost:$${KAFKA_PORT:-9092}}"; \
	export XFLOW_TEST_REDIS_ADDR XFLOW_TEST_KAFKA_BROKERS; \
	$(GO) test -tags=integration -race -count=1 -timeout 20m ./test/integration/ \
		-run=$(WORKFLOW_TEST_PATTERN) -v

# test-workflows-required is test-workflows in CI gating mode: a missing Redis,
# MySQL, or Kafka fails the target instead of silently skipping the tier that
# needed it, so a green run cannot be confused with a run that tested nothing.
test-workflows-required: check-go
	@set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	: "$${XFLOW_TEST_KAFKA_BROKERS:=localhost:$${KAFKA_PORT:-9092}}"; \
	export XFLOW_TEST_REDIS_ADDR XFLOW_TEST_KAFKA_BROKERS; \
	export XFLOW_REQUIRE_REDIS_INTEGRATION=1 XFLOW_REQUIRE_MYSQL_INTEGRATION=1 XFLOW_REQUIRE_KAFKA_INTEGRATION=1; \
	$(GO) test -tags=integration -race -count=1 -timeout 20m ./test/integration/ \
		-run=$(WORKFLOW_TEST_PATTERN) -v

# test-workflows-stress runs the concurrent load suite over the three tiers and
# prints one perf.metric line per tier. It is separate from test-perf because
# that target is a benchmark run: -bench=., reported as benchmark lines.
#
# Do not read that separation as a selection guarantee: -bench=. does NOT
# exclude Test functions (`go test -bench=.` runs them too -- measured: the
# exprx package runs 37 of its tests under it; only -run does the excluding).
# So the nightly perf-sample job, which passes -bench=., already executes this
# suite; the job provides Redis, Kafka and MySQL, so all three tiers run there
# and their perf.metric lines are collected into the results artifact. This
# target remains the explicit, fail-loud entry (REQUIRE flags below): nothing
# in the nightly sets those, so if the job's MySQL service ever breaks, its
# high tier silently skips again while this target would fail.
#
# It is the one target under test-workflows* that does NOT pass -race, on
# purpose: the suite reports latency percentiles, and race instrumentation
# changes the measurement it exists to produce. (test-perf also runs without
# -race.) Concurrency correctness is covered by the race-enabled test-workflows
# run and the engine's own race suites.
#
# Redis and MySQL are REQUIRED rather than optional: the point of the target is
# the report, and a skip would produce no metric line at all while still
# exiting 0. MySQL is reached through XFLOW_TEST_MYSQL_DSN, or through
# MYSQL_ROOT_PASSWORD from test/env/.env when the DSN is unset.
test-workflows-stress: check-go
	@set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	export XFLOW_TEST_REDIS_ADDR; \
	export XFLOW_REQUIRE_REDIS_INTEGRATION=1 XFLOW_REQUIRE_MYSQL_INTEGRATION=1; \
	$(GO) test -tags=perf -count=1 -timeout 20m ./test/perf/ \
		-run='^TestWorkflowTierStress$$' -v

# test-soak runs the HA soak harness smoke over in-process miniredis (no real
# Redis / multi-host topology required). The smoke only verifies multi-replica
# start/stop + single-leader convergence; real fault injection (Task 5.2) and
# SLO quantification (Task 5.3) are ENVIRONMENT-GATED — see
# docs/references/ha-soak-plan.md §4/§6. Standalone `soak` build tag keeps the
# harness out of the default integration suite.
test-soak: check-go
	$(GO) test -tags=soak -race -count=1 -timeout 120s ./test/soak/...

# perf-sample runs the perf bench suite and records results to a file for
# regression monitoring. Sampling only — NOT a capacity commitment. Requires
# `make env-up` (Redis + Kafka). See docs/design/HIGH-THROUGHPUT-INGESTION.md §6.
perf-sample:
	@set -a; [ -f test/env/.env ] && . ./test/env/.env; set +a; \
	: "$${XFLOW_TEST_REDIS_ADDR:=localhost:$${REDIS_PORT:-6379}}"; \
	: "$${XFLOW_TEST_KAFKA_BROKERS:=localhost:$${KAFKA_PORT:-9092}}"; \
	export XFLOW_TEST_REDIS_ADDR XFLOW_TEST_KAFKA_BROKERS; \
	./scripts/perf-sample.sh

# ── Web (frontend) ─────────────────────────────────────────────────────────────

WEB_DIR := web
WEB_LOCKFILE := $(WEB_DIR)/pnpm-lock.yaml

web-install:
	@cd $(WEB_DIR) && if [ -f pnpm-lock.yaml ]; then pnpm install --frozen-lockfile; else pnpm install; fi

web-lint:
	@cd $(WEB_DIR) && pnpm lint

web-typecheck:
	@cd $(WEB_DIR) && pnpm typecheck

web-test:
	@cd $(WEB_DIR) && pnpm test

web-check-boundaries:
	@cd $(WEB_DIR) && pnpm check:boundaries

web-check-production-fixtures:
	@cd $(WEB_DIR) && pnpm check:production-fixtures

web-build:
	@cd $(WEB_DIR) && pnpm build

web-e2e:
	@cd $(WEB_DIR) && pnpm e2e

web-e2e-preview:
	@cd $(WEB_DIR) && pnpm e2e:preview

web-test-coverage:
	@cd $(WEB_DIR) && pnpm test:coverage

web-ci: web-install web-lint web-typecheck web-test web-check-boundaries web-check-production-fixtures web-build web-e2e web-e2e-preview web-test-coverage

web-all: web-ci

# ── Multi-language SDK generation (S4.2) ───────────────────────────────────────
#
# scripts/sdkgen is the single source of truth for both SDKs. It reads every
# path, method, parameter, request body, response and component schema from the
# OpenAPI document, writes deterministic sorted output, and is covered by its
# own byte-for-byte reproducibility and operation-coverage tests.
#
# check-sdks is the CI drift guard: it regenerates into a temporary directory,
# diffs every generated file against the committed trees, then runs the two
# hand-written behavioural suites (stdlib-only Python, Node built-ins only).
SDK_SPEC := api/openapi/xflow-v1.yaml
SDK_PYTHON_OUT := sdk/python
SDK_TYPESCRIPT_OUT := sdk/typescript

gen-sdks: check-go
	$(GO) run ./scripts/sdkgen -spec $(SDK_SPEC) -python-out $(SDK_PYTHON_OUT) -ts-out $(SDK_TYPESCRIPT_OUT)

check-sdks: check-go
	@set -eu; \
	tmp="$$(mktemp -d "$${TMPDIR:-/tmp}/xflow-sdkgen.XXXXXX")"; \
	trap 'rm -rf "$$tmp"' EXIT HUP INT TERM; \
	echo "==> generating SDKs into $$tmp"; \
	$(GO) run ./scripts/sdkgen -spec $(SDK_SPEC) -python-out "$$tmp/python" -ts-out "$$tmp/typescript"; \
	echo "==> checking generated SDK drift"; \
	diff -ru -x '__pycache__' -x '*.pyc' "$$tmp/python/xflow_sdk" "$(SDK_PYTHON_OUT)/xflow_sdk"; \
	diff -u "$$tmp/python/pyproject.toml" "$(SDK_PYTHON_OUT)/pyproject.toml"; \
	diff -u "$$tmp/python/README.md" "$(SDK_PYTHON_OUT)/README.md"; \
	diff -ru -x '__pycache__' -x '*.pyc' "$$tmp/typescript/src" "$(SDK_TYPESCRIPT_OUT)/src"; \
	diff -u "$$tmp/typescript/package.json" "$(SDK_TYPESCRIPT_OUT)/package.json"; \
	diff -u "$$tmp/typescript/tsconfig.json" "$(SDK_TYPESCRIPT_OUT)/tsconfig.json"; \
	diff -u "$$tmp/typescript/README.md" "$(SDK_TYPESCRIPT_OUT)/README.md"; \
	echo "==> running Python SDK tests"; \
	PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s "$(SDK_PYTHON_OUT)/tests" -v; \
	echo "==> running TypeScript SDK tests"; \
	node --test "$(SDK_TYPESCRIPT_OUT)/tests/client.test.mjs"

# ── OpenAPI contract validation (C0) ───────────────────────────────────────────
validate-openapi: check-go
	@echo "Linting OpenAPI spec with Spectral..."
	npx @stoplight/spectral-cli lint api/openapi/xflow-v1.yaml --ruleset api/openapi/.spectral.yaml
	@echo "Validating OpenAPI spec structure with redocly..."
	npx --yes @redocly/cli@1.34.2 lint --config .redocly.yaml api/openapi/xflow-v1.yaml
	@echo "Running Go OpenAPI fixture + round-trip tests..."
	$(GO) test ./api/openapi/ -count=1
