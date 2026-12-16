MAKEFLAGS += -j$(shell sysctl -n hw.ncpu 2>/dev/null || nproc)

# sccache writes root-owned files that break subsequent builds; clear it
# by default. /../cargo-target is not writable by the current user and
# /usr/local/cargo/registry/cache has root-owned .crate files, so force
# local, writable paths. Plain `=` still lets callers override these on
# the command line (e.g. `make test CARGO_HOME=/elsewhere`).
RUSTC_WRAPPER =
CARGO_TARGET_DIR = $(shell pwd)/target
CARGO_HOME = $(shell pwd)/.cargo-home

.PHONY: test test-rust test-drag test-cli test-bus check fmt fmt-check clippy build release autoformat test-overlay-tools test-audit test-audit-redundancy test-audit-mutants

# --- Test ---

# Runs every test suite. Gremlin verify stages rely on this being complete:
# --workspace (not a -p list) so new crates can never be silently skipped.
test: test-rust test-overlay-tools

# nextest runs each test in its own process, so tests that hold the process-wide
# environment lock do not queue behind each other.
test-rust:
	@command -v cargo-nextest >/dev/null 2>&1 || { \
		echo "error: cargo-nextest is required; install it with 'brew install cargo-nextest' or see https://nexte.st/docs/installation/." >&2; \
		exit 1; \
	}
	cargo nextest run --workspace --all-features --cargo-quiet --show-progress none --status-level fail --no-fail-fast

test-drag:
	cargo test -q -p drag

test-cli:
	cargo test -q -p gremlins-cli

test-bus:
	cargo test -q -p gremlins-magic-bus

# --- Check ---

check: fmt-check clippy
	cargo check

# --- Format ---

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

# --- Lint ---

clippy:
	cargo clippy -q --workspace --all-targets --all-features -- -D warnings -A deprecated

# --- Autoformat ---

autoformat: fmt
	cargo clippy --fix --all-targets --allow-dirty

# --- Build ---

build:
	cargo build

release:
	cargo build --release

test-overlay-tools:
	@command -v bats >/dev/null 2>&1 || { \
		echo "error: bats is required for overlay tests; install bats-core (apt-get install bats or brew install bats-core)." >&2; \
		exit 1; \
	}
	bats .gremlins/bin/tests/

# --- Test audit (coverage, redundancy, mutation) ---
# Per-test coverage, redundancy report, and cargo-mutants "worthless test" report.
# Output: target/test-audit/. Pass options via AUDIT_ARGS, e.g.
#   make test-audit AUDIT_ARGS="-p gremlins-landscape"
#   make test-audit-redundancy                 (coverage + redundancy only, no mutants)
# Needs: rustup component add llvm-tools-preview; cargo install --locked cargo-mutants
AUDIT_ARGS ?=

test-audit:
	python3 scripts/test_audit.py $(AUDIT_ARGS)

test-audit-redundancy:
	python3 scripts/test_audit.py coverage redundancy $(AUDIT_ARGS)

test-audit-mutants:
	python3 scripts/test_audit.py mutants $(AUDIT_ARGS)

# --- Install ---

PREFIX ?= /usr/local

install:
	cargo install --locked --path crates/gremlins-cli --root $(DESTDIR)$(PREFIX)
	cargo install --locked --path crates/drag --root $(DESTDIR)$(PREFIX)
