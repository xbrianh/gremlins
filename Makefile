MAKEFLAGS += -j$(shell sysctl -n hw.ncpu 2>/dev/null || nproc)

# Default to a local target directory unless the caller supplies one.
# /usr/local/cargo/registry/cache has root-owned .crate files, so force
# CARGO_HOME to a writable local path. To override it on the command line,
# use e.g. `make test CARGO_HOME=/elsewhere`.
CARGO_TARGET_DIR ?= $(shell pwd)/target
CARGO_HOME = $(shell pwd)/.cargo-home

.PHONY: test test-rust test-drag test-cli test-bus check fmt fmt-check clippy build release autoformat test-overlay-tools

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

CLIPPY = cargo clippy --workspace --all-targets --all-features

clippy:
	$(CLIPPY) -q -- -D warnings -A deprecated

# --- Autoformat ---

# `clippy --fix` rebuilds every workspace crate from scratch, so run it only
# when the incremental check finds something; a clean check is then reused
# by `make check`.
autoformat: fmt
	$(CLIPPY) -q -- -D warnings -A deprecated || $(CLIPPY) --fix --allow-dirty

# --- Build ---

build:
	cargo build

release:
	cargo build --release

# The overlay tests exercise only .gremlins/bin, so a passing run is recorded
# under the content hash of that tree (tracked and untracked files) plus the
# bats and git versions, and skipped while that hash is unchanged.
BATS_INPUTS_HASH = $(shell { git ls-files -co --exclude-standard -z .gremlins/bin | xargs -0 shasum 2>&1; bats --version; git --version; } | shasum | cut -c1-40)
BATS_STAMP = $(CARGO_TARGET_DIR)/bats-passed/$(BATS_INPUTS_HASH)

test-overlay-tools:
	@command -v bats >/dev/null 2>&1 || { \
		echo "error: bats is required for overlay tests; install bats-core (apt-get install bats or brew install bats-core)." >&2; \
		exit 1; \
	}
	@if [ -e "$(BATS_STAMP)" ]; then \
		echo "bats: .gremlins/bin unchanged since a passing run, skipping"; \
	else \
		bats .gremlins/bin/tests/ && mkdir -p "$(dir $(BATS_STAMP))" && touch "$(BATS_STAMP)"; \
	fi

# --- Install ---

PREFIX ?= /usr/local

install:
	cargo install --locked --path crates/gremlins-cli --root $(DESTDIR)$(PREFIX)
	cargo install --locked --path crates/drag --root $(DESTDIR)$(PREFIX)
