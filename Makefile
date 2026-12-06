MAKEFLAGS += -j$(shell sysctl -n hw.ncpu 2>/dev/null || nproc)

# sccache writes root-owned files that break subsequent builds; clear it
# by default. /../cargo-target is not writable by the current user and
# /usr/local/cargo/registry/cache has root-owned .crate files, so force
# local, writable paths. Plain `=` still lets callers override these on
# the command line (e.g. `make test CARGO_HOME=/elsewhere`).
RUSTC_WRAPPER =
CARGO_TARGET_DIR = $(shell pwd)/target
CARGO_HOME = $(shell pwd)/.cargo-home

.PHONY: test test-rust test-drag test-cli test-bus check fmt fmt-check clippy build release autoformat test-overlay-tools

# --- Test ---

# Runs every test suite. Gremlin verify stages rely on this being complete:
# --workspace (not a -p list) so new crates can never be silently skipped.
test: test-rust test-overlay-tools

test-rust:
	cargo test -q --workspace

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
	cargo clippy -q --all-targets -- -D warnings -A deprecated

# --- Autoformat ---

autoformat: fmt
	cargo clippy --fix --all-targets --allow-dirty

# --- Build ---

build:
	cargo build

release:
	cargo build --release

test-overlay-tools:
	bats .gremlins/bin/tests/

# --- Install ---

PREFIX ?= /usr/local

install:
	cargo install --path crates/gremlins-cli --root $(DESTDIR)$(PREFIX)
	cargo install --path crates/drag --root $(DESTDIR)$(PREFIX)
