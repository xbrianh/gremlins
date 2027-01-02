## Development environment

A pure Rust workspace.

## Makefile recipes

Always use `make` targets rather than raw commands. The Makefile handles
parallelism and ensures consistent flags.

| Recipe | What it does | When to use |
|---|---|---|
| `make build` | `cargo build` (debug build). | Quick compile check. |
| `make release` | `cargo build --release` (optimized build). | Production builds. |
| `make test` | All workspace crates with all features, plus bats tests in `.gremlins/bin/tests/`. | The full suite. |
| `make test-rust` | `cargo nextest run --workspace --all-features`. | Rust tests only. |
| `make check` | `fmt-check` + `clippy` + `cargo check`. | Format and lint gate. |
| `make autoformat` | `cargo fmt --all` + `cargo clippy --fix`. | After messy edits. |
| `make fmt` | `cargo fmt --all`. | Format only. |
| `make fmt-check` | `cargo fmt --all -- --check`. | CI format gate. |
| `make clippy` | `cargo clippy -q --workspace --all-targets --all-features -- -D warnings -A deprecated`. | Lint gate. |
| `make test-overlay-tools` | `bats .gremlins/bin/tests/`. | After editing overlay scripts. |

### Running tests

To run targeted tests:

```bash
cargo nextest run -p <crate> --all-features --cargo-quiet --show-progress none --status-level fail <filter>
```

This prints only failures and a summary. Always pass a filter naming the tests for the code you changed; don't use Cargo's `test` subcommand, which prints every passing test.

To run the entire suite:

```bash
make test
```

The Makefile auto-detects core count, so explicit `-j` flags are unnecessary but harmless.

## Reading a change

Run `git diff --stat <base>` and `git status` for untracked files first, then run `git diff <base> -- <path>` only for the files you need. Don't print the whole diff of a change.

## Batch replacement over iterative edits

When making the same mechanical change across many files (e.g., fixing a
missing separator in template references), do a single `rg` to
enumerate all occurrences, then apply every edit in one batch pass.
Iterating "find one → fix → find another" wastes turns and risks
introducing regressions from partial fixes.
