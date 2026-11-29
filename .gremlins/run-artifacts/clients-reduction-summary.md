# Client test reduction run artifact

## Final LOC (HEAD -> worktree)

| Assigned file | Before | After | Net |
|---|---:|---:|---:|
| agent/agent_loop/input_tests.rs | 705 | 539 | -166 |
| agent/agent_loop/accounting_tests.rs | 726 | 639 | -87 |
| execution_input.rs | 918 | 918 | 0 |
| interactive/input_tests.rs | 412 | 303 | -109 |
| Total | 2761 | 2399 | **-362** |

Landscape first; compared main...HEAD. All four files are branch additions absent on main. Production prefix of execution_input.rs preserved byte-for-byte; entire execution_input.rs unchanged deliberately: it owns focused channel capacity, receipts, revocation races, weak lifetime, exact identity/alias authority, and missed-wake contracts. Removing those to improve LOC would remove unique owner coverage.

Whole redundant outer scenarios/fixtures were deleted, not moved or hidden. Detailed removed names -> actual retained tests:
- agent-input-reduction.md
- accounting-reduction.md (final reconciled mappings after concurrent worker changes)
- interactive-reduction.md

Preserved native tool side-effect/batch ordering and cancellation races; partial-history/system-prompt preservation; literal bail versus control; exact pause/step/resume and two queued step permits; nested Task accounting and both parent/child cancellation positions; interactive cancellation/late binding/factory retirement and latched wake behavior. No production/CLI changes, no preexisting main test removal, no helpers added or file moves.

Overlap reviewed read-only: request_usage_tests.rs and executor/accounting.rs (failure/retry usage, dedup, recovery); supervisor input_rules.rs and input_owner_tests.rs (wire pending receipts versus actual input channel receipts and delivered-before-ended race). Wire receipt tests do not substitute for execution_input owner races. Existing unrelated worker edits left untouched.

Validation: scoped git diff --check; byte equality assertion for execution_input.rs against HEAD; main absence confirmed via git cat-file. No tests/builds run; coordinator owns full QA as requested.
