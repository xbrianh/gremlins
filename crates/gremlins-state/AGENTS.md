# gremlins-state — physical storage

## Storage seam

`gremlins-state` owns the physical storage seam: `Namespace`, `StateStore` and
its contract types. Gremlin owns logical run identity, backing-key selection and
the retained store; storage never selects a run or interprets checkpoint fields.
Only `executor::gremlin` may use `Namespace` and `CreateError` to list, open,
create or delete storage. Clippy's `disallowed_types` enforces that boundary in
the runtime crate, with a narrow allowance in `executor::gremlin`; do not widen
that allowance or re-export these types to bypass it. Callers acquire runs only
through Gremlin under the run's ID lock. Read-only views and projections take no
lock and use Gremlin's observation operations.

The crate boundary hides filesystem implementations from consumers; Clippy
restricts namespace acquisition to Gremlin. The filesystem is the production
implementation; ephemeral gremlins use `Namespace::in_memory()` and otherwise
operate as normal gremlins.
Stores created or opened from one namespace share its key space, including
successors and staged bindings. In-memory key spaces live until their last
namespace handle or store is dropped. Write every rule here as if an object
store such as S3 were the backing:

- **Contract terms only.** Callers deal in opaque keys, blob names, byte images,
  checkpoint versions, append streams and prefix listings. Outside
  `gremlins-state`, nothing builds, joins, canonicalizes or opens a path into a
  run's storage, and nothing relies on directories, renames, hard links, `flock`,
  file modes, file descriptors or directory listing order.
- **Presence is fallible.** `StateStore`'s only presence probe is `exists`,
  returning `Result<bool, StateError>`.
  `Ok(false)` means confirmed absence; failed probes propagate, never imply
  absence or a running attempt. During execution, storage errors fail the
  affected run, not the daemon; terminal publication is still attempted.
- **Displays are not locators.** `state_uri_display`, `artifact_uri_display` and
  `blob_uri_display` are for people. Never parse them, open them or compare them
  to a path.
- **Extend the trait, don't work around it.** When a caller needs something the
  contract lacks, add an operation an object store could also implement (for
  example a conditional whole-object replace, never a rename), and implement it
  inside `gremlins-state`. Never downcast to `FileSystemStateStore`, re-derive
  the state root from config, or reach past the trait.
- **Name semantics, not mechanisms.** Trait docs and AGENTS text say what is
  promised (atomic visibility, ordering, conflict on a stale version), not how
  the filesystem achieves it. Filesystem mechanics belong in this crate's
  `src/filesystem.rs`, `src/durable.rs` and their docs.
- **Tests go through the seam too.** Gremlin tests may use Namespace;
  supervisor tests use Gremlin operations and `gremlin::Attempt`.
  Selected-backing tests use `StateStore`. Physical setup and fault injection
  that need the filesystem stay in `gremlins-state` behind test-support hooks
  keyed by run ID and attempt key, never paths.

## Checkpoint summaries

Every checkpoint publication carries an opaque JSON summary, readable without
the checkpoint payload. Namespace lists sorted keys holding checkpoints, not
run metadata. Gremlin owns the meaning and projection of checkpoint `project`,
`finished` and `closed` into summaries, latest-attempt selection and listing
filters. Storage interprets none of these fields.
