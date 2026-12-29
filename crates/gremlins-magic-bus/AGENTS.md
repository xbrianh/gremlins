# gremlins-magic-bus — agent orientation

`gremlins-magic-bus` is a domain-agnostic, stateless live fan-out event registry.
It routes
`DispatchEvent<P>` values to subscribers based on segment-aware `CorrId` prefix
matching, using the delivery primitive implied by each subscriber's
`DeliveryPolicy`.

Domain payloads and global wiring live in `gremlins::events`, which instantiates
`Bus<EventKind>` and exposes emitters and subscription helpers. This crate knows
only generic payloads; it owns no domain events, global singleton, log forwarding,
token accounting, or socket helpers.

## Design principles

These principles govern every use of the bus in the gremlins codebase:

1. **The core is generic; global policy belongs to the application.** Independent
   `Bus<P>` instances are supported. Gremlins uses one process-wide
   `Bus<EventKind>` through `gremlins::events` free functions. Its `init_bus()`
   only constructs the bus; starting background consumers is explicit.

2. **Messages are sent at their point of origin.** No aggregation on the
   sender side. No closures, no re-emit, no message handling logic. The
   only infrastructure a sender needs is the correlation id prefix
   (`CorrId`) to tag events with their run identity:

   ```rust
   // In the agent loop, when a tool result arrives:
   emit_run_event_async(&state.message_prefix, EventKind::ToolResult { … }).await;

   // In stream_consume, when a text delta arrives:
   emit_run_event_async(&state.message_prefix, EventKind::StreamChunk { … }).await;

   // In turn_flow, when a turn completes:
   emit_run_event_async(&state.message_prefix, EventKind::TurnComplete { … }).await;
   ```

   Each `emit` call is a single fire-and-forget (or fire-and-await)
   operation at the exact point where the event naturally occurs. The
   sender never collects events into a buffer for later delivery, never
   wraps emit calls in a helper that batches them, and never inspects the
   event after emitting it.

3. **Consumer-specific aggregation is performed on the receiver side.** Subscribers
   join, filter, buffer, and fold events according to their own needs.
   The sender should never batch, debounce, or collect events for a
   specific consumer — that is the subscriber's responsibility.

   Internal event consumers subscribe and drain events independently of
   viewer watches. `subscribe_run_backpressured` provides bounded delivery
   for internal consumers; it is not a chat-supervisor front-end forwarding
   contract. Each viewer watch uses independent lag-tolerant delivery: a
   stalled viewer lags rather than backpressuring the producer. Front-end
   delivery is not guaranteed lossless. The agent loop has no knowledge
   that a viewer exists.

Never pass closures down a call chain to accumulate events for a consumer:
that is aggregation on the sender side. Emit at the origin and let the consumer
subscribe.

## Module layout

| File | Contents |
|---|---|
| `lib.rs` | Module declarations and the crate's public re-exports |
| `bus.rs` | `Bus<P>` — live fan-out registry, subscription filtering, sequence stamping, and serialized routing |
| `corr_id.rs` | `CorrId` and `HIERARCHY_SEPARATOR` — exclusive daemon root or lifecycle identity, prefix matching, tagged string form + parser |
| `event.rs` | `DispatchEvent<P>`, `EventContext`, and `Timestamp` — the typed envelope and optional descriptive metadata |
| `policy.rs` | `DeliveryPolicy` and `SubscriberRegistration` — delivery semantics |
| `receiver.rs` | `ReceiverHalf<P>`, `Recv<P>`, `TryRecvError` — the half a subscriber polls |
| `subscriber.rs` | `Subscriber<P>` handle and `SubscriberMailbox<P>` — producer side + channel construction |

Public surface (re-exported from `lib.rs`): `Bus`, `CorrId`, `ParseCorrIdError`,
`HIERARCHY_SEPARATOR`, `DispatchEvent`, `EventContext`, `Timestamp`,
`DeliveryPolicy`, `SubscriberRegistration`,
`ReceiverHalf`, `Recv`, `TryRecvError`, `Subscriber`, and `SubscriberError`.
Connection helpers (`SharedWriter`, `ConnectionGuard`) live in
`gremlins::executor::supervisor::connection`; Unix-domain socket and daemon-lock
helpers live in `gremlins::executor::socket`, not this crate.

## Key concepts

### Correlation ids

A `CorrId` names a point in the gremlin lifecycle:

```text
run -> stage -> task -> launch -> turn -> tool
```

- Every field is optional; the empty `CorrId::new()` matches everything.
- Prefix matching is **segment-aware, not string-based**: `r:ab` must not match
  `r:abc`. A `None` prefix field is a wildcard for that segment only.
- Run, stage, and task filters match the same value or descendants at `.`
  boundaries (`HIERARCHY_SEPARATOR`): `parent` matches `parent.child`, but not
  `parentish` or `parent:child`. Colons are opaque; other fields match exactly.
- A daemon root identifies a daemon independently of the run lifecycle and is
  exclusive with every other segment. Builders panic on mixed roots; parsing
  rejects them with `ParseCorrIdError::MixedDaemonRoot`. Daemon filters match
  exactly, including dots.
- `with_stage_run_id(impl Into<String>)` sets an optional opaque stage-run id;
  `stage_run_id() -> Option<&str>` borrows it. Colons have no hierarchy meaning
  in stage-run ids. An omitted stage-run filter is a wildcard, including for
  events without a stage-run id. A set filter requires an exact value.
  This field is routing metadata only; the bus does not attribute events at
  registration or dequeue time.
- Stage-type metadata semantics are canonical in
  [`corr_id.rs`, “Stage type”](src/corr_id.rs). Keep that documentation authoritative
  rather than duplicating the contract here or in other bus modules.
- A daemon root renders as `d:<daemon>`. Otherwise the tagged string form is
  `r:<run>:s:<stage>:k:<task>:l:<launch>:t:<turn>:c:<tool>:x:<stage_run_id>:q:<turn_token>:y:<stage_type>`,
  in that fixed order, with stage type last and unset segments omitted.
  String values may contain `:` and `\`, escaped
  as `\:` and `\\` on render, so `to_string().parse::<CorrId>()` always
  round-trips. String segments must be non-empty.
- String builders (`with_daemon`, `with_run`, `with_stage`, `with_task`,
  `with_launch`, `with_tool`, `with_stage_run_id`, `with_turn_token`,
  `with_stage_type`) panic on empty values; `try_parse` rejects
  them with `ParseCorrIdError::EmptyValue`.

### Delivery policies

`DeliveryPolicy` selects the channel primitive backing a subscriber:

| Variant | Backing channel | Producer behavior |
|---|---|---|
| `Lossless` | unbounded `mpsc` | never blocks, never drops |
| `Backpressured { bound }` | bounded `mpsc` | `emit` drops when full; `emit_async` awaits capacity |
| `LagTolerant { capacity }` | `broadcast` | drops on `Lagged`; receiver resyncs from folded state |

Bounded and lag-tolerant channels require a non-zero capacity
(`SubscriberError::ZeroCapacity` otherwise).

### Emit vs emit_async

- The bus routes events only to current subscribers. Late subscribers receive
  only subsequent emissions; consumer-owned folded state is separate from the bus.
- Both emission paths stamp a bus-local, strictly increasing `seq`, starting at
  one, under the routing mutex before correlation or predicate filtering, even
  when no subscribers match. Every recipient of an emission sees the same
  sequence and `EventContext`. Context is optional descriptive metadata and does
  not participate in correlation matching. Newly constructed events have sequence
  zero; direct subscriber sends do not assign a sequence.
- Both emission paths serialize routing and nonbackpressured mailbox enqueue
  under one state mutex. `emit` uses nonblocking sends and drops bounded delivery
  when capacity is unavailable.
- `emit_async` delivers lossless/broadcast mailboxes under the mutex, first-polls
  bounded capacity reservations there, then awaits pending reservations concurrently
  outside the mutex. Slow bounded consumers cannot delay other policies.
- Reservations enter Tokio's FIFO capacity queue in emission order. Bounded
  delivery is not an exact emission-order contract: with multiple available permits,
  task scheduling can reorder the eventual sends. Cancellation drops pending bounded
  delivery, and direct subscriber sends bypass the bus ordering contract.
  Lossless/broadcast bus delivery follows emission order under the mutex
  (broadcast may report skipped entries on overflow).
- `subscribe_filtered(registration, predicate)` routes events matching both the
  correlation prefix and predicate. The predicate runs under the state mutex;
  it must be cheap, nonblocking, and must not re-enter the bus. Direct subscriber
  sends bypass this filter.
- Global emitters in `gremlins::events` may initialize the application bus,
  but never start background tasks.

## Display and input boundary

- The bus carries display and lifecycle events, not execution input or controller
  ownership. `StageBoundary` identifies an invocation and its active lifetime.
  For stage-type semantics, see the canonical “Stage type” section in
  [`corr_id.rs`](src/corr_id.rs).
- Passive `watch` consumes this output. Exact input is resolved separately by
  `gremlins::executor::supervisor::input`, which claims the live execution inbox;
  bus subscription does not authorize input.

## Invariants

- **No I/O or awaits under the state mutex.** Subscription registration, routing,
  filtering, nonblocking enqueue, and the first poll of bounded capacity
  reservations happen under that lock. Capacity waits happen after unlocking.
- **Poison panics are intentional outside drop cleanup.** Registration, routing,
  and explicit unsubscription use `.expect("bus state poisoned")`. Drop-time
  unregistration recovers poisoned state so cleanup during unwinding does not
  double-panic because of poison.
- **Segment matching is exact.** Never replace `matches_prefix` with
  `str::starts_with` — that reintroduces the `r:ab` matching `r:abc` bug the
  segment parser exists to prevent.
- **Round-trip is a contract.** `CorrId`'s display/parse pair must survive
  `:` and `\` in string segments. Any change to the tag set or escaping must be
  accompanied by round-trip tests.
- **Dropping a `Subscriber` unregisters it.** Its weak reference makes drop safe
  even after the bus is gone. Explicit `Bus::unsubscribe` followed by drop is
  idempotent; already in-flight bounded deliveries may still complete.

## Usage pattern

```rust
use gremlins_magic_bus::{
    Bus, CorrId, DispatchEvent, Recv, SubscriberRegistration,
};

let bus: Bus<MyPayload> = Bus::new();
let (subscriber, mut rx) = bus
    .subscribe(SubscriberRegistration::lossless(CorrId::new().with_run("X")))
    .expect("lossless subscription cannot fail");

bus.emit(DispatchEvent::new(
    CorrId::new().with_run("X").with_stage("a"),
    MyPayload,
));

match rx.recv().await {
    Recv::Event(dispatch) => { /* dispatch.corr_id(), dispatch.kind(), dispatch.ts() */ }
    Recv::Lagged(n) => { /* resync from folded state */ }
    Recv::Closed => { /* drain and exit */ }
}
```

Keep `subscriber` alive while receiving. Dropping it unregisters the subscription;
explicit `bus.unsubscribe(&subscriber)` also removes it. After sender handles and
in-flight deliveries are released, the receiver drains buffered events and observes
`Recv::Closed`, so consumers can finish cleanly.

## How it's wired into gremlins

Global wiring lives in `gremlins::events` (`crates/gremlins/src/events/concrete.rs`):

- `init_bus()` — one-time construction only; no background tasks.
- `subscribe_all()` — the connection-forwarder subscription.

## Where to look

| You want to … | Look at |
|---|---|
| Add a new delivery semantics | `policy.rs` + `subscriber.rs::SubscriberMailbox` |
| Change how events are matched | `corr_id.rs::matches_prefix` |
| Add a field to a correlation id | `corr_id.rs` (struct, builders/accessors, FIELD_SEGMENTS tag/accessor table, parser) |
| Add an event variant | `gremlins::events::EventKind` (`crates/gremlins/src/events/event_kind.rs`) |
| Change global bus wiring | `crates/gremlins/src/events/concrete.rs` (`init_bus`, subscriptions, emitters) |
