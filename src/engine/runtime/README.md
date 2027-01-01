# Runtime v2 foundation

This directory is the event-driven, process-sharded foundation for the lane
architecture. `dio.runtime` is built and tested alongside the engine and is
the production path for supervised asset domains.

## Implemented primitives

- `Runtime_shm` / `runtime_atomic_stubs.c` — shared `Bigarray` mappings with C11
  release/acquire atomics and bounds-checked byte copies. No OCaml pointers are
  stored in shared memory.
- `Runtime_ring.Spsc` — single-producer/single-consumer fixed-slot ring. SPSC is
  intentional: a crashed producer cannot reserve a slot and wedge later
  producers.
- `Runtime_ring.Swmr` — single-writer/multi-reader market-data ring with
  overwrite and explicit `lapped` detection for reader resynchronization.
- `Runtime_codec` / `Runtime_protocol` — bounds-checked versioned binary
  encoding for intents, order events, task events, effects and state envelopes.
- `Runtime_scheduler` — explicit-state task runtime. A task exposes `step` over
  serializable state and returns effects plus a wait descriptor; there is no
  continuation stack to capture. The scheduler owns readiness, source
  subscriptions, timers, freeze/thaw, snapshot export/import and per-task fault
  containment. Parameterized task instances carry an id and config digest in
  snapshots; snapshot payloads have an enforced size budget.
- `Runtime_clock` — monotonic nanosecond clock and deadline-to-select timeout
  conversion for event-driven process loops (no wall-clock reads).
- `Runtime_outbox` — durable per-task effect outbox with intent-identity hash,
  idempotent add across owner epochs, ack and crash recovery.
- `Runtime_executor` — account-scoped executor core with ownership fences,
  effect idempotency and intent-identity conflict rejection, journaled
  pending/outcome transitions, crash recovery, venue reconciliation and
  ambiguous-intent resolution.
- `Runtime_executor_process` — executor process boundary: shared-memory rings
  for tests/forked harnesses and a framed Unix-socket service for deployed
  `dio-executor` processes, with durable-journal replay and startup
  reconciliation handshake.
- `Runtime_migration` — freeze → load → fence → activate → commit protocol with
  explicit abort, fence-failure and needs-recovery outcomes, plus
  `migrate_with_recovery` adding post-fence reconcile/warmup before activation.
- `Runtime_process` — forked lane worker processes with shared-memory
  command/response rings, pipe doorbells, monotonic timer/deadline scheduling,
  bounded command batches, synchronous RPC, worker crash detection and
  cross-process task migration (including parameterized-task loaders and
  recovery callbacks).
- `Runtime_checkpoint` — atomic durable task-state checkpoints with digest and
  envelope validation.
- `Runtime_placement` — deterministic lane planning and conservative rebalance
  suggestions (hysteresis, cooldown, move budget, `no_migrate`).

## Asset runtime and production wiring

`src/engine/asset_runtime` (`dio.asset_runtime`) provides the typed, versioned,
deterministic asset task, codec, event/effect boundary, outbox and
executor-driven restore path with state-restore and crash-replay tests. See its
README for the module/state contract.

The production path is `Asset_lane_controller` (one controller thread + bounded
lane worker processes over `Runtime_process` socket transport; shared-lane
packing via `Runtime_placement`, live migration via
`Runtime_process.migrate_workers_with_recovery`), with runtime directories,
outboxes and checkpoints owned by the controller:

- `Domain_spawner` starts the lane controller; no per-asset `Domain.spawn` or
  CPU pinning. Lane worker executables (`dio-lane`) host event-driven task
  schedulers, and the controller receives producer wakes through a v2 mailbox
  hook with explicit runtime deadlines.
- `Asset_venue_feed` normalizes real venue stores/rings (book, balance,
  funding, position, oracle, executions) into per-source SWMR rings consumed by
  `Asset_feed`, with venue rules in `Asset_venue_rules`.
- `Asset_executor_service` spawns the separate `dio-executor` executable
  (`bin/executor.ml`) via `Unix.create_process`; effects cross the process
  boundary through framed executor records and the durable journal/outbox.
- `Asset_orchestration` builds task configs for grid, overlay/carry controller,
  native and file-bound strategies, including inventory legs and strategy-file
  initial state; `Asset_persistence` seeds/mirrors accumulation, sell-level and
  overlay stores.
- Frozen golden pre-cutover traces live under
  `test/engine/asset_runtime/fixtures/asset_golden`; the offline golden test
  harness replays them through the v2 task with restart/reconnect injection.
  Production binaries contain no shadow runner or trace-replay path.
