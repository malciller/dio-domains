# Event-driven asset runtime

`dio.asset_runtime` is the pure decision/state library for one trading asset.
It depends only on `dio.runtime`; it has no Unix, exchange, logging, profiler,
or mutable-registry dependency. State is owned by one task worker thread, is
copied to the wire only while quiesced, and all external I/O arrives as
events and leaves as semantic effects.

## Modules

- `Asset_types` — instrument/task config (with config digest), phase, orders,
  durable outbox entries and the typed `Asset_types.t` state root.
- `Asset_codec` — deterministic, versioned binary state codec. Snapshots are
  bounded by `Runtime_scheduler.max_snapshot_bytes`; decode rejects schema,
  task id, config digest and invariant mismatches.
- `Asset_events` — normalized `Book`, `Balance`, `Funding`, `Position`,
  `Oracle` and durable `Seed` payloads carried in
  `Runtime_protocol.task_event`.
- `Asset_decide` — deterministic `step`: market/account event ingestion,
  duplicate/gap detection, order outcome handling, fill accounting, grid
  decisions, explicit warmup/halt/resume controls and outbox replay. Native and
  file-bound strategies execute their parsed `Strategy_file.t` program through
  `Asset_file_program`; engine phases dispatch back into the deterministic grid
  executor. No clock, RNG, I/O or global reads occur here.
- `Asset_file_program` — pure interpreter for parsed strategy-file guards, let
  bindings, state/gate updates, order replacement, quote reserve/release and
  profit credit over explicit task state/facts supplied by handlers.
- `Asset_task` — parameterized `Runtime_scheduler.PARAMETRIC_TASK` adapter.
- `Asset_driver` — worker-side boundary: durable `Runtime_outbox` mirror,
  local or out-of-process executor ops, ownership fence/idempotent dispatch,
  order-event routing, snapshot/restore with outbox replay at a new epoch.
- `Asset_feed` — SWMR ring reader and resync/lapped handling.
- `Asset_parity` / `Asset_sim` — canonical effect comparison utilities (used
  against recorded golden streams) and deterministic venue simulator.

Production adapters in `dio.engine`: `Asset_orchestration`,
`Asset_persistence`, `Asset_venue_feed`, `Asset_venue_rules`,
`Asset_executor_venue`, `Asset_executor_service`, `Asset_lane_controller`. The
in-process `Order_executor`, supervisor order loop, shadow runner and
production trace-replay code are removed; production orders flow only through
the deployed executor service. Frozen golden trace conformance lives in the
offline test suite (`test/engine/asset_runtime/fixtures/asset_golden`).

## State classes

- Durable: phase, logical time, event/order sequence watermarks, effect
  counter, strategy/grid state, anchor/position/realized PnL, accumulation
  profit/reserved base/buy lots/applied fills, pending sell levels, carry
  recycle cursor, overlay ladder index/entry, native/file-bound state map,
  order model, outbox, risk halt, config digest.
- Derived: best bid/ask and balances are rebuilt from `Book`/`Balance` events;
  `Control "warmup"` clears them and holds trading until coherent inputs arrive.
- Telemetry: none in task state; observation belongs to the worker/adapter.
- Resources: none; executor/outbox/scheduler handles live only in the driver.
