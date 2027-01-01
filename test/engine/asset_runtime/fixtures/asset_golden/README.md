# Frozen golden asset traces

These files are immutable PREFIXES of recorded production `Strategy_trace`
streams emitted by the pre-cutover worker. They are the
golden reference for the event-driven v2 task in CI (`test_asset_golden`).

- `hyperliquid_BTC_USDC.run1.json` — Hyperliquid BTC/USDC grid, 12 cycles.
- `alpaca_BOTZ.run1.json` — Alpaca BOTZ grid, 4-cycle prefix through the first
  amend (the frozen golden decisions are place + amend).
- `alpaca_LIT.run1.json` — Alpaca LIT grid, 2 cycles.
- `alpaca_REMX.run1.json` — Alpaca REMX grid, 12-cycle prefix through the first
  amend (the frozen golden decisions are place + amend).
- `kraken_XMR_USD.run1.json` — Kraken XMR/USD grid, 38 cycles.

Do not regenerate these files from the v2 engine: their value is that the
expected `emitted` observations were recorded independently of the code under
test. The test replays them both normally and with encoded/decoded restart and
feed-reconnect injection.

## Strategy-family golden decisions

`families/*.json` freeze per-step normalized task events and expected emitted
decisions for the non-grid families and risk inputs:

- `overlay_funding_cycles.json` — overlay funding gate, hedge entry and ROI close.
- `carry_funding_recycle.json` — carry entry on funding/basis, exit and recycled
  profit credit.
- `oracle_halt_resume.json` — oracle halt/resume gate.
- `native_program.json` / `file_bound_program.json` — actual parsed
  strategy-file program execution (guards, lets, set_gate, order_replace).
- `fng_accumulation_buffer.json` — F&G-resolved `accumulation_buffer` input
  reaches the strategy fact/guard and changes the decision.

`test_asset_golden_families` replays each step against the v2 task, checking
canonical emitted decisions, optional frozen expected state and codec
round-trips.
