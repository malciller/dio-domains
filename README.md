# dio-domains

dio is an OCaml 5 trading engine built for high-frequency trading. Strategies
are authored and extended through a scripting configuration. The engine loads a
strategy, validates it, and runs it over a library of registered actions. The
bundled strategy is Jacobs Ladder, a grid that buys dips and sells into
reversals. It runs against Kraken, Hyperliquid, Lighter, Interactive Brokers,
and Alpaca. Lighter requires the optional prebuilt signer library: the published
default container image omits it; build with
`--build-arg INCLUDE_LIGHTER_SIGNER=1` (or mount the library and set
`LIGHTER_SIGNER_LIB_PATH`) before trading Lighter. Kraken accounts can run either workflow the account tier allows: the
WebSocket API (`standard`, the default) or a Unified FIX 4.4 session
(`enterprise`, institutional). Both trade identically; only the order-entry
transport differs.

Each traded asset runs in its own OCaml domain. Order intents go through a
lock-free executor, and market data arrives on lock-free ring buffers. A
capital-survival oracle sizes each position from the asset's drawdown history
over a configurable lookback window. A terminal dashboard connects to the running
engine over a Unix domain socket, with latency and log views and an alert popup
for warnings and errors.

[![ci](https://github.com/malciller/dio-domains/actions/workflows/ci.yml/badge.svg)](https://github.com/malciller/dio-domains/actions/workflows/ci.yml)
[![release](https://img.shields.io/github/v/release/malciller/dio-domains)](https://github.com/malciller/dio-domains/releases)
[![stars](https://img.shields.io/github/stars/malciller/dio-domains?style=social&label=Star)](https://github.com/malciller/dio-domains/stargazers)
[![docker pulls](https://img.shields.io/docker/pulls/malciller/dio-domains)](https://hub.docker.com/r/malciller/dio-domains)
[![license](https://img.shields.io/github/license/malciller/dio-domains)](LICENSE)


> dio trades real money and ships without warranty. Test on a testnet before
> risking capital.

![dio terminal dashboard](.github/assets/dio-dashboard.gif)

## Quick start

The [deployment guide](https://diophantsolutions.com/dio/DEPLOYMENT/) has the
full walkthrough. Create a working directory, pull the image, extract the
starter files, then fill in `config.json` and `.env`.

The image contains the example config, env template, and compose file:

```sh
IMAGE=ghcr.io/malciller/dio-domains:latest
docker pull $IMAGE
docker run --rm -v "$PWD:/out" --entrypoint cp $IMAGE /usr/share/doc/dio/config.example.json /out/config.json
docker run --rm -v "$PWD:/out" --entrypoint cp $IMAGE /usr/share/doc/dio/.env.example /out/.env
docker run --rm -v "$PWD:/out" --entrypoint cp $IMAGE /usr/share/doc/dio/compose.yaml /out/compose.yaml

docker compose up -d                 # start the engine
docker compose run --rm dashboard    # attach the dashboard (Ctrl-p Ctrl-q to detach)
```

The image is published to GitHub Container Registry
(`ghcr.io/malciller/dio-domains`) and Docker Hub (`malciller/dio-domains`). The
commands use GHCR. Substitute the Docker Hub name to use that registry.

The published image targets `linux/amd64` and runs under emulation on Apple
Silicon. The engine reads `config.json` and `.env` from the working directory and
writes state to the `dio-data` volume.

## Configuration

`config.json` is read from the working directory. It is JSONC: `//` and
`/* */` comments, trailing commas, and a UTF-8 BOM are accepted. The schema is
strict; an unknown key stops startup rather than silently trading something
else. Once a configuration has loaded, transient reads, JSON syntax failures,
and schema violations on hot reload retain the last known good configuration
and log the problem; startup still fails fast without a good configuration.

Trading is grouped by asset. `trading.defaults` holds what is shared and
`trading.assets` declares each asset's primary strategy, overlay, and
balance-only inventory legs:

```json
"trading": {
  "defaults": {
    "strategy": {
      "hyperliquid": { "name": "jacobs_ladder", "sell_mult": "0.98" }
    },
    "overlay": { "flow_short": { "exchange": "hyperliquid" } },
    "oracle": { "target_survival": 0.95, "qty_cap_mult": 1.5 }
  },
  "assets": [
    {
      "asset": "BTC",
      "oracle": { "target_survival": 0.65 },
      "strategy": {
        "exchange": "hyperliquid",
        "symbol": "BTC/USDC",
        "qty": "0.0003"
      },
      "overlay": [
        {
          "name": "flow_short",
          "inventory": [{ "exchange": "kraken", "symbol": "BTC/USD" }]
        }
      ]
    }
  ]
}
```

- `defaults.strategy.<exchange>` merges into each asset's `strategy` section for
  that venue; `defaults.overlay.<name>` merges into the matching overlay.
  Objects merge key by key; a list or scalar replaces the default.
  `defaults.oracle` sets the global oracle knobs.
- `strategy.qty` is the grid's base order size. Set it to `"min"` (or `"n(min)"`,
  n ≥ 1) to trade the venue's minimum placeable size times n: the base-quantity
  floor or the quote-notional floor at the order's own price, ceiled to the lot,
  re-checked when each order is built. Set it to `"n + min"` (or `"min + n"`,
  n > 0) to trade that minimum plus n units of the quote currency at the order's
  own price, e.g. `"1 + min"` is the minimum notional plus 1 USDC. Overlays size
  against their own venue's minimum (plus the same quote addition for the
  `"n + min"` forms) instead of inheriting the owner's base size.
- In the grouped layout the strategy file name is `strategy.name`. The legacy
  flat `trading` array is still accepted; there the file name is `strategy`.
- `overlay` takes a list of instances. Engine behaviour comes from the strategy
  file's `capabilities:` header, so the configured name is only a key for
  params, state, and persistence.
- An asset needs a `strategy`, an `overlay`, or both. An `oracle` override
  requires a `strategy`, because overrides are keyed by its symbol.
- `overlay.inventory` adds balance-only legs to the same hedge.
- Fees are never assumed. Recognized venues resolve them at startup; a custom
  exchange must set both `maker_fee` and `taker_fee`.

The full key reference is the
[configuration guide](https://diophantsolutions.com/dio/CONFIGURATION/); the
[deployment guide](https://diophantsolutions.com/dio/DEPLOYMENT/) covers the
container walkthrough.

## Executables

| Executable | Function |
| --- | --- |
| `dio` | The engine. Trades the instruments in `config.json`. |
| `dio-dashboard` | Terminal UI. Connects to a running engine over the Unix domain socket. Latency and log views (press `v`), and an alert popup for warnings and errors. |
| `dio-oracle` | Runs the sizing pipeline offline and prints the decision surface. |

## Repository layout

| Path | Contents |
| --- | --- |
| `src/engine/` | Trading core: config, domain spawner, order executor, strategies, oracle, supervisor, persistence, concurrency, logging, latency profiling. |
| `src/integrations/` | First-party adapters to external services: `venues/` (Kraken, Hyperliquid, Lighter, IBKR, Alpaca), `market_data/` (Yahoo, CoinMarketCap), `notify/` (Discord), and `transport/` (client WebSocket connection). Venues with more than one account workflow split it into subdirectories: `venues/kraken/` keeps the connector surface at the root, `retail/` holds the WebSocket workflow and `enterprise/` the FIX one. |
| `src/dashboard_ui/` | Terminal dashboard renderer. |
| `src/foundation/` | Internally owned support libraries, grouped by capability. Public names are `dio.*` (for example `dio.lwt`, `dio.cohttp`); see [`src/foundation/README.md`](src/foundation/README.md). |
| `native/` | Prebuilt native binaries that are not built from source here (the Lighter signer), with checksums in `native/SHA256SUMS`. |
| `licenses/` | Third-party notices and provenance, including the native-library licenses. |
| `bin/` | The `dio`, `dio-dashboard`, and `dio-oracle` executables. |
| `scripts/` | Operational shell scripts: the dashboard client (`dio-dash.sh`) and the container entrypoint/sidecar launchers. |
| `test/` | Test suites mirroring `src/`. |
| `strategies/` | Strategy scripts loaded by name from `config.json`. |
| `editors/` | Editor support for the strategy language: VS Code (`vscode-strategy`), Zed (`zed-strategy`), and the shared tree-sitter grammar. |

## Performance

dio targets high-frequency trading. Trading domains pin to performance cores,
background work stays on efficiency cores, and real-time `SCHED_FIFO` priority is
available through `DIO_TRADING_RT_PRIO` on a dedicated host. The strategy
interpreter resolves action handlers at load, prewarms guards, and hoists
per-cycle closures out of the steady state. The OxCaml flambda2 build uses
`local_` allocation mode, and CI fails on a compiler `Alert` emitted while
building and running the test suite.

Latency and allocation are observable through every phase of the cycle:

- A histogram profiler reports p50, p90, p95, p99, and p999, with a nanosecond
  tier for sub-microsecond samples. Every per-cycle stage profiles at 1us
  resolution, and the dashboard shows the sample count behind each percentile:
  below 1000 samples a p999 is arithmetically the window maximum, so it is not
  drawn. Samples beyond the histogram ceiling are counted and flagged.
- The cycle is tiled end to end (BOOK, EVENTS, GATE, PREP, STRATEGY), so the
  region between the book read and the strategy call is attributed instead of
  inflating TOTAL beyond the sum of its segments. Wake latency (producer signal
  to domain resume) is profiled on its own, since no cycle span covers it.
- A busy-spin canary detects process-wide stop-the-world pauses and scheduler
  descheduling that per-domain GC counters miss.
- Per-cycle GC counters attribute a spike to collector activity or to CPU work.
- Window publication (histogram fold, percentile scan, spike log) runs on a
  dedicated background domain: a trading domain only closes its window, so
  observation never runs inside the cycle it measures.
- A latency journal appends every published window to JSONL, so a regression can
  be found and compared after the fact instead of only watched live. See the
  [latency journal guide](https://diophantsolutions.com/dio/LATENCY/).

## Dependencies

Every OCaml library used by the engine, exchange adapters, dashboard and tests
is built from source in [`src/foundation/`](src/foundation/README.md). No OCaml library is
taken from opam. Each foundation library has a `dio.*` public name (`dio.lwt`,
`dio.cohttp`, …), so a dune stanza never looks like an upstream dependency.
OpenSSL, libsecp256k1 and jemalloc remain system/native libraries, and the
OxCaml compiler and Dune remain toolchain dependencies. [`src/foundation/README.md`](src/foundation/README.md)
describes the layout and ownership rules;
[`licenses/THIRD_PARTY_LICENSES`](licenses/THIRD_PARTY_LICENSES) carries the
provenance and native-library notices.

## Strategy files

Each entry in `config.json` names a strategy, for example
`"strategy": "jacobs_ladder"`. The engine loads `strategies/<name>.strategy`
(or its compiled `.json` form), validates it, and compiles it to its internal
step/action representation at startup. The script is a small dotted language.

```
when book.updates:
  skip.nan.price:
    if $platform.price.nan:
      stop
```

`dio strategy validate <file>` checks a strategy statically.
`dio strategy compile <file.strategy>` emits its JSON form.
`dio strategy diff <a> <b>` compares two recorded traces.
`dio strategy lsp` serves the language server the editor extension talks to.
The frozen golden trace corpus is replayed by the offline asset test suite
(`test/engine/asset_runtime`).

The [strategy script guide](https://diophantsolutions.com/dio/STRATEGY/)
documents the language and the action vocabulary.

## Documentation

All documentation lives at **<https://diophantsolutions.com/dio/>**:
[deployment](https://diophantsolutions.com/dio/DEPLOYMENT/),
[configuration](https://diophantsolutions.com/dio/CONFIGURATION/),
[strategy scripts](https://diophantsolutions.com/dio/STRATEGY/),
[capital oracle](https://diophantsolutions.com/dio/ORACLE/),
[latency journal](https://diophantsolutions.com/dio/LATENCY/),
[risk and terms](https://diophantsolutions.com/dio/RISK/), and the
[specification](https://diophantsolutions.com/dio/SPEC/).

## Support

Bug reports and feature requests go through GitHub issues:
<https://github.com/malciller/dio-domains/issues>. Do not paste API keys or other
secrets into an issue.

## License

MIT. See [LICENSE](LICENSE).
