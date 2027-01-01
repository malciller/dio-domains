# Strategy File Tooling Layout

This directory owns the strategy-file protocol and tooling used by the asset
runtime and `dio strategy` commands. Trading decisions execute in the
event-driven `dio.asset_runtime` task (`Asset_decide` / `Asset_file_program`);
the retired strategy decision core no longer exists.

## Commands

- `dio strategy validate <file>`: static check of a `.strategy` or `.json` file.
- `dio strategy compile <file.strategy> [-o out.json]`: lower to the AST; optionally
  emit the JSON render for inspection/diffing.
- `dio strategy diff <a> <b>`: compare two recorded traces.
- `dio strategy lsp`: minimal Language Server Protocol server over stdio
  ([Strategy_lsp](harness/strategy_lsp.ml)) driving in-editor validation.

Binding is by convention: `config.json` names a strategy, and the loader tries
`strategies/<name>.strategy`, then `.json`.

## Modules

The `dio.strategies` library is one wrapped library; `(include_subdirs
unqualified)` in `dune` keeps module identity equal to the file basename.

| Subdir | Modules | Role |
|---|---|---|
| `protocol/` | `Strategy_types`, `Strategy_sizing`, `Strategy_file`, `Strategy_script`, `Strategy_loader`, `Strategy_compile`, `Strategy_expr` | shared config value types, pure venue sizing math, strategy-file parsing/validation/expression evaluation |
| `actions/` | `Strategy_actions`, `Strategy_actions_builtin` | declarative action schema registry used by static validation |
| `platform/` | `Strategy_capital_plan`, `Fee_cache` | oracle-fed capital-plan and fee caches shared with production services |
| `harness/` | `Strategy_trace`, `Strategy_cli`, `Strategy_lsp` | trace format/comparison, CLI commands and language server |

The frozen golden trace corpus and the v2 replay conformance tests live under
`test/engine/asset_runtime/`.
