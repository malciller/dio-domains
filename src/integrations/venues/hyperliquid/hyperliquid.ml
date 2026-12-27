(** Top-level namespace for the Hyperliquid exchange integration. Re-exports signer,
    WebSocket client, actions, feeds, fees, and types. *)

(** EIP-712 typed-data signing for Hyperliquid L1 actions. *)
module Signer = Hyperliquid_signer

(** WebSocket client for authenticated and public Hyperliquid channels. *)
module Ws = Hyperliquid_ws

(** Order placement, cancellation, and modification via the exchange API. *)
module Actions = Hyperliquid_actions

(** Balance and margin state queries. *)
module Balances = Hyperliquid_balances

(** L2 orderbook snapshot and incremental update feed. *)
module Orderbook_feed = Hyperliquid_orderbook_feed

(** Fill and execution notification feed. *)
module Executions_feed = Hyperliquid_executions_feed

(** Tradable instrument metadata feed. *)
module Instruments_feed = Hyperliquid_instruments_feed

(** Fee schedule and rate queries. *)
module Get_fee = Hyperliquid_get_fee

(** Exchange module lifecycle management (init, start, stop). *)
module Module = Hyperliquid_module

(** Shared type definitions for Hyperliquid domain objects. *)
module Types = Hyperliquid_types

(** Perp funding/premium/mark/oracle feed ([activeAssetCtx]). *)
module Asset_ctx = Hyperliquid_asset_ctx

(** Perp position and margin snapshots ([webData2]). *)
module Positions = Hyperliquid_positions

module Dex_positions = Hyperliquid_dex_positions

module Funding_history = Hyperliquid_funding_history

(** Account abstraction mode ([unifiedAccount] / [portfolioMargin] / standard). *)
module Account_mode = Hyperliquid_account_mode

(** Optional engine-facing market-context and quote-reservation capabilities. *)
module Market_context = Hyperliquid_market_context

module Capital_reservation = Hyperliquid_capital_reservation

(** Oracle data-venue adapter (candles, fees, spot balances, instruments); implements
    [Exchange_intf.Oracle.S]. *)
module Hyperliquid_oracle = Hyperliquid_oracle
