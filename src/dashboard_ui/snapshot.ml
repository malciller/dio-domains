(** Typed, parse-once model of the engine dashboard snapshot.

    Decoded once per received frame; derived values (mid prices, selectable assets, pause
    state) are computed once rather than per module. Renderers consume [t] instead of
    walking the raw Yojson tree with [|?>]. *)

open Theme

type order =
  { id : string
  ; price : float
  ; qty : float
  ; owner : string
  (** Which strategy placed the order: ["grid"], ["carry"], ["mm"], or ["other"]. Missing
      owner defaults to ["grid"] (pre-ownership frames and the grid's own sell ledger). *)
  }

type level =
  { price : float
  ; qty : float
  }

type trade =
  { price : float
  ; qty : float
  ; timestamp : float
  ; side : string
  }

type market =
  { bid : float
  ; ask : float
  ; mid : float
  ; base_asset : string
  ; quote_currency : string
  ; base_balance : float
  ; staked_balance : float
  ; tradeable_balance : float
  (** Venue-authoritative immediately-sellable base (total minus the base locked in
      resting orders, staking excluded). [None] when the venue did not report one. *)
  ; available_balance : float option
  ; quote_balance : float
  ; bids : level list
  ; asks : level list
  ; trades : trade list
  ; buy_orders : order list
  ; sell_orders : order list
  }

type oracle =
  { active : bool
  ; reason : string
  ; buy_qty : float
  ; max_drawdown_pct : float
  ; grid_interval : float
  ; d_surv : float
  ; exhaustion_price : float
  }

type perp =
  { exchange : string
  ; coin : string
  ; side : string
  ; has_position : bool
  ; qty : float
  ; abs_qty : float
  ; entry : float
  ; notional : float
  ; unrealized_pnl : float
  ; margin_used : float
  ; liquidation : float option
  ; leverage : float option
  ; mark : float
  ; oracle : float
  ; premium : float
  ; funding_apr : float
  ; account_value : float
  ; maintenance_margin : float
  ; withdrawable : float
  ; margin_ratio : float option
  ; updated_at : float
  ; buy_orders : order list
  ; sell_orders : order list
  }

(** One additional overlay long (a generic instance on its own venue). *)
type long_position =
  { long_venue : string
  ; long_coin : string
  ; long_has_position : bool
  ; long_qty : float
  ; long_entry : float
  ; long_mark : float
  ; long_notional : float
  ; long_unrealized_pnl : float
  ; long_margin_used : float
  ; long_leverage : float option
  ; long_liquidation : float option
  ; long_close_price : float option
  ; long_close_distance_pct : float option
  ; long_close_orders : order list
  }

type ladder =
  { rungs : int
  ; trail_pct : float
  ; start_ratio_pct : float
  ; max_ratio_pct : float
  }

type strategy =
  { symbol : string
  ; exchange : string
  ; type_ : string
  ; buy_price : float
  ; buy_qty : float
  ; buy_id : string
  ; sell_orders : order list
  ; sell_count : int
  ; capital_low : bool
  ; exposure_high : bool
  ; market_is_closed : bool
  ; last_buy_fill : float
  ; last_sell_fill : float
  ; grid_interval_lo : float
  ; market : market
  ; ladder : ladder option
  ; perp : perp option
  ; longs : long_position list
  ; oracle : oracle option
  }

type balance =
  { exchange : string
  ; asset : string
  ; symbol : string
  ; balance : float
  ; staked_balance : float
  ; tradeable_balance : float
  ; available_balance : float option
  ; bid : float
  ; ask : float
  ; mid : float
  ; bids : level list
  ; asks : level list
  ; sell_orders : order list
  ; sell_count : int
  (** A perp leg whose asset no longer runs a grid: a disabled ladder's short and its
      resting close still live on the venue, so the balance row renders them. *)
  ; perp : perp option
  }

type fill =
  { venue : string
  ; symbol : string
  ; side : string
  ; amount : float
  ; fill_price : float
  ; value : float
  ; timestamp : float
  }

type log_entry =
  { le_seq : int
  ; le_ts : float
  ; le_level : string
  ; le_section : string
  ; le_message : string
  }

type latency_metric =
  { p50 : float
  ; p90 : float
  ; p99 : float
  ; p999 : float
  ; samples : int
  ; union_samples : int
  ; sub_us_samples : int
  ; overflow : int
  ; max_us : float
  ; over_threshold : int
  ; executions : int
  ; executions_per_sec : float
  ; last_exec_time : float
  ; window_start : float
  ; window_end : float
  ; max_cause : string
  }

(** Samples the published percentiles were computed over. With rolling windows this is the
    union of the retained windows, so it is the only count that answers "is this p99
    meaningful?"; [samples] is the newest window alone. Frames from an engine that
    predates the field fall back to [samples]. *)
let latency_basis (m : latency_metric) =
  if m.union_samples > 0 then m.union_samples else m.samples
;;

type memory =
  { heap_mb : int
  ; live_kb : int
  ; free_kb : int
  ; space_overhead : int
  ; gc_major : int
  ; gc_minor : int
  ; compactions : int
  ; fragments : int
  ; heap_chunks : int
  }

type asset_kind =
  | Strategy of strategy
  | Balance of balance

type selectable_asset =
  { key : string
  ; display_name : string
  ; exchange : string
  ; symbol : string
  ; asset : string
  ; is_strategy : bool
  ; kind : asset_kind
  }

(** Asset-level concentration. [portfolio_pct] is cross-venue and shared by every pair
    view of the asset; [venue_pcts] is per trading venue, keyed by lowercase exchange. *)
type asset_exposure =
  { portfolio_pct : float option
  ; venue_pcts : (string * float option) list
  }

type t =
  { timestamp : float
  ; uptime_s : float
  ; fear_and_greed : float option
  ; memory : memory
  ; strategies : (string * strategy) list
  ; balances : balance list
  ; fills : fill list
  ; latencies : (string * (string * latency_metric) list) list
  ; oracle_latency : (string * latency_metric) list
  ; assets : selectable_asset list
  ; exposure : (string * asset_exposure) list
  ; logs : log_entry list
  }

let mid_of bid ask = if bid > 0.0 && ask > 0.0 then (bid +. ask) /. 2.0 else max bid ask

(** Numeric field as an option: [None] when absent or JSON [null], so callers can tell
    "the venue reported zero" from "the venue reported nothing". *)
let to_float_opt = function
  | `Float f -> Some f
  | `Int i -> Some (float_of_int i)
  | _ -> None
;;

let parse_order j =
  let price = j |?> "price" |> to_float_d 0.0 in
  let qty = j |?> "qty" |> to_float_d 0.0 in
  if price > 0.0 && qty > 0.0
  then
    Some
      { id = j |?> "id" |> to_string_d "?"
      ; price
      ; qty
      ; owner = j |?> "owner" |> to_string_d "grid"
      }
  else None
;;

let parse_orders j = j |> to_list_d |> List.filter_map parse_order

(** True for grid-owned orders. Carry orders share the pair book and must not drive the
    row's BUY @ cell or mask its capital/oracle pause. *)
let is_grid_order (o : order) = String.equal o.owner "grid"

let parse_level j =
  let price = j |?> "price" |> to_float_d 0.0 in
  let qty = j |?> "qty" |> to_float_d 0.0 in
  if price > 0.0 then Some { price; qty } else None
;;

let parse_levels j = j |> to_list_d |> List.filter_map parse_level

let parse_trade j =
  let price = j |?> "price" |> to_float_d 0.0 in
  let qty = j |?> "qty" |> to_float_d 0.0 in
  let timestamp = j |?> "timestamp" |> to_float_d 0.0 in
  let side = j |?> "side" |> to_string_d "trade" in
  if price > 0.0 then Some { price; qty; timestamp; side } else None
;;

let parse_trades j = j |> to_list_d |> List.filter_map parse_trade

let parse_market j =
  let bid = j |?> "bid" |> to_float_d 0.0 in
  let ask = j |?> "ask" |> to_float_d 0.0 in
  { bid
  ; ask
  ; mid = mid_of bid ask
  ; base_asset = j |?> "base_asset" |> to_string_d ""
  ; quote_currency = j |?> "quote_currency" |> to_string_d ""
  ; base_balance = j |?> "base_balance" |> to_float_d 0.0
  ; staked_balance = j |?> "staked_balance" |> to_float_d 0.0
  ; tradeable_balance = j |?> "tradeable_balance" |> to_float_d 0.0
  ; available_balance = j |?> "available_balance" |> to_float_opt
  ; quote_balance = j |?> "quote_balance" |> to_float_d 0.0
  ; bids = parse_levels (j |?> "bids")
  ; asks = parse_levels (j |?> "asks")
  ; trades = parse_trades (j |?> "trades")
  ; buy_orders = parse_orders (j |?> "buy_orders")
  ; sell_orders = parse_orders (j |?> "sell_orders")
  }
;;

let empty_market = parse_market `Null

let parse_oracle j =
  { active = j |?> "active" |> to_bool_d false
  ; reason = j |?> "reason" |> to_string_d ""
  ; buy_qty =
      (match j |?> "buy_qty" with
       | `Float f -> f
       | _ -> j |?> "qty" |> to_float_d 0.0)
  ; max_drawdown_pct = j |?> "max_drawdown_pct" |> to_float_d 0.0
  ; grid_interval = j |?> "grid_interval" |> to_float_d 0.0
  ; d_surv = j |?> "d_surv" |> to_float_d 0.0
  ; exhaustion_price = j |?> "exhaustion_price" |> to_float_d 0.0
  }
;;

let parse_perp j =
  let f key = j |?> key |> to_float_d 0.0 in
  let opt key = j |?> key |> to_float_opt in
  { exchange = j |?> "exchange" |> to_string_d "?"
  ; coin = j |?> "coin" |> to_string_d ""
  ; side = j |?> "side" |> to_string_d "flat"
  ; has_position = j |?> "has_position" |> to_bool_d false
  ; qty = f "qty"
  ; abs_qty = f "abs_qty"
  ; entry = f "entry"
  ; notional = f "notional"
  ; unrealized_pnl = f "unrealized_pnl"
  ; margin_used = f "margin_used"
  ; liquidation = opt "liquidation"
  ; leverage = opt "leverage"
  ; mark = f "mark"
  ; oracle = f "oracle"
  ; premium = f "premium"
  ; funding_apr = f "funding_apr"
  ; account_value = f "account_value"
  ; maintenance_margin = f "maintenance_margin"
  ; withdrawable = f "withdrawable"
  ; margin_ratio = opt "margin_ratio"
  ; updated_at = f "updated_at"
  ; buy_orders = parse_orders (j |?> "buy_orders")
  ; sell_orders = parse_orders (j |?> "sell_orders")
  }
;;

let parse_long j =
  let f key = j |?> key |> to_float_d 0.0 in
  let opt key = j |?> key |> to_float_opt in
  { long_venue = j |?> "exchange" |> to_string_d "?"
  ; long_coin = j |?> "coin" |> to_string_d "?"
  ; long_has_position = j |?> "has_position" |> to_bool_d false
  ; long_qty = f "qty"
  ; long_entry = f "entry"
  ; long_mark = f "mark"
  ; long_notional = f "notional"
  ; long_unrealized_pnl = f "unrealized_pnl"
  ; long_margin_used = f "margin_used"
  ; long_leverage = opt "leverage"
  ; long_liquidation = opt "liquidation"
  ; long_close_price = opt "close_price"
  ; long_close_distance_pct = opt "close_distance_pct"
  ; long_close_orders = parse_orders (j |?> "close_orders")
  }
;;

let parse_strategy symbol j =
  let strat = j |?> "strategy" in
  let sell_orders = parse_orders (strat |?> "sell_orders") in
  { symbol
  ; exchange = j |?> "exchange" |> to_string_d "?"
  ; type_ = strat |?> "type" |> to_string_d "?"
  ; buy_price = strat |?> "buy_price" |> to_float_d 0.0
  ; buy_qty = strat |?> "buy_qty" |> to_float_d (strat |?> "grid_qty" |> to_float_d 0.0)
  ; buy_id = strat |?> "buy_id" |> to_string_d "buy"
  ; sell_orders
  ; sell_count =
      (let sc = strat |?> "sell_count" |> to_int_d 0 in
       if sc > 0 then sc else List.length sell_orders)
  ; capital_low = strat |?> "capital_low" |> to_bool_d false
  ; exposure_high = strat |?> "exposure_high" |> to_bool_d false
  ; market_is_closed = strat |?> "market_is_closed" |> to_bool_d false
  ; last_buy_fill = strat |?> "last_buy_fill" |> to_float_d 0.0
  ; last_sell_fill = strat |?> "last_sell_fill" |> to_float_d 0.0
  ; grid_interval_lo = j |?> "grid_interval_lo" |> to_float_d 1.0
  ; market = parse_market (j |?> "market")
  ; ladder =
      (match strat |?> "ladder" with
       | `Assoc _ as l ->
         Some
           { rungs = l |?> "rungs" |> to_int_d 0
           ; trail_pct = l |?> "trail_pct" |> to_float_d 0.0
           ; start_ratio_pct = l |?> "start_ratio_pct" |> to_float_d 0.0
           ; max_ratio_pct = l |?> "max_ratio_pct" |> to_float_d 0.0
           }
       | _ -> None)
  ; perp =
      (match j |?> "perp" with
       | `Assoc _ as p -> Some (parse_perp p)
       | _ -> None)
  ; longs =
      (match j |?> "longs" with
       | `List items ->
         List.filter_map
           (fun x ->
             match x with
             | `Assoc _ -> Some (parse_long x)
             | _ -> None)
           items
       | _ -> [])
  ; oracle =
      (match j |?> "oracle" with
       | `Assoc _ as o -> Some (parse_oracle o)
       | _ -> None)
  }
;;

let parse_balance j =
  let bid = j |?> "bid" |> to_float_d 0.0 in
  let ask = j |?> "ask" |> to_float_d 0.0 in
  let asset = j |?> "asset" |> to_string_d "?" in
  let sell_orders = parse_orders (j |?> "sell_orders") in
  { exchange = j |?> "exchange" |> to_string_d "?"
  ; asset
  ; symbol = j |?> "symbol" |> to_string_d asset
  ; balance = j |?> "balance" |> to_float_d 0.0
  ; staked_balance = j |?> "staked_balance" |> to_float_d 0.0
  ; tradeable_balance = j |?> "tradeable_balance" |> to_float_d 0.0
  ; available_balance = j |?> "available_balance" |> to_float_opt
  ; bid
  ; ask
  ; mid = mid_of bid ask
  ; bids = parse_levels (j |?> "bids")
  ; asks = parse_levels (j |?> "asks")
  ; sell_orders
  ; sell_count =
      (let sc = j |?> "sell_count" |> to_int_d 0 in
       if sc > 0 then sc else List.length sell_orders)
  ; perp =
      (match j |?> "perp" with
       | `Assoc _ as p -> Some (parse_perp p)
       | _ -> None)
  }
;;

let parse_fill j =
  { venue = j |?> "venue" |> to_string_d "?"
  ; symbol = j |?> "symbol" |> to_string_d "?"
  ; side = j |?> "side" |> to_string_d "?"
  ; amount = j |?> "amount" |> to_float_d 0.0
  ; fill_price = j |?> "fill_price" |> to_float_d 0.0
  ; value = j |?> "value" |> to_float_d 0.0
  ; timestamp = j |?> "timestamp" |> to_float_d 0.0
  }
;;

let parse_log_entry j =
  { le_seq = j |?> "seq" |> to_int_d 0
  ; le_ts = j |?> "ts" |> to_float_d 0.0
  ; le_level = j |?> "level" |> to_string_d "INFO"
  ; le_section = j |?> "section" |> to_string_d ""
  ; le_message = j |?> "message" |> to_string_d ""
  }
;;

(** The frame kind: "log" for a fast delta, "snapshot" (or absent) for a full state. *)
let frame_type j = j |?> "type" |> to_string_d "snapshot"

(** A [type="log"] delta frame: the new records and the newest id. *)
let parse_log_frame j =
  let entries = j |?> "entries" |> to_list_d |> List.map parse_log_entry in
  j |?> "seq" |> to_int_d 0, entries
;;

let parse_latency_metric j =
  { p50 = j |?> "p50" |> to_float_d 0.0
  ; p90 = j |?> "p90" |> to_float_d 0.0
  ; p99 = j |?> "p99" |> to_float_d 0.0
  ; p999 = j |?> "p999" |> to_float_d 0.0
  ; samples = j |?> "samples" |> to_int_d 0
  ; union_samples = j |?> "union_samples" |> to_int_d 0
  ; sub_us_samples = j |?> "sub_us_samples" |> to_int_d 0
  ; overflow = j |?> "overflow" |> to_int_d 0
  ; max_us = j |?> "max_us" |> to_float_d 0.0
  ; over_threshold = j |?> "over_threshold" |> to_int_d 0
  ; executions = j |?> "executions" |> to_int_d 0
  ; executions_per_sec = j |?> "executions_per_sec" |> to_float_d 0.0
  ; last_exec_time = j |?> "last_exec_time" |> to_float_d 0.0
  ; window_start = j |?> "window_start" |> to_float_d 0.0
  ; window_end = j |?> "window_end" |> to_float_d 0.0
  ; max_cause = j |?> "max_cause" |> to_string_d ""
  }
;;

let parse_latency_map j =
  match j with
  | `Assoc l -> List.map (fun (label, m) -> label, parse_latency_metric m) l
  | _ -> []
;;

let base_asset_key s =
  let base =
    match String.index_opt s '/' with
    | Some i -> String.sub s 0 i
    | None -> s
  in
  String.uppercase_ascii (String.trim base)
;;

let parse_asset_exposure j =
  let portfolio_pct = j |?> "portfolio_pct" |> to_float_opt in
  let venue_pcts =
    match j |?> "venues" with
    | `Assoc l ->
      List.map
        (fun (exchange, pct) ->
          String.lowercase_ascii (String.trim exchange), to_float_opt pct)
        l
    | _ -> []
  in
  { portfolio_pct; venue_pcts }
;;

let parse_exposure_map j =
  match j with
  | `Assoc l ->
    List.map (fun (asset, e) -> base_asset_key asset, parse_asset_exposure e) l
  | _ -> []
;;

let parse_memory j =
  { heap_mb = j |?> "heap_mb" |> to_int_d 0
  ; live_kb = j |?> "live_kb" |> to_int_d 0
  ; free_kb = j |?> "free_kb" |> to_int_d 0
  ; space_overhead = j |?> "space_overhead" |> to_int_d 80
  ; gc_major = j |?> "gc_major" |> to_int_d 0
  ; gc_minor = j |?> "gc_minor" |> to_int_d 0
  ; compactions = j |?> "compactions" |> to_int_d 0
  ; fragments = j |?> "fragments" |> to_int_d 0
  ; heap_chunks = j |?> "heap_chunks" |> to_int_d 0
  }
;;

(* -------------------------------------------------------------------------- *)
(* Pause state and selectable-asset derivation *)
(* -------------------------------------------------------------------------- *)

(** [true] iff the capital oracle's decision for this strategy is INACTIVE
    (oracle-paused); [false] when absent. *)
let oracle_inactive (s : strategy) =
  match s.oracle with
  | Some o -> not o.active
  | None -> false
;;

(** Paused if the oracle is INACTIVE, [capital_low] or [exposure_high] is set, or the
    market is closed. A resting buy overrides the capital/exposure/oracle gates (already
    placed and funded), leaving only [market_is_closed] to pause it. *)
let strategy_paused (s : strategy) =
  let has_resting_buy =
    s.buy_price > 0.0 || List.exists is_grid_order s.market.buy_orders
  in
  if has_resting_buy
  then s.market_is_closed
  else oracle_inactive s || s.capital_low || s.exposure_high || s.market_is_closed
;;

let quote_assets = [ "USD"; "USDC"; "USDT"; "ZUSD"; "USDe" ]
let is_quote_asset a = List.mem a quote_assets

(** A balance row carrying the perp leg already shown on a strategy row is a duplicate
    synthetic row, e.g. QQQ's hedge on hyperliquid xyz:XYZ100. Match on the perp identity
    rather than the ticker so a differently named hedge groups with its parent grid. *)
let balance_matches_strategy_perp ~strategies (b : balance) =
  match b.perp with
  | None -> false
  | Some bp ->
    List.exists
      (fun (_, (s : strategy)) ->
        match s.perp with
        | Some sp ->
          String.equal
            (String.lowercase_ascii (String.trim sp.exchange))
            (String.lowercase_ascii (String.trim bp.exchange))
          && String.equal sp.coin bp.coin
        | None -> false)
      strategies

let selectable_assets ~strategies ~balances =
  let active_strats, paused_strats =
    List.partition (fun (_symbol, s) -> not (strategy_paused s)) strategies
  in
  let strat_keys =
    List.map
      (fun (_sym, s) ->
        let base = if s.market.base_asset = "" then s.symbol else s.market.base_asset in
        (s.exchange, s.symbol), (s.exchange, base))
      strategies
  in
  let is_strat_asset (b : balance) =
    List.exists
      (fun ((ex1, s1), (ex2, b2)) ->
        (ex1 = b.exchange && (s1 = b.symbol || s1 = b.asset))
        || (ex2 = b.exchange && b2 = b.asset))
      strat_keys
  in
  let valid_balances =
    List.filter
      (fun (b : balance) ->
        b.balance > 0.0
        && (not (is_strat_asset b))
        && not (balance_matches_strategy_perp ~strategies b))
      balances
  in
  let inactive_jsons =
    List.filter (fun (b : balance) -> not (is_quote_asset b.asset)) valid_balances
  in
  let mk_strategy_item (sym, s) =
    let base = if s.market.base_asset = "" then sym else s.market.base_asset in
    { key = "strat:" ^ s.exchange ^ ":" ^ sym
    ; display_name = Printf.sprintf "%s (%s)" sym (exch_tag_of s.exchange)
    ; exchange = s.exchange
    ; symbol = sym
    ; asset = base
    ; is_strategy = true
    ; kind = Strategy s
    }
  in
  let active_items = List.map mk_strategy_item active_strats in
  let paused_items = List.map mk_strategy_item paused_strats in
  let inactive_items =
    List.map
      (fun (b : balance) ->
        { key = "bal:" ^ b.exchange ^ ":" ^ b.asset
        ; display_name = Printf.sprintf "%s (%s)" b.asset (exch_tag_of b.exchange)
        ; exchange = b.exchange
        ; symbol = b.symbol
        ; asset = b.asset
        ; is_strategy = false
        ; kind = Balance b
        })
      inactive_jsons
  in
  active_items @ paused_items @ inactive_items
;;

let of_json json =
  let strategies =
    match json |?> "strategies" with
    | `Assoc l -> List.map (fun (sym, j) -> sym, parse_strategy sym j) l
    | _ -> []
  in
  let balances = json |?> "all_balances" |> to_list_d |> List.map parse_balance in
  let fills = json |?> "recent_fills" |> to_list_d |> List.map parse_fill in
  let latencies =
    match json |?> "latencies" with
    | `Assoc l -> List.map (fun (sym, j) -> sym, parse_latency_map j) l
    | _ -> []
  in
  let oracle_latency =
    match json |?> "oracle_latency" with
    | `Assoc l -> List.map (fun (label, m) -> label, parse_latency_metric m) l
    | _ -> []
  in
  let logs = json |?> "logs" |> to_list_d |> List.map parse_log_entry in
  let memory = parse_memory (json |?> "memory") in
  let timestamp = json |?> "timestamp" |> to_float_d 0.0 in
  let uptime_s = json |?> "uptime_s" |> to_float_d 0.0 in
  let fear_and_greed =
    match json |?> "fear_and_greed" with
    | `Float f -> Some f
    | `Int i -> Some (float_of_int i)
    | _ -> None
  in
  let assets = selectable_assets ~strategies ~balances in
  let exposure = parse_exposure_map (json |?> "exposure") in
  { timestamp
  ; uptime_s
  ; fear_and_greed
  ; memory
  ; strategies
  ; balances
  ; fills
  ; latencies
  ; oracle_latency
  ; assets
  ; exposure
  ; logs
  }
;;

(** Current (venue %, portfolio %) for the asset shown on a view. The portfolio leg is
    looked up by base asset (shared across BTC/* pairs and venues); the venue leg is
    looked up by trading venue, so a Hyperliquid/Kraken split keeps its own numbers. *)
let exposure_for (s : t) ~asset ~exchange =
  match List.assoc_opt (base_asset_key asset) s.exposure with
  | None -> None, None
  | Some e ->
    let key = String.lowercase_ascii (String.trim exchange) in
    let venue_pct =
      match List.assoc_opt key e.venue_pcts with
      | Some pct -> pct
      | None -> None
    in
    venue_pct, e.portfolio_pct
;;
