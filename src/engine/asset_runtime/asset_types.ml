(** Typed configuration and semantic state for the event-driven asset task. *)

open Dio_runtime
open Runtime_protocol

type overlay_config =
  { start_ratio_pct : float
  ; add_threshold_pct : float
  ; max_ratio_pct : float
  ; short_tp_roe : float
  ; funding_apr_threshold : float
  ; hedge_symbol : string option
  ; hedge_exchange : string option
  ; max_adds : int
  ; leverage : float
  }

type carry_config =
  { funding_apr_threshold : float
  ; basis_premium : float
  ; exit_funding_apr : float
  ; exit_basis_premium : float
  ; recycle_share : float
  ; hedge_exchange : string
  ; hedge_symbol : string
  }

type native_config =
  { strategy_file : string
  ; seed : int64
  ; qty : float
  ; grid_interval_pct : float
  }

type strategy_kind =
  | Grid
  | Overlay of overlay_config
  | Carry of carry_config
  | Native of native_config
  | File_bound of string

type config =
  { exchange : string
  ; symbol : string
  ; base_asset : string
  ; quote_asset : string
  ; qty : float
  ; grid_interval_pct : float
  ; sell_mult : float
  ; maker_fee : float
  ; taker_fee : float
  ; price_increment : float
  ; qty_increment : float
  ; min_qty : float
  ; min_notional : float
  ; max_exposure : float option
  ; accumulation_buffer : float
  ; order_timeout_ns : int64
  ; strategy : string
  ; strategy_kind : strategy_kind
  ; base_accumulation : bool
  ; sell_levels_persist : bool
  ; min_usd_balance : float
  ; inventory_legs : (string * string) list
  ; native_initial_state : (string * float) list
  ; strategy_file_source : string
  ; file_ast : Dio_strategies.Strategy_file.t option
  }

let default_overlay_config =
  { start_ratio_pct = 5.0
  ; add_threshold_pct = 2.5
  ; max_ratio_pct = 75.0
  ; short_tp_roe = 5.0
  ; funding_apr_threshold = 0.0
  ; hedge_symbol = None
  ; hedge_exchange = None
  ; max_adds = 8
  ; leverage = 1.0
  }

let default_carry_config =
  { funding_apr_threshold = 0.05
  ; basis_premium = 0.0
  ; exit_funding_apr = 0.0
  ; exit_basis_premium = -0.01
  ; recycle_share = 0.5
  ; hedge_exchange = "hyperliquid"
  ; hedge_symbol = "BTC"
  }

let default_native_config ~strategy_file =
  { strategy_file; seed = 0x9E3779B97F4A7C15L; qty = 0.001; grid_interval_pct = 1.0 }
;;

let default_config ~exchange ~symbol ~base_asset ~quote_asset =
  { exchange
  ; symbol
  ; base_asset
  ; quote_asset
  ; qty = 0.001
  ; grid_interval_pct = 1.0
  ; sell_mult = 1.0
  ; maker_fee = 0.0
  ; taker_fee = 0.0
  ; price_increment = 0.01
  ; qty_increment = 0.00001
  ; min_qty = 0.0
  ; min_notional = 0.0
  ; max_exposure = None
  ; accumulation_buffer = 1.0
  ; order_timeout_ns = 30_000_000_000L
  ; strategy = "grid"
  ; strategy_kind = Grid
  ; base_accumulation = false
  ; sell_levels_persist = false
  ; min_usd_balance = 0.0
  ; inventory_legs = []
  ; native_initial_state = []
  ; strategy_file_source = ""
  ; file_ast = None
  }
;;

let write_strategy_kind w = function
  | Grid -> Runtime_codec.write_u8 w 0
  | Overlay o ->
    Runtime_codec.write_u8 w 1;
    Runtime_codec.write_f64 w o.start_ratio_pct;
    Runtime_codec.write_f64 w o.add_threshold_pct;
    Runtime_codec.write_f64 w o.max_ratio_pct;
    Runtime_codec.write_f64 w o.short_tp_roe;
    Runtime_codec.write_f64 w o.funding_apr_threshold;
    (match o.hedge_symbol with
     | None -> Runtime_codec.write_u8 w 0
     | Some s ->
       Runtime_codec.write_u8 w 1;
       Runtime_codec.write_string w s);
    (match o.hedge_exchange with
     | None -> Runtime_codec.write_u8 w 0
     | Some s ->
       Runtime_codec.write_u8 w 1;
       Runtime_codec.write_string w s);
    Runtime_codec.write_u32 w o.max_adds;
    Runtime_codec.write_f64 w o.leverage
  | Carry c ->
    Runtime_codec.write_u8 w 2;
    Runtime_codec.write_f64 w c.funding_apr_threshold;
    Runtime_codec.write_f64 w c.basis_premium;
    Runtime_codec.write_f64 w c.exit_funding_apr;
    Runtime_codec.write_f64 w c.exit_basis_premium;
    Runtime_codec.write_f64 w c.recycle_share;
    Runtime_codec.write_string w c.hedge_exchange;
    Runtime_codec.write_string w c.hedge_symbol
  | Native n ->
    Runtime_codec.write_u8 w 3;
    Runtime_codec.write_string w n.strategy_file;
    Runtime_codec.write_i64 w n.seed;
    Runtime_codec.write_f64 w n.qty;
    Runtime_codec.write_f64 w n.grid_interval_pct
  | File_bound file ->
    Runtime_codec.write_u8 w 4;
    Runtime_codec.write_string w file
;;

let code_hash = "asset-task-v2"
let schema_version = 2

let encode_config (c : config) =
  let w = Runtime_codec.writer () in
  Runtime_codec.write_string w c.exchange;
  Runtime_codec.write_string w c.symbol;
  Runtime_codec.write_string w c.base_asset;
  Runtime_codec.write_string w c.quote_asset;
  Runtime_codec.write_f64 w c.qty;
  Runtime_codec.write_f64 w c.grid_interval_pct;
  Runtime_codec.write_f64 w c.sell_mult;
  Runtime_codec.write_f64 w c.maker_fee;
  Runtime_codec.write_f64 w c.taker_fee;
  Runtime_codec.write_f64 w c.price_increment;
  Runtime_codec.write_f64 w c.qty_increment;
  Runtime_codec.write_f64 w c.min_qty;
  Runtime_codec.write_f64 w c.min_notional;
  (match c.max_exposure with
   | None -> Runtime_codec.write_u8 w 0
   | Some v ->
     Runtime_codec.write_u8 w 1;
     Runtime_codec.write_f64 w v);
  Runtime_codec.write_f64 w c.accumulation_buffer;
  Runtime_codec.write_i64 w c.order_timeout_ns;
  Runtime_codec.write_string w c.strategy;
  write_strategy_kind w c.strategy_kind;
  Runtime_codec.write_bool w c.base_accumulation;
  Runtime_codec.write_bool w c.sell_levels_persist;
  Runtime_codec.write_f64 w c.min_usd_balance;
  Runtime_codec.write_u32 w (List.length c.inventory_legs);
  List.iter
    (fun (exchange, symbol) ->
      Runtime_codec.write_string w exchange;
      Runtime_codec.write_string w symbol)
    c.inventory_legs;
  Runtime_codec.write_u32 w (List.length c.native_initial_state);
  List.iter
    (fun (k, v) ->
      Runtime_codec.write_string w k;
      Runtime_codec.write_f64 w v)
    c.native_initial_state;
  Runtime_codec.write_string w c.strategy_file_source;
  Runtime_codec.contents w
;;

let config_digest (c : config) =
  Digest.to_hex (Digest.string (encode_config c))
;;

let decode_config raw =
  let r = Runtime_codec.reader raw in
  let exchange = Runtime_codec.read_string r in
  let symbol = Runtime_codec.read_string r in
  let base_asset = Runtime_codec.read_string r in
  let quote_asset = Runtime_codec.read_string r in
  let qty = Runtime_codec.read_f64 r in
  let grid_interval_pct = Runtime_codec.read_f64 r in
  let sell_mult = Runtime_codec.read_f64 r in
  let maker_fee = Runtime_codec.read_f64 r in
  let taker_fee = Runtime_codec.read_f64 r in
  let price_increment = Runtime_codec.read_f64 r in
  let qty_increment = Runtime_codec.read_f64 r in
  let min_qty = Runtime_codec.read_f64 r in
  let min_notional = Runtime_codec.read_f64 r in
  let max_exposure =
    match Runtime_codec.read_u8 r with
    | 0 -> None
    | 1 -> Some (Runtime_codec.read_f64 r)
    | n -> raise (Runtime_codec.Decode_error (Printf.sprintf "invalid option tag %d" n))
  in
  let accumulation_buffer = Runtime_codec.read_f64 r in
  let order_timeout_ns = Runtime_codec.read_i64 r in
  let strategy = Runtime_codec.read_string r in
  let strategy_kind =
    match Runtime_codec.read_u8 r with
    | 0 -> Grid
    | 1 ->
      let start_ratio_pct = Runtime_codec.read_f64 r in
      let add_threshold_pct = Runtime_codec.read_f64 r in
      let max_ratio_pct = Runtime_codec.read_f64 r in
      let short_tp_roe = Runtime_codec.read_f64 r in
      let funding_apr_threshold = Runtime_codec.read_f64 r in
      let read_opt_string () =
        match Runtime_codec.read_u8 r with
        | 0 -> None
        | 1 -> Some (Runtime_codec.read_string r)
        | n -> raise (Runtime_codec.Decode_error (Printf.sprintf "invalid option tag %d" n))
      in
      let hedge_symbol = read_opt_string () in
      let hedge_exchange = read_opt_string () in
      let max_adds = Runtime_codec.read_u32 r in
      let leverage = Runtime_codec.read_f64 r in
      Overlay
        { start_ratio_pct
        ; add_threshold_pct
        ; max_ratio_pct
        ; short_tp_roe
        ; funding_apr_threshold
        ; hedge_symbol
        ; hedge_exchange
        ; max_adds
        ; leverage
        }
    | 2 ->
      let funding_apr_threshold = Runtime_codec.read_f64 r in
      let basis_premium = Runtime_codec.read_f64 r in
      let exit_funding_apr = Runtime_codec.read_f64 r in
      let exit_basis_premium = Runtime_codec.read_f64 r in
      let recycle_share = Runtime_codec.read_f64 r in
      let hedge_exchange = Runtime_codec.read_string r in
      let hedge_symbol = Runtime_codec.read_string r in
      Carry
        { funding_apr_threshold
        ; basis_premium
        ; exit_funding_apr
        ; exit_basis_premium
        ; recycle_share
        ; hedge_exchange
        ; hedge_symbol
        }
    | 3 ->
      let strategy_file = Runtime_codec.read_string r in
      let seed = Runtime_codec.read_i64 r in
      let qty = Runtime_codec.read_f64 r in
      let grid_interval_pct = Runtime_codec.read_f64 r in
      Native { strategy_file; seed; qty; grid_interval_pct }
    | 4 -> File_bound (Runtime_codec.read_string r)
    | n -> raise (Runtime_codec.Decode_error (Printf.sprintf "invalid strategy kind tag %d" n))
  in
  let base_accumulation = Runtime_codec.read_bool r in
  let sell_levels_persist = Runtime_codec.read_bool r in
  let min_usd_balance = Runtime_codec.read_f64 r in
  let n_legs = Runtime_codec.read_u32 r in
  let inventory_legs =
    List.init n_legs (fun _ ->
      let exchange = Runtime_codec.read_string r in
      let symbol = Runtime_codec.read_string r in
      exchange, symbol)
  in
  let n_state = Runtime_codec.read_u32 r in
  let native_initial_state =
    List.init n_state (fun _ ->
      let k = Runtime_codec.read_string r in
      let v = Runtime_codec.read_f64 r in
      k, v)
  in
  let strategy_file_source = Runtime_codec.read_string r in
  let file_ast =
    if String.equal strategy_file_source ""
    then None
    else
      (try
         Some
           (Dio_strategies.Strategy_file.parse
              (Yojson.Basic.from_string strategy_file_source))
       with
       | _ -> None)
  in
  Runtime_codec.finish r;
  { exchange
  ; symbol
  ; base_asset
  ; quote_asset
  ; qty
  ; grid_interval_pct
  ; sell_mult
  ; maker_fee
  ; taker_fee
  ; price_increment
  ; qty_increment
  ; min_qty
  ; min_notional
  ; max_exposure
  ; accumulation_buffer
  ; order_timeout_ns
  ; strategy
  ; strategy_kind
  ; base_accumulation
  ; sell_levels_persist
  ; min_usd_balance
  ; inventory_legs
  ; native_initial_state
  ; strategy_file_source
  ; file_ast
  }
;;

type phase =
  | Warming
  | Trading
  | Halted of string

type side =
  | Buy
  | Sell

type order_status =
  | Pending_accept
  | Open
  | Cancelled
  | Filled

type order =
  { effect_id : int64
  ; venue_order_id : string option
  ; side : side
  ; mutable price : float
  ; mutable qty : float
  ; mutable remaining : float
  ; mutable status : order_status
  ; created_ns : int64
  ; mutable updated_ns : int64
  }

type outbox_entry =
  { effect_id : int64
  ; intent : intent_kind
  }

type strategy_state =
  { mutable inventory : float
  ; mutable hedge_side : side option
  ; mutable hedge_qty : float
  ; mutable overlay_anchor : float option
  ; mutable funding_apr : float
  ; mutable basis : float
  ; mutable carry_open : bool
  ; mutable carry_side : side option
  ; mutable carry_entry_price : float
  ; mutable carry_entry_funding : float
  ; mutable carry_funding_cursor : int64
  ; mutable native_armed : bool
  ; mutable native_counter : int
  ; mutable feed_marks : (string * int64) list
  ; mutable last_funding_ts : int64
  ; mutable last_position_ts : int64
  ; mutable last_buy_limit : float option
  ; mutable buy_rung_owed : bool
  ; mutable accumulated_profit : float
  ; mutable reserved_base : float
  ; mutable profit_since_skim : float
  ; mutable carry_credit_seq : int
  ; mutable recycle_seq : int
  ; mutable buy_lots : (float * float) list
  ; mutable applied_fill_ids : string list
  ; mutable sell_levels : (float * float) list
  ; mutable file_state : (string * float) list
  ; mutable overlay_add_index : int
  ; mutable overlay_entry : float
  ; mutable file_strings : (string * string) list
  ; mutable reserved_quote : float
  }

type t =
  { schema_version : int
  ; task_id : string
  ; config_digest : string
  ; mutable phase : phase
  ; mutable logical_time_ns : int64
  ; mutable rng_state : int64
  ; mutable market_seq : int64
  ; mutable account_seq : int64
  ; mutable order_event_seq : int64
  ; mutable next_effect_id : int64
  ; mutable book : (float * float * int64) option
  ; mutable balances : (float * float * int64) option
  ; mutable anchor_price : float option
  ; mutable position_base : float
  ; mutable realized_quote : float
  ; mutable open_orders : order list
  ; mutable outbox : outbox_entry list
  ; mutable risk_halted : string option
  ; mutable last_decision_ns : int64
  ; mutable last_order_ack_ns : int64 option
  ; mutable seen_control : string list
  ; mutable strat : strategy_state
  }

let fresh_strategy_state () =
  { inventory = 0.0
  ; hedge_side = None
  ; hedge_qty = 0.0
  ; overlay_anchor = None
  ; funding_apr = 0.0
  ; basis = 0.0
  ; carry_open = false
  ; carry_side = None
  ; carry_entry_price = 0.0
  ; carry_entry_funding = 0.0
  ; carry_funding_cursor = 0L
  ; native_armed = true
  ; native_counter = 0
  ; feed_marks = []
  ; last_funding_ts = 0L
  ; last_position_ts = 0L
  ; last_buy_limit = None
  ; buy_rung_owed = false
  ; accumulated_profit = 0.0
  ; reserved_base = 0.0
  ; profit_since_skim = 0.0
  ; carry_credit_seq = 0
  ; recycle_seq = 0
  ; buy_lots = []
  ; applied_fill_ids = []
  ; sell_levels = []
  ; file_state = []
  ; overlay_add_index = 0
  ; overlay_entry = 0.0
  ; file_strings = []
  ; reserved_quote = 0.0
  }

let initial ~id (c : config) =
  { schema_version
  ; task_id = id
  ; config_digest = config_digest c
  ; phase = Warming
  ; logical_time_ns = 0L
  ; rng_state =
      (match c.strategy_kind with
       | Native n -> n.seed
       | _ -> 0x9E3779B97F4A7C15L)
  ; market_seq = 0L
  ; account_seq = 0L
  ; order_event_seq = 0L
  ; next_effect_id = 1L
  ; book = None
  ; balances = None
  ; anchor_price = None
  ; position_base = 0.0
  ; realized_quote = 0.0
  ; open_orders = []
  ; outbox = []
  ; risk_halted = None
  ; last_decision_ns = 0L
  ; last_order_ack_ns = None
  ; seen_control = []
  ; strat =
      { (fresh_strategy_state ()) with
        file_state = List.sort (fun (a, _) (b, _) -> String.compare a b) c.native_initial_state
      }
  }
;;

let invariant (s : t) =
  let mark_keys = List.map fst s.strat.feed_marks in
  List.length mark_keys = List.length (List.sort_uniq String.compare mark_keys)
  && List.for_all
       (fun (_, seq) -> Int64.compare seq 0L >= 0)
       s.strat.feed_marks
  &&
  let ids = List.map (fun (e : outbox_entry) -> e.effect_id) s.outbox in
  let sorted = List.sort_uniq Int64.compare ids in
  List.length ids = List.length sorted
  && List.for_all
       (fun (e : outbox_entry) -> Int64.compare e.effect_id s.next_effect_id < 0)
       s.outbox
  && List.for_all
       (fun (o : order) -> Int64.compare o.effect_id s.next_effect_id < 0)
       s.open_orders
  && s.position_base >= 0.0
  && s.strat.accumulated_profit = s.strat.accumulated_profit
  && s.strat.reserved_base >= 0.0
  && List.for_all (fun (p, q) -> p > 0.0 && q > 0.0) s.strat.buy_lots
  && List.for_all (fun (p, q) -> p > 0.0 && q > 0.0) s.strat.sell_levels
  &&
  let state_keys = List.map fst s.strat.file_state in
  List.length state_keys = List.length (List.sort_uniq String.compare state_keys)
  &&
  let string_keys = List.map fst s.strat.file_strings in
  List.length string_keys = List.length (List.sort_uniq String.compare string_keys)
;;
