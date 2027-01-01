(** Dashboard state serialization. Aggregates engine state from multiple modules and
    serializes it as JSON for the TUI dashboard over a Unix domain socket. *)

module Exchange = Dio_exchange.Exchange_intf
module Fear_and_greed = Cmc.Fear_and_greed
module Asset_types = Dio_asset_runtime.Asset_types

let strategy_userref_grid = 1
let strategy_userref_mm = 2
let strategy_userref_carry = 3

let is_grid_order = function
  | Some r -> r = strategy_userref_grid || r = 0
  | None -> true
;;

let order_owner = function
  | Some r when r = strategy_userref_grid || r = 0 -> "grid"
  | Some r when r = strategy_userref_carry -> "carry"
  | Some r when r = strategy_userref_mm -> "mm"
  | Some _ -> "other"
  | None -> "grid"
;;

(** Cached engine start time. Set once by the server at startup. *)
let engine_start_time = ref 0.0

let set_start_time t = engine_start_time := t

(** Trading config ref. Cached on first read; immutable at runtime. *)
let cached_config : Dio_engine.Config.config option ref = ref None

let get_config () =
  match !cached_config with
  | Some c -> c
  | None ->
    let c = Dio_engine.Config.read_config () in
    cached_config := Some c;
    c
;;

(* JSON helpers *)

let json_of_float_opt = function
  | Some f -> `Float f
  | None -> `Null
;;

let json_of_string_opt = function
  | Some s -> `String s
  | None -> `Null
;;

(* Connection snapshots *)

let json_of_connection_snapshot (snap : Supervisor_cache.connection_snapshot) =
  let state_str =
    match snap.state with
    | Supervisor_types.Connected -> "Connected"
    | Supervisor_types.Disconnected -> "Disconnected"
    | Supervisor_types.Connecting -> "Connecting"
    | Supervisor_types.Failed reason -> Printf.sprintf "Failed: %s" reason
  in
  let cb_str =
    match snap.circuit_breaker_state with
    | x when x = 0.0 -> "Closed"
    | x when x = 1.0 -> "Open"
    | _ -> "HalfOpen"
  in
  `Assoc
    [ "name", `String snap.name
    ; "state", `String state_str
    ; "uptime_s", `Float snap.uptime
    ; "heartbeat", `Bool snap.heartbeat_active
    ; "circuit_breaker", `String cb_str
    ; "cb_failures", `Int snap.circuit_breaker_failures
    ; "reconnects", `Int snap.reconnect_attempts
    ; "total_conns", `Int snap.total_connections
    ]
;;

(* Domain state *)

let json_of_domains () =
  let statuses = Dio_engine.Domain_spawner.get_domain_status () in
  `List
    (List.map
       (fun (key, (running, restart_count, last_restart)) ->
         `Assoc
           [ "key", `String key
           ; "running", `Bool running
           ; "restart_count", `Int restart_count
           ; "last_restart", `Float last_restart
           ])
       statuses)
;;

(* Strategy state: Grid *)

let strategy_mid (state : Asset_types.t) =
  match state.book with
  | Some (bid, ask, _) when Float.is_finite bid && Float.is_finite ask ->
    (bid +. ask) /. 2.0
  | _ -> nan
;;

let file_state_float (state : Asset_types.t) key default =
  match List.assoc_opt key state.strat.file_state with
  | Some v -> v
  | None -> default
;;

let json_of_grid_state ~exchange ~(config : Asset_types.config) (state : Asset_types.t) =
  let exch = Exchange.Types.exchange_of_string exchange in
  let market_is_closed =
    match exch with
    | Ibkr -> not (Ibkr.Market_hours.is_regular_market_open ())
    | Alpaca -> not (Alpaca.Market_hours.is_market_open ())
    | _ -> false
  in
  let seen = Hashtbl.create 16 in
  let sell_orders = ref [] in
  let add_sell (oid, price, qty) =
    if oid <> "" && not (Hashtbl.mem seen oid)
    then (
      Hashtbl.replace seen oid ();
      sell_orders := !sell_orders @ [ oid, price, qty ])
  in
  List.iter
    (fun (o : Asset_types.order) ->
      if o.side = Asset_types.Sell
         && (o.status = Asset_types.Open || o.status = Asset_types.Pending_accept)
      then (
        let oid =
          match o.venue_order_id with
          | Some id -> id
          | None -> Printf.sprintf "v2-%Ld" o.effect_id
        in
        add_sell (oid, o.price, o.remaining)))
    state.open_orders;
  List.iter
    (fun (e : Asset_types.outbox_entry) ->
      match e.intent with
      | Place { side = Dio_runtime.Runtime_protocol.Sell; price; qty; _ } ->
        add_sell (Printf.sprintf "pending-%Ld" e.effect_id, price, qty)
      | Amend { order_id; price; qty; _ } ->
        if List.exists
             (fun (o : Asset_types.order) ->
               match o.venue_order_id with
               | Some oid -> String.equal oid order_id && o.side = Asset_types.Sell
               | None -> false)
             state.open_orders
        then add_sell (order_id, price, qty)
      | _ -> ())
    state.outbox;
  (* Pre-scan: union the venue's grid sells so startup and feed gaps do not report a
     false 0. Shared order ids dedup against the task's own order model. *)
  (match Exchange.Registry.get exchange with
   | None -> ()
   | Some (module Ex) ->
     (try
        Ex.get_open_orders ~symbol:config.Asset_types.symbol
        |> List.iter (fun (o : Exchange.Types.open_order) ->
          if o.side = Exchange.Types.Sell
             && o.remaining_qty > 0.0
             && is_grid_order o.user_ref
          then
            add_sell
              (o.order_id, Option.value o.limit_price ~default:0.0, o.remaining_qty))
      with
      | _ -> ()));
  let open_buy =
    List.find_opt
      (fun (o : Asset_types.order) ->
        o.side = Asset_types.Buy
        && (o.status = Asset_types.Open || o.status = Asset_types.Pending_accept))
      state.open_orders
  in
  let outbox_buy =
    List.find_map
      (fun (e : Asset_types.outbox_entry) ->
        match e.intent with
        | Place { side = Dio_runtime.Runtime_protocol.Buy; price; _ } ->
          Some (price, e.effect_id)
        | _ -> None)
      state.outbox
  in
  let last_buy_price =
    match open_buy with
    | Some o -> Some o.price
    | None ->
      (match outbox_buy with
       | Some (price, _) -> Some price
       | None -> state.strat.last_buy_limit)
  in
  let last_buy_id =
    match open_buy with
    | Some o -> o.venue_order_id
    | None -> None
  in
  let proto_side = function
    | Asset_types.Buy -> Dio_runtime.Runtime_protocol.Buy
    | Asset_types.Sell -> Dio_runtime.Runtime_protocol.Sell
  in
  let outbox_has_place side =
    List.exists
      (fun (e : Asset_types.outbox_entry) ->
        match e.intent with
        | Place { side = s; _ } -> s = side
        | _ -> false)
      state.outbox
  in
  let side_inflight_side side =
    List.exists
      (fun (o : Asset_types.order) ->
        o.side = side && o.status = Asset_types.Pending_accept)
      state.open_orders
    || outbox_has_place (proto_side side)
  in
  let inflight_buy = side_inflight_side Asset_types.Buy in
  let inflight_sell = side_inflight_side Asset_types.Sell in
  let reserved_quote =
    match List.assoc_opt "quote.reserved" state.strat.file_state with
    | Some v when Float.is_finite v && v <> 0.0 -> v
    | _ -> state.strat.reserved_quote
  in
  let mid = strategy_mid state in
  let exposure_high =
    match config.max_exposure with
    | Some cap when Float.is_finite cap && Float.is_finite mid && mid > 0.0 ->
      state.position_base *. mid >= cap
    | _ -> false
  in
  let last_buy_fill_price =
    match List.rev state.strat.buy_lots with
    | (price, _) :: _ -> Some price
    | [] -> None
  in
  `Assoc
    [ "type", `String "Ladder"
    ; "buy_price", json_of_float_opt last_buy_price
    ; "buy_qty", `Float config.qty
    ; "buy_id", json_of_string_opt last_buy_id
    ; ( "sell_orders"
      , `List
          (List.map
             (fun (oid, price, qty) ->
               `Assoc [ "id", `String oid; "price", `Float price; "qty", `Float qty ])
             !sell_orders) )
    ; "sell_count", `Int (List.length !sell_orders)
    ; "accumulated_profit", `Float state.strat.accumulated_profit
    ; "profit_since_skim", `Float state.strat.profit_since_skim
    ; "reserved_base", `Float state.strat.reserved_base
    ; "reserved_quote", `Float reserved_quote
    ; "capital_low", `Bool (file_state_float state "capital.low" 0.0 <> 0.0)
    ; "exposure_high", `Bool exposure_high
    ; "market_is_closed", `Bool market_is_closed
    ; "asset_low", `Bool (file_state_float state "asset.low" 0.0 <> 0.0)
    ; "inflight_buy", `Bool inflight_buy
    ; "inflight_sell", `Bool inflight_sell
    ; "last_buy_fill", json_of_float_opt last_buy_fill_price
    ; "last_sell_fill", `Null
    ; "pending_count", `Int (List.length state.outbox)
    ; "grid_qty", `Float config.qty
    ; "maker_fee", `Float config.maker_fee
    ; "taker_fee", `Float config.taker_fee
    ]
;;

let json_of_grid_strategy exchange symbol =
  match
    Dio_engine.Domain_spawner.get_asset_runtime_state ~exchange ~symbol
  with
  | Some (config, state) -> json_of_grid_state ~exchange ~config state
  | None ->
    (* Controller not running (startup/offline tooling): render an empty ladder from
       the default config rather than consulting a separate state registry. *)
    let base, quote =
      match String.split_on_char '/' symbol with
      | [ base; quote ] when base <> "" && quote <> "" -> base, quote
      | _ -> symbol, "USD"
    in
    let config =
      Asset_types.default_config
        ~exchange
        ~symbol
        ~base_asset:base
        ~quote_asset:quote
    in
    let state = Asset_types.initial ~id:symbol config in
    json_of_grid_state ~exchange ~config state
;;

(* Per-symbol market data *)

(** Split a trading symbol on '/' into (base_asset, quote_currency); quote defaults to
    "USD" when no delimiter is present. *)
let split_symbol symbol =
  if String.contains symbol '/'
  then (
    match String.split_on_char '/' symbol with
    | base :: quote :: _ -> base, quote
    | base :: _ -> base, "USD"
    | [] -> symbol, "USD")
  else symbol, "USD"
;;

let json_of_market_data exchange symbol base_asset quote_currency =
  match Exchange.Registry.get exchange with
  | None -> `Null
  | Some (module Ex) ->
    let tob = Ex.get_top_of_book ~symbol in
    let base_balance =
      try Ex.get_total_balance ~asset:base_asset with
      | _ -> 0.0
    in
    let staked_balance =
      try Ex.get_staked_balance ~asset:base_asset with
      | _ -> 0.0
    in
    let tradeable_balance =
      try Ex.get_tradeable_balance ~asset:base_asset with
      | _ -> 0.0
    in
    (* Venue-authoritative immediately-sellable base. A venue that cannot produce one
       yields [nan], emitted as JSON null so the dashboard can tell "unknown" from "zero"
       and fall back rather than silently zeroing the accumulation. *)
    let available_balance =
      try Ex.get_available_balance_fast ~asset:base_asset () with
      | _ -> Float.nan
    in
    let quote_balance =
      try Ex.get_total_balance ~asset:quote_currency with
      | _ -> 0.0
    in
    let pos =
      try Ex.get_orderbook_position ~symbol with
      | _ -> 0
    in
    let ob_event =
      if pos > 0
      then (
        match
          try Ex.read_orderbook_events ~symbol ~start_pos:(pos - 1) with
          | _ -> []
        with
        | ev :: _ -> Some ev
        | [] -> None)
      else None
    in
    let bids_json =
      match ob_event with
      | Some ev ->
        `List
          (Array.to_list
             (Array.map
                (fun (p, q) -> `Assoc [ "price", `Float p; "qty", `Float q ])
                ev.bids))
      | None ->
        (match tob with
         | Some (b, bs, _, _) -> `List [ `Assoc [ "price", `Float b; "qty", `Float bs ] ]
         | None -> `List [])
    in
    let asks_json =
      match ob_event with
      | Some ev ->
        `List
          (Array.to_list
             (Array.map
                (fun (p, q) -> `Assoc [ "price", `Float p; "qty", `Float q ])
                ev.asks))
      | None ->
        (match tob with
         | Some (_, _, a, as_) ->
           `List [ `Assoc [ "price", `Float a; "qty", `Float as_ ] ]
         | None -> `List [])
    in
    let trades_json =
      if String.equal exchange "alpaca"
      then (
        let recent_trades = Alpaca.Orderbook.get_recent_trades symbol 25 in
        `List
          (List.map
             (fun (t : Alpaca.Orderbook.trade) ->
               `Assoc
                 [ "price", `Float t.price
                 ; "qty", `Float t.size
                 ; "timestamp", `Float t.timestamp
                 ; "side", `String t.side
                 ])
             recent_trades))
      else `List []
    in
    let open_orders = Ex.get_open_orders ~symbol in
    let asset_orders = Ex.get_all_orders_for_asset ~asset:base_asset in
    let seen = Hashtbl.create 8 in
    let unique_orders =
      List.filter
        (fun (o : Exchange.Types.open_order) ->
          if Hashtbl.mem seen o.order_id
          then false
          else (
            Hashtbl.replace seen o.order_id ();
            true))
        (open_orders @ asset_orders)
    in
    let exch_buy_orders =
      List.filter
        (fun (o : Exchange.Types.open_order) ->
          o.side = Exchange.Types.Buy && o.remaining_qty > 0.0)
        unique_orders
    in
    let exch_sell_orders =
      List.filter
        (fun (o : Exchange.Types.open_order) ->
          o.side = Exchange.Types.Sell && o.remaining_qty > 0.0)
        unique_orders
    in
    let buy_orders_json =
      `List
        (List.map
           (fun (o : Exchange.Types.open_order) ->
             `Assoc
               [ "id", `String o.order_id
               ; "price", `Float (Option.value o.limit_price ~default:0.0)
               ; "qty", `Float o.remaining_qty
               ; "owner", `String (order_owner o.user_ref)
               ])
           exch_buy_orders)
    in
    let sell_orders_json =
      `List
        (List.map
           (fun (o : Exchange.Types.open_order) ->
             `Assoc
               [ "id", `String o.order_id
               ; "price", `Float (Option.value o.limit_price ~default:0.0)
               ; "qty", `Float o.remaining_qty
               ; "owner", `String (order_owner o.user_ref)
               ])
           exch_sell_orders)
    in
    `Assoc
      [ ( "bid"
        , match tob with
          | Some (b, _, _, _) -> `Float b
          | None -> `Null )
      ; ( "ask"
        , match tob with
          | Some (_, _, a, _) -> `Float a
          | None -> `Null )
      ; ( "tob_bid"
        , match tob with
          | Some (b, _, _, _) -> `Float b
          | None -> `Null )
      ; ( "tob_bid_size"
        , match tob with
          | Some (_, bs, _, _) -> `Float bs
          | None -> `Null )
      ; ( "tob_ask"
        , match tob with
          | Some (_, _, a, _) -> `Float a
          | None -> `Null )
      ; ( "tob_ask_size"
        , match tob with
          | Some (_, _, _, as_) -> `Float as_
          | None -> `Null )
      ; "base_asset", `String base_asset
      ; "quote_currency", `String quote_currency
      ; "base_balance", `Float base_balance
      ; "staked_balance", `Float staked_balance
      ; "tradeable_balance", `Float tradeable_balance
      ; ( "available_balance"
        , if Float.is_finite available_balance then `Float available_balance else `Null )
      ; "quote_balance", `Float quote_balance
      ; "bids", bids_json
      ; "asks", asks_json
      ; "trades", trades_json
      ; "buy_orders", buy_orders_json
      ; "sell_orders", sell_orders_json
      ]
;;

(* Latency profiler snapshots *)

let json_of_latency_snapshot (snap : Latency_profiler.snapshot) =
  let window_s = max 0.000001 (snap.window_end -. snap.window_start) in
  `Assoc
    [ "name", `String snap.name
    ; "p50", `Float snap.p50
    ; "p90", `Float snap.p90
    ; "p99", `Float snap.p99
    ; "p999", `Float snap.p999
    ; "samples", `Int snap.samples
    ; "union_samples", `Int snap.union_samples
    ; "sub_us_samples", `Int snap.sub_us_samples
    ; "overflow", `Int snap.overflow
    ; "max_us", `Float snap.max_us
    ; "over_threshold", `Int snap.over_threshold
    ; "executions", `Int snap.executions
    ; "executions_per_sec", `Float (float snap.executions /. window_s)
    ; ( "last_exec_time"
      , if snap.last_exec_time > 0.0 then `Float snap.last_exec_time else `Null )
    ; "window_start", `Float snap.window_start
    ; "window_end", `Float snap.window_end
    ; ( "max_cause"
      , match snap.max_cause with
        | Some c -> `String c
        | None -> `Null )
    ]
;;

(** Merge the capital-oracle per-asset latency windows into the per-domain latency map
    under the "oracle" label, so ENGINE LATENCY rows show this pass's per-asset oracle
    pipeline time. Keys match the trading-config symbols the domains are keyed by,
    case-insensitively; the original spelling is preserved. *)
let merge_oracle_asset_latencies latencies =
  let by_symbol = Hashtbl.create 16 in
  (* A venue-keyed row ("<venue>:<instrument>") takes an oracle window published under the
     bare instrument, so a perp that gets its own oracle pass shows it. *)
  let by_instrument = Hashtbl.create 16 in
  List.iter
    (fun (symbol, json) ->
      let key = String.lowercase_ascii symbol in
      Hashtbl.replace by_symbol key (symbol, json);
      match String.index_opt symbol ':' with
      | Some i when i > 0 ->
        let instrument = String.sub symbol (i + 1) (String.length symbol - i - 1) in
        Hashtbl.replace by_instrument (String.lowercase_ascii instrument) key
      | _ -> ())
    latencies;
  List.iter
    (fun (symbol, snap_opt) ->
      let key = String.lowercase_ascii symbol in
      let key =
        if Hashtbl.mem by_symbol key
        then key
        else Option.value (Hashtbl.find_opt by_instrument key) ~default:key
      in
      match Hashtbl.find_opt by_symbol key, snap_opt with
      | Some (orig, `Assoc l), Some snap ->
        Hashtbl.replace
          by_symbol
          key
          (orig, `Assoc (("oracle", json_of_latency_snapshot snap) :: l))
      | _ -> ())
    (Dio_oracle.Oracle_runtime.asset_profiler_snapshots ());
  Hashtbl.fold (fun _ (orig, json) acc -> (orig, json) :: acc) by_symbol []
;;

(** Network windows for [venue] under the EXTERNAL-page labels, or [] when the venue has
    not published a window yet. *)
let network_entries venue =
  Network_latency.snapshots venue
  |> List.filter_map (fun (label, snap_opt) ->
    match snap_opt with
    | Some snap -> Some (label, json_of_latency_snapshot snap)
    | None -> None)
;;

(** Latency row key for a domain. A grid row is keyed by its symbol. A perp-venue domain
    (a spot grid hedged on a perp, e.g. Kraken ADA/USD on the HL ADA perp) runs no grid of
    its own, so its row is a venue row keyed like an overlay instance and the dashboard
    names and colours it by venue instead of showing a grey pair. *)
let domain_latency_key (tc : Dio_engine.Config.trading_config) =
  if String.equal tc.strategy ""
  then
    Dio_engine.Domain_spawner.overlay_latency_key
      ~exchange:tc.exchange
      ~symbol:(Dio_engine.Config.base_coin_of_symbol tc.symbol)
  else tc.symbol
;;

(** Merge the per-venue network latency windows into the per-domain latency map under the
    EXTERNAL-page labels (ws_ping / ws_feed / rest_request / signer), so ENGINE LATENCY
    rows show the network characteristics of the venue each one trades: a grid row under
    its symbol, a perp or overlay row under its "<venue>:<instrument>" key. Venues with no
    network measurement are absent; the EXTERNAL page renders "--".

    A venue reached only through an overlay leg (a Lighter long funded by a spot grid on
    another venue) belongs to no domain row, so it gets a row keyed by the venue name. *)
let merge_network_latencies latencies =
  let by_symbol = Hashtbl.create 16 in
  List.iter
    (fun (symbol, json) ->
      Hashtbl.replace by_symbol (String.lowercase_ascii symbol) (symbol, json))
    latencies;
  let config = get_config () in
  let domains = Dio_engine.Config.domain_assets config.trading in
  let controllers = Dio_engine.Config.get_overlay_controllers () in
  let instances = Dio_engine.Config.get_overlay_instances () in
  (* Every row takes the windows of the venue it trades. A row can be reached from more
     than one source (a controller domain is also a controller), so merge each row once. *)
  let seen = Hashtbl.create 16 in
  let covered_venues = Hashtbl.create 8 in
  let add_row key venue =
    let key = String.lowercase_ascii key in
    if not (Hashtbl.mem seen key)
    then (
      Hashtbl.replace seen key ();
      match Hashtbl.find_opt by_symbol key with
      | None -> ()
      | Some (orig, json) ->
        Hashtbl.replace covered_venues (Dio_engine.Config.normalize_exchange venue) ();
        let entries = network_entries venue in
        (match json with
         | `Assoc l when entries <> [] ->
           Hashtbl.replace by_symbol key (orig, `Assoc (entries @ l))
         | _ -> ()))
  in
  List.iter
    (fun (tc : Dio_engine.Config.trading_config) ->
      add_row (domain_latency_key tc) tc.exchange)
    domains;
  List.iter
    (fun (c : Dio_engine.Config.overlay_controller) ->
      add_row
        (Dio_engine.Domain_spawner.overlay_latency_key
           ~exchange:c.oc_hedge_exchange
           ~symbol:c.oc_hedge_coin)
        c.oc_hedge_exchange)
    controllers;
  List.iter
    (fun (o : Dio_engine.Config.overlay_instance) ->
      add_row
        (Dio_engine.Domain_spawner.overlay_latency_key
           ~exchange:o.oi_exchange
           ~symbol:o.oi_symbol)
        o.oi_exchange)
    instances;
  let domain_venues =
    List.map (fun (tc : Dio_engine.Config.trading_config) -> tc.exchange) domains
  in
  let venue_sources =
    List.map
      (fun (c : Dio_engine.Config.overlay_controller) -> c.oc_hedge_exchange)
      controllers
    @ List.map (fun (o : Dio_engine.Config.overlay_instance) -> o.oi_exchange) instances
  in
  venue_sources
  |> List.sort_uniq String.compare
  |> List.iter (fun venue ->
    let key = String.lowercase_ascii venue in
    if (not (List.mem venue domain_venues))
       && (not (Hashtbl.mem covered_venues (Dio_engine.Config.normalize_exchange venue)))
       && not (Hashtbl.mem by_symbol key)
    then (
      let entries = network_entries venue in
      if entries <> [] then Hashtbl.replace by_symbol key (venue, `Assoc entries)));
  Hashtbl.fold (fun _ (orig, json) acc -> (orig, json) :: acc) by_symbol []
;;

let json_of_domain_latencies () =
  let domain_keys = Hashtbl.create 16 in
  List.iter
    (fun (tc : Dio_engine.Config.trading_config) ->
      Hashtbl.replace domain_keys tc.symbol (domain_latency_key tc))
    (Dio_engine.Config.domain_assets (get_config ()).trading);
  (* One row per domain, per carry controller and per overlay instance. Sources can name
     the same row (a controller domain is also a controller); the first wins, so a domain
     row with its full segment set beats the controller's single span. *)
  let taken = Hashtbl.create 16 in
  let rows_of snapshots =
    List.filter_map
      (fun (key, snaps) ->
        let key = Option.value (Hashtbl.find_opt domain_keys key) ~default:key in
        let lower = String.lowercase_ascii key in
        if Hashtbl.mem taken lower
        then None
        else (
          Hashtbl.replace taken lower ();
          let entries =
            List.filter_map
              (fun (label, snap_opt) ->
                match snap_opt with
                | Some snap -> Some (label, json_of_latency_snapshot snap)
                | None -> None)
              snaps
          in
          if entries = [] then None else Some (key, `Assoc entries)))
      snapshots
  in
  let rows =
    rows_of (Dio_engine.Domain_spawner.get_domain_profiler_snapshots ())
    @ rows_of (Dio_engine.Domain_spawner.get_controller_profiler_snapshots ())
    @ rows_of (Dio_engine.Domain_spawner.get_overlay_profiler_snapshots ())
  in
  `Assoc (merge_network_latencies (merge_oracle_asset_latencies rows))
;;

(** Engine-global capital-oracle latency windows (per-pass stages), serialized for the
    latency cards. Empty until the runtime completes its first pass. *)
let json_of_oracle_latency () =
  let snaps = Dio_oracle.Oracle_runtime.profiler_snapshots () in
  `Assoc
    (List.filter_map
       (fun (label, snap_opt) ->
         match snap_opt with
         | Some snap -> Some (label, json_of_latency_snapshot snap)
         | None -> None)
       snaps)
;;

(* Memory and GC stats *)

let json_of_memory () =
  let s = Gc.quick_stat () in
  let heap_mb = s.heap_words * (Sys.word_size / 8) / 1048576 in
  let live_kb = s.live_words * (Sys.word_size / 8) / 1024 in
  let free_kb = (s.heap_words - s.live_words) * (Sys.word_size / 8) / 1024 in
  let space_overhead =
    match !cached_config with
    | Some c ->
      (match c.gc with
       | Some gc -> gc.space_overhead
       | None -> 80)
    | None -> 80
  in
  `Assoc
    [ "heap_mb", `Int heap_mb
    ; "live_kb", `Int live_kb
    ; "free_kb", `Int free_kb
    ; "space_overhead", `Int space_overhead
    ; "gc_major", `Int s.major_collections
    ; "gc_minor", `Int s.minor_collections
    ; "compactions", `Int s.compactions
    ; "fragments", `Int s.fragments
    ; "heap_chunks", `Int s.heap_chunks
    ]
;;

(** One capital-oracle decision, serialized for the dashboard: the ACTIVE/INACTIVE verdict
    (pause state), the sizing it published, and the capital consumed. *)
let json_of_decision (d : Dio_oracle.Oracle_runtime.decision) =
  `Assoc
    [ "exchange", `String d.exchange
    ; "symbol", `String d.symbol
    ; "active", `Bool d.active
    ; "reason", `String d.reason
    ; "buy_qty", `Float d.buy_qty
    ; "sell_qty", `Float d.sell_qty
    ; "max_drawdown_pct", `Float d.max_drawdown_pct
    ; "qty", `Float d.buy_qty
    ; "grid_interval", `Float d.grid_interval
    ; "d_surv", `Float d.d_surv
    ; "exhaustion_price", `Float d.exhaustion_price
    ; "regime", `String d.regime
    ; "branch", `String d.branch
    ; "cancel_resting_buys", `Bool d.cancel_resting_buys
    ; "capital_gen", `Int d.capital_gen
    ; "reserved_quote", `Float d.reserved_quote
    ; "updated_at", `Float d.updated_at
    ]
;;

(** All current oracle decisions, keyed by symbol (one per tracked asset). *)
let json_of_oracle_decisions () =
  let decisions = Dio_oracle.Oracle_runtime.decisions () in
  `Assoc
    (List.map
       (fun (d : Dio_oracle.Oracle_runtime.decision) -> d.symbol, json_of_decision d)
       decisions)
;;

(* Full state snapshot *)

let take n l =
  let rec aux a n l =
    if n <= 0
    then a
    else (
      match l with
      | [] -> a
      | h :: t -> aux (h :: a) (n - 1) t)
  in
  List.rev (aux [] n l)
;;

let json_of_recent_fills () =
  let module B = Concurrency.Fill_event_bus in
  let fills = B.get_recent_fills () in
  let recent = take 50 fills in
  `List
    (List.map
       (fun (f : B.fill_event) ->
         `Assoc
           [ "venue", `String f.venue
           ; "symbol", `String f.symbol
           ; "side", `String f.side
           ; "market", `String f.market
           ; "intent", `String f.intent
           ; "strategy", `String f.strategy
           ; "amount", `Float f.amount
           ; "fill_price", `Float f.fill_price
           ; "value", `Float f.value
           ; "timestamp", `Float f.timestamp
           ])
       recent)
;;

(** Parse-domain offload health: submitted/processed/fallen-back frame counts, peak queue
    depth, and per-handler cumulative parse time. A rising [fallbacks] count means the
    parse domain is saturated and hot threads are parsing frames inline instead. *)
let json_of_parse_worker () =
  let handlers =
    Concurrency.Parse_worker.handler_stats_snapshot ()
    |> List.map (fun (name, frames, seconds) ->
      name, `Assoc [ "frames", `Int frames; "seconds", `Float seconds ])
    |> List.sort (fun (a, _) (b, _) -> String.compare a b)
  in
  `Assoc
    [ "submitted", `Int (Concurrency.Parse_worker.frames_submitted ())
    ; "processed", `Int (Concurrency.Parse_worker.frames_processed ())
    ; "fallbacks", `Int (Concurrency.Parse_worker.fallbacks ())
    ; "queue_length", `Int (Concurrency.Parse_worker.queue_length ())
    ; "queue_high_water", `Int (Concurrency.Parse_worker.high_water ())
    ; "handlers", `Assoc handlers
    ]
;;

(** Cache health across every component that registered a provider.

    Sourced from [Concurrency.Cache_metrics] rather than by importing each venue's cache,
    so adding or moving a cache does not require touching the dashboard. Providers are
    registered by the owning module, so this only reports caches that are actually live. *)
let json_of_caches () =
  (* Idempotent: ensures the event-bus aggregate is registered even if nothing has
     referenced Event_bus yet. *)
  Concurrency.Event_bus.publish_metrics ();
  let json_of_metric = function
    | Concurrency.Cache_metrics.Count n -> `Int n
    | Concurrency.Cache_metrics.Ratio r -> `Float r
    | Concurrency.Cache_metrics.Micros us -> `Int us
  in
  Concurrency.Cache_metrics.snapshot ()
  |> List.map (fun (s : Concurrency.Cache_metrics.sample) ->
    s.name, `Assoc (List.map (fun (k, v) -> k, json_of_metric v) s.metrics))
  |> List.sort (fun (a, _) (b, _) -> String.compare a b)
;;

(** Perp position, margin, and funding for a spot-pair strategy asset. Uses the optional
    exchange-level market-context capability; venues without it return null. *)
let json_of_perp ~exchange ~coin =
  match Dio_exchange.Exchange_intf.Registry.get_market_context exchange with
  | None -> `Null
  | Some (module Mc : Dio_exchange.Exchange_intf.Market_context.S) ->
    let funding = Mc.get_funding ~coin in
    let position = Mc.get_position ~coin in
    let margin = Mc.get_margin () in
    let qty =
      match position with
      | Some p -> p.qty
      | None -> 0.0
    in
    let entry =
      match position with
      | Some p -> p.entry
      | None -> 0.0
    in
    let mark =
      match funding with
      | Some f when f.mark > 0.0 -> f.mark
      | _ ->
        (* A coin dropped from the feed list stops publishing mark/funding, but the
           clearinghouse state still carries the position. Derive the mark from it so an
           orphan leg keeps its close price instead of collapsing to zero. *)
        (match position with
         | Some p when abs_float p.position_value > 1e-12 && abs_float p.qty > 1e-12 ->
           abs_float p.position_value /. abs_float p.qty
         | Some p when p.entry > 0.0 -> p.entry
         | _ -> 0.0)
    in
    let notional =
      match position with
      | Some p when p.position_value > 0.0 -> abs_float p.position_value
      | _ -> abs_float (qty *. mark)
    in
    let side = if qty < 0.0 then "short" else if qty > 0.0 then "long" else "flat" in
    let perp_orders =
      try Mc.get_open_orders ~coin with
      | _ -> []
    in
    let order_json side_filter =
      `List
        (perp_orders
         |> List.filter (fun (o : Exchange.Types.open_order) ->
           o.side = side_filter && o.remaining_qty > 0.0)
         |> List.filter_map (fun (o : Exchange.Types.open_order) ->
           match o.limit_price with
           | Some price when price > 0.0 ->
             Some
               (`Assoc
                 [ "id", `String o.order_id
                 ; "price", `Float price
                 ; "qty", `Float o.remaining_qty
                 ; ( "owner"
                   , `String (order_owner o.user_ref) )
                 ])
           | _ -> None))
    in
    let fopt f =
      match f with
      | Some v -> `Float v
      | None -> `Null
    in
    let popt f =
      match f with
      | Some v -> `Float v
      | None -> `Null
    in
    `Assoc
      [ "exchange", `String exchange
      ; "coin", `String coin
      ; "side", `String side
      ; "has_position", `Bool (abs_float qty > 1e-12)
      ; "qty", `Float qty
      ; "abs_qty", `Float (abs_float qty)
      ; "entry", `Float entry
      ; "notional", `Float notional
      ; "buy_orders", order_json Exchange.Types.Buy
      ; "sell_orders", order_json Exchange.Types.Sell
      ; ( "unrealized_pnl"
        , `Float
            (match position with
             | Some p -> p.unrealized_pnl
             | None -> 0.0) )
      ; ( "margin_used"
        , `Float
            (match position with
             | Some p -> p.margin_used
             | None -> 0.0) )
      ; ( "liquidation"
        , popt
            (match position with
             | Some p -> p.liquidation
             | None -> None) )
      ; ( "leverage"
        , popt
            (match position with
             | Some p -> p.leverage
             | None -> None) )
      ; "mark", `Float mark
      ; ( "oracle"
        , `Float
            (match funding with
             | Some f -> f.oracle
             | None -> 0.0) )
      ; ( "premium"
        , `Float
            (match funding with
             | Some f -> f.premium
             | None -> 0.0) )
      ; ( "funding_apr"
        , `Float
            (match funding with
             | Some f -> f.funding *. 24.0 *. 365.0
             | None -> 0.0) )
      ; ( "account_value"
        , `Float
            (match margin with
             | Some m -> m.account_value
             | None -> 0.0) )
      ; ( "maintenance_margin"
        , `Float
            (match margin with
             | Some m -> m.maintenance_margin
             | None -> 0.0) )
      ; ( "withdrawable"
        , `Float
            (match margin with
             | Some m -> m.withdrawable
             | None -> 0.0) )
      ; "margin_ratio", fopt (Mc.get_margin_ratio ())
      ; ( "updated_at"
        , `Float
            (match position with
             | Some p -> p.updated_at
             | None -> 0.0) )
      ]
;;

(** The owner's sale-funded long book only. [get_overlay_instances_for] returns every
    instance under the owner, including the flow short; its negative perp position would
    otherwise be rendered in the long columns (and its entry sells as long closes). *)
let sale_funded_instances instances =
  List.filter
    (fun (o : Dio_engine.Config.overlay_instance) ->
      List.mem "sale_funded_long" o.oi_capabilities)
    instances
;;

(** Venue and coin for the leg's short book. A flow short runs on a hedge venue (a Kraken
    grid is hedged on Hyperliquid), so resolving the perp on the grid's own venue finds no
    market context and reports a null perp, which hides an open short. *)
let flow_short_perp instances =
  List.find_map
    (fun (o : Dio_engine.Config.overlay_instance) ->
      if List.mem "flow_short" o.oi_capabilities
      then Some (o.oi_exchange, Dio_engine.Config.base_coin_of_symbol o.oi_symbol)
      else None)
    instances
;;

(** Position coin -> strategy base ticker, stripping a builder-dex prefix such as
    ["xyz:"]. *)
let strategy_base_of_coin coin =
  let coin =
    match String.index_opt coin ':' with
    | Some i when i > 0 -> String.sub coin (i + 1) (String.length coin - i - 1)
    | _ -> coin
  in
  Dio_engine.Config.base_coin_of_symbol coin
;;

(** A perp position is already rendered on a strategy row when its venue/coin matches that
    strategy's hedge perp, or its base ticker matches a strategy base. The identity match
    is required for a hedge whose ticker differs from the owner (QQQ -> xyz:XYZ100). *)
let position_belongs_to_strategy ~strategy_perps ~strategy_bases ~exchange ~coin =
  List.mem (strategy_base_of_coin coin) strategy_bases
  || List.exists
       (fun (perp_exchange, perp_coin) ->
         String.equal
           (String.lowercase_ascii (String.trim perp_exchange))
           (String.lowercase_ascii (String.trim exchange))
         && String.equal perp_coin coin)
       strategy_perps
;;

(** A generic overlay instance's perp leg (the long). The short lives on the controller's
    hedge venue; this one can be on a different venue, so the dashboard keeps it separate
    and labels its venue. *)
let json_of_overlay_long (oi : Dio_engine.Config.overlay_instance) =
  match Dio_exchange.Exchange_intf.Registry.get_market_context oi.oi_exchange with
  | None -> None
  | Some (module Mc : Dio_exchange.Exchange_intf.Market_context.S) ->
    let coin = Dio_engine.Config.base_coin_of_symbol oi.oi_symbol in
    let position = Mc.get_position ~coin in
    let funding = Mc.get_funding ~coin in
    let mark =
      match funding with
      | Some f when f.mark > 0.0 -> f.mark
      | _ ->
        (* A coin dropped from the feed list stops publishing mark/funding, but the
           clearinghouse state still carries the position. Derive the mark from it so an
           orphan leg keeps its close price instead of collapsing to zero. *)
        (match position with
         | Some p when abs_float p.position_value > 1e-12 && abs_float p.qty > 1e-12 ->
           abs_float p.position_value /. abs_float p.qty
         | Some p when p.entry > 0.0 -> p.entry
         | _ -> 0.0)
    in
    let qty =
      match position with
      | Some p -> p.qty
      | None -> 0.0
    in
    let entry =
      match position with
      | Some p -> p.entry
      | None -> 0.0
    in
    let notional =
      match position with
      | Some p when p.position_value > 0.0 -> abs_float p.position_value
      | _ -> abs_float (qty *. mark)
    in
    let orders =
      try Mc.get_open_orders ~coin with
      | _ -> []
    in
    (* The close sits on the side opposite the position: a short is closed with a BUY, so
       filtering on Sell left every short's take-profit without a price or a distance. *)
    let close_side = if qty < 0.0 then Exchange.Types.Buy else Exchange.Types.Sell in
    let closes =
      List.filter
        (fun (o : Exchange.Types.open_order) ->
          o.side = close_side && o.remaining_qty > 0.0)
        orders
    in
    let close_orders =
      List.filter_map
        (fun (o : Exchange.Types.open_order) ->
          match o.limit_price with
          | Some price when price > 0.0 ->
            Some
              (`Assoc
                [ "id", `String o.order_id
                ; "price", `Float price
                ; "qty", `Float o.remaining_qty
                ; "owner", `String "long"
                ])
          | _ -> None)
        closes
    in
    let close_price =
      closes
      |> List.filter_map (fun (o : Exchange.Types.open_order) -> o.limit_price)
      |> List.filter (fun p -> p > 0.0)
      |> function
      | [] -> None
      | p :: ps ->
        Some
          (List.fold_left
             (fun best x ->
               if mark > 0.0 && abs_float (x -. mark) < abs_float (best -. mark)
               then x
               else best)
             p
             ps)
    in
    let close_distance_pct =
      match close_price with
      | Some p when mark > 0.0 -> Some ((p -. mark) /. mark *. 100.0)
      | _ -> None
    in
    (* Lighter's WS position frames can omit [unrealized_pnl]; derive it from the venue
       mark instead of showing a flat zero. *)
    let unrealized_pnl =
      match position with
      | Some p when Float.abs p.unrealized_pnl > 1e-9 -> p.unrealized_pnl
      | Some p when p.entry > 0.0 && mark > 0.0 && Float.abs p.qty > 1e-12 ->
        (mark -. p.entry) *. p.qty
      | _ -> 0.0
    in
    let fopt f =
      match f with
      | Some v -> `Float v
      | None -> `Null
    in
    Some
      (`Assoc
        [ "exchange", `String oi.oi_exchange
        ; "coin", `String coin
        ; "has_position", `Bool (abs_float qty > 1e-12)
        ; "qty", `Float qty
        ; "entry", `Float entry
        ; "mark", `Float mark
        ; "notional", `Float notional
        ; "unrealized_pnl", `Float unrealized_pnl
        ; ( "margin_used"
          , `Float
              (match position with
               | Some p -> p.margin_used
               | None -> 0.0) )
        ; ( "leverage"
          , fopt
              (match position with
               | Some p -> p.leverage
               | None -> None) )
        ; ( "liquidation"
          , fopt
              (match position with
               | Some p -> p.liquidation
               | None -> None) )
        ; "close_price", fopt close_price
        ; "close_distance_pct", fopt close_distance_pct
        ; "close_orders", `List close_orders
        ])
;;

(** Current per-asset concentration for the asset detail view. Keyed by base asset (not
    pair): a BTC/USDC and BTC/USD view share the cross-venue portfolio percentage, while
    [venues] carries each trading venue's own holding percentage. *)
let json_of_exposures () =
  let snapshot = Dio_engine.Exposure.current () in
  let by_asset : (string, (string * float) list * float) Hashtbl.t = Hashtbl.create 16 in
  Array.iter
    (fun (e : Dio_engine.Exposure.asset_exposure) ->
      let key = String.uppercase_ascii e.asset in
      let venues = Array.to_list e.venues in
      match Hashtbl.find_opt by_asset key with
      | None -> Hashtbl.replace by_asset key (venues, e.portfolio_pct)
      | Some (existing_venues, existing_portfolio) ->
        let merged =
          List.fold_left
            (fun acc (exchange, pct) ->
              if List.mem_assoc exchange acc then acc else acc @ [ exchange, pct ])
            existing_venues
            venues
        in
        let portfolio =
          if Float.is_finite existing_portfolio then existing_portfolio else e.portfolio_pct
        in
        Hashtbl.replace by_asset key (merged, portfolio))
    snapshot.asset_exposures;
  let entries =
    Hashtbl.fold
      (fun key (venues, portfolio) acc ->
        let venue_json =
          `Assoc
            (List.map
               (fun (exchange, pct) ->
                 exchange, if Float.is_finite pct then `Float pct else `Null)
               venues)
        in
        ( key
        , `Assoc
            [ ( "portfolio_pct"
              , if Float.is_finite portfolio then `Float portfolio else `Null )
            ; "venues", venue_json
            ] )
        :: acc)
      by_asset
      []
    |> List.sort (fun (a, _) (b, _) -> String.compare a b)
  in
  `Assoc entries
;;

let build_snapshot () =
  let now = Unix.gettimeofday () in
  let uptime = now -. !engine_start_time in
  let config = get_config () in
  (* Supervisor connection snapshots *)
  let connections = Supervisor_cache.get_snapshots () in
  (* Fear and Greed index value *)
  let fng =
    match Fear_and_greed.get_cached () with
    | Some v -> `Float v
    | None -> `Null
  in
  (* Per-symbol strategy state, market data, and capital-oracle decision. The oracle
     verdict drives the dashboard's paused status; before the first oracle pass there is
     no decision and the oracle field is null. *)
  let oracle_by_symbol =
    match json_of_oracle_decisions () with
    | `Assoc l -> l
    | _ -> []
  in
  let oracle_of symbol =
    match List.assoc_opt symbol oracle_by_symbol with
    | Some j -> j
    | None -> `Null
  in
  (* Dashboard asset rows: every configured trading entry (including inventory-only carry
     legs, which have no grid) plus any overlay-only controller domain that has no trading
     entry of its own. Deduplicate by venue/symbol so a grid that is also a controller
     appears once. *)
  let dashboard_assets =
    let domains = Dio_engine.Config.domain_assets config.trading in
    let seen = Hashtbl.create 16 in
    List.filter_map
      (fun (tc : Dio_engine.Config.trading_config) ->
        let key = tc.exchange ^ "|" ^ tc.symbol in
        if Hashtbl.mem seen key
        then None
        else (
          Hashtbl.replace seen key ();
          Some tc))
      (config.trading @ domains)
  in
  (* Only an entry that runs a grid is an active/paused strategy row. Everything else is
     either a real balance-only inventory leg (for example Kraken BTC/USD feeding the HL
     BTC controller, or HL ETH/USDC) or a synthesized overlay-only controller domain with
     no market of its own (XMR/USDC, ADA/USDC). Neither belongs in the strategy rows: the
     balance legs render under "balances", and the synthesized controllers are the perp
     leg of a grid that already has its own row, so their P&L is shown on that grid's row
     via [perp] below. *)
  let is_inventory_only (tc : Dio_engine.Config.trading_config) =
    String.equal tc.strategy ""
  in
  (* The controller a leg feeds, keyed by the leg's (venue, symbol) rather than by the
     controller's hedge venue. [get_overlay_controller] keys on the controller's hedge
     venue/coin, so it never matches a Kraken leg hedged on Hyperliquid. *)
  let controller_for_leg (tc : Dio_engine.Config.trading_config) =
    List.find_opt
      (fun (c : Dio_engine.Config.overlay_controller) ->
        List.exists
          (fun (l : Dio_engine.Config.overlay_leg) ->
            String.equal l.ol_exchange tc.exchange && String.equal l.ol_symbol tc.symbol)
          c.oc_legs)
      (Dio_engine.Config.get_overlay_controllers ())
  in
  let strategy_assets =
    List.filter (fun tc -> not (is_inventory_only tc)) dashboard_assets
  in
  (* A leg's perp book lives on the controller's hedge venue, not on the leg's own venue.
     Without this a Kraken grid hedged on Hyperliquid reports a null perp and the row
     shows no PERP PNL even though the controller holds the short. With no carry
     controller the short overlay owns that book, so resolve it there. *)
  let strategy_wiring (tc : Dio_engine.Config.trading_config) =
    let base_asset, _ = split_symbol tc.symbol in
    let overlay = controller_for_leg tc in
    let owner_instances =
      let exact =
        Dio_engine.Config.get_overlay_instances_for
          ~exchange:tc.exchange
          ~symbol:tc.symbol
      in
      if exact <> []
      then exact
      else
        (* Fall back to the base asset when the owner symbol was written in the
           overlay's bare form (HYPE vs HYPE/USDC). *)
        Dio_engine.Config.get_overlay_instances ()
        |> List.filter (fun (o : Dio_engine.Config.overlay_instance) ->
          String.equal
            (Dio_engine.Config.normalize_exchange o.oi_owner_exchange)
            (Dio_engine.Config.normalize_exchange tc.exchange)
          && String.equal
               (Dio_engine.Config.base_coin_of_symbol o.oi_owner_symbol)
               base_asset)
    in
    let perp_exchange, perp_coin =
      match overlay with
      | Some c -> c.oc_hedge_exchange, c.oc_hedge_coin
      | None ->
        (match flow_short_perp owner_instances with
         | Some venue -> venue
         | None -> tc.exchange, base_asset)
    in
    overlay, owner_instances, perp_exchange, perp_coin
  in
  let strategies =
    List.map
      (fun (tc : Dio_engine.Config.trading_config) ->
        let overlay, owner_instances, perp_exchange, perp_coin = strategy_wiring tc in
        let strategy_json =
          match tc.strategy with
          | "Ladder" | "jacobs_ladder" -> json_of_grid_strategy tc.exchange tc.symbol
          | "" ->
            (match overlay with
             | Some _ -> `Assoc [ "type", `String "Carry" ]
             | None -> `Assoc [ "type", `String "Inventory" ])
          | other -> `Assoc [ "type", `String other ]
        in
        (* Derived from the live short when one is open: the runtime re-derives the ladder
           at startup, so these are the rungs and trail LEFT to max_ratio. *)
        let strategy_json =
          match overlay, strategy_json with
          | Some c, `Assoc fields ->
            let p = c.oc_params in
            let venue_leverage = Dio_engine.Domain_spawner.overlay_venue_leverage c in
            let config_ladder =
              Dio_engine.Domain_spawner.derive_overlay_ladder ~leverage:venue_leverage p
            in
            let live =
              let acc = (Dio_engine.Overlay_inventory.aggregate c).total in
              match
                Dio_exchange.Market_context.get_position
                  ~exchange:c.oc_hedge_exchange
                  ~coin:c.oc_hedge_coin
              with
              | Some pos when acc > 0.0 && pos.qty < -0.0001 ->
                let ratio =
                  Float.min (p.max_ratio_pct /. 100.0) (Float.abs pos.qty /. acc)
                in
                Dio_engine.Domain_spawner.derive_overlay_ladder
                  ~start_ratio:ratio
                  ~leverage:venue_leverage
                  p
              | _ -> config_ladder
            in
            `Assoc
              (fields
               @ [ ( "ladder"
                   , `Assoc
                       [ "rungs", `Int live.ol_num_rungs
                       ; "trail_pct", `Float live.ol_max_trail_pct
                       ; "start_ratio_pct", `Float (live.ol_start_ratio *. 100.0)
                       ; "max_ratio_pct", `Float (live.ol_max_ratio *. 100.0)
                       ] )
                 ])
          | _ -> strategy_json
        in
        let base_asset, quote_currency = split_symbol tc.symbol in
        let market_json =
          json_of_market_data tc.exchange tc.symbol base_asset quote_currency
        in
        let longs =
          owner_instances |> sale_funded_instances |> List.filter_map json_of_overlay_long
        in
        ( tc.symbol
        , `Assoc
            [ "exchange", `String tc.exchange
            ; "strategy", strategy_json
            ; "market", market_json
            ; "perp", json_of_perp ~exchange:perp_exchange ~coin:perp_coin
            ; "longs", `List longs
            ; "oracle", oracle_of tc.symbol
            ; "qty", `String tc.qty
            ; "grid_interval_lo", `Float (fst tc.grid_interval)
            ; "grid_interval_hi", `Float (snd tc.grid_interval)
            ; "accumulation_buffer_lo", `Float (fst tc.accumulation_buffer)
            ; "accumulation_buffer_hi", `Float (snd tc.accumulation_buffer)
            ; "sell_mult", `String tc.sell_mult
            ] ))
      strategy_assets
  in
  (* Aggregate balances from all registered exchanges, enriched with ticker data and open
     sell orders. Inventory-only legs are intentionally absent from [strategy_assets], so
     their balance rows are not filtered out and appear under "balances". *)
  let configured_symbols =
    List.map
      (fun (tc : Dio_engine.Config.trading_config) -> tc.exchange, tc.symbol)
      strategy_assets
  in
  let exchange_names = Exchange.Registry.get_all_names () in
  let all_balances =
    List.concat_map
      (fun exch_name ->
        match Exchange.Registry.get exch_name with
        | None -> []
        | Some (module Ex) ->
          List.filter_map
            (fun (asset, bal) ->
              let quote =
                match Exchange.Types.exchange_of_string exch_name with
                | Hyperliquid | Lighter -> "USDC"
                | Kraken | Ibkr | Alpaca | Custom _ -> "USD"
              in
              let is_equity_exch =
                match Exchange.Types.exchange_of_string exch_name with
                | Alpaca | Ibkr -> true
                | _ -> false
              in
              let symbol =
                if is_equity_exch && not (String.contains asset '/')
                then asset
                else asset ^ "/" ^ quote
              in
              (* Skip assets already covered by a configured strategy *)
              let is_configured =
                List.exists
                  (fun (ex, sym) ->
                    ex = exch_name
                    && (sym = symbol || sym = asset || fst (split_symbol sym) = asset))
                  configured_symbols
              in
              if is_configured
              then None
              else (
                let is_quote =
                  asset = "USD"
                  || asset = "USDC"
                  || asset = "ZUSD"
                  || asset = "USDT"
                  || asset = quote
                  || asset = "USDe"
                in
                let tob =
                  match Ex.get_top_of_book ~symbol with
                  | Some (b, bs, a, as_) when b > 0.0 || a > 0.0 -> Some (b, bs, a, as_)
                  | _ ->
                    if is_quote
                    then None
                    else
                      List.find_map
                        (fun other_exch ->
                          if other_exch = exch_name
                          then None
                          else (
                            match Exchange.Registry.get other_exch with
                            | None -> None
                            | Some (module OtherEx) ->
                              let other_quote =
                                match Exchange.Types.exchange_of_string other_exch with
                                | Hyperliquid | Lighter -> "USDC"
                                | Kraken | Ibkr | Alpaca | Custom _ -> "USD"
                              in
                              let other_sym = asset ^ "/" ^ other_quote in
                              (match OtherEx.get_top_of_book ~symbol:other_sym with
                               | Some (b, bs, a, as_) when b > 0.0 || a > 0.0 ->
                                 Some (b, bs, a, as_)
                               | _ ->
                                 (match OtherEx.get_top_of_book ~symbol:asset with
                                  | Some (b, bs, a, as_) when b > 0.0 || a > 0.0 ->
                                    Some (b, bs, a, as_)
                                  | _ -> None))))
                        exchange_names
                in
                let bid_json, ask_json =
                  match tob with
                  | Some (b, _, a, _) -> `Float b, `Float a
                  | None -> if is_quote then `Float 1.0, `Float 1.0 else `Null, `Null
                in
                let staked_balance =
                  try Ex.get_staked_balance ~asset with
                  | _ -> 0.0
                in
                let tradeable_balance =
                  try Ex.get_tradeable_balance ~asset with
                  | _ -> bal
                in
                let available_balance =
                  try Ex.get_available_balance_fast ~asset () with
                  | _ -> Float.nan
                in
                (* Open sell orders for this symbol; also query all symbol stores for this
                   asset to catch orders under alternative symbol keys. *)
                let open_orders = Ex.get_open_orders ~symbol in
                let asset_orders = Ex.get_all_orders_for_asset ~asset in
                let seen = Hashtbl.create 8 in
                let unique_orders =
                  List.filter
                    (fun (o : Exchange.Types.open_order) ->
                      if Hashtbl.mem seen o.order_id
                      then false
                      else (
                        Hashtbl.replace seen o.order_id ();
                        true))
                    (open_orders @ asset_orders)
                in
                let sell_orders =
                  List.filter
                    (fun (o : Exchange.Types.open_order) ->
                      o.side = Exchange.Types.Sell && o.remaining_qty > 0.0)
                    unique_orders
                in
                let sell_orders_json =
                  `List
                    (List.map
                       (fun (o : Exchange.Types.open_order) ->
                         `Assoc
                           [ "id", `String o.order_id
                           ; "price", `Float (Option.value o.limit_price ~default:0.0)
                           ; "qty", `Float o.remaining_qty
                           ; ( "owner"
                             , `String
                                 (order_owner o.user_ref) )
                           ])
                       sell_orders)
                in
                let pos =
                  try Ex.get_orderbook_position ~symbol with
                  | _ -> 0
                in
                let ob_event =
                  if pos > 0
                  then (
                    match
                      try Ex.read_orderbook_events ~symbol ~start_pos:(pos - 1) with
                      | _ -> []
                    with
                    | ev :: _ -> Some ev
                    | [] -> None)
                  else None
                in
                let bids_json =
                  match ob_event with
                  | Some ev ->
                    `List
                      (Array.to_list
                         (Array.map
                            (fun (p, q) -> `Assoc [ "price", `Float p; "qty", `Float q ])
                            ev.bids))
                  | None ->
                    (match tob with
                     | Some (b, bs, _, _) ->
                       `List [ `Assoc [ "price", `Float b; "qty", `Float bs ] ]
                     | None -> `List [])
                in
                let asks_json =
                  match ob_event with
                  | Some ev ->
                    `List
                      (Array.to_list
                         (Array.map
                            (fun (p, q) -> `Assoc [ "price", `Float p; "qty", `Float q ])
                            ev.asks))
                  | None ->
                    (match tob with
                     | Some (_, _, a, as_) ->
                       `List [ `Assoc [ "price", `Float a; "qty", `Float as_ ] ]
                     | None -> `List [])
                in
                Some
                  (`Assoc
                    [ "exchange", `String exch_name
                    ; "asset", `String asset
                    ; "symbol", `String symbol
                    ; "balance", `Float bal
                    ; "staked_balance", `Float staked_balance
                    ; "tradeable_balance", `Float tradeable_balance
                    ; ( "available_balance"
                      , if Float.is_finite available_balance
                        then `Float available_balance
                        else `Null )
                    ; "bid", bid_json
                    ; "ask", ask_json
                    ; "bids", bids_json
                    ; "asks", asks_json
                    ; "sell_orders", sell_orders_json
                    ; "sell_count", `Int (List.length sell_orders)
                    ])))
            (Ex.get_all_balances ()))
      exchange_names
  in
  (* A disabled ladder still holds its perp: the short and its resting close live on the
     venue, not in the config. Attach any open position whose asset has no strategy row to
     that asset's balance row, preferring the row on the position's own venue. One row per
     position, so a Kraken and a Hyperliquid balance for the same coin never both show it. *)
  let all_balances =
    let strategy_bases =
      List.map
        (fun (tc : Dio_engine.Config.trading_config) ->
          Dio_engine.Config.base_coin_of_symbol tc.symbol)
        strategy_assets
    in
    let strategy_perps =
      List.map
        (fun (tc : Dio_engine.Config.trading_config) ->
          let _, _, perp_exchange, perp_coin = strategy_wiring tc in
          perp_exchange, perp_coin)
        strategy_assets
    in
    let orphan_positions =
      List.concat_map
        (fun exch ->
          let acc = ref [] in
          Dio_exchange.Market_context.iter_positions ~exchange:exch (fun p ->
            acc := (exch, p) :: !acc);
          List.rev !acc)
        exchange_names
      |> List.filter (fun (exchange, (p : Dio_exchange.Market_context.position)) ->
        abs_float p.qty > 1e-12
        && not
             (position_belongs_to_strategy
                ~strategy_perps
                ~strategy_bases
                ~exchange
                ~coin:p.coin))
    in
    let rows = Array.of_list all_balances in
    let row_str i name =
      match rows.(i) with
      | `Assoc fields ->
        (match List.assoc_opt name fields with
         | Some (`String s) -> Some s
         | _ -> None)
      | _ -> None
    in
    let row_positive i =
      match rows.(i) with
      | `Assoc fields ->
        (match List.assoc_opt "balance" fields with
         | Some (`Float v) -> v > 0.0
         | _ -> false)
      | _ -> false
    in
    let attach = Hashtbl.create 8 in
    (* Positions with no balance row of their own still get rendered: a perp leg is real
       exposure whether or not the spot side is still held. *)
    let orphaned = ref [] in
    List.iter
      (fun (exch, (p : Dio_exchange.Market_context.position)) ->
        let base = strategy_base_of_coin p.coin in
        (* The client drops zero-balance rows, so a funded row outranks a bare venue
           match: otherwise the position lands on a row nothing renders. *)
        let score i =
          if row_str i "asset" <> Some base
          then -1
          else (
            let venue = row_str i "exchange" = Some exch in
            let funded = row_positive i in
            if venue && funded then 3 else if funded then 2 else if venue then 1 else 0)
        in
        let best = ref None in
        Array.iteri
          (fun i _ ->
            let s = score i in
            if s >= 0
               &&
               match !best with
               | None -> true
               | Some (_, bs) -> s > bs
            then best := Some (i, s))
          rows;
        match !best with
        | Some (i, _) when not (Hashtbl.mem attach i) ->
          Hashtbl.replace attach i (json_of_perp ~exchange:exch ~coin:p.coin)
        | _ -> orphaned := (base, exch, p.coin) :: !orphaned)
      orphan_positions;
    let attached_rows =
      Array.to_list
        (Array.mapi
           (fun i row ->
             match Hashtbl.find_opt attach i, row with
             | Some perp, `Assoc fields -> `Assoc (fields @ [ "perp", perp ])
             | _ -> row)
           rows)
    in
    (* A synthesized row carries no spot balance, so the mark doubles as its price and the
       client keeps it on the strength of [perp] alone. *)
    let synthetic_row (base, exch, coin) =
      let perp = json_of_perp ~exchange:exch ~coin in
      let mark =
        match perp with
        | `Assoc fields ->
          (match List.assoc_opt "mark" fields with
           | Some (`Float m) -> m
           | _ -> 0.0)
        | _ -> 0.0
      in
      `Assoc
        [ "exchange", `String exch
        ; "asset", `String base
        ; "symbol", `String coin
        ; "balance", `Float 0.0
        ; "staked_balance", `Float 0.0
        ; "tradeable_balance", `Float 0.0
        ; "available_balance", `Null
        ; "bid", `Float mark
        ; "ask", `Float mark
        ; "bids", `List []
        ; "asks", `List []
        ; "sell_orders", `List []
        ; "sell_count", `Int 0
        ; "perp", perp
        ]
    in
    attached_rows @ List.rev_map synthetic_row !orphaned
  in
  `Assoc
    [ "type", `String "snapshot"
    ; "timestamp", `Float now
    ; "uptime_s", `Float uptime
    ; "fear_and_greed", fng
    ; "memory", json_of_memory ()
    ; "connections", `List (List.map json_of_connection_snapshot connections)
    ; "domains", json_of_domains ()
    ; "strategies", `Assoc strategies
    ; "oracle", `Assoc oracle_by_symbol
    ; "exposure", json_of_exposures ()
    ; "all_balances", `List all_balances
    ; "recent_fills", json_of_recent_fills ()
    ; "latencies", json_of_domain_latencies ()
    ; "oracle_latency", json_of_oracle_latency ()
    ; "parse_worker", json_of_parse_worker ()
    ; "caches", `Assoc (json_of_caches ())
    ; "logs", Logging.recent_json ()
    ]
;;

(** Builds a full JSON snapshot and serializes it to a string. *)
let snapshot_to_string () =
  let json = build_snapshot () in
  Yojson.Basic.to_string json
;;
