(** Kraken exchange adapter.

    Implements [Exchange_intf.S] for the Kraken exchange. Converts between Kraken-specific
    types and the unified Dio [Types] domain, delegates order actions to [Kraken_actions],
    and reads market data from the per-symbol WebSocket feed caches
    ([Kraken_orderbook_feed], [Kraken_executions_feed], [Kraken_balances_feed]).

    Registered into [Exchange.Registry] at module load time via side-effecting
    [let () = ...] at the bottom of this file. *)

open Lwt.Infix
module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

module Kraken_impl = struct
  let name = "kraken"
  let order_budget_s = Kraken_actions.order_budget_s
  let section = "kraken_module"

  (** In-memory cache mapping symbol to (maker_fee, taker_fee). Populated once at startup
      by [initialize_fees], read on every fill by the execution feeds.

      A [Cow_table], not a [Hashtbl]: the writes land on the startup fiber while the
      execution feeds read from their own domains, and an unsynchronized [Hashtbl] read
      concurrent with a resize is undefined behavior. The keyspace is the configured
      symbol list, so the bucket count below is comfortably oversized. Note this is the
      venue-level, no-TTL fee view; [Dio_strategies.Fee_cache] is the separate
      engine-level cache that strategies read. *)
  let fee_cache : (string, float * float) Ds.Cow_table.t =
    Ds.Cow_table.create ~shard_count:Concurrency.Cache_limits.kraken_fee_cache_buckets ()
  ;;

  (** Maps a unified [Types.order_type] to the Kraken API string representation. *)
  let string_of_order_type = function
    | Types.Limit -> "limit"
    | Types.Market -> "market"
    | Types.StopLoss -> "stop-loss"
    | Types.TakeProfit -> "take-profit"
    | Types.StopLossLimit -> "stop-loss-limit"
    | Types.TakeProfitLimit -> "take-profit-limit"
    | Types.SettlPosition -> "settl-position"
    | Types.Other s -> s
  ;;

  (** Maps a unified [Types.side] to a Kraken API side string. *)
  let string_of_side = function
    | Types.Buy -> "buy"
    | Types.Sell -> "sell"
  ;;

  (** Maps a unified [Types.time_in_force] to a Kraken API TIF string. *)
  let string_of_time_in_force = function
    | Types.GTC -> "GTC"
    | Types.IOC -> "IOC"
    | Types.FOK -> "FOK"
  ;;

  (** Converts a Kraken execution feed order status to the unified [Types] status. *)
  let status_of_kraken_status = function
    | Kraken_executions_feed.PendingNewStatus -> Types.Pending
    | Kraken_executions_feed.NewStatus -> Types.New
    | Kraken_executions_feed.PartiallyFilledStatus -> Types.PartiallyFilled
    | Kraken_executions_feed.FilledStatus -> Types.Filled
    | Kraken_executions_feed.CanceledStatus -> Types.Canceled
    | Kraken_executions_feed.ExpiredStatus -> Types.Expired
    | Kraken_executions_feed.RejectedStatus -> Types.Rejected
    | Kraken_executions_feed.UnknownStatus s -> Types.Unknown s
  ;;

  (** Converts a Kraken execution feed side to the unified [Types.side]. *)
  let side_of_kraken_side = function
    | Kraken_executions_feed.Buy -> Types.Buy
    | Kraken_executions_feed.Sell -> Types.Sell
  ;;

  (** Converts an optional unified retry config to [Kraken_actions.retry_config]. *)
  let convert_retry_config (config : Types.retry_config option) =
    match config with
    | Some c ->
      Some
        { Kraken_actions.max_attempts = c.max_attempts
        ; base_delay_ms = c.base_delay_ms
        ; max_delay_ms = c.max_delay_ms
        ; backoff_factor = c.backoff_factor
        }
    | None -> None
  ;;

  (** Submits a new order via [Kraken_actions.place_order]. Converts unified types to
      Kraken API strings, delegates the call, and maps the response back to
      [Types.place_order_result]. *)
  let place_order
    ~token
    ~order_type
    ~side
    ~qty
    ~symbol
    ?limit_price
    ?time_in_force
    ?post_only
    ?reduce_only
    ?order_userref
    ?cl_ord_id
    ?trigger_price
    ?display_qty
    ?retry_config
    ()
    =
    let kraken_order_type = string_of_order_type order_type in
    let kraken_side = string_of_side side in
    let time_in_force_str = Option.map string_of_time_in_force time_in_force in
    let actual_retry_config = convert_retry_config retry_config in
    (Kraken_order_transport.active ()).place_order
      ~token
      ~order_type:kraken_order_type
      ~side:kraken_side
      ~order_qty:qty
      ~symbol
      ?limit_price
      ?time_in_force:time_in_force_str
      ?post_only
      ?reduce_only
      ?order_userref
      ?cl_ord_id
      ?trigger_price
      ?display_qty
      ?retry_config:actual_retry_config
      ()
    >|= function
    | Ok (res : Kraken_common_types.add_order_result) ->
      (* Index the id immediately. A cancel can be acked before the venue's [new] frame
         arrives, and the cancel path resolves its symbol through this index: without the
         eager entry the cancel is dropped and the order's hold caps the account's
         tradeable quote until the next process restart. *)
      let feed_side =
        if String.equal kraken_side "buy"
        then Kraken_executions_feed.Buy
        else Kraken_executions_feed.Sell
      in
      Kraken_executions_feed.register_placement
        ~order_id:res.order_id
        ~symbol
        ~side:feed_side;
      Ok
        { Types.order_id = res.order_id
        ; cl_ord_id = res.cl_ord_id
        ; order_userref = res.order_userref
        }
    | Error e -> Error e
  ;;

  (** Amend an existing order via [Kraken_actions.amend_order].

      Requires the order to exist in the local execution feed cache before dispatching. If
      absent (e.g. due to WS reconnect lag) returns [Error] immediately so the strategy
      can recover via fresh placement.

      When [qty] is not provided, the cached [order_qty] is used as the effective
      quantity, matching the Hyperliquid adapter convention.

      On success, proactively updates the cached limit price in [Kraken_executions_feed]
      so that the order executor's duplicate-check sees the new price before the async WS
      amended event arrives. *)
  let amend_order
    ~token
    ~order_id
    ?cl_ord_id
    ?qty
    ?limit_price
    ?post_only
    ?reduce_only:_
    ?time_in_force:_
    ?trigger_price
    ?display_qty
    ?symbol
    ?retry_config
    ()
    =
    (* Validate existence in local WS cache before dispatching the amend. Returns Error if
       missing so the strategy can fall back to re-placement. *)
    let sym = Option.value symbol ~default:"" in
    match Kraken_executions_feed.find_order_everywhere order_id with
    | None ->
      Logging.warn_f
        ~section
        "amend_order: order %s not in local cache%s — returning error for clean recovery"
        order_id
        (if sym <> "" then Printf.sprintf " [%s]" sym else "");
      Lwt.return (Error (Printf.sprintf "Order not found for amendment: %s" order_id))
    | Some existing ->
      let effective_qty =
        match qty with
        | Some q -> q
        | None -> existing.order_qty
      in
      let actual_retry_config = convert_retry_config retry_config in
      (Kraken_order_transport.active ()).amend_order
        ~token
        ~order_id
        ?cl_ord_id
        ~order_qty:effective_qty
        ?limit_price
        ?post_only
        ?trigger_price
        ?display_qty
        ?symbol
        ?retry_config:actual_retry_config
        ()
      >|= (function
       | Ok (res : Kraken_common_types.amend_order_result) ->
         (* Eagerly update cached limit_price so the executor sees the new price before
            the async WS amended event arrives. *)
         (match limit_price with
          | Some new_price when sym <> "" ->
            Kraken_executions_feed.update_open_order_price
              ~symbol:sym
              ~order_id
              ~new_price
          | _ -> ());
         Ok
           { Types.original_order_id = res.order_id
           ; Types.new_order_id = res.order_id
           ; Types.amend_id = Some res.amend_id
           ; Types.cl_ord_id = res.cl_ord_id
           }
       | Error e -> Error e)
  ;;

  (** Cancel one or more orders via [Kraken_actions.cancel_orders]. Accepts any
      combination of order_ids, cl_ord_ids, or order_userrefs. Returns a list of
      [Types.cancel_order_result] on success. *)
  let cancel_orders ~token ?order_ids ?cl_ord_ids ?order_userrefs ?symbol ?retry_config ()
    =
    let actual_retry_config = convert_retry_config retry_config in
    (Kraken_order_transport.active ()).cancel_orders
      ~token
      ?order_ids
      ?cl_ord_ids
      ?order_userrefs
      ?retry_config:actual_retry_config
      ()
    >|= function
    | Ok (res_list : Kraken_common_types.cancel_order_result list) ->
      let mapped =
        List.map
          (fun (r : Kraken_common_types.cancel_order_result) ->
            (* Eagerly retire the cancelled order so its quote/base hold stops capping the
               tradeable balance now, not whenever the executions echo lands. *)
            (match
               match Kraken_executions_feed.find_order_everywhere r.order_id with
               | Some o -> Some o.symbol
               | None -> symbol
             with
             | Some s ->
               Kraken_executions_feed.remove_open_order ~symbol:s ~order_id:r.order_id
             | None -> ());
            { Types.order_id = r.order_id; cl_ord_id = r.cl_ord_id })
          res_list
      in
      Ok mapped
    | Error e -> Error e
  ;;

  (* -- Market data accessors ------------------------------------------- *)

  (** Subscribe to the orderbook feed for the given symbols. Delegates to
      [Kraken_orderbook_feed.subscribe_symbols]. *)
  let subscribe_orderbook ~symbols = Kraken_orderbook_feed.subscribe_symbols symbols

  (** Returns the best bid/ask as [(bid_price, bid_size, ask_price, ask_size)] floats.
      Directly consumes float values provided by [Kraken_orderbook_feed.get_best_bid_ask]. *)
  let get_top_of_book ~symbol =
    match Kraken_orderbook_feed.get_best_bid_ask symbol with
    | Some (bp, bs, ap, as_val) -> Some (bp, bs, ap, as_val)
    | None -> None
  ;;

  let has_orderbook_data ~symbol = Kraken_orderbook_feed.has_orderbook_data symbol

  let get_top_of_book_into ~symbol buf =
    Kraken_orderbook_feed.get_best_bid_ask_into symbol buf
  ;;

  let get_top_of_book_fast ~symbol = Kraken_orderbook_feed.get_best_bid_ask_fast symbol

  (** Open-order holds for [asset]: base held in resting sells plus quote held in resting
      buys. Kraken wallet snapshots report TOTAL balances, so the tradeable figure is
      total minus these holds; otherwise sell sizing reads inventory committed to a
      resting sell and the exchange rejects with EOrder:Insufficient funds. *)
  let open_order_holds asset =
    Kraken_balances_feed.get_pending_sell_qty asset
    +. Kraken_balances_feed.get_pending_buy_quote_value asset
  ;;

  (** Returns the current tradeable balance for [asset] from the balances feed cache:
      trading wallets minus open-order holds. *)
  let get_tradeable_balance ~asset =
    Float.max
      0.0
      (Kraken_balances_feed.get_balance asset
       +. Kraken_balances_feed.get_projected asset
       -. open_order_holds asset)
  ;;

  (** Cached tradeable balance. The returned closure is owned by a single asset domain;
      its refs are never touched by another thread. [open_order_holds] rebuilds
      symbol/order lists (~165 words) per call and runs twice per executable cycle, so the
      hold is recomputed only when the executions feed publishes a new open-orders
      snapshot ([orders_generation]). The common cycle then allocates nothing: the cached
      hold is read from the ref. *)
  let get_tradeable_balance_fast ~asset =
    let store = Kraken_balances_feed.get_balance_store asset in
    let last_hold_gen = ref (-1) in
    let last_hold = ref 0.0 in
    fun () ->
      let gen = Kraken_executions_feed.get_orders_generation () in
      if gen <> !last_hold_gen
      then (
        last_hold_gen := gen;
        last_hold
        := Kraken_balances_feed.get_pending_sell_qty asset
           +. Kraken_balances_feed.get_pending_buy_quote_value asset);
      Float.max
        0.0
        (Kraken_balances_feed.BalanceStore.get_balance store
         +. Kraken_balances_feed.BalanceStore.get_projected store
         -. !last_hold)
  ;;

  (* Kraken's tradeable figure is already hold-netted. *)
  let get_available_balance_fast = get_tradeable_balance_fast

  (** Age of the balances-feed snapshot for [asset], or [None] before the first update. *)
  let get_balance_age_fast ~asset =
    let store = Kraken_balances_feed.get_balance_store asset in
    fun () ->
      let last = Kraken_balances_feed.BalanceStore.get_last_updated store in
      if last > 0.0 then Some (Unix.gettimeofday () -. last) else None
  ;;

  (** Venue time at which the tradeable figure for [asset] last moved. That figure is the
      balances-feed balance minus the holds implied by open orders, and holds come from
      the executions feed's open-orders snapshot, so the newer of the two timestamps is
      the freshness that matters: a cancel moves holds without touching the balances feed. *)
  let resync_market_state ~symbol:_ () = ()

  let get_balance_updated_at ~asset =
    let store = Kraken_balances_feed.get_balance_store asset in
    let balances = Kraken_balances_feed.BalanceStore.get_last_updated store in
    let holds = Kraken_executions_feed.get_orders_snapshot_at () in
    let last = Float.max balances holds in
    if last > 0.0 then Some last else None
  ;;

  let get_balance_updated_at_fast ~asset =
    let store = Kraken_balances_feed.get_balance_store asset in
    fun () ->
      let balances = Kraken_balances_feed.BalanceStore.get_last_updated store in
      let holds = Kraken_executions_feed.get_orders_snapshot_at () in
      let last = Float.max balances holds in
      if last > 0.0 then Some last else None
  ;;

  let get_total_balance ~asset = Kraken_balances_feed.get_total_balance asset
  let get_staked_balance ~asset = Kraken_balances_feed.get_staked_balance asset

  (** Returns all assets with a positive balance as [(asset, balance)] pairs. *)
  let get_all_balances () =
    let assets = Kraken_balances_feed.get_all_assets () in
    List.filter_map
      (fun asset ->
        let bal = Kraken_balances_feed.get_total_balance asset in
        if bal > 0.0 then Some (asset, bal) else None)
      assets
  ;;

  (** Looks up a single open order by symbol and order_id in the executions feed cache.
      Returns a unified [Types.open_order option]. *)
  let get_open_order ~symbol ~order_id =
    match Kraken_executions_feed.get_open_order symbol order_id with
    | Some o ->
      Some
        { Types.order_id = o.order_id
        ; symbol = o.symbol
        ; market = Types.Spot
        ; side = side_of_kraken_side o.side
        ; qty = o.order_qty
        ; cum_qty = o.cum_qty
        ; remaining_qty = o.remaining_qty
        ; limit_price = o.limit_price
        ; status = status_of_kraken_status o.order_status
        ; user_ref = o.order_userref
        ; reduce_only = None
        ; cl_ord_id = o.cl_ord_id
        }
    | None -> None
  ;;

  (** Returns all open orders for [symbol] from the executions feed cache, mapped to
      unified [Types.open_order] records. *)
  let get_open_orders ~symbol =
    let orders = Kraken_executions_feed.get_open_orders symbol in
    List.map
      (fun (o : Kraken_executions_feed.open_order) ->
        { Types.order_id = o.order_id
        ; symbol = o.symbol
        ; market = Types.Spot
        ; side = side_of_kraken_side o.side
        ; qty = o.order_qty
        ; cum_qty = o.cum_qty
        ; remaining_qty = o.remaining_qty
        ; limit_price = o.limit_price
        ; status = status_of_kraken_status o.order_status
        ; user_ref = o.order_userref
        ; reduce_only = None
        ; cl_ord_id = o.cl_ord_id
        })
      orders
  ;;

  let get_all_orders_for_asset ~asset =
    let prefix = asset ^ "/" in
    let all_symbols = Kraken_executions_feed.get_all_symbols () in
    let matching = List.filter (fun sym -> String.starts_with ~prefix sym) all_symbols in
    List.concat_map (fun symbol -> get_open_orders ~symbol) matching
  ;;

  (** Returns the current ring-buffer position for execution events on [symbol]. *)
  let get_execution_feed_position ~symbol =
    Kraken_executions_feed.get_current_position symbol
  ;;

  let get_execution_feed_position_fast ~symbol =
    Kraken_executions_feed.get_current_position_fast symbol
  ;;

  (** Returns [true] once the initial execution snapshot has been ingested for [symbol]. *)
  let has_execution_data ~symbol = Kraken_executions_feed.has_execution_data symbol

  let has_execution_data_fast ~symbol =
    Kraken_executions_feed.has_execution_data_fast symbol
  ;;

  (** Read execution events from [start_pos] onward for [symbol]. Derives [remaining_qty]
      from [order_qty - cum_qty] and coerces status to [Filled] when remaining quantity
      reaches zero to handle cases where the WS event status lags behind the cumulative
      fill quantity. *)
  let read_execution_events ~symbol ~start_pos =
    let events = Kraken_executions_feed.read_execution_events symbol start_pos in
    List.map
      (fun (e : Kraken_executions_feed.execution_event) ->
        let remaining_qty = e.order_qty -. e.cum_qty in
        let effective_status =
          if remaining_qty <= 0.0 && e.order_qty > 0.0
          then Types.Filled
          else status_of_kraken_status e.order_status
        in
        { Types.order_id = e.order_id
        ; market = Types.Spot
        ; order_status = effective_status
        ; limit_price = e.limit_price
        ; side = side_of_kraken_side e.side
        ; remaining_qty
        ; filled_qty = e.cum_qty
        ; avg_price = e.avg_price
        ; timestamp = e.timestamp
        ; venue_time = e.venue_time
        ; is_amended = e.exec_type = Kraken_executions_feed.Amended
        ; cl_ord_id = e.cl_ord_id
        ; fee = e.fee
        ; is_maker = e.is_maker
        })
      events
  ;;

  (** Iterate execution events from [start_pos] for [symbol], applying [f] to each event
      after converting to unified [Types.execution_event]. Uses the same fill-derived
      status coercion as [read_execution_events]. *)
  let iter_execution_events ~symbol ~start_pos f =
    Kraken_executions_feed.iter_execution_events
      symbol
      start_pos
      (fun (e : Kraken_executions_feed.execution_event) ->
         let remaining_qty = e.order_qty -. e.cum_qty in
         let effective_status =
           if remaining_qty <= 0.0 && e.order_qty > 0.0
           then Types.Filled
           else status_of_kraken_status e.order_status
         in
         f
           { Types.order_id = e.order_id
           ; market = Types.Spot
           ; order_status = effective_status
           ; limit_price = e.limit_price
           ; side = side_of_kraken_side e.side
           ; remaining_qty
           ; filled_qty = e.cum_qty
           ; avg_price = e.avg_price
           ; timestamp = e.timestamp
           ; venue_time = e.venue_time
           ; is_amended = e.exec_type = Kraken_executions_feed.Amended
           ; cl_ord_id = e.cl_ord_id
           ; fee = e.fee
           ; is_maker = e.is_maker
           })
  ;;

  (** Returns the current ring-buffer position for orderbook events on [symbol]. *)
  let get_orderbook_position ~symbol = Kraken_orderbook_feed.get_current_position symbol

  let get_orderbook_position_fast ~symbol =
    Kraken_orderbook_feed.get_current_position_fast symbol
  ;;

  (** Read orderbook snapshots from [start_pos] for [symbol]. Each snapshot's levels are
      converted from [Kraken_orderbook_feed.level] (with separate string/float fields) to
      [(price, size)] float tuples in arrays. *)
  let read_orderbook_events ~symbol ~start_pos =
    let events = Kraken_orderbook_feed.read_orderbook_events symbol start_pos in
    List.map
      (fun (ob : Kraken_orderbook_feed.orderbook) ->
        let map_levels levels =
          Array.map
            (fun (l : Kraken_orderbook_feed.level) -> l.price_float, l.size_float)
            levels
        in
        { Types.bids = map_levels ob.bids
        ; asks = map_levels ob.asks
        ; timestamp = ob.timestamp
        })
      events
  ;;

  (** Iterate orderbook snapshots from [start_pos] for [symbol], applying [f] to each
      snapshot after level conversion. *)
  let iter_orderbook_events ~symbol ~start_pos f =
    Kraken_orderbook_feed.iter_orderbook_events
      symbol
      start_pos
      (fun (ob : Kraken_orderbook_feed.orderbook) ->
         let map_levels levels =
           Array.map
             (fun (l : Kraken_orderbook_feed.level) -> l.price_float, l.size_float)
             levels
         in
         f
           { Types.bids = map_levels ob.bids
           ; asks = map_levels ob.asks
           ; timestamp = ob.timestamp
           })
  ;;

  (** Zero-allocation top-of-book iterator. Reads price_float/size_float directly from
      Kraken level records without building converted arrays. *)
  let iter_top_of_book_events ~symbol ~start_pos f =
    Kraken_orderbook_feed.iter_orderbook_events
      symbol
      start_pos
      (fun (ob : Kraken_orderbook_feed.orderbook) ->
         if Array.length ob.bids > 0 && Array.length ob.asks > 0
         then (
           let bid = ob.bids.(0) in
           let ask = ob.asks.(0) in
           f bid.price_float bid.size_float ask.price_float ask.size_float))
  ;;

  (** Fold over all open orders for [symbol] with accumulator [init] and function [f],
      converting each order to unified [Types.open_order]. *)
  let fold_open_orders ~symbol ~init ~f =
    Kraken_executions_feed.fold_open_orders
      symbol
      ~init
      ~f:(fun acc (o : Kraken_executions_feed.open_order) ->
        f
          acc
          { Types.order_id = o.order_id
          ; symbol = o.symbol
          ; market = Types.Spot
          ; side = side_of_kraken_side o.side
          ; qty = o.order_qty
          ; cum_qty = o.cum_qty
          ; remaining_qty = o.remaining_qty
          ; limit_price = o.limit_price
          ; status = status_of_kraken_status o.order_status
          ; user_ref = o.order_userref
          ; reduce_only = None
          ; cl_ord_id = o.cl_ord_id
          })
  ;;

  let iter_open_orders_fast ~symbol f =
    Kraken_executions_feed.fold_open_orders
      symbol
      ~init:()
      ~f:(fun () (o : Kraken_executions_feed.open_order) ->
        let limit_price =
          match o.limit_price with
          | Some p -> p
          | None -> 0.0
        in
        let side_str =
          match o.side with
          | Kraken_executions_feed.Buy -> "buy"
          | Sell -> "sell"
        in
        f o.order_id limit_price o.remaining_qty side_str o.order_userref)
  ;;

  (* Kraken's open-orders generation is account-wide (one executions feed), so the symbol
     is irrelevant. *)
  let get_open_orders_generation ~symbol:_ =
    Kraken_executions_feed.get_orders_generation ()
  ;;

  let drain_open_order_changes ~symbol =
    Kraken_executions_feed.drain_open_order_changes ~symbol
  ;;

  (* -- Instrument metadata accessors ----------------------------------- *)

  (** Returns the minimum price tick size for [symbol], or [None] if unknown. *)
  let get_price_increment ~symbol = Kraken_instruments_feed.get_price_increment symbol

  (** Returns the minimum quantity step for [symbol], or [None] if unknown. *)
  let get_qty_increment ~symbol = Kraken_instruments_feed.get_qty_increment symbol

  (** Returns the minimum order quantity for [symbol], or [None] if unknown. *)
  let get_qty_min ~symbol = Kraken_instruments_feed.get_qty_min symbol

  (** Floors [price] to a valid tick for [symbol]. Falls back to the original value if no
      price increment is known. *)
  let round_price ~symbol ~price =
    match Kraken_instruments_feed.get_price_increment symbol with
    | Some inc -> Kraken_instruments_feed.floor_to_increment price inc
    | None -> price
  ;;

  (** Returns [(maker_fee option, taker_fee option)] from the local fee cache. Lock-free. *)
  let get_fees ~symbol =
    match Ds.Cow_table.find_opt fee_cache symbol with
    | Some f -> Some (fst f), Some (snd f)
    | None -> None, None
  ;;

  (** Fetches fee schedules for [symbols] via [Kraken_get_fee] and populates [fee_cache].
      Intended to be called once at application startup. *)
  let initialize_fees symbols =
    Lwt_list.iter_p
      (fun symbol ->
        Kraken_get_fee.get_fee_info symbol
        >|= function
        | Some info ->
          let maker = Option.value info.maker_fee ~default:0.0 in
          let taker = Option.value info.taker_fee ~default:0.0 in
          Ds.Cow_table.set fee_cache symbol (maker, taker)
        | None -> ())
      symbols
  ;;

  (* Uniform decode entry: route a raw frame to the right feed by its channel, read with
     the allocation-light scanner rather than a JSON DOM. Each feed's
     [process_parse_domain_frame] owns parse + dispatch with the connection's current
     heartbeat and no tick publication (the WS fiber owns tick). *)
  let decode_frame content =
    let channel =
      if String.length content >= 2 && content.[0] = '{'
      then (
        match Json_scan.find_field content 1 (String.length content - 1) "channel" with
        | Some (i, j) -> Json_scan.string_of_span content i j
        | None -> "")
      else ""
    in
    match channel with
    | "book" -> Kraken_orderbook_feed.process_parse_domain_frame content
    | "executions" -> Kraken_executions_feed.process_parse_domain_frame content
    | "balances" -> Kraken_balances_feed.process_parse_domain_frame content
    | _ -> ()
  ;;
end

(* Register the uniform venue decoder for the parse-domain offload route. *)
let () =
  Concurrency.Parse_worker.register_venue_decoder ~venue:"kraken" Kraken_impl.decode_frame
;;

(* Publish the WebSocket adapter as a selectable order-entry transport. The FIX adapter
   registers its own from dio.kraken_fix; Kraken_order_transport picks between them from
   the account tier. *)
let () =
  Kraken_order_transport.register_websocket
    { name = "kraken-websocket"
    ; execution_source = Kraken_order_transport.Execution_from_websocket
    ; place_order = Kraken_actions.place_order
    ; amend_order = Kraken_actions.amend_order
    ; cancel_orders =
        (fun ~token ?order_ids ?cl_ord_ids ?order_userrefs ?retry_config () ->
          Kraken_actions.cancel_orders
            ~token
            ?order_ids
            ?cl_ord_ids
            ?order_userrefs
            ?retry_config
            ())
    ; is_connected = Kraken_trading_client.is_connected
    ; connect_and_monitor =
        (fun ~token ~on_failure ~on_connected ->
          Kraken_trading_client.connect_and_monitor token ~on_failure ~on_connected)
    ; send_ping = Kraken_trading_client.send_ping
    }
;;

(* Register Kraken_impl into the global exchange registry at load time. *)
let () = Exchange.Registry.register (module Kraken_impl)

(* Apply execution fills to the balance store so the oracle reads one figure: the venue
   has no timestamp on its balance frames, so a snapshot-vs-event clock comparison cannot
   prove incorporation. *)
module Tradeable_projection_impl : Exchange.Tradeable_projection.S = struct
  let name = "kraken"

  let apply ~asset ~delta ~id =
    Kraken_balances_feed.apply_tradeable_delta ~asset ~delta ~id
  ;;
end

let () =
  Exchange.Registry.register_tradeable_projection (module Tradeable_projection_impl)
;;

(* Register the oracle data-venue adapter (historical bars, fees, balances, instruments
   for the capital oracle) at load time. *)
let () = Exchange.Oracle.Registry.register (module Kraken_oracle)
