(* Order construction and lock-free dispatch (strategy-agnostic). *)

open Strategy_common
open Strategy_state
open Strategy_venue
open Strategy_reservation
module Sell_orders = Strategy_sell_orders

(** Shared order ringbuffer across all strategy domains. *)
let order_buffer = LockFreeQueue.create ()

(** Accessor for the shared order ringbuffer. *)
let get_order_buffer () = order_buffer

(** Cumulative orders rejected because the egress ring was full. A full ring is
    backpressure, not a lost message: the caller gets [false] and the strategy re-emits on
    a later cycle. Logging is rate-limited by powers of two so sustained overload does not
    turn the hot path into a log storm. *)
let dropped_orders = Atomic.make 0

let record_dropped_order ~operation_str (order : strategy_order) =
  let n = Atomic.fetch_and_add dropped_orders 1 + 1 in
  if n land (n - 1) = 0
  then
    Logging.warn_f
      ~section
      "Order ringbuffer full: %d order(s) dropped cumulative (last: %s %s %s)"
      n
      operation_str
      (string_of_order_side order.side)
      order.symbol
;;

(** Records an emitted order into the active trace recorder (no-op when tracing is off).
    The observation record is built only when a recorder is registered for the symbol. *)
let record_emitted (order : strategy_order) =
  if Strategy_event_recorder.is_active order.symbol
  then
    Strategy_event_recorder.record_emitted_if_active
      { Strategy_trace.em_op =
          (match order.operation with
           | Place -> "place"
           | Amend -> "amend"
           | Cancel -> "cancel")
      ; em_symbol = order.symbol
      ; em_side =
          (match order.side with
           | Buy -> "buy"
           | Sell -> "sell")
      ; em_qty = order.qty
      ; em_price = Option.value order.price ~default:nan
      ; em_post_only = order.post_only
      ; em_order_id = order.order_id
      }
;;

(** Emit an emitted order intent to the decision-flow stream (opt-in). Centralized here so
    every place/amend/cancel — the canonical "order sent" moment — becomes one block,
    regardless of which strategy branch produced it. Places and cancels are discrete and
    always shown; amends are deduplicated per symbol/side so a trailing buy does not
    repeat the same rung. No-op when the flow layer is disabled (a single boolean read). *)
let emit_flow_order (order : strategy_order) =
  if Flow_log.enabled ()
  then (
    let side_str =
      match order.side with
      | Buy -> "BUY"
      | Sell -> "SELL"
    in
    let price_str =
      match order.price with
      | Some p -> Printf.sprintf "%.4f" p
      | None -> "mkt"
    in
    let venue_str =
      Printf.sprintf
        "%s · tif %s%s"
        order.exchange
        order.time_in_force
        (if order.post_only then " · post-only" else "")
    in
    let fields () =
      match order.operation with
      | Cancel -> [ "venue", venue_str; "id", Option.value order.order_id ~default:"?" ]
      | Place | Amend ->
        [ "venue", venue_str
        ; "qty", Printf.sprintf "%.8g" order.qty
        ; "px", price_str
        ; ( "id"
          , match order.order_id with
            | Some i -> i
            | None -> "new" )
        ; "strat", string_of_strategy_id order.strategy
        ]
    in
    match order.operation with
    | Cancel ->
      Flow_log.event
        ~section:order.symbol
        ~category:Flow_log.Cancel
        ~headline:
          (Printf.sprintf
             "%s cancel %s"
             side_str
             (Option.value order.order_id ~default:"?"))
        ~fields:(fields ())
    | Place ->
      Flow_log.event
        ~section:order.symbol
        ~category:Flow_log.Send
        ~headline:
          (Printf.sprintf
             "%s %s @ %s"
             side_str
             (Printf.sprintf "%.8g" order.qty)
             price_str)
        ~fields:(fields ())
    | Amend ->
      Flow_log.digest
        ~section:order.symbol
        ~key:(order.symbol ^ ":amend:" ^ side_str)
        ~signature:(Printf.sprintf "%s|%.8g|%s" side_str order.qty price_str)
        ~category:Flow_log.Amend
        ~headline:
          (Printf.sprintf
             "%s %s -> %s"
             side_str
             (Printf.sprintf "%.8g" order.qty)
             price_str)
        ~fields)
;;

let create_place_order
  ?(reduce_only = false)
  ?time_in_force
  ?(order_type = "limit")
  ?userref
  ?(market = Spot)
  dup_key
  asset_symbol
  side
  qty
  price
  post_only
  strategy
  exchange
  =
  let ecfg = get_exchange_config exchange in
  let tif =
    match time_in_force with
    | Some t -> t
    | None -> ecfg.time_in_force
  in
  { operation = Place
  ; order_id = None
  ; symbol = asset_symbol
  ; market
  ; exchange
  ; side
  ; order_type
  ; qty
  ; price
  ; time_in_force = tif
  ; post_only
  ; reduce_only
  ; userref = Some (Option.value userref ~default:strategy_userref_grid)
  ; strategy
  ; duplicate_key = dup_key
  }
;;

(** Constructs an Amend strategy_order targeting [order_id]. *)
let create_amend_order
  ?(dup_key = "")
  ?(reduce_only = false)
  ?time_in_force
  ?(market = Spot)
  order_id
  asset_symbol
  side
  qty
  price
  post_only
  strategy
  exchange
  =
  let ecfg = get_exchange_config exchange in
  { operation = Amend
  ; order_id = Some order_id
  ; symbol = asset_symbol
  ; market
  ; exchange
  ; side
  ; order_type = "limit"
  ; qty
  ; price
  ; time_in_force = Option.value time_in_force ~default:ecfg.time_in_force
  ; post_only
  ; reduce_only
  ; userref = None
  ; strategy
  ; duplicate_key = dup_key
  }
;;

(** Constructs a Cancel strategy_order targeting [order_id]. [side] is the side of the
    order being cancelled: [push_order] uses it to latch the matching in-flight cancel
    marker, so a sell cancel must not be tagged [Buy]. *)
let create_cancel_order
  ?(market = Spot)
  ?(side = Buy)
  order_id
  asset_symbol
  strategy
  exchange
  =
  { operation = Cancel
  ; order_id = Some order_id
  ; symbol = asset_symbol
  ; market
  ; exchange
  ; side
  ; order_type = "limit"
  ; qty = 0.0
  ; price = None
  ; time_in_force = "GTC"
  ; post_only = false
  ; reduce_only = false
  ; userref = None
  ; strategy
  ; duplicate_key = ""
  }
;;

(** Place-order constructor with the Ladder strategy. *)
let create_order dup_key asset_symbol side qty price post_only exchange =
  create_place_order dup_key asset_symbol side qty price post_only Ladder exchange
;;

(** Pushes [order] to the ringbuffer. Returns true on success, false on duplicate key or
    full buffer. *)
let push_order ~now ?state ?(manage_state = true) order =
  let operation_str =
    match order.operation with
    | Place -> "place"
    | Amend -> "amend"
    | Cancel -> "cancel"
  in
  (* Overlay orders must not enter the primary strategy's pending/sell ledger, and must
     not create a state keyed by the perp coin (the perp order symbol is not the spot
     pair). *)
  let state_opt =
    if not manage_state
    then None
    else
      Some
        (match state with
         | Some s -> s
         | None -> get_strategy_state order.symbol)
  in
  match order.operation with
  | Cancel ->
    (match order.order_id with
     | Some _ ->
       let write_result = LockFreeQueue.write order_buffer order in
       (match write_result with
        | Some () ->
          OrderSignal.broadcast ();
          Order_actions.incr order.symbol;
          (match state_opt with
           | Some state ->
             state.last_order_time <- now;
             if order.side = Buy then state.inflight_cancel_buy <- true
           | None -> ());
          record_emitted order;
          emit_flow_order order;
          true
        | None ->
          record_dropped_order ~operation_str order;
          false)
     | None ->
       Logging.warn_f ~section "Cancel operation missing order_id for %s" order.symbol;
       false)
  | _ ->
    let is_duplicate =
      match order.operation with
      | Place -> not (InFlightOrders.add_in_flight_order order.duplicate_key)
      | Amend ->
        (match order.order_id with
         | Some oid -> not (InFlightAmendments.add_in_flight_amendment oid)
         | None -> false)
      | _ -> false
    in
    if is_duplicate
    then false
    else (
      let write_result = LockFreeQueue.write order_buffer order in
      match write_result with
      | Some () ->
        OrderSignal.broadcast ();
        Order_actions.incr order.symbol;
        record_emitted order;
        emit_flow_order order;
        (match state_opt with
         | Some state ->
           state.last_order_time <- now;
           (match order.operation, order.side with
            | Place, Buy -> state.inflight_buy <- true
            | Place, Sell -> state.inflight_sell <- true
            | _ -> ());
           (match order.operation with
            | Place ->
              let order_ecfg = get_exchange_config order.exchange in
              let order_price = Option.value order.price ~default:0.0 in
              let temp_order_id =
                Printf.sprintf
                  "pending_%s_%.2f"
                  (string_of_order_side order.side)
                  order_price
              in
              (* Arm the in-flight sell ledger at dispatch for every venue (including
                 track_pending_sells=false): base leaves the sellable pool when the order
                 is pushed, before any ack or feed visibility, and is released only on a
                 terminal event. *)
              (match order.side with
               | Sell ->
                 arm_sell_commitment
                   ~state
                   ~id:temp_order_id
                   ~price:order_price
                   ~qty:order.qty
               | Buy -> ());
              let skip_pending =
                (not order_ecfg.track_pending_sells) && order.side = Sell
              in
              if not skip_pending
              then (
                let timestamp = now in
                state.pending_orders
                <- (temp_order_id, order.side, order_price, timestamp)
                   :: state.pending_orders;
                match order.side, order.price with
                | Sell, Some price ->
                  Sell_orders.push state.open_sell_orders temp_order_id price order.qty
                | _ -> ())
            | Amend ->
              let temp_order_id =
                Printf.sprintf
                  "pending_amend_%s"
                  (Option.value order.order_id ~default:"unknown")
              in
              let order_price = Option.value order.price ~default:0.0 in
              let timestamp = now in
              state.pending_orders
              <- (temp_order_id, order.side, order_price, timestamp)
                 :: state.pending_orders;
              if order.side = Buy then state.inflight_amend_buy <- true
            | Cancel -> ())
         | None -> ());
        true
      | None ->
        (match order.operation with
         | Place -> ignore (InFlightOrders.remove_in_flight_order order.duplicate_key)
         | Amend ->
           (match order.order_id with
            | Some oid -> ignore (InFlightAmendments.remove_in_flight_amendment oid)
            | None -> ())
         | _ -> ());
        record_dropped_order ~operation_str order;
        false)
;;
