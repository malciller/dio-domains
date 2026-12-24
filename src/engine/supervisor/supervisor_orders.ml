[@@@ocaml.text
  " Central order processing loop. Drains pending orders from all strategy ring buffers\n\
  \    (grid, market maker, hedger) and dispatches them to [Order_executor] via \
   [Lwt.async].\n\
  \    Blocks on [OrderSignal] when idle.\n\n\
  \    Uses a unified dispatch pipeline with strategy-specific callbacks to avoid \
   duplicated\n\
  \    order handling. "]

open Lwt.Infix
open Dio_strategies.Strategy_common
open Supervisor_types
open Supervisor_connection

let section = "order_processor"

type strategy_callbacks =
  { on_place_ok : strategy_order -> string -> unit
  ; on_place_fail : strategy_order -> string -> unit
  ; on_amend_ok : strategy_order -> string -> string -> unit
  ; on_amend_skipped : strategy_order -> string -> unit
  ; on_amend_fail : strategy_order -> string -> string -> unit
  ; on_cancel_ok : strategy_order -> string -> unit
  ; on_cancel_fail : strategy_order -> string -> string -> unit
  }
[@@ocaml.doc
  " Per-strategy callbacks invoked during order lifecycle events. Each strategy supplies\n\
  \    its own implementation to preserve unique behavior. "]

let side_str order =
  match order.side with
  | Buy -> "buy"
  | Sell -> "sell"
;;

let price_str order =
  match order.price with
  | Some p -> Printf.sprintf "%.2f" p
  | None -> "market"
;;

let contains_fragment s fragment =
  let sl = String.length s
  and fl = String.length fragment in
  let rec loop i = i + fl <= sl && (String.sub s i fl = fragment || loop (i + 1)) in
  loop 0
;;

let is_inventory_rejection err =
  let lower = String.lowercase_ascii err in
  contains_fragment lower "not allowed to short"
  || contains_fragment lower "insufficient funds"
  || contains_fragment lower "insufficient balance"
  || contains_fragment lower "insufficient spot balance"
  || contains_fragment lower "insufficient qty"
  || contains_fragment lower "not enough asset balance"
  || contains_fragment lower "qty available"
  || contains_fragment lower "position not found"
  || contains_fragment lower "asset not held"
[@@ocaml.doc
  " True when a placement error means the strategy's inventory view diverged from the\n\
  \    venue: a shorting/capacity rejection proves the venue held the funds (a resting \
   order\n\
  \    the local view missed), or the position was already consumed (an unobserved fill).\n\
  \    Retrying against a stale view re-sells inventory the account no longer has. "]
;;

let reconciliation_in_flight = Atomic.make false

let reconciliation_pending = Atomic.make false
[@@ocaml.doc
  " Set when a rejection arrives during an in-flight reconcile; the running reconcile then\n\
  \    re-runs once after finishing. Dropping it silently is unsafe because its desync may\n\
  \    predate the running reconcile's balance snapshot. "]
;;

let refresh_inventory_state_on_rejection (order : strategy_order) err =
  if String.equal order.exchange "alpaca" && is_inventory_rejection err
  then (
    let rec run ~with_open_orders =
      match Atomic.compare_and_set reconciliation_in_flight false true with
      | false ->
        Atomic.set reconciliation_pending true;
        Logging.warn_f
          ~section
          "Inventory rejection for %s arrived during an in-flight reconcile - queued \
           re-run (%s)"
          order.symbol
          err
      | true ->
        Lwt.async (fun () ->
          Lwt.catch
            (fun () ->
              Logging.warn_f
                ~section
                "Reconciling venue state after inventory-class rejection: %s %s (%s)"
                (side_str order)
                order.symbol
                err;
              let jobs =
                [ Alpaca.Balances.update_balances () ]
                @
                if with_open_orders
                then [ Alpaca.Executions.bootstrap_open_orders () ]
                else []
              in
              Lwt.join jobs)
            (fun exn ->
              Logging.warn_f
                ~section
                "Post-rejection reconciliation failed for %s: %s"
                order.symbol
                (Printexc.to_string exn);
              Lwt.return_unit)
          >>= fun () ->
          Atomic.set reconciliation_in_flight false;
          if Atomic.get reconciliation_pending
          then (
            Atomic.set reconciliation_pending false;
            run ~with_open_orders:true;
            Lwt.return_unit)
          else Lwt.return_unit)
    in
    run ~with_open_orders:(order.side = Sell))
  else ()
[@@ocaml.doc
  " Event-driven reconciliation after an inventory-class placement rejection: re-bootstrap\n\
  \    the venue's open orders and balances; their completion wakeups re-run the symbol's\n\
  \    strategy against fresh state.\n\n\
  \    Alpaca only: its balances are gross (open-order holds are not netted), so a missed\n\
  \    fill leaves the ladder believing it still holds sellable inventory. Other venues\n\
  \    report tradeable (hold-netted) balances. "]
;;

(** Refresh the venue snapshot for [order]'s symbol and wake the owning domain. Used when
    a dispatch outcome is unknown: a place that timed out may still have reached the venue,
    so the strategy's open-order scan must adopt it instead of placing a duplicate. *)
let reconcile_venue_state (order : strategy_order) =
  (match Dio_engine.Order_executor.get_exchange order.exchange with
   | Ok (module Ex : Dio_exchange.Exchange_intf.S) ->
     (try Ex.resync_market_state ~symbol:order.symbol () with
      | _ -> ())
   | Error _ -> ());
  Concurrency.Exchange_wakeup.signal ~symbol:order.symbol;
  if not (String.contains order.symbol '/')
  then Concurrency.Exchange_wakeup.signal ~symbol:(order.symbol ^ "/USDC")
;;

(** Carry recovery is event-driven. A rejected amend can leave the venue order gone
    (Hyperliquid replaces by cancel+create) while the strategy still sees it in the
    open-order cache. Refresh the venue snapshot and wake the owning domain so the overlay
    re-places the entry on this event instead of waiting for the next unrelated tick. *)
let nudge_carry_recovery = reconcile_venue_state

let grid_callbacks : strategy_callbacks =
  { on_place_ok =
      (fun order order_id ->
        Logging.info_f
          ~section
          "\226\156\147 Order placed successfully: %s [%s] %s %.8f @ %s (Order ID: %s)"
          (side_str order)
          (Dio_strategies.Strategy_common.string_of_market order.market)
          order.symbol
          order.qty
          (price_str order)
          order_id;
        (match order.price with
         | Some price ->
           Dio_strategies.Strategy_api.Strategy.enqueue_event
             order.symbol
             (Ack { now = Unix.gettimeofday (); order_id; side = order.side; price })
         | None -> ());
        (* Only the 60s TTL sweep freed this before, so every place for the rung was
           dropped as a duplicate until then. *)
        ignore
          (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
             order.duplicate_key))
  ; on_place_fail =
      (fun order err ->
        Logging.error_f
          ~section
          "\226\156\151 Order placement failed: %s [%s] %s %.8f @ %s - %s"
          (side_str order)
          (Dio_strategies.Strategy_common.string_of_market order.market)
          order.symbol
          order.qty
          (price_str order)
          err;
        refresh_inventory_state_on_rejection order err;
        (* A definite placement failure is reported once as [Failed]; [Failed] already
           clears the pending token, inflight flag, reservation, and duplicate latch.
           Emitting [Rejected] for the same failure as well could retire an unrelated
           tracked buy by price. *)
        Dio_strategies.Strategy_api.Strategy.enqueue_event
          order.symbol
          (Failed { now = Unix.gettimeofday (); side = order.side; reason = err });
        ignore
          (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
             order.duplicate_key))
  ; on_amend_ok =
      (fun order target_order_id new_order_id ->
        Logging.info_f
          ~section
          "\226\156\147 Order amended successfully: %s [%s] %s %.8f @ %s New Order ID: %s"
          (side_str order)
          (Dio_strategies.Strategy_common.string_of_market order.market)
          order.symbol
          order.qty
          (price_str order)
          new_order_id;
        match order.price with
        | Some price ->
          Dio_strategies.Strategy_api.Strategy.enqueue_event
            order.symbol
            (Amended
               { now = Unix.gettimeofday ()
               ; old_id = target_order_id
               ; new_id = new_order_id
               ; side = order.side
               ; price
               })
        | None ->
          Logging.warn_f
            ~section
            "Amendment acknowledged but no price available for strategy update: %s"
            new_order_id)
  ; on_amend_skipped =
      (fun order target_order_id ->
        match order.price with
        | Some price ->
          Dio_strategies.Strategy_api.Strategy.enqueue_event
            order.symbol
            (Amendment_skipped
               { now = Unix.gettimeofday ()
               ; order_id = target_order_id
               ; side = order.side
               ; price
               })
        | None ->
          Logging.warn_f
            ~section
            "Amendment skipped but no price available for strategy update")
  ; on_amend_fail =
      (fun order target_order_id err ->
        Logging.error_f
          ~section
          "\226\156\151 Order amendment failed: %s %s %.8f @ %s - %s"
          (side_str order)
          order.symbol
          order.qty
          (price_str order)
          err;
        Dio_strategies.Strategy_api.Strategy.enqueue_event
          order.symbol
          (Amendment_failed
             { now = Unix.gettimeofday ()
             ; order_id = target_order_id
             ; side = order.side
             ; reason = err
             }))
  ; on_cancel_ok =
      (fun order target_order_id ->
        (* The dispatch already logged the venue result; this is only the state-cleanup
           acknowledgement. *)
        Logging.debug_f ~section "Cancel cleanup enqueued for %s" target_order_id;
        Dio_strategies.Strategy_api.Strategy.enqueue_event
          order.symbol
          (Cancel_cleanup { order_id = target_order_id }))
  ; on_cancel_fail =
      (fun order target_order_id reason ->
        (* The order may still be live: a cleanup here would drop its tracking. Report the
           failure distinctly so the domain keeps the order and only releases the cancel
           latch for the retry. *)
        Dio_strategies.Strategy_api.Strategy.enqueue_event
          order.symbol
          (Cancel_failed { order_id = target_order_id; reason }))
  }
;;

(** Rebuild the full per-instrument in-flight key a carry amend belongs to. The amend
    request carries the logical kind (["carry:entry"], ["carry:recycle:close|ro"]), while
    the registry keys tracked orders by [kind|exchange|instrument(|ro)]. Without this the
    new id would not suppress a duplicate while the venue's open-orders scan catches up. *)
let carry_amend_inflight_key (order : strategy_order) =
  let kind = order.duplicate_key in
  let root =
    let n = String.length kind in
    if n > 3 && String.equal (String.sub kind (n - 3) 3) "|ro"
    then String.sub kind 0 (n - 3)
    else kind
  in
  root
  ^ "|"
  ^ order.exchange
  ^ "|"
  ^ order.symbol
  ^ if order.reduce_only then "|ro" else ""
;;

let hedger_callbacks : strategy_callbacks =
  { on_place_ok =
      (fun order order_id ->
        Logging.info_f
          ~section
          "\226\156\147 Hedger order placed successfully: %s [%s] %s %.8f @ %s (Order \
           ID: %s)"
          (side_str order)
          (Dio_strategies.Strategy_common.string_of_market order.market)
          order.symbol
          order.qty
          (price_str order)
          order_id;
        Dio_strategies.Strategy_common.bind_carry_order
          ~dedup_key:order.duplicate_key
          ~order_id;
        (* Release the placement key on ack, like the grid. The durable duplicate guard is
           the acked id -> kind mapping in [carry_orders] ([has_live_carry_order],
           released by its terminal event or the ack->feed grace), not this short-lived
           latch. *)
        ignore
          (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
             order.duplicate_key))
  ; on_place_fail =
      (fun order err ->
        Logging.error_f
          ~section
          "\226\156\151 Hedger order placement failed: %s [%s] %s %.8f @ %s - %s"
          (side_str order)
          (Dio_strategies.Strategy_common.string_of_market order.market)
          order.symbol
          order.qty
          (price_str order)
          err;
        Dio_strategies.Strategy_common.retire_pending_carry_order
          ~dedup_key:order.duplicate_key;
        (* A terminal failure must free the key too, otherwise a single ALO/post-only
           rejection blocks the next retry until the TTL sweep. *)
        ignore
          (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
             order.duplicate_key))
  ; on_amend_ok =
      (fun order target_id new_id ->
        (* Amend is cancel+replace on Hyperliquid; log it at INFO so a reprice is not
           unexplained order churn. *)
        Logging.info_f
          ~section
          "\226\156\147 Hedger order amended: %s [%s] %s %.8f @ %s (Order ID: %s -> %s)"
          (side_str order)
          (Dio_strategies.Strategy_common.string_of_market order.market)
          order.symbol
          order.qty
          (price_str order)
          target_id
          new_id;
        if order.strategy = Dio_strategies.Strategy_common.Carry
           && not (String.equal order.duplicate_key "")
        then (
          let key = carry_amend_inflight_key order in
          (* A venue amend lands as a new order id. Retire the old mapping first: if the
             old id's terminal event is lost, its full-key mapping would suppress every
             later replace for this kind forever (no entry, no take-profit). *)
          Dio_strategies.Strategy_common.retire_carry_order ~order_id:target_id;
          Dio_strategies.Strategy_common.register_carry_order_id
            ~order_id:new_id
            ~market:
              (match order.market with
               | Dio_strategies.Strategy_common.Spot ->
                 Dio_strategies.Strategy_common.Carry_spot
               | Dio_strategies.Strategy_common.Perp ->
                 Dio_strategies.Strategy_common.Carry_perp)
            ~maker:order.post_only
            ~kind:order.duplicate_key
            ~key;
          if String.equal order.exchange "hyperliquid" && String.equal new_id target_id
          then
            Logging.info_f
              ~section
              "Hedger amend ack carried no replacement id for %s %s"
              order.symbol
              target_id))
  ; on_amend_skipped = (fun _order _target_id -> ())
  ; on_amend_fail =
      (fun order _target_id _err ->
        if order.strategy = Carry then nudge_carry_recovery order)
  ; on_cancel_ok =
      (fun _order target_order_id ->
        (* Retire the canceled carry order so a tracked-order check does not suppress the
           replacement forever, and release its placement latch. The amend path
           re-registers the new id on its ack. *)
        (match
           Dio_strategies.Strategy_common.retire_carry_order_key ~order_id:target_order_id
         with
         | Some key ->
           ignore
             (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order key)
         | None -> ());
        ignore
          (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
             ("overlay:cancel|" ^ target_order_id)))
  ; on_cancel_fail =
      (fun _order target_order_id _reason ->
        (* Only the overlay cancel latch is released: a failed cancel leaves the order
           live, so its carry tracking must survive for the retry. *)
        ignore
          (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
             ("overlay:cancel|" ^ target_order_id)))
  }
;;

let callbacks_for_strategy (order : strategy_order) =
  match order.strategy with
  | Ladder -> grid_callbacks
  | MM -> grid_callbacks
  | Hedger | Carry -> hedger_callbacks
[@@ocaml.doc " Resolves the callbacks for [order]. "]
;;

let is_post_only_rejection err =
  let lower = String.lowercase_ascii err in
  contains_fragment lower "post only" || contains_fragment lower "post-only"
;;

(** Placement outcomes that prove the request never reached the book. Anything else
    (transport/timeout/server/rate-limit/parse/unknown) is ambiguous: the order may still
    be live at the venue, so latches/reservations must be held until reconciliation or a
    terminal event. *)
let place_error_is_definitive err =
  let lower = String.lowercase_ascii err in
  is_post_only_rejection err
  || is_inventory_rejection err
  || contains_fragment lower "validation failed"
  || contains_fragment lower "invalid "
  || contains_fragment lower "not configured"
  || contains_fragment lower "unknown exchange"
  || contains_fragment lower "placement cancelled"
  || contains_fragment lower "duplicate order detected"
  ||
  match Error_handling.classify err with
  | Error_handling.OrderRejected | Error_handling.InvalidRequest -> true
  | Connection | Timeout | RateLimit | ServerError | ParseError | Unknown -> false
;;

let same_order_side
  (venue : Dio_exchange.Exchange_intf.Types.order_side)
  (local : order_side)
  =
  match venue, local with
  | Dio_exchange.Exchange_intf.Types.Buy, Buy
  | Dio_exchange.Exchange_intf.Types.Sell, Sell -> true
  | _ -> false
;;

(** Find a live venue order matching an ambiguous placement so reconciliation can deliver
    the missing ack instead of releasing the latch and duplicating the order. *)
let find_live_place (order : strategy_order) =
  match Dio_engine.Order_executor.get_exchange order.exchange with
  | Error _ -> None
  | Ok (module Ex : Dio_exchange.Exchange_intf.S) ->
    let expected_price =
      match order.price with
      | None -> None
      | Some p ->
        Some
          (try Ex.round_price ~symbol:order.symbol ~price:p with
           | _ -> p)
    in
    let price_ok limit_price =
      match expected_price, limit_price with
      | Some p, Some q ->
        Float.abs (p -. q) <= 1e-4 *. Float.max 1.0 (Float.abs p) +. 1e-12
      | None, None -> true
      | _ -> false
    in
    let qty_ok qty remaining =
      let close a b = Float.abs (a -. b) <= 1e-4 *. Float.max 1.0 (Float.abs b) in
      close qty order.qty || close remaining order.qty
    in
    let userref_ok = function
      | None -> true
      | Some ur -> (match order.userref with None -> true | Some mine -> ur = mine)
    in
    Ex.fold_open_orders
      ~symbol:order.symbol
      ~init:None
      ~f:(fun acc (o : Dio_exchange.Exchange_intf.Types.open_order) ->
        match acc with
        | Some _ -> acc
        | None ->
          let live =
            o.remaining_qty > 0.0
            &&
            match o.status with
            | Dio_exchange.Exchange_intf.Types.Pending
            | New
            | PartiallyFilled -> true
            | _ -> false
          in
          if live
             && same_order_side o.side order.side
             && price_ok o.limit_price
             && qty_ok o.qty o.remaining_qty
             && userref_ok o.user_ref
          then Some o.order_id
          else None)
;;

(** Reconcile an ambiguous placement. If the order is found live at the venue, deliver
    the ack callback; if it is still absent after the bounded grace window, release the
    latches through the normal failure callback. *)
let resolve_ambiguous_place ~orders_placed cb (order : strategy_order) err =
  Logging.warn_f
    ~section
    "Ambiguous placement outcome for %s [%s] %s %.8f @ %s (%s); reconciling and holding \
     placement latches"
    (side_str order)
    (Dio_strategies.Strategy_common.string_of_market order.market)
    order.symbol
    order.qty
    (price_str order)
    err;
  reconcile_venue_state order;
  let rec check attempts =
    if not (InFlightOrders.is_in_flight order.duplicate_key)
    then Lwt.return_unit
    else if attempts <= 0
    then (
      match find_live_place order with
      | Some order_id ->
        Logging.warn_f
          ~section
          "\226\156\147 Confirmed live order %s after ambiguous placement failure; \
           delivering ack"
          order_id;
        Atomic.incr orders_placed;
        cb.on_place_ok order order_id;
        Lwt.return_unit
      | None ->
        if InFlightOrders.is_in_flight order.duplicate_key
        then (
          Logging.error_f
            ~section
            "No venue order confirmed after ambiguous placement for %s %s; releasing \
             latches as failed (%s)"
            (side_str order)
            order.symbol
            err;
          cb.on_place_fail order err);
        Lwt.return_unit)
    else
      Lwt_unix.sleep 1.0
      >>= fun () ->
      if not (InFlightOrders.is_in_flight order.duplicate_key)
      then Lwt.return_unit
      else (
        match find_live_place order with
        | Some order_id ->
          Logging.warn_f
            ~section
            "\226\156\147 Confirmed live order %s after ambiguous placement failure; \
             delivering ack"
            order_id;
          Atomic.incr orders_placed;
          cb.on_place_ok order order_id;
          Lwt.return_unit
        | None ->
          reconcile_venue_state order;
          check (attempts - 1))
  in
  Lwt.async (fun () ->
    Lwt.catch
      (fun () -> check 5)
      (fun exn ->
        Logging.error_f
          ~section
          "Ambiguous placement reconciliation failed for %s %s: %s"
          (side_str order)
          order.symbol
          (Printexc.to_string exn);
        Lwt.return_unit))
;;

(** Deadline for one dispatched order operation, derived from the venue's own worst-case
    retry budget ([S.order_budget_s]). A single constant cannot cover venues whose request
    timeouts differ by 3x. *)
let order_deadline_s = Dio_engine.Order_executor.order_deadline_s

(* Per-symbol send pipeline. One drain can emit several operations for a symbol (place
   then amend, amend then cancel); the venue must see them in that order, and a second
   request must not overtake the first. One Lwt fiber per symbol drains a FIFO queue, so
   at most one request is in flight per symbol and a single deadline timer bounds it. *)
module SymbolKey = struct
  type t = string * string

  let equal = ( = )
  let hash = Hashtbl.hash
end

module SymbolTable = Hashtbl.Make (SymbolKey)

let send_queues : (unit -> unit Lwt.t) Queue.t SymbolTable.t = SymbolTable.create 16
let send_busy : unit SymbolTable.t = SymbolTable.create 16

let rec drain_send_queue key =
  let queue = SymbolTable.find send_queues key in
  if Queue.is_empty queue
  then (
    SymbolTable.remove send_busy key;
    Lwt.return_unit)
  else (
    let task = Queue.pop queue in
    Lwt.catch task (fun exn ->
      Logging.error_f
        ~section
        "Order send pipeline task failed: %s"
        (Printexc.to_string exn);
      Lwt.return_unit)
    >>= fun () -> drain_send_queue key)
;;

let enqueue_send key task =
  let queue =
    match SymbolTable.find_opt send_queues key with
    | Some queue -> queue
    | None ->
      let queue = Queue.create () in
      SymbolTable.add send_queues key queue;
      queue
  in
  Queue.push task queue;
  if not (SymbolTable.mem send_busy key)
  then (
    SymbolTable.add send_busy key ();
    Lwt.async (fun () -> drain_send_queue key))
;;

let once_only resolved f () =
  if Atomic.compare_and_set resolved false true then f () else Lwt.return_unit
[@@ocaml.doc
  " Atomic first-wins latch: runs [f] only if no terminal event has been delivered yet\n\
  \    ([resolved] unset), setting [resolved] on the way. "]
;;

(** Parse a leading decimal number, ignoring trailing punctuation. *)
let float_prefix s =
  let n = String.length s in
  let rec stop i =
    if i >= n
    then i
    else (
      match s.[i] with
      | '0' .. '9' | '.' -> stop (i + 1)
      | _ -> i)
  in
  let rec of_len len =
    if len <= 0
    then None
    else (
      match Float.of_string_opt (String.sub s 0 len) with
      | Some f -> Some f
      | None -> of_len (len - 1))
  in
  of_len (stop 0)
;;

(** BBO reported in a venue rejection, e.g. Hyperliquid's "...post only order would have
    immediately matched, bbo was 80.892@80.893". The rejection-time BBO is fresher than
    the local cache, so retries use it when present. *)
let rejection_bbo err =
  let marker = "bbo was " in
  let marker_len = String.length marker in
  let rec find i =
    if i + marker_len > String.length err
    then None
    else if String.equal (String.sub err i marker_len) marker
    then Some (i + marker_len)
    else find (i + 1)
  in
  match find 0 with
  | None -> None
  | Some start ->
    (match String.index_from_opt err start '@' with
     | None -> None
     | Some at ->
       let bid = float_prefix (String.sub err start (at - start)) in
       let ask = float_prefix (String.sub err (at + 1) (String.length err - at - 1)) in
       (match bid, ask with
        | Some b, Some a when b > 0.0 && a > 0.0 -> Some (b, a)
        | _ -> None))
;;

(** Maker price one spread away from [bbo], with a small tick cushion so the retry cannot
    land on the touch if the market moved again. *)
let maker_retry_price ~side ~price ~bbo =
  let bid, ask = bbo in
  let spread = Float.max (ask -. bid) (Float.max 1e-5 (price *. 1e-5)) in
  match side with
  | Sell -> ask +. spread
  | Buy -> bid -. spread
;;

(** Fresh maker price for a rejected carry post-only order.

    The strategy prices at the top of book it saw on the book event. By the time the REST
    placement lands the market can have moved through that price, so HL rejects the
    post-only order. Prefer the BBO in the rejection itself (the exact book at rejection
    time); fall back to the local cache, then quote one spread away from the new touch: a
    sell at [ask + spread] and a buy at [bid − spread] remain maker orders with a cushion
    for the next move. The retry is driven by the rejection event, not a timer. *)
let post_only_retry_price ?err (order : strategy_order) =
  match order.strategy with
  | Carry when order.post_only ->
    let bbo =
      match err with
      | Some e -> rejection_bbo e
      | None -> None
    in
    let bbo =
      match bbo with
      | Some _ as r -> r
      | None ->
        (match Dio_engine.Order_executor.get_exchange order.exchange with
         | Error _ -> None
         | Ok (module Ex) ->
           (match Ex.get_top_of_book ~symbol:order.symbol with
            | Some (bid, _, ask, _) when bid > 0.0 && ask > 0.0 -> Some (bid, ask)
            | _ -> None))
    in
    (match bbo with
     | None -> None
     | Some bbo ->
       let price = Option.value order.price ~default:0.0 in
       let px = maker_retry_price ~side:order.side ~price ~bbo in
       if px <= 0.0
       then None
       else (
         match Dio_engine.Order_executor.get_exchange order.exchange with
         | Error _ -> Some px
         | Ok (module Ex) ->
           (try Some (Ex.round_price ~symbol:order.symbol ~price:px) with
            | _ -> Some px)))
  | _ -> None
;;

let place_request_of_order (order : strategy_order) =
  { Dio_engine.Order_executor.order_type = order.order_type
  ; side = side_str order
  ; quantity = order.qty
  ; symbol = order.symbol
  ; limit_price = order.price
  ; time_in_force = Some order.time_in_force
  ; post_only = Some order.post_only
  ; margin = None
  ; reduce_only = Some order.reduce_only
  ; order_userref = order.userref
  ; cl_ord_id = None
  ; trigger_price = None
  ; trigger_price_type = None
  ; display_qty = None
  ; fee_preference = None
  ; duplicate_key = order.duplicate_key
  ; exchange = order.exchange
  }
;;

let amend_request_of_order (order : strategy_order) target_order_id =
  { Dio_engine.Order_executor.order_id = target_order_id
  ; cl_ord_id = None
  ; new_quantity = Some order.qty
  ; new_limit_price = order.price
  ; limit_price_type = None
  ; post_only = Some order.post_only
  ; reduce_only = Some order.reduce_only
  ; time_in_force = Some order.time_in_force
  ; new_trigger_price = None
  ; trigger_price_type = None
  ; new_display_qty = None
  ; deadline = None
  ; symbol = Some order.symbol
  ; exchange = order.exchange
  }
;;

let dispatch_place_failure ~orders_placed cb (order : strategy_order) err =
  if place_error_is_definitive err
  then (
    cb.on_place_fail order err;
    Lwt.return_unit)
  else (
    resolve_ambiguous_place ~orders_placed cb order err;
    Lwt.return_unit)
;;

let dispatch_place ~auth_token ~orders_placed ~cb (order : strategy_order) =
  let deadline_s = order_deadline_s order.exchange in
  let deadline_ns =
    Int64.add (Mtime_clock.now_ns ()) (Int64.of_float (deadline_s *. 1e9))
  in
  enqueue_send (order.exchange, order.symbol) (fun () ->
    (* No pause: it cost a scheduler round-trip before the order could be signed. *)
    let __ppx_lwt_0 = Lwt.return_unit in
    Lwt.backtrace_bind
      "src/engine/supervisor/supervisor_orders.ml"
      345
      (fun exn ->
        try Lwt.reraise exn with
        | exn -> exn)
      __ppx_lwt_0
      (fun () ->
        let remaining =
          Int64.to_float (Int64.sub deadline_ns (Mtime_clock.now_ns ())) /. 1e9
        in
        if remaining <= 0.0
        then (
          Logging.error_f
            ~section
            "\226\143\177 Place dispatch deadline (%.0fs) exceeded for %s %s - \
             synthesizing terminal failure"
            deadline_s
            (side_str order)
            order.symbol;
          cb.on_place_fail order "dispatch deadline exceeded";
          Lwt.return_unit)
        else (
          let resolved = Atomic.make false in
          let rec attempt retries (o : strategy_order) =
            Dio_engine.Order_executor.place_order
              ~token:auth_token
              ~check_duplicate:false
              (place_request_of_order o)
            >>= function
            | Ok result ->
              once_only
                resolved
                (fun () ->
                  Atomic.incr orders_placed;
                  cb.on_place_ok o result.order_id;
                  Lwt.return_unit)
                ()
            | Error err ->
              let retry =
                if retries < 3 && is_post_only_rejection err
                then post_only_retry_price ~err o
                else None
              in
              (match retry with
               | Some px when Some px <> o.price ->
                 Logging.warn_f
                   ~section
                   "Carry post-only placement rejected (%s); retrying %s %s %.8f @ %.2f \
                    (attempt %d/3)"
                   err
                   (side_str o)
                   o.symbol
                   o.qty
                   px
                   (retries + 1);
                 attempt (retries + 1) { o with price = Some px }
               | _ ->
                 once_only
                   resolved
                   (fun () -> dispatch_place_failure ~orders_placed cb o err)
                   ())
          in
          Lwt.catch
            (fun () ->
              (* [Lwt.pick], not [choose]: the loser is cancelled, so a place that is still
                 in flight after the deadline cannot resolve later and be discarded. If it
                 did reach the venue, the reconcile below adopts it. *)
              Lwt.pick
                [ attempt 0 order
                ; (Lwt_unix.sleep remaining
                   >>= fun () ->
                   once_only
                     resolved
                     (fun () ->
                       Logging.error_f
                         ~section
                         "\226\143\177 Place dispatch deadline (%.0fs) exceeded for %s \
                          %s - synthesizing terminal failure"
                         deadline_s
                         (side_str order)
                         order.symbol;
                       dispatch_place_failure ~orders_placed cb order "dispatch deadline exceeded")
                     ())
                ])
            (fun exn ->
              let err = Printexc.to_string exn in
              Logging.error_f
                ~section
                "\226\156\151 Exception placing order %s %s: %s"
                (side_str order)
                order.symbol
                err;
              once_only
                resolved
                (fun () -> dispatch_place_failure ~orders_placed cb order err)
                ()))))
[@@ocaml.doc " Dispatches a Place order asynchronously via Order_executor. "]
;;

let dispatch_amend ~auth_token ~orders_placed ~cb (order : strategy_order) target_order_id
  =
  let deadline_s = order_deadline_s order.exchange in
  let deadline_ns =
    Int64.add (Mtime_clock.now_ns ()) (Int64.of_float (deadline_s *. 1e9))
  in
  enqueue_send (order.exchange, order.symbol) (fun () ->
    (* No pause: it cost a scheduler round-trip before the order could be signed. *)
    let __ppx_lwt_0 = Lwt.return_unit in
    Lwt.backtrace_bind
      "src/engine/supervisor/supervisor_orders.ml"
      421
      (fun exn ->
        try Lwt.reraise exn with
        | exn -> exn)
      __ppx_lwt_0
      (fun () ->
        let remaining =
          Int64.to_float (Int64.sub deadline_ns (Mtime_clock.now_ns ())) /. 1e9
        in
        if remaining <= 0.0
        then (
          Logging.error_f
            ~section
            "\226\143\177 Amend dispatch deadline (%.0fs) exceeded for %s %s (%s) - \
             synthesizing terminal failure"
            deadline_s
            (side_str order)
            order.symbol
            target_order_id;
          cb.on_amend_fail order target_order_id "dispatch deadline exceeded";
          reconcile_venue_state order;
          Lwt.return_unit)
        else (
          let resolved = Atomic.make false in
          let rec attempt retries (o : strategy_order) =
            Dio_engine.Order_executor.amend_order
              ~token:auth_token
              (amend_request_of_order o target_order_id)
            >>= function
            | Ok result ->
              if result.Dio_exchange.Exchange_intf.Types.amend_id
                 = Some "skipped_no_change"
              then
                once_only
                  resolved
                  (fun () ->
                    cb.on_amend_skipped o target_order_id;
                    Lwt.return_unit)
                  ()
              else
                once_only
                  resolved
                  (fun () ->
                    Atomic.incr orders_placed;
                    let amend_id_str =
                      match result.Dio_exchange.Exchange_intf.Types.amend_id with
                      | Some id -> id
                      | None -> "none"
                    in
                    Logging.debug_f
                      ~section
                      "\226\156\147 Order amended (Amend ID: %s)"
                      amend_id_str;
                    cb.on_amend_ok
                      o
                      target_order_id
                      result.Dio_exchange.Exchange_intf.Types.new_order_id;
                    Lwt.return_unit)
                  ()
            | Error err ->
              let retry =
                if retries < 3 && is_post_only_rejection err
                then post_only_retry_price ~err o
                else None
              in
              (match retry with
               | Some px when Some px <> o.price ->
                 Logging.warn_f
                   ~section
                   "Carry post-only amend rejected (%s); retrying %s %s %.8f @ %.2f \
                    (attempt %d/3)"
                   err
                   (side_str o)
                   o.symbol
                   o.qty
                   px
                   (retries + 1);
                 attempt (retries + 1) { o with price = Some px }
               | _ ->
                 once_only
                   resolved
                   (fun () ->
                     cb.on_amend_fail o target_order_id err;
                     if Error_handling.is_retriable_error err
                     then reconcile_venue_state o;
                     Lwt.return_unit)
                   ())
          in
          Lwt.catch
            (fun () ->
              (* [Lwt.pick] cancels the losing request on deadline, matching place
                 dispatch; [Lwt.choose] leaked a late success whose callback was then
                 discarded by [once_only]. *)
              Lwt.pick
                [ attempt 0 order
                ; (Lwt_unix.sleep remaining
                   >>= fun () ->
                   once_only
                     resolved
                     (fun () ->
                       Logging.error_f
                         ~section
                         "\226\143\177 Amend dispatch deadline (%.0fs) exceeded for %s \
                          %s (%s) - synthesizing terminal failure"
                         deadline_s
                         (side_str order)
                         order.symbol
                         target_order_id;
                       cb.on_amend_fail order target_order_id "dispatch deadline exceeded";
                       reconcile_venue_state order;
                       Lwt.return_unit)
                     ())
                ])
            (fun exn ->
              let err = Printexc.to_string exn in
              Logging.error_f
                ~section
                "\226\156\151 Exception amending order %s %s: %s"
                (side_str order)
                order.symbol
                err;
              once_only
                resolved
                (fun () ->
                  cb.on_amend_fail order target_order_id err;
                  Lwt.return_unit)
                ()))))
[@@ocaml.doc " Dispatches an Amend order asynchronously via Order_executor. "]
;;

let dispatch_cancel
  ~auth_token
  ~orders_placed
  ~cb
  (order : strategy_order)
  target_order_id
  =
  let deadline_s = order_deadline_s order.exchange in
  let deadline_ns =
    Int64.add (Mtime_clock.now_ns ()) (Int64.of_float (deadline_s *. 1e9))
  in
  enqueue_send (order.exchange, order.symbol) (fun () ->
    let remaining =
      Int64.to_float (Int64.sub deadline_ns (Mtime_clock.now_ns ())) /. 1e9
    in
    if remaining <= 0.0
    then (
      Logging.error_f
        ~section
        "\226\143\177 Cancel dispatch deadline (%.0fs) exceeded for %s %s (%s) - \
         synthesizing terminal failure"
        deadline_s
        (side_str order)
        order.symbol
        target_order_id;
      cb.on_cancel_fail order target_order_id "cancel dispatch deadline exceeded";
      reconcile_venue_state order;
      Lwt.return_unit)
    else (
      let resolved = Atomic.make false in
      let attempt () =
        let request : Dio_engine.Order_executor.cancel_request =
          { exchange = order.exchange
          ; order_ids = Some [ target_order_id ]
          ; cl_ord_ids = None
          ; order_userrefs = None
          ; symbol = Some order.symbol
          }
        in
        Dio_engine.Order_executor.cancel_orders ~token:auth_token request
        >>= function
        | Ok results ->
          once_only
            resolved
            (fun () ->
              let count = List.length results in
              Atomic.set orders_placed (Atomic.get orders_placed + count);
              (* An empty result means the venue/local cache no longer held the id. That
                 is a successful reconciliation for cleanup purposes, but it is not a
                 venue-confirmed cancellation - say so instead of claiming "Cancelled 0
                 order(s) successfully". *)
              if count = 0
              then
                Logging.info_f
                  ~section
                  "\226\156\147 Cancel reconciled for %s (order already absent)"
                  target_order_id
              else
                Logging.info_f
                  ~section
                  "\226\156\147 Cancelled %d order(s) successfully: %s"
                  count
                  target_order_id;
              cb.on_cancel_ok order target_order_id;
              Lwt.return_unit)
            ()
        | Error err ->
          once_only
            resolved
            (fun () ->
              Logging.error_f
                ~section
                "\226\156\151 Order cancellation failed: %s - %s"
                target_order_id
                err;
              cb.on_cancel_fail order target_order_id err;
              if Error_handling.is_retriable_error err
              then reconcile_venue_state order;
              Lwt.return_unit)
            ()
      in
      Lwt.catch
        (fun () ->
          Lwt.pick
            [ attempt ()
            ; (Lwt_unix.sleep remaining
               >>= fun () ->
               once_only
                 resolved
                 (fun () ->
                   Logging.error_f
                     ~section
                     "\226\143\177 Cancel dispatch deadline (%.0fs) exceeded for %s %s \
                      (%s) - synthesizing terminal failure"
                     deadline_s
                     (side_str order)
                     order.symbol
                     target_order_id;
                   cb.on_cancel_fail order target_order_id "cancel dispatch deadline exceeded";
                   reconcile_venue_state order;
                   Lwt.return_unit)
                 ())
            ])
        (fun exn ->
          let err = Printexc.to_string exn in
          Logging.error_f
            ~section
            "\226\156\151 Exception cancelling order %s: %s"
            target_order_id
            err;
          once_only
            resolved
            (fun () ->
              cb.on_cancel_fail order target_order_id err;
              Lwt.return_unit)
            ())))
[@@ocaml.doc
  " Dispatches a Cancel order asynchronously via Order_executor. Bounded by the same\n\
  \    dispatch deadline as Place/Amend: a hung venue call would otherwise block the\n\
  \    per-symbol send queue forever, so every later order for that symbol would never\n\
  \    reach the venue. "]
;;

let process_single_order
  ~orders_placed
  ~order_mutex
  ~is_connected
  (order : strategy_order)
  =
  if Atomic.get shutdown_requested
  then ()
  else (
    Mutex.lock order_mutex;
    try
    let auth_token =
      match Token_store.get () with
      | Some token -> token
      | None ->
        Logging.warn ~section "No auth token available for order operations";
        raise (Failure "No auth token")
    in
    let cb = callbacks_for_strategy order in
    let process_fn () =
      match order.operation with
      | Place -> dispatch_place ~auth_token ~orders_placed ~cb order
      | Amend ->
        (match order.order_id with
         | Some target_order_id ->
           dispatch_amend ~auth_token ~orders_placed ~cb order target_order_id
         | None ->
           Logging.error_f
             ~section
             "Amendment request missing target order ID for %s %s - failing fast"
             (side_str order)
             order.symbol;
           cb.on_amend_fail order "<missing order id>" "amend without target order id")
      | Cancel ->
        (match order.order_id with
         | Some target_order_id ->
           dispatch_cancel ~auth_token ~orders_placed ~cb order target_order_id
         | None ->
           Logging.error_f
             ~section
             "Cancel request missing target order ID for %s"
             order.symbol)
    in
    let reject_fn err =
      match order.operation with
      | Place -> cb.on_place_fail order err
      | Amend ->
        (match order.order_id with
         | Some target_order_id -> cb.on_amend_fail order target_order_id err
         | None -> ())
      | Cancel ->
        (match order.order_id with
         | Some target_order_id -> cb.on_cancel_fail order target_order_id err
         | None -> ())
    in
    let connected = is_connected order in
    if connected
    then process_fn ()
    else (
      Logging.warn_f
        ~section
        "Exchange %s not connected, dropping order %s %s"
        order.exchange
        (side_str order)
        order.symbol;
      reject_fn "Exchange not connected");
    Mutex.unlock order_mutex
  with
  | exn ->
    Mutex.unlock order_mutex;
    Logging.error_f
      ~section
      "Error processing order %s %s: %s"
      (side_str order)
      order.symbol
      (Printexc.to_string exn))
[@@ocaml.doc
  " Processes a single order: checks connectivity, resolves auth token, and dispatches via\n\
  \    the appropriate operation handler. "]
;;

let order_processing_loop () =
  let cycle_count = ref 0 in
  let orders_placed = Atomic.make 0 in
  let order_mutex = Mutex.create () in
  let rec loop () =
    if Atomic.get shutdown_requested
    then Lwt.return_unit
    else (
      let kraken_connected = Kraken.Kraken_trading_client.is_connected () in
      let is_hyperliquid_connected =
        try
          let hl_conn = Hashtbl.find connections "hyperliquid_ws" in
          get_state hl_conn = Connected
        with
        | Not_found -> false
      in
      let is_ibkr_connected =
        try
          let ibkr_conn = Hashtbl.find connections "ibkr_gateway" in
          get_state ibkr_conn = Connected
        with
        | Not_found -> false
      in
      let is_lighter_connected =
        try
          let pub_conn = Hashtbl.find connections "lighter_public_ws" in
          let priv_conn = Hashtbl.find connections "lighter_private_ws" in
          get_state pub_conn = Connected && get_state priv_conn = Connected
        with
        | Not_found -> false
      in
      let is_alpaca_connected =
        try
          let alpaca_conn = Hashtbl.find connections "alpaca_trading_ws" in
          let st = get_state alpaca_conn in
          st = Connected || st = Connecting
        with
        | Not_found -> false
      in
      let is_connected (order : strategy_order) =
        match Dio_exchange.Exchange_intf.Types.exchange_of_string order.exchange with
        | Kraken -> kraken_connected
        | Hyperliquid -> is_hyperliquid_connected
        | Ibkr -> is_ibkr_connected
        | Lighter -> is_lighter_connected
        | Alpaca -> is_alpaca_connected
        | Custom _ -> true
      in
      let pending_grid_orders =
        Dio_strategies.Strategy_api.Strategy.get_pending_orders 100
      in
      if pending_grid_orders = []
      then (
        OrderSignal.wait ()
        >>= fun () ->
        Lwt.async loop;
        Lwt.return_unit)
      else (
        incr cycle_count;
        try
          List.iter
            (process_single_order ~orders_placed ~order_mutex ~is_connected)
            pending_grid_orders;
          Lwt.async loop;
          Lwt.return_unit
        with
        | exn ->
          Logging.error_f
            ~section
            "Exception in order processing loop: %s"
            (Printexc.to_string exn);
          Lwt.async loop;
          Lwt.return_unit))
  in
  Lwt.async loop
[@@ocaml.doc " The main order processing loop. "]
;;
