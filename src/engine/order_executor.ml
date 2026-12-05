(** Order Execution Engine

    Facade for executing trading orders through the generic [Exchange] interface. Handles
    order placement, amendment, and cancellation with request validation, duplicate
    detection via in-flight caches, retry logic for transient transport errors, and
    per-symbol latency profiling. All requests are routed to the concrete exchange
    implementation resolved from [Exchange.Registry]. *)

open Lwt.Infix

let section = "order_executor"

(** Atomic flag set to [true] when graceful shutdown is requested. Checked before order
    placement and amendment to reject new requests. *)
let shutdown_requested = Atomic.make false

(** Sets [shutdown_requested] to [true]. Subsequent place and amend calls return [Error]
    immediately. Cancellations remain permitted. *)
let signal_shutdown () = Atomic.set shutdown_requested true

(** Mutex-guarded hashtable of in-flight order keys for duplicate detection. *)
module InFlightOrders = Dio_strategies.Strategy_common.InFlightOrders

(** Mutex-guarded hashtable of in-flight amendment keys for duplicate detection. *)
module InFlightAmendments = Dio_strategies.Strategy_common.InFlightAmendments

module StringMap = Map.Make (String)

type profiler_kind =
  | Place
  | Amend
  | Cancel

type symbol_profilers =
  { place : Latency_profiler.t
  ; amend : Latency_profiler.t
  ; cancel : Latency_profiler.t
  }

let profilers : symbol_profilers StringMap.t Atomic.t = Atomic.make StringMap.empty
let profilers_mutex = Mutex.create ()

(** Hard cap on the symbol cache. Each entry holds three profilers (place/amend/cancel),
    so this is ~[3 * max_profiler_symbols] profilers. On overflow the least-sampled symbol
    is evicted, keeping telemetry for the hottest symbols. *)
let max_profiler_symbols = 21

let profiler_samples (p : Latency_profiler.t) =
  match Latency_profiler.published_snapshot p with
  | Some snap -> snap.Latency_profiler.samples
  | None -> 0
;;

let entry_samples e =
  profiler_samples e.place + profiler_samples e.amend + profiler_samples e.cancel
;;

let evict_least_sampled map =
  match
    StringMap.fold
      (fun key e best ->
        let count = entry_samples e in
        match best with
        | None -> Some (key, count)
        | Some (_, min_count) when count < min_count -> Some (key, count)
        | some -> some)
      map
      None
  with
  | None -> map
  | Some (key, _) ->
    Logging.warn_f
      ~section
      "profilers table at capacity (%d symbols); evicting least-sampled entry '%s'"
      max_profiler_symbols
      key;
    StringMap.remove key map
;;

let make_profilers symbol =
  let create op =
    Latency_profiler.create ~bucket_us:1000 ~max_latency_us:2_000_000 (symbol ^ ":" ^ op)
  in
  { place = create "place"; amend = create "amend"; cancel = create "cancel" }
;;

(** One map lookup per order instead of building a ["symbol:operation"] key. *)
let get_symbol_profilers symbol =
  let current = Atomic.get profilers in
  match StringMap.find_opt symbol current with
  | Some e -> e
  | None ->
    Mutex.lock profilers_mutex;
    let map = Atomic.get profilers in
    let e =
      match StringMap.find_opt symbol map with
      | Some e -> e
      | None ->
        let e = make_profilers symbol in
        let map =
          if StringMap.cardinal map >= max_profiler_symbols
          then evict_least_sampled map
          else map
        in
        Atomic.set profilers (StringMap.add symbol e map);
        e
    in
    Mutex.unlock profilers_mutex;
    e
;;

let get_profiler symbol = function
  | Place -> (get_symbol_profilers symbol).place
  | Amend -> (get_symbol_profilers symbol).amend
  | Cancel -> (get_symbol_profilers symbol).cancel
;;

(** Every symbol's published order-operation windows (lock-free map read), for the latency
    journal. Naming a symbol here does not allocate a profiler. *)
let all_profiler_snapshots () =
  StringMap.fold
    (fun symbol e acc ->
      ( symbol
      , [ "place", Latency_profiler.published_snapshot e.place
        ; "amend", Latency_profiler.published_snapshot e.amend
        ; "cancel", Latency_profiler.published_snapshot e.cancel
        ] )
      :: acc)
    (Atomic.get profilers)
    []
;;

(** This symbol's place/amend/cancel profilers, for the background publisher. Creates them
    on first use, like an order operation would. *)
let symbol_profilers symbol =
  let p = get_symbol_profilers symbol in
  [ p.place; p.amend; p.cancel ]
;;

module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

(** String aliases for order type and side. Parsed into [Types.order_type] and
    [Types.side] before exchange dispatch. *)
type order_type = string

type order_side = string

(** Parameters for placing a new order via [place_order]. *)
type order_request =
  { exchange : string (** Exchange name resolved via [Exchange.Registry]. *)
  ; order_type : order_type
  ; side : order_side
  ; quantity : float
  ; symbol : string
  ; limit_price : float option
  ; time_in_force : string option (** One of ["GTC"], ["IOC"], ["FOK"]. *)
  ; post_only : bool option
  ; margin : bool option
  ; reduce_only : bool option
  ; order_userref : int option
  ; cl_ord_id : string option
  ; trigger_price : float option
  ; trigger_price_type : string option
  ; display_qty : float option
  ; fee_preference : string option
  ; duplicate_key : string (** Key for [InFlightOrders] duplicate detection. *)
  }

(** Parameters for amending an existing order via [amend_order]. *)
type amend_request =
  { exchange : string
  ; order_id : string
  ; cl_ord_id : string option
  ; new_quantity : float option
  ; new_limit_price : float option
  ; limit_price_type : string option (** Reserved; unused by generic interface. *)
  ; post_only : bool option
  ; reduce_only : bool option
  ; time_in_force : string option
  ; new_trigger_price : float option
  ; trigger_price_type : string option (** Reserved; unused by generic interface. *)
  ; new_display_qty : float option
  ; deadline : string option (** Reserved; unused by generic interface. *)
  ; symbol : string option
  (** Required by some exchanges for price rounding and routing. *)
  }

(** Parameters for cancelling one or more orders via [cancel_orders]. *)
type cancel_request =
  { exchange : string
  ; order_ids : string list option
  ; cl_ord_ids : string list option
  ; order_userrefs : int list option
  ; symbol : string option
  }

(** Alias for [Strategy_common.generate_duplicate_key]. Produces a hash key from order
    parameters for [InFlightOrders] duplicate detection. *)
let generate_duplicate_key = Dio_strategies.Strategy_common.generate_duplicate_key

(** Validates required fields and type-specific constraints on an [order_request]. Returns
    [Error msg] on the first violated constraint. *)
let validate_order_request (request : order_request) : (unit, string) result =
  if request.exchange = ""
  then Error "Exchange name cannot be empty"
  else if (not (Float.is_finite request.quantity)) || request.quantity <= 0.0
  then Error "Order quantity must be a positive finite number"
  else if match request.limit_price with
          | Some price -> not (Float.is_finite price)
          | None -> false
  then Error "Order limit price must be finite"
  else if request.symbol = ""
  then Error "Symbol cannot be empty"
  else if request.side <> "buy" && request.side <> "sell"
  then Error "Side must be 'buy' or 'sell'"
  else if request.order_type = ""
  then Error "Order type cannot be empty"
  else (
    match request.order_type with
    | "limit" when request.limit_price = None ->
      Error "Limit orders must have a limit_price"
    | ("stop-loss" | "take-profit" | "trailing-stop") when request.trigger_price = None ->
      Error (Printf.sprintf "%s orders must have a trigger_price" request.order_type)
    | _ -> Ok ())
;;

let validate_amend_request (request : amend_request) : (unit, string) result =
  if request.exchange = ""
  then Error "Exchange name cannot be empty"
  else if request.order_id = ""
  then Error "Order ID cannot be empty"
  else Ok ()
;;

let validate_cancel_request (request : cancel_request) : (unit, string) result =
  if request.exchange = ""
  then Error "Exchange name cannot be empty"
  else (
    let has_order_ids =
      Option.is_some request.order_ids && Option.value request.order_ids ~default:[] <> []
    in
    let has_cl_ord_ids =
      Option.is_some request.cl_ord_ids
      && Option.value request.cl_ord_ids ~default:[] <> []
    in
    let has_userrefs =
      Option.is_some request.order_userrefs
      && Option.value request.order_userrefs ~default:[] <> []
    in
    if not (has_order_ids || has_cl_ord_ids || has_userrefs)
    then Error "At least one of order_ids, cl_ord_ids, or order_userrefs must be provided"
    else Ok ())
;;

(** Returns [true] if [exn_str] matches a transport-level connection failure. Delegates to
    centralized [Error_handling.classify]. *)
(* No-op amend check cache. [amend_order] looks the order up to compare the exchange-rounded
   price, which walks the venue's open-order snapshot on every priced amend. Remembering the
   rounded price an amend was last dispatched against turns the steady state (a trailing
   rung whose target has not moved yet) into a hit. The entry is short-lived: a venue-side
   change is picked up after the TTL, and our own successful amend refreshes it immediately. *)
type amend_memo =
  { am_price : float (* exchange-rounded limit price *)
  ; am_qty : float
  ; am_at : float
  }

let amend_memo_ttl_s = 2.0
let amend_memos : (string, amend_memo) Hashtbl.t = Hashtbl.create 64
let amend_memos_mutex = Mutex.create ()

let amend_memo_key (request : amend_request) =
  request.exchange
  ^ "|"
  ^ Option.value request.symbol ~default:""
  ^ "|"
  ^ request.order_id
;;

let amend_memo_get key =
  Mutex.lock amend_memos_mutex;
  let found = Hashtbl.find_opt amend_memos key in
  Mutex.unlock amend_memos_mutex;
  found
;;

let amend_memo_set key ~price ~qty =
  Mutex.lock amend_memos_mutex;
  if Hashtbl.length amend_memos > 1024 then Hashtbl.reset amend_memos;
  Hashtbl.replace amend_memos key { am_price = price; am_qty = qty; am_at = Unix.gettimeofday () };
  Mutex.unlock amend_memos_mutex
;;

let is_connection_error exn_str =
  match Error_handling.classify exn_str with
  | Error_handling.Connection -> true
  | _ -> false
;;

(** Converts exceptions raised by [f] into [Error] results. Does not retry: the executor
    passes [retry_config] to the exchange modules, which own retries via
    [Error_handling.retry_with_backoff]; a second layer here would double the
    sleep-on-error path. *)
let with_error_handling ~operation_name ?(max_retries = 1) ?(retry_delay = 1.0) f =
  Error_handling.retry_with_backoff
    ~section
    ~config:
      { Error_handling.max_attempts = max_retries
      ; base_delay_ms = retry_delay *. 1000.0
      ; max_delay_ms = retry_delay *. 1000.0
      ; backoff_factor = 1.0
      }
    ~f:(fun () ->
      Lwt.catch
        (fun () -> f ())
        (fun exn ->
          let exn_str = Printexc.to_string exn in
          let err = Printf.sprintf "%s failed: %s" operation_name exn_str in
          Logging.error_f ~section "%s" err;
          Lwt.return (Error err)))
    ~is_retriable_override:is_connection_error
    ()
;;

(** Resolves [name] to a first-class exchange module via [Exchange.Registry]. *)
let get_exchange name =
  match Exchange.Registry.get name with
  | Some m -> Ok m
  | None -> Error (Printf.sprintf "Exchange '%s' not found in registry" name)
;;

(** Keeps a synthetic dispatch deadline strictly after a venue's own retry budget, so a
    real venue result always wins the terminal race. *)
let dispatch_margin_s = 1.0

(** Longest a single place/amend/cancel may legitimately take on [exchange]. *)
let order_deadline_s exchange =
  match get_exchange exchange with
  | Ok (module Ex : Exchange.S) -> Ex.order_budget_s +. dispatch_margin_s
  | Error _ -> dispatch_margin_s
;;

(** Cadence of the in-flight registry sweep. *)
let sweep_interval_s = 15.0

(** Longest deadline over the registered venues. *)
let max_order_deadline_s () =
  (Exchange.Registry.get_all_names ()
   |> List.fold_left
        (fun acc name ->
          match Exchange.Registry.get name with
          | Some (module Ex : Exchange.S) -> Float.max acc Ex.order_budget_s
          | None -> acc)
        0.0)
  +. dispatch_margin_s
;;

(** A latch is released by its terminal callback, well inside [order_deadline_s]. The TTL
    only catches a key whose callback never fired, so it sits above every legitimate
    deadline and the sweep cannot preempt one. *)
let in_flight_ttl_s () = max_order_deadline_s () +. (2.0 *. sweep_interval_s)

(** Parses a string to [Types.order_type]. Unrecognized values map to [Types.Other]. *)
let parse_order_type = function
  | "limit" -> Types.Limit
  | "market" -> Types.Market
  | "stop-loss" -> Types.StopLoss
  | "take-profit" -> Types.TakeProfit
  | "stop-loss-limit" -> Types.StopLossLimit
  | "take-profit-limit" -> Types.TakeProfitLimit
  | "settl-position" -> Types.SettlPosition
  | s -> Types.Other s
;;

let parse_side = function
  | "buy" -> Types.Buy
  | "sell" -> Types.Sell
  | _ -> Types.Buy (* Default: [Buy] for unrecognized input. *)
;;

let parse_time_in_force = function
  | "GTC" -> Types.GTC
  | "IOC" -> Types.IOC
  | "FOK" -> Types.FOK
  | _ -> Types.GTC
;;

(* Return types use [Exchange.Types]. Strategies must depend on [Exchange.Types], not
   exchange-specific types (nominal typing). *)

(** Places a new order on the target exchange.

    Flow: shutdown check, in-flight cleanup, validation, duplicate detection via
    [InFlightOrders], exchange dispatch, latency profiling. Returns [Error] if shutdown is
    active, validation fails, or a duplicate key is already in-flight. *)
let place_order ~token ?retry_config ?(check_duplicate = true) (request : order_request) =
  (* Block new placements during graceful shutdown. *)
  if Atomic.get shutdown_requested
  then Lwt.return (Error "Order placement cancelled due to shutdown")
  else
    with_error_handling ~operation_name:"place_order" (fun () ->
      match validate_order_request request with
      | Error err ->
        Logging.error_f ~section "Order validation failed: %s" err;
        Lwt.return (Error err)
      | Ok () ->
        (* Duplicate detection: add returns false if key already exists. *)
        let is_duplicate =
          if check_duplicate
          then not (InFlightOrders.add_in_flight_order request.duplicate_key)
          else false
        in
        if is_duplicate
        then (
          let err =
            Printf.sprintf
              "Duplicate order detected: %s %s %f @ %s"
              request.side
              request.symbol
              request.quantity
              (match request.limit_price with
               | Some p -> Printf.sprintf "%.2f" p
               | None -> "market")
          in
          Logging.warn_f ~section "%s" err;
          Lwt.return (Error err))
        else (
          if Logging.will_log Logging.DEBUG section
          then
            Logging.debug_f
              ~section
              "Placing %s order on %s: %s %s %f @ %s"
              request.side
              request.exchange
              request.symbol
              request.order_type
              request.quantity
              (match request.limit_price with
               | Some p -> Printf.sprintf "%.2f" p
               | None -> "market");
          match get_exchange request.exchange with
          | Error e ->
            let _ = InFlightOrders.remove_in_flight_order request.duplicate_key in
            Logging.error_f ~section "%s" e;
            Lwt.return (Error e)
          | Ok (module Ex) ->
            let ex_retry_config = retry_config in
            (* Token semantics are exchange-dependent; each module interprets the value
               per its authentication mechanism. *)
            let profiler = get_profiler request.symbol Place in
            let start_time = Mtime_clock.now_ns () in
            Lwt.catch
              (fun () ->
                Ex.place_order
                  ~token
                  ~order_type:(parse_order_type request.order_type)
                  ~side:(parse_side request.side)
                  ~qty:request.quantity
                  ~symbol:request.symbol
                  ?limit_price:request.limit_price
                  ?time_in_force:(Option.map parse_time_in_force request.time_in_force)
                  ?post_only:request.post_only
                  ?reduce_only:request.reduce_only
                  ?order_userref:request.order_userref
                  ?cl_ord_id:request.cl_ord_id
                  ?trigger_price:request.trigger_price
                  ?display_qty:request.display_qty
                  ?retry_config:ex_retry_config
                  ())
              (fun exn ->
                (* Clear duplicate key from in-flight cache on exception. *)
                let _ = InFlightOrders.remove_in_flight_order request.duplicate_key in
                Lwt.fail exn)
            >>= fun result ->
            let stop_time = Mtime_clock.now_ns () in
            Latency_profiler.record_ns
              profiler
              (Int64.to_int (Int64.sub stop_time start_time));
            (match result with
             | Error err when not (Error_handling.is_retriable_error err) ->
               (* A definitive rejection never reached the book, so there is nothing for
                  the sweep to reconcile: release the duplicate latch now. A retriable
                  error (timeout, transport) may still have landed, so its latch stays
                  until the sweep confirms. *)
               let _ = InFlightOrders.remove_in_flight_order request.duplicate_key in
               ()
             | _ -> ());
            Lwt.return result))
;;

(** Amends an existing order on the target exchange.

    Performs no-op suppression: if the new price rounds to the same value as the current
    price (per exchange tick size), the amendment is skipped and a sentinel
    [amend_id = "skipped_no_change"] is returned. Manages [InFlightAmendments] lifecycle
    and profiles latency. *)
let amend_order ~token ?retry_config (request : amend_request) =
  (* Block amendments during graceful shutdown. *)
  if Atomic.get shutdown_requested
  then Lwt.return (Error "Order amendment cancelled due to shutdown")
  else
    with_error_handling ~operation_name:"amend_order" (fun () ->
      match validate_amend_request request with
      | Error err ->
        Logging.error_f ~section "Amend validation failed: %s" err;
        Lwt.return (Error err)
      | Ok () ->
        (match get_exchange request.exchange with
         | Error e ->
           Logging.error_f ~section "%s" e;
           Lwt.return (Error e)
         | Ok (module Ex) ->
           (* No-op suppression: skip if exchange-rounded prices match. Log full-precision
              requested price for diagnostics. *)
           (match request.new_limit_price with
            | Some p ->
              Logging.debug_f
                ~section
                "Amendment price check for order %s: requested=%.10f"
                request.order_id
                p
            | None -> ());
           let memo_key = amend_memo_key request in
           let now_amend = Unix.gettimeofday () in
           let should_skip_amendment =
             match request.symbol, request.new_limit_price with
             | Some symbol, Some new_price ->
               let rounded_new_price = Ex.round_price ~symbol ~price:new_price in
               let qty_matches qty =
                 match request.new_quantity with
                 | Some nq -> abs_float (nq -. qty) < 1e-9
                 | None -> true
               in
               (* Fresh memo: the price this order was last amended to (or observed at).
                  Skip without touching the venue's open-order snapshot. *)
               (match amend_memo_get memo_key with
                | Some m
                  when now_amend -. m.am_at <= amend_memo_ttl_s
                       && abs_float (m.am_price -. rounded_new_price) < 1e-9
                       && qty_matches m.am_qty ->
                  true
                | _ ->
                  (match Ex.get_open_order ~symbol ~order_id:request.order_id with
                   | Some current_order ->
                     (match current_order.limit_price with
                      | Some current_price ->
                     (* Compare prices after exchange-specific tick rounding. *)
                     let rounded_new_price = Ex.round_price ~symbol ~price:new_price in
                     let rounded_current_price =
                       Ex.round_price ~symbol ~price:current_price
                     in
                     let diff = abs_float (rounded_new_price -. rounded_current_price) in
                     (* A qty-only amendment (e.g. grid re-sizing at unchanged price) must
                        not be suppressed: the change would be dropped while the strategy
                        re-pushes it every cycle. Compare against the order's original
                        qty; a difference only in remaining/partial fill is still a
                        change. *)
                     let qty_matches =
                       match request.new_quantity with
                       | Some nq -> abs_float (nq -. current_order.qty) < 1e-9
                       | None -> true
                     in
                     (* Skip only if NO requested field actually changes. *)
                     amend_memo_set
                       memo_key
                       ~price:rounded_current_price
                       ~qty:current_order.qty;
                     diff < 0.000000001 && qty_matches
                   | None -> false)
                | None ->
                  (* Order absent from the local WS cache does not imply invalid: WS lag
                     or cache churn during a prior amend can cause temporary absence.
                     Proceed; the exchange rejects if the order no longer exists. Skipping
                     here caused Kraken buy orders to fail trailing upward. *)
                  Logging.debug_f
                    ~section
                    "Order %s not found in open orders cache, proceeding with amendment \
                     (exchange will reject if invalid)"
                    request.order_id;
                  false))
             | _ -> false
           in
           if should_skip_amendment
           then (
             (* Amendment suppressed as a no-op: terminal lifecycle state. *)
             InFlightAmendments.note_amendment_skipped ~old_id:request.order_id;
             (* No-op suppression is an expected logical outcome, not an execution event:
                log it at DEBUG so the INFO stream stays free of per-tick amendment
                chatter, while still letting `logging_level = debug` reveal it when a hung
                order is suspected. *)
             let reason =
               match request.new_quantity with
               | Some nq ->
                 Printf.sprintf
                   "price=%.10f qty=%.8f"
                   (Option.value request.new_limit_price ~default:0.0)
                   nq
               | None ->
                 Printf.sprintf
                   "price=%.10f"
                   (Option.value request.new_limit_price ~default:0.0)
             in
             Logging.debug_f
               ~section
               "Amendment suppressed for order %s (no-op: %s unchanged)"
               request.order_id
               reason;
             (* Return sentinel [amend_id = "skipped_no_change"] so the supervisor routes
                to [handle_order_amendment_skipped] rather than [handle_order_amended],
                preserving tracking state. *)
             Lwt.return
               (Ok
                  { Types.original_order_id = request.order_id
                  ; new_order_id = request.order_id
                  ; amend_id = Some "skipped_no_change"
                  ; cl_ord_id = request.cl_ord_id
                  }))
           else (
             Logging.debug_f
               ~section
               "Amending order %s on %s: %s"
               request.order_id
               request.exchange
               (match request.new_limit_price with
                | Some p -> Printf.sprintf "price=%.10f" p
                | None -> "");
             let ex_retry_config = retry_config in
             let profiler =
               match request.symbol with
               | Some sym -> get_profiler sym Amend
               | None -> get_profiler "unknown" Amend
             in
             let start_time = Mtime_clock.now_ns () in
             Lwt.catch
               (fun () ->
                 Ex.amend_order
                   ~token
                   ~order_id:request.order_id
                   ?cl_ord_id:request.cl_ord_id
                   ?qty:request.new_quantity
                   ?limit_price:request.new_limit_price
                   ?post_only:request.post_only
                   ?reduce_only:request.reduce_only
                   ?time_in_force:(Option.map parse_time_in_force request.time_in_force)
                   ?trigger_price:request.new_trigger_price
                   ?display_qty:request.new_display_qty
                   ?symbol:request.symbol
                   ?retry_config:ex_retry_config
                   ())
               (fun exn ->
                 (* Amend lifecycle failed: terminal (entry dropped). *)
                 InFlightAmendments.note_amendment_failed
                   ~old_id:request.order_id
                   ~reason:(Printexc.to_string exn);
                 Lwt.fail exn)
             >>= fun result ->
             let stop_time = Mtime_clock.now_ns () in
             Latency_profiler.record_ns
               profiler
               (Int64.to_int (Int64.sub stop_time start_time));
             (* Resolve the amend lifecycle with the exchange's verdict: a same-id amend
                (Kraken) drops the entry; a replace (Hyperliquid/Alpaca cancel+create)
                keeps the OLD id registered as [Replaced] for the cleanup window, so a
                late cancel event for the old id - the replace's side effect - is
                recognized by the strategies and cannot reset the replacement order's
                tracking. *)
             (match result with
              | Ok r ->
                (match request.new_limit_price with
                 | Some new_price ->
                   let rounded =
                     match request.symbol with
                     | Some symbol -> Ex.round_price ~symbol ~price:new_price
                     | None -> new_price
                   in
                   amend_memo_set
                     memo_key
                     ~price:rounded
                     ~qty:
                       (match request.new_quantity with
                        | Some q -> q
                        | None -> 0.0)
                 | None -> ());
                InFlightAmendments.note_amendment_succeeded
                  ~old_id:request.order_id
                  ~new_id:r.Types.new_order_id
              | Error err ->
                InFlightAmendments.note_amendment_failed
                  ~old_id:request.order_id
                  ~reason:err);
             Lwt.return result)))
;;

(** Cancels one or more orders on the target exchange.

    At least one identifier list ([order_ids], [cl_ord_ids], or [order_userrefs]) must be
    non-empty. Profiles latency on success or failure. In-flight keys are released by the
    strategy ack and cancel handlers, not here. Not blocked by shutdown. *)
let cancel_orders ~token ?retry_config (request : cancel_request) =
  with_error_handling ~operation_name:"cancel_orders" (fun () ->
    match validate_cancel_request request with
    | Error err ->
      Logging.error_f ~section "Cancel validation failed: %s" err;
      Lwt.return (Error err)
    | Ok () ->
      (match get_exchange request.exchange with
       | Error e ->
         Logging.error_f ~section "%s" e;
         Lwt.return (Error e)
       | Ok (module Ex) ->
         let order_count =
           List.length (Option.value request.order_ids ~default:[])
           + List.length (Option.value request.cl_ord_ids ~default:[])
           + List.length (Option.value request.order_userrefs ~default:[])
         in
         Logging.info_f ~section "Cancelling %d orders on %s" order_count request.exchange;
         let ex_retry_config = retry_config in
         let profiler =
           match request.symbol with
           | Some sym -> get_profiler sym Cancel
           | None -> get_profiler request.exchange Cancel
         in
         let start_time = Mtime_clock.now_ns () in
         Ex.cancel_orders
           ~token
           ?order_ids:request.order_ids
           ?cl_ord_ids:request.cl_ord_ids
           ?order_userrefs:request.order_userrefs
           ?symbol:request.symbol
           ?retry_config:ex_retry_config
           ()
         >>= fun result ->
         let stop_time = Mtime_clock.now_ns () in
         Latency_profiler.record_ns
           profiler
           (Int64.to_int (Int64.sub stop_time start_time));
         Lwt.return result))
;;

(** Closes all underlying trading client connections (Kraken and Hyperliquid). Available
    for explicit teardown; the current shutdown path does not call it. It tears down
    WebSocket transports, fails pending request waiters, and releases subscriber streams.
    The Kraken FIX session is closed too, even when it is not the active transport:
    closing an idle session is a no-op, and with [CancelOrdersOnDisconnect=1] the working
    orders survive either way. *)
let close () : unit Lwt.t =
  Logging.info ~section "Closing order executor";
  Lwt.join
    [ Kraken.Kraken_trading_client.close ()
    ; Kraken.Kraken_fix.Kraken_fix_client.close ()
    ; Hyperliquid.Ws.close ()
    ]
;;

let periodic_cleanup_started = Atomic.make false

(** Background periodic cleanup for in-flight orders and amendments registries. Offloads
    64-shard iteration from the critical order submission path. *)
let start_periodic_inflight_cleanup () =
  if Atomic.compare_and_set periodic_cleanup_started false true
  then
    Lwt.async (fun () ->
      let rec loop () =
        Lwt_unix.sleep sweep_interval_s
        >>= fun () ->
        if Atomic.get shutdown_requested
        then Lwt.return_unit
        else
          (* Guard the sweep: an exception escaping [Lwt.async] would kill this fiber
             silently and permanently, and the in-flight registry leak this fiber exists
             to prevent would come back. *)
          Lwt.catch
            (fun () ->
              let _drift1, trimmed1 =
                InFlightOrders.cleanup ~max_age:(in_flight_ttl_s ()) ()
              in
              let _drift2, trimmed2 = InFlightAmendments.cleanup () in
              (* Retired carry ids cannot remove their FIFO admission records in O(1);
                 compact them here so the queue tracks the live mapping set instead of
                 every id the process has ever seen. *)
              let trimmed_carry = Dio_strategies.Strategy_common.trim_carry_orders () in
              if trimmed1 > 0 || trimmed2 > 0 || trimmed_carry > 0
              then
                Logging.debug_f
                  ~section
                  "Periodic in-flight cleanup: removed %d orders, %d amendments, %d \
                   carry records"
                  trimmed1
                  trimmed2
                  trimmed_carry;
              (* A placement key should be released by its ack in well under a second. One
                 held past every venue's deadline is wedged and is silently suppressing
                 every retry for that overlay kind, so surface it. *)
              let stale_after_s = max_order_deadline_s () in
              (match InFlightOrders.stale ~age:stale_after_s () with
               | 0, _ -> ()
               | count, oldest ->
                 let detail =
                   match oldest with
                   | Some (key, age) -> Printf.sprintf " (oldest %s held %.1fs)" key age
                   | None -> ""
                 in
                 Logging.warn_f
                   ~section
                   "In-flight order keys held over %.0fs: %d%s"
                   stale_after_s
                   count
                   detail);
              (* Spawn the next sweep independently: this fiber is process-lifetime, and a
                 recursive [sleep >>= loop] chain would retain one Lwt node per tick. *)
              Lwt.async loop;
              Lwt.return_unit)
            (fun exn ->
              Logging.error_f
                ~section
                "Periodic in-flight cleanup sweep failed: %s (continuing)"
                (Printexc.to_string exn);
              Lwt.async loop;
              Lwt.return_unit)
      in
      loop ())
;;

(** Initializes the order executor, starting background periodic in-flight cleanup. *)
let init : unit Lwt.t =
  start_periodic_inflight_cleanup ();
  Lwt.return_unit
;;
