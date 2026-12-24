(** Alpaca Exchange Adapter. Implements Exchange_intf.S. *)

open Lwt.Infix
module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

module Config = struct
  include Alpaca_types.Config
  (* Live and paper follow the same 24/5 calendar; market hours do not branch on account
     mode (see Alpaca_market_hours.is_market_open). *)
end

module Alpaca_impl = struct
  let name = "alpaca"
  let order_budget_s = Alpaca_rest.order_budget_s
  let section = "alpaca_module"
  let fee_cache : (string, float * float) Hashtbl.t = Hashtbl.create 16

  (* Monotonic placement nonce; each logical placement gets a globally unique
     [client_order_id]. Retries inside [Alpaca_rest.place_order] reuse the id, and Alpaca
     enforces uniqueness, so an ambiguous failure that reached the venue is rejected on
     retry instead of double-placing. *)
  let placement_counter = Atomic.make 0
  let sanitize_symbol symbol = String.concat "_" (String.split_on_char '/' symbol)

  let next_client_order_id ~symbol ~side =
    let nonce = Atomic.fetch_and_add placement_counter 1 in
    let ms = Int64.of_float (Unix.gettimeofday () *. 1000.0) in
    Printf.sprintf "dio_%s_%s_%Ld_%d" (sanitize_symbol symbol) side ms nonce
  ;;

  let string_of_order_type = function
    | Types.Limit -> "limit"
    | Types.Market -> "market"
    | Types.StopLoss -> "stop"
    | Types.TakeProfit -> "limit"
    | Types.StopLossLimit -> "stop_limit"
    | Types.TakeProfitLimit -> "limit"
    | Types.Other s -> s
    | _ -> "limit"
  ;;

  let alpaca_side_of_side = function
    | Types.Buy -> Alpaca_types.Buy
    | Types.Sell -> Alpaca_types.Sell
  ;;

  (** Book entry for a venue-accepted placement or amend. The response carries the id, so
      the order is listed at submit time; the SSE event only refreshes it. *)
  let open_order_from_submit
    ~symbol
    ~order_id
    ~side
    ~qty
    ~filled
    ?limit_price
    ~cl_ord_id
    ()
    =
    let user_ref =
      match cl_ord_id with
      | Some cid ->
        (try Some (int_of_string cid) with
         | _ -> None)
      | None -> None
    in
    { Alpaca_executions.order_id
    ; symbol
    ; side
    ; qty
    ; cum_qty = filled
    ; remaining_qty = Float.max 0.0 (qty -. filled)
    ; limit_price
    ; status = Types.New
    ; user_ref
    ; cl_ord_id
    }
  ;;

  let string_of_time_in_force = function
    | Types.GTC -> "GTC"
    | Types.IOC -> "IOC"
    | Types.FOK -> "FOK"
  ;;

  let place_order
    ~token:_
    ~order_type
    ~side
    ~qty
    ~symbol
    ?limit_price
    ?time_in_force
    ?post_only:_
    ?reduce_only:_
    ?order_userref:_
    ?cl_ord_id
    ?trigger_price:_
    ?display_qty:_
    ?retry_config:_
    ()
    =
    let alpaca_side = alpaca_side_of_side side in
    let type_str = string_of_order_type order_type in
    let side_str =
      match side with
      | Types.Buy -> "buy"
      | Types.Sell -> "sell"
    in
    let tif_str = Option.map string_of_time_in_force time_in_force in
    (* When the caller supplies no client id, generate a stable one before the retry loop
       in [Alpaca_rest.place_order] so every attempt reuses it. *)
    let cl_ord_id =
      match cl_ord_id with
      | Some id -> Some id
      | None -> Some (next_client_order_id ~symbol ~side:side_str)
    in
    Alpaca_rest.place_order
      ~symbol
      ~qty
      ~side:alpaca_side
      ~order_type:type_str
      ?limit_price
      ?time_in_force:tif_str
      ?cl_ord_id
      ()
    >|= function
    | Ok res ->
      Alpaca_executions.upsert_open_order
        symbol
        (open_order_from_submit
           ~symbol
           ~order_id:res.order_id
           ~side
           ~qty
           ~filled:0.0
           ?limit_price
           ~cl_ord_id:res.cl_ord_id
           ());
      Ok
        { Types.order_id = res.order_id
        ; cl_ord_id = res.cl_ord_id
        ; order_userref = res.order_userref
        }
    | Error e -> Error e
  ;;

  (** Wait for a cancel to actually settle venue-side before placing its replacement.

      Alpaca's DELETE returns 200 as soon as the cancellation is *accepted*; the order
      sits in [pending_cancel] and its shares stay in [held_for_orders] until the venue
      finishes. Placing the replacement immediately therefore races the release and is
      rejected with HTTP 403 ["insufficient qty available for order"]. Park on the
      execution stream's open-orders change and re-check the store; the timeout bounds the
      wait, it never decides the outcome on its own. *)
  let cancel_settle_timeout_s = 15.0

  type cancel_settle =
    | Cancel_settled
    | Cancel_filled of float
    | Cancel_unsettled

  (** Total filled quantity recorded for [order_id] in the execution stream. Used when the
      order has already left the open-order store: [None] there means "canceled *or*
      filled", and a cancel-and-replace must never place the full replacement after a
      fill. *)
  let filled_qty_for_order ~symbol ~order_id =
    let filled = ref 0.0 in
    ignore
      (Alpaca_executions.iter_execution_events
         symbol
         0
         (fun (e : Alpaca_executions.execution_event_internal) ->
            if String.equal e.order_id order_id
            then filled := Float.max !filled e.filled_qty));
    !filled
  ;;

  let wait_for_cancel_settle ~symbol ~order_id =
    let deadline = Unix.gettimeofday () +. cancel_settle_timeout_s in
    (* One authoritative read of the venue's view; [None] = still open. *)
    let settled_now () =
      match Alpaca_executions.get_open_order symbol order_id with
      | None ->
        let filled = filled_qty_for_order ~symbol ~order_id in
        Some (if filled > 0.0 then Cancel_filled filled else Cancel_settled)
      | Some (o : Alpaca_executions.open_order_internal) ->
        (match o.status with
         | Types.Filled -> Some (Cancel_filled o.cum_qty)
         | Types.Canceled | Types.Expired | Types.Rejected ->
           Alpaca_executions.remove_open_order symbol order_id;
           Some Cancel_settled
         | _ -> None)
    in
    let rec loop () =
      (* Capture the generation before reading the store: a publication that lands between
         the read and the wait must leave the generation changed, so the waiter re-checks
         instead of sleeping to the deadline. *)
      let seen = Alpaca_executions.get_orders_generation () in
      match settled_now () with
      | Some outcome -> Lwt.return outcome
      | None ->
        let remaining = deadline -. Unix.gettimeofday () in
        if remaining <= 0.0
        then Lwt.return Cancel_unsettled
        else if Alpaca_executions.get_orders_generation () <> seen
        then loop ()
        else (
          let changed = Alpaca_executions.wait_orders_changed () in
          (* Close the register-then-recheck race without broadcasting: this Lwt resolves
             callbacks inline, and a self-broadcast would re-enter [loop]. *)
          if Alpaca_executions.get_orders_generation () <> seen
          then (
            Lwt.cancel changed;
            loop ())
          else
            Lwt.pick
              [ (changed >|= fun () -> `Change)
              ; (Lwt_unix.sleep remaining >|= fun () -> `Timeout)
              ]
            >>= fun outcome ->
            match outcome with
            | `Change -> loop ()
            | `Timeout ->
              (* The alarm never decides: a confirm that landed in the same tick, or whose
                 wakeup this waiter never saw, is already in the store. *)
              Lwt.return
                (match settled_now () with
                 | Some r -> r
                 | None -> Cancel_unsettled))
    in
    loop ()
  ;;

  let amend_order
    ~token:_
    ~order_id
    ?cl_ord_id
    ?qty
    ?limit_price
    ?post_only:_
    ?reduce_only:_
    ?time_in_force:_
    ?trigger_price:_
    ?display_qty:_
    ?symbol
    ?retry_config:_
    ()
    =
    let is_fractional =
      match qty with
      | Some q -> Float.floor q <> q
      | None -> false
    in
    let remove_old_order orig_id =
      match symbol with
      | Some s -> Alpaca_executions.remove_open_order s orig_id
      | None ->
        List.iter
          (fun s -> Alpaca_executions.remove_open_order s orig_id)
          (Alpaca_executions.get_all_symbols ())
    in
    let find_existing () =
      match symbol with
      | Some s -> Alpaca_executions.get_open_order s order_id
      | None ->
        let all_syms = Alpaca_executions.get_all_symbols () in
        List.find_map (fun s -> Alpaca_executions.get_open_order s order_id) all_syms
    in
    let perform_rest_amend () =
      (* Snapshot the pre-amend entry: the stream can update it while the request is in
         flight, and the replacement needs its side and fills. *)
      let existing = find_existing () in
      Alpaca_rest.amend_order ~order_id ?qty ?limit_price ?cl_ord_id ()
      >|= function
      | Ok res ->
        (* Alpaca's PATCH returns the amended id (normally the same order). Swap the book
           entry in one publication so the order never leaves the open-order view. *)
        (match existing with
         | Some (existing : Alpaca_executions.open_order_internal) ->
           let new_id =
             if String.equal res.new_order_id ""
             then res.original_order_id
             else res.new_order_id
           in
           Alpaca_executions.replace_open_order
             existing.symbol
             ~old_id:res.original_order_id
             (open_order_from_submit
                ~symbol:existing.symbol
                ~order_id:new_id
                ~side:existing.side
                ~qty:(Option.value qty ~default:existing.qty)
                ~filled:existing.cum_qty
                ?limit_price:
                  (match limit_price with
                   | Some _ -> limit_price
                   | None -> existing.limit_price)
                ~cl_ord_id:res.cl_ord_id
                ())
         | None -> remove_old_order res.original_order_id);
        Ok
          { Types.original_order_id = res.original_order_id
          ; new_order_id = res.new_order_id
          ; amend_id = res.amend_id
          ; cl_ord_id = res.cl_ord_id
          }
      | Error e -> Error e
    in
    let fallback_cancel_replace sym q lp side =
      Logging.debug_f
        ~section
        "Alpaca fallback cancel & replace for fractional order %s (%s %s %.4f @ %.4f)"
        order_id
        sym
        (match side with
         | Alpaca_types.Buy -> "buy"
         | Sell -> "sell")
        q
        lp;
      let place_replacement () =
        Alpaca_rest.place_order
          ~symbol:sym
          ~qty:q
          ~side
          ~order_type:"limit"
          ~limit_price:lp
          ?cl_ord_id
          ()
        >|= function
        | Ok res ->
          Alpaca_executions.replace_open_order
            sym
            ~old_id:order_id
            (open_order_from_submit
               ~symbol:sym
               ~order_id:res.order_id
               ~side:
                 (match side with
                  | Alpaca_types.Buy -> Types.Buy
                  | Sell -> Types.Sell)
               ~qty:q
               ~filled:0.0
               ~limit_price:lp
               ~cl_ord_id:res.cl_ord_id
               ());
          Ok
            { Types.original_order_id = order_id
            ; new_order_id = res.order_id
            ; amend_id = Some res.order_id
            ; cl_ord_id = res.cl_ord_id
            }
        | Error e -> Error (Printf.sprintf "Fallback place_order failed: %s" e)
      in
      Alpaca_rest.cancel_order order_id
      >>= function
      | Ok _ ->
        wait_for_cancel_settle ~symbol:sym ~order_id
        >>= (function
         | Cancel_settled -> place_replacement ()
         | Cancel_filled filled ->
           (* The old order won the race and filled. Placing the full replacement now
              would oversell: leave it to the strategy's fill handling. *)
           Lwt.return
             (Error
                (Printf.sprintf
                   "Fallback cancel raced a fill (%.8f filled); replacement suppressed"
                   filled))
         | Cancel_unsettled ->
           Lwt.return
             (Error
                (Printf.sprintf
                   "Fallback cancel still pending at venue after %.0fs; replacement \
                    deferred"
                   cancel_settle_timeout_s)))
      | Error e ->
        Lwt.return (Error (Printf.sprintf "Fallback cancel_order failed: %s" e))
    in
    (* A fractional amend is a cancel+replace, and re-requesting the resting price and
       size burns a cancel slot that can stall in [pending_cancel] past the fallback's
       settle window. The executions store is the venue's view, so compare there and
       report a no-op as skipped (Kraken's "no amendable parameters" contract). *)
    let unchanged (existing : Alpaca_executions.open_order_internal) =
      match qty, limit_price with
      | Some q, Some lp ->
        let price_same =
          match existing.limit_price with
          | Some p -> Float.abs (p -. lp) < 1e-9
          | None -> false
        in
        let qty_same =
          Float.abs (q -. existing.qty) < 1e-9
          || Float.abs (q -. (existing.qty -. existing.cum_qty)) < 1e-9
        in
        price_same && qty_same
      | _ -> false
    in
    match find_existing () with
    | None ->
      (* Still routing: the venue has not listed it yet. Cancelling now parks the cancel
         in [pending_cancel] and the replacement stalls to the settle timeout, leaving the
         book empty. The executions store listing the order is the retry event. *)
      Lwt.return (Error "order not yet confirmed by the venue")
    | Some { status = Types.Pending; _ } ->
      Lwt.return (Error "order not yet confirmed by the venue")
    | Some existing when unchanged existing ->
      Lwt.return
        (Ok
           { Types.original_order_id = order_id
           ; new_order_id = order_id
           ; amend_id = Some "skipped_no_change"
           ; cl_ord_id = existing.cl_ord_id
           })
    | found when is_fractional ->
      (match found, qty, limit_price with
       | Some existing, Some q, Some lp ->
         fallback_cancel_replace
           existing.symbol
           q
           lp
           (match existing.side with
            | Buy -> Alpaca_types.Buy
            | Sell -> Sell)
       | _ -> perform_rest_amend ())
    | _ ->
      perform_rest_amend ()
      >>= (function
       | Ok res -> Lwt.return (Ok res)
       | Error e when Alpaca_rest.is_retriable_http_exception e ->
         (* Transport failure (timeout/connection) that survived the REST retry loop: the
            amend may already have landed venue-side. Do not cancel-and-replace, which
            could duplicate the order; reconciliation will heal it. *)
         Lwt.return (Error e)
       | Error e ->
         (match find_existing (), qty, limit_price with
          | Some existing, Some q, Some lp ->
            fallback_cancel_replace
              existing.symbol
              q
              lp
              (match existing.side with
               | Buy -> Alpaca_types.Buy
               | Sell -> Sell)
          | _ -> Lwt.return (Error e)))
  ;;

  let cancel_orders
    ~token:_
    ?order_ids
    ?cl_ord_ids:_
    ?order_userrefs:_
    ?symbol:_
    ?retry_config:_
    ()
    =
    match order_ids with
    | Some ids ->
      Lwt_list.map_s Alpaca_rest.cancel_order ids
      >|= fun results ->
      let successes, failures =
        List.partition_map
          (function
            | Ok r -> Left r
            | Error e -> Right e)
          results
      in
      let mapped =
        List.concat successes
        |> List.map (fun (r : Alpaca_types.cancel_order_result) ->
          { Types.order_id = r.order_id; cl_ord_id = r.cl_ord_id })
      in
      (match failures, mapped with
       | [], [] -> Error "Failed to cancel orders"
       | [], oks -> Ok oks
       | errs, _ ->
         Error
           (Printf.sprintf
              "Failed to cancel %d order(s): %s"
              (List.length errs)
              (String.concat "; " errs)))
    | None -> Lwt.return (Error "No order_ids provided for Alpaca cancellation")
  ;;

  let get_top_of_book ~symbol = Alpaca_orderbook.get_best_bid_ask symbol
  let get_top_of_book_into ~symbol buf = Alpaca_orderbook.get_best_bid_ask_into symbol buf
  let get_top_of_book_fast ~symbol = Alpaca_orderbook.get_best_bid_ask_fast symbol
  let has_orderbook_data ~symbol = Alpaca_orderbook.has_orderbook_data symbol
  let get_tradeable_balance ~asset = Alpaca_balances.get_balance asset
  let get_tradeable_balance_fast ~asset () = Alpaca_balances.get_balance asset

  (* Venue-authoritative free quantity from the positions poll [qty_available]; sell
     sizing uses this. Gross [get_balance] is retained for the ledger and oracle. *)
  let get_available_balance_fast ~asset () = Alpaca_balances.get_available_balance asset
  let get_balance_age_fast ~asset:_ () = Alpaca_balances.get_balance_age ()
  let get_balance_updated_at ~asset = Alpaca_balances.get_balance_updated_at asset
  let get_balance_updated_at_fast ~asset () = Alpaca_balances.get_balance_updated_at asset
  let resync_market_state ~symbol:_ () = ()
  let get_total_balance ~asset = Alpaca_balances.get_total_balance asset
  let get_staked_balance ~asset:_ = 0.0
  let get_all_balances () = Alpaca_balances.get_all_balances ()

  let get_open_order ~symbol ~order_id =
    match Alpaca_executions.get_open_order symbol order_id with
    | Some o ->
      Some
        { Types.order_id = o.order_id
        ; symbol = o.symbol
        ; market = Types.Spot
        ; side = o.side
        ; qty = o.qty
        ; cum_qty = o.cum_qty
        ; remaining_qty = o.remaining_qty
        ; limit_price = o.limit_price
        ; status = o.status
        ; user_ref = o.user_ref
        ; reduce_only = None
        ; cl_ord_id = o.cl_ord_id
        }
    | None -> None
  ;;

  let get_open_orders ~symbol =
    let orders = Alpaca_executions.get_open_orders symbol in
    List.map
      (fun (o : Alpaca_executions.open_order_internal) ->
        { Types.order_id = o.order_id
        ; symbol = o.symbol
        ; market = Types.Spot
        ; side = o.side
        ; qty = o.qty
        ; cum_qty = o.cum_qty
        ; remaining_qty = o.remaining_qty
        ; limit_price = o.limit_price
        ; status = o.status
        ; user_ref = o.user_ref
        ; reduce_only = None
        ; cl_ord_id = o.cl_ord_id
        })
      orders
  ;;

  let get_all_orders_for_asset ~asset =
    let all_symbols = Alpaca_executions.get_all_symbols () in
    let matching =
      List.filter
        (fun sym -> sym = asset || String.starts_with ~prefix:(asset ^ "/") sym)
        all_symbols
    in
    List.concat_map (fun symbol -> get_open_orders ~symbol) matching
  ;;

  let subscribe_orderbook ~symbols = Alpaca_orderbook.subscribe_symbols symbols
  let get_orderbook_position ~symbol = Alpaca_orderbook.get_current_position symbol

  let get_orderbook_position_fast ~symbol =
    Alpaca_orderbook.get_current_position_fast symbol
  ;;

  let read_orderbook_events ~symbol ~start_pos =
    Alpaca_orderbook.read_orderbook_events symbol start_pos
  ;;

  let iter_orderbook_events ~symbol ~start_pos f =
    Alpaca_orderbook.iter_orderbook_events symbol start_pos f
  ;;

  let iter_top_of_book_events ~symbol ~start_pos f =
    Alpaca_orderbook.iter_orderbook_events symbol start_pos (fun ob ->
      if Array.length ob.bids > 0 && Array.length ob.asks > 0
      then f (fst ob.bids.(0)) (snd ob.bids.(0)) (fst ob.asks.(0)) (snd ob.asks.(0)))
  ;;

  let get_execution_feed_position ~symbol = Alpaca_executions.get_current_position symbol

  let get_execution_feed_position_fast ~symbol =
    Alpaca_executions.get_current_position_fast symbol
  ;;

  let has_execution_data ~symbol = Alpaca_executions.has_execution_data symbol
  let has_execution_data_fast ~symbol = Alpaca_executions.has_execution_data_fast symbol

  let read_execution_events ~symbol ~start_pos =
    let events = Alpaca_executions.read_execution_events symbol start_pos in
    List.map
      (fun (e : Alpaca_executions.execution_event_internal) ->
        { Types.order_id = e.order_id
        ; market = Types.Spot
        ; order_status = e.order_status
        ; limit_price = e.limit_price
        ; side = e.side
        ; remaining_qty = e.remaining_qty
        ; filled_qty = e.filled_qty
        ; avg_price = e.avg_price
        ; timestamp = e.timestamp
        ; venue_time = e.venue_time
        ; is_amended = e.is_amended
        ; cl_ord_id = e.cl_ord_id
        ; fee = None
        ; is_maker = None
        })
      events
  ;;

  let iter_execution_events ~symbol ~start_pos f =
    Alpaca_executions.iter_execution_events
      symbol
      start_pos
      (fun (e : Alpaca_executions.execution_event_internal) ->
         f
           { Types.order_id = e.order_id
           ; market = Types.Spot
           ; order_status = e.order_status
           ; limit_price = e.limit_price
           ; side = e.side
           ; remaining_qty = e.remaining_qty
           ; filled_qty = e.filled_qty
           ; avg_price = e.avg_price
           ; timestamp = e.timestamp
           ; venue_time = e.venue_time
           ; is_amended = e.is_amended
           ; cl_ord_id = e.cl_ord_id
           ; fee = None
           ; is_maker = None
           })
  ;;

  let fold_open_orders ~symbol ~init ~f =
    Alpaca_executions.fold_open_orders
      symbol
      ~init
      ~f:(fun acc (o : Alpaca_executions.open_order_internal) ->
        f
          acc
          { Types.order_id = o.order_id
          ; symbol = o.symbol
          ; market = Types.Spot
          ; side = o.side
          ; qty = o.qty
          ; cum_qty = o.cum_qty
          ; remaining_qty = o.remaining_qty
          ; limit_price = o.limit_price
          ; status = o.status
          ; user_ref = o.user_ref
          ; reduce_only = None
          ; cl_ord_id = o.cl_ord_id
          })
  ;;

  let iter_open_orders_fast ~symbol f =
    Alpaca_executions.fold_open_orders
      symbol
      ~init:()
      ~f:(fun () (o : Alpaca_executions.open_order_internal) ->
        let limit_price =
          match o.limit_price with
          | Some p -> p
          | None -> 0.0
        in
        let side_str =
          match o.side with
          | Types.Buy -> "buy"
          | Sell -> "sell"
        in
        f o.order_id limit_price o.remaining_qty side_str o.user_ref)
  ;;

  (* Account-wide open-orders generation. The grid strategy excludes Alpaca from the
     rescan skip via [remaintain_expired_sells], which needs the persisted GTC-level
     reconcile every cycle. *)
  let get_open_orders_generation ~symbol =
    Alpaca_executions.get_orders_generation_for_symbol symbol
  ;;

  let drain_open_order_changes ~symbol =
    Alpaca_executions.drain_open_order_changes ~symbol
  ;;

  let get_price_increment ~symbol:_ = Some 0.01

  let get_qty_increment ~symbol:_ =
    Some 0.000000001 (* Native Alpaca 9-decimal fractional precision *)
  ;;

  let get_qty_min ~symbol:_ = Some 0.000000001
  let fetch_open_orders () = Alpaca_executions.bootstrap_open_orders ()
  let round_price ~symbol:_ ~price = Float.round (price *. 100.0) /. 100.0
  let get_fees ~symbol:_ = Some 0.0, Some 0.0 (* Alpaca commission-free *)

  (* Uniform decode entry: Alpaca market-data frames (quotes/trades) are context-free;
     auth/control callbacks stay in the WS layer. *)
  let decode_frame content = Alpaca_orderbook.handle_message_str content
end

let () = Exchange.Registry.register (module Alpaca_impl)

(* Register the uniform venue decoder for the parse-domain offload route. *)
let () =
  Concurrency.Parse_worker.register_venue_decoder ~venue:"alpaca" Alpaca_impl.decode_frame
;;

(* The venue's position marks are the only price that keeps moving while its quote stream
   is closed for the session; hand them to the book so a grid still ticks. *)
let () =
  Alpaca_balances.set_mark_observer (fun symbol price ->
    Alpaca_orderbook.push_mark ~symbol ~price)
;;

(* Register the oracle data-venue adapter at load time. *)
let () = Exchange.Oracle.Registry.register (module Alpaca_oracle)

(* Oracle cold start: the session bar observed from the live quote/print stream. *)
let () =
  Exchange.Oracle.Live_session.register ~exchange:"alpaca" (fun symbol ->
    Alpaca_orderbook.session_bar ~symbol)
;;
