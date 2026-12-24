(** Background renewal of resting Lighter orders.

    Lighter mandates Good-Till-Time (GTT) orders with a 28-day maximum TTL, and
    [SignModifyOrder] cannot change TIF or expiry. GTC is emulated by cancel-and-replace
    of orders nearing expiry; this is the only way to extend validity while preserving the
    resting order. *)

open Lwt.Infix

let section = "lighter_tif_renewal"

(** Renewal threshold in seconds: orders expiring within this window are renewed. 1 day
    keeps a full day of margin around the 28-day TTL. *)
let renewal_threshold_seconds = 1.0 *. 86400.0

(** Period of the expiration check loop, in seconds. Each pass is a cheap iteration over
    the in-memory open-orders table. *)
let check_interval_seconds = 3600.0

let shutdown_requested = ref false
let signal_shutdown () = shutdown_requested := true

(** Cancels a resting order and replaces it at the same price with the remaining quantity,
    restarting the TTL clock. Returns [Ok ()] once the replacement is accepted,
    [Error msg] on network or protocol failures. *)
let renew_order (order : Lighter_executions_feed.open_order) : (unit, string) result Lwt.t
  =
  let symbol = order.symbol in
  let order_id = order.order_id in
  let price =
    match order.limit_price with
    | Some p -> p
    | None ->
      Logging.error_f
        ~section
        "TIF renewal skipped: order %s [%s] has no limit price"
        order_id
        symbol;
      0.0
  in
  if price = 0.0
  then Lwt.return (Error "no limit price")
  else (
    let is_buy = order.side = Lighter_executions_feed.Buy in
    let qty = order.order_qty in
    let remaining_qty = order.remaining_qty in
    (* Capture placement attributes before the cancel terminal event forgets them. *)
    let post_only, order_type, tif =
      match Lighter_executions_feed.lookup_order_attributes order_id with
      | Some a -> a.post_only, a.order_type, a.time_in_force
      | None -> false, Lighter_types.Types.Limit, Lighter_types.Types.GTC
    in
    Logging.info_f
      ~section
      "TIF renewal: cancelling order %s [%s] %s %.8f @ %.2f (remaining=%.8f)"
      order_id
      symbol
      (if is_buy then "BUY" else "SELL")
      qty
      price
      remaining_qty;
    Lighter_actions.cancel_order ~symbol ~order_id
    >>= fun cancel_result ->
    match cancel_result with
    | Error msg ->
      Logging.error_f
        ~section
        "TIF renewal: cancel failed for %s [%s]: %s"
        order_id
        symbol
        msg;
      Lwt.return (Error (Printf.sprintf "cancel failed: %s" msg))
    | Ok _ ->
      (* Brief pause so the cancel propagates back over the WS feed first. *)
      Lwt_unix.sleep 0.5
      >>= fun () ->
      (match Lighter_executions_feed.get_open_order symbol order_id with
       | Some current ->
         Logging.error_f
           ~section
           "TIF renewal: cancel not confirmed for %s [%s] (remaining=%.8f); leaving the \
            original order and skipping replacement"
           order_id
           symbol
           current.remaining_qty;
         Lwt.return (Error "cancel not confirmed")
       | None ->
         let replace_qty =
           match Lighter_executions_feed.get_terminal_filled_qty symbol order_id with
           | None -> remaining_qty
           | Some filled ->
             if filled >= qty -. 1e-9
             then 0.0
             else Float.max 0.0 (qty -. filled)
         in
         if replace_qty <= 1e-12
         then (
           Logging.warn_f
             ~section
             "TIF renewal: order %s [%s] filled before replacement; skipping"
             order_id
             symbol;
           Lwt.return (Error "order filled before replacement"))
         else (
           (* Preserve placement semantics; the default expiry yields a fresh 28-day TTL. *)
           Lighter_actions.place_order
             ~symbol
             ~is_buy
             ~qty:replace_qty
             ~price
             ~order_type
             ~tif
             ~post_only
             ~reduce_only:(Option.value order.order_reduce_only ~default:false)
             ?order_userref:order.order_userref
             ()
           >>= fun place_result ->
           match place_result with
           | Ok new_order ->
             Logging.info_f
               ~section
               "TIF renewal: order %s [%s] renewed as %s (same price %.2f, qty %.8f)"
               order_id
               symbol
               new_order.Lighter_types.Types.order_id
               price
               replace_qty;
             Lwt.return (Ok ())
           | Error msg ->
             (* Cancel confirmed but re-place failed: the liquidity is now off the book. *)
             Logging.error_f
               ~section
               "TIF RENEWAL CRITICAL: order %s [%s] was cancelled but re-place failed: %s. \
                Order is now OFF THE BOOK. Manual intervention required."
               order_id
               symbol
               msg;
             Lwt.return (Error (Printf.sprintf "re-place failed after cancel: %s" msg)))))
;;

(** One renewal pass: scans cached open orders and renews those expiring within
    [renewal_threshold_seconds]. *)
let run_renewal_cycle () =
  let now = Unix.gettimeofday () in
  let all_orders = Lighter_executions_feed.get_all_open_orders_with_expiry () in
  let expiring =
    List.filter
      (fun (order : Lighter_executions_feed.open_order) ->
        match order.order_expiry with
        | Some expiry ->
          let remaining = expiry -. now in
          remaining < renewal_threshold_seconds && remaining > 0.0
        | None -> false)
      all_orders
  in
  let total_open = List.length all_orders in
  let total_expiring = List.length expiring in
  let total_with_expiry =
    List.length
      (List.filter
         (fun (o : Lighter_executions_feed.open_order) -> Option.is_some o.order_expiry)
         all_orders)
  in
  if total_expiring > 0
  then
    Logging.info_f
      ~section
      "TIF renewal cycle: %d/%d orders approaching expiry (threshold=%.0f days, %d with \
       expiry data)"
      total_expiring
      total_open
      (renewal_threshold_seconds /. 86400.0)
      total_with_expiry
  else
    Logging.debug_f
      ~section
      "TIF renewal cycle: %d open orders, %d with expiry data, none approaching \
       threshold (%.0f days)"
      total_open
      total_with_expiry
      (renewal_threshold_seconds /. 86400.0);
  (* Per-order expiry diagnostics. *)
  List.iter
    (fun (order : Lighter_executions_feed.open_order) ->
      let now_t = Unix.gettimeofday () in
      match order.order_expiry with
      | Some exp ->
        let remaining_days = (exp -. now_t) /. 86400.0 in
        Logging.debug_f
          ~section
          "  Order %s [%s]: expiry=%.0f, remaining=%.1f days, needs_renewal=%b"
          order.order_id
          order.symbol
          exp
          remaining_days
          (remaining_days *. 86400.0 < renewal_threshold_seconds)
      | None ->
        Logging.debug_f
          ~section
          "  Order %s [%s]: NO EXPIRY DATA"
          order.order_id
          order.symbol)
    all_orders;
  (* Renew sequentially; [Lighter_actions.submit] enforces nonce ordering, so this only
     needs [consume_stream_s] to bound pending work instead of accumulating unbounded
     [Forward] promises in the runtime. *)
  let expiring_stream = Lwt_stream.of_list expiring in
  Concurrency.Lwt_util.consume_stream_s
    (fun (order : Lighter_executions_feed.open_order) ->
      if !shutdown_requested
      then Lwt.return_unit
      else (
        let expiry = Option.get order.order_expiry in
        let remaining_days = (expiry -. now) /. 86400.0 in
        Logging.info_f
          ~section
          "Renewing order %s [%s]: %.1f days remaining (expiry=%.0f)"
          order.order_id
          order.symbol
          remaining_days
          expiry;
        renew_order order
        >>= fun result ->
        (match result with
         | Ok () -> ()
         | Error _ -> ());
        Lwt.return_unit))
    expiring_stream
;;

(** Starts the periodic renewal loop running every [check_interval_seconds]. *)
let start ~symbols:_ =
  Logging.info_f
    ~section
    "Starting TIF renewal monitor (check_interval=%.0fs, threshold=%.0f days)"
    check_interval_seconds
    (renewal_threshold_seconds /. 86400.0);
  Concurrency.Lwt_util.run_periodic
    ~initial_delay:5.0
    ~interval:check_interval_seconds
    ~stop:(fun () -> !shutdown_requested)
    (fun () ->
      Lwt.catch
        (fun () -> run_renewal_cycle ())
        (fun exn ->
          Logging.error_f ~section "TIF renewal cycle failed: %s" (Printexc.to_string exn);
          Lwt.return_unit))
;;
