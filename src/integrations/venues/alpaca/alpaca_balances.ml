(** Account collateral and position tracking for Alpaca.

    Concurrency: the background refresher fiber is the single writer; it builds a fresh
    immutable table and publishes it with one [Atomic.set]. Readers use [Atomic.get] and
    take no mutex on the read path. *)

open Lwt.Infix

let section = "alpaca_balances"

(** Set by the fill path to wake the balance poll immediately. Domain-safe: the fill
    handler may run on a parse domain, so it only rings the self-pipe doorbell. *)
let refresh_doorbell = Concurrency.Domain_doorbell.create ()

let request_balance_refresh () = Concurrency.Domain_doorbell.ring refresh_doorbell

(** Published balance snapshots. Never mutated in place after publication. *)
let balances : (string, float) Hashtbl.t Atomic.t = Atomic.make (Hashtbl.create 16)

let total_balances : (string, float) Hashtbl.t Atomic.t = Atomic.make (Hashtbl.create 16)

(** Immediately-sellable balance per asset: Alpaca [qty_available] ([qty] minus open-order
    holds). Published by the same poll as [balances]. *)
let available_balances : (string, float) Hashtbl.t Atomic.t =
  Atomic.make (Hashtbl.create 16)
;;

(** Published position mark prices; lock-free fallback TOB when WS quotes are quiet. *)
let position_marks : (string, float) Hashtbl.t Atomic.t = Atomic.make (Hashtbl.create 16)

let initial_data_received = Atomic.make false
let last_update = Atomic.make 0.0 (* wall clock of the last successful poll *)

(** Age (seconds) of the balance snapshot, or [None] before the first successful poll. *)
let get_balance_age () =
  let lu = Atomic.get last_update in
  if lu > 0.0 then Some (Unix.gettimeofday () -. lu) else None
;;

(** Start of the positions request that produced the published figures. Positions can be
    captured before a fill lands but delivered after it, so receipt time cannot prove the
    sample includes the fill. Request time is the conservative content timestamp: a sample
    requested before a fill may predate it, and the strategy refuses to raise the ledger
    from one. *)
let positions_request_started_at = Atomic.make 0.0

(** Venue time of the last successful poll, or [None] before the first. A poll publishes
    balances, available quantities, and positions together. Cash is republished on every
    successful account read, so its clock is the poll receipt; position figures keep the
    positions request start, since a stale in-flight response must not masquerade as
    post-fill. One clock per published value keeps this usable as a seqlock version. *)
let get_balance_updated_at asset =
  let is_cash = String.equal asset "USD" || String.equal asset "USDC" in
  let lu = Atomic.get (if is_cash then last_update else positions_request_started_at) in
  if lu > 0.0 then Some lu else None
;;

let get_balance asset =
  let t = Atomic.get balances in
  let key = if asset = "USDC" then "USD" else asset in
  try Hashtbl.find t key with
  | _ ->
    (try Hashtbl.find t asset with
     | _ -> 0.0)
;;

let get_total_balance asset =
  let t = Atomic.get total_balances in
  let key = if asset = "USDC" then "USD" else asset in
  try Hashtbl.find t key with
  | _ ->
    (try Hashtbl.find t asset with
     | _ -> 0.0)
;;

(** Immediately-sellable quantity for [asset]; returns NaN when the poll reported no
    entry, so callers fall back to their local basis rather than treating unknown as zero. *)
let get_available_balance asset =
  let t = Atomic.get available_balances in
  let key = if asset = "USDC" then "USD" else asset in
  try Hashtbl.find t key with
  | _ ->
    (try Hashtbl.find t asset with
     | _ -> Float.nan)
;;

(** Test hook: publish one asset's available balance without a network poll. *)
let set_available_balance_for_test asset v =
  let t = Atomic.get available_balances in
  let copy = Hashtbl.copy t in
  Hashtbl.replace copy asset v;
  Atomic.set available_balances copy
;;

let get_position_price asset =
  let t = Atomic.get position_marks in
  Hashtbl.find_opt t asset
;;

(** Test hook: publish one asset's position mark without a network poll. *)
let set_position_price_for_test asset v =
  let t = Atomic.get position_marks in
  let copy = Hashtbl.copy t in
  Hashtbl.replace copy asset v;
  Atomic.set position_marks copy
;;

let get_position_price_fast asset () =
  let t = Atomic.get position_marks in
  Hashtbl.find_opt t asset
;;

let get_all_balances () =
  let t = Atomic.get total_balances in
  Hashtbl.fold (fun k v acc -> (k, v) :: acc) t []
;;

(** Called with every fresh position mark the poll publishes. The venue's marks keep
    moving when its quote stream has stopped for the session, so the order book uses them
    to keep ticking (see [Alpaca_orderbook.push_mark]). *)
let mark_observer : (string -> float -> unit) ref = ref (fun _ _ -> ())

let set_mark_observer f = mark_observer := f

let update_balances () =
  Alpaca_rest.get_account ()
  >>= function
  | Ok acc ->
    (* Content clock starts here: a positions response requested before a fill may still
       report the pre-fill book, even though it is delivered after the fill. *)
    let positions_requested_at = Unix.gettimeofday () in
    Alpaca_rest.get_positions ()
    >>= fun pos_res ->
    (* Build new snapshots entirely before publishing; readers never observe a
       half-updated table. On a positions-fetch failure, retain the last known positions
       rather than publishing an empty set: a transport blip must not make held inventory
       vanish (which would let the strategy re-buy or fail to sell). *)
    let new_balances, new_total, new_marks, new_available =
      match pos_res with
      | Ok positions ->
        let new_balances = Hashtbl.create 16 in
        let new_total = Hashtbl.create 16 in
        let new_marks = Hashtbl.create 16 in
        let new_available = Hashtbl.create 16 in
        if positions <> []
        then
          Logging.debug_f
            ~section
            "Alpaca loaded %d active position(s)"
            (List.length positions);
        (* Mark prices are a fallback reference when the WS quote stream is quiet (e.g.
           IEX closed pre/after-market). Live WS quotes in Alpaca_orderbook take
           precedence. *)
        List.iter
          (fun (p : Alpaca_types.position_record) ->
            Hashtbl.replace new_balances p.symbol p.qty;
            Hashtbl.replace new_total p.symbol p.qty;
            Hashtbl.replace new_available p.symbol p.qty_available;
            if p.current_price > 0.0
            then Hashtbl.replace new_marks p.symbol p.current_price;
            Logging.debug_f
              ~section
              "Alpaca Position [%s]: qty=%.4f, avg_entry=%.2f, current_price=%.2f, \
               mkt_val=%.2f"
              p.symbol
              p.qty
              p.avg_entry_price
              p.current_price
              p.market_value)
          positions;
        new_balances, new_total, new_marks, new_available
      | Error err ->
        Logging.warn_f ~section "Failed to fetch positions during balance poll: %s" err;
        ( Hashtbl.copy (Atomic.get balances)
        , Hashtbl.copy (Atomic.get total_balances)
        , Hashtbl.copy (Atomic.get position_marks)
        , Hashtbl.copy (Atomic.get available_balances) )
    in
    (* Cash is always fresh from the successful account call; positions/marks are either a
       fresh snapshot or the retained previous one. *)
    Hashtbl.replace new_balances "USD" acc.cash;
    Hashtbl.replace new_total "USD" acc.cash;
    Hashtbl.replace new_available "USD" acc.cash;
    Hashtbl.replace new_balances "USDC" acc.cash;
    Hashtbl.replace new_available "USDC" acc.cash;
    Logging.debug_f
      ~section
      "Alpaca Account updated: buying_power=%.2f, cash=%.2f, equity=%.2f, \
       portfolio_val=%.2f"
      acc.buying_power
      acc.cash
      acc.equity
      acc.portfolio_value;
    let prev_balances = Atomic.get balances in
    let prev_available = Atomic.get available_balances in
    Atomic.set balances new_balances;
    Atomic.set total_balances new_total;
    Atomic.set available_balances new_available;
    Atomic.set position_marks new_marks;
    (* Feed the book after publishing, so a reader never sees a tick for an unpublished
       mark. *)
    (match pos_res with
     | Ok _ -> Hashtbl.iter (fun symbol price -> !mark_observer symbol price) new_marks
     | Error _ -> ());
    Atomic.set initial_data_received true;
    (* Only a successful positions read advances the content clock; a retained previous
       snapshot keeps its older request time. *)
    (match pos_res with
     | Ok _ -> Atomic.set positions_request_started_at positions_requested_at
     | Error _ -> ());
    Atomic.set last_update (Unix.time ());
    (* Alpaca has no balance push, so this poll is the acquisition edge. Notify only when
       the published figure actually moved; the oracle re-reads the live table. *)
    let changed
      key
      (before : (string, float) Hashtbl.t)
      (after : (string, float) Hashtbl.t)
      =
      match Hashtbl.find_opt before key, Hashtbl.find_opt after key with
      | Some a, Some b -> a <> b
      | None, None -> false
      | _ -> true
    in
    if changed "USD" prev_balances new_balances
       || changed "USD" prev_available new_available
    then Concurrency.Oracle_wakeup.notify_balance ();
    Concurrency.Exchange_wakeup.signal_all ();
    Lwt.return_unit
  | Error err ->
    Logging.warn_f ~section "Failed to fetch account during balance poll: %s" err;
    Lwt.return_unit
;;

(** Two-second reconciliation timer, woken early by a fill's doorbell. The timer covers
    external balance moves (deposits, fees, other sessions); the fill path never waits for
    it. *)
let rec poll_loop () =
  update_balances ()
  >>= fun () ->
  Lwt.pick
    [ (Lwt_unix.sleep 2.0 >>= fun () -> Lwt.return `Timer)
    ; (Concurrency.Domain_doorbell.wait refresh_doorbell >>= fun () -> Lwt.return `Event)
    ]
  >>= fun _ ->
  Lwt.async poll_loop;
  Lwt.return_unit
;;

let initialize () =
  Logging.debug ~section "Initializing Alpaca balances polling background worker...";
  Lwt.async poll_loop
;;

let wait_until_ready () =
  let rec wait attempts =
    if Atomic.get initial_data_received
    then Lwt.return_true
    else if attempts <= 0
    then Lwt.return_false
    else Lwt_unix.sleep 0.5 >>= fun () -> wait (attempts - 1)
  in
  wait 20
;;
