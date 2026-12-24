(** Alpaca trade execution stream via the Events API over Server-Sent Events
    ([GET /v2/events/trades]). Manages open-order state and execution-event ring buffers.
    The legacy v1 [wss://.../stream] trade_updates WebSocket is deprecated (HTTP 500); do
    not reinstate. *)

open Lwt.Infix
open Dio_exchange.Exchange_intf.Types

let section = "alpaca_executions"

(* Cumulative count of fill-class trade updates dropped for unusable money fields (price
   <= 0, filled_qty <= 0, unparseable side, empty order id/symbol). Logged on every drop
   so venue API drift is visible rather than silently desyncing inventory. *)
let dropped_fill_events = Atomic.make 0

(** Account-wide generation, bumped when any symbol's open-orders snapshot is republished.
    Lets the grid strategy's [sync_open_orders] skip its O(open-orders) rescan when
    nothing changed. *)
let orders_generation = Atomic.make 0

let[@inline] get_orders_generation () = Atomic.get orders_generation

(** Open-orders change notification.

    This Lwt resolves callbacks inline, so a producer must not touch it: Alpaca publishes
    from a parse domain under the store mutex, and an inline waiter there raises
    [EDEADLK]. Producers ring a pipe; one Lwt pump broadcasts with no lock held. *)
let orders_doorbell = Concurrency.Domain_doorbell.create ()

let orders_changed : unit Lwt_condition.t = Lwt_condition.create ()
let orders_pump_started = Atomic.make false

let start_orders_pump () =
  if Atomic.compare_and_set orders_pump_started false true
  then (
    let rec pump () =
      Concurrency.Domain_doorbell.wait orders_doorbell
      >>= fun () ->
      Lwt_condition.broadcast orders_changed ();
      (* Spawn the next iteration independently: a chained bind would retain one pending
         Lwt node per publication for the process lifetime. *)
      Lwt.async pump;
      Lwt.return_unit
    in
    Lwt.async pump)
;;

(** Ring from any domain. Never blocks, never allocates, never calls Lwt. *)
let notify_orders_changed () = Concurrency.Domain_doorbell.ring orders_doorbell

(** Lwt-domain only. *)
let wait_orders_changed () =
  start_orders_pump ();
  Lwt_condition.wait orders_changed
;;

type open_order_internal =
  { order_id : string
  ; symbol : string
  ; side : order_side
  ; qty : float
  ; cum_qty : float
  ; remaining_qty : float
  ; limit_price : float option
  ; status : order_status
  ; user_ref : int option
  ; cl_ord_id : string option
  }

type execution_event_internal =
  { order_id : string
  ; symbol : string
  ; order_status : order_status
  ; limit_price : float option
  ; side : order_side
  ; remaining_qty : float
  ; filled_qty : float
  ; avg_price : float
  ; timestamp : float
  ; is_amended : bool
  ; cl_ord_id : string option
  ; venue_time : float
  (** The venue's own time for this event, or 0.0 when the payload carried none and
      [timestamp] fell back to wall-clock. The capital oracle needs the venue time to
      judge whether the venue's balance figure has incorporated this event. *)
  }

let status_of_alpaca_status = function
  | Alpaca_types.New -> New
  | Alpaca_types.PartiallyFilled -> PartiallyFilled
  | Alpaca_types.Filled -> Filled
  | Alpaca_types.Canceled | Alpaca_types.DoneForDay | Alpaca_types.Stopped -> Canceled
  | Alpaca_types.Expired -> Expired
  | Alpaca_types.Rejected -> Rejected
  | Alpaca_types.PendingNew | Alpaca_types.PendingCancel | Alpaca_types.PendingReplace ->
    Pending
  | Alpaca_types.Accepted | Alpaca_types.AcceptedForBidding | Alpaca_types.Calculated ->
    New
  | Alpaca_types.Replaced -> Canceled
  | Alpaca_types.Suspended -> Unknown "suspended"
  | Alpaca_types.Unknown s -> Unknown s
;;

(** How long a per-order dedupe entry is kept. Covers the Events API backfill window, so a
    reconnect replay is still recognised. *)
let order_water_retention_s = 900.0

module SymbolExecStore = struct
  type t =
    { symbol : string
    ; buffer : execution_event_internal array
    ; capacity : int
        (* write_pos/initial_data_received are atomics: the WS writer is the single
           writer, domains read them lock-free via the _fast closures. The mutex guards
           the open_orders Hashtbl and full ring-buffer reads. *)
    ; write_pos : int Atomic.t
    ; open_orders : (string, open_order_internal) Hashtbl.t
    ; open_orders_cache : open_order_internal list Atomic.t
    (** Lock-free atomic snapshot of active open orders for the domain hot path. *)
    ; open_orders_generation : int Atomic.t
    (** Per-symbol generation bumped when this symbol's snapshot is republished, so a
        consumer skips a rescan only when *this* symbol's orders changed. *)
    ; open_orders_snapshot : bool Atomic.t
    (** A REST snapshot has been applied. Distinct from [initial_data_received]: the store
        exists (and is marked ready) before any snapshot, and an empty cache must not be
        read as "no open orders". *)
    ; initial_data_received : bool Atomic.t
    ; mutex : Mutex.t
    ; changes : (string * open_order_internal option) list Atomic.t
    (** Orders mutated since the last drain, newest first. [Some o] is the current record
        for an add/replace, [None] a removal. Lets the strategy apply a per-order delta
        (O(changes)) instead of an O(open-orders) rescan. Writers prepend under [mutex];
        the reader swaps it out lock-free with {!drain_changes}. *)
    ; changes_overflow : bool Atomic.t
    (** Set when the change log cannot represent the delta (a full snapshot replace),
        forcing the consumer to do a full rescan. *)
    ; order_water : (string, float * bool * float) Hashtbl.t
    (** Per order id: cumulative filled quantity booked, whether a terminal status was
        seen, and when. Both transports deliver the same events, in either order, so a
        status arriving after the terminal one must be dropped rather than resurrect the
        order. *)
    }

  let create symbol capacity =
    { symbol
    ; buffer =
        Array.make
          capacity
          { order_id = ""
          ; symbol = ""
          ; order_status = Pending
          ; limit_price = None
          ; side = Buy
          ; remaining_qty = 0.0
          ; filled_qty = 0.0
          ; avg_price = 0.0
          ; timestamp = 0.0
          ; is_amended = false
          ; cl_ord_id = None
          ; venue_time = 0.0
          }
    ; capacity
    ; write_pos = Atomic.make 0
    ; open_orders = Hashtbl.create 32
    ; open_orders_cache = Atomic.make []
    ; open_orders_generation = Atomic.make 0
    ; open_orders_snapshot = Atomic.make false
    ; initial_data_received = Atomic.make false
    ; mutex = Mutex.create ()
    ; changes = Atomic.make []
    ; changes_overflow = Atomic.make false
    ; order_water = Hashtbl.create 32
    }
  ;;

  let[@inline] publish_open_orders_cache t =
    let snapshot = Hashtbl.fold (fun _ o acc -> o :: acc) t.open_orders [] in
    Atomic.set t.open_orders_cache snapshot;
    Atomic.incr t.open_orders_generation;
    Atomic.incr orders_generation;
    notify_orders_changed ();
    Concurrency.Oracle_wakeup.notify_orders ()
  ;;

  (** Record an order whose state changed, for delta consumption by the strategy. [Some o]
      for an add/replace, [None] for a removal. Writers prepend under [t.mutex]; the
      reader swaps the list out lock-free, so the get/set here never needs a lock. *)
  let[@inline] note_change t id order =
    Atomic.set t.changes ((id, order) :: Atomic.get t.changes)
  ;;

  (** [drain_changes t] swaps out the [(id, order option)] changes since the last drain
      (and the overflow flag) lock-free, so the per-cycle drain never blocks on the store
      mutex. *)
  let drain_changes t =
    let changes = Atomic.exchange t.changes [] in
    let overflow = Atomic.exchange t.changes_overflow false in
    changes, overflow
  ;;

  let push_event t (e : execution_event_internal) =
    let is_fill =
      match e.order_status with
      | Filled | PartiallyFilled -> true
      | _ -> false
    in
    let is_terminal =
      match e.order_status with
      | Filled | Canceled | Expired | Rejected -> true
      | _ -> false
    in
    Mutex.lock t.mutex;
    let seen_cum, seen_terminal, _ =
      match Hashtbl.find_opt t.order_water e.order_id with
      | Some v -> v
      | None -> 0.0, false, 0.0
    in
    let duplicate = seen_terminal || (is_fill && e.filled_qty <= seen_cum) in
    if not duplicate
    then (
      Hashtbl.replace
        t.order_water
        e.order_id
        (Float.max seen_cum e.filled_qty, is_terminal, Unix.gettimeofday ());
      if Hashtbl.length t.order_water > 512
      then (
        let horizon = Unix.gettimeofday () -. order_water_retention_s in
        Hashtbl.filter_map_inplace
          (fun _ (cum, terminal, at) ->
            if at > horizon then Some (cum, terminal, at) else None)
          t.order_water));
    if duplicate
    then Mutex.unlock t.mutex
    else (
      let idx = Atomic.get t.write_pos mod t.capacity in
      t.buffer.(idx) <- e;
      Atomic.set t.write_pos (Atomic.get t.write_pos + 1);
      Atomic.set t.initial_data_received true;
      (* Open-order store update, under the mutex. *)
      (match e.order_status with
       | New | Pending | PartiallyFilled | Unknown _ ->
         let existing_order = Hashtbl.find_opt t.open_orders e.order_id in
         let qty =
           match existing_order with
           | Some o -> o.qty
           | None -> e.filled_qty +. e.remaining_qty
         in
         let user_ref =
           match e.cl_ord_id with
           | Some cid ->
             (try Some (int_of_string cid) with
              | _ -> None)
           | None -> None
         in
         let oo =
           { order_id = e.order_id
           ; symbol = t.symbol
           ; side = e.side
           ; qty
           ; cum_qty = e.filled_qty
           ; remaining_qty = e.remaining_qty
           ; limit_price = e.limit_price
           ; status = e.order_status
           ; user_ref
           ; cl_ord_id = e.cl_ord_id
           }
         in
         Hashtbl.replace t.open_orders e.order_id oo;
         note_change t e.order_id (Some oo)
       | Filled | Canceled | Expired | Rejected ->
         Hashtbl.remove t.open_orders e.order_id;
         note_change t e.order_id None);
      publish_open_orders_cache t;
      Mutex.unlock t.mutex;
      (* Per-symbol wakeup; only this symbol's domain consumes its exec events. *)
      Concurrency.Exchange_wakeup.signal ~symbol:t.symbol;
      Concurrency.Oracle_wakeup.notify_exec ())
  ;;

  let set_open_orders_snapshot t orders =
    Mutex.lock t.mutex;
    Hashtbl.clear t.open_orders;
    Atomic.set t.changes_overflow true;
    List.iter
      (fun (o : Alpaca_types.order_record) ->
        let user_ref =
          match o.client_order_id with
          | Some cid ->
            (try Some (int_of_string cid) with
             | _ -> None)
          | None -> None
        in
        let oo =
          { order_id = o.id
          ; symbol = t.symbol
          ; side =
              (match o.side with
               | Alpaca_types.Buy -> Buy
               | Sell -> Sell)
          ; qty = o.qty
          ; cum_qty = o.filled_qty
          ; remaining_qty = max 0.0 (o.qty -. o.filled_qty)
          ; limit_price = o.limit_price
          ; status = status_of_alpaca_status o.status
          ; user_ref
          ; cl_ord_id = o.client_order_id
          }
        in
        Hashtbl.replace t.open_orders o.id oo;
        note_change t o.id (Some oo))
      orders;
    publish_open_orders_cache t;
    Atomic.set t.open_orders_snapshot true;
    Mutex.unlock t.mutex;
    Atomic.set t.initial_data_received true;
    (* Snapshot readiness is per-store; only this symbol's domain gates on it. *)
    Concurrency.Exchange_wakeup.signal ~symbol:t.symbol
  ;;

  let mark_ready t =
    Atomic.set t.initial_data_received true;
    Concurrency.Exchange_wakeup.signal ~symbol:t.symbol
  ;;
end

let stores = Ds.Cow_table.create ~shard_count:32 ()
let stores_mutex = Mutex.create ()

(** Per-symbol generation for [symbol], or [-1] when the store does not exist yet so the
    consumer's rescan gate forces a scan until the first snapshot. *)
let get_orders_generation_for_symbol symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some s when Atomic.get s.SymbolExecStore.open_orders_snapshot ->
    Atomic.get s.SymbolExecStore.open_orders_generation
  | _ -> -1
;;

(** Drain the per-order change delta for [symbol]: [(changes, overflow)] where [changes]
    is [(id, snapshot option)] in chronological order, [snapshot] being
    [(limit_price, remaining_qty, side, order_userref)] for an add/replace and [None] for
    a removal. [overflow] (or a missing store) means the caller must do a full rescan. *)
let drain_open_order_changes ~symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store ->
    let changes, overflow = SymbolExecStore.drain_changes store in
    ( List.rev_map
        (fun (id, (o : open_order_internal option)) ->
          let snap =
            match o with
            | Some o ->
              Some
                ( o.limit_price
                , o.remaining_qty
                , (match o.side with
                   | Buy -> "buy"
                   | Sell -> "sell")
                , o.user_ref )
            | None -> None
          in
          id, snap)
        changes
    , overflow )
  | None -> [], true
;;

let get_or_create_store symbol =
  Mutex.lock stores_mutex;
  let store =
    match Ds.Cow_table.find_opt stores symbol with
    | Some s -> s
    | None ->
      let s = SymbolExecStore.create symbol 1024 in
      Ds.Cow_table.set stores symbol s;
      s
  in
  Mutex.unlock stores_mutex;
  store
;;

(* Trade events arrive from two places: order status changes from the trading WebSocket
   ([start_trade_updates_ws], below) and fills from the Events API (SSE). The trading WS
   is the only push source for cancellations, so without it an order canceled outside this
   process was invisible until the REST resync. *)

(* Trade events arrive via the Events API (SSE), not the deprecated v1 [wss://.../stream]
   trade_updates WebSocket (HTTP 500).

   [sse_active]: HTTP response stream open. [last_activity]: wall-clock of the most recent
   SSE line (data frame or comment heartbeat); backs the supervisor ping probe since SSE
   has no protocol ping. [last_event_id]: last event ULID; reconnect resumes with
   [since_id] with no gap. *)
let sse_active = Atomic.make false
let last_activity = ref 0.0
let last_event_id : string option Atomic.t = Atomic.make None

(** Bumped per connect. A superseded stream stops consuming and must not clear
    [sse_active] or report failure against its replacement. *)
let stream_generation = Atomic.make 0

exception Stream_superseded

(** Startup backfill window (15 min): the first connect requests events since now - 15min
    so a short restart loses no fills; later reconnects resume from [last_event_id].
    Replayed fills are safe (per-order high-water guard). *)
let trade_events_backfill_s = 900.0

(** Idle time after which the connectivity probe reports a stalled stream (60s). SSE
    servers emit comment heartbeats well inside this, so a quiet-but-healthy stream is not
    torn down by the probe timeout. *)
let sse_idle_failure_s = 60.0

let get_open_order symbol order_id =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store ->
    let orders = Atomic.get store.open_orders_cache in
    List.find_opt (fun (o : open_order_internal) -> o.order_id = order_id) orders
  | None -> None
;;

let remove_open_order symbol order_id =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store ->
    Mutex.lock store.mutex;
    let existed = Hashtbl.mem store.open_orders order_id in
    if existed
    then (
      Hashtbl.remove store.open_orders order_id;
      SymbolExecStore.note_change store order_id None;
      SymbolExecStore.publish_open_orders_cache store);
    Mutex.unlock store.mutex
  | None -> ()
;;

(** Install an order the venue has accepted. The placement response carries the order id,
    so the book is authoritative at submit time; the stream event only refreshes it. *)
let upsert_open_order symbol (o : open_order_internal) =
  let store = get_or_create_store symbol in
  Mutex.lock store.mutex;
  Hashtbl.replace store.open_orders o.order_id o;
  SymbolExecStore.note_change store o.order_id (Some o);
  SymbolExecStore.publish_open_orders_cache store;
  Mutex.unlock store.mutex;
  Concurrency.Exchange_wakeup.signal ~symbol
;;

(** Swap [old_id] for [o] in one publication, so a cancel+replace never leaves the book
    empty between the cancel half and the replacement. *)
let replace_open_order symbol ~old_id (o : open_order_internal) =
  let store = get_or_create_store symbol in
  Mutex.lock store.mutex;
  if old_id <> o.order_id && Hashtbl.mem store.open_orders old_id
  then (
    Hashtbl.remove store.open_orders old_id;
    SymbolExecStore.note_change store old_id None);
  Hashtbl.replace store.open_orders o.order_id o;
  SymbolExecStore.note_change store o.order_id (Some o);
  SymbolExecStore.publish_open_orders_cache store;
  Mutex.unlock store.mutex;
  Concurrency.Exchange_wakeup.signal ~symbol
;;

let get_open_orders symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> Atomic.get store.open_orders_cache
  | None -> []
;;

let get_all_symbols () =
  Mutex.lock stores_mutex;
  let syms = Ds.Cow_table.fold (fun k _ acc -> k :: acc) stores ~init:[] in
  Mutex.unlock stores_mutex;
  syms
;;

let get_current_position symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> Atomic.get store.write_pos
  | None -> 0
;;

let get_current_position_fast symbol =
  let store = get_or_create_store symbol in
  fun () -> Atomic.get store.write_pos
;;

let has_execution_data symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> Atomic.get store.initial_data_received
  | None -> false
;;

let has_execution_data_fast symbol =
  let store = get_or_create_store symbol in
  fun () -> Atomic.get store.initial_data_received
;;

let read_execution_events symbol start_pos =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store ->
    let current_pos = Atomic.get store.write_pos in
    let start_idx = max start_pos (current_pos - store.capacity) in
    let events = ref [] in
    for i = current_pos - 1 downto start_idx do
      let idx = i mod store.capacity in
      events := store.buffer.(idx) :: !events
    done;
    !events
  | None -> []
;;

let iter_execution_events symbol start_pos f =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store ->
    let current_pos = Atomic.get store.write_pos in
    let start_idx = max start_pos (current_pos - store.capacity) in
    for i = start_idx to current_pos - 1 do
      let idx = i mod store.capacity in
      f store.buffer.(idx)
    done;
    current_pos
  | None -> start_pos
;;

let fold_open_orders symbol ~init ~f =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store ->
    let snapshot = Atomic.get store.open_orders_cache in
    List.fold_left (fun acc o -> f acc o) init snapshot
  | None -> init
;;

let bootstrap_open_orders () =
  Alpaca_rest.get_open_orders ()
  >>= function
  | Ok orders ->
    let grouped = Hashtbl.create 8 in
    List.iter
      (fun (o : Alpaca_types.order_record) ->
        ignore (get_or_create_store o.symbol);
        let existing =
          try Hashtbl.find grouped o.symbol with
          | _ -> []
        in
        Hashtbl.replace grouped o.symbol (o :: existing))
      orders;
    Mutex.lock stores_mutex;
    Ds.Cow_table.iter
      (fun sym store ->
        let sym_orders =
          try Hashtbl.find grouped sym with
          | _ -> []
        in
        SymbolExecStore.set_open_orders_snapshot store sym_orders)
      stores;
    Mutex.unlock stores_mutex;
    Logging.debug_f
      ~section
      "Bootstrapped %d open orders across symbols"
      (List.length orders);
    Lwt.return_unit
  | Error err ->
    Logging.error_f ~section "Failed to bootstrap open orders: %s" err;
    Mutex.lock stores_mutex;
    Ds.Cow_table.iter (fun _store_sym store -> SymbolExecStore.mark_ready store) stores;
    Mutex.unlock stores_mutex;
    Lwt.return_unit
;;

(** Period between background open-order reconciles. Status changes arrive on the trading
    WebSocket; this heals a missed reconnect. Every snapshot is a full replace
    ([changes_overflow]), so a short period also defeats the per-order delta path. *)
let open_orders_resync_interval_s = 10.0

let open_orders_resync_running = Atomic.make false

(** Starts the periodic open-order reconcile once. Idempotent: later calls, including SSE
    reconnects, are no-ops. *)
let start_open_orders_resync () =
  if Atomic.compare_and_set open_orders_resync_running false true
  then (
    let rec loop () =
      Lwt.catch bootstrap_open_orders (fun exn ->
        Logging.warn_f
          ~section
          "Periodic open-orders resync failed: %s"
          (Printexc.to_string exn);
        Lwt.return_unit)
      >>= fun () ->
      Lwt_unix.sleep open_orders_resync_interval_s
      >>= fun () ->
      (* Spawn the next reconcile independently so this process-lifetime poll does not
         retain a recursive Lwt Forward chain. *)
      Lwt.async loop;
      Lwt.return_unit
    in
    Lwt.async (fun () ->
      Lwt.catch loop (fun exn ->
        Logging.error_f
          ~section
          "Periodic open-orders resync loop died: %s"
          (Printexc.to_string exn);
        Lwt.return_unit)))
;;

(** Started by [initialize] and assigned once the frame handler below exists. *)
let start_ws_hook : (unit -> unit) ref = ref (fun () -> ())

let initialize symbols =
  List.iter
    (fun sym ->
      let store = get_or_create_store sym in
      SymbolExecStore.mark_ready store)
    symbols;
  start_open_orders_resync ();
  !start_ws_hook ()
;;

let apply_trade_update json =
  let open Yojson.Safe.Util in
  let event = json |> member "event" |> to_string_option |> Option.value ~default:"" in
  let order_json = json |> member "order" in
  let ord = Alpaca_rest.parse_order_json order_json in
  let side =
    match ord.side with
    | Alpaca_types.Buy -> Buy
    | Sell -> Sell
  in
  let is_amended = false in
  let price =
    match json |> member "price" with
    | `Float f -> f
    | `Int i -> float_of_int i
    | `String s ->
      (try float_of_string s with
       | _ -> Option.value ord.limit_price ~default:0.0)
    | _ -> Option.value ord.limit_price ~default:0.0
  in
  (* Alpaca stamps the trade update itself; prefer that over our arrival time so the
     capital oracle can tell whether the venue has already applied the event. Absent or
     unparseable => 0.0 (unknown), never a local clock. *)
  let venue_time =
    match json |> member "timestamp" |> to_string_option with
    | Some s -> Option.value (Network_latency.unix_of_rfc3339 s) ~default:0.0
    | None -> 0.0
  in
  let exec_event =
    { order_id = ord.id
    ; symbol = ord.symbol
    ; order_status = status_of_alpaca_status ord.status
    ; limit_price = ord.limit_price
    ; side
    ; remaining_qty = max 0.0 (ord.qty -. ord.filled_qty)
    ; filled_qty = ord.filled_qty
    ; avg_price = price
    ; timestamp = Unix.time ()
    ; is_amended
    ; cl_ord_id = ord.client_order_id
    ; venue_time
    }
  in
  (* Fail-closed on money fields for fill-class events: price<=0, filled_qty<=0,
     unparseable side, or missing order id would corrupt inventory/P&L. Drop loudly; the
     balance reconcile heals a dropped fill, while a wrong-side fill corrupts. Non-fill
     events are unaffected. *)
  let is_fill_class = String.equal event "fill" || String.equal event "partial_fill" in
  let side_ok = String.equal ord.side_str "buy" || String.equal ord.side_str "sell" in
  let money_ok = price > 0.0 && ord.filled_qty > 0.0 in
  let should_drop =
    is_fill_class && ((not side_ok) || (not money_ok) || String.equal ord.id "")
  in
  if should_drop
  then (
    let n = Atomic.fetch_and_add dropped_fill_events 1 in
    Logging.critical_f
      ~section
      "Dropping Alpaca %s event for order %s (side=%s, qty=%.6f, filled=%.6f, \
       price=%.6f) - unusable money fields; cumulative drops=%d. JSON: %s"
      event
      ord.id
      ord.side_str
      ord.qty
      ord.filled_qty
      price
      n
      (Yojson.Safe.to_string json));
  Logging.debug_f
    ~section
    "Trade update [%s]: order %s %s %s %.4f @ %.4f (filled: %.4f, remaining: %.4f)"
    event
    ord.id
    ord.symbol
    (match side with
     | Buy -> "BUY"
     | Sell -> "SELL")
    ord.qty
    price
    ord.filled_qty
    exec_event.remaining_qty;
  if not should_drop
  then (
    let store = get_or_create_store ord.symbol in
    SymbolExecStore.push_event store exec_event;
    (* Publish to the fill event bus (Discord notifications) when live. *)
    if (not !Alpaca_types.Config.is_paper)
       && (event = "fill" || exec_event.order_status = Filled)
    then (
      let fill_value = ord.filled_qty *. price in
      let maker_fee_rate =
        match Dio_exchange.Exchange_intf.Registry.get "alpaca" with
        | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
          (match Ex.get_fees ~symbol:ord.symbol with
           | Some f, _ -> f
           | _ -> 0.0)
        | None -> 0.0
      in
      let fee = fill_value *. maker_fee_rate in
      let side_str = if side = Buy then "buy" else "sell" in
      Concurrency.Fill_event_bus.publish_fill
        { venue = "alpaca"
        ; symbol = ord.symbol
        ; side = side_str
        ; amount = ord.filled_qty
        ; fill_price = price
        ; value = fill_value
        ; fee
        ; timestamp = Unix.time ()
        ; order_id = ord.id
        ; trade_id = ord.id
        ; market = "equity"
        ; intent = (if side_str = "buy" then "buy_equity" else "sell_equity")
        ; strategy = "grid"
        ; realized_pnl = None
        ; note = None
        });
    ());
  if event = "fill" || event = "partial_fill" || event = "canceled" || event = "rejected"
  then Alpaca_balances.request_balance_refresh ()
;;

(** Entry point for one trade event. The Events API delivers [TradeUpdateEventV2] directly
    (no [{stream,data}] wrapper): [event], [order], and (fills) [price]/[qty] at the top
    level, matching [apply_trade_update]. Records the monotonic [event_id] for resumable
    reconnects. [trade_bust]/[trade_correct] reverse a prior execution; the ledger has no
    reversal model, so they are logged and left alone. *)
let handle_trade_update json =
  let open Yojson.Safe.Util in
  (match json |> member "event_id" with
   | `String id -> Atomic.set last_event_id (Some id)
   | _ -> ());
  let event = json |> member "event" |> to_string_option |> Option.value ~default:"" in
  if event = "trade_bust" || event = "trade_correct"
  then (
    Logging.warn_f
      ~section
      "Alpaca %s event not modeled by the execution ledger (previous_execution_id=%s); \
       leaving inventory as-is, balance reconcile will heal. JSON: %s"
      event
      (json
       |> member "previous_execution_id"
       |> to_string_option
       |> Option.value ~default:"")
      (Yojson.Safe.to_string json);
    Alpaca_balances.request_balance_refresh ())
  else apply_trade_update json
;;

(** Alpaca's trading WebSocket: the only push source for order *status* (the Events API
    streams fills). Live-verified: [pending_new], [new] and [canceled] arrive within
    milliseconds. Frames carry the same payload the SSE stream delivers under [data], so
    both feed [apply_trade_update] and the per-order high-water guard absorbs the overlap.
    Dispatched on this Lwt thread, off the trading cores. *)
let start_trade_updates_ws () =
  let uri = Uri.of_string (Alpaca_types.Config.trading_ws_url ()) in
  let host = Uri.host uri |> Option.value ~default:"api.alpaca.markets" in
  let port = Uri.port uri |> Option.value ~default:443 in
  let send_json conn json =
    Ws_lwt.write conn (Websocket.Frame.create ~content:(Yojson.Safe.to_string json) ())
  in
  let handle_json conn content =
    match Yojson.Safe.from_string content with
    | exception _ -> Lwt.return_unit
    | json ->
      let open Yojson.Safe.Util in
      (match member "stream" json |> to_string_option with
       | Some "authorization" ->
         (match member "data" json |> member "status" |> to_string_option with
          | Some "authorized" ->
            Logging.info_f
              ~section
              "Alpaca trading WS authorized; listening for order updates";
            send_json
              conn
              (`Assoc
                [ "action", `String "listen"
                ; "data", `Assoc [ "streams", `List [ `String "trade_updates" ] ]
                ])
          | Some status ->
            Logging.warn_f ~section "Alpaca trading WS authorization failed: %s" status;
            Lwt.return_unit
          | None -> Lwt.return_unit)
       | Some "trade_updates" ->
         (try apply_trade_update (member "data" json) with
          | exn ->
            Logging.warn_f
              ~section
              "Alpaca trading WS event failed: %s"
              (Printexc.to_string exn));
         Lwt.return_unit
       | _ -> Lwt.return_unit)
  in
  let handle conn content =
    let content = String.trim content in
    if String.equal content ""
    then Lwt.return_unit
    else if String.starts_with ~prefix:"{\"stream\":\"trade_updates\"" content
    then
      match Concurrency.Parse_worker.try_submit "alpaca_ws" content with
      | Queued -> Lwt.return_unit
      | Unregistered -> handle_json conn content
      | Full ->
        Concurrency.Parse_worker_lwt.await_submit ~timeout_s:5.0 "alpaca_ws" content
        >>= (function
         | Queued -> Lwt.return_unit
         | Unregistered -> handle_json conn content
         | Stalled ->
           Logging.error_f
             ~section
             "Alpaca trade-update parse queue stalled for 5.0s: reconnecting";
           Lwt.fail (Failure "Alpaca trade-update parse queue stalled"))
    else handle_json conn content
  in
  let connection () =
    let ctx = Ws_lwt.resolve_ctx () in
    Ws_lwt.connect_failover ~ctx ~timeout_s:20.0 ~tls_host:host ~port uri
    >>= fun (conn, dialed_ip) ->
    Logging.info_f ~section "Alpaca trading WS established via %s" dialed_ip;
    send_json
      conn
      (`Assoc
        [ "action", `String "auth"
        ; "key", `String (Alpaca_types.Config.api_key ())
        ; "secret", `String (Alpaca_types.Config.api_secret ())
        ])
    >>= fun () ->
    (* Chained reads retain one Lwt node per frame. [read_done] carries a read failure to
       the reconnect loop below. *)
    let read_done, read_done_u = Lwt.wait () in
    let fail_read exn =
      if Lwt.is_sleeping read_done then Lwt.wakeup_later_exn read_done_u exn;
      Lwt.return_unit
    in
    let rec read_loop () =
      Lwt.async (fun () -> Lwt.catch read_frame fail_read);
      Lwt.return_unit
    and read_frame () =
      Ws_lwt.read conn
      >>= fun frame ->
      match frame.Websocket.Frame.opcode with
      | Websocket.Frame.Opcode.Ping ->
        Ws_lwt.write
          conn
          (Websocket.Frame.create
             ~opcode:Websocket.Frame.Opcode.Pong
             ~content:frame.Websocket.Frame.content
             ())
        >>= fun () -> read_loop ()
      | Websocket.Frame.Opcode.Close ->
        Lwt.fail (Failure "Alpaca trading WS closed by server")
      | _ -> handle conn frame.Websocket.Frame.content >>= fun () -> read_loop ()
    in
    read_loop () >>= fun () -> read_done
  in
  Lwt.async (fun () ->
    let rec loop () =
      Lwt.catch connection (fun exn ->
        Logging.warn_f
          ~section
          "Alpaca trading WS disconnected: %s"
          (Printexc.to_string exn);
        Lwt.return_unit)
      >>= fun () ->
      Lwt_unix.sleep 5.0
      >>= fun () ->
      (* Chained attempts retain one Lwt node per reconnect. *)
      Lwt.async loop;
      Lwt.return_unit
    in
    loop ())
;;

let () = start_ws_hook := start_trade_updates_ws

(* Parse-domain entry for one SSE event. [handle_trade_update] is Lwt-free now that the
   balance refresh is a flag the poll loop observes. *)
let () =
  Concurrency.Parse_worker.register "alpaca_trade" (fun raw ->
    match Yojson.Safe.from_string raw with
    | json -> handle_trade_update json
    | exception exn ->
      Logging.error_f
        ~section
        "Failed to parse Alpaca trade event: %s (payload: %s)"
        (Printexc.to_string exn)
        raw)
;;

(* Trade-update frame from the streaming WS, still carrying its [{stream,data}] wrapper. *)
let () =
  Concurrency.Parse_worker.register "alpaca_ws" (fun raw ->
    match Yojson.Safe.from_string raw with
    | json ->
      (try apply_trade_update (Yojson.Safe.Util.member "data" json) with
       | exn ->
         Logging.warn_f
           ~section
           "Alpaca WS trade update failed: %s"
           (Printexc.to_string exn))
    | exception exn ->
      Logging.error_f
        ~section
        "Failed to parse Alpaca WS frame: %s (payload: %s)"
        (Printexc.to_string exn)
        raw)
;;

(* -- Events API (Server-Sent Events) transport ------------------------ *)

(** RFC3339 UTC timestamp for the [since] query param. *)
let iso8601_utc (t : float) : string =
  let tm = Unix.gmtime t in
  Printf.sprintf
    "%04d-%02d-%02dT%02d:%02d:%02dZ"
    (tm.Unix.tm_year + 1900)
    (tm.Unix.tm_mon + 1)
    tm.Unix.tm_mday
    tm.Unix.tm_hour
    tm.Unix.tm_min
    tm.Unix.tm_sec
;;

(** Stream URI: resume exactly from [last_event_id] when known, else request a bounded
    startup backfill. *)
let events_uri () =
  let base = Uri.of_string (Alpaca_types.Config.trading_events_url ()) in
  match Atomic.get last_event_id with
  | Some id -> Uri.with_query' base [ "since_id", id ]
  | None ->
    Uri.with_query'
      base
      [ "since", iso8601_utc (Unix.gettimeofday () -. trade_events_backfill_s) ]
;;

let event_stream_headers () =
  Cohttp.Header.of_list
    [ "APCA-API-KEY-ID", Alpaca_types.Config.api_key ()
    ; "APCA-API-SECRET-KEY", Alpaca_types.Config.api_secret ()
    ; "Accept", "text/event-stream"
    ; "Cache-Control", "no-cache"
    ; "Accept-Encoding", "identity"
    ]
;;

let starts_with ~prefix s =
  String.length s >= String.length prefix
  && String.equal (String.sub s 0 (String.length prefix)) prefix
;;

let strip_trailing_cr s =
  let n = String.length s in
  if n > 0 && Char.equal s.[n - 1] '\r' then String.sub s 0 (n - 1) else s
;;

(** Consumes the SSE body until EOF. A blank line dispatches the accumulated [data:]
    payload; every line (including [:] comment heartbeats) refreshes [last_activity] and
    the supervisor heartbeat. *)
let consume_event_stream ~on_heartbeat ~generation body =
  let stream = Cohttp_lwt.Body.to_stream body in
  let line_buf = Buffer.create 1024 in
  let data_buf = Buffer.create 512 in
  let parse_inline raw =
    match Yojson.Safe.from_string raw with
    | json -> handle_trade_update json
    | exception exn ->
      Logging.error_f
        ~section
        "Failed to parse Alpaca trade event: %s (payload: %s)"
        (Printexc.to_string exn)
        raw
  in
  let dispatch_async raw =
    match Concurrency.Parse_worker.try_submit "alpaca_trade" raw with
    | Queued -> Lwt.return_unit
    | Unregistered ->
      parse_inline raw;
      Lwt.return_unit
    | Full ->
      Concurrency.Parse_worker_lwt.await_submit ~timeout_s:5.0 "alpaca_trade" raw
      >>= (function
       | Queued -> Lwt.return_unit
       | Unregistered ->
         parse_inline raw;
         Lwt.return_unit
       | Stalled ->
         Logging.error_f
           ~section
           "Alpaca trade-event parse queue stalled for 5.0s: reconnecting";
         Lwt.fail (Failure "Alpaca trade-event parse queue stalled"))
  in
  let handle_line line =
    last_activity := Unix.gettimeofday ();
    on_heartbeat ();
    if String.equal line ""
    then (
      let raw = String.trim (Buffer.contents data_buf) in
      Buffer.clear data_buf;
      if String.equal raw ""
      then `Sync
      else
        match Concurrency.Parse_worker.try_submit "alpaca_trade" raw with
        | Queued -> `Sync
        | Unregistered ->
          parse_inline raw;
          `Sync
        | Full -> `Await (dispatch_async raw))
    else (
      (if Char.equal line.[0] ':'
       then () (* comment / heartbeat *)
       else if starts_with ~prefix:"data:" line
       then (
         let payload = String.sub line 5 (String.length line - 5) in
         let payload =
           if String.length payload > 0 && Char.equal payload.[0] ' '
           then String.sub payload 1 (String.length payload - 1)
           else payload
         in
         if Buffer.length data_buf > 0 then Buffer.add_char data_buf '\n';
         Buffer.add_string data_buf payload)
       else () (* event:/id:/retry: read from the JSON body *));
      `Sync)
  in
  let rec scan chunk i start =
    let len = String.length chunk in
    if i >= len
    then (
      if start < len then Buffer.add_substring line_buf chunk start (len - start);
      Lwt.return_unit)
    else if Char.equal chunk.[i] '\n'
    then (
      Buffer.add_substring line_buf chunk start (i - start);
      let line = strip_trailing_cr (Buffer.contents line_buf) in
      Buffer.clear line_buf;
      match handle_line line with
      | `Sync -> scan chunk (i + 1) (i + 1)
      | `Await p -> p >>= fun () -> scan chunk (i + 1) (i + 1))
    else scan chunk (i + 1) start
  in
  Concurrency.Lwt_util.consume_stream_s
    (fun chunk ->
      if Atomic.get stream_generation <> generation
      then Lwt.fail Stream_superseded
      else scan chunk 0 0)
    stream
  >>= fun () ->
  let raw = String.trim (Buffer.contents data_buf) in
  Buffer.clear data_buf;
  if String.equal raw "" then Lwt.return_unit else dispatch_async raw
;;

(** Opens the Events API SSE stream and consumes it until EOF. Supervised-feed contract:
    [on_connected] once the response is 2xx, [on_failure] on end/error; reconnection is
    owned by the supervisor, which resumes from [last_event_id]. *)
let connect_and_monitor ~on_failure ~on_connected ~on_heartbeat =
  let my_gen = Atomic.fetch_and_add stream_generation 1 + 1 in
  Lwt.catch
    (fun () ->
      let uri = events_uri () in
      Logging.debug_f
        ~section
        "Connecting to Alpaca trade events stream at %s"
        (Uri.to_string uri);
      (* Bound only the TLS + response-header phase; the body is a long-lived stream and
         must not be cancelled by a timeout. *)
      Lwt_unix.with_timeout 20.0 (fun () ->
        Cohttp_lwt_unix.Client.get ~headers:(event_stream_headers ()) uri)
      >>= fun (resp, body) ->
      let status = Cohttp.Response.status resp in
      if not (Cohttp.Code.is_success (Cohttp.Code.code_of_status status))
      then
        Lwt.fail
          (Failure
             (Printf.sprintf
                "Alpaca trade events stream HTTP %s"
                (Cohttp.Code.string_of_status status)))
      else if Atomic.get stream_generation <> my_gen
      then Lwt.return_unit
      else (
        Atomic.set sse_active true;
        last_activity := Unix.gettimeofday ();
        on_connected ();
        Logging.info_f
          ~section
          "Connected to Alpaca trade events stream at %s"
          (Uri.to_string uri);
        bootstrap_open_orders ()
        >>= fun () ->
        consume_event_stream ~on_heartbeat ~generation:my_gen body
        >>= fun () ->
        if Atomic.get stream_generation <> my_gen
        then Lwt.return_unit
        else (
          Atomic.set sse_active false;
          Logging.warn_f ~section "Alpaca trade events stream ended; reconnecting";
          on_failure "trade events stream ended";
          Lwt.return_unit)))
    (fun exn ->
      if Atomic.get stream_generation <> my_gen
      then Lwt.return_unit
      else (
        Atomic.set sse_active false;
        let err = Printexc.to_string exn in
        Logging.debug_f ~section "Alpaca trade events stream disconnected: %s" err;
        on_failure err;
        Lwt.return_unit))
;;

(** Connectivity probe for the supervised monitor loop. SSE has no protocol ping, so there
    is no RTT to measure here: liveness means the stream is open and produced a line (data
    or comment heartbeat) within [sse_idle_failure_s]. Returns [false] when disconnected.
    The idle interval is deliberately NOT recorded as a ws_ping sample: it is a staleness
    signal, not a round trip, and would pin the venue's latency histogram at the idle
    ceiling. *)
let send_ping ~req_id ~timeout_ms : bool Lwt.t =
  ignore req_id;
  ignore timeout_ms;
  if not (Atomic.get sse_active)
  then Lwt.return false
  else (
    let idle = Unix.gettimeofday () -. !last_activity in
    if idle <= sse_idle_failure_s
    then Lwt.return true
    else (
      Logging.warn_f
        ~section
        "Alpaca trade events stream idle for %.0fs (no data/heartbeat)"
        idle;
      Lwt.return false))
;;
