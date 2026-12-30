(** Kraken authenticated executions WebSocket feed. Tracks open orders and execution
    events per symbol via lock-free ring buffers for concurrent state synchronization. *)

open Lwt.Infix
open Concurrency

let section = "kraken_executions"
let ring_buffer_size = Kraken_common_types.default_ring_buffer_size_executions

(* Cumulative count of execution frames dropped (parse failure or unknown/ evicted order
   id). A dropped fill is a silent inventory desync; the count surfaces it in the warn
   lines. *)
let dropped_execution_frames = Atomic.make 0

(* Non-terminal frames dropped because the order was already cancelled locally. *)
let resurrected_frames = Atomic.make 0
let cleanup_handlers_started = Atomic.make false

open Kraken_common_types

(** Forces Conduit context evaluation with error handling. *)
let get_conduit_ctx = get_conduit_ctx

(** Execution event types from the Kraken WebSocket API. *)
type exec_type =
  | PendingNew
  | New
  | Trade
  | PartiallyFilled
  | Filled
  | Canceled
  | Expired
  | Amended
  | Restated
  | Rejected
  | Unknown of string

let string_of_exec_type = function
  | PendingNew -> "pending_new"
  | New -> "new"
  | Trade -> "trade"
  | PartiallyFilled -> "partially_filled"
  | Filled -> "filled"
  | Canceled -> "canceled"
  | Expired -> "expired"
  | Amended -> "amended"
  | Restated -> "restated"
  | Rejected -> "rejected"
  | Unknown s -> s
;;

let exec_type_of_string = function
  | "pending_new" -> PendingNew
  | "new" -> New
  | "trade" -> Trade
  | "partially_filled" -> PartiallyFilled
  | "filled" -> Filled
  | "canceled" -> Canceled
  | "expired" -> Expired
  | "amended" -> Amended
  | "restated" -> Restated
  | "rejected" -> Rejected
  | s -> Unknown s
;;

(** Order side. *)
type side =
  | Buy
  | Sell

let string_of_side = function
  | Buy -> "buy"
  | Sell -> "sell"
;;

(* Defaults to Buy for unrecognized side strings. Unknown values are logged as warnings. *)
let side_of_string s =
  match String.lowercase_ascii s with
  | "buy" -> Buy
  | "sell" -> Sell
  | other ->
    Logging.warn_f ~section "Unknown order side %S, defaulting to Buy" other;
    Buy
;;

(** Order status. *)
type order_status =
  | PendingNewStatus
  | NewStatus
  | PartiallyFilledStatus
  | FilledStatus
  | CanceledStatus
  | ExpiredStatus
  | RejectedStatus
  | UnknownStatus of string

let string_of_order_status = function
  | PendingNewStatus -> "pending_new"
  | NewStatus -> "new"
  | PartiallyFilledStatus -> "partially_filled"
  | FilledStatus -> "filled"
  | CanceledStatus -> "canceled"
  | ExpiredStatus -> "expired"
  | RejectedStatus -> "rejected"
  | UnknownStatus s -> s
;;

let order_status_of_string = function
  | "pending_new" -> PendingNewStatus
  | "new" -> NewStatus
  | "partially_filled" -> PartiallyFilledStatus
  | "filled" -> FilledStatus
  | "canceled" -> CanceledStatus
  | "expired" -> ExpiredStatus
  | "rejected" -> RejectedStatus
  | s -> UnknownStatus s
;;

(** Execution event representing an order state transition or fill. *)
type execution_event =
  { order_id : string
  ; symbol : string
  ; exec_type : exec_type
  ; order_status : order_status
  ; side : side
  ; order_qty : float
  ; cum_qty : float
  ; cum_cost : float
  ; avg_price : float
  ; limit_price : float option
  ; last_qty : float option
  ; last_price : float option
  ; fee : float option
  ; is_maker : bool option
  ; trade_id : int64 option
  ; order_userref : int option
  ; cl_ord_id : string option
  ; timestamp : float
  ; venue_time : float
  (** The venue's own time for this event, or 0.0 when the payload carried none and
      [timestamp] fell back to wall-clock. The capital oracle needs the venue time to
      judge whether the venue's balance figure has incorporated this event; a wall-clock
      fallback must never be passed off as one. *)
  }

(** Event bus for publishing individual order updates. *)
module OrderUpdateEventBus = Event_bus.Make (struct
    type t = execution_event
  end)

(** Singleton order update event bus. *)
let order_update_event_bus = OrderUpdateEventBus.create "order_update"

(* One-shot flag: emit the parse-domain skip warning once. *)
let order_update_bus_warned = Atomic.make false

(** Open order record. *)
type open_order =
  { order_id : string
  ; symbol : string
  ; side : side
  ; order_qty : float
  ; cum_qty : float
  ; remaining_qty : float
  ; limit_price : float option
  ; avg_price : float
  ; cum_cost : float
  ; order_status : order_status
  ; order_userref : int option
      (* Optional numeric identifier used for strategy-level filtering. *)
  ; cl_ord_id : string option (* Client order ID used for supplementary tracking. *)
  ; last_updated : float
  }

(** Lock-free ring buffer for execution events. *)
module RingBuffer = Concurrency.Ring_buffer.RingBuffer

(** Writes an execution event to the ring buffer. *)
let write_execution_event buffer event = RingBuffer.write buffer event

(** Per-symbol execution store holding events, open orders, and readiness state. *)
type symbol_store =
  { symbol : string
  ; events_buffer : execution_event RingBuffer.t
  ; open_orders : (string, open_order) Hashtbl.t
  ; open_orders_cache : open_order list Atomic.t
  (** Lock-free atomic snapshot cache of active open orders for the domain hotpath. *)
  ; ready : bool Atomic.t
  ; last_event_time : float Atomic.t
  ; orders_mutex : Mutex.t
  ; changes : (string * open_order option) list Atomic.t
  (** Orders mutated since the last drain, newest first. [Some o] is the current record
      for an add/replace, [None] a removal. Lets the strategy apply a per-order delta
      (O(changes)) instead of an O(open-orders) rescan. Writers prepend under
      [orders_mutex]; the reader swaps it out lock-free with {!drain_changes}. *)
  ; changes_overflow : bool Atomic.t
  (** Set when the change log cannot represent the delta (a full clear), forcing the
      consumer to do a full rescan. *)
  ; mutable last_sell_hold_qty : float
  ; mutable last_buy_hold_quote : float
  (** Previous per-symbol hold contributions, protected by [orders_mutex]. *)
  }

(** Global symbol-to-store mapping. *)
let symbol_stores = Ds.Cow_table.create ~shard_count:32 ()

(** Per-asset wall-clock time of the last open-order hold change. Sell holds lock base;
    buy holds lock quote. *)
let asset_hold_at : (string, float Atomic.t) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:16 ()
;;

let asset_hold_mutex = Mutex.create ()

let get_or_create_asset_hold_cell asset =
  match Ds.Cow_table.find_opt asset_hold_at asset with
  | Some a -> a
  | None ->
    Mutex.lock asset_hold_mutex;
    let a =
      match Ds.Cow_table.find_opt asset_hold_at asset with
      | Some a -> a
      | None ->
        let a = Atomic.make 0.0 in
        Ds.Cow_table.set asset_hold_at asset a;
        a
    in
    Mutex.unlock asset_hold_mutex;
    a
;;

let touch_asset_hold_at asset now =
  if asset <> ""
  then (
    let cell = get_or_create_asset_hold_cell asset in
    let rec raise_to old =
      if now > old && not (Atomic.compare_and_set cell old now)
      then raise_to (Atomic.get cell)
    in
    raise_to (Atomic.get cell))
;;

let get_asset_hold_snapshot_at asset =
  Atomic.get (get_or_create_asset_hold_cell asset)
;;

let get_asset_hold_snapshot_at_fast asset =
  let cell = get_or_create_asset_hold_cell asset in
  fun () -> Atomic.get cell
;;

let split_symbol_assets symbol =
  match String.index_opt symbol '/' with
  | Some i ->
    String.sub symbol 0 i, String.sub symbol (i + 1) (String.length symbol - i - 1)
  | None -> symbol, ""
;;

(** Monotonic counter bumped on every open-orders snapshot publish. The balances feed
    scans every symbol store on each balance read (twice per executable cycle); keying a
    cache on this generation makes those reads allocation-free until an order changes.
    Every mutation path republishes the cache, so this is the single choke point. *)
let orders_generation : int Atomic.t = Atomic.make 0

let[@inline] get_orders_generation () = Atomic.get orders_generation

(* Global order id -> (symbol, side) mapping, bounded and FIFO-evicted. Backing store for
   [Concurrency.Fifo_index]; see that module for why this is FIFO rather than LRU, and why
   queue membership has to be tracked explicitly when callers also retire ids out of band.
   Requires [global_orders_mutex]. *)
let order_to_symbol =
  Concurrency.Fifo_index.create
    ~label:(section ^ "/order_to_symbol")
    ~cap:Concurrency.Cache_limits.order_index_startup_cap
    ()
;;

let () =
  Concurrency.Fifo_index.publish_metrics order_to_symbol ~name:"kraken.order_to_symbol"
;;

let order_to_symbol_startup_done = Atomic.make false

(** Mutex protecting the global order-to-symbol index. *)
let global_orders_mutex = Mutex.create ()

(** Inserts an order ID to symbol mapping, evicting oldest-first past the cap. Caller must
    hold [global_orders_mutex]. *)
let add_to_order_to_symbol order_id symbol side =
  Concurrency.Fifo_index.set order_to_symbol ~key:order_id ~value:(symbol, side)
;;

(** Retires an order ID. Caller must hold [global_orders_mutex]. *)
let retire_from_order_to_symbol order_id =
  Concurrency.Fifo_index.remove order_to_symbol order_id
;;

(** Order IDs whose cancel we already applied locally, bounded and FIFO-evicted.

    A cancel acked over REST can reach us before the venue's own [new]/[amended] frame for
    the same order. Without this the late insert resurrects an order that no longer
    exists, and its hold is then subtracted from the tradeable figure forever - a
    permanent phantom reservation that starves every strategy on the venue. A non-terminal
    frame for a marked id is therefore dropped instead of inserted. *)
let cancelled_ids =
  Concurrency.Fifo_index.create ~label:(section ^ "/cancelled_ids") ~cap:2048 ()
;;

(** Records that [order_id] was cancelled locally. Thread-safe. *)
let mark_cancelled order_id =
  Mutex.lock global_orders_mutex;
  Concurrency.Fifo_index.set cancelled_ids ~key:order_id ~value:();
  Mutex.unlock global_orders_mutex
;;

(** True when [order_id] was cancelled locally. A mark outlives the venue's terminal frame
    on purpose: an out-of-order [new]/[amended] can still arrive after it, and inserting
    it would resurrect a dead order. Retired by FIFO eviction or a fresh placement. *)
let is_cancelled order_id =
  Mutex.lock global_orders_mutex;
  let found = Concurrency.Fifo_index.find_opt cancelled_ids order_id <> None in
  Mutex.unlock global_orders_mutex;
  found
;;

(** Registers an order the moment its placement is acked, before any execution frame can
    arrive. Cancels and amends resolve their symbol through this index; a cancel issued
    inside that window was previously unattributable and silently dropped. *)
let register_placement ~order_id ~symbol ~side =
  Mutex.lock global_orders_mutex;
  add_to_order_to_symbol order_id symbol side;
  Concurrency.Fifo_index.remove cancelled_ids order_id;
  Mutex.unlock global_orders_mutex
;;

(** Tunes the cap after the startup snapshot: max(32, observed * 1.5 + 1). Executes once.
    The bound already exists before this runs; this only adjusts it. *)
let lock_order_to_symbol_cap () =
  if not (Atomic.exchange order_to_symbol_startup_done true)
  then (
    (* Caller (handle_snapshot) already holds global_orders_mutex. *)
    let observed = Concurrency.Fifo_index.length order_to_symbol in
    Concurrency.Fifo_index.lock_cap
      order_to_symbol
      ~observed
      ~floor:Concurrency.Cache_limits.order_index_min_cap)
;;

(** Mutex for symbol_stores table initialization. *)
let initialization_mutex = Mutex.create ()
(* Frame dispatch runs on the Parse_worker domain; the dispatch path must not touch Lwt
   primitives. Readiness is published via store.ready Atomics from the parse domain and
   consumed by polling. *)

(** Retrieves or lazily creates a per-symbol store. Wait-free on the hot path after
    initial creation. *)
let get_symbol_store symbol =
  match Ds.Cow_table.find_opt symbol_stores symbol with
  | Some store -> store
  | None ->
    Mutex.lock initialization_mutex;
    let store =
      match Ds.Cow_table.find_opt symbol_stores symbol with
      | Some s -> s
      | None ->
        let s =
          { symbol
          ; events_buffer = RingBuffer.create ring_buffer_size
          ; open_orders = Hashtbl.create 32
          ; open_orders_cache = Atomic.make []
          ; ready = Atomic.make false
          ; last_event_time = Atomic.make 0.0
          ; orders_mutex = Mutex.create ()
          ; changes = Atomic.make []
          ; changes_overflow = Atomic.make false
          ; last_sell_hold_qty = 0.0
          ; last_buy_hold_quote = 0.0
          }
        in
        Ds.Cow_table.set symbol_stores symbol s;
        Logging.debug_f ~section "Created execution store for %s" symbol;
        s
    in
    Mutex.unlock initialization_mutex;
    store
;;

(** Publishes an immutable snapshot of open_orders to the atomic cache. Must be called by
    writers under store.orders_mutex. *)
let[@inline] publish_open_orders_cache store =
  let sell_hold = ref 0.0 in
  let buy_hold_quote = ref 0.0 in
  let snapshot =
    Hashtbl.fold
      (fun _id (o : open_order) acc ->
        (match o.side with
         | Sell -> sell_hold := !sell_hold +. o.remaining_qty
         | Buy ->
           buy_hold_quote
           := !buy_hold_quote
              +. (o.remaining_qty *. Option.value o.limit_price ~default:0.0));
        o :: acc)
      store.open_orders
      []
  in
  Atomic.set store.open_orders_cache snapshot;
  let base_asset, quote_asset = split_symbol_assets store.symbol in
  if Float.abs (!sell_hold -. store.last_sell_hold_qty) > 1e-12
  then (
    store.last_sell_hold_qty <- !sell_hold;
    touch_asset_hold_at base_asset (Unix.gettimeofday ()));
  if quote_asset <> ""
     && Float.abs (!buy_hold_quote -. store.last_buy_hold_quote) > 1e-12
  then (
    store.last_buy_hold_quote <- !buy_hold_quote;
    touch_asset_hold_at quote_asset (Unix.gettimeofday ()));
  Atomic.incr orders_generation;
  Concurrency.Oracle_wakeup.notify_orders ()
;;

(** Record an order whose state changed, for delta consumption by the strategy. [Some o]
    for an add/replace, [None] for a removal. Writers prepend under [store.orders_mutex];
    the reader swaps the list out lock-free, so the get/set here never needs a lock. *)
let[@inline] note_change store id order =
  Atomic.set store.changes ((id, order) :: Atomic.get store.changes)
;;

(** [drain_changes store] swaps out the [(id, order option)] changes since the last drain
    (and the overflow flag) lock-free, so the per-cycle drain never blocks on the feed's
    order mutex. *)
let drain_changes store =
  let changes = Atomic.exchange store.changes [] in
  let overflow = Atomic.exchange store.changes_overflow false in
  changes, overflow
;;

(** Drain the per-order change delta for [symbol]: [(changes, overflow)] where [changes]
    is [(id, snapshot option)] in chronological order, [snapshot] being
    [(limit_price, remaining_qty, side, order_userref)] for an add/replace and [None] for
    a removal. [overflow] (or a missing store) means the caller must do a full rescan. *)
let drain_open_order_changes ~symbol =
  match Ds.Cow_table.find_opt symbol_stores symbol with
  | Some store ->
    let changes, overflow = drain_changes store in
    ( List.rev_map
        (fun (id, (o : open_order option)) ->
          let snap =
            match o with
            | Some o ->
              Some
                ( o.limit_price
                , o.remaining_qty
                , (match o.side with
                   | Buy -> "buy"
                   | Sell -> "sell")
                , o.order_userref )
            | None -> None
          in
          id, snap)
        changes
    , overflow )
  | None -> [], true
;;

(** Marks the store ready. Atomic flag only; safe from the Parse_worker domain, and the
    startup waiter polls it. *)
let notify_ready store = if not (Atomic.get store.ready) then Atomic.set store.ready true

let has_execution_data symbol =
  try
    let store = get_symbol_store symbol in
    Atomic.get store.ready
  with
  | _ -> false
;;

let has_execution_data_fast symbol =
  let store = get_symbol_store symbol in
  fun () -> Atomic.get store.ready
;;

(** Blocks until all specified symbols have execution data, or [timeout_seconds] elapses.
    Polls per-store ready Atomics; readiness is published from the Parse_worker domain,
    which must not touch Lwt primitives. The poll runs only during startup gating (bounded
    by the timeout). *)
let wait_for_execution_data_lwt symbols timeout_seconds =
  let deadline = Unix.gettimeofday () +. timeout_seconds in
  let rec loop () =
    if List.for_all has_execution_data symbols
    then Lwt.return_true
    else (
      let remaining = deadline -. Unix.gettimeofday () in
      if remaining <= 0.0
      then Lwt.return_false
      else Lwt_unix.sleep 0.025 >>= fun () -> loop ())
  in
  loop ()
;;

let wait_for_execution_data = wait_for_execution_data_lwt

(** Returns the list of open orders for a symbol from the lock-free atomic cache. *)
let[@inline always] get_open_orders symbol =
  let store = get_symbol_store symbol in
  Atomic.get store.open_orders_cache
;;

(** Fold over open orders for a symbol using the lock-free atomic snapshot. Zero mutex
    contention on the hot path. *)
let[@inline always] fold_open_orders symbol ~init ~f =
  let store = get_symbol_store symbol in
  let snapshot = Atomic.get store.open_orders_cache in
  List.fold_left (fun acc order -> f acc order) init snapshot
;;

(** Looks up a single open order by ID within a symbol store lock-free. *)
let[@inline always] get_open_order symbol order_id =
  let store = get_symbol_store symbol in
  let orders = Atomic.get store.open_orders_cache in
  List.find_opt (fun (o : open_order) -> o.order_id = order_id) orders
;;

(** Returns true if the given order ID exists in the symbol's open orders cache. *)
let[@inline always] has_open_order symbol order_id =
  let store = get_symbol_store symbol in
  let orders = Atomic.get store.open_orders_cache in
  List.exists (fun (o : open_order) -> o.order_id = order_id) orders
;;

(** Looks up an open order by ID across all symbols via the global order-to-symbol index.
    O(1) lookup. *)
let find_order_everywhere order_id =
  Mutex.lock global_orders_mutex;
  let symbol_opt = Concurrency.Fifo_index.find_opt order_to_symbol order_id in
  Mutex.unlock global_orders_mutex;
  match symbol_opt with
  | None -> None
  | Some (symbol, _side) -> get_open_order symbol order_id
;;

(** Eagerly updates the cached limit price of an open order after a successful amend
    response, closing the stale-price window before the execution update arrives. No-op if
    the order is not tracked. *)
let update_open_order_price ~symbol ~order_id ~new_price =
  let store = get_symbol_store symbol in
  Mutex.lock store.orders_mutex;
  (match Hashtbl.find_opt store.open_orders order_id with
   | Some order ->
     let old_price = order.limit_price in
     let updated =
       { order with limit_price = Some new_price; last_updated = Unix.gettimeofday () }
     in
     Hashtbl.replace store.open_orders order_id updated;
     note_change store order_id (Some updated);
     publish_open_orders_cache store;
     Logging.debug_f
       ~section
       "EAGER_PRICE_UPDATE %s [%s]: %s -> %.8f (qty=%.8f remaining=%.8f)"
       order_id
       symbol
       (match old_price with
        | Some p -> Printf.sprintf "%.8f" p
        | None -> "None")
       new_price
       order.order_qty
       order.remaining_qty
   | None ->
     Logging.debug_f
       ~section
       "EAGER_PRICE_UPDATE %s [%s] not in cache, skipping (new_price=%.8f)"
       order_id
       symbol
       new_price);
  Mutex.unlock store.orders_mutex
;;

(** Eagerly retires an open order after a successful cancel response, closing the window
    where its hold is still subtracted from the account's tradeable balance before the
    async WS canceled event arrives. The hold is what caps the capital oracle's pool, so a
    late or dropped echo leaves the freed quote invisible: a higher-priority strategy
    keeps seeing the account as starved and re-cascades forever. Mirrors
    [update_open_order_price] for the amend path. No-op if the order is not tracked. *)
let remove_open_order ~symbol ~order_id =
  let store = get_symbol_store symbol in
  Mutex.lock store.orders_mutex;
  let was_present =
    if Hashtbl.mem store.open_orders order_id
    then (
      Hashtbl.remove store.open_orders order_id;
      note_change store order_id None;
      publish_open_orders_cache store;
      true)
    else false
  in
  Mutex.unlock store.orders_mutex;
  (* The caller's symbol can be stale or absent (a cancel acked before the venue's own
     frame); sweep the other stores so the hold is released wherever the order landed. *)
  let swept =
    if was_present
    then 0
    else (
      let n = ref 0 in
      let symbols =
        Mutex.lock global_orders_mutex;
        let acc = ref [] in
        Ds.Cow_table.iter
          (fun s _ -> if not (String.equal s symbol) then acc := s :: !acc)
          symbol_stores;
        let r = !acc in
        Mutex.unlock global_orders_mutex;
        r
      in
      List.iter
        (fun s ->
          let st = get_symbol_store s in
          Mutex.lock st.orders_mutex;
          if Hashtbl.mem st.open_orders order_id
          then (
            Hashtbl.remove st.open_orders order_id;
            note_change st order_id None;
            publish_open_orders_cache st;
            incr n);
          Mutex.unlock st.orders_mutex)
        symbols;
      !n)
  in
  (* Marked so a still-in-flight [new]/[amended] frame cannot insert an order the venue
     already killed. The id stays in [order_to_symbol]: the venue's terminal frame must
     still resolve its symbol, because that frame also carries any partial fill and is
     what clears the mark. *)
  Mutex.lock global_orders_mutex;
  Concurrency.Fifo_index.set cancelled_ids ~key:order_id ~value:();
  Mutex.unlock global_orders_mutex;
  if was_present || swept > 0
  then
    Logging.debug_f
      ~section
      "EAGER_REMOVE %s [%s] (cancel response, swept=%d)"
      order_id
      symbol
      swept
;;

(** Returns all symbols with initialized execution stores. *)
let get_all_symbols () =
  Mutex.lock global_orders_mutex;
  let symbols = ref [] in
  Ds.Cow_table.iter (fun symbol _store -> symbols := symbol :: !symbols) symbol_stores;
  let result = !symbols in
  Mutex.unlock global_orders_mutex;
  result
;;

(** Periodic maintenance that drops superseded entries from the eviction queue. Terminal
    events retire ids from the index but cannot cheaply remove their queue records, so the
    queue accumulates them until this pass. [Fifo_index.trim_queue] keeps exactly the
    entries whose admission is still current, preserving eviction order. *)
let cleanup_stale_orders () =
  Mutex.lock global_orders_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock global_orders_mutex)
    (fun () -> ignore (Concurrency.Fifo_index.trim_queue order_to_symbol))
;;

(** Idempotent Lwt_mvar cleanup signal. Prevents continuation stacking when triggers
    outpace consumption. *)
let cleanup_mvar : unit Lwt_mvar.t = Lwt_mvar.create_empty ()

let request_cleanup () =
  if Lwt_mvar.is_empty cleanup_mvar
  then Lwt.async (fun () -> Lwt_mvar.put cleanup_mvar ())
;;

let periodic_tasks_started = Atomic.make false

let start_periodic_tasks () =
  if not (Atomic.exchange periodic_tasks_started true)
  then (
    let rec run () =
      Lwt.pick
        [ (Lwt_mvar.take cleanup_mvar >|= fun () -> `Signal)
        ; (Lwt_unix.sleep 120.0 >|= fun () -> `Timeout)
        ]
      >>= fun reason ->
      Logging.debug_f
        ~section
        "Running Kraken queue maintenance (%s)"
        (match reason with
         | `Signal -> "requested"
         | `Timeout -> "120s fallback");
      cleanup_stale_orders ();
      Lwt.async run;
      Lwt.return_unit
    in
    Lwt.async run)
;;

let trigger_stale_order_cleanup ~reason:_ () = request_cleanup ()

(** Returns the total count of open orders for a symbol lock-free. *)
let[@inline always] count_open_orders symbol =
  let store = get_symbol_store symbol in
  List.length (Atomic.get store.open_orders_cache)
;;

(** Returns (buy_count, sell_count) of open orders for a symbol lock-free. *)
let[@inline always] count_open_orders_by_side symbol =
  let store = get_symbol_store symbol in
  let orders = Atomic.get store.open_orders_cache in
  let buys = ref 0 in
  let sells = ref 0 in
  List.iter
    (fun (order : open_order) ->
      match order.side with
      | Buy -> incr buys
      | Sell -> incr sells)
    orders;
  !buys, !sells
;;

(** Reads execution events for a symbol since the given ring buffer position. *)
let[@inline always] read_execution_events symbol last_pos =
  let store = get_symbol_store symbol in
  RingBuffer.read_since store.events_buffer last_pos
;;

(** Zero-allocation iteration over execution events since the given position. *)
let[@inline always] iter_execution_events symbol last_pos f =
  let store = get_symbol_store symbol in
  RingBuffer.iter_since store.events_buffer last_pos f
;;

(** Returns the current ring buffer write position for tracking consumption. *)
let[@inline always] get_current_position symbol =
  let store = get_symbol_store symbol in
  RingBuffer.get_position store.events_buffer
;;

let[@inline always] get_current_position_fast symbol =
  let store = get_symbol_store symbol in
  fun () -> RingBuffer.get_position store.events_buffer
;;

(** Reconciles the open orders table from an incoming execution event. Logging is deferred
    until after the mutex is released to avoid holding global_orders_mutex while
    contending on the logging output_mutex. *)
let update_open_orders_unchecked store (event : execution_event) =
  (* Deferred log signal: captures what to log after mutex release. *)
  let log_action = ref `None in
  let is_terminal_status =
    match event.order_status with
    | FilledStatus | CanceledStatus | ExpiredStatus | RejectedStatus -> true
    | PendingNewStatus | NewStatus | PartiallyFilledStatus | UnknownStatus _ -> false
  in
  let raw_remaining_qty = event.order_qty -. event.cum_qty in
  let remaining_qty = if raw_remaining_qty <= 0.0 then 0.0 else raw_remaining_qty in
  let epsilon =
    let abs_order_qty = abs_float event.order_qty in
    if abs_order_qty = 0.0 then 1e-12 else abs_order_qty *. 1e-6
  in
  (* Guard: order_qty = 0.0 (fallback default from a minimal WS event with missing
     quantity fields) and a non-terminal status is not a real fill. Treating it as filled
     would remove valid orders from open_orders, breaking strategy reference-price
     tracking. *)
  let is_effectively_filled =
    if event.order_qty = 0.0 && not is_terminal_status
    then false
    else remaining_qty <= epsilon
  in
  Mutex.lock store.orders_mutex;
  let was_tracked = Hashtbl.mem store.open_orders event.order_id in
  let needs_cleanup = ref false in
  (* Capture previous values for change detection logging. *)
  let prev_price_qty =
    if was_tracked
    then (
      match Hashtbl.find_opt store.open_orders event.order_id with
      | Some prev -> Some (prev.limit_price, prev.order_qty, prev.remaining_qty)
      | None -> None)
    else None
  in
  if is_terminal_status
  then (
    if (* Terminal: remove from open orders if present. *)
       was_tracked
    then (
      Hashtbl.remove store.open_orders event.order_id;
      note_change store event.order_id None))
  else (
    (* Non-terminal: upsert. Kraken's execution snapshot replays all open orders as
       exec_type=new/status=new with minimal data: limit_price is often absent and
       quantity fields may be zero. When a cached entry has valid data, preserve those
       fields instead of overwriting with empty or zero values. *)
    let ( merged_limit_price
        , merged_order_qty
        , merged_remaining_qty
        , merged_avg_price
        , merged_cum_cost )
      =
      match Hashtbl.find_opt store.open_orders event.order_id with
      | Some prev ->
        (* Preserve the cached price when the incoming value is None or zero; snapshot
           events arrive with limit_price = Some 0.0. *)
        let lp =
          match event.limit_price with
          | Some p when p > 1e-12 -> event.limit_price
          | _ -> prev.limit_price
        in
        (* Preserve the cached order_qty if the incoming value is zero *)
        let oq = if event.order_qty > 1e-12 then event.order_qty else prev.order_qty in
        (* Preserve the cached remaining_qty if the incoming value is zero but the
           previous one was not *)
        let rq =
          if remaining_qty > 1e-12
          then remaining_qty
          else if prev.remaining_qty > 1e-12
          then prev.remaining_qty
          else remaining_qty
        in
        (* Preserve avg_price and cum_cost in the same way *)
        let ap = if event.avg_price > 1e-12 then event.avg_price else prev.avg_price in
        let cc = if event.cum_cost > 1e-12 then event.cum_cost else prev.cum_cost in
        lp, oq, rq, ap, cc
      | None ->
        event.limit_price, event.order_qty, remaining_qty, event.avg_price, event.cum_cost
    in
    let order =
      { order_id = event.order_id
      ; symbol = event.symbol
      ; side = event.side
      ; order_qty = merged_order_qty
      ; cum_qty = event.cum_qty
      ; remaining_qty = merged_remaining_qty
      ; limit_price = merged_limit_price
      ; avg_price = merged_avg_price
      ; cum_cost = merged_cum_cost
      ; order_status = event.order_status
      ; order_userref = event.order_userref
      ; cl_ord_id = event.cl_ord_id
      ; last_updated = event.timestamp
      }
    in
    Hashtbl.replace store.open_orders event.order_id order;
    note_change store event.order_id (Some order);
    needs_cleanup := (not was_tracked) && Hashtbl.length store.open_orders > 1000);
  publish_open_orders_cache store;
  Mutex.unlock store.orders_mutex;
  (* Detect and log price/qty overwrites on existing orders. *)
  (match prev_price_qty with
   | Some (prev_lp, prev_oq, prev_rq)
     when (not is_terminal_status) && not is_effectively_filled ->
     (* Compare against the MERGED values that were actually stored, not the raw event
        values which may have been discarded by the merge. *)
     let stored_lp =
       match Hashtbl.find_opt store.open_orders event.order_id with
       | Some o -> o.limit_price
       | None -> event.limit_price
     in
     let stored_oq =
       match Hashtbl.find_opt store.open_orders event.order_id with
       | Some o -> o.order_qty
       | None -> event.order_qty
     in
     let stored_rq =
       match Hashtbl.find_opt store.open_orders event.order_id with
       | Some o -> o.remaining_qty
       | None -> remaining_qty
     in
     let price_changed = prev_lp <> stored_lp in
     let qty_changed = abs_float (prev_oq -. stored_oq) > 1e-12 in
     let rq_changed = abs_float (prev_rq -. stored_rq) > 1e-12 in
     if price_changed || qty_changed || rq_changed
     then
       Logging.debug_f
         ~section
         "CACHE_OVERWRITE %s [%s] exec_type=%s status=%s: price %s->%s | qty %.8f->%.8f \
          | remaining %.8f->%.8f"
         event.order_id
         event.symbol
         (string_of_exec_type event.exec_type)
         (string_of_order_status event.order_status)
         (match prev_lp with
          | Some p -> Printf.sprintf "%.2f" p
          | None -> "None")
         (match stored_lp with
          | Some p -> Printf.sprintf "%.2f" p
          | None -> "None")
         prev_oq
         stored_oq
         prev_rq
         stored_rq
     else
       (* Merge preserved existing data; snapshot replay was harmless *)
       Logging.debug_f
         ~section
         "CACHE_MERGE_NOOP %s [%s] exec_type=%s (snapshot replay, cached data preserved)"
         event.order_id
         event.symbol
         (string_of_exec_type event.exec_type)
   | _ -> ());
  if is_terminal_status || is_effectively_filled
  then
    if was_tracked
    then (
      if is_terminal_status
      then (
        Mutex.lock global_orders_mutex;
        retire_from_order_to_symbol event.order_id;
        Mutex.unlock global_orders_mutex);
      log_action
      := if is_terminal_status then `Removed_terminal else `Removed_zero_qty remaining_qty)
    else
      log_action := if is_terminal_status then `Terminal_untracked else `Filled_untracked
  else (
    Mutex.lock global_orders_mutex;
    add_to_order_to_symbol event.order_id event.symbol event.side;
    Mutex.unlock global_orders_mutex;
    log_action := `Upserted (was_tracked, !needs_cleanup, remaining_qty));
  (* Deferred logging: outside the critical section. *)
  match !log_action with
  | `Removed_terminal ->
    Logging.debug_f
      ~section
      "Removed order: %s [%s] status=%s exec_type=%s"
      event.order_id
      event.symbol
      (string_of_order_status event.order_status)
      (string_of_exec_type event.exec_type)
  | `Removed_zero_qty rq ->
    Logging.debug_f
      ~section
      "Removed order with zero remaining qty: %s [%s] status=%s exec_type=%s \
       remaining=%.12f qty=%.12f"
      event.order_id
      event.symbol
      (string_of_order_status event.order_status)
      (string_of_exec_type event.exec_type)
      rq
      event.order_qty
  | `Terminal_untracked ->
    Logging.debug_f
      ~section
      "Terminal event for untracked order: %s [%s] status=%s"
      event.order_id
      event.symbol
      (string_of_order_status event.order_status)
  | `Filled_untracked ->
    Logging.debug_f
      ~section
      "Ignored effectively filled order for untracked id: %s [%s] status=%s"
      event.order_id
      event.symbol
      (string_of_order_status event.order_status)
  | `Upserted (was_present, needs_cleanup, remaining_qty) ->
    if needs_cleanup
    then trigger_stale_order_cleanup ~reason:"open_orders_exceeds_1000" ();
    if was_present
    then
      Logging.debug_f
        ~section
        "Updated open order: %s [%s] %.8f@%.2f (filled: %.8f/%.8f) status=%s"
        event.order_id
        event.symbol
        remaining_qty
        (Option.value event.limit_price ~default:0.0)
        event.cum_qty
        event.order_qty
        (string_of_order_status event.order_status)
    else
      Logging.debug_f
        ~section
        "Added new open order: %s [%s] %s side %.8f@%.2f status=%s"
        event.order_id
        event.symbol
        (string_of_side event.side)
        event.order_qty
        (Option.value event.limit_price ~default:0.0)
        (string_of_order_status event.order_status);
    if event.exec_type = Trade
    then
      Logging.debug_f
        ~section
        "Trade fill: %s [%s] qty=%.8f price=%.2f (total filled: %.8f/%.8f)"
        event.order_id
        event.symbol
        (Option.value event.last_qty ~default:0.0)
        (Option.value event.last_price ~default:0.0)
        event.cum_qty
        event.order_qty
  | `None -> ()
;;

(** Applies one order update, refusing frames that would resurrect an order already
    cancelled locally. A cancel acked over REST can arrive before the venue's own
    [new]/[amended] frame; inserting that frame leaves a dead order in the cache whose
    hold is then subtracted from the tradeable figure forever, starving every strategy on
    the venue. Fills and terminal frames always pass - they carry inventory and cleanup. *)
let update_open_orders store (event : execution_event) =
  let is_terminal_status =
    match event.order_status with
    | FilledStatus | CanceledStatus | ExpiredStatus | RejectedStatus -> true
    | PendingNewStatus | NewStatus | PartiallyFilledStatus | UnknownStatus _ -> false
  in
  let resurrects_cancelled =
    (not is_terminal_status)
    &&
    match event.exec_type with
    | New | PendingNew | Amended | Restated -> is_cancelled event.order_id
    | Trade | PartiallyFilled | Filled | Canceled | Expired | Rejected | Unknown _ ->
      false
  in
  if resurrects_cancelled
  then (
    let n = Atomic.fetch_and_add resurrected_frames 1 + 1 in
    if n <= 10 || n land (n - 1) = 0
    then
      Logging.debug_f
        ~section
        "Dropping %s for locally-cancelled order %s [%s] (cumulative drops=%d)"
        (string_of_exec_type event.exec_type)
        event.order_id
        event.symbol
        n)
  else update_open_orders_unchecked store event
;;

(** Parses an optional float from JSON. Delegates to Kraken_common_types. *)
let parse_float_opt = Kraken_common_types.parse_float_opt

(** Parses an optional int64 from JSON. Delegates to Kraken_common_types. *)
let parse_int64_opt = Kraken_common_types.parse_int64_opt

(** Parses an optional int from JSON. Delegates to Kraken_common_types. *)
let parse_int_opt = Kraken_common_types.parse_int_opt

(** Parses a UTC RFC3339 string into a float timestamp. *)
let parse_rfc3339_utc_opt s =
  try
    Scanf.sscanf s "%d-%d-%dT%d:%d:%f" (fun y m d h min s ->
      let tm =
        { Unix.tm_sec = int_of_float s
        ; tm_min = min
        ; tm_hour = h
        ; tm_mday = d
        ; tm_mon = m - 1
        ; tm_year = y - 1900
        ; tm_wday = 0
        ; tm_yday = 0
        ; tm_isdst = false
        }
      in
      let time, _ = Unix.mktime tm in
      let utc_time, _ = Unix.mktime (Unix.gmtime time) in
      Some (time -. (utc_time -. time) +. (s -. floor s)))
  with
  | _ -> None
;;

let parse_rfc3339_utc s =
  match parse_rfc3339_utc_opt s with
  | Some t -> t
  | None -> Unix.gettimeofday ()
;;

(** Parses an execution event from JSON. Handles both full and minimal (status-only)
    events by falling back to cached order data for missing fields. *)
let parse_execution_event json =
  try
    let open Yojson.Safe.Util in
    let order_id = member "order_id" json |> to_string in
    let exec_type_str = member "exec_type" json |> to_string in
    let order_status_str = member "order_status" json |> to_string in
    (* Symbol may be absent in minimal status updates (e.g., cancellations). *)
    let symbol_opt = member "symbol" json |> to_string_option in
    (* Resolve symbol and side from the global order-to-symbol index for minimal events. *)
    let symbol_side =
      match symbol_opt with
      | Some s -> Some (s, None)
      | None ->
        Mutex.lock global_orders_mutex;
        let s = Concurrency.Fifo_index.find_opt order_to_symbol order_id in
        Mutex.unlock global_orders_mutex;
        (match s with
         | Some (sym, side) -> Some (sym, Some side)
         | None ->
           (* Terminal frame for an id we cannot attribute: record the cancel anyway so a
              late [new]/[amended] frame cannot insert an order the venue already killed.
              Its hold would otherwise be subtracted from the tradeable figure forever.
              Informational frames still fall through to the drop below. *)
           let terminal =
             match order_status_of_string order_status_str with
             | CanceledStatus | RejectedStatus | ExpiredStatus | FilledStatus -> true
             | _ -> false
           in
           if terminal then mark_cancelled order_id;
           (* Skip events with no symbol attribution (typical of pre-startup orders). Warn
              is throttled as the count grows; a persistent flood means order ids are
              evicted from the index while fills still arrive, a silent fill loss. *)
           let n = Atomic.fetch_and_add dropped_execution_frames 1 + 1 in
           if n <= 10 || n land (n - 1) = 0
           then
             Logging.warn_f
               ~section
               "Skipping event for unknown order %s (likely pre-startup order); \
                cumulative drops=%d"
               order_id
               n;
           None)
    in
    let symbol =
      match symbol_side with
      | Some (sym, _) -> Some sym
      | None -> None
    in
    (* Return None if symbol could not be resolved. *)
    match symbol with
    | None -> None
    | Some sym ->
      (* Fetch existing order to fill in missing fields from minimal events. *)
      let store = get_symbol_store sym in
      Mutex.lock store.orders_mutex;
      let existing_order = Hashtbl.find_opt store.open_orders order_id in
      Mutex.unlock store.orders_mutex;
      (* Extract fields from JSON with fallback to existing order data. *)
      let side_str =
        match member "side" json |> to_string_option with
        | Some s -> s
        | None ->
          (match existing_order with
           | Some order -> string_of_side order.side
           | None ->
             (match symbol_side with
              | Some (_, Some side) -> string_of_side side
              | _ -> "buy"))
        (* Default to buy when no prior data exists. *)
      in
      let order_qty =
        match parse_float_opt json "order_qty" with
        | Some q -> q
        | None ->
          (match parse_float_opt json "qty" with
           | Some q -> q
           | None ->
             (match parse_float_opt json "quantity" with
              | Some q -> q
              | None ->
                (match existing_order with
                 | Some order -> order.order_qty
                 | None ->
                   Logging.debug_f
                     ~section
                     "FIELD FALLBACK order_qty=0.0 for %s [%s] exec_type=%s status=%s \
                      (no cached order)"
                     order_id
                     (Option.value symbol_opt ~default:"?")
                     exec_type_str
                     order_status_str;
                   0.0)))
      in
      let cum_qty =
        match parse_float_opt json "cum_qty" with
        | Some q -> q
        | None ->
          (match existing_order with
           | Some order -> order.cum_qty
           | None -> 0.0)
      in
      let cum_cost =
        match parse_float_opt json "cum_cost" with
        | Some c -> c
        | None ->
          (match existing_order with
           | Some order -> order.cum_cost
           | None -> 0.0)
      in
      let avg_price =
        match parse_float_opt json "avg_price" with
        | Some p -> p
        | None ->
          (match existing_order with
           | Some order -> order.avg_price
           | None -> 0.0)
      in
      let limit_price =
        match parse_float_opt json "limit_price" with
        | Some _ as p -> p
        | None ->
          (match parse_float_opt json "price" with
           | Some _ as p -> p
           | None ->
             (match existing_order with
              | Some order -> order.limit_price
              | None ->
                Logging.debug_f
                  ~section
                  "FIELD FALLBACK limit_price=None for %s [%s] exec_type=%s status=%s \
                   (no cached order)"
                  order_id
                  (Option.value symbol_opt ~default:"?")
                  exec_type_str
                  order_status_str;
                None))
      in
      let last_qty = parse_float_opt json "last_qty" in
      let last_price = parse_float_opt json "last_price" in
      (* Extract fee from fee_usd_equiv or the first entry in the fees array. *)
      let fee =
        match parse_float_opt json "fee_usd_equiv" with
        | Some f -> Some f
        | None ->
          (try
             let fees = member "fees" json |> to_list in
             match fees with
             | fee_obj :: _ -> parse_float_opt fee_obj "qty"
             | [] -> None
           with
           | _ -> None)
      in
      let is_maker =
        match member "maker" json with
        | `Bool b -> Some b
        | _ ->
          (match member "liquidity" json with
           | `String s ->
             (match String.lowercase_ascii s with
              | "maker" -> Some true
              | "taker" -> Some false
              | _ -> None)
           | _ -> None)
      in
      let trade_id = parse_int64_opt json "trade_id" in
      let order_userref =
        match parse_int_opt json "order_userref" with
        | Some _ as u -> u
        | None ->
          (match existing_order with
           | Some order -> order.order_userref
           | None -> None)
      in
      let cl_ord_id =
        match member "cl_ord_id" json |> to_string_option with
        | Some _ as c -> c
        | None ->
          (match existing_order with
           | Some order -> order.cl_ord_id
           | None -> None)
      in
      (* Extract the accurate timestamp from the payload instead of using wall-clock time.
         [venue_time] records whether a venue time was actually present, so the wall-clock
         fallback is never mistaken for one by the capital oracle's freshness comparison. *)
      let venue_time, timestamp =
        match member "last_update_time" json |> to_string_option with
        | Some s ->
          let t = parse_rfc3339_utc s in
          t, t
        | None ->
          (match member "timestamp" json |> to_string_option with
           | Some s ->
             let t = parse_rfc3339_utc s in
             t, t
           | None -> 0.0, Unix.gettimeofday ())
      in
      (* Log when processing a minimal event (symbol resolved from cache). *)
      if symbol_opt = None
      then
        Logging.debug_f
          ~section
          "Processing minimal event for order %s [%s]: status=%s exec_type=%s"
          order_id
          sym
          order_status_str
          exec_type_str;
      let exec_type = exec_type_of_string exec_type_str in
      let order_status = order_status_of_string order_status_str in
      Some
        { order_id
        ; symbol = sym
        ; exec_type
        ; order_status
        ; side = side_of_string side_str
        ; order_qty
        ; cum_qty
        ; cum_cost
        ; avg_price
        ; limit_price
        ; last_qty
        ; last_price
        ; fee
        ; is_maker
        ; trade_id
        ; order_userref
        ; cl_ord_id
        ; timestamp
        ; venue_time
        }
  with
  | exn ->
    let n = Atomic.fetch_and_add dropped_execution_frames 1 + 1 in
    Logging.warn_f
      ~section
      "Failed to parse execution event (cumulative drops=%d): %s | JSON: %s"
      n
      (Printexc.to_string exn)
      (Yojson.Safe.to_string json);
    None
;;

(** Hook invoked after every execution snapshot is ingested and reconciled. The supervisor
    wires this to the REST /OpenOrders bootstrap: Kraken caps the WS [snap_orders]
    payload, so resting orders placed before startup (or beyond the cap) are absent from
    the snapshot and would be pruned by the reconcile. A hook avoids a module cycle (the
    REST fetcher already depends on this module). *)
let on_snapshot_hook : (unit -> unit) ref = ref (fun () -> ())

let set_on_snapshot_hook f = on_snapshot_hook := f

(** Injects authoritative open orders fetched out-of-band (REST /OpenOrders, no cap) into
    the same cache the strategy's open-order scan reads, so pre-existing resting orders
    are adopted instead of looking like free inventory. Non-terminal events upsert;
    terminal events remove. *)
let inject_open_orders (events : execution_event list) =
  List.iter
    (fun (event : execution_event) ->
      let store = get_symbol_store event.symbol in
      update_open_orders store event;
      Atomic.set store.last_event_time event.timestamp;
      notify_ready store)
    events
;;

(** Processes an execution snapshot: ingests events and reconciles stale open orders. *)
let handle_snapshot json on_heartbeat =
  try
    let open Yojson.Safe.Util in
    let data = member "data" json |> to_list in
    Logging.debug_f
      ~section
      "Processing execution snapshot with %d items"
      (List.length data);
    (* Track order IDs present in this snapshot for reconciliation. *)
    let snapshot_order_ids = Hashtbl.create (List.length data) in
    List.iter
      (fun item ->
        match parse_execution_event item with
        | Some event ->
          let store = get_symbol_store event.symbol in
          (* Snapshot items are not written to events_buffer and do not trigger per-item
             Exchange_wakeup; they reflect initial/reconnection state for open-order
             tracking. Live updates go through handle_update. *)
          update_open_orders store event;
          Atomic.set store.last_event_time event.timestamp;
          notify_ready store;
          (* Mark order ID as active in snapshot *)
          Hashtbl.replace snapshot_order_ids event.order_id ();
          (* Update the heartbeat. *)
          on_heartbeat ()
        | None -> ())
      data;
    (* Reconcile: remove locally cached orders absent from the snapshot to prevent stale
       entries after reconnection. *)
    let stale_orders = ref [] in
    (* Scan all symbol stores since snapshot covers all subscribed symbols. *)
    let all_symbols = get_all_symbols () in
    List.iter
      (fun symbol ->
        let store = get_symbol_store symbol in
        Mutex.lock store.orders_mutex;
        (* Collect orders not present in the snapshot. *)
        Hashtbl.iter
          (fun order_id _ ->
            if not (Hashtbl.mem snapshot_order_ids order_id)
            then stale_orders := (symbol, order_id) :: !stale_orders)
          store.open_orders;
        Mutex.unlock store.orders_mutex)
      all_symbols;
    (* Remove identified stale orders. *)
    let removed_count = List.length !stale_orders in
    if removed_count > 0
    then (
      Logging.debug_f
        ~section
        "Reconciling open orders: removing %d stale orders not present in snapshot"
        removed_count;
      List.iter
        (fun (symbol, order_id) ->
          let store = get_symbol_store symbol in
          let was_present =
            Mutex.lock store.orders_mutex;
            let exists = Hashtbl.mem store.open_orders order_id in
            if exists
            then (
              Hashtbl.remove store.open_orders order_id;
              note_change store order_id None;
              publish_open_orders_cache store);
            Mutex.unlock store.orders_mutex;
            exists
          in
          if was_present
          then (
            Mutex.lock global_orders_mutex;
            retire_from_order_to_symbol order_id;
            Mutex.unlock global_orders_mutex;
            Logging.debug_f
              ~section
              "Removed stale order during reconciliation: %s [%s]"
              order_id
              symbol))
        !stale_orders);
    (* Mark all initialized stores as ready regardless of whether they received snapshot
       events. *)
    List.iter
      (fun symbol ->
        let store = get_symbol_store symbol in
        notify_ready store)
      all_symbols;
    Logging.debug_f ~section "Execution snapshot processed and reconciled";
    (* Lock the adaptive order_to_symbol cap after startup snapshot ingestion. *)
    lock_order_to_symbol_cap ();
    (* Restore orders the (possibly capped) WS snapshot omitted. *)
    !on_snapshot_hook ();
    (* The snapshot replaced open-order state for every subscribed symbol. Wake the
       domains so restart/reconnect reconciliation does not wait for a market tick. *)
    Concurrency.Exchange_wakeup.signal_all ()
  with
  | exn ->
    Logging.error_f
      ~section
      "Failed to process execution snapshot: %s"
      (Printexc.to_string exn)
;;

(** Applies one execution event to the order cache and publishes the resulting fill.

    Single ingestion point for both transports: the WebSocket parse worker and the FIX
    session's parse worker call this, so a fill produces identical downstream effects
    (ring buffer, open-order cache, strategy wakeups, fill notification) no matter which
    wire it arrived on. Domain-safe: per-symbol mutexes, atomics, logging and wakeups. *)
let apply_external_event (event : execution_event) =
  let store = get_symbol_store event.symbol in
  write_execution_event store.events_buffer event;
  update_open_orders store event;
  Atomic.set store.last_event_time event.timestamp;
  notify_ready store;
  Concurrency.Exchange_wakeup.signal ~symbol:event.symbol;
  Concurrency.Oracle_wakeup.notify_exec ();
  (* The order update event bus is backed by Lwt streams (single-domain), so publishing
     from a parse domain is safe only with zero subscribers. The guard skips the publish
     in that case and warns once if a subscriber appears; that consumer must be migrated
     off the Lwt stream before relying on it here. *)
  (match Atomic.get order_update_event_bus.subscribers with
   | [] -> ()
   | _ ->
     if not (Atomic.get order_update_bus_warned)
     then (
       Atomic.set order_update_bus_warned true;
       Logging.warn
         ~section
         "order_update_event_bus has subscribers but publishes are skipped on the parse \
          domain; migrate the consumer off the Lwt stream"));
  (* Publish complete fills to the centralized fill event bus for Discord notifications. *)
  if event.order_status = FilledStatus
  then (
    let fill_value = event.cum_qty *. event.avg_price in
    let maker_fee_rate =
      match Dio_exchange.Exchange_intf.Registry.get "kraken" with
      | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
        (match Ex.get_fees ~symbol:event.symbol with
         | Some f, _ -> f
         | _ -> 0.0)
      | None -> 0.0
    in
    let fee = fill_value *. maker_fee_rate in
    let side_str = string_of_side event.side in
    Concurrency.Fill_event_bus.publish_fill
      { venue = "kraken"
      ; symbol = event.symbol
      ; side = side_str
      ; amount = event.cum_qty
      ; fill_price = event.avg_price
      ; value = fill_value
      ; fee
      ; timestamp = event.timestamp
      ; order_id = event.order_id
      ; trade_id =
          (match event.trade_id with
           | Some tid -> Int64.to_string tid
           | None -> "")
      ; market = "spot"
      ; intent = (if side_str = "buy" then "buy_spot" else "sell_spot")
      ; strategy = "grid"
      ; realized_pnl = None
      ; note = None
      })
;;

(** Processes an execution update: ingests events and reconciles stale open orders. *)
let handle_update json on_heartbeat =
  try
    let open Yojson.Safe.Util in
    let data = member "data" json |> to_list in
    List.iter
      (fun item ->
        match parse_execution_event item with
        | Some event ->
          apply_external_event event;
          (* Update the heartbeat. *)
          on_heartbeat ()
        | None -> ())
      data
  with
  | exn ->
    Logging.error_f
      ~section
      "Failed to process execution update: %s"
      (Printexc.to_string exn)
;;

(** WebSocket message handler operating on pre-parsed JSON to avoid redundant
    serialization. *)
let handle_message_json json on_heartbeat =
  try
    let open Yojson.Safe.Util in
    let channel = member "channel" json |> to_string_option in
    let msg_type = member "type" json |> to_string_option in
    let method_type = member "method" json |> to_string_option in
    (match channel with
     | Some "heartbeat" -> ()
     | _ ->
       Logging.debug_f
         ~section
         "Executions message received: channel=%s, type=%s, method=%s"
         (Option.value channel ~default:"none")
         (Option.value msg_type ~default:"none")
         (Option.value method_type ~default:"none"));
    match channel, msg_type, method_type with
    | Some "executions", Some "snapshot", _ -> handle_snapshot json on_heartbeat
    | Some "executions", Some "update", _ -> handle_update json on_heartbeat
    | Some "heartbeat", _, _ -> on_heartbeat ()
    | _, _, Some "subscribe" ->
      let success = member "success" json |> to_bool_option in
      (match success with
       | Some true -> Logging.debug_f ~section "Subscribed to executions feed"
       | Some false ->
         let error = member "error" json |> to_string_option in
         Logging.error_f
           ~section
           "Subscription failed: %s"
           (Option.value error ~default:"Unknown error")
       | None -> ())
    | Some "status", _, _ -> Logging.debug ~section "Status message received"
    | _ -> ()
  with
  | exn -> Logging.error_f ~section "Error handling message: %s" (Printexc.to_string exn)
;;

(** WebSocket message handler accepting raw string input. Parses JSON then delegates to
    handle_message_json. *)
let handle_message message on_heartbeat =
  Concurrency.Tick_event_bus.publish_tick ();
  try
    let json = Yojson.Safe.from_string message in
    handle_message_json json on_heartbeat
  with
  | exn ->
    Logging.error_f
      ~section
      "Error parsing message: %s - %s"
      (Printexc.to_string exn)
      message
;;

(* Per-connection heartbeat closure, published so the Parse_worker handler can invoke it
   from the parse domain (domain-safe: mutex + timestamp update). One authenticated
   connection exists at a time. *)
let current_on_heartbeat : (unit -> unit) option Atomic.t = Atomic.make None

(** Parse-domain body: parse and dispatch on the parse domain with the connection's
    current heartbeat, no tick. Shared by the legacy "kraken_exec" handler and the uniform
    venue decoder. [handle_message_json] is domain-safe: per-symbol mutexes, ring writes,
    Atomics, logging, wakeups. *)
let process_parse_domain_frame message =
  let heartbeat =
    match Atomic.get current_on_heartbeat with
    | Some f -> f
    | None -> fun () -> ()
  in
  try
    let json = Yojson.Safe.from_string message in
    handle_message_json json heartbeat
  with
  | exn ->
    Logging.error_f
      ~section
      "Error parsing message: %s - %s"
      (Printexc.to_string exn)
      message
;;

(** Parse-worker entry point. Executions pushes are intercepted in
    Kraken_trading_client.handle_frame by a raw-string prefix check before the central
    Yojson parse, so this handler owns both parse and dispatch for the channel. *)
let () = Concurrency.Parse_worker.register "kraken_exec" process_parse_domain_frame

(** Deprecated. Superseded by the unified connection hub. Retained for interface
    compatibility. *)
let start_message_handler _conn _token _on_failure _on_heartbeat = Lwt.return_unit

(** Subscribes to the Kraken executions channel on the authenticated WebSocket and starts
    the message consumption loop. Under the FIX transport the trading session itself
    delivers execution reports, so subscribing here as well would apply every fill twice. *)
let connect_and_subscribe_websocket token ~on_failure:_ ~on_heartbeat ~on_connected =
  Logging.debug
    ~section
    "Registering executions subscription on unified authenticated connection";
  (* Publish the heartbeat closure for the parse-domain handler. Frames bypass this
     module's buffer-drain loop and are intercepted in Kraken_trading_client before
     reaching the buffer. *)
  Atomic.set current_on_heartbeat (Some on_heartbeat);
  let subscribe_msg =
    `Assoc
      [ "method", `String "subscribe"
      ; ( "params"
        , `Assoc
            [ "channel", `String "executions"
            ; "token", `String token
            ; "snap_orders", `Bool true
            ; "snap_trades", `Bool true
            ; "order_status", `Bool true
            ] )
      ]
  in
  Kraken_trading_client.subscribe subscribe_msg
  >>= fun () ->
  on_connected ();
  if not (Atomic.exchange cleanup_handlers_started true)
  then (
    let buffer = Kraken_trading_client.get_message_buffer () in
    let condition = Kraken_trading_client.get_message_condition () in
    let read_pos = ref (Ring_buffer.RingBuffer.get_position buffer) in
    let rec loop () =
      Lwt_condition.wait condition
      >>= fun () ->
      let new_messages = Ring_buffer.RingBuffer.read_since buffer !read_pos in
      read_pos := Ring_buffer.RingBuffer.get_position buffer;
      List.iter (fun json -> handle_message_json json on_heartbeat) new_messages;
      if Atomic.get Kraken_trading_client.shutdown_requested
      then Lwt.return_unit
      else (
        Lwt.async loop;
        Lwt.return_unit)
    in
    Lwt.async loop);
  Lwt.return_unit
;;

(** Creates a subscription to the order update event bus. Returns (stream, close_fn). *)
let subscribe_order_updates () =
  let subscription = OrderUpdateEventBus.subscribe order_update_event_bus in
  subscription.stream, subscription.close
;;

(** The executions channel entry point the supervisor calls. Selects the transport that
    owns execution reports. *)
let connect_and_subscribe token ~on_failure ~on_heartbeat ~on_connected =
  if Kraken_order_transport.execution_from_fix ()
  then (
    Logging.info
      ~section
      "Execution reports arrive over the FIX session; the WebSocket executions channel \
       is not subscribed";
    Lwt.return_unit)
  else connect_and_subscribe_websocket token ~on_failure ~on_heartbeat ~on_connected
;;

(** Marks every initialised symbol's cache ready.

    The WebSocket feed publishes readiness from its first snapshot; a FIX session has no
    snapshot message, so its logon is the equivalent event. Without this the startup gate
    would wait for a frame that only ever arrives after the first order. *)
let mark_feed_ready () =
  List.iter (fun symbol -> notify_ready (get_symbol_store symbol)) (get_all_symbols ())
;;

(** Asks the supervisor-registered hook to re-seed open orders from REST.

    A FIX session starts with an empty view of the account, and with
    [CancelOrdersOnDisconnect=1] orders placed before the restart are still working.
    Re-seeding them is what stops a restart from treating committed inventory as free. *)
let request_open_order_bootstrap () = !on_snapshot_hook ()

(** Initializes execution stores for the given symbols and starts periodic maintenance. *)
let initialize symbols =
  start_periodic_tasks ();
  Logging.debug_f
    ~section
    "Initializing executions feed for %d symbols"
    (List.length symbols);
  (* Pre-create symbol stores so hot-path lookups are wait-free. *)
  List.iter
    (fun symbol ->
      let _store = get_symbol_store symbol in
      Logging.debug_f ~section "Created lock-free execution store for %s" symbol)
    symbols;
  Logging.debug ~section "Execution stores initialized - now operating lock-free"
;;
