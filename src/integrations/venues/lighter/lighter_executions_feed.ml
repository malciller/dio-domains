(** Processes Lighter execution events from the account WS subscriptions into per-symbol
    open order tables and event histories. Each symbol has its own store (ring buffer +
    orders hashtable) guarded by a mutex, with an atomic snapshot of open orders for
    lock-free reads; ordering guarantees are per symbol only. *)

let section = "lighter_executions_feed"

(* Cumulative filled quantity already announced per order. An execution report carries a
   cumulative quantity, so each report publishes only the delta; a report that repeats a
   seen quantity publishes nothing. Entries are dropped at terminal status and duplicate
   terminal reports are caught by the fill bus's (order_id, trade_id) dedupe. *)
let announced_fill : (string, float) Hashtbl.t = Hashtbl.create 64
let announced_fill_mutex = Mutex.create ()

let take_fill_increment ~order_id ~cum_qty =
  Mutex.lock announced_fill_mutex;
  let previous =
    Hashtbl.find_opt announced_fill order_id |> Option.value ~default:0.0
  in
  let delta = cum_qty -. previous in
  if delta > 0.0 then Hashtbl.replace announced_fill order_id cum_qty;
  Mutex.unlock announced_fill_mutex;
  if delta > 0.0 then Some delta else None
;;

let forget_fill_increment ~order_id =
  Mutex.lock announced_fill_mutex;
  Hashtbl.remove announced_fill order_id;
  Mutex.unlock announced_fill_mutex
;;

type side =
  | Buy
  | Sell

type order_status =
  | PendingStatus
  | NewStatus
  | PartiallyFilledStatus
  | FilledStatus
  | CanceledStatus
  | ExpiredStatus
  | RejectedStatus
  | UnknownStatus of string

type open_order =
  { order_id : string
  ; symbol : string
  ; side : side
  ; order_qty : float
  ; cum_qty : float
  ; remaining_qty : float
  ; limit_price : float option
  ; avg_price : float
  ; order_status : order_status
  ; order_userref : int option
  ; order_reduce_only : bool option
  ; cl_ord_id : string option
  ; last_updated : float
  ; order_expiry : float option
  }

type execution_event =
  { order_id : string
  ; symbol : string
  ; order_status : order_status
  ; limit_price : float option
  ; side : side
  ; order_qty : float
  ; cum_qty : float
  ; avg_price : float
  ; timestamp : float
  ; is_amended : bool
  ; cl_ord_id : string option
  ; user_ref : int option
  ; reduce_only : bool option
  }

(** The Lighter signed order has no user-reference field, so the exchange never echoes the
    engine's order tag. Keep the client-order-index -> tag map here and stamp it onto the
    order records. Without it the overlay cannot recognise its own resting order and
    re-places it every tick. *)
let user_refs : (string, int) Hashtbl.t = Hashtbl.create 64

let user_refs_mutex = Mutex.create ()

let register_userref ~client_order_id ~userref =
  Mutex.lock user_refs_mutex;
  Hashtbl.replace user_refs client_order_id userref;
  Mutex.unlock user_refs_mutex
;;

let lookup_userref client_order_id =
  Mutex.lock user_refs_mutex;
  let r = Hashtbl.find_opt user_refs client_order_id in
  Mutex.unlock user_refs_mutex;
  r
;;

let forget_userref client_order_id =
  Mutex.lock user_refs_mutex;
  Hashtbl.remove user_refs client_order_id;
  Mutex.unlock user_refs_mutex
;;

(** Order attributes the account stream does not echo back reliably (post-only, order
    type, time in force). Registered at placement keyed by client order id and transferred
    to the venue order id on adoption so cancel/replace flows such as TIF renewal can
    rebuild the exact safety semantics. *)
type order_attributes =
  { post_only : bool
  ; order_type : Dio_exchange.Exchange_intf.Types.order_type
  ; time_in_force : Dio_exchange.Exchange_intf.Types.time_in_force
  }

let order_attributes : (string, order_attributes) Hashtbl.t = Hashtbl.create 64
let order_attributes_mutex = Mutex.create ()

let register_order_attributes
  ~client_order_id
  ~post_only
  ~order_type
  ~time_in_force
  =
  if not (String.equal client_order_id "")
  then (
    Mutex.lock order_attributes_mutex;
    Hashtbl.replace
      order_attributes
      client_order_id
      { post_only; order_type; time_in_force };
    Mutex.unlock order_attributes_mutex)
;;

let lookup_order_attributes order_id =
  Mutex.lock order_attributes_mutex;
  let attrs = Hashtbl.find_opt order_attributes order_id in
  Mutex.unlock order_attributes_mutex;
  attrs
;;

let forget_order_attributes order_id =
  Mutex.lock order_attributes_mutex;
  Hashtbl.remove order_attributes order_id;
  Mutex.unlock order_attributes_mutex
;;

let transfer_order_attributes ~from_id ~to_id =
  if (not (String.equal from_id to_id)) && not (String.equal from_id "")
  then (
    Mutex.lock order_attributes_mutex;
    (match Hashtbl.find_opt order_attributes from_id with
     | Some a ->
       Hashtbl.replace order_attributes to_id a;
       Hashtbl.remove order_attributes from_id
     | None -> ());
    Mutex.unlock order_attributes_mutex)
;;

(** Lock-free ring buffer of execution events, one per symbol. *)
module RingBuffer = Concurrency.Ring_buffer.RingBuffer

(** Per-symbol store: execution event ring buffer, open orders hashtable, atomic snapshot
    of open orders for lock-free reads, ready flag gating downstream consumers until
    bootstrap completes. Writers take [orders_mutex]. *)
type store =
  { events_buffer : execution_event RingBuffer.t
  ; open_orders : (string, open_order) Hashtbl.t
  ; open_orders_cache : open_order list Atomic.t
  (** Lock-free atomic snapshot cache of active open orders for the domain hotpath. *)
  ; ready : bool Atomic.t
  ; orders_mutex : Mutex.t
  ; changes : (string * open_order option) list Atomic.t
  (** Orders mutated since the last drain, newest first. [Some o] is the current record
      for an add/replace, [None] a removal. Lets the strategy apply a per-order delta
      (O(changes)) instead of an O(open-orders) rescan. Writers prepend under
      [orders_mutex]; the reader swaps it out lock-free with {!drain_changes}. *)
  ; changes_overflow : bool Atomic.t
  (** Set when the change log cannot represent the delta (a full clear), forcing the
      consumer to do a full rescan. *)
  ; missing_since : (string, float) Hashtbl.t
  (** Order id -> first snapshot time that omitted it. A missing order is cancelled only
      on a later snapshot, so a transient or partial REST snapshot cannot wipe live
      tracking. Cleared whenever the order is seen again. *)
  ; terminal_filled : (string, float) Hashtbl.t
  (** Order id -> cumulative fill quantity at its terminal event. Bounded; used by TIF
      renewal to avoid replacing an order that filled while the cancel propagated. *)
  }

let stores = Ds.Cow_table.create ~shard_count:32 ()
let initialization_mutex = Mutex.create ()

(* Global order_id -> symbol index, bounded and FIFO-evicted. Backing store for
   [Concurrency.Fifo_index]; see that module for why this is FIFO rather than LRU and why
   queue membership is tracked explicitly. *)

(** Global order_id -> symbol index. FIFO eviction once capped; writers must hold
    [initialization_mutex]. *)
let order_to_symbol =
  Concurrency.Fifo_index.create
    ~label:(section ^ "/order_to_symbol")
    ~cap:Concurrency.Cache_limits.order_index_startup_cap
    ()
;;

let () =
  Concurrency.Fifo_index.publish_metrics order_to_symbol ~name:"lighter.order_to_symbol"
;;

let order_to_symbol_startup_done = Atomic.make false

(** Set once the initial open-orders snapshot has been ingested. *)
let _startup_snapshot_done : bool Atomic.t = Atomic.make false

(** Tunes the index cap from startup volume; idempotent. Requires [initialization_mutex].
    The bound already exists before this runs; this only adjusts it. *)
let mark_startup_complete () =
  if not (Atomic.exchange order_to_symbol_startup_done true)
  then (
    (* Precondition: initialization_mutex is held by the caller. *)
    let observed = Concurrency.Fifo_index.length order_to_symbol in
    Concurrency.Fifo_index.lock_cap
      order_to_symbol
      ~observed
      ~floor:Concurrency.Cache_limits.order_index_min_cap)
;;

let set_startup_snapshot_done () =
  if not (Atomic.exchange _startup_snapshot_done true)
  then (
    (* Mark every store ready even if it holds no open orders, so readiness does not
       depend on having positions. *)
    Mutex.lock initialization_mutex;
    Fun.protect
      ~finally:(fun () -> Mutex.unlock initialization_mutex)
      (fun () ->
        Ds.Cow_table.iter
          (fun _symbol store ->
            if not (Atomic.get store.ready) then Atomic.set store.ready true)
          stores;
        mark_startup_complete ());
    Logging.debug_f
      ~section
      "Lighter open-order snapshot injected. Core execution domains may now activate";
    Concurrency.Exchange_wakeup.signal_all ())
;;

let is_startup_snapshot_done () = Atomic.get _startup_snapshot_done

(** Adds order_id -> symbol to the global index, evicting oldest-first past the cap.
    Caller must hold [initialization_mutex].

    The old version carried a second loop that trimmed the queue when it exceeded twice
    the cap by deleting rows from the *map*, which is backwards: a long queue is the
    symptom of out-of-band removals leaving superseded records, and deleting live map rows
    destroys valid mappings instead of dropping the stale records. [Fifo_index] skips
    superseded entries on pop, so no such repair loop is needed. *)
let add_to_order_to_symbol order_id symbol =
  Concurrency.Fifo_index.set order_to_symbol ~key:order_id ~value:symbol
;;

(** Retires an order_id. Caller must hold [initialization_mutex]. *)
let retire_from_order_to_symbol order_id =
  Concurrency.Fifo_index.remove order_to_symbol order_id
;;

(** Per-symbol store lookup with lazy creation under double-checked locking. *)
let get_symbol_store symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> store
  | None ->
    Mutex.lock initialization_mutex;
    Fun.protect
      ~finally:(fun () -> Mutex.unlock initialization_mutex)
      (fun () ->
        match Ds.Cow_table.find_opt stores symbol with
        | Some store -> store
        | None ->
          let store =
            { events_buffer =
                (* Capacity sized for execution bursts. *)
                RingBuffer.create 512
            ; open_orders = Hashtbl.create 32
            ; open_orders_cache = Atomic.make []
            ; ready = Atomic.make (Atomic.get _startup_snapshot_done)
            ; orders_mutex = Mutex.create ()
            ; changes = Atomic.make []
            ; changes_overflow = Atomic.make false
            ; missing_since = Hashtbl.create 8
            ; terminal_filled = Hashtbl.create 32
            }
          in
          Ds.Cow_table.set stores symbol store;
          store)
;;

(** Account-wide generation, bumped whenever any symbol's open-orders snapshot is
    republished. Lets the grid strategy's [sync_open_orders] skip its O(open-orders)
    rescan when nothing changed. *)
let orders_generation = Atomic.make 0

let[@inline] get_orders_generation () = Atomic.get orders_generation

(** Publishes an immutable snapshot of open_orders to the atomic cache. Must be called by
    writers under store.orders_mutex. *)
let[@inline] publish_open_orders_cache store =
  let snapshot = Hashtbl.fold (fun _id order acc -> order :: acc) store.open_orders [] in
  Atomic.set store.open_orders_cache snapshot;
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
  match Ds.Cow_table.find_opt stores symbol with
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

(* Atomic flag only: account frames are decoded on the parse domain. *)
let notify_ready store = Atomic.set store.ready true

(** Applies an execution event to the open-orders table and event buffer: terminal
    statuses remove the order, otherwise it is upserted (preserving cl_ord_id and stored
    expiry), the snapshot cache is republished, and the global index is updated. *)
let update_orders_internal store (event : execution_event) =
  let now = Unix.gettimeofday () in
  Mutex.lock store.orders_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock store.orders_mutex)
    (fun () ->
      let existing_opt = Hashtbl.find_opt store.open_orders event.order_id in
      let resolved_cl_ord_id =
        match event.cl_ord_id with
        | Some _ as c -> c
        | None ->
          (match existing_opt with
           | Some o -> o.cl_ord_id
           | None -> None)
      in
      let is_terminal =
        match event.order_status with
        | FilledStatus | CanceledStatus | RejectedStatus | ExpiredStatus -> true
        | _ -> false
      in
      if is_terminal
      then (
        (* Every terminal path funnels here (WS update, snapshot omit, venue reject), so
           this is the one place the per-order announced-fill entry is released. *)
        forget_fill_increment ~order_id:event.order_id;
        Hashtbl.remove store.open_orders event.order_id;
        Hashtbl.remove store.missing_since event.order_id;
        if Hashtbl.length store.terminal_filled > 4096
        then Hashtbl.reset store.terminal_filled;
        Hashtbl.replace store.terminal_filled event.order_id event.cum_qty;
        note_change store event.order_id None;
        publish_open_orders_cache store;
        forget_userref event.order_id;
        forget_order_attributes event.order_id;
        (match resolved_cl_ord_id with
         | Some c when not (String.equal c event.order_id) ->
           forget_userref c;
           forget_order_attributes c
         | _ -> ());
        Mutex.lock initialization_mutex;
        Fun.protect
          ~finally:(fun () -> Mutex.unlock initialization_mutex)
          (fun () -> retire_from_order_to_symbol event.order_id))
      else (
        (* Delta updates carry no expiry; keep the stored one. *)
        let preserved_expiry =
          match existing_opt with
          | Some o -> o.order_expiry
          | None -> None
        in
        (* Delta updates may omit reduce_only; keep the last known flag so a close never
           loses its identity mid-life. *)
        let order_reduce_only =
          match event.reduce_only with
          | Some _ -> event.reduce_only
          | None ->
            (match existing_opt with
             | Some o -> o.order_reduce_only
             | None -> None)
        in
        (match resolved_cl_ord_id with
         | Some c -> transfer_order_attributes ~from_id:c ~to_id:event.order_id
         | None -> ());
        let order : open_order =
          { order_id = event.order_id
          ; symbol = event.symbol
          ; side = event.side
          ; order_qty = event.order_qty
          ; cum_qty = event.cum_qty
          ; remaining_qty = event.order_qty -. event.cum_qty
          ; limit_price = event.limit_price
          ; avg_price = event.avg_price
          ; order_status = event.order_status
          ; order_userref = event.user_ref
          ; order_reduce_only
          ; cl_ord_id = resolved_cl_ord_id
          ; last_updated = now
          ; order_expiry = preserved_expiry
          }
        in
        Hashtbl.replace store.open_orders event.order_id order;
        Hashtbl.remove store.missing_since event.order_id;
        Hashtbl.remove store.terminal_filled event.order_id;
        note_change store event.order_id (Some order);
        publish_open_orders_cache store;
        Mutex.lock initialization_mutex;
        Fun.protect
          ~finally:(fun () -> Mutex.unlock initialization_mutex)
          (fun () -> add_to_order_to_symbol event.order_id event.symbol)));
  RingBuffer.write store.events_buffer event;
  notify_ready store;
  Concurrency.Exchange_wakeup.signal ~symbol:event.symbol;
  Concurrency.Oracle_wakeup.notify_exec ()
;;

(* --- Public query interface --- *)

(** Lock-free read of a single open order by ID from the atomic cache. *)
let get_terminal_filled_qty symbol order_id =
  let store = get_symbol_store symbol in
  Mutex.lock store.orders_mutex;
  let r = Hashtbl.find_opt store.terminal_filled order_id in
  Mutex.unlock store.orders_mutex;
  r
;;

let[@inline always] get_open_order symbol order_id =
  let store = get_symbol_store symbol in
  let orders = Atomic.get store.open_orders_cache in
  List.find_opt (fun (o : open_order) -> o.order_id = order_id) orders
;;

(** Lock-free read of all open orders for a symbol from the atomic cache. *)
let[@inline always] get_open_orders symbol =
  let store = get_symbol_store symbol in
  Atomic.get store.open_orders_cache
;;

(** Lock-free fold over open orders for a symbol from the atomic cache. *)
let[@inline always] fold_open_orders symbol ~init ~f =
  let store = get_symbol_store symbol in
  let snapshot = Atomic.get store.open_orders_cache in
  List.fold_left (fun acc order -> f acc order) init snapshot
;;

let[@inline always] get_current_position symbol =
  let store = get_symbol_store symbol in
  RingBuffer.get_position store.events_buffer
;;

let[@inline always] get_current_position_fast symbol =
  let store = get_symbol_store symbol in
  fun () -> RingBuffer.get_position store.events_buffer
;;

let[@inline always] read_execution_events symbol last_pos =
  let store = get_symbol_store symbol in
  RingBuffer.read_since store.events_buffer last_pos
;;

let[@inline always] iter_execution_events symbol last_pos f =
  let store = get_symbol_store symbol in
  RingBuffer.iter_since store.events_buffer last_pos f
;;

let[@inline always] has_execution_data symbol =
  let store = get_symbol_store symbol in
  Atomic.get store.ready
;;

let[@inline always] has_execution_data_fast symbol =
  let store = get_symbol_store symbol in
  fun () -> Atomic.get store.ready
;;

(** Looks an order up across symbols via the global order_id -> symbol index. *)
let find_order_everywhere order_id =
  Mutex.lock initialization_mutex;
  let symbol_opt =
    Fun.protect
      ~finally:(fun () -> Mutex.unlock initialization_mutex)
      (fun () -> Concurrency.Fifo_index.find_opt order_to_symbol order_id)
  in
  match symbol_opt with
  | Some symbol ->
    let store = get_symbol_store symbol in
    Mutex.lock store.orders_mutex;
    Fun.protect
      ~finally:(fun () -> Mutex.unlock store.orders_mutex)
      (fun () -> Hashtbl.find_opt store.open_orders order_id)
  | None -> None
;;

(** Return all symbols that have initialized execution stores. *)
let get_all_symbols () =
  Mutex.lock initialization_mutex;
  let symbols =
    Fun.protect
      ~finally:(fun () -> Mutex.unlock initialization_mutex)
      (fun () -> Ds.Cow_table.fold (fun symbol _ acc -> symbol :: acc) stores ~init:[])
  in
  symbols
;;

(** Drops all open orders and resets readiness/snapshot state; used after a hard
    disconnect so the next snapshot rebuilds from scratch. *)
let clear_all_open_orders () =
  Mutex.lock initialization_mutex;
  let all_symbols =
    Fun.protect
      ~finally:(fun () -> Mutex.unlock initialization_mutex)
      (fun () -> Ds.Cow_table.fold (fun symbol _ acc -> symbol :: acc) stores ~init:[])
  in
  let total_removed = ref 0 in
  List.iter
    (fun symbol ->
      let store = get_symbol_store symbol in
      Mutex.lock store.orders_mutex;
      Fun.protect
        ~finally:(fun () -> Mutex.unlock store.orders_mutex)
        (fun () ->
          let count = Hashtbl.length store.open_orders in
          total_removed := !total_removed + count;
          Hashtbl.clear store.open_orders;
          Hashtbl.clear store.missing_since;
          Hashtbl.clear store.terminal_filled;
          Atomic.set store.changes_overflow true;
          publish_open_orders_cache store;
          Atomic.set store.ready false))
    all_symbols;
  Mutex.lock initialization_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock initialization_mutex)
    (fun () -> Concurrency.Fifo_index.clear order_to_symbol);
  Atomic.set _startup_snapshot_done false;
  if !total_removed > 0
  then
    Logging.debug_f ~section "Cleared %d stale open orders on reconnection" !total_removed
;;

(** Pre-registers a locally placed order before exchange confirmation arrives, so
    strategies see it immediately. *)
let inject_order
  ~symbol
  ~order_id
  ~side
  ~qty
  ~price
  ?cl_ord_id
  ?order_userref
  ?reduce_only
  ?(post_only = false)
  ?(order_type = Dio_exchange.Exchange_intf.Types.Limit)
  ?(time_in_force = Dio_exchange.Exchange_intf.Types.GTC)
  ()
  =
  (* Preserve the attributes registered at placement for this client order id; only
     synthesize defaults when [inject_order] is called without a prior registration. *)
  (match lookup_order_attributes order_id with
   | Some _ -> ()
   | None ->
     register_order_attributes
       ~client_order_id:order_id
       ~post_only
       ~order_type
       ~time_in_force);
  let store = get_symbol_store symbol in
  let now = Unix.gettimeofday () in
  let event : execution_event =
    { order_id
    ; symbol
    ; order_status = NewStatus
    ; limit_price = Some price
    ; side
    ; order_qty = qty
    ; cum_qty = 0.0
    ; avg_price = 0.0
    ; timestamp = now
    ; is_amended = false
    ; cl_ord_id
    ; user_ref = order_userref
    ; reduce_only
    }
  in
  update_orders_internal store event;
  Logging.debug_f
    ~section
    "Proactively injected open order: %s [%s] %s side %.8f limit_px=%.2f (cl_ord_id=%s)"
    order_id
    symbol
    (if side = Buy then "buy" else "sell")
    qty
    price
    (match cl_ord_id with
     | Some c -> c
     | None -> "none")
;;

(** Removes a locally injected order the venue refused, reporting [RejectedStatus] so a
    placement that never reached the book stops looking like a resting order. No-op when
    the order is untracked: the account stream may already have settled it. *)
let reject_order ~order_id ~reason =
  match find_order_everywhere order_id with
  | None -> ()
  | Some cached ->
    let store = get_symbol_store cached.symbol in
    let event : execution_event =
      { order_id
      ; symbol = cached.symbol
      ; order_status = RejectedStatus
      ; limit_price = cached.limit_price
      ; side = cached.side
      ; order_qty = cached.order_qty
      ; cum_qty = cached.cum_qty
      ; avg_price = cached.avg_price
      ; timestamp = Unix.gettimeofday ()
      ; is_amended = false
      ; cl_ord_id = cached.cl_ord_id
      ; user_ref = cached.order_userref
      ; reduce_only = cached.order_reduce_only
      }
    in
    update_orders_internal store event;
    Logging.error_f
      ~section
      "Order %s [%s] rejected by the venue, dropped from the book: %s"
      order_id
      cached.symbol
      (if String.equal reason "" then "no reason supplied" else reason)
;;

(** [Some flag] when the order payload carries a reduce-only marker; [None] for venue
    payloads that omit it. Accepts snake/camel spellings and string-encoded booleans. *)
let parse_reduce_only json =
  let open Yojson.Safe.Util in
  let field =
    try
      let v = member "reduce_only" json in
      if v <> `Null then v else member "reduceOnly" json
    with
    | _ -> `Null
  in
  match field with
  | `Bool b -> Some b
  | `Int i -> Some (i <> 0)
  | `String s ->
    (match String.lowercase_ascii s with
     | "true" | "1" -> Some true
     | "false" | "0" -> Some false
     | _ -> None)
  | _ -> None
;;

(** Resolves the fill's direction from the order itself. Lighter perps are two-sided, so
    [is_ask] alone cannot say whether a sell opens a short or closes a long: reduce-only
    marks an exit, a plain limit/market order opens. Falls back to the live position sign
    when the venue omits the flag. *)
let fill_intent ~symbol ~is_ask ~reduce_only =
  match reduce_only with
  | Some true -> if is_ask then "close_long" else "close_short"
  | Some false -> if is_ask then "open_short" else "open_long"
  | None ->
    let held =
      match
        Dio_exchange.Market_context.get_position
          ~exchange:"lighter"
          ~coin:(Lighter_types.base_coin symbol)
      with
      | Some (p : Dio_exchange.Market_context.position) -> p.qty
      | None -> 0.0
    in
    if is_ask
    then if held > 0.0 then "close_long" else "open_short"
    else if held < 0.0
    then "close_short"
    else "open_long"
;;

(** Ingests one account_all_orders broadcast: parses each order entry, maps statuses, and
    applies them via [update_orders_internal]. *)
let process_account_orders_update json =
  let open Yojson.Safe.Util in
  try
    let msg_type =
      try member "type" json |> to_string with
      | _ -> "unknown"
    in
    (* Protocol-debug dump of the raw payload. *)
    if Logging.will_log Logging.DEBUG section
    then (
      let json_str = Yojson.Safe.to_string json in
      let truncated =
        if String.length json_str > 1500
        then String.sub json_str 0 1500 ^ "..."
        else json_str
      in
      Logging.debug_f ~section "Account orders message (type=%s): %s" msg_type truncated);
    (* Accept several possible list keys. *)
    let orders_json =
      let try_key key =
        let v = member key json in
        if v <> `Null then Some v else None
      in
      match try_key "account_all_orders" with
      | Some v -> v
      | None ->
        (match try_key "orders" with
         | Some v -> v
         | None ->
           (match try_key "data" with
            | Some v -> v
            | None -> `Null))
    in
    if orders_json = `Null
    then (
      Logging.warn_f
        ~section
        "Account orders update has no recognizable data field (type=%s, keys=%s)"
        msg_type
        (try
           match json with
           | `Assoc pairs -> String.concat ", " (List.map fst pairs)
           | _ -> "non-object"
         with
         | _ -> "?");
      ())
    else (
      (* Normalize object-of-lists or plain list forms into a flat order list. *)
      let orders =
        match orders_json with
        | `Assoc pairs ->
          List.concat_map
            (fun (_key, v) ->
              match v with
              | `Assoc _ -> [ v ]
              | `List items -> items
              | _ -> [])
            pairs
        | `List items -> items
        | _ ->
          Logging.debug_f
            ~section
            "Account orders data is neither array nor object: %s"
            (Yojson.Safe.to_string orders_json
             |> fun s -> if String.length s > 200 then String.sub s 0 200 ^ "..." else s);
          []
      in
      List.iter
        (fun order_json ->
          try
            match order_json with
            | `Assoc _ ->
              let order_index = member "order_index" order_json in
              let order_id =
                match order_index with
                | `String s -> s
                | `Int i -> string_of_int i
                | _ -> Lighter_types.parse_json_int64 order_index |> Int64.to_string
              in
              let market_index =
                Lighter_types.parse_json_int (member "market_index" order_json)
              in
              let symbol =
                match Lighter_instruments_feed.get_symbol ~market_index with
                | Some s -> s
                | None -> string_of_int market_index
              in
              (* Status may arrive as int, numeric string, or name string. Parse strings
                 rather than coercing unknown alphanumerics to 0 (= Pending), which would
                 misclassify orders. *)
              let status_json = member "status" order_json in
              let map_int status_int =
                match Lighter_types.status_of_lighter_int status_int with
                | Dio_exchange.Exchange_intf.Types.Pending -> PendingStatus
                | Dio_exchange.Exchange_intf.Types.New -> NewStatus
                | Dio_exchange.Exchange_intf.Types.PartiallyFilled ->
                  PartiallyFilledStatus
                | Dio_exchange.Exchange_intf.Types.Filled -> FilledStatus
                | Dio_exchange.Exchange_intf.Types.Canceled -> CanceledStatus
                | Dio_exchange.Exchange_intf.Types.Expired -> ExpiredStatus
                | Dio_exchange.Exchange_intf.Types.Rejected -> RejectedStatus
                | Dio_exchange.Exchange_intf.Types.Unknown s -> UnknownStatus s
              in
              let order_status =
                match status_json with
                | `Int _ | `Float _ -> map_int (Lighter_types.parse_json_int status_json)
                | `String s ->
                  (match int_of_string_opt s with
                   | Some n -> map_int n
                   | None ->
                     (match String.lowercase_ascii s with
                      | "open" | "new" | "active" -> NewStatus
                      | "partially_filled" | "partial" -> PartiallyFilledStatus
                      | "filled" -> FilledStatus
                      | "cancelled" | "canceled" -> CanceledStatus
                      | "expired" -> ExpiredStatus
                      | "rejected" -> RejectedStatus
                      | "pending" -> PendingStatus
                      | "" ->
                        let remaining =
                          try
                            Lighter_types.parse_json_float
                              (member "remaining_base_amount" order_json)
                          with
                          | _ -> -1.0
                        in
                        let filled =
                          try
                            Lighter_types.parse_json_float
                              (member "filled_base_amount" order_json)
                          with
                          | _ -> 0.0
                        in
                        if remaining = 0.0 && filled > 0.0
                        then FilledStatus
                        else if remaining > 0.0
                        then NewStatus
                        else UnknownStatus "no_status"
                      | low -> UnknownStatus low))
                | _ ->
                  let status_str =
                    try to_string status_json with
                    | _ -> ""
                  in
                  (match String.lowercase_ascii status_str with
                   | "open" | "new" | "active" -> NewStatus
                   | "partially_filled" | "partial" -> PartiallyFilledStatus
                   | "filled" -> FilledStatus
                   | "cancelled" | "canceled" -> CanceledStatus
                   | "expired" -> ExpiredStatus
                   | "rejected" -> RejectedStatus
                   | "pending" -> PendingStatus
                   | "" ->
                     let remaining =
                       try
                         Lighter_types.parse_json_float
                           (member "remaining_base_amount" order_json)
                       with
                       | _ -> -1.0
                     in
                     let filled =
                       try
                         Lighter_types.parse_json_float
                           (member "filled_base_amount" order_json)
                       with
                       | _ -> 0.0
                     in
                     if remaining = 0.0 && filled > 0.0
                     then FilledStatus
                     else if remaining > 0.0
                     then NewStatus
                     else UnknownStatus "no_status"
                   | s -> UnknownStatus s)
              in
              let is_ask =
                let is_ask_val =
                  try
                    let v = member "is_ask" order_json in
                    if v <> `Null then v else member "isAsk" order_json
                  with
                  | _ -> `Null
                in
                match is_ask_val with
                | `Bool b -> b
                | `Int i -> i <> 0
                | `String s -> String.lowercase_ascii s = "true" || s = "1"
                | _ ->
                  (try
                     let side_str =
                       member "side" order_json |> to_string |> String.lowercase_ascii
                     in
                     side_str = "sell" || side_str = "ask"
                   with
                   | _ -> false)
              in
              let side = if is_ask then Sell else Buy in
              let price =
                try Lighter_types.parse_json_float (member "price" order_json) with
                | _ -> 0.0
              in
              let base_amount =
                try
                  Lighter_types.parse_json_float (member "initial_base_amount" order_json)
                with
                | _ ->
                  (try
                     Lighter_types.parse_json_float (member "base_amount" order_json)
                   with
                   | _ -> 0.0)
              in
              let filled_base_amount =
                try
                  Lighter_types.parse_json_float (member "filled_base_amount" order_json)
                with
                | _ -> 0.0
              in
              let remaining = base_amount -. filled_base_amount in
              let avg_price =
                try
                  Lighter_types.parse_json_float (member "avg_fill_price" order_json)
                with
                | _ -> price
              in
              (* Expiry: try ["e"], ["expiry"], then ["order_expiry"]; values > 1e12 are
                 milliseconds, convert to epoch seconds. *)
              let order_expiry =
                let try_field key =
                  try
                    let v = member key order_json in
                    if v <> `Null
                    then (
                      let raw = Lighter_types.parse_json_float v in
                      (* Values > 1e12 are milliseconds; convert to seconds *)
                      if raw > 1e12 then Some (raw /. 1000.0) else Some raw)
                    else None
                  with
                  | _ -> None
                in
                match try_field "e" with
                | Some _ as v -> v
                | None ->
                  (match try_field "expiry" with
                   | Some _ as v -> v
                   | None -> try_field "order_expiry")
              in
              let store = get_symbol_store symbol in
              let is_amended =
                try member "is_amended" order_json |> to_bool with
                | _ -> false
              in
              let now = Unix.gettimeofday () in
              (* When the exchange order_index differs from the client-id key, drop the
                 stale client-id-keyed entry so tracking does not diverge or
                 double-report. *)
              let client_order_id =
                try member "client_order_id" order_json |> to_string with
                | _ -> ""
              in
              (* Lighter's first update for a fresh order does not always echo
                 [client_order_id]. The optimistic copy then stays keyed by our client
                 index beside the venue id, the engine sees two resting orders for one
                 kind and cancels one - a cancel/replace loop. Adopt the copy when exactly
                 one matches on side, size and price. *)
              let adopted_client_id =
                if client_order_id <> ""
                then client_order_id
                else (
                  let candidates = ref [] in
                  Mutex.lock store.orders_mutex;
                  (try
                     Hashtbl.iter
                       (fun id (o : open_order) ->
                         if (not (String.equal id order_id))
                            && o.side = side
                            && o.order_status = NewStatus
                            && Float.abs (o.order_qty -. base_amount) <= 1e-9
                            && (match o.limit_price with
                                | Some p ->
                                  Float.abs (p -. price) <= 1e-9 *. Float.max 1.0 price
                                | None -> false)
                            &&
                            match o.cl_ord_id with
                            | Some c -> String.equal c o.order_id
                            | None -> false
                         then candidates := (id, o) :: !candidates)
                       store.open_orders
                   with
                   | _ -> ());
                  Mutex.unlock store.orders_mutex;
                  match !candidates with
                  | [ (id, _) ] -> id
                  | _ -> "")
              in
              let cl_ord_id =
                if adopted_client_id <> "" then Some adopted_client_id else None
              in
              if adopted_client_id <> "" && adopted_client_id <> order_id
              then (
                Mutex.lock store.orders_mutex;
                let had_stale = Hashtbl.mem store.open_orders adopted_client_id in
                Hashtbl.remove store.open_orders adopted_client_id;
                if had_stale then note_change store adopted_client_id None;
                Mutex.unlock store.orders_mutex;
                if had_stale
                then (
                  Mutex.lock initialization_mutex;
                  retire_from_order_to_symbol adopted_client_id;
                  Mutex.unlock initialization_mutex;
                  Logging.info_f
                    ~section
                    "Replaced local order %s with exchange order %s [%s]"
                    adopted_client_id
                    order_id
                    symbol));
              (* Carry the local userref forward when the venue omitted
                 client_order_id and we adopted the optimistic copy. Transfer the lookup
                 to the venue order id so later deltas retain attribution too. *)
              let adopted_userref =
                if adopted_client_id <> ""
                then (
                  transfer_order_attributes
                    ~from_id:adopted_client_id
                    ~to_id:order_id;
                  match lookup_userref adopted_client_id with
                  | Some u ->
                    register_userref ~client_order_id:order_id ~userref:u;
                    Some u
                  | None -> lookup_userref order_id)
                else None
              in
              let event : execution_event =
                { order_id
                ; symbol
                ; order_status
                ; limit_price = Some price
                ; side
                ; order_qty = base_amount
                ; cum_qty = filled_base_amount
                ; avg_price
                ; timestamp = now
                ; is_amended
                ; cl_ord_id
                ; user_ref =
                    (match
                       try member "order_userref" order_json |> to_int with
                       | _ -> 0
                     with
                     | 0 ->
                       (match adopted_userref with
                        | Some _ as u -> u
                        | None ->
                          (match
                             List.find_map
                               (fun key ->
                                 if String.equal key ""
                                 then None
                                 else lookup_userref key)
                               [ client_order_id; adopted_client_id; order_id ]
                           with
                           | Some _ as u -> u
                           | None -> lookup_userref client_order_id))
                     | n -> Some n)
                ; reduce_only = parse_reduce_only order_json
                }
              in
              let is_terminal_status =
                match order_status with
                | FilledStatus | CanceledStatus | RejectedStatus | ExpiredStatus -> true
                | _ -> false
              in
              (* Publish every execution increment as it lands. Publishing only at the
                 terminal status loses the filled part of an order that is then cancelled
                 and hides a live partial entirely. The increment is taken before the
                 update, because a terminal update forgets the announced quantity. *)
              let announced =
                take_fill_increment ~order_id ~cum_qty:filled_base_amount
              in
              update_orders_internal store event;
              (match announced with
               | None -> ()
               | Some amount ->
                 let fill_value = amount *. avg_price in
                 let maker_fee_rate =
                   match Dio_exchange.Exchange_intf.Registry.get "lighter" with
                   | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
                     (match Ex.get_fees ~symbol with
                      | Some f, _ -> f
                      | _ -> 0.0)
                   | None -> 0.0
                 in
                 let fee = fill_value *. maker_fee_rate in
                 let intent =
                   fill_intent ~symbol ~is_ask ~reduce_only:(parse_reduce_only order_json)
                 in
                 (* Lighter reports no per-fill PnL; price the close off the venue's entry
                    basis. *)
                 let realized_pnl =
                   let coin = Lighter_types.base_coin symbol in
                   match intent with
                   | "close_long" ->
                     Lighter_positions.close_pnl
                       ~coin
                       ~price:avg_price
                       ~amount
                       ~closing:"long"
                   | "close_short" ->
                     Lighter_positions.close_pnl
                       ~coin
                       ~price:avg_price
                       ~amount
                       ~closing:"short"
                   | _ -> None
                 in
                 Concurrency.Fill_event_bus.publish_fill
                   { venue = "lighter"
                   ; symbol
                   ; side = (if is_ask then "sell" else "buy")
                   ; amount
                   ; fill_price = avg_price
                   ; value = fill_value
                   ; fee
                   ; timestamp = Unix.gettimeofday ()
                   ; order_id
                   ; trade_id = Printf.sprintf "%s:%.9f" order_id filled_base_amount
                   ; market = "perp"
                   ; intent
                   ; strategy = "carry"
                   ; realized_pnl
                   ; note = None
                   };
                 (* Trigger a REST balance refresh after fills. The WS balance channel
                    often lags, especially for unified account USDC collateral. Without
                    this, the strategy may see stale 0.00 quote balance and be unable to
                    place new orders. *)
                 Lighter_balances.request_balance_refresh ());
              (* Re-stamp expiry on the stored order; delta updates omit it. *)
              (match order_expiry with
               | Some exp when not is_terminal_status ->
                 Mutex.lock store.orders_mutex;
                 (match Hashtbl.find_opt store.open_orders event.order_id with
                  | Some o ->
                    Hashtbl.replace
                      store.open_orders
                      event.order_id
                      { o with order_expiry = Some exp }
                  | None -> ());
                 Mutex.unlock store.orders_mutex
               | _ -> ());
              (match order_status with
               | FilledStatus ->
                 Logging.info_f
                   ~section
                   "Order FILLED: %s [%s] %.8f @ %.2f"
                   order_id
                   symbol
                   base_amount
                   price;
                 (* The increment was published above, before the status branch. *)
                 ()
               | CanceledStatus ->
                 Logging.info_f
                   ~section
                   "Order CANCELED: %s [%s] %.8f @ %.2f"
                   order_id
                   symbol
                   base_amount
                   price
               | NewStatus ->
                 Logging.debug_f
                   ~section
                   "Order ACTIVE: %s [%s] %.8f @ %.2f remaining=%.8f"
                   order_id
                   symbol
                   base_amount
                   price
                   remaining
               | PartiallyFilledStatus ->
                 Logging.info_f
                   ~section
                   "Order PARTIAL: %s [%s] filled=%.8f/%.8f"
                   order_id
                   symbol
                   filled_base_amount
                   base_amount
               | _ -> ())
            | _ -> ()
          with
          | exn ->
            Logging.warn_f
              ~section
              "Failed to parse order entry: %s"
              (Printexc.to_string exn))
        orders)
  with
  | exn ->
    Logging.error_f
      ~section
      "Failed to process account orders update: %s"
      (Printexc.to_string exn);
    (* Even a failed/unparseable update marks the snapshot done so downstream components
       do not wait on readiness forever. *)
    set_startup_snapshot_done ()
;;

(** A cached order missing from a snapshot is cancelled only after a later snapshot omits
    it too, at least this far apart. One transient or partial REST response must not drop
    live tracking. *)
let missing_confirmation_s = 30.0

(** Hook installed by the venue adapter so a confirmed miss is also cancelled at the
    venue. Dropping local tracking alone would leave a live order the engine believes is
    gone: it can still fill, and a reduce-only close left behind blocks every replacement
    with a position-larger-than-room rejection. *)
let venue_cancel_hook : (string -> string -> unit) ref = ref (fun _ _ -> ())

let set_venue_cancel_hook f = venue_cancel_hook := f

(** Consecutive reconcile passes, per symbol, that dropped orders the venue stopped
    reporting. One drop is a lost event; two in a row means placements are being accepted
    locally but are not resting, which is an error rather than a reconcile detail. *)
let stale_streaks : (string, int) Hashtbl.t = Hashtbl.create 16

let stale_streaks_mutex = Mutex.create ()

let note_stale_pass ~symbol ~dropped =
  Mutex.lock stale_streaks_mutex;
  let streak =
    if dropped = 0
    then 0
    else (Hashtbl.find_opt stale_streaks symbol |> Option.value ~default:0) + 1
  in
  Hashtbl.replace stale_streaks symbol streak;
  Mutex.unlock stale_streaks_mutex;
  streak
;;

(** Reconciles local open orders against a full snapshot: ingests it, then confirms and
    emits [CanceledStatus] for tracked orders the venue has stopped reporting. [since] is
    the time the request started; orders updated after it are not treated as missing.
    [now] exists so the confirmation window is testable. *)
let handle_snapshot ?now ~since json =
  Logging.debug_f ~section "Processing Lighter execution snapshot...";
  process_account_orders_update json;
  let open Yojson.Safe.Util in
  let try_key key =
    try
      let v = member key json in
      if v <> `Null then Some v else None
    with
    | _ -> None
  in
  let orders_json =
    match try_key "account_all_orders" with
    | Some v -> Some v
    | None ->
      (match try_key "orders" with
       | Some v -> Some v
       | None -> try_key "data")
  in
  match orders_json with
  | Some ((`Assoc _ | `List _) as orders_json) ->
    let now = Option.value now ~default:(Unix.gettimeofday ()) in
    let snapshot_order_ids = Hashtbl.create 32 in
    (try
       let orders =
         match orders_json with
         | `Assoc pairs ->
           List.concat_map
             (fun (_, v) ->
               match v with
               | `Assoc _ -> [ v ]
               | `List items -> items
               | _ -> [])
             pairs
         | `List items -> items
         | _ -> []
       in
       List.iter
         (fun order_json ->
           try
             match order_json with
             | `Assoc _ ->
               let order_index = member "order_index" order_json in
               let order_id =
                 match order_index with
                 | `String s -> s
                 | `Int i -> string_of_int i
                 | _ -> Lighter_types.parse_json_int64 order_index |> Int64.to_string
               in
               Hashtbl.replace snapshot_order_ids order_id ()
             | _ -> ()
           with
           | _ -> ())
         orders
     with
     | exn ->
       Logging.warn_f
         ~section
         "Failed to extract IDs for reconcile: %s"
         (Printexc.to_string exn));
    (* First miss arms the order; a later miss confirms the cancel. *)
    let stale_orders = ref [] in
    Mutex.lock initialization_mutex;
    let all_symbols =
      Ds.Cow_table.fold (fun symbol _ acc -> symbol :: acc) stores ~init:[]
    in
    Mutex.unlock initialization_mutex;
    List.iter
      (fun symbol ->
        let store = get_symbol_store symbol in
        Mutex.lock store.orders_mutex;
        Fun.protect
          ~finally:(fun () -> Mutex.unlock store.orders_mutex)
          (fun () ->
            Hashtbl.iter
              (fun order_id (cached_order : open_order) ->
                if Hashtbl.mem snapshot_order_ids order_id
                then Hashtbl.remove store.missing_since order_id
                else if cached_order.last_updated < since
                then (
                  match Hashtbl.find_opt store.missing_since order_id with
                  | None -> Hashtbl.replace store.missing_since order_id now
                  | Some first_missing ->
                    if now -. first_missing >= missing_confirmation_s
                    then (
                      Hashtbl.remove store.missing_since order_id;
                      stale_orders := (symbol, store, cached_order) :: !stale_orders)))
              store.open_orders))
      all_symbols;
    List.iter
      (fun (symbol, store, (cached_order : open_order)) ->
        let event : execution_event =
          { order_id = cached_order.order_id
          ; symbol
          ; order_status = CanceledStatus
          ; limit_price = cached_order.limit_price
          ; side = cached_order.side
          ; order_qty = cached_order.order_qty
          ; cum_qty = cached_order.cum_qty
          ; avg_price = cached_order.avg_price
          ; timestamp = Unix.gettimeofday ()
          ; is_amended = false
          ; cl_ord_id = cached_order.cl_ord_id
          ; user_ref = cached_order.order_userref
          ; reduce_only = cached_order.order_reduce_only
          }
        in
        (* The snapshot is only evidence: a partial one leaves the order live, and an
           orphaned reduce-only close blocks every replacement for that position. *)
        !venue_cancel_hook symbol cached_order.order_id;
        update_orders_internal store event;
        Logging.info_f
          ~section
          "Reconciled stale order: emitted CanceledStatus for %s [%s]"
          cached_order.order_id
          symbol)
      !stale_orders;
    let dropped_by_symbol = Hashtbl.create 8 in
    List.iter
      (fun (symbol, _, _) ->
        let n = Hashtbl.find_opt dropped_by_symbol symbol |> Option.value ~default:0 in
        Hashtbl.replace dropped_by_symbol symbol (n + 1))
      !stale_orders;
    List.iter
      (fun symbol ->
        let dropped =
          Hashtbl.find_opt dropped_by_symbol symbol |> Option.value ~default:0
        in
        let streak = note_stale_pass ~symbol ~dropped in
        if streak >= 2
        then
          Logging.error_f
            ~section
            "Reconcile dropped orders on %s in %d consecutive passes: placements are \
             accepted locally but are not resting on the venue"
            symbol
            streak)
      all_symbols;
    if !stale_orders <> []
    then
      Logging.info_f
        ~section
        "Reconciled open orders: removed %d stale orders not present in snapshot"
        (List.length !stale_orders)
  | None | Some _ ->
    Logging.warn_f ~section "Snapshot has no orders list - keeping tracked orders"
;;

(** Removes open orders untouched for over 24h and purges orphaned entries from the global
    index and its FIFO queue. *)
let cleanup_stale_orders () =
  let now = Unix.gettimeofday () in
  let stale_threshold = 24.0 *. 3600.0 in
  Mutex.lock initialization_mutex;
  let all_symbols =
    Ds.Cow_table.fold (fun symbol _ acc -> symbol :: acc) stores ~init:[]
  in
  Mutex.unlock initialization_mutex;
  List.iter
    (fun symbol ->
      let store = get_symbol_store symbol in
      let stale = ref [] in
      Mutex.lock store.orders_mutex;
      Fun.protect
        ~finally:(fun () -> Mutex.unlock store.orders_mutex)
        (fun () ->
          Hashtbl.iter
            (fun order_id (order : open_order) ->
              if now -. order.last_updated > stale_threshold
              then stale := order_id :: !stale)
            store.open_orders;
          List.iter
            (fun oid ->
              Hashtbl.remove store.open_orders oid;
              note_change store oid None;
              Mutex.lock initialization_mutex;
              Fun.protect
                ~finally:(fun () -> Mutex.unlock initialization_mutex)
                (fun () -> retire_from_order_to_symbol oid))
            !stale;
          if !stale <> [] then publish_open_orders_cache store);
      if !stale <> []
      then
        Logging.info_f
          ~section
          "Cleaned %d stale orders for %s"
          (List.length !stale)
          symbol)
    all_symbols;
  (* Out-of-band retirements leave superseded records in the eviction queue; drop them,
     preserving eviction order. *)
  Mutex.lock initialization_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock initialization_mutex)
    (fun () -> ignore (Concurrency.Fifo_index.trim_queue order_to_symbol))
;;

let request_cleanup () =
  Lwt.async (fun () ->
    Lwt.catch
      (fun () ->
        Logging.debug_f ~section "Running Lighter executions cleanup (requested)";
        cleanup_stale_orders ();
        Lwt.return_unit)
      (fun exn ->
        Logging.error_f
          ~section
          "Failed immediate cleanup task: %s"
          (Printexc.to_string exn);
        Lwt.return_unit))
;;

let periodic_tasks_started = Atomic.make false

let start_periodic_tasks () =
  if not (Atomic.exchange periodic_tasks_started true)
  then
    ignore
      (Concurrency.Lwt_util.run_periodic
         ~interval:120.0
         ~stop:(fun () -> false)
         (fun () ->
           Lwt.catch
             (fun () ->
               Logging.debug_f
                 ~section
                 "Running Lighter executions cleanup (120s fallback)";
               cleanup_stale_orders ();
               Lwt.return_unit)
             (fun exn ->
               Logging.error_f
                 ~section
                 "Lighter executions cleanup task crashed: %s"
                 (Printexc.to_string exn);
               Lwt.return_unit)))
;;

(** Snapshot of all open orders across symbols; callers filter by expiry. *)
let get_all_open_orders_with_expiry () =
  Mutex.lock initialization_mutex;
  let all_symbols =
    Fun.protect
      ~finally:(fun () -> Mutex.unlock initialization_mutex)
      (fun () -> Ds.Cow_table.fold (fun symbol _ acc -> symbol :: acc) stores ~init:[])
  in
  let result = ref [] in
  List.iter
    (fun symbol ->
      let store = get_symbol_store symbol in
      Mutex.lock store.orders_mutex;
      Fun.protect
        ~finally:(fun () -> Mutex.unlock store.orders_mutex)
        (fun () ->
          Hashtbl.iter
            (fun _order_id (order : open_order) -> result := order :: !result)
            store.open_orders))
    all_symbols;
  !result
;;

let initialize symbols =
  start_periodic_tasks ();
  Logging.info_f
    ~section
    "Initializing Lighter executions feed for %d symbols"
    (List.length symbols);
  List.iter
    (fun symbol ->
      let _ = get_symbol_store symbol in
      Logging.debug_f ~section "Created Lighter execution store for %s" symbol)
    symbols
;;
