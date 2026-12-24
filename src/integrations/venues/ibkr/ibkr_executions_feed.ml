(** Order status and execution tracking from orderStatus, openOrder, and execDetails. TWS
    streams these automatically for orders placed by this client; no explicit subscription
    is required.

    Startup: requests an open-order snapshot via reqOpenOrders to prime state. *)

let section = "ibkr_executions"

module RingBuffer = Concurrency.Ring_buffer.RingBuffer

(** Execution event: a fill (partial or full) or an order status transition. *)
type execution_event =
  { order_id : string
  ; symbol : string
  ; side : string (** Normalized to "BUY" or "SELL". *)
  ; status : Ibkr_types.tws_order_status
  ; filled_qty : float
  ; remaining_qty : float
  ; avg_fill_price : float
  ; last_fill_price : float
  ; last_fill_qty : float
  ; timestamp : float
  }

(** Live state of one open order at IBKR. *)
type open_order =
  { oo_order_id : string
  ; oo_symbol : string
  ; oo_side : string
  ; oo_qty : float
  ; oo_filled_qty : float
  ; oo_remaining_qty : float
  ; oo_limit_price : float option
  ; oo_status : Ibkr_types.tws_order_status
  ; oo_last_updated : float
  }

(** Per-symbol storage: event ring buffer, open-order table, atomic snapshot cache,
    readiness flag, and mutex. *)
type symbol_store =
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
  }

let symbol_stores = Ds.Cow_table.create ~shard_count:32 ()
let initialization_mutex = Mutex.create ()
let ready_condition = Lwt_condition.create ()

(** Order id -> symbol map used to route execution messages.

    Was a [Hashtbl] behind one module-wide mutex, taken on every lookup — and a lookup
    runs per execution message, putting a process-wide lock on the fill path. The key is a
    venue-assigned integer, so it is indexed and needs no lock (see [Ds.Id_table]). *)
let order_to_symbol : string Ds.Id_table.t = Ds.Id_table.create ()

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
          { events_buffer =
              RingBuffer.create Ibkr_types.default_ring_buffer_size_executions
          ; open_orders = Hashtbl.create 16
          ; open_orders_cache = Atomic.make []
          ; ready = Atomic.make false
          ; orders_mutex = Mutex.create ()
          ; changes = Atomic.make []
          ; changes_overflow = Atomic.make false
          }
        in
        Ds.Cow_table.set symbol_stores symbol s;
        s
    in
    Mutex.unlock initialization_mutex;
    store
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
    a removal. IBKR carries no userref, so it is always [None]. [overflow] (or a missing
    store) means the caller must do a full rescan. *)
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
                ( o.oo_limit_price
                , o.oo_remaining_qty
                , String.lowercase_ascii o.oo_side
                , None )
            | None -> None
          in
          id, snap)
        changes
    , overflow )
  | None -> [], true
;;

let notify_ready store =
  if not (Atomic.get store.ready)
  then (
    Atomic.set store.ready true;
    try Lwt_condition.broadcast ready_condition () with
    | _ -> ())
;;

(** Maps [order_id] to [symbol] (mutex-guarded). *)
let register_order ~order_id ~symbol = Ds.Id_table.set order_to_symbol order_id symbol

(** Symbol for [order_id], or [None]. *)
let resolve_symbol order_id = Ds.Id_table.find_opt order_to_symbol order_id

(** Removes [order_id] from the map; call when the order reaches a terminal state so
    long-running processes do not leak entries. *)
let unregister_order ~order_id = Ds.Id_table.remove order_to_symbol order_id

(** Applies an execution event to the tracked open-order state: removes terminal or fully
    filled orders, otherwise updates fill quantities. *)
let update_open_orders symbol (event : execution_event) =
  let store = get_symbol_store symbol in
  Mutex.lock store.orders_mutex;
  let existing = Hashtbl.find_opt store.open_orders event.order_id in
  (* An execution report carries the cumulative filled quantity but no remaining, so
     derive the remainder from the tracked order. Treating every such report as a full
     fill deleted a partially filled order, which then lost its side: later orderStatus
     updates had no open order to read and defaulted a sell to BUY. *)
  let remaining_qty =
    match existing with
    | Some oo when event.remaining_qty <= 0.0 && oo.oo_qty > event.filled_qty ->
      oo.oo_qty -. event.filled_qty
    | _ -> event.remaining_qty
  in
  let is_terminal =
    match event.status with
    | Ibkr_types.Filled -> remaining_qty <= 0.0
    | Cancelled | Inactive | ApiCancelled -> true
    | PreSubmitted | Submitted | PartiallyFilled | ApiPending | Unknown_status _ -> false
  in
  if is_terminal
  then (
    Hashtbl.remove store.open_orders event.order_id;
    note_change store event.order_id None;
    (* Drop the id from the global id->symbol index so long-running processes do not
       accumulate stale entries. *)
    try unregister_order ~order_id:(int_of_string event.order_id) with
    | _ -> ())
  else (
    let limit_price =
      match existing with
      | Some oo -> oo.oo_limit_price
      | None -> None
    in
    (* A status that carries no side keeps the tracked one instead of flipping the order
       to the BUY default. *)
    let side =
      if String.equal event.side ""
      then (
        match existing with
        | Some oo -> oo.oo_side
        | None -> "BUY")
      else event.side
    in
    let status =
      match event.status with
      | Ibkr_types.Filled -> Ibkr_types.PartiallyFilled
      | s -> s
    in
    Hashtbl.replace
      store.open_orders
      event.order_id
      { oo_order_id = event.order_id
      ; oo_symbol = symbol
      ; oo_side = side
      ; oo_qty = event.filled_qty +. remaining_qty
      ; oo_filled_qty = event.filled_qty
      ; oo_remaining_qty = remaining_qty
      ; oo_limit_price = limit_price
      ; oo_status = status
      ; oo_last_updated = event.timestamp
      };
    note_change
      store
      event.order_id
      (Some (Hashtbl.find store.open_orders event.order_id)));
  publish_open_orders_cache store;
  Mutex.unlock store.orders_mutex;
  RingBuffer.write store.events_buffer event;
  notify_ready store;
  Concurrency.Exchange_wakeup.signal ~symbol;
  Concurrency.Oracle_wakeup.notify_exec ()
;;

let normalize_side side =
  let s = String.uppercase_ascii (String.trim side) in
  if String.equal s "BOT" || String.equal s "BUY" then "BUY" else "SELL"
;;

let publish_fill_event
  ~symbol
  ~side
  ~amount
  ~fill_price
  ~order_id
  ~trade_id
  =
  if amount > 0.0
     && Float.is_finite amount
     && fill_price > 0.0
     && Float.is_finite fill_price
  then (
    let fill_value = amount *. fill_price in
    let fee_rate =
      match Dio_exchange.Exchange_intf.Registry.get "ibkr" with
      | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
        (match Ex.get_fees ~symbol with
         | Some f, _ -> f
         | _ -> 0.0)
      | None -> 0.0
    in
    let fee = fill_value *. fee_rate in
    let side_str = if String.equal side "BUY" then "buy" else "sell" in
    Concurrency.Fill_event_bus.publish_fill
      { venue = "ibkr"
      ; symbol
      ; side = side_str
      ; amount
      ; fill_price
      ; value = fill_value
      ; fee
      ; timestamp = Unix.gettimeofday ()
      ; order_id
      ; trade_id
      ; market = "equity"
      ; intent = (if String.equal side_str "buy" then "buy_equity" else "sell_equity")
      ; strategy = "grid"
      ; realized_pnl = None
      ; note = None
      })
;;

(* IBKR commonly delivers execDetails before the terminal orderStatus. Publish the fill
   from whichever arrives first and dedupe by cumulative executed quantity (plus execId),
   bounded so long-running processes do not retain every historical order id. *)
let fill_publish_mutex = Mutex.create ()
let published_cum : (string, float) Hashtbl.t = Hashtbl.create 256
let published_exec_ids : (string, unit) Hashtbl.t = Hashtbl.create 1024
let max_fill_dedupe_entries = 65536

let prune_fill_dedupe () =
  if Hashtbl.length published_cum > max_fill_dedupe_entries
  then Hashtbl.reset published_cum;
  if Hashtbl.length published_exec_ids > max_fill_dedupe_entries
  then Hashtbl.reset published_exec_ids
;;

let record_execution_fill_delta ~order_id ~exec_id ~shares ~cum_qty =
  Mutex.lock fill_publish_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock fill_publish_mutex)
    (fun () ->
      let seen =
        if String.equal exec_id ""
        then false
        else Hashtbl.mem published_exec_ids exec_id
      in
      if seen
      then None
      else (
        if not (String.equal exec_id "") then Hashtbl.replace published_exec_ids exec_id ();
        let prev = Option.value (Hashtbl.find_opt published_cum order_id) ~default:0.0 in
        let new_cum =
          if cum_qty > prev
          then cum_qty
          else if cum_qty > 0.0
          then prev
          else prev +. max 0.0 shares
        in
        let delta = new_cum -. prev in
        if delta > 1e-12
        then (
          Hashtbl.replace published_cum order_id new_cum;
          prune_fill_dedupe ();
          Some delta)
        else None))
;;

let record_terminal_fill_delta ~order_id ~filled =
  Mutex.lock fill_publish_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock fill_publish_mutex)
    (fun () ->
      let prev = Option.value (Hashtbl.find_opt published_cum order_id) ~default:0.0 in
      let delta = filled -. prev in
      if delta > 1e-12 && Float.is_finite delta
      then (
        Hashtbl.replace published_cum order_id filled;
        prune_fill_dedupe ();
        Some delta)
      else None)
;;

(** orderStatus handler. Fields: orderId, status, filled, remaining, avgFillPrice, permId,
    parentId, lastFillPrice, clientId, whyHeld. *)
let handle_order_status fields =
  let order_id, fields = Ibkr_codec.read_int fields in
  let status_str, fields = Ibkr_codec.read_string fields in
  let filled, fields = Ibkr_codec.read_float fields in
  let remaining, fields = Ibkr_codec.read_float fields in
  let avg_fill_price, fields = Ibkr_codec.read_float fields in
  let _perm_id, fields = Ibkr_codec.read_int fields in
  let _parent_id, fields = Ibkr_codec.read_int fields in
  let last_fill_price, fields = Ibkr_codec.read_float fields in
  let _client_id, fields = Ibkr_codec.read_int fields in
  let _why_held, _fields = Ibkr_codec.read_string fields in
  let status = Ibkr_types.parse_tws_order_status status_str in
  match resolve_symbol order_id with
  | Some symbol ->
    let event =
      { order_id = string_of_int order_id
      ; symbol
      ; side =
          "" (* orderStatus carries no side; filled from the cached open order below. *)
      ; status
      ; filled_qty = filled
      ; remaining_qty = remaining
      ; avg_fill_price
      ; last_fill_price
      ; last_fill_qty = 0.0 (* no per-fill quantity in orderStatus *)
      ; timestamp = Unix.gettimeofday ()
      }
    in
    let store = get_symbol_store symbol in
    Mutex.lock store.orders_mutex;
    let side =
      match Hashtbl.find_opt store.open_orders (string_of_int order_id) with
      | Some oo -> oo.oo_side
      | None -> "BUY"
    in
    Mutex.unlock store.orders_mutex;
    let event = { event with side } in
    update_open_orders symbol event;
    Logging.info_f
      ~section
      "Order %d [%s]: %s filled=%.2f remaining=%.2f avgPrice=%.4f"
      order_id
      symbol
      status_str
      filled
      remaining
      avg_fill_price;
    if status = Ibkr_types.Filled
    then (
      (* If execDetails already published part/all of this order, publish only the
         remaining cumulative quantity; if execDetails arrives later it will see the
         updated cumulative mark and stay quiet. *)
      let order_id_str = string_of_int order_id in
      match record_terminal_fill_delta ~order_id:order_id_str ~filled with
      | None -> ()
      | Some delta ->
        publish_fill_event
          ~symbol
          ~side
          ~amount:delta
          ~fill_price:avg_fill_price
          ~order_id:order_id_str
          ~trade_id:(Printf.sprintf "%d:status" order_id))
  | None ->
    Logging.debug_f
      ~section
      "orderStatus for unknown order %d (status=%s)"
      order_id
      status_str
;;

(** openOrder handler. Supplies fields orderStatus lacks (side, limit price, quantity);
    most trailing fields are ignored. *)
let handle_open_order fields =
  let order_id, fields = Ibkr_codec.read_int fields in
  (* Contract fields *)
  let con_id, fields = Ibkr_codec.read_int fields in
  let symbol, fields = Ibkr_codec.read_string fields in
  let _sec_type, fields = Ibkr_codec.read_string fields in
  let _last_trade_date, fields = Ibkr_codec.read_string fields in
  let _strike, fields = Ibkr_codec.read_float fields in
  let _right, fields = Ibkr_codec.read_string fields in
  let _multiplier, fields = Ibkr_codec.read_string fields in
  let _exchange, fields = Ibkr_codec.read_string fields in
  let _currency, fields = Ibkr_codec.read_string fields in
  let _local_symbol, fields = Ibkr_codec.read_string fields in
  let _trading_class, fields = Ibkr_codec.read_string fields in
  (* Order fields *)
  let action, fields = Ibkr_codec.read_string fields in
  let total_qty, fields = Ibkr_codec.read_float fields in
  let order_type, fields = Ibkr_codec.read_string fields in
  let lmt_price, fields = Ibkr_codec.read_float fields in
  let _aux_price, fields = Ibkr_codec.read_float fields in
  let _tif, fields = Ibkr_codec.read_string fields in
  let _oca_group, fields = Ibkr_codec.read_string fields in
  let _account, fields = Ibkr_codec.read_string fields in
  let _open_close, fields = Ibkr_codec.read_string fields in
  let _origin, fields = Ibkr_codec.read_int fields in
  let _order_ref, fields = Ibkr_codec.read_string fields in
  let _client_id, fields = Ibkr_codec.read_int fields in
  let _perm_id, fields = Ibkr_codec.read_int fields in
  let _outside_rth, fields = Ibkr_codec.read_int fields in
  let _hidden, fields = Ibkr_codec.read_int fields in
  let _discretionary_amt, fields = Ibkr_codec.read_float fields in
  let _good_after_time, fields = Ibkr_codec.read_string fields in
  let _deprecated, fields = Ibkr_codec.read_string fields in
  (* Deprecated field, still read to preserve field alignment. *)
  let _fa_group, fields = Ibkr_codec.read_string fields in
  let _fa_method, fields = Ibkr_codec.read_string fields in
  let _fa_percentage, fields = Ibkr_codec.read_string fields in
  let _fa_profile, fields = Ibkr_codec.read_string fields in
  let _model_code, fields = Ibkr_codec.read_string fields in
  let _good_till_date, _fields = Ibkr_codec.read_string fields in
  (* Only a subset of openOrder is needed; stop decoding here. *)
  ignore con_id;
  register_order ~order_id ~symbol;
  let limit_price = if order_type = "LMT" then Some lmt_price else None in
  let store = get_symbol_store symbol in
  Mutex.lock store.orders_mutex;
  let existing = Hashtbl.find_opt store.open_orders (string_of_int order_id) in
  let oo =
    match existing with
    | Some oo ->
      { oo with
        oo_side = action
      ; oo_qty = total_qty
      ; oo_limit_price = limit_price
      ; oo_last_updated = Unix.gettimeofday ()
      }
    | None ->
      { oo_order_id = string_of_int order_id
      ; oo_symbol = symbol
      ; oo_side = action
      ; oo_qty = total_qty
      ; oo_filled_qty = 0.0
      ; oo_remaining_qty = total_qty
      ; oo_limit_price = limit_price
      ; oo_status = Ibkr_types.Submitted
      ; oo_last_updated = Unix.gettimeofday ()
      }
  in
  Hashtbl.replace store.open_orders (string_of_int order_id) oo;
  note_change store (string_of_int order_id) (Some oo);
  publish_open_orders_cache store;
  Mutex.unlock store.orders_mutex;
  Logging.debug_f
    ~section
    "Open order: %d %s %s %.2f @ %s [%s]"
    order_id
    action
    symbol
    total_qty
    (match limit_price with
     | Some p -> Printf.sprintf "%.4f" p
     | None -> "MKT")
    order_type
;;

(** execDetails handler: records a discrete fill. Fields follow the contract block, then
    execId, time, account, exchange, side, shares, price, permId, clientId, liquidation,
    cumQty, avgPrice. *)
let handle_exec_details fields =
  let _req_id, fields = Ibkr_codec.read_int fields in
  let order_id, fields = Ibkr_codec.read_int fields in
  let contract_id, fields = Ibkr_codec.read_int fields in
  let symbol, fields = Ibkr_codec.read_string fields in
  let _sec_type, fields = Ibkr_codec.read_string fields in
  let _expiry, fields = Ibkr_codec.read_string fields in
  let _strike, fields = Ibkr_codec.read_float fields in
  let _right, fields = Ibkr_codec.read_string fields in
  let _multiplier, fields = Ibkr_codec.read_string fields in
  let _exchange, fields = Ibkr_codec.read_string fields in
  let _currency, fields = Ibkr_codec.read_string fields in
  let _local_symbol, fields = Ibkr_codec.read_string fields in
  let _trading_class, fields = Ibkr_codec.read_string fields in
  let exec_id, fields = Ibkr_codec.read_string fields in
  let time, fields = Ibkr_codec.read_string fields in
  let account, fields = Ibkr_codec.read_string fields in
  let exec_exchange, fields = Ibkr_codec.read_string fields in
  let side, fields = Ibkr_codec.read_string fields in
  let shares, fields = Ibkr_codec.read_float fields in
  let price, fields = Ibkr_codec.read_float fields in
  let perm_id, fields = Ibkr_codec.read_int fields in
  let client_id, fields = Ibkr_codec.read_int fields in
  let _liquidation, fields = Ibkr_codec.read_int fields in
  let cum_qty, fields = Ibkr_codec.read_float fields in
  let avg_price, _ = Ibkr_codec.read_float fields in
  Logging.info_f
    ~section
    "Execution details: %s %s %.2f @ %.2f (order_id=%d, exec_id=%s, time=%s, account=%s)"
    side
    symbol
    shares
    price
    perm_id
    exec_id
    time
    account;
  (* [execDetails] belongs to the same order the open-order table tracks: the IB order
     id. Keying it by permId left the real entry in place and inserted a phantom one. The
     permId is only a last resort for a malformed frame with no order id, and is neither
     indexed nor retained: permIds are large sparse integers, so a permId-keyed table
     would allocate a directory sized by the id, not by the number of orders. *)
  let order_id = if order_id > 0 then order_id else perm_id in
  let order_id_str = string_of_int order_id in
  let normalized_side = normalize_side side in
  let effective_filled = if cum_qty > 0.0 then cum_qty else Float.max 0.0 shares in
  let event : execution_event =
    { order_id = order_id_str
    ; symbol
    ; side = normalized_side
    ; status = Ibkr_types.Filled
    ; filled_qty = effective_filled
    ; remaining_qty = 0.0
    ; avg_fill_price = avg_price
    ; last_fill_price = price
    ; last_fill_qty = shares
    ; timestamp = Unix.gettimeofday ()
    }
  in
  update_open_orders symbol event;
  (* Publish the execution before any later orderStatus can remove the order->symbol
     mapping. The cumulative/execId dedupe keeps the terminal orderStatus from
     publishing the same fill a second time. *)
  (match record_execution_fill_delta ~order_id:order_id_str ~exec_id ~shares ~cum_qty with
   | None -> ()
   | Some delta ->
     let fill_price = if price > 0.0 then price else avg_price in
     publish_fill_event
       ~symbol
       ~side:normalized_side
       ~amount:delta
       ~fill_price
       ~order_id:order_id_str
       ~trade_id:(if String.equal exec_id "" then order_id_str else exec_id));
  let execution : Ibkr_types.execution =
    { exec_id
    ; exec_order_id = order_id
    ; exec_symbol = symbol
    ; exec_side = side
    ; exec_qty = shares
    ; exec_price = price
    ; exec_time = time
    ; exec_account = account
    ; exec_exchange
    }
  in
  let _ = execution in
  let _ = client_id in
  let _ = contract_id in
  ()
;;

(** Registers the orderStatus/openOrder/execDetails handlers with the dispatcher. *)
let register_handlers () =
  Ibkr_dispatcher.register_handler
    ~msg_id:Ibkr_types.msg_in_order_status
    ~handler:handle_order_status;
  Ibkr_dispatcher.register_handler
    ~msg_id:Ibkr_types.msg_in_open_order
    ~handler:handle_open_order;
  Ibkr_dispatcher.register_handler
    ~msg_id:Ibkr_types.msg_in_execution_data
    ~handler:handle_exec_details
;;

(** Requests an execution history snapshot. Unused by the startup sequence (open orders
    are requested instead); retained for manual fill replay. *)
let request_executions conn =
  Logging.info ~section "Requesting execution history snapshot";
  Ibkr_connection.send
    conn
    [ string_of_int Ibkr_types.msg_req_executions
    ; "1" (* version *)
    ; "1" (* reqId *)
    ; "" (* clientId *)
    ; "" (* acctCode *)
    ; "" (* time *)
    ; "" (* symbol *)
    ; "" (* secType *)
    ; "" (* exchange *)
    ; "" (* side *)
    ]
;;

(** Sends reqOpenOrders; TWS replies with a snapshot of active orders followed by
    openOrderEnd. *)
let request_open_orders conn =
  Logging.info ~section "Requesting open orders snapshot";
  Ibkr_connection.send
    conn
    [ string_of_int Ibkr_types.msg_req_open_orders; "1" (* version *) ]
;;

(* ---- Public Mutators and Accessors ---- *)

(** Return all symbols that have initialized execution stores. *)
let get_all_symbols () =
  Mutex.lock initialization_mutex;
  let symbols =
    Ds.Cow_table.fold (fun symbol _ acc -> symbol :: acc) symbol_stores ~init:[]
  in
  Mutex.unlock initialization_mutex;
  symbols
;;

(** Lock-free read of all open orders for a symbol from the atomic cache. *)
let[@inline always] get_open_orders symbol =
  let store = get_symbol_store symbol in
  Atomic.get store.open_orders_cache
;;

(** Lock-free read of a single open order by ID from the atomic cache. *)
let[@inline always] get_open_order symbol order_id =
  let store = get_symbol_store symbol in
  let orders = Atomic.get store.open_orders_cache in
  List.find_opt (fun (o : open_order) -> o.oo_order_id = order_id) orders
;;

(** Lock-free fold over open orders from the atomic cache. *)
let[@inline always] fold_open_orders symbol ~init ~f =
  let store = get_symbol_store symbol in
  let snapshot = Atomic.get store.open_orders_cache in
  List.fold_left (fun acc order -> f acc order) init snapshot
;;

let[@inline always] read_execution_events symbol last_pos =
  let store = get_symbol_store symbol in
  RingBuffer.read_since store.events_buffer last_pos
;;

let[@inline always] iter_execution_events symbol last_pos f =
  let store = get_symbol_store symbol in
  RingBuffer.iter_since store.events_buffer last_pos f
;;

let[@inline always] get_current_position symbol =
  let store = get_symbol_store symbol in
  RingBuffer.get_position store.events_buffer
;;

let[@inline always] get_current_position_fast symbol =
  let store = get_symbol_store symbol in
  fun () -> RingBuffer.get_position store.events_buffer
;;

let[@inline always] has_execution_data symbol =
  let store = get_symbol_store symbol in
  Atomic.get store.ready
;;

let[@inline always] has_execution_data_fast symbol =
  let store = get_symbol_store symbol in
  fun () -> Atomic.get store.ready
;;

(** Marks every initialized symbol store ready. Called on openOrderEnd after the startup
    snapshot, so waiters do not block on symbols with no executions yet. *)
let mark_ready_all () =
  Ds.Cow_table.iter
    (fun symbol store ->
      if not (Atomic.get store.ready)
      then (
        Logging.debug_f
          ~section
          "Marking executions feed ready for %s (snapshot complete)"
          symbol;
        notify_ready store))
    symbol_stores
;;

(** Pre-creates stores for [symbols] and registers handlers. *)
let initialize symbols =
  Logging.info_f
    ~section
    "Initializing executions feed for %d symbols"
    (List.length symbols);
  List.iter
    (fun symbol ->
      let _ = get_symbol_store symbol in
      ())
    symbols;
  register_handlers ();
  Logging.info ~section "Executions feed initialized"
;;
