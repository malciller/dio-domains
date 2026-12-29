(** Exchange interface definition.

    Defines the canonical module signature [S] all exchange backends implement, a shared
    [Types] module for order lifecycle and market data records, and a [Registry] for
    dynamic exchange lookup at runtime. *)

(** Shared types for order management, market data events, and retry configuration. Used
    uniformly across all exchange implementations. *)
module Types = struct
  (** Supported exchanges for type-safe dispatch. *)
  type exchange_id =
    | Hyperliquid
    | Kraken
    | Lighter
    | Ibkr
    | Alpaca
    | Custom of string

  let exchange_of_string = function
    | "hyperliquid" -> Hyperliquid
    | "kraken" -> Kraken
    | "lighter" -> Lighter
    | "ibkr" -> Ibkr
    | "alpaca" -> Alpaca
    | s -> Custom s
  ;;

  let string_of_exchange = function
    | Hyperliquid -> "hyperliquid"
    | Kraken -> "kraken"
    | Lighter -> "lighter"
    | Ibkr -> "ibkr"
    | Alpaca -> "alpaca"
    | Custom s -> s
  ;;

  (** Supported order types. [Other s] captures exchange-specific types not covered by the
      standard variants. *)
  type order_type =
    | Limit
    | Market
    | StopLoss
    | TakeProfit
    | StopLossLimit
    | TakeProfitLimit
    | SettlPosition
    | Other of string

  (** Direction of an order. *)
  type order_side =
    | Buy
    | Sell

  (** Instrument class. Venues classify this at ingest, where the venue coin is known, so
      downstream code never has to infer spot vs perp from a symbol or an order-id
      registry. A perp order can be stored under a spot pair (Hyperliquid keys some perp
      orders by the registered pair), and a spot order can be bare-coin aliased; the
      symbol alone is not authoritative. *)
  type market =
    | Spot
    | Perp

  let string_of_market = function
    | Spot -> "spot"
    | Perp -> "perp"
  ;;

  (** Time-in-force policy governing order lifetime.
      - [GTC]: Good-til-canceled.
      - [IOC]: Immediate-or-cancel; unfilled portion is canceled.
      - [FOK]: Fill-or-kill; entire quantity must fill or order is rejected. *)
  type time_in_force =
    | GTC
    | IOC
    | FOK

  (** Acknowledgment returned after successful order placement. *)
  type add_order_result =
    { order_id : string (** Exchange-assigned order identifier. *)
    ; cl_ord_id : string option (** Client-supplied order identifier, if provided. *)
    ; order_userref : int option (** User reference integer, if provided. *)
    }

  (** Lifecycle states of an order on the exchange. [Unknown s] captures any status string
      not mapped to a known variant. *)
  type order_status =
    | Pending
    | New
    | PartiallyFilled
    | Filled
    | Canceled
    | Expired
    | Rejected
    | Unknown of string

  (** Snapshot of a single open order, including fill progress and optional client
      identifiers. *)
  type open_order =
    { order_id : string (** Exchange-assigned order identifier. *)
    ; symbol : string (** Trading pair symbol. *)
    ; market : market
    (** Instrument class of this order. Authoritative for spot/perp separation even when
        [symbol] is a pair for a perp order (Hyperliquid) or a bare coin for a spot alias. *)
    ; side : order_side (** Buy or sell. *)
    ; qty : float (** Original order quantity. *)
    ; cum_qty : float (** Cumulative filled quantity. *)
    ; remaining_qty : float (** Quantity remaining to be filled. *)
    ; limit_price : float option (** Limit price, if applicable. *)
    ; status : order_status (** Current order lifecycle status. *)
    ; user_ref : int option (** User reference integer, if set. *)
    ; reduce_only : bool option
    (** Venue-side reduce-only flag, or [None] when the venue does not report it. On a
        venue that drops the strategy userref this separates a close from an entry. *)
    ; cl_ord_id : string option (** Client order identifier, if set. *)
    }

  (** Acknowledgment returned after successful order amendment. *)
  type amend_order_result =
    { original_order_id : string (** Identifier of the amended order. *)
    ; new_order_id : string (** Identifier assigned to the replacement order. *)
    ; amend_id : string option (** Exchange-assigned amendment identifier, if any. *)
    ; cl_ord_id : string option (** Client order identifier, if provided. *)
    }

  (** Acknowledgment returned after successful order cancellation. *)
  type cancel_order_result =
    { order_id : string (** Identifier of the canceled order. *)
    ; cl_ord_id : string option (** Client order identifier, if provided. *)
    }

  (** Orderbook depth snapshot with arrays of (price, size) levels. *)
  type orderbook_event =
    { bids : (float * float) array (** Bid levels: (price, size). *)
    ; asks : (float * float) array (** Ask levels: (price, size). *)
    ; timestamp : float (** Unix timestamp of the snapshot. *)
    }

  (** Execution report describing a state change on an order. *)
  type execution_event =
    { order_id : string (** Exchange-assigned order identifier. *)
    ; market : market
    (** Instrument class of the order this execution belongs to, classified by the venue
        adapter where the venue coin is known. Never infer it from [order_id] or a symbol:
        both spot and perp orders can share a store key. *)
    ; order_status : order_status (** Updated order status. *)
    ; limit_price : float option (** Limit price, if applicable. *)
    ; side : order_side (** Buy or sell. *)
    ; remaining_qty : float (** Quantity remaining after this event. *)
    ; filled_qty : float (** Cumulative filled quantity. *)
    ; avg_price : float (** Volume-weighted average fill price. *)
    ; timestamp : float (** Unix timestamp of the execution report. *)
    ; venue_time : float
    (** The venue's own time for this execution report, or 0.0 when the feed knows only
        its own arrival time.

        The capital oracle compares this against the time its balance figure last moved,
        to decide whether the venue has already incorporated that fill or cancel. An
        arrival timestamp cannot answer that question - it is always later than the
        balance update it would be compared against - so feeds that cannot source a venue
        time MUST report 0.0 here rather than substitute a local clock. *)
    ; is_amended : bool
    (** True when this event is an in-place amendment confirmation (Kraken
        exec_type=amended), not a genuine new-order acknowledgment. Domain workers must
        skip handle_order_acknowledged for these. *)
    ; cl_ord_id : string option
    (** Client order id when the venue provides one (Hyperliquid cloid, Lighter
        client_order_id). *)
    ; fee : float option
    (** Venue-reported fee for the execution, in quote currency, when available. *)
    ; is_maker : bool option
    (** True when the venue classifies the fill as maker, false when taker, None when
        the feed cannot tell. Used to charge the correct maker/taker fee in the oracle's
        in-process balance projection. *)
    }

  (** Parameters controlling exponential backoff retry behavior. Canonical definition
      lives in [Error_handling]; re-exported here so exchange module signatures can
      reference [Types.retry_config] without depending on [Error_handling] directly. *)
  type retry_config = Error_handling.retry_config =
    { max_attempts : int (** Maximum number of attempts (including the initial). *)
    ; base_delay_ms : float (** Initial delay between retries, in milliseconds. *)
    ; max_delay_ms : float (** Upper bound on delay between retries, in milliseconds. *)
    ; backoff_factor : float
    (** Multiplicative factor applied to the delay after each attempt. *)
    }

  (* ---- Oracle data-layer types ---- Shared with the capital oracle via [Oracle];
     defined here so venue libraries can implement [Oracle.S] without depending on the
     oracle library. [Oracle_types] aliases these. *)

  (** Historical daily OHLC bar (the oracle's data layer). One bar per session/date. *)
  type bar =
    { date : string (** ISO date (YYYY-MM-DD). *)
    ; open_ : float
    ; high : float
    ; low : float
    ; close : float
    ; volume : float
    }

  (** Calendar semantics of a venue for session accounting.
      - [Crypto]: 24/7 markets; a session is a calendar day.
      - [Equity]: market sessions only (weekdays minus holidays). *)
  type calendar_kind =
    | Crypto
    | Equity

  (* ---- Bar/date helpers ---- Shared with the oracle and external data clients (e.g.
     Yahoo) that must not depend on the oracle library. The oracle's [Oracle_calendar]
     re-exports these. *)

  (** Parse an ISO date (YYYY-MM-DD) into (year, month, day). *)
  let iso_ymd s =
    if String.length s < 10 then invalid_arg ("Exchange_intf.iso_ymd: bad date " ^ s);
    let y = int_of_string (String.sub s 0 4) in
    let m = int_of_string (String.sub s 5 2) in
    let d = int_of_string (String.sub s 8 2) in
    y, m, d
  ;;

  (** Days since 1970-01-01 of a civil (y, m, d) date. Exact integer arithmetic;
      independent of timezone, DST and Unix.mktime. Valid for the proleptic Gregorian
      calendar (all dates here are >= 1970). *)
  let days_from_civil y m d =
    let y = if m <= 2 then y - 1 else y in
    let era = (if y >= 0 then y else y - 399) / 400 in
    let yoe = y - (era * 400) in
    let doy = (((153 * if m > 2 then m - 3 else m + 9) + 2) / 5) + d - 1 in
    let doe = (yoe * 365) + (yoe / 4) - (yoe / 100) + doy in
    (era * 146097) + doe - 719468
  ;;

  (** Inverse of [days_from_civil]: the civil (y, m, d) date of a day count. *)
  let civil_from_days z =
    let z = z + 719468 in
    let era = (if z >= 0 then z else z - 146096) / 146097 in
    let doe = z - (era * 146097) in
    let yoe = (doe - (doe / 1460) + (doe / 36524) - (doe / 146096)) / 365 in
    let y = yoe + (era * 400) in
    let doy = doe - ((365 * yoe) + (yoe / 4) - (yoe / 100)) in
    let mp = ((5 * doy) + 2) / 153 in
    let d = doy - (((153 * mp) + 2) / 5) + 1 in
    let m = if mp < 10 then mp + 3 else mp - 9 in
    (y + if m <= 2 then 1 else 0), m, d
  ;;

  (** ISO date [n] calendar days after [d]. *)
  let add_days d n =
    let y, m, d = iso_ymd d in
    let y, m, d = civil_from_days (days_from_civil y m d + n) in
    Printf.sprintf "%04d-%02d-%02d" y m d
  ;;

  (** Sort bars ascending by ISO date (non-mutating). *)
  let sort_bars (bars : bar array) =
    let arr = Array.copy bars in
    Array.sort (fun a b -> String.compare a.date b.date) arr;
    arr
  ;;

  (** De-duplicate an ascending bar array by date (first occurrence wins). The input must
      already be sorted ascending; the array is copied. *)
  let dedup (bars : bar array) =
    let n = Array.length bars in
    if n = 0
    then bars
    else (
      let out = ref [ bars.(0) ] in
      let prev = ref bars.(0).date in
      Array.iteri
        (fun i b ->
          if i > 0 && b.date <> !prev
          then (
            out := b :: !out;
            prev := b.date))
        bars;
      Array.of_list (List.rev !out))
  ;;
end

(** The per-cycle hot-path contract.

    A trading system advertised as high-frequency must be O(1) per strategy cycle. Every
    accessor here is a lock-free [Atomic] snapshot read (or, for
    {!drain_open_order_changes}, an O(changes) lock-free swap). The strategy cycle may use
    ONLY these exchange reads; any O(open-orders) or hashing/locking accessor belongs in
    {!RECONCILE_READS} and must be reached solely from the cold reconcile path (startup,
    reconnect, or a delta that reported overflow), never per cycle.

    Keep this signature minimal: adding an O(n) or lock-taking accessor here is how the
    hot-path guarantee silently regresses. *)
module type HOT_READS = sig
  (** O(1) lock-free closure for the current book revision. *)
  val get_orderbook_position_fast : symbol:string -> unit -> int

  (** O(1) lock-free closure for top-of-book. *)
  val get_top_of_book_fast
    :  symbol:string
    -> unit
    -> (float * float * float * float) option

  (** O(1) lock-free closure for the execution ring-buffer position. *)
  val get_execution_feed_position_fast : symbol:string -> unit -> int

  (** O(1) lock-free closure: has the execution feed received initial data. *)
  val has_execution_data_fast : symbol:string -> unit -> bool

  (** O(1) lock-free tradeable balance. *)
  val get_tradeable_balance : asset:string -> float

  (** O(1) lock-free closure for tradeable balance. *)
  val get_tradeable_balance_fast : asset:string -> unit -> float

  (** O(1) lock-free closure for the venue-authoritative sellable quantity. *)
  val get_available_balance_fast : asset:string -> unit -> float

  (** O(1) lock-free closure for balance-snapshot age. *)
  val get_balance_age_fast : asset:string -> unit -> float option

  (** O(1) lock-free absolute venue time at which the cached tradeable figure for [asset]
      last changed, or [None] when the venue does not track it. Covers every input to that
      figure - including holds sourced from the open-orders feed on hold-netted venues -
      so a caller can tell whether the venue has incorporated a specific fill or cancel by
      comparing it against the time the event was recorded. Unlike {!get_balance_age_fast}
      it is a timestamp, not an age, so the comparison needs no clock read. *)
  val get_balance_updated_at : asset:string -> float option

  (** O(1) lock-free closure for {!get_balance_updated_at}. *)
  val get_balance_updated_at_fast : asset:string -> unit -> float option

  (** Fire-and-forget refresh of user-channel state for [symbol]: balance and open-orders
      snapshots. Called when the user-event stream was incomplete or a tracked order
      vanished with no terminal event. Must not block; venues with no on-demand snapshot
      implement it as a no-op. *)
  val resync_market_state : symbol:string -> unit -> unit

  (** O(1) atomic open-orders generation ([-1] = treat as always-changed). *)
  val get_open_orders_generation : symbol:string -> int

  (** O(changes), lock-free: drain the per-order delta [(changes, overflow)]. [overflow]
      (or an unsupported venue) is the ONLY condition that licenses a reconcile scan. *)
  val drain_open_order_changes
    :  symbol:string
    -> (string * (float option * float * string * int option) option) list * bool
end

(** The cold reconcile contract: O(open-orders) reads used to rebuild strategy state at
    startup, on reconnect, or when {!HOT_READS.drain_open_order_changes} reports overflow.
    Never invoke these on the steady-state per-cycle path. *)
module type RECONCILE_READS = sig
  (** O(n): look up a single order (allocates the [Types.open_order] record). *)
  val get_open_order : symbol:string -> order_id:string -> Types.open_order option

  (** O(n): all open orders for [symbol]. *)
  val get_open_orders : symbol:string -> Types.open_order list

  (** O(n): all open orders for [asset]'s pairs. *)
  val get_all_orders_for_asset : asset:string -> Types.open_order list

  (** O(n): fold over open orders without the intermediate list. *)
  val fold_open_orders
    :  symbol:string
    -> init:'a
    -> f:('a -> Types.open_order -> 'a)
    -> 'a

  (** O(n): fast-path iteration over open orders (primitive values, no records). *)
  val iter_open_orders_fast
    :  symbol:string
    -> (string -> float -> float -> string -> int option -> unit)
    -> unit
end

(** Module signature every exchange backend satisfies.

    Covers order lifecycle operations (place, amend, cancel), synchronous market data
    accessors backed by ring buffers, position-based event feed consumption, balance
    queries, instrument metadata, and fee retrieval.

    The hot-path reads are grouped in {!HOT_READS} and the cold scans in
    {!RECONCILE_READS}; both are included below so the hot-path contract is explicit. *)
module type S = sig
  include HOT_READS
  include RECONCILE_READS

  (** Human-readable exchange name used as the registry key. *)
  val name : string

  (** Worst-case wall time (seconds) for one place/amend/cancel, including this venue's
      own request timeout and retry backoff. The supervisor derives its dispatch deadline
      from it, so it must cover every legitimate retry of the operation. *)
  val order_budget_s : float

  (** Submit a new order to the exchange.

      Required parameters: [token] (auth), [order_type], [side], [qty], [symbol]. Optional
      parameters control limit pricing, time-in-force, post-only and reduce-only flags,
      user reference, client order id, trigger price, iceberg display quantity, and retry
      behavior.

      Returns [Ok add_order_result] on acceptance or [Error msg] on failure. *)
  val place_order
    :  token:string
    -> order_type:Types.order_type
    -> side:Types.order_side
    -> qty:float
    -> symbol:string
    -> ?limit_price:float
    -> ?time_in_force:Types.time_in_force
    -> ?post_only:bool
    -> ?reduce_only:bool
    -> ?order_userref:int
    -> ?cl_ord_id:string
    -> ?trigger_price:float
    -> ?display_qty:float
    -> ?retry_config:Types.retry_config
    -> unit
    -> (Types.add_order_result, string) result Lwt.t

  (** Amend an existing order (price, quantity, trigger, display qty).

      Requires [token] and [order_id]. All mutable order fields are optional. Returns
      [Ok amend_order_result] on acceptance or [Error msg] on failure. *)
  val amend_order
    :  token:string
    -> order_id:string
    -> ?cl_ord_id:string
    -> ?qty:float
    -> ?limit_price:float
    -> ?post_only:bool
    -> ?reduce_only:bool
    -> ?time_in_force:Types.time_in_force
    -> ?trigger_price:float
    -> ?display_qty:float
    -> ?symbol:string
    -> ?retry_config:Types.retry_config
    -> unit
    -> (Types.amend_order_result, string) result Lwt.t

  (** Cancel one or more orders identified by order id, client order id, or user
      reference. At least one identifier list should be non-empty.

      Returns [Ok cancel_order_result list] or [Error msg]. *)
  val cancel_orders
    :  token:string
    -> ?order_ids:string list
    -> ?cl_ord_ids:string list
    -> ?order_userrefs:int list
    -> ?symbol:string
    -> ?retry_config:Types.retry_config
    -> unit
    -> (Types.cancel_order_result list, string) result Lwt.t

  (* ---- Market data accessors ---- *)

  (** Return top-of-book as [(bid_price, bid_size, ask_price, ask_size)], or [None] if
      orderbook data is unavailable. *)
  val get_top_of_book : symbol:string -> (float * float * float * float) option

  (** Top of book written into [buf] as (bid price, bid size, ask price, ask size),
      returning false when the venue has no quote. The tuple-returning accessor above
      allocates one [Some] per call; the strategy cycle reads the book on every event. *)
  val get_top_of_book_into : symbol:string -> float array -> bool

  (** Return [true] if a usable orderbook has been cached for [symbol] since the last
      connection reset. Unlike [get_top_of_book], this ignores freshness: a thin market
      that has not ticked recently still reports [true]. Callers use it to decide whether
      a subscription needs re-establishing, not whether a quote is currently tradeable. *)
  val has_orderbook_data : symbol:string -> bool

  (** Return the current tradeable balance for [asset]. Returns [0.0] if unknown. *)
  val get_tradeable_balance : asset:string -> float

  (** Return a fast path closure for fetching live tradeable balance of [asset] without
      lock acquisition/hash lookup overhead. *)
  val get_tradeable_balance_fast : asset:string -> unit -> float

  (** Return a fast path closure for fetching the venue-authoritative immediately-sellable
      quantity of [asset] (total minus base held by resting open orders). On venues that
      already report a hold-netted tradeable figure this equals
      [get_tradeable_balance_fast]; on Alpaca, whose stored balance is GROSS, it returns
      the venue's [qty_available]. Returns [0.0] (or [nan] where the venue distinguishes
      "unknown") when the figure is unavailable; callers must treat that as not-sellable
      and fall back to their local basis. *)
  val get_available_balance_fast : asset:string -> unit -> float

  (** Return a fast path closure yielding the age (seconds) of the cached [asset] balance
      snapshot, or [None] when the exchange does not track freshness. A fresh snapshot is
      authoritative: strategies that cannot fund a buy against it skip placement. A stale
      (or unknown-age) snapshot may be wrong, so strategies may still attempt and let the
      exchange decide. *)
  val get_balance_age_fast : asset:string -> unit -> float option

  (** Return the total balance for [asset] including staked/earn/vault balances. Returns
      [0.0] if unknown. *)
  val get_total_balance : asset:string -> float

  (** Return the staked/locked balance for [asset] that is part of the total but NOT
      tradeable (e.g. delegated HYPE). Returns [0.0] if unknown. *)
  val get_staked_balance : asset:string -> float

  (** Return all cached asset balances as [(asset_name, balance)] pairs. *)
  val get_all_balances : unit -> (string * float) list

  (** Look up a specific open order by [symbol] and [order_id]. Returns [None] if not
      found. *)
  val get_open_order : symbol:string -> order_id:string -> Types.open_order option

  (** Return all open orders for [symbol]. *)
  val get_open_orders : symbol:string -> Types.open_order list

  (** Return all open orders across all symbol stores whose symbol starts with
      [asset ^ "/"]. Used by the dashboard to surface orders for non-strategy balance
      assets stored under a different symbol key than the dashboard constructs. *)
  val get_all_orders_for_asset : asset:string -> Types.open_order list

  (* ---- Dynamic Subscription ---- *)

  (** Dynamically subscribe additional symbols to the real-time orderbook feed. Pipes
      top-of-book data into the central feed for non-active balance assets. *)
  val subscribe_orderbook : symbols:string list -> unit Lwt.t

  (* ---- Ring buffer event feed consumption ---- *)

  (** Return the current write position of the orderbook ring buffer for [symbol]. Used as
      the starting cursor for [read_orderbook_events]. *)
  val get_orderbook_position : symbol:string -> int

  (** Read orderbook events from [start_pos] up to the current write position. Returns a
      newly allocated list of events. *)
  val read_orderbook_events : symbol:string -> start_pos:int -> Types.orderbook_event list

  (** Iterate over orderbook events from [start_pos] without allocating an intermediate
      list. Returns the new read position. *)
  val iter_orderbook_events
    :  symbol:string
    -> start_pos:int
    -> (Types.orderbook_event -> unit)
    -> int

  (** Iterate over orderbook events from [start_pos], extracting only top-of-book (best
      bid, best ask) without allocating converted arrays. Callback receives
      [(bid_price, bid_size, ask_price, ask_size)]. Returns the new read position. *)
  val iter_top_of_book_events
    :  symbol:string
    -> start_pos:int
    -> (float -> float -> float -> float -> unit)
    -> int

  (** Return the current write position of the execution feed ring buffer for [symbol].
      Used as the starting cursor for [read_execution_events]. *)
  val get_execution_feed_position : symbol:string -> int

  (** Return [true] if the execution feed has received its initial data snapshot for
      [symbol]. Used by domain workers to gate strategy execution until open order state
      is populated. *)
  val has_execution_data : symbol:string -> bool

  (** Read execution events from [start_pos] up to the current write position. Returns a
      newly allocated list of events. *)
  val read_execution_events : symbol:string -> start_pos:int -> Types.execution_event list

  (** Iterate over execution events from [start_pos] without allocating an intermediate
      list. Returns the new read position. *)
  val iter_execution_events
    :  symbol:string
    -> start_pos:int
    -> (Types.execution_event -> unit)
    -> int

  (** Fold over open orders for [symbol] without allocating an intermediate list. Applies
      [f] to each open order, threading the accumulator. *)
  val fold_open_orders
    :  symbol:string
    -> init:'a
    -> f:('a -> Types.open_order -> 'a)
    -> 'a

  (** Fast path iterator that avoids creating Types.open_order intermediate records.
      Yields primitive order values directly to the callback. *)
  val iter_open_orders_fast
    :  symbol:string
    -> (string -> float -> float -> string -> int option -> unit)
    -> unit

  (** A counter that increments whenever this account's open-orders snapshot changes (any
      new/fill/cancel/amend). [-1] for venues that expose no such signal, in which case
      callers MUST treat the snapshot as changed on every call. The grid strategy uses it
      to skip the O(open-orders) [sync_open_orders] scan when nothing has changed since
      the last scan. *)
  val get_open_orders_generation : symbol:string -> int

  (** Drain the per-order change delta for [symbol]: [(changes, overflow)] where [changes]
      is [(id, snapshot option)] in chronological order, [snapshot] being
      [(limit_price, remaining_qty, side, order_userref)] for an add/replace and [None]
      for a removal. [overflow] (or an unsupported venue) means the caller must do a full
      rescan. Lets the strategy apply an O(changes) delta instead of the O(open-orders)
      [sync_open_orders] scan. *)
  val drain_open_order_changes
    :  symbol:string
    -> (string * (float option * float * string * int option) option) list * bool

  (** Return a fast path closure for fetching the current book revision without lock
      acquisition/hash lookup overhead. A monotonic counter is enough: callers only
      compare it to the value they last saw to decide whether the market moved. Venues
      whose touch feed is separate from their depth feed (Hyperliquid bbo vs l2Book)
      advance it on both, so it is not necessarily the ring-buffer write position. *)
  val get_orderbook_position_fast : symbol:string -> unit -> int

  (** Return a fast path closure for fetching top-of-book data without hash lookup
      overhead. *)
  val get_top_of_book_fast
    :  symbol:string
    -> unit
    -> (float * float * float * float) option

  (** Return a fast path closure for fetching the current execution feed position without
      hash lookup overhead. *)
  val get_execution_feed_position_fast : symbol:string -> unit -> int

  (** Return a fast path closure for checking if the execution feed has initial data
      without hash lookup overhead. *)
  val has_execution_data_fast : symbol:string -> unit -> bool

  (* ---- Instrument metadata ---- *)

  (** Return the minimum price increment (tick size) for [symbol], or [None] if instrument
      metadata is unavailable. *)
  val get_price_increment : symbol:string -> float option

  (** Return the minimum quantity increment (lot step) for [symbol], or [None] if
      instrument metadata is unavailable. *)
  val get_qty_increment : symbol:string -> float option

  (** Return the minimum order quantity for [symbol], or [None] if instrument metadata is
      unavailable. *)
  val get_qty_min : symbol:string -> float option

  (** Round [price] to the exchange's valid precision for [symbol]. Hyperliquid: 5
      significant figures, capped at (MAX_DECIMALS - szDecimals) decimal places. Kraken:
      nearest price_increment tick. *)
  val round_price : symbol:string -> price:float -> float

  (** Return cached (maker_fee, taker_fee) for [symbol]. Each component is [None] if the
      fee has not been fetched. *)
  val get_fees : symbol:string -> float option * float option

  (* ---- Raw frame decoding (uniform ingress) ---- *)

  (** Decode one raw inbound market-data/execution frame. The single, venue-uniform entry
      point the engine uses to hand a raw payload to a venue; implementations route it to
      the right feed internally.

      Runs on the parse domain: implementations MUST NOT touch Lwt primitives, promises,
      streams or other single-domain state. Mutexes, atomics and [Logging] are allowed.
      Connection management, authentication and Lwt subscriber fan-out stay in the venue's
      WebSocket layer. *)
  val decode_frame : string -> unit
end

(** Optional venue-published market context: funding/basis, perp position, and account
    margin. Venues that do not have these concepts simply do not register the capability;
    the engine then sees [None] and treats the data as unavailable. *)
module Market_context = struct
  type funding =
    { funding : float (** hourly funding rate *)
    ; premium : float (** perp premium vs oracle *)
    ; mark : float
    ; oracle : float
    ; updated_at : float (** unix seconds *)
    }

  type position =
    { coin : string
    ; qty : float (** signed base quantity; negative is short *)
    ; entry : float
    ; position_value : float
    ; unrealized_pnl : float
    ; margin_used : float
    ; liquidation : float option
    ; leverage : float option
    ; updated_at : float
    }

  type margin =
    { account_value : float
    ; margin_used : float
    ; maintenance_margin : float
    ; withdrawable : float
    ; updated_at : float
    }

  (** Venue risk parameters for one instrument, published at startup from the venue's
      market metadata. Strategies size from these instead of hardcoding them. *)
  type risk =
    { maintenance_frac : float (** maintenance margin per unit notional, e.g. 0.012 *)
    ; max_leverage : float option (** venue maximum leverage for this instrument *)
    }

  module type S = sig
    val name : string
    val get_funding : coin:string -> funding option
    val get_positions_updated_at : unit -> float option
    val get_position : coin:string -> position option
    val get_margin : unit -> margin option
    val get_margin_ratio : unit -> float option

    (** Instrument risk parameters for [coin], from venue market metadata. [None] when the
        venue has not published metadata for the instrument. *)
    val get_risk : coin:string -> risk option

    (** Live open orders for the perpetual [coin], including reduce-only exits. This is
        separate from the venue's spot open orders because a perp order and a spot order
        can share an order id namespace but are not the same instrument. *)
    val get_open_orders : coin:string -> Types.open_order list
  end
end

(** Optional venue-published senior quote reservation. The primary grid reads the total
    reservation for its exchange and sizes from the remainder. *)
module Capital_reservation = struct
  module type S = sig
    val name : string
    val set : owner:string -> amount:float -> unit
    val release : owner:string -> unit
    val get_total : unit -> float
    val available : quote:float -> float
  end
end

(** Optional venue-side projection of the tradeable figure.

    A venue that registers this applies execution fills to its own balance store, so the
    oracle reads one figure instead of reconciling a snapshot against an event clock. The
    venue owns the reconciliation: a balance frame is absolute truth and clears the
    projection, and any delta it already contains is not double counted. *)
module Tradeable_projection = struct
  module type S = sig
    val name : string

    (** [asset] is the asset whose tradeable balance moves - the quote for a fill's cash
        leg, the base for its inventory leg. [id] dedupes a replayed fill. [event_time] is
        the venue's execution timestamp when known (0.0 otherwise): a balance frame that
        arrived at or after it already carries the fill and must not be double counted. *)
    val apply : asset:string -> delta:float -> id:string -> event_time:float -> unit
  end
end

(** Dynamic registry mapping exchange names to their [(module S)] implementations. Backed
    by a [Hashtbl] for O(1) lookup. *)
module Registry = struct
  (** Internal hash table storing registered exchange modules, keyed by name. *)
  let _exchanges : (string, (module S)) Hashtbl.t = Hashtbl.create 4

  (** Register an exchange module. Replaces any existing entry with the same
      [Exchange.name]. *)
  let register (module Exchange : S) =
    Hashtbl.replace _exchanges Exchange.name (module Exchange)
  ;;

  (** Look up a registered exchange module by name. Returns [None] if no module has been
      registered under that name. *)
  let get name = Hashtbl.find_opt _exchanges name

  (** Return all registered exchange names. Used by the dashboard to enumerate balances
      across all exchanges, not just those with configured trading strategies. *)
  let get_all_names () =
    Hashtbl.fold (fun name _ acc -> name :: acc) _exchanges []
    |> List.sort_uniq String.compare
  ;;

  (** Optional capabilities, keyed by exchange name. A venue that does not implement one
      simply leaves it unregistered. *)
  let _market_contexts : (string, (module Market_context.S)) Hashtbl.t = Hashtbl.create 4

  let _capital_reservations : (string, (module Capital_reservation.S)) Hashtbl.t =
    Hashtbl.create 4
  ;;

  let register_market_context (module M : Market_context.S) =
    Hashtbl.replace _market_contexts M.name (module M)
  ;;

  let get_market_context name = Hashtbl.find_opt _market_contexts name

  let register_capital_reservation (module M : Capital_reservation.S) =
    Hashtbl.replace _capital_reservations M.name (module M)
  ;;

  let get_capital_reservation name = Hashtbl.find_opt _capital_reservations name

  let _tradeable_projections : (string, (module Tradeable_projection.S)) Hashtbl.t =
    Hashtbl.create 4
  ;;

  let register_tradeable_projection (module M : Tradeable_projection.S) =
    Hashtbl.replace _tradeable_projections M.name (module M)
  ;;

  let get_tradeable_projection name = Hashtbl.find_opt _tradeable_projections name
end

(** Oracle data-venue interface: the contract the capital oracle needs from an exchange
    beyond live trading - historical daily bars, session calendars, fees, account balances
    and instrument metadata.

    Independent of the live-trading signature [S] above (which has no historical-bars or
    calendar concept); a venue implements BOTH, or only [S] if it does not participate in
    oracle modeling. The runtime registry lives in [Oracle.Registry], mirroring [Registry]
    above.

    Raw-bar contract: implementations return RAW source rows (any order); the oracle
    sorts, de-duplicates and normalizes centrally ([Oracle_calendar.normalize_bars] on
    every read, cache and direct fetch alike), so a corrected normalization rule
    self-heals without a refetch. Implementations may still pre-clean (normalize is
    idempotent) when they need source-level logging. *)
module Oracle = struct
  module type S = sig
    (** Human-readable venue name used as the registry key (e.g. "kraken"). *)
    val name : string

    (** Session calendar semantics: [Crypto] (session = day) or [Equity] (market
        sessions). Drives gap detection and horizon labels. *)
    val calendar_kind : Types.calendar_kind

    (** Fetch historical daily bars for [symbol] starting at [from] (ISO date of the first
        day to include; [None] = full history from the venue's earliest available data).
        [feed] and [end_date] are Alpaca-only knobs (IEX/SIP feed, request window end);
        other venues ignore them. Returns raw source bars; the oracle normalizes
        centrally. *)
    val fetch_bars
      :  ?feed:string
      -> ?end_date:string
      -> from:string option
      -> symbol:string
      -> unit
      -> Types.bar list Lwt.t

    (** Fetch expected session dates over [start_date]..[end_date]. Equity venues build
        their session model from this; crypto venues return []. *)
    val fetch_calendar : start_date:string -> end_date:string -> string list Lwt.t

    (** Fetch authoritative (maker, taker) fees for [symbol] from the venue. The oracle
        falls back to [default_fees] on failure. *)
    val fetch_fees : testnet:bool -> symbol:string -> (float * float) Lwt.t

    (** Venue default (maker, taker) fees, used offline and as the failed-fetch fallback.
        [symbol]-parameterized (Hyperliquid spot vs perp differ). *)
    val default_fees : symbol:string -> float * float

    (** One-shot account balance fetch returning already-normalized (asset, available,
        total) triples (e.g. XXBT -> BTC, UBTC -> BTC). The oracle wraps them into its own
        balance snapshot record. *)
    val fetch_balances
      :  testnet:bool
      -> ((string * float * float) list, string) result Lwt.t

    (** Populate instrument metadata (price tick / lot size) for [symbols] so the live
        registry's [get_price_increment] / [get_qty_increment] answer. No-op for venues
        with static ticks. *)
    val init_instruments : testnet:bool -> symbols:string list -> unit Lwt.t

    (** One-shot snapshot from the venue's LIVE websocket-fed balance store as (asset,
        available, total) triples, or [None] when the venue has no live store yet, holds
        no data, or its store semantics do not match the oracle's REST balance view. The
        oracle runtime prefers this (in-process websocket data, no standalone HTTP
        round-trip) and falls back to [fetch_balances] on [None].

        Hyperliquid returns its spot wallet only (["spot/account"]): perp clearinghouse
        margin is a separate wallet the balance store already excludes and is not grid
        capital. [None] until the first [spotState] frame lands. *)
    val live_balances : unit -> (string * float * float) list option

    (** Default quote asset for symbols written without an explicit quote (e.g. "BTC" ->
        USDC on Hyperliquid, USD on Kraken/Alpaca). Used by the portfolio topology
        resolution. *)
    val default_quote : string

    (** Default minimum order notional in quote terms for [symbol] (0.0 = not
        constrained). Hyperliquid spot enforces a 10 USDC MinTradeSpotNtl floor;
        perp/equity venues are not notional-constrained in this model. *)
    val min_notional : symbol:string -> float
  end

  (** Dynamic registry mapping venue names to their [(module S)] implementations,
      mirroring [Registry] above. A venue registers here (typically from its own library
      at module load) to participate in oracle modeling. [Hashtbl.replace] semantics: a
      later registration overrides an earlier one under the same name. *)
  module Registry = struct
    (** Internal hash table storing registered oracle-venue modules, keyed by
        [Oracle.S.name]. *)
    let _venues : (string, (module S)) Hashtbl.t = Hashtbl.create 4

    (** Register an oracle-venue module. Replaces any existing entry with the same [name]. *)
    let register (module V : S) = Hashtbl.replace _venues V.name (module V)

    (** Look up a registered oracle-venue module by name. Returns [None] when no module
        has been registered under that name. *)
    let get name = Hashtbl.find_opt _venues name

    (** Return all registered venue names, sorted. *)
    let get_all_names () =
      Hashtbl.fold (fun name _ acc -> name :: acc) _venues []
      |> List.sort_uniq String.compare
    ;;
  end

  (** Cold-start history from the live feed.

      A venue's historical bar endpoints can be empty for a symbol that is nevertheless
      trading live (a recent IPO whose thin feed publishes quotes but no bars). With no
      bars the oracle publishes no decision, so the domain withholds every order forever.
      A venue registers a provider that returns its in-progress session bar, and the
      oracle uses it as one observed session instead of withholding. *)
  module Live_session = struct
    let _providers : (string, string -> Types.bar option) Hashtbl.t = Hashtbl.create 4

    (** Register [f] as [exchange]'s live session-bar provider (replaces any existing). *)
    let register ~(exchange : string) f = Hashtbl.replace _providers exchange f

    (** The live session bar for [symbol] on [exchange], or [None] when the venue has
        published no price yet / registers no provider. *)
    let bar ~(exchange : string) ~(symbol : string) =
      match Hashtbl.find_opt _providers exchange with
      | Some f ->
        (try f symbol with
         | _ -> None)
      | None -> None
    ;;
  end
end
