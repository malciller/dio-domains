(** WebSocket L1/L2 market data feed for Alpaca. Serves ring buffer quote snapshots. *)

open Lwt.Infix
open Dio_exchange.Exchange_intf.Types

let section = "alpaca_orderbook"

(** Top-of-book from the WebSocket quote stream: "q" messages on the session-appropriate
    feed (v2 by day, v1beta1/overnight at night). When the active feed publishes no quotes
    (IEX stops quoting at its close, while prints keep arriving through extended hours), a
    trade print is promoted to top-of-book after [trade_tob_fallback_s] so the strategy
    still ticks and prices: bid=ask=last print, zero size. That is the venue's last traded
    price, not a synthesized quote. Without any quote or print, [get_best_bid_ask] falls
    back to the position mark. *)

(** Quote age after which a trade print is promoted to top-of-book. The venue stops
    quoting at its session close while prints continue into extended hours, and a book
    that never ticks is a strategy that never runs. Long enough that a merely quiet live
    book is not replaced by a zero-spread print. *)
let trade_tob_fallback_s = 60.0

(** Wide-quote last-trade fallback age cap. IEX premarket prints can lag the executable
    NBBO by minutes. *)
let last_trade_max_age_s = 60.0

(** A cached top-of-book older than this is not a price (thin name, wedged feed); fall
    back to the position mark. Matches the quiet-market safety tick. *)
let quote_max_age_s = 300.0

(** Arrival clock for the quote/print/mark staleness gate. Tests advance it to exercise
    the extended-hours fallback without sleeping. *)
let arrival_clock = ref (fun () -> Unix.gettimeofday ())

let set_arrival_clock_for_test f = arrival_clock := f
let now_s () = !arrival_clock ()

(** Fallback relative spread cap when the trading domain has not published one from its
    grid interval. A wider book is not a usable price — IEX shows 10–30% two-sided books
    on thin names — so the last trade wins until a sane quote returns. *)
let default_max_mid_spread_frac = 0.05

type quote =
  { bid_price : float
  ; bid_size : float
  ; ask_price : float
  ; ask_size : float
  ; timestamp : float
  }

type trade =
  { price : float
  ; size : float
  ; timestamp : float
  ; side : string
  }

(** In-progress session bar, built from whatever this feed publishes (quotes and/or
    prints). A fresh listing can have an empty bar endpoint on a thin feed while its live
    book ticks, and a symbol with no history gets no oracle decision. When the cached
    touch is invalid or older than the stale limit, both sides fall back to the position
    mark. *)
type session =
  { day : string
  ; open_px : float
  ; high_px : float
  ; low_px : float
  ; last_px : float
  ; volume : float
  }

let local_day ts =
  let tm = Unix.localtime (if ts > 0.0 then ts else Unix.gettimeofday ()) in
  Printf.sprintf
    "%04d-%02d-%02d"
    (tm.Unix.tm_year + 1900)
    (tm.Unix.tm_mon + 1)
    tm.Unix.tm_mday
;;

(** Fold one observed price into the session, rolling over on a date change. *)
let observe_session current ~(price : float) ~(volume : float) ~(at : float)
  : session option
  =
  if not (price > 0.0 && Float.is_finite price)
  then current
  else (
    let day = local_day at in
    match current with
    | Some s when String.equal s.day day ->
      Some
        { s with
          high_px = Float.max s.high_px price
        ; low_px = Float.min s.low_px price
        ; last_px = price
        ; volume = s.volume +. Float.max 0.0 volume
        }
    | _ ->
      Some
        { day
        ; open_px = price
        ; high_px = price
        ; low_px = price
        ; last_px = price
        ; volume = Float.max 0.0 volume
        })
;;

module SymbolStore = struct
  (** Single-writer atomic TOB cache: the WS writer publishes a fresh immutable record per
      push; readers do one lock-free [Atomic.get]. Position and best-bid/ask travel
      together, so no torn snapshot. *)
  type tob_cache =
    { pos : int
    ; bid_px : float
    ; bid_sz : float
    ; ask_px : float
    ; ask_sz : float
    ; valid : bool
    ; mark : bool
    (** true when the price came from a position mark rather than a quote or print, so a
        consumer can tell a valuation from a touch. *)
    ; ts : float (** venue timestamp of the last quote or print that set this book *)
    ; data_at : float
    (** arrival of the last quote, promoted print, or mark; unlike [quote_at] it advances
        on promotions, so a stale cached quote can be rejected. *)
    ; quote_at : float
    (** wall-clock arrival of the last quote. Promotion is gated on this, not [ts]: a
        quiet symbol's quote timestamp stays old while the quote itself is current, which
        made prints and marks overwrite it on alternate polls. *)
    }

  type t =
    { symbol : string
    ; buffer : quote array
    ; trades_buffer : trade array
    ; capacity : int
    ; trades_capacity : int
    ; mutable write_pos : int
    ; mutable trades_write_pos : int
    ; mutable last_trade_px : float
    ; mutable last_trade_at : float
    ; mutable last_trade_seen_at : float
    ; mutable session : session option
    (** In-progress session bar from this feed (see [session] above), rolled on date
        change. Guarded by [mutex]. *)
    ; tob : tob_cache Atomic.t
    (** Serializes full ring-buffer reads only (read_events / iter_events /
        get_recent_trades). The hot-path TOB/position reads are lock-free via [tob]. *)
    ; mutex : Mutex.t
    }

  let create symbol capacity =
    { symbol
    ; buffer =
        Array.make
          capacity
          { bid_price = 0.0
          ; bid_size = 0.0
          ; ask_price = 0.0
          ; ask_size = 0.0
          ; timestamp = 0.0
          }
    ; trades_buffer =
        Array.make 100 { price = 0.0; size = 0.0; timestamp = 0.0; side = "trade" }
    ; capacity
    ; trades_capacity = 100
    ; write_pos = 0
    ; trades_write_pos = 0
    ; last_trade_px = 0.0
    ; last_trade_at = 0.0
    ; last_trade_seen_at = 0.0
    ; session = None
    ; tob =
        Atomic.make
          { pos = 0
          ; bid_px = 0.0
          ; bid_sz = 0.0
          ; ask_px = 0.0
          ; ask_sz = 0.0
          ; valid = false
          ; mark = false
          ; ts = 0.0
          ; data_at = 0.0
          ; quote_at = 0.0
          }
    ; mutex = Mutex.create ()
    }
  ;;

  (** Publish [price] as top-of-book while no quote has arrived for [stale_after]. Gated
      on arrival ([quote_at]), not the venue quote timestamp: a quiet symbol's quote
      timestamp stays old while its quote is current, so using [ts] let prints and marks
      overwrite the quote on alternate polls. Compare-and-swap, because a quote write and
      a promotion must not publish the same [pos] and a fresh quote must win. *)
  let rec promote t ~mark ~price ~now ~stale_after =
    let prev = Atomic.get t.tob in
    if price > 0.0 && now -. prev.quote_at > stale_after
    then (
      let next =
        { prev with
          pos = prev.pos + 1
        ; bid_px = price
        ; bid_sz = 0.0
        ; ask_px = price
        ; ask_sz = 0.0
        ; valid = true
        ; mark
        ; data_at = now
        }
      in
      if not (Atomic.compare_and_set t.tob prev next)
      then promote t ~mark ~price ~now ~stale_after
      else true)
    else false
  ;;

  let push t (q : quote) =
    let tob_cache =
      Mutex.lock t.mutex;
      let idx = t.write_pos mod t.capacity in
      t.buffer.(idx) <- q;
      t.write_pos <- t.write_pos + 1;
      let mid =
        if q.bid_price > 0.0 && q.ask_price > 0.0
        then (q.bid_price +. q.ask_price) /. 2.0
        else Float.max q.bid_price q.ask_price
      in
      let max_spread =
        match
          Dio_exchange.Market_context.get_spread_cap ~exchange:"alpaca" ~coin:t.symbol
        with
        | Some f -> f
        | None -> default_max_mid_spread_frac
      in
      let spread_ok =
        q.bid_price > 0.0
        && q.ask_price > 0.0
        && mid > 0.0
        && (q.ask_price -. q.bid_price) /. mid <= max_spread
      in
      (* Wide/one-sided IEX book is not a price: fall back fresh trade -> position mark
         -> still-fresh prior touch; never publish the wide raw bid/ask. *)
      let now = now_s () in
      let prev = Atomic.get t.tob in
      let fallback_px =
        if t.last_trade_px > 0.0 && now -. t.last_trade_seen_at <= last_trade_max_age_s
        then Some t.last_trade_px
        else (
          match Alpaca_balances.get_position_price t.symbol with
          | Some p when p > 0.0 -> Some p
          | _ -> None)
      in
      let px, bid_px, bid_sz, ask_px, ask_sz, valid =
        if spread_ok
        then mid, q.bid_price, q.bid_size, q.ask_price, q.ask_size, true
        else (
          match fallback_px with
          | Some p -> p, p, 0.0, p, 0.0, true
          | None when prev.valid && now -. prev.data_at <= last_trade_max_age_s ->
            prev.bid_px, prev.bid_px, prev.bid_sz, prev.ask_px, prev.ask_sz, true
          | None -> mid, 0.0, 0.0, 0.0, 0.0, false)
      in
      t.session <- observe_session t.session ~price:px ~volume:0.0 ~at:q.timestamp;
      let cache =
        { pos = 0 (* replaced by the publish CAS below *)
        ; bid_px
        ; bid_sz
        ; ask_px
        ; ask_sz
        ; valid
        ; mark = false
        ; ts = q.timestamp
        ; data_at = now
        ; quote_at = if spread_ok then now else prev.quote_at
        }
      in
      Mutex.unlock t.mutex;
      cache
    in
    (* Publish by CAS: a concurrent promotion may have advanced [pos] between the read
       above and the store, and a plain Atomic.set rewound it, making readers believe the
       book went backwards. *)
    let rec publish () =
      let prev = Atomic.get t.tob in
      let next = { tob_cache with pos = prev.pos + 1 } in
      if not (Atomic.compare_and_set t.tob prev next) then publish ()
    in
    publish ();
    (* Wake only the domain trading this symbol; signal_all woke every configured asset
       per tick (O(N) futex wakes). *)
    Concurrency.Exchange_wakeup.signal ~symbol:t.symbol
  ;;

  let push_trade t (tr : trade) =
    Mutex.lock t.mutex;
    let idx = t.trades_write_pos mod t.trades_capacity in
    t.trades_buffer.(idx) <- tr;
    t.trades_write_pos <- t.trades_write_pos + 1;
    if tr.price > 0.0 && tr.timestamp >= t.last_trade_at
    then (
      t.last_trade_px <- tr.price;
      t.last_trade_at <- tr.timestamp;
      t.last_trade_seen_at <- now_s ());
    t.session
    <- observe_session t.session ~price:tr.price ~volume:tr.size ~at:tr.timestamp;
    Mutex.unlock t.mutex;
    (* Outside the venue's quoting session there are no "q" messages, only prints, and a
       book that never ticks never runs the strategy. When the last quote is older than
       [trade_tob_fallback_s], the print becomes the price and the tick: bid=ask=print,
       zero size, so the file's own rung/spread logic still decides what to place. This is
       a degraded price, not a fabricated quote - it is the venue's last traded price. *)
    ignore
      (promote
         t
         ~mark:false
         ~price:tr.price
         ~now:(now_s ())
         ~stale_after:trade_tob_fallback_s);
    Concurrency.Exchange_wakeup.signal ~symbol:t.symbol
  ;;

  (** Promote the venue's mark to top-of-book while the quote stream is quiet. Marks are
      republished every couple of seconds regardless of session and are the only price
      that keeps moving after the venue's quote session closes. Same rule as a print: only
      while the last quote is older than [trade_tob_fallback_s], stale timestamp retained
      so each poll re-promotes. *)
  let push_mark t ~(price : float) =
    if promote t ~mark:true ~price ~now:(now_s ()) ~stale_after:trade_tob_fallback_s
    then Concurrency.Exchange_wakeup.signal ~symbol:t.symbol
  ;;

  let get_recent_trades t count =
    Mutex.lock t.mutex;
    let current_pos = t.trades_write_pos in
    let start_idx = max 0 (current_pos - count) in
    let trades = ref [] in
    for i = current_pos - 1 downto start_idx do
      let idx = i mod t.trades_capacity in
      trades := t.trades_buffer.(idx) :: !trades
    done;
    Mutex.unlock t.mutex;
    !trades
  ;;

  (** The session bar observed so far on this feed, if it has priced at all. *)
  let session_bar t : bar option =
    Mutex.lock t.mutex;
    let s = t.session in
    Mutex.unlock t.mutex;
    match s with
    | None -> None
    | Some s ->
      Some
        { date = s.day
        ; open_ = s.open_px
        ; high = s.high_px
        ; low = s.low_px
        ; close = s.last_px
        ; volume = s.volume
        }
  ;;

  let get_best_bid_ask t =
    let c = Atomic.get t.tob in
    if c.valid && now_s () -. c.data_at <= quote_max_age_s
    then Some (c.bid_px, c.bid_sz, c.ask_px, c.ask_sz)
    else (
      match Alpaca_balances.get_position_price t.symbol with
      | Some p when p > 0.0 -> Some (p, 0.0, p, 0.0)
      | _ -> None)
  ;;

  let get_best_bid_ask_into t (buf : float array) =
    let c = Atomic.get t.tob in
    if c.valid && now_s () -. c.data_at <= quote_max_age_s
    then (
      buf.(0) <- c.bid_px;
      buf.(1) <- c.bid_sz;
      buf.(2) <- c.ask_px;
      buf.(3) <- c.ask_sz;
      true)
    else (
      match Alpaca_balances.get_position_price t.symbol with
      | Some p when p > 0.0 ->
        buf.(0) <- p;
        buf.(1) <- 0.0;
        buf.(2) <- p;
        buf.(3) <- 0.0;
        true
      | _ -> false)
  ;;

  let get_current_position t = (Atomic.get t.tob).pos
  let has_data t = (Atomic.get t.tob).valid

  let read_events t start_pos =
    Mutex.lock t.mutex;
    let current_pos = t.write_pos in
    (* [start_pos] may come from the top-of-book position, which also advances on promoted
       prints/marks. It can therefore run ahead of the quote ring; clamp it so a cursor
       past the ring still reads the quotes that exist. *)
    let start_idx = min (max start_pos (current_pos - t.capacity)) current_pos in
    let events = ref [] in
    for i = current_pos - 1 downto start_idx do
      let idx = i mod t.capacity in
      let q = t.buffer.(idx) in
      let ob_event =
        { bids = [| q.bid_price, q.bid_size |]
        ; asks = [| q.ask_price, q.ask_size |]
        ; timestamp = q.timestamp
        }
      in
      events := ob_event :: !events
    done;
    Mutex.unlock t.mutex;
    !events
  ;;

  let iter_events t start_pos f =
    Mutex.lock t.mutex;
    let current_pos = t.write_pos in
    let start_idx = min (max start_pos (current_pos - t.capacity)) current_pos in
    for i = start_idx to current_pos - 1 do
      let idx = i mod t.capacity in
      let q = t.buffer.(idx) in
      let ob_event =
        { bids = [| q.bid_price, q.bid_size |]
        ; asks = [| q.ask_price, q.ask_size |]
        ; timestamp = q.timestamp
        }
      in
      f ob_event
    done;
    Mutex.unlock t.mutex;
    current_pos
  ;;
end

let stores = Ds.Cow_table.create ~shard_count:32 ()
let stores_mutex = Mutex.create ()

let get_or_create_store symbol =
  Mutex.lock stores_mutex;
  let store =
    match Ds.Cow_table.find_opt stores symbol with
    | Some s -> s
    | None ->
      let s = SymbolStore.create symbol 1024 in
      Ds.Cow_table.set stores symbol s;
      s
  in
  Mutex.unlock stores_mutex;
  store
;;

let active_subscriptions : string list ref = ref []
let active_conn : Ws_lwt.conn option ref = ref None

(* Ping/pong liveness. The supervisor monitor loop calls [send_ping] every 15s and expects
   a [bool]; the read loop broadcasts [pong_condition] and stamps [last_pong_time]. The
   stamp closes the race where the Pong lands before [send_ping] starts waiting. *)
let last_pong_time = ref 0.0
let pong_condition = Lwt_condition.create ()

let get_best_bid_ask_into symbol (buf : float array) =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.get_best_bid_ask_into store buf
  | None -> false
;;

let get_best_bid_ask symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.get_best_bid_ask store
  | None ->
    (match Alpaca_balances.get_position_price symbol with
     | Some p when p > 0.0 -> Some (p, 0.0, p, 0.0)
     | _ -> None)
;;

let get_best_bid_ask_fast symbol =
  let store = get_or_create_store symbol in
  fun () -> SymbolStore.get_best_bid_ask store
;;

(** In-progress session bar from the live feed for [symbol]. [None] until the feed prices
    it once. Used by the capital oracle's cold start when the venue's historical bar
    endpoints have nothing for a fresh listing. *)
let session_bar ~symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.session_bar store
  | None -> None
;;

let get_current_position symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.get_current_position store
  | None -> 0
;;

let get_current_position_fast symbol =
  let store = get_or_create_store symbol in
  fun () -> SymbolStore.get_current_position store
;;

(** [true] once a quote with a non-zero side has populated [symbol]. Ignores freshness so
    an illiquid symbol remains present between ticks. *)
let has_orderbook_data symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.has_data store
  | None -> false
;;

let read_orderbook_events symbol start_pos =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.read_events store start_pos
  | None -> []
;;

let push_mark ~symbol ~price =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.push_mark store ~price
  | None -> ()
;;

let get_recent_trades symbol count =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.get_recent_trades store count
  | None -> []
;;

let iter_orderbook_events symbol start_pos f =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> SymbolStore.iter_events store start_pos f
  | None -> start_pos
;;

let json_to_float = function
  | `Float f -> f
  | `Int i -> float_of_int i
  | `String s ->
    (try float_of_string s with
     | _ -> 0.0)
  | _ -> 0.0
;;

(** Parses the RFC3339 [t] field of a market-data message into Unix seconds. Returns
    [None] when absent or malformed, so the caller can fall back to the local clock for
    storage without recording a bogus latency. *)
let parse_timestamp_opt str = Network_latency.unix_of_rfc3339 str

(** Records the clock-corrected one-way network latency of a feed message from its server
    event timestamp. No-op when the message carries no parseable timestamp. *)
let record_feed_latency ts_opt =
  match ts_opt with
  | Some event -> Network_latency.record_feed_event_s "alpaca" ~event ()
  | None -> ()
;;

(** Float from a [Json_scan] value span, mirroring [json_to_float]: JSON numbers are
    parsed in place without allocation; string-encoded numbers are decoded from the
    (unescaped) string. *)
let json_float_of_span s i j =
  if Json_scan.value_is_string s i
  then (
    try float_of_string (Json_scan.string_of_span s i j) with
    | _ -> 0.0)
  else Json_scan.float_of_span s i j
;;

(** True for quote/trade frames ([T] is ["q"] or ["t"]). Control frames carry
    auth/subscription callbacks and must stay on the Lwt domain. *)
let is_market_data content =
  let len = String.length content in
  match Json_scan.find_field content 1 (max 0 (len - 1)) "T" with
  | Some (i, j) ->
    Json_scan.span_equals_literal content i j "q"
    || Json_scan.span_equals_literal content i j "t"
  | None -> false
;;

let handle_message_str ?on_auth_success ?on_auth_error content =
  let trimmed = String.trim content in
  if trimmed <> ""
  then (
    try
      (* Field-directed decode via [Json_scan]: no JSON DOM is built, so no AST allocation
         per frame. Field order is arbitrary; each lookup is a bounded scan of the item
         span. *)
      let len = String.length trimmed in
      let process_item i j =
        if j - i >= 2 && trimmed.[i] = '{' && trimmed.[j - 1] = '}'
        then (
          let oi, oj = Json_scan.object_interior trimmed i j in
          let string_field key =
            match Json_scan.find_field trimmed oi oj key with
            | Some (pi, pj) -> Json_scan.string_of_span trimmed pi pj
            | None -> ""
          in
          let float_field key =
            match Json_scan.find_field trimmed oi oj key with
            | Some (pi, pj) -> json_float_of_span trimmed pi pj
            | None -> 0.0
          in
          let msg_type = string_field "T" in
          match msg_type with
          | "q" ->
            let symbol = string_field "S" in
            let bp = float_field "bp" in
            let bs = float_field "bs" in
            let ap = float_field "ap" in
            let as_val = float_field "as" in
            let ts_str = string_field "t" in
            let ts_opt = parse_timestamp_opt ts_str in
            let ts = Option.value ts_opt ~default:(Unix.gettimeofday ()) in
            record_feed_latency ts_opt;
            if symbol <> ""
            then (
              let store = get_or_create_store symbol in
              let final_bp, final_bs, final_ap, final_as =
                match SymbolStore.get_best_bid_ask store with
                | Some (prev_bp, prev_bs, prev_ap, prev_as) ->
                  let b_price = if bp > 0.0 then bp else prev_bp in
                  let b_sz = if bp > 0.0 then bs else prev_bs in
                  let a_price = if ap > 0.0 then ap else prev_ap in
                  let a_sz = if ap > 0.0 then as_val else prev_as in
                  b_price, b_sz, a_price, a_sz
                | None -> bp, bs, ap, as_val
              in
              if final_bp > 0.0 || final_ap > 0.0
              then (
                SymbolStore.push
                  store
                  { bid_price = final_bp
                  ; bid_size = final_bs
                  ; ask_price = final_ap
                  ; ask_size = final_as
                  ; timestamp = ts
                  };
                Logging.debug_f
                  ~section
                  "[%s] Quote update: bid %.2f (sz %.2f), ask %.2f (sz %.2f)"
                  symbol
                  final_bp
                  final_bs
                  final_ap
                  final_as))
          | "t" ->
            let symbol = string_field "S" in
            let price = float_field "p" in
            let size = float_field "s" in
            let ts_str = string_field "t" in
            let ts_opt = parse_timestamp_opt ts_str in
            let ts = Option.value ts_opt ~default:(Unix.gettimeofday ()) in
            record_feed_latency ts_opt;
            if symbol <> "" && price > 0.0
            then (
              let store = get_or_create_store symbol in
              let side_str =
                match SymbolStore.get_best_bid_ask store with
                | Some (bp, _, ap, _) ->
                  if ap > 0.0 && price >= ap
                  then "buy"
                  else if bp > 0.0 && price <= bp
                  then "sell"
                  else "trade"
                | None -> "trade"
              in
              (* A print is evidence of price, not a two-sided quote, so it only becomes
                 top-of-book once the WS quote stream has gone quiet for
                 [trade_tob_fallback_s] (extended hours, when the venue stops quoting).
                 While quotes flow, this is analytics only. *)
              SymbolStore.push_trade
                store
                { price; size; timestamp = ts; side = side_str };
              Logging.debug_f
                ~section
                "[%s] Live trade update: price %.2f (sz %.2f)"
                symbol
                price
                size)
          | "b" ->
            let symbol = string_field "S" in
            let close_p = float_field "c" in
            Logging.debug_f ~section "[%s] Bar close: %.2f" symbol close_p
          | "heartbeat" -> Logging.debug ~section "Alpaca Market Data WS heartbeat"
          | "success" ->
            let msg = string_field "msg" in
            Logging.info_f ~section "Alpaca Market Data WS status: %s" msg;
            if msg = "authenticated"
            then (
              match on_auth_success with
              | Some f -> f ()
              | None -> ())
          | "subscription" ->
            let strings_of key =
              match Json_scan.find_field trimmed oi oj key with
              | Some (ai, aj) when trimmed.[ai] = '[' ->
                Json_scan.array_fold trimmed (ai + 1) (aj - 1) [] (fun acc pi pj ->
                  if Json_scan.value_is_string trimmed pi
                  then Json_scan.string_of_span trimmed pi pj :: acc
                  else acc)
                |> List.rev
              | _ -> []
            in
            let quotes = strings_of "quotes" in
            let trades = strings_of "trades" in
            Logging.debug_f
              ~section
              "Alpaca Market Data WS subscription confirmed - quotes: [%s], trades: [%s]"
              (String.concat ", " quotes)
              (String.concat ", " trades)
          | "error" ->
            let code =
              match Json_scan.find_field trimmed oi oj "code" with
              | Some (pi, pj) -> Json_scan.int_of_span trimmed pi pj
              | None -> 0
            in
            let msg = string_field "msg" in
            Logging.error_f ~section "Alpaca Market Data WS error (%d): %s" code msg;
            (match on_auth_error with
             | Some f -> f code msg
             | None -> ())
          | other ->
            let excerpt =
              let n = j - i in
              if n > 600 then String.sub trimmed i 600 ^ "..." else String.sub trimmed i n
            in
            Logging.debug_f
              ~section
              "Alpaca Market Data WS received msg (T=%s): %s"
              other
              excerpt)
      in
      if len >= 1 && trimmed.[0] = '['
      then Json_scan.array_iter trimmed 1 (len - 1) process_item
      else process_item 0 len
    with
    | exn ->
      Logging.error_f
        ~section
        "Failed to parse WS data frame: %s (content: %s)"
        (Printexc.to_string exn)
        content)
;;

let send_subscription symbols =
  match !active_conn with
  | Some conn ->
    let symbols = List.sort_uniq String.compare symbols in
    let json =
      `Assoc
        [ "action", `String "subscribe"
        ; "quotes", `List (List.map (fun s -> `String s) symbols)
        ; "trades", `List (List.map (fun s -> `String s) symbols)
        ]
    in
    let payload = Yojson.Safe.to_string json in
    Logging.debug_f
      ~section
      "Sending Alpaca Market Data WS subscription for symbols: %s"
      (String.concat ", " symbols);
    let frame = Websocket.Frame.create ~content:payload () in
    Ws_lwt.write conn frame
  | None -> Lwt.return_unit
;;

let subscribe_symbols symbols =
  (* WS-only feed: subscribing sends the current quote per symbol, then continuous "q"
     updates. No REST seed or snapshot poll. *)
  let new_syms = List.filter (fun s -> not (List.mem s !active_subscriptions)) symbols in
  if new_syms <> []
  then (
    active_subscriptions := !active_subscriptions @ new_syms;
    send_subscription new_syms)
  else Lwt.return_unit
;;

(** Session-appropriate feed URL: overnight (20:00-04:00 ET, when the regular v2 stream
    carries nothing) during overnight hours, else the configured iex/sip stream. *)
let session_data_ws_url () =
  if Alpaca_market_hours.is_overnight_hours ()
  then Alpaca_types.Config.overnight_ws_url ()
  else Alpaca_types.Config.data_ws_url ()
;;

(** Monotone incarnation counter for data connections. Each [connect_and_monitor] captures
    and bumps it; a session-watcher from a superseded incarnation stops instead of acting
    on a stale connection. *)
let conn_generation = ref 0

(** Session-feed re-evaluation interval (5s), keeping the pre/after-hours <-> overnight
    switch within seconds of the boundary. During the switch the store holds the last real
    quote until the other feed streams fresh "q" messages. *)
let session_watch_seconds = 5.0

(** Serialises "supersede and steal the current socket". Without it two overlapping
    callers can bump the generation and the loser closes the winner's new socket. *)
let conn_admin = Lwt_mutex.create ()

(** Close a socket without blocking the reconnect path: a wedged TLS channel can leave
    [Lwt_io.close] waiting on a flush.

    Alpaca allows one market-data connection per account. A connection the supervisor has
    declared dead is still open (its read loop is parked in [Ws_lwt.read]), so connecting
    the replacement first makes every handshake fail with 406 and leaks another socket.
    Close releases the server-side slot. *)
let close_conn conn =
  Lwt.catch
    (fun () -> Lwt_unix.with_timeout 2.0 (fun () -> Ws_lwt.close_transport conn))
    (fun exn ->
      Logging.debug_f ~section "Alpaca data WS close failed: %s" (Printexc.to_string exn);
      Lwt.return_unit)
;;

let rec connect_and_monitor ~on_failure ~on_connected ~on_heartbeat =
  let url_str = session_data_ws_url () in
  let is_overnight_feed = Alpaca_market_hours.is_overnight_hours () in
  Lwt_mutex.with_lock conn_admin (fun () ->
    let my_gen = !conn_generation + 1 in
    conn_generation := my_gen;
    let previous = !active_conn in
    active_conn := None;
    Lwt.return (my_gen, previous))
  >>= fun (my_gen, previous) ->
  (match previous with
   | None -> Lwt.return_unit
   | Some conn -> close_conn conn)
  >>= fun () ->
  if my_gen <> !conn_generation
  then Lwt.return_unit
  else (
    let uri = Uri.of_string url_str in
    let host = Uri.host uri |> Option.value ~default:"stream.data.alpaca.markets" in
    let port = Uri.port uri |> Option.value ~default:443 in
    (* Set by the session watcher on a feed change; the catch handler then reconnects
       internally instead of reporting failure. *)
    let session_switch = ref false in
    Lwt.catch
      (fun () ->
        let ctx = Ws_lwt.resolve_ctx () in
        (* Per-address failover; a hung handshake would otherwise block the main loop. *)
        Ws_lwt.connect_failover ~ctx ~timeout_s:20.0 ~tls_host:host ~port uri
        >>= fun (conn, dialed_ip) ->
        Logging.info_f ~section "Alpaca data WS established via %s" dialed_ip;
        if my_gen <> !conn_generation
        then (
          (* A newer incarnation started while this handshake was in flight: publish
             nothing and close the socket, or it starves every later attempt of Alpaca's
             one-slot limit. *)
          Logging.debug_f
            ~section
            "Alpaca data WS handshake superseded (gen %d); closing the new socket"
            my_gen;
          close_conn conn >>= fun () -> Lwt.fail Exit)
        else (
          active_conn := Some conn;
          Logging.info_f
            ~section
            "Connected to Alpaca Market Data WS at %s (%s feed)"
            url_str
            (if is_overnight_feed then "overnight" else "regular");
          let auth_msg =
            `Assoc
              [ "action", `String "auth"
              ; "key", `String (Alpaca_types.Config.api_key ())
              ; "secret", `String (Alpaca_types.Config.api_secret ())
              ]
            |> Yojson.Safe.to_string
          in
          Logging.debug ~section "Sending Alpaca Market Data WS authentication...";
          Ws_lwt.write conn (Websocket.Frame.create ~content:auth_msg ())
          >>= fun () ->
          let authenticated = ref false in
          let auth_failure_reason = ref None in
          let on_auth_success () =
            if not !authenticated
            then (
              authenticated := true;
              on_connected ();
              Lwt.async (fun () -> send_subscription !active_subscriptions))
          in
          let on_auth_error code msg =
            let reason = Printf.sprintf "Alpaca Market Data WS error (%d): %s" code msg in
            auth_failure_reason := Some reason;
            Lwt.async (fun () ->
              Lwt.catch
                (fun () -> Ws_lwt.close_transport conn)
                (fun _exn -> Lwt.return_unit))
          in
          (* One iteration per frame, spawned independently: a recursive
             [read >>= fun () -> loop ()] runs for the life of the connection and retains
             an Lwt node per frame. A read failure resolves [read_done] so the outer
             handler still reconnects. *)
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
            on_heartbeat ();
            (match !auth_failure_reason with
             | Some reason -> Lwt.fail (Failure reason)
             | None ->
               (match frame.Websocket.Frame.opcode with
                | Websocket.Frame.Opcode.Ping ->
                  let pong_frame =
                    Websocket.Frame.create
                      ~opcode:Websocket.Frame.Opcode.Pong
                      ~content:frame.Websocket.Frame.content
                      ()
                  in
                  Ws_lwt.write conn pong_frame
                | Websocket.Frame.Opcode.Pong ->
                  (* Reply to [send_ping]; resolves any pending waiter. *)
                  last_pong_time := Unix.gettimeofday ();
                  Lwt_condition.broadcast pong_condition ();
                  Lwt.return_unit
                | Websocket.Frame.Opcode.Close ->
                  Lwt.fail
                    (Failure "Alpaca Market Data WS received Close frame from server")
                | _ ->
                  let content = String.trim frame.Websocket.Frame.content in
                  let handle_content () =
                    if content = ""
                    then Lwt.return_unit
                    else if not (is_market_data content)
                    then (
                      handle_message_str ~on_auth_success ~on_auth_error content;
                      Lwt.return_unit)
                    else
                      match Concurrency.Parse_worker.try_submit_frame "alpaca" content with
                      | Queued -> Lwt.return_unit
                      | Unregistered ->
                        handle_message_str ~on_auth_success ~on_auth_error content;
                        Lwt.return_unit
                      | Full ->
                        Concurrency.Parse_worker_lwt.await_submit_frame
                          ~timeout_s:5.0
                          "alpaca"
                          content
                        >|= (function
                         | Queued -> ()
                         | Unregistered ->
                           handle_message_str ~on_auth_success ~on_auth_error content
                         | Stalled ->
                           Logging.warn_f
                             ~section
                             "Alpaca market-data parse queue stalled for 5.0s: dropping \
                              quote/trade frame")
                  in
                  handle_content ()
                  >>= fun () ->
                  (match !auth_failure_reason with
                   | Some reason -> Lwt.fail (Failure reason)
                   | None -> Lwt.return_unit)))
            >>= fun () -> read_loop ()
          in
          (* Session switching: while this incarnation is current, watch the session
             boundary. On a feed change (regular/pre/after-hours <-> overnight) close the
             socket; the catch handler reconnects on the other feed, holding the last real
             quote during the gap. *)
          let rec session_watcher () =
            Lwt_unix.sleep session_watch_seconds
            >>= fun () ->
            if !conn_generation <> my_gen
            then Lwt.return_unit
            else (
              match !active_conn with
              | Some c when c == conn ->
                let want_overnight = Alpaca_market_hours.is_overnight_hours () in
                if want_overnight <> is_overnight_feed
                then (
                  session_switch := true;
                  Logging.info_f
                    ~section
                    "Alpaca market session changed: switching to the %s feed"
                    (if want_overnight
                     then "overnight (v1beta1/overnight)"
                     else "regular (v2/" ^ !Alpaca_types.Config.data_feed ^ ")");
                  Lwt.catch
                    (fun () -> Ws_lwt.close_transport conn)
                    (fun _exn -> Lwt.return_unit))
                else (
                  Lwt.async session_watcher;
                  Lwt.return_unit)
              | _ -> Lwt.return_unit)
          in
          Lwt.async session_watcher;
          read_loop () >>= fun () -> read_done))
      (fun exn ->
        (* A superseded socket was closed on purpose; reporting it would make the
           supervisor reconnect on top of the replacement. *)
        let superseded = my_gen <> !conn_generation in
        if not superseded then active_conn := None;
        if superseded
        then Lwt.return_unit
        else if !session_switch
        then (
          (* Controlled switch: reconnect immediately on the other feed. *)
          Logging.info_f
            ~section
            "Alpaca data WS reconnecting to the %s feed"
            (if Alpaca_market_hours.is_overnight_hours () then "overnight" else "regular");
          connect_and_monitor ~on_failure ~on_connected ~on_heartbeat)
        else (
          let err = Printexc.to_string exn in
          Logging.debug_f ~section "Alpaca data WS disconnected: %s" err;
          on_failure err;
          Lwt.return_unit)))
;;

(** Sends a WebSocket Ping frame and waits for the matching Pong within [timeout_ms].
    Returns [true] when the Pong arrived, [false] on timeout or send failure. Records the
    round trip in venue "alpaca" (dashboard ws_ping). *)
let send_ping ~req_id ~timeout_ms : bool Lwt.t =
  match !active_conn with
  | None -> Lwt.return false
  | Some conn ->
    let send_time = Unix.gettimeofday () in
    Lwt.catch
      (fun () ->
        let payload = Printf.sprintf "dio:%d:%.6f" req_id send_time in
        Ws_lwt.write
          conn
          (Websocket.Frame.create ~opcode:Websocket.Frame.Opcode.Ping ~content:payload ())
        >>= fun () ->
        let timeout = float_of_int timeout_ms /. 1000.0 in
        Lwt.pick
          [ (Lwt_condition.wait pong_condition
             >>= fun () ->
             (* Guard against a stale Pong from an earlier ping. *)
             if !last_pong_time >= send_time
             then (
               Network_latency.record_ping_s "alpaca" (Unix.gettimeofday () -. send_time);
               Lwt.return true)
             else Lwt.return false)
          ; (Lwt_unix.sleep timeout
             >>= fun () ->
             (* The Pong may have landed just before the timeout fired. *)
             if !last_pong_time >= send_time
             then (
               Network_latency.record_ping_s "alpaca" (Unix.gettimeofday () -. send_time);
               Lwt.return true)
             else (
               Logging.warn_f ~section "Alpaca data WS ping timed out (req_id: %d)" req_id;
               Lwt.return false))
          ])
      (fun exn ->
        Logging.warn_f
          ~section
          "Alpaca data WS ping send failed: %s"
          (Printexc.to_string exn);
        Lwt.return false)
;;
