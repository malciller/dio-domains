(** Production venue-feed adapters for the event-driven asset task.

    A production asset owns four SWMR rings (market book, account balances,
    venue funding/position, oracle status). Venue adapters read the existing
    exchange feed stores/ring cursors and normalize each update into an
    [Asset_events] payload written to the matching ring. The task consumes the
    rings through [Asset_feed], so sequence numbers, lapped-reader resync and
    bounded batching have one implementation for production and tests.

    No decision code reads exchange stores directly: the loop below is the only
    bridge from venue state to task events. *)

open Dio_runtime
open Dio_asset_runtime

module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

let ring_capacity = 64
let ring_slot_size = 1024

type handlers =
  { iter_book : int -> (float -> float -> float -> float -> unit) -> int
  ; read_balance : unit -> (float * float * int64) option
  ; read_funding : unit -> Asset_events.funding option
  ; read_position : unit -> Asset_events.position option
  ; read_oracle : unit -> Asset_events.oracle option
  ; read_book : unit -> (float * float) option
  ; iter_executions : int -> (Types.execution_event -> unit) -> int
  ; has_book : unit -> bool
  }

let uses_available_base exchange =
  Asset_venue_rules.uses_available_base_balance exchange
;;

let handlers_of_exchange ~exchange ~symbol : handlers option =
  let exchange = Config.normalize_exchange exchange in
  match Exchange.Registry.get exchange with
  | None -> None
  | Some (module Ex : Exchange.S) ->
    let base, quote = Asset_orchestration.split_symbol symbol in
    let get_balance_fast = Ex.get_tradeable_balance_fast in
    let get_available_fast = Ex.get_available_balance_fast in
    let now_ns () = Runtime_clock.now_ns () in
    let balance_ts asset =
      match Ex.get_balance_updated_at_fast ~asset () with
      | Some t -> Int64.of_float (t *. 1e9)
      | None -> now_ns ()
    in
    Some
      { iter_book =
          (fun start_pos cb ->
            Ex.iter_top_of_book_events ~symbol ~start_pos cb)
      ; read_balance =
          (fun () ->
            let base_qty =
              try
                if uses_available_base exchange
                then
                  let v = get_available_fast ~asset:base () in
                  if Float.is_finite v then v else get_balance_fast ~asset:base ()
                else get_balance_fast ~asset:base ()
              with
              | _ -> 0.0
            in
            let quote_qty =
              try get_balance_fast ~asset:quote () with
              | _ -> 0.0
            in
            if Float.is_finite base_qty && Float.is_finite quote_qty
            then
              Some
                ( Float.max 0.0 base_qty
                , Float.max 0.0 quote_qty
                , balance_ts base )
            else None)
      ; read_funding =
          (fun () ->
            match Exchange.Registry.get_market_context exchange with
            | None -> None
            | Some (module Mc : Exchange.Market_context.S) ->
              (match Mc.get_funding ~coin:base with
               | None -> None
               | Some f ->
                 let apr = f.funding *. 24.0 *. 365.0 in
                 Some
                   { Asset_events.apr
                   ; basis = f.premium
                   ; funding_ts_ns =
                       (if f.updated_at > 0.0
                        then Int64.of_float (f.updated_at *. 1e9)
                        else now_ns ())
                   }))
      ; read_position =
          (fun () ->
            match Exchange.Registry.get_market_context exchange with
            | None -> None
            | Some (module Mc : Exchange.Market_context.S) ->
              (match Mc.get_position ~coin:base with
               | None -> None
               | Some p ->
                 let funding_apr =
                   match Mc.get_funding ~coin:base with
                   | Some f -> f.funding *. 24.0 *. 365.0
                   | None -> 0.0
                 in
                 if Float.is_finite p.qty && p.entry > 0.0
                 then
                   Some
                     { Asset_events.inventory = p.qty
                     ; entry_price = p.entry
                     ; funding_apr
                     ; position_ts_ns =
                         (if p.updated_at > 0.0
                          then Int64.of_float (p.updated_at *. 1e9)
                          else now_ns ())
                     }
                 else None))
      ; read_oracle =
          (fun () ->
            match
              Dio_oracle.Oracle_runtime.decision_for ~exchange ~symbol
            with
            | None -> None
            | Some d ->
              Some
                { Asset_events.active = d.active
                ; oracle_ts_ns = now_ns ()
                })
      ; read_book =
          (fun () ->
            match Ex.get_top_of_book_fast ~symbol () with
            | Some (bid, _, ask, _) when Float.is_finite bid && Float.is_finite ask -> Some (bid, ask)
            | _ -> None)
      ; iter_executions =
          (fun start_pos cb ->
            Ex.iter_execution_events ~symbol ~start_pos cb)
      ; has_book = (fun () -> Ex.has_orderbook_data ~symbol)
      }
;;

type ring =
  { ring : Runtime_ring.Swmr.t
  ; reader : Asset_feed.reader
  }

let make_ring ~source =
  let lay =
    Runtime_ring.Swmr.layout ~base:0 ~capacity:ring_capacity ~slot_size:ring_slot_size
  in
  let shm = Runtime_shm.create lay.bytes in
  let ring = Runtime_ring.Swmr.create shm lay in
  { ring; reader = Asset_feed.attach ~source ~ring ~cursor:0L }
;;

type t =
  { exchange : string
  ; symbol : string
  ; base_asset : string
  ; quote_asset : string
  ; handlers : handlers
  ; market : ring
  ; account : ring
  ; venue : ring
  ; oracle : ring
  ; mutable market_seq : int64
  ; mutable account_seq : int64
  ; mutable venue_seq : int64
  ; mutable oracle_seq : int64
  ; mutable book_cursor : int
  ; mutable exec_cursor : int
  ; mutable last_book : (float * float) option
  ; mutable last_balance : (float * float) option
  ; mutable last_funding : (float * float * int64) option
  ; mutable last_position : (float * float * float * int64) option
  ; mutable last_oracle : bool option
  ; mutable exec_progress : (string, float) Hashtbl.t
  ; mutable connected : bool
  ; mutable reconnect_count : int
  }

let create ~(asset : Config.trading_config) ~handlers =
  let exchange = Config.normalize_exchange asset.exchange in
  let base_asset, quote_asset = Asset_orchestration.split_symbol asset.symbol in
  { exchange
  ; symbol = asset.symbol
  ; base_asset
  ; quote_asset
  ; handlers
  ; market = make_ring ~source:"market"
  ; account = make_ring ~source:"account"
  ; venue = make_ring ~source:"venue"
  ; oracle = make_ring ~source:"oracle"
  ; market_seq = 0L
  ; account_seq = 0L
  ; venue_seq = 0L
  ; oracle_seq = 0L
  ; book_cursor = 0
  ; exec_cursor = 0
  ; last_book = None
  ; last_balance = None
  ; last_funding = None
  ; last_position = None
  ; last_oracle = None
  ; exec_progress = Hashtbl.create 32
  ; connected = false
  ; reconnect_count = 0
  }

let emit_market feed payload =
  feed.market_seq <- Int64.add feed.market_seq 1L;
  match Runtime_ring.Swmr.write feed.market.ring payload with
  | Ok _ -> ()
  | Error e ->
    Logging.warn_f
      ~section:"asset_feed_adapter"
      "market ring write failed for %s: %s"
      feed.symbol
      e
;;

let push_book feed ~bid ~ask ~bid_qty ~ask_qty ~ts_ns =
  Asset_events.encode_payload
    (Asset_events.Book { bid; ask; bid_qty; ask_qty; ts_ns })
  |> fun payload -> emit_market feed payload
;;

let push_balance feed ~base ~quote ~ts_ns =
  feed.account_seq <- Int64.add feed.account_seq 1L;
  let payload =
    Asset_events.encode_payload (Asset_events.Balance { base; quote; ts_ns })
  in
  ignore (Runtime_ring.Swmr.write feed.account.ring payload)
;;

let push_funding feed (f : Asset_events.funding) =
  feed.venue_seq <- Int64.add feed.venue_seq 1L;
  let payload = Asset_events.encode_payload (Asset_events.Funding f) in
  ignore (Runtime_ring.Swmr.write feed.venue.ring payload)
;;

let push_position feed (p : Asset_events.position) =
  feed.venue_seq <- Int64.add feed.venue_seq 1L;
  let payload = Asset_events.encode_payload (Asset_events.Position p) in
  ignore (Runtime_ring.Swmr.write feed.venue.ring payload)
;;

let push_oracle feed (o : Asset_events.oracle) =
  feed.oracle_seq <- Int64.add feed.oracle_seq 1L;
  let payload = Asset_events.encode_payload (Asset_events.Oracle o) in
  ignore (Runtime_ring.Swmr.write feed.oracle.ring payload)
;;

let changed_float a b =
  not (Float.is_finite a && Float.is_finite b)
  || Float.abs (a -. b) > 1e-12 *. Float.max 1.0 (Float.max (Float.abs a) (Float.abs b))
;;

let changed_pair a b =
  match a, b with
  | Some (x1, y1), Some (x2, y2) -> changed_float x1 x2 || changed_float y1 y2
  | Some _, None | None, Some _ -> true
  | None, None -> false
;;

(** Pull current venue observations into the rings. This runs only on a
    producer wake or expiry deadline, never in the task's decision path. *)
let poll_venue feed =
  let now_ns = Runtime_clock.now_ns () in
  let book_ref = ref None in
  let new_cursor =
    try
      feed.handlers.iter_book feed.book_cursor (fun bid _bid_qty ask _ask_qty ->
        book_ref := Some (bid, ask))
    with
    | _ -> feed.book_cursor
  in
  feed.book_cursor <- new_cursor;
  let current_book =
    match !book_ref with
    | Some _ as b -> b
    | None -> (try feed.handlers.read_book () with _ -> None)
  in
  (match current_book with
   | Some (bid, ask) when Float.is_finite bid && Float.is_finite ask && bid > 0.0 && ask > 0.0 ->
     if changed_pair feed.last_book (Some (bid, ask))
     then (
       feed.last_book <- Some (bid, ask);
       push_book feed ~bid ~ask ~bid_qty:0.0 ~ask_qty:0.0 ~ts_ns:now_ns)
   | _ -> ());
  (match feed.handlers.read_balance () with
   | Some (base, quote, ts_ns) ->
     if changed_pair feed.last_balance (Some (base, quote))
     then (
       feed.last_balance <- Some (base, quote);
       push_balance feed ~base ~quote ~ts_ns)
   | None -> ());
  (match feed.handlers.read_funding () with
   | Some f ->
     let key = f.apr, f.basis, f.funding_ts_ns in
     let changed =
       match feed.last_funding with
       | Some (a, b, ts) ->
         changed_float a f.apr || changed_float b f.basis || ts <> f.funding_ts_ns
       | None -> true
     in
     if changed
     then (
       feed.last_funding <- Some key;
       push_funding feed f)
   | None -> ());
  (match feed.handlers.read_position () with
   | Some p ->
     let changed =
       match feed.last_position with
       | Some (inv, entry, apr, ts) ->
         changed_float inv p.inventory
         || changed_float entry p.entry_price
         || changed_float apr p.funding_apr
         || ts <> p.position_ts_ns
       | None -> true
     in
     if changed
     then (
       feed.last_position
       <- Some (p.inventory, p.entry_price, p.funding_apr, p.position_ts_ns);
       push_position feed p)
   | None -> ());
  (match feed.handlers.read_oracle () with
   | Some o ->
     let changed =
       match feed.last_oracle with
       | Some active -> Bool.equal active o.active
       | None -> false
     in
     if not changed
     then (
       feed.last_oracle <- Some o.active;
       push_oracle feed o)
   | None -> ());
  let connected = try feed.handlers.has_book () with _ -> false in
  if Bool.equal connected feed.connected = false
  then (
    if connected then feed.connected <- true
    else (
      feed.connected <- false;
      feed.reconnect_count <- feed.reconnect_count + 1;
      feed.book_cursor <- 0;
      feed.last_book <- None))
;;

(** Pump every source ring into the scheduler. Returns [true] when at least one
    event was published, and [true] as second element when any reader lapped
    (which already published a resync control to the task). *)
let pump ?on_event ~scheduler feed =
  poll_venue feed;
  let pump_ring (r : ring) =
    let rec go pumped lapped =
      let n, lap, more =
        Asset_feed.pump_publish ?on_event ~scheduler r.reader
      in
      let pumped = pumped + n in
      let lapped = lapped || lap in
      if more && n > 0 then go pumped lapped else pumped > 0, lapped
    in
    go 0 false
  in
  let m_any, m_lap = pump_ring feed.market in
  let a_any, a_lap = pump_ring feed.account in
  let v_any, v_lap = pump_ring feed.venue in
  let o_any, o_lap = pump_ring feed.oracle in
  m_any || a_any || v_any || o_any, m_lap || a_lap || v_lap || o_lap
;;

(** Read normalized order outcomes from the venue execution ring. Cumulative
    fill quantities are converted into incremental fill deltas per order id. *)
let read_executions feed : (string * string option * Types.execution_event * Runtime_protocol.order_event_kind) list =
  let outcomes = ref [] in
  let push_ev ev =
    let order_id = ev.Types.order_id in
    let cl_ord_id = ev.Types.cl_ord_id in
    let prev_filled =
      Option.value (Hashtbl.find_opt feed.exec_progress order_id) ~default:0.0
    in
    let filled = if Float.is_finite ev.filled_qty then Float.max 0.0 ev.filled_qty else 0.0 in
    let delta = filled -. prev_filled in
    let kind =
      if String.equal order_id "" then None
      else if ev.is_amended then
        Some
          (Runtime_protocol.Amended
             { order_id
             ; price = Option.value ev.limit_price ~default:ev.avg_price
             ; qty =
                 (if Float.is_finite ev.remaining_qty then ev.remaining_qty else 0.0)
                 +. (if Float.is_finite ev.filled_qty then ev.filled_qty else 0.0)
             })
      else (
        match ev.order_status with
        | Types.Canceled | Types.Expired | Types.Rejected ->
          Some
            (Runtime_protocol.Cancelled
               { order_id
               ; reason =
                   (match ev.order_status with
                    | Types.Canceled -> "venue_cancelled"
                    | Types.Expired -> "venue_expired"
                    | _ -> "venue_rejected")
               })
        | Types.Filled | Types.PartiallyFilled | Types.New | Types.Pending | Types.Unknown _ ->
          if delta > 1e-12
          then (
            Hashtbl.replace feed.exec_progress order_id filled;
            Some
              (Runtime_protocol.Filled
                 { order_id
                 ; qty = delta
                 ; price =
                     (if Float.is_finite ev.avg_price && ev.avg_price > 0.0
                      then ev.avg_price
                      else Option.value ev.limit_price ~default:0.0)
                 }))
          else None)
    in
    match kind with
    | Some kind -> outcomes := (order_id, cl_ord_id, ev, kind) :: !outcomes
    | None -> ()
  in
  let next_cursor =
    try feed.handlers.iter_executions feed.exec_cursor push_ev with
    | _ -> feed.exec_cursor
  in
  if next_cursor > feed.exec_cursor
  then (
    feed.exec_cursor <- next_cursor;
    List.rev !outcomes)
  else []
;;

let reset_after_reconnect feed =
  feed.reconnect_count <- feed.reconnect_count + 1;
  feed.book_cursor <- 0;
  feed.exec_cursor <- 0;
  feed.last_book <- None;
  feed.last_balance <- None;
  feed.last_funding <- None;
  feed.last_position <- None;
  feed.last_oracle <- None;
  Hashtbl.reset feed.exec_progress
;;

(** Event-driven mailbox variant used by the process-sharded controller: read
    newly published ring entries as a list of task events without touching a
    local scheduler. A lapped reader emits one resync control before the fresh
    snapshot batch and reports [remaining = true] when more entries are queued. *)
let next_events feed : Runtime_protocol.task_event list * bool * bool =
  poll_venue feed;
  let drain_ring (r : ring) =
    let res = Runtime_ring.Swmr.read_since r.reader.Asset_feed.ring ~cursor:(Asset_feed.cursor r.reader) in
    let entries = res.entries in
    let events =
      List.map
        (fun (seq, payload) ->
          Runtime_protocol.Market
            { source = r.reader.Asset_feed.source
            ; seq = Int64.add seq 1L
            ; payload
            })
        entries
    in
    (match List.rev entries with
     | (last_seq, _) :: _ -> Asset_feed.reset_cursor r.reader ~cursor:(Int64.add last_seq 1L)
     | [] -> ());
    let remaining = Int64.compare (Asset_feed.cursor r.reader) res.next < 0 in
    events, res.lapped, remaining
  in
  let m_events, m_lap, m_more = drain_ring feed.market in
  let a_events, a_lap, a_more = drain_ring feed.account in
  let v_events, v_lap, v_more = drain_ring feed.venue in
  let o_events, o_lap, o_more = drain_ring feed.oracle in
  let lapped = m_lap || a_lap || v_lap || o_lap in
  let control =
    if lapped
    then [ Runtime_protocol.Control "resync" ]
    else []
  in
  control @ m_events @ a_events @ v_events @ o_events, lapped, m_more || a_more || v_more || o_more
;;

let force_resync feed =
  feed.last_book <- None;
  feed.last_balance <- None;
  feed.last_funding <- None;
  feed.last_position <- None;
  feed.last_oracle <- None
;;
