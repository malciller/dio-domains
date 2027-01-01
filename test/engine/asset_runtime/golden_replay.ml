(** Frozen golden-trace replay harness (test-only).

    Replays recorded production [Strategy_trace] files through the v2
    explicit-state task. Per-cycle market/account observations, venue lifecycle
    events (ack/fill/cancel/amend/reject) and the initial durable accumulation
    snapshot become normalized task events. The task's semantic effects are
    projected into the same [Strategy_trace.emitted] observations as the frozen
    golden trace. It never touches the old strategy state or orders and is not
    linked into production binaries. *)

module Trace = Dio_strategies.Strategy_trace
module Expr = Dio_strategies.Strategy_expr
open Dio_engine
open Dio_asset_runtime
open Dio_runtime
open Runtime_protocol

let entries_of_cycle (c : Trace.cycle) =
  List.concat_map
    (function
      | Trace.State es -> es
      | _ -> [])
    c.c_obs
;;

let events_of_cycle (c : Trace.cycle) =
  List.filter_map
    (function
      | Trace.Event e -> Some e
      | _ -> None)
    c.c_obs
;;

let f_entry entries key default =
  match List.assoc_opt key entries with
  | Some (Expr.V_float f) -> f
  | Some (Expr.V_int i) -> float_of_int i
  | _ -> default
;;

let i_entry entries key default =
  match List.assoc_opt key entries with
  | Some (Expr.V_int i) -> i
  | Some (Expr.V_float f) -> int_of_float f
  | _ -> default
;;

let parse_number s =
  let b = Buffer.create 16 in
  let rec go i =
    if i < String.length s
       && ((s.[i] >= '0' && s.[i] <= '9') || s.[i] = '.')
    then (
      Buffer.add_char b s.[i];
      go (i + 1))
  in
  go 0;
  match float_of_string_opt (Buffer.contents b) with
  | Some v -> v
  | None -> 0.0
;;

let split_symbol symbol =
  match String.split_on_char '/' symbol with
  | [ base; quote ] -> base, quote
  | _ -> symbol, "USD"
;;

let decode_lots s =
  List.filter_map
    (fun row ->
      match String.split_on_char ':' row with
      | [ p; q ] ->
        (match float_of_string_opt p, float_of_string_opt q with
         | Some p, Some q when p > 0.0 && q > 0.0 -> Some (p, q)
         | _ -> None)
      | _ -> None)
    (String.split_on_char ';' s)
;;

let seed_of_entries ?(open_orders = []) (entries : (string * Expr.value) list) : Asset_events.seed =
  let getf key default = f_entry entries key default in
  let lots =
    match List.assoc_opt "s_buy_lots" entries with
    | Some (Expr.V_string s) -> decode_lots s
    | _ -> []
  in
  let file_state =
    [ "cached_qty_increment", getf "s_cached_qty_increment" 0.0
    ; "cached_price_increment", getf "s_cached_price_increment" 0.0
    ; "cached_venue_min_qty", getf "s_cached_venue_min_qty" 0.0
    ; "cached_venue_min_notional", getf "s_cached_venue_min_notional" 0.0
    ; "cached_sell_mult", getf "s_cached_sell_mult" 1.0
    ; "armed", 1.0
    ]
    |> List.filter (fun (_, v) -> Float.is_finite v)
  in
  { Asset_events.accumulated_profit = getf "s_accumulated_profit" 0.0
  ; reserved_base = getf "s_reserved_base" 0.0
  ; profit_since_skim = getf "s_profit_since_skim" 0.0
  ; carry_credit_seq = i_entry entries "s_carry_credit_seq" 0
  ; recycle_seq = i_entry entries "s_recycle_seq" 0
  ; buy_lots = lots
  ; applied_fill_ids = []
  ; sell_levels = []
  ; file_state
  ; overlay_add_index = i_entry entries "s_overlay_add_index" 0
  ; overlay_entry = getf "s_overlay_entry" 0.0
  ; open_orders
  }
;;

let config_of_trace (tc : Config.trading_config) ~(trace : Trace.t) =
  let first_entries =
    let rec find = function
      | [] -> []
      | c :: rest ->
        let es = entries_of_cycle c in
        if es = [] then find rest else es
    in
    find trace
  in
  let base, quote = split_symbol tc.symbol in
  let qty =
    let raw = parse_number tc.qty in
    let grid_qty = f_entry first_entries "grid_qty" nan in
    if Float.is_finite grid_qty && grid_qty > 0.0 then grid_qty
    else if raw > 0.0
    then raw
    else 0.001
  in
  let scan_float key =
    let rec go = function
      | [] -> nan
      | (c : Trace.cycle) :: rest ->
        let es = entries_of_cycle c in
        let v = f_entry es key nan in
        if Float.is_finite v then v else go rest
    in
    go trace
  in
  let mid =
    let bid = scan_float "bid" in
    let ask = scan_float "ask" in
    if Float.is_finite bid && Float.is_finite ask && bid > 0.0 && ask > 0.0
    then (bid +. ask) /. 2.0
    else
      let p = scan_float "price" in
      if Float.is_finite p && p > 0.0 then p else 100.0
  in
  let fallback_price_increment () =
    match Config.normalize_exchange tc.exchange with
    | "hyperliquid" ->
      if mid > 0.0 then 10.0 ** (Float.floor (Float.log10 mid) -. 4.0) else 0.01
    | "kraken" ->
      if mid >= 1000.0 then 0.1
      else if mid >= 100.0 then 0.01
      else if mid >= 1.0 then 0.001
      else 0.0001
    | "alpaca" | "ibkr" -> if mid >= 1.0 then 0.01 else 0.0001
    | _ -> 0.01
  in
  let price_inc =
    let recorded = f_entry first_entries "s_cached_price_increment" nan in
    if Float.is_finite recorded && recorded > 0.0
    then recorded
    else fallback_price_increment ()
  in
  let qty_inc = f_entry first_entries "s_cached_qty_increment" 0.0001 in
  let min_qty = f_entry first_entries "s_cached_venue_min_qty" 0.0 in
  let min_notional =
    let recorded = f_entry first_entries "s_cached_venue_min_notional" nan in
    if Float.is_finite recorded then recorded else 1.0
  in
  let maker_fee =
    match tc.maker_fee with
    | Some f -> f
    | None -> f_entry first_entries "s_maker_fee" 0.0
  in
  let taker_fee =
    match tc.taker_fee with
    | Some f -> f
    | None -> f_entry first_entries "s_taker_fee" 0.0
  in
  let strategy_kind =
    let strategy = String.lowercase_ascii tc.strategy in
    if String.length strategy >= 7 && String.sub strategy 0 7 = "overlay"
    then Asset_types.Overlay Asset_types.default_overlay_config
    else if String.length strategy >= 5 && String.sub strategy 0 5 = "carry"
    then
      Asset_types.Carry
        { Asset_types.default_carry_config with hedge_symbol = base }
    else if String.equal strategy "jacobs_ladder"
    then Asset_types.Grid
    else Asset_types.File_bound tc.strategy
  in
  let strategy_file_source, file_ast =
    match strategy_kind with
    | Asset_types.File_bound name ->
      (match Dio_strategies.Strategy_loader.load ~name with
       | Ok (_, parsed) ->
         ( Yojson.Basic.to_string
             (Dio_strategies.Strategy_file.to_json parsed)
         , Some parsed )
       | Error _ -> "", None)
    | _ -> "", None
  in
  { (Asset_types.default_config
       ~exchange:tc.exchange
       ~symbol:tc.symbol
       ~base_asset:base
       ~quote_asset:quote) with
    qty
  ; grid_interval_pct =
      (let gi = scan_float "grid_interval" in
       if Float.is_finite gi && gi > 0.0 then gi else fst tc.grid_interval)
  ; accumulation_buffer =
      (let ab = scan_float "accumulation_buffer" in
       if Float.is_finite ab && ab > 0.0 then ab else 1.0)
  ; sell_mult = f_entry first_entries "s_cached_sell_mult" 1.0
  ; maker_fee
  ; taker_fee
  ; price_increment = if price_inc > 0.0 then price_inc else 0.01
  ; qty_increment = if qty_inc > 0.0 then qty_inc else 0.0001
  ; min_qty
  ; min_notional
  ; strategy = tc.strategy
  ; strategy_kind
  ; strategy_file_source
  ; file_ast
  }
;;

let emitted_of_effect (e : Runtime_protocol.effect) : Trace.emitted =
  let op, symbol, side, qty, price, order_id =
    match e.intent with
    | Place { symbol; side; price; qty } ->
      let side = match side with Buy -> "buy" | Sell -> "sell" in
      "place", symbol, side, qty, price, None
    | Amend { symbol; order_id; price; qty } ->
      let side = "" in
      "amend", symbol, side, qty, price, Some order_id
    | Cancel { symbol; order_id } -> "cancel", symbol, "", 0.0, nan, Some order_id
  in
  { Trace.em_op = op
  ; em_symbol = symbol
  ; em_side = side
  ; em_qty = qty
  ; em_price = price
  ; em_post_only =
      (match op with
       | "place" | "amend" -> true
       | _ -> false)
  ; em_order_id = order_id
  }
;;

let task_events_of_cycle ~cycle_index ~seqs entries =
  let bid = f_entry entries "bid" nan in
  let ask = f_entry entries "ask" nan in
  let abal = f_entry entries "asset_balance" nan in
  let qbal = f_entry entries "quote_balance" nan in
  let now = f_entry entries "now" 0.0 in
  let ts_ns = Int64.of_float (now *. 1e9) in
  let book_seq = List.assoc "book" seqs + 1 in
  let acct_seq = List.assoc "account" seqs + 1 in
  let events = ref [] in
  let add_books =
    if Float.is_finite bid && Float.is_finite ask && bid > 0.0 && ask > 0.0
    then (
      let payload =
        Asset_events.encode_payload
          (Asset_events.Book
             { bid; ask; bid_qty = 0.0; ask_qty = 0.0; ts_ns })
      in
      events := !events @ [ Market { source = "market"; seq = Int64.of_int book_seq; payload } ];
      Some ("book", book_seq))
    else None
  in
  let add_acct =
    if Float.is_finite abal && Float.is_finite qbal
    then (
      let payload =
        Asset_events.encode_payload
          (Asset_events.Balance { base = abal; quote = qbal; ts_ns })
      in
      events := !events @ [ Market { source = "account"; seq = Int64.of_int acct_seq; payload } ];
      Some ("account", acct_seq))
    else None
  in
  let seqs =
    match add_books, add_acct with
    | Some (_, v), Some (k2, v2) ->
      List.sort_uniq
        (fun (a, _) (b, _) -> String.compare a b)
        (("book", v) :: (k2, v2) :: seqs)
    | Some (k, v), None -> (k, v) :: seqs
    | None, Some (k, v) -> (k, v) :: seqs
    | None, None -> seqs
  in
  ignore cycle_index;
  !events, seqs
;;

type replay_result =
  { trace : Trace.t
  ; final_state : Asset_types.t
  }

(** Replay with explicit-state restart (encode/decode at cycle boundaries) and
    feed reconnect (resync control + fresh snapshot in the same cycle). *)
let replay_with
      ?(restart_every = 0)
      ?(reconnect_every = 0)
      ?(seed_from_snapshot = true)
      ~(tc : Config.trading_config)
      (trace : Trace.t)
      : replay_result
  =
  let config = config_of_trace tc ~trace in
  let state = ref (Asset_types.initial ~id:tc.symbol config) in
  let seeded = ref false in
  let seqs = ref [ "book", 0; "account", 0 ] in
  let pending_auto = ref [] in
  let order_seq = ref 0 in
  let pending_place_queue = Queue.create () in
  let order_effect : (string, int64) Hashtbl.t = Hashtbl.create 32 in
  let effect_side : (int64, string) Hashtbl.t = Hashtbl.create 32 in
  let order_side : (string, string) Hashtbl.t = Hashtbl.create 64 in
  let initial_orders =
    match trace with
    | [] -> []
    | c :: _ ->
      List.filter_map
        (function
          | Trace.Order_intent (oi : Trace.order_intent) ->
            (match oi.oi_order_id with
             | None -> None
             | Some oid ->
               Some
                 ( oid
                 , oi.oi_side
                 , oi.oi_price
                 , oi.oi_qty ))
          | _ -> None)
        c.c_obs
  in
  List.iter
    (fun (oid, side, _, _) ->
      Hashtbl.replace order_effect oid 0L;
      Hashtbl.replace order_side oid side)
    initial_orders;
  let fill_progress : (string, float) Hashtbl.t = Hashtbl.create 32 in
  let trace_has_events =
    List.exists (fun c -> events_of_cycle c <> []) trace
  in
  let next_control ctrl = Control ctrl in
  let next_order_event kind effect_id =
    incr order_seq;
    Order { task_id = tc.symbol; seq = Int64.of_int !order_seq; effect_id; kind }
  in
  let map_effect_for_order ~order_id =
    match Hashtbl.find_opt order_effect order_id with
    | Some eid ->
      if not (Hashtbl.mem order_side order_id)
      then
        (match Hashtbl.find_opt effect_side eid with
         | Some side -> Hashtbl.replace order_side order_id side
         | None -> ());
      eid
    | None ->
      if Queue.is_empty pending_place_queue
      then 0L
      else (
        let eid, side = Queue.pop pending_place_queue in
        Hashtbl.replace order_effect order_id eid;
        Hashtbl.replace order_side order_id side;
        eid)
  in
  let emitted_for (e : effect) =
    let em = emitted_of_effect e in
    match e.intent with
    | Amend { order_id; _ } ->
      let side =
        Option.value (Hashtbl.find_opt order_side order_id) ~default:""
      in
      { em with em_side = side }
    | _ -> em
  in
  let events_of_trace_events (evs : Trace.event_obs list) =
    List.concat_map
      (fun (ev : Trace.event_obs) ->
        let order_id = ev.ev_order_id in
        let effect_id = map_effect_for_order ~order_id in
        match ev.ev_kind with
        | "acknowledged" ->
          [ next_order_event
              (Accepted
                 { order_id
                 ; client_order_id =
                     Option.value ev.ev_cl_ord_id ~default:order_id
                 })
              effect_id
          ]
        | "filled" ->
          [ next_order_event
              (Filled { order_id; qty = ev.ev_qty; price = ev.ev_price })
              effect_id
          ]
        | "partially_filled" ->
          let prev =
            Option.value (Hashtbl.find_opt fill_progress order_id) ~default:0.0
          in
          let delta = ev.ev_qty -. prev in
          if delta > 1e-12
          then (
            Hashtbl.replace fill_progress order_id ev.ev_qty;
            [ next_order_event
                (Filled { order_id; qty = delta; price = ev.ev_price })
                effect_id
            ])
          else []
        | "cancelled" ->
          let fill =
            if ev.ev_qty > 0.0 && ev.ev_price > 0.0
            then
              [ next_order_event
                  (Filled { order_id; qty = ev.ev_qty; price = ev.ev_price })
                  effect_id
              ]
            else []
          in
          fill
          @ [ next_order_event
                (Cancelled { order_id; reason = "replayed" })
                effect_id
            ]
        | "amended" ->
          let id = if ev.ev_new_order_id <> "" then ev.ev_new_order_id else order_id in
          if id <> order_id
          then (
            Hashtbl.replace order_effect id effect_id;
            [ next_order_event
                (Amended { order_id = id; price = ev.ev_price; qty = ev.ev_qty })
                effect_id
            ])
          else
            [ next_order_event
                (Amended { order_id = id; price = ev.ev_price; qty = ev.ev_qty })
                effect_id
            ]
        | "failed" | "rejected" | "cancel_failed" | "amendment_failed" ->
          [ next_order_event (Rejected { reason = ev.ev_reason }) effect_id ]
        | "cancel_cleanup" ->
          [ next_order_event (Cancelled { order_id; reason = "cleanup" }) effect_id ]
        | _ -> [])
      evs
  in
  let out = ref [] in
  List.iteri
    (fun idx (c : Trace.cycle) ->
      let entries = entries_of_cycle c in
      let initial_events =
        if seed_from_snapshot && (not !seeded) && entries <> []
        then (
          seeded := true;
          let sd = seed_of_entries ~open_orders:initial_orders entries in
          let payload = Asset_events.encode_payload (Asset_events.Seed sd) in
          [ Market { source = "control"; seq = 0L; payload } ])
        else []
      in
      let input_events, seqs' =
        task_events_of_cycle ~cycle_index:idx ~seqs:!seqs entries
      in
      seqs := seqs';
      let reconnect_events =
        if reconnect_every > 0 && idx > 0 && idx mod reconnect_every = 0
        then [ next_control "resync" ]
        else []
      in
      let trace_order_events =
        if trace_has_events then events_of_trace_events (events_of_cycle c) else []
      in
      let old_auto = !pending_auto in
      pending_auto := [];
      let events =
        initial_events @ reconnect_events @ trace_order_events @ old_auto @ input_events
      in
      let next, effects, _ = Asset_decide.step !state config events in
      state := next;
      List.iter
        (fun (e : effect) ->
          match e.intent with
          | Place { side; _ } ->
            let side_s = match side with Buy -> "buy" | Sell -> "sell" in
            Hashtbl.replace effect_side e.effect_id side_s;
            Queue.push (e.effect_id, side_s) pending_place_queue
          | _ -> ())
        effects;
      if not trace_has_events
      then (
        let next_events = ref [] in
        List.iter
          (fun (e : effect) ->
            match e.intent with
            | Place _ ->
              let oid = Printf.sprintf "v2-%Ld" e.effect_id in
              Hashtbl.replace order_effect oid e.effect_id;
              next_events
              := !next_events
                 @ [ next_order_event
                       (Accepted { order_id = oid; client_order_id = oid })
                       e.effect_id
                   ]
            | Cancel { order_id; _ } ->
              next_events
              := !next_events
                 @ [ next_order_event
                       (Cancelled { order_id; reason = "accepted" })
                       e.effect_id
                   ]
            | Amend { order_id; price; qty; _ } ->
              next_events
              := !next_events
                 @ [ next_order_event (Amended { order_id; price; qty }) e.effect_id ]
          )
          effects;
        pending_auto := !next_events);
      if restart_every > 0 && (idx + 1) mod restart_every = 0
      then (
        let raw = Asset_codec.encode !state in
        state := Asset_codec.decode raw);
      out
      := { Trace.c_index = idx
         ; c_obs = List.map (fun e -> Trace.Emitted (emitted_for e)) effects
         }
         :: !out)
    trace;
  { trace = List.rev !out; final_state = !state }
;;

let replay ~(tc : Config.trading_config) (trace : Trace.t) : Trace.t =
  let result = replay_with ~tc trace in
  result.trace
;;
