(** Deterministic versioned codec for {!Asset_types.t}. *)

open Dio_runtime
open Runtime_codec
open Runtime_protocol
open Asset_types

let write_option w writev = function
  | None -> write_u8 w 0
  | Some v ->
    write_u8 w 1;
    writev v
;;

let read_option r readv =
  match read_u8 r with
  | 0 -> None
  | 1 -> Some (readv r)
  | n -> raise (Decode_error (Printf.sprintf "invalid option tag %d" n))
;;

let write_phase w = function
  | Warming -> write_u8 w 0
  | Trading -> write_u8 w 1
  | Halted reason ->
    write_u8 w 2;
    write_string w reason
;;

let read_phase r =
  match read_u8 r with
  | 0 -> Warming
  | 1 -> Trading
  | 2 -> Halted (read_string r)
  | n -> raise (Decode_error (Printf.sprintf "invalid phase tag %d" n))
;;

let write_side w = function
  | Buy -> write_u8 w 0
  | Sell -> write_u8 w 1
;;

let read_side r =
  match read_u8 r with
  | 0 -> Buy
  | 1 -> Sell
  | n -> raise (Decode_error (Printf.sprintf "invalid side tag %d" n))
;;

let write_order_status w = function
  | Pending_accept -> write_u8 w 0
  | Open -> write_u8 w 1
  | Cancelled -> write_u8 w 2
  | Filled -> write_u8 w 3
;;

let read_order_status r =
  match read_u8 r with
  | 0 -> Pending_accept
  | 1 -> Open
  | 2 -> Cancelled
  | 3 -> Filled
  | n -> raise (Decode_error (Printf.sprintf "invalid order status tag %d" n))
;;

let write_intent_kind w k = write_intent_kind w k

let encode (s : t) =
  let w = writer () in
  write_u32 w s.schema_version;
  write_string w s.task_id;
  write_string w s.config_digest;
  write_phase w s.phase;
  write_i64 w s.logical_time_ns;
  write_i64 w s.rng_state;
  write_i64 w s.market_seq;
  write_i64 w s.account_seq;
  write_i64 w s.order_event_seq;
  write_i64 w s.next_effect_id;
  write_option w
    (fun (bid, ask, ts) ->
       write_f64 w bid;
       write_f64 w ask;
       write_i64 w ts)
    s.book;
  write_option w
    (fun (base, quote, ts) ->
       write_f64 w base;
       write_f64 w quote;
       write_i64 w ts)
    s.balances;
  write_option w (write_f64 w) s.anchor_price;
  write_f64 w s.position_base;
  write_f64 w s.realized_quote;
  write_u32 w (List.length s.open_orders);
  List.iter
    (fun (o : order) ->
      write_i64 w o.effect_id;
      write_option w (write_string w) o.venue_order_id;
      write_side w o.side;
      write_f64 w o.price;
      write_f64 w o.qty;
      write_f64 w o.remaining;
      write_order_status w o.status;
      write_i64 w o.created_ns;
      write_i64 w o.updated_ns)
    s.open_orders;
  write_u32 w (List.length s.outbox);
  List.iter
    (fun (e : outbox_entry) ->
      write_i64 w e.effect_id;
      write_intent_kind w e.intent)
    s.outbox;
  write_option w (write_string w) s.risk_halted;
  write_i64 w s.last_decision_ns;
  write_option w (write_i64 w) s.last_order_ack_ns;
  write_u32 w (List.length s.seen_control);
  List.iter (write_string w) s.seen_control;
  (* strategy sub-state *)
  write_f64 w s.strat.inventory;
  write_option w (write_side w) s.strat.hedge_side;
  write_f64 w s.strat.hedge_qty;
  write_option w (write_f64 w) s.strat.overlay_anchor;
  write_f64 w s.strat.funding_apr;
  write_f64 w s.strat.basis;
  write_bool w s.strat.carry_open;
  write_option w (write_side w) s.strat.carry_side;
  write_f64 w s.strat.carry_entry_price;
  write_f64 w s.strat.carry_entry_funding;
  write_i64 w s.strat.carry_funding_cursor;
  write_bool w s.strat.native_armed;
  write_u32 w s.strat.native_counter;
  write_u32 w (List.length s.strat.feed_marks);
  List.iter
    (fun (src, seq) ->
      write_string w src;
      write_i64 w seq)
    s.strat.feed_marks;
  write_i64 w s.strat.last_funding_ts;
  write_i64 w s.strat.last_position_ts;
  write_option w (write_f64 w) s.strat.last_buy_limit;
  write_bool w s.strat.buy_rung_owed;
  write_f64 w s.strat.accumulated_profit;
  write_f64 w s.strat.reserved_base;
  write_f64 w s.strat.profit_since_skim;
  write_u32 w s.strat.carry_credit_seq;
  write_u32 w s.strat.recycle_seq;
  let write_pairs pairs =
    write_u32 w (List.length pairs);
    List.iter
      (fun (a, b) ->
        write_f64 w a;
        write_f64 w b)
      pairs
  in
  write_pairs s.strat.buy_lots;
  write_u32 w (List.length s.strat.applied_fill_ids);
  List.iter (write_string w) s.strat.applied_fill_ids;
  write_pairs s.strat.sell_levels;
  write_u32 w (List.length s.strat.file_state);
  List.iter
    (fun (k, v) ->
      write_string w k;
      write_f64 w v)
    s.strat.file_state;
  write_u32 w s.strat.overlay_add_index;
  write_f64 w s.strat.overlay_entry;
  write_u32 w (List.length s.strat.file_strings);
  List.iter
    (fun (k, v) ->
      write_string w k;
      write_string w v)
    s.strat.file_strings;
  write_f64 w s.strat.reserved_quote;
  contents w
;;

let decode raw =
  let r = reader raw in
  let schema_version = read_u32 r in
  if schema_version <> Asset_types.schema_version
  then raise (Decode_error (Printf.sprintf "unsupported asset state schema %d" schema_version));
  let task_id = read_string r in
  let config_digest = read_string r in
  let phase = read_phase r in
  let logical_time_ns = read_i64 r in
  let rng_state = read_i64 r in
  let market_seq = read_i64 r in
  let account_seq = read_i64 r in
  let order_event_seq = read_i64 r in
  let next_effect_id = read_i64 r in
  let book =
    read_option r (fun r ->
      let bid = read_f64 r in
      let ask = read_f64 r in
      let ts = read_i64 r in
      bid, ask, ts)
  in
  let balances =
    read_option r (fun r ->
      let base = read_f64 r in
      let quote = read_f64 r in
      let ts = read_i64 r in
      base, quote, ts)
  in
  let anchor_price = read_option r read_f64 in
  let position_base = read_f64 r in
  let realized_quote = read_f64 r in
  let n_orders = read_u32 r in
  let open_orders =
    List.init n_orders (fun _ ->
      let effect_id = read_i64 r in
      let venue_order_id = read_option r read_string in
      let side = read_side r in
      let price = read_f64 r in
      let qty = read_f64 r in
      let remaining = read_f64 r in
      let status = read_order_status r in
      let created_ns = read_i64 r in
      let updated_ns = read_i64 r in
      { effect_id
      ; venue_order_id
      ; side
      ; price
      ; qty
      ; remaining
      ; status
      ; created_ns
      ; updated_ns
      })
  in
  let n_outbox = read_u32 r in
  let outbox =
    List.init n_outbox (fun _ ->
      let effect_id = read_i64 r in
      let intent = read_intent_kind r in
      { effect_id; intent })
  in
  let risk_halted = read_option r read_string in
  let last_decision_ns = read_i64 r in
  let last_order_ack_ns = read_option r read_i64 in
  let n_controls = read_u32 r in
  let seen_control = List.init n_controls (fun _ -> read_string r) in
  let inventory = read_f64 r in
  let hedge_side = read_option r read_side in
  let hedge_qty = read_f64 r in
  let overlay_anchor = read_option r read_f64 in
  let funding_apr = read_f64 r in
  let basis = read_f64 r in
  let carry_open = read_bool r in
  let carry_side = read_option r read_side in
  let carry_entry_price = read_f64 r in
  let carry_entry_funding = read_f64 r in
  let carry_funding_cursor = read_i64 r in
  let native_armed = read_bool r in
  let native_counter = read_u32 r in
  let n_marks = read_u32 r in
  let feed_marks =
    List.init n_marks (fun _ ->
      let src = read_string r in
      let seq = read_i64 r in
      src, seq)
  in
  let last_funding_ts = read_i64 r in
  let last_position_ts = read_i64 r in
  let last_buy_limit = read_option r read_f64 in
  let buy_rung_owed = read_bool r in
  let accumulated_profit = read_f64 r in
  let reserved_base = read_f64 r in
  let profit_since_skim = read_f64 r in
  let carry_credit_seq = read_u32 r in
  let recycle_seq = read_u32 r in
  let read_pairs () =
    let n = read_u32 r in
    List.init n (fun _ ->
      let a = read_f64 r in
      let b = read_f64 r in
      a, b)
  in
  let buy_lots = read_pairs () in
  let n_applied = read_u32 r in
  let applied_fill_ids = List.init n_applied (fun _ -> read_string r) in
  let sell_levels = read_pairs () in
  let n_file = read_u32 r in
  let file_state =
    List.init n_file (fun _ ->
      let k = read_string r in
      let v = read_f64 r in
      k, v)
  in
  let overlay_add_index = read_u32 r in
  let overlay_entry = read_f64 r in
  let n_fstrings = read_u32 r in
  let file_strings =
    List.init n_fstrings (fun _ ->
      let k = read_string r in
      let v = read_string r in
      k, v)
  in
  let reserved_quote = read_f64 r in
  finish r;
  { schema_version
  ; task_id
  ; config_digest
  ; phase
  ; logical_time_ns
  ; rng_state
  ; market_seq
  ; account_seq
  ; order_event_seq
  ; next_effect_id
  ; book
  ; balances
  ; anchor_price
  ; position_base
  ; realized_quote
  ; open_orders
  ; outbox
  ; risk_halted
  ; last_decision_ns
  ; last_order_ack_ns
  ; seen_control
  ; strat =
      { inventory
      ; hedge_side
      ; hedge_qty
      ; overlay_anchor
      ; funding_apr
      ; basis
      ; carry_open
      ; carry_side
      ; carry_entry_price
      ; carry_entry_funding
      ; carry_funding_cursor
      ; native_armed
      ; native_counter
      ; feed_marks
      ; last_funding_ts
      ; last_position_ts
      ; last_buy_limit
      ; buy_rung_owed
      ; accumulated_profit
      ; reserved_base
      ; profit_since_skim
      ; carry_credit_seq
      ; recycle_seq
      ; buy_lots
      ; applied_fill_ids
      ; sell_levels
      ; file_state
      ; overlay_add_index
      ; overlay_entry
      ; file_strings
      ; reserved_quote
      }
  }
;;
