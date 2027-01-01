(** Normalized market/account payloads carried in runtime task events. *)

open Dio_runtime
open Runtime_codec
open Runtime_protocol

type book =
  { bid : float
  ; ask : float
  ; bid_qty : float
  ; ask_qty : float
  ; ts_ns : int64
  }

type balances =
  { base : float
  ; quote : float
  ; ts_ns : int64
  }

type funding =
  { apr : float
  ; basis : float
  ; funding_ts_ns : int64
  }

type position =
  { inventory : float
  ; entry_price : float
  ; funding_apr : float
  ; position_ts_ns : int64
  }

type oracle =
  { active : bool
  ; oracle_ts_ns : int64
  }

type seed =
  { accumulated_profit : float
  ; reserved_base : float
  ; profit_since_skim : float
  ; carry_credit_seq : int
  ; recycle_seq : int
  ; buy_lots : (float * float) list
  ; applied_fill_ids : string list
  ; sell_levels : (float * float) list
  ; file_state : (string * float) list
  ; overlay_add_index : int
  ; overlay_entry : float
  ; open_orders : (string * string * float * float) list
  }

type payload =
  | Book of book
  | Balance of balances
  | Funding of funding
  | Position of position
  | Oracle of oracle
  | Seed of seed

let encode_payload = function
  | Book b ->
    let w = writer () in
    write_u8 w 0;
    write_f64 w b.bid;
    write_f64 w b.ask;
    write_f64 w b.bid_qty;
    write_f64 w b.ask_qty;
    write_i64 w b.ts_ns;
    contents w
  | Balance b ->
    let w = writer () in
    write_u8 w 1;
    write_f64 w b.base;
    write_f64 w b.quote;
    write_i64 w b.ts_ns;
    contents w
  | Funding f ->
    let w = writer () in
    write_u8 w 2;
    write_f64 w f.apr;
    write_f64 w f.basis;
    write_i64 w f.funding_ts_ns;
    contents w
  | Position p ->
    let w = writer () in
    write_u8 w 3;
    write_f64 w p.inventory;
    write_f64 w p.entry_price;
    write_f64 w p.funding_apr;
    write_i64 w p.position_ts_ns;
    contents w
  | Oracle o ->
    let w = writer () in
    write_u8 w 4;
    write_bool w o.active;
    write_i64 w o.oracle_ts_ns;
    contents w
  | Seed sd ->
    let w = writer () in
    write_u8 w 5;
    write_f64 w sd.accumulated_profit;
    write_f64 w sd.reserved_base;
    write_f64 w sd.profit_since_skim;
    write_u32 w (max 0 sd.carry_credit_seq);
    write_u32 w (max 0 sd.recycle_seq);
    let write_pairs pairs =
      write_u32 w (List.length pairs);
      List.iter
        (fun (a, b) ->
          write_f64 w a;
          write_f64 w b)
        pairs
    in
    write_pairs sd.buy_lots;
    write_u32 w (List.length sd.applied_fill_ids);
    List.iter (write_string w) sd.applied_fill_ids;
    write_pairs sd.sell_levels;
    write_u32 w (List.length sd.file_state);
    List.iter
      (fun (k, v) ->
        write_string w k;
        write_f64 w v)
      sd.file_state;
    write_u32 w (max 0 sd.overlay_add_index);
    write_f64 w sd.overlay_entry;
    write_u32 w (List.length sd.open_orders);
    List.iter
      (fun (order_id, side, price, qty) ->
        write_string w order_id;
        write_string w side;
        write_f64 w price;
        write_f64 w qty)
      sd.open_orders;
    contents w
;;

let decode_payload raw =
  let r = reader raw in
  match read_u8 r with
  | 0 ->
    let bid = read_f64 r in
    let ask = read_f64 r in
    let bid_qty = read_f64 r in
    let ask_qty = read_f64 r in
    let ts_ns = read_i64 r in
    finish r;
    Ok (Book { bid; ask; bid_qty; ask_qty; ts_ns })
  | 1 ->
    let base = read_f64 r in
    let quote = read_f64 r in
    let ts_ns = read_i64 r in
    finish r;
    Ok (Balance { base; quote; ts_ns })
  | 2 ->
    let apr = read_f64 r in
    let basis = read_f64 r in
    let funding_ts_ns = read_i64 r in
    finish r;
    Ok (Funding { apr; basis; funding_ts_ns })
  | 3 ->
    let inventory = read_f64 r in
    let entry_price = read_f64 r in
    let funding_apr = read_f64 r in
    let position_ts_ns = read_i64 r in
    finish r;
    Ok (Position { inventory; entry_price; funding_apr; position_ts_ns })
  | 4 ->
    let active = read_bool r in
    let oracle_ts_ns = read_i64 r in
    finish r;
    Ok (Oracle { active; oracle_ts_ns })
  | 5 ->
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
    let n_orders = read_u32 r in
    let open_orders =
      List.init n_orders (fun _ ->
        let order_id = read_string r in
        let side = read_string r in
        let price = read_f64 r in
        let qty = read_f64 r in
        order_id, side, price, qty)
    in
    finish r;
    Ok
      (Seed
         { accumulated_profit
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
         ; open_orders
         })
  | tag -> Error (Printf.sprintf "invalid asset payload tag %d" tag)
;;

let book_event ~source ~seq (b : book) =
  Market { source; seq; payload = encode_payload (Book b) }
;;

let balance_event ~source ~seq (b : balances) =
  Market { source; seq; payload = encode_payload (Balance b) }
;;

let funding_event ~source ~seq (f : funding) =
  Market { source; seq; payload = encode_payload (Funding f) }
;;

let position_event ~source ~seq (p : position) =
  Market { source; seq; payload = encode_payload (Position p) }
;;

let oracle_event ~source ~seq (o : oracle) =
  Market { source; seq; payload = encode_payload (Oracle o) }
;;

let seed_event ~source ~seq (sd : seed) =
  Market { source; seq; payload = encode_payload (Seed sd) }
;;
