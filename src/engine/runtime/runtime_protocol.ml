(** Wire records for the v2 event runtime.

    Every encoder emits a one-byte format version. Decoders reject unknown
    versions, tags, and trailing bytes. These records cross process boundaries
    and are stored in durable journals; none contains an OCaml pointer. *)

open Runtime_codec

let format_version = 1

exception Invalid of string

let invalidf fmt = Printf.ksprintf (fun s -> raise (Invalid s)) fmt

type side =
  | Buy
  | Sell

type intent_kind =
  | Place of
      { symbol : string
      ; side : side
      ; price : float
      ; qty : float
      }
  | Amend of
      { symbol : string
      ; order_id : string
      ; price : float
      ; qty : float
      }
  | Cancel of
      { symbol : string
      ; order_id : string
      }

type intent =
  { task_id : string
  ; effect_id : int64
  ; owner_epoch : int64
  ; kind : intent_kind
  }

type order_event_kind =
  | Accepted of
      { order_id : string
      ; client_order_id : string
      }
  | Rejected of { reason : string }
  | Filled of
      { order_id : string
      ; qty : float
      ; price : float
      }
  | Cancelled of
      { order_id : string
      ; reason : string
      }
  | Amended of
      { order_id : string
      ; price : float
      ; qty : float
      }
  | Reconciled of
      { order_id : string
      ; detail : string
      }

type order_event =
  { task_id : string
  ; seq : int64
  ; effect_id : int64
  ; kind : order_event_kind
  }

type task_event =
  | Market of
      { source : string
      ; seq : int64
      ; payload : string
      }
  | Order of order_event
  | Timer of { deadline_ns : int64 }
  | Control of string

type effect =
  { effect_id : int64
  ; intent : intent_kind
  }

type state_envelope =
  { code_hash : string
  ; schema_version : int
  ; payload : string
  }

let side_to_int = function
  | Buy -> 0
  | Sell -> 1
;;

let side_of_int = function
  | 0 -> Buy
  | 1 -> Sell
  | n -> invalidf "invalid side tag %d" n
;;

let write_side w s = write_u8 w (side_to_int s)

let write_intent_kind w = function
  | Place { symbol; side; price; qty } ->
    write_u8 w 0;
    write_string w symbol;
    write_side w side;
    write_f64 w price;
    write_f64 w qty
  | Amend { symbol; order_id; price; qty } ->
    write_u8 w 1;
    write_string w symbol;
    write_string w order_id;
    write_f64 w price;
    write_f64 w qty
  | Cancel { symbol; order_id } ->
    write_u8 w 2;
    write_string w symbol;
    write_string w order_id
;;

let read_intent_kind r =
  match read_u8 r with
  | 0 ->
    let symbol = read_string r in
    let side = side_of_int (read_u8 r) in
    let price = read_f64 r in
    let qty = read_f64 r in
    Place { symbol; side; price; qty }
  | 1 ->
    let symbol = read_string r in
    let order_id = read_string r in
    let price = read_f64 r in
    let qty = read_f64 r in
    Amend { symbol; order_id; price; qty }
  | 2 ->
    let symbol = read_string r in
    let order_id = read_string r in
    Cancel { symbol; order_id }
  | tag -> invalidf "invalid intent kind tag %d" tag
;;

let encode_intent (i : intent) =
  let w = writer () in
  write_u8 w format_version;
  write_string w i.task_id;
  write_i64 w i.effect_id;
  write_i64 w i.owner_epoch;
  write_intent_kind w i.kind;
  contents w
;;

let decode_intent s =
  let r = reader s in
  let v = read_u8 r in
  if v <> format_version then invalidf "unsupported intent version %d" v;
  let task_id = read_string r in
  let effect_id = read_i64 r in
  let owner_epoch = read_i64 r in
  let kind = read_intent_kind r in
  finish r;
  { task_id; effect_id; owner_epoch; kind }
;;

let write_order_event_kind w = function
  | Accepted { order_id; client_order_id } ->
    write_u8 w 0;
    write_string w order_id;
    write_string w client_order_id
  | Rejected { reason } ->
    write_u8 w 1;
    write_string w reason
  | Filled { order_id; qty; price } ->
    write_u8 w 2;
    write_string w order_id;
    write_f64 w qty;
    write_f64 w price
  | Cancelled { order_id; reason } ->
    write_u8 w 3;
    write_string w order_id;
    write_string w reason
  | Amended { order_id; price; qty } ->
    write_u8 w 4;
    write_string w order_id;
    write_f64 w price;
    write_f64 w qty
  | Reconciled { order_id; detail } ->
    write_u8 w 5;
    write_string w order_id;
    write_string w detail
;;

let read_order_event_kind r =
  match read_u8 r with
  | 0 ->
    let order_id = read_string r in
    let client_order_id = read_string r in
    Accepted { order_id; client_order_id }
  | 1 -> Rejected { reason = read_string r }
  | 2 ->
    let order_id = read_string r in
    let qty = read_f64 r in
    let price = read_f64 r in
    Filled { order_id; qty; price }
  | 3 ->
    let order_id = read_string r in
    let reason = read_string r in
    Cancelled { order_id; reason }
  | 4 ->
    let order_id = read_string r in
    let price = read_f64 r in
    let qty = read_f64 r in
    Amended { order_id; price; qty }
  | 5 ->
    let order_id = read_string r in
    let detail = read_string r in
    Reconciled { order_id; detail }
  | tag -> invalidf "invalid order event tag %d" tag
;;

let encode_order_event_kind kind =
  let w = writer () in
  write_u8 w format_version;
  write_order_event_kind w kind;
  contents w
;;

let decode_order_event_kind s =
  let r = reader s in
  let v = read_u8 r in
  if v <> format_version then invalidf "unsupported order event kind version %d" v;
  let kind = read_order_event_kind r in
  finish r;
  kind
;;

let encode_order_event (e : order_event) =
  let w = writer () in
  write_u8 w format_version;
  write_string w e.task_id;
  write_i64 w e.seq;
  write_i64 w e.effect_id;
  write_order_event_kind w e.kind;
  contents w
;;

let decode_order_event s =
  let r = reader s in
  let v = read_u8 r in
  if v <> format_version then invalidf "unsupported order event version %d" v;
  let task_id = read_string r in
  let seq = read_i64 r in
  let effect_id = read_i64 r in
  let kind = read_order_event_kind r in
  finish r;
  { task_id; seq; effect_id; kind }
;;

let encode_task_event = function
  | Market { source; seq; payload } ->
    let w = writer () in
    write_u8 w format_version;
    write_u8 w 0;
    write_string w source;
    write_i64 w seq;
    write_string w payload;
    contents w
  | Order e ->
    let w = writer () in
    write_u8 w format_version;
    write_u8 w 1;
    write_string w (encode_order_event e);
    contents w
  | Timer { deadline_ns } ->
    let w = writer () in
    write_u8 w format_version;
    write_u8 w 2;
    write_i64 w deadline_ns;
    contents w
  | Control s ->
    let w = writer () in
    write_u8 w format_version;
    write_u8 w 3;
    write_string w s;
    contents w
;;

let decode_task_event s =
  let r = reader s in
  let v = read_u8 r in
  if v <> format_version then invalidf "unsupported task event version %d" v;
  match read_u8 r with
  | 0 ->
    let source = read_string r in
    let seq = read_i64 r in
    let payload = read_string r in
    finish r;
    Market { source; seq; payload }
  | 1 ->
    let raw = read_string r in
    finish r;
    Order (decode_order_event raw)
  | 2 ->
    let deadline_ns = read_i64 r in
    finish r;
    Timer { deadline_ns }
  | 3 ->
    let control = read_string r in
    finish r;
    Control control
  | tag -> invalidf "invalid task event tag %d" tag
;;

let encode_effect (e : effect) =
  let w = writer () in
  write_u8 w format_version;
  write_i64 w e.effect_id;
  write_intent_kind w e.intent;
  contents w
;;

let decode_effect s =
  let r = reader s in
  let v = read_u8 r in
  if v <> format_version then invalidf "unsupported effect version %d" v;
  let effect_id = read_i64 r in
  let intent = read_intent_kind r in
  finish r;
  { effect_id; intent }
;;

let encode_state_envelope (e : state_envelope) =
  let w = writer () in
  write_u8 w format_version;
  write_string w e.code_hash;
  write_u32 w e.schema_version;
  write_string w e.payload;
  contents w
;;

let decode_state_envelope s =
  let r = reader s in
  let v = read_u8 r in
  if v <> format_version then invalidf "unsupported state envelope version %d" v;
  let code_hash = read_string r in
  let schema_version = read_u32 r in
  let payload = read_string r in
  finish r;
  { code_hash; schema_version; payload }
;;

let decode_or_error f s =
  try Ok (f s) with
  | Invalid msg -> Error msg
  | Decode_error msg -> Error msg
;;
