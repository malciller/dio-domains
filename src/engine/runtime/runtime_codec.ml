(** Bounds-checked binary encoding for runtime records and task state.

    This is deliberately not Marshal: state and shared-memory payloads are
    untrusted bytes at a process boundary. Every decoder checks the remaining
    length before reading and rejects unknown tags. The format is little-endian
    and self-contained; callers wrap it in a versioned envelope where needed. *)

exception Decode_error of string

type writer = { buf : Buffer.t }
type reader = { data : string; mutable pos : int }

let writer () = { buf = Buffer.create 128 }
let contents w = Buffer.contents w.buf

let write_u8 w n = Buffer.add_char w.buf (Char.chr (n land 0xff))

let write_u32 w n =
  for shift = 0 to 3 do
    write_u8
      w
      Int64.(to_int (logand (shift_right_logical (of_int n) (shift * 8)) 0xffL))
  done
;;

let write_i64 w n =
  for shift = 0 to 7 do
    write_u8 w Int64.(to_int (logand (shift_right_logical n (shift * 8)) 0xffL))
  done
;;

let write_f64 w f = write_i64 w (Int64.bits_of_float f)
let write_bool w b = write_u8 w (if b then 1 else 0)

let write_string w s =
  write_u32 w (String.length s);
  Buffer.add_string w.buf s
;;

let read_u8 r =
  if r.pos >= String.length r.data
  then raise (Decode_error "unexpected end of input")
  else (
    let c = Char.code r.data.[r.pos] in
    r.pos <- r.pos + 1;
    c)
;;

let read_u32 r =
  let rec go shift acc =
    if shift = 32
    then (
      if Int64.compare acc (Int64.of_int max_int) > 0
      then raise (Decode_error "u32 exceeds host int range");
      Int64.to_int acc)
    else
      go
        (shift + 8)
        (Int64.logor
           acc
           (Int64.shift_left (Int64.of_int (read_u8 r)) shift))
  in
  go 0 0L
;;

let read_i64 r =
  let rec go shift acc =
    if shift = 64
    then acc
    else
      go
        (shift + 8)
        (Int64.logor
           acc
           (Int64.shift_left (Int64.of_int (read_u8 r)) shift))
  in
  go 0 0L
;;

let read_f64 r = Int64.float_of_bits (read_i64 r)

let read_bool r =
  match read_u8 r with
  | 0 -> false
  | 1 -> true
  | n -> raise (Decode_error (Printf.sprintf "invalid bool tag %d" n))
;;

let read_string r =
  let len = read_u32 r in
  if len < 0 || r.pos + len > String.length r.data
  then raise (Decode_error "string length out of range")
  else (
    let s = String.sub r.data r.pos len in
    r.pos <- r.pos + len;
    s)
;;

let reader data = { data; pos = 0 }
let remaining r = String.length r.data - r.pos

let finish r =
  if r.pos <> String.length r.data
  then raise (Decode_error (Printf.sprintf "%d trailing bytes" (remaining r)))
;;

let wrap_error f x =
  try Ok (f x) with
  | Decode_error msg -> Error msg
;;
