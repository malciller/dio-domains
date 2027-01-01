[@@@warning "-32"]

exception Decode_error of string

type writer
type reader

val writer : unit -> writer
val contents : writer -> string
val write_u8 : writer -> int -> unit
val write_u32 : writer -> int -> unit
val write_i64 : writer -> int64 -> unit
val write_f64 : writer -> float -> unit
val write_bool : writer -> bool -> unit
val write_string : writer -> string -> unit
val reader : string -> reader
val read_u8 : reader -> int
val read_u32 : reader -> int
val read_i64 : reader -> int64
val read_f64 : reader -> float
val read_bool : reader -> bool
val read_string : reader -> string
val remaining : reader -> int
val finish : reader -> unit
val wrap_error : ('a -> 'b) -> 'a -> ('b, string) result
