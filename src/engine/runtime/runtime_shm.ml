(** Process-shared memory mapping and atomic operations for the v2 runtime.

    A segment is a Bigarray over a writable MAP_SHARED file mapping. The mapping
    is created before any worker is forked and inherited by every process; the
    backing path is unlinked immediately so a crashed process cannot leak a
    named file. No OCaml heap pointer is ever written into the region.

    Atomics use the C11 builtins in [runtime_atomic_stubs.c]. Payload bytes are
    copied with [copy_to]/[copy_from] around explicit release/acquire sequence
    updates; the OCaml compiler cannot observe the slot as a special location,
    so the surrounding calls are the memory-ordering boundary. *)

type t = (char, Bigarray.int8_unsigned_elt, Bigarray.c_layout) Bigarray.Array1.t

external load : t -> int -> int64 = "dio_rt_atomic_load"
external load_acquire : t -> int -> int64 = "dio_rt_atomic_load_acquire"
external store : t -> int -> int64 -> unit = "dio_rt_atomic_store"
external store_release : t -> int -> int64 -> unit = "dio_rt_atomic_store_release"

external cas : t -> int -> int64 -> int64 -> bool = "dio_rt_atomic_cas"
external fetch_add : t -> int -> int64 -> int64 = "dio_rt_atomic_fetch_add"
external fetch_sub : t -> int -> int64 -> int64 = "dio_rt_atomic_fetch_sub"
external exchange : t -> int -> int64 -> int64 = "dio_rt_atomic_exchange"
external fence : unit -> unit = "dio_rt_atomic_fence"
external copy_to : t -> int -> string -> unit = "dio_rt_copy_to"
external copy_from : t -> int -> int -> string = "dio_rt_copy_from"

let create size =
  if size <= 0 then invalid_arg "Runtime_shm.create: size must be positive";
  let path = Filename.temp_file "dio-runtime-" ".shm" in
  let fd = Unix.openfile path [ Unix.O_RDWR ] 0o600 in
  Fun.protect
    ~finally:(fun () ->
      (try Unix.close fd with
       | _ -> ());
      (try Unix.unlink path with
       | _ -> ()))
    (fun () ->
      Unix.ftruncate fd size;
      let gen = Unix.map_file fd Bigarray.char Bigarray.c_layout true [| size |] in
      Bigarray.array1_of_genarray gen)
;;

let size t = Bigarray.Array1.dim t
let bytes t off len = copy_from t off len
let write_bytes t off data = copy_to t off data
