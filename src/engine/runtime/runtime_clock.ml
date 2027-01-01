(** Monotonic clock used by the v2 runtime. Wall-clock reads are not allowed
    for deadlines or latency measurement. *)

external monotonic_ns : unit -> int64 = "dio_rt_monotonic_ns"

let now_ns () = monotonic_ns ()

let deadline_timeout_s ~now_ns = function
  | None -> -1.0 (* block until an event/doorbell arrives *)
  | Some deadline ->
    let remaining_ns = Int64.sub deadline now_ns in
    if Int64.compare remaining_ns 0L <= 0 then 0.0 else Int64.to_float remaining_ns /. 1e9
;;
