(** Cross-domain ring of signed venue funding payments; readers dedupe by event ID. *)

module RingBuffer = Ring_buffer.RingBuffer

type funding_event =
  { venue : string
  ; coin : string
  ; amount : float
  ; timestamp : float
  ; id : string
  }

let buffer : funding_event RingBuffer.t = RingBuffer.create 16384
let write_lock = Atomic.make false

let rec acquire_write () =
  if Atomic.compare_and_set write_lock false true
  then ()
  else (
    Domain.cpu_relax ();
    acquire_write ())
;;

let release_write () = Atomic.set write_lock false

let publish (event : funding_event) =
  if Float.is_finite event.amount && event.amount <> 0.0 && not (String.equal event.id "")
  then (
    acquire_write ();
    Fun.protect ~finally:release_write (fun () -> RingBuffer.write buffer event))
;;

let get_position () = RingBuffer.get_position buffer

let iter_since last_pos f =
  RingBuffer.iter_since buffer last_pos f
;;
