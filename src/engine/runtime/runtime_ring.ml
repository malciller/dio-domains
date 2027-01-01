(** Single-producer/single-consumer fixed-slot rings in shared memory.

    SPSC is deliberate: a writer crash between reserving a slot and publishing it
    must not wedge the queue for every later producer. Each endpoint is owned by
    exactly one process. Multi-producer flows are partitioned by producer (for
    example one outbox per task) and fanned in by the consumer.

    Slot layout: [len : u64][payload : slot_size]. Queue header: [tail : u64] at
    byte 0 (producer-owned), [head : u64] at byte 8 (consumer-owned), reserved to
    the cache-line boundary at byte 64. Tail is published with a release store
    after the payload copy; the consumer acquires tail before reading. Head is
    released after the read completes so the producer cannot overwrite a slot
    while it is being copied. *)

module Shm = Runtime_shm

let align8 n = (n + 7) land lnot 7

module Spsc = struct

type layout =
  { base : int
  ; capacity : int
  ; slot_size : int
  ; stride : int
  ; bytes : int
  }

type t =
  { shm : Shm.t
  ; lay : layout
  }

type push_result =
  | Published of int64
  | Full
  | Too_large of int

type pop_result =
  | Message of
      { pos : int64
      ; payload : string
      }
  | Empty

let align8 n = (n + 7) land lnot 7

let layout ~base ~capacity ~slot_size =
  if base < 0 || base land 7 <> 0
  then invalid_arg "Runtime_ring.Spsc.layout: base must be non-negative and 8-aligned";
  if capacity <= 0 then invalid_arg "Runtime_ring.Spsc.layout: capacity must be positive";
  if slot_size <= 0
  then invalid_arg "Runtime_ring.Spsc.layout: slot_size must be positive";
  let stride = align8 (8 + slot_size) in
  { base; capacity; slot_size; stride; bytes = 64 + (capacity * stride) }
;;

let header_tail lay = lay.base
let header_head lay = lay.base + 8
let slot_offset lay pos = lay.base + 64 + (Int64.to_int (Int64.rem pos (Int64.of_int lay.capacity)) * lay.stride)

let create shm lay =
  if lay.base + lay.bytes > Shm.size shm
  then invalid_arg "Runtime_ring.Spsc.create: ring does not fit in segment";
  let t = { shm; lay } in
  Shm.store shm (header_tail lay) 0L;
  Shm.store shm (header_head lay) 0L;
  t
;;

(** Attach to an already-initialized ring in shared memory without resetting its
    indices. A forked child must use this, not [create]. *)
let attach shm lay =
  if lay.base + lay.bytes > Shm.size shm
  then invalid_arg "Runtime_ring.Spsc.attach: ring does not fit in segment";
  { shm; lay }
;;

let tail t = Shm.load_acquire t.shm (header_tail t.lay)
let head t = Shm.load_acquire t.shm (header_head t.lay)
let depth t = Int64.to_int (Int64.sub (tail t) (head t))
let capacity t = t.lay.capacity
let is_empty t = depth t = 0
let is_full t = depth t >= t.lay.capacity

let push t payload =
  let lay = t.lay in
  let len = String.length payload in
  if len > lay.slot_size
  then Too_large lay.slot_size
  else (
    let pos = Shm.load t.shm (header_tail lay) in
    let h = Shm.load_acquire t.shm (header_head lay) in
    if Int64.compare (Int64.sub pos h) (Int64.of_int lay.capacity) >= 0
    then Full
    else (
      let off = slot_offset lay pos in
      Shm.store t.shm off (Int64.of_int len);
      if len > 0 then Shm.copy_to t.shm (off + 8) payload;
      (* Release publishes the length and payload to the consumer. *)
      Shm.store_release t.shm (header_tail lay) (Int64.add pos 1L);
      Published pos))
;;

let pop t =
  let lay = t.lay in
  let h = Shm.load t.shm (header_head lay) in
  let tl = Shm.load_acquire t.shm (header_tail lay) in
  if Int64.compare tl h <= 0
  then Empty
  else (
    let off = slot_offset lay h in
    let len = Int64.to_int (Shm.load t.shm off) in
    if len < 0 || len > lay.slot_size
    then failwith (Printf.sprintf "Runtime_ring.Spsc: corrupt slot length %d" len);
    let payload = if len = 0 then "" else Shm.copy_from t.shm (off + 8) len in
    (* Release prevents the producer from reusing this slot until the copy is done. *)
    Shm.store_release t.shm (header_head lay) (Int64.add h 1L);
    Message { pos = h; payload })
;;

let peek t =
  let lay = t.lay in
  let h = Shm.load_acquire t.shm (header_head lay) in
  let tl = Shm.load_acquire t.shm (header_tail lay) in
  if Int64.compare tl h <= 0
  then None
  else (
    let off = slot_offset lay h in
    let len = Int64.to_int (Shm.load t.shm off) in
    Some (Shm.copy_from t.shm (off + 8) len))
;;

let pop_all t =
  let rec go acc =
    match pop t with
    | Empty -> List.rev acc
    | Message { payload; _ } -> go (payload :: acc)
  in
  go []
;;

let clear t =
  let lay = t.lay in
  let tl = Shm.load_acquire t.shm (header_tail lay) in
  Shm.store_release t.shm (header_head lay) tl
;;
end

(** Single-writer/multi-reader market-data ring with overwrite and explicit lap
    detection. Readers own cursors; a cursor behind the oldest retained slot is
    reported as [lapped] rather than silently skipping data. *)
module Swmr = struct
  type layout =
    { base : int
    ; capacity : int
    ; slot_size : int
    ; stride : int
    ; bytes : int
    }

  type t =
    { shm : Shm.t
    ; lay : layout
    }

  type read_result =
    { entries : (int64 * string) list
    ; next : int64
    ; lapped : bool
    }

  let layout ~base ~capacity ~slot_size =
    if base < 0 || base land 7 <> 0
    then invalid_arg "Runtime_ring.Swmr.layout: base must be 8-aligned";
    if capacity <= 0
    then invalid_arg "Runtime_ring.Swmr.layout: capacity must be positive";
    if slot_size <= 0
    then invalid_arg "Runtime_ring.Swmr.layout: slot_size must be positive";
    let stride = align8 (16 + slot_size) in
    { base; capacity; slot_size; stride; bytes = 64 + (capacity * stride) }
  ;;

  let slot_offset lay pos =
    lay.base + 64
    + (Int64.to_int (Int64.rem pos (Int64.of_int lay.capacity)) * lay.stride)
  ;;

  let create shm lay =
    if lay.base + lay.bytes > Shm.size shm
    then invalid_arg "Runtime_ring.Swmr.create: ring does not fit in segment";
    Shm.store shm lay.base 0L;
    for i = 0 to lay.capacity - 1 do
      let off = lay.base + 64 + (i * lay.stride) in
      Shm.store shm off (-1L)
    done;
    { shm; lay }
  ;;

  let write_position t = Shm.load_acquire t.shm t.lay.base

  let write t payload =
    let lay = t.lay in
    let len = String.length payload in
    if len > lay.slot_size
    then Error (Printf.sprintf "payload %d exceeds slot %d" len lay.slot_size)
    else (
      let pos = Shm.load t.shm lay.base in
      let off = slot_offset lay pos in
      (* Reserve the slot, write payload, then publish seq=pos before advancing
         the write position. A reader that sees seq=pos has the complete slot. *)
      Shm.store_release t.shm off (-1L);
      Shm.store t.shm (off + 8) (Int64.of_int len);
      if len > 0 then Shm.copy_to t.shm (off + 16) payload;
      Shm.store_release t.shm off pos;
      Shm.store_release t.shm lay.base (Int64.add pos 1L);
      Ok pos)
  ;;

  let read_since t ~cursor =
    let lay = t.lay in
    let current = Shm.load_acquire t.shm lay.base in
    let oldest = Int64.max 0L (Int64.sub current (Int64.of_int lay.capacity)) in
    let lapped = Int64.compare cursor oldest < 0 in
    let start = Int64.max cursor oldest in
    let rec loop pos acc =
      if Int64.compare pos current >= 0
      then List.rev acc
      else (
        let off = slot_offset lay pos in
        let seq1 = Shm.load_acquire t.shm off in
        if Int64.compare seq1 pos <> 0
        then loop (Int64.add pos 1L) acc
        else (
          let len = Int64.to_int (Shm.load t.shm (off + 8)) in
          if len < 0 || len > lay.slot_size
          then loop (Int64.add pos 1L) acc
          else (
            let payload = if len = 0 then "" else Shm.copy_from t.shm (off + 16) len in
            let seq2 = Shm.load_acquire t.shm off in
            let acc =
              if Int64.compare seq2 pos = 0
              then (pos, payload) :: acc
              else acc
            in
            loop (Int64.add pos 1L) acc)))
    in
    { entries = loop start []; next = current; lapped }
  ;;
end
