(** Venue-feed ring adapter for the asset task.

    Each venue feed owns one single-writer/multi-reader ring and publishes
    already-normalized [Asset_events] payloads. A reader keeps only its cursor;
    the task state keeps the consumed sequence watermark. A lapped reader emits
    an explicit [Control "resync"] and requires the producer to follow with a
    coherent snapshot before trading resumes. *)

open Dio_runtime

type reader =
  { source : string
  ; ring : Runtime_ring.Swmr.t
  ; mutable cursor : int64
  ; mutable resyncs : int
  }

let attach ~source ~ring ~cursor = { source; ring; cursor; resyncs = 0 }

let cursor r = r.cursor
let resync_count r = r.resyncs

(** Deterministic ingest of a whole SWMR read result, capped by [max_entries].
    The cursor is advanced only over entries actually published. *)
let pump_publish ?(max_entries = 256) ?on_event ~scheduler r =
  let res = Runtime_ring.Swmr.read_since r.ring ~cursor:r.cursor in
  if res.lapped
  then (
    r.resyncs <- r.resyncs + 1;
    ignore (Runtime_scheduler.publish scheduler ~source:"control" (Control "resync")));
  let entries = List.filteri (fun i _ -> i < max_entries) res.entries in
  List.iter
    (fun (seq, payload) ->
      let event =
        Runtime_protocol.Market
          { source = r.source; seq = Int64.add seq 1L; payload }
      in
      (match on_event with
       | Some f -> f event
       | None -> ());
      ignore (Runtime_scheduler.publish scheduler ~source:r.source event);
      r.cursor <- Int64.add seq 1L)
    entries;
  let pumped = List.length entries in
  let remaining =
    Int64.compare r.cursor res.next < 0
  in
  pumped, res.lapped, remaining
;;

let reset_cursor r ~cursor = r.cursor <- cursor
