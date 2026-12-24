(** Background domains for parsing high-rate feed frames off the Lwt scheduler thread.

    The main domain's Lwt event loop handles all venues' WebSocket traffic. Full-JSON
    parsing per frame (e.g. Kraken's v2 book channel) is allocation-heavy and adds latency
    jitter to every other fiber. This module moves such parsing onto dedicated OCaml 5
    domains fed by bounded queues.

    Sharding: one queue/domain per venue (the suffix after [':'] or the prefix before
    ['_']). A venue's high-rate feed cannot delay another venue's book parse: Alpaca's SIP
    quotes never sit ahead of a Kraken delta in the same queue. At most one domain per
    active venue, spawned lazily on the first submission.

    Contract:
    - Producers call [try_submit ~handler payload] from any thread/domain. It never
      blocks: [Queued], [Full] (caller applies feed-appropriate backpressure/drop and
      must not decode inline while the worker runs), or [Unregistered] (safe to decode
      inline: no handler/worker owns the handler). [submit] is the bool form for legacy
      callers and returns true only when queued.
    - Handlers run sequentially per shard, preserving per-venue frame order. They MUST NOT
      touch Lwt primitives (promises, streams, [Lwt_condition], [Lwt_mvar]): those are
      single-domain. Mutexes, Condition variables, Atomics and Logging are domain-safe.
    - One handler per name; register before first use via [register].

    The queue is a stdlib [Queue] guarded by one mutex per shard, not a lock-free
    structure: each producer's critical section is ~100ns against a ~10-50us parse, so a
    lock-free queue offers no measurable win. *)

(* OxCaml marks [Domain.spawn] as [do_not_spawn_domains]. This module spawns a bounded set
   of per-venue parse domains (one per active venue), not an unbounded fan-out, so the GC
   concern the alert describes does not apply. *)
[@@@alert "-unsafe_multidomain"]
[@@@alert "-do_not_spawn_domains"]

(** A frame handler. Handlers run on the shard's domain; the frame's receive time is
    available through {!current_recv_wall}. *)
type handler = string -> unit

module StringMap = Map.Make (String)

type shard =
  { name : string (* Handler namespace; the venue for every production handler. *)
  ; queue : (string * string * float) Queue.t
      (* Handler name, payload, receive time (Unix seconds). *)
  ; mutex : Mutex.t
  ; condition : Condition.t
  ; started : bool Atomic.t
  ; high_water : int Atomic.t
  }

let shards : (string, shard) Hashtbl.t = Hashtbl.create 8
let shards_mutex = Mutex.create ()

let shard_of_name name =
  match String.index_opt name ':' with
  | Some i -> String.sub name (i + 1) (String.length name - i - 1)
  | None ->
    (match String.index_opt name '_' with
     | Some i -> String.sub name 0 i
     | None -> name)
;;

let get_shard name =
  Mutex.lock shards_mutex;
  let shard =
    match Hashtbl.find_opt shards name with
    | Some shard -> shard
    | None ->
      let shard =
        { name
        ; queue = Queue.create ()
        ; mutex = Mutex.create ()
        ; condition = Condition.create ()
        ; started = Atomic.make false
        ; high_water = Atomic.make 0
        }
      in
      Hashtbl.add shards name shard;
      shard
  in
  Mutex.unlock shards_mutex;
  shard
;;

(** Per-handler frame count and cumulative handler time, updated with atomics so the
    recording path takes no shared lock. *)
type handler_stats =
  { frames : int Atomic.t
  ; total_ns : int Atomic.t
  }

let make_handler_stats () = { frames = Atomic.make 0; total_ns = Atomic.make 0 }

(** Registered handler, its shard, and its diagnostics counters. *)
let handlers : (shard * handler * handler_stats) StringMap.t Atomic.t =
  Atomic.make StringMap.empty
;;

(** Register [handler] under [name]. Call during module/startup init, before any frame can
    arrive. The handler is wrapped to record per-name frame count and cumulative time for
    diagnostics. *)
let register name handler =
  let stats = make_handler_stats () in
  let wrapped payload =
    let t0 = Monotonic_clock.now_ns () in
    handler payload;
    ignore (Atomic.fetch_and_add stats.frames 1);
    ignore (Atomic.fetch_and_add stats.total_ns (Monotonic_clock.now_ns () - t0))
  in
  let shard = get_shard (shard_of_name name) in
  let rec loop () =
    let current = Atomic.get handlers in
    if Atomic.compare_and_set
         handlers
         current
         (StringMap.add name (shard, wrapped, stats) current)
    then ()
    else loop ()
  in
  loop ()
;;

(** Per-handler [name, frames, cumulative_seconds] snapshot (diagnostics). *)
let handler_stats_snapshot () =
  StringMap.bindings (Atomic.get handlers)
  |> List.map (fun (name, (_, _, stats)) ->
    ( name
    , Atomic.get stats.frames
    , Int64.to_float (Int64.of_int (Atomic.get stats.total_ns)) /. 1_000_000_000.0 ))
;;

(* Per-shard work queue: (handler name, raw frame, receive time in Unix seconds). Bounded;
   producers observe [Full] and apply feed-level backpressure rather than blocking. *)
let queue_capacity = 65536

(* Observability counters for diagnostics/dashboards. [submit_fallbacks] counts
   unregistered submissions handled inline on the caller's thread; [submit_full] counts
   submissions rejected because the shard queue was full. [queue_high_water] is the peak
   depth across all shards. *)
let batches_drained = Atomic.make 0
let frames_submitted = Atomic.make 0
let frames_processed = Atomic.make 0
let submit_fallbacks = Atomic.make 0
let submit_full = Atomic.make 0
let max_batch = 64

let update_max cell v =
  let rec loop () =
    let cur = Atomic.get cell in
    if v <= cur then () else if Atomic.compare_and_set cell cur v then () else loop ()
  in
  loop ()
;;

(** Receive time (Unix seconds) of the frame the current shard is handling. Handlers run
    on the shard's own domain, so a venue can read it without threading a parameter
    through [decode_frame]. [None] outside a parse domain (inline fallback). *)
let recv_wall_key = Domain.DLS.new_key (fun () -> 0.0)

let current_recv_wall () =
  match Domain.DLS.get recv_wall_key with
  | 0.0 -> None
  | t -> Some t
;;

(** Worker body for one shard: block until signalled, drain up to [max_batch] frames,
    repeat. Runs until process exit. *)
let worker_loop shard =
  while true do
    Mutex.lock shard.mutex;
    while Queue.is_empty shard.queue do
      Condition.wait shard.condition shard.mutex
    done;
    (* Move the batch out in O(1) so producers never wait on parsing. *)
    let batch = Queue.create () in
    let rec take n =
      if n >= max_batch || Queue.is_empty shard.queue
      then ()
      else (
        Queue.push (Queue.pop shard.queue) batch;
        take (n + 1))
    in
    take 0;
    Mutex.unlock shard.mutex;
    (* Execute handlers outside any lock. *)
    Queue.iter
      (fun (name, payload, recv) ->
        match StringMap.find_opt name (Atomic.get handlers) with
        | Some (_, handler, _) ->
          let start_ns = Monotonic_clock.now_ns () in
          Network_latency.record_feed_queue_ns
            shard.name
            (int_of_float ((Unix.gettimeofday () -. recv) *. 1_000_000_000.));
          Domain.DLS.set recv_wall_key recv;
          (try handler payload with
           | exn ->
             Logging.error_f
               ~section:"parse_worker"
               "Handler '%s' failed: %s"
               name
               (Printexc.to_string exn));
          Network_latency.record_feed_parse_ns
            shard.name
            (Monotonic_clock.now_ns () - start_ns)
        | None ->
          Logging.warn_f
            ~section:"parse_worker"
            "No handler registered for '%s'; frame dropped"
            name)
      batch;
    ignore (Atomic.fetch_and_add frames_processed (Queue.length batch));
    ignore (Atomic.fetch_and_add batches_drained 1)
  done
;;

(** Spawn a shard's worker domain on first submit, lazily, so library load order does not
    determine GC-config exposure for domains spawned after [Config.apply_gc_config]. *)
let ensure_worker shard =
  if Atomic.compare_and_set shard.started false true
  then
    ignore
      (Domain.spawn (fun () ->
         Gc_config.apply ();
         (* Parsing is on the feed critical path. [DIO_PARSE_CPUS] pins each shard to a
            supplied P-core; unset leaves placement to the scheduler. *)
         Thread_affinity.pin_self_parse ();
         worker_loop shard))
;;

(** Result of a non-blocking frame submission. [Full] means a worker owns the handler
    and the queue is at capacity. *)
type submit_status =
  | Queued
  | Full
  | Unregistered

(** Non-blocking submit. Never waits: the caller chooses feed-specific backpressure or
    drop/resync policy on [Full]. Decoding inline while a worker is running races the
    single-writer feed state, so [Full] must never fall back to inline decoding. *)
let try_submit handler payload : submit_status =
  (* Receive time before any queueing, so one-way feed latency excludes our backlog. *)
  let recv = Unix.gettimeofday () in
  match StringMap.find_opt handler (Atomic.get handlers) with
  | None ->
    ignore (Atomic.fetch_and_add submit_fallbacks 1);
    Unregistered
  | Some (shard, _, _) ->
    ensure_worker shard;
    ignore (Atomic.fetch_and_add frames_submitted 1);
    Mutex.lock shard.mutex;
    if Queue.length shard.queue >= queue_capacity
    then (
      Mutex.unlock shard.mutex;
      ignore (Atomic.fetch_and_add submit_full 1);
      Full)
    else (
      Queue.push (handler, payload, recv) shard.queue;
      let depth = Queue.length shard.queue in
      Condition.signal shard.condition;
      Mutex.unlock shard.mutex;
      update_max shard.high_water depth;
      Queued)
;;

(** Bool form: [true] only when queued. [false] can mean [Full] or [Unregistered];
    callers that might decode inline must use {!try_submit} to distinguish them. *)
let submit handler payload =
  match try_submit handler payload with
  | Queued -> true
  | Full | Unregistered -> false
;;

(** Number of batch drains completed across shards (diagnostics). *)
let stats () = Atomic.get batches_drained

(** Frames submitted to the parse domains (diagnostics). *)
let frames_submitted () = Atomic.get frames_submitted

(** Frames the parse domains have run handlers for (diagnostics). *)
let frames_processed () = Atomic.get frames_processed

(** Unregistered submissions handled inline on the caller's thread (diagnostics). *)
let fallbacks () = Atomic.get submit_fallbacks

(** Submissions that observed a full shard queue (diagnostics). *)
let queue_full_count () = Atomic.get submit_full

(** Current queued frames across all shards (diagnostics). *)
let queue_length () =
  Mutex.lock shards_mutex;
  let all = Hashtbl.fold (fun _ shard acc -> shard :: acc) shards [] in
  Mutex.unlock shards_mutex;
  List.fold_left
    (fun total shard ->
      Mutex.lock shard.mutex;
      let n = Queue.length shard.queue in
      Mutex.unlock shard.mutex;
      total + n)
    0
    all
;;

(** Peak queue depth seen across all shards (diagnostics). *)
let high_water () =
  Mutex.lock shards_mutex;
  let all =
    Hashtbl.fold (fun _ shard acc -> Atomic.get shard.high_water :: acc) shards []
  in
  Mutex.unlock shards_mutex;
  List.fold_left max 0 all
;;

(* ---- Uniform venue routing ----

   Rather than each venue inventing a handler name ("kraken_ob", "kraken_exec"), a venue
   registers its [Exchange_intf.S.decode_frame] under [venue_handler_name venue] and its
   WS layer submits raw frames with [submit_frame]. Every venue then shares one offload
   path and one set of diagnostics, and a frame that arrives before the decoder is
   registered falls back inline instead of being dropped. *)

(** Parse-worker handler name under which [venue]'s frame decoder is registered. Kept in
    one place so producers and consumers cannot drift. *)
let venue_handler_name venue = "decode:" ^ venue

(** Register [decoder] as [venue]'s uniform frame decoder. Registration order between
    venues is irrelevant; a later registration for the same venue replaces the earlier
    one. *)
let register_venue_decoder ~venue decoder = register (venue_handler_name venue) decoder

let try_submit_frame venue payload : submit_status =
  let name = venue_handler_name venue in
  if StringMap.mem name (Atomic.get handlers) then try_submit name payload else Unregistered
;;

let submit_frame venue payload =
  match try_submit_frame venue payload with
  | Queued -> true
  | Full | Unregistered -> false
;;

(** Whether [venue]'s decoder is registered, i.e. whether [submit_frame] can ever queue a
    frame. A caller uses this to tell "queue full" (retry) from "no decoder" (safe to
    decode inline: no parse domain is running for the venue). *)
let frame_decoder_registered venue =
  StringMap.mem (venue_handler_name venue) (Atomic.get handlers)
;;

(** Whether [venue]'s parse shard has a live worker domain. Until the first frame is
    submitted no worker exists, so the caller is the only writer of that venue's state. *)
let worker_running venue =
  let name = shard_of_name (venue_handler_name venue) in
  Mutex.lock shards_mutex;
  let running =
    match Hashtbl.find_opt shards name with
    | Some shard -> Atomic.get shard.started
    | None -> false
  in
  Mutex.unlock shards_mutex;
  running
;;
