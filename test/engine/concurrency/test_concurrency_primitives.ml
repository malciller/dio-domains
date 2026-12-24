(* Regression coverage for concurrency primitives:
   - Ring_buffer: absolute monotonic positions, deterministic lap clamping, cursor
     validity across clear.
   - Exchange_wakeup: generation counters make wait_since return immediately when a signal
     races the work cycle (lost-wakeup fix).
   - Parse_worker: submit/register round-trip. *)

(* Tests spawn short-lived domains for concurrent producers/consumers, then join them.
   Bounded and test-only; OxCaml [do_not_spawn_domains] and [unsafe_multidomain] alerts
   acknowledged. *)
[@@@alert "-unsafe_multidomain"]
[@@@alert "-do_not_spawn_domains"]

let test_ring_buffer_basic () =
  let b = Concurrency.Ring_buffer.RingBuffer.create 4 in
  Alcotest.(check int)
    "fresh position"
    0
    (Concurrency.Ring_buffer.RingBuffer.get_position b);
  Alcotest.(check (option int))
    "empty latest"
    None
    (Concurrency.Ring_buffer.RingBuffer.read_latest b);
  Concurrency.Ring_buffer.RingBuffer.write b 10;
  Concurrency.Ring_buffer.RingBuffer.write b 20;
  Concurrency.Ring_buffer.RingBuffer.write b 30;
  Alcotest.(check int)
    "absolute position counts writes"
    3
    (Concurrency.Ring_buffer.RingBuffer.get_position b);
  Alcotest.(check (option int))
    "latest"
    (Some 30)
    (Concurrency.Ring_buffer.RingBuffer.read_latest b);
  let seen = Concurrency.Ring_buffer.RingBuffer.read_since b 0 in
  Alcotest.(check (list int)) "read_since 0 replays all" [ 10; 20; 30 ] seen;
  (* Cursor returned by get_position observes nothing new until next write. *)
  let pos = Concurrency.Ring_buffer.RingBuffer.get_position b in
  let none = Concurrency.Ring_buffer.RingBuffer.read_since b pos in
  Alcotest.(check (list int)) "caught-up reader sees nothing" [] none
;;

let test_ring_buffer_lap_clamps_deterministically () =
  let b = Concurrency.Ring_buffer.RingBuffer.create 2 in
  Concurrency.Ring_buffer.RingBuffer.write b 1;
  Concurrency.Ring_buffer.RingBuffer.write b 2;
  Concurrency.Ring_buffer.RingBuffer.write b 3;
  (* Reader stalled at 0 was lapped; entry 1 overwritten. Lap clamping resumes at the
     oldest survivor instead of aliasing positions (old modulo bug). *)
  let seen = Concurrency.Ring_buffer.RingBuffer.read_since b 0 in
  Alcotest.(check (list int)) "lapped reader gets survivors" [ 2; 3 ] seen;
  let pos = Concurrency.Ring_buffer.RingBuffer.iter_since b 0 (fun _ -> ()) in
  Alcotest.(check int) "iter_since returns writer position" 3 pos;
  Alcotest.(check (option int))
    "latest survives wraparound"
    (Some 3)
    (Concurrency.Ring_buffer.RingBuffer.read_latest b)
;;

let test_ring_buffer_clear_keeps_cursors_valid () =
  let b = Concurrency.Ring_buffer.RingBuffer.create 4 in
  Concurrency.Ring_buffer.RingBuffer.write b 5;
  let pos_before_clear = Concurrency.Ring_buffer.RingBuffer.get_position b in
  Concurrency.Ring_buffer.RingBuffer.clear b;
  (* Pre-clear cursor must observe no new data, not a reset stream. *)
  let after_clear = Concurrency.Ring_buffer.RingBuffer.read_since b pos_before_clear in
  Alcotest.(check (list int)) "cleared entries invisible" [] after_clear;
  Concurrency.Ring_buffer.RingBuffer.write b 6;
  let seen = Concurrency.Ring_buffer.RingBuffer.read_since b pos_before_clear in
  Alcotest.(check (list int)) "post-clear writes delivered once" [ 6 ] seen
;;

(* Writer assigns value = absolute position, so cursor p must receive value p. A lapped
   mis-delivery (pre-seqlock bug) surfaced a newer payload at an older cursor, breaking
   monotonicity within a drain. *)
let assert_monotonic_drain b =
  let seen = Concurrency.Ring_buffer.RingBuffer.read_since b 0 in
  let rec check prev = function
    | [] -> ()
    | v :: rest ->
      if v <= prev then Alcotest.failf "non-monotonic drain: %d after %d" v prev;
      check v rest
  in
  check (-1) seen;
  match seen with
  | [] -> ()
  | last :: _ ->
    (* read_latest is called after the drain, so its event position is >= the last
       delivered one. *)
    (match Concurrency.Ring_buffer.RingBuffer.read_latest b with
     | Some v when v < last -> Alcotest.failf "read_latest regressed: %d < %d" v last
     | _ -> ())
;;

let test_ring_buffer_writer_lap_race_cross_domain () =
  let b = Concurrency.Ring_buffer.RingBuffer.create 8 in
  let stop = Atomic.make false in
  let writer =
    Domain.spawn (fun () ->
      let i = ref 0 in
      while not (Atomic.get stop) do
        incr i;
        Concurrency.Ring_buffer.RingBuffer.write b !i
      done)
  in
  (* Reader drains while writer laps on another domain; every payload must be the complete
     event for its cursor, never a newer payload at an older cursor. *)
  for _ = 1 to 3000 do
    assert_monotonic_drain b
  done;
  Atomic.set stop true;
  Domain.join writer;
  (* Quiesced exact-replay check: writer stopped, surviving window is exactly the last
     [size] events in order - no gaps, duplicates, or lapped payloads. *)
  let size = 8 in
  let n = Concurrency.Ring_buffer.RingBuffer.get_position b in
  let expected = List.init (min size n) (fun k -> n - min size n + 1 + k) in
  let seen = Concurrency.Ring_buffer.RingBuffer.read_since b 0 in
  Alcotest.(check (list int)) "quiesced replay is exact" expected seen
;;

(* Record payloads expose the clear-vs-reader hazard: pre-seqlock [clear] stored
   [Obj.magic 0] into the payload before invalidating [seq], so a reader validating [seq]
   just before clear dereferenced integer 0 as a pointer (crash for record-typed buffers).
   The sentinel protocol prevents delivery; a regression crashes this test. *)
type clear_race_payload =
  { gen : int
  ; tag : int
  }

let test_ring_buffer_clear_vs_reader_cross_domain () =
  let b = Concurrency.Ring_buffer.RingBuffer.create 8 in
  for i = 1 to 8 do
    Concurrency.Ring_buffer.RingBuffer.write b { gen = i; tag = i * 3 }
  done;
  let stop = Atomic.make false in
  let clearer =
    Domain.spawn (fun () ->
      while not (Atomic.get stop) do
        Concurrency.Ring_buffer.RingBuffer.clear b
      done)
  in
  let validate name = function
    | None -> ()
    | Some { gen; tag } ->
      if tag <> gen * 3 then Alcotest.failf "%s: torn payload gen=%d tag=%d" name gen tag
  in
  let validate1 name p =
    if p.tag <> p.gen * 3
    then Alcotest.failf "%s: torn payload gen=%d tag=%d" name p.gen p.tag
  in
  for _ = 1 to 5000 do
    validate "read_latest" (Concurrency.Ring_buffer.RingBuffer.read_latest b);
    List.iter (validate1 "read_since") (Concurrency.Ring_buffer.RingBuffer.read_since b 0);
    Concurrency.Ring_buffer.RingBuffer.iter_since b 0 (validate1 "iter_since") |> ignore;
    List.iter (validate1 "read_all") (Concurrency.Ring_buffer.RingBuffer.read_all b)
  done;
  Atomic.set stop true;
  Domain.join clearer
;;

let test_wakeup_generation_immediate_return () =
  let symbol = "TEST/WAKEUP" in
  let g0 = Concurrency.Exchange_wakeup.get_generation ~symbol in
  Concurrency.Exchange_wakeup.signal ~symbol;
  (* Signal arriving after baseline capture must make wait_since return immediately
     instead of parking (lost-wakeup fix); a regression hangs. *)
  Concurrency.Exchange_wakeup.wait_since ~symbol ~since:g0;
  Alcotest.(check int)
    "generation advanced by one"
    (g0 + 1)
    (Concurrency.Exchange_wakeup.get_generation ~symbol)
;;

let test_wakeup_wait_releases_on_signal () =
  let symbol = "TEST/WAKEUP2" in
  let g0 = Concurrency.Exchange_wakeup.get_generation ~symbol in
  (* Signal from another thread after a short delay; parked waiter must wake promptly (a
     regression hangs this test). *)
  let _t =
    Thread.create
      (fun () ->
        Thread.delay 0.05;
        Concurrency.Exchange_wakeup.signal ~symbol)
      ()
  in
  Concurrency.Exchange_wakeup.wait_since ~symbol ~since:g0;
  Alcotest.(check int)
    "parked waiter woke on signal"
    (g0 + 1)
    (Concurrency.Exchange_wakeup.get_generation ~symbol)
;;

let test_parse_worker_roundtrip () =
  let name = "test_handler" in
  let hits = Atomic.make 0 in
  Concurrency.Parse_worker.register name (fun _payload ->
    ignore (Atomic.fetch_and_add hits 1));
  let queued = Concurrency.Parse_worker.submit name "frame" in
  Alcotest.(check bool) "queued ok" true queued;
  (* Worker drains asynchronously; bounded wait for the handler to run. *)
  let rec poll n =
    if Atomic.get hits > 0
    then ()
    else if n <= 0
    then Alcotest.fail "handler never ran"
    else (
      Thread.delay 0.01;
      poll (n - 1))
  in
  poll 500;
  Alcotest.(check bool) "handler executed" true (Atomic.get hits >= 1)
;;

let test_parse_worker_uniform_route () =
  let venue = "test_uniform_venue" in
  let hits = Atomic.make 0 in
  let last = ref "" in
  Concurrency.Parse_worker.register_venue_decoder ~venue (fun payload ->
    last := payload;
    ignore (Atomic.fetch_and_add hits 1));
  (* A venue with no registered decoder must report false so the caller decodes inline
     rather than having the frame silently dropped by the worker. *)
  Alcotest.(check bool)
    "unregistered venue falls back inline"
    false
    (Concurrency.Parse_worker.submit_frame "definitely_unregistered" "x");
  let queued = Concurrency.Parse_worker.submit_frame venue "uniform-frame" in
  Alcotest.(check bool) "registered venue queued" true queued;
  let rec poll n =
    if Atomic.get hits > 0
    then ()
    else if n <= 0
    then Alcotest.fail "venue decoder never ran"
    else (
      Thread.delay 0.01;
      poll (n - 1))
  in
  poll 500;
  Alcotest.(check string) "payload delivered to venue decoder" "uniform-frame" !last
;;


let test_parse_worker_try_submit_statuses () =
  let venue = "fullq_status" in
  Alcotest.(check bool)
    "unregistered reported distinctly"
    true
    (Concurrency.Parse_worker.try_submit_frame "definitely_unregistered_status" "x"
     = Concurrency.Parse_worker.Unregistered);
  Concurrency.Parse_worker.register_venue_decoder ~venue (fun _ -> ());
  Alcotest.(check bool)
    "registered submits queued"
    true
    (Concurrency.Parse_worker.try_submit_frame venue "frame"
     = Concurrency.Parse_worker.Queued)
;;

let test_parse_worker_full_does_not_block () =
  let name = "fullq:blocked_handler" in
  let gate_mutex = Mutex.create () in
  let gate_cond = Condition.create () in
  let entered = Atomic.make false in
  let release = ref false in
  Concurrency.Parse_worker.register name (fun _ ->
    Atomic.set entered true;
    Mutex.lock gate_mutex;
    while not !release do
      Condition.wait gate_cond gate_mutex
    done;
    Mutex.unlock gate_mutex);
  let rec wait_entered n =
    if Atomic.get entered
    then ()
    else if n <= 0
    then Alcotest.fail "worker never entered handler"
    else (
      Thread.delay 0.001;
      wait_entered (n - 1))
  in
  let first = Concurrency.Parse_worker.try_submit name "first" in
  Alcotest.(check bool) "first frame queued" true (first = Concurrency.Parse_worker.Queued);
  wait_entered 500;
  let rec fill accepted =
    match Concurrency.Parse_worker.try_submit name "fill" with
    | Concurrency.Parse_worker.Queued -> fill (accepted + 1)
    | Concurrency.Parse_worker.Full -> accepted
    | Concurrency.Parse_worker.Unregistered -> Alcotest.fail "handler disappeared"
  in
  let accepted = fill 0 in
  Alcotest.(check bool) "queue reached capacity" true (accepted > 0);
  Mutex.lock gate_mutex;
  release := true;
  Condition.broadcast gate_cond;
  Mutex.unlock gate_mutex
;;

let test_parse_worker_records_feed_stages () =
  let venue = "instr" in
  let hits = Atomic.make 0 in
  let saw_recv = Atomic.make false in
  Concurrency.Parse_worker.register venue (fun _payload ->
    (match Concurrency.Parse_worker.current_recv_wall () with
     | Some _ -> Atomic.set saw_recv true
     | None -> ());
    ignore (Atomic.fetch_and_add hits 1));
  Alcotest.(check bool) "queued ok" true (Concurrency.Parse_worker.submit venue "frame");
  let rec poll n =
    if Atomic.get hits > 0
    then ()
    else if n <= 0
    then Alcotest.fail "handler never ran"
    else (
      Thread.delay 0.01;
      poll (n - 1))
  in
  poll 500;
  Alcotest.(check bool)
    "handler sees the producer's receive time"
    true
    (Atomic.get saw_recv);
  (* The parse sample is recorded after the handler returns, so republish until both
     stages have a window instead of racing the worker. *)
  let samples stage =
    match List.assoc_opt venue (Network_latency.all_venue_snapshots ()) with
    | None -> -1
    | Some stages ->
      (match List.assoc_opt stage stages with
       | Some (Some (snap : Latency_profiler.snapshot)) -> snap.samples
       | _ -> -1)
  in
  let rec wait n =
    Network_latency.publish_all ();
    if samples "feed_queue" >= 1 && samples "feed_parse" >= 1
    then ()
    else if n <= 0
    then Alcotest.fail "feed stages never recorded"
    else (
      Thread.delay 0.01;
      wait (n - 1))
  in
  wait 50;
  Alcotest.(check bool) "queue wait recorded" true (samples "feed_queue" >= 1);
  Alcotest.(check bool) "parse time recorded" true (samples "feed_parse" >= 1);
  match
    List.find_opt
      (fun (name, _, _) -> String.equal name venue)
      (Concurrency.Parse_worker.handler_stats_snapshot ())
  with
  | Some (_, frames, seconds) ->
    Alcotest.(check bool) "handler frames counted" true (frames >= 1);
    Alcotest.(check bool) "handler time counted" true (seconds >= 0.0)
  | None -> Alcotest.fail "handler stats missing"
;;

let test_watchdog_staleness () =
  let open Concurrency.Main_loop_watchdog in
  (* A fresh beat survives many beat intervals without tripping. *)
  Alcotest.(check bool)
    "fresh beat healthy"
    (is_stalled ~last_beat:1000.0 ~now:1025.0)
    false;
  (* Exactly at the threshold is still healthy (strictly-greater rule): several sequential
     bounded TLS ops must not false-trigger. *)
  Alcotest.(check bool)
    "threshold not exceeded"
    (is_stalled ~last_beat:1000.0 ~now:1060.0)
    false;
  (* Past the threshold the loop is presumed wedged. *)
  Alcotest.(check bool)
    "past threshold trips"
    (is_stalled ~last_beat:1000.0 ~now:1061.0)
    true;
  Alcotest.(check bool) "long stall trips" (is_stalled ~last_beat:0.0 ~now:600.0) true
;;

let () =
  Alcotest.run
    "concurrency primitives"
    [ ( "ring_buffer"
      , [ Alcotest.test_case "basic" `Quick test_ring_buffer_basic
        ; Alcotest.test_case
            "lap_clamp"
            `Quick
            test_ring_buffer_lap_clamps_deterministically
        ; Alcotest.test_case
            "clear_keeps_cursors"
            `Quick
            test_ring_buffer_clear_keeps_cursors_valid
        ; Alcotest.test_case
            "writer_lap_cross_domain"
            `Slow
            test_ring_buffer_writer_lap_race_cross_domain
        ; Alcotest.test_case
            "clear_vs_reader_cross_domain"
            `Slow
            test_ring_buffer_clear_vs_reader_cross_domain
        ] )
    ; ( "exchange_wakeup"
      , [ Alcotest.test_case
            "generation_immediate_return"
            `Quick
            test_wakeup_generation_immediate_return
        ; Alcotest.test_case
            "wait_releases_on_signal"
            `Quick
            test_wakeup_wait_releases_on_signal
        ] )
    ; ( "parse_worker"
      , [ Alcotest.test_case "roundtrip" `Quick test_parse_worker_roundtrip
        ; Alcotest.test_case "uniform_route" `Quick test_parse_worker_uniform_route
        ; Alcotest.test_case
            "try_submit statuses"
            `Quick
            test_parse_worker_try_submit_statuses
        ; Alcotest.test_case
            "full queue is nonblocking"
            `Quick
            test_parse_worker_full_does_not_block
        ; Alcotest.test_case
            "feed stages recorded"
            `Quick
            test_parse_worker_records_feed_stages
        ] )
    ; ( "main_loop_watchdog"
      , [ Alcotest.test_case "stall threshold" `Quick test_watchdog_staleness ] )
    ]
;;
