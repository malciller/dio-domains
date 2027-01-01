[@@@alert "-unsafe_multidomain"]

open Dio_runtime

let test_basic () =
  let shm = Runtime_shm.create 4096 in
  let lay = Runtime_ring.Spsc.layout ~base:0 ~capacity:4 ~slot_size:32 in
  let q = Runtime_ring.Spsc.create shm lay in
  Alcotest.(check bool) "empty initially" true (Runtime_ring.Spsc.is_empty q);
  (match Runtime_ring.Spsc.push q "one" with
   | Published pos -> Alcotest.(check int64) "position" 0L pos
   | _ -> Alcotest.fail "expected publish");
  (match Runtime_ring.Spsc.push q "two" with
   | Published pos -> Alcotest.(check int64) "position" 1L pos
   | _ -> Alcotest.fail "expected publish");
  Alcotest.(check int) "depth" 2 (Runtime_ring.Spsc.depth q);
  (match Runtime_ring.Spsc.pop q with
   | Message { payload; _ } -> Alcotest.(check string) "first" "one" payload
   | Empty -> Alcotest.fail "expected one");
  (match Runtime_ring.Spsc.pop q with
   | Message { payload; _ } -> Alcotest.(check string) "second" "two" payload
   | Empty -> Alcotest.fail "expected two");
  Alcotest.(check bool) "empty again" true (Runtime_ring.Spsc.is_empty q)
;;

let test_wraparound_and_full () =
  let shm = Runtime_shm.create 4096 in
  let lay = Runtime_ring.Spsc.layout ~base:64 ~capacity:2 ~slot_size:16 in
  let q = Runtime_ring.Spsc.create shm lay in
  let check_msg expected =
    match Runtime_ring.Spsc.pop q with
    | Message { payload; _ } -> Alcotest.(check string) "message" expected payload
    | Empty -> Alcotest.fail "expected message"
  in
  for i = 0 to 9 do
    (match Runtime_ring.Spsc.push q (Printf.sprintf "m%d" i) with
     | Published _ -> ()
     | _ -> Alcotest.fail "push failed");
    check_msg (Printf.sprintf "m%d" i)
  done;
  (match Runtime_ring.Spsc.push q "a" with
   | Published _ -> ()
   | _ -> Alcotest.fail "push a");
  (match Runtime_ring.Spsc.push q "b" with
   | Published _ -> ()
   | _ -> Alcotest.fail "push b");
  (match Runtime_ring.Spsc.push q "overflow" with
   | Full -> ()
   | _ -> Alcotest.fail "expected full");
  (match Runtime_ring.Spsc.push q (String.make 17 'x') with
   | Too_large 16 -> ()
   | _ -> Alcotest.fail "expected too_large")
;;

let test_forked_stream () =
  let shm = Runtime_shm.create 8192 in
  let lay = Runtime_ring.Spsc.layout ~base:0 ~capacity:32 ~slot_size:64 in
  let q = Runtime_ring.Spsc.create shm lay in
  let n = 200 in
  match Unix.fork () with
  | 0 ->
    for i = 0 to n - 1 do
      let rec send () =
        match Runtime_ring.Spsc.push q (string_of_int i) with
        | Published _ -> ()
        | Full -> Domain.cpu_relax (); send ()
        | Too_large _ -> exit 2
      in
      send ()
    done;
    exit 0
  | pid ->
    let got = ref [] in
    while List.length !got < n do
      match Runtime_ring.Spsc.pop q with
      | Message { payload; _ } -> got := payload :: !got
      | Empty -> Domain.cpu_relax ()
    done;
    let _, status = Unix.waitpid [] pid in
    Alcotest.(check bool) "child exited cleanly" true (status = Unix.WEXITED 0);
    let values = List.rev_map int_of_string !got in
    Alcotest.(check (list int)) "all messages in order" (List.init n Fun.id) values
;;


let test_swmr_lap_detection () =
  let shm = Runtime_shm.create 8192 in
  let lay = Runtime_ring.Swmr.layout ~base:0 ~capacity:3 ~slot_size:16 in
  let q = Runtime_ring.Swmr.create shm lay in
  let check_msg expected = function
    | Ok _ -> Alcotest.(check string) "write" expected expected
    | Error e -> Alcotest.fail e
  in
  for i = 0 to 4 do
    ignore (check_msg (Printf.sprintf "v%d" i) (Runtime_ring.Swmr.write q (Printf.sprintf "v%d" i)))
  done;
  let r = Runtime_ring.Swmr.read_since q ~cursor:0L in
  Alcotest.(check bool) "lapped reader detected" true r.lapped;
  Alcotest.(check int) "oldest retained entries" 3 (List.length r.entries);
  Alcotest.(check (list string))
    "surviving payloads"
    [ "v2"; "v3"; "v4" ]
    (List.map snd r.entries);
  Alcotest.(check int64) "cursor advanced to write pos" 5L r.next;
  let r2 = Runtime_ring.Swmr.read_since q ~cursor:r.next in
  Alcotest.(check bool) "caught up not lapped" false r2.lapped;
  Alcotest.(check int) "no new entries" 0 (List.length r2.entries)
;;

let () =
  Alcotest.run
    "runtime_ring"
    [ ( "spsc"
      , [ Alcotest.test_case "basic" `Quick test_basic
        ; Alcotest.test_case "wraparound/full" `Quick test_wraparound_and_full
        ; Alcotest.test_case "forked stream" `Quick test_forked_stream
        ; Alcotest.test_case "swmr lap detection" `Quick test_swmr_lap_detection
        ] )
    ]
;;
