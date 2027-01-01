open Dio_runtime

let test_atomic_roundtrip () =
  let shm = Runtime_shm.create 128 in
  Runtime_shm.store shm 0 42L;
  Alcotest.(check int64) "stored" 42L (Runtime_shm.load shm 0);
  Alcotest.(check int64)
    "fetch_add"
    42L
    (Runtime_shm.fetch_add shm 0 8L);
  Alcotest.(check int64) "after add" 50L (Runtime_shm.load shm 0);
  Alcotest.(check bool)
    "cas succeeds"
    true
    (Runtime_shm.cas shm 0 50L 60L);
  Alcotest.(check bool)
    "cas fails on stale expected"
    false
    (Runtime_shm.cas shm 0 50L 70L);
  Alcotest.(check int64) "cas result" 60L (Runtime_shm.load shm 0);
  let data = String.make 37 'q' in
  Runtime_shm.copy_to shm 16 data;
  Alcotest.(check string) "copy" data (Runtime_shm.copy_from shm 16 37)
;;

let test_forked_atomic () =
  let shm = Runtime_shm.create 64 in
  Runtime_shm.store shm 0 0L;
  let n = 1000 in
  match Unix.fork () with
  | 0 ->
    for _ = 1 to n do
      ignore (Runtime_shm.fetch_add shm 0 1L)
    done;
    exit 0
  | pid ->
    for _ = 1 to n do
      ignore (Runtime_shm.fetch_add shm 0 2L)
    done;
    let _, st = Unix.waitpid [] pid in
    Alcotest.(check bool) "child exit" true (st = Unix.WEXITED 0);
    Alcotest.(check int64) "atomic sum" Int64.(of_int (3 * n)) (Runtime_shm.load shm 0)
;;

let () =
  Alcotest.run
    "runtime_ipc"
    [ "shm", [ Alcotest.test_case "atomic roundtrip" `Quick test_atomic_roundtrip
              ; Alcotest.test_case "forked atomic" `Quick test_forked_atomic
              ] ]
;;
