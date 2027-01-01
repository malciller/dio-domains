open Dio_runtime
open Runtime_protocol

let place price qty = Place { symbol = "BTC"; side = Buy; price; qty }

let effect id kind = { effect_id = id; intent = kind }

let with_path f =
  let path = Filename.temp_file "dio-outbox-test-" ".wal" in
  Fun.protect ~finally:(fun () -> try Sys.remove path with _ -> ()) (fun () -> f path)
;;

let test_add_duplicate_conflict_ack () =
  with_path (fun path ->
    let ob =
      match Runtime_outbox.create ~durable:false ~journal_path:path () with
      | Ok x -> x
      | Error e -> Alcotest.fail e
    in
    let e = effect 1L (place 100.0 1.0) in
    (match Runtime_outbox.add ob ~task_id:"t" ~owner_epoch:1L e with
     | Added entry ->
       Alcotest.(check int64) "effect id" 1L entry.effect_id;
       (match Runtime_outbox.add ob ~task_id:"t" ~owner_epoch:1L e with
        | Existing prior ->
          Alcotest.(check string) "same hash" entry.hash prior.hash;
          (match Runtime_outbox.add ob ~task_id:"t" ~owner_epoch:2L e with
           | Existing migrated ->
             Alcotest.(check int64) "epoch refreshed" 2L migrated.owner_epoch
           | _ -> Alcotest.fail "same effect must survive epoch change")
        | _ -> Alcotest.fail "expected Existing");
       (match
          Runtime_outbox.add
            ob
            ~task_id:"t"
            ~owner_epoch:1L
            (effect 1L (place 101.0 1.0))
        with
        | Conflict _ -> ()
        | _ -> Alcotest.fail "expected Conflict");
       (match Runtime_outbox.ack ob entry with
        | Ok () -> ()
        | Error e -> Alcotest.fail e);
       Alcotest.(check int) "empty after ack" 0 (List.length (Runtime_outbox.pending ob))
     | _ -> Alcotest.fail "expected Added");
    Runtime_outbox.close ob)
;;

let test_recovery () =
  with_path (fun path ->
    let e1 = effect 1L (place 100.0 1.0) in
    let e2 = effect 2L (place 99.0 1.0) in
    let ob =
      match Runtime_outbox.create ~durable:true ~journal_path:path () with
      | Ok x -> x
      | Error e -> Alcotest.fail e
    in
    ignore (Runtime_outbox.add ob ~task_id:"t" ~owner_epoch:1L e1);
    ignore (Runtime_outbox.add ob ~task_id:"t" ~owner_epoch:1L e2);
    Runtime_outbox.close ob;
    let ob2 =
      match Runtime_outbox.create ~durable:true ~journal_path:path () with
      | Ok x -> x
      | Error e -> Alcotest.fail e
    in
    let pending = Runtime_outbox.pending ob2 in
    Alcotest.(check int) "both recovered" 2 (List.length pending);
    (match pending with
     | [ a; b ] ->
       Alcotest.(check int64) "sorted by id" 1L a.effect_id;
       Alcotest.(check int64) "second id" 2L b.effect_id;
       (match Runtime_outbox.add ob2 ~task_id:"t" ~owner_epoch:1L e2 with
        | Existing _ -> ()
        | _ -> Alcotest.fail "recovered duplicate must be Existing");
       (match Runtime_outbox.ack ob2 a with
        | Ok () -> ()
        | Error e -> Alcotest.fail e);
       (match Runtime_outbox.ack ob2 b with
        | Ok () -> ()
        | Error e -> Alcotest.fail e)
     | _ -> Alcotest.fail "expected two");
    Runtime_outbox.close ob2;
    let ob3 =
      match Runtime_outbox.create ~durable:true ~journal_path:path () with
      | Ok x -> x
      | Error e -> Alcotest.fail e
    in
    Alcotest.(check int) "acked stay gone" 0 (List.length (Runtime_outbox.pending ob3));
    Runtime_outbox.close ob3)
;;

let () =
  Alcotest.run
    "runtime_outbox"
    [ ( "outbox"
      , [ Alcotest.test_case "add/duplicate/conflict/ack" `Quick test_add_duplicate_conflict_ack
        ; Alcotest.test_case "durable recovery" `Quick test_recovery
        ] )
    ]
;;
