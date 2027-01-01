open Dio_runtime
open Runtime_protocol
open Runtime_executor

type fake_venue =
  { mutable orders : venue_order list
  ; mutable next_id : int
  ; mutable place_calls : int
  ; mutable cancel_calls : int
  ; mutable amend_calls : int
  ; mutable crash_after_place_once : bool
  ; mutable forbid_place : bool
  }

let make_fake_venue () =
  let st =
    { orders = []
    ; next_id = 1
    ; place_calls = 0
    ; cancel_calls = 0
    ; amend_calls = 0
    ; crash_after_place_once = false
    ; forbid_place = false
    }
  in
  let find_client cid = List.find_opt (fun o -> o.client_order_id = cid) st.orders in
  let find_order oid = List.find_opt (fun o -> o.order_id = oid) st.orders in
  let replace_order updated =
    st.orders <- List.map (fun o -> if o.order_id = updated.order_id then updated else o) st.orders
  in
  let venue =
    { place =
        (fun ~client_order_id ~symbol ~side ~price ~qty ->
          st.place_calls <- st.place_calls + 1;
          match find_client client_order_id with
          | Some o -> Ok o
          | None ->
            if st.forbid_place
            then Error "venue rejected"
            else (
              let vo =
                { order_id = Printf.sprintf "ord-%d" st.next_id
                ; client_order_id
                ; symbol
                ; side
                ; price
                ; qty
                ; state = Open
                }
              in
              st.next_id <- st.next_id + 1;
              st.orders <- st.orders @ [ vo ];
              let crash = st.crash_after_place_once in
              st.crash_after_place_once <- false;
              if crash then failwith "simulated crash after venue accepted order";
              Ok vo))
    ; cancel =
        (fun ~order_id ->
          st.cancel_calls <- st.cancel_calls + 1;
          match find_order order_id with
          | None -> Error "no such order"
          | Some o when o.state = Open ->
            let o = { o with state = Cancelled } in
            replace_order o;
            Ok o
          | Some o -> Ok o)
    ; amend =
        (fun ~order_id ~price ~qty ->
          st.amend_calls <- st.amend_calls + 1;
          match find_order order_id with
          | None -> Error "no such order"
          | Some o when o.state = Open ->
            let o = { o with price; qty } in
            replace_order o;
            Ok o
          | Some o -> Ok o)
    ; lookup_client =
      (fun cid -> Ok (find_client cid))
    ; lookup_order = (fun oid -> Ok (find_order oid))
    }
  in
  st, venue
;;

let intent ?(epoch = 5L) ?(effect_id = 1L) ?(task = "task-a") kind =
  { task_id = task; effect_id; owner_epoch = epoch; kind }
;;

let place symbol = Place { symbol; side = Buy; price = 100.0; qty = 1.0 }

let with_journal f =
  let path = Filename.temp_file "dio-executor-test-" ".wal" in
  Fun.protect ~finally:(fun () -> try Sys.remove path with _ -> ()) (fun () -> f path)
;;

let test_fence_and_dedupe () =
  with_journal (fun path ->
    let st, venue = make_fake_venue () in
    let ex = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    (match ex with
     | Error e -> Alcotest.fail e
     | Ok ex ->
       let i = intent (place "BTC") in
       (match accept ex i with
        | No_fence -> ()
        | _ -> Alcotest.fail "expected No_fence");
       (match advance_fence ex ~task_id:"task-a" ~epoch:4L with
        | Ok 4L -> ()
        | _ -> Alcotest.fail "advance fence");
       (match accept ex i with
        | Stale_epoch { current } -> Alcotest.(check int64) "current fence" 4L current
        | _ -> Alcotest.fail "expected stale epoch");
       (match advance_fence ex ~task_id:"task-a" ~epoch:5L with
        | Ok 5L -> ()
        | _ -> Alcotest.fail "advance fence to 5");
       (match accept ex i with
        | Accepted ev ->
          (match ev.kind with
           | Accepted { order_id; _ } ->
             Alcotest.(check string) "derived order id" "ord-1" order_id
           | _ -> Alcotest.fail "expected Accepted event")
        | _ -> Alcotest.fail "expected accepted");
       Alcotest.(check int) "venue place once" 1 st.place_calls;
       (match accept ex i with
        | Duplicate ev ->
          Alcotest.(check int64) "same event seq" 1L ev.seq;
          (match ev.kind with
           | Accepted { order_id; _ } -> Alcotest.(check string) "same order" "ord-1" order_id
           | _ -> Alcotest.fail "expected accepted event")
        | _ -> Alcotest.fail "expected duplicate");
       Alcotest.(check int) "venue place still once" 1 st.place_calls;
       ignore (drain_events ex);
       Alcotest.(check int) "no duplicate event" 0 (List.length (drain_events ex));
       close ex))
;;

let test_recovery_replays_fence_and_outcome () =
  with_journal (fun path ->
    let st, venue = make_fake_venue () in
    let ex = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex = match ex with Ok x -> x | Error e -> Alcotest.fail e in
    ignore (advance_fence ex ~task_id:"task-a" ~epoch:5L);
    ignore (accept ex (intent (place "BTC")));
    ignore (drain_events ex);
    close ex;
    let ex2 = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex2 = match ex2 with Ok x -> x | Error e -> Alcotest.fail e in
    (match current_fence ex2 "task-a" with
     | Some e -> Alcotest.(check int64) "fence replayed" 5L e
     | None -> Alcotest.fail "missing fence");
    (match accept ex2 (intent (place "BTC")) with
     | Duplicate ev -> Alcotest.(check int64) "replayed seq" 1L ev.seq
     | _ -> Alcotest.fail "expected duplicate from replay");
    (match accept ex2 (intent ~effect_id:2L (place "ETH")) with
     | Accepted ev -> Alcotest.(check int64) "next seq" 2L ev.seq
     | _ -> Alcotest.fail "expected accepted second order");
    Alcotest.(check int) "venue has two orders" 2 st.place_calls;
    close ex2)
;;

let test_ambiguous_place_reconciles_without_duplicate () =
  with_journal (fun path ->
    let st, venue = make_fake_venue () in
    st.crash_after_place_once <- true;
    let ex = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex = match ex with Ok x -> x | Error e -> Alcotest.fail e in
    ignore (advance_fence ex ~task_id:"task-a" ~epoch:5L);
    (match accept ex (intent (place "BTC")) with
     | exception Failure _ -> ()
     | _ -> Alcotest.fail "expected simulated crash");
    Alcotest.(check int) "venue accepted before crash" 1 st.place_calls;
    close ex;
    let venue2 = venue in
    let ex2 = Runtime_executor.create ~durable:false ~journal_path:path ~venue:venue2 () in
    let ex2 = match ex2 with Ok x -> x | Error e -> Alcotest.fail e in
    Alcotest.(check int) "recovery did not resubmit to venue" 1 st.place_calls;
    (match accept ex2 (intent (place "BTC")) with
     | Duplicate ev ->
       (match ev.kind with
        | Accepted { order_id; _ } -> Alcotest.(check string) "recovered order" "ord-1" order_id
        | _ -> Alcotest.fail "expected accepted")
     | _ -> Alcotest.fail "expected duplicate recovered outcome");
    Alcotest.(check int) "still one venue order" 1 st.place_calls;
    close ex2)
;;

let test_rejected_place_records_dedupe () =
  with_journal (fun path ->
    let st, venue = make_fake_venue () in
    st.forbid_place <- true;
    let ex = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex = match ex with Ok x -> x | Error e -> Alcotest.fail e in
    ignore (advance_fence ex ~task_id:"task-a" ~epoch:5L);
    (match accept ex (intent (place "BTC")) with
     | Rejected ev ->
       (match ev.kind with
        | Rejected { reason } -> Alcotest.(check string) "reason" "venue rejected" reason
        | _ -> Alcotest.fail "expected rejected event")
     | _ -> Alcotest.fail "expected rejection");
    (match accept ex (intent (place "BTC")) with
     | Duplicate ev -> Alcotest.(check int64) "duplicate rejection seq" 1L ev.seq
     | _ -> Alcotest.fail "expected duplicate rejection");
    Alcotest.(check int) "venue called only once" 1 st.place_calls;
    close ex)
;;

let test_cancel_and_amend () =
  with_journal (fun path ->
    let _st, venue = make_fake_venue () in
    let ex = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex = match ex with Ok x -> x | Error e -> Alcotest.fail e in
    ignore (advance_fence ex ~task_id:"task-a" ~epoch:5L);
    ignore (accept ex (intent (place "BTC")));
    (match accept ex (intent ~effect_id:2L (Amend { symbol = "BTC"; order_id = "ord-1"; price = 101.0; qty = 2.0 })) with
     | Accepted { kind = Amended { price; qty; _ }; _ } ->
       Alcotest.(check (float 0.0001)) "amended price" 101.0 price;
       Alcotest.(check (float 0.0001)) "amended qty" 2.0 qty
     | _ -> Alcotest.fail "expected amend");
    (match accept ex (intent ~effect_id:3L (Cancel { symbol = "BTC"; order_id = "ord-1" })) with
     | Accepted { kind = Cancelled { order_id; _ }; _ } ->
       Alcotest.(check string) "cancelled order" "ord-1" order_id
     | _ -> Alcotest.fail "expected cancel");
    (match accept ex (intent ~effect_id:4L (Cancel { symbol = "BTC"; order_id = "missing" })) with
     | Rejected _ -> ()
     | _ -> Alcotest.fail "expected unknown order rejection");
    close ex)
;;

let test_torn_journal_tail () =
  with_journal (fun path ->
    let _st, venue = make_fake_venue () in
    let ex = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex = match ex with Ok x -> x | Error e -> Alcotest.fail e in
    ignore (advance_fence ex ~task_id:"task-a" ~epoch:5L);
    ignore (accept ex (intent (place "BTC")));
    close ex;
    let oc = open_out_gen [ Open_append; Open_binary ] 0o600 path in
    output_string oc "\x10\x00\x00\x00partial";
    close_out oc;
    let ex2 = Runtime_executor.create ~durable:false ~journal_path:path ~venue () in
    let ex2 = match ex2 with Ok x -> x | Error e -> Alcotest.fail e in
    (match accept ex2 (intent (place "BTC")) with
     | Duplicate _ -> ()
     | _ -> Alcotest.fail "complete records survive a torn tail");
    close ex2)
;;

let () =
  Alcotest.run
    "runtime_executor"
    [ ( "executor"
      , [ Alcotest.test_case "fence and dedupe" `Quick test_fence_and_dedupe
        ; Alcotest.test_case "recovery" `Quick test_recovery_replays_fence_and_outcome
        ; Alcotest.test_case "ambiguous place" `Quick test_ambiguous_place_reconciles_without_duplicate
        ; Alcotest.test_case "rejected dedupe" `Quick test_rejected_place_records_dedupe
        ; Alcotest.test_case "cancel/amend" `Quick test_cancel_and_amend
        ; Alcotest.test_case "torn journal" `Quick test_torn_journal_tail
        ] )
    ]
;;
