open Dio_runtime
open Runtime_protocol

type venue_state =
  { mutable orders : Runtime_executor.venue_order list
  ; mutable next_id : int
  ; mutable place_calls : int
  }

let make_venue ?(preload = []) ?(calls_path = "") () =
  let st = { orders = preload; next_id = List.length preload + 1; place_calls = 0 } in
  let log_place () =
    if calls_path <> ""
    then (
      let oc = open_out_gen [ Open_append; Open_creat ] 0o600 calls_path in
      output_string oc "x\n";
      close_out oc)
  in
  let find_client cid =
    List.find_opt (fun (o : Runtime_executor.venue_order) -> o.client_order_id = cid) st.orders
  in
  let find_order oid =
    List.find_opt (fun (o : Runtime_executor.venue_order) -> o.order_id = oid) st.orders
  in
  let venue =
    { Runtime_executor.place =
        (fun ~client_order_id ~symbol ~side ~price ~qty ->
          st.place_calls <- st.place_calls + 1;
          log_place ();
          match find_client client_order_id with
          | Some o -> Ok o
          | None ->
            let o =
              { Runtime_executor.order_id = Printf.sprintf "ord-%d" st.next_id
              ; client_order_id
              ; symbol
              ; side
              ; price
              ; qty
              ; state = Open
              }
            in
            st.next_id <- st.next_id + 1;
            st.orders <- st.orders @ [ o ];
            Ok o)
    ; cancel =
        (fun ~order_id ->
          match find_order order_id with
          | Some o -> Ok { o with state = Cancelled }
          | None -> Error "missing")
    ; amend = (fun ~order_id:_ ~price:_ ~qty:_ -> Error "not used")
    ; lookup_client = (fun cid -> Ok (find_client cid))
    ; lookup_order = (fun oid -> Ok (find_order oid))
    }
  in
  st, venue
;;

let intent ~effect_id =
  { task_id = "btc"
  ; effect_id
  ; owner_epoch = 1L
  ; kind = Place { symbol = "BTC/USD"; side = Buy; price = 100.0; qty = 0.01 }
  }
;;

let with_temp f =
  let path = Filename.temp_file "dio-exec-proc-" ".wal" in
  Fun.protect
    ~finally:(fun () -> try Sys.remove path with _ -> ())
    (fun () -> f path)
;;

let place_count path =
  if Sys.file_exists path
  then (
    let ic = open_in path in
    let n = ref 0 in
    (try
       while true do
         ignore (input_line ic);
         incr n
       done
     with
     | End_of_file -> ());
    close_in ic;
    !n)
  else 0
;;

let test_process_accept_and_dedupe () =
  with_temp (fun path ->
    let calls = path ^ ".calls" in
    let _, venue = make_venue ~calls_path:calls () in
    let proc =
      match Runtime_executor_process.spawn ~durable:false ~journal_path:path ~venue () with
      | Ok p -> p
      | Error e -> Alcotest.fail e
    in
    Fun.protect
      ~finally:(fun () -> ignore (Runtime_executor_process.shutdown proc))
      (fun () ->
        (match Runtime_executor_process.advance_fence proc ~task_id:"btc" ~epoch:1L with
         | Ok 1L -> ()
         | _ -> Alcotest.fail "fence failed");
        (match Runtime_executor_process.accept proc (intent ~effect_id:1L) with
         | Runtime_executor.Accepted ev ->
           Alcotest.(check string) "accepted order" "ord-1" (match ev.kind with
             | Accepted { order_id; _ } -> order_id
             | _ -> "")
         | _ -> Alcotest.fail "first accept failed");
        Alcotest.(check int) "one venue place" 1 (place_count calls);
        (match Runtime_executor_process.accept proc (intent ~effect_id:1L) with
         | Runtime_executor.Duplicate _ -> ()
         | _ -> Alcotest.fail "duplicate not detected");
        Alcotest.(check int) "no duplicate venue place" 1 (place_count calls);
        (match Runtime_executor_process.advance_fence proc ~task_id:"btc" ~epoch:2L with
         | Ok 2L -> ()
         | _ -> Alcotest.fail "fence advance failed");
        (match Runtime_executor_process.accept proc
                 { (intent ~effect_id:2L) with owner_epoch = 1L } with
         | Runtime_executor.Stale_epoch { current = 2L } -> ()
         | _ -> Alcotest.fail "stale epoch accepted");
        (match Runtime_executor_process.pending_intents proc with
         | [] -> ()
         | _ -> Alcotest.fail "unexpected pending intents")))
;;

let test_process_crash_recovery_dedupes () =
  with_temp (fun path ->
    let calls = path ^ ".calls" in
    let _, venue1 = make_venue ~calls_path:calls () in
    let proc1 =
      match Runtime_executor_process.spawn ~durable:true ~journal_path:path ~venue:venue1 () with
      | Ok p -> p
      | Error e -> Alcotest.fail e
    in
    ignore (Runtime_executor_process.advance_fence proc1 ~task_id:"btc" ~epoch:1L);
    (match Runtime_executor_process.accept proc1 (intent ~effect_id:1L) with
     | Runtime_executor.Accepted _ -> ()
     | _ -> Alcotest.fail "accept failed before crash");
    Runtime_executor_process.kill proc1;
    (* A replacement process replays the journal. The venue already holds the order
       from before the crash, so a retried intent must dedupe without a second place. *)
    let preload =
      [ { Runtime_executor.order_id = "ord-existing"
        ; client_order_id = Runtime_executor.client_order_id "btc" 1L
        ; symbol = "BTC/USD"
        ; side = Buy
        ; price = 100.0
        ; qty = 0.01
        ; state = Open
        }
      ]
    in
    let _, venue2 = make_venue ~preload ~calls_path:calls () in
    let proc2 =
      match Runtime_executor_process.spawn ~durable:true ~journal_path:path ~venue:venue2 () with
      | Ok p -> p
      | Error e -> Alcotest.fail e
    in
    Fun.protect
      ~finally:(fun () -> ignore (Runtime_executor_process.shutdown proc2))
      (fun () ->
        Alcotest.(check (option int64)) "fence restored" (Some 1L)
          (Runtime_executor_process.current_fence proc2 ~task_id:"btc");
        (match Runtime_executor_process.accept proc2 (intent ~effect_id:1L) with
         | Runtime_executor.Duplicate ev ->
           Alcotest.(check string) "prior outcome" "ord-1"
             (match ev.kind with
              | Accepted { order_id; _ } -> order_id
              | _ -> "")
         | _ -> Alcotest.fail "duplicate outcome not replayed");
        Alcotest.(check int) "no venue place after restart" 1 (place_count calls)))
;;

let test_process_startup_reconciles_ambiguous () =
  with_temp (fun path ->
    let calls = path ^ ".calls" in
    (* Journal a pending place by crashing the first process inside venue.place after
       the pending record is durable. *)
    let crashing_venue : Runtime_executor.venue =
      { place =
          (fun ~client_order_id:_ ~symbol:_ ~side:_ ~price:_ ~qty:_ ->
            Unix._exit 0)
      ; cancel = (fun ~order_id:_ -> Error "unused")
      ; amend = (fun ~order_id:_ ~price:_ ~qty:_ -> Error "unused")
      ; lookup_client = (fun _ -> Ok None)
      ; lookup_order = (fun _ -> Ok None)
      }
    in
    let proc1 =
      match
        Runtime_executor_process.spawn ~durable:true ~journal_path:path ~venue:crashing_venue ()
      with
      | Ok p -> p
      | Error e -> Alcotest.fail e
    in
    ignore (Runtime_executor_process.advance_fence proc1 ~task_id:"btc" ~epoch:1L);
    (match Runtime_executor_process.call proc1 (Accept (intent ~effect_id:1L)) with
     | Error _ -> ()
     | Ok _ -> ());
    (* Replace with a venue that proves the order landed. *)
    let preload =
      [ { Runtime_executor.order_id = "ord-reconciled"
        ; client_order_id = Runtime_executor.client_order_id "btc" 1L
        ; symbol = "BTC/USD"
        ; side = Buy
        ; price = 100.0
        ; qty = 0.01
        ; state = Open
        }
      ]
    in
    let _, venue2 = make_venue ~preload ~calls_path:calls () in
    let proc2 =
      match Runtime_executor_process.spawn ~durable:true ~journal_path:path ~venue:venue2 () with
      | Ok p -> p
      | Error e -> Alcotest.fail e
    in
    Fun.protect
      ~finally:(fun () -> ignore (Runtime_executor_process.shutdown proc2))
      (fun () ->
        Alcotest.(check int) "reconcile did not re-place" 0 (place_count calls);
        (match Runtime_executor_process.accept proc2 (intent ~effect_id:1L) with
         | Runtime_executor.Duplicate ev ->
           Alcotest.(check string) "reconciled order" "ord-reconciled"
             (match ev.kind with
              | Accepted { order_id; _ } -> order_id
              | _ -> "")
         | _ -> Alcotest.fail "reconciled outcome missing")))
;;

let () =
  Alcotest.run
    "runtime_executor_process"
    [ ( "executor process"
      , [ Alcotest.test_case "accept and dedupe" `Quick test_process_accept_and_dedupe
        ; Alcotest.test_case "crash recovery dedupes" `Quick test_process_crash_recovery_dedupes
        ; Alcotest.test_case "startup reconciles ambiguous" `Quick test_process_startup_reconciles_ambiguous
        ] )
    ]
;;
