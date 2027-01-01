open Dio_runtime
open Dio_engine
open Runtime_protocol

let intent ~effect_id =
  { task_id = "t"
  ; effect_id
  ; owner_epoch = 1L
  ; kind = Place { symbol = "BTC/USD"; side = Buy; price = 100.0; qty = 0.01 }
  }
;;

let with_temp f =
  let path = Filename.temp_file "dio-exec-service-" ".wal" in
  Fun.protect
    ~finally:(fun () -> try Sys.remove path with _ -> ())
    (fun () -> f path)
;;

let test_service_process_boundary () =
  with_temp (fun journal ->
    let svc =
      match
        Asset_executor_service.spawn
          ~durable:true
          ~exchange:"unknown_test_venue"
          ~symbol:"BTC/USD"
          ~journal_path:journal
          ()
      with
      | Ok s -> s
      | Error e -> Alcotest.fail e
    in
    (match Asset_executor_service.advance_fence svc ~task_id:"t" ~epoch:1L with
     | Ok 1L -> ()
     | _ -> Alcotest.fail "fence over socket failed");
    Alcotest.(check (option int64)) "fence visible" (Some 1L)
      (Asset_executor_service.current_fence svc ~task_id:"t");
    (match Asset_executor_service.accept svc (intent ~effect_id:1L) with
     | Ok (Runtime_executor.Rejected ev) ->
       Alcotest.(check bool) "rejected knows task" true (String.equal ev.task_id "t")
     | _ -> Alcotest.fail "expected deterministic rejection over service");
    Alcotest.(check int) "outcome routed to task" 1
      (List.length
         (Asset_executor_service.drain_events svc
          |> List.filter (fun (ev : order_event) -> String.equal ev.task_id "t")));
    Asset_executor_service.kill svc;
    (* Restart the executable from the durable journal: fence and outcome
       survive and a replay of the intent dedupes. *)
    let svc2 =
      match
        Asset_executor_service.spawn
          ~durable:true
          ~exchange:"unknown_test_venue"
          ~symbol:"BTC/USD"
          ~journal_path:journal
          ()
      with
      | Ok s -> s
      | Error e -> Alcotest.fail e
    in
    Fun.protect
      ~finally:(fun () -> ignore (Asset_executor_service.shutdown svc2))
      (fun () ->
        Alcotest.(check (option int64)) "fence restored" (Some 1L)
          (Asset_executor_service.current_fence svc2 ~task_id:"t");
        (match Asset_executor_service.accept svc2 (intent ~effect_id:1L) with
         | Ok (Runtime_executor.Duplicate ev) ->
           Alcotest.(check bool) "duplicate replayed" true
             (String.equal ev.task_id "t")
         | _ -> Alcotest.fail "duplicate not replayed over restarted service")))
;;

let () =
  Alcotest.run
    "asset_executor_service"
    [ ( "service"
      , [ Alcotest.test_case "process boundary and restart" `Quick test_service_process_boundary ] )
    ]
;;
