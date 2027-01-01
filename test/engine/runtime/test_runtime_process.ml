open Dio_runtime
open Runtime_protocol
open Runtime_worker_protocol

module Demo = struct
  type state = { count : int; last : string option }

  let id = "demo"
  let schema_version = 1
  let code_hash = "demo-proc-v1"
  let initial = { count = 0; last = None }

  let encode_state s =
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u32 w s.count;
    (match s.last with
     | None -> Runtime_codec.write_u8 w 0
     | Some x ->
       Runtime_codec.write_u8 w 1;
       Runtime_codec.write_string w x);
    Runtime_codec.contents w

  let decode_state raw =
    let r = Runtime_codec.reader raw in
    let count = Runtime_codec.read_u32 r in
    let last =
      match Runtime_codec.read_u8 r with
      | 0 -> None
      | 1 -> Some (Runtime_codec.read_string r)
      | _ -> failwith "bad option"
    in
    Runtime_codec.finish r;
    { count; last }

  let step s events =
    let last =
      match List.rev events with
      | Market { source; seq; _ } :: _ -> Some (Printf.sprintf "%s:%Ld" source seq)
      | _ -> s.last
    in
    let count = s.count + List.length events in
    let effects =
      match last with
      | None -> []
      | Some name ->
        if events = [] then []
        else
          [ { effect_id = Int64.of_int count
            ; intent = Place { symbol = name; side = Buy; price = 100.0; qty = 1.0 }
            }
          ]
    in
    { count; last }, effects, Runtime_scheduler.wait [ "market" ]
  ;;
end

let event seq = Market { source = "market"; seq; payload = "" }

let source_config () =
  { Runtime_process.init =
      (fun () ->
        Runtime_scheduler.create
          [ Runtime_scheduler.task_of_module (module Demo) ~epoch:1L ])
  ; module_for =
      (fun ~code_hash ~schema_version:_ ->
        if String.equal code_hash Demo.code_hash then Some (module Demo : Runtime_scheduler.TASK) else None)
  }
;;

let target_config () =
  { Runtime_process.init = (fun () -> Runtime_scheduler.create [])
  ; module_for =
      (fun ~code_hash ~schema_version:_ ->
        if String.equal code_hash Demo.code_hash then Some (module Demo : Runtime_scheduler.TASK) else None)
  }
;;

let effects_of_response (resp : response) =
  List.concat_map (fun (_, _, effs) -> effs) resp.effects
;;

let test_worker_migration () =
  let source = Runtime_process.spawn (source_config ()) in
  let target = Runtime_process.spawn (target_config ()) in
  Fun.protect
    ~finally:(fun () ->
      ignore (Runtime_process.shutdown source);
      ignore (Runtime_process.shutdown target))
    (fun () ->
      (match Runtime_process.call source Ping with
       | Ok { reply = Pong; _ } -> ()
       | _ -> Alcotest.fail "source ping failed");
      (match Runtime_process.call source (Publish { source = "market"; event = event 1L }) with
       | Ok { reply = Published 1; effects = [ ("demo", 1L, [ eff ]) ]; _ } ->
         Alcotest.(check int64) "first effect id" 1L eff.effect_id
       | _ -> Alcotest.fail "initial publish failed");
      let fence_seen = ref [] in
      let outcome =
        Runtime_process.migrate_workers
          ~source
          ~target
          ~task_id:"demo"
          ~new_epoch:2L
          ~fence:(fun ~task_id ~epoch ->
            fence_seen := (task_id, epoch) :: !fence_seen;
            Runtime_migration.Fence_advanced)
      in
      (match outcome with
       | Committed { epoch = 2L; _ } -> ()
       | _ -> Alcotest.fail "worker migration did not commit");
      Alcotest.(check (list (pair string int64)))
        "fence advanced"
        [ "demo", 2L ]
        !fence_seen;
      (match Runtime_process.call source (Publish { source = "market"; event = event 2L }) with
       | Ok { reply = Published 0; _ } -> ()
       | _ -> Alcotest.fail "source still owns task");
      (match Runtime_process.call target (Publish { source = "market"; event = event 3L }) with
       | Ok { reply = Published 1; effects = [ ("demo", 2L, [ eff ]) ]; _ } ->
         Alcotest.(check int64) "continued effect id" 2L eff.effect_id;
         (match eff.intent with
          | Place { symbol; _ } -> Alcotest.(check string) "continued state" "market:3" symbol
          | _ -> Alcotest.fail "expected place")
       | _ -> Alcotest.fail "target did not continue migrated task"))
;;

let test_worker_load_failure_restores_source () =
  let source = Runtime_process.spawn (source_config ()) in
  let target =
    Runtime_process.spawn
      { Runtime_process.init = (fun () -> Runtime_scheduler.create [])
      ; module_for = (fun ~code_hash:_ ~schema_version:_ -> None)
      }
  in
  Fun.protect
    ~finally:(fun () ->
      ignore (Runtime_process.shutdown source);
      ignore (Runtime_process.shutdown target))
    (fun () ->
      (match Runtime_process.call source (Publish { source = "market"; event = event 1L }) with
       | Ok { reply = Published 1; _ } -> ()
       | _ -> Alcotest.fail "publish before migration failed");
      let outcome =
        Runtime_process.migrate_workers
          ~source
          ~target
          ~task_id:"demo"
          ~new_epoch:2L
          ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_advanced)
      in
      (match outcome with
       | Aborted { source_restored = true; _ } -> ()
       | _ -> Alcotest.fail "expected aborted migration");
      (match Runtime_process.call source (Publish { source = "market"; event = event 2L }) with
       | Ok { reply = Published 1; effects = [ ("demo", 1L, [ eff ]) ]; _ } ->
         Alcotest.(check int64) "source continued at old epoch" 2L eff.effect_id
       | _ -> Alcotest.fail "source did not resume"))
;;

let test_worker_crash_isolation () =
  let victim = Runtime_process.spawn (source_config ()) in
  let survivor = Runtime_process.spawn (source_config ()) in
  Fun.protect
    ~finally:(fun () ->
      Runtime_process.kill victim;
      ignore (Runtime_process.shutdown survivor))
    (fun () ->
      (match Runtime_process.call survivor Ping with
       | Ok { reply = Pong; _ } -> ()
       | _ -> Alcotest.fail "survivor initial ping");
      Unix.kill victim.pid Sys.sigkill;
      (match Runtime_process.call victim Ping with
       | Error _ -> ()
       | Ok _ -> Alcotest.fail "killed worker answered");
      (match Runtime_process.call survivor Ping with
       | Ok { reply = Pong; _ } -> ()
       | _ -> Alcotest.fail "survivor affected by sibling crash");
      (match Runtime_process.call survivor (Publish { source = "market"; event = event 9L }) with
       | Ok { reply = Published 1; effects = [ ("demo", 1L, [ eff ]) ]; _ } ->
         Alcotest.(check int64) "survivor still runs" 1L eff.effect_id
       | _ -> Alcotest.fail "survivor publish failed")
      )
;;

let test_worker_fence_failure_restores_source () =
  let source = Runtime_process.spawn (source_config ()) in
  let target = Runtime_process.spawn (target_config ()) in
  Fun.protect
    ~finally:(fun () ->
      ignore (Runtime_process.shutdown source);
      ignore (Runtime_process.shutdown target))
    (fun () ->
      let outcome =
        Runtime_process.migrate_workers
          ~source
          ~target
          ~task_id:"demo"
          ~new_epoch:2L
          ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_failed "fenced")
      in
      (match outcome with
       | Aborted { source_restored = true; _ } -> ()
       | _ -> Alcotest.fail "expected abort");
      (match Runtime_process.call source (Publish { source = "market"; event = event 5L }) with
       | Ok { reply = Published 1; _ } -> ()
       | _ -> Alcotest.fail "source wasn't restored");
      (match Runtime_process.call target (Publish { source = "market"; event = event 6L }) with
       | Ok { reply = Published 0; _ } -> ()
       | _ -> Alcotest.fail "target should not own task"))
;;

let () =
  ignore effects_of_response;
  Alcotest.run
    "runtime_process"
    [ ( "worker"
      , [ Alcotest.test_case "worker migration" `Quick test_worker_migration
        ; Alcotest.test_case "load failure restores source" `Quick test_worker_load_failure_restores_source
        ; Alcotest.test_case "worker crash isolation" `Quick test_worker_crash_isolation
        ; Alcotest.test_case "fence failure restores source" `Quick test_worker_fence_failure_restores_source
        ] )
    ]
;;
