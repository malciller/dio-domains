open Dio_runtime
open Runtime_protocol

module P = struct
  type config = { symbol : string; digest : string }
  type state = { count : int }

  let code_hash = "proc-param-v1"
  let schema_version = 1
  let config_digest (c : config) = c.digest
  let initial ~id:_ (_c : config) = { count = 0 }

  let encode_state s =
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u32 w s.count;
    Runtime_codec.contents w

  let decode_state ~id:_ (_c : config) raw =
    let r = Runtime_codec.reader raw in
    let count = Runtime_codec.read_u32 r in
    Runtime_codec.finish r;
    { count }

  let step ~id:_ (c : config) s events =
    let count = s.count + List.length events in
    let effects =
      if events = []
      then []
      else
        [ { effect_id = Int64.of_int count
          ; intent = Place { symbol = c.symbol; side = Buy; price = 100.0; qty = 1.0 }
          }
        ]
    in
    { count }, effects, Runtime_scheduler.wait [ "market" ]
end

let config = { P.symbol = "BTC"; digest = "cfg-btc" }

let source_cfg () : Runtime_process.v2_config =
  { init =
      (fun () ->
        Runtime_scheduler.create
          [ Runtime_scheduler.task_of_parametric (module P) ~id:"btc" ~config ~epoch:1L ])
  ; module_for = (fun ~code_hash:_ ~schema_version:_ -> None)
  ; load_task =
      (fun ~task_id:_ ~code_hash:_ ~schema_version:_ ~config_digest:_ -> None)
  }
;;

let target_cfg () : Runtime_process.v2_config =
  { init = (fun () -> Runtime_scheduler.create [])
  ; module_for = (fun ~code_hash:_ ~schema_version:_ -> None)
  ; load_task =
      (fun ~task_id:_ ~code_hash:_ ~schema_version:_ ~config_digest ->
        if String.equal config_digest config.digest
        then Some (Runtime_process.Loader ((module P), config))
        else None)
  }
;;

let event seq = Market { source = "market"; seq; payload = "" }

let test_parametric_worker_migration () =
  let source = Runtime_process.spawn_v2 (source_cfg ()) in
  let target = Runtime_process.spawn_v2 (target_cfg ()) in
  Fun.protect
    ~finally:(fun () ->
      ignore (Runtime_process.shutdown source);
      ignore (Runtime_process.shutdown target))
    (fun () ->
      (match Runtime_process.call source (Publish { source = "market"; event = event 1L }) with
       | Ok { reply = Published 1; effects = [ ("btc", 1L, [ eff ]) ]; _ } ->
         Alcotest.(check int64) "source effect" 1L eff.effect_id
       | _ -> Alcotest.fail "source publish failed");
      let calls = ref [] in
      let outcome =
        Runtime_process.migrate_workers_with_recovery
          ~source
          ~target
          ~task_id:"btc"
          ~new_epoch:2L
          ~fence:(fun ~task_id:_ ~epoch:_ ->
            calls := "fence" :: !calls;
            Runtime_migration.Fence_advanced)
          ~reconcile:(fun ~task_id:_ ~epoch:_ ->
            calls := "reconcile" :: !calls;
            Ok ())
          ~warmup:(fun ~task_id:_ ~epoch:_ ->
            calls := "warmup" :: !calls;
            Ok ())
      in
      (match outcome with
       | Runtime_process.Committed { epoch = 2L; _ } -> ()
       | _ -> Alcotest.fail "migration did not commit");
      Alcotest.(check (list string))
        "recovery callback order"
        [ "fence"; "reconcile"; "warmup" ]
        (List.rev !calls);
      (match Runtime_process.call target (Publish { source = "market"; event = event 2L }) with
       | Ok { reply = Published 1; effects = [ ("btc", 2L, [ eff ]) ]; _ } ->
         Alcotest.(check int64) "target continued" 2L eff.effect_id
       | _ -> Alcotest.fail "target did not continue"))
;;

let test_parametric_wrong_digest_aborts () =
  let source = Runtime_process.spawn_v2 (source_cfg ()) in
  let target =
    Runtime_process.spawn_v2
      { init = (fun () -> Runtime_scheduler.create [])
      ; module_for = (fun ~code_hash:_ ~schema_version:_ -> None)
      ; load_task =
          (fun ~task_id:_ ~code_hash:_ ~schema_version:_ ~config_digest:_ ->
            Some (Runtime_process.Loader ((module P), { P.symbol = "ETH"; digest = "cfg-eth" })))
      }
  in
  Fun.protect
    ~finally:(fun () ->
      ignore (Runtime_process.shutdown source);
      ignore (Runtime_process.shutdown target))
    (fun () ->
      (match Runtime_process.call source (Publish { source = "market"; event = event 1L }) with
       | Ok { reply = Published 1; _ } -> ()
       | _ -> Alcotest.fail "source publish failed");
      let outcome =
        Runtime_process.migrate_workers
          ~source
          ~target
          ~task_id:"btc"
          ~new_epoch:2L
          ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_advanced)
      in
      (match outcome with
       | Runtime_process.Aborted { source_restored = true; _ } -> ()
       | _ -> Alcotest.fail "expected load digest rejection");
      (match Runtime_process.call source (Publish { source = "market"; event = event 2L }) with
       | Ok { reply = Published 1; effects = [ ("btc", 1L, [ _ ]) ]; _ } -> ()
       | _ -> Alcotest.fail "source not restored"))
;;

let () =
  Alcotest.run
    "runtime_process_v2"
    [ ( "v2"
      , [ Alcotest.test_case "parametric migration recovery" `Quick test_parametric_worker_migration
        ; Alcotest.test_case "wrong digest abort" `Quick test_parametric_wrong_digest_aborts
        ] )
    ]
;;
