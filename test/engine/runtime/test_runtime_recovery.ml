open Dio_runtime

module Demo = struct
  type state = int
  let id = "demo"
  let schema_version = 1
  let code_hash = "demo-rec-v1"
  let initial = 0
  let encode_state = string_of_int
  let decode_state = int_of_string
  let step s events = s + List.length events, [], Runtime_scheduler.wait [ "market" ]
end

let test_recovery_phases () =
  let t = Runtime_scheduler.create [ Runtime_scheduler.task_of_module (module Demo) ~epoch:1L ] in
  Runtime_scheduler.run_ready t;
  let target_sched = Runtime_scheduler.create [] in
  let events = ref [] in
  let target : Runtime_migration.target =
    { load =
        (fun snap ->
          events := `Load :: !events;
          match Runtime_scheduler.import_task target_sched (module Demo) ~frozen:true snap with
          | Ok _ -> Ok ()
          | Error e -> Error e)
    ; activate =
        (fun () ->
          events := `Activate :: !events;
          if Runtime_scheduler.thaw target_sched "demo" then Ok () else Error "not frozen")
    ; abort = (fun () -> events := `Abort :: !events)
    }
  in
  (match
     Runtime_migration.migrate_with_recovery
       ~task_id:"demo"
       ~new_epoch:2L
       ~source:t
       ~fence:(fun ~task_id:_ ~epoch:_ -> events := `Fence :: !events; Runtime_migration.Fence_advanced)
       ~reconcile:(fun ~epoch:_ -> events := `Reconcile :: !events; Ok ())
       ~warmup:(fun ~epoch:_ -> events := `Warmup :: !events; Ok ())
       ~target
   with
   | Runtime_migration.Committed { epoch = 2L; _ } -> ()
   | _ -> Alcotest.fail "expected commit");
  Alcotest.(check (list string))
    "ordering"
    [ "load"; "fence"; "reconcile"; "warmup"; "activate" ]
    (List.rev_map
       (function
         | `Load -> "load"
         | `Fence -> "fence"
         | `Reconcile -> "reconcile"
         | `Warmup -> "warmup"
         | `Activate -> "activate"
         | `Abort -> "abort")
       !events)
;;

let test_post_fence_failure_never_restores_source () =
  let t = Runtime_scheduler.create [ Runtime_scheduler.task_of_module (module Demo) ~epoch:1L ] in
  Runtime_scheduler.run_ready t;
  let target_sched = Runtime_scheduler.create [] in
  let aborted = ref false in
  let target : Runtime_migration.target =
    { load =
        (fun snap ->
          match Runtime_scheduler.import_task target_sched (module Demo) ~frozen:true snap with
          | Ok _ -> Ok ()
          | Error e -> Error e)
    ; activate = (fun () -> Ok ())
    ; abort = (fun () -> aborted := true)
    }
  in
  (match
     Runtime_migration.migrate_with_recovery
       ~task_id:"demo"
       ~new_epoch:2L
       ~source:t
       ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_advanced)
       ~reconcile:(fun ~epoch:_ -> Error "ambiguous order")
       ~warmup:(fun ~epoch:_ -> Ok ())
       ~target
   with
   | Runtime_migration.Needs_recovery { epoch = 2L; _ } -> ()
   | _ -> Alcotest.fail "expected needs recovery");
  Alcotest.(check bool) "target not aborted after fence" false !aborted;
  Alcotest.(check bool) "source remains frozen" true
    (Runtime_scheduler.phase_of t "demo" = Some Runtime_scheduler.Frozen)
;;

let () =
  Alcotest.run
    "runtime_recovery"
    [ ( "recovery"
      , [ Alcotest.test_case "phase ordering" `Quick test_recovery_phases
        ; Alcotest.test_case "post-fence failure" `Quick test_post_fence_failure_never_restores_source
        ] )
    ]
;;
