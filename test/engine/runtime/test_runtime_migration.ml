open Dio_runtime
open Runtime_protocol

module Demo = struct
  type state = { count : int; last : string option }

  let id = "demo"
  let schema_version = 1
  let code_hash = "demo-v1"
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
        [ { effect_id = Int64.of_int count
          ; intent = Cancel { symbol = name; order_id = "none" }
          }
        ]
    in
    { count; last }, effects, Runtime_scheduler.wait [ "market" ]
  ;;
end

module Wrong = struct
  include Demo

  let code_hash = "demo-v2"
end

let event seq = Market { source = "market"; seq; payload = "" }

let source_with_one_event () =
  let t =
    Runtime_scheduler.create
      [ Runtime_scheduler.task_of_module (module Demo) ~epoch:1L ]
  in
  Runtime_scheduler.run_ready t;
  ignore (Runtime_scheduler.publish t ~source:"market" (event 1L));
  Runtime_scheduler.run_ready t;
  ignore (Runtime_scheduler.drain_effects t);
  t
;;

let target_handles (module M : Runtime_scheduler.TASK) =
  let target = Runtime_scheduler.create [] in
  let target_t = target in
  let loaded = ref false in
  let active = ref false in
  let target =
    { Runtime_migration.load =
        (fun snap ->
          match Runtime_scheduler.import_task target (module M) ~frozen:true snap with
          | Ok _ ->
            loaded := true;
            Ok ()
          | Error e -> Error e)
    ; activate =
        (fun () ->
          if not !loaded
          then Error "activate before load"
          else if Runtime_scheduler.thaw target M.id
          then (
            active := true;
            Ok ())
          else Error "task not frozen on target")
    ; abort =
        (fun () ->
          ignore (Runtime_scheduler.remove_task target M.id);
          loaded := false)
    }
  in
  target, target_t, loaded, active
;;

let test_commit () =
  let source = source_with_one_event () in
  let target, target_t, _, _ = target_handles (module Demo) in
  let fenced = ref None in
  let outcome =
    Runtime_migration.migrate
      ~task_id:"demo"
      ~new_epoch:2L
      ~source
      ~fence:(fun ~task_id:_ ~epoch ->
        fenced := Some epoch;
        Runtime_migration.Fence_advanced)
      ~target
  in
  (match outcome with
   | Committed { epoch; _ } -> Alcotest.(check int64) "committed epoch" 2L epoch
   | _ -> Alcotest.fail "expected commit");
  Alcotest.(check (option int64)) "fence advanced" (Some 2L) !fenced;
  Alcotest.(check bool)
    "source task removed"
    true
    (Runtime_scheduler.phase_of source "demo" = None);
  ignore (Runtime_scheduler.publish target_t ~source:"market" (event 2L));
  Runtime_scheduler.run_ready target_t;
  (match Runtime_scheduler.drain_effects target_t with
   | [ ("demo", 2L, [ eff ]) ] ->
     Alcotest.(check int64) "continued effect id" 2L eff.effect_id;
     (match eff.intent with
      | Cancel { symbol; _ } -> Alcotest.(check string) "continued state" "market:2" symbol
      | _ -> Alcotest.fail "expected cancel")
   | _ -> Alcotest.fail "expected migrated task effect");
  ignore target_t
;;

let test_load_failure_restores_source () =
  let source = source_with_one_event () in
  let target, target_t, _, _ = target_handles (module Wrong) in
  let fence_called = ref false in
  let outcome =
    Runtime_migration.migrate
      ~task_id:"demo"
      ~new_epoch:2L
      ~source
      ~fence:(fun ~task_id:_ ~epoch:_ ->
        fence_called := true;
        Runtime_migration.Fence_advanced)
      ~target
  in
  (match outcome with
   | Aborted { source_restored = true; _ } -> ()
   | _ -> Alcotest.fail "expected abort");
  Alcotest.(check bool) "fence not called" false !fence_called;
  ignore (Runtime_scheduler.publish source ~source:"market" (event 3L));
  Runtime_scheduler.run_ready source;
  Alcotest.(check int) "source resumed" 1 (List.length (Runtime_scheduler.drain_effects source));
  ignore target_t
;;

let test_fence_failure_restores_source () =
  let source = source_with_one_event () in
  let target, target_t, loaded, active = target_handles (module Demo) in
  let outcome =
    Runtime_migration.migrate
      ~task_id:"demo"
      ~new_epoch:2L
      ~source
      ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_failed "stale fence")
      ~target
  in
  (match outcome with
   | Aborted { source_restored = true; _ } -> ()
   | _ -> Alcotest.fail "expected abort");
  Alcotest.(check bool) "target load undone" false !loaded;
  Alcotest.(check bool) "target never active" false !active;
  ignore (Runtime_scheduler.publish source ~source:"market" (event 4L));
  Runtime_scheduler.run_ready source;
  Alcotest.(check int) "source resumed" 1 (List.length (Runtime_scheduler.drain_effects source));
  ignore target_t
;;

let test_activation_failure_needs_recovery () =
  let source = source_with_one_event () in
  let target, target_t, _, _ = target_handles (module Demo) in
  let target = { target with Runtime_migration.activate = (fun () -> Error "target crashed") } in
  let outcome =
    Runtime_migration.migrate
      ~task_id:"demo"
      ~new_epoch:2L
      ~source
      ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_advanced)
      ~target
  in
  (match outcome with
   | Needs_recovery { epoch = 2L; _ } -> ()
   | _ -> Alcotest.fail "expected Needs_recovery");
  (match Runtime_scheduler.phase_of source "demo" with
   | Some Runtime_scheduler.Frozen -> ()
   | _ -> Alcotest.fail "source must stay frozen after fence advance");
  ignore target_t
;;

let test_unknown_fence_leaves_both_frozen () =
  let source = source_with_one_event () in
  let target, target_t, loaded, active = target_handles (module Demo) in
  let outcome =
    Runtime_migration.migrate
      ~task_id:"demo"
      ~new_epoch:2L
      ~source
      ~fence:(fun ~task_id:_ ~epoch:_ -> Runtime_migration.Fence_unknown "coordinator lost")
      ~target
  in
  (match outcome with
   | Needs_recovery { epoch = 2L; _ } -> ()
   | _ -> Alcotest.fail "expected Needs_recovery");
  Alcotest.(check bool) "target loaded inactive" true !loaded;
  Alcotest.(check bool) "target not active" false !active;
  (match Runtime_scheduler.phase_of source "demo" with
   | Some Runtime_scheduler.Frozen -> ()
   | _ -> Alcotest.fail "source frozen");
  ignore target_t
;;

let ()
  =
  Alcotest.run
    "runtime_migration"
    [ ( "migration"
      , [ Alcotest.test_case "commit" `Quick test_commit
        ; Alcotest.test_case "load failure" `Quick test_load_failure_restores_source
        ; Alcotest.test_case "fence failure" `Quick test_fence_failure_restores_source
        ; Alcotest.test_case "activation failure" `Quick test_activation_failure_needs_recovery
        ; Alcotest.test_case "unknown fence" `Quick test_unknown_fence_leaves_both_frozen
        ] )
    ]
;;
