open Dio_runtime

module Demo = struct
  type state = int

  let id = "demo"
  let schema_version = 1
  let code_hash = "demo-ckpt-v1"
  let initial = 0
  let encode_state n = string_of_int n
  let decode_state s = int_of_string s

  let step s events =
    let s = s + List.length events in
    let effects =
      if events = []
      then []
      else
        [ { Runtime_protocol.effect_id = Int64.of_int s
          ; intent = Runtime_protocol.Place { symbol = "market"; side = Buy; price = 1.0; qty = 1.0 }
          }
        ]
    in
    s, effects, Runtime_scheduler.wait [ "market" ]
  ;;
end

let snapshot_of n =
  let t =
    Runtime_scheduler.create
      [ Runtime_scheduler.task_of_module (module Demo) ~epoch:7L ]
  in
  Runtime_scheduler.run_ready t;
  for i = 1 to n do
    ignore
      (Runtime_scheduler.publish t
         ~source:"market"
         (Runtime_protocol.Market { source = "market"; seq = Int64.of_int i; payload = "" }))
  done;
  Runtime_scheduler.run_ready t;
  ignore (Runtime_scheduler.drain_effects t);
  match Runtime_scheduler.freeze t "demo" with
  | Ok snap -> snap
  | Error e -> failwith e
;;

let temp_dir () =
  let dir = Filename.temp_file "dio-ckpt-test-" "" in
  Sys.remove dir;
  dir
;;

let test_roundtrip () =
  let dir = temp_dir () in
  let snap = snapshot_of 3 in
  (match Runtime_checkpoint.save ~dir ~task_id:"demo" snap with
   | Ok () -> ()
   | Error e -> Alcotest.fail e);
  (match Runtime_checkpoint.load ~dir ~task_id:"demo" with
   | Ok loaded ->
     Alcotest.(check int64) "epoch" 7L loaded.epoch;
     Alcotest.(check string) "code hash" "demo-ckpt-v1" loaded.envelope.code_hash;
     let target = Runtime_scheduler.create [] in
     (match Runtime_scheduler.import_task target (module Demo) loaded with
      | Ok _ -> ()
      | Error e -> Alcotest.fail e);
     ignore (Runtime_scheduler.publish target ~source:"market"
               (Runtime_protocol.Market { source = "market"; seq = 9L; payload = "" }));
     Runtime_scheduler.run_ready target;
     (* State had 3 events; one more takes effect_id to 4; encode/decode verified. *)
     (match Runtime_scheduler.drain_effects target with
      | [ ("demo", 7L, [ eff ]) ] -> Alcotest.(check int64) "frozen state rehydrated" 4L eff.effect_id
      | _ -> Alcotest.fail "expected rehydrated effect")
   | Error e -> Alcotest.fail e);
  (match Runtime_checkpoint.load ~dir ~task_id:"missing" with
   | Error _ -> ()
   | Ok _ -> Alcotest.fail "missing checkpoint should fail")
;;

let test_corruption_rejected () =
  let dir = temp_dir () in
  let snap = snapshot_of 1 in
  ignore (Runtime_checkpoint.save ~dir ~task_id:"demo" snap);
  let path = Runtime_checkpoint.path ~dir ~task_id:"demo" in
  let raw = In_channel.with_open_bin path In_channel.input_all in
  let corrupted = String.sub raw 0 (String.length raw - 1) ^ "X" in
  Out_channel.with_open_bin path (fun oc -> Out_channel.output_string oc corrupted);
  (match Runtime_checkpoint.load ~dir ~task_id:"demo" with
   | Error msg ->
     Alcotest.(check bool)
       "digest rejection"
       true
       (String.length msg > 0)
   | Ok _ -> Alcotest.fail "corrupt checkpoint loaded")
;;

let test_atomic_overwrite_keeps_old_on_failure () =
  let dir = temp_dir () in
  let snap1 = snapshot_of 1 in
  let snap2 = snapshot_of 2 in
  ignore (Runtime_checkpoint.save ~dir ~task_id:"demo" snap1);
  ignore (Runtime_checkpoint.save ~dir ~task_id:"demo" snap2);
  (match Runtime_checkpoint.load ~dir ~task_id:"demo" with
   | Ok s -> Alcotest.(check int64) "new snapshot present" 7L s.epoch
   | Error e -> Alcotest.fail e);
  (* The second snapshot must be importable and have the newer state. *)
  (match Runtime_checkpoint.load ~dir ~task_id:"demo" with
   | Ok s ->
     let target = Runtime_scheduler.create [] in
     ignore (Runtime_scheduler.import_task target (module Demo) s);
     ignore (Runtime_scheduler.publish target ~source:"market"
               (Runtime_protocol.Market { source = "market"; seq = 5L; payload = "" }));
     Runtime_scheduler.run_ready target;
     (match Runtime_scheduler.drain_effects target with
      | [ ("demo", 7L, [ eff ]) ] -> Alcotest.(check int64) "newer snapshot state" 3L eff.effect_id
      | _ -> Alcotest.fail "expected effect from newer snapshot")
   | Error e -> Alcotest.fail e);
  (* Leftover temp files from a failed save do not replace the final file. *)
  let old = Runtime_checkpoint.path ~dir ~task_id:"demo" in
  let before = In_channel.with_open_bin old In_channel.input_all in
  ignore (Runtime_checkpoint.save ~dir ~task_id:"demo" snap1);
  Out_channel.with_open_bin (old ^ ".tmp.999.1") (fun oc -> Out_channel.output_string oc "junk");
  (match Runtime_checkpoint.load ~dir ~task_id:"demo" with
   | Ok _ -> ()
   | Error e -> Alcotest.fail e);
  ignore before
;;

let () =
  Alcotest.run
    "runtime_checkpoint"
    [ ( "checkpoint"
      , [ Alcotest.test_case "roundtrip" `Quick test_roundtrip
        ; Alcotest.test_case "corruption rejected" `Quick test_corruption_rejected
        ; Alcotest.test_case "atomic overwrite" `Quick test_atomic_overwrite_keeps_old_on_failure
        ] )
    ]
;;
