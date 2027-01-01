open Dio_runtime
open Runtime_protocol

module Demo = struct
  type state =
    { count : int
    ; handled : string list
    }

  let id = "demo"
  let schema_version = 1
  let code_hash = "demo-v1"
  let initial = { count = 0; handled = [] }

  let encode_state s =
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u32 w s.count;
    Runtime_codec.write_u32 w (List.length s.handled);
    List.iter (Runtime_codec.write_string w) s.handled;
    Runtime_codec.contents w

  let decode_state raw =
    let r = Runtime_codec.reader raw in
    let count = Runtime_codec.read_u32 r in
    let n = Runtime_codec.read_u32 r in
    let handled = List.init n (fun _ -> Runtime_codec.read_string r) in
    Runtime_codec.finish r;
    { count; handled }

  let step s events =
    let names =
      List.filter_map
        (function
          | Market { source; seq; _ } -> Some (Printf.sprintf "%s:%Ld" source seq)
          | Order _ -> Some "order"
          | Timer _ -> Some "timer"
          | Control c -> Some ("control:" ^ c))
        events
    in
    let count = s.count + List.length events in
    let effects =
      if events = []
      then []
      else
        List.map
          (fun name ->
            { effect_id = Int64.of_int count
            ; intent =
                Place
                  { symbol = name
                  ; side = Buy
                  ; price = 100.0
                  ; qty = 1.0
                  }
            })
          names
    in
    let wait =
      match names with
      | "timer" :: _ -> Runtime_scheduler.wait [ "market" ] ~deadline_ns:2000L
      | _ -> Runtime_scheduler.wait ~deadline_ns:1000L [ "market" ]
    in
    { count; handled = List.rev_append names s.handled }, effects, wait
  ;;
end

module Bad = struct
  type state = unit

  let id = "bad"
  let schema_version = 1
  let code_hash = "bad-v1"
  let initial = ()
  let encode_state () = ""
  let decode_state _ = ()
  let step () _ = failwith "boom"
end

let market seq =
  Market { source = "market"; seq; payload = "p" }
;;

let make_scheduler () =
  let t =
    Runtime_scheduler.create
      [ Runtime_scheduler.task_of_module (module Demo) ~epoch:1L ]
  in
  Runtime_scheduler.run_ready t;
  t
;;

let test_explicit_step () =
  let t = make_scheduler () in
  let effects = Runtime_scheduler.drain_effects t in
  Alcotest.(check int) "no effects on initial step" 0 (List.length effects);
  Alcotest.(check int)
    "one source subscriber"
    1
    (Runtime_scheduler.publish t ~source:"market" (market 1L));
  Runtime_scheduler.run_ready t;
  match Runtime_scheduler.drain_effects t with
  | [ ("demo", 1L, [ eff ]) ] ->
    Alcotest.(check int64) "effect id" 1L eff.effect_id;
    (match eff.intent with
     | Place { symbol; _ } -> Alcotest.(check string) "effect symbol" "market:1" symbol
     | _ -> Alcotest.fail "expected place")
  | _ -> Alcotest.fail "expected one effect"
;;

let test_timer () =
  let t = make_scheduler () in
  ignore (Runtime_scheduler.publish t ~source:"market" (market 1L));
  Runtime_scheduler.run_ready t;
  ignore (Runtime_scheduler.drain_effects t);
  Runtime_scheduler.advance_to t ~now_ns:999L;
  Alcotest.(check int) "not due yet" 0 (List.length (Runtime_scheduler.drain_effects t));
  Runtime_scheduler.advance_to t ~now_ns:1000L;
  match Runtime_scheduler.drain_effects t with
  | [ ("demo", 1L, [ eff ]) ] ->
    (match eff.intent with
     | Place { symbol; _ } -> Alcotest.(check string) "timer event" "timer" symbol
     | _ -> Alcotest.fail "expected effect")
  | _ -> Alcotest.fail "expected timer effect"
;;

let test_freeze_export_import () =
  let source = make_scheduler () in
  ignore (Runtime_scheduler.publish source ~source:"market" (market 1L));
  Runtime_scheduler.run_ready source;
  ignore (Runtime_scheduler.drain_effects source);
  let snap =
    match Runtime_scheduler.freeze source "demo" with
    | Ok snap -> snap
    | Error e -> Alcotest.fail e
  in
  Alcotest.(check int) "frozen publishes do not wake" 0
    (Runtime_scheduler.publish source ~source:"market" (market 2L));
  let target = Runtime_scheduler.create [] in
  (match Runtime_scheduler.import_task target (module Demo) snap with
   | Ok id -> Alcotest.(check string) "imported id" "demo" id
   | Error e -> Alcotest.fail e);
  Alcotest.(check bool)
    "bad version rejected"
    true
    (match Runtime_scheduler.import_task target (module Demo) snap with
     | Ok _ -> false
     | Error _ -> true);
  ignore (Runtime_scheduler.publish target ~source:"market" (market 3L));
  Runtime_scheduler.run_ready target;
  (match Runtime_scheduler.drain_effects target with
   | [ ("demo", 1L, [ eff ]) ] ->
     (match eff.intent with
      | Place { symbol; _ } -> Alcotest.(check string) "continued from snapshot" "market:3" symbol
      | _ -> Alcotest.fail "expected place")
   | _ -> Alcotest.fail "expected effect from imported task");
  Alcotest.(check bool)
    "source thaw works"
    true
    (Runtime_scheduler.thaw source "demo")
;;

let test_failure_isolation () =
  let t =
    Runtime_scheduler.create
      [ Runtime_scheduler.task_of_module (module Demo) ~epoch:1L
      ; Runtime_scheduler.task_of_module (module Bad) ~epoch:1L
      ]
  in
  Runtime_scheduler.run_ready t;
  let failures = Runtime_scheduler.drain_failures t in
  Alcotest.(check int) "one failure" 1 (List.length failures);
  (match Runtime_scheduler.phase_of t "bad" with
   | Some (Failed _) -> ()
   | _ -> Alcotest.fail "bad task should be failed");
  ignore (Runtime_scheduler.publish t ~source:"market" (market 7L));
  Runtime_scheduler.run_ready t;
  Alcotest.(check int) "healthy task still runs" 1
    (List.length (Runtime_scheduler.drain_effects t))
;;

let () =
  Alcotest.run
    "runtime_scheduler"
    [ ( "scheduler"
      , [ Alcotest.test_case "explicit step" `Quick test_explicit_step
        ; Alcotest.test_case "timer" `Quick test_timer
        ; Alcotest.test_case "freeze/export/import" `Quick test_freeze_export_import
        ; Alcotest.test_case "failure isolation" `Quick test_failure_isolation
        ] )
    ]
;;
