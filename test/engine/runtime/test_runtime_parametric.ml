open Dio_runtime
open Runtime_protocol

module P = struct
  type config = { name : string }
  type state = { count : int; name : string }

  let code_hash = "parametric-v1"
  let schema_version = 1
  let config_digest (c : config) = Digest.to_hex (Digest.string c.name)
  let initial ~id (c : config) = { count = 0; name = c.name ^ ":" ^ id }

  let encode_state s =
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u32 w s.count;
    Runtime_codec.write_string w s.name;
    Runtime_codec.contents w

  let decode_state ~id:_ _config raw =
    let r = Runtime_codec.reader raw in
    let count = Runtime_codec.read_u32 r in
    let name = Runtime_codec.read_string r in
    Runtime_codec.finish r;
    { count; name }

  let step ~id:_ _c s events =
    let count = s.count + List.length events in
    let effects =
      if events = []
      then []
      else
        [ { effect_id = Int64.of_int count
          ; intent = Place { symbol = s.name; side = Buy; price = 100.0; qty = 1.0 }
          }
        ]
    in
    { s with count }, effects, Runtime_scheduler.wait [ "market" ]
end

let market seq = Market { source = "market"; seq; payload = "" }

let test_parametric_roundtrip () =
  let c : P.config = { name = "BTC" } in
  let src =
    Runtime_scheduler.create
      [ Runtime_scheduler.task_of_parametric (module P) ~id:"btc" ~config:c ~epoch:1L ]
  in
  Runtime_scheduler.run_ready src;
  ignore (Runtime_scheduler.publish src ~source:"market" (market 1L));
  Runtime_scheduler.run_ready src;
  ignore (Runtime_scheduler.drain_effects src);
  let snap =
    match Runtime_scheduler.freeze src "btc" with
    | Ok s -> s
    | Error e -> Alcotest.fail e
  in
  Alcotest.(check string) "snapshot task id" "btc" snap.task_id;
  Alcotest.(check string) "snapshot digest" (P.config_digest c) snap.config_digest;
  let target = Runtime_scheduler.create [] in
  (match
     Runtime_scheduler.import_parametric_task target (module P) ~id:"btc" ~config:c snap
   with
   | Ok id -> Alcotest.(check string) "imported" "btc" id
   | Error e -> Alcotest.fail e);
  ignore (Runtime_scheduler.publish target ~source:"market" (market 2L));
  Runtime_scheduler.run_ready target;
  (match Runtime_scheduler.drain_effects target with
   | [ ("btc", 1L, [ eff ]) ] ->
     (match eff.intent with
      | Place { symbol; _ } -> Alcotest.(check string) "continued" "BTC:btc" symbol
      | _ -> Alcotest.fail "expected place")
   | _ -> Alcotest.fail "expected effect");
  let wrong = Runtime_scheduler.create [] in
  (match
     Runtime_scheduler.import_parametric_task wrong (module P) ~id:"btc" ~config:{ name = "ETH" } snap
   with
   | Error msg -> Alcotest.(check bool) "digest rejected" true (String.length msg > 0)
   | Ok _ -> Alcotest.fail "wrong config accepted")
;;

let test_next_deadline_and_budget () =
  let c : P.config = { name = "BTC" } in
  let t =
    Runtime_scheduler.create
      [ Runtime_scheduler.task_of_parametric (module P) ~id:"btc" ~config:c ~epoch:1L ]
  in
  Runtime_scheduler.run_ready t;
  Alcotest.(check (option int64)) "no deadline" None (Runtime_scheduler.next_deadline t)
;;

module Big = struct
  type state = string
  let id = "big"
  let schema_version = 1
  let code_hash = "big-v1"
  let initial = String.make (Runtime_scheduler.max_snapshot_bytes + 1) 'x'
  let encode_state s = s
  let decode_state s = s
  let step s _ = s, [], Runtime_scheduler.wait [ "market" ]
end

let test_snapshot_budget () =
  let t = Runtime_scheduler.create [ Runtime_scheduler.task_of_module (module Big) ~epoch:1L ] in
  Runtime_scheduler.run_ready t;
  (match Runtime_scheduler.freeze t "big" with
   | Error msg -> Alcotest.(check bool) "budget error" true (String.length msg > 0)
   | Ok _ -> Alcotest.fail "oversized snapshot allowed");
  (match Runtime_scheduler.phase_of t "big" with
   | Some Runtime_scheduler.Waiting -> ()
   | _ -> Alcotest.fail "failed export must restore waiting phase")
;;

let () =
  Alcotest.run
    "runtime_parametric"
    [ ( "parametric"
      , [ Alcotest.test_case "roundtrip and digest" `Quick test_parametric_roundtrip
        ; Alcotest.test_case "deadline" `Quick test_next_deadline_and_budget
        ; Alcotest.test_case "snapshot budget" `Quick test_snapshot_budget
        ] )
    ]
;;
