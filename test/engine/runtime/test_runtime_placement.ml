open Dio_runtime
open Runtime_placement

let lanes =
  [ { id = "lane-e"; mode = Exclusive; capacity = 1.0 }
  ; { id = "lane-a"; mode = Shared; capacity = 1.0 }
  ; { id = "lane-b"; mode = Shared; capacity = 1.0 }
  ]
;;

let task ?(exclusive = false) ?(no_migrate = false) id duty =
  { id; exclusive; duty; no_migrate }
;;

let test_plan_deterministic () =
  let tasks =
    [ task "hot" 0.2 ~exclusive:true
    ; task "s1" 0.4
    ; task "s2" 0.3
    ; task "s3" 0.25
    ]
  in
  match plan ~lanes ~tasks with
  | Error e -> Alcotest.fail e
  | Ok p ->
    Alcotest.(check (list (pair string string)))
      "assignment"
      [ "hot", "lane-e"; "s1", "lane-a"; "s2", "lane-b"; "s3", "lane-b" ]
      p.assignment;
    Alcotest.(check int) "no warnings" 0 (List.length p.warnings)
;;

let test_plan_errors_and_warning () =
  (match
     plan
       ~lanes:[ { id = "shared"; mode = Shared; capacity = 1.0 } ]
       ~tasks:[ task "x" 0.1 ~exclusive:true ]
   with
   | Error _ -> ()
   | Ok _ -> Alcotest.fail "exclusive task without exclusive lane should fail");
  (match
     plan
       ~lanes:[ { id = "excl"; mode = Exclusive; capacity = 1.0 } ]
       ~tasks:[ task "x" 0.1 ]
   with
   | Error _ -> ()
   | Ok _ -> Alcotest.fail "shared task without shared lane should fail");
  (match
     plan
       ~lanes:[ { id = "s"; mode = Shared; capacity = 0.3 } ]
       ~tasks:[ task "a" 0.2; task "b" 0.2 ]
   with
   | Error e -> Alcotest.fail e
   | Ok p -> Alcotest.(check int) "overload warning" 1 (List.length p.warnings))
;;

let test_suggest_moves_hysteresis_cooldown () =
  let policy =
    { hysteresis = 0.05
    ; cooldown_s = 60.0
    ; max_migrations_per_tick = 2
    ; high_water = 0.8
    }
  in
  let tasks = [ task "a" 0.6; task "b" 0.3; task "c" 0.0 ~no_migrate:true ] in
  let current = [ "a", "lane-a"; "b", "lane-a"; "c", "lane-b" ] in
  let moves = suggest_moves policy ~lanes ~tasks ~current ~last_moved:[] ~now_s:1000.0 in
  (match moves with
   | [ m ] ->
     Alcotest.(check string) "moves smaller task" "b" m.task_id;
     Alcotest.(check string) "from overloaded" "lane-a" m.from_lane;
     Alcotest.(check string) "to underloaded" "lane-b" m.to_lane;
     Alcotest.(check bool) "positive gain" true (m.projected_gain > 0.0)
   | _ -> Alcotest.fail "expected one move");
  let cooldown =
    suggest_moves policy ~lanes ~tasks ~current ~last_moved:[ "b", 990.0 ] ~now_s:1000.0
  in
  Alcotest.(check int) "cooldown suppresses move" 0 (List.length cooldown);
  let tasks_no_migrate =
    [ task "a" 0.6 ~no_migrate:true; task "b" 0.3 ~no_migrate:true ]
  in
  let none =
    suggest_moves policy ~lanes ~tasks:tasks_no_migrate ~current:[ "a", "lane-a"; "b", "lane-a" ]
      ~last_moved:[] ~now_s:1000.0
  in
  Alcotest.(check int) "no_migrate respected" 0 (List.length none)
;;

let () =
  Alcotest.run
    "runtime_placement"
    [ ( "placement"
      , [ Alcotest.test_case "deterministic plan" `Quick test_plan_deterministic
        ; Alcotest.test_case "errors and overload warning" `Quick test_plan_errors_and_warning
        ; Alcotest.test_case "rebalance policy" `Quick test_suggest_moves_hysteresis_cooldown
        ] )
    ]
;;
