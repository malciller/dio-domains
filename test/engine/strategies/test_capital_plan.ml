open Dio_strategies

let approx a b = Float.abs (a -. b) < 1e-9

let slot ~symbol ~priority ~need_quote ~resting_buy =
  Strategy_capital_plan.{ symbol; priority; need_quote; resting_buy }
;;

let publish_three () =
  Strategy_capital_plan.publish
    ~exchange:"testvenue"
    [ slot ~symbol:"AAA" ~priority:0 ~need_quote:10.0 ~resting_buy:false
    ; slot ~symbol:"BBB" ~priority:1 ~need_quote:5.0 ~resting_buy:true
    ; slot ~symbol:"CCC" ~priority:2 ~need_quote:7.0 ~resting_buy:false
    ]
;;

let test_threshold_skips_resting_senior () =
  publish_three ();
  match
    Strategy_capital_plan.resume ~exchange:"testvenue" ~symbol:"CCC" ~own_need:7.0
  with
  | None -> Alcotest.fail "expected a plan entry for CCC"
  | Some r ->
    Alcotest.(check int) "rank" 3 r.rank;
    Alcotest.(check int) "total" 3 r.total;
    Alcotest.(check bool)
      "senior need plus own, resting excluded"
      true
      (approx r.threshold 17.0);
    Alcotest.(check int) "ahead count" 2 (List.length r.ahead)
;;

let test_senior_rank () =
  publish_three ();
  match
    Strategy_capital_plan.resume ~exchange:"testvenue" ~symbol:"AAA" ~own_need:10.0
  with
  | None -> Alcotest.fail "expected a plan entry for AAA"
  | Some r ->
    Alcotest.(check int) "first rank" 1 r.rank;
    Alcotest.(check bool) "no seniors" true (r.ahead = []);
    Alcotest.(check bool) "only own need" true (approx r.threshold 10.0)
;;

let test_unknown_symbol () =
  publish_three ();
  Alcotest.(check bool)
    "unknown symbol has no threshold"
    true
    (Strategy_capital_plan.resume ~exchange:"testvenue" ~symbol:"ZZZ" ~own_need:1.0 = None)
;;

let test_no_plan () =
  Alcotest.(check bool)
    "unpublished venue has no threshold"
    true
    (Strategy_capital_plan.resume ~exchange:"never-published" ~symbol:"AAA" ~own_need:1.0
     = None)
;;

let test_overlay_required_hook () =
  Strategy_capital_plan.set_overlay_required (fun exchange ->
    if String.equal exchange "testvenue" then 42.0 else Float.nan);
  Alcotest.(check bool)
    "registered requirement"
    true
    (Float.equal (Strategy_capital_plan.overlay_required ~exchange:"testvenue") 42.0);
  Alcotest.(check bool)
    "unknown venue"
    true
    (Float.is_nan (Strategy_capital_plan.overlay_required ~exchange:"other"))
;;

let test_overlay_release_hook () =
  Alcotest.(check bool)
    "unregistered release has no price"
    true
    (Strategy_capital_plan.overlay_release ~exchange:"none" ~budget:10.0 = None);
  Strategy_capital_plan.set_overlay_release (fun exchange budget ->
    if String.equal exchange "testvenue" && Float.equal budget 10.0
    then Some ("HYPE", 50.0)
    else None);
  Alcotest.(check bool)
    "registered release price"
    true
    (Strategy_capital_plan.overlay_release ~exchange:"testvenue" ~budget:10.0
     = Some ("HYPE", 50.0))
;;

let test_funding_atomic_shared () =
  let a = Strategy_capital_plan.funding_atomic ~exchange:"testvenue" ~symbol:"AAA" in
  Alcotest.(check bool) "defaults to not-proven-unfunded" true (Atomic.get a);
  Strategy_capital_plan.publish_funded a false;
  Alcotest.(check bool)
    "publish is visible to the reader"
    false
    (Atomic.get
       (Strategy_capital_plan.funding_atomic ~exchange:"testvenue" ~symbol:"AAA"));
  let b = Strategy_capital_plan.funding_atomic ~exchange:"testvenue" ~symbol:"BBB" in
  Alcotest.(check bool) "keys are independent" true (Atomic.get b)
;;

let () =
  Alcotest.run
    "capital_plan"
    [ ( "resume"
      , [ Alcotest.test_case
            "resting senior excluded"
            `Quick
            test_threshold_skips_resting_senior
        ; Alcotest.test_case "first rank" `Quick test_senior_rank
        ; Alcotest.test_case "unknown symbol" `Quick test_unknown_symbol
        ; Alcotest.test_case "no plan" `Quick test_no_plan
        ; Alcotest.test_case "overlay requirement hook" `Quick test_overlay_required_hook
        ; Alcotest.test_case "overlay release hook" `Quick test_overlay_release_hook
        ; Alcotest.test_case "funding atomic" `Quick test_funding_atomic_shared
        ] )
    ]
;;
