open Dio_runtime
open Dio_asset_runtime

let config () =
  { (Asset_types.default_config
       ~exchange:"hyperliquid"
       ~symbol:"BTC/USD"
       ~base_asset:"BTC"
       ~quote_asset:"USD")
    with
    qty = 0.02
  ; grid_interval_pct = 1.0
  ; price_increment = 0.01
  ; min_notional = 1.0
    }
;;

let test_scripted_fills () =
  let c = config () in
  let prices = [ 100.0; 98.5; 102.5; 97.0; 103.5; 96.0 ] in
  let res =
    Asset_sim.run_task
      ~config:c
      ~prices
      ~initial_base:0.0
      ~initial_quote:1000.0
      ()
  in
  Alcotest.(check bool) "deterministic fills occurred" true (res.venue_fills > 0);
  Alcotest.(check bool) "state invariant" true (Asset_types.invariant res.state);
  let res2 =
    Asset_sim.run_task
      ~config:c
      ~prices
      ~initial_base:0.0
      ~initial_quote:1000.0
      ()
  in
  let effect_keys (r : Asset_sim.result) =
    List.map
      (fun (s : Asset_sim.step) ->
        List.map
          (fun (e : Runtime_protocol.effect) ->
            Runtime_protocol.encode_intent
              { task_id = ""; effect_id = 0L; owner_epoch = 0L; kind = e.intent })
          s.effects)
      r.Asset_sim.steps
  in
  Alcotest.(check (list (list string)))
    "deterministic replay"
    (effect_keys res)
    (effect_keys res2)
;;

let () =
  Alcotest.run
    "asset_sim"
    [ ( "sim"
      , [ Alcotest.test_case "scripted execution fills" `Quick test_scripted_fills ] )
    ]
;;
