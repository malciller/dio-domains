open Dio_engine
open Dio_asset_runtime
module Trace = Dio_strategies.Strategy_trace

let fixture_tc ~exchange ~symbol ~strategy : Config.trading_config =
  { Config.exchange
  ; symbol
  ; qty = "1"
  ; grid_interval = 1.0, 1.0
  ; sell_mult = "1.0"
  ; min_usd_balance = None
  ; max_exposure = None
  ; strategy
  ; maker_fee = None
  ; taker_fee = None
  ; testnet = false
  ; hedge = false
  ; accumulation_buffer = 0.01, 0.01
  ; data_feed = None
  ; base_accumulation = true
  ; sell_levels = true
  ; cpu_priority = 0
  }
;;

let fixture_path name =
  Filename.concat "fixtures/asset_golden" name
;;

let run_fixture ~expect_emitted ~exchange ~symbol ~strategy name =
  let path = fixture_path name in
  let golden = Trace.load path in
  let tc = fixture_tc ~exchange ~symbol ~strategy in
  let emitted_golden = Trace.emitted_only golden in
  let count_emitted (t : Trace.t) =
    List.fold_left
      (fun acc (c : Trace.cycle) ->
        acc
        + List.fold_left
            (fun n -> function
              | Trace.Emitted _ -> n + 1
              | _ -> n)
            0
            c.Trace.c_obs)
      0
      t
  in
  if expect_emitted
  then
    Alcotest.(check bool)
      (name ^ " golden decisions non-empty")
      true
      (count_emitted emitted_golden > 0);
  let plain = Golden_replay.replay_with ~tc golden in
  (match Trace.compare emitted_golden plain.trace with
   | None -> ()
   | Some msg -> Alcotest.fail (name ^ " golden divergence: " ^ msg));
  Alcotest.(check int)
    (name ^ " cycle count")
    (List.length golden)
    (List.length plain.trace);
  let again = Golden_replay.replay_with ~tc golden in
  (match Trace.compare plain.trace again.trace with
   | None -> ()
   | Some msg -> Alcotest.fail (name ^ " non-deterministic replay: " ^ msg));
  Alcotest.(check string)
    (name ^ " deterministic final state")
    (Asset_codec.encode plain.final_state)
    (Asset_codec.encode again.final_state);
  let restarted =
    Golden_replay.replay_with
      ~restart_every:2
      ~reconnect_every:3
      ~tc
      golden
  in
  (match Trace.compare emitted_golden restarted.trace with
   | None -> ()
   | Some msg ->
     Alcotest.fail (name ^ " restart/reconnect golden divergence: " ^ msg));
  Alcotest.(check bool)
    (name ^ " restart/reconnect invariant")
    true
    (Asset_types.invariant restarted.final_state)
;;

let test_hyperliquid_grid_golden () =
  run_fixture
    ~expect_emitted:true
    ~exchange:"hyperliquid"
    ~symbol:"BTC/USDC"
    ~strategy:"jacobs_ladder"
    "hyperliquid_BTC_USDC.run1.json"
;;

let test_alpaca_grid_golden () =
  List.iter
    (fun (symbol, strategy, file) ->
      run_fixture
        ~expect_emitted:true
        ~exchange:"alpaca"
        ~symbol
        ~strategy
        file)
    [ "BOTZ", "jacobs_ladder", "alpaca_BOTZ.run1.json"
    ; "LIT", "jacobs_ladder", "alpaca_LIT.run1.json"
    ; "REMX", "jacobs_ladder", "alpaca_REMX.run1.json"
    ]
;;

let test_kraken_grid_golden () =
  run_fixture
    ~expect_emitted:false
    ~exchange:"kraken"
    ~symbol:"XMR/USD"
    ~strategy:"jacobs_ladder"
    "kraken_XMR_USD.run1.json"
;;

let () =
  Alcotest.run
    "asset_golden"
    [ ( "golden"
      , [ Alcotest.test_case "hyperliquid BTC/USDC frozen trace" `Quick
            test_hyperliquid_grid_golden
        ; Alcotest.test_case "alpaca BOTZ/LIT/REMX frozen traces" `Quick
            test_alpaca_grid_golden
        ; Alcotest.test_case "kraken XMR/USD frozen trace" `Quick
            test_kraken_grid_golden
        ] )
    ]
;;
