open Dio_runtime
open Dio_asset_runtime
open Runtime_protocol

let config () =
  { (Asset_types.default_config
       ~exchange:"hyperliquid"
       ~symbol:"BTC/USD"
       ~base_asset:"BTC"
       ~quote_asset:"USD")
    with
    qty = 0.02
  ; min_notional = 1.0
    }
;;

let test_canonical_compare () =
  let c = config () in
  let s = Asset_types.initial ~id:"btc" c in
  let book =
    Asset_events.book_event ~source:"market" ~seq:1L
      { Asset_events.bid = 100.0; ask = 100.1; bid_qty = 1.0; ask_qty = 1.0; ts_ns = 1_000L }
  in
  let bal =
    Asset_events.balance_event ~source:"account" ~seq:1L
      { Asset_events.base = 0.0; quote = 1000.0; ts_ns = 1_000L }
  in
  let _, effects, _ = Asset_decide.step s c [ book; bal ] in
  (match Asset_parity.compare_effects ~step:0 ~expected:effects ~actual:effects with
   | Ok () -> ()
   | Error d -> Alcotest.fail (Asset_parity.format_divergence d));
  let wrong =
    List.map
      (fun (e : effect) ->
        { e with
          intent =
            (match e.intent with
             | Place p -> Place { p with price = p.price +. 1.0 }
             | other -> other)
        })
      effects
  in
  (match Asset_parity.compare_effects ~step:1 ~expected:effects ~actual:wrong with
   | Error d ->
     Alcotest.(check int) "divergence step" 1 d.step;
     Alcotest.(check bool) "expected differs" true (d.expected <> d.actual)
   | Ok () -> Alcotest.fail "expected divergence")
;;

let () =
  Alcotest.run
    "asset_parity"
    [ ( "parity"
      , [ Alcotest.test_case "canonical comparison detects divergence" `Quick
            test_canonical_compare
        ] )
    ]
;;
