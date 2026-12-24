let test_get_balance_unknown () =
  let bal = Lighter.Balances.get_balance "TOTALLY_UNKNOWN_LIGHTER" in
  Alcotest.(check (float 0.000001)) "unknown is 0" 0.0 bal
;;

let test_has_balance_data_initially_false () =
  let has = Lighter.Balances.has_balance_data "BALCHECK_LIGHTER" in
  Alcotest.(check bool) "no data initially" false has
;;

let test_process_asset_balances () =
  (* account_all_assets format: assets maps asset_id -> balance object. *)
  let json =
    `Assoc
      [ "type", `String "update/account_all_assets"
      ; ( "account_all"
        , `Assoc
            [ ( "assets"
              , `Assoc
                  [ "0", `Assoc [ "symbol", `String "ETH"; "balance", `String "5.25" ]
                  ; "1", `Assoc [ "symbol", `String "WBTC"; "balance", `String "0.1" ]
                  ] )
            ] )
      ]
  in
  Lighter.Balances.process_market_data json;
  let eth_bal = Lighter.Balances.get_balance "ETH" in
  Alcotest.(check (float 0.000001)) "ETH balance" 5.25 eth_bal;
  let wbtc_bal = Lighter.Balances.get_balance "WBTC" in
  Alcotest.(check (float 0.000001)) "WBTC balance" 0.1 wbtc_bal
;;

let test_usdc_from_asset_balances () =
  (* USDC comes from account_all_assets like any other asset. *)
  let json =
    `Assoc
      [ "type", `String "update/account_all_assets"
      ; ( "account_all"
        , `Assoc
            [ ( "assets"
              , `Assoc
                  [ "3", `Assoc [ "symbol", `String "USDC"; "balance", `String "9999.0" ]
                  ] )
            ] )
      ]
  in
  Lighter.Balances.process_market_data json;
  let usdc_after = Lighter.Balances.get_balance "USDC" in
  Alcotest.(check (float 0.000001)) "USDC from asset_balances" 9999.0 usdc_after
;;

let test_get_all_balances () =
  let balances = Lighter.Balances.get_all_balances () in
  let has_eth = List.exists (fun (asset, _) -> asset = "ETH") balances in
  Alcotest.(check bool) "has ETH" true has_eth
;;

let snapshot_frame frame_type assets =
  `Assoc
    [ "type", `String frame_type
    ; "account_all", `Assoc [ "assets", `Assoc assets ]
    ]
;;

let test_full_snapshot_clears_omitted_assets () =
  Lighter.Balances.process_market_data
    (snapshot_frame
       "snapshot/account_all_assets"
       [ "0", `Assoc [ "symbol", `String "OMIT_A"; "balance", `String "2.0" ]
       ; "1", `Assoc [ "symbol", `String "OMIT_B"; "balance", `String "3.0" ]
       ]);
  Alcotest.(check (float 0.000001))
    "OMIT_A seeded"
    2.0
    (Lighter.Balances.get_balance "OMIT_A");
  Alcotest.(check (float 0.000001))
    "OMIT_B seeded"
    3.0
    (Lighter.Balances.get_balance "OMIT_B");
  Lighter.Balances.process_market_data
    (snapshot_frame
       "snapshot/account_all_assets"
       [ "0", `Assoc [ "symbol", `String "OMIT_A"; "balance", `String "1.5" ] ]);
  Alcotest.(check (float 0.000001))
    "OMIT_A updated"
    1.5
    (Lighter.Balances.get_balance "OMIT_A");
  Alcotest.(check (float 0.000001))
    "omitted OMIT_B cleared"
    0.0
    (Lighter.Balances.get_balance "OMIT_B");
  (* Incremental updates only touch present assets. *)
  Lighter.Balances.process_market_data
    (snapshot_frame
       "update/account_all_assets"
       [ "1", `Assoc [ "symbol", `String "OMIT_B"; "balance", `String "4.0" ] ]);
  Alcotest.(check (float 0.000001))
    "update applies present asset"
    4.0
    (Lighter.Balances.get_balance "OMIT_B");
  Alcotest.(check (float 0.000001))
    "update preserves omitted OMIT_A"
    1.5
    (Lighter.Balances.get_balance "OMIT_A")
;;

let test_zero_unified_collateral_clears_usdc () =
  Lighter.Balances.process_market_data
    (`Assoc
        [ "type", `String "snapshot/account_all"
        ; ( "account_all"
          , `Assoc
              [ "collateral", `String "500.0"
              ; "available_balance", `String "400.0"
              ] )
        ]);
  Alcotest.(check (float 0.000001))
    "USDC seeded"
    500.0
    (Lighter.Balances.get_balance "USDC");
  Lighter.Balances.process_market_data
    (`Assoc
        [ "type", `String "snapshot/account_all"
        ; ( "account_all"
          , `Assoc
              [ "collateral", `String "0.0"
              ; "available_balance", `String "0.0"
              ] )
        ]);
  Alcotest.(check (float 0.000001))
    "zero collateral clears cached USDC"
    0.0
    (Lighter.Balances.get_balance "USDC")
;;

let test_user_stats_null_stats () =
  (* Null stats field must not crash. *)
  let json = `Assoc [ "type", `String "update/user_stats"; "stats", `Null ] in
  Lighter.Balances.process_market_data json;
  Alcotest.(check bool) "no crash" true true
;;

let () =
  Alcotest.run
    "Lighter Balances"
    [ ( "initial_state"
      , [ Alcotest.test_case "unknown balance is 0" `Quick test_get_balance_unknown
        ; Alcotest.test_case
            "has_balance_data initially false"
            `Quick
            test_has_balance_data_initially_false
        ] )
    ; ( "processing"
      , [ Alcotest.test_case "process_asset_balances" `Quick test_process_asset_balances
        ; Alcotest.test_case
            "USDC from asset_balances"
            `Quick
            test_usdc_from_asset_balances
        ; Alcotest.test_case "user_stats null stats" `Quick test_user_stats_null_stats
        ; Alcotest.test_case
            "full snapshot clears omitted assets"
            `Quick
            test_full_snapshot_clears_omitted_assets
        ; Alcotest.test_case
            "zero unified collateral clears USDC"
            `Quick
            test_zero_unified_collateral_clears_usdc
        ] )
    ; ( "aggregation"
      , [ Alcotest.test_case "get_all_balances" `Quick test_get_all_balances ] )
    ]
;;
