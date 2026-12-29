let test_parse_json_float () =
  Alcotest.(check (float 0.000001))
    "from string"
    1.5
    (Hyperliquid.Balances.parse_json_float (`String "1.5"));
  Alcotest.(check (float 0.000001))
    "from float"
    2.5
    (Hyperliquid.Balances.parse_json_float (`Float 2.5));
  Alcotest.(check (float 0.000001))
    "from int"
    3.0
    (Hyperliquid.Balances.parse_json_float (`Int 3));
  Alcotest.(check (float 0.000001))
    "fallback"
    0.0
    (Hyperliquid.Balances.parse_json_float `Null)
;;

let test_process_spotState () =
  let json =
    `Assoc
      [ "channel", `String "spotState"
      ; ( "data"
        , `Assoc
            [ ( "spotState"
              , `Assoc
                  [ ( "balances"
                    , `List
                        [ `Assoc [ "coin", `String "USDC"; "total", `String "100.5" ]
                        ; `Assoc [ "coin", `String "HYPE"; "total", `String "50.0" ]
                        ] )
                  ] )
            ] )
      ]
  in
  Hyperliquid.Balances.process_market_data json;
  let usdc_bal = Hyperliquid.Balances.get_balance "USDC" in
  let hype_bal = Hyperliquid.Balances.get_balance "HYPE" in
  Alcotest.(check (float 0.000001)) "USDC balance updated" 100.5 usdc_bal;
  Alcotest.(check (float 0.000001)) "HYPE balance updated" 50.0 hype_bal
;;

let test_process_webData2 () =
  let json =
    `Assoc
      [ "channel", `String "webData2"
      ; ( "data"
        , `Assoc
            [ ( "clearinghouseState"
              , `Assoc
                  [ "withdrawable", `String "500.0"
                  ; "marginSummary", `Assoc [ "accountValue", `String "1000.0" ]
                  ] )
            ; "userState", `Null
            ] )
      ]
  in
  Hyperliquid.Balances.process_market_data json;
  let usdc_bal = Hyperliquid.Balances.get_balance "USDC" in
  (* Prefer withdrawable over accountValue when withdrawable > 0. *)
  Alcotest.(check bool) "USDC updated from webData2" true (usdc_bal > 0.0)
;;

let test_get_balance_unknown () =
  let bal = Hyperliquid.Balances.get_balance "TOTALLY_UNKNOWN_TOKEN" in
  Alcotest.(check (float 0.000001)) "unknown is 0" 0.0 bal
;;

let test_has_balance_data () =
  let has_before = Hyperliquid.Balances.has_balance_data "BALCHECK_COIN" in
  Alcotest.(check bool) "no data initially" false has_before
;;

let test_staking_balance_in_total_not_tradeable () =
  let asset = "STAKETEST_COIN" in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:10.0
    ~total:10.0
    "spot"
    "account";
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:5.0
    ~total:5.0
    "staking"
    "delegated";
  Alcotest.(check (float 0.000001))
    "total balance includes staked"
    15.0
    (Hyperliquid.Balances.get_total_balance asset);
  Alcotest.(check (float 0.000001))
    "tradeable balance excludes staked"
    10.0
    (Hyperliquid.Balances.get_balance asset);
  Alcotest.(check (float 0.000001))
    "staked balance reported separately"
    5.0
    (Hyperliquid.Balances.get_staked_balance asset)
;;

let test_staked_zero_without_staking () =
  let asset = "NOSTAKE_COIN" in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:3.0
    ~total:3.0
    "spot"
    "account";
  Alcotest.(check (float 0.000001))
    "staked is zero when no staking wallet"
    0.0
    (Hyperliquid.Balances.get_staked_balance asset);
  Alcotest.(check (float 0.000001))
    "total equals spot"
    3.0
    (Hyperliquid.Balances.get_total_balance asset)
;;

let test_staking_poll_does_not_refresh_spendable_freshness () =
  (* The staking poller updates an excluded wallet every ~10s and bumps the store-wide
     timestamp without changing the tradeable figure. Freshness consumers (the sell-hold
     netting guard) must key on the spendable wallets' own timestamp, or a staking poll
     certifies a stale spot figure as current and releases placed-sell holds before
     spotState netting arrives. *)
  let asset = "STAKEFRESH/USDC" in
  let now = Unix.gettimeofday () in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:3.0
    ~total:3.0
    "spot"
    asset;
  let spot_ts = now -. 60.0 in
  let open Hyperliquid.Balances.BalanceStore in
  Mutex.lock store.mutex;
  Hashtbl.replace
    store.wallets
    ("spot/" ^ asset)
    { balance = 3.0
    ; total = 3.0
    ; wallet_type = "spot"
    ; wallet_id = asset
    ; last_updated = spot_ts
    };
  Mutex.unlock store.mutex;
  (* The staking poll bumps the store-wide timestamp but not the tradeable figure. *)
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:5.0
    ~total:5.0
    "staking"
    asset;
  Alcotest.(check (float 0.000001))
    "tradeable excludes the staking wallet"
    3.0
    (Hyperliquid.Balances.get_balance asset);
  let spendable = Hyperliquid.Balances.BalanceStore.get_spendable_last_updated store in
  Alcotest.(check (float 0.001))
    "spendable freshness tracks the spot wallet, not the staking poll"
    spot_ts
    spendable;
  Alcotest.(check bool)
    "the store-wide timestamp WAS bumped by the staking poll (the hazard)"
    true
    (Hyperliquid.Balances.BalanceStore.get_last_updated store >= now)
;;

let test_unchanged_resend_does_not_refresh_freshness () =
  (* Hyperliquid pushes one spotState snapshot for the whole account, so a fill on another
     coin re-sends this asset's unchanged entry. This asset's freshness must not advance
     on that, or another asset's activity clears this asset's sell-hold guard and the
     strategy sells committed reserved_base. *)
  let asset = "XFILL/USDC" in
  let now = Unix.gettimeofday () in
  let store = Hyperliquid.Balances.get_balance_store asset in
  let open Hyperliquid.Balances.BalanceStore in
  update_wallet store ~available:0.5 ~total:0.5 "spot" asset;
  let spot_ts = now -. 60.0 in
  Mutex.lock store.mutex;
  Hashtbl.replace
    store.wallets
    ("spot/" ^ asset)
    { balance = 0.5
    ; total = 0.5
    ; wallet_type = "spot"
    ; wallet_id = asset
    ; last_updated = spot_ts
    };
  Mutex.unlock store.mutex;
  (* Another coin's fill re-sends this asset's entry with the same value. *)
  update_wallet store ~available:0.5 ~total:0.5 "spot" asset;
  Alcotest.(check (float 0.001))
    "an unchanged re-send does NOT advance this asset's freshness"
    spot_ts
    (get_spendable_last_updated store);
  update_wallet store ~available:0.4 ~total:0.4 "spot" asset;
  Alcotest.(check bool)
    "a real change advances this asset's freshness"
    true
    (get_spendable_last_updated store > spot_ts)
;;

let test_spot_balances_is_spot_only_and_hold_netted () =
  (* The oracle's live view must be spot capital only, hold-netted, and must OMIT an asset
     that has no spot wallet — so a perp-only asset is absent (falls back to REST) rather
     than reported as a zero balance, which would halt the buy leg. *)
  let asset = "SPOTVIEW/USDC" in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:80.0
    ~total:100.0
    "spot"
    "account";
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:500.0
    ~total:500.0
    "perp"
    "account";
  let find a =
    List.find_opt
      (fun (a', _, _) -> String.equal a' a)
      (Hyperliquid.Balances.spot_balances ())
  in
  (match find asset with
   | Some (_, available, total) ->
     Alcotest.(check (float 0.001)) "spot available is total minus hold" 80.0 available;
     Alcotest.(check (float 0.001)) "spot total is the wallet total" 100.0 total
   | None -> Alcotest.fail "spot asset missing from spot_balances");
  let perp_only = "PERPONLY/USDC" in
  let pstore = Hyperliquid.Balances.get_balance_store perp_only in
  Hyperliquid.Balances.BalanceStore.update_wallet
    pstore
    ~available:500.0
    ~total:500.0
    "perp"
    "account";
  Alcotest.(check bool)
    "perp-only asset is absent from the spot view"
    true
    (find perp_only = None)
;;

let spot_state_json coins =
  `Assoc
    [ "channel", `String "spotState"
    ; ( "data"
      , `Assoc
          [ ( "spotState"
            , `Assoc
                [ ( "balances"
                  , `List
                      (List.map
                         (fun (coin, total, hold) ->
                           `Assoc
                             [ "coin", `String coin
                             ; "total", `String total
                             ; "hold", `String hold
                             ])
                         coins) )
                ] )
          ] )
    ]
;;

let test_spot_state_full_vs_delta () =
  (* The first spotState frame after subscribe is the full set; later frames are deltas. A
     balance that reaches zero is omitted from the full frame, so the store must clear it
     or the grid offers phantom base. *)
  Hyperliquid.Balances.expect_full_spot_snapshot ();
  Hyperliquid.Balances.process_market_data
    (spot_state_json [ "ZEROED/USDC", "2.5", "0.5"; "USDC", "100", "0" ]);
  Alcotest.(check (float 0.000001))
    "setup: candidate balance is present"
    2.0
    (Hyperliquid.Balances.get_balance "ZEROED/USDC");
  (* A delta that omits the coin means unchanged, not zero. *)
  Hyperliquid.Balances.process_market_data (spot_state_json [ "USDC", "99", "0" ]);
  Alcotest.(check (float 0.000001))
    "delta does not zero an untouched asset"
    2.0
    (Hyperliquid.Balances.get_balance "ZEROED/USDC");
  (* The next full snapshot (post-resubscribe or authoritative resync) omits it: zero. *)
  Hyperliquid.Balances.expect_full_spot_snapshot ();
  Hyperliquid.Balances.process_market_data (spot_state_json [ "USDC", "90", "0" ]);
  Alcotest.(check (float 0.000001))
    "full snapshot zeros the absent asset"
    0.0
    (Hyperliquid.Balances.get_balance "ZEROED/USDC");
  Alcotest.(check (float 0.000001))
    "full snapshot zeros the absent asset total"
    0.0
    (Hyperliquid.Balances.get_total_balance "ZEROED/USDC");
  Alcotest.(check (float 0.000001))
    "present asset is untouched"
    90.0
    (Hyperliquid.Balances.get_balance "USDC")
;;

let test_composed_tradeable_nets_our_holds () =
  (* The venue's netted available lags a cancel by seconds. The gross spendable total
     minus our own holds is ordered by our feeds: cancelling the buy releases it now. *)
  let asset = "COMPOSE/USDC" in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:88.13
    ~total:100.0
    "spot"
    "account";
  let composed ~held =
    Hyperliquid.Balances.tradeable_of_store ~holds_known:true store ~held
  in
  Alcotest.(check (float 0.000001))
    "a resting buy is netted from the gross total"
    88.13
    (composed ~held:(Some 11.87));
  Alcotest.(check (float 0.000001))
    "a cancelled buy releases quote before the venue frame"
    100.0
    (composed ~held:(Some 0.0));
  Alcotest.(check (float 0.000001))
    "a non-quote asset keeps the venue figure"
    88.13
    (composed ~held:None)
;;

let test_projection_skips_fill_already_in_spot_frame () =
  let asset = "FILLRACE/USDC" in
  let before_frame = Unix.gettimeofday () -. 1.0 in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:110.0
    ~total:110.0
    "spot"
    "account";
  let tradeable () =
    Hyperliquid.Balances.tradeable_of_store ~holds_known:true store ~held:None
  in
  Hyperliquid.Balances.apply_tradeable_delta
    ~asset
    ~delta:10.0
    ~id:"hl-fill-in-frame"
    ~event_time:before_frame;
  Alcotest.(check (float 0.000001))
    "spot frame arriving after the fill already carries it"
    110.0
    (tradeable ());
  let after_frame = Unix.gettimeofday () +. 1.0 in
  Hyperliquid.Balances.apply_tradeable_delta
    ~asset
    ~delta:10.0
    ~id:"hl-fill-after-frame"
    ~event_time:after_frame;
  Alcotest.(check (float 0.000001))
    "a newer fill is still projected"
    120.0
    (tradeable ())
;;

let test_composed_tradeable_falls_back_before_the_order_snapshot () =
  (* Until the open-orders snapshot lands our hold set is incomplete, so the venue's
     netted figure is the only safe one: it cannot overstate buy capacity. *)
  let asset = "COMPOSE2/USDC" in
  let store = Hyperliquid.Balances.get_balance_store asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:80.0
    ~total:100.0
    "spot"
    "account";
  Alcotest.(check (float 0.000001))
    "falls back to the venue figure"
    80.0
    (Hyperliquid.Balances.tradeable_of_store ~holds_known:false store ~held:(Some 11.87))
;;

let () =
  Alcotest.run
    "Hyperliquid Balances"
    [ "parsing", [ Alcotest.test_case "parse_json_float" `Quick test_parse_json_float ]
    ; ( "processing"
      , [ Alcotest.test_case "process_spotState" `Quick test_process_spotState
        ; Alcotest.test_case "process_webData2" `Quick test_process_webData2
        ; Alcotest.test_case "get_balance_unknown" `Quick test_get_balance_unknown
        ; Alcotest.test_case "has_balance_data" `Quick test_has_balance_data
        ; Alcotest.test_case
            "staking_balance_in_total_not_tradeable"
            `Quick
            test_staking_balance_in_total_not_tradeable
        ; Alcotest.test_case
            "staked_zero_without_staking"
            `Quick
            test_staked_zero_without_staking
        ; Alcotest.test_case
            "staking_poll_does_not_refresh_spendable_freshness"
            `Quick
            test_staking_poll_does_not_refresh_spendable_freshness
        ; Alcotest.test_case
            "unchanged whole-account re-send does not refresh another asset"
            `Quick
            test_unchanged_resend_does_not_refresh_freshness
        ; Alcotest.test_case
            "spot_balances is spot-only and hold-netted"
            `Quick
            test_spot_balances_is_spot_only_and_hold_netted
        ; Alcotest.test_case
            "spotState full snapshot vs delta"
            `Quick
            test_spot_state_full_vs_delta
        ; Alcotest.test_case
            "projection skips a fill already in the spot frame"
            `Quick
            test_projection_skips_fill_already_in_spot_frame
        ; Alcotest.test_case
            "composed tradeable nets our holds"
            `Quick
            test_composed_tradeable_nets_our_holds
        ; Alcotest.test_case
            "composed tradeable falls back before the order snapshot"
            `Quick
            test_composed_tradeable_falls_back_before_the_order_snapshot
        ] )
    ]
;;
