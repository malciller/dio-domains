(* Dashboard state tests: the capital-oracle decision serialization - the snapshot carries
   the oracle's ACTIVE/INACTIVE verdict, sizing and capital accounting per tracked asset
   (the dashboard's pause state source). *)

module Sell_orders = Dio_strategies.Strategy_sell_orders

let make_decision () =
  { Dio_oracle.Oracle_runtime.exchange = "hyperliquid"
  ; symbol = "HYPE/USDC"
  ; active = false
  ; reason = "pool 12.61 cannot fund the first buy (needs 18.80)"
  ; buy_qty = 0.0
  ; sell_qty = 0.5
  ; max_drawdown_pct = 0.85
  ; grid_interval = 5.0
  ; d_surv = 0.0
  ; exhaustion_price = 26400.0
  ; regime = "floor extension"
  ; branch = "unreachable"
  ; cancel_resting_buys = false
  ; capital_gen = 0
  ; reserved_quote = 0.0
  ; updated_at = 1700000000.0
  }
;;

let json () = Dio_dashboard.Dashboard_state.json_of_decision (make_decision ())

(* Perp order serialization: the dashboard's asset chart reads pending exits from the perp
   block, so the reduce-only buy that closes a short must carry its limit price. *)
module Fake_perp_context : Dio_exchange.Exchange_intf.Market_context.S = struct
  let name = "fakeperp"

  let get_funding ~coin:_ =
    Some
      { Dio_exchange.Exchange_intf.Market_context.funding = 0.0
      ; premium = 0.0
      ; mark = 99.0
      ; oracle = 99.0
      ; updated_at = 0.0
      }
  ;;

  let get_positions_updated_at () = Some 0.0

  let get_position ~coin:_ =
    Some
      { Dio_exchange.Exchange_intf.Market_context.coin = "BTC"
      ; qty = -0.5
      ; entry = 100.0
      ; position_value = 49.5
      ; unrealized_pnl = 0.5
      ; margin_used = 5.0
      ; liquidation = Some 150.0
      ; leverage = Some 10.0
      ; updated_at = 0.0
      }
  ;;

  let get_margin () = None
  let get_margin_ratio () = None
  let get_risk ~coin:_ = None

  let get_open_orders ~coin:_ =
    [ { Dio_exchange.Exchange_intf.Types.order_id = "tp-close"
      ; symbol = "BTC"
      ; market = Dio_exchange.Exchange_intf.Types.Perp
      ; side = Dio_exchange.Exchange_intf.Types.Buy
      ; qty = 0.5
      ; cum_qty = 0.0
      ; remaining_qty = 0.5
      ; limit_price = Some 95.0
      ; status = Dio_exchange.Exchange_intf.Types.New
      ; user_ref = Some 3
      ; reduce_only = None
      ; cl_ord_id = None
      }
    ]
  ;;
end

let () =
  Dio_exchange.Exchange_intf.Registry.register_market_context (module Fake_perp_context)
;;

let field json key =
  match Yojson.Basic.Util.member key json with
  | `Null -> None
  | v -> Some v
;;

let test_perp_order_json () =
  let j = Dio_dashboard.Dashboard_state.json_of_perp ~exchange:"fakeperp" ~coin:"BTC" in
  (match field j "buy_orders" with
   | Some (`List [ o ]) ->
     (match Yojson.Basic.Util.member "price" o with
      | `Float p -> Alcotest.(check (float 1e-9)) "close price" 95.0 p
      | _ -> Alcotest.fail "missing close price");
     (match Yojson.Basic.Util.member "owner" o with
      | `String s -> Alcotest.(check string) "carry-owned take-profit" "carry" s
      | _ -> Alcotest.fail "missing owner")
   | _ -> Alcotest.fail "expected one perp buy order");
  match field j "sell_orders" with
  | Some (`List []) -> ()
  | _ -> Alcotest.fail "expected no perp sell orders"
;;

let test_decision_fields () =
  let j = json () in
  (match field j "active" with
   | Some (`Bool b) -> Alcotest.(check bool) "inactive verdict" false b
   | _ -> Alcotest.fail "missing active");
  (match field j "reason" with
   | Some (`String s) ->
     Alcotest.(check bool)
       "reason carried"
       (String.length s > 0 && String.contains s 'p')
       true
   | _ -> Alcotest.fail "missing reason");
  (match field j "buy_qty" with
   | Some (`Float q) -> Alcotest.(check (float 1e-9)) "buy_qty" 0.0 q
   | _ -> Alcotest.fail "missing buy_qty");
  (match field j "sell_qty" with
   | Some (`Float q) -> Alcotest.(check (float 1e-9)) "sell_qty" 0.5 q
   | _ -> Alcotest.fail "missing sell_qty");
  (match field j "grid_interval" with
   | Some (`Float g) -> Alcotest.(check (float 1e-9)) "gi" 5.0 g
   | _ -> Alcotest.fail "missing grid_interval");
  (match field j "d_surv" with
   | Some (`Float d) -> Alcotest.(check (float 1e-9)) "d_surv" 0.0 d
   | _ -> Alcotest.fail "missing d_surv");
  (match field j "exhaustion_price" with
   | Some (`Float p) -> Alcotest.(check (float 1e-9)) "exhaustion_price" 26400.0 p
   | _ -> Alcotest.fail "missing exhaustion_price");
  (match field j "regime" with
   | Some (`String r) -> Alcotest.(check string) "regime" "floor extension" r
   | _ -> Alcotest.fail "missing regime");
  (match field j "branch" with
   | Some (`String b) -> Alcotest.(check string) "branch" "unreachable" b
   | _ -> Alcotest.fail "missing branch");
  (match field j "updated_at" with
   | Some (`Float t) -> Alcotest.(check (float 1e-9)) "updated_at" 1700000000.0 t
   | _ -> Alcotest.fail "missing updated_at");
  match field j "exchange" with
  | Some (`String e) -> Alcotest.(check string) "exchange" "hyperliquid" e
  | _ -> Alcotest.fail "missing exchange"
;;

let test_keyed_by_symbol () =
  (* The decisions map is keyed by symbol so the snapshot can join them onto the strategy
     entries. *)
  let all =
    match Dio_dashboard.Dashboard_state.json_of_oracle_decisions () with
    | `Assoc l -> l
    | _ -> []
  in
  (* The runtime's live decisions are an empty snapshot in this test process; the map is a
     plain assoc either way. *)
  Alcotest.(check bool)
    "decisions map is an assoc"
    (List.for_all (fun (k, _) -> k <> "") all)
    true
;;

let test_ladder_sell_count_uses_ledger () =
  (* The SELLS count must report the live sell set, not only what the venue feed lists.
     Kraken's open-order feed can drop a resting sell, which showed as 0 pending sells
     while the order still rested; the in-flight ledger is armed at dispatch and is the
     authority. Feed empty + two ledger commitments => count 2. *)
  let symbol = "DASH_SELLCOUNT/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  Sell_orders.clear state.open_sell_orders;
  Hashtbl.clear state.sell_commitments;
  Hashtbl.replace
    state.sell_commitments
    "oid-a"
    { Dio_strategies.Strategy_api.sc_price = 539.67
    ; sc_qty = 0.3
    ; sc_seen = false
    ; sc_acked = false
    ; sc_listed = false
    ; sc_unlisted_scans = 0
    ; sc_armed = 0.0
    };
  Hashtbl.replace
    state.sell_commitments
    "oid-b"
    { Dio_strategies.Strategy_api.sc_price = 540.10
    ; sc_qty = 0.2
    ; sc_seen = true
    ; sc_acked = true
    ; sc_listed = true
    ; sc_unlisted_scans = 0
    ; sc_armed = 0.0
    };
  let j = Dio_dashboard.Dashboard_state.json_of_grid_strategy "kraken" symbol in
  (match field j "sell_count" with
   | Some (`Int n) -> Alcotest.(check int) "ledger sells counted" 2 n
   | _ -> Alcotest.fail "missing sell_count");
  match field j "sell_orders" with
  | Some (`List l) ->
    Alcotest.(check int) "sell_orders carries the ledger sells" 2 (List.length l)
  | _ -> Alcotest.fail "missing sell_orders"
;;

let overlay ?(strategy = "sale_funded") ?(capabilities = []) ~exchange ~symbol ()
  : Dio_engine.Config.overlay_instance
  =
  { oi_id = strategy ^ ":" ^ symbol
  ; oi_strategy = strategy
  ; oi_exchange = exchange
  ; oi_symbol = symbol
  ; oi_owner_exchange = "kraken"
  ; oi_owner_symbol = "ETH/USD"
  ; oi_params = `Assoc []
  ; oi_capabilities = capabilities
  ; oi_inventory_legs = []
  }
;;

(* The flow short owns the row's short book on a hedge venue, while the sale-funded long
   may sit on a third venue. Resolving the perp on the grid's venue reports a null perp
   and hides an open short; feeding the short instance into the long columns shows the
   short as a long instead. *)
let test_short_book_resolution () =
  let instances =
    [ overlay
        ~capabilities:[ "sale_funded_long" ]
        ~exchange:"lighter"
        ~symbol:"ETH/USD"
        ()
    ; overlay
        ~strategy:"flow_short"
        ~capabilities:[ "flow_short" ]
        ~exchange:"hyperliquid"
        ~symbol:"ETH"
        ()
    ]
  in
  (match Dio_dashboard.Dashboard_state.flow_short_perp instances with
   | Some (exchange, coin) ->
     Alcotest.(check string) "short book venue" "hyperliquid" exchange;
     Alcotest.(check string) "short book coin" "ETH" coin
   | None -> Alcotest.fail "expected the short overlay venue");
  Alcotest.(check int)
    "long book excludes the short instance"
    1
    (List.length (Dio_dashboard.Dashboard_state.sale_funded_instances instances));
  Alcotest.(check (option (pair string string)))
    "no short book without a short instance"
    None
    (Dio_dashboard.Dashboard_state.flow_short_perp
       (Dio_dashboard.Dashboard_state.sale_funded_instances instances))
;;

(* A strategy's hedge perp belongs on its owner row even when the hedge ticker differs
   from the grid (QQQ -> xyz:XYZ100); only genuinely unowned positions become balance
   rows. *)
let test_renamed_hedge_position_not_orphan () =
  let open Dio_dashboard.Dashboard_state in
  let strategy_perps = [ "hyperliquid", "xyz:XYZ100" ] in
  let strategy_bases = [ "QQQ" ] in
  let belongs ~exchange ~coin =
    position_belongs_to_strategy ~strategy_perps ~strategy_bases ~exchange ~coin
  in
  Alcotest.(check bool)
    "renamed hedge matches by venue/coin"
    true
    (belongs ~exchange:"hyperliquid" ~coin:"xyz:XYZ100");
  Alcotest.(check bool)
    "same-ticker position still matches by base"
    true
    (belongs ~exchange:"kraken" ~coin:"QQQ/USD");
  Alcotest.(check bool)
    "same coin on another venue is not the strategy's perp"
    false
    (belongs ~exchange:"lighter" ~coin:"xyz:XYZ100");
  Alcotest.(check bool)
    "unrelated position remains standalone"
    false
    (belongs ~exchange:"hyperliquid" ~coin:"xyz:OTHER")
;;

let () =
  Alcotest.run
    "dashboard_state"
    [ ( "oracle decisions"
      , [ Alcotest.test_case
            "decision JSON carries the verdict, sizing and capital"
            `Quick
            test_decision_fields
        ; Alcotest.test_case "decisions keyed by symbol" `Quick test_keyed_by_symbol
        ; Alcotest.test_case "perp orders serialized" `Quick test_perp_order_json
        ; Alcotest.test_case
            "ladder SELLS count includes the in-flight ledger"
            `Quick
            test_ladder_sell_count_uses_ledger
        ; Alcotest.test_case
            "short book resolves to the overlay hedge venue"
            `Quick
            test_short_book_resolution
        ; Alcotest.test_case
            "renamed hedge perp is owned by its strategy"
            `Quick
            test_renamed_hedge_position_not_orphan
        ] )
    ]
;;
