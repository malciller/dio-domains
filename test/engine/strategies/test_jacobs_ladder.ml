open Alcotest
module Sell_orders = Dio_strategies.Strategy_sell_orders

(* Links Alpaca.Module.Alpaca_impl to run its registry registration so venue metadata
   resolves as in production (the 1e-9 fractional increment behind dust-level pruning). *)
let () = ignore Alpaca.Module.Alpaca_impl.name

(* Same for Hyperliquid, so lot-size metadata (szDecimals) resolves in the venue tests. *)
let () = ignore Hyperliquid.Module.Hyperliquid_impl.name

(* Seeds the id-keyed sell-commitment ledger from the legacy list fixture form. *)
let set_sell_commitments tbl entries =
  Hashtbl.clear tbl;
  List.iter
    (fun (id, price, qty, seen, acked, armed) ->
      Hashtbl.replace
        tbl
        id
        { Dio_strategies.Strategy_api.sc_price = price
        ; sc_qty = qty
        ; sc_seen = seen
        ; sc_acked = acked
        ; sc_listed = seen
        ; sc_unlisted_scans = 0
        ; sc_armed = armed
        })
    entries
;;

let test_initialization () =
  check unit "jacobs_ladder init" () (Dio_strategies.Strategy_api.Strategy.init ())
;;

let test_order_creation_place () =
  let order =
    Dio_strategies.Strategy_api.create_place_order
      "BTC/USD|buy|grid"
      "BTC/USD"
      Dio_strategies.Strategy_common.Buy
      0.001
      (Some 50000.0)
      true
      Dio_strategies.Strategy_common.Ladder
      "kraken"
  in
  check
    bool
    "place order operation"
    true
    (order.operation = Dio_strategies.Strategy_common.Place);
  check string "place order symbol" "BTC/USD" order.symbol;
  check bool "place order side" true (order.side = Dio_strategies.Strategy_common.Buy);
  check (float 0.) "place order qty" 0.001 order.qty;
  check (option (float 0.)) "place order price" (Some 50000.0) order.price;
  check bool "place order post_only" true order.post_only;
  check
    bool
    "place order strategy"
    true
    (order.strategy = Dio_strategies.Strategy_common.Ladder)
;;

let test_order_creation_amend () =
  let order =
    Dio_strategies.Strategy_api.create_amend_order
      "order123"
      "BTC/USD"
      Dio_strategies.Strategy_common.Sell
      0.001
      (Some 51000.0)
      true
      Dio_strategies.Strategy_common.Ladder
      "kraken"
  in
  check
    bool
    "amend order operation"
    true
    (order.operation = Dio_strategies.Strategy_common.Amend);
  check (option string) "amend order id" (Some "order123") order.order_id;
  check string "amend order symbol" "BTC/USD" order.symbol;
  check bool "amend order side" true (order.side = Dio_strategies.Strategy_common.Sell);
  check (float 0.) "amend order qty" 0.001 order.qty;
  check (option (float 0.)) "amend order price" (Some 51000.0) order.price;
  check bool "amend order post_only" true order.post_only;
  check
    bool
    "amend order strategy"
    true
    (order.strategy = Dio_strategies.Strategy_common.Ladder)
;;

let test_order_creation_cancel () =
  let order =
    Dio_strategies.Strategy_api.create_cancel_order
      "order456"
      "BTC/USD"
      Dio_strategies.Strategy_common.Ladder
      "kraken"
  in
  check
    bool
    "cancel order operation"
    true
    (order.operation = Dio_strategies.Strategy_common.Cancel);
  check (option string) "cancel order id" (Some "order456") order.order_id;
  check string "cancel order symbol" "BTC/USD" order.symbol;
  check
    bool
    "cancel order strategy"
    true
    (order.strategy = Dio_strategies.Strategy_common.Ladder);
  check (option (float 0.)) "cancel order price" None order.price;
  check (float 0.) "cancel order qty" 0.0 order.qty
;;

let test_legacy_order_creation () =
  (* Legacy create_order compatibility placeholder. *)
  ()
;;

let test_duplicate_key_per_side () =
  (* Duplicate key is per asset+side, not price/qty. *)
  let open Dio_strategies in
  let buy1 =
    Strategy_api.create_place_order
      "BTC/USD|buy|grid"
      "BTC/USD"
      Strategy_common.Buy
      0.001
      (Some 50000.0)
      true
      Strategy_common.Ladder
      "kraken"
  in
  let buy2 =
    Strategy_api.create_place_order
      "BTC/USD|buy|grid"
      "BTC/USD"
      Strategy_common.Buy
      0.002
      (Some 51000.0)
      true
      Strategy_common.Ladder
      "kraken"
  in
  let sell1 =
    Strategy_api.create_place_order
      "BTC/USD|sell|grid"
      "BTC/USD"
      Strategy_common.Sell
      0.003
      (Some 52000.0)
      true
      Strategy_common.Ladder
      "kraken"
  in
  check string "same key for buy side" buy1.duplicate_key buy2.duplicate_key;
  check
    bool
    "different key for opposite side"
    true
    (buy1.duplicate_key <> sell1.duplicate_key)
;;

let test_config_parsing () =
  (* parse_config_float: parses valid floats, falls back on invalid/empty input. *)
  let test_parse str default expected =
    let result =
      Dio_strategies.Strategy_api.parse_config_float
        str
        "test_param"
        default
        "TEST"
        "TEST/USD"
    in
    abs_float (result -. expected) < 0.0001
  in
  check bool "parse valid float" true (test_parse "0.001" 0.1 0.001);
  check bool "parse invalid float" true (test_parse "invalid" 0.1 0.1);
  check bool "parse empty float" true (test_parse "" 0.05 0.05)
;;

let test_price_rounding () =
  (* Price rounding depends on the Kraken instruments feed; asserts only non-negativity. *)
  let state = Dio_strategies.Strategy_api.get_strategy_state "BTC/USD" in
  let rounded = state.cached_round_price 50000.12345678 in
  check bool "price rounding non-negative" true (rounded >= 0.0)
;;

let test_price_increment () =
  (* Price increment depends on the Kraken instruments feed; asserts positivity. *)
  let state = Dio_strategies.Strategy_api.get_strategy_state "BTC/USD" in
  let increment = state.cached_price_increment in
  check bool "price increment positive" true (increment > 0.0)
;;

let test_grid_price_calculation () =
  let state = Dio_strategies.Strategy_api.get_strategy_state "TEST/USD" in
  let above_price =
    Dio_strategies.Strategy_api.calculate_grid_price 50000.0 1.0 true state
  in
  let below_price =
    Dio_strategies.Strategy_api.calculate_grid_price 50000.0 1.0 false state
  in
  (* 1% grid: above 50500, below 49500. *)
  check bool "above price correct" true (above_price >= 50499.0 && above_price <= 50501.0);
  check bool "below price correct" true (below_price >= 49499.0 && below_price <= 49501.0)
;;

let test_state_management () =
  let state1 = Dio_strategies.Strategy_api.get_strategy_state "BTC/USD" in
  let state2 = Dio_strategies.Strategy_api.get_strategy_state "BTC/USD" in
  (* Same symbol returns the identical state object. *)
  check bool "same state for same symbol" true (state1 == state2)
;;

let test_userref_generation () =
  (* Grid strategy uses userref = 1. *)
  let strategy_userref = Dio_strategies.Strategy_common.strategy_userref_grid in
  check int "grid strategy userref" 1 strategy_userref;
  (* is_strategy_order matches only userref 1 for the grid strategy. *)
  check
    bool
    "userref 1 matches grid"
    true
    (Dio_strategies.Strategy_common.is_strategy_order strategy_userref 1);
  check
    bool
    "userref 2 doesn't match grid"
    false
    (Dio_strategies.Strategy_common.is_strategy_order strategy_userref 2)
;;

let test_superseded_buy_fill_still_arms_sell () =
  (* Alpaca amends are cancel+replace. If the old buy id fills while it is still in the
     [Replaced] window, the fill is real: it has to arm the owed sell even though buy
     tracking must stay on the replacement. Skipping the latch folded that base into the
     excess sweep, which amended the top rung instead of placing a new ladder rung. *)
  let symbol = "SUPERSEDED_BUY_FILL/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 1.0;
  state.maker_fee <- 0.0;
  state.position_base <- 0.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.just_filled_buy <- false;
  state.last_buy_order_id <- Some "new-buy";
  state.last_buy_order_price <- Some 100.0;
  state.last_fill_oid <- None;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  let module IA = Dio_strategies.Strategy_common.InFlightAmendments in
  ignore (IA.remove_in_flight_amendment "old-buy");
  ignore (IA.remove_in_flight_amendment "new-buy");
  IA.note_amendment_succeeded ~old_id:"old-buy" ~new_id:"new-buy";
  check bool "old id is in the replaced window" true (IA.is_superseded "old-buy");
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:0.0
    symbol
    "old-buy"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:99.0
    ~fill_qty:1.0
    None;
  check bool "superseded buy fill still arms the owed sell" true state.just_filled_buy;
  check
    (option (float 1e-9))
    "superseded fill updates the sell reference price"
    (Some 99.0)
    state.last_buy_fill_price;
  check
    (option string)
    "resting replacement buy stays tracked"
    (Some "new-buy")
    state.last_buy_order_id;
  ignore (IA.remove_in_flight_amendment "old-buy")
;;

let test_blocked_placement_sell_retries () =
  (* Placement-tick sell blocked by the sell cooldown: the non-accrued inventory sell
     stays owed and is placed on a later tick despite no new buy placement or fill.
     Startup case: free 0.00112536, reserved 0.0006248, sellable 0.00050056 > venue min
     0.0005. *)
  let symbol = "PLACE_RETRY/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.5;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.01;
  state.reserved_base <- 0.5;
  state.accumulated_profit <- 1.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 62369.0;
  state.last_buy_fill_qty <- Some 0.5;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.5"
    ; grid_interval = 0.75
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  let run_leg buy_attempted =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:100.0
      ~asset
      ~bid_price:62369.0
      ~ask_price:62370.0
      ~asset_balance:1.00112
      ~buy_attempted
      ~oracle_halted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
  in
  (* Tick 1: buy placed, sell on cooldown -> attempt blocked. A buy placement alone does
     not arm the fill-companion latch; the empty-book trigger keeps uncommitted inventory
     eligible on the next tick. *)
  Hashtbl.replace state.amend_cooldowns "place_Sell" (Unix.gettimeofday () +. 10.0);
  run_leg true;
  check
    bool
    "no sell pushed while on cooldown"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 100 = []);
  check
    bool
    "buy placement alone does not arm the fill-companion latch"
    false
    state.just_filled_buy;
  (* Tick 2: cooldown expired; the empty-book trigger retries and places with no buy
     placement or fill. *)
  Hashtbl.remove state.amend_cooldowns "place_Sell";
  run_leg false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let found =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  check bool "owed sell placed on retry (no buy placement or fill needed)" true found;
  check bool "latch cleared after the sell is placed" false state.just_filled_buy
;;

let test_hl_buy_fill_accrues_reserve () =
  (* Buy fill updates only the reference info for the next sell's profitability check;
     reserved_base is untouched (accumulation happens at sell-fill time when the profit
     window exceeds the buffer). Hyperliquid charges the buy fee out of received base, so
     the credit uses net landed qty: 0.5 fill, maker_fee 0.0004 -> 0.5*(1-0.0004) =
     0.4998, not 0.5 (gross would overstate inventory and let sells dip into the reserve). *)
  let symbol = "HL_ACCRUAL/BTC/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.5;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.reserved_base <- 0.0;
  state.position_base <- 0.0;
  state.buy_credits_since_balance <- [];
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:0.0
    symbol
    "hlacc1"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:62000.0
    ~fill_qty:0.5
    None;
  let landed = 0.5 -. (0.0004 *. 0.5) in
  check
    bool
    "hl buy fill does NOT reserve (reference update only)"
    true
    (state.reserved_base = 0.0);
  check
    bool
    "hl buy reference price recorded"
    true
    (state.last_buy_fill_price = Some 62000.0);
  check bool "hl buy reference qty recorded" true (state.last_buy_fill_qty = Some landed);
  check
    bool
    "hl pending buy credit is net of the base-side buy fee"
    true
    (abs_float
       (List.fold_left (fun acc (_, q) -> acc +. q) 0.0 state.buy_credits_since_balance
        -. landed)
     < 1e-9);
  (* Kraken: buy fill updates refs only, no reserve. *)
  let kr_symbol = "KR_ACCRUAL/XMR/USD" in
  let kr_state = Dio_strategies.Strategy_api.get_strategy_state kr_symbol in
  kr_state.exchange_id <- "kraken";
  kr_state.grid_qty <- 0.04;
  kr_state.cached_sell_mult <- 0.999;
  kr_state.reserved_base <- 0.0;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done kr_symbol;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:0.0
    kr_symbol
    "kracc1"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:390.0
    ~fill_qty:0.04
    None;
  check bool "kraken buy fill does not reserve" true (kr_state.reserved_base = 0.0);
  check
    bool
    "kraken buy reference recorded"
    true
    (kr_state.last_buy_fill_price = Some 390.0)
;;

(* reserved_base leak under volatility: on accumulation venues with track_pending_sells =
   false (Hyperliquid), a resting sell blocks nothing locally after ack and sizing trusts
   the balance feed's hold-netting. The spotState hold lags the ack by seconds, so sizing
   in that window counts just-sold base as free and dips into reserved_base. The
   unnetted-hold guard subtracts the armed hold until netting is confirmed or grace
   expires. *)
let test_unnetted_sell_hold_gates_second_sizing () =
  let symbol = "UNNET1/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.18;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.0224;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 88.6;
  state.last_buy_fill_qty <- Some 0.18;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.18"
    ; grid_interval = 0.36
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  let run_leg ~now ~bal ~age =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:88.5
      ~ask_price:88.6
      ~asset_balance:bal
      ~buy_attempted:false
      ~oracle_halted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:(Some age)
  in
  (* Tick 1: balance 0.4024, reserved 0.0224 -> sell sizes the full 0.38 free float; venue
     holds it. Balance message is current (age 0.1). *)
  run_leg ~now:100.0 ~bal:0.4024 ~age:0.1;
  let pushed1 = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell1 =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell)
      pushed1
  in
  check bool "first sell placed" true (Option.is_some sell1);
  let qty1 =
    match sell1 with
    | Some o -> o.qty
    | None -> 0.0
  in
  drain ();
  (* Tick 2: a second fill triggers another sell while spotState has not netted the first
     hold (balance still 0.4024, age 3.0 predates the placement). The armed hold (0.38)
     clamps the second sell to zero, preventing a dip into the 0.0224 reserve. *)
  state.just_filled_buy <- true;
  state.last_buy_fill_qty <- Some 0.18;
  (* First sell acked (in-flight latch released, dedup key removed); balance message still
     predates the placement (t=99 at t=102), so the hold is unnetted and gates sizing. *)
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  run_leg ~now:102.0 ~bal:0.4024 ~age:3.0;
  let pushed2 = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell2_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed2
  in
  check
    bool
    "second sell within the netting window does not dip into reserved_base"
    true
    (sell2_qty <= 1e-9);
  drain ();
  (* Tick 3: venue nets the hold (tradeable 0.4024 -> 0.0224), retiring it; the fresh
     fill's 0.18 rides the buy-credit bridge. Its sell is placeable against the netted
     balance (0.0224 + 0.18 - 0.0224 reserved). *)
  state.just_filled_buy <- true;
  state.inflight_sell <- false;
  state.position_base <- 0.4024;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.buy_credits_since_balance <- [ 103.0, 0.18 ];
  state.credit_anchor <- state.position_base;
  state.attributed_balance_increase <- 0.0;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:103.0
    ~base_balance_age:(Some 0.2)
    ~asset_balance:(0.4024 -. qty1);
  run_leg ~now:103.0 ~bal:(0.4024 -. qty1) ~age:0.2;
  let pushed3 = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell3_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed3
  in
  check
    bool
    "after netting is observed, the fresh fill's sell is placeable again"
    true
    (sell3_qty >= 0.17 && sell3_qty <= 0.18 +. 1e-6);
  drain ()
;;

let test_hl_capital_low_sells_residual_above_resting_hold () =
  (* Hyperliquid reports a hold-netted balance: the resting sell's 0.0003 is already
     removed from [position_base]. Sizing must therefore subtract only the un-netted
     overlay, not the full commitment again. The residual above reserved_base is a whole
     lot and must still be offered while capital_low is latched. *)
  let symbol = "HL_CAPLOW_RESERVE/USD" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.0003;
  state.maker_fee <- 0.0;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.00001;
  state.cached_price_increment <- 0.01;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.00106332;
  state.position_base <- 0.00137277;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.last_seen_asset_balance <- 0.00137277;
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.open_sell_orders <- Sell_orders.of_list [ "resting-sell", 81545.0, 0.0003 ];
  set_sell_commitments
    state.sell_commitments
    [ "resting-sell", 81545.0, 0.0003, true, true, 0.0 ];
  state.feed_locked_sell_base <- 0.0003;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 81545.0;
  state.last_buy_fill_qty <- Some 0.0003;
  state.capital_low <- true;
  state.asset_low <- false;
  state.inflight_sell <- false;
  state.persisted_sell_levels <- [];
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.0003"
    ; grid_interval = 0.18
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:81545.0
    ~ask_price:81546.0
    ~asset_balance:0.00137277
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:(Dio_strategies.Strategy_api.committed_sell_base state)
    ~base_balance_age:(Some 1.0);
  let pending = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let second_sell =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pending
  in
  check
    bool
    "capital-low still offers the free residual above the resting sell's hold"
    true
    (Option.is_some second_sell);
  (match second_sell with
   | Some o ->
     check (float 1e-9) "residual sell is the owed lot" 0.0003 o.qty;
     let price = Option.value o.price ~default:0.0 in
     check
       bool
       "residual sell is a fresh rung, not the resting order"
       true
       (price > 81545.0)
   | None -> ());
  check
    bool
    "reserved_base is untouched by the residual sell"
    true
    (abs_float (state.reserved_base -. 0.00106332) < 1e-12);
  state.capital_low <- false;
  drain ()
;;

let test_unnetted_sell_hold_expires_after_grace () =
  let symbol = "UNNET2/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.18;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 88.6;
  state.last_buy_fill_qty <- Some 0.18;
  (* Armed hold with no confirmation (placement rejected or no balance message): past the
     grace window it must decay so sells are not blocked indefinitely. Age is None, so the
     15s grace governs. The empty book re-triggers a placement, so only a hold armed by
     this tick may remain. *)
  state.sell_holds_since_balance <- [ 0.0, 0.38 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.18"
    ; grid_interval = 0.36
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:20.0
    ~asset
    ~bid_price:88.5
    ~ask_price:88.6
    ~asset_balance:0.4024
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None;
  check
    bool
    "stale unnetted hold decays after the grace window"
    true
    (List.for_all (fun (ts, _) -> ts > 5.0) state.sell_holds_since_balance);
  drain ()
;;

let test_unnetted_sell_hold_capped_even_with_age () =
  (* Hold decay when the feed reports freshness but the message is ancient (age 100s >
     grace): the cutoff caps at now - 15s so a dead feed cannot keep a hold alive forever.
     The empty book re-triggers a placement, so only a hold armed by this tick may remain. *)
  let symbol = "UNNET3/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.18;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 88.6;
  state.last_buy_fill_qty <- Some 0.18;
  let now = Unix.gettimeofday () in
  (* Placed 100s ago; newest balance message equally old. *)
  state.sell_holds_since_balance <- [ now -. 100.0, 0.38 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.18"
    ; grid_interval = 0.36
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now
    ~asset
    ~bid_price:88.5
    ~ask_price:88.6
    ~asset_balance:0.4024
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 100.0);
  check
    bool
    "hold older than the grace decays even when the feed reports an ancient age"
    true
    (List.for_all
       (fun (ts, _) ->
         ts > now -. Dio_strategies.Platform_accounting.sell_hold_netting_grace_s)
       state.sell_holds_since_balance);
  drain ()
;;

let test_unnetted_sell_hold_releases_on_newer_message () =
  (* Production wedge: a sell hold was armed, then a buy fill raised the venue figure in
     the same window, so the tradeable net never dropped. The old drop-only release kept
     the hold armed for the whole grace and blocked the owed 1:1 sell, piling inventory up
     until the next trigger dumped it as one oversized sell. A balance message generated
     after the placement already contains the hold, so the overlay retires and the owed
     sell places. Net-flat masked-drop case (last_balance_delta = 0); the buy-fill
     increase case is test_unnetted_sell_hold_ignores_buy_increase. *)
  let symbol = "UNNET4/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.15;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.19917916;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 82.309;
  state.last_buy_fill_qty <- Some 0.15;
  state.position_base <- 0.35512940;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.buy_credits_since_balance <- [];
  (* Sell hold armed at t=100; newest balance message t=109 (age 1.0 at t=110), newer than
     the placement. *)
  state.sell_holds_since_balance <- [ 100.0, 0.15 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.15"
    ; grid_interval = 0.4
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:110.0
    ~asset
    ~bid_price:82.30
    ~ask_price:82.31
    ~asset_balance:0.35512940
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 1.0);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed
  in
  check
    bool
    "a balance message newer than the placement releases the hold and places the owed \
     sell"
    true
    (sell_qty >= 0.15 -. 1e-9);
  check
    bool
    "the released hold leaves the tracking list (only the new placement's hold remains)"
    true
    (match state.sell_holds_since_balance with
     | [ (t, q) ] -> t >= 110.0 -. 1e-9 && q >= 0.15 -. 1e-9
     | _ -> false);
  drain ()
;;

let test_unnetted_sell_hold_burst_downmove () =
  (* Violent down-move burst through the venue-feed lag: buys fill faster than the spot
     grid can offer them. Each rung's balance snapshot nets the PREVIOUS rung's
     resting-sell hold and carries the new buy, so the tradeable net never drops (delta 0)
     and the old drop-only release left every prior hold armed. Each message predates the
     new fill's credit, so that credit is pruned and cannot offset the stale hold. Without
     the message-time release the holds stack, block every sell, and inventory dumps as
     one oversized sell at grace expiry. Every rung's owed 1:1 sell must place at the
     single lot size. *)
  let symbol = "BURST_HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.15;
  (* Zero fee: buy credit equals the lot qty; a fee would perturb arithmetic but not the
     mechanism. *)
  state.maker_fee <- 0.0;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.199;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- false;
  state.position_base <- 0.199;
  state.position_initialized <- true;
  state.position_venue_ts <- 0.0;
  state.buy_credits_since_balance <- [];
  state.sell_holds_since_balance <- [];
  state.last_buy_fill_price <- None;
  state.last_buy_fill_qty <- None;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.15"
    ; grid_interval = 0.4
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let lot = 0.15 in
  (* Venue model: total base includes holds; a placed sell locks its qty. *)
  let venue_total = ref 0.199 in
  let venue_hold = ref 0.0 in
  let sold = ref [] in
  drain ();
  for i = 0 to 4 do
    let fill_now = 100.0 +. (float_of_int i *. 1.0) in
    (* 1) a buy fills at the falling price, crediting base. *)
    venue_total := !venue_total +. lot;
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:fill_now
      symbol
      (Printf.sprintf "burst_buy_%d" i)
      Dio_strategies.Strategy_common.Buy
      ~fill_price:(82.0 -. (float_of_int i *. 0.5))
      ~fill_qty:lot
      None;
    (* 2) Balance snapshot after both the new fill and the previous resting sell's hold:
       tradeable net unchanged (no drop), message newer than the armed hold. *)
    let msg_now = fill_now +. 0.5 in
    Dio_strategies.Strategy_api.reconcile_position
      ~asset_gross:(fun () -> None)
      ~state
      ~now:msg_now
      ~base_balance_age:(Some 0.0)
      ~asset_balance:(!venue_total -. !venue_hold);
    (* 3) Sell leg runs; the owed 1:1 sell must place at the single lot. *)
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:(msg_now +. 0.5)
      ~asset
      ~bid_price:(82.0 -. (float_of_int i *. 0.5))
      ~ask_price:(82.0 -. (float_of_int i *. 0.5) +. 0.01)
      ~asset_balance:(!venue_total -. !venue_hold)
      ~buy_attempted:false
      ~oracle_halted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:(Some 0.0);
    let qty =
      List.fold_left
        (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
          match o.operation, o.side with
          | Place, Sell when o.symbol = symbol -> acc +. o.qty
          | _ -> acc)
        0.0
        (Dio_strategies.Strategy_api.get_pending_orders 100)
    in
    sold := (i, qty) :: !sold;
    (* A blocked rung places nothing and locks nothing (the guarded pile-up). *)
    venue_hold := !venue_hold +. qty;
    drain ()
  done;
  let sold = List.rev !sold in
  let placed_count = List.length (List.filter (fun (_, q) -> q >= lot -. 1e-6) sold) in
  let oversized = List.exists (fun (_, q) -> q > lot +. 1e-6) sold in
  check
    bool
    "every rung of a masking down-move burst places its own 1:1 sell"
    true
    (placed_count = 5);
  check
    bool
    "no rung dumps accumulated inventory as an oversized sell"
    true
    (not oversized);
  check
    bool
    "cumulative sold base equals the burst's buy lots (no over-accumulation)"
    true
    (abs_float (List.fold_left (fun a (_, q) -> a +. q) 0.0 sold -. (5.0 *. lot)) < 1e-6)
;;

let test_unnetted_sell_hold_ignores_buy_increase () =
  (* REGRESSION (rapid-fill oversell): a sell hold was armed, then a buy fill raised the
     venue tradeable figure and bumped the per-asset freshness timestamp before the venue
     applied the hold. The old release treated any newer message as proof of netting, so
     the next 1:1 sell sized against base already committed to the resting sell and the
     venue rejected it ("HL Order Rejected: Insufficient spot balance"). An increase
     cannot have applied a sell hold: the guard stays until a flat/down message or grace. *)
  let symbol = "UNNET5/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.15;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 82.0;
  state.last_buy_fill_qty <- Some 0.15;
  state.position_base <- 0.05;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.last_seen_asset_balance <- 0.05;
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.last_balance_delta <- 0.0;
  (* The sell hold was armed at t=100 for one lot. *)
  state.sell_holds_since_balance <- [ 100.0, 0.15 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.15"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let sells_seen () =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  drain ();
  (* Message t=110 (age 1.0): tradeable 0.05 -> 0.20, a +0.15 buy-fill increase not yet
     carrying the sell's hold. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:110.0
    ~base_balance_age:(Some 1.0)
    ~asset_balance:0.20;
  check
    bool
    "the increasing message leaves the sell hold armed"
    true
    (state.sell_holds_since_balance <> []);
  check
    bool
    "the increasing message is recorded as positive for the guard"
    true
    (state.last_balance_delta > 0.0);
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:110.0
    ~asset
    ~bid_price:82.0
    ~ask_price:82.01
    ~asset_balance:0.20
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 1.0);
  check
    bool
    "no second sell is offered against base committed to the resting sell"
    true
    (not (sells_seen ()));
  drain ();
  (* Subsequent flat message (hold netted, no net move) retires the guard; the owed 1:1
     sell becomes placeable. *)
  state.just_filled_buy <- true;
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:111.0
    ~base_balance_age:(Some 1.0)
    ~asset_balance:0.20;
  check
    bool
    "the flat message is recorded as non-increasing"
    true
    (state.last_balance_delta <= 0.0);
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:111.0
    ~asset
    ~bid_price:82.0
    ~ask_price:82.01
    ~asset_balance:0.20
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 1.0);
  check bool "the owed sell places once the hold is retired" true (sells_seen ());
  drain ()
;;

let test_buy_burst_sells_safe_available () =
  (* Two settled fills behind pending credits: sell offers both, reserve untouched. *)
  let symbol = "BURST_CAP/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.0003;
  state.maker_fee <- 0.0;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.cached_qty_increment <- 0.00001;
  state.reserved_base <- 0.05;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- false;
  state.position_base <- 0.05;
  state.position_initialized <- true;
  state.position_venue_ts <- 0.0;
  state.last_seen_asset_balance <- 0.05;
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.last_balance_delta <- 0.0;
  state.sell_holds_since_balance <- [];
  state.last_buy_fill_price <- None;
  state.last_buy_fill_qty <- None;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.0003"
    ; grid_interval = 0.16
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let lot = 0.0003 in
  let placed_sell_qty () =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  let run_sell_leg ~now ~asset_balance ~buy_attempted ~oracle_halted =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:80095.0
      ~ask_price:80095.1
      ~asset_balance
      ~buy_attempted
      ~oracle_halted
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
  in
  drain ();
  (* Two buy fills land inside one feed lag; the venue figure is still the fully-reserved
     0.05, so the sizer's only inventory is the two un-netted buy credits (2 lots). *)
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.0
    symbol
    "burst_cap_buy_0"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:80095.0
    ~fill_qty:lot
    None;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.5
    symbol
    "burst_cap_buy_1"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:80095.0
    ~fill_qty:lot
    None;
  check
    bool
    "two un-netted buy credits are pending"
    true
    (abs_float
       (List.fold_left (fun a (_, q) -> a +. q) 0.0 state.buy_credits_since_balance
        -. (2.0 *. lot))
     < 1e-12);
  run_sell_leg ~now:101.0 ~asset_balance:0.05 ~buy_attempted:true ~oracle_halted:false;
  let burst_qty = placed_sell_qty () in
  check bool "a sell is placed on the burst tick" true (burst_qty > 0.0);
  check
    bool
    "the burst sells the whole safe available float (both fill credits, no reserve dip)"
    true
    (abs_float (burst_qty -. (2.0 *. lot)) < 1e-9);
  drain ();
  (* Feed reflects the buys: whole safe available still sells. *)
  state.just_filled_buy <- false;
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.sell_holds_since_balance <- [];
  state.position_base <- 0.0506;
  state.last_seen_asset_balance <- 0.0506;
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  Sell_orders.clear state.open_sell_orders;
  state.pending_orders <- [];
  run_sell_leg ~now:102.0 ~asset_balance:0.0506 ~buy_attempted:false ~oracle_halted:true;
  let swept_qty = placed_sell_qty () in
  check
    bool
    "a caught-up basis sells the whole safe available balance"
    true
    (swept_qty > lot +. 1e-9);
  drain ()
;;

let test_ghost_buy_suppressed_within_ack_grace () =
  (* REGRESSION (rapid-fill churn): a just-acked buy is not yet listed by the open-orders
     feed. The old scan saw zero open buys, no in-flight flag (the ack cleared it), and no
     amend, then purged the live buy as "GHOST_BUY_DETECTED", re-placing it into the
     rapid-fill cascade that over-sized a sell. A buy acked within the grace survives the
     feed lag; after the grace a still-absent buy is a genuine ghost. *)
  let symbol = "GHOST1/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  Sell_orders.clear state.open_sell_orders;
  state.pending_orders <- [];
  Hashtbl.clear state.sell_commitments;
  Hashtbl.clear state.amend_cooldowns;
  state.inflight_buy <- false;
  state.inflight_cancel_buy <- false;
  state.inflight_amend_buy <- false;
  state.last_buy_order_id <- Some "ack-buy-1";
  state.last_buy_order_price <- Some 100.0;
  state.reserved_quote <- 5.0;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.1"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.001
    ; taker_fee = Some 0.002
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let now = Unix.gettimeofday () in
  let feed = ref [] in
  let iter_open_orders f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
  let run_scan () =
    ignore
      (Dio_strategies.Strategy_api.sync_open_orders
         ~state
         ~now
         ~asset
         ~bid_price:100.0
         ~lot_qty:0.1
         ~iter_open_orders
         ~get_open_orders_generation:(fun () -> -1)
         ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
         ~ecfg)
  in
  (* Acked just now: the feed has not listed the buy yet. *)
  state.last_buy_ack_ts <- now;
  run_scan ();
  check
    bool
    "a freshly acked buy is not purged as a ghost"
    true
    (state.last_buy_order_id = Some "ack-buy-1");
  check
    bool
    "its quote reservation is retained within the grace"
    true
    (abs_float state.reserved_quote > 1.0);
  (* A cancel+replace replacement is amend-active until the feed lists it, even after the
     placement ack grace has elapsed. *)
  let module IA = Dio_strategies.Strategy_common.InFlightAmendments in
  ignore (IA.remove_in_flight_amendment "ack-buy-1");
  ignore (IA.remove_in_flight_amendment "ack-buy-1-new");
  IA.note_amendment_succeeded ~old_id:"ack-buy-1" ~new_id:"ack-buy-1-new";
  state.last_buy_order_id <- Some "ack-buy-1-new";
  state.last_buy_ack_ts <- now -. 20.0;
  run_scan ();
  check
    bool
    "a replacement awaiting the feed is not purged"
    true
    (state.last_buy_order_id = Some "ack-buy-1-new");
  ignore (IA.remove_in_flight_amendment "ack-buy-1");
  state.last_buy_order_id <- Some "ack-buy-1";
  (* Past the grace and still absent with no terminal event: recover it. *)
  state.last_buy_ack_ts <- now -. 20.0;
  run_scan ();
  check
    bool
    "after the grace a still-absent buy is recovered"
    true
    (state.last_buy_order_id = None);
  check
    bool
    "the stale quote reservation is released with the ghost"
    true
    (abs_float state.reserved_quote < 1e-9);
  check bool "the ghost requests a venue resync" true state.needs_resync;
  check
    bool
    "a ghost is not evidence of a fill: it must not arm the owed sell"
    false
    state.just_filled_buy
;;

let test_repeated_ghost_buy_is_latched () =
  (* REGRESSION (flapping open-orders feed): capital-exhaustion pause, phantom buy on the
     dashboard. The venue feed dropped a resting buy and then re-listed it, so the scan
     re-adopted the same id after the purge. Every cycle therefore alternated between "a
     buy rests" (no replacement placed, phantom row) and "it vanished", and each purge
     requested another user-state resync - which re-listed it. The second purge of the
     same id must evict it from the scan and the adoption path. *)
  let symbol = "GHOST2/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  Sell_orders.clear state.open_sell_orders;
  state.pending_orders <- [];
  Hashtbl.clear state.sell_commitments;
  Hashtbl.clear state.amend_cooldowns;
  Hashtbl.clear state.evicted_orders;
  Hashtbl.clear state.processed_fills;
  Hashtbl.clear state.feed_buy_index;
  state.feed_index_valid <- false;
  state.last_ghost_buy_id <- "";
  state.inflight_buy <- false;
  state.inflight_cancel_buy <- false;
  state.inflight_amend_buy <- false;
  state.last_buy_order_id <- Some "flap-buy-1";
  state.last_buy_order_price <- Some 100.0;
  state.last_buy_ack_ts <- 0.0;
  state.just_filled_buy <- false;
  state.needs_resync <- false;
  state.reserved_quote <- 5.0;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.1"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.001
    ; taker_fee = Some 0.002
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let now = Unix.gettimeofday () in
  let feed = ref [] in
  let iter_open_orders f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
  let run_scan () =
    ignore
      (Dio_strategies.Strategy_api.sync_open_orders
         ~state
         ~now
         ~asset
         ~bid_price:100.0
         ~lot_qty:0.1
         ~iter_open_orders
         ~get_open_orders_generation:(fun () -> -1)
         ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
         ~ecfg)
  in
  let list = [ "flap-buy-1", 100.0, 0.1, "buy", None ] in
  (* 1. Absent past the grace: a genuine ghost, cleared (no eviction yet - one purge may
        still be ordinary feed lag). *)
  run_scan ();
  check bool "first ghost clears buy tracking" true (state.last_buy_order_id = None);
  check
    bool
    "a single ghost is not evicted"
    false
    (Hashtbl.mem state.evicted_orders "flap-buy-1");
  check bool "first ghost requests a resync" true state.needs_resync;
  check
    bool
    "first ghost does not arm the owed sell (an absence is not a fill)"
    false
    state.just_filled_buy;
  (* The worker drains the resync request; the feed then re-lists the same id. *)
  state.needs_resync <- false;
  feed := list;
  run_scan ();
  check
    bool
    "the flapping feed re-adopts the dropped id"
    true
    (state.last_buy_order_id = Some "flap-buy-1");
  (* 2. The feed drops it again: same id, second purge. *)
  state.needs_resync <- false;
  state.just_filled_buy <- false;
  feed := [];
  run_scan ();
  check
    bool
    "the repeat ghost evicts the flapping id"
    true
    (Hashtbl.mem state.evicted_orders "flap-buy-1");
  check bool "a repeat ghost does not request another resync" false state.needs_resync;
  (* 3. The feed re-lists it once more: the evicted id must not be adopted. *)
  feed := list;
  run_scan ();
  check bool "the evicted phantom is not re-adopted" true (state.last_buy_order_id = None);
  check
    bool
    "the evicted phantom is not counted in the buy index"
    false
    (Hashtbl.mem state.feed_buy_index "flap-buy-1")
;;

let test_duplicate_buy_rejection_keeps_tracked_buy () =
  (* REGRESSION: a duplicate buy rejected after the first buy acked cleared the live buy's
     tracking and quote reservation, leaving it resting untracked at the venue. *)
  let symbol = "DUPREJ/BTC/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.last_buy_order_id <- Some "acked-live-buy";
  state.last_buy_order_price <- Some 80_462.0;
  state.reserved_quote <- 24.0;
  state.inflight_buy <- true;
  Dio_strategies.Strategy_api.Strategy.handle_order_failed
    ~now:100.0
    symbol
    Dio_strategies.Strategy_common.Buy
    "HL Order Rejected: Insufficient spot balance";
  check
    (option string)
    "a duplicate placement failure keeps the acked buy tracked"
    (Some "acked-live-buy")
    state.last_buy_order_id;
  check
    (option (float 0.01))
    "and keeps its resting price"
    (Some 80_462.0)
    state.last_buy_order_price;
  check (float 0.01) "and keeps its quote reservation" 24.0 state.reserved_quote;
  Dio_strategies.Strategy_api.Strategy.handle_order_rejected
    ~now:100.0
    symbol
    Dio_strategies.Strategy_common.Buy
    80_419.0;
  check
    (option string)
    "the duplicate's rejection (different price) does not clear the live buy"
    (Some "acked-live-buy")
    state.last_buy_order_id;
  Dio_strategies.Strategy_api.Strategy.handle_order_rejected
    ~now:100.0
    symbol
    Dio_strategies.Strategy_common.Buy
    80_462.0;
  check
    (option string)
    "the tracked buy's own rejection retires it"
    None
    state.last_buy_order_id;
  check (float 0.01) "and releases its reservation" 0.0 state.reserved_quote
;;

let test_position_ledger_bridges_unreflected_fill () =
  (* Over-accumulation desync: a buy fill fires the 1:1 sell before the venue's balance
     feed nets the fill. Sizing off the raw snapshot reads bal - reserved_base = dust and
     blocks the sell, so the buy leg chains while inventory piles up. The windowed buy
     credit overlays the just-filled qty onto the last-known venue figure, so the sale
     sizes against the fill while the feed is still pre-fill. *)
  let symbol = "LEDGER1/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.2;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.19117916;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 79.0;
  state.last_buy_fill_qty <- Some 0.2;
  (* Venue figure is the pre-fill snapshot (dust above reserve); the just-filled 0.2 rides
     the unreflected-credit overlay. *)
  state.position_base <- 0.1936;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  state.buy_credits_since_balance <- [ 999.5, 0.2 ];
  state.credit_anchor <- state.position_base;
  state.sell_holds_since_balance <- [];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* Sanity: the raw snapshot would block the sale (dust over reserve), proving the credit
     makes it placeable. *)
  check
    bool
    "stale venue snapshot alone is below the venue floor"
    true
    (0.1936 -. state.reserved_base < state.cached_qty_increment);
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1000.0
    ~asset
    ~bid_price:79.0
    ~ask_price:79.1
    ~asset_balance:0.1936
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.5);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed
  in
  check
    bool
    "unreflected fill sells the 1:1 lot despite the stale snapshot"
    true
    (sell_qty >= 0.2 -. 1e-6 && sell_qty <= 0.2 +. 1e-6);
  drain ()
;;

let test_position_reconcile_rejects_pre_fill_sample () =
  (* Regression: a positions sample requested before a sell fill can be delivered after it
     and still carry the pre-fill book. Adopting that rise resurrects the sold base and
     lets the next sell size into reserved_base. A sample whose request time predates the
     last fill must not move the ledger. *)
  let symbol = "LEDGER_PREFILL/ALPACA/ANT" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.position_base <- 0.12430422;
  state.position_initialized <- true;
  state.position_venue_ts <- 998.0;
  state.last_base_fill_ts <- 1000.0;
  state.buy_credits_since_balance <- [];
  state.sell_holds_since_balance <- [];
  (* Requested at 999, before the fill at 1000, delivered late with the pre-fill total. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.5
    ~base_balance_age:(Some 1.5)
    ~asset_balance:0.15149158;
  check
    (float 1e-12)
    "a pre-fill sample cannot raise the ledger"
    0.12430422
    state.position_base;
  (* The first post-fill sample (requested at 1002) reports the sold position. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1002.5
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.12430422;
  check (float 1e-12) "a post-fill sample still adopts" 0.12430422 state.position_base
;;

let test_position_reconcile_fee_drop_still_retires_credit () =
  (* Regression: on Hyperliquid the buy fee is subtracted from the received base, so the
     tradeable figure falls by the fee (0.00006 on 0.15) while gross rose by the whole
     fill. The drop branch used to adopt the lower figure without retiring the credit the
     gross rise proves, so the credit stayed outstanding and funded an extra sell every
     cycle - each one dipping into reserved_base. *)
  let symbol = "LEDGER3/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.position_base <- 0.55409239;
  state.position_gross <- 1.0;
  state.balance_uses_gross <- true;
  state.position_initialized <- true;
  state.position_venue_ts <- 998.0;
  state.buy_credits_since_balance <- [ 998.5, 0.14994 ];
  state.credit_anchor <- state.position_base;
  state.sell_holds_since_balance <- [];
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> Some 1.15)
    ~state
    ~now:1000.5
    ~base_balance_age:(Some 1.5)
    ~asset_balance:0.55403239;
  check
    bool
    "the fee-sized drop is still adopted"
    true
    (abs_float (state.position_base -. 0.55403239) < 1e-12);
  check
    bool
    "a buy fill under a fee-sized drop retires its credit"
    true
    (state.buy_credits_since_balance = [])
;;

let test_position_reconcile_freshness_gate () =
  (* Credits are retired by value, not timestamp: a snapshot at or above position + credit
     proves the venue reflected the fill; a newer snapshot below it does not. *)
  let symbol = "LEDGER2/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.reserved_base <- 0.19117916;
  state.position_base <- 0.4;
  state.position_initialized <- true;
  state.position_venue_ts <- 998.0;
  state.buy_credits_since_balance <- [ 998.5, 0.2 ];
  state.credit_anchor <- 0.4;
  (* A newer message (generated 999) reports a LOWER figure: adopt it, but a downward move
     cannot prove the buy was reflected, so the credit survives. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.5
    ~base_balance_age:(Some 1.5)
    ~asset_balance:0.2;
  check
    bool
    "new venue message replaces the ledger"
    true
    (abs_float (state.position_base -. 0.2) < 1e-12);
  check
    bool
    "a downward message does not retire a buy credit"
    true
    (state.buy_credits_since_balance = [ 998.5, 0.2 ]);
  (* The feed catches up to 0.6 = 0.4 + 0.2: the credit is now covered. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1002.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.6;
  check
    bool
    "the catching-up message is adopted upward"
    true
    (abs_float (state.position_base -. 0.6) < 1e-12);
  check
    bool
    "credits covered by value are retired"
    true
    (state.buy_credits_since_balance = [])
;;

let test_position_reconcile_lower_balance_cannot_dip_reserve () =
  (* After adopting a lower venue figure, the sellable figure is position_base minus
     reserve, clamped at zero; adoption cannot leave a sellable amount above the venue's
     own free inventory. *)
  let symbol = "LEDGER3/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.reserved_base <- 0.19117916;
  state.position_base <- 0.9;
  state.position_initialized <- true;
  state.position_venue_ts <- 500.0;
  state.buy_credits_since_balance <- [];
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:501.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.1936;
  check
    bool
    "ledger adopts the lower venue figure"
    true
    (abs_float (state.position_base -. 0.1936) < 1e-12);
  let available = Float.max 0.0 (state.position_base -. state.reserved_base) in
  check
    bool
    "adopted lower balance leaves no sellable amount above the venue free base"
    true
    (available <= state.position_base -. state.reserved_base +. 1e-12
     && available < state.cached_qty_increment)
;;

let test_position_seed_prunes_covered_credit () =
  (* Init race: a buy fill is processed before the first balance message, so it sits in
     the overlay; the first message was generated after the fill and already includes it.
     The seed must prune the covered credit or the fill is counted twice and a sell can
     reach reserved_base. *)
  let symbol = "LEDGER4/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.reserved_base <- 0.19117916;
  state.position_initialized <- false;
  state.position_base <- 0.0;
  state.position_venue_ts <- 0.0;
  state.buy_credits_since_balance <- [ 998.5, 0.2 ];
  state.credit_anchor <- state.position_base;
  (* First message generated at 999 (after the fill at 998.5). *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.5
    ~base_balance_age:(Some 1.5)
    ~asset_balance:0.39117916;
  check
    bool
    "first message seeds the ledger"
    true
    (abs_float (state.position_base -. 0.39117916) < 1e-12);
  check
    bool
    "seed message prunes the covered credit"
    true
    (state.buy_credits_since_balance = []);
  check
    bool
    "seeded ledger leaves only the free float above the reserve"
    true
    (abs_float (state.position_base -. state.reserved_base -. 0.2) < 1e-9)
;;

let test_position_seed_keeps_newer_credit () =
  (* Counter-case to the init race: the first message predates the fill, so it excludes
     it. The credit survives the seed so the just-filled buy remains sellable. *)
  let symbol = "LEDGER5/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.reserved_base <- 0.19117916;
  state.position_initialized <- false;
  state.position_base <- 0.0;
  state.position_venue_ts <- 0.0;
  state.buy_credits_since_balance <- [ 999.5, 0.2 ];
  state.credit_anchor <- state.position_base;
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.5
    ~base_balance_age:(Some 1.5)
    ~asset_balance:0.1936;
  check
    bool
    "seed adopts the pre-fill venue figure"
    true
    (abs_float (state.position_base -. 0.1936) < 1e-12);
  check
    bool
    "credit newer than the seed message is kept"
    true
    (List.length state.buy_credits_since_balance = 1)
;;

let test_position_stale_message_does_not_regress_ledger () =
  (* Out-of-order/replayed message with an older generation time must not lower the ledger
     (WS reconnect replay, clock skew). *)
  let symbol = "LEDGER6/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.position_base <- 0.4;
  state.position_initialized <- true;
  state.position_venue_ts <- 1000.0;
  state.buy_credits_since_balance <- [];
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.1
    ~base_balance_age:(Some 10.0)
    ~asset_balance:0.05;
  check
    bool
    "an older-generation message does not regress the ledger"
    true
    (abs_float (state.position_base -. 0.4) < 1e-12)
;;

let test_position_partial_credit_prune () =
  (* FIFO value coverage: a snapshot between the position and the expected ledger consumes
     the oldest credits up to the rise. *)
  let symbol = "LEDGER7/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.position_base <- 0.2;
  state.position_initialized <- true;
  state.position_venue_ts <- 998.0;
  state.buy_credits_since_balance <- [ 998.5, 0.1; 999.5, 0.2 ];
  state.credit_anchor <- 0.2;
  (* 0.35 covers 0.15 of the 0.3 outstanding: the 0.1 credit plus 0.05 of the 0.2. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.35;
  check
    bool
    "adopts the venue figure"
    true
    (abs_float (state.position_base -. 0.35) < 1e-12);
  check
    bool
    "only the covered credit is pruned"
    true
    (match state.buy_credits_since_balance with
     | [ (t, q) ] -> abs_float (t -. 999.5) < 1e-9 && abs_float (q -. 0.15) < 1e-9
     | _ -> false)
;;

let test_position_balance_before_fill_no_double_credit () =
  (* An independently-fed balance can adopt a buy fill before its execution event lands.
     The fill must not be re-added to the overlay, or the sell sizes the same base twice
     (production over-sell: fill 0.2, adopted 0.4, sell 0.4, insufficient-balance reject). *)
  let symbol = "LEDGER17/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.2;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.19517916;
  state.position_base <- 0.19994;
  state.position_initialized <- true;
  state.position_venue_ts <- 1000.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  (* Balance message already includes the 0.2 fill. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1001.0
    ~base_balance_age:(Some 0.0)
    ~asset_balance:0.39986;
  check
    bool
    "venue adopts the post-fill figure"
    true
    (abs_float (state.position_base -. 0.39986) < 1e-12);
  check
    bool
    "the adopted increase is tracked for attribution"
    true
    (state.attributed_balance_increase > 0.19);
  (* Execution event for the same fill arrives after the balance message. *)
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:1001.2
    symbol
    "542258992352"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:81.37
    ~fill_qty:0.2
    None;
  check
    bool
    "fill already adopted is not re-added to the overlay"
    true
    (state.buy_credits_since_balance = []);
  check
    bool
    "adopted-increase pool is drawn down"
    true
    (abs_float state.attributed_balance_increase < 1e-9);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1001.3
    ~asset
    ~bid_price:81.35
    ~ask_price:81.37
    ~asset_balance:0.39986
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.3);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed
  in
  check
    bool
    "sell sizes the one real lot, not the doubled base"
    true
    (sell_qty >= 0.2 -. 1e-6 && sell_qty <= 0.2 +. 1e-6);
  drain ()
;;

let test_position_upward_reconcile_adopts_venue () =
  (* The venue reports more than tracked (a fill never seen): the venue is authoritative,
     so adopt upward rather than keeping the stale ledger. *)
  let symbol = "LEDGER8/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.position_base <- 0.1;
  state.position_initialized <- true;
  state.position_venue_ts <- 1000.0;
  state.buy_credits_since_balance <- [];
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1001.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.5;
  check
    bool
    "missed-fill venue figure is adopted upward"
    true
    (abs_float (state.position_base -. 0.5) < 1e-12)
;;

let test_position_self_heals_without_new_timestamp () =
  (* A lost update leaves [position_venue_ts] at the message time while [position_base]
     stays at the old value. The next cycle must adopt the venue figure upward even though
     the timestamp does not advance. *)
  let symbol = "LEDGER18/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.reserved_base <- 0.19117916;
  state.position_base <- 0.1936;
  state.position_initialized <- true;
  (* The lost-update state: the ledger's timestamp is already at the message time. *)
  state.position_venue_ts <- 1000.5;
  state.buy_credits_since_balance <- [];
  state.credit_anchor <- 0.1936;
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1001.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.3936;
  check
    bool
    "a non-advancing message heals an under-reported ledger"
    true
    (abs_float (state.position_base -. 0.3936) < 1e-12);
  check
    bool
    "the healed ledger exposes the owed lot"
    true
    (state.position_base -. state.reserved_base > state.cached_qty_increment)
;;

let test_position_nan_balance_does_not_seed () =
  (* Startup/feed outage: a NaN snapshot must not seed or mutate the ledger or prune
     credits. *)
  let symbol = "LEDGER9/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.position_initialized <- false;
  state.position_base <- 0.0;
  state.position_venue_ts <- 0.0;
  state.buy_credits_since_balance <- [ 999.5, 0.2 ];
  state.credit_anchor <- state.position_base;
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1000.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:Float.nan;
  check bool "NaN balance does not seed the ledger" false state.position_initialized;
  check
    bool
    "NaN balance does not prune credits"
    true
    (List.length state.buy_credits_since_balance = 1)
;;

let test_position_buy_credit_and_sell_hold_cancel () =
  (* Churn inside the feed-lag window: the bought base is immediately offered again, so
     the pending buy credit and unnetted sell hold cancel. The sale must not size against
     base committed to the resting sell. *)
  let symbol = "LEDGER10/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.2;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.19117916;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 79.0;
  state.last_buy_fill_qty <- Some 0.2;
  state.position_base <- 0.1936;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  state.buy_credits_since_balance <- [ 999.5, 0.2 ];
  state.credit_anchor <- state.position_base;
  state.sell_holds_since_balance <- [ 999.5, 0.2 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1000.0
    ~asset
    ~bid_price:79.0
    ~ask_price:79.1
    ~asset_balance:0.1936
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.5);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed
  in
  check
    bool
    "buy credit offset by the unnetted sell hold does not place a second sell"
    true
    (sell_qty < 1e-9);
  drain ()
;;

let test_venue_gross_base_reads_base_asset_store () =
  (* Balance stores are keyed by base asset, but [asset.symbol] is the pair. Passing the
     pair straight through resolved to an empty store, so the gross basis was silently
     [None] on every Hyperliquid spot strategy - the venue this path exists for. *)
  let base_asset = "VGB_TEST" in
  let symbol = base_asset ^ "/USDC" in
  let store = Hyperliquid.Balances.get_balance_store base_asset in
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:8.45
    ~total:8.45
    "spot"
    "account";
  Hyperliquid.Balances.BalanceStore.update_wallet
    store
    ~available:2.01
    ~total:2.01
    "staking"
    "delegated";
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.15"
    ; grid_interval = 0.75
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  (* The trap: the pair-keyed store holds nothing. *)
  check
    (float 1e-9)
    "pair-keyed store is empty"
    0.0
    (Hyperliquid.Balances.get_total_balance symbol);
  (* total 10.46 - staked 2.01 = gross 8.45, above the 0.11795596 spendable figure. *)
  (match
     Dio_strategies.Strategy_api.venue_gross_base
       ~hold_netted:true
       ~asset
       ~spendable:0.11795596
   with
   | Some gross ->
     check (float 1e-6) "gross resolves from the base-asset store" 8.45 gross
   | None -> fail "expected Some gross, got None (pair symbol used for the lookup?)");
  check
    bool
    "non-hold-netted venues never read the venue gross"
    true
    (Dio_strategies.Strategy_api.venue_gross_base
       ~hold_netted:false
       ~asset
       ~spendable:0.11795596
     = None)
;;

let test_position_gross_reconcile_flat_message_clears_overlays () =
  (* REGRESSION (dip-cascade oversell): on a hold-netted venue a buy fill and a
     same-window sell hold cancel in the tradeable figure, so the balance message nets to
     flat. The net-delta reconciliation absorbed neither the buy credit nor retired the
     hold on a genuine hold change: the buy credit then rode on top of base already
     committed to the resting sell, inflating one 0.15 rung into a rejected 0.30 sell.
     Reconciling against the gross total and the hold separately absorbs the credit (gross
     rose) and retires the hold (hold rose), so the two cancel to zero. *)
  let symbol = "GROSS1/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.15;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.0922;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.position_base <- 0.0933;
  state.position_initialized <- true;
  state.position_venue_ts <- 100.0;
  state.position_gross <- 0.2433;
  state.balance_uses_gross <- true;
  state.last_seen_asset_balance <- 0.0933;
  state.buy_credits_since_balance <- [ 101.0, 0.15 ];
  state.credit_anchor <- state.position_base;
  state.attributed_balance_increase <- 0.0;
  state.sell_holds_since_balance <- [ 100.0, 0.15 ];
  state.last_balance_delta <- 0.0;
  (* Message at t=101: tradeable flat (the buy raised gross, the hold raised, they
     cancel). *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> Some 0.3933)
    ~state
    ~now:101.0
    ~base_balance_age:(Some 0.0)
    ~asset_balance:0.0933;
  check
    bool
    "gross rise absorbs the pending buy credit"
    true
    (state.buy_credits_since_balance = []);
  check
    bool
    "hold rise retires the armed sell hold"
    true
    (state.sell_holds_since_balance = []);
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let unnetted =
    Dio_strategies.Strategy_api.unnetted_sell_hold
      ~state
      ~ecfg
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  check bool "no residual unnetted sell hold" true (unnetted < 1e-9);
  let available = state.position_base -. state.reserved_base -. unnetted in
  check
    bool
    "available does not include the phantom rung"
    true
    (available <= 0.0933 -. 0.0922 +. 1e-9)
;;

let test_position_dead_feed_credit_persists () =
  (* A silent balance feed does not invalidate a real buy: the credit stays until the
     venue covers it or the base is sold, so the owed 1:1 sell still places. *)
  let symbol = "LEDGER11/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.2;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.19117916;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 79.0;
  state.last_buy_fill_qty <- Some 0.2;
  state.position_base <- 0.1936;
  state.position_initialized <- true;
  state.position_venue_ts <- 0.0;
  state.buy_credits_since_balance <- [ 900.0, 0.2 ];
  state.credit_anchor <- state.position_base;
  state.sell_holds_since_balance <- [];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1000.0
    ~asset
    ~bid_price:79.0
    ~ask_price:79.1
    ~asset_balance:0.1936
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None;
  check
    bool
    "credit survives a silent feed"
    true
    (state.buy_credits_since_balance = [ 900.0, 0.2 ]);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  check
    bool
    "the unconfirmed fill still sizes its 1:1 sale"
    true
    (List.exists
       (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
         o.operation = Dio_strategies.Strategy_common.Place
         && o.side = Dio_strategies.Strategy_common.Sell
         && o.symbol = symbol)
       pushed);
  drain ()
;;

let test_position_reserved_exceeds_ledger_clamps () =
  (* Over-reserved dust: ledger below reserved_base -> nothing sellable, no negative size. *)
  let symbol = "LEDGER12/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.2;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.98;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.19117916;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 79.0;
  state.last_buy_fill_qty <- Some 0.2;
  state.position_base <- 0.1;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  state.buy_credits_since_balance <- [];
  state.sell_holds_since_balance <- [];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1000.0
    ~asset
    ~bid_price:79.0
    ~ask_price:79.1
    ~asset_balance:0.1
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.5);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  check
    bool
    "reserved-exceeding ledger places nothing and never sizes negative"
    true
    (not
       (List.exists
          (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
            o.operation = Dio_strategies.Strategy_common.Place
            && o.side = Dio_strategies.Strategy_common.Sell
            && o.symbol = symbol)
          pushed));
  drain ()
;;

let test_position_startup_replay_records_no_credit () =
  (* Historical fills replayed at startup (above the persisted high-water mark) must not
     create live pending credits: the venue already holds that base and the seed will
     count it. *)
  let symbol = "LEDGER13/BTC/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.0002;
  state.maker_fee <- 0.0004;
  state.reserved_base <- 0.0;
  state.position_base <- 0.0;
  state.buy_credits_since_balance <- [];
  state.startup_replay <- true;
  state.last_fill_oid <- Some "1";
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:500.0
    symbol
    "2"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:77000.0
    ~fill_qty:0.0002
    None;
  check
    bool
    "startup replay records no pending buy credit"
    true
    (state.buy_credits_since_balance = []);
  check bool "startup replay does not owe a buy rung" false state.buy_rung_owed
;;

let test_position_replayed_uuid_fill_not_rebooked () =
  (* Alpaca order ids are UUIDs, so the numeric high-water cannot order them. The
     persisted applied-id list is what stops the exec ring from re-booking a fill the
     previous process already counted after a restart. *)
  let symbol = "REPLAYUUID/ANT" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.base_accumulation_enabled <- true;
  state.startup_replay <- true;
  state.last_fill_oid <- Some "11111111-1111-1111-1111-111111111111";
  state.buy_lots <- [ 95.0, 0.02 ];
  state.applied_fill_ids <- [ "22222222-2222-2222-2222-222222222222" ];
  (* The state loader seeds the in-memory guard from the persisted ids. *)
  Hashtbl.replace state.processed_fills "22222222-2222-2222-2222-222222222222" ();
  Queue.push "22222222-2222-2222-2222-222222222222" state.processed_fills_queue;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.0
    symbol
    "22222222-2222-2222-2222-222222222222"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:95.0
    ~fill_qty:0.02
    None;
  check int "replayed booked fill adds no lot" 1 (List.length state.buy_lots);
  check (float 0.) "existing lot qty untouched" 0.02 (snd (List.hd state.buy_lots))
;;

let test_first_adoption_reconciles_replayed_lots () =
  (* A restart replays the unsold tail of the exec ring. Once the venue's holding is
     adopted, the surplus is dropped: only the base the account actually holds may remain
     in the queue. *)
  let symbol = "RECONCILE_LOTS/ANT" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.base_accumulation_enabled <- true;
  state.reserved_base <- 0.0;
  state.position_initialized <- false;
  state.position_base <- 0.08;
  state.buy_lots
  <- [ 100.5, 0.02
     ; 98.95, 0.02
     ; 98.54, 0.02
     ; 98.23, 0.02
     ; 100.5, 0.02
     ; 98.95, 0.02
     ; 98.54, 0.02
     ; 98.23, 0.02
     ; 100.5, 0.02
     ; 98.95, 0.02
     ; 98.54, 0.02
     ; 98.23, 0.02
     ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "2(min)"
    ; grid_interval = 1.0
    ; sell_mult = "0.99"
    ; strategy = "Ladder"
    ; maker_fee = None
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  Dio_strategies.Strategy_api.reconcile_lots_to_inventory ~asset ~state;
  let total = List.fold_left (fun acc (_, q) -> acc +. q) 0.0 state.buy_lots in
  check int "replay copies collapse to the held base" 4 (List.length state.buy_lots);
  check (float 1e-9) "queue sums to the venue holding" 0.08 total
;;

let test_reconcile_lots_skips_hold_netted_venues () =
  (* A hold-netted venue can be adopted as 0 before its first snapshot. Trimming against
     that would erase cost basis that is still held. *)
  let symbol = "RECONCILE_KRAKEN/XMR" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  state.base_accumulation_enabled <- true;
  state.reserved_base <- 0.0;
  state.position_base <- 0.0;
  state.buy_lots <- [ 600.0, 0.02 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "min"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = None
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  Dio_strategies.Strategy_api.reconcile_lots_to_inventory ~asset ~state;
  check int "hold-netted venue leaves lots untouched" 1 (List.length state.buy_lots)
;;

let test_position_gross_venue_sell_fill_decrements () =
  (* Gross-balance venues (Alpaca) report the full holding, so the ledger falls by the
     sold qty at fill, clamped at zero. *)
  let symbol = "LEDGER14/QQQ" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.grid_qty <- 0.5;
  state.cached_sell_mult <- 0.9;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  state.accumulation_buffer <- 0.0;
  state.position_base <- 0.1;
  state.position_initialized <- true;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 0.5;
  state.base_accumulation_enabled <- false;
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:600.0
    symbol
    "gross-sell-1"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:101.0
    ~fill_qty:0.5
    None;
  check
    bool
    "gross venue sell fill decrements the ledger and clamps at zero"
    true
    (state.position_base = 0.0)
;;

let test_position_accumulation_sell_fill_keeps_ledger () =
  (* Accumulation venues net the resting-sell hold, so the venue figure - and therefore
     the ledger - does not move on a sell fill; the reconciliation absorbs the netting.
     Decrementing here would double-count. *)
  let symbol = "LEDGER15/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.grid_qty <- 0.2;
  state.cached_sell_mult <- 0.98;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  state.accumulation_buffer <- 0.0;
  state.position_base <- 0.4;
  state.position_initialized <- true;
  state.last_buy_fill_price <- Some 79.0;
  state.last_buy_fill_qty <- Some 0.2;
  state.base_accumulation_enabled <- false;
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  state.buy_credits_since_balance <- [ 599.0, 0.2 ];
  state.credit_anchor <- state.position_base;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:600.0
    symbol
    "accum-sell-1"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:79.1
    ~fill_qty:0.2
    None;
  check
    bool
    "accumulation venue sell fill leaves the ledger untouched"
    true
    (abs_float (state.position_base -. 0.4) < 1e-12);
  check
    bool
    "selling the credited base retires the unreflected-buy bridge"
    true
    (state.buy_credits_since_balance = [])
;;

let test_position_asset_low_recovery_sees_pending_credit () =
  (* Recovery must use the fill-aware ledger, or a latched asset_low never clears on the
     fill tick and sells stay wedged after a burst rejection. *)
  let symbol = "LEDGER16/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.reserved_base <- 0.19117916;
  state.position_base <- 0.1936;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  state.buy_credits_since_balance <- [ 999.5, 0.2 ];
  state.credit_anchor <- state.position_base;
  state.asset_low <- true;
  state.last_seen_asset_balance <- 0.1936;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  Dio_strategies.Strategy_api.evaluate_asset_low_recovery
    ~state
    ~now:1000.0
    ~base_balance_age:(Some 0.5)
    ~ecfg
    ~asset
    ~asset_balance:0.1936
    ~price:100.0
    ~lot_qty:0.2
    ~unnetted_hold:0.0;
  check
    bool
    "asset_low clears on the fill-aware ledger even with a stale spot snapshot"
    false
    state.asset_low;
  check
    bool
    "recovery arms the sell+buy resume flag"
    true
    state.resuming_after_balance_flag
;;

let test_asset_low_sells_non_reserved_residual () =
  (* A rejected sell latches [asset_low], but that latch must not suppress selling base
     that is genuinely free. The leg offers [available_base] - ledger minus
     [reserved_base] and committed sells - even when the owed 1:1 lot is larger, and
     clamps the order to that residual instead of holding the whole fill. *)
  let symbol = "ASSETLOW_RESIDUAL/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.18;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.01;
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.16;
  state.position_base <- 0.2;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.last_seen_asset_balance <- 0.2;
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 88.0;
  state.last_buy_fill_qty <- Some 0.18;
  state.asset_low <- true;
  state.inflight_sell <- false;
  state.persisted_sell_levels <- [];
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.18"
    ; grid_interval = 0.36
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:88.0
    ~ask_price:88.1
    ~asset_balance:0.2
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.1);
  let placed =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  check
    (float 1e-9)
    "asset_low sells the non-reserved residual, not the whole owed lot"
    0.04
    placed;
  check
    (float 1e-12)
    "the residual sell never crosses reserved_base"
    0.16
    state.reserved_base;
  check bool "a successful residual sell clears asset_low" false state.asset_low;
  drain ()
;;

let test_asset_low_residual_below_floor_stays_blocked () =
  (* The residual escape hatch is bounded by the venue floor: dust that cannot be placed
     keeps the latch (and the bracket) intact instead of issuing a doomed sell. *)
  let symbol = "ASSETLOW_DUST/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.18;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.01;
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.16;
  state.position_base <- 0.163;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.last_seen_asset_balance <- 0.163;
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 88.0;
  state.last_buy_fill_qty <- Some 0.18;
  state.asset_low <- true;
  state.inflight_sell <- false;
  state.persisted_sell_levels <- [];
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.18"
    ; grid_interval = 0.36
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:88.0
    ~ask_price:88.1
    ~asset_balance:0.163
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.1);
  let sells =
    List.filter
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  check bool "sub-floor residual does not issue a sell" true (sells = []);
  check bool "sub-floor residual keeps asset_low latched" true state.asset_low;
  drain ()
;;

let test_position_kraken_asset_low_recovery_sees_pending_credit () =
  (* Kraken gates recovery on a balance increase. That increase must be read off the
     fill-aware ledger: a just-filled buy raises [position_base + unreflected] before the
     poll nets it, and gating on the raw snapshot left [asset_low] latched through the
     whole credit window - buys kept amending while sells stayed wedged. *)
  let symbol = "LEDGER17/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  state.cached_venue_min_qty <- 0.001;
  state.reserved_base <- 0.0096;
  state.position_base <- 0.046;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  state.last_seen_asset_balance <- 0.046;
  state.buy_credits_since_balance <- [ 1000.5, 0.04 ];
  state.credit_anchor <- state.position_base;
  state.attributed_balance_increase <- 0.0;
  state.asset_low <- true;
  state.inflight_sell <- true;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.04"
    ; grid_interval = 0.16
    ; sell_mult = "0.98"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0016
    ; taker_fee = None
    ; accumulation_buffer = 0.3
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  Dio_strategies.Strategy_api.evaluate_asset_low_recovery
    ~state
    ~now:1001.0
    ~base_balance_age:(Some 0.5)
    ~ecfg
    ~asset
    ~asset_balance:0.046
    ~price:1.0
    ~lot_qty:0.04
    ~unnetted_hold:0.0;
  check
    bool
    "kraken asset_low clears on the fill-aware ledger though the raw poll is unchanged"
    false
    state.asset_low;
  check bool "recovery clears the in-flight sell latch" false state.inflight_sell
;;

let test_position_sell_hold_releases_fifo_on_netting () =
  (* A resting sell's hold is retired only by an observed tradeable drop, and drops retire
     the OLDEST hold first. Per-hold baselines were gameable: an older hold netting
     dropped tradeable below a newer hold's baseline and released the newer, un-netted
     hold, over-offering a full lot. Buys only raise tradeable, so they must never consume
     a hold. *)
  let symbol = "LEDGER18/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.sell_holds_since_balance <- [ 1000.0, 0.15; 1001.0, 0.15 ];
  state.position_base <- 0.5;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  (* A 0.15 tradeable drop (the older hold netting) must retire only the oldest hold,
     leaving the newer one outstanding. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1002.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.35;
  check
    bool
    "a drop retires the oldest hold only (FIFO)"
    true
    (state.sell_holds_since_balance = [ 1001.0, 0.15 ]);
  check
    bool
    "the adopted drop is reflected in the ledger"
    true
    (abs_float (state.position_base -. 0.35) < 1e-12);
  (* A buy-driven increase (delta > 0) must not consume any hold. *)
  state.sell_holds_since_balance <- [ 1003.0, 0.2 ];
  state.position_base <- 0.35;
  state.position_venue_ts <- 1002.0;
  Dio_strategies.Strategy_api.reconcile_position
    ~asset_gross:(fun () -> None)
    ~state
    ~now:1004.0
    ~base_balance_age:(Some 0.5)
    ~asset_balance:0.5;
  check
    bool
    "a buy-driven increase does not consume a sell hold"
    true
    (state.sell_holds_since_balance = [ 1003.0, 0.2 ])
;;

let test_sell_never_offers_locked_inventory () =
  (* REGRESSION (production XMR over-sell): base committed to a resting sell must never be
     offered again when the venue figure is gross or the open-order feed dropped the
     order. Kraken nets holds from the same feed the ledger tracks, so a dropped feed
     frees that base there and the ledger excess must compensate. reserved 0.0048 +
     resting sell 0.0388 + gross holding 0.0836 (incl. just-filled 0.04 buy): only 0.04
     sellable, not 0.0788. *)
  let symbol = "LEDGER19/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 0.04;
  state.maker_fee <- 0.0;
  state.cached_sell_mult <- 1.0;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.0048;
  state.position_base <- 0.0836;
  state.position_initialized <- true;
  state.position_venue_ts <- 999.0;
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.sell_holds_since_balance <- [];
  state.open_sell_orders <- Sell_orders.of_list [ "resting-sell", 537.78, 0.0388 ];
  set_sell_commitments
    state.sell_commitments
    [ "resting-sell", 537.78, 0.0388, true, true, 0.0 ];
  state.feed_locked_sell_base <- 0.0;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 528.83;
  state.last_buy_fill_qty <- Some 0.04;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.04"
    ; grid_interval = 0.16
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1000.0
    ~asset
    ~bid_price:528.83
    ~ask_price:528.90
    ~asset_balance:0.0836
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:(Dio_strategies.Strategy_api.committed_sell_base state)
    ~base_balance_age:(Some 0.5);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell_qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      pushed
  in
  check
    bool
    "locked resting-sell base is never offered again (sells only the free 0.04)"
    true
    (abs_float (sell_qty -. 0.04) < 1e-6);
  check
    bool
    "the over-sell amount (gross - reserved = 0.0788) is impossible"
    true
    (sell_qty < 0.0788 -. 1e-6);
  (* Dispatch arms the ledger: the new sell joins the resting one. *)
  check
    bool
    "the dispatched sell is added to the commitment ledger"
    true
    (abs_float (Dio_strategies.Strategy_api.committed_sell_base state -. 0.0788) < 1e-6);
  drain ()
;;

let test_inflight_sell_commitment_survives_feed_gap () =
  (* The in-flight sell ledger keeps base committed across the venue feed on venues
     deriving holds from that same feed (Kraken): a dispatched sell is reserved before the
     feed lists it; the feed refreshes its qty while listed; a feed that stops listing a
     live order (reconnect/truncated snapshot) does not free the base until the terminal
     event. This makes the Kraken/IBKR/Lighter failure impossible. Hyperliquid nets holds
     from its own state, so it trusts the feed and evicts instead (see
     test_sell_commitment_lifecycle_all_venues). *)
  let symbol = "LEDGER20/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  Sell_orders.clear state.open_sell_orders;
  Hashtbl.clear state.sell_commitments;
  state.pending_orders <- [];
  state.last_buy_order_id <- None;
  state.last_buy_order_price <- None;
  state.inflight_sell <- false;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 0.16
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let now = Unix.gettimeofday () in
  let feed = ref [] in
  let iter_open_orders f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
  let locked () =
    let _, _, _, locked, _, _, _ =
      Dio_strategies.Strategy_api.sync_open_orders
        ~state
        ~now
        ~asset
        ~bid_price:100.0
        ~lot_qty:0.2
        ~iter_open_orders
        ~get_open_orders_generation:(fun () -> -1)
        ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
        ~ecfg
    in
    locked
  in
  (* 1) Dispatched, not yet acked/listed: the base is already committed. *)
  Dio_strategies.Strategy_api.arm_sell_commitment
    ~state
    ~id:"pending_sell_100.00"
    ~price:100.0
    ~qty:0.2;
  let l1 = locked () in
  check
    bool
    "a dispatched, not-yet-listed sell stays committed"
    true
    (abs_float (l1 -. 0.2) < 1e-9);
  check
    bool
    "the in-flight sell is merged into the open-order view"
    true
    (Sell_orders.exists_id state.open_sell_orders "pending_sell_100.00");
  (* 2) Ack re-keys to the venue id; still not listed. *)
  Dio_strategies.Strategy_api.rekey_sell_commitment
    ~state
    ~old_id:"pending_sell_100.00"
    ~new_id:"venue-1"
    ~price:100.5
    ~qty:0.2
    ~acked:true;
  let l2 = locked () in
  check
    bool
    "an acked sell stays committed before the feed lists it"
    true
    (abs_float (l2 -. 0.2) < 1e-9);
  (* 3) The feed lists it and then refreshes the remaining qty. *)
  feed := [ "venue-1", 100.5, 0.2, "sell", None ];
  let l3 = locked () in
  check bool "a feed-listed sell stays committed" true (abs_float (l3 -. 0.2) < 1e-9);
  feed := [ "venue-1", 100.5, 0.12, "sell", None ];
  let l4 = locked () in
  check
    bool
    "the feed refreshes the committed remaining qty"
    true
    (abs_float (l4 -. 0.12) < 1e-9);
  (* 4) Feed drops the live order: base stays committed (Kraken reconnect/ truncation
     case). *)
  feed := [];
  let l5 = locked () in
  check
    bool
    "a feed-dropped live sell stays committed (no free base)"
    true
    (abs_float (l5 -. 0.12) < 1e-9);
  (* 5) Only a terminal event releases it. *)
  Dio_strategies.Strategy_api.remove_sell_commitment ~state ~id:"venue-1";
  let l6 = locked () in
  check bool "a terminal event releases the commitment" true (l6 < 1e-12)
;;

let test_sub_minimum_qty_sell_places () =
  (* Sells are not floored at the venue qty minimum; only the quote-notional floor gates
     them (accrual sells sell_mult x qty and residual inventory legitimately size below
     the lot minimum). Sellable inventory above reserved rounds to 0.55, far below the
     deliberately impossible 10 BTC qty floor, yet places because its notional clears the
     $1-style floor. *)
  let symbol = "SUBMINQTY/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.5;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  (* Impossible base-quantity floor; the real gate is the notional one. *)
  state.cached_venue_min_qty <- 10.0;
  state.cached_venue_min_notional <- 1.0;
  state.reserved_base <- 0.5;
  state.accumulated_profit <- 1.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 62369.0;
  state.last_buy_fill_qty <- Some 0.5;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.5"
    ; grid_interval = 0.75
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:62369.0
    ~ask_price:62370.0
    ~asset_balance:1.05
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell_qty =
    List.find_map
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        if o.operation = Dio_strategies.Strategy_common.Place
           && o.side = Dio_strategies.Strategy_common.Sell
           && o.symbol = symbol
        then Some o.qty
        else None)
      pushed
  in
  (* target_q = 0.5 (fill qty); available = 1.05 - 0.5 = 0.55 >= 0.5. Places for available
     (0.55) despite being under cached_venue_min_qty (10.0). *)
  check
    (option (float 1e-9))
    "sub-minimum qty sell places at target sell qty"
    (Some 0.55)
    sell_qty;
  check bool "latch cleared after the sub-minimum sell placed" false state.just_filled_buy
;;

let test_balance_checking () =
  check
    bool
    "sufficient buy balance"
    true
    (Dio_strategies.Strategy_api.can_place_buy_order 0.001 100.0 50.0);
  check
    bool
    "insufficient buy balance"
    false
    (Dio_strategies.Strategy_api.can_place_buy_order 0.001 10.0 50.0);
  check
    bool
    "sufficient sell balance"
    true
    (Dio_strategies.Strategy_api.can_place_sell_order 0.001 1.0 0.001);
  check
    bool
    "insufficient sell balance"
    false
    (Dio_strategies.Strategy_api.can_place_sell_order 0.001 0.0005 0.001)
;;

let test_order_acknowledgment () =
  let state = Dio_strategies.Strategy_api.get_strategy_state "TEST/USD" in
  state.pending_orders
  <- ("test123", Dio_strategies.Strategy_common.Buy, 50000.0, Unix.time ())
     :: state.pending_orders;
  (* A venue ack must clear a ghost eviction. *)
  Hashtbl.replace
    state.evicted_orders
    "order456"
    (Unix.gettimeofday () +. 900.0, Dio_strategies.Strategy_common.Buy);
  Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
    ~now:0.0
    "TEST/USD"
    "order456"
    Dio_strategies.Strategy_common.Buy
    50000.0;
  check (option string) "buy order id updated" (Some "order456") state.last_buy_order_id;
  check
    bool
    "a venue ack clears a ghost eviction"
    false
    (Hashtbl.mem state.evicted_orders "order456")
;;

let test_order_cancellation () =
  let state = Dio_strategies.Strategy_api.get_strategy_state "TEST2/USD" in
  state.last_buy_order_id <- Some "buy123";
  state.last_buy_order_price <- Some 49000.0;
  state.open_sell_orders
  <- Sell_orders.of_list [ "sell456", 51000.0, 1.0; "sell789", 52000.0, 1.0 ];
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
    ~now:0.0
    "TEST2/USD"
    "buy123"
    Dio_strategies.Strategy_common.Buy
    None;
  check (option string) "buy order id cleared" None state.last_buy_order_id;
  check (option (float 0.)) "buy order price cleared" None state.last_buy_order_price
;;

let test_order_cancellation_matches_client_order_id () =
  (* Lighter (and similar): strategy may still track client index while the execution feed
     reports exchange order_index on cancel. *)
  let state = Dio_strategies.Strategy_api.get_strategy_state "TEST_CLID/USD" in
  state.last_buy_order_id <- Some "1";
  state.last_buy_order_price <- Some 2200.0;
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
    ~now:0.0
    "TEST_CLID/USD"
    "577023702126926647"
    Dio_strategies.Strategy_common.Buy
    (Some "1");
  check (option string) "buy cleared via cl_ord_id alias" None state.last_buy_order_id;
  check (option (float 0.)) "buy price cleared" None state.last_buy_order_price
;;

let test_cancel_mid_amend_keeps_pending_marker () =
  (* A cancel for the old id during a cancel+replace amendment is the amendment's side
     effect. Dropping its [pending_amend_] marker there made the rung look un-amended for
     the rest of the replace window, so the persisted-ladder reconcile restored it and the
     venue rejected the duplicate with "insufficient qty available" (SMH 403 storm). The
     amendment's own terminal event retires the marker. *)
  let symbol = "MID_AMEND_CANCEL/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  let module IA = Dio_strategies.Strategy_common.InFlightAmendments in
  ignore (IA.remove_in_flight_amendment "old-1");
  state.pending_orders
  <- [ "pending_amend_old-1", Dio_strategies.Strategy_common.Sell, 101.0, 0.0 ];
  ignore (IA.add_in_flight_amendment "old-1");
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
    ~now:0.0
    symbol
    "old-1"
    Dio_strategies.Strategy_common.Sell
    None;
  check
    bool
    "pending amend marker survives the amendment's cancel event"
    true
    (List.exists
       (fun (id, _, _, _) -> String.equal id "pending_amend_old-1")
       state.pending_orders);
  Dio_strategies.Strategy_api.Strategy.handle_order_amended
    ~now:0.0
    symbol
    "old-1"
    "new-1"
    Dio_strategies.Strategy_common.Sell
    101.0;
  check
    bool
    "amendment completion retires the marker"
    true
    (not
       (List.exists
          (fun (id, _, _, _) -> String.equal id "pending_amend_old-1")
          state.pending_orders));
  ignore (IA.remove_in_flight_amendment "old-1")
;;

let test_same_id_amend_stays_in_lifecycle () =
  (* A Hyperliquid modify ack without a replacement oid comes back as a same-id "amend".
     Keep the symbol's old id in the event-driven amend lifecycle so the excess sweep
     cannot mistake the old/replacement pair for duplicate buys while the feed binds the
     real new id. *)
  let symbol = "SAME_ID_AMEND/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.pending_orders <- [];
  state.last_buy_order_id <- Some "old";
  state.last_buy_order_price <- Some 100.0;
  Hashtbl.reset state.amend_cooldowns;
  ignore
    (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment "old");
  Dio_strategies.Strategy_api.Strategy.handle_order_amended
    ~now:100.0
    symbol
    "old"
    "old"
    Dio_strategies.Strategy_common.Buy
    101.0;
  check
    bool
    "same-id Hyperliquid ack stays in the amend lifecycle"
    true
    (Dio_strategies.Strategy_common.InFlightAmendments.is_amend_lifecycle_active "old");
  (* The executor resolves the replacement on a later ack: the old id stays recognized and
     the new id becomes a replacement target until the recognition window ages out. *)
  Dio_strategies.Strategy_common.InFlightAmendments.note_amendment_succeeded
    ~old_id:"old"
    ~new_id:"new";
  check
    bool
    "resolved amend registers the replacement target"
    true
    (Dio_strategies.Strategy_common.InFlightAmendments.is_replacement_target "new");
  ignore
    (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment "old")
;;

let test_cancel_replace_amend_has_no_timer_gate () =
  (* SPCX regression: a successful Alpaca fractional amend is a cancel+replace. The amend
     lifecycle is event-driven (no per-order cooldown), but the replacement id the venue
     just produced is held for the feed-ack window: re-amending it immediately made the
     venue cancel an order it was still accepting, and the fallback cancel then timed out
     with no replacement placed. *)
  let module IA = Dio_strategies.Strategy_common.InFlightAmendments in
  let symbol = "AMEND_HF/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.pending_orders <- [];
  state.last_buy_order_id <- Some "old";
  state.last_buy_order_price <- Some 100.0;
  state.inflight_amend_buy <- true;
  Hashtbl.reset state.amend_cooldowns;
  ignore (IA.remove_in_flight_amendment "old");
  ignore (IA.remove_in_flight_amendment "new");
  (* The executor resolves the replace before the Amended event reaches the domain. *)
  IA.note_amendment_succeeded ~old_id:"old" ~new_id:"new";
  Dio_strategies.Strategy_api.Strategy.handle_order_amended
    ~now:100.0
    symbol
    "old"
    "new"
    Dio_strategies.Strategy_common.Buy
    101.0;
  check
    (option string)
    "tracking rekeyed to the replacement"
    (Some "new")
    state.last_buy_order_id;
  check
    bool
    "no timer entry for the replacement id"
    false
    (Hashtbl.mem state.amend_cooldowns "new");
  (* Fully event-driven: the gate is the venue's open-order delta listing the replacement
     and the venue confirming its status, not a clock. *)
  Hashtbl.reset state.feed_buy_index;
  state.feed_index_valid <- true;
  check
    bool
    "unlisted replacement is not amendable"
    false
    (Dio_strategies.Strategy_api.amend_allowed
       ~state
       ~symbol
       ~order_id:"new"
       ~target_price:102.0
       ~current_price_rounded:101.0
       ~price_diff:1.0
       ~min_move_threshold:0.01);
  (* The feed delta that carries the venue's ack adds it, but Alpaca still has the
     replacement routing (pending_new): amending now parks the cancel and fails. *)
  Hashtbl.replace state.feed_buy_index "new" (101.0, 0.02);
  let mk_order status : Alpaca.Executions.open_order_internal =
    { order_id = "new"
    ; symbol
    ; side = Dio_exchange.Exchange_intf.Types.Buy
    ; qty = 0.02
    ; cum_qty = 0.0
    ; remaining_qty = 0.02
    ; limit_price = Some 101.0
    ; status
    ; user_ref = None
    ; cl_ord_id = None
    }
  in
  Alpaca.Executions.upsert_open_order
    symbol
    (mk_order Dio_exchange.Exchange_intf.Types.Pending);
  check
    bool
    "listed but venue-pending replacement is not amendable"
    false
    (Dio_strategies.Strategy_api.amend_allowed
       ~state
       ~symbol
       ~order_id:"new"
       ~target_price:102.0
       ~current_price_rounded:101.0
       ~price_diff:1.0
       ~min_move_threshold:0.01);
  Alpaca.Executions.upsert_open_order
    symbol
    (mk_order Dio_exchange.Exchange_intf.Types.New);
  check
    bool
    "venue-confirmed replacement is amendable on the next event"
    true
    (Dio_strategies.Strategy_api.amend_allowed
       ~state
       ~symbol
       ~order_id:"new"
       ~target_price:102.0
       ~current_price_rounded:101.0
       ~price_diff:1.0
       ~min_move_threshold:0.01);
  Alpaca.Executions.remove_open_order symbol "new";
  Hashtbl.reset state.feed_buy_index;
  ignore (IA.remove_in_flight_amendment "old");
  ignore (IA.remove_in_flight_amendment "new")
;;

let test_order_rejection () =
  let state = Dio_strategies.Strategy_api.get_strategy_state "TEST3/USD" in
  state.pending_orders
  <- [ "test123", Dio_strategies.Strategy_common.Sell, 51000.0, Unix.time () ];
  Dio_strategies.Strategy_api.Strategy.handle_order_rejected
    ~now:0.0
    "TEST3/USD"
    Dio_strategies.Strategy_common.Sell
    51000.0;
  check bool "pending orders cleared" true (List.length state.pending_orders = 0)
;;

(* TIF/ALO reject recovery: a violent move can make the trailing buy's amend or placement
   die to a TIF/ALO/post-only reject. Without recovery the asset sits buyless for the
   entire oracle-INACTIVE window (the halt's "no open buy" rule turns the transient reject
   into an indefinite gap). The recovery latch arms on TIF kill paths and never on
   insufficient-balance or stale-cancel paths. *)
let test_tif_recovery_armed_on_amendment_failed () =
  let symbol = "TIFREC1/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.tif_recovery_pending <- false;
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "tiford1"
    Dio_strategies.Strategy_common.Buy
    "Alo order would cross: badAloPxRejected";
  check
    bool
    "amendment TIF reject arms the recovery latch"
    true
    state.tif_recovery_pending;
  check bool "recovery timestamp recorded" true (state.tif_recovery_since > 0.0);
  drain ()
;;

let test_tif_recovery_not_armed_on_non_tif_amend_failure () =
  let symbol = "TIFREC2/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.tif_recovery_pending <- false;
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "tiford2"
    Dio_strategies.Strategy_common.Buy
    "too many cumulative requests (rate limited)";
  check
    bool
    "non-terminal amend failure keeps tracking (no recovery latch)"
    false
    state.tif_recovery_pending;
  drain ()
;;

(* Alpaca reports a terminal order on the amend/fallback-cancel path as
   [order is already in "filled" state] (JSON-escaped in the reason). This is a terminal
   order-gone failure, not transient: tracking clears and the id is evicted so the
   open-orders scan cannot re-adopt the stale venue cache entry and re-issue the same
   failed cancel+replace every cooldown. *)
let test_alpaca_filled_amend_failure_clears_tracking () =
  let symbol = "TERM1/SMH/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.tif_recovery_pending <- false;
  state.last_buy_order_id <- Some "ab4f2af3";
  state.last_buy_order_price <- Some 566.63;
  Hashtbl.remove state.evicted_orders "ab4f2af3";
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "ab4f2af3"
    Dio_strategies.Strategy_common.Buy
    {|Fallback cancel_order failed: HTTP 422 cancelling ab4f2af3: {"code":42210000,"message":"order is already in \"filled\" state"}|};
  check
    (option string)
    "terminal amend failure clears tracked buy id"
    None
    state.last_buy_order_id;
  check
    bool
    "terminal amend failure evicts stale order from scan"
    true
    (Hashtbl.mem state.evicted_orders "ab4f2af3");
  check
    bool
    "terminal (non-TIF) amend failure does not arm recovery"
    false
    state.tif_recovery_pending;
  drain ()
;;

(* Alpaca closes a filled/canceled order on the amend path with code 42210000
   ["order is not open"]. Matching none of the earlier classifiers kept tracking on a dead
   id: the symbol re-issued the same amend on every book tick (the 422 storm) and never
   placed a fresh buy because a tracked buy counted as a resting one. *)
let test_alpaca_not_open_amend_failure_clears_tracking () =
  let symbol = "NOTOPEN/SMH/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.tif_recovery_pending <- false;
  state.last_buy_order_id <- Some "7f919d2f";
  state.last_buy_order_price <- Some 135.14;
  Hashtbl.remove state.evicted_orders "7f919d2f";
  Hashtbl.remove state.amend_cooldowns "7f919d2f";
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "7f919d2f"
    Dio_strategies.Strategy_common.Buy
    {|HTTP 422: {"code":42210000,"message":"order is not open"}|};
  check
    (option string)
    "order-is-not-open amend failure clears tracked buy id"
    None
    state.last_buy_order_id;
  check
    bool
    "order-is-not-open amend failure evicts the dead id"
    true
    (Hashtbl.mem state.evicted_orders "7f919d2f");
  check
    bool
    "order-is-not-open amend failure retries without a cooldown"
    false
    (Hashtbl.mem state.amend_cooldowns "7f919d2f");
  drain ()
;;

(* The fractional cancel+replace cancels the old order, then suppresses the replacement
   because the cancel raced a partial fill. No order exists afterwards, so keeping the old
   id tracked wedges the buy leg on a dead id. *)
let test_alpaca_cancel_replace_race_clears_tracking () =
  let symbol = "RACEFIL/SMH/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.last_buy_order_id <- Some "race-1";
  state.last_buy_order_price <- Some 135.14;
  Hashtbl.remove state.evicted_orders "race-1";
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "race-1"
    Dio_strategies.Strategy_common.Buy
    "Fallback cancel raced a fill (0.00007227 filled); replacement suppressed";
  check
    (option string)
    "raced-fill cancel+replace clears tracked buy id"
    None
    state.last_buy_order_id;
  check
    bool
    "raced-fill cancel+replace evicts the dead id"
    true
    (Hashtbl.mem state.evicted_orders "race-1");
  drain ()
;;

(* A failure that leaves the order live at the venue (the cancel had not settled) emits no
   terminal event, so without a backoff the next book tick re-dispatches the same amend. *)
let test_unsettled_amend_failure_backs_off () =
  let symbol = "UNSETTL/SMH/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.last_buy_order_id <- Some "settle-1";
  state.last_buy_order_price <- Some 135.14;
  Hashtbl.remove state.amend_cooldowns "settle-1";
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "settle-1"
    Dio_strategies.Strategy_common.Buy
    "Fallback cancel still pending at venue after 15s; replacement deferred";
  check
    (option string)
    "unsettled cancel keeps the resting order tracked"
    (Some "settle-1")
    state.last_buy_order_id;
  check
    bool
    "unsettled cancel backs the next amend off past the settle window"
    true
    (match Hashtbl.find_opt state.amend_cooldowns "settle-1" with
     | Some expiry -> expiry >= 116.0
     | None -> false);
  drain ()
;;

(* Regression: "insufficient qty available for order" on Alpaca's fractional
   cancel-and-replace path is a *replacement placement* rejection - the original order is
   still resting and holding the shares. Classifying it as order-gone cleared tracking,
   released the commitment and pushed a cancel, so every cooldown re-issued the same
   doomed amend (the repeating 403/422 storm). *)
let test_unconfirmed_amend_deferral_has_no_backoff () =
  (* The order is still routing; the store listing it is the retry event, so the deferral
     must not arm a cooldown (which would delay the amend past the listing). *)
  let symbol = "DEFER_AMEND/ANT" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.last_buy_order_id <- Some "defer-1";
  state.last_buy_order_price <- Some 92.0;
  Hashtbl.remove state.amend_cooldowns "defer-1";
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "defer-1"
    Dio_strategies.Strategy_common.Buy
    "order not yet confirmed by the venue";
  check
    (option string)
    "unconfirmed amend keeps tracking"
    (Some "defer-1")
    state.last_buy_order_id;
  check
    bool
    "unconfirmed amend arms no cooldown"
    false
    (Hashtbl.mem state.amend_cooldowns "defer-1");
  drain ()
;;

let test_insufficient_qty_amend_failure_keeps_tracking () =
  let symbol = "HELDQ/SMH/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.last_buy_order_id <- Some "held-1";
  state.last_buy_order_price <- Some 639.07;
  Hashtbl.remove state.amend_cooldowns "held-1";
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "held-1"
    Dio_strategies.Strategy_common.Buy
    {|Fallback place_order failed: HTTP 403: {"available":"0.075312","code":40310000,"existing_qty":"4.679856001","held_for_orders":"4.604544001","message":"insufficient qty available for order (requested: 2.015100004, available: 0.075312)"}|};
  check
    (option string)
    "held-qty amend failure keeps the resting order tracked"
    (Some "held-1")
    state.last_buy_order_id;
  check
    bool
    "held-qty amend failure applies no timer cooldown"
    false
    (Hashtbl.mem state.amend_cooldowns "held-1");
  check
    bool
    "held-qty amend failure resolves the in-flight amend"
    false
    (Dio_strategies.Strategy_common.InFlightAmendments.is_in_flight "held-1");
  check
    bool
    "held-qty amend failure does not push a redundant cancel"
    true
    (Dio_strategies.Strategy_common.LockFreeQueue.read buffer = None);
  drain ()
;;

let test_tif_recovery_not_armed_on_insufficient_failed () =
  let symbol = "TIFREC3/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.tif_recovery_pending <- false;
  state.last_buy_attempted_insufficient <- false;
  Dio_strategies.Strategy_api.Strategy.handle_order_failed
    ~now:100.0
    symbol
    Dio_strategies.Strategy_common.Buy
    "insufficient funds for the transaction";
  check
    bool
    "insufficient-balance placement failure does not arm recovery (capital_low owns it)"
    false
    state.tif_recovery_pending
;;

let test_tif_recovery_armed_on_transient_failed () =
  let symbol = "TIFREC4/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.tif_recovery_pending <- false;
  Dio_strategies.Strategy_api.Strategy.handle_order_failed
    ~now:100.0
    symbol
    Dio_strategies.Strategy_common.Buy
    "dispatch deadline exceeded";
  check
    bool
    "transient placement failure arms the recovery latch"
    true
    state.tif_recovery_pending
;;

let test_tif_recovery_cleared_on_buy_ack () =
  let symbol = "TIFREC5/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.tif_recovery_pending <- true;
  state.tif_recovery_since <- Unix.gettimeofday ();
  Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
    ~now:200.0
    symbol
    "tifack1"
    Dio_strategies.Strategy_common.Buy
    85.0;
  check
    bool
    "buy acknowledgment clears the recovery latch (resting buy exists)"
    false
    state.tif_recovery_pending
;;

let test_tif_recovery_armed_on_ghost_buy_ws_kill () =
  let symbol = "TIFREC6/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.tif_recovery_pending <- false;
  state.last_buy_order_id <- None;
  Sell_orders.clear state.open_sell_orders;
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* Dispatch a fresh buy placement: push_order registers the pending_buy_ token and the
     in-flight guard. *)
  let order =
    Dio_strategies.Strategy_api.create_place_order
      state.duplicate_key_buy
      symbol
      Dio_strategies.Strategy_common.Buy
      0.5
      (Some 85.0)
      true
      Dio_strategies.Strategy_common.Ladder
      "hyperliquid"
  in
  check
    bool
    "placement dispatched"
    true
    (Dio_strategies.Strategy_api.push_order ~now:100.0 ~state order);
  let has_token =
    List.exists
      (fun (id, _, _, _) -> String.starts_with ~prefix:"pending_buy_" id)
      state.pending_orders
  in
  check bool "pending_buy_ token registered" true has_token;
  (* Venue WS rejects the never-acked placement: a cancel event for an untracked id
     arrives and the ghost purge removes the token; this is a buy-placement kill and must
     arm recovery. *)
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
    ~now:101.0
    symbol
    "ws_rejected_untracked_id"
    Dio_strategies.Strategy_common.Buy
    None;
  check
    bool
    "ghost buy token purged"
    true
    (not
       (List.exists
          (fun (id, _, _, _) -> String.starts_with ~prefix:"pending_buy_" id)
          state.pending_orders));
  check
    bool
    "WS kill of the in-flight buy placement arms the recovery latch"
    true
    state.tif_recovery_pending;
  drain ()
;;

let test_tif_recovery_not_armed_on_stale_cancel () =
  let symbol = "TIFREC7/HYPE/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.tif_recovery_pending <- false;
  state.last_buy_order_id <- None;
  Sell_orders.clear state.open_sell_orders;
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* Previously tracked (acked) buy: its id is in the ever-tracked set. A late WS cancel
     arrives after tracking was wiped (ghost-buy sync): the cancel is stale and must not
     arm recovery, since no placement died. *)
  Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
    ~now:100.0
    symbol
    "stale_cancel_id"
    Dio_strategies.Strategy_common.Buy
    85.0;
  check bool "ack cleared the latch" false state.tif_recovery_pending;
  state.last_buy_order_id <- None;
  state.last_buy_order_price <- None;
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
    ~now:110.0
    symbol
    "stale_cancel_id"
    Dio_strategies.Strategy_common.Buy
    None;
  check
    bool
    "stale cancel does not arm the recovery latch"
    false
    state.tif_recovery_pending;
  drain ()
;;

let test_uuid_replay_uses_timestamp_cutoff () =
  (* Non-numeric order ids cannot be ordered by last_fill_oid; the persisted event
     timestamp is the durable replay cutoff so older ring events are skipped. *)
  let symbol = "UUID_CUTOFF/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.grid_qty <- 1.0;
  state.maker_fee <- 0.0;
  state.base_accumulation_enabled <- true;
  state.accumulation_buffer <- 1000.0;
  state.buy_lots <- [];
  state.last_fill_oid <- Some "old-uuid";
  state.last_fill_ts <- Some 100.0;
  state.startup_replay <- true;
  Hashtbl.reset state.processed_fills;
  Queue.clear state.processed_fills_queue;
  Hashtbl.reset state.fill_booked_qty;
  Sell_orders.clear state.open_sell_orders;
  let lot_sum () = List.fold_left (fun a (_, q) -> a +. q) 0.0 state.buy_lots in
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:1.0
    ~event_ts:50.0
    symbol
    "older-uuid"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:1.0
    None;
  check (float 1e-9) "historical ring fill skipped by timestamp" 0.0 (lot_sum ());
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:2.0
    ~event_ts:150.0
    symbol
    "newer-uuid"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:1.0
    None;
  check (float 1e-9) "newer fill after cutoff is booked once" 1.0 (lot_sum ());
  state.last_fill_ts <- Some 200.0;
  state.startup_replay <- true;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:3.0
    ~event_ts:0.0
    symbol
    "unknown-ts-uuid"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:1.0
    None;
  check (float 1e-9) "unknown timestamp during startup replay is skipped" 1.0 (lot_sum ());
  state.startup_replay <- false;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:4.0
    ~event_ts:0.0
    symbol
    "live-uuid"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:1.0
    None;
  check (float 1e-9) "unknown timestamp live fill still books" 2.0 (lot_sum ())
;;

let test_partial_fill_books_incremental_delta () =
  (* Execution events carry cumulative filled_qty: each partial books only the new delta
     and a terminal cancel-with-fill books the remainder exactly once. *)
  let symbol = "PARTIAL_FILL/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  state.grid_qty <- 1.0;
  state.maker_fee <- 0.0;
  state.base_accumulation_enabled <- true;
  state.accumulation_buffer <- 1000.0;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  state.buy_lots <- [];
  state.last_buy_order_id <- Some "pf-1";
  state.last_buy_order_price <- Some 100.0;
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  Hashtbl.reset state.processed_fills;
  Queue.clear state.processed_fills_queue;
  Hashtbl.reset state.fill_booked_qty;
  Sell_orders.clear state.open_sell_orders;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  let lot_sum () = List.fold_left (fun a (_, q) -> a +. q) 0.0 state.buy_lots in
  Dio_strategies.Strategy_api.Strategy.handle_order_partially_filled
    ~now:100.0
    symbol
    "pf-1"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~cum_fill_qty:0.4
    None;
  check (float 1e-9) "partial books only the new delta" 0.4 (lot_sum ());
  Dio_strategies.Strategy_api.Strategy.handle_order_partially_filled
    ~now:101.0
    symbol
    "pf-1"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~cum_fill_qty:0.4
    None;
  check (float 1e-9) "redelivered partial does not double-book" 0.4 (lot_sum ());
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled_with_fill
    ~now:102.0
    symbol
    "pf-1"
    Dio_strategies.Strategy_common.Buy
    ~filled_qty:0.6
    ~avg_price:100.0
    None;
  check (float 1e-9) "terminal cancel books only the remaining delta" 0.6 (lot_sum ());
  check
    bool
    "terminal cancel clears fill progress"
    false
    (Hashtbl.mem state.fill_booked_qty "pf-1");
  (* A terminal fill event with no cumulative qty after partials must not add a fallback
     lot on top of what was already booked. *)
  Dio_strategies.Strategy_api.Strategy.handle_order_partially_filled
    ~now:103.0
    symbol
    "pf-2"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~cum_fill_qty:0.4
    None;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:104.0
    symbol
    "pf-2"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:0.0
    None;
  check (float 1e-9) "zero-qty terminal fill does not add fallback" 1.0 (lot_sum ())
;;

let test_accumulation_profit_tracking () =
  (* handle_order_filled accumulates profit on sell fills. qty 0.35, buy 39.50, sell
     39.90, maker_fee 0.0004: gross = (39.90 - 39.50) * 0.35 = 0.14 fees = (39.90*0.35 +
     39.50*0.35) * 0.0004 = 0.011116 net = 0.14 - 0.011116 = 0.128884 *)
  let symbol = "ACCUM_TEST/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.accumulated_profit <- 0.0;
  state.grid_qty <- 0.35;
  state.maker_fee <- 0.0004;
  (* Buffer above the window so the spec reserve/reset does not fire; observes pure
     accumulation. *)
  state.accumulation_buffer <- 5.0;
  (* Clear startup replay gate so fills are processed normally *)
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  state.last_buy_order_id <- Some "buy001";
  state.last_buy_order_price <- Some 39.50;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:0.0
    symbol
    "buy001"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:39.50
    ~fill_qty:0.35
    None;
  check
    (option (float 0.01))
    "buy fill price recorded"
    (Some 39.50)
    state.last_buy_fill_price;
  state.open_sell_orders <- Sell_orders.of_list [ "sell001", 39.90, 1.0 ];
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:0.0
    symbol
    "sell001"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:39.90
    ~fill_qty:0.35
    None;
  let expected_gross = (39.90 -. 39.50) *. 0.35 in
  let expected_fees = (39.90 *. 0.35 *. 0.0004) +. (39.50 *. 0.35 *. 0.0004) in
  let expected_net = expected_gross -. expected_fees in
  check bool "profit accumulated" true (state.accumulated_profit > 0.0);
  check
    bool
    "profit value correct"
    true
    (abs_float (state.accumulated_profit -. expected_net) < 0.0001)
;;

let test_accumulation_full_lifecycle () =
  (* End-to-end with HYPE/USDC lot sizing (sz_decimals=2 -> lot 0.01). qty 0.35, buy
     39.50, sell 39.90, sell_mult 0.999, buffer 0.05 USDC: round_qty(0.35*0.999) = 0.34,
     rounding_diff = 0.01 required_profit = 0.01*39.90 + 0.05 = 0.449 USDC per window
     net/cycle = (39.90-39.50)*0.35 - (39.90+39.50)*0.35*0.0004 = 0.14 - 0.011116 =
     0.128884 USDC ~4 cycles reach 0.449 USDC. *)
  let symbol = "LIFECYCLE_HYPE/USDC" in
  (* Register instrument with HYPE's real lot size: 2 decimal places *)
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.accumulated_profit <- 0.0;
  state.grid_qty <- 0.35;
  (* 0.35 asset *)
  state.maker_fee <- 0.0004;
  (* Buffer above the ~0.644 USDC window so the spec reserve/reset does not fire mid-test;
     the buffer-reserve path is covered by the store tests. *)
  state.accumulation_buffer <- 2.0;
  (* Clear startup replay gate so fills are processed normally *)
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  let buy_price = 39.50 in
  (* USDC per asset *)
  let sell_price = 39.90 in
  (* USDC per asset *)
  (* Run 5 profitable buy→sell cycles *)
  for i = 1 to 5 do
    let buy_id = Printf.sprintf "buy_%d" i in
    let sell_id = Printf.sprintf "sell_%d" i in
    state.last_buy_order_id <- Some buy_id;
    state.last_buy_order_price <- Some buy_price;
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:0.0
      symbol
      buy_id
      Dio_strategies.Strategy_common.Buy
      ~fill_price:buy_price
      ~fill_qty:0.35
      None;
    state.open_sell_orders <- Sell_orders.of_list [ sell_id, sell_price, 1.0 ];
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:0.0
      symbol
      sell_id
      Dio_strategies.Strategy_common.Sell
      ~fill_price:sell_price
      ~fill_qty:0.35
      None
  done;
  (* After 5 cycles: ~5 * 0.128884 ≈ 0.644 USDC accumulated *)
  check bool "profit accumulated over 5 cycles" true (state.accumulated_profit > 0.0)
;;

let test_accumulation_multi_strategy_isolation () =
  (* Two concurrent strategies with different lot sizes. BTC/USDC (sz_decimals=5 -> lot
     0.00001): qty 0.0002, price ~84000, buffer 1.00 round_qty(0.0002*0.999) = 0.00019,
     rounding_diff = 0.00001 required = 0.00001*84336 + 1.00 = 1.84336 USDC HYPE/USDC
     (sz_decimals=2 -> lot 0.01): qty 0.35, price ~40, buffer 0.05 round_qty(0.35*0.999) =
     0.34, rounding_diff = 0.01 required = 0.01*39.90 + 0.05 = 0.449 USDC *)
  let btc_sym = "ISO_BTC/USDC" in
  let hype_sym = "ISO_HYPE/USDC" in
  (* Register instruments with real lot sizes *)
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol:btc_sym ~sz_decimals:5;
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol:hype_sym ~sz_decimals:2;
  let btc = Dio_strategies.Strategy_api.get_strategy_state btc_sym in
  let hype = Dio_strategies.Strategy_api.get_strategy_state hype_sym in
  check bool "distinct state objects" true (btc != hype);
  btc.accumulated_profit <- 0.0;
  btc.grid_qty <- 0.0002;
  (* 0.0002 BTC (asset) *)
  btc.maker_fee <- 0.0004;
  btc.accumulation_buffer <- 100.0;
  hype.accumulated_profit <- 0.0;
  hype.grid_qty <- 0.35;
  (* 0.35 HYPE (asset) *)
  hype.maker_fee <- 0.0004;
  (* Buffers above each window keep the spec reserve/reset from firing: the tests here
     observe pure accumulation + gating isolation. *)
  hype.accumulation_buffer <- 5.0;
  (* Clear startup replay gate so fills are processed normally *)
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done btc_sym;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done hype_sym;
  (* --- BTC cycles: buy@84000 → sell@84336 USDC (+0.4%) --- *)
  (* net = (84336 - 84000) * 0.0002 - fees = 0.0672 - 0.01345 ≈ 0.054 USDC per cycle *)
  for i = 1 to 30 do
    let buy_id = Printf.sprintf "btc_buy_%d" i in
    let sell_id = Printf.sprintf "btc_sell_%d" i in
    btc.last_buy_order_id <- Some buy_id;
    btc.last_buy_order_price <- Some 84000.0;
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:0.0
      btc_sym
      buy_id
      Dio_strategies.Strategy_common.Buy
      ~fill_price:84000.0
      ~fill_qty:0.0002
      None;
    btc.open_sell_orders <- Sell_orders.of_list [ sell_id, 84336.0, 1.0 ];
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:0.0
      btc_sym
      sell_id
      Dio_strategies.Strategy_common.Sell
      ~fill_price:84336.0
      ~fill_qty:0.0002
      None
  done;
  let btc_profit = btc.accumulated_profit in
  check bool "BTC profit > 0 USDC after 30 cycles" true (btc_profit > 0.0);
  check
    bool
    "HYPE profit still 0 after BTC cycles"
    true
    (abs_float hype.accumulated_profit < 0.0001);
  (* --- HYPE cycles: buy@39.50 → sell@39.90 USDC (+1.0%) --- *)
  (* net ≈ 0.128884 USDC per cycle *)
  for i = 1 to 5 do
    let buy_id = Printf.sprintf "hype_buy_%d" i in
    let sell_id = Printf.sprintf "hype_sell_%d" i in
    hype.last_buy_order_id <- Some buy_id;
    hype.last_buy_order_price <- Some 39.50;
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:0.0
      hype_sym
      buy_id
      Dio_strategies.Strategy_common.Buy
      ~fill_price:39.50
      ~fill_qty:0.35
      None;
    hype.open_sell_orders <- Sell_orders.of_list [ sell_id, 39.90, 1.0 ];
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now:0.0
      hype_sym
      sell_id
      Dio_strategies.Strategy_common.Sell
      ~fill_price:39.90
      ~fill_qty:0.35
      None
  done;
  let hype_profit = hype.accumulated_profit in
  check bool "HYPE profit > 0 USDC after 5 cycles" true (hype_profit > 0.0);
  (* BTC profit must NOT have changed from HYPE's fills *)
  check
    bool
    "BTC profit unchanged by HYPE fills"
    true
    (abs_float (btc.accumulated_profit -. btc_profit) < 0.0001);
  (* --- Test reserved_quote (USDC) isolation --- *)
  btc.exchange_id <- "hyperliquid";
  hype.exchange_id <- "hyperliquid";
  Dio_strategies.Strategy_api.set_asset_reserved_quote btc 16.80;
  (* 0.0002 * 84000 = 16.80 USDC *)
  Dio_strategies.Strategy_api.set_asset_reserved_quote hype 13.80;
  (* 0.35 * 39.42 ≈ 13.80 USDC *)
  let total_reserved = Dio_strategies.Strategy_api.get_total_reserved_quote btc in
  check bool "total reserved USDC includes both domains" true (total_reserved >= 30.0)
;;

let test_virtual_gtc_sell_grid_maintenance () =
  let symbol = "VIRTUAL_GTC/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.persisted_sell_levels <- [ 101.00, 1.0; 98.98, 1.0; 96.96, 1.0 ];
  state.last_buy_fill_price <- Some 96.0;
  Sell_orders.clear state.open_sell_orders;
  (* Expired or missing DAY orders *)
  let asset_alpaca =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg_alpaca = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  (* evaluate_sell_leg on Alpaca during a drop to 90.0 (death spiral). *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset:asset_alpaca
    ~bid_price:90.0
    ~ask_price:90.1
    ~asset_balance:3.0
    ~buy_attempted:false
    ~ecfg:ecfg_alpaca
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  (* Missing persisted rung is re-pushed at 101.00. *)
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let popped = Dio_strategies.Strategy_common.LockFreeQueue.read buffer in
  check
    bool
    "sell order pushed to buffer for Alpaca Virtual GTC maintenance"
    true
    (Option.is_some popped);
  Option.iter
    (fun (order : Dio_strategies.Strategy_common.strategy_order) ->
      check
        string
        "side is sell"
        "sell"
        (Dio_strategies.Strategy_common.string_of_order_side order.side);
      check string "symbol matches" symbol order.symbol;
      match order.price with
      | Some p ->
        check
          bool
          "Alpaca sell price preserved above cost basis (no loss)"
          true
          (p >= 96.96)
      | None -> failwith "missing sell price")
    popped;
  (* Offline fill reconciliation: asset_balance 0.0 -> persisted levels pruned. *)
  let state_offline = Dio_strategies.Strategy_api.get_strategy_state "OFFLINE_TEST/USD" in
  state_offline.persisted_sell_levels <- [ 105.00, 1.0 ];
  Sell_orders.clear state_offline.open_sell_orders;
  let asset_offline = { asset_alpaca with symbol = "OFFLINE_TEST/USD" } in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state:state_offline)
    ~state:state_offline
    ~now:100.0
    ~asset:asset_offline
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:0.0
    ~buy_attempted:false
    ~ecfg:ecfg_alpaca
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "offline fill pruned from persisted_sell_levels"
    true
    (state_offline.persisted_sell_levels = []);
  (* sync_open_orders adopts a pre-existing exchange sell. *)
  let state_adopt = Dio_strategies.Strategy_api.get_strategy_state "ADOPT_TEST/USD" in
  state_adopt.persisted_sell_levels <- [];
  let iter_orders f = f "oid_ex_1" 105.0 1.0 "sell" (Some 1) in
  let _ =
    Dio_strategies.Strategy_api.sync_open_orders
      ~state:state_adopt
      ~now:100.0
      ~asset:{ asset_alpaca with symbol = "ADOPT_TEST/USD" }
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders
      ~get_open_orders_generation:(fun () -> -1)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg:ecfg_alpaca
  in
  check
    bool
    "pre-existing exchange sell order adopted into persisted_sell_levels"
    true
    (List.exists (fun (p, q) -> p = 105.0 && q = 1.0) state_adopt.persisted_sell_levels);
  (* Venue isolation: Kraken has remaintain_expired_sells = false. *)
  let kraken_symbol = "KRAKEN_TEST/USD" in
  let state_kraken = Dio_strategies.Strategy_api.get_strategy_state kraken_symbol in
  Sell_orders.clear state_kraken.open_sell_orders;
  let asset_kraken =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol = kraken_symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg_kraken = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  check
    bool
    "Kraken remaintain_expired_sells is false"
    false
    ecfg_kraken.remaintain_expired_sells;
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state:state_kraken)
    ~state:state_kraken
    ~now:100.0
    ~asset:asset_kraken
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg:ecfg_kraken
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let kraken_popped = Dio_strategies.Strategy_common.LockFreeQueue.read buffer in
  check
    bool
    "Kraken does not trigger Virtual GTC maintenance"
    true
    (Option.is_none kraken_popped)
;;

let test_halted_ladders_second_sell_beside_resting_one () =
  (* Kraken startup-inactive with a resting sell on the book: free inventory still sells
     as a second order beside it. The domain passes the netted tradeable figure (venue
     feed listed the 0.04 hold and nets it), so the ledger excess over the feed is zero
     and the second sell sizes the free 0.04004. When the feed drops a live order the
     excess rises by its qty and the base stays committed (see
     test_inflight_sell_commitment_survives_feed_gap). *)
  let symbol = "LADDER2/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 0.05;
  state.maker_fee <- 0.0026;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0;
  state.reserved_base <- 0.0;
  state.open_sell_orders <- Sell_orders.of_list [ "resting1", 462.13, 0.04 ];
  set_sell_commitments
    state.sell_commitments
    [ "resting1", 462.13, 0.04, true, true, 0.0 ];
  state.feed_locked_sell_base <- 0.04;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- None;
  state.last_buy_fill_qty <- None;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.05"
    ; grid_interval = 5.0
    ; sell_mult = "0.999"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0026
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:422.67
    ~ask_price:422.80
    ~asset_balance:0.04004 (* netted tradeable; excludes the resting sell's hold *)
    ~buy_attempted:false
    ~oracle_halted:true
    ~ecfg
    ~locked_in_sells:0.04
    ~base_balance_age:None;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let placed =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  match placed with
  | None -> Alcotest.fail "expected a second inventory sell beside the resting one"
  | Some o ->
    Alcotest.(check bool)
      "second sell sized by netted tradeable (~0.04004)"
      (o.qty > 0.0399 && o.qty <= 0.0401)
      true
;;

let test_halted_startup_places_inventory_sell () =
  (* Sell-side activity gating: when the asset is first placed inactive (e.g. startup,
     before any fill this session), the sell leg must still attempt a placeable inventory
     sell - sells need inventory, not quote. No just_filled_buy, no buy_attempted: the
     trigger is the halted state plus placeable inventory, anchored at the bid when no
     buy-fill price is known. *)
  let symbol = "STARTUP_SELL/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 0.05;
  state.maker_fee <- 0.0026;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.persisted_sell_levels <- [];
  (* Startup-inactive: no fills this session, no buy attempted. *)
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- None;
  state.last_buy_fill_qty <- None;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.05"
    ; grid_interval = 5.0
    ; sell_mult = "0.999"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0026
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:170.0
    ~ask_price:170.10
    ~asset_balance:1.25
    ~buy_attempted:false
    ~oracle_halted:true
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let found =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  check bool "startup-inactive places an inventory sell (XMR case)" true found;
  (* No inventory -> no sell: the halt check requires a placeable balance. *)
  drain ();
  Sell_orders.clear state.open_sell_orders;
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:101.0
    ~asset
    ~bid_price:170.0
    ~ask_price:170.10
    ~asset_balance:0.0
    ~buy_attempted:false
    ~oracle_halted:true
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  check bool "no inventory -> no halt-triggered sell" true (pushed = [])
;;

let test_halted_path_still_places_sell () =
  (* Capital oracle halts an asset (INACTIVE): the buy leg is skipped (buy_attempted =
     false) but the sell for a just-filled buy is still placed - a sell needs only
     inventory, not quote, and is the account's capital-recovery path. Exercises
     evaluate_sell_leg with the halted path's inputs (buy_attempted:false +
     just_filled_buy). *)
  let symbol = "HALT_SELL/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.35;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.01;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  (* A buy filled right before capital ran out: the sell must still go out. *)
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 39.50;
  state.last_buy_fill_qty <- Some 0.35;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.35"
    ; grid_interval = 1.0
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  (* Drain any orders left in the shared buffer by prior tests. *)
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* The halted path: the buy leg was skipped, so buy_attempted = false. *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:39.50
    ~ask_price:39.55
    ~asset_balance:0.5
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let found =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  check bool "halted path still places the sell for a just-filled buy" true found
;;

let test_capital_low_still_places_bottom_rung_sell () =
  (* Capital exhaustion without an oracle INACTIVE decision: the buy leg latched
     capital_low locally (quote no longer covers the next buy) and skipped placement, but
     the oracle has not published inactive. The last buy fill's inventory must still be
     offered as the bottom-rung sell on every venue, or the strategy pauses with unsold
     inventory and over-accumulates. Inputs mirror the domain: buy_attempted=false,
     just_filled_buy=false, oracle_halted=false, capital_low=true. *)
  let symbol = "CAPLOW/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 0.05;
  state.maker_fee <- 0.0026;
  state.cached_sell_mult <- 0.999;
  state.cached_qty_increment <- 0.01;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.persisted_sell_levels <- [];
  state.position_initialized <- true;
  state.position_base <- 0.05;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 462.0;
  state.last_buy_fill_qty <- Some 0.05;
  state.capital_low <- true;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.05"
    ; grid_interval = 5.0
    ; sell_mult = "0.999"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0026
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:461.0
    ~ask_price:462.1
    ~asset_balance:0.05
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let placed =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  match placed with
  | None -> Alcotest.fail "capital_low with inventory must place the bottom-rung sell"
  | Some o ->
    (* Never touches reserved_base: sell clamped to non-reserved inventory. *)
    Alcotest.(check bool)
      "sell within non-reserved inventory"
      (o.qty > 0.0 && o.qty <= 0.05 +. 1e-9)
      true
;;

let test_burst_tracked_venue_no_reserved_dip () =
  (* Kraken/IBKR/Lighter are accumulation venues with track_pending_sells; their tradeable
     figure (total - hold) trails a placement, so a burst that acks several sells before
     the balance adopts the hold could size a second sell against a stale-high figure and
     dump reserved_base. The unnetted-hold guard applies here too: a fresh balance message
     that predates the first placement clamps the second sell to zero. *)
  let symbol = "BURSTTRACK/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 0.05;
  state.maker_fee <- 0.0026;
  state.cached_sell_mult <- 0.999;
  state.cached_qty_increment <- 0.01;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.02;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.persisted_sell_levels <- [];
  state.position_initialized <- true;
  state.position_base <- 0.05;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 462.0;
  state.last_buy_fill_qty <- Some 0.05;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.05"
    ; grid_interval = 5.0
    ; sell_mult = "0.999"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0026
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let run_leg ~now ~age =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:461.0
      ~ask_price:462.1
      ~asset_balance:0.05
      ~buy_attempted:false
      ~oracle_halted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:(Some age)
  in
  drain ();
  (* Tick 1: reserved 0.02 leaves 0.03 free -> first sell places and arms its hold. *)
  run_leg ~now:100.0 ~age:0.1;
  let qty1 =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  check bool "first sell placed" true (qty1 > 0.0);
  drain ();
  (* Tick 2: a second fill triggers another sell while the balance message predates the
     first placement (t=99 at t=102). The armed hold clamps the second sell to zero. *)
  state.just_filled_buy <- true;
  state.last_buy_fill_qty <- Some 0.05;
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  run_leg ~now:102.0 ~age:3.0;
  let qty2 =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  check
    bool
    "second sell within the netting window does not dip into reserved_base"
    true
    (qty2 <= 1e-9)
;;

let test_kraken_sell_fill_never_reoffers_reserved_base () =
  (* Kraken composes its tradeable figure from the wallet total (balances channel) and the
     open-order holds (executions channel). A sell fill drops the hold at once but the
     total on a later frame, so the composed figure rises by the sold base and the leg
     re-sold it into reserved_base every tick under capital_low until a balance drop. *)
  let symbol = "KR_FILL_RESERVE/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  state.grid_qty <- 3.0;
  state.maker_fee <- 0.0026;
  state.cached_sell_mult <- 0.99;
  state.cached_qty_increment <- 0.01;
  state.cached_price_increment <- 0.01;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 0.0;
  (* total 10, resting sell 3 -> tradeable 7; reserved 5 -> free excess 2. *)
  state.reserved_base <- 5.0;
  state.accumulated_profit <- 0.0;
  state.position_base <- 7.0;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.last_seen_asset_balance <- 7.0;
  state.open_sell_orders <- Sell_orders.of_list [ "V1", 100.0, 3.0 ];
  set_sell_commitments state.sell_commitments [ "V1", 100.0, 3.0, true, true, 0.0 ];
  state.feed_locked_sell_base <- 3.0;
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.sell_commitments_clean <- true;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 3.0;
  state.capital_low <- true;
  state.asset_low <- false;
  state.inflight_sell <- false;
  state.persisted_sell_levels <- [];
  state.startup_replay <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  let drain () =
    let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
    let rec go () =
      match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
      | Some _ -> go ()
      | None -> ()
    in
    go ()
  in
  drain ();
  Dio_strategies.Strategy_api.handle_order_filled
    ~now:100.0
    symbol
    "V1"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:100.0
    ~fill_qty:3.0
    None;
  (* Hold released, total not yet dropped: the composed figure is 10 - 0. *)
  Dio_strategies.Strategy_api.reconcile_position
    ~state
    ~now:100.4
    ~base_balance_age:(Some 0.1)
    ~asset_balance:10.0
    ~asset_gross:(fun () -> None);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "3.0"
    ; grid_interval = 5.0
    ; sell_mult = "0.99"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0026
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.5
    ~asset
    ~bid_price:99.9
    ~ask_price:100.0
    ~asset_balance:10.0
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:(Dio_strategies.Strategy_api.committed_sell_base state)
    ~base_balance_age:(Some 0.2);
  let qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  check
    bool
    "the sell never offers base inside reserved_base after a fill"
    true
    (qty <= 2.0 +. 1e-6);
  check (float 1e-9) "reserved_base is untouched" 5.0 state.reserved_base;
  check
    bool
    "the sold base stays un-netted until the wallet total catches up"
    true
    (state.sell_holds_since_balance <> []);
  drain ()
;;

let test_kraken_order_snapshot_does_not_certify_fill_hold () =
  (* Sell-fill hold survives an order-hold freshness tick until a wallet frame arrives. *)
  let symbol = "KR_FRAME_RACE/XMR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  state.grid_qty <- 3.0;
  state.maker_fee <- 0.0026;
  state.cached_sell_mult <- 0.99;
  state.cached_qty_increment <- 0.01;
  state.cached_price_increment <- 0.01;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 0.0;
  (* total 10, resting sell 3 -> tradeable 7; reserved 5 -> free excess 2. *)
  state.reserved_base <- 5.0;
  state.accumulated_profit <- 0.0;
  state.position_base <- 7.0;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.last_seen_asset_balance <- 7.0;
  state.open_sell_orders <- Sell_orders.of_list [ "FR1", 100.0, 3.0 ];
  set_sell_commitments state.sell_commitments [ "FR1", 100.0, 3.0, true, true, 0.0 ];
  state.feed_locked_sell_base <- 3.0;
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.sell_commitments_clean <- true;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 3.0;
  state.capital_low <- true;
  state.asset_low <- false;
  state.inflight_sell <- false;
  state.persisted_sell_levels <- [];
  state.startup_replay <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  let drain () =
    let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
    let rec go () =
      match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
      | Some _ -> go ()
      | None -> ()
    in
    go ()
  in
  drain ();
  Dio_strategies.Strategy_api.handle_order_filled
    ~now:100.0
    symbol
    "FR1"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:100.0
    ~fill_qty:3.0
    None;
  Dio_strategies.Strategy_api.reconcile_position
    ~state
    ~now:100.4
    ~base_balance_age:(Some 0.1)
    ~asset_balance:10.0
    ~asset_gross:(fun () -> None);
  Dio_strategies.Strategy_api.reconcile_position
    ~state
    ~now:100.6
    ~base_balance_age:(Some 0.0)
    ~asset_balance:10.0
    ~asset_gross:(fun () -> None);
  check
    (float 1e-12)
    "flat order-snapshot message records zero delta"
    0.0
    state.last_balance_delta;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "3.0"
    ; grid_interval = 5.0
    ; sell_mult = "0.99"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0026
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  state.balance_frame_at <- 90.0;
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.8
    ~asset
    ~bid_price:99.9
    ~ask_price:100.0
    ~asset_balance:10.0
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.0);
  let qty =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  check
    bool
    "an order-snapshot timestamp cannot certify a sell-fill hold; only safe excess sells"
    true
    (qty <= 2.0 +. 1e-6);
  check (float 1e-9) "reserved_base is untouched" 5.0 state.reserved_base;
  check
    bool
    "the fill hold stays armed until a real balance frame arrives"
    true
    (state.sell_holds_since_balance <> []);
  drain ()
;;

let test_sell_ack_releases_inflight_latch () =
  (* A sell placement's in-flight marker is released on ACK, not left latched while the
     sell rests. has_active_sell then means only "a sell placement is in flight", so a
     resting sell no longer gates the next sell for new inventory. *)
  let symbol = "LATCH_TEST/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 1.0;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 0.0;
  (* A sell placement is in flight (dispatch added the key). *)
  check
    bool
    "duplicate key added by dispatch"
    true
    (Dio_strategies.Strategy_common.InFlightOrders.add_in_flight_order
       state.duplicate_key_sell);
  check
    bool
    "has_active_sell true while the placement is in flight"
    true
    (Dio_strategies.Strategy_api.has_active_sell state);
  (* The placement acks: the key must be released. *)
  Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
    ~now:100.0
    symbol
    "sell1"
    Dio_strategies.Strategy_common.Sell
    100.0;
  check
    bool
    "duplicate key released on ack"
    false
    (Dio_strategies.Strategy_common.InFlightOrders.is_in_flight state.duplicate_key_sell);
  check
    bool
    "has_active_sell false while a sell rests on the book"
    false
    (Dio_strategies.Strategy_api.has_active_sell state);
  (* A new buy fills while the first sell rests: the new inventory's sell places (1-buy x
     multi-sell ladder), no longer gated by a stale latch. *)
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 99.0;
  state.last_buy_fill_qty <- Some 1.0;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* The resting sell locks its inventory: pass its qty as locked_in_sells so the new sell
     only consumes the new fill's inventory. *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:2.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:1.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let found =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  check
    bool
    "second sell placed while the first sell rests (multi-sell ladder)"
    true
    found;
  check
    bool
    "just_filled_buy cleared after the sell is placed"
    false
    state.just_filled_buy
;;

let test_sell_retry_until_placed () =
  (* A buy fills but the sell attempt is blocked by a transient gate (sell cooldown after
     rejection). The one-shot just_filled_buy trigger is not consumed: the leg retries
     next tick and places the sell with no replacement buy (buy_attempted = false). *)
  let symbol = "RETRY_TEST/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.35;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.01;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 39.50;
  state.last_buy_fill_qty <- Some 0.35;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.35"
    ; grid_interval = 1.0
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  let run_leg () =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:100.0
      ~asset
      ~bid_price:39.50
      ~ask_price:39.55
      ~asset_balance:0.5
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  (* Tick 1: the sell is on cooldown (a recent rejection latched it). *)
  Hashtbl.replace state.amend_cooldowns "place_Sell" (Unix.gettimeofday () +. 10.0);
  run_leg ();
  check
    bool
    "no sell pushed while on cooldown"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 100 = []);
  check bool "just_filled_buy survives the blocked attempt" true state.just_filled_buy;
  (* Tick 2: cooldown expired; buy leg cannot place (buy_attempted = false) but the sell
     goes out. *)
  Hashtbl.remove state.amend_cooldowns "place_Sell";
  run_leg ();
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let found =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  check
    bool
    "retried sell placed with buy_attempted=false (no replacement buy)"
    true
    found;
  check
    bool
    "just_filled_buy cleared after the sell is placed"
    false
    state.just_filled_buy
;;

let test_accumulation_sells_non_accrued_inventory () =
  (* Accumulation venues (Hyperliquid/Lighter/IBKR): the sell is sized by non-accrued,
     uncommitted inventory. On a net-balance venue whose feed listed the resting sell, the
     tradeable figure already removed that hold, so the ledger excess over the feed is
     zero and the sell is not reduced by the resting-sell hold again. The ledger still
     keeps the base committed if the feed later drops the order. *)
  let symbol = "FLOOR_FALLBACK/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.5;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.5;
  state.accumulated_profit <- 2.0;
  Sell_orders.clear state.open_sell_orders;
  set_sell_commitments state.sell_commitments [ "resting", 62369.0, 0.4, true, true, 0.0 ];
  state.feed_locked_sell_base <- 0.4;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 62369.0;
  state.last_buy_fill_qty <- Some 0.5;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.5"
    ; grid_interval = 0.75
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* A resting sell of 0.4 locks inventory and the feed listed it, so the tradeable
     balance already nets it: ledger excess over the feed is zero and sellable is
     1.00112 - 0.5 = 0.50, not the double-counted 0.10. *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:62369.0
    ~ask_price:62370.0
    ~asset_balance:1.00112
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.4
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  (match sell with
   | Some o ->
     check
       (float 1e-8)
       "non-accrued inventory sold, resting-sell hold not double-counted"
       0.5
       o.qty
   | None -> failwith "expected the non-accrued sell to be pushed");
  check
    bool
    "reserved_base untouched (accrual never sold)"
    true
    (abs_float (state.reserved_base -. 0.5) < 1e-9);
  check
    bool
    "just_filled_buy cleared after the sell is placed"
    false
    state.just_filled_buy
;;

let test_venue_retention_and_skim () =
  (* Kraken retains the [(1 - sell_mult)] slice inside the order: the sell is
     [qty * sell_mult]. Hyperliquid cannot (the slice is below one lot), so it sells 1:1
     and, when accumulated quote profit covers a whole lot, skims that lot into
     [reserved_base] before sizing. Neither order can cross the reserve. *)
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let placed_sell_qty symbol =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  let run ~symbol:_ ~asset ~state ~ecfg ~now ~asset_balance ~age ~price =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:price
      ~ask_price:(price *. 1.0001)
      ~asset_balance
      ~buy_attempted:false
      ~oracle_halted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:(Some age)
  in
  let make_state symbol exchange grid_qty sell_mult lot reserved profit buy_price =
    let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
    state.exchange_id <- exchange;
    state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config exchange;
    state.grid_qty <- grid_qty;
    state.cached_sell_mult <- sell_mult;
    state.cached_qty_increment <- lot;
    state.cached_venue_min_qty <- 0.0;
    state.cached_venue_min_notional <- 0.0;
    state.reserved_base <- reserved;
    state.accumulated_profit <- profit;
    (* The skim gate reads profit earned since the last skim; fabricate both. *)
    state.profit_since_skim <- profit;
    state.accumulation_buffer <- 0.1;
    state.position_base <- reserved +. grid_qty +. 0.001;
    state.position_initialized <- true;
    state.position_venue_ts <- 0.0;
    state.buy_credits_since_balance <- [];
    state.sell_holds_since_balance <- [ 100.0, 0.001 ];
    Sell_orders.clear state.open_sell_orders;
    state.inflight_sell <- false;
    state.just_filled_buy <- true;
    state.last_buy_fill_price <- Some buy_price;
    state.last_buy_fill_qty <- Some grid_qty;
    state
  in
  let symbol = "RETENTION_KR/XMR/USD" in
  let state = make_state symbol "kraken" 1.0 0.9 0.01 0.0 0.0 100.0 in
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "0.9"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.1
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  drain ();
  run ~symbol ~asset ~state ~ecfg ~now:100.0 ~asset_balance:1.001 ~age:0.1 ~price:100.0;
  check (float 1e-9) "kraken sells 1:1" 1.0 (placed_sell_qty symbol);
  drain ();
  (* Hyperliquid sells 1:1: the 0.1 slice is one lot, retained by the skim rather than by
     shrinking each order. *)
  let symbol = "RETENTION_HL/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = make_state symbol "hyperliquid" 1.0 0.9 0.01 0.0 0.0 50.0 in
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "0.9"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.1
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  drain ();
  run ~symbol ~asset ~state ~ecfg ~now:100.0 ~asset_balance:1.001 ~age:0.1 ~price:50.0;
  check (float 1e-9) "hyperliquid sells 1:1" 1.0 (placed_sell_qty symbol);
  check (float 1e-9) "no skim without a profit window" 0.0 state.reserved_base;
  drain ();
  let symbol = "SKIM_HL/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = make_state symbol "hyperliquid" 0.1 0.9 0.01 0.05 5.0 200.0 in
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.position_base <- 0.051;
  state.just_filled_buy <- false;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.1"
    ; grid_interval = 1.0
    ; sell_mult = "0.9"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.1
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  drain ();
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:99.0
    symbol
    "skim_buy"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:200.0
    ~fill_qty:0.1
    None;
  check (float 1e-9) "skimmed lot is moved into reserved_base" 0.06 state.reserved_base;
  check
    (option (float 1e-9))
    "reported buy reference is the full fill (skim does not shrink it)"
    (Some 0.1)
    state.last_buy_fill_qty;
  run ~symbol ~asset ~state ~ecfg ~now:100.0 ~asset_balance:0.151 ~age:0.1 ~price:200.0;
  check (float 1e-9) "sell is the 1:1 remainder" 0.09 (placed_sell_qty symbol);
  check
    bool
    "sell leaves the reserve untouched"
    true
    (placed_sell_qty symbol <= 0.151 -. state.reserved_base +. 1e-9);
  drain ()
;;

let test_owed_sell_survives_transient_block () =
  (* A fill's rung is owed until placed. While a previous sell placement is still in
     flight the leg is skipped, not blocked; clearing the latch there stranded the filled
     base as excess inventory and only the next fill's own rung ever sold it. *)
  let symbol = "OWED_BLOCKED/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.0005;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0005;
  state.cached_venue_min_notional <- 10.0;
  state.cached_qty_increment <- 0.00001;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.just_filled_buy_at <- 100.0;
  state.last_buy_fill_price <- Some 62369.0;
  state.last_buy_fill_qty <- Some 0.0005;
  state.inflight_sell <- true;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.0005"
    ; grid_interval = 0.75
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let evaluate ~now =
    drain ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:62369.0
      ~ask_price:62370.0
      ~asset_balance:0.0005
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  evaluate ~now:101.0;
  check
    bool
    "no sell while another placement is in flight"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 101 = []);
  check bool "the owed rung survives the skipped cycle" true state.just_filled_buy;
  state.inflight_sell <- false;
  evaluate ~now:102.0;
  check
    bool
    "the rung places once the blocker clears"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 102 <> []);
  check bool "placing the rung clears the latch" false state.just_filled_buy
;;

let test_owed_sell_survives_bookkeeping_zero () =
  (* Prod ANT: a fill's base is real and the venue holds it, but the reserved skim plus
     resting commitments consume the whole ledger, so available reads 0 on the fill tick
     (the "rounds below min_order_size 0.00000000" block). The rung must stay owed and
     place once the figures settle, not be discarded. *)
  let symbol = "OWED_ZERO/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.0005;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0005;
  state.cached_venue_min_notional <- 10.0;
  state.cached_qty_increment <- 0.00001;
  state.position_base <- 0.0005;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.reserved_base <- 0.0005;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.just_filled_buy_at <- 100.0;
  state.last_buy_fill_price <- Some 62369.0;
  state.last_buy_fill_qty <- Some 0.0005;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.0005"
    ; grid_interval = 0.75
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let evaluate ~now =
    drain ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:62369.0
      ~ask_price:62370.0
      ~asset_balance:0.0005
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  evaluate ~now:101.0;
  check
    bool
    "no sell while the ledger is fully reserved"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 101 = []);
  check bool "the owed rung survives the zero-available tick" true state.just_filled_buy;
  state.reserved_base <- 0.0;
  evaluate ~now:102.0;
  check
    bool
    "the rung places once the figures settle"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 102 <> []);
  check bool "placing the rung clears the latch" false state.just_filled_buy
;;

let test_nothing_placeable_clears_latch () =
  (* Balance holds no sellable inventory above the venue floor: the leg verifies nothing
     can be sold and clears the latch (a later fill re-arms it). No phantom order is
     pushed. *)
  let symbol = "NOTHING_PLACEABLE/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.0005;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.0005;
  state.cached_venue_min_notional <- 10.0;
  (* Balance is below the reserved accrual: no sellable inventory. *)
  state.reserved_base <- 0.0006248;
  state.accumulated_profit <- 2.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 62369.0;
  state.last_buy_fill_qty <- Some 0.0005;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.0005"
    ; grid_interval = 0.75
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:62369.0
    ~ask_price:62370.0
    ~asset_balance:0.0003
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "no sell pushed with no sellable inventory"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 100 = []);
  check
    bool
    "just_filled_buy cleared (verified nothing placeable)"
    false
    state.just_filled_buy
;;

let test_skimmed_fill_sell_uses_safe_available () =
  (* Skim reserve is excluded; sell offers all non-reserved available balance (0.8). *)
  let symbol = "SKIM_SELLABLE_ANT" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.grid_qty <- 0.1;
  state.cached_sell_mult <- 0.99;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.cached_qty_increment <- 0.000000001;
  state.position_base <- 1.0;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.reserved_base <- 0.2;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.asset_low <- false;
  state.inflight_sell <- false;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.just_filled_buy_at <- 100.0;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 0.1;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "0.1"
    ; grid_interval = 0.75
    ; sell_mult = "0.99"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:101.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.01
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "the owed sell offers the whole non-reserved available balance"
    true
    (List.exists
       (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
         o.operation = Dio_strategies.Strategy_common.Place
         && o.side = Dio_strategies.Strategy_common.Sell
         && o.symbol = symbol
         && abs_float (o.qty -. 0.8) < 1e-9)
       (Dio_strategies.Strategy_api.get_pending_orders 101))
;;

let test_sell_floors_safe_available () =
  (* Below-lot fill remainder stays in the account and is included in next available. *)
  let symbol = "FLOOR_SELL_HL/BTC/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.grid_qty <- 0.00022;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.00001;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.position_base <- 0.000209912;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.reserved_base <- 0.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.asset_low <- false;
  state.inflight_sell <- false;
  Sell_orders.clear state.open_sell_orders;
  state.pending_orders <- [];
  state.just_filled_buy <- true;
  state.just_filled_buy_at <- 100.0;
  state.last_buy_fill_price <- Some 50000.0;
  state.last_buy_fill_qty <- Some 0.000219912;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.00022"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let placed_sell_qty () =
    List.fold_left
      (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
        match o.operation, o.side with
        | Place, Sell when o.symbol = symbol -> acc +. o.qty
        | _ -> acc)
      0.0
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  let evaluate ~balance =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:100.0
      ~asset
      ~bid_price:50000.0
      ~ask_price:50001.0
      ~asset_balance:balance
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  drain ();
  evaluate ~balance:0.000209912;
  check (float 1e-12) "first sell floors to the lot" 0.0002 (placed_sell_qty ());
  (* Next fill leaves 0.000219912 available; sell floors to 0.00021. *)
  drain ();
  state.pending_orders <- [];
  Sell_orders.clear state.open_sell_orders;
  Hashtbl.clear state.sell_commitments;
  state.sell_commitments_gen <- state.sell_commitments_gen + 1;
  state.sell_commitments_clean <- true;
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  state.sell_holds_since_balance <- [];
  state.position_base <- 0.000219912;
  state.just_filled_buy <- true;
  evaluate ~balance:0.000219912;
  check
    (float 1e-12)
    "next sell floors the combined available balance"
    0.00021
    (placed_sell_qty ())
;;

let test_uncommitted_inventory_triggers_a_sell () =
  (* A fill whose rung was skipped (partial fill under the venue floor, or a lagging
     ledger) is stranded: with a sell already resting, nothing re-triggers the sell leg.
     Free non-reserved inventory above the venue floor must place its own rung, sized to
     the whole float so leftovers and dust clear together. *)
  let symbol = "INVENTORY_OWED_ANT" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.grid_qty <- 0.037;
  state.cached_sell_mult <- 0.99;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.cached_qty_increment <- 0.000000001;
  state.position_base <- 0.18;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.reserved_base <- 0.043;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.asset_low <- false;
  state.inflight_sell <- false;
  state.just_filled_buy <- false;
  state.last_buy_fill_price <- Some 110.0;
  state.last_buy_fill_qty <- Some 0.037;
  state.persisted_sell_levels <- [ 115.0, 0.1 ];
  Sell_orders.clear state.open_sell_orders;
  Sell_orders.push state.open_sell_orders "resting-1" 115.0 0.1;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "0.037"
    ; grid_interval = 1.0
    ; sell_mult = "0.99"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.1
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:101.0
    ~asset
    ~bid_price:110.0
    ~ask_price:110.01
    ~asset_balance:0.18
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "the stranded float places its own sell without a fill event"
    true
    (List.exists
       (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
         o.operation = Dio_strategies.Strategy_common.Place
         && o.side = Dio_strategies.Strategy_common.Sell
         && o.symbol = symbol
         && abs_float (o.qty -. 0.037) < 1e-6)
       (Dio_strategies.Strategy_api.get_pending_orders 101))
;;

let test_hl_empty_book_rearms_the_sell_leg () =
  (* Alpaca re-triggers itself through the persisted-level restore once its book empties;
     every other venue only woke on a fill, placement or a resting sell. An empty book
     with a last buy fill now re-triggers the leg everywhere and offers the whole safe
     available balance above reserved_base. *)
  let symbol = "HL_EMPTY_BOOK/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.grid_qty <- 1.0;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.000000001;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_price_increment <- 0.01;
  state.position_base <- 3.0;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.position_gross <- 3.0;
  state.reserved_base <- 0.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.sell_holds_since_balance <- [];
  state.last_balance_delta <- 0.0;
  state.asset_low <- false;
  state.inflight_sell <- false;
  state.just_filled_buy <- false;
  state.resuming_after_balance_flag <- false;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 1.0;
  state.last_buy_order_price <- None;
  state.persisted_sell_levels <- [];
  Sell_orders.clear state.open_sell_orders;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:101.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.01
    ~asset_balance:3.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "an empty book re-triggers the leg and sweeps the whole float"
    true
    (List.exists
       (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
         o.operation = Dio_strategies.Strategy_common.Place
         && o.side = Dio_strategies.Strategy_common.Sell
         && o.symbol = symbol
         && abs_float (o.qty -. 3.0) < 1e-6)
       (Dio_strategies.Strategy_api.get_pending_orders 101))
;;

let test_phantom_reserve_is_clamped () =
  (* reserved_base only ever grows. When it claims more base than the account holds the
     sellable float is gone and every sell is blocked below the venue floor. Clamp it, but
     never on a fill tick where a pending buy credit legitimately makes the ledger read
     low. *)
  let symbol = "PHANTOM_RESERVE/BTC/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.position_base <- 0.5;
  state.position_initialized <- true;
  state.staked_base <- 0.0;
  state.reserved_base <- 0.6;
  Dio_strategies.Strategy_api.reconcile_reserved_base
    ~state
    ~symbol
    ~held_gross:0.5
    ~unreflected:0.0
    ~base_balance_age:(Some 1.0);
  check
    (float 1e-12)
    "reserve clamped to the base the venue holds"
    0.5
    state.reserved_base;
  state.reserved_base <- 0.6;
  Dio_strategies.Strategy_api.reconcile_reserved_base
    ~state
    ~symbol
    ~held_gross:0.5
    ~unreflected:0.2
    ~base_balance_age:(Some 1.0);
  check (float 1e-12) "a pending buy credit defers the clamp" 0.6 state.reserved_base;
  Dio_strategies.Strategy_api.reconcile_reserved_base
    ~state
    ~symbol
    ~held_gross:0.5
    ~unreflected:0.0
    ~base_balance_age:(Some 120.0);
  check (float 1e-12) "a stale balance reading defers the clamp" 0.6 state.reserved_base;
  state.reserved_base <- 0.4;
  Dio_strategies.Strategy_api.reconcile_reserved_base
    ~state
    ~symbol
    ~held_gross:0.5
    ~unreflected:0.0
    ~base_balance_age:(Some 1.0);
  check (float 1e-12) "a backed reserve is untouched" 0.4 state.reserved_base
;;

let test_kraken_partial_sell_clamp () =
  (* Kraken (sell_mult, reserved-base guard): when available < sell_qty, the leg sells the
     existing non-accrued inventory (lot-rounded down) instead of blocking the whole sell,
     freeing capital and keeping the ladder running. *)
  let symbol = "KRAKEN_CLAMP/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 1.0;
  state.cached_sell_mult <- 0.999;
  state.cached_venue_min_qty <- 0.01;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 1.0;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "0.999"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:0.7
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let sell =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  match sell with
  | Some o -> check (float 1e-8) "clamped to available (non-accrued inventory)" 0.7 o.qty
  | None -> failwith "expected the clamped sell to be pushed"
;;

let test_kraken_dust_clamp_blocked_by_notional () =
  (* REGRESSION: after a 0.0198 XMR sell is placed, Kraken nets its hold and the next tick
     sees only a 0.0004 residual above reserved_base. The clamp branch used to offer that
     residual, which the venue rejected with "volume minimum not met". The venue's
     cost_min is the floor; a clamped residual worth less than it must not be dispatched,
     and the latch must clear so the leg stops retrying. *)
  let symbol = "KRAKEN_DUST/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.grid_qty <- 0.02;
  state.cached_sell_mult <- 0.99;
  state.cached_qty_increment <- 0.0001;
  state.cached_venue_min_qty <- 0.001;
  state.cached_venue_min_notional <- 1.0;
  state.reserved_base <- 0.0176;
  state.position_base <- 0.018;
  state.position_initialized <- true;
  state.position_venue_ts <- 99.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 590.0;
  state.last_buy_fill_qty <- Some 0.02;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.02"
    ; grid_interval = 2.0
    ; sell_mult = "0.99"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0016
    ; taker_fee = None
    ; accumulation_buffer = 0.1
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:590.0
    ~ask_price:590.1
    ~asset_balance:0.018
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:(Some 0.1)
    ~oracle_halted:false;
  check
    bool
    "sub-cost_min clamped residual is not dispatched"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 100 = []);
  check bool "latch cleared after the dust sell was refused" false state.just_filled_buy
;;

let test_alpaca_dollar_floor_gate () =
  (* Alpaca's venue floor is a dollar notional: a sell is attempted only when the
     non-accrued inventory is worth at least $1. Below the floor the leg withholds the
     order and keeps the latch (re-checked every tick); at/above it the sell is placed. *)
  let symbol = "ALPACA_FLOOR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 0.25;
  state.cached_sell_mult <- 1.0;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 142.0;
  state.last_buy_fill_qty <- Some 0.25;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "0.25"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* Below the dollar floor: 0.005 shares x 142 = 0.71 < $1. *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:142.0
    ~ask_price:142.1
    ~asset_balance:0.005
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "no sell below the dollar floor"
    true
    (Dio_strategies.Strategy_api.get_pending_orders 100 = []);
  (* At/above the floor: 0.5 shares x 142 = $71 >= $1. *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:142.0
    ~ask_price:142.1
    ~asset_balance:0.5
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  let found =
    List.exists
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      pushed
  in
  check bool "sell placed above the dollar floor" true found
;;

let test_alpaca_verified_nothing_to_sell_consumes_latch () =
  (* LIT wedge: a dust balance (venue 403, balance ~0), a ghost-buy re-placement arming
     just_filled_buy, no resting sells, and a stale last_buy_fill_price. The trigger is
     owed but can never place (missing_alpaca_sell_grid requires inventory_ok), so the
     latch stayed dead-armed and the leg re-fired the inventory-gate warn every book tick
     (with the live ref price interpolated into the reason, defeating the dedup window).
     Verified nothing-to-sell must clear the latch on a fresh below-floor balance, and the
     persistent grid-maintenance clause must still place the sell on inventory recovery -
     no owed sell is lost. *)
  let symbol = "ALPACA_LIT_WEDGE/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 0.26;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.000000001;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_price_increment <- 0.01;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.persisted_sell_levels <- [];
  state.last_buy_fill_price <- Some 73.95;
  state.last_buy_fill_qty <- Some 0.26;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "0.26"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let evaluate ~now ~balance ~buy_attempted =
    drain ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:(if balance > 0.0 then 73.94 else 71.83)
      ~ask_price:(if balance > 0.0 then 74.23 else 74.23)
      ~asset_balance:balance
      ~buy_attempted
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  let pushed_sell () =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  (* Tick 1: ghost-buy placement tick arms the latch; dust balance verified below the $1
     floor -> consumed, nothing placed, no warn loop. *)
  state.just_filled_buy <- false;
  evaluate ~now:100.0 ~balance:0.000000003 ~buy_attempted:true;
  check bool "no sell pushed on a dust balance" true (pushed_sell () = None);
  check
    bool
    "latch consumed on verified nothing-to-sell (was the dead-armed wedge)"
    false
    state.just_filled_buy;
  (* Tick 2: a later book tick with buy_attempted=false neither re-arms the latch nor
     pushes anything. *)
  evaluate ~now:101.0 ~balance:0.000000003 ~buy_attempted:false;
  check
    bool
    "resting state neither re-arms the latch nor pushes a sell"
    (state.just_filled_buy = false && pushed_sell () = None)
    true;
  (* Tick 3: inventory recovers above the floor - the persistent (open_sell_orders = [] /\
     last_buy_fill_price) grid-maintenance clause places the fill-anchored sell without
     the latch. *)
  evaluate ~now:102.0 ~balance:0.5 ~buy_attempted:false;
  match pushed_sell () with
  | Some o ->
    check (float 1e-8) "recovered inventory sells the whole available balance" 0.5 o.qty;
    check bool "sell re-anchors above the fill price" (Option.get o.price > 73.95) true
  | None -> failwith "expected the grid-maintenance sell after inventory recovery"
;;

let test_alpaca_persistence_never_hijacks_owed_sell () =
  (* Restore is the sell leg's first obligation. A persisted dust level from legacy
     clamped sizing must not hijack a buy fill's owed sell, but it is also not allowed to
     wedge maintenance: it is selected first, fails the $1 floor and is pruned, then the
     fill's strategy-sized sell places at fill + gi on the next pass. *)
  let symbol = "ALPACA_PERSIST/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 0.26;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.000000001;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_price_increment <- 0.01;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.just_filled_buy <- true;
  state.just_filled_buy_at <- 100.0;
  state.last_buy_fill_price <- Some 76.87;
  state.last_buy_fill_qty <- Some 0.26;
  (* Dust persisted level from legacy clamped sizing. *)
  state.persisted_sell_levels <- [ 75.98, 1e-09 ];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "0.26"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let evaluate ~now ~balance =
    drain ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:76.9
      ~ask_price:77.0
      ~asset_balance:balance
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  let pushed_sell () =
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && o.symbol = symbol)
      (Dio_strategies.Strategy_api.get_pending_orders 100)
  in
  (* 1. Restore outranks a fresh fill's owed sell: the dust level is selected first,
        fails the $1 floor and is pruned instead of hijacking maintenance. *)
  evaluate ~now:100.0 ~balance:0.26;
  check
    bool
    "nothing pushed while pruning the unplaceable dust level"
    true
    (pushed_sell () = None);
  check
    bool
    "dust level is pruned from the ladder of record"
    true
    (not (List.exists (fun (p, _) -> p = 75.98) state.persisted_sell_levels));
  (* 2. The clean ladder lets the buy fill's owed sell place, strategy-sized
        (fill + gi = 77.25, 1:1 qty). *)
  evaluate ~now:101.0 ~balance:0.26;
  (match pushed_sell () with
   | Some o ->
     check (float 1e-6) "owed sell keeps strategy qty" 0.26 o.qty;
     check
       (float 0.005)
       "owed sell keeps fill+gi price, not the persisted level"
       77.25
       (match o.price with
        | Some p -> p
        | None -> 0.0)
   | None -> failwith "expected the strategy-sized owed sell to be pushed");
  (* 3. With the owed sell resting (acked, latch released) and nothing new owed, the
     maintenance path restores missing levels: a real dropped rung returns at its recorded
     price/qty. *)
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  state.open_sell_orders <- Sell_orders.of_list [ "rest1", 77.25, 0.26 ];
  state.persisted_sell_levels <- [ 80.0, 0.26 ];
  evaluate ~now:220.0 ~balance:0.52;
  match pushed_sell () with
  | Some o ->
    check
      (float 0.005)
      "restored rung keeps its own price"
      80.0
      (match o.price with
       | Some p -> p
       | None -> 0.0);
    check (float 1e-6) "restored rung keeps its own qty" 0.26 o.qty
  | None -> failwith "expected the dropped rung to be restored"
;;

(* Shared Alpaca asset for the excess-inventory sweep tests. *)
let alpaca_excess_asset ~symbol =
  { Dio_strategies.Strategy_api.exchange = "alpaca"
  ; symbol
  ; qty = "1.0"
  ; grid_interval = 1.0
  ; sell_mult = "1.0"
  ; strategy = "Ladder"
  ; maker_fee = Some 0.0
  ; taker_fee = None
  ; accumulation_buffer = 0.05
  ; base_accumulation = true
  ; sell_levels_persistence = true
  }
;;

let drain_order_buffer () =
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec go () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> go ()
    | None -> ()
  in
  go ()
;;

let reset_alpaca_excess_state symbol =
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 1.0;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.000000001;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_price_increment <- 0.01;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.persisted_sell_levels <- [];
  state.just_filled_buy <- false;
  state.resuming_after_balance_flag <- false;
  state.inflight_sell <- false;
  state.last_buy_fill_price <- None;
  state.last_buy_fill_qty <- None;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  drain_order_buffer ();
  state
;;

let pushed_sell_for symbol =
  List.find_opt
    (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
      o.operation = Dio_strategies.Strategy_common.Place
      && o.side = Dio_strategies.Strategy_common.Sell
      && o.symbol = symbol)
    (Dio_strategies.Strategy_api.get_pending_orders 100)
;;

let test_alpaca_owed_sell_survives_lagging_venue_free () =
  (* A buy fill is owed its 1:1 sell on the fill tick. Alpaca's free-base figure
     (qty_available) lags the fill; the un-reflected buy credit bridges it so the owed
     sell still places on the fill tick. *)
  let symbol = "ALPACA_LAG_FREE/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 1.0;
  state.buy_credits_since_balance <- [ 100.0, 1.0 ];
  state.credit_anchor <- 0.0;
  Alpaca.Balances.set_available_balance_for_test symbol 0.0;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let evaluate ~now ~balance =
    drain_order_buffer ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:100.0
      ~ask_price:100.1
      ~asset_balance:balance
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  (* Tick 1: the venue free figure lags at 0, but the buy credit covers the filled lot. *)
  evaluate ~now:100.0 ~balance:1.0;
  (match pushed_sell_for symbol with
   | Some o ->
     check (float 1e-6) "the owed sell keeps the fill's qty" 1.0 o.qty;
     check bool "the owed sell prices above the fill" (Option.get o.price > 100.0) true;
     check bool "placing the rung clears the latch" false state.just_filled_buy
   | None ->
     failwith "expected the owed sell on the fill tick despite a lagging venue figure");
  (* Tick 2: the venue figure catches up - no second rung at the same price. *)
  state.buy_credits_since_balance <- [];
  Alpaca.Balances.set_available_balance_for_test symbol 1.0;
  evaluate ~now:101.0 ~balance:1.0;
  check
    bool
    "no duplicate rung once the venue catches up"
    true
    (pushed_sell_for symbol = None)
;;

let test_alpaca_excess_refills_before_dumping () =
  (* Ladder [101 x1; 99 x1] entirely missing, 3.0 sellable (1.0 beyond the ladder). Excess
     must not fold into a restore: the top missing rung goes out at its own recorded qty
     (1.0), rebuilding the ladder rung-by-rung; only a complete ladder gets the sweep. *)
  let symbol = "ALPACA_EXCESS_REFILL/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.persisted_sell_levels <- [ 101.0, 1.0; 99.0, 1.0 ];
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:3.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  match pushed_sell_for symbol with
  | Some o ->
    check
      (float 0.005)
      "missing top rung restored at its recorded price"
      101.0
      (Option.value o.price ~default:0.0);
    check
      (float 1e-6)
      "missing top rung keeps its own qty (excess waits for a complete ladder)"
      1.0
      o.qty
  | None -> failwith "expected the missing top rung to be restored"
;;

let test_alpaca_inflight_amend_rung_not_restored () =
  (* Regression: an Alpaca fractional amend is cancel+replace. The old order leaves the
     feed before the replacement lists; restoring the "missing" rung races the replacement
     and is rejected with HTTP 403 "insufficient qty available" (seen on SMH). The cover
     is the pending-amend marker, so it closes on the venue's terminal event, not a timer. *)
  let symbol = "ALPACA_INFLIGHT_AMEND/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.pending_orders <- [];
  state.persisted_sell_levels <- [ 101.0, 1.0 ];
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let feed = ref [] in
  let iter f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
  let sync () =
    let open_p, missing_p =
      match
        Dio_strategies.Strategy_api.sync_open_orders
          ~state
          ~now:100.0
          ~asset
          ~bid_price:100.0
          ~lot_qty:1.0
          ~iter_open_orders:iter
          ~get_open_orders_generation:(fun () -> -1)
          ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
          ~ecfg
      with
      | _, _, _, _, _, open_p, missing_p -> open_p, missing_p
    in
    open_p, missing_p
  in
  let evaluate ~now (open_p, missing_p) =
    drain_order_buffer ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:(open_p, missing_p)
      ~state
      ~now
      ~asset
      ~bid_price:100.0
      ~ask_price:100.1
      ~asset_balance:3.0
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  (* Amend dispatched; its cancel has landed but the replacement is not listed yet. *)
  state.pending_orders
  <- [ "pending_amend_top-oid", Dio_strategies.Strategy_common.Sell, 101.0, 100.0 ];
  evaluate ~now:100.0 (sync ());
  check
    bool
    "no restore while the amended rung's replacement is in flight"
    true
    (pushed_sell_for symbol = None);
  (* The venue answered (amend failed, or the old order was genuinely cancelled): the
     pending marker is retired, so the missing rung is restored on this same cycle. *)
  state.pending_orders <- [];
  evaluate ~now:100.0 (sync ());
  match pushed_sell_for symbol with
  | Some o ->
    check (float 1e-6) "amend resolution restores the dropped rung immediately" 1.0 o.qty;
    check
      (float 0.005)
      "restored rung keeps its recorded price"
      101.0
      (Option.value o.price ~default:0.0)
  | None -> failwith "expected the dropped rung to be restored once the amend resolved"
;;

let test_alpaca_reserve_is_excluded_from_ledger_basis () =
  (* Every venue sizes off its available figure: 3.0 free, reserved 0.00234, so 2.99766 is
     sellable and the reserve is never offered. With the whole balance reserved the same
     account places nothing. *)
  let symbol = "ALPACA_RESERVE_LEDGER/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.reserved_base <- 0.00234;
  Sell_orders.clear state.open_sell_orders;
  state.persisted_sell_levels <- [];
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 1.0;
  Alpaca.Balances.set_available_balance_for_test symbol 3.0;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let evaluate () =
    drain_order_buffer ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~ask_price:100.1
      ~asset_balance:3.0
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  evaluate ();
  (match pushed_sell_for symbol with
   | Some o ->
     check
       bool
       "the sell is clamped to the ledger's un-reserved base"
       (o.qty <= 3.0 -. 0.00234 +. 1e-6)
       true
   | None -> failwith "expected the un-reserved ledger base to be offered");
  (* Nothing left above the reserve: the same account offers nothing. *)
  drain_order_buffer ();
  state.reserved_base <- 3.0;
  evaluate ();
  check bool "a fully reserved balance offers nothing" true (pushed_sell_for symbol = None)
;;

let test_alpaca_restore_prunes_unfundable_rung () =
  (* The file is the ladder of record, so a cancelled rung stays recorded and is re-placed
     top-down at its recorded price/qty. When the account can no longer back it (here: 1.0
     held, 0.1 of it reserved, so only 0.9 is sellable against a recorded 1.0) the rung is
     REMOVED instead of being clamped to the remainder: an un-restable level left in the
     file reports inventory that is not there and re-tries forever. *)
  let symbol = "ALPACA_RESTORE_UNFUNDED/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.reserved_base <- 0.1;
  state.persisted_sell_levels <- [ 101.0, 1.0 ];
  Sell_orders.clear state.open_sell_orders;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "an un-fundable rung is not re-placed for a partial qty"
    true
    (pushed_sell_for symbol = None);
  check
    bool
    "the un-fundable rung is removed from the ladder of record"
    true
    (not
       (List.exists
          (fun (p, _) -> abs_float (p -. 101.0) < 1e-6)
          state.persisted_sell_levels))
;;

let test_alpaca_restore_keeps_rung_while_venue_free_lags () =
  (* A manual cancel frees the base on the ledger at once, but Alpaca's [qty_available]
     keeps counting it as held until the next poll. The restore budget must not prune a
     rung the ledger can fund. *)
  let symbol = "ALPACA_RESTORE_CANCEL_LAG/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.persisted_sell_levels <- [ 101.0, 1.0 ];
  Alpaca.Balances.set_available_balance_for_test symbol 0.0;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "a lagging venue figure does not prune a ledger-funded rung"
    true
    (List.exists
       (fun (p, _) -> abs_float (p -. 101.0) < 1e-6)
       state.persisted_sell_levels)
;;

let test_alpaca_restore_replaces_top_down_and_prunes_the_bottom () =
  (* Cancelled rungs come back top-down at their recorded price/qty so the best profit is
     locked in first. Here the account holds only enough for the TOP rung, so the bottom
     one is dropped from the file - it was never placed. *)
  let symbol = "ALPACA_RESTORE_TOPDOWN/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.persisted_sell_levels <- [ 101.0, 1.0; 99.0, 1.0 ];
  Sell_orders.clear state.open_sell_orders;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  (match pushed_sell_for symbol with
   | Some o ->
     check
       (float 0.005)
       "the highest-priced rung is replaced first"
       101.0
       (Option.value o.price ~default:0.0);
     check (float 1e-6) "the replacement keeps its recorded qty" 1.0 o.qty
   | None -> failwith "expected the top rung to be replaced");
  check
    bool
    "the bottom rung that could not be backed is dropped from the file"
    true
    (not
       (List.exists
          (fun (p, _) -> abs_float (p -. 99.0) < 1e-6)
          state.persisted_sell_levels))
;;

(* A rung recorded before a buy was placed can sit at or below that buy's limit. The venue
   rejects the sell as a wash trade (self-cross), so the rung is skipped and dropped from
   the ladder of record instead of retrying into the same rejection every cycle. A rung
   above the buy still restores. *)
let test_alpaca_restore_skips_rung_below_resting_buy () =
  let symbol = "ALPACA_RESTORE_WASH/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.last_buy_order_id <- Some "buy-1";
  state.last_buy_order_price <- Some 137.61;
  state.persisted_sell_levels <- [ 131.73, 1.0 ];
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let run () =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:100.0
      ~asset
      ~bid_price:131.0
      ~ask_price:131.1
      ~asset_balance:1.0
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  run ();
  check
    bool
    "a rung at or below the resting buy is not placed"
    true
    (pushed_sell_for symbol = None);
  check
    bool
    "the crossing rung is pruned from the ladder of record"
    true
    (state.persisted_sell_levels = []);
  drain_order_buffer ();
  state.persisted_sell_levels <- [ 140.0, 1.0 ];
  run ();
  match pushed_sell_for symbol with
  | Some o ->
    check
      (float 0.005)
      "a rung above the resting buy still restores"
      140.0
      (Option.value o.price ~default:0.0)
  | None -> failwith "expected the rung above the resting buy to be restored"
;;

(* Alpaca sells 1:1 ([sell_uses_mult] false), so the slice it wants to keep has to be
   skimmed out of the buy fill - exactly like Hyperliquid and Kraken. Gating that skim on
   [use_accumulation_sells] (false for Alpaca, because that flag describes the SELL basis)
   meant Alpaca never accrued anything while [accumulated_profit] kept climbing past the
   buffer. Fill: 0.08 @ 100, sell_mult 0.98 -> 0.0016 retained. *)
let test_alpaca_restore_keeps_sibling_of_inflight_rung () =
  (* Both rungs were cancelled. The first pass restores the top one and arms its
     commitment; the follow-up pass sees BOTH rungs missing (the venue partition cannot
     see the in-flight commitment) while the free base already has the top rung deducted.
     The sibling must not be pruned: it is fundable, and the restore slot moves to it. *)
  let symbol = "ALPACA_RESTORE_INFLIGHT/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.reserved_base <- 0.0;
  Hashtbl.reset state.sell_commitments;
  state.persisted_sell_levels <- [ 101.0, 1.0; 99.0, 1.0 ];
  Sell_orders.clear state.open_sell_orders;
  Dio_strategies.Strategy_api.arm_sell_commitment
    ~state
    ~id:"pending_sell_101.00"
    ~price:101.0
    ~qty:1.0;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:2.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:1.0
    ~base_balance_age:None
    ~oracle_halted:false;
  check
    bool
    "the sibling of an in-flight rung stays in the ladder of record"
    true
    (List.exists (fun (p, _) -> abs_float (p -. 99.0) < 1e-6) state.persisted_sell_levels);
  match pushed_sell_for symbol with
  | Some o ->
    check
      (float 0.005)
      "the restore slot moves to the fundable sibling, not the in-flight rung"
      99.0
      (Option.value o.price ~default:0.0)
  | None -> failwith "expected the sibling rung to be restored"
;;

(* Exact prod SPCX session-boundary regression: Alpaca expires every fractional DAY sell
   at the regular close, and a placement-only buy tick must not consolidate the ladder
   into one whole-inventory sell at the lowest rung. Restore runs top-down at each rung's
   recorded price/qty, and uncommitted new-sell paths cannot touch rung-backed base. *)
let test_alpaca_session_boundary_restores_ladder_top_down () =
  let symbol = "ALPACA_BOUNDARY_RESTORE/USD" in
  let state = reset_alpaca_excess_state symbol in
  let rungs =
    [ 159.01, 0.01891997
    ; 158.31, 0.01900726
    ; 157.91, 0.01905906
    ; 157.51, 0.01909536
    ; 156.56, 0.01920510
    ; 155.78, 0.01927897
    ; 155.39, 0.01938709
    ; 154.99, 0.01941964
    ]
  in
  let total_qty = List.fold_left (fun acc (_, q) -> acc +. q) 0.0 rungs in
  state.persisted_sell_levels <- rungs;
  state.reserved_base <- 0.02361342;
  state.last_buy_fill_price <- Some 154.608;
  state.last_buy_fill_qty <- Some 0.01941964;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let evaluate ~now ~buy_attempted =
    drain_order_buffer ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:154.98
      ~ask_price:155.0
      ~asset_balance:0.17698588
      ~buy_attempted
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  let accept_restored_order (_o : Dio_strategies.Strategy_common.strategy_order) =
    state.pending_orders <- [];
    state.inflight_sell <- false;
    ignore
      (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
         state.duplicate_key_sell);
    Hashtbl.reset state.sell_commitments;
    state.sell_commitments_gen <- state.sell_commitments_gen + 1;
    state.sell_commitments_clean <- true
  in
  let placed = ref [] in
  let expected_desc =
    List.sort (fun (p1, _) (p2, _) -> Float.compare p2 p1) rungs
  in
  List.iteri
    (fun i _ ->
      evaluate ~now:(100.0 +. float_of_int i) ~buy_attempted:true;
      match pushed_sell_for symbol with
      | None -> failwith "expected a top-down restore order"
      | Some o ->
        let p = Option.value o.price ~default:0.0 in
        let q = o.qty in
        check
          bool
          "no restored rung exceeds the recorded per-rung qty"
          true
          (q <= 0.01941964 +. 1e-6);
        placed := (p, q) :: !placed;
        accept_restored_order o)
    expected_desc;
  let got = List.rev !placed in
  let same_levels =
    List.length got = List.length expected_desc
    && List.for_all2
         (fun (gp, gq) (ep, eq) ->
           abs_float (gp -. ep) < 1e-6 && abs_float (gq -. eq) < 1e-6)
         got
         expected_desc
  in
  check bool "all rungs restored highest-to-lowest at recorded price/qty" true same_levels;
  check
    bool
    "no whole-inventory consolidation order was placed"
    true
    (not (List.exists (fun (_, q) -> q > 0.03) got));
  let restored_qty = List.fold_left (fun acc (_, q) -> acc +. q) 0.0 got in
  check
    (float 1e-8)
    "restored qty equals the recorded ladder total, not more"
    total_qty
    restored_qty;
  check
    bool
    "every persisted rung survived restoration"
    true
    (List.length state.persisted_sell_levels = List.length rungs)
;;

(* A genuine fill arriving during a restore ladder must wait for the older rungs to come
   back top-down, then place only its own unallocated qty at fill + gi. *)
let test_alpaca_fill_during_restore_places_only_unallocated () =
  let symbol = "ALPACA_FILL_RESTORE/USD" in
  let state = reset_alpaca_excess_state symbol in
  state.persisted_sell_levels <- [ 110.0, 1.0; 105.0, 1.0 ];
  state.reserved_base <- 0.0;
  state.just_filled_buy <- true;
  state.just_filled_buy_at <- 100.0;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 1.0;
  let asset = alpaca_excess_asset ~symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let evaluate ~now =
    drain_order_buffer ();
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now
      ~asset
      ~bid_price:100.0
      ~ask_price:100.1
      ~asset_balance:3.0
      ~buy_attempted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:None
      ~oracle_halted:false
  in
  let accept (_o : Dio_strategies.Strategy_common.strategy_order) =
    state.pending_orders <- [];
    state.inflight_sell <- false;
    ignore
      (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
         state.duplicate_key_sell);
    Hashtbl.reset state.sell_commitments;
    state.sell_commitments_gen <- state.sell_commitments_gen + 1;
    state.sell_commitments_clean <- true
  in
  evaluate ~now:100.0;
  (match pushed_sell_for symbol with
   | Some o ->
     check
       (float 0.005)
       "highest rung restores before the fresh fill rung"
       110.0
       (Option.value o.price ~default:0.0);
     check (float 1e-6) "restore keeps recorded qty" 1.0 o.qty;
     check bool "fill latch survives restore placement" true state.just_filled_buy;
     accept o
   | None -> failwith "expected top rung restore");
  evaluate ~now:101.0;
  (match pushed_sell_for symbol with
   | Some o ->
     check
       (float 0.005)
       "second rung restores next"
       105.0
       (Option.value o.price ~default:0.0);
     check (float 1e-6) "second restore keeps recorded qty" 1.0 o.qty;
     check bool "fill latch still survives" true state.just_filled_buy;
     accept o
   | None -> failwith "expected second rung restore");
  evaluate ~now:102.0;
  (match pushed_sell_for symbol with
   | Some o ->
     check
       (float 0.005)
       "fresh fill gets its own fill+gi price after restore completes"
       101.0
       (Option.value o.price ~default:0.0);
     check
       (float 1e-6)
       "fresh fill sells only its unallocated qty, not the ladder base"
       1.0
       o.qty;
     check bool "fill latch clears after its own sell" false state.just_filled_buy
   | None -> failwith "expected the fresh fill's own rung after restore");
  check
    bool
    "the real persisted rungs remain in the ladder of record"
    true
    (List.length state.persisted_sell_levels = 3)
;;

let test_alpaca_buy_fill_skims_reserve () =
  let symbol = "ALPACA_SKIM/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 0.08;
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state.cached_sell_mult <- 0.98;
  state.cached_qty_increment <- 0.000000001;
  state.base_accumulation_enabled <- true;
  state.accumulation_buffer <- 0.5;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 10.0;
  state.profit_since_skim <- 10.0;
  state.position_base <- 0.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  Sell_orders.clear state.open_sell_orders;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.0
    symbol
    "alpaca-skim-buy-1"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:0.08
    None;
  check
    bool
    "alpaca buy fill accrues into reserved_base (was always zero before)"
    true
    (state.reserved_base > 0.0 && state.reserved_base < 0.08);
  check
    (float 1e-6)
    "the skim is debited from accumulated_profit at the fill price"
    10.0
    (state.accumulated_profit +. (state.reserved_base *. 100.0));
  check
    bool
    "the reported buy reference is the full fill"
    true
    (match state.last_buy_fill_qty with
     | Some q -> abs_float (q -. 0.08) < 1e-9
     | None -> false);
  (* Profit below the buffer keeps the lot intact: no reserve without coverage. *)
  let symbol2 = "ALPACA_SKIM_UNDER/USD" in
  let state2 = Dio_strategies.Strategy_api.get_strategy_state symbol2 in
  state2.exchange_id <- "alpaca";
  state2.grid_qty <- 0.08;
  state2.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "alpaca";
  state2.cached_sell_mult <- 0.98;
  state2.cached_qty_increment <- 0.000000001;
  state2.base_accumulation_enabled <- true;
  state2.accumulation_buffer <- 5.0;
  state2.reserved_base <- 0.0;
  state2.accumulated_profit <- 0.01;
  state2.position_base <- 0.0;
  state2.startup_replay <- false;
  state2.last_fill_oid <- None;
  Sell_orders.clear state2.open_sell_orders;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol2;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.0
    symbol2
    "alpaca-skim-buy-2"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:0.08
    None;
  check (float 1e-9) "profit below the buffer does not skim" 0.0 state2.reserved_base
;;

(* Hyperliquid-like spot charges the buy fee in base: the lot and skim are net, the
   reported buy reference is the full net quantity, and the skim cost prices the gross
   quote. *)
let test_hl_buy_fill_skims_net_qty_and_gross_cost () =
  let symbol = "SKIM_HL_FEE/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:4;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.08;
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.cached_sell_mult <- 0.98;
  state.cached_qty_increment <- 0.0001;
  state.maker_fee <- 0.001;
  state.base_accumulation_enabled <- true;
  state.accumulation_buffer <- 0.5;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 10.0;
  state.profit_since_skim <- 10.0;
  state.position_base <- 0.0;
  state.attributed_balance_increase <- 0.0;
  state.buy_credits_since_balance <- [];
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  Sell_orders.clear state.open_sell_orders;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done symbol;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.0
    symbol
    "hl-fee-buy"
    Dio_strategies.Strategy_common.Buy
    ~fill_price:100.0
    ~fill_qty:0.08
    None;
  let net_qty = 0.08 *. (1.0 -. 0.001) in
  (* retained = 0.07992 * 0.02 = 0.0015984, ceiled to the 0.0001 lot step. *)
  let skim = 0.0016 in
  let cost = skim *. 100.0 /. (1.0 -. 0.001) in
  check (float 1e-9) "skim is taken from the net quantity" skim state.reserved_base;
  check
    (option (float 1e-9))
    "reported buy reference is the full net quantity"
    (Some net_qty)
    state.last_buy_fill_qty;
  check
    bool
    "reserved base leaves the sellable lot below the reported fill"
    true
    (match state.last_buy_fill_qty with
     | Some q -> abs_float (q -. state.reserved_base -. (net_qty -. skim)) < 1e-12
     | None -> false);
  check
    (float 1e-9)
    "the skim is debited at the gross quote spent (fee inclusive)"
    (10.0 -. cost)
    state.accumulated_profit;
  check
    bool
    "the newest lot is the net remaining quantity"
    true
    (match state.buy_lots with
     | [ (p, q) ] ->
       abs_float (p -. 100.0) < 1e-12 && abs_float (q -. (net_qty -. skim)) < 1e-12
     | _ -> false);
  (* Only the sellable remainder can be offered; the reserve stays out of the order. *)
  let sell_qty = net_qty -. skim in
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:101.0
    symbol
    "hl-fee-sell"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:101.0
    ~fill_qty:sell_qty
    None;
  let spread = (101.0 -. 100.0) *. sell_qty in
  let sell_fee = 101.0 *. sell_qty *. 0.001 in
  (* The remaining lot also paid its buy fee in base; its quote equivalent is the gross
     fee-inclusive cost difference, so both legs are accounted. *)
  let buy_fee = 100.0 *. sell_qty *. (0.001 /. (1.0 -. 0.001)) in
  check
    (float 1e-9)
    "the adjusted sell credits its spread less both legs' fees"
    (10.0 -. cost +. spread -. sell_fee -. buy_fee)
    state.accumulated_profit
;;

(* The ladder of record must track reality in both directions:
   - a filled rung LEAVES the file (it is gone venue-side), and
   - a cancelled rung STAYS in the file (Alpaca fractional orders are day TIF, so the
     venue kills them at the close), which is what lets the next cycle notice held spot
     inventory with no order behind it and replace the rung top-down. Both sides run
     through the real lifecycle handlers, not a shortcut. *)
let test_alpaca_ladder_of_record_tracks_fills_and_cancels () =
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  (* Fill: the resting rung and its recorded level both go. *)
  let filled_symbol = "ALPACA_LEVELS_FILL/USD" in
  let filled = reset_alpaca_excess_state filled_symbol in
  filled.persisted_sell_levels <- [ 101.0, 1.0 ];
  filled.open_sell_orders
  <- Sell_orders.of_list [ "oid-101-" ^ filled_symbol, 101.0, 1.0 ];
  filled.last_fill_oid <- None;
  Dio_strategies.Strategy_api.Strategy.set_startup_replay_done filled_symbol;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:100.0
    filled_symbol
    ("oid-101-" ^ filled_symbol)
    Dio_strategies.Strategy_common.Sell
    ~fill_price:101.0
    ~fill_qty:1.0
    None;
  check
    bool
    "a filled sell rung is removed from the ladder of record"
    true
    (filled.persisted_sell_levels = []);
  check bool "the removal is marked for persistence" true filled.persistence_dirty;
  check
    bool
    "the filled rung is no longer tracked as resting"
    true
    (Sell_orders.length filled.open_sell_orders = 0);
  (* Cancel: the level survives, and the next cycle replaces that rung at its recorded
     price/qty - the top-down restore, driven by held inventory with no order behind it. *)
  let cancelled_symbol = "ALPACA_LEVELS_CANCEL/USD" in
  let state = reset_alpaca_excess_state cancelled_symbol in
  state.persisted_sell_levels <- [ 101.0, 1.0 ];
  state.open_sell_orders
  <- Sell_orders.of_list [ "oid-101-" ^ cancelled_symbol, 101.0, 1.0 ];
  Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
    ~now:100.0
    cancelled_symbol
    ("oid-101-" ^ cancelled_symbol)
    Dio_strategies.Strategy_common.Sell
    None;
  check
    bool
    "the cancelled rung leaves the book"
    true
    (Sell_orders.length state.open_sell_orders = 0);
  check
    bool
    "a cancelled (TIF-expired) rung stays in the ladder of record"
    true
    (state.persisted_sell_levels = [ 101.0, 1.0 ]);
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:101.0
    ~asset:(alpaca_excess_asset ~symbol:cancelled_symbol)
    ~bid_price:100.0
    ~ask_price:100.1
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  (match pushed_sell_for cancelled_symbol with
   | Some o ->
     check
       (float 0.005)
       "the cancelled rung is replaced at its recorded price"
       101.0
       (Option.value o.price ~default:0.0);
     check (float 1e-6) "and at its recorded qty" 1.0 o.qty
   | None -> failwith "expected the cancelled rung to be replaced");
  check
    bool
    "the level stays recorded while it is back on the book"
    true
    (List.exists
       (fun (p, q) -> abs_float (p -. 101.0) < 1e-6 && abs_float (q -. 1.0) < 1e-6)
       state.persisted_sell_levels)
;;

let test_sell_lifts_to_ask_not_fill () =
  (* Every venue prices the owed sell at max(fill + gi, ask): a rung below the ask would
     cross the book and take instead of resting. Alpaca used to skip the lift. *)
  let symbol = "ALPACA_ANCHOR/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.grid_qty <- 1.0;
  state.cached_sell_mult <- 1.0;
  state.cached_venue_min_qty <- 0.000000001;
  state.cached_venue_min_notional <- 1.0;
  state.reserved_base <- 0.0;
  Sell_orders.clear state.open_sell_orders;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some 1.0;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "alpaca" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  (* Market above fill + gi: fill 100.00 + 1% = 101.00, ask 105.00. The rung lifts to the
     ask so it rests instead of crossing. *)
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:100.0
    ~asset
    ~bid_price:100.0
    ~ask_price:105.0
    ~asset_balance:1.0
    ~buy_attempted:false
    ~ecfg
    ~locked_in_sells:0.0
    ~base_balance_age:None
    ~oracle_halted:false;
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 100 in
  match pushed with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      bool
      "sell is a sell order"
      true
      (o.operation = Dio_strategies.Strategy_common.Place
       && o.side = Dio_strategies.Strategy_common.Sell
       && o.symbol = symbol);
    check (option (float 0.)) "sell lifts to the ask" (Some 105.0) o.price
  | _ -> failwith "expected exactly one sell order"
;;

let test_new_buy_respects_2x_gi_closest_sell () =
  (* A fresh buy (no resting buy) placed after a fill sits at least 2x the grid interval
     below the closest resting sell, the spacing the trailing leg enforces via
     exact_target (sell_price - 2*gi). Without it a new buy can land within ~1x rung of
     the lowest sell. *)
  let symbol = "SPACE_SELL/USD" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "kraken";
  st.grid_qty <- 1.0;
  let grid_interval = 0.5 in
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.001
    ; taker_fee = Some 0.002
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  let drain () = ignore (Dio_strategies.Strategy_api.get_pending_orders 100) in
  drain ();
  (* Closest sell 100.40, bid 100.00, gi 0.5%: the 2*gi cap anchors on the sell price, so
     the buy must not exceed 100.40 - 2*gi(100.40) = 99.396. The raw grid buy (0.5% below
     bid) is 99.50, above the cap, so the cap pulls it to 99.396. *)
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:100.0
       ~ask_price:100.0
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:0
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:(Some ("sell1", 100.40)));
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 10 in
  match pushed with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      bool
      "buy placed"
      true
      (o.operation = Dio_strategies.Strategy_common.Place
       && o.side = Dio_strategies.Strategy_common.Buy);
    (match o.price with
     | Some p ->
       let cap = 100.40 -. (100.40 *. (2.0 *. 0.5 /. 100.0)) in
       check
         bool
         "buy respects the sell-anchored 2x gi closest-sell cap"
         true
         (p <= cap +. 1e-6)
     | None -> failwith "buy missing price")
  | _ -> failwith "expected exactly one buy order"
;;

let test_fresh_buy_clamps_against_companion_sell () =
  (* REGRESSION: the fresh buy leg runs before the sell leg, so the companion sell it is
     about to place is not in the open-order feed yet. Clamping only against sells already
     in the feed let a buy passed against a higher stale sell land inside the newer, lower
     companion sell's 2x gi zone; the next tick amended it down (place-then-amend churn).
     The clamp must anticipate the companion sell. Geometry (gi 0.5%, 2-decimal rounding):
     last buy fill = 100.00, bid/ask = 100.40 (within one gi of the fill) companion sell =
     100.00 * 1.005 = 100.50 companion floor = 100.50 - 2*gi*100.50 = 99.495 stale feed
     sell = 101.00 -> old floor 99.99 (does not bind) raw grid buy = 100.40 * 0.995 =
     99.90 (the churn price) *)
  let symbol = "SPACE_COMPANION/USD" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "kraken";
  st.grid_qty <- 1.0;
  st.last_buy_fill_price <- Some 100.00;
  (* A buy just filled, so the sell leg owes (and will place) the companion sell this same
     tick. *)
  st.just_filled_buy <- true;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  let grid_interval = 0.5 in
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.001
    ; taker_fee = Some 0.002
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:100.40
       ~ask_price:100.40
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:0
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:(Some ("stale_sell", 101.00)));
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 10 in
  match pushed with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    (match o.price with
     | Some p ->
       let companion_floor = 100.50 -. (100.50 *. (2.0 *. 0.5 /. 100.0)) in
       check
         bool
         "fresh buy sits at/below the companion sell's 2x gi floor"
         true
         (p <= companion_floor +. 1e-6);
       check
         bool
         "companion sell (not the stale feed sell) is the binding clamp"
         true
         (p < 99.90 -. 1e-6)
     | None -> failwith "buy missing price")
  | _ -> failwith "expected exactly one buy order"
;;

let test_reclaim_step_cancels_when_not_issued () =
  (* Reclaim self-healing: the first cycle with a reclaim decision and an eligible resting
     buy issues the cancel (arm the latch). *)
  let step =
    Dio_strategies.Strategy_api.reclaim_step
      ~now:100.0
      ~retry_seconds:15.0
      ~issued:false
      ~issued_at:0.0
      ~eligible:1
      ~any_buy:true
  in
  check
    bool
    "first reclaim issues the cancel"
    true
    (step = Dio_strategies.Strategy_api.Reclaim_cancel 1)
;;

let test_reclaim_step_throttles_in_flight_cancel () =
  (* A cancel issued 5s ago is still in flight (retry window 15s): do not re-issue -
     avoids cancel spam against a cancel that is dispatching. *)
  let step =
    Dio_strategies.Strategy_api.reclaim_step
      ~now:105.0
      ~retry_seconds:15.0
      ~issued:true
      ~issued_at:100.0
      ~eligible:1
      ~any_buy:true
  in
  check
    bool
    "in-flight cancel deferred"
    true
    (step = Dio_strategies.Strategy_api.Reclaim_deferred)
;;

let test_reclaim_step_retries_failed_cancel () =
  (* STUCK-STATE REGRESSION: the reclaim cancel is a one-shot network op that can fail
     silently (dropped dispatch, exchange rejection, ring-buffer full). If the latch never
     re-arms the account is permanently stuck: the reclaimed asset stays paused (the
     oracle's plan clears only once the store's committed value reaches zero) and the
     priority asset never resumes on unreleased capital. Once the retry interval elapses
     with the eligible buy still in the store, the cancel must be re-issued. *)
  let step =
    Dio_strategies.Strategy_api.reclaim_step
      ~now:116.0
      ~retry_seconds:15.0
      ~issued:true
      ~issued_at:100.0
      ~eligible:1
      ~any_buy:true
  in
  check
    bool
    "stale failed cancel is retried"
    true
    (step = Dio_strategies.Strategy_api.Reclaim_cancel 1)
;;

let test_reclaim_step_rearms_when_store_clean () =
  (* The cancel landed (or never needed): the store no longer shows any buy. The latch
     re-arms so a later reclaim decision re-triggers cleanly - and the released capital is
     recognized by the next oracle pass (the committed value it reads is zero). *)
  let step =
    Dio_strategies.Strategy_api.reclaim_step
      ~now:100.0
      ~retry_seconds:15.0
      ~issued:true
      ~issued_at:99.0
      ~eligible:0
      ~any_buy:false
  in
  check
    bool
    "clean store re-arms the latch"
    true
    (step = Dio_strategies.Strategy_api.Reclaim_rearm)
;;

let test_reclaim_step_waits_for_mid_amend_buy () =
  (* The domain cancels only buys that are not mid-amendment (Hyperliquid rejects
     canceling an order being amended). An in-flight-amend buy is not cancellable: the
     step waits for the amend to resolve into a cancellable replacement rather than
     spamming the exchange or re-arming (the capital is still committed, so the reclaim
     decision stays correct). *)
  let step =
    Dio_strategies.Strategy_api.reclaim_step
      ~now:100.0
      ~retry_seconds:15.0
      ~issued:false
      ~issued_at:0.0
      ~eligible:0
      ~any_buy:true
  in
  check
    bool
    "mid-amend buy defers the cancel"
    true
    (step = Dio_strategies.Strategy_api.Reclaim_deferred)
;;

let test_buy_placement_balance_guard () =
  (* Buy placement against an under-funded quote balance.
     - Fresh balance snapshot (authoritative): order not sent (exchange would reject for
       insufficient funds); the buy pauses via capital_low.
     - Stale balance snapshot (may be wrong): order still attempted (the exchange's
       verdict is truth); the foreordained flag is set so the expected rejection does not
       re-latch capital_low. *)
  let symbol = "TESTBAL/USD" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "kraken";
  st.grid_qty <- 1.0;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.001
    ; taker_fee = Some 0.002
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders
    : (string -> float -> float -> string -> int option -> unit) -> unit
    =
    fun _ -> ()
  in
  let now = Unix.gettimeofday () in
  let drain () = ignore (Dio_strategies.Strategy_api.get_pending_orders 100) in
  let pending_count () =
    List.length (Dio_strategies.Strategy_api.get_pending_orders 10)
  in
  drain ();
  (* 1. Fresh balance, insufficient -> no order pushed, capital_low latched. *)
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:100.0
       ~ask_price:100.0
       ~quote_balance:10.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:0
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:None);
  check bool "fresh insufficient: capital_low latched" true st.capital_low;
  check int "fresh insufficient: no order pushed" 0 (pending_count ());
  check
    bool
    "fresh insufficient: foreordained flag not set"
    false
    st.last_buy_attempted_insufficient;
  drain ();
  (* 2. Stale balance, insufficient -> order attempted, foreordained flag. *)
  st.capital_low <- false;
  st.capital_low_logged <- false;
  st.capital_low_at_balance <- 0.0;
  Hashtbl.remove st.amend_cooldowns "place_Buy";
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now:(now +. 1.0)
       ~asset
       ~bid_price:100.0
       ~ask_price:100.0
       ~quote_balance:10.0
       ~quote_balance_stale:true
       ~cycle:2
       ~iter_open_orders
       ~open_buy_count_from_scan:0
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:None);
  check
    bool
    "stale insufficient: foreordained flag set"
    true
    st.last_buy_attempted_insufficient;
  check int "stale insufficient: order attempted" 1 (pending_count ());
  drain ();
  (* 3. Fresh balance, SUFFICIENT -> order placed normally, flag cleared. *)
  st.capital_low <- false;
  st.capital_low_logged <- false;
  st.capital_low_at_balance <- 0.0;
  st.last_buy_attempted_insufficient <- true;
  st.inflight_buy <- false;
  st.pending_orders <- [];
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       st.duplicate_key_buy);
  Hashtbl.remove st.amend_cooldowns "place_Buy";
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now:(now +. 2.0)
       ~asset
       ~bid_price:100.0
       ~ask_price:100.0
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:3
       ~iter_open_orders
       ~open_buy_count_from_scan:0
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:None);
  check
    bool
    "fresh sufficient: foreordained flag cleared"
    false
    st.last_buy_attempted_insufficient;
  check int "fresh sufficient: order placed" 1 (pending_count ());
  drain ()
;;

(* The latch derives from the live condition, not from whether a placement failed. *)
let test_capital_low_latches_from_live_condition () =
  let open Dio_strategies.Strategy_api in
  let symbol = "TESTCAPLOWLIVE/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "test_capital_low_live";
  state.grid_qty <- 1.0;
  state.capital_low <- false;
  state.exposure_high <- false;
  let asset =
    { exchange = state.exchange_id
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = None
    ; taker_fee = None
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  evaluate_capital_low_recovery
    ~state
    ~now:1.0
    ~asset
    ~quote_balance:10.0
    ~current_price:100.0
    ~lot_qty:1.0;
  check bool "insufficient quote latches without a placement" true state.capital_low;
  evaluate_capital_low_recovery
    ~state
    ~now:2.0
    ~asset
    ~quote_balance:150.0
    ~current_price:100.0
    ~lot_qty:1.0;
  check bool "covering quote clears it" false state.capital_low;
  evaluate_capital_low_recovery
    ~state
    ~now:3.0
    ~asset
    ~quote_balance:10.0
    ~current_price:nan
    ~lot_qty:1.0;
  check bool "unknown price does not latch" false state.capital_low;
  state.exposure_high <- true;
  evaluate_capital_low_recovery
    ~state
    ~now:4.0
    ~asset
    ~quote_balance:10.0
    ~current_price:100.0
    ~lot_qty:1.0;
  check bool "exposure pause keeps capital_low clear" false state.capital_low
;;

(* The placement gate reserves against the unified total: grids and overlays share one
   quote pool, and two grids cannot spend the same dollar. *)
let test_atomic_check_and_reserve_gates_the_unified_total () =
  let open Dio_strategies.Strategy_api in
  let ex = "test-reserve-atomic" in
  let mk sym =
    let st = get_strategy_state sym in
    st.exchange_id <- ex;
    st.reserved_quote <- 0.0;
    st
  in
  let a = mk "TESTRSV/A/USD" in
  let b = mk "TESTRSV/B/USD" in
  let c = mk "TESTRSV/C/USD" in
  let ok, _, _ =
    atomic_check_and_reserve a ~raw_quote:100.0 ~quote_needed:60.0 ~reserve_amount:60.0
  in
  Alcotest.(check bool) "first grid reserves" true ok;
  Alcotest.(check (float 1e-9)) "state tracks its reservation" 60.0 a.reserved_quote;
  let ok_same, _, _ =
    atomic_check_and_reserve a ~raw_quote:100.0 ~quote_needed:60.0 ~reserve_amount:60.0
  in
  Alcotest.(check bool) "a grid replaces, not stacks, its own claim" true ok_same;
  let ok_b, avail_b, _ =
    atomic_check_and_reserve b ~raw_quote:100.0 ~quote_needed:50.0 ~reserve_amount:50.0
  in
  Alcotest.(check bool) "second grid cannot double-spend" false ok_b;
  Alcotest.(check (float 1e-9)) "available excludes the first grid" 40.0 avail_b;
  Dio_exchange.Capital_reservation.set ~exchange:ex ~owner:"strategy:X" ~amount:30.0;
  let ok_c, _, _ =
    atomic_check_and_reserve c ~raw_quote:100.0 ~quote_needed:20.0 ~reserve_amount:20.0
  in
  Alcotest.(check bool) "overlay reservation counts" false ok_c;
  set_asset_reserved_quote a 0.0;
  let ok_c2, _, _ =
    atomic_check_and_reserve c ~raw_quote:100.0 ~quote_needed:10.0 ~reserve_amount:10.0
  in
  Alcotest.(check bool) "release frees the quote" true ok_c2;
  set_asset_reserved_quote b 0.0;
  set_asset_reserved_quote c 0.0;
  Dio_exchange.Capital_reservation.release ~exchange:ex ~owner:"strategy:X"
;;

let test_capital_low_recovery_requires_price_and_quote () =
  (* A missing price must not clear the latch: [need] would be 0 and release the buy
     cooldown without placing an order. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "TESTCAPLOW/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "test_capital_low_recovery";
  state.grid_qty <- 1.0;
  let asset =
    { exchange = state.exchange_id
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = None
    ; taker_fee = None
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let latch () =
    state.capital_low <- true;
    state.capital_low_at_balance <- -1.0;
    state.capital_low_last_log_at <- 0.0
  in
  latch ();
  evaluate_capital_low_recovery
    ~state
    ~now:0.0
    ~asset
    ~quote_balance:1000.0
    ~current_price:nan
    ~lot_qty:1.0;
  check bool "missing price keeps capital_low latched" true state.capital_low;
  evaluate_capital_low_recovery
    ~state
    ~now:1.0
    ~asset
    ~quote_balance:10.0
    ~current_price:100.0
    ~lot_qty:1.0;
  check bool "insufficient quote keeps capital_low latched" true state.capital_low;
  evaluate_capital_low_recovery
    ~state
    ~now:2.0
    ~asset
    ~quote_balance:150.0
    ~current_price:100.0
    ~lot_qty:1.0;
  check bool "covering quote clears capital_low" false state.capital_low
;;

let test_reconcile_cross_boundary_tolerance () =
  (* Persisted-sell reconcile buckets by an int price key (price*10000 rounded) with a
     neighbor-bucket probe. Matching semantics are unchanged for prices straddling a
     4-decimal bucket boundary: sync_open_orders matches the persisted level rather than
     adopting a duplicate. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "BOUNDARY_TEST/USD" in
  let state = get_strategy_state symbol in
  (* 100.00004 vs the open order's 100.00005: within the 1e-4 tolerance but straddles the
     4-decimal bucket boundary. *)
  state.persisted_sell_levels <- [ 100.00004, 1.0 ];
  let asset_alpaca =
    { exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = get_exchange_config "alpaca" in
  let iter_orders f = f "oid_b" 100.00005 1.0 "sell" (Some 1) in
  let _ =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset:asset_alpaca
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders
      ~get_open_orders_generation:(fun () -> -1)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  (* Persisted level should match (no second near-100.0 adoption), leaving one level
     around 100.0. *)
  let near_100 =
    List.filter (fun (p, _) -> abs_float (p -. 100.0) < 0.001) state.persisted_sell_levels
  in
  check
    bool
    "cross-boundary persisted level matched without duplicate adoption"
    true
    (List.length near_100 = 1)
;;

let test_sync_open_orders_price_keyed_index () =
  (* sync_open_orders indexes persisted sell levels by price key instead of rescanning per
     order (the O(n*m) hotpath). Observable behavior preserved: qty update on a matching
     open sell, adoption of a new sell, and 1-to-1 matching across duplicate prices. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "IDX_MATCH/USD" in
  let state = get_strategy_state symbol in
  state.persisted_sell_levels <- [ 100.00, 1.0; 98.00, 1.0 ];
  let asset_alpaca =
    { exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let ecfg = get_exchange_config "alpaca" in
  (* Two open sells: one matches existing persisted level with a qty difference (should
     update qty), one is a new price (should adopt). *)
  let iter_orders f =
    f "oid_1" 100.0 1.5 "sell" (Some 1);
    f "oid_2" 97.0 1.0 "sell" (Some 1)
  in
  let _ =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset:asset_alpaca
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders
      ~get_open_orders_generation:(fun () -> -1)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  check
    bool
    "matched persisted level qty updated"
    true
    (List.exists (fun (p, q) -> p = 100.0 && q = 1.5) state.persisted_sell_levels);
  check
    bool
    "new open sell adopted into persisted levels"
    true
    (List.exists (fun (p, q) -> p = 97.0 && q = 1.0) state.persisted_sell_levels);
  check bool "adopted level persisted flag" true state.persistence_dirty;
  (* Case 2: two live orders at ONE price collapse to a single persisted rung carrying the
     max live qty (one rung per grid price; this is the duplicate that used to flap the
     recorded qty every scan). A repeat sync must leave the ladder unchanged and not
     re-dirty it. *)
  let state2 = get_strategy_state "IDX_MATCH2/USD" in
  state2.persisted_sell_levels <- [ 105.00, 1.0 ];
  let iter_orders2 f =
    f "oid_a" 105.0 1.0 "sell" (Some 1);
    f "oid_b" 105.0 1.5 "sell" (Some 1)
  in
  let _ =
    sync_open_orders
      ~state:state2
      ~now:100.0
      ~asset:{ asset_alpaca with symbol = "IDX_MATCH2/USD" }
      ~bid_price:105.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders2
      ~get_open_orders_generation:(fun () -> -1)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  let matches = List.filter (fun (p, _) -> p = 105.0) state2.persisted_sell_levels in
  check bool "same-price live orders collapse to one rung" true (List.length matches = 1);
  check (float 1e-9) "collapsed rung carries the max live qty" 1.5 (snd (List.hd matches));
  state2.persistence_dirty <- false;
  let _ =
    sync_open_orders
      ~state:state2
      ~now:101.0
      ~asset:{ asset_alpaca with symbol = "IDX_MATCH2/USD" }
      ~bid_price:105.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders2
      ~get_open_orders_generation:(fun () -> -1)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  check
    bool
    "repeat sync with the same two orders leaves the ladder untouched"
    false
    state2.persistence_dirty
;;

let test_sync_open_orders_reconcile_agreement () =
  (* sync_open_orders computes the (open_levels, missing_levels) split during its scan
     (O(m), draining per-price-key match counts) and threads it into evaluate_sell_leg,
     replacing a second O(n+m) partition_persisted_sell_levels pass. The threaded split
     must agree exactly with the reference partition over the same persisted list and
     open-sell set, across duplicates, boundary floats, adoptions, and qty updates. *)
  let open Dio_strategies.Strategy_api in
  let ecfg = get_exchange_config "alpaca" in
  let mk_asset symbol =
    { exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.05
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let assert_split_matches name ~persisted ~sells =
    let symbol = "AGREE_TEST_" ^ name ^ "/USD" in
    let state = get_strategy_state symbol in
    state.persisted_sell_levels <- persisted;
    let iter_orders f = List.iter (fun (oid, p, q) -> f oid p q "sell" (Some 1)) sells in
    let ( _open_buy_count
        , _has_recent_amend_buy
        , _locked_in_buys
        , _locked_in_sells
        , _closest_sell
        , open_levels
        , missing_levels )
      =
      sync_open_orders
        ~state
        ~now:100.0
        ~asset:(mk_asset symbol)
        ~bid_price:100.0
        ~lot_qty:1.0
        ~iter_open_orders:iter_orders
        ~get_open_orders_generation:(fun () -> -1)
        ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
        ~ecfg
    in
    let ref_open, ref_missing = reconcile_persisted_sell_levels ~state in
    let canon = List.sort (fun (p1, _) (p2, _) -> Float.compare p1 p2) in
    check
      bool
      (name ^ ": threaded open_levels == reference partition")
      true
      (canon open_levels = canon ref_open);
    check
      bool
      (name ^ ": threaded missing_levels == reference partition")
      true
      (canon missing_levels = canon ref_missing)
  in
  (* Duplicates at the same price (SPCX-style) with matching sells. *)
  assert_split_matches
    "duplicates"
    ~persisted:[ 149.0, 0.25; 149.0, 0.25; 148.0, 0.25 ]
    ~sells:[ "s1", 149.0, 0.25; "s2", 149.0, 0.25; "s3", 148.0, 0.25 ];
  (* One duplicate unmatched: the second 149.0 level is missing. *)
  assert_split_matches
    "duplicate-missing"
    ~persisted:[ 149.0, 0.25; 149.0, 0.25 ]
    ~sells:[ "s1", 149.0, 0.25 ];
  (* 4-decimal boundary float: 100.00005 open vs 100.00004 persisted. *)
  assert_split_matches
    "boundary"
    ~persisted:[ 100.00004, 1.0 ]
    ~sells:[ "s1", 100.00005, 1.0 ];
  (* A genuinely missing level (nothing on the book at that price). *)
  assert_split_matches
    "missing"
    ~persisted:[ 105.0, 1.0; 100.0, 1.0 ]
    ~sells:[ "s1", 105.0, 1.0 ];
  (* Adoption: no persisted levels, sells get adopted (all open, none missing). *)
  assert_split_matches
    "adoption"
    ~persisted:[]
    ~sells:[ "s1", 105.0, 1.0; "s2", 97.0, 1.0 ];
  (* Qty update on a matched level. *)
  assert_split_matches "qty-update" ~persisted:[ 100.0, 1.0 ] ~sells:[ "s1", 100.0, 1.5 ]
;;

let test_sync_open_orders_generation_skip () =
  (* Unchanged open-orders generation: sync_open_orders skips the O(open-orders) scan and
     reuses cached derived state while still running the ledger reconcile (so a lost
     placement ages out). A generation bump forces a rescan. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "GEN_SKIP/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- get_exchange_config "kraken";
  Hashtbl.clear state.sell_commitments;
  Sell_orders.clear state.open_sell_orders;
  state.open_orders_scan_valid <- false;
  let asset =
    { exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = get_exchange_config "kraken" in
  let gen = ref 7 in
  let scan_calls = ref 0 in
  let iter_orders f =
    incr scan_calls;
    f "buy-1" 99.0 1.0 "buy" None;
    f "sell-1" 101.0 2.0 "sell" None
  in
  let sync () =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders
      ~get_open_orders_generation:(fun () -> !gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  let obc1, _hrab1, lib1, _lis1, _cs1, _op1, _mp1 = sync () in
  check int "first sync scans once" 1 !scan_calls;
  check int "open-buy count cached" 1 obc1;
  check (float 1e-9) "locked-in buys from scan" 99.0 lib1;
  check int "feed sells recorded" 1 (Sell_orders.length state.open_sell_orders);
  (* Same generation: the scan closure must not run. *)
  let iter_orders_boom _ = failwith "scan must be skipped" in
  let _obc2, _hrab2, lib2, _lis2, _cs2, _op2, _mp2 =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter_orders_boom
      ~get_open_orders_generation:(fun () -> !gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  check (float 1e-9) "locked-in buys reused on skip" 99.0 lib2;
  check int "sell list reused on skip" 1 (Sell_orders.length state.open_sell_orders);
  (* A lost placement (armed, never listed/acked) still ages out on a skipped cycle
     because the reconcile always runs. *)
  arm_sell_commitment ~state ~id:"pending_sell_lost" ~price:95.0 ~qty:3.0;
  (match Hashtbl.find_opt state.sell_commitments "pending_sell_lost" with
   | Some c ->
     Hashtbl.replace
       state.sell_commitments
       "pending_sell_lost"
       { c with sc_armed = -100.0 }
   | None -> ());
  ignore (sync ());
  check
    bool
    "lost placement aged out during a skipped cycle"
    false
    (Hashtbl.mem state.sell_commitments "pending_sell_lost");
  (* A generation bump forces a rescan. *)
  incr gen;
  ignore (sync ());
  check int "generation change rescans" 2 !scan_calls
;;

let test_sync_open_orders_skip_readopts_best_buy () =
  (* A generation skip must still republish the cached best buy. When tracking was cleared
     (excess-cancel / amend clearance) and the feed is otherwise unchanged, the adoption
     block has to re-track the resting buy from the cache; otherwise the buy leg sees a
     resting buy with no id and can neither amend nor replace it (the no-buy stall). *)
  let open Dio_strategies.Strategy_api in
  let symbol = "SKIP_BESTBUY/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- get_exchange_config "kraken";
  Hashtbl.clear state.sell_commitments;
  Hashtbl.reset state.amend_cooldowns;
  Sell_orders.clear state.open_sell_orders;
  state.open_orders_scan_valid <- false;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  state.last_buy_order_id <- None;
  state.last_buy_order_price <- None;
  let asset =
    { exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = get_exchange_config "kraken" in
  let gen = ref 11 in
  let iter_orders f = f "buy-1" 99.0 1.0 "buy" None in
  let sync iter =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter
      ~get_open_orders_generation:(fun () -> !gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  ignore (sync iter_orders);
  check string "best buy cached after the full scan" "buy-1" state.cached_best_buy_id;
  (* Tracking cleared while the feed stays unchanged: the skip cycle must re-adopt. *)
  state.last_buy_order_id <- None;
  state.last_buy_order_price <- None;
  let boom _ = failwith "scan must be skipped" in
  ignore (sync boom);
  check
    (option string)
    "resting buy re-adopted from the cache on a skip cycle"
    (Some "buy-1")
    state.last_buy_order_id
;;

let test_sync_open_orders_ignores_carry_orders () =
  (* Regression: carry recycle buys and perp take-profits share the pair book. Only
     grid-tagged orders may be counted, locked, or adopted as the resting buy/sell. *)
  let open Dio_strategies.Strategy_api in
  let module C = Dio_strategies.Strategy_common in
  let symbol = "CARRY_OWNERSHIP/USDC" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- get_exchange_config "hyperliquid";
  Hashtbl.clear state.sell_commitments;
  Hashtbl.reset state.amend_cooldowns;
  Hashtbl.reset state.feed_buy_index;
  Hashtbl.reset state.feed_sell_index;
  Sell_orders.clear state.open_sell_orders;
  Sell_orders.clear state.cached_feed_sell_orders;
  state.sell_commitments_clean <- true;
  state.feed_index_valid <- false;
  state.open_orders_scan_valid <- false;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  state.last_buy_order_id <- None;
  state.last_buy_order_price <- None;
  state.last_buy_ack_ts <- 0.0;
  let asset =
    { exchange = "hyperliquid"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = get_exchange_config "hyperliquid" in
  let feed = ref [] in
  let iter f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
  let sync () =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter
      ~get_open_orders_generation:(fun () -> -1)
      ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
      ~ecfg
  in
  feed
  := [ "carry-buy", 101.0, 2.0, "buy", Some C.strategy_userref_carry
     ; "carry-sell", 102.0, 3.0, "sell", Some C.strategy_userref_carry
     ];
  let open_buys, _, locked_in_buys, locked_in_sells, _, _, _ = sync () in
  check int "carry buy is not counted as a grid buy" 0 open_buys;
  check (float 1e-9) "carry buy does not lock quote" 0.0 locked_in_buys;
  check (float 1e-9) "carry sell does not lock base" 0.0 locked_in_sells;
  check (option string) "carry buy is not adopted" None state.last_buy_order_id;
  check
    (option (float 0.))
    "carry buy price is not adopted"
    None
    state.last_buy_order_price;
  check
    int
    "carry sell is not adopted"
    0
    (Dio_strategies.Strategy_sell_orders.length state.open_sell_orders);
  feed
  := [ ( "grid-buy"
       , 99.0
       , 1.0
       , "buy"
       , Some Dio_strategies.Strategy_common.strategy_userref_grid )
     ];
  let open_buys, _, locked_in_buys, _, _, _, _ = sync () in
  check int "grid buy still counts" 1 open_buys;
  check (float 1e-9) "grid buy still locks quote" 99.0 locked_in_buys;
  check (option string) "grid buy is adopted" (Some "grid-buy") state.last_buy_order_id;
  check
    (option (float 0.))
    "grid buy price is adopted"
    (Some 99.0)
    state.last_buy_order_price
;;

let test_terminal_buy_not_readopted_on_skip () =
  (* REGRESSION (BOTZ wedge): a buy the strategy already knows is terminal (filled) can
     still be listed by the venue's open-order feed - the REST snapshot and the trade
     stream are independent, so a snapshot taken before the fill propagated resurrects the
     id. The generation-skip path republishes the cached best buy without rescanning, so
     without a terminal purge the filled id is re-adopted as the resting buy and
     re-amended every cycle: a doomed venue-terminal amend whose failure re-evicts and
     clears tracking, forever, while the buy leg never places a replacement. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "TERM_SKIP/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  state.cached_ecfg <- get_exchange_config "alpaca";
  Hashtbl.clear state.sell_commitments;
  Hashtbl.reset state.amend_cooldowns;
  Sell_orders.clear state.open_sell_orders;
  state.open_orders_scan_valid <- false;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  state.last_buy_order_id <- None;
  state.last_buy_order_price <- None;
  let asset =
    { exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = get_exchange_config "alpaca" in
  let gen = ref 31 in
  let iter_orders f = f "ghost-buy" 99.0 1.0 "buy" None in
  let sync ?(changes = []) iter =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter
      ~get_open_orders_generation:(fun () -> !gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> changes, false)
      ~ecfg
  in
  let obc1, _h1, _lib1, _lis1, _cs1, _op1, _mp1 = sync iter_orders in
  check int "ghost buy counted by the full scan" 1 obc1;
  check string "ghost buy cached as best" "ghost-buy" state.cached_best_buy_id;
  (* The fill is applied (processed_fills) while the venue feed still lists the id. *)
  Hashtbl.replace state.processed_fills "ghost-buy" ();
  let obc2, _h2, _lib2, _lis2, _cs2, _op2, _mp2 = sync (fun _ -> failwith "must skip") in
  check int "terminal buy purged from the count on a skip cycle" 0 obc2;
  check int "cached open-buy count purged" 0 state.cached_open_buy_count;
  check string "cached best buy cleared" "" state.cached_best_buy_id;
  check
    bool
    "feed index no longer holds the terminal buy"
    false
    (Hashtbl.mem state.feed_buy_index "ghost-buy");
  check
    (option string)
    "terminal buy is not re-adopted as the resting buy"
    None
    state.last_buy_order_id;
  (* A later delta add for the same terminal id must not resurrect it either. *)
  incr gen;
  let obc3, _h3, _lib3, _lis3, _cs3, _op3, _mp3 =
    sync
      ~changes:[ "ghost-buy", Some (Some 99.0, 1.0, "buy", None) ]
      (fun _ -> failwith "delta path must not rescan")
  in
  check int "terminal buy not re-added by a delta" 0 obc3;
  check
    bool
    "terminal buy still absent from the feed index after a delta"
    false
    (Hashtbl.mem state.feed_buy_index "ghost-buy")
;;

let test_buy_fill_steps_next_rung_below_fill () =
  (* A fill at 99 while the book still says 100 (stale/wide IEX quote) must place the
     replacement at 99 - 1% = 98.01, not re-arm 100 - 1% = 99 and refill the same rung. *)
  let open Dio_strategies.Strategy_api in
  let asset =
    { exchange = "kraken"
    ; symbol = "RUNG_STEP/USD"
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let plan symbol owed =
    let state = get_strategy_state symbol in
    state.exchange_id <- "kraken";
    state.grid_qty <- 1.0;
    state.capital_low <- false;
    state.just_filled_buy <- false;
    state.buy_rung_owed <- owed;
    state.last_buy_fill_price <- Some 99.0;
    state.resuming_after_balance_flag <- false;
    state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
    Hashtbl.reset state.evicted_orders;
    Hashtbl.reset state.amend_cooldowns;
    Sell_orders.clear state.open_sell_orders;
    buy_place_plan
      ~state
      ~now:100.0
      ~asset:{ asset with symbol }
      ~bid_price:100.0
      ~ask_price:100.0
      ~quote_balance:1000.0
      ~oracle_halted:false
      ~cycle:1
      ~locked_in_buys:0.0
      ~closest_sell_order_initial:None
  in
  let stepped = plan "RUNG_OWED/USD" true in
  check
    (float 1e-6)
    "replacement rung is one grid interval below the fill"
    98.01
    stepped.bp_price;
  let book_only = plan "RUNG_FREE/USD" false in
  check (float 1e-6) "without an owed fill the book sets the rung" 99.0 book_only.bp_price
;;

let test_filled_buy_rung_not_amended_above_fill () =
  (* After a buy fill at 154.66, a stale book (155.31) must not trail the replacement buy
     (154.28) back to the sell clamp (154.92). The cap holds through the venue ack until
     a sell fills. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "FILLED_RUNG/USD" in
  let st = get_strategy_state symbol in
  st.exchange_id <- "kraken";
  st.grid_qty <- 1.0;
  st.last_buy_fill_price <- Some 154.66;
  st.last_buy_order_id <- Some "filled-rung-buy";
  st.last_buy_order_price <- Some 154.28;
  st.buy_rung_owed <- true;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  st.cached_price_increment <- 0.01;
  st.pending_orders <- [];
  st.inflight_buy <- false;
  st.inflight_amend_buy <- false;
  st.inflight_cancel_buy <- false;
  Hashtbl.reset st.amend_cooldowns;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 0.25
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let drain () = ignore (get_pending_orders 100) in
  let iter_open_orders _ = () in
  let run () =
    ignore
      (Dio_strategies.Strategy_decision.evaluate_buy_leg
         ~oracle_halted:false
         ~state:st
         ~now:(Unix.gettimeofday ())
         ~asset
         ~bid_price:155.31
         ~ask_price:155.31
         ~quote_balance:100000.0
         ~quote_balance_stale:false
         ~cycle:1
         ~iter_open_orders
         ~open_buy_count_from_scan:1
         ~has_recent_amend_buy:false
         ~locked_in_buys:0.0
         ~closest_sell_order_initial:(Some ("sell1", 155.70)));
    get_pending_orders 10
  in
  drain ();
  check int "owed rung is not trailed above the fill" 0 (List.length (run ()));
  Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
    ~now:(Unix.gettimeofday ())
    symbol
    "filled-rung-buy"
    Dio_strategies.Strategy_common.Buy
    154.28;
  check bool "buy ack keeps the rung cap armed" true st.buy_rung_owed;
  check int "still not trailed after the buy ack" 0 (List.length (run ()));
  (* Once a sell fills, the ladder may re-enter above the last buy fill. *)
  st.buy_rung_owed <- false;
  (match run () with
   | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
     check
       bool
       "sell fill releases the buy to trail up"
       true
       (o.operation = Dio_strategies.Strategy_common.Amend
        && o.side = Dio_strategies.Strategy_common.Buy);
     check (option (float 1e-6)) "trails to the sell clamp" (Some 154.92) o.price
   | _ -> Alcotest.fail "expected one buy amend after the sell fill");
  drain ()
;;

let test_evicted_buy_does_not_block_fresh_buy () =
  (* A venue-confirmed terminal BUY eviction must not latch the wash-trade buy block: only
     an evicted sell is a crossing hazard. Before this, any eviction deferred the fresh
     buy for the full 900s eviction TTL, so a filled/canceled buy ghost left the symbol
     buyless even after the feed cleared it. *)
  let open Dio_strategies.Strategy_api in
  let asset symbol =
    { exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 0.5
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let plan symbol evicted_side =
    let state = get_strategy_state symbol in
    state.exchange_id <- "kraken";
    state.grid_qty <- 1.0;
    state.capital_low <- false;
    state.just_filled_buy <- false;
    state.resuming_after_balance_flag <- false;
    Hashtbl.reset state.evicted_orders;
    Hashtbl.reset state.amend_cooldowns;
    Sell_orders.clear state.open_sell_orders;
    (match evicted_side with
     | Some side -> Hashtbl.replace state.evicted_orders "evicted-1" (200.0, side)
     | None -> ());
    buy_place_plan
      ~state
      ~now:100.0
      ~asset:(asset symbol)
      ~bid_price:100.0
      ~ask_price:100.0
      ~quote_balance:1000.0
      ~oracle_halted:false
      ~cycle:1
      ~locked_in_buys:0.0
      ~closest_sell_order_initial:None
  in
  check
    bool
    "evicted BUY does not set the crossing (wash-trade) flag"
    false
    (plan "EVB/USD" (Some Dio_strategies.Strategy_common.Buy)).bp_crossing;
  check
    bool
    "evicted SELL still sets the crossing (wash-trade) flag"
    true
    (plan "EVS/USD" (Some Dio_strategies.Strategy_common.Sell)).bp_crossing;
  check
    bool
    "no eviction leaves the crossing flag clear"
    false
    (plan "EVN/USD" None).bp_crossing
;;

let test_terminal_amend_eviction_records_side () =
  (* The eviction entry carries the side so the fresh-buy crossing guard can distinguish a
     terminal buy (ignore) from a terminal sell (wash-trade hazard). *)
  let open Dio_strategies.Strategy_api in
  let symbol = "EVSIDE/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "alpaca";
  Hashtbl.reset state.evicted_orders;
  let buffer = get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "evside-1"
    Dio_strategies.Strategy_common.Sell
    {|Fallback cancel_order failed: HTTP 422 cancelling evside-1: {"code":42210000,"message":"order is already in \"canceled\" state"}|};
  (match Hashtbl.find_opt state.evicted_orders "evside-1" with
   | Some (_expiry, side) ->
     check
       bool
       "terminal amend eviction records the sell side"
       true
       (side = Dio_strategies.Strategy_common.Sell)
   | None -> failwith "expected an eviction entry");
  drain ()
;;

let test_buy_cancel_excess_spares_amend_replacement () =
  (* Regression: a Hyperliquid/Alpaca cancel+replace transiently lists the old id and the
     replacement. The excess-buy cancel must not cancel either: the old id is covered by
     the amend lifecycle, and the replacement id only by [is_replacement_target]. Before
     this guard the strategy cancelled its own replacement, the amend then failed "order
     not found", and buy tracking was pointed at a dead order - the no-buy stall. *)
  let open Dio_strategies.Strategy_api in
  let module IA = Dio_strategies.Strategy_common.InFlightAmendments in
  let symbol = "EXCESS_AMEND/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.pending_orders <- [];
  state.last_buy_order_id <- Some "buy-new";
  state.last_buy_order_price <- Some 99.0;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  let asset =
    { exchange = "hyperliquid"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let buffer = get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  ignore (IA.remove_in_flight_amendment "buy-old");
  ignore (IA.remove_in_flight_amendment "buy-new");
  ignore (IA.add_in_flight_amendment "buy-old");
  IA.note_amendment_succeeded ~old_id:"buy-old" ~new_id:"buy-new";
  let feed = [ "buy-old", 99.0, 1.0, "buy", None; "buy-new", 99.0, 1.0, "buy", None ] in
  let iter f = List.iter (fun (o, p, q, s, u) -> f o p q s u) feed in
  drain ();
  Dio_strategies.Strategy_decision.buy_cancel_excess
    ~state
    ~now:100.0
    ~asset
    ~iter_open_orders:iter
    ~cycle:1
    ~effective_buy_count:2;
  check
    bool
    "no cancel is issued for the amend's old id or its replacement"
    true
    (get_pending_orders 100 = []);
  check
    (option string)
    "buy tracking is preserved (replacement still resting)"
    (Some "buy-new")
    state.last_buy_order_id;
  check
    bool
    "replacement id is recognized as an amend target"
    true
    (IA.is_replacement_target "buy-new");
  (* Control: with no live amend, a genuine duplicate is cancelled and tracking cleared. *)
  ignore (IA.remove_in_flight_amendment "buy-old");
  ignore (IA.remove_in_flight_amendment "buy-new");
  drain ();
  Dio_strategies.Strategy_decision.buy_cancel_excess
    ~state
    ~now:100.0
    ~asset
    ~iter_open_orders:iter
    ~cycle:2
    ~effective_buy_count:2;
  check int "both duplicate buys are cancelled" 2 (List.length (get_pending_orders 100));
  check
    (option string)
    "buy tracking cleared after the cancels"
    None
    state.last_buy_order_id
;;

let test_buy_cancel_excess_respects_tracked_amend_lifecycle () =
  (* Regression for the Hyperliquid modify-ack race: the tracked (old) id can still be in
     the event-driven amend lifecycle while the feed already lists the replacement. The
     registry/placement guards can be momentarily empty; a tracked buy in the amend
     lifecycle must still suppress the excess sweep. *)
  let open Dio_strategies.Strategy_api in
  let module C = Dio_strategies.Strategy_common in
  let symbol = "EXCESS_COOLDOWN/USDC" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.pending_orders <- [];
  state.last_buy_order_id <- Some "buy-old";
  state.last_buy_order_price <- Some 99.0;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  Hashtbl.reset state.amend_cooldowns;
  ignore (C.InFlightAmendments.remove_in_flight_amendment "buy-old");
  C.InFlightAmendments.note_amendment_unresolved ~old_id:"buy-old";
  let asset =
    { exchange = "hyperliquid"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let buffer = get_order_buffer () in
  let rec drain () =
    match C.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let feed = [ "buy-old", 99.0, 1.0, "buy", None; "buy-new", 99.0, 1.0, "buy", None ] in
  let iter f = List.iter (fun (o, p, q, s, u) -> f o p q s u) feed in
  drain ();
  Dio_strategies.Strategy_decision.buy_cancel_excess
    ~state
    ~now:100.0
    ~asset
    ~iter_open_orders:iter
    ~cycle:1
    ~effective_buy_count:2;
  check
    int
    "no cancels while the tracked buy is inside the amend lifecycle"
    0
    (List.length (get_pending_orders 100));
  (* Control: once the amend lifecycle resolves, a genuine duplicate pair is cancelled. *)
  ignore (C.InFlightAmendments.remove_in_flight_amendment "buy-old");
  drain ();
  Dio_strategies.Strategy_decision.buy_cancel_excess
    ~state
    ~now:100.0
    ~asset
    ~iter_open_orders:iter
    ~cycle:2
    ~effective_buy_count:2;
  check
    int
    "duplicates cancelled after the amend lifecycle resolves"
    2
    (List.length (get_pending_orders 100))
;;

let test_amend_failure_adopts_live_replacement () =
  (* If the amend ack lost the replacement id and the next amend targets the dead old id,
     adopt the live grid buy already visible in the feed instead of clearing tracking and
     placing a duplicate. *)
  let open Dio_strategies.Strategy_api in
  let module C = Dio_strategies.Strategy_common in
  let symbol = "AMEND_ADOPT/USDC" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.pending_orders <- [];
  state.last_buy_order_id <- Some "gone";
  state.last_buy_order_price <- Some 99.0;
  state.cached_best_buy_id <- "replacement";
  state.cached_best_buy_price <- 98.5;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  Hashtbl.reset state.evicted_orders;
  Hashtbl.remove state.processed_fills "replacement";
  let buffer = get_order_buffer () in
  let rec drain () =
    match C.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  Dio_strategies.Strategy_api.Strategy.handle_order_amendment_failed
    ~now:100.0
    symbol
    "gone"
    C.Buy
    "Order not found for amendment: gone";
  check
    (option string)
    "live replacement adopted"
    (Some "replacement")
    state.last_buy_order_id;
  check
    (option (float 0.000001))
    "replacement price adopted"
    (Some 98.5)
    state.last_buy_order_price;
  check bool "dead id evicted" true (Hashtbl.mem state.evicted_orders "gone");
  drain ()
;;

let test_buy_cancel_excess_ignores_carry () =
  (* Regression: the single-buy policy only counts and cancels grid orders. A carry buy on
     the same pair is not an "excess" ladder buy. *)
  let open Dio_strategies.Strategy_api in
  let module C = Dio_strategies.Strategy_common in
  let symbol = "EXCESS_CARRY/USDC" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.pending_orders <- [];
  state.last_buy_order_id <- Some "grid-buy";
  state.last_buy_order_price <- Some 98.0;
  state.inflight_buy <- false;
  state.inflight_amend_buy <- false;
  state.inflight_cancel_buy <- false;
  let asset =
    { exchange = "hyperliquid"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let buffer = get_order_buffer () in
  let rec drain () =
    match C.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  let feed =
    [ "grid-buy", 98.0, 1.0, "buy", Some C.strategy_userref_grid
    ; "carry-buy", 99.0, 1.0, "buy", Some C.strategy_userref_carry
    ]
  in
  let iter f = List.iter (fun (o, p, q, s, u) -> f o p q s u) feed in
  drain ();
  Dio_strategies.Strategy_decision.buy_cancel_excess
    ~state
    ~now:100.0
    ~asset
    ~iter_open_orders:iter
    ~cycle:1
    ~effective_buy_count:2;
  let pushed = get_pending_orders 100 in
  check int "only the grid buy is cancelled" 1 (List.length pushed);
  (match pushed with
   | [ (o : C.strategy_order) ] ->
     check
       (option string)
       "the cancelled order is the grid buy"
       (Some "grid-buy")
       o.order_id
   | _ -> Alcotest.fail "expected exactly one cancel");
  check (option string) "grid buy tracking cleared" None state.last_buy_order_id
;;

let test_tracked_buy_fill_clears_pending_place_token () =
  (* If the placement Ack is lost or arrives after a fast fill, the [pending_buy_] token
     would make [buy_leg_facts] report an in-flight buy forever and stop the buy leg. A
     fill for our tracked buy is terminal for the placement, so it must drop the token. *)
  let open Dio_strategies.Strategy_api in
  let module S = Dio_strategies.Strategy_common in
  let pending_buy_token (state : Dio_strategies.Strategy_state.strategy_state) =
    List.exists
      (fun (id, _, _, _) -> String.starts_with ~prefix:"pending_buy_" id)
      state.pending_orders
  in
  let setup symbol =
    Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
    let state = get_strategy_state symbol in
    state.exchange_id <- "hyperliquid";
    state.grid_qty <- 0.5;
    state.maker_fee <- 0.0004;
    state.cached_sell_mult <- 0.999;
    state.reserved_base <- 0.0;
    state.position_base <- 0.0;
    state.buy_credits_since_balance <- [];
    Strategy.set_startup_replay_done symbol;
    state
  in
  let tracked = setup "FILL_TOKEN/BTC/USDC" in
  tracked.last_buy_order_id <- Some "fill-buy-1";
  tracked.pending_orders <- [ "pending_buy_62000.00", S.Buy, 62000.0, 0.0 ];
  Strategy.handle_order_filled
    ~now:0.0
    "FILL_TOKEN/BTC/USDC"
    "fill-buy-1"
    S.Buy
    ~fill_price:62000.0
    ~fill_qty:0.5
    None;
  check
    bool
    "tracked buy fill clears the pending placement token"
    false
    (pending_buy_token tracked);
  (* Control: a fill for an order we do not track must not clear a concurrent placement. *)
  let other = setup "FILL_TOKEN2/BTC/USDC" in
  other.last_buy_order_id <- None;
  other.pending_orders <- [ "pending_buy_99000.00", S.Buy, 99000.0, 0.0 ];
  Strategy.handle_order_filled
    ~now:0.0
    "FILL_TOKEN2/BTC/USDC"
    "external-buy"
    S.Buy
    ~fill_price:99000.0
    ~fill_qty:0.5
    None;
  check
    bool
    "untracked fill leaves a pending placement token"
    true
    (pending_buy_token other)
;;

let test_sync_open_orders_delta_equivalence () =
  (* A drained per-order delta must produce exactly the same derived state as a fresh full
     scan of the final feed. Exercises add / amend / remove on the buy and sell sides, the
     closest-sell and best-buy recompute, the sell list and total, and the commitment
     ledger (a removed feed sell stays reserved on a venue that nets holds from the feed). *)
  let open Dio_strategies.Strategy_api in
  let mk_state symbol =
    let state = get_strategy_state symbol in
    state.exchange_id <- "kraken";
    state.cached_ecfg <- get_exchange_config "kraken";
    Hashtbl.clear state.sell_commitments;
    Sell_orders.clear state.open_sell_orders;
    Sell_orders.clear state.cached_feed_sell_orders;
    Hashtbl.reset state.feed_sell_index;
    Hashtbl.reset state.feed_buy_index;
    state.feed_index_valid <- false;
    state.open_orders_scan_valid <- false;
    state.sell_commitments_clean <- false;
    state
  in
  let asset_of symbol =
    { exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = get_exchange_config "kraken" in
  let delta_state = mk_state "DELTA_EQ/USD" in
  let ref_state = mk_state "REF_EQ/USD" in
  let delta_asset = asset_of "DELTA_EQ/USD" in
  let ref_asset = asset_of "REF_EQ/USD" in
  let feed =
    ref
      [ "buy-1", 99.0, 1.0, "buy", None
      ; "sell-1", 101.0, 2.0, "sell", None
      ; "sell-2", 103.0, 4.0, "sell", None
      ]
  in
  let iter_of the_feed f = List.iter (fun (oid, p, q, s, u) -> f oid p q s u) !the_feed in
  let pending_changes = ref [] in
  let pending_overflow = ref false in
  let drain () =
    let c = !pending_changes in
    pending_changes := [];
    c, !pending_overflow
  in
  let sync_state state asset iter gen =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter
      ~get_open_orders_generation:(fun () -> gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> drain ())
      ~ecfg
  in
  (* Prime both with a full scan of the initial feed. *)
  ignore (sync_state delta_state delta_asset (iter_of feed) 1);
  ignore (sync_state ref_state ref_asset (iter_of feed) 1);
  check bool "delta indexes primed" true delta_state.feed_index_valid;
  (* Mutate: drop sell-2, add sell-3 @102, amend buy-1 down to 98.5. *)
  feed
  := [ "buy-1", 98.5, 1.0, "buy", None
     ; "sell-1", 101.0, 2.0, "sell", None
     ; "sell-3", 102.0, 3.0, "sell", None
     ];
  pending_changes
  := [ "sell-2", None
     ; "sell-3", Some (Some 102.0, 3.0, "sell", None)
     ; "buy-1", Some (Some 98.5, 1.0, "buy", None)
     ];
  let changes = !pending_changes in
  (* Reference: full rescan of the final feed (overflow forces the scan path). *)
  pending_changes := [];
  pending_overflow := true;
  let robc, _rh, rlib, _rlis, rcs, _rop, _rmp =
    sync_state ref_state ref_asset (iter_of feed) 2
  in
  pending_overflow := false;
  pending_changes := changes;
  (* Delta: the scan closure must NOT run. *)
  let boom _ = failwith "delta path must not rescan" in
  let dobc, _dh, dlib, _dlis, dcs, _dop, _dmp =
    sync_state delta_state delta_asset boom 2
  in
  check int "delta matches ref open-buy count" robc dobc;
  check (float 1e-9) "delta matches ref locked-in buys" rlib dlib;
  check (float 1e-9) "delta best-buy recomputed" 98.5 dlib;
  check (option (pair string (float 1e-9))) "delta matches ref closest sell" rcs dcs;
  let fmt_sells (state : Dio_strategies.Strategy_state.strategy_state) =
    Sell_orders.to_list state.open_sell_orders
    |> List.sort compare
    |> List.map (fun (id, p, q) -> Printf.sprintf "%s@%.4f/%g" id p q)
    |> String.concat ";"
  in
  let fmt_commits (state : Dio_strategies.Strategy_state.strategy_state) =
    let acc = ref [] in
    Hashtbl.iter
      (fun id c ->
        acc
        := Printf.sprintf
             "%s@%.4f/%g l=%b s=%b a=%b"
             id
             c.sc_price
             c.sc_qty
             c.sc_listed
             c.sc_seen
             c.sc_acked
           :: !acc)
      state.sell_commitments;
    String.concat ";" (List.sort compare !acc)
  in
  check string "delta matches ref sell list" (fmt_sells ref_state) (fmt_sells delta_state);
  check
    string
    "delta matches ref commitment ledger"
    (fmt_commits ref_state)
    (fmt_commits delta_state)
;;

let test_sync_open_orders_delta_new_lower_sell_binds_buy_clamp () =
  (* REGRESSION (grouped sells / over-accumulation): the incremental delta path only
     invalidated [cached_closest_sell_order] when the cached order LEFT or changed price.
     A newly-added sell BELOW the cached closest - the normal case as price falls - was
     never promoted, so the buy leg kept clamping against the stale higher sell and
     trailed into the true closest sell's 2*gi zone. On the next fill the companion sell
     landed within one rung of the existing sell, grouping sells and over-committing
     capital. *)
  let open Dio_strategies.Strategy_api in
  let symbol = "DELTA_LOWER/USD" in
  let state = get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- get_exchange_config "kraken";
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  Hashtbl.clear state.sell_commitments;
  Sell_orders.clear state.open_sell_orders;
  Sell_orders.clear state.cached_feed_sell_orders;
  Hashtbl.reset state.feed_sell_index;
  Hashtbl.reset state.feed_buy_index;
  state.feed_index_valid <- false;
  state.open_orders_scan_valid <- false;
  state.sell_commitments_clean <- false;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = Some 0.0
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = get_exchange_config "kraken" in
  let feed =
    ref [ "buy-1", 99.0, 1.0, "buy", None; "sell-1", 101.0, 2.0, "sell", None ]
  in
  let iter_of the_feed f = List.iter (fun (oid, p, q, s, u) -> f oid p q s u) !the_feed in
  let pending_changes = ref [] in
  let drain () =
    let c = !pending_changes in
    pending_changes := [];
    c, false
  in
  let sync iter gen =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter
      ~get_open_orders_generation:(fun () -> gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> drain ())
      ~ecfg
  in
  (* Prime the persistent indexes with a full scan: closest sell is sell-1 @ 101. *)
  let _obc, _h, _lib, _lis, cs0, _op, _mp = sync (iter_of feed) 1 in
  check
    (option (pair string (float 1e-9)))
    "initial closest sell"
    (Some ("sell-1", 101.0))
    cs0;
  (* Add a LOWER sell while sell-1 stays listed: only the delta path runs. A full scan
     would find sell-2; the delta path must too. *)
  feed
  := [ "buy-1", 99.0, 1.0, "buy", None
     ; "sell-1", 101.0, 2.0, "sell", None
     ; "sell-2", 99.5, 1.0, "sell", None
     ];
  pending_changes := [ "sell-2", Some (Some 99.5, 1.0, "sell", None) ];
  let boom _ = failwith "delta path must not rescan" in
  let _obc, _h, _lib, _lis, cs1, _op, _mp = sync boom 2 in
  check
    (option (pair string (float 1e-9)))
    "new lower sell becomes the reported closest"
    (Some ("sell-2", 99.5))
    cs1;
  check
    (option (pair string (float 1e-9)))
    "new lower sell promoted in the cached closest"
    (Some ("sell-2", 99.5))
    state.cached_closest_sell_order;
  (* End-to-end: the buy amend must clamp against sell-2 (99.5 - 2*gi = 97.51), not the
     stale sell-1 (101 - 2*gi = 98.98). *)
  ignore (get_pending_orders 100);
  state.last_buy_order_id <- Some "buy-1";
  state.last_buy_order_price <- Some 96.0;
  state.inflight_amend_buy <- false;
  state.pending_orders <- [];
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state
       ~now:100.0
       ~asset
       ~bid_price:100.5
       ~ask_price:101.0
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:3
       ~iter_open_orders:(fun _ -> ())
       ~open_buy_count_from_scan:1
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:cs1);
  match get_pending_orders 10 with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      (option (float 0.))
      "buy amended to the true closest sell's 2*gi floor"
      (Some 97.51)
      o.price
  | _ -> failwith "expected exactly one buy amend"
;;

let test_sync_open_orders_delta_persisted () =
  (* On a [remaintain_expired_sells] venue (Alpaca) the persisted sell ladder must be
     rebuilt on the incremental path too, so the ladder still tracks live feed prices
     between full snapshots. A delta cycle must leave the ladder identical to a fresh full
     scan of the same feed. *)
  let open Dio_strategies.Strategy_api in
  let mk_state symbol =
    let state = get_strategy_state symbol in
    state.exchange_id <- "alpaca";
    state.cached_ecfg <- get_exchange_config "alpaca";
    Hashtbl.clear state.sell_commitments;
    Sell_orders.clear state.open_sell_orders;
    Sell_orders.clear state.cached_feed_sell_orders;
    Hashtbl.reset state.feed_sell_index;
    Hashtbl.reset state.feed_buy_index;
    state.feed_index_valid <- false;
    state.open_orders_scan_valid <- false;
    state.sell_commitments_clean <- false;
    (* Seed a stale ladder so the rebuild has something to reconcile. *)
    state.persisted_sell_levels <- [ 99.5, 1.0; 105.5, 9.0 ];
    state
  in
  let asset_of symbol =
    { exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = true
    }
  in
  let ecfg = get_exchange_config "alpaca" in
  let delta_state = mk_state "DELTA_PST/USD" in
  let ref_state = mk_state "REF_PST/USD" in
  let delta_asset = asset_of "DELTA_PST/USD" in
  let ref_asset = asset_of "REF_PST/USD" in
  let feed =
    ref [ "sell-1", 101.0, 2.0, "sell", None; "sell-2", 103.0, 4.0, "sell", None ]
  in
  let iter_of the_feed f = List.iter (fun (oid, p, q, s, u) -> f oid p q s u) !the_feed in
  let pending_changes = ref [] in
  let pending_overflow = ref false in
  let drain () =
    let c = !pending_changes in
    pending_changes := [];
    c, !pending_overflow
  in
  let sync_state state asset iter gen =
    sync_open_orders
      ~state
      ~now:100.0
      ~asset
      ~bid_price:100.0
      ~lot_qty:1.0
      ~iter_open_orders:iter
      ~get_open_orders_generation:(fun () -> gen)
      ~drain_open_order_changes:(fun ~symbol:_ -> drain ())
      ~ecfg
  in
  let fmt_ladder (state : Dio_strategies.Strategy_state.strategy_state) =
    state.persisted_sell_levels
    |> List.map (fun (p, q) -> Printf.sprintf "%.4f/%g" p q)
    |> String.concat ";"
  in
  ignore (sync_state delta_state delta_asset (iter_of feed) 1);
  ignore (sync_state ref_state ref_asset (iter_of feed) 1);
  check bool "persisted delta indexes primed" true delta_state.feed_index_valid;
  (* Amend sell-1's price and add sell-3. *)
  feed := [ "sell-1", 101.5, 2.0, "sell", None; "sell-3", 104.0, 3.0, "sell", None ];
  let changes =
    [ "sell-2", None
    ; "sell-3", Some (Some 104.0, 3.0, "sell", None)
    ; "sell-1", Some (Some 101.5, 2.0, "sell", None)
    ]
  in
  pending_changes := [];
  pending_overflow := true;
  ignore (sync_state ref_state ref_asset (iter_of feed) 2);
  pending_overflow := false;
  pending_changes := changes;
  let boom _ = failwith "persisted delta path must not rescan" in
  ignore (sync_state delta_state delta_asset boom 2);
  check
    string
    "delta matches ref persisted ladder"
    (fmt_ladder ref_state)
    (fmt_ladder delta_state);
  check
    bool
    "persisted ladder rebuilt"
    true
    (delta_state.persisted_sell_levels <> [ 99.5, 1.0; 105.5, 9.0 ])
;;

(* ---- Buy-trailing: qty-only oracle re-sizes must honor the trailing rules - *)

let eval_buy_trail ~symbol ~grid_qty ~bid ~ask ~resting_price ~resting_qty:_ ~sell_opt =
  let buy_id = symbol ^ "_buy" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "alpaca";
  st.grid_qty <- grid_qty;
  st.last_buy_order_id <- Some buy_id;
  st.last_buy_order_price <- Some resting_price;
  st.pending_orders <- [];
  st.inflight_amend_buy <- false;
  (* The in-flight amendment registry and cooldowns are global, keyed by order id: clear
     any leftovers so each test starts clean. *)
  ignore
    (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment buy_id);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = Printf.sprintf "%.8g" grid_qty
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = Some 0.0
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:bid
       ~ask_price:ask
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:1
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:sell_opt);
  Dio_strategies.Strategy_api.get_pending_orders 10
;;

let test_pure_trailing_no_amend_when_target_below () =
  (* No qty mismatch, market flat relative to the resting buy: the trailing rules say the
     buy sits - no amend may be emitted. *)
  let pushed =
    eval_buy_trail
      ~symbol:"QTY_NONE/USD"
      ~grid_qty:2.0
      ~bid:100.0
      ~ask:100.5
      ~resting_price:100.0
      ~resting_qty:2.0
      ~sell_opt:(Some ("sell1", 105.0))
  in
  check int "flat/falling market emits no amend" 0 (List.length pushed)
;;

let test_buy_trail_fires_on_single_tick_move () =
  (* The amend deadband is the exchange minimum price move (one tick,
     cached_price_increment = 0.01): a small trail-up fires immediately. A 5-cent move
     (bid 97.02 -> grid buy 96.05 vs resting 96.00) exceeds the 1-tick threshold, so the
     amend fires; the old 10-tick/5%-of-grid buffer would have swallowed it and made
     trailing jumpy. *)
  let symbol = "TRAIL_TICK/USD" in
  let buy_id = symbol ^ "_buy" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "alpaca";
  st.grid_qty <- 1.0;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  st.last_buy_order_id <- Some buy_id;
  st.last_buy_order_price <- Some 96.0;
  st.pending_orders <- [];
  st.inflight_amend_buy <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment buy_id);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = Some 0.0
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:97.02
       ~ask_price:97.52
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:1
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:(Some ("sell1", 105.0)));
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 10 in
  match pushed with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      (option (float 0.))
      "buy trails up on a 5-cent move (above the 1-tick deadband)"
      (Some 96.05)
      o.price
  | _ -> failwith "expected exactly one buy amend"
;;

let test_buy_trail_2xgi_anchored_on_sell () =
  (* The trailing clamp's 2*gi separation anchors on the sell price when the sell is
     strictly above the top of book. Sell 103.50, bid 103.00, gi 1.0%: the buy stops at
     101.43 (= 103.50 - 2*gi), not 101.97 (bid - gi) and not 101.44 (103.50 - 2*gi of the
     bid). *)
  let symbol = "TRAIL_SELL_ANCHOR/USD" in
  let buy_id = symbol ^ "_buy" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "alpaca";
  st.grid_qty <- 1.0;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  st.last_buy_order_id <- Some buy_id;
  st.last_buy_order_price <- Some 96.0;
  st.pending_orders <- [];
  st.inflight_amend_buy <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment buy_id);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = Some 0.0
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:103.0
       ~ask_price:103.5
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:1
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:(Some ("sell1", 103.50)));
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 10 in
  match pushed with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      (option (float 0.))
      "buy anchored exactly 2*gi below the sell above the book"
      (Some 101.43)
      o.price
  | _ -> failwith "expected exactly one buy amend"
;;

let test_buy_trail_respects_sell_zone_while_tracked () =
  (* The 2*gi-from-closest-sell clamp is price-independent while the sell is tracked. A
     sell at the book (100.00 = bid) holds the buy at sell - 2*gi = 98.00, not bid - gi =
     99.00 (inside the sell's zone). A sell below the book (99.00 < bid 100.00) holds the
     buy at sell - 2*gi = 97.02. The buy trails at bid - gi = 99.00 only when no sell is
     tracked. *)
  let run_case ~symbol ~sell_opt =
    let buy_id = symbol ^ "_buy" in
    let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
    st.exchange_id <- "alpaca";
    st.grid_qty <- 1.0;
    st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
    st.last_buy_order_id <- Some buy_id;
    st.last_buy_order_price <- Some 96.0;
    st.pending_orders <- [];
    st.inflight_amend_buy <- false;
    ignore
      (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment
         buy_id);
    let asset =
      { Dio_strategies.Strategy_api.exchange = "alpaca"
      ; symbol
      ; qty = "1.0"
      ; grid_interval = 1.0
      ; sell_mult = "1.0"
      ; strategy = "jacobs_ladder"
      ; maker_fee = Some 0.0
      ; taker_fee = Some 0.0
      ; accumulation_buffer = 0.01
      ; base_accumulation = true
      ; sell_levels_persistence = true
      }
    in
    let iter_open_orders _ = () in
    let now = Unix.gettimeofday () in
    ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
    ignore
      (Dio_strategies.Strategy_decision.evaluate_buy_leg
         ~oracle_halted:false
         ~state:st
         ~now
         ~asset
         ~bid_price:100.0
         ~ask_price:100.5
         ~quote_balance:1000.0
         ~quote_balance_stale:false
         ~cycle:1
         ~iter_open_orders
         ~open_buy_count_from_scan:1
         ~has_recent_amend_buy:false
         ~locked_in_buys:0.0
         ~closest_sell_order_initial:sell_opt);
    let pushed = Dio_strategies.Strategy_api.get_pending_orders 10 in
    match pushed with
    | [ (o : Dio_strategies.Strategy_common.strategy_order) ] -> o.price
    | _ -> failwith "expected exactly one buy amend"
  in
  check
    (option (float 0.))
    "sell at the book: buy stays 2*gi below the tracked sell"
    (Some 98.0)
    (run_case ~symbol:"TRAIL_ZONE_AT/USD" ~sell_opt:(Some ("sell1", 100.0)));
  check
    (option (float 0.))
    "sell below the book: buy stays 2*gi below the tracked sell"
    (Some 97.02)
    (run_case ~symbol:"TRAIL_ZONE_BELOW/USD" ~sell_opt:(Some ("sell1", 99.0)));
  check
    (option (float 0.))
    "no sell tracked: buy trails at bid - gi"
    (Some 99.0)
    (run_case ~symbol:"TRAIL_ZONE_NONE/USD" ~sell_opt:None)
;;

let test_buy_amend_clamps_from_sell_commitments () =
  (* Alpaca's feed can miss a resting sell for a cycle. The commitment ledger still holds
     it, so the 2*gi clamp must apply with no feed closest; otherwise the buy trails into
     the sell zone and the next cycle amends it back down. *)
  let symbol = "TRAIL_LEDGER_CLAMP/USD" in
  let buy_id = symbol ^ "_buy" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "alpaca";
  st.grid_qty <- 1.0;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  st.last_buy_order_id <- Some buy_id;
  st.last_buy_order_price <- Some 96.0;
  st.pending_orders <- [];
  st.inflight_amend_buy <- false;
  Sell_orders.clear st.open_sell_orders;
  Hashtbl.clear st.sell_commitments;
  Hashtbl.replace
    st.sell_commitments
    "sell-1"
    { Dio_strategies.Strategy_api.sc_price = 100.0
    ; sc_qty = 1.0
    ; sc_seen = true
    ; sc_acked = true
    ; sc_listed = true
    ; sc_unlisted_scans = 0
    ; sc_armed = 0.0
    };
  ignore
    (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment buy_id);
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = Some 0.0
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
  ignore
    (Dio_strategies.Strategy_decision.evaluate_buy_leg
       ~oracle_halted:false
       ~state:st
       ~now
       ~asset
       ~bid_price:100.0
       ~ask_price:100.5
       ~quote_balance:1000.0
       ~quote_balance_stale:false
       ~cycle:1
       ~iter_open_orders
       ~open_buy_count_from_scan:1
       ~has_recent_amend_buy:false
       ~locked_in_buys:0.0
       ~closest_sell_order_initial:None);
  let pushed = Dio_strategies.Strategy_api.get_pending_orders 10 in
  match pushed with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      (option (float 0.))
      "ledger sell holds the buy at its 2*gi floor"
      (Some 98.0)
      o.price
  | _ -> failwith "expected exactly one buy amend"
;;

let test_buy_trail_never_enters_sell_zone_until_removed () =
  (* Ladder-respecting property: while a sell is tracked, the buy trails up toward it but
     stops exactly 2*gi below (sell - 2*gi) and never crosses that boundary, even when the
     perceived bid dislocates above the resting sell without filling it. The zone is
     released when the sell is removed from tracking, after which the buy resumes trailing
     at bid - gi. *)
  let symbol = "TRAIL_ZONE_PROOF/USD" in
  let buy_id = symbol ^ "_buy" in
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  st.exchange_id <- "alpaca";
  st.grid_qty <- 1.0;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  st.last_buy_order_id <- Some buy_id;
  st.last_buy_order_price <- Some 96.0;
  st.pending_orders <- [];
  st.inflight_amend_buy <- false;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "alpaca"
    ; symbol
    ; qty = "1.0"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "jacobs_ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = Some 0.0
    ; accumulation_buffer = 0.01
    ; base_accumulation = true
    ; sell_levels_persistence = true
    }
  in
  let iter_open_orders _ = () in
  let now = Unix.gettimeofday () in
  let eval_step ~bid ~sell_opt =
    ignore (Dio_strategies.Strategy_api.get_pending_orders 100);
    (* Each push_order for an amend leaves a pending_amend entry, the in-flight amendment
       latch and the inflight_amend_buy flag: clear all three so the next step trails from
       the freshly amended resting price. *)
    st.pending_orders <- [];
    st.inflight_amend_buy <- false;
    ignore
      (Dio_strategies.Strategy_common.InFlightAmendments.remove_in_flight_amendment
         buy_id);
    ignore
      (Dio_strategies.Strategy_decision.evaluate_buy_leg
         ~oracle_halted:false
         ~state:st
         ~now
         ~asset
         ~bid_price:bid
         ~ask_price:(bid +. 0.5)
         ~quote_balance:1000.0
         ~quote_balance_stale:false
         ~cycle:1
         ~iter_open_orders
         ~open_buy_count_from_scan:1
         ~has_recent_amend_buy:false
         ~locked_in_buys:0.0
         ~closest_sell_order_initial:sell_opt);
    Dio_strategies.Strategy_api.get_pending_orders 10
  in
  (* 1. Bid 101.50, sell 103.00 tracked: buy trails to bid - gi = 100.49, below the zone
        boundary sell - 2*gi = 100.94. *)
  (match eval_step ~bid:101.5 ~sell_opt:(Some ("sell1", 103.0)) with
   | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
     check
       (option (float 0.))
       "trails toward the sell, below its zone"
       (Some 100.49)
       o.price
   | _ -> failwith "expected a trail amend");
  (* 2. Bid 102.50: the buy reaches exactly sell - 2*gi = 100.94 and stops. *)
  (match eval_step ~bid:102.5 ~sell_opt:(Some ("sell1", 103.0)) with
   | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
     check
       (option (float 0.))
       "stops exactly at sell - 2*gi (zone boundary)"
       (Some 100.94)
       o.price
   | _ -> failwith "expected a stop amend");
  (* 3. Bid dislocates ABOVE the sell (104.00) but the sell is still tracked and unfilled:
     the buy must not move - it stays at 100.94, never entering the zone and never
     crossing the resting sell. *)
  check
    int
    "no trail past the sell while it is tracked (price dislocation)"
    0
    (List.length (eval_step ~bid:104.0 ~sell_opt:(Some ("sell1", 103.0))));
  (* 4. The sell is removed from tracking (order management): the buy resumes trailing at
     bid - gi = 102.96. *)
  match eval_step ~bid:104.0 ~sell_opt:None with
  | [ (o : Dio_strategies.Strategy_common.strategy_order) ] ->
    check
      (option (float 0.))
      "resumes trailing at bid - gi after the sell is removed"
      (Some 102.96)
      o.price
  | _ -> failwith "expected a resume amend"
;;

(* ------------------------------------------------------------------ *)
(* Cross-venue invariant: base committed to a resting/in-flight sell *)
(* is never available, on every venue, in every trade. *)
(* ------------------------------------------------------------------ *)

let sell_matrix_asset ~exchange ~symbol ~qty =
  { Dio_strategies.Strategy_api.exchange
  ; symbol
  ; qty
  ; grid_interval = 0.16
  ; sell_mult = "1.0"
  ; strategy = "Ladder"
  ; maker_fee = Some 0.0
  ; taker_fee = None
  ; accumulation_buffer = 0.0
  ; base_accumulation = true
  ; sell_levels_persistence = false
  }
;;

(** Drives the real sell leg for one venue and returns the placed sell qty. *)
let sell_matrix_feed_and_size
  ~exchange
  ~symbol
  ~reported
  ~ledger
  ~reserved
  ~free
  ~feed_healthy
  =
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- exchange;
  state.grid_qty <- free;
  state.maker_fee <- 0.0;
  state.cached_sell_mult <- 1.0;
  state.cached_qty_increment <- 0.01;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_price_increment <- 0.01;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.reserved_base <- reserved;
  state.accumulated_profit <- 0.0;
  state.open_sell_orders <- Sell_orders.of_list [ "resting", 100.0, ledger ];
  set_sell_commitments
    state.sell_commitments
    [ "resting", 100.0, ledger, true, true, 0.0 ];
  state.feed_locked_sell_base <- (if feed_healthy then ledger else 0.0);
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.position_base <- 0.0;
  state.position_initialized <- false;
  state.position_venue_ts <- 0.0;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 100.0;
  state.last_buy_fill_qty <- Some free;
  state.asset_low <- false;
  state.inflight_sell <- false;
  state.inflight_buy <- false;
  state.persisted_sell_levels <- [];
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config exchange in
  let asset = sell_matrix_asset ~exchange ~symbol ~qty:(Printf.sprintf "%.4f" free) in
  drain_order_buffer ();
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
    ~state
    ~now:1000.0
    ~asset
    ~bid_price:100.0
    ~ask_price:100.05
    ~asset_balance:reported
    ~buy_attempted:false
    ~oracle_halted:false
    ~ecfg
    ~locked_in_sells:(Dio_strategies.Strategy_api.committed_sell_base state)
    ~base_balance_age:None;
  let sell = pushed_sell_for symbol in
  drain_order_buffer ();
  match sell with
  | Some o -> o.qty
  | None -> 0.0
;;

let test_sellable_base_matrix_all_venues () =
  (* Core regression: for every venue and both a healthy feed and a dropped/gross feed,
     the placed sell must be the free lot only. The production over-sell was free + locked
     (0.5). *)
  let venues = [ "kraken"; "hyperliquid"; "ibkr"; "lighter"; "alpaca" ] in
  let ledger = 0.4 in
  let reserved = 0.05 in
  let free = 0.1 in
  let idx = ref 0 in
  List.iter
    (fun exchange ->
      (* Hyperliquid nets holds from the venue's OWN state, independent of our executions
         feed, so its reported figure excludes the resting hold whether or not our feed
         lists it. Kraken derives the hold from the same feed, so a dropped feed leaves
         the locked base in its reported figure (compensated by the ledger excess).
         IBKR/Lighter/Alpaca report a gross total and are sized off the ledger. *)
      let trust_feed = exchange = "hyperliquid" in
      let nets_from_feed = exchange = "kraken" in
      List.iter
        (fun feed_healthy ->
          incr idx;
          let symbol = Printf.sprintf "SELLMATRIX%d/USD" !idx in
          let reported =
            if trust_feed || (nets_from_feed && feed_healthy)
            then reserved +. free
            else reserved +. ledger +. free
          in
          let qty =
            sell_matrix_feed_and_size
              ~exchange
              ~symbol
              ~reported
              ~ledger
              ~reserved
              ~free
              ~feed_healthy
          in
          check
            (float 1e-9)
            (Printf.sprintf
               "%s feed=%s: sells only the free lot (locked base excluded)"
               exchange
               (if feed_healthy then "healthy" else "dropped"))
            free
            qty)
        [ true; false ])
    venues
;;

let test_sell_commitment_lifecycle_all_venues () =
  (* Ledger lifecycle per venue: dispatch arms, ack re-keys, the feed lists/refreshes, a
     feed drop keeps base committed, and a sell fill releases. *)
  let venues = [ "kraken"; "hyperliquid"; "ibkr"; "lighter"; "alpaca" ] in
  List.iter
    (fun exchange ->
      let symbol = Printf.sprintf "LIFECYCLE_%s/USD" (String.uppercase_ascii exchange) in
      let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
      state.exchange_id <- exchange;
      state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config exchange;
      state.cached_qty_increment <- 0.01;
      state.cached_price_increment <- 0.01;
      state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
      state.cached_venue_min_qty <- 0.0;
      state.cached_venue_min_notional <- 0.0;
      state.grid_qty <- 0.2;
      state.maker_fee <- 0.0;
      state.cached_sell_mult <- 1.0;
      state.accumulation_buffer <- 0.0;
      state.base_accumulation_enabled <- true;
      state.reserved_base <- 0.0;
      state.accumulated_profit <- 0.0;
      Sell_orders.clear state.open_sell_orders;
      Hashtbl.clear state.sell_commitments;
      state.feed_locked_sell_base <- 0.0;
      state.sell_holds_since_balance <- [];
      state.buy_credits_since_balance <- [];
      state.attributed_balance_increase <- 0.0;
      state.persisted_sell_levels <- [];
      state.pending_orders <- [];
      state.last_buy_order_id <- None;
      state.last_buy_order_price <- None;
      state.inflight_sell <- false;
      state.asset_low <- false;
      state.startup_replay <- false;
      state.last_fill_oid <- None;
      state.last_buy_fill_price <- Some 100.0;
      state.last_buy_fill_qty <- Some 0.2;
      drain_order_buffer ();
      let asset = sell_matrix_asset ~exchange ~symbol ~qty:"0.2" in
      let ecfg = Dio_strategies.Strategy_api.get_exchange_config exchange in
      let now = Unix.gettimeofday () in
      let label msg = Printf.sprintf "%s: %s" exchange msg in
      (* 1. Dispatch arms the ledger before any confirmation. *)
      let order =
        Dio_strategies.Strategy_api.create_place_order
          state.duplicate_key_sell
          symbol
          Dio_strategies.Strategy_common.Sell
          0.2
          (Some 100.0)
          true
          Dio_strategies.Strategy_common.Ladder
          exchange
      in
      ignore (Dio_strategies.Strategy_api.push_order ~now ~state order);
      check
        (float 1e-9)
        (label "dispatch arms the ledger")
        0.2
        (Dio_strategies.Strategy_api.committed_sell_base state);
      (* 2. Ack re-keys to the venue id and marks it acked. *)
      Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
        ~now:(now +. 0.1)
        symbol
        "life-oid"
        Dio_strategies.Strategy_common.Sell
        100.0;
      check
        (float 1e-9)
        (label "ack keeps the base committed")
        0.2
        (Dio_strategies.Strategy_api.committed_sell_base state);
      check
        bool
        (label "ack re-keys to the venue order id")
        true
        (Hashtbl.mem state.sell_commitments "life-oid");
      (* 3. Feed lists it; 4. feed drops it. *)
      let feed = ref [ "life-oid", 100.0, 0.2, "sell", None ] in
      let iter_open_orders f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
      let sync () =
        let _, _, _, locked, _, _, _ =
          Dio_strategies.Strategy_api.sync_open_orders
            ~state
            ~now
            ~asset
            ~bid_price:100.0
            ~lot_qty:0.2
            ~iter_open_orders
            ~get_open_orders_generation:(fun () -> -1)
            ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
            ~ecfg
        in
        locked
      in
      ignore (sync ());
      check
        (float 1e-9)
        (label "a listed sell stays committed")
        0.2
        (Dio_strategies.Strategy_api.committed_sell_base state);
      feed := [];
      ignore (sync ());
      (* A feed absence is venue-specific: only venue state that is authoritative on every
         scan (Hyperliquid's own hold ledger) evicts a dropped order; every other venue
         keeps the base committed until a terminal event. *)
      let trust_feed = ecfg.Dio_strategies.Strategy_api.evict_unlisted_sells in
      check
        (float 1e-9)
        (label
           (if trust_feed
            then "a feed-dropped sell is evicted (venue nets from own state)"
            else "a feed-dropped live sell stays committed"))
        (if trust_feed then 0.0 else 0.2)
        (Dio_strategies.Strategy_api.committed_sell_base state);
      check
        bool
        (label
           (if trust_feed
            then "an evicted sell leaves the open-order view"
            else "an in-flight sell remains visible to the buy leg"))
        (not trust_feed)
        (Sell_orders.exists_id state.open_sell_orders "life-oid");
      let effective =
        Dio_strategies.Strategy_api.effective_committed_sell_base
          ~ecfg
          ~ledger_total:(Dio_strategies.Strategy_api.committed_sell_base state)
          ~feed_total:state.feed_locked_sell_base
          ~unnetted_hold:0.0
      in
      (* Sizing still trusts a venue that nets holds from its own state; the retained
         ledger entry only feeds the buy leg's 2*gi clamp. *)
      check
        (float 1e-9)
        (label "dropped-feed base is subtracted only on feed-derived venues")
        (if ecfg.Dio_strategies.Strategy_api.hold_netted_from_venue_state
         then 0.0
         else 0.2)
        effective;
      (* 5. A full fill releases the commitment. *)
      Dio_strategies.Strategy_api.Strategy.handle_order_filled
        ~now:(now +. 1.0)
        symbol
        "life-oid"
        Dio_strategies.Strategy_common.Sell
        ~fill_price:100.0
        ~fill_qty:0.2
        None;
      check
        (float 1e-9)
        (label "a sell fill releases the commitment")
        0.0
        (Dio_strategies.Strategy_api.committed_sell_base state))
    venues
;;

let test_sell_commitment_evicts_after_unlisted_scans () =
  (* A seen/acked sell absent from one snapshot stays committed (the 2*gi clamp must not
     vanish); after [unlisted_sell_scan_limit] consecutive full snapshots it is evicted. *)
  let symbol = "UNLISTED_AGE/USD" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "kraken";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "kraken";
  Sell_orders.clear state.open_sell_orders;
  Hashtbl.clear state.sell_commitments;
  state.feed_index_valid <- false;
  state.open_orders_scan_valid <- false;
  state.last_buy_order_id <- None;
  state.pending_orders <- [];
  let asset =
    { Dio_strategies.Strategy_api.exchange = "kraken"
    ; symbol
    ; qty = "0.2"
    ; grid_interval = 1.0
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0
    ; taker_fee = None
    ; accumulation_buffer = 0.0
    ; base_accumulation = false
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "kraken" in
  let feed = ref [ "age-oid", 100.0, 0.2, "sell", None ] in
  let iter f = List.iter (fun (a, b, c, d, e) -> f a b c d e) !feed in
  let sync () =
    ignore
      (Dio_strategies.Strategy_api.sync_open_orders
         ~state
         ~now:(Unix.gettimeofday ())
         ~asset
         ~bid_price:100.0
         ~lot_qty:0.2
         ~iter_open_orders:iter
         ~get_open_orders_generation:(fun () -> -1)
         ~drain_open_order_changes:(fun ~symbol:_ -> [], true)
         ~ecfg)
  in
  sync ();
  check
    bool
    "listed sell is committed"
    true
    (Hashtbl.mem state.sell_commitments "age-oid");
  feed := [];
  for _ = 1 to Dio_strategies.Strategy_api.unlisted_sell_scan_limit do
    sync ();
    check
      bool
      "retained within the unlisted-scan limit"
      true
      (Hashtbl.mem state.sell_commitments "age-oid")
  done;
  sync ();
  check
    bool
    "evicted after the unlisted-scan limit"
    false
    (Hashtbl.mem state.sell_commitments "age-oid")
;;

let test_terminal_sell_fill_releases_full_commitment () =
  (* REGRESSION (Hyperliquid): the orderUpdates "filled" event retires the order from the
     open-order feed and is filtered out of the strategy stream, so the userEvents Trade
     reaching handle_order_filled can report only the final partial size. A terminal fill
     must release the whole commitment by id, not merely the reported qty, or the earlier
     fills' base stays locked forever: the stale sell still on the dashboard (negative
     closest-sell distance) and the under-counted sellable balance that buys into the
     phantom reservation. *)
  let symbol = "TERMINAL_FILL/USDC" in
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.cached_ecfg <- Dio_strategies.Strategy_api.get_exchange_config "hyperliquid";
  state.cached_qty_increment <- 0.01;
  state.cached_price_increment <- 0.01;
  state.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 0.0;
  state.grid_qty <- 0.2;
  state.maker_fee <- 0.0;
  state.cached_sell_mult <- 1.0;
  state.accumulation_buffer <- 0.0;
  state.base_accumulation_enabled <- true;
  state.reserved_base <- 0.0;
  state.accumulated_profit <- 0.0;
  set_sell_commitments state.sell_commitments [ "part-oid", 100.0, 0.2, true, true, 0.0 ];
  state.open_sell_orders <- Sell_orders.of_list [ "part-oid", 100.0, 0.2 ];
  state.feed_locked_sell_base <- 0.2;
  state.sell_holds_since_balance <- [];
  state.buy_credits_since_balance <- [];
  state.attributed_balance_increase <- 0.0;
  state.persisted_sell_levels <- [];
  state.pending_orders <- [];
  state.last_buy_fill_price <- Some 99.0;
  state.last_buy_fill_qty <- Some 0.2;
  state.startup_replay <- false;
  state.last_fill_oid <- None;
  Hashtbl.reset state.processed_fills;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now:1000.0
    symbol
    "part-oid"
    Dio_strategies.Strategy_common.Sell
    ~fill_price:100.0
    ~fill_qty:0.05
    None;
  check
    (float 1e-9)
    "terminal fill releases the whole commitment"
    0.0
    (Dio_strategies.Strategy_api.committed_sell_base state);
  check
    bool
    "the filled sell is dropped from the open-order view"
    true
    (not (Sell_orders.exists_id state.open_sell_orders "part-oid"))
;;

let test_venue_round_qty_lot_epsilon () =
  (* Regression: a quantity that is exactly on a lot boundary must not be knocked down a
     full step by binary representation error. BTC/USDC has szDecimals = 5 (lot 1e-5), so
     0.0003 *. 1e5 = 29.999999999999996 must still round to 0.0003, not 0.00029. *)
  Hyperliquid.Instruments_feed.register_test_instrument
    ~symbol:"VQ_BTC/USDC"
    ~sz_decimals:5;
  let inc =
    Dio_strategies.Strategy_venue.get_qty_increment_val "VQ_BTC/USDC" "hyperliquid"
  in
  Alcotest.(check (float 1e-12)) "venue lot increment resolved" 1e-5 inc;
  Alcotest.(check (float 1e-9))
    "venue round_qty keeps an on-lot BTC quantity"
    0.0003
    (Dio_strategies.Strategy_venue.round_qty 0.0003 "VQ_BTC/USDC" "hyperliquid");
  (* Genuinely sub-lot fractions still floor down. *)
  Alcotest.(check (float 1e-9))
    "venue round_qty floors a sub-lot fraction"
    0.00034
    (Dio_strategies.Strategy_venue.round_qty 0.000349 "VQ_BTC/USDC" "hyperliquid");
  (* Opens/adds round UP to the venue lot so the placed notional clears the $10 floor.
     This is the SOL perp case: szDecimals = 2, lot 0.01, and $10 / 108.165 = 0.09245
     rounds up to 0.10 SOL = $10.82. Rounding down would place 0.09 = $9.73 and the venue
     would reject it with MinTradeNtl. *)
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol:"VQ_SOL" ~sz_decimals:2;
  Alcotest.(check (float 1e-9))
    "venue round_qty_up keeps an on-lot quantity"
    0.0003
    (Dio_strategies.Strategy_venue.round_qty_up 0.0003 "VQ_BTC/USDC" "hyperliquid");
  Alcotest.(check (float 1e-9))
    "venue round_qty_up ceils a sub-lot fraction"
    0.00035
    (Dio_strategies.Strategy_venue.round_qty_up 0.000349 "VQ_BTC/USDC" "hyperliquid");
  let sol_min =
    Dio_strategies.Strategy_venue.round_qty_up (10.0 /. 108.165) "VQ_SOL" "hyperliquid"
  in
  Alcotest.(check (float 1e-9)) "SOL perp floor rounds up to its 0.01 lot" 0.1 sol_min;
  Alcotest.(check bool)
    "SOL perp floor is at least $10 after venue rounding"
    true
    (sol_min *. 108.165 >= 10.0 -. 1e-9)
;;

(* The reserved base is only real once the venue's free base covers it. A local ledger can
   outrun the venue after a fill/hold race (Hyperliquid's spotState lag), and sizing off
   that surplus offers base the venue does not hold: the observed 0.30 sell against a
   0.5239 reserve while the venue's free base was 0.3815. *)
let test_sell_blocked_when_venue_free_is_under_the_reserve () =
  let symbol = "VENBOUND/HYPE/USDC" in
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:2;
  let state = Dio_strategies.Strategy_api.get_strategy_state symbol in
  state.exchange_id <- "hyperliquid";
  state.grid_qty <- 0.15;
  state.maker_fee <- 0.0004;
  state.cached_sell_mult <- 1.0;
  state.cached_venue_min_qty <- 0.0;
  state.cached_venue_min_notional <- 10.0;
  state.reserved_base <- 0.52387494;
  state.accumulated_profit <- 0.0;
  state.position_initialized <- true;
  state.position_base <- 0.83151659;
  Sell_orders.clear state.open_sell_orders;
  state.inflight_sell <- false;
  state.asset_low <- false;
  state.just_filled_buy <- true;
  state.last_buy_fill_price <- Some 79.0;
  state.last_buy_fill_qty <- Some 0.15;
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.15"
    ; grid_interval = 0.35
    ; sell_mult = "1.0"
    ; strategy = "Ladder"
    ; maker_fee = Some 0.0004
    ; taker_fee = None
    ; accumulation_buffer = 0.25
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let buffer = Dio_strategies.Strategy_api.get_order_buffer () in
  let rec drain () =
    match Dio_strategies.Strategy_common.LockFreeQueue.read buffer with
    | Some _ -> drain ()
    | None -> ()
  in
  drain ();
  let placed_qty ~asset_balance =
    Dio_strategies.Strategy_api.evaluate_sell_leg
      ~persisted_reconcile:
        (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state)
      ~state
      ~now:100.0
      ~asset
      ~bid_price:79.0
      ~ask_price:79.1
      ~asset_balance
      ~buy_attempted:false
      ~oracle_halted:false
      ~ecfg
      ~locked_in_sells:0.0
      ~base_balance_age:(Some 0.1);
    let pending = Dio_strategies.Strategy_api.get_pending_orders 100 in
    let qty =
      List.fold_left
        (fun acc (o : Dio_strategies.Strategy_common.strategy_order) ->
          match o.operation, o.side with
          | Place, Sell -> acc +. o.qty
          | _ -> acc)
        0.0
        pending
    in
    drain ();
    qty
  in
  (* Venue free base (0.3815) sits under the reserve (0.5239): the ledger's 0.3076 surplus
     is not the venue's to spend. *)
  check
    (float 1e-9)
    "venue free under the reserve places nothing"
    0.0
    (placed_qty ~asset_balance:0.38151659);
  check (float 1e-9) "reserved_base is untouched" 0.52387494 state.reserved_base;
  (* Venue free base covers the reserve plus the owed 0.15: the sell is placed. *)
  state.just_filled_buy <- true;
  state.inflight_sell <- false;
  ignore
    (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
       state.duplicate_key_sell);
  let backed_qty = placed_qty ~asset_balance:0.83151659 in
  check bool "a backed reserve still sells" true (backed_qty > 0.0);
  check
    bool
    "the sell never exceeds the venue free base above the reserve"
    true
    (backed_qty <= 0.30764166)
;;

let () =
  run
    "Jacobs Ladder"
    [ "initialization", [ test_case "strategy init" `Quick test_initialization ]
    ; ( "order_creation"
      , [ test_case "place order" `Quick test_order_creation_place
        ; test_case "amend order" `Quick test_order_creation_amend
        ; test_case "cancel order" `Quick test_order_creation_cancel
        ; test_case "legacy order" `Quick test_legacy_order_creation
        ; test_case "duplicate key per side" `Quick test_duplicate_key_per_side
        ] )
    ; ( "buy trailing"
      , [ test_case
            "pure trailing emits no amend when target below"
            `Quick
            test_pure_trailing_no_amend_when_target_below
        ; test_case
            "trailing 2x gi clamp anchored on the sell price"
            `Quick
            test_buy_trail_2xgi_anchored_on_sell
        ; test_case
            "no 2x gi clamp when the sell is at/below the top of book"
            `Quick
            test_buy_trail_respects_sell_zone_while_tracked
        ; test_case
            "clamp applies from the sell commitment when the feed misses it"
            `Quick
            test_buy_amend_clamps_from_sell_commitments
        ; test_case
            "buy never enters the sell zone until the sell is removed"
            `Quick
            test_buy_trail_never_enters_sell_zone_until_removed
        ; test_case
            "trailing fires on a single tick move"
            `Quick
            test_buy_trail_fires_on_single_tick_move
        ] )
    ; ( "config"
      , [ test_case "config parsing" `Quick test_config_parsing
        ; test_case "price rounding" `Quick test_price_rounding
        ; test_case "price increment" `Quick test_price_increment
        ; test_case "grid price calculation" `Quick test_grid_price_calculation
        ] )
    ; ( "state"
      , [ test_case "state management" `Quick test_state_management
        ; test_case "userref generation" `Quick test_userref_generation
        ; test_case
            "virtual gtc sell grid maintenance"
            `Quick
            test_virtual_gtc_sell_grid_maintenance
        ; test_case
            "sync_open_orders price-keyed index"
            `Quick
            test_sync_open_orders_price_keyed_index
        ; test_case
            "reconcile cross-boundary tolerance"
            `Quick
            test_reconcile_cross_boundary_tolerance
        ; test_case
            "sync_open_orders reconcile agrees with partition"
            `Quick
            test_sync_open_orders_reconcile_agreement
        ; test_case
            "sync_open_orders skips scan when generation unchanged"
            `Quick
            test_sync_open_orders_generation_skip
        ; test_case
            "sync skip republishes the cached best buy"
            `Quick
            test_sync_open_orders_skip_readopts_best_buy
        ; test_case
            "sync ignores carry-tagged orders"
            `Quick
            test_sync_open_orders_ignores_carry_orders
        ; test_case
            "terminal buy is purged and not re-adopted on a skip"
            `Quick
            test_terminal_buy_not_readopted_on_skip
        ; test_case
            "a buy fill steps the next rung below the fill"
            `Quick
            test_buy_fill_steps_next_rung_below_fill
        ; test_case
            "an owed buy rung is not amended above its fill"
            `Quick
            test_filled_buy_rung_not_amended_above_fill
        ; test_case
            "evicted buy does not block a fresh buy"
            `Quick
            test_evicted_buy_does_not_block_fresh_buy
        ; test_case
            "terminal amend eviction records the order side"
            `Quick
            test_terminal_amend_eviction_records_side
        ; test_case
            "buy excess-cancel spares an amend replacement"
            `Quick
            test_buy_cancel_excess_spares_amend_replacement
        ; test_case
            "buy excess-cancel respects a tracked amend lifecycle"
            `Quick
            test_buy_cancel_excess_respects_tracked_amend_lifecycle
        ; test_case
            "amend failure adopts a live replacement"
            `Quick
            test_amend_failure_adopts_live_replacement
        ; test_case
            "buy excess-cancel ignores carry orders"
            `Quick
            test_buy_cancel_excess_ignores_carry
        ; test_case
            "tracked buy fill clears a stale placement token"
            `Quick
            test_tracked_buy_fill_clears_pending_place_token
        ; test_case
            "sync_open_orders delta matches full scan"
            `Quick
            test_sync_open_orders_delta_equivalence
        ; test_case
            "sync_open_orders delta promotes a new lower sell"
            `Quick
            test_sync_open_orders_delta_new_lower_sell_binds_buy_clamp
        ; test_case
            "sync_open_orders delta persists ladder"
            `Quick
            test_sync_open_orders_delta_persisted
        ] )
    ; "balance", [ test_case "balance checking" `Quick test_balance_checking ]
    ; ( "placement guard"
      , [ test_case
            "buy placement vs fresh/stale balance"
            `Quick
            test_buy_placement_balance_guard
        ; test_case
            "capital_low latches from the live condition"
            `Quick
            test_capital_low_latches_from_live_condition
        ; test_case
            "atomic reservation gates the unified total"
            `Quick
            test_atomic_check_and_reserve_gates_the_unified_total
        ; test_case
            "capital_low recovery needs a known price and covering quote"
            `Quick
            test_capital_low_recovery_requires_price_and_quote
        ; test_case
            "halted path still places the sell for a just-filled buy"
            `Quick
            test_halted_path_still_places_sell
        ; test_case
            "capital_low still places the bottom-rung sell"
            `Quick
            test_capital_low_still_places_bottom_rung_sell
        ; test_case
            "capital-low sells the residual above a resting sell's hold"
            `Quick
            test_hl_capital_low_sells_residual_above_resting_hold
        ; test_case
            "burst on a tracked accumulation venue never dips into reserved_base"
            `Quick
            test_burst_tracked_venue_no_reserved_dip
        ; test_case
            "a Kraken sell fill never re-offers the filled base into reserved_base"
            `Quick
            test_kraken_sell_fill_never_reoffers_reserved_base
        ; test_case
            "a Kraken order snapshot cannot certify a sell-fill hold"
            `Quick
            test_kraken_order_snapshot_does_not_certify_fill_hold
        ; test_case
            "sell ack releases the in-flight latch (multi-sell ladder)"
            `Quick
            test_sell_ack_releases_inflight_latch
        ; test_case
            "blocked sell retries until placed (no replacement buy needed)"
            `Quick
            test_sell_retry_until_placed
        ; test_case
            "halted ladders a second sell beside a resting one"
            `Quick
            test_halted_ladders_second_sell_beside_resting_one
        ; test_case
            "startup-inactive places an inventory sell"
            `Quick
            test_halted_startup_places_inventory_sell
        ; test_case
            "blocked placement-triggered sell retries on the next tick"
            `Quick
            test_blocked_placement_sell_retries
        ; test_case
            "accumulation sells non-accrued inventory (no locked double-count)"
            `Quick
            test_accumulation_sells_non_accrued_inventory
        ; test_case
            "venue retention: Kraken sell_mult, HL 1:1 + profit-gated skim"
            `Quick
            test_venue_retention_and_skim
        ; test_case
            "nothing placeable clears the latch"
            `Quick
            test_nothing_placeable_clears_latch
        ; test_case
            "owed sell survives a transient skip"
            `Quick
            test_owed_sell_survives_transient_block
        ; test_case
            "owed sell survives a fully-reserved ledger"
            `Quick
            test_owed_sell_survives_bookkeeping_zero
        ; test_case
            "a skimmed fill's sell offers safe available"
            `Quick
            test_skimmed_fill_sell_uses_safe_available
        ; test_case
            "sell floors safe available"
            `Quick
            test_sell_floors_safe_available
        ; test_case
            "phantom reserve is clamped to the held base"
            `Quick
            test_phantom_reserve_is_clamped
        ; test_case
            "uncommitted inventory places its own sell"
            `Quick
            test_uncommitted_inventory_triggers_a_sell
        ; test_case
            "an empty book re-triggers the sell leg"
            `Quick
            test_hl_empty_book_rearms_the_sell_leg
        ; test_case
            "kraken partial inventory sells the clamp"
            `Quick
            test_kraken_partial_sell_clamp
        ; test_case
            "kraken dust clamp blocked by venue cost minimum"
            `Quick
            test_kraken_dust_clamp_blocked_by_notional
        ; test_case
            "alpaca dollar notional floor gate"
            `Quick
            test_alpaca_dollar_floor_gate
        ; test_case
            "alpaca verified nothing-to-sell consumes the dead-armed latch"
            `Quick
            test_alpaca_verified_nothing_to_sell_consumes_latch
        ; test_case
            "alpaca owed sell survives a lagging venue free figure"
            `Quick
            test_alpaca_owed_sell_survives_lagging_venue_free
        ; test_case
            "alpaca persistence never hijacks an owed sell; dust levels prune"
            `Quick
            test_alpaca_persistence_never_hijacks_owed_sell
        ; test_case
            "hl buy fill accrues reserved base (net of base fee)"
            `Quick
            test_hl_buy_fill_accrues_reserve
        ; test_case
            "unnetted sell hold gates second sizing in the netting window"
            `Quick
            test_unnetted_sell_hold_gates_second_sizing
        ; test_case
            "sell blocked when the venue free base is under the reserve"
            `Quick
            test_sell_blocked_when_venue_free_is_under_the_reserve
        ; test_case
            "stale unnetted sell hold decays after the grace"
            `Quick
            test_unnetted_sell_hold_expires_after_grace
        ; test_case
            "unnetted sell hold capped even with an ancient balance age"
            `Quick
            test_unnetted_sell_hold_capped_even_with_age
        ; test_case
            "newer balance message releases the unnetted sell hold"
            `Quick
            test_unnetted_sell_hold_releases_on_newer_message
        ; test_case
            "down-move burst places every rung's sell (no hold pile-up)"
            `Quick
            test_unnetted_sell_hold_burst_downmove
        ; test_case
            "buy-fill increase does not release the unnetted sell hold"
            `Quick
            test_unnetted_sell_hold_ignores_buy_increase
        ; test_case
            "buy burst sells safe available"
            `Quick
            test_buy_burst_sells_safe_available
        ; test_case
            "freshly acked buy is not purged as a ghost within the grace"
            `Quick
            test_ghost_buy_suppressed_within_ack_grace
        ; test_case
            "a flapping feed cannot re-adopt a ghost buy"
            `Quick
            test_repeated_ghost_buy_is_latched
        ; test_case
            "a duplicate buy rejection keeps the tracked live buy"
            `Quick
            test_duplicate_buy_rejection_keeps_tracked_buy
        ; test_case
            "position ledger bridges an unreflected buy fill"
            `Quick
            test_position_ledger_bridges_unreflected_fill
        ; test_case
            "position reconciliation is freshness-gated"
            `Quick
            test_position_reconcile_freshness_gate
        ; test_case
            "a pre-fill balance sample cannot raise the ledger"
            `Quick
            test_position_reconcile_rejects_pre_fill_sample
        ; test_case
            "a buy fill under a fee-sized tradeable drop retires its credit"
            `Quick
            test_position_reconcile_fee_drop_still_retires_credit
        ; test_case
            "adopted lower venue balance cannot free reserved base"
            `Quick
            test_position_reconcile_lower_balance_cannot_dip_reserve
        ; test_case
            "seed prunes a credit the first message already covers"
            `Quick
            test_position_seed_prunes_covered_credit
        ; test_case
            "seed keeps a credit newer than the first message"
            `Quick
            test_position_seed_keeps_newer_credit
        ; test_case
            "older-generation message cannot regress the ledger"
            `Quick
            test_position_stale_message_does_not_regress_ledger
        ; test_case
            "a message between two fills prunes only the covered credit"
            `Quick
            test_position_partial_credit_prune
        ; test_case
            "a missed-fill venue figure is adopted upward"
            `Quick
            test_position_upward_reconcile_adopts_venue
        ; test_case
            "a lost update self-heals without a new timestamp"
            `Quick
            test_position_self_heals_without_new_timestamp
        ; test_case
            "balance message before its fill event does not double-credit"
            `Quick
            test_position_balance_before_fill_no_double_credit
        ; test_case
            "NaN balance neither seeds nor prunes"
            `Quick
            test_position_nan_balance_does_not_seed
        ; test_case
            "buy credit and unnetted sell hold cancel in the lag window"
            `Quick
            test_position_buy_credit_and_sell_hold_cancel
        ; test_case
            "gross reconcile clears buy credit and sell hold on a flat message"
            `Quick
            test_position_gross_reconcile_flat_message_clears_overlays
        ; test_case
            "venue gross reads the base-asset store, not the pair key"
            `Quick
            test_venue_gross_base_reads_base_asset_store
        ; test_case
            "credit survives a silently dead feed"
            `Quick
            test_position_dead_feed_credit_persists
        ; test_case
            "reserved-exceeding ledger places nothing (no negative size)"
            `Quick
            test_position_reserved_exceeds_ledger_clamps
        ; test_case
            "startup replay records no pending credit"
            `Quick
            test_position_startup_replay_records_no_credit
        ; test_case
            "replayed UUID fill is not re-booked"
            `Quick
            test_position_replayed_uuid_fill_not_rebooked
        ; test_case
            "first adoption reconciles replayed lots"
            `Quick
            test_first_adoption_reconciles_replayed_lots
        ; test_case
            "lot reconcile skips hold-netted venues"
            `Quick
            test_reconcile_lots_skips_hold_netted_venues
        ; test_case
            "gross venue sell fill decrements the ledger"
            `Quick
            test_position_gross_venue_sell_fill_decrements
        ; test_case
            "accumulation venue sell fill leaves the ledger"
            `Quick
            test_position_accumulation_sell_fill_keeps_ledger
        ; test_case
            "asset_low recovery uses the fill-aware ledger"
            `Quick
            test_position_asset_low_recovery_sees_pending_credit
        ; test_case
            "kraken asset_low recovery sees the pending buy credit"
            `Quick
            test_position_kraken_asset_low_recovery_sees_pending_credit
        ; test_case
            "asset_low still sells a non-reserved residual"
            `Quick
            test_asset_low_sells_non_reserved_residual
        ; test_case
            "sub-floor residual stays blocked behind asset_low"
            `Quick
            test_asset_low_residual_below_floor_stays_blocked
        ; test_case
            "sell hold netting retires the oldest hold FIFO, buys never do"
            `Quick
            test_position_sell_hold_releases_fifo_on_netting
        ; test_case
            "locked resting-sell base is never offered again"
            `Quick
            test_sell_never_offers_locked_inventory
        ; test_case
            "in-flight sell commitment survives a venue feed gap"
            `Quick
            test_inflight_sell_commitment_survives_feed_gap
        ; test_case
            "sellable base excludes locked inventory on every venue (matrix)"
            `Quick
            test_sellable_base_matrix_all_venues
        ; test_case
            "sell commitment lifecycle on every venue"
            `Quick
            test_sell_commitment_lifecycle_all_venues
        ; test_case
            "unlisted sell commitments age out after the scan limit"
            `Quick
            test_sell_commitment_evicts_after_unlisted_scans
        ; test_case
            "terminal sell fill releases the whole commitment"
            `Quick
            test_terminal_sell_fill_releases_full_commitment
        ; test_case
            "sub-minimum qty sell places (notional is the only floor)"
            `Quick
            test_sub_minimum_qty_sell_places
        ; test_case
            "alpaca ladder of record tracks fills and cancels"
            `Quick
            test_alpaca_ladder_of_record_tracks_fills_and_cancels
        ; test_case
            "sell lifts to the ask, not the fill"
            `Quick
            test_sell_lifts_to_ask_not_fill
        ; test_case
            "alpaca excess refills the ladder before dumping"
            `Quick
            test_alpaca_excess_refills_before_dumping
        ; test_case
            "alpaca in-flight amend rung is not restored"
            `Quick
            test_alpaca_inflight_amend_rung_not_restored
        ; test_case
            "alpaca reserve is excluded from the ledger basis"
            `Quick
            test_alpaca_reserve_is_excluded_from_ledger_basis
        ; test_case
            "alpaca restore drops an un-fundable rung"
            `Quick
            test_alpaca_restore_prunes_unfundable_rung
        ; test_case
            "alpaca restore keeps a rung while the venue figure lags"
            `Quick
            test_alpaca_restore_keeps_rung_while_venue_free_lags
        ; test_case
            "alpaca restore replaces top-down and prunes the bottom"
            `Quick
            test_alpaca_restore_replaces_top_down_and_prunes_the_bottom
        ; test_case
            "alpaca restore skips a rung at or below the resting buy"
            `Quick
            test_alpaca_restore_skips_rung_below_resting_buy
        ; test_case
            "alpaca restore keeps the sibling of an in-flight rung"
            `Quick
            test_alpaca_restore_keeps_sibling_of_inflight_rung
        ; test_case
            "alpaca session boundary restores the ladder top-down"
            `Quick
            test_alpaca_session_boundary_restores_ladder_top_down
        ; test_case
            "alpaca fill during restore places only its unallocated qty"
            `Quick
            test_alpaca_fill_during_restore_places_only_unallocated
        ; test_case
            "alpaca buy fill skims into reserved_base"
            `Quick
            test_alpaca_buy_fill_skims_reserve
        ; test_case
            "hl buy fill skims the net qty at gross cost"
            `Quick
            test_hl_buy_fill_skims_net_qty_and_gross_cost
        ; test_case
            "new buy respects the 2x gi closest-sell cap"
            `Quick
            test_new_buy_respects_2x_gi_closest_sell
        ; test_case
            "fresh buy clamps against the companion (not-yet-placed) sell"
            `Quick
            test_fresh_buy_clamps_against_companion_sell
        ] )
    ; ( "reclaim"
      , [ test_case
            "first reclaim decision issues the cancel"
            `Quick
            test_reclaim_step_cancels_when_not_issued
        ; test_case
            "in-flight cancel is deferred (no spam)"
            `Quick
            test_reclaim_step_throttles_in_flight_cancel
        ; test_case
            "failed cancel is retried after the interval"
            `Quick
            test_reclaim_step_retries_failed_cancel
        ; test_case
            "clean store re-arms the latch"
            `Quick
            test_reclaim_step_rearms_when_store_clean
        ; test_case
            "mid-amend buy defers the cancel"
            `Quick
            test_reclaim_step_waits_for_mid_amend_buy
        ] )
    ; ( "events"
      , [ test_case "order acknowledgment" `Quick test_order_acknowledgment
        ; test_case
            "superseded buy fill still arms the owed sell"
            `Quick
            test_superseded_buy_fill_still_arms_sell
        ; test_case "order cancellation" `Quick test_order_cancellation
        ; test_case
            "order cancellation matches client order id"
            `Quick
            test_order_cancellation_matches_client_order_id
        ; test_case
            "cancel mid-amend keeps the pending marker"
            `Quick
            test_cancel_mid_amend_keeps_pending_marker
        ; test_case
            "same-id amend stays in the amend lifecycle"
            `Quick
            test_same_id_amend_stays_in_lifecycle
        ; test_case
            "cancel+replace amend is not timer gated"
            `Quick
            test_cancel_replace_amend_has_no_timer_gate
        ; test_case "order rejection" `Quick test_order_rejection
        ; test_case
            "amendment TIF reject arms recovery"
            `Quick
            test_tif_recovery_armed_on_amendment_failed
        ; test_case
            "non-terminal amend failure does not arm recovery"
            `Quick
            test_tif_recovery_not_armed_on_non_tif_amend_failure
        ; test_case
            "Alpaca filled amend failure clears tracking and evicts"
            `Quick
            test_alpaca_filled_amend_failure_clears_tracking
        ; test_case
            "Alpaca order-is-not-open amend failure clears tracking"
            `Quick
            test_alpaca_not_open_amend_failure_clears_tracking
        ; test_case
            "Alpaca cancel+replace raced a fill clears tracking"
            `Quick
            test_alpaca_cancel_replace_race_clears_tracking
        ; test_case
            "unsettled cancel backs the next amend off"
            `Quick
            test_unsettled_amend_failure_backs_off
        ; test_case
            "held-qty amend failure keeps tracking"
            `Quick
            test_insufficient_qty_amend_failure_keeps_tracking
        ; test_case
            "unconfirmed amend defers without a backoff"
            `Quick
            test_unconfirmed_amend_deferral_has_no_backoff
        ; test_case
            "insufficient-balance failure does not arm recovery"
            `Quick
            test_tif_recovery_not_armed_on_insufficient_failed
        ; test_case
            "transient placement failure arms recovery"
            `Quick
            test_tif_recovery_armed_on_transient_failed
        ; test_case "buy ack clears recovery" `Quick test_tif_recovery_cleared_on_buy_ack
        ; test_case
            "ghost buy WS kill arms recovery"
            `Quick
            test_tif_recovery_armed_on_ghost_buy_ws_kill
        ; test_case
            "stale cancel does not arm recovery"
            `Quick
            test_tif_recovery_not_armed_on_stale_cancel
        ] )
    ; ( "accumulation"
      , [ test_case
            "uuid replay uses timestamp cutoff"
            `Quick
            test_uuid_replay_uses_timestamp_cutoff
        ; test_case
            "partial fill books incremental delta"
            `Quick
            test_partial_fill_books_incremental_delta
        ; test_case
            "profit tracking from sell fills"
            `Quick
            test_accumulation_profit_tracking
        ; test_case
            "full lifecycle (20 buy-sell cycles)"
            `Quick
            test_accumulation_full_lifecycle
        ; test_case
            "multi-strategy isolation (BTC + HYPE)"
            `Quick
            test_accumulation_multi_strategy_isolation
        ] )
    ; ( "venue"
      , [ test_case
            "round_qty keeps on-lot quantities (lot epsilon)"
            `Quick
            test_venue_round_qty_lot_epsilon
        ] )
    ]
;;
