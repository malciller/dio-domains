open Alcotest
module Sell_orders = Dio_strategies.Strategy_sell_orders

let () = ignore Hyperliquid.Module.Hyperliquid_impl.name

let tol = 1e-9

type sim =
  { st : Dio_strategies.Strategy_api.strategy_state
  ; asset : Dio_strategies.Strategy_api.trading_config
  ; ecfg : Dio_strategies.Strategy_api.exchange_config
  ; symbol : string
  ; mutable true_total : float
  ; mutable true_holds : float
  ; mutable snapshot : float
  ; mutable last_balance_at : float
  ; mutable now : float
  ; mutable next_buy_id : int
  ; mutable next_sell_id : int
  ; mutable active_sells : (string * float) list
  ; mutable placed : float list
  ; mutable max_overage : float
  ; mutable reserve_breach : float
  }

let snapshot_tradeable sim = sim.true_total -. sim.true_holds
let true_safe sim = Float.max 0.0 (sim.true_total -. sim.true_holds -. sim.st.reserved_base)

let drain_orders () =
  let rec go acc =
    match Dio_strategies.Strategy_api.get_pending_orders 100 with
    | [] -> List.rev acc
    | orders -> go (List.rev_append orders acc)
  in
  go []
;;

let make ~symbol ~reserved ~initial_total ~maker_fee ~min_notional =
  Hyperliquid.Instruments_feed.register_test_instrument ~symbol ~sz_decimals:5;
  ignore (drain_orders ());
  let st = Dio_strategies.Strategy_api.get_strategy_state symbol in
  let ecfg = Dio_strategies.Strategy_api.get_exchange_config "hyperliquid" in
  let asset =
    { Dio_strategies.Strategy_api.exchange = "hyperliquid"
    ; symbol
    ; qty = "0.00025"
    ; grid_interval = 0.5
    ; sell_mult = "0.99"
    ; strategy = "Ladder"
    ; maker_fee = Some maker_fee
    ; taker_fee = None
    ; accumulation_buffer = 0.35
    ; base_accumulation = true
    ; sell_levels_persistence = false
    }
  in
  st.exchange_id <- "hyperliquid";
  st.grid_qty <- 0.00025;
  st.maker_fee <- maker_fee;
  st.cached_sell_mult <- 0.99;
  st.cached_ecfg <- ecfg;
  st.cached_qty_increment <-
    Dio_strategies.Strategy_venue.get_qty_increment_val symbol "hyperliquid";
  st.cached_venue_min_qty <- 0.0;
  st.cached_venue_min_notional <- min_notional;
  st.cached_price_increment <- 0.01;
  st.cached_round_price <- (fun p -> Float.round (p *. 100.0) /. 100.0);
  st.reserved_base <- reserved;
  st.staked_base <- 0.0;
  st.accumulated_profit <- 30.0;
  st.profit_since_skim <- -3.0;
  st.position_base <- initial_total;
  st.position_initialized <- true;
  st.position_venue_ts <- 0.0;
  st.position_gross <- initial_total;
  st.balance_uses_gross <- false;
  st.last_seen_asset_balance <- initial_total;
  st.attributed_balance_increase <- 0.0;
  st.buy_credits_since_balance <- [];
  st.credit_anchor <- initial_total;
  st.sell_holds_since_balance <- [];
  st.last_balance_delta <- 0.0;
  st.feed_locked_sell_base <- 0.0;
  st.asset_low <- false;
  st.just_filled_buy <- false;
  st.just_filled_buy_at <- 0.0;
  st.inflight_sell <- false;
  st.inflight_buy <- false;
  st.last_buy_order_id <- None;
  st.last_buy_order_price <- None;
  st.last_buy_fill_price <- None;
  st.last_buy_fill_qty <- None;
  st.last_sell_fill_price <- None;
  st.last_sell_fill_qty <- None;
  st.last_fill_oid <- None;
  st.startup_replay <- false;
  st.persisted_sell_levels <- [];
  st.base_accumulation_enabled <- true;
  st.sell_levels_enabled <- false;
  Sell_orders.clear st.open_sell_orders;
  Hashtbl.clear st.sell_commitments;
  st.sell_commitments_gen <- st.sell_commitments_gen + 1;
  st.sell_commitments_clean <- false;
  st.pending_orders <- [];
  Hashtbl.clear st.amend_cooldowns;
  { st
  ; asset
  ; ecfg
  ; symbol
  ; true_total = initial_total
  ; true_holds = 0.0
  ; snapshot = initial_total
  ; last_balance_at = 0.0
  ; now = 0.0
  ; next_buy_id = 0
  ; next_sell_id = 0
  ; active_sells = []
  ; placed = []
  ; max_overage = 0.0
  ; reserve_breach = 0.0
  }
;;

let record_breach sim =
  let held_after_holds = sim.true_total -. sim.true_holds in
  let breach = sim.st.reserved_base -. held_after_holds in
  if breach > sim.reserve_breach then sim.reserve_breach <- breach
;;

(** Delivers a balance frame; an older [generated_at] is ignored once a newer frame is
    adopted. *)
let balance_msg
  ?(gross = true)
  ?generated_at
  ?value
  ?gross_total
  sim
  ~now
  =
  let gen = Option.value generated_at ~default:now in
  if gen > sim.last_balance_at +. 1e-9
  then (
    sim.now <- now;
    let value = Option.value value ~default:(snapshot_tradeable sim) in
    let gross_total = Option.value gross_total ~default:sim.true_total in
    sim.snapshot <- value;
    sim.last_balance_at <- gen;
    Dio_strategies.Strategy_api.reconcile_position
      ~asset_gross:(fun () -> if gross then Some gross_total else None)
      ~state:sim.st
      ~now
      ~base_balance_age:(Some (Float.max 0.0 (now -. gen)))
      ~asset_balance:value;
    sim.st.last_seen_asset_balance <- value)
;;

let buy_fill sim ~now ~gross_qty ~price =
  sim.now <- now;
  let net =
    if sim.st.maker_fee > 0.0 && String.equal sim.asset.exchange "hyperliquid"
    then gross_qty *. (1.0 -. sim.st.maker_fee)
    else gross_qty
  in
  sim.true_total <- sim.true_total +. net;
  let id = Printf.sprintf "sim_buy_%d" sim.next_buy_id in
  sim.next_buy_id <- sim.next_buy_id + 1;
  Dio_strategies.Strategy_api.Strategy.handle_order_filled
    ~now
    sim.symbol
    id
    Dio_strategies.Strategy_common.Buy
    ~fill_price:price
    ~fill_qty:gross_qty
    None
;;

let remove_nth idx xs =
  let rec go i acc = function
    | [] -> List.rev acc
    | x :: rest ->
      if i = idx then List.rev_append acc rest else go (i + 1) (x :: acc) rest
  in
  go 0 [] xs
;;

let sell_fill ?(index = 0) sim ~now ~price () =
  match sim.active_sells with
  | [] -> None
  | sells ->
    let idx = min (List.length sells - 1) (max 0 index) in
    let id, qty = List.nth sells idx in
    sim.active_sells <- remove_nth idx sells;
    sim.now <- now;
    sim.true_total <- Float.max 0.0 (sim.true_total -. qty);
    sim.true_holds <- Float.max 0.0 (sim.true_holds -. qty);
    Dio_strategies.Strategy_api.Strategy.handle_order_filled
      ~now
      sim.symbol
      id
      Dio_strategies.Strategy_common.Sell
      ~fill_price:price
      ~fill_qty:qty
      None;
    Some qty
;;

(** Runs the real sell leg and acknowledges any emitted order. Returns placed qty. *)
let place_prod sim ~price ?(oracle_halted = false) () =
  let age = Float.max 0.0 (sim.now -. sim.last_balance_at) in
  Dio_strategies.Strategy_api.evaluate_sell_leg
    ~persisted_reconcile:
      (Dio_strategies.Strategy_api.reconcile_persisted_sell_levels ~state:sim.st)
    ~state:sim.st
    ~now:sim.now
    ~asset:sim.asset
    ~bid_price:price
    ~ask_price:(price +. 0.01)
    ~asset_balance:sim.snapshot
    ~buy_attempted:false
    ~oracle_halted
    ~ecfg:sim.ecfg
    ~locked_in_sells:(Sell_orders.sum_qty sim.st.open_sell_orders)
    ~base_balance_age:(Some age);
  let orders = drain_orders () in
  match
    List.find_opt
      (fun (o : Dio_strategies.Strategy_common.strategy_order) ->
        o.operation = Dio_strategies.Strategy_common.Place
        && o.side = Dio_strategies.Strategy_common.Sell
        && String.equal o.symbol sim.symbol)
      orders
  with
  | None -> None
  | Some o ->
    let qty = o.qty in
    let order_price = Option.value o.price ~default:price in
    let safe = true_safe sim in
    let over = qty -. safe in
    if over > sim.max_overage then sim.max_overage <- over;
    let id = Printf.sprintf "sim_sell_%d" sim.next_sell_id in
    sim.next_sell_id <- sim.next_sell_id + 1;
    sim.true_holds <- sim.true_holds +. qty;
    sim.active_sells <- sim.active_sells @ [ id, qty ];
    sim.placed <- qty :: sim.placed;
    record_breach sim;
    (* Venue ack: releases the placement latch, re-keys the commitment, and the feed
       lists the resting order. *)
    Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
      ~now:(sim.now +. 0.001)
      sim.symbol
      id
      Dio_strategies.Strategy_common.Sell
      order_price;
    Sell_orders.push sim.st.open_sell_orders id order_price qty;
    sim.st.feed_locked_sell_base <- Sell_orders.sum_qty sim.st.open_sell_orders;
    Some qty
;;

let check_safe sim =
  check (float tol) "no oversell beyond safe available at placement" 0.0 sim.max_overage;
  check (float tol) "reserved_base never breached" 0.0 sim.reserve_breach
;;

let test_prod_shape () =
  let sim =
    make
      ~symbol:"LAG_PROD/BTC/USDC"
      ~reserved:0.00028027954423869158
      ~initial_total:0.00028958
      ~maker_fee:0.0004
      ~min_notional:10.0
  in
  balance_msg sim ~now:99.0 ~gross:true;
  buy_fill sim ~now:100.0 ~gross_qty:0.00025 ~price:46109.0;
  sim.now <- 100.5;
  let placed = place_prod sim ~price:46340.0 () in
  (match placed with
   | Some q -> check (float tol) "sells the safe available lot" 0.00025 q
   | None -> fail "expected prod-shape sell");
  check_safe sim
;;

let test_burst_gross () =
  let lot = 0.15 in
  let sim =
    make
      ~symbol:"LAG_BURST_G/BTC/USDC"
      ~reserved:0.199
      ~initial_total:0.199
      ~maker_fee:0.0
      ~min_notional:10.0
  in
  balance_msg sim ~now:10.0 ~gross:true;
  let placed = ref [] in
  for i = 0 to 4 do
    let fill_now = 100.0 +. float_of_int i in
    buy_fill sim ~now:fill_now ~gross_qty:lot ~price:(82.0 -. (float_of_int i *. 0.5));
    balance_msg sim ~now:(fill_now +. 0.5) ~gross:true;
    sim.now <- fill_now +. 1.0;
    match place_prod sim ~price:(82.0 -. (float_of_int i *. 0.5)) () with
    | Some q -> placed := q :: !placed
    | None -> ()
  done;
  check (list (float tol)) "each rung places one lot" [ lot; lot; lot; lot; lot ] (List.rev !placed);
  check_safe sim
;;

let test_burst_no_gross_late () =
  let lot = 0.15 in
  let sim =
    make
      ~symbol:"LAG_BURST_NG/BTC/USDC"
      ~reserved:0.199
      ~initial_total:0.199
      ~maker_fee:0.0
      ~min_notional:10.0
  in
  balance_msg sim ~now:10.0 ~gross:false;
  let placed = ref [] in
  (* Buy credits stay pending past the grace window while flat frames arrive. *)
  for i = 0 to 5 do
    let fill_now = 100.0 +. (float_of_int i *. 5.0) in
    buy_fill sim ~now:fill_now ~gross_qty:lot ~price:(82.0 -. (float_of_int i *. 0.5));
    balance_msg sim ~now:(fill_now +. 0.5) ~gross:false;
    sim.now <- fill_now +. 1.0;
    match place_prod sim ~price:(82.0 -. (float_of_int i *. 0.5)) () with
    | Some q -> placed := q :: !placed
    | None -> ()
  done;
  check
    (list (float tol))
    "each rung places one lot across the hold grace window"
    [ lot; lot; lot; lot; lot; lot ]
    (List.rev !placed);
  check_safe sim
;;

let test_stale_outage () =
  let sim =
    make
      ~symbol:"LAG_STALE/BTC/USDC"
      ~reserved:0.00028027954423869158
      ~initial_total:0.00028958
      ~maker_fee:0.0004
      ~min_notional:10.0
  in
  balance_msg sim ~now:10.0 ~gross:true;
  buy_fill sim ~now:11.0 ~gross_qty:0.00025 ~price:46109.0;
  balance_msg sim ~now:11.1 ~gross:true;
  sim.now <- 11.2;
  (match place_prod sim ~price:46340.0 () with
   | Some q -> check (float tol) "initial sell ok" 0.00025 q
   | None -> fail "expected initial sell");
  ignore (sell_fill sim ~now:12.0 ~price:46340.0 ());
  (* 30s stale snapshot: hold grace expired, local ledger stale. *)
  buy_fill sim ~now:42.0 ~gross_qty:0.00025 ~price:46109.0;
  sim.now <- 42.5;
  check
    bool
    "stale balance blocks a new sell"
    true
    (place_prod sim ~price:46340.0 () = None);
  check_safe sim;
  (* A fresh frame re-enables safe-available sizing. *)
  balance_msg sim ~now:43.0 ~gross:true;
  sim.now <- 43.1;
  (match place_prod sim ~price:46340.0 () with
   | Some _ -> ()
   | None -> fail "expected sell after fresh balance");
  check_safe sim
;;

let test_sell_fill_then_buy_lag () =
  let run ~symbol ~gross =
    let sim =
      make
        ~symbol
        ~reserved:0.00028027954423869158
        ~initial_total:0.00028958
        ~maker_fee:0.0004
        ~min_notional:10.0
    in
    balance_msg sim ~now:10.0 ~gross;
    buy_fill sim ~now:11.0 ~gross_qty:0.00025 ~price:46109.0;
    sim.now <- 11.1;
    (match place_prod sim ~price:46340.0 () with
     | Some q -> check (float tol) "first sell" 0.00025 q
     | None -> fail "expected first sell");
    balance_msg sim ~now:11.2 ~gross;
    ignore (sell_fill sim ~now:12.0 ~price:46340.0 ());
    (* New buy fills before the sold base is netted into the balance figure. *)
    buy_fill sim ~now:12.5 ~gross_qty:0.00025 ~price:46000.0;
    sim.now <- 13.0;
    (match place_prod sim ~price:46200.0 () with
     | Some _ -> ()
     | None -> fail "expected follow-up sell despite sell-fill lag");
    check_safe sim
  in
  run ~symbol:"LAG_SELLFILL_G/BTC/USDC" ~gross:true;
  run ~symbol:"LAG_SELLFILL_NG/BTC/USDC" ~gross:false
;;

let test_restart_missed_fill () =
  let reserved = 0.00028027954423869158 in
  let free = 0.000259200456 in
  let sim =
    make
      ~symbol:"LAG_RESTART/BTC/USDC"
      ~reserved
      ~initial_total:(reserved +. free)
      ~maker_fee:0.0004
      ~min_notional:10.0
  in
  (* Restart state: no tracked fill qty; sizing must come from live balance alone. *)
  sim.st.last_buy_fill_price <- Some 46109.0;
  balance_msg sim ~now:20.0 ~gross:true;
  sim.now <- 21.0;
  (match place_prod sim ~price:46340.0 ~oracle_halted:true () with
   | Some q -> check (float tol) "restart sells safe available" 0.00025 q
   | None -> fail "expected restart sell");
  check_safe sim
;;

let lcg_next state =
  state := ((!state * 1103515245) + 12345) land 0x3fffffff;
  !state
;;

let randf state = float_of_int (lcg_next state) /. float_of_int 0x3fffffff

let test_random_lag_matrix () =
  for seed = 1 to 8 do
    let rng = ref (seed * 7919) in
    let reserved = 0.00028027954423869158 in
    let sim =
      make
        ~symbol:(Printf.sprintf "LAG_RAND_%d/BTC/USDC" seed)
        ~reserved
        ~initial_total:0.00028958
        ~maker_fee:0.0004
        ~min_notional:10.0
    in
    balance_msg sim ~now:10.0 ~gross:(randf rng > 0.5);
    let price = ref 46000.0 in
    for step = 0 to 59 do
      price := 45500.0 +. (randf rng *. 1000.0);
      sim.now <- 100.0 +. (float_of_int step *. 0.7) +. (randf rng *. 0.4);
      let roll = randf rng in
      if roll < 0.45
      then (
        let qty = 0.00025 *. (1.0 +. if randf rng < 0.25 then 1.0 else 0.0) in
        buy_fill sim ~now:sim.now ~gross_qty:qty ~price:!price);
      if randf rng < 0.30 && sim.active_sells <> []
      then (
        let idx = int_of_float (randf rng *. float_of_int (List.length sim.active_sells)) in
        ignore (sell_fill ~index:idx sim ~now:(sim.now +. 0.2) ~price:!price ()));
      if randf rng < 0.65
      then (
        let age = if randf rng < 0.15 then 12.0 +. (randf rng *. 20.0) else randf rng *. 4.0 in
        let now = sim.now +. 0.4 in
        balance_msg
          sim
          ~now
          ~gross:(randf rng < 0.5)
          ~generated_at:(now -. age));
      sim.now <- sim.now +. 0.45;
      ignore (place_prod sim ~price:(!price *. 1.005) ());
      if sim.max_overage > tol || sim.reserve_breach > tol
      then
        failf
          "seed %d step %d unsafe: overage=%g breach=%g"
          seed
          step
          sim.max_overage
          sim.reserve_breach
    done;
    check_safe sim
  done
;;

let () =
  Alcotest.run
    "sell sizing lag simulation"
    [ ( "lag"
      , [ Alcotest.test_case "prod fill shape" `Quick test_prod_shape
        ; Alcotest.test_case "burst with gross" `Quick test_burst_gross
        ; Alcotest.test_case "burst without gross across grace" `Quick test_burst_no_gross_late
        ; Alcotest.test_case "stale outage" `Quick test_stale_outage
        ; Alcotest.test_case "sell fill lag then buy" `Quick test_sell_fill_then_buy_lag
        ; Alcotest.test_case "restart / missed fill" `Quick test_restart_missed_fill
        ; Alcotest.test_case "random lag matrix" `Quick test_random_lag_matrix
        ] )
    ]
;;
