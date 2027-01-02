let test_find_registered_symbol () =
  (* No instruments feed is loaded; registration feeds the fallback matcher. *)
  Hyperliquid.Executions_feed.initialize [ "HYPE"; "BTC" ];
  let result1 = Hyperliquid.Executions_feed.find_registered_symbol "HYPE" in
  Alcotest.(check (option string)) "Direct match" (Some "HYPE") result1;
  let result2 = Hyperliquid.Executions_feed.find_registered_symbol "BTC" in
  Alcotest.(check (option string)) "Direct match" (Some "BTC") result2;
  let result3 = Hyperliquid.Executions_feed.find_registered_symbol "UNKNOWN" in
  Alcotest.(check (option string)) "No match" None result3
;;

let test_inject_order () =
  Hyperliquid.Executions_feed.initialize [ "HYPE" ];
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"HYPE"
    ~order_id:"order123"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:1.5
    ~price:100.0
    ~user_ref:42
    ~cl_ord_id:"client123"
    ();
  let order_opt = Hyperliquid.Executions_feed.get_open_order "HYPE" "order123" in
  match order_opt with
  | Some o ->
    Alcotest.(check string) "symbol" "HYPE" o.symbol;
    Alcotest.(check (float 0.000001)) "qty" 1.5 o.order_qty;
    Alcotest.(check (option (float 0.000001))) "price" (Some 100.0) o.limit_price;
    Alcotest.(check (option int)) "user_ref" (Some 42) o.order_userref;
    Alcotest.(check (option string)) "cl_ord_id" (Some "client123") o.cl_ord_id
  | None -> Alcotest.fail "Order not injected"
;;

let test_find_order_by_cloid () =
  Hyperliquid.Executions_feed.initialize [ "CLOIDX" ];
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"CLOIDX"
    ~order_id:"cloid-order"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:1.0
    ~price:100.0
    ~cl_ord_id:"0xABC"
    ();
  (match Hyperliquid.Executions_feed.find_order_by_cloid "0xabc" with
   | Some o -> Alcotest.(check string) "order id" "cloid-order" o.order_id
   | None -> Alcotest.fail "order not found by cloid");
  Alcotest.(check (option string))
    "unknown cloid"
    None
    (Option.map
       (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id)
       (Hyperliquid.Executions_feed.find_order_by_cloid "0xdef"))
;;

let test_process_order_updates () =
  Hyperliquid.Executions_feed.initialize [ "HYPE" ];
  let json =
    `List
      [ `Assoc
          [ ( "order"
            , `Assoc
                [ "coin", `String "HYPE"
                ; "oid", `Int 999
                ; "status", `String "open"
                ; "side", `String "B"
                ; "limitPx", `String "150.0"
                ; "sz", `String "2.0"
                ; "cloid", `String "client999"
                ] )
          ; "status", `String "open"
          ]
      ]
  in
  Hyperliquid.Executions_feed.process_order_updates json;
  let order_opt = Hyperliquid.Executions_feed.get_open_order "HYPE" "999" in
  match order_opt with
  | Some o ->
    Alcotest.(check string) "symbol" "HYPE" o.symbol;
    Alcotest.(check (float 0.000001)) "qty" 2.0 o.order_qty;
    Alcotest.(check (option string)) "cl_ord_id" (Some "client999") o.cl_ord_id
  | None -> Alcotest.fail "Order update not processed"
;;

let test_get_open_orders () =
  Hyperliquid.Executions_feed.initialize [ "TESTORDERS" ];
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"TESTORDERS"
    ~order_id:"ord_a"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:1.0
    ~price:100.0
    ~user_ref:1
    ~cl_ord_id:"cl_a"
    ();
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"TESTORDERS"
    ~order_id:"ord_b"
    ~side:Hyperliquid.Executions_feed.Sell
    ~qty:2.0
    ~price:200.0
    ~user_ref:2
    ~cl_ord_id:"cl_b"
    ();
  let orders = Hyperliquid.Executions_feed.get_open_orders "TESTORDERS" in
  Alcotest.(check bool) "at least 2 orders" true (List.length orders >= 2);
  let has_a =
    List.exists
      (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id = "ord_a")
      orders
  in
  let has_b =
    List.exists
      (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id = "ord_b")
      orders
  in
  Alcotest.(check bool) "has ord_a" true has_a;
  Alcotest.(check bool) "has ord_b" true has_b
;;

let test_process_order_terminal_status () =
  Hyperliquid.Executions_feed.initialize [ "TESTTERM" ];
  let json_open =
    `List
      [ `Assoc
          [ ( "order"
            , `Assoc
                [ "coin", `String "TESTTERM"
                ; "oid", `Int 5555
                ; "status", `String "open"
                ; "side", `String "B"
                ; "limitPx", `String "100.0"
                ; "sz", `String "1.0"
                ; "cloid", `Null
                ] )
          ; "status", `String "open"
          ]
      ]
  in
  Hyperliquid.Executions_feed.process_order_updates json_open;
  let order_open = Hyperliquid.Executions_feed.get_open_order "TESTTERM" "5555" in
  Alcotest.(check bool) "order exists" true (Option.is_some order_open);
  let json_cancel =
    `List
      [ `Assoc
          [ ( "order"
            , `Assoc
                [ "coin", `String "TESTTERM"
                ; "oid", `Int 5555
                ; "status", `String "canceled"
                ; "side", `String "B"
                ; "limitPx", `String "100.0"
                ; "sz", `String "1.0"
                ; "cloid", `Null
                ] )
          ; "status", `String "canceled"
          ]
      ]
  in
  Hyperliquid.Executions_feed.process_order_updates json_cancel;
  let order_gone = Hyperliquid.Executions_feed.get_open_order "TESTTERM" "5555" in
  Alcotest.(check bool) "order removed" true (Option.is_none order_gone)
;;

let test_find_order_everywhere () =
  Hyperliquid.Executions_feed.initialize [ "TESTFIND" ];
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"TESTFIND"
    ~order_id:"findme_123"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:0.5
    ~price:50.0
    ~user_ref:99
    ~cl_ord_id:"cl_find"
    ();
  let result = Hyperliquid.Executions_feed.find_order_everywhere "findme_123" in
  Alcotest.(check bool) "found" true (Option.is_some result);
  (match result with
   | Some o -> Alcotest.(check string) "symbol" "TESTFIND" o.symbol
   | None -> Alcotest.fail "unreachable");
  let missing = Hyperliquid.Executions_feed.find_order_everywhere "nonexistent_999" in
  Alcotest.(check bool) "not found" true (Option.is_none missing)
;;

let test_get_all_symbols () =
  Hyperliquid.Executions_feed.initialize [ "SYM_A"; "SYM_B" ];
  let symbols = Hyperliquid.Executions_feed.get_all_symbols () in
  let has_a = List.mem "SYM_A" symbols in
  let has_b = List.mem "SYM_B" symbols in
  Alcotest.(check bool) "has SYM_A" true has_a;
  Alcotest.(check bool) "has SYM_B" true has_b
;;

let test_perp_orders_classified () =
  Hyperliquid.Executions_feed.initialize [ "PERPT"; "PERPT/USDC" ];
  (* A perp placement is injected under the bare coin. *)
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"PERPT"
    ~order_id:"perp_live"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:1.0
    ~price:95.0
    ();
  (* Spot orders on the same asset must not be reported as perp. *)
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"PERPT/USDC"
    ~order_id:"spot_live"
    ~side:Hyperliquid.Executions_feed.Sell
    ~qty:1.0
    ~price:120.0
    ();
  (* The startup snapshot keys perp orders by the registered spot pair; the venue coin is
     still what classifies them. It also sweeps orders it did not see, so the injected
     checks run first. *)
  let ids_of orders =
    List.map (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id) orders
  in
  let perp_before = Hyperliquid.Executions_feed.get_perp_open_orders ~coin:"PERPT" in
  Alcotest.(check bool)
    "injected perp order present"
    true
    (List.mem "perp_live" (ids_of perp_before));
  (match
     List.find_opt
       (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id = "perp_live")
       (Hyperliquid.Executions_feed.get_open_orders "PERPT/USDC")
   with
   | Some o ->
     Alcotest.(check bool)
       "perp order labelled perp"
       true
       (o.market = Dio_exchange.Exchange_intf.Types.Perp)
   | None -> Alcotest.fail "expected the injected perp order");
  (match
     List.find_opt
       (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id = "spot_live")
       (Hyperliquid.Executions_feed.get_open_orders "PERPT/USDC")
   with
   | Some o ->
     Alcotest.(check bool)
       "spot order labelled spot"
       true
       (o.market = Dio_exchange.Exchange_intf.Types.Spot)
   | None -> Alcotest.fail "expected the injected spot order");
  (* The execution events carry the same label, so a domain can route by market even when
     the id -> carry registry is empty. *)
  let events = Hyperliquid.Executions_feed.read_execution_events "PERPT/USDC" 0 in
  let market_of id =
    List.find_map
      (fun (e : Hyperliquid.Executions_feed.execution_event) ->
        if String.equal e.order_id id then Some e.market else None)
      events
  in
  Alcotest.(check (option bool))
    "perp execution event labelled perp"
    (Some true)
    (Option.map
       (fun m -> m = Dio_exchange.Exchange_intf.Types.Perp)
       (market_of "perp_live"));
  Alcotest.(check (option bool))
    "spot execution event labelled spot"
    (Some true)
    (Option.map
       (fun m -> m = Dio_exchange.Exchange_intf.Types.Spot)
       (market_of "spot_live"));
  Alcotest.(check bool)
    "spot order excluded"
    false
    (List.mem "spot_live" (ids_of perp_before));
  Hyperliquid.Executions_feed.inject_open_orders
    (`List
      [ `Assoc
          [ "coin", `String "PERPT"
          ; "oid", `Int 4242
          ; "side", `String "B"
          ; "limitPx", `String "90.0"
          ; "origSz", `String "2.0"
          ; "timestamp", `Int 1_000_000
          ]
      ]);
  let perp = Hyperliquid.Executions_feed.get_perp_open_orders ~coin:"PERPT" in
  let ids = ids_of perp in
  Alcotest.(check int) "snapshot perp order returned" 1 (List.length perp);
  Alcotest.(check bool) "snapshot perp order present" true (List.mem "4242" ids);
  Alcotest.(check bool)
    "spot order excluded after snapshot"
    false
    (List.mem "spot_live" ids);
  (* The venue stores this perp order under the spot pair. The raw pair view sees it; the
     spot-only view used by the grid must not. This is the duplicate-buy regression. *)
  let raw_pair = ids_of (Hyperliquid.Executions_feed.get_open_orders "PERPT/USDC") in
  Alcotest.(check bool) "raw pair sees the perp order" true (List.mem "4242" raw_pair);
  let spot_pair =
    ids_of (Hyperliquid.Executions_feed.get_spot_open_orders "PERPT/USDC")
  in
  Alcotest.(check bool)
    "spot pair excludes the perp order"
    false
    (List.mem "4242" spot_pair);
  let folded = ref [] in
  Hyperliquid.Executions_feed.fold_spot_open_orders
    "PERPT/USDC"
    ~init:()
    ~f:(fun () (o : Hyperliquid.Executions_feed.open_order) ->
      folded := o.order_id :: !folded);
  Alcotest.(check bool)
    "spot fold excludes the perp order"
    false
    (List.mem "4242" !folded);
  let changes, _ =
    Hyperliquid.Executions_feed.drain_open_order_changes ~symbol:"PERPT/USDC"
  in
  Alcotest.(check bool)
    "spot delta excludes the perp order"
    false
    (List.exists (fun (id, _) -> String.equal id "4242") changes)
;;

(* The spot view reads a published membership snapshot, not the classification index
   itself. Make sure a reclassification (forget) is reflected: a stale snapshot would keep
   hiding a real spot order after the perp position retired it. *)
let test_perp_classification_snapshot_updates () =
  Hyperliquid.Executions_feed.initialize [ "SNAPX"; "SNAPX/USDC" ];
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"SNAPX/USDC"
    ~order_id:"snap-1"
    ~side:Hyperliquid.Executions_feed.Sell
    ~qty:1.0
    ~price:100.0
    ();
  let spot_ids () =
    List.map
      (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id)
      (Hyperliquid.Executions_feed.get_spot_open_orders "SNAPX/USDC")
  in
  Alcotest.(check bool) "initially a spot order" true (List.mem "snap-1" (spot_ids ()));
  Hyperliquid.Executions_feed.note_perp_order ~order_id:"snap-1" ~coin:"SNAPX";
  Alcotest.(check bool)
    "classified perp is hidden from spot"
    false
    (List.mem "snap-1" (spot_ids ()));
  Hyperliquid.Executions_feed.forget_perp_order "snap-1";
  Alcotest.(check bool)
    "retired classification restores spot view"
    true
    (List.mem "snap-1" (spot_ids ()))
;;

let test_amend_replacement_visible () =
  Hyperliquid.Executions_feed.initialize [ "AMENDX/USDC" ];
  let ids_of orders =
    List.map (fun (o : Hyperliquid.Executions_feed.open_order) -> o.order_id) orders
  in
  (* A resting take-profit is injected with its perp coin, as [place_order] does on ack.
     It must be filed under the registered spot pair, the store the owning domain reads.
     Filing it under the bare coin hides every fill from the overlay. *)
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"AMENDX"
    ~order_id:"tp_old"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:2.0
    ~price:100.0
    ~user_ref:3
    ();
  Alcotest.(check (option string))
    "perp order is filed under the registered pair"
    (Some "AMENDX/USDC")
    (Hyperliquid.Executions_feed.order_store_symbol ~order_id:"tp_old");
  Alcotest.(check bool)
    "old order visible before the amend"
    true
    (List.mem
       "tp_old"
       (ids_of (Hyperliquid.Executions_feed.get_perp_open_orders ~coin:"AMENDX")));
  (* Hyperliquid's modify retires the old oid and creates a new one. [amend_order] must
     retire the old oid and inject the replacement, otherwise [order.replace]'s
     open-orders scan comes back empty and places a duplicate reduce-only order. *)
  Hyperliquid.Executions_feed.remove_open_order ~symbol:"AMENDX/USDC" ~order_id:"tp_old";
  Hyperliquid.Executions_feed.inject_order
    ~symbol:"AMENDX"
    ~order_id:"tp_new"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:2.0
    ~price:105.0
    ~user_ref:3
    ();
  let perp = Hyperliquid.Executions_feed.get_perp_open_orders ~coin:"AMENDX" in
  let ids = ids_of perp in
  Alcotest.(check int) "exactly one live perp order" 1 (List.length perp);
  Alcotest.(check bool) "replacement visible" true (List.mem "tp_new" ids);
  Alcotest.(check bool) "retired order gone" false (List.mem "tp_old" ids);
  match Hyperliquid.Executions_feed.get_open_order "AMENDX/USDC" "tp_new" with
  | Some (o : Hyperliquid.Executions_feed.open_order) ->
    Alcotest.(check (float 0.000001))
      "replacement carries the new price"
      105.0
      (Option.value o.limit_price ~default:0.0)
  | None -> Alcotest.fail "replacement order missing from the pair store"
;;

let test_fill_intent_close_short () =
  Hyperliquid.Executions_feed.initialize [ "HYPE/USDC" ];
  let tid = 987_654_321 in
  let now_ms = int_of_float (Unix.gettimeofday () *. 1000.0) in
  let json =
    `Assoc
      [ "channel", `String "userFills"
      ; ( "data"
        , `Assoc
            [ ( "fills"
              , `List
                  [ `Assoc
                      [ "coin", `String "HYPE"
                      ; "oid", `Int 999_001
                      ; "px", `String "77.83"
                      ; "sz", `String "0.52"
                      ; "side", `String "B"
                      ; "time", `Int now_ms
                      ; "dir", `String "Close Short"
                      ; "closedPnl", `String "0.42"
                      ; "fee", `String "0.01"
                      ; "tid", `Int tid
                      ]
                  ] )
            ] )
      ]
  in
  Hyperliquid.Executions_feed.process_market_data json;
  let fills = Concurrency.Fill_event_bus.get_recent_fills () in
  match
    List.find_opt
      (fun (f : Concurrency.Fill_event_bus.fill_event) -> f.order_id = "999001")
      fills
  with
  | None -> Alcotest.fail "fill event not published"
  | Some f ->
    Alcotest.(check string) "market is perp" "perp" f.market;
    (* The venue's own [fee] is authoritative: it already includes the user's tier and any
       builder-dex deployer fee, which the local rate estimate got wrong. *)
    Alcotest.(check (float 0.000001)) "venue fee is published" 0.01 f.fee;
    Alcotest.(check string) "intent is close_short" "close_short" f.intent;
    Alcotest.(check string) "strategy is carry" "carry" f.strategy;
    (match f.realized_pnl with
     | Some p -> Alcotest.(check (float 0.000001)) "closed PnL" 0.42 p
     | None -> Alcotest.fail "expected realized PnL");
    (match f.note with
     | Some n -> Alcotest.(check string) "direction note" "Close Short" n
     | None -> Alcotest.fail "expected direction note")
;;

let test_fill_intent_liquidation_owner () =
  let classify = Hyperliquid.Executions_feed.classify_fill_intent in
  let liq user =
    Some
      (`Assoc
        [ "liquidatedUser", `String user
        ; "markPx", `String "77063.0"
        ; "method", `String "market"
        ])
  in
  Alcotest.(check string)
    "counterparty liquidation keeps the direction"
    "close_short"
    (classify
       ~own_account:"0xabc"
       ~liquidation:(liq "0xdef")
       ~dir:"Close Short"
       ~market:"perp"
       ~side_str:"buy");
  Alcotest.(check string)
    "own liquidation is flagged"
    "liquidation"
    (classify
       ~own_account:"0xAbC"
       ~liquidation:(liq "0xABC")
       ~dir:"Close Short"
       ~market:"perp"
       ~side_str:"buy");
  Alcotest.(check string)
    "no liquidation object uses direction"
    "close_short"
    (classify
       ~own_account:"0xabc"
       ~liquidation:None
       ~dir:"Close Short"
       ~market:"perp"
       ~side_str:"buy");
  Alcotest.(check string)
    "unknown account is never a self-liquidation"
    "close_short"
    (classify
       ~own_account:""
       ~liquidation:(liq "0xabc")
       ~dir:"Close Short"
       ~market:"perp"
       ~side_str:"buy")
;;

let test_spot_fill_has_no_realized_pnl () =
  (* Hyperliquid reports [closedPnl] on spot fills too, but our spot basis is a
     reconstructed average cost, so the venue number does not reconcile. Spot PnL stays
     off the fill; perps keep the venue's number. *)
  let coin = "PURR/USDC" in
  Hyperliquid.Executions_feed.initialize [ coin ];
  let tid = 987_654_322 in
  let now_ms = int_of_float (Unix.gettimeofday () *. 1000.0) in
  let json =
    `Assoc
      [ "channel", `String "userFills"
      ; ( "data"
        , `Assoc
            [ ( "fills"
              , `List
                  [ `Assoc
                      [ "coin", `String coin
                      ; "oid", `Int 999_002
                      ; "px", `String "0.21"
                      ; "sz", `String "100.0"
                      ; "side", `String "A"
                      ; "time", `Int now_ms
                      ; "dir", `String "Sell"
                      ; "closedPnl", `String "3.5"
                      ; "fee", `String "0.01"
                      ; "tid", `Int tid
                      ]
                  ] )
            ] )
      ]
  in
  Hyperliquid.Executions_feed.process_market_data json;
  let fills = Concurrency.Fill_event_bus.get_recent_fills () in
  match
    List.find_opt
      (fun (f : Concurrency.Fill_event_bus.fill_event) -> f.order_id = "999002")
      fills
  with
  | None -> Alcotest.fail "spot fill not published"
  | Some f ->
    Alcotest.(check string) "market is spot" "spot" f.market;
    Alcotest.(check bool) "spot PnL is not reported" true (f.realized_pnl = None)
;;

let test_open_orders_snapshot_does_not_cancel_newer_local_order () =
  (* A resync snapshot can predate a placement; absence must not cancel an order injected
     after the request. *)
  let symbol = "RACESNAP/USDC" in
  Hyperliquid.Executions_feed.initialize [ symbol ];
  Hyperliquid.Executions_feed.inject_order
    ~symbol
    ~order_id:"raced-1"
    ~side:Hyperliquid.Executions_feed.Buy
    ~qty:1.0
    ~price:100.0
    ();
  let injected_at =
    match Hyperliquid.Executions_feed.get_open_order symbol "raced-1" with
    | Some o -> o.last_updated
    | None -> Alcotest.fail "order not injected"
  in
  Hyperliquid.Executions_feed.inject_open_orders
    ~requested_at:(injected_at -. 1.0)
    (`List []);
  Alcotest.(check bool)
    "an order placed after the snapshot request survives the reconcile"
    true
    (Option.is_some (Hyperliquid.Executions_feed.get_open_order symbol "raced-1"));
  let later = injected_at +. 1.0 in
  Hyperliquid.Executions_feed.inject_open_orders ~requested_at:later (`List []);
  Alcotest.(check bool)
    "a later snapshot retires the order"
    false
    (Option.is_some (Hyperliquid.Executions_feed.get_open_order symbol "raced-1"))
;;

let user_fill_json ~coin ~oid ~tid ~time_ms ~px ~sz =
  `Assoc
    [ "coin", `String coin
    ; "oid", `Int oid
    ; "px", `String px
    ; "sz", `String sz
    ; "side", `String "B"
    ; "time", `Int time_ms
    ; "dir", `String "Close Short"
    ; "closedPnl", `String "0.42"
    ; "fee", `String "0.01"
    ; "tid", `Int tid
    ]
;;

let user_fills fills =
  `Assoc
    [ "channel", `String "userFills"
    ; "data", `Assoc [ "fills", `List fills ]
    ]
;;

let user_fill ~coin ~oid ~tid ~time_ms ~px ~sz =
  user_fills [ user_fill_json ~coin ~oid ~tid ~time_ms ~px ~sz ]
;;

let test_replayed_tid_survives_cleanup () =
  let symbol = "REPLAYQ/USDC" in
  Hyperliquid.Executions_feed.initialize [ symbol ];
  let now_ms = int_of_float (Unix.gettimeofday () *. 1000.0) in
  let payload = user_fill ~coin:symbol ~oid:910_001 ~tid:910_001 ~time_ms:now_ms ~px:"100.0" ~sz:"1.0" in
  Hyperliquid.Executions_feed.process_market_data payload;
  let pos = Hyperliquid.Executions_feed.get_current_position symbol in
  Alcotest.(check bool) "initial fill recorded" true (pos > 0);
  (* A reconnect snapshot arrives long after the dedup entry was first stored. The tid
     must still be remembered or the old fill is replayed into the strategy ring. *)
  Hyperliquid.Executions_feed.cleanup_stale_orders
    ~now:(Unix.gettimeofday () +. 3600.0)
    ();
  Hyperliquid.Executions_feed.process_market_data payload;
  Alcotest.(check int)
    "cleanup does not forget processed fill"
    pos
    (Hyperliquid.Executions_feed.get_current_position symbol)
;;

let test_processed_tid_covers_snapshot_window () =
  let symbol = "REPLAYW/USDC" in
  Hyperliquid.Executions_feed.initialize [ symbol ];
  let base_ms = int_of_float ((Unix.gettimeofday () -. 3600.0) *. 1000.0) in
  for i = 0 to 299 do
    Hyperliquid.Executions_feed.process_market_data
      (user_fill
         ~coin:symbol
         ~oid:(920_000 + i)
         ~tid:(920_000 + i)
         ~time_ms:(base_ms + i)
         ~px:"100.0"
         ~sz:"1.0")
  done;
  let pos = Hyperliquid.Executions_feed.get_current_position symbol in
  Hyperliquid.Executions_feed.process_market_data
    (user_fill
       ~coin:symbol
       ~oid:920_000
       ~tid:920_000
       ~time_ms:base_ms
       ~px:"100.0"
       ~sz:"1.0");
  Alcotest.(check int)
    "old fill remains deduplicated beyond the old 256-entry cap"
    pos
    (Hyperliquid.Executions_feed.get_current_position symbol)
;;

let test_processed_tid_evicts_oldest_venue_time () =
  let symbol = "REPLAYE/USDC" in
  Hyperliquid.Executions_feed.initialize [ symbol ];
  let count = 4097 in
  let base_ms = int_of_float ((Unix.gettimeofday () -. 3600.0) *. 1000.0) in
  (* Newest-first, as a reconnect snapshot delivers fills. *)
  let fills =
    List.init count (fun i ->
      let n = count - 1 - i in
      user_fill_json
        ~coin:symbol
        ~oid:(930_000 + n)
        ~tid:(930_000 + n)
        ~time_ms:(base_ms + n)
        ~px:"100.0"
        ~sz:"1.0")
  in
  Hyperliquid.Executions_feed.process_market_data (user_fills fills);
  let pos = Hyperliquid.Executions_feed.get_current_position symbol in
  Hyperliquid.Executions_feed.process_market_data
    (user_fill
       ~coin:symbol
       ~oid:934_096
       ~tid:934_096
       ~time_ms:(base_ms + 4096)
       ~px:"100.0"
       ~sz:"1.0");
  Alcotest.(check int)
    "newest tid retained"
    pos
    (Hyperliquid.Executions_feed.get_current_position symbol);
  Hyperliquid.Executions_feed.process_market_data
    (user_fill
       ~coin:symbol
       ~oid:930_000
       ~tid:930_000
       ~time_ms:base_ms
       ~px:"100.0"
       ~sz:"1.0");
  Alcotest.(check bool)
    "oldest tid evicted"
    true
    (Hyperliquid.Executions_feed.get_current_position symbol > pos)
;;

let () =
  Alcotest.run
    "Hyperliquid Executions Feed"
    [ ( "symbols"
      , [ Alcotest.test_case "find_registered_symbol" `Quick test_find_registered_symbol
        ; Alcotest.test_case "get_all_symbols" `Quick test_get_all_symbols
        ] )
    ; ( "orders"
      , [ Alcotest.test_case "inject_order" `Quick test_inject_order
        ; Alcotest.test_case "find_order_by_cloid" `Quick test_find_order_by_cloid
        ; Alcotest.test_case "process_order_updates" `Quick test_process_order_updates
        ; Alcotest.test_case "get_open_orders" `Quick test_get_open_orders
        ; Alcotest.test_case
            "terminal status removes order"
            `Quick
            test_process_order_terminal_status
        ; Alcotest.test_case "find_order_everywhere" `Quick test_find_order_everywhere
        ; Alcotest.test_case "perp orders classified" `Quick test_perp_orders_classified
        ; Alcotest.test_case
            "perp classification snapshot updates"
            `Quick
            test_perp_classification_snapshot_updates
        ; Alcotest.test_case
            "amend replacement is visible"
            `Quick
            test_amend_replacement_visible
        ; Alcotest.test_case
            "snapshot does not cancel a newer local order"
            `Quick
            test_open_orders_snapshot_does_not_cancel_newer_local_order
        ; Alcotest.test_case
            "fill intent: close short"
            `Quick
            test_fill_intent_close_short
        ; Alcotest.test_case
            "fill intent: liquidation owner"
            `Quick
            test_fill_intent_liquidation_owner
        ; Alcotest.test_case
            "spot fill reports no PnL"
            `Quick
            test_spot_fill_has_no_realized_pnl
        ; Alcotest.test_case
            "replayed tid survives reconnect cleanup"
            `Quick
            test_replayed_tid_survives_cleanup
        ; Alcotest.test_case
            "processed tids cover the snapshot window"
            `Quick
            test_processed_tid_covers_snapshot_window
        ; Alcotest.test_case
            "processed tid eviction drops oldest venue time"
            `Quick
            test_processed_tid_evicts_oldest_venue_time
        ] )
    ]
;;
