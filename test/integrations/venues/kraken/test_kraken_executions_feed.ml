let test_exec_type_conversions () =
  (* exec_type string conversions. *)
  let test_cases =
    [ Kraken.Kraken_executions_feed.PendingNew, "pending_new"
    ; Kraken.Kraken_executions_feed.New, "new"
    ; Kraken.Kraken_executions_feed.Trade, "trade"
    ; Kraken.Kraken_executions_feed.PartiallyFilled, "partially_filled"
    ; Kraken.Kraken_executions_feed.Filled, "filled"
    ; Kraken.Kraken_executions_feed.Canceled, "canceled"
    ; Kraken.Kraken_executions_feed.Expired, "expired"
    ; Kraken.Kraken_executions_feed.Amended, "amended"
    ; Kraken.Kraken_executions_feed.Restated, "restated"
    ; Kraken.Kraken_executions_feed.Rejected, "rejected"
    ; Kraken.Kraken_executions_feed.Unknown "custom", "custom"
    ]
  in
  List.iter
    (fun (exec_type, expected_str) ->
      let str = Kraken.Kraken_executions_feed.string_of_exec_type exec_type in
      let back_to_type = Kraken.Kraken_executions_feed.exec_type_of_string str in
      Alcotest.(check string)
        (Printf.sprintf "exec_type to string: %s" expected_str)
        expected_str
        str;
      Alcotest.(check bool)
        (Printf.sprintf "exec_type round-trip: %s" expected_str)
        true
        (back_to_type = exec_type))
    test_cases
;;

let test_side_conversions () =
  (* side string conversions. *)
  let buy_str =
    Kraken.Kraken_executions_feed.string_of_side Kraken.Kraken_executions_feed.Buy
  in
  let sell_str =
    Kraken.Kraken_executions_feed.string_of_side Kraken.Kraken_executions_feed.Sell
  in
  let buy_back = Kraken.Kraken_executions_feed.side_of_string "buy" in
  let sell_back = Kraken.Kraken_executions_feed.side_of_string "sell" in
  let invalid_side = Kraken.Kraken_executions_feed.side_of_string "invalid" in
  Alcotest.(check string) "buy side to string" "buy" buy_str;
  Alcotest.(check string) "sell side to string" "sell" sell_str;
  Alcotest.(check bool)
    "buy string to side"
    true
    (buy_back = Kraken.Kraken_executions_feed.Buy);
  Alcotest.(check bool)
    "sell string to side"
    true
    (sell_back = Kraken.Kraken_executions_feed.Sell);
  Alcotest.(check bool)
    "invalid side defaults to buy"
    true
    (invalid_side = Kraken.Kraken_executions_feed.Buy)
;;

let test_order_status_conversions () =
  (* order_status string conversions. *)
  let test_cases =
    [ Kraken.Kraken_executions_feed.PendingNewStatus, "pending_new"
    ; Kraken.Kraken_executions_feed.NewStatus, "new"
    ; Kraken.Kraken_executions_feed.PartiallyFilledStatus, "partially_filled"
    ; Kraken.Kraken_executions_feed.FilledStatus, "filled"
    ; Kraken.Kraken_executions_feed.CanceledStatus, "canceled"
    ; Kraken.Kraken_executions_feed.ExpiredStatus, "expired"
    ; Kraken.Kraken_executions_feed.RejectedStatus, "rejected"
    ; Kraken.Kraken_executions_feed.UnknownStatus "custom", "custom"
    ]
  in
  List.iter
    (fun (status, expected_str) ->
      let str = Kraken.Kraken_executions_feed.string_of_order_status status in
      let back_to_status = Kraken.Kraken_executions_feed.order_status_of_string str in
      Alcotest.(check string)
        (Printf.sprintf "order_status to string: %s" expected_str)
        expected_str
        str;
      Alcotest.(check bool)
        (Printf.sprintf "order_status round-trip: %s" expected_str)
        true
        (back_to_status = status))
    test_cases
;;

let test_ring_buffer_operations () =
  (* RingBuffer create/write/read. *)
  let buffer = Kraken.Kraken_executions_feed.RingBuffer.create 4 in
  let initial_data = Kraken.Kraken_executions_feed.RingBuffer.read_latest buffer in
  Alcotest.(check (option int)) "initial buffer state is empty" None initial_data;
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 42;
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 123;
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 999;
  let data_after_writes = Kraken.Kraken_executions_feed.RingBuffer.read_all buffer in
  Alcotest.(check int) "buffer length after 3 writes" 3 (List.length data_after_writes);
  Alcotest.(check bool) "buffer contains 42" true (List.mem 42 data_after_writes);
  Alcotest.(check bool) "buffer contains 123" true (List.mem 123 data_after_writes);
  Alcotest.(check bool) "buffer contains 999" true (List.mem 999 data_after_writes);
  (* Wrap-around overwrites oldest. *)
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 555;
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 777;
  let data_after_wrap = Kraken.Kraken_executions_feed.RingBuffer.read_all buffer in
  Alcotest.(check int) "buffer length after wrap-around" 4 (List.length data_after_wrap);
  Alcotest.(check bool)
    "buffer still contains 123 after wrap"
    true
    (List.mem 123 data_after_wrap);
  Alcotest.(check bool)
    "buffer still contains 999 after wrap"
    true
    (List.mem 999 data_after_wrap);
  Alcotest.(check bool) "buffer contains new 555" true (List.mem 555 data_after_wrap);
  Alcotest.(check bool) "buffer contains new 777" true (List.mem 777 data_after_wrap);
  Alcotest.(check bool)
    "buffer no longer contains overwritten 42"
    false
    (List.mem 42 data_after_wrap)
;;

let test_execution_event_structure () =
  (* execution_event record. *)
  let test_event =
    { Kraken.Kraken_executions_feed.order_id = "order123"
    ; symbol = "BTC/USD"
    ; exec_type = Kraken.Kraken_executions_feed.New
    ; order_status = Kraken.Kraken_executions_feed.NewStatus
    ; side = Kraken.Kraken_executions_feed.Buy
    ; order_qty = 1.5
    ; cum_qty = 0.0
    ; cum_cost = 0.0
    ; avg_price = 0.0
    ; limit_price = Some 45000.0
    ; last_qty = None
    ; last_price = None
    ; fee = None
    ; is_maker = None
    ; trade_id = None
    ; order_userref = Some 1
    ; cl_ord_id = None
    ; timestamp = Unix.time ()
    ; venue_time = 0.0
    }
  in
  Alcotest.(check string) "execution event order_id" "order123" test_event.order_id;
  Alcotest.(check string) "execution event symbol" "BTC/USD" test_event.symbol;
  Alcotest.(check bool)
    "execution event exec_type"
    true
    (test_event.exec_type = Kraken.Kraken_executions_feed.New);
  Alcotest.(check bool)
    "execution event order_status"
    true
    (test_event.order_status = Kraken.Kraken_executions_feed.NewStatus);
  Alcotest.(check bool)
    "execution event side"
    true
    (test_event.side = Kraken.Kraken_executions_feed.Buy);
  Alcotest.(check (float 0.1)) "execution event order_qty" 1.5 test_event.order_qty;
  Alcotest.(check (float 0.1)) "execution event cum_qty" 0.0 test_event.cum_qty;
  Alcotest.(check (float 0.1)) "execution event cum_cost" 0.0 test_event.cum_cost;
  Alcotest.(check (float 0.1)) "execution event avg_price" 0.0 test_event.avg_price;
  Alcotest.(check (option (float 0.1)))
    "execution event limit_price"
    (Some 45000.0)
    test_event.limit_price;
  Alcotest.(check bool)
    "execution event last_qty is none"
    true
    (Option.is_none test_event.last_qty);
  Alcotest.(check bool)
    "execution event last_price is none"
    true
    (Option.is_none test_event.last_price);
  Alcotest.(check bool) "execution event fee is none" true (Option.is_none test_event.fee);
  Alcotest.(check bool)
    "execution event trade_id is none"
    true
    (Option.is_none test_event.trade_id);
  Alcotest.(check (option int))
    "execution event order_userref"
    (Some 1)
    test_event.order_userref;
  Alcotest.(check bool)
    "execution event timestamp is positive"
    true
    (test_event.timestamp > 0.0)
;;

let test_open_order_structure () =
  (* open_order record. *)
  let test_order =
    { Kraken.Kraken_executions_feed.order_id = "open123"
    ; symbol = "ETH/USD"
    ; side = Kraken.Kraken_executions_feed.Sell
    ; order_qty = 10.0
    ; cum_qty = 3.0
    ; remaining_qty = 7.0
    ; limit_price = Some 3000.0
    ; avg_price = 2995.0
    ; cum_cost = 8985.0
    ; order_status = Kraken.Kraken_executions_feed.PartiallyFilledStatus
    ; order_userref = Some 67890
    ; cl_ord_id = None
    ; last_updated = Unix.time ()
    }
  in
  Alcotest.(check string) "open order order_id" "open123" test_order.order_id;
  Alcotest.(check string) "open order symbol" "ETH/USD" test_order.symbol;
  Alcotest.(check bool)
    "open order side"
    true
    (test_order.side = Kraken.Kraken_executions_feed.Sell);
  Alcotest.(check (float 0.1)) "open order order_qty" 10.0 test_order.order_qty;
  Alcotest.(check (float 0.1)) "open order cum_qty" 3.0 test_order.cum_qty;
  Alcotest.(check (float 0.1)) "open order remaining_qty" 7.0 test_order.remaining_qty;
  Alcotest.(check (option (float 0.1)))
    "open order limit_price"
    (Some 3000.0)
    test_order.limit_price;
  Alcotest.(check (float 0.1)) "open order avg_price" 2995.0 test_order.avg_price;
  Alcotest.(check (float 0.1)) "open order cum_cost" 8985.0 test_order.cum_cost;
  Alcotest.(check bool)
    "open order order_status"
    true
    (test_order.order_status = Kraken.Kraken_executions_feed.PartiallyFilledStatus);
  Alcotest.(check (option int))
    "open order order_userref"
    (Some 67890)
    test_order.order_userref;
  Alcotest.(check bool)
    "open order last_updated is positive"
    true
    (test_order.last_updated > 0.0)
;;

let test_symbol_store_management () =
  (* Symbol store creation and basic operations. *)
  let symbol = "TEST_SYMBOL" in
  Alcotest.(check bool)
    "initially no execution data"
    false
    (Kraken.Kraken_executions_feed.has_execution_data symbol);
  (* Store creation adds no data. *)
  let _store = Kraken.Kraken_executions_feed.get_symbol_store symbol in
  Alcotest.(check bool)
    "no data after store creation"
    false
    (Kraken.Kraken_executions_feed.has_execution_data symbol)
;;

let test_wait_for_execution_data () =
  (* wait_for_execution_data timeout behavior. *)
  let symbols = [ "EXEC_TEST1"; "EXEC_TEST2" ] in
  Alcotest.(check bool)
    "initially no execution data for symbols"
    false
    (List.for_all Kraken.Kraken_executions_feed.has_execution_data symbols);
  let result =
    Lwt_main.run (Kraken.Kraken_executions_feed.wait_for_execution_data symbols 0.001)
  in
  Alcotest.(check bool) "wait times out with no data" false result
;;

let test_ring_buffer_capacity () =
  (* Ring buffer capacity limits. *)
  let buffer = Kraken.Kraken_executions_feed.RingBuffer.create 3 in
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 1;
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 2;
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 3;
  let data_at_capacity = Kraken.Kraken_executions_feed.RingBuffer.read_all buffer in
  Alcotest.(check int) "buffer length at capacity" 3 (List.length data_at_capacity);
  (* Overflow drops the oldest element. *)
  Kraken.Kraken_executions_feed.RingBuffer.write buffer 4;
  let data_after_overflow = Kraken.Kraken_executions_feed.RingBuffer.read_all buffer in
  Alcotest.(check int) "buffer length after overflow" 3 (List.length data_after_overflow);
  Alcotest.(check bool)
    "buffer contains new element 4"
    true
    (List.mem 4 data_after_overflow);
  Alcotest.(check bool)
    "buffer no longer contains oldest element 1"
    false
    (List.mem 1 data_after_overflow)
;;

let make_open_sell ~id ~symbol ~qty ~price =
  { Kraken.Kraken_executions_feed.order_id = id
  ; symbol
  ; exec_type = Kraken.Kraken_executions_feed.Restated
  ; order_status = Kraken.Kraken_executions_feed.NewStatus
  ; side = Kraken.Kraken_executions_feed.Sell
  ; order_qty = qty
  ; cum_qty = 0.0
  ; cum_cost = 0.0
  ; avg_price = price
  ; limit_price = Some price
  ; last_qty = None
  ; last_price = None
  ; fee = None
  ; is_maker = None
  ; trade_id = None
  ; order_userref = None
  ; cl_ord_id = None
  ; timestamp = Unix.gettimeofday ()
  ; venue_time = 0.0
  }
;;

let make_open_buy ~id ~symbol ~qty ~price =
  { Kraken.Kraken_executions_feed.order_id = id
  ; symbol
  ; exec_type = Kraken.Kraken_executions_feed.Restated
  ; order_status = Kraken.Kraken_executions_feed.NewStatus
  ; side = Kraken.Kraken_executions_feed.Buy
  ; order_qty = qty
  ; cum_qty = 0.0
  ; cum_cost = 0.0
  ; avg_price = price
  ; limit_price = Some price
  ; last_qty = None
  ; last_price = None
  ; fee = None
  ; is_maker = None
  ; trade_id = None
  ; order_userref = None
  ; cl_ord_id = None
  ; timestamp = Unix.gettimeofday ()
  ; venue_time = 0.0
  }
;;

let test_remove_open_order_releases_quote_hold () =
  (* Regression: a cancel response must retire the order locally. The quote hold that caps
     the account's tradeable balance is derived from this cache, so a late or dropped WS
     canceled echo leaves the freed funds invisible to the capital oracle and the account
     looks permanently starved. *)
  let symbol = "REMOVETEST/USD" in
  Kraken.Kraken_executions_feed.inject_open_orders
    [ make_open_buy ~id:"remove-test-buy" ~symbol ~qty:50.0 ~price:0.1683 ];
  let hold_before = Kraken.Kraken_balances_feed.get_pending_buy_quote_value "USD" in
  Alcotest.(check bool)
    "resting buy holds quote"
    true
    (hold_before >= (50.0 *. 0.1683) -. 1e-9);
  Kraken.Kraken_executions_feed.remove_open_order ~symbol ~order_id:"remove-test-buy";
  Alcotest.(check int)
    "order retired from cache"
    0
    (List.length (Kraken.Kraken_executions_feed.get_open_orders symbol));
  let hold_after = Kraken.Kraken_balances_feed.get_pending_buy_quote_value "USD" in
  Alcotest.(check bool)
    "quote hold released"
    true
    (hold_after <= hold_before -. (50.0 *. 0.1683) +. 1e-9)
;;

let test_cancel_before_new_frame_does_not_resurrect () =
  (* Regression: the placement ack can be followed by a cancel within ~100ms, before the
     venue's [new] frame. The cancel retires nothing (the order is not cached yet) and the
     late [new] frame then inserted a dead order whose hold capped the account's tradeable
     quote until restart. Placement registration plus the cancel mark must both hold. *)
  let symbol = "RACETEST/USD" in
  let order_id = "race-test-buy" in
  Kraken.Kraken_executions_feed.register_placement
    ~order_id
    ~symbol
    ~side:Kraken.Kraken_executions_feed.Buy;
  Alcotest.(check bool)
    "placement is indexed before any frame"
    true
    (Kraken.Kraken_executions_feed.find_order_everywhere order_id = None
     && Kraken.Kraken_executions_feed.is_cancelled order_id = false);
  (* Cancel ack path: nothing cached, but the id must now be marked. *)
  Kraken.Kraken_executions_feed.remove_open_order ~symbol ~order_id;
  Alcotest.(check bool)
    "cancel is marked even when the order was never cached"
    true
    (Kraken.Kraken_executions_feed.is_cancelled order_id);
  (* Late [new] frame for the same id must not insert a phantom. *)
  Kraken.Kraken_executions_feed.inject_open_orders
    [ make_open_buy ~id:order_id ~symbol ~qty:50.0 ~price:0.1683 ];
  Alcotest.(check int)
    "late new frame cannot resurrect a cancelled order"
    0
    (List.length (Kraken.Kraken_executions_feed.get_open_orders symbol))
;;

let test_inject_pre_existing_open_sell () =
  (* Regression: orders existing before process start (or beyond the WS snap_orders cap)
     must be adoptable. The REST /OpenOrders bootstrap injects them into the same cache
     the strategy's open-order scan reads, so pre-existing sells are reserved inventory,
     not free. *)
  let symbol = "PREEXIST/USD" in
  Kraken.Kraken_executions_feed.inject_open_orders
    [ make_open_sell ~id:"preexist-sell-1" ~symbol ~qty:0.75 ~price:539.67
    ; make_open_sell ~id:"preexist-sell-2" ~symbol ~qty:0.25 ~price:544.10
    ];
  let orders = Kraken.Kraken_executions_feed.get_open_orders symbol in
  Alcotest.(check int) "injected open sells are visible" 2 (List.length orders);
  Alcotest.(check bool)
    "injected remaining qty is carried"
    true
    (List.exists
       (fun (o : Kraken.Kraken_executions_feed.open_order) ->
         o.order_id = "preexist-sell-1" && abs_float (o.remaining_qty -. 0.75) < 1e-9)
       orders)
;;

let test_snapshot_hook_fires () =
  (* Supervisor wires the REST bootstrap to this hook. Every snapshot (initial subscribe
     and every reconnect) must fire it: snapshot reconcile removes cached orders absent
     from the capped snapshot, including ones the bootstrap restored. *)
  let calls = ref 0 in
  Kraken.Kraken_executions_feed.set_on_snapshot_hook (fun () -> incr calls);
  Kraken.Kraken_executions_feed.handle_snapshot
    (`Assoc [ "data", `List [] ])
    (fun () -> ());
  Alcotest.(check int) "snapshot hook fired" 1 !calls;
  Kraken.Kraken_executions_feed.set_on_snapshot_hook (fun () -> ())
;;

let test_resolve_rest_pair_to_symbol () =
  (* REST /OpenOrders [descr.pair] arrives in legacy pair form; it must map to the
     configured symbol or the injected order lands under a key the strategy never scans. *)
  let symbols = [ "XMR/USD"; "BTC/USD"; "ETH/USD" ] in
  Alcotest.(check string)
    "altname maps to the configured symbol"
    "XMR/USD"
    (Kraken.Kraken_open_orders.resolve_symbol ~symbols "XMRUSD");
  Alcotest.(check string)
    "legacy XXBTZUSD maps to BTC/USD"
    "BTC/USD"
    (Kraken.Kraken_open_orders.resolve_symbol ~symbols "XXBTZUSD");
  Alcotest.(check string)
    "unknown pair falls back to raw"
    "FOOUSDT"
    (Kraken.Kraken_open_orders.resolve_symbol ~symbols "FOOUSDT")
;;

let () =
  Alcotest.run
    "Kraken Executions Feed"
    [ ( "type conversions"
      , [ Alcotest.test_case "exec type conversions" `Quick test_exec_type_conversions
        ; Alcotest.test_case "side conversions" `Quick test_side_conversions
        ; Alcotest.test_case
            "order status conversions"
            `Quick
            test_order_status_conversions
        ] )
    ; ( "data structures"
      , [ Alcotest.test_case
            "execution event structure"
            `Quick
            test_execution_event_structure
        ; Alcotest.test_case "open order structure" `Quick test_open_order_structure
        ; Alcotest.test_case
            "pre-existing open sells can be injected"
            `Quick
            test_inject_pre_existing_open_sell
        ; Alcotest.test_case
            "cancel retires the order and releases its quote hold"
            `Quick
            test_remove_open_order_releases_quote_hold
        ; Alcotest.test_case
            "cancel before the new frame cannot resurrect"
            `Quick
            test_cancel_before_new_frame_does_not_resurrect
        ; Alcotest.test_case
            "snapshot fires the open-orders restore hook"
            `Quick
            test_snapshot_hook_fires
        ; Alcotest.test_case
            "REST pair resolves to the configured symbol"
            `Quick
            test_resolve_rest_pair_to_symbol
        ] )
    ; ( "ring buffer"
      , [ Alcotest.test_case "ring buffer operations" `Quick test_ring_buffer_operations
        ; Alcotest.test_case "ring buffer capacity" `Quick test_ring_buffer_capacity
        ] )
    ; ( "symbol management"
      , [ Alcotest.test_case "symbol store management" `Quick test_symbol_store_management
        ] )
    ; ( "async operations"
      , [ Alcotest.test_case "wait for execution data" `Quick test_wait_for_execution_data
        ] )
    ]
;;
