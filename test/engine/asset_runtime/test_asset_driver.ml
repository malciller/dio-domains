open Dio_runtime
open Dio_asset_runtime
open Runtime_protocol

type fake_venue =
  { mutable orders : Runtime_executor.venue_order list
  ; mutable next_id : int
  ; mutable place_calls : int
  }

let make_venue () =
  let st = { orders = []; next_id = 1; place_calls = 0 } in
  let find_client cid = List.find_opt (fun (o : Runtime_executor.venue_order) -> o.client_order_id = cid) st.orders in
  let find_order oid = List.find_opt (fun (o : Runtime_executor.venue_order) -> o.order_id = oid) st.orders in
  let venue =
    { Runtime_executor.place =
        (fun ~client_order_id ~symbol ~side ~price ~qty ->
          st.place_calls <- st.place_calls + 1;
          match find_client client_order_id with
          | Some o -> Ok o
          | None ->
            let o =
              { Runtime_executor.order_id = Printf.sprintf "ord-%d" st.next_id
              ; client_order_id
              ; symbol
              ; side
              ; price
              ; qty
              ; state = Open
              }
            in
            st.next_id <- st.next_id + 1;
            st.orders <- st.orders @ [ o ];
            Ok o)
    ; cancel =
        (fun ~order_id ->
          match find_order order_id with
          | Some (o : Runtime_executor.venue_order) -> Ok { o with state = Cancelled }
          | None -> Error "missing")
    ; amend =
        (fun ~order_id:_ ~price:_ ~qty:_ -> Error "not used")
    ; lookup_client = (fun cid -> Ok (find_client cid))
    ; lookup_order = (fun oid -> Ok (find_order oid))
    }
  in
  st, venue
;;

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

let with_temp f =
  let path = Filename.temp_file "dio-driver-" ".wal" in
  Fun.protect
    ~finally:(fun () ->
      (try Sys.remove path with
       | _ -> ()))
    (fun () -> f path)
;;

let book seq ~bid ~ask ~ts =
  Asset_events.book_event
    ~source:"market"
    ~seq
    { Asset_events.bid; ask; bid_qty = 1.0; ask_qty = 1.0; ts_ns = ts }
;;

let balance seq ~base ~quote ~ts =
  Asset_events.balance_event
    ~source:"account"
    ~seq
    { Asset_events.base; quote; ts_ns = ts }
;;

let io_payload ev =
  match ev with
  | Market { payload; _ } -> payload
  | _ -> Alcotest.fail "expected market event"
;;

let test_effect_boundary () =
  with_temp (fun path ->
    let outbox_path = path ^ ".outbox" in
    Fun.protect
      ~finally:(fun () ->
        (try Sys.remove outbox_path with
         | _ -> ()))
      (fun () ->
        let venue_st, venue = make_venue () in
        let executor =
          match Runtime_executor.create ~durable:false ~journal_path:path ~venue () with
          | Ok e -> e
          | Error e -> Alcotest.fail e
        in
        let c = config () in
        let scheduler = Runtime_scheduler.create [] in
        let drv =
          match
            Asset_driver.create
              ~task_id:"btc"
              ~epoch:1L
              ~config:c
              ~scheduler
              ~outbox_path
              ~executor
              ~durable:false
              ()
          with
          | Ok d -> d
          | Error e -> Alcotest.fail e
        in
        Asset_driver.publish_market
          drv
          ~source:"market"
          ~seq:1L
          (io_payload (book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L));
        Asset_driver.publish_market
          drv
          ~source:"account"
          ~seq:1L
          (io_payload (balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L));
        Alcotest.(check int) "one venue place" 1 venue_st.place_calls;
        Alcotest.(check int) "outbox empty" 0
          (List.length (Runtime_outbox.pending drv.Asset_driver.outbox));
        let state = Option.get (Asset_driver.state_of drv) in
        Alcotest.(check int) "one open order" 1 (List.length state.Asset_types.open_orders);
        (* Simulate the venue fill through the executor so its order-event
           sequence remains authoritative; the task must move to grid orders
           through the same executor boundary. *)
        let fill =
          match
            Runtime_executor.record_venue_event
              executor
              ~task_id:"btc"
              (Filled { order_id = "ord-1"; qty = 0.02; price = 99.0 })
          with
          | Ok ev -> ev
          | Error e -> Alcotest.fail e
        in
        Asset_driver.publish_order drv fill;
        Alcotest.(check bool) "driver not halted" true (Option.is_none drv.halted);
        Alcotest.(check int) "sell placed" 3 venue_st.place_calls;
        let state = Option.get (Asset_driver.state_of drv) in
        Alcotest.(check bool) "long position" true (state.position_base > 0.0);
        Alcotest.(check bool) "one resting sell" true
          (List.exists (fun (o : Asset_types.order) -> o.side = Asset_types.Sell) state.open_orders);
        Asset_driver.close drv;
        Runtime_executor.close executor))
;;

let test_snapshot_restore_no_duplicate () =
  with_temp (fun path ->
    let outbox_path = path ^ ".outbox" in
    Fun.protect
      ~finally:(fun () -> try Sys.remove outbox_path with _ -> ())
      (fun () ->
        let c = config () in
        (* Produce a task snapshot with an unacknowledged place effect. *)
        let src_sched = Runtime_scheduler.create [] in
        Runtime_scheduler.add_task
          src_sched
          (Asset_task.task ~id:"btc" ~config:c ~epoch:1L);
        Runtime_scheduler.run_ready src_sched;
        ignore
          (Runtime_scheduler.publish
             src_sched
             ~source:"market"
             (book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L));
        ignore
          (Runtime_scheduler.publish
             src_sched
             ~source:"account"
             (balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L));
        Runtime_scheduler.run_ready src_sched;
        let snap =
          match Runtime_scheduler.freeze src_sched "btc" with
          | Ok s -> s
          | Error e -> Alcotest.fail e
        in
        let snap_state = Asset_codec.decode snap.envelope.payload in
        Alcotest.(check int) "one pending outbox effect" 1 (List.length snap_state.outbox);
        let pending_effect =
          match snap_state.outbox with
          | [ e ] -> { effect_id = e.Asset_types.effect_id; intent = e.intent }
          | _ -> Alcotest.fail "expected one outbox entry"
        in
        (* The old owner submitted it and crashed before the task saw the ack. *)
        let _, venue1 = make_venue () in
        let ex1 =
          match Runtime_executor.create ~durable:false ~journal_path:path ~venue:venue1 () with
          | Ok e -> e
          | Error e -> Alcotest.fail e
        in
        ignore (Runtime_executor.advance_fence ex1 ~task_id:"btc" ~epoch:1L);
        (match
           Runtime_executor.accept
             ex1
             { task_id = "btc"
             ; effect_id = pending_effect.effect_id
             ; owner_epoch = 1L
             ; kind = pending_effect.intent
             }
         with
         | Runtime_executor.Accepted _ -> ()
         | _ -> Alcotest.fail "old owner dispatch failed");
        Runtime_executor.close ex1;
        (* Durable outbox also still has the unacknowledged entry. *)
        let ob =
          match Runtime_outbox.create ~durable:true ~journal_path:outbox_path () with
          | Ok x -> x
          | Error e -> Alcotest.fail e
        in
        ignore (Runtime_outbox.add ob ~task_id:"btc" ~owner_epoch:1L pending_effect);
        Runtime_outbox.close ob;
        (* New owner starts from the executor journal and snapshot at epoch 2. *)
        let venue2 = make_venue () in
        let venue2_st, v2 = venue2 in
        let ex2 =
          match Runtime_executor.create ~durable:false ~journal_path:path ~venue:v2 () with
          | Ok e -> e
          | Error e -> Alcotest.fail e
        in
        let target_sched = Runtime_scheduler.create [] in
        let drv =
          match
            Asset_driver.restore
              ~epoch:2L
              ~config:c
              ~scheduler:target_sched
              ~snapshot:snap
              ~outbox_path
              ~executor:ex2
              ~durable:false
              ()
          with
          | Ok d -> d
          | Error e -> Alcotest.fail e
        in
        Alcotest.(check int) "no duplicate venue place" 0 venue2_st.place_calls;
        Alcotest.(check bool) "restored driver healthy" true (Option.is_none drv.halted);
        let st = Option.get (Asset_driver.state_of drv) in
        Alcotest.(check int) "order adopted from duplicate outcome" 1
          (List.length st.open_orders);
        Alcotest.(check int) "outbox drained" 0 (List.length st.outbox);
        Alcotest.(check int) "runtime outbox drained" 0
          (List.length (Runtime_outbox.pending drv.outbox));
        Alcotest.(check int64) "effect id not reused" 2L st.next_effect_id;
        Asset_driver.close drv;
        Runtime_executor.close ex2))
;;

let () =
  Alcotest.run
    "asset_driver"
    [ ( "driver"
      , [ Alcotest.test_case "effect boundary" `Quick test_effect_boundary
        ; Alcotest.test_case "snapshot restore no duplicate" `Quick test_snapshot_restore_no_duplicate
        ] )
    ]
;;
