open Dio_runtime
open Dio_asset_runtime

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

let test_ring_feed_and_resync () =
  let lay = Runtime_ring.Swmr.layout ~base:0 ~capacity:2 ~slot_size:256 in
  let shm = Runtime_shm.create lay.bytes in
  let ring = Runtime_ring.Swmr.create shm lay in
  let c = config () in
  let sched = Runtime_scheduler.create [] in
  Runtime_scheduler.add_task sched (Asset_task.task ~id:"btc" ~config:c ~epoch:1L);
  Runtime_scheduler.run_ready sched;
  ignore (Runtime_scheduler.drain_effects sched);
  let reader = Asset_feed.attach ~source:"market" ~ring ~cursor:0L in
  let push payload =
    match Runtime_ring.Swmr.write ring payload with
    | Ok pos -> pos
    | Error e -> Alcotest.fail e
  in
  let book =
    Asset_events.encode_payload
      (Asset_events.Book
         { bid = 100.0; ask = 100.1; bid_qty = 1.0; ask_qty = 1.0; ts_ns = 1_000L })
  in
  let bal =
    Asset_events.encode_payload
      (Asset_events.Balance { base = 0.0; quote = 1000.0; ts_ns = 1_000L })
  in
  ignore (push book);
  ignore (push bal);
  let pumped, lapped, remaining =
    Asset_feed.pump_publish ~scheduler:sched reader
  in
  Alcotest.(check int) "pumped two" 2 pumped;
  Alcotest.(check bool) "not lapped" false lapped;
  Alcotest.(check bool) "caught up" false remaining;
  Runtime_scheduler.run_ready sched;
  Alcotest.(check int) "task emitted buy" 1 (List.length (Runtime_scheduler.drain_effects sched));
  (* Overflow the 2-slot ring while the consumer is behind: lapped read must
     trigger resync and still deliver a coherent newest snapshot batch. *)
  ignore (push book);
  ignore (push bal);
  ignore (push book);
  let pumped2, lapped2, _ =
    Asset_feed.pump_publish ~scheduler:sched reader
  in
  Alcotest.(check int) "bounded by ring capacity" 2 pumped2;
  Alcotest.(check bool) "lapped detected" true lapped2;
  Alcotest.(check int) "resync count" 1 (Asset_feed.resync_count reader);
  Runtime_scheduler.run_ready sched;
  ignore (Runtime_scheduler.drain_effects sched);
  (* Signal the reader cursor reset explicitly after snapshot replay. *)
  Asset_feed.reset_cursor reader ~cursor:(Int64.of_int (List.length [] + 0));
  ignore reader
;;

let () =
  Alcotest.run
    "asset_feed"
    [ ( "feed"
      , [ Alcotest.test_case "ring feed and resync" `Quick test_ring_feed_and_resync ] )
    ]
;;
