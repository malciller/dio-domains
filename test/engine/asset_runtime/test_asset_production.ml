open Dio_runtime
open Dio_asset_runtime
open Dio_engine

let fixture_asset ?(strategy = "jacobs_ladder") ?(extra = fun x -> x) () : Config.trading_config =
  extra
    { Config.exchange = "testvenue"
    ; symbol = "BTC/USD"
    ; qty = "0.02"
    ; grid_interval = 1.0, 1.0
    ; sell_mult = "1.0"
    ; min_usd_balance = None
    ; max_exposure = None
    ; strategy
    ; maker_fee = Some 0.001
    ; taker_fee = Some 0.002
    ; testnet = false
    ; hedge = false
    ; accumulation_buffer = 0.01, 0.01
    ; data_feed = None
    ; base_accumulation = true
    ; sell_levels = true
    ; cpu_priority = 0
    }
;;

(* Minimal deterministic exchange module so orchestration/feed tests do not
   depend on a live venue implementation. *)
module Fake_exchange : Dio_exchange.Exchange_intf.S = struct
  let name = "testvenue"
  let order_budget_s = 1.0
  let get_orderbook_position_fast ~symbol:_ () = 0
  let get_top_of_book_fast ~symbol:_ () = Some (100.0, 1.0, 100.1, 1.0)
  let get_execution_feed_position_fast ~symbol:_ () = 0
  let has_execution_data_fast ~symbol:_ () = true
  let get_tradeable_balance ~asset:_ = 1000.0
  let get_tradeable_balance_fast ~asset:_ () = 1000.0
  let get_available_balance_fast ~asset:_ () = 1000.0
  let get_balance_age_fast ~asset:_ () = Some 0.0
  let get_balance_updated_at ~asset:_ = Some 1.0
  let get_balance_updated_at_fast ~asset:_ () = Some 1.0
  let resync_market_state ~symbol:_ () = ()
  let get_open_orders_generation ~symbol:_ = 0
  let drain_open_order_changes ~symbol:_ = [], false
  let get_open_order ~symbol:_ ~order_id:_ = None
  let get_open_orders ~symbol:_ = []
  let get_all_orders_for_asset ~asset:_ = []
  let fold_open_orders ~symbol:_ ~init ~f:_ = init
  let iter_open_orders_fast ~symbol:_ _ = ()
  let place_order ~token:_ ~order_type:_ ~side:_ ~qty:_ ~symbol:_
        ?limit_price:_ ?time_in_force:_ ?post_only:_ ?reduce_only:_
        ?order_userref:_ ?cl_ord_id ?trigger_price:_ ?display_qty:_
        ?retry_config:_ () =
    Lwt.return
      (Ok
         { Dio_exchange.Exchange_intf.Types.order_id = "ord-1"
         ; cl_ord_id
         ; order_userref = None
         })
  let amend_order ~token:_ ~order_id:_ ?cl_ord_id:_ ?qty:_ ?limit_price:_
        ?post_only:_ ?reduce_only:_ ?time_in_force:_ ?trigger_price:_
        ?display_qty:_ ?symbol:_ ?retry_config:_ () =
    Lwt.return (Ok { Dio_exchange.Exchange_intf.Types.original_order_id = "ord-1"; new_order_id = "ord-2"; amend_id = None; cl_ord_id = None })
  let cancel_orders ~token:_ ?order_ids:_ ?cl_ord_ids:_ ?order_userrefs:_
        ?symbol:_ ?retry_config:_ () =
    Lwt.return (Ok [ { Dio_exchange.Exchange_intf.Types.order_id = "ord-1"; cl_ord_id = None } ])
  let get_top_of_book ~symbol:_ = Some (100.0, 1.0, 100.1, 1.0)
  let get_top_of_book_into ~symbol:_ buf =
    buf.(0) <- 100.0; buf.(1) <- 1.0; buf.(2) <- 100.1; buf.(3) <- 1.0; true
  let has_orderbook_data ~symbol:_ = true
  let get_total_balance ~asset:_ = 1000.0
  let get_staked_balance ~asset:_ = 0.0
  let get_all_balances () = []
  let subscribe_orderbook ~symbols:_ = Lwt.return_unit
  let get_orderbook_position ~symbol:_ = 0
  let read_orderbook_events ~symbol:_ ~start_pos:_ = []
  let iter_orderbook_events ~symbol:_ ~start_pos f =
    f { Dio_exchange.Exchange_intf.Types.bids = [| 100.0, 1.0 |]; asks = [| 100.1, 1.0 |]; timestamp = 1.0 };
    start_pos + 1
  let iter_top_of_book_events ~symbol:_ ~start_pos f =
    f 100.0 1.0 100.1 1.0;
    start_pos + 1
  let get_execution_feed_position ~symbol:_ = 0
  let has_execution_data ~symbol:_ = true
  let read_execution_events ~symbol:_ ~start_pos:_ = []
  let iter_execution_events ~symbol:_ ~start_pos _ = start_pos
  let get_price_increment ~symbol:_ = Some 0.01
  let get_qty_increment ~symbol:_ = Some 0.0001
  let get_qty_min ~symbol:_ = Some 0.001
  let round_price ~symbol:_ ~price = price
  let get_fees ~symbol:_ = Some 0.001, Some 0.002
  let decode_frame _ = ()
end

let () = Dio_exchange.Exchange_intf.Registry.register (module Fake_exchange)

let default_config () =
  { (Asset_types.default_config
       ~exchange:"testvenue"
       ~symbol:"BTC/USD"
       ~base_asset:"BTC"
       ~quote_asset:"USD") with
    qty = 0.02
  ; grid_interval_pct = 1.0
  ; price_increment = 0.01
  ; qty_increment = 0.0001
  ; min_qty = 0.001
  ; min_notional = 1.0
  ; maker_fee = 0.001
  }
;;

let mkdir_p path =
  let rec go p =
    if p = "" || p = "/" || p = "."
    then ()
    else if Sys.file_exists p
    then ()
    else (
      go (Filename.dirname p);
      try Unix.mkdir p 0o700 with
      | Unix.Unix_error (Unix.EEXIST, _, _) -> ())
  in
  go path
;;

let run_scripted
      ~(asset : Config.trading_config)
      ~(asset_config : Asset_types.config)
      ~(venue : Runtime_executor.venue)
      ~(events : (string * int64 * string) list)
      ~outbox_path
      ()
  =
  mkdir_p (Filename.dirname outbox_path);
  let task_id = Asset_orchestration.task_id_of_asset asset in
  let executor =
    match
      Runtime_executor.create
        ~durable:false
        ~journal_path:(outbox_path ^ ".exec")
        ~venue
        ()
    with
    | Ok e -> e
    | Error e -> failwith e
  in
  let scheduler = Runtime_scheduler.create [] in
  let drv =
    match
      Asset_driver.create
        ~task_id
        ~epoch:1L
        ~config:asset_config
        ~scheduler
        ~outbox_path
        ~executor
        ~durable:false
        ()
    with
    | Ok d -> d
    | Error e ->
      Runtime_executor.close executor;
      failwith e
  in
  Fun.protect
    ~finally:(fun () ->
      Asset_driver.close drv;
      Runtime_executor.close executor)
    (fun () ->
      let seed = Asset_persistence.seed_of_asset asset ~config:asset_config in
      let payload = Asset_events.encode_payload (Asset_events.Seed seed) in
      Asset_driver.publish_market drv ~source:"control" ~seq:1L payload;
      List.iter
        (fun (source, seq, payload) ->
          Asset_driver.publish_market drv ~source ~seq payload)
        events;
      Asset_driver.state_of drv)
;;

let test_orchestration_config () =
  let asset = fixture_asset ~strategy:"overlay_flow" () in
  match Asset_orchestration.config_of_asset asset with
  | Error e -> Alcotest.fail e
  | Ok cfg ->
    Alcotest.(check string) "exchange" "testvenue" cfg.exchange;
    Alcotest.(check int) "qty resolved" 1
      (match cfg.strategy_kind with
       | Asset_types.Overlay _ -> 1
       | _ -> 0);
    Alcotest.(check bool) "fees captured" true (cfg.maker_fee = 0.001);
    let carry = fixture_asset ~strategy:"carry_btc" () in
    (match Asset_orchestration.config_of_asset carry with
     | Ok cfg ->
       Alcotest.(check bool) "carry kind" true
         (match cfg.strategy_kind with
          | Asset_types.Carry _ -> true
          | _ -> false)
     | Error e -> Alcotest.fail e);
    let seed = Asset_persistence.seed_of_asset asset ~config:cfg in
    Alcotest.(check bool) "seed finite" true (Float.is_finite seed.accumulated_profit);
    let rules = Asset_venue_rules.of_exchange "alpaca" in
    Alcotest.(check bool) "alpaca uses available balance" true
      rules.uses_available_base_balance;
    Alcotest.(check bool) "kraken continuous market" false
      (Asset_venue_rules.of_exchange "kraken").respects_market_hours
;;

let test_feed_adapter_normalization () =
  let config = default_config () in
  let asset = fixture_asset () in
  let id = Asset_orchestration.task_id_of_asset asset in
  let scheduler = Runtime_scheduler.create [] in
  Runtime_scheduler.add_task scheduler (Asset_task.task ~id ~config ~epoch:1L);
  Runtime_scheduler.run_ready scheduler;
  ignore (Runtime_scheduler.drain_effects scheduler);
  let now_ns = ref 1_000_000_000L in
  let handlers : Asset_venue_feed.handlers =
    { iter_book =
        (fun pos _cb ->
          if pos = 0
          then (
            _cb 100.0 1.0 100.1 1.0;
            pos + 1)
          else pos)
    ; read_balance = (fun () -> Some (0.0, 1000.0, !now_ns))
    ; read_funding =
        (fun () ->
          Some
            { Asset_events.apr = 0.1
            ; basis = 0.01
            ; funding_ts_ns = !now_ns
            })
    ; read_position =
        (fun () ->
          Some
            { Asset_events.inventory = 0.0
            ; entry_price = 100.0
            ; funding_apr = 0.1
            ; position_ts_ns = !now_ns
            })
    ; read_oracle =
        (fun () ->
          Some { Asset_events.active = true; oracle_ts_ns = !now_ns })
    ; read_book = (fun () -> Some (100.0, 100.1))
    ; iter_executions = (fun pos _ -> pos)
    ; has_book = (fun () -> true)
    }
  in
  let feed = Asset_venue_feed.create ~asset ~handlers in
  let published, lapped = Asset_venue_feed.pump ~scheduler feed in
  Alcotest.(check bool) "published normalized events" true published;
  Alcotest.(check bool) "not lapped" false lapped;
  Runtime_scheduler.run_ready scheduler;
  let effects = Runtime_scheduler.drain_effects scheduler in
  Alcotest.(check int) "one buy effect" 1
    (match effects with
     | [ (_, _, effs) ] -> List.length effs
     | _ -> 0);
  ignore now_ns;
  Alcotest.(check int) "execution ring has none" 0
    (List.length (Asset_venue_feed.read_executions feed))
;;

let test_production_scripted_and_persistence () =
  let asset = fixture_asset ~extra:(fun a -> { a with Config.base_accumulation = false; sell_levels = false }) () in
  let config = default_config () in
  let venue : Runtime_executor.venue =
    let orders = ref [] in
    let place ~client_order_id ~symbol ~side ~price ~qty =
      let o =
        { Runtime_executor.order_id = "v-" ^ client_order_id
        ; client_order_id
        ; symbol
        ; side
        ; price
        ; qty
        ; state = Runtime_executor.Open
        }
      in
      orders := o :: !orders;
      Ok o
    in
    { Runtime_executor.place
    ; cancel = (fun ~order_id -> Error ("cancel unsupported " ^ order_id))
    ; amend = (fun ~order_id:_ ~price:_ ~qty:_ -> Error "amend unsupported")
    ; lookup_client = (fun _ -> Ok None)
    ; lookup_order = (fun _ -> Ok None)
    }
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
  let path = Filename.temp_file "dio-prod-" ".wal" in
  Fun.protect
    ~finally:(fun () -> try Sys.remove path with _ -> ())
    (fun () ->
      let state =
        run_scripted
          ~asset
          ~asset_config:config
          ~venue
          ~events:[ "market", 1L, book; "account", 1L, bal ]
          ~outbox_path:path
          ()
      in
      let state = Option.get state in
      Alcotest.(check int) "one open order from executor boundary" 1
        (List.length state.Asset_types.open_orders);
      Asset_persistence.save_of_state asset state)
;;

let test_native_file_bound_serializable () =
  let base = default_config () in
  let program_source =
    Yojson.Basic.to_string
      (`Assoc
          [ "name", `String "serializable_program"
          ; "version", `Int 1
          ; "params", `Assoc [ "qty", `Assoc [ "type", `String "float"; "default", `Float 0.02 ] ]
          ; "state", `Assoc [ "armed", `Assoc [ "type", `String "bool"; "persist", `Bool true ] ]
          ; "steps"
          , `List
              [ `Assoc
                  [ "id", `String "place"
                  ; "when", `Assoc [ "event", `String "book_update" ]
                  ; "then"
                  , `List
                      [ `Assoc
                          [ "action", `String "order_replace"
                          ; "args"
                          , `Assoc
                              [ "side", `String "buy"
                              ; "qty", `String "$params.qty"
                              ; "price", `String "($platform.bid * 0.98)"
                              ; "dedup_key", `String "serializable"
                              ]
                          ]
                      ]
                  ]
              ]
          ])
  in
  let with_source cfg =
    Asset_types.decode_config (Asset_types.encode_config cfg)
  in
  let file_cfg =
    with_source
      { base with
        strategy_kind = Asset_types.File_bound "serializable_program"
      ; native_initial_state = [ "armed", 1.0; "state.buy.active", 0.0 ]
      ; sell_levels_persist = true
      ; base_accumulation = true
      ; strategy_file_source = program_source
      }
  in
  let s = Asset_types.initial ~id:"btc" file_cfg in
  let book =
    Asset_events.book_event ~source:"market" ~seq:1L
      { Asset_events.bid = 100.0; ask = 100.1; bid_qty = 1.0; ask_qty = 1.0; ts_ns = 1_000L }
  in
  let bal =
    Asset_events.balance_event ~source:"account" ~seq:1L
      { Asset_events.base = 0.0; quote = 1000.0; ts_ns = 1_000L }
  in
  let s, effects, _ = Asset_decide.step s file_cfg [ book; bal ] in
  Alcotest.(check bool) "file-bound emits" true (effects <> []);
  let encoded = Asset_codec.encode s in
  let restored = Asset_codec.decode encoded in
  Alcotest.(check string) "file state roundtrip" encoded (Asset_codec.encode restored);
  let native_cfg =
    with_source
      { base with
        strategy_kind =
          Asset_types.Native
            { Asset_types.strategy_file = "strategies/serializable_program.strategy"
            ; seed = 7L
            ; qty = 0.02
            ; grid_interval_pct = 1.0
            }
      ; strategy_file_source = program_source
      }
  in
  let n = Asset_types.initial ~id:"btc" native_cfg in
  let n, eff, _ = Asset_decide.step n native_cfg [ book; bal ] in
  Alcotest.(check bool) "native emits" true (eff <> []);
  Alcotest.(check bool) "native deterministic state" true
    (String.equal (Asset_codec.encode n)
       (Asset_codec.encode (Asset_codec.decode (Asset_codec.encode n))))
;;

let controller_config assets : Config.config =
  { Config.cycle_mod = 10000
  ; logging = { level = Logging.INFO; sections = []; width = None }
  ; flow_log =
      { Config.enabled = false
      ; min_interval_seconds = 0.2
      ; heartbeat_seconds = 5.0
      ; pulse_seconds = 5.0
      ; price_ticks = true
      }
  ; gc = None
  ; oracle = None
  ; trading = assets
  ; latency_window_seconds = 5.0
  ; latency_journal =
      { Config.journal_enabled = false
      ; journal_interval_s = 30.0
      ; journal_dir = Filename.concat (Config.data_dir ()) "latency"
      ; journal_retain_days = 14
      ; journal_max_total_mb = 128
      ; journal_min_free_mb = 1024
      }
  ; latency_spike_threshold_us = 10.0
  ; latency_spike_report = Config.Spike_report_internal
  ; latency_spike_report_seconds = 30.0
  ; latency_network_spike_threshold_us = 20_000.0
  ; fng_check_threshold = 1.5
  ; theme = None
  }
;;

let test_lane_inspect_state () =
  let asset = fixture_asset () in
  let config = controller_config [ asset ] in
  let controller = Asset_lane_controller.create config [ asset ] in
  let thread =
    Thread.create (fun () -> Asset_lane_controller.run controller) ()
  in
  let rec inspect tries =
    match
      Asset_lane_controller.inspect_asset
        controller
        ~exchange:"testvenue"
        ~symbol:"BTC/USD"
    with
    | Some (cfg, state) ->
      Alcotest.(check string) "inspected config symbol" "BTC/USD" cfg.Asset_types.symbol;
      Alcotest.(check string)
        "inspected task id"
        "testvenue/BTC/USD"
        state.Asset_types.task_id;
      Alcotest.(check bool) "inspected invariant" true (Asset_types.invariant state)
    | None when tries > 0 ->
      Unix.sleepf 0.02;
      inspect (tries - 1)
    | None -> Alcotest.fail "controller inspect returned no state"
  in
  Fun.protect
    ~finally:(fun () ->
      Asset_lane_controller.stop controller;
      (try Thread.join thread with
       | _ -> ());
      Asset_lane_controller.shutdown controller)
    (fun () -> inspect 100)
;;

let test_lane_controller_placement_migration () =
  let assets =
    List.map
      (fun symbol -> fixture_asset ~extra:(fun a -> { a with Config.symbol }) ())
      [ "BTC/USD"; "ETH/USD"; "SOL/USD" ]
  in
  let config = controller_config assets in
  List.iter
    (fun a ->
      match Asset_orchestration.config_of_asset a with
      | Ok _ -> ()
      | Error e -> Alcotest.fail ("fixture config failed: " ^ e))
    assets;
  let controller = Asset_lane_controller.create config assets in
  Fun.protect
    ~finally:(fun () -> Asset_lane_controller.shutdown controller)
    (fun () ->
      Alcotest.(check int) "three tasks hosted" 3
        (List.length controller.Asset_lane_controller.assets);
      let total_assigned =
        List.fold_left
          (fun acc (l : Asset_lane_controller.lane) ->
            acc + List.length l.task_ids)
          0
          controller.lanes
      in
      Alcotest.(check int) "all tasks assigned to lanes" 3 total_assigned;
      (* More tasks than lanes on this small fixture exercises shared packing. *)
      let packed =
        List.exists
          (fun (l : Asset_lane_controller.lane) -> List.length l.task_ids >= 2)
          controller.lanes
      in
      Alcotest.(check bool) "tasks packed on shared lanes" true packed;
      (* Live migration across lane processes drains/fences/activates. *)
      let ctx = List.hd controller.Asset_lane_controller.assets in
      let target =
        match
          List.find_opt
            (fun (l : Asset_lane_controller.lane) ->
              not (String.equal l.lane_id ctx.lane.lane_id))
            controller.lanes
        with
        | Some l -> l
        | None -> Alcotest.fail "expected a second lane"
      in
      (match
         Asset_lane_controller.migrate_asset
           controller
           ctx
           target
           (Int64.add ctx.epoch 1L)
       with
       | Ok () -> ()
       | Error e -> Alcotest.fail ("migration failed: " ^ e));
      Alcotest.(check string) "moved to target lane" target.lane_id ctx.lane.lane_id)
;;

let () =
  Alcotest.run
    "asset_production"
    [ ( "production"
      , [ Alcotest.test_case "orchestration config and rules" `Quick test_orchestration_config
        ; Alcotest.test_case "feed adapter normalization" `Quick test_feed_adapter_normalization
        ; Alcotest.test_case "scripted remote executor and persistence" `Quick test_production_scripted_and_persistence
        ; Alcotest.test_case "native/file-bound serializable" `Quick test_native_file_bound_serializable
        ; Alcotest.test_case "lane placement and migration" `Quick test_lane_controller_placement_migration
        ; Alcotest.test_case "lane inspect returns v2 state" `Quick test_lane_inspect_state
        ] )
    ]
;;
