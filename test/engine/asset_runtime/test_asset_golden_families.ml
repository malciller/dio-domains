open Dio_engine
open Dio_asset_runtime
open Dio_runtime
open Runtime_protocol

module U = Yojson.Basic.Util

let int_field name json = json |> U.member name |> U.to_int
let float_field ?default name json =
  match U.member name json with
  | `Null -> Option.value default ~default:0.0
  | v -> U.to_float v
;;
let int64_field name json = Int64.of_int (int_field name json)
let string_field name json = json |> U.member name |> U.to_string
let bool_field name json = json |> U.member name |> U.to_bool

let event_of_json json =
  let source = match U.member "source" json with `String s -> s | _ -> "" in
  let seq = Int64.of_int (match U.member "seq" json with `Int i -> i | _ -> 1) in
  match string_field "kind" json with
  | "book" ->
    let source = if source = "" then "market" else source in
    Asset_events.book_event ~source ~seq
      { Asset_events.bid = float_field "bid" json
      ; ask = float_field "ask" json
      ; bid_qty = float_field ~default:1.0 "bid_qty" json
      ; ask_qty = float_field ~default:1.0 "ask_qty" json
      ; ts_ns = int64_field "ts_ns" json
      }
  | "balance" ->
    let source = if source = "" then "account" else source in
    Asset_events.balance_event ~source ~seq
      { Asset_events.base = float_field "base" json
      ; quote = float_field "quote" json
      ; ts_ns = int64_field "ts_ns" json
      }
  | "funding" ->
    let source = if source = "" then "venue" else source in
    Asset_events.funding_event ~source ~seq
      { Asset_events.apr = float_field "apr" json
      ; basis = float_field "basis" json
      ; funding_ts_ns = int64_field "ts_ns" json
      }
  | "position" ->
    let source = if source = "" then "venue" else source in
    Asset_events.position_event ~source ~seq
      { Asset_events.inventory = float_field "inventory" json
      ; entry_price = float_field "entry_price" json
      ; funding_apr = float_field "funding_apr" json
      ; position_ts_ns = int64_field "ts_ns" json
      }
  | "oracle" ->
    let source = if source = "" then "oracle" else source in
    Asset_events.oracle_event ~source ~seq
      { Asset_events.active = bool_field "active" json
      ; oracle_ts_ns = int64_field "ts_ns" json
      }
  | "control" -> Control (string_field "value" json)
  | "timer" -> Timer { deadline_ns = int64_field "ts_ns" json }
  | other -> failwith ("unknown golden event kind: " ^ other)
;;

let expected_of_json json =
  let op = string_field "op" json in
  let symbol = string_field "symbol" json in
  let side =
    match U.member "side" json with
    | `String "buy" -> Buy
    | `String "sell" -> Sell
    | _ -> Buy
  in
  let price = float_field "price" json in
  let qty = float_field "qty" json in
  let order_id = Option.value (U.to_string_option (U.member "order_id" json)) ~default:"" in
  match op with
  | "place" -> Asset_parity.canonical_intent (Place { symbol; side; price; qty })
  | "amend" -> Asset_parity.canonical_intent (Amend { symbol; order_id; price; qty })
  | "cancel" -> Asset_parity.canonical_intent (Cancel { symbol; order_id })
  | other -> failwith ("unknown golden effect op: " ^ other)
;;

let base_config () =
  { (Asset_types.default_config
       ~exchange:"hyperliquid"
       ~symbol:"BTC/USD"
       ~base_asset:"BTC"
       ~quote_asset:"USD") with
    qty = 0.02
  ; grid_interval_pct = 1.0
  ; price_increment = 0.01
  ; qty_increment = 0.0001
  ; min_qty = 0.0
  ; min_notional = 1.0
  ; sell_mult = 1.0
  }
;;

let with_program (cfg : Asset_types.config) (program_json : Yojson.Basic.t) kind =
  let ast =
    match Dio_strategies.Strategy_file.parse program_json with
    | ast -> ast
    | exception exn -> failwith ("golden program parse: " ^ Printexc.to_string exn)
  in
  let initial = Asset_orchestration.strategy_file_initial_state ast in
  { cfg with
    strategy_kind = kind ast
  ; native_initial_state = initial
  ; strategy_file_source = Yojson.Basic.to_string program_json
  ; file_ast = Some ast
  }
;;

let config_of_fixture (json : Yojson.Basic.t) =
  let base = base_config () in
  let family = string_field "family" json in
  match family with
  | "overlay" ->
    { base with
      strategy = "overlay"
    ; qty = 0.05
    ; strategy_kind =
        Asset_types.Overlay
          { Asset_types.start_ratio_pct = 5.0
          ; add_threshold_pct = 2.5
          ; max_ratio_pct = 75.0
          ; short_tp_roe = 5.0
          ; funding_apr_threshold = 0.05
          ; hedge_symbol = Some "BTC-PERP"
          ; hedge_exchange = Some "hyperliquid"
          ; max_adds = 3
          ; leverage = 1.0
          }
    }
  | "carry" ->
    { base with
      strategy = "carry"
    ; strategy_kind =
        Asset_types.Carry
          { Asset_types.funding_apr_threshold = 0.05
          ; basis_premium = 0.01
          ; exit_funding_apr = 0.02
          ; exit_basis_premium = 0.0
          ; recycle_share = 0.5
          ; hedge_exchange = "hyperliquid"
          ; hedge_symbol = "ETH-PERP"
          }
    }
  | "native" ->
    with_program
      { base with qty = 0.05 }
      (U.member "program" json)
      (fun ast ->
        Asset_types.Native
          { Asset_types.strategy_file = ast.Dio_strategies.Strategy_file.name
          ; seed = 7L
          ; qty = 0.05
          ; grid_interval_pct = 2.0
          })
  | "file_bound" ->
    let accumulation_buffer =
      match U.member "fng" json with
      | `Assoc _ ->
        let fng_value = U.member "value" (U.member "fng" json) |> U.to_float in
        let fng_range =
          match U.member "range" (U.member "fng" json) |> U.to_list with
          | [ `Float lo; `Float hi ] -> lo, hi
          | [ `Int lo; `Int hi ] -> float_of_int lo, float_of_int hi
          | _ -> failwith "fng range must have two numbers"
        in
        Asset_orchestration.resolve_accumulation_buffer ~fng:fng_value fng_range
      | _ ->
        (match U.member "config_accumulation_buffer" json with
         | `Null -> 1.0
         | v -> U.to_float v)
    in
    with_program
      { base with qty = 0.05; accumulation_buffer }
      (U.member "program" json)
      (fun ast -> Asset_types.File_bound ast.Dio_strategies.Strategy_file.name)
  | "grid" | "oracle" -> base
  | other -> failwith ("unknown golden family: " ^ other)
;;

let check_expected_state step state json =
  match U.member "expected_state" json with
  | `Null -> ()
  | `Assoc fields ->
    List.iter
      (fun (key, v) ->
        match key, v with
        | "phase", `String expected ->
          let actual =
            match state.Asset_types.phase with
            | Asset_types.Warming -> "warming"
            | Asset_types.Trading -> "trading"
            | Asset_types.Halted reason -> "halted:" ^ reason
          in
          Alcotest.(check string) (Printf.sprintf "step %d phase" step) expected actual
        | "carry_open", `Bool expected ->
          Alcotest.(check bool)
            (Printf.sprintf "step %d carry_open" step)
            expected
            state.Asset_types.strat.carry_open
        | "accumulated_profit", `Float expected ->
          let actual = state.Asset_types.strat.accumulated_profit in
          Alcotest.(check bool)
            (Printf.sprintf "step %d accumulated_profit %.6g ~ %.6g" step actual expected)
            true
            (Float.abs (actual -. expected) <= 1e-9)
        | k, _ -> Alcotest.fail ("unknown expected_state key: " ^ k))
      fields
  | _ -> Alcotest.fail "expected_state must be an object"
;;

let run_fixture name =
  let path = Filename.concat "fixtures/asset_golden/families" name in
  let json = Yojson.Basic.from_file path in
  let config = config_of_fixture json in
  let steps = U.to_list (U.member "steps" json) in
  let state = ref (Asset_types.initial ~id:config.symbol config) in
  List.iteri
    (fun index step_json ->
      let events =
        U.to_list (U.member "events" step_json) |> List.map event_of_json
      in
      let expected =
        U.to_list (U.member "expected" step_json) |> List.map expected_of_json
      in
      let next, effects, _ = Asset_decide.step !state config events in
      let actual = Asset_parity.canonical_effects effects in
      (match Asset_parity.compare_canonical ~step:index ~expected ~actual with
       | Ok () -> ()
       | Error d ->
         Alcotest.fail
           (Printf.sprintf "%s: %s" name (Asset_parity.format_divergence d)));
      Alcotest.(check bool)
        (Printf.sprintf "%s step %d invariant" name index)
        true
        (Asset_types.invariant next);
      let restored =
        Asset_codec.decode (Asset_codec.encode next)
      in
      Alcotest.(check string)
        (Printf.sprintf "%s step %d codec roundtrip" name index)
        (Asset_codec.encode next)
        (Asset_codec.encode restored);
      check_expected_state index next step_json;
      state := restored)
    steps
;;

let test_fixture name () = run_fixture name

let fixtures =
  [ "overlay_funding_cycles.json"
  ; "carry_funding_recycle.json"
  ; "oracle_halt_resume.json"
  ; "native_program.json"
  ; "file_bound_program.json"
  ; "fng_accumulation_buffer.json"
  ]
;;

let () =
  Alcotest.run
    "asset_golden_families"
    [ ( "families"
      , List.map
          (fun name ->
            Alcotest.test_case name `Quick (test_fixture name))
          fixtures )
    ]
;;
