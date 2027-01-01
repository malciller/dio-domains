open Dio_runtime
open Dio_asset_runtime
open Runtime_protocol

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

let accepted ~seq ~effect_id ~order_id =
  Order
    { task_id = "btc"; seq; effect_id
    ; kind = Accepted { order_id; client_order_id = Printf.sprintf "dio-btc-%Ld" effect_id }
    }
;;

let filled ~seq ~order_id ~qty ~price =
  Order { task_id = "btc"; seq; effect_id = 0L; kind = Filled { order_id; qty; price } }
;;

let test_codec_roundtrip () =
  let c = config () in
  let s = Asset_types.initial ~id:"btc" c in
  let s, effects, _ =
    Asset_decide.step
      s
      c
      [ book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L
      ; balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L
      ]
  in
  Alcotest.(check int) "one buy effect" 1 (List.length effects);
  let ev =
    match effects with
    | [ e ] -> accepted ~seq:1L ~effect_id:e.effect_id ~order_id:"o-1"
    | _ -> Alcotest.fail "expected one effect"
  in
  let s, _, _ = Asset_decide.step s c [ ev ] in
  Alcotest.(check bool) "invariant" true (Asset_types.invariant s);
  let raw = Asset_codec.encode s in
  let s2 = Asset_codec.decode raw in
  Alcotest.(check string) "roundtrip deterministic" raw (Asset_codec.encode s2);
  (* Continue both and compare effect streams. *)
  let ev2 = filled ~seq:2L ~order_id:"o-1" ~qty:0.02 ~price:99.0 in
  let s, eff1, _ = Asset_decide.step s c [ ev2 ] in
  let s2, eff2, _ = Asset_decide.step s2 c [ ev2 ] in
  let kind_key (e : effect) =
    Runtime_protocol.encode_intent
      { task_id = ""; effect_id = 0L; owner_epoch = 0L; kind = e.intent }
  in
  Alcotest.(check int) "same effect count" (List.length eff1) (List.length eff2);
  List.iter2
    (fun (a : effect) (b : effect) ->
      Alcotest.(check int64) "same effect id" a.effect_id b.effect_id;
      Alcotest.(check string) "same intent" (kind_key a) (kind_key b))
    eff1
    eff2;
  Alcotest.(check string) "continued encode" (Asset_codec.encode s) (Asset_codec.encode s2)
;;

let scripted_steps () =
  [ [ book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L
    ; balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L
    ]
  ; [ accepted ~seq:1L ~effect_id:1L ~order_id:"o-1" ]
  ; [ filled ~seq:2L ~order_id:"o-1" ~qty:0.02 ~price:99.0 ]
  ; [ accepted ~seq:3L ~effect_id:2L ~order_id:"o-2" ]
  ; [ accepted ~seq:4L ~effect_id:3L ~order_id:"o-3" ]
  ; [ filled ~seq:5L ~order_id:"o-3" ~qty:0.02 ~price:100.0 ]
  ]
;;

let run_steps c initial steps =
  let s = ref initial in
  let all_effects = ref [] in
  List.iter
    (fun events ->
      let s', effects, _ = Asset_decide.step !s c events in
      s := s';
      all_effects := !all_effects @ [ effects ])
    steps;
  !s, !all_effects
;;

let test_restore_every_step () =
  let c = config () in
  let initial = Asset_types.initial ~id:"btc" c in
  let steps = scripted_steps () in
  let final, expected = run_steps c initial steps in
  let expected_encoded = Asset_codec.encode final in
  let key_list xs =
    List.map (fun es -> List.map Runtime_protocol.encode_effect es) xs
  in
  List.iter
    (fun cut ->
      let prefix = List.filteri (fun i _ -> i < cut) steps in
      let suffix = List.filteri (fun i _ -> i >= cut) steps in
      let s0, _ = run_steps c (Asset_types.initial ~id:"btc" c) prefix in
      let restored = Asset_codec.decode (Asset_codec.encode s0) in
      Alcotest.(check bool) "restored invariant" true (Asset_types.invariant restored);
      let endpoint, effects = run_steps c restored suffix in
      let expected_suffix = List.filteri (fun i _ -> i >= cut) expected in
      Alcotest.(check (list (list string)))
        (Printf.sprintf "effects from step %d" cut)
        (key_list expected_suffix)
        (key_list effects);
      Alcotest.(check string)
        (Printf.sprintf "final state from step %d" cut)
        expected_encoded
        (Asset_codec.encode endpoint))
    (List.init (List.length steps + 1) (fun i -> i))
;;

let test_duplicate_event_idempotent () =
  let c = config () in
  let s = Asset_types.initial ~id:"btc" c in
  let s, _, _ =
    Asset_decide.step
      s
      c
      [ book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L
      ; balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L
      ]
  in
  let ev = accepted ~seq:1L ~effect_id:1L ~order_id:"o-1" in
  let s, _, _ = Asset_decide.step s c [ ev ] in
  let s_after_dup, dup_eff, _ = Asset_decide.step s c [ ev ] in
  Alcotest.(check int) "no duplicate effect" 0 (List.length dup_eff);
  Alcotest.(check string)
    "state unchanged"
    (Asset_codec.encode s)
    (Asset_codec.encode s_after_dup)
;;

let test_overlay_carry_native () =
  let base = config () in
  let overlay_cfg =
    { base with
      strategy_kind =
        Asset_types.Overlay
          { (Asset_types.default_overlay_config) with
            start_ratio_pct = 5.0
          ; add_threshold_pct = 2.5
          ; hedge_symbol = Some "BTC-PERP"
          }
    }
  in
  let ev_book = book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L in
  let ev_bal = balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L in
  let s = Asset_types.initial ~id:"btc" overlay_cfg in
  let s, _, _ = Asset_decide.step s overlay_cfg [ ev_book; ev_bal ] in
  let pos =
    Asset_events.position_event
      ~source:"venue"
      ~seq:1L
      { Asset_events.inventory = 1.0
      ; entry_price = 100.0
      ; funding_apr = 0.01
      ; position_ts_ns = 2_000L
      }
  in
  let s, effects, _ = Asset_decide.step s overlay_cfg [ pos ] in
  (match effects with
   | [ e ] ->
     (match e.intent with
      | Place { symbol; side = Sell; _ } ->
        Alcotest.(check string) "hedge symbol" "BTC-PERP" symbol
      | _ -> Alcotest.fail "expected overlay hedge sell")
   | _ -> Alcotest.fail "expected one overlay hedge effect");
  ignore s;
  (* Carry opens and closes on funding/basis transitions. *)
  let carry_cfg =
    { base with
      strategy_kind =
        Asset_types.Carry
          { (Asset_types.default_carry_config) with
            hedge_symbol = "BTC-PERP"
          ; funding_apr_threshold = 0.05
          ; basis_premium = 0.01
          ; exit_funding_apr = 0.0
          ; exit_basis_premium = -0.01
          }
    }
  in
  let s = Asset_types.initial ~id:"btc" carry_cfg in
  let s, _, _ = Asset_decide.step s carry_cfg [ ev_book; ev_bal ] in
  let funding ~seq ~apr ~basis ~ts =
    Asset_events.funding_event
      ~source:"venue"
      ~seq
      { Asset_events.apr; basis; funding_ts_ns = ts }
  in
  let s, effects, _ = Asset_decide.step s carry_cfg [ funding ~seq:1L ~apr:0.1 ~basis:0.02 ~ts:2_000L ] in
  Alcotest.(check int) "carry opens two legs" 2 (List.length effects);
  Alcotest.(check bool) "carry open" true s.strat.carry_open;
  let s, effects, _ =
    Asset_decide.step s carry_cfg [ funding ~seq:2L ~apr:0.0 ~basis:(-0.02) ~ts:3_000L ]
  in
  Alcotest.(check int) "carry closes two legs" 2 (List.length effects);
  Alcotest.(check bool) "carry closed" false s.strat.carry_open;
  (* Duplicate venue sequence is ignored and state round-trips. *)
  let s2, effects_dup, _ =
    Asset_decide.step s carry_cfg [ funding ~seq:2L ~apr:0.9 ~basis:0.9 ~ts:4_000L ]
  in
  Alcotest.(check int) "duplicate venue seq ignored" 0 (List.length effects_dup);
  Alcotest.(check string) "state marks roundtrip"
    (Asset_codec.encode s)
    (Asset_codec.encode s2);
;;

let test_overlay_carry_native_file_bound_fields () =
  let base = config () in
  let ev_book seq p =
    book seq ~bid:(p -. 0.05) ~ask:(p +. 0.05) ~ts:(Int64.mul seq 1_000L)
  in
  let ev_bal = balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L in
  let pos_event inv funding =
    Asset_events.position_event ~source:"venue" ~seq:1L
      { Asset_events.inventory = inv
      ; entry_price = 100.0
      ; funding_apr = funding
      ; position_ts_ns = 2_000L
      }
  in
  let ov_base =
    { base with
      strategy_kind =
        Asset_types.Overlay
          { (Asset_types.default_overlay_config) with
            start_ratio_pct = 5.0
          ; add_threshold_pct = 2.5
          ; max_ratio_pct = 75.0
          ; short_tp_roe = 5.0
          ; hedge_symbol = Some "BTC-PERP"
          ; hedge_exchange = Some "lighter"
          ; max_adds = 3
          ; leverage = 1.0
          }
    }
  in
  let s = Asset_types.initial ~id:"btc" ov_base in
  let s, _, _ = Asset_decide.step s ov_base [ ev_book 1L 100.0; ev_bal ] in
  let s, effects, _ = Asset_decide.step s ov_base [ pos_event 1.0 0.01 ] in
  (match effects with
   | [ e ] ->
     (match e.intent with
      | Place { symbol; side = Sell; _ } ->
        Alcotest.(check string) "overlay hedge exchange+symbol" "lighter:BTC-PERP" symbol
      | _ -> Alcotest.fail "expected overlay sell")
   | _ -> Alcotest.fail "expected one overlay open");
  let ov_fund =
    { ov_base with
      strategy_kind =
        Asset_types.Overlay
          { (match ov_base.strategy_kind with
             | Asset_types.Overlay o -> o
             | _ -> Asset_types.default_overlay_config) with
            funding_apr_threshold = 0.5
          }
    }
  in
  let sf = Asset_types.initial ~id:"btc" ov_fund in
  let sf, _, _ = Asset_decide.step sf ov_fund [ ev_book 1L 100.0; ev_bal ] in
  let _, eff_fund, _ = Asset_decide.step sf ov_fund [ pos_event 1.0 0.01 ] in
  Alcotest.(check int) "funding threshold blocks overlay" 0 (List.length eff_fund);
  let ov_max =
    { ov_base with
      strategy_kind =
        Asset_types.Overlay
          { (match ov_base.strategy_kind with
             | Asset_types.Overlay o -> o
             | _ -> Asset_types.default_overlay_config) with
            max_ratio_pct = 5.0
          }
    }
  in
  let sm = Asset_types.initial ~id:"btc" ov_max in
  let sm, _, _ = Asset_decide.step sm ov_max [ ev_book 1L 100.0; ev_bal ] in
  let _, eff_max, _ = Asset_decide.step sm ov_max [ pos_event 1.0 0.01 ] in
  Alcotest.(check int) "max ratio blocks overlay" 0 (List.length eff_max);
  let _, eff_close, _ = Asset_decide.step s ov_base [ ev_book 2L 93.0 ] in
  (match eff_close with
   | [ e ] ->
     (match e.intent with
      | Place { side = Buy; _ } -> ()
      | _ -> Alcotest.fail "expected ROI take-profit buy")
   | _ -> Alcotest.fail "expected ROI take-profit effect");
  let carry_cfg share =
    { base with
      strategy_kind =
        Asset_types.Carry
          { Asset_types.funding_apr_threshold = 0.05
          ; basis_premium = 0.01
          ; exit_funding_apr = 0.0
          ; exit_basis_premium = -0.01
          ; recycle_share = share
          ; hedge_exchange = "lighter"
          ; hedge_symbol = "ETH-PERP"
          }
    }
  in
  let funding_event ~seq ~apr ~basis =
    Asset_events.funding_event ~source:"venue" ~seq
      { Asset_events.apr; basis; funding_ts_ns = 2_000L }
  in
  let run_carry share =
    let cfg = carry_cfg share in
    let s = Asset_types.initial ~id:"btc" cfg in
    let s, _, _ = Asset_decide.step s cfg [ ev_book 1L 100.0; ev_bal ] in
    let s, open_eff, _ =
      Asset_decide.step s cfg [ funding_event ~seq:1L ~apr:0.1 ~basis:0.02 ]
    in
    let symbols =
      List.map
        (fun (e : effect) ->
          match e.intent with
          | Place { symbol; side = Sell; _ } -> symbol
          | _ -> "")
        open_eff
    in
    Alcotest.(check bool)
      "carry hedge symbol prefixed"
      true
      (List.mem "lighter:ETH-PERP" symbols);
    let s, _, _ = Asset_decide.step s cfg [ ev_book 2L 90.0 ] in
    let s, close_eff, _ =
      Asset_decide.step s cfg [ funding_event ~seq:2L ~apr:0.0 ~basis:(-0.02) ]
    in
    Alcotest.(check int) "carry closes two legs" 2 (List.length close_eff);
    s.Asset_types.strat.accumulated_profit
  in
  let low_share = run_carry 0.25 in
  let high_share = run_carry 0.75 in
  Alcotest.(check bool)
    "recycle_share scales recycled profit"
    true
    (high_share > low_share);
  let program_source =
    let json =
      `Assoc
        [ "name", `String "test_file_strategy"
        ; "version", `Int 1
        ; "params", `Assoc [ "qty", `Assoc [ "type", `String "float"; "default", `Float 0.05 ] ]
        ; "state", `Assoc [ "armed", `Assoc [ "type", `String "bool"; "persist", `Bool true ] ]
        ; "steps"
        , `List
            [ `Assoc
                [ "id", `String "gate"
                ; "when", `Assoc [ "event", `String "book.updates" ]
                ; "then"
                , `List
                    [ `Assoc
                        [ "action", `String "set_gate"
                        ; "args", `Assoc [ "name", `String "armed"; "value", `String "true" ]
                        ]
                    ]
                ]
            ; `Assoc
                [ "id", `String "order"
                ; "when"
                , `Assoc
                    [ "all"
                    , `List
                        [ `Assoc [ "event", `String "book.updates" ]
                        ; `Assoc [ "expr", `String "$state.armed" ]
                        ]
                    ]
                ; "then"
                , `List
                    [ `Assoc
                        [ "action", `String "order_replace"
                        ; "args"
                        , `Assoc
                            [ "side", `String "buy"
                            ; "qty", `String "$params.qty"
                            ; "price", `String "($platform.bid * 0.98)"
                            ; "dedup_key", `String "fb"
                            ]
                        ]
                    ]
                ]
            ]
        ]
    in
    Yojson.Basic.to_string json
  in
  let raw_of cfg = Asset_types.encode_config cfg in
  let with_decoded_config cfg =
    let raw = raw_of cfg in
    try Asset_types.decode_config raw with
    | exn ->
      let hex = String.concat "" (List.init (String.length raw) (fun i -> Printf.sprintf "%02x" (Char.code raw.[i]))) in
      Alcotest.fail (Printexc.to_string exn ^ " raw=" ^ hex ^ "\n" ^ Printexc.get_backtrace ())
  in
  let native_cfg =
    with_decoded_config
      { base with
        strategy_kind =
          Asset_types.Native
            { Asset_types.strategy_file = "strategies/jacobs_ladder.strategy"
            ; seed = 7L
            ; qty = 0.05
            ; grid_interval_pct = 2.0
            }
      ; strategy_file_source = program_source
      }
  in
  (match native_cfg.Asset_types.file_ast with
   | Some _ -> ()
   | None -> Alcotest.fail ("native AST failed to decode: " ^ native_cfg.strategy_file_source));
  let sn = Asset_types.initial ~id:"btc" native_cfg in
  let _, native_eff, _ = Asset_decide.step sn native_cfg [ ev_book 1L 100.0; ev_bal ] in
  (match native_eff with
   | [ e ] ->
     (match e.intent with
      | Place { qty; price; _ } ->
        Alcotest.(check (float 1e-9)) "native program qty" 0.05 qty;
        Alcotest.(check bool) "native program price below bid" true (price < 99.0)
      | _ -> Alcotest.fail "expected native place")
   | _ -> Alcotest.fail "expected one native effect");
  let file_cfg =
    with_decoded_config
      { base with
        strategy_kind = Asset_types.File_bound "test_file_strategy"
      ; native_initial_state = [ "armed", 1.0; "param.qty", 0.05 ]
      ; strategy_file_source = program_source
      }
  in
  let sfile = Asset_types.initial ~id:"btc" file_cfg in
  let sfile, file_eff, _ = Asset_decide.step sfile file_cfg [ ev_book 1L 100.0; ev_bal ] in
  (match file_eff with
   | [ e ] ->
     (match e.intent with
      | Place { qty; _ } -> Alcotest.(check (float 1e-9)) "file program param qty" 0.05 qty
      | _ -> Alcotest.fail "expected file-bound place")
   | _ -> Alcotest.fail "expected one file-bound effect");
  Alcotest.(check bool) "file state advanced" true
    (List.mem_assoc "file_step" sfile.strat.file_state);
  Alcotest.(check string) "file program state gate" "true"
    (match List.assoc_opt "armed" sfile.strat.file_strings with
     | Some v -> v
     | None ->
       (match List.assoc_opt "armed" sfile.strat.file_state with
        | Some f -> if f <> 0.0 then "true" else "false"
        | None -> ""))
;;

let test_strategy_script_program () =
  let script =
    {|strategy script_program
version 1

remembers:
  armed: bool
  prior: float

tunable:
  qty: float = 0.05

when book.updates:

  arm:
    if not armed:
      armed = true
      prior = 1.0

  place:
    if armed and $platform.open.buy.count == 0:
      order.replace(side: "buy", qty: $params.qty, price: $platform.bid * 0.98, dedup_key: "script")
|}
  in
  let ast =
    match Dio_strategies.Strategy_script.parse_string script with
    | Ok f -> f
    | Error e -> Alcotest.fail ("strategy script parse failed: " ^ e)
  in
  let source =
    Yojson.Basic.to_string (Dio_strategies.Strategy_file.to_json ast)
  in
  let base = config () in
  let cfg =
    Asset_types.decode_config
      (Asset_types.encode_config
         { base with
           strategy_kind = Asset_types.File_bound "script_program"
         ; strategy_file_source = source
         })
  in
  let s = Asset_types.initial ~id:"btc" cfg in
  let s, effects, _ =
    Asset_decide.step
      s
      cfg
      [ book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L
      ; balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L
      ]
  in
  (match effects with
   | [ e ] ->
     (match e.intent with
      | Place { side = Buy; qty; price; _ } ->
        Alcotest.(check (float 1e-9)) "script program qty" 0.05 qty;
        Alcotest.(check bool) "script program price" true (price < 99.0)
      | _ -> Alcotest.fail "expected script program buy place")
   | _ -> Alcotest.fail "expected one script program effect");
  Alcotest.(check bool) "script gate persisted" true
    (List.assoc_opt "armed" s.strat.file_state = Some 1.0
     || List.assoc_opt "armed" s.strat.file_strings = Some "true");
  let encoded = Asset_codec.encode s in
  let restored = Asset_codec.decode encoded in
  Alcotest.(check string) "script state roundtrip" encoded (Asset_codec.encode restored);
  (* A non-book event must not satisfy the script's book trigger. *)
  let balance_only =
    [ balance 2L ~base:0.0 ~quote:1000.0 ~ts:2_000L ]
  in
  let _, no_effects, _ = Asset_decide.step restored cfg balance_only in
  Alcotest.(check int) "script trigger gate" 0 (List.length no_effects)
;;

let test_oracle_gate () =
  let c = config () in
  let s = Asset_types.initial ~id:"btc" c in
  let oracle_event ~seq ~active ~ts =
    Asset_events.oracle_event ~source:"oracle" ~seq
      { Asset_events.active; oracle_ts_ns = ts }
  in
  let s, effects, _ =
    Asset_decide.step
      s
      c
      [ book 1L ~bid:100.0 ~ask:100.1 ~ts:1_000L
      ; balance 1L ~base:0.0 ~quote:1000.0 ~ts:1_000L
      ; oracle_event ~seq:1L ~active:false ~ts:1_000L
      ]
  in
  Alcotest.(check int) "oracle inactive suppresses effects" 0 (List.length effects);
  (match s.phase with
   | Asset_types.Halted r -> Alcotest.(check string) "oracle halt" "oracle_inactive" r
   | _ -> Alcotest.fail "expected halt on inactive oracle");
  let s, effects, _ =
    Asset_decide.step s c [ oracle_event ~seq:2L ~active:true ~ts:2_000L ]
  in
  (match s.phase with
   | Asset_types.Trading -> ()
   | _ -> Alcotest.fail "oracle active did not resume trading");
  Alcotest.(check bool) "resumed decision" true (List.length effects > 0)
;;

let () =
  Alcotest.run
    "asset_task"
    [ ( "asset"
      , [ Alcotest.test_case "codec roundtrip" `Quick test_codec_roundtrip
        ; Alcotest.test_case "restore every step" `Quick test_restore_every_step
        ; Alcotest.test_case "duplicate event idempotent" `Quick test_duplicate_event_idempotent
        ; Alcotest.test_case "overlay/carry/native/feed" `Quick test_overlay_carry_native
        ; Alcotest.test_case "strategy script program" `Quick test_strategy_script_program
        ; Alcotest.test_case "oracle gate" `Quick test_oracle_gate
        ; Alcotest.test_case "overlay/carry/native/file-bound fields" `Quick
            test_overlay_carry_native_file_bound_fields
        ] )
    ]
;;
