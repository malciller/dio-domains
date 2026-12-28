open Dio_strategies

let approx a b = Float.abs (a -. b) < 1e-9

let holds_eq a b =
  List.length a = List.length b
  && List.for_all2 (fun (t1, q1) (t2, q2) -> approx t1 t2 && approx q1 q2) a b
;;

let test_arm_then_outstanding () =
  (* positive balance delta cannot certify netting; fresh age keeps the hold *)
  let holds = Platform_accounting.arm_sell_hold ~holds:[] ~qty:2.0 ~now:100.0 in
  let holds', unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:None
      ~pin_holds:false
      ~allow_message_certify:true
      ~use_unnetted:true
      ~holds
      ~last_balance_delta:1.0
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "outstanding hold kept" true (approx unnetted 2.0);
  Alcotest.(check bool) "holds unchanged" true (holds_eq holds' [ 100.0, 2.0 ])
;;

let test_released_by_flat_message () =
  (* flat message after placement, fresh age -> hold retired *)
  let holds = [ 100.0, 2.0 ] in
  let holds', unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:None
      ~pin_holds:false
      ~allow_message_certify:true
      ~use_unnetted:true
      ~holds
      ~last_balance_delta:0.0
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "released" true (approx unnetted 0.0);
  Alcotest.(check bool) "no holds" true (holds' = [])
;;

let test_no_certify_on_flat () =
  (* With message-certification disabled (the gross/hold reconciliation path), a flat
     tradeable message must NOT retire a hold - a flat figure can be a buy fill offset by
     a same-window sell hold. Retirement then comes from an observed hold change or grace. *)
  let holds = [ 100.0, 2.0 ] in
  let holds', unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:None
      ~pin_holds:false
      ~allow_message_certify:false
      ~use_unnetted:true
      ~holds
      ~last_balance_delta:0.0
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "flat message does not certify" true (approx unnetted 2.0);
  Alcotest.(check bool) "hold kept" true (holds_eq holds' [ 100.0, 2.0 ])
;;

let test_balance_frame_overrides_tradeable_age () =
  (* Tradeable freshness cannot certify a hold; only a newer balance frame can. *)
  let holds = [ 100.0, 2.0 ] in
  let holds', unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:(Some 90.0)
      ~pin_holds:false
      ~allow_message_certify:true
      ~use_unnetted:true
      ~holds
      ~last_balance_delta:0.0
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "old balance frame keeps the hold" true (approx unnetted 2.0);
  Alcotest.(check bool) "holds unchanged" true (holds_eq holds' [ 100.0, 2.0 ]);
  let holds', unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:(Some 100.5)
      ~pin_holds:false
      ~allow_message_certify:true
      ~use_unnetted:true
      ~holds
      ~last_balance_delta:0.0
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "newer balance frame releases the hold" true (approx unnetted 0.0);
  Alcotest.(check bool) "hold retired" true (holds' = [])
;;

let test_released_by_grace () =
  (* dead feed (age None): the grace retires an old hold *)
  let holds = [ 100.0, 2.0 ] in
  let _, unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:None
      ~pin_holds:false
      ~allow_message_certify:true
      ~use_unnetted:true
      ~holds
      ~last_balance_delta:1.0
      ~now:120.0
      ~base_balance_age:None
  in
  Alcotest.(check bool) "grace expired" true (approx unnetted 0.0)
;;

let test_disabled () =
  let holds = [ 100.0, 2.0 ] in
  let holds', unnetted =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at:None
      ~pin_holds:false
      ~allow_message_certify:true
      ~use_unnetted:false
      ~holds
      ~last_balance_delta:1.0
      ~now:101.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "disabled returns zero" true (approx unnetted 0.0);
  Alcotest.(check bool) "disabled keeps holds" true (holds_eq holds' holds)
;;

let test_consume_fifo () =
  (* consume 1.5 oldest-first: first hold (1.0) fully, remainder (0.5) off the second *)
  let holds = [ 0.0, 1.0; 1.0, 2.0 ] in
  let holds' = Platform_accounting.consume_sell_hold_netting ~holds ~amount:1.5 in
  Alcotest.(check bool) "fifo partial" true (holds_eq holds' [ 1.0, 1.5 ])
;;

let test_unreflected_credit () =
  (* Credits are retired by value coverage or by sale, not by age. *)
  let credits = [ 100.0, 2.0; 50.0, 3.0 ] in
  let remaining, sum =
    Platform_accounting.unreflected_credit
      ~credits
      ~now:100.0
      ~base_balance_age:(Some 0.0)
  in
  Alcotest.(check bool) "sum keeps both credits" true (approx sum 5.0);
  Alcotest.(check bool) "no age-based pruning" true (holds_eq remaining credits)
;;

let test_committed_sell_base () =
  Alcotest.(check bool)
    "nets + venue-netted -> unnetted only"
    true
    (approx
       (Platform_accounting.effective_committed_sell_base
          ~balance_nets_open_order_holds:true
          ~hold_netted_from_venue_state:true
          ~ledger_total:10.0
          ~feed_total:4.0
          ~unnetted_hold:1.0)
       1.0);
  Alcotest.(check bool)
    "nets + feed loop -> ledger excess floored by unnetted"
    true
    (approx
       (Platform_accounting.effective_committed_sell_base
          ~balance_nets_open_order_holds:true
          ~hold_netted_from_venue_state:false
          ~ledger_total:10.0
          ~feed_total:4.0
          ~unnetted_hold:1.0)
       6.0);
  Alcotest.(check bool)
    "gross -> whole ledger"
    true
    (approx
       (Platform_accounting.effective_committed_sell_base
          ~balance_nets_open_order_holds:false
          ~hold_netted_from_venue_state:false
          ~ledger_total:10.0
          ~feed_total:4.0
          ~unnetted_hold:1.0)
       10.0)
;;

let test_persisted_levels () =
  Alcotest.(check int) "price key rounds" 1000000 (Platform_accounting.price_key 100.0);
  Alcotest.(check bool)
    "within tolerance"
    true
    (Platform_accounting.price_within_tolerance ~reference:100.0 100.005);
  Alcotest.(check bool)
    "outside tolerance"
    false
    (Platform_accounting.price_within_tolerance ~reference:100.0 100.02);
  let open_levels, missing =
    Platform_accounting.partition_persisted_sell_levels
      [ 100.0, 1.0; 110.0, 2.0 ]
      [ "a", 100.0, 1.0 ]
  in
  Alcotest.(check int) "open levels" 1 (List.length open_levels);
  Alcotest.(check int) "missing levels" 1 (List.length missing);
  let deduped =
    Platform_accounting.dedupe_persisted_sell_levels [ 100.0, 1.0; 100.005, 2.0 ]
  in
  Alcotest.(check bool) "dedupe within tolerance" true (holds_eq deduped [ 100.005, 2.0 ])
;;

let test_reserved_atomic () =
  let a = Platform_accounting.get_exchange_reserved_atomic "unittest-venue" in
  Platform_accounting.atomic_add a 2.5;
  Platform_accounting.atomic_add a 1.0;
  Alcotest.(check (float 0.0001)) "reserved atomic accumulates" 3.5 (Atomic.get a)
;;

let test_ghost_buy () =
  let base =
    Platform_accounting.is_ghost_buy
      ~open_buy_count:0
      ~inflight_cancel_buy:false
      ~inflight_buy:false
      ~is_amend_active:false
      ~now:100.0
      ~last_buy_ack_ts:80.0
  in
  Alcotest.(check bool) "ghost after grace, nothing open/in-flight" true base;
  Alcotest.(check bool)
    "not ghost while an open buy exists"
    false
    (Platform_accounting.is_ghost_buy
       ~open_buy_count:1
       ~inflight_cancel_buy:false
       ~inflight_buy:false
       ~is_amend_active:false
       ~now:100.0
       ~last_buy_ack_ts:80.0);
  Alcotest.(check bool)
    "not ghost within ack grace"
    false
    (Platform_accounting.is_ghost_buy
       ~open_buy_count:0
       ~inflight_cancel_buy:false
       ~inflight_buy:false
       ~is_amend_active:false
       ~now:100.0
       ~last_buy_ack_ts:95.0);
  Alcotest.(check bool)
    "not ghost while amending"
    false
    (Platform_accounting.is_ghost_buy
       ~open_buy_count:0
       ~inflight_cancel_buy:false
       ~inflight_buy:false
       ~is_amend_active:true
       ~now:100.0
       ~last_buy_ack_ts:80.0)
;;

let test_sellable_available () =
  (* One sizing basis for every venue. Staked base backs the reserve first; buy credits
     add base the venue has not netted; an un-netted sell hold removes base already
     offered. *)
  Alcotest.(check (float 0.000001))
    "venue free minus reserve and committed overlays"
    0.75
    (Platform_accounting.sellable_available
       ~venue_available:1.0
       ~unreflected_credit:0.1
       ~reserved_base:0.5
       ~staked_base:0.2
       ~unnetted_hold:0.05);
  Alcotest.(check (float 0.000001))
    "staked base backs the whole reserve"
    1.0
    (Platform_accounting.sellable_available
       ~venue_available:1.0
       ~unreflected_credit:0.0
       ~reserved_base:0.2
       ~staked_base:0.2
       ~unnetted_hold:0.0);
  Alcotest.(check (float 0.000001))
    "an uncovered reserve leaves nothing sellable"
    0.0
    (Platform_accounting.sellable_available
       ~venue_available:0.2
       ~unreflected_credit:0.0
       ~reserved_base:0.5
       ~staked_base:0.0
       ~unnetted_hold:0.0);
  Alcotest.(check (float 0.000001))
    "an unknown venue figure is not sellable"
    0.0
    (Platform_accounting.sellable_available
       ~venue_available:Float.nan
       ~unreflected_credit:1.0
       ~reserved_base:0.0
       ~staked_base:0.0
       ~unnetted_hold:0.0)
;;

let () =
  Alcotest.run
    "platform_accounting"
    [ ( "sell_hold"
      , [ Alcotest.test_case "arm then outstanding" `Quick test_arm_then_outstanding
        ; Alcotest.test_case
            "released by flat message"
            `Quick
            test_released_by_flat_message
        ; Alcotest.test_case
            "flat does not certify when disabled"
            `Quick
            test_no_certify_on_flat
        ; Alcotest.test_case
            "actual balance frame overrides tradeable age"
            `Quick
            test_balance_frame_overrides_tradeable_age
        ; Alcotest.test_case "released by grace" `Quick test_released_by_grace
        ; Alcotest.test_case "disabled" `Quick test_disabled
        ; Alcotest.test_case "consume FIFO" `Quick test_consume_fifo
        ] )
    ; ( "credit_and_ceiling"
      , [ Alcotest.test_case "unreflected credit" `Quick test_unreflected_credit
        ; Alcotest.test_case
            "effective committed sell base"
            `Quick
            test_committed_sell_base
        ] )
    ; ( "persisted_levels"
      , [ Alcotest.test_case "matching helpers" `Quick test_persisted_levels ] )
    ; ( "reserved_atomic"
      , [ Alcotest.test_case "atomic registry" `Quick test_reserved_atomic ] )
    ; ( "sellable_available"
      , [ Alcotest.test_case "one basis for every venue" `Quick test_sellable_available ]
      )
    ; "ghost_buy", [ Alcotest.test_case "grace predicate" `Quick test_ghost_buy ]
    ]
;;
