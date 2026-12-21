(* Tests for the Alpaca orderbook TOB semantics:
   - The top-of-book comes from the WebSocket quote stream ("q" messages). No REST
     snapshot polling, no ticker fallback.
   - Trade prints ("t" messages) are analytics while quotes flow: they never nudge a live
     book, so print volatility cannot move a resting rung.
   - The venue stops quoting at its session close while prints continue into extended
     hours. Once the last quote is older than [trade_tob_fallback_s], a print IS promoted
     to top-of-book (bid = ask = last print, zero size) - otherwise the book never ticks
     and the strategy never runs, which is a dead market rather than a cautious one. *)

let () = Random.self_init ()

let check_tob_eps eps expected got =
  let to_nested = function
    | Some (a, b, c, d) -> Some ((a, b), (c, d))
    | None -> None
  in
  let f = Alcotest.float eps in
  let p2 = Alcotest.pair f f in
  let p4 = Alcotest.pair p2 p2 in
  Alcotest.check (Alcotest.option p4) "top-of-book" (to_nested expected) (to_nested got)
;;

let check_tob = check_tob_eps 0.0
let handle raw = Alpaca.Orderbook.handle_message_str raw

let quote_msg symbol bid ask ts =
  Printf.sprintf
    "{\"T\":\"q\",\"S\":\"%s\",\"bp\":%.2f,\"bs\":10.0,\"ap\":%.2f,\"as\":10.0,\"t\":\"%s\"}"
    symbol
    bid
    ask
    ts
;;

let trade_msg symbol price ts =
  Printf.sprintf
    "{\"T\":\"t\",\"S\":\"%s\",\"p\":%.2f,\"s\":5.0,\"t\":\"%s\"}"
    symbol
    price
    ts
;;

let check_book symbol expected =
  let got = Alpaca.Orderbook.get_best_bid_ask symbol in
  check_tob expected got
;;

(* ---- Trade prints never publish TOB ------------------------------------- *)

let test_print_seeds_when_no_quote_has_arrived () =
  (* No quote yet: the print is the only price evidence, and without it the store has no
     valid TOB at all, so an extended-hours session could never start. *)
  let sym = "T_NOSEED" in
  handle (trade_msg sym 138.5 "2026-01-02T15:00:01Z");
  check_book sym (Some (138.5, 0.0, 138.5, 0.0))
;;

let test_print_never_moves_a_live_book () =
  let sym = "T_NOMOVE" in
  handle (quote_msg sym 140.0 141.0 "2026-01-02T15:00:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0));
  (* Prints on either side and inside the spread, all inside the fallback window. *)
  handle (trade_msg sym 142.0 "2026-01-02T15:00:01Z");
  handle (trade_msg sym 138.0 "2026-01-02T15:00:02Z");
  handle (trade_msg sym 140.5 "2026-01-02T15:00:03Z");
  (* Out-of-order print from a previous session. *)
  handle (trade_msg sym 130.0 "2026-01-02T14:59:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0))
;;

let test_print_promotes_after_the_quote_goes_stale () =
  let sym = "T_STALE" in
  let clock = ref 1_000.0 in
  Alpaca.Orderbook.set_arrival_clock_for_test (fun () -> !clock);
  handle (quote_msg sym 140.0 141.0 "2026-01-02T15:00:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0));
  (* The quote stream has been silent for the fallback window: this is the only price. *)
  clock := 1_061.0;
  handle (trade_msg sym 130.0 "2026-01-02T18:00:00Z");
  check_book sym (Some (130.0, 0.0, 130.0, 0.0));
  clock := 1_066.0;
  handle (trade_msg sym 131.0 "2026-01-02T18:00:05Z");
  check_book sym (Some (131.0, 0.0, 131.0, 0.0));
  (* A real quote takes the book back. *)
  clock := 1_067.0;
  handle (quote_msg sym 131.5 132.5 "2026-01-02T18:00:06Z");
  check_book sym (Some (131.5, 10.0, 132.5, 10.0));
  Alpaca.Orderbook.set_arrival_clock_for_test Unix.gettimeofday
;;

let test_wide_quote_uses_the_last_trade () =
  (* IEX books on thin names can be 10-30% wide; their mid is not a price. *)
  let sym = "T_WIDE" in
  handle (trade_msg sym 110.0 "2026-01-02T15:00:00Z");
  handle (quote_msg sym 100.0 120.0 "2026-01-02T15:00:01Z");
  check_book sym (Some (110.0, 0.0, 110.0, 0.0));
  (* A sane two-sided quote takes the book back. *)
  handle (quote_msg sym 109.5 110.5 "2026-01-02T15:00:02Z");
  check_book sym (Some (109.5, 10.0, 110.5, 10.0));
  (* An out-of-order print cannot drag the fallback price backwards. *)
  handle (quote_msg sym 100.0 120.0 "2026-01-02T15:00:03Z");
  handle (trade_msg sym 90.0 "2026-01-02T14:59:00Z");
  handle (quote_msg sym 100.0 120.0 "2026-01-02T15:00:04Z");
  check_book sym (Some (110.0, 0.0, 110.0, 0.0))
;;

let test_wide_quote_after_stale_trade_uses_fresh_mark () =
  (* A wide quote must not republish a minutes-old IEX print; the 2-second position mark
     is the fresher reference. *)
  let sym = "T_WIDE_STALE" in
  let clock = ref 1_000.0 in
  Alpaca.Orderbook.set_arrival_clock_for_test (fun () -> !clock);
  Alpaca.Balances.set_position_price_for_test sym 104.5;
  handle (trade_msg sym 110.0 "2026-01-02T15:00:00Z");
  clock := 1_120.0;
  handle (quote_msg sym 100.0 120.0 "2026-01-02T15:00:01Z");
  check_book sym (Some (104.5, 0.0, 104.5, 0.0));
  (* The wide quote is not a live quote: the next mark still promotes immediately. *)
  Alpaca.Balances.set_position_price_for_test sym 105.5;
  Alpaca.Orderbook.push_mark ~symbol:sym ~price:105.5;
  check_book sym (Some (105.5, 0.0, 105.5, 0.0));
  Alpaca.Orderbook.set_arrival_clock_for_test Unix.gettimeofday
;;

let test_grid_spread_cap_governs_the_mid () =
  (* The cap comes from the grid interval: 1% here, so a 1.8% book is rejected even though
     it would pass the 5% default. *)
  let sym = "T_CAP" in
  handle (trade_msg sym 105.0 "2026-01-02T15:00:00Z");
  Dio_exchange.Market_context.set_spread_cap ~exchange:"alpaca" ~coin:sym ~frac:0.01;
  handle (quote_msg sym 109.0 111.0 "2026-01-02T15:00:01Z");
  check_book sym (Some (105.0, 0.0, 105.0, 0.0));
  (* Inside the cap the mid wins. *)
  handle (quote_msg sym 109.9 110.1 "2026-01-02T15:00:02Z");
  check_book sym (Some (109.9, 10.0, 110.1, 10.0))
;;

let test_stale_quote_is_not_served () =
  (* A cached quote older than the max age is not a price: a thin name whose venue stopped
     quoting must fall back rather than re-arm the same rung forever. *)
  let sym = "T_TOO_OLD" in
  let clock = ref 1_000.0 in
  Alpaca.Orderbook.set_arrival_clock_for_test (fun () -> !clock);
  handle (quote_msg sym 140.0 141.0 "2026-01-02T15:00:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0));
  clock := 1_301.0;
  let got = Alpaca.Orderbook.get_best_bid_ask sym in
  Alcotest.check
    Alcotest.bool
    "a quote older than the max age is not used"
    true
    (got <> Some (140.0, 10.0, 141.0, 10.0));
  Alpaca.Orderbook.set_arrival_clock_for_test Unix.gettimeofday
;;

let test_quiet_quote_stamp_still_wins () =
  (* A quiet symbol's quote carries an old venue timestamp but is the current NBBO and
     just arrived. It must not be replaced by a print or the position mark. *)
  let sym = "T_QUIET" in
  let clock = ref 1_000.0 in
  Alpaca.Orderbook.set_arrival_clock_for_test (fun () -> !clock);
  handle (quote_msg sym 140.0 141.0 "2026-01-02T13:00:00Z");
  clock := 1_005.0;
  handle (trade_msg sym 142.0 "2026-01-02T14:30:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0));
  Alpaca.Orderbook.set_arrival_clock_for_test Unix.gettimeofday
;;

(* ---- Real quotes publish TOB -------------------------------------------- *)

let test_quote_publishes_bid_ask () =
  let sym = "Q_OK" in
  handle (quote_msg sym 140.0 141.0 "2026-01-02T15:00:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0))
;;

let test_later_quote_updates_book () =
  let sym = "Q_MOVE" in
  handle (quote_msg sym 140.0 141.0 "2026-01-02T15:00:00Z");
  check_book sym (Some (140.0, 10.0, 141.0, 10.0));
  handle (quote_msg sym 140.5 141.5 "2026-01-02T15:00:01Z");
  check_book sym (Some (140.5, 10.0, 141.5, 10.0))
;;

let test_one_sided_quote_merges_previous_side () =
  (* A "q" message with only one side fills in the other from the previous real quote (WS
     frames can carry a single-side update). *)
  let sym = "Q_ONESIDE" in
  handle (quote_msg sym 140.0 141.0 "2026-01-02T15:00:00Z");
  handle (quote_msg sym 140.1 0.0 "2026-01-02T15:00:01Z");
  check_book sym (Some (140.1, 10.0, 141.0, 10.0))
;;

(* ---- Json_scan port: parsing-edge equivalence ---------------------------- *)

let test_batch_array_processes_all_events () =
  (* A single frame can carry an array of events; every element must be applied in order
     (the last quote wins). *)
  let sym = "J_ARRAY" in
  handle
    (Printf.sprintf
       "[{\"T\":\"q\",\"S\":\"%s\",\"bp\":140.0,\"bs\":10.0,\"ap\":141.0,\"as\":10.0,\"t\":\"2026-01-02T15:00:00Z\"},{\"T\":\"q\",\"S\":\"%s\",\"bp\":142.0,\"bs\":12.0,\"ap\":143.0,\"as\":12.0,\"t\":\"2026-01-02T15:00:01Z\"}]"
       sym
       sym);
  check_book sym (Some (142.0, 12.0, 143.0, 12.0))
;;

let test_exponent_and_string_encoded_numbers () =
  (* Kraken/Alpaca feeds emit sizes as numbers (incl. 2.5e-3) and a few fields as strings;
     both shapes must decode to the same floats. *)
  let sym = "J_NUM" in
  handle
    (Printf.sprintf
       "{\"T\":\"q\",\"S\":\"%s\",\"bp\":\"140.50\",\"bs\":2.5e-3,\"ap\":141.25,\"as\":\"1e2\",\"t\":\"2026-01-02T15:00:00Z\"}"
       sym);
  check_tob_eps
    1e-9
    (Some (140.5, 0.0025, 141.25, 100.0))
    (Alpaca.Orderbook.get_best_bid_ask sym)
;;

let test_reordered_and_nested_fields () =
  (* Fields out of canonical order, plus a nested object that reuses the same key names
     ("t" and "T" appear inside "meta"). Field lookup must skip nested containers and
     match only top-level keys. *)
  let sym = "J_ORDER" in
  handle
    (Printf.sprintf
       "{\"as\":10.0,\"ap\":141.0,\"meta\":{\"t\":\"2026-01-01T00:00:00Z\",\"T\":\"x\"},\"bs\":10.0,\"bp\":140.0,\"S\":\"%s\",\"t\":\"2026-01-02T15:00:00Z\",\"T\":\"q\"}"
       sym);
  check_book sym (Some (140.0, 10.0, 141.0, 10.0))
;;

let () =
  Alcotest.run
    "alpaca_orderbook"
    [ ( "trade_promotes_only_when_quotes_stop"
      , [ Alcotest.test_case
            "print seeds the book before any quote"
            `Quick
            test_print_seeds_when_no_quote_has_arrived
        ; Alcotest.test_case
            "print never moves a live book"
            `Quick
            test_print_never_moves_a_live_book
        ; Alcotest.test_case
            "print promotes once the quote stream stops"
            `Quick
            test_print_promotes_after_the_quote_goes_stale
        ; Alcotest.test_case
            "a stale cached quote is not used"
            `Quick
            test_stale_quote_is_not_served
        ; Alcotest.test_case
            "a quiet quote stamp is not replaced by a print"
            `Quick
            test_quiet_quote_stamp_still_wins
        ; Alcotest.test_case
            "a wide quote falls back to the last trade"
            `Quick
            test_wide_quote_uses_the_last_trade
        ; Alcotest.test_case
            "a wide quote after a stale trade uses the fresh mark"
            `Quick
            test_wide_quote_after_stale_trade_uses_fresh_mark
        ; Alcotest.test_case
            "the grid spread cap governs the mid"
            `Quick
            test_grid_spread_cap_governs_the_mid
        ] )
    ; ( "quote_publishes_tob"
      , [ Alcotest.test_case "quote publishes bid/ask" `Quick test_quote_publishes_bid_ask
        ; Alcotest.test_case
            "later quote updates the book"
            `Quick
            test_later_quote_updates_book
        ; Alcotest.test_case
            "one-sided quote merges the previous side"
            `Quick
            test_one_sided_quote_merges_previous_side
        ] )
    ; ( "json_scan_port"
      , [ Alcotest.test_case
            "batch array applies every event in order"
            `Quick
            test_batch_array_processes_all_events
        ; Alcotest.test_case
            "exponent and string-encoded numbers decode"
            `Quick
            test_exponent_and_string_encoded_numbers
        ; Alcotest.test_case
            "reordered and nested fields resolve to top-level keys"
            `Quick
            test_reordered_and_nested_fields
        ] )
    ]
;;
