(* Holdings pause-state tests: the dashboard's paused status must reflect the capital
   oracle's INACTIVE verdict (the oracle-paused state), not just the grid's internal
   capital-low flag - an asset the oracle says cannot fund its first buy is paused even
   when the grid state is quiet. *)

let order_json ?(owner = "grid") id price qty =
  `Assoc
    [ "id", `String id; "price", `Float price; "qty", `Float qty; "owner", `String owner ]
;;

let strategy_json
  ?(oracle = `Null)
  ?(capital_low = false)
  ?(market_closed = false)
  ?(buy_orders = [])
  ()
  =
  `Assoc
    [ "exchange", `String "hyperliquid"
    ; ( "strategy"
      , `Assoc
          [ "type", `String "Ladder"
          ; "capital_low", `Bool capital_low
          ; "market_is_closed", `Bool market_closed
          ] )
    ; "market", `Assoc [ "buy_orders", `List buy_orders ]
    ; "oracle", oracle
    ]
;;

let oracle_json active = `Assoc [ "active", `Bool active; "reason", `String "test" ]

(* Build the typed strategy view of a strategy-entry fixture. *)
let strategy_of_json json = Dashboard_ui.Snapshot.parse_strategy "TEST/USDC" json

let test_oracle_inactive () =
  (* No oracle decision yet (before the first pass): not oracle-paused. *)
  Alcotest.(check bool)
    "no decision -> not oracle-paused"
    (Dashboard_ui.Holdings.oracle_inactive (strategy_of_json (strategy_json ())))
    false;
  (* Oracle says ACTIVE -> not paused. *)
  Alcotest.(check bool)
    "active decision -> not oracle-paused"
    (Dashboard_ui.Holdings.oracle_inactive
       (strategy_of_json (strategy_json ~oracle:(oracle_json true) ())))
    false;
  (* Oracle says INACTIVE -> paused. *)
  Alcotest.(check bool)
    "inactive decision -> oracle-paused"
    (Dashboard_ui.Holdings.oracle_inactive
       (strategy_of_json (strategy_json ~oracle:(oracle_json false) ())))
    true
;;

let test_strategy_paused () =
  (* Paused = oracle INACTIVE, or the grid's capital-low flag, or the market closed. *)
  Alcotest.(check bool)
    "quiet active grid -> running"
    (Dashboard_ui.Holdings.strategy_paused (strategy_of_json (strategy_json ())))
    false;
  Alcotest.(check bool)
    "capital-low grid -> paused"
    (Dashboard_ui.Holdings.strategy_paused
       (strategy_of_json (strategy_json ~capital_low:true ())))
    true;
  Alcotest.(check bool)
    "oracle-INACTIVE grid -> paused (the fix)"
    (Dashboard_ui.Holdings.strategy_paused
       (strategy_of_json (strategy_json ~oracle:(oracle_json false) ())))
    true;
  Alcotest.(check bool)
    "market closed -> paused"
    (Dashboard_ui.Holdings.strategy_paused
       (strategy_of_json (strategy_json ~market_closed:true ())))
    true;
  Alcotest.(check bool)
    "oracle-ACTIVE grid -> running"
    (Dashboard_ui.Holdings.strategy_paused
       (strategy_of_json (strategy_json ~oracle:(oracle_json true) ())))
    false;
  (* Only a grid-tagged buy is a resting ladder buy; a carry buy must not mask
     capital-low. *)
  Alcotest.(check bool)
    "a carry-owned buy does not mask capital-low"
    (Dashboard_ui.Holdings.strategy_paused
       (strategy_of_json
          (strategy_json
             ~capital_low:true
             ~buy_orders:[ order_json ~owner:"carry" "tp" 99.0 1.0 ]
             ())))
    true;
  Alcotest.(check bool)
    "a grid-owned resting buy overrides capital-low"
    (Dashboard_ui.Holdings.strategy_paused
       (strategy_of_json
          (strategy_json
             ~capital_low:true
             ~buy_orders:[ order_json ~owner:"grid" "buy" 99.0 1.0 ]
             ())))
    false
;;

let test_accum_qty () =
  let open Dashboard_ui.Holdings in
  (* The live HYPE case: 2.0127387 staked, spot total 8.56795596 of which 8.45 is locked
     in 61 resting sells, so 0.11795596 free. The venue's own figures give the sum. *)
  Alcotest.(check (float 1e-9))
    "staked + venue-available free base"
    2.13069466
    (accum_qty_of
       ~staked:2.0127387
       ~pending:8.45
       ~available:(Some 0.11795596)
       10.58069466);
  (* A locally-tracked sell that over-counts the exchange hold used to clamp the whole
     free-spot term to zero, silently leaving only the staked balance on screen. The venue
     figure is immune to that over-count. *)
  Alcotest.(check (float 1e-9))
    "over-counted pending cannot drop the free-spot term"
    2.13069466
    (accum_qty_of
       ~staked:2.0127387
       ~pending:8.60
       ~available:(Some 0.11795596)
       10.58069466);
  (* Without a venue figure the legacy estimate is still used, clamp and all. *)
  Alcotest.(check (float 1e-9))
    "fallback clamps when pending over-counts"
    2.0127387
    (accum_qty_of ~staked:2.0127387 ~pending:8.60 ~available:None 10.58069466);
  Alcotest.(check (float 1e-9))
    "fallback sums when pending is accurate"
    2.13069466
    (accum_qty_of ~staked:2.0127387 ~pending:8.45 ~available:None 10.58069466);
  (* Non-staking venue: staked is 0 and accum is the venue's free base. *)
  Alcotest.(check (float 1e-9))
    "no staking, venue available"
    0.5
    (accum_qty_of ~staked:0.0 ~pending:99.0 ~available:(Some 0.5) 3.0);
  (* A venue whose available figure already includes staked must not double-count it. *)
  Alcotest.(check (float 1e-9))
    "staked is not double-counted"
    10.0
    (accum_qty_of ~staked:2.0 ~pending:0.0 ~available:(Some 10.0) 10.0);
  (* Missing total: keep the staked balance instead of clamping the whole figure to 0. *)
  Alcotest.(check (float 1e-9))
    "staked survives a missing total"
    2.0
    (accum_qty_of ~staked:2.0 ~pending:0.0 ~available:(Some 0.0) 0.0)
;;

let test_available_balance_parse () =
  let open Dashboard_ui in
  let market_json avail =
    `Assoc
      [ "bid", `Float 1.0
      ; "ask", `Float 1.0
      ; "base_asset", `String "HYPE"
      ; "base_balance", `Float 10.58
      ; "staked_balance", `Float 2.0127387
      ; "available_balance", avail
      ]
  in
  let strat avail =
    Snapshot.parse_strategy
      "HYPE/USDC"
      (`Assoc
        [ "exchange", `String "hyperliquid"
        ; "strategy", `Assoc [ "type", `String "Ladder" ]
        ; "market", market_json avail
        ])
  in
  Alcotest.(check (option (float 1e-9)))
    "available_balance parses"
    (Some 0.11795596)
    (strat (`Float 0.11795596)).market.available_balance;
  Alcotest.(check (option (float 1e-9)))
    "JSON null available_balance is None"
    None
    (strat `Null).market.available_balance;
  Alcotest.(check (option (float 1e-9)))
    "absent available_balance is None"
    None
    (strat (`Assoc [])).market.available_balance
;;

let test_latency_format () =
  (* Sub-microsecond latencies must render at nanosecond level. *)
  Alcotest.(check string) "500ns" "500ns" (Dashboard_ui.Theme.format_latency_us 0.5);
  Alcotest.(check string) "123ns" "123ns" (Dashboard_ui.Theme.format_latency_us 0.1234);
  Alcotest.(check string) "1ns" "1ns" (Dashboard_ui.Theme.format_latency_us 0.001);
  (* Microsecond and above keep their existing scales. *)
  Alcotest.(check string) "2us" "2µs" (Dashboard_ui.Theme.format_latency_us 1.5);
  Alcotest.(check string) "50us" "50µs" (Dashboard_ui.Theme.format_latency_us 50.0);
  Alcotest.(check string) "2.5ms" "2.5ms" (Dashboard_ui.Theme.format_latency_us 2500.0);
  Alcotest.(check string) "2.0s" "2.0s" (Dashboard_ui.Theme.format_latency_us 2_000_000.0);
  Alcotest.(check string) "zero" "0µs" (Dashboard_ui.Theme.format_latency_us 0.0);
  (* The sub-microsecond predicate drives the dark-green ns styling: only nonzero values
     below 1us count (zero reads as idle, not ns). *)
  Alcotest.(check bool) "500ns is sub-us" true (Dashboard_ui.Theme.is_sub_us 0.5);
  Alcotest.(check bool) "0.999us is sub-us" true (Dashboard_ui.Theme.is_sub_us 0.999);
  Alcotest.(check bool) "1us is not sub-us" false (Dashboard_ui.Theme.is_sub_us 1.0);
  Alcotest.(check bool) "2.5us is not sub-us" false (Dashboard_ui.Theme.is_sub_us 2.5);
  Alcotest.(check bool) "zero is not sub-us" false (Dashboard_ui.Theme.is_sub_us 0.0)
;;

(** The sample column tells you whether a percentile means anything, so its formatting has
    to stay inside four columns and mark overflow. *)
let test_sample_column () =
  let open Dashboard_ui in
  Alcotest.(check string) "exact count" "312" (Latencies.format_samples 312);
  Alcotest.(check string)
    "overflow folds into the cell"
    "312+"
    (Latencies.format_samples ~overflow:3 312);
  Alcotest.(check string)
    "four-digit counts keep the marker"
    "123+"
    (Latencies.format_samples ~overflow:1 1234);
  Alcotest.(check string) "wide counts collapse" "12k" (Latencies.format_samples 12_345);
  Alcotest.(check int) "p999 is gated at 1000 samples" 1000 Latencies.p999_min_samples
;;

(** One latency window fixture (fresh relative to the snapshot timestamp). *)
let latency_snapshot () =
  `Assoc
    [ "name", `String "test"
    ; "p50", `Float 1.0
    ; "p90", `Float 3.0
    ; "p99", `Float 5.0
    ; "p999", `Float 9.0
    ; "samples", `Int 10
    ; "union_samples", `Int 10
    ; "sub_us_samples", `Int 0
    ; "overflow", `Int 0
    ; "executions", `Int 10
    ; "executions_per_sec", `Float 2.0
    ; "last_exec_time", `Float 999.0
    ; "window_start", `Float 900.0
    ; "window_end", `Float 999.0
    ; "max_cause", `Null
    ]
;;

let latency_json () =
  let snap = latency_snapshot () in
  let domain_lats =
    [ "oracle", snap
    ; "orderbook", snap
    ; "prep", snap
    ; "strategy", snap
    ; "execution", snap
    ; "cycle", snap
    ]
  in
  `Assoc
    [ "timestamp", `Float 1000.0
    ; ( "strategies"
      , `Assoc
          [ "BTC/USDC", `Assoc [ "exchange", `String "hyperliquid" ]
          ; "ETH/USDC", `Assoc [ "exchange", `String "hyperliquid" ]
          ] )
    ; ( "latencies"
      , `Assoc [ "BTC/USDC", `Assoc domain_lats; "ETH/USDC", `Assoc domain_lats ] )
    ]
;;

let test_latency_pages () =
  let open Dashboard_ui in
  (* Default view is the INTERNAL page; the venue waits are the last tab. *)
  Alcotest.(check int) "starts on INTERNAL page" 0 (Latencies.current_page_index ());
  Alcotest.(check int) "three latency pages" 3 (Latencies.page_count ());
  (* INTERNAL is the per-cycle pipeline in execution order, total last; the off-cycle
     oracle pass trails it. Both internal pages come before the venue page. *)
  Alcotest.(check (list string))
    "INTERNAL columns"
    [ "orderbook"; "execution"; "prep"; "strategy"; "cycle"; "oracle" ]
    (Latencies.page_metrics 0);
  Alcotest.(check (list string))
    "DECISION columns"
    [ "wake"; "gate"; "native_res"; "native_bridge"; "native_run"; "native_actions" ]
    (Latencies.page_metrics 1);
  (* Every page's trend header must fit the trend column. A longer label would silently
     overrun the fixed-width column and shift every border to its right out of alignment
     (regression: "(ORACLE P99)" is 12 chars in an 11-wide column). *)
  for i = 0 to Latencies.page_count () - 1 do
    Alcotest.(check bool)
      (Printf.sprintf "page %d trend label fits the trend column" i)
      (String.length (Latencies.page_trend_label i) <= Latencies.trend_col_w)
      true
  done;
  let external_ = Latencies.page_metrics 2 in
  Alcotest.(check (list string))
    "EXTERNAL columns, venue waits and the reaction span"
    [ "ws_feed"; "ws_ping"; "rest_request"; "signer"; "e2e" ]
    external_;
  (* Navigation wraps in both directions, so EXTERNAL is always reached last. *)
  Latencies.next_page ();
  Alcotest.(check int) "next -> DECISION" 1 (Latencies.current_page_index ());
  Latencies.next_page ();
  Alcotest.(check int) "next -> EXTERNAL" 2 (Latencies.current_page_index ());
  Latencies.next_page ();
  Alcotest.(check int) "next wraps to INTERNAL" 0 (Latencies.current_page_index ());
  Latencies.prev_page ();
  Alcotest.(check int) "prev wraps to EXTERNAL" 2 (Latencies.current_page_index ());
  Latencies.set_page 0
;;

let test_latency_page_render () =
  let open Dashboard_ui in
  let json = latency_json () in
  (* Rows stay visible across pages (freshness is checked across all pages), so the
     not-yet-instrumented EXTERNAL page still renders cleanly instead of blanking out. *)
  Latencies.set_page 0;
  Alcotest.(check bool)
    "INTERNAL page renders"
    (Notty.I.height (Latencies.render_latencies 180 (Dashboard_ui.Snapshot.of_json json))
     > 0)
    true;
  Alcotest.(check bool)
    "INTERNAL page renders compact"
    (Notty.I.height (Latencies.render_latencies 100 (Dashboard_ui.Snapshot.of_json json))
     > 0)
    true;
  Latencies.set_page 1;
  Alcotest.(check bool)
    "DECISION page renders"
    (Notty.I.height (Latencies.render_latencies 180 (Dashboard_ui.Snapshot.of_json json))
     > 0)
    true;
  Latencies.set_page 2;
  Alcotest.(check bool)
    "EXTERNAL page renders"
    (Notty.I.height (Latencies.render_latencies 180 (Dashboard_ui.Snapshot.of_json json))
     > 0)
    true;
  Latencies.set_page 0;
  (* A snapshot with no latency map renders nothing. *)
  Alcotest.(check bool)
    "no latencies renders empty"
    (Notty.I.height
       (Latencies.render_latencies
          180
          (Dashboard_ui.Snapshot.of_json (`Assoc [ "timestamp", `Float 1.0 ])))
     = 0)
    true
;;

let test_network_latency () =
  (* Recording network measurements and publishing windows produces the EXTERNAL-page
     labels (ws_ping / ws_feed / rest_request / signer) with the recorded distributions. *)
  Network_latency.record_ping_s "kraken" 0.005;
  Network_latency.record_ping_s "kraken" 0.009;
  Network_latency.record_feed_s "kraken" 0.05;
  Network_latency.record_rest_s "kraken" 0.12;
  Network_latency.record_signer "hyperliquid" (Mtime.Span.of_uint64_ns 1_500L);
  Network_latency.publish_all ();
  let snaps = Network_latency.snapshots "kraken" in
  (match List.assoc_opt "ws_ping" snaps with
   | Some (Some snap) ->
     Alcotest.(check int) "ping window has both samples" 2 snap.samples;
     Alcotest.(check bool) "ping p50 in measured range" (snap.p50 > 4000.0) true
   | _ -> Alcotest.fail "missing ws_ping snapshot");
  (match List.assoc_opt "ws_feed" snaps with
   | Some (Some snap) -> Alcotest.(check int) "feed recorded" 1 snap.samples
   | _ -> Alcotest.fail "missing ws_feed snapshot");
  (match List.assoc_opt "rest_request" snaps with
   | Some (Some snap) -> Alcotest.(check int) "rest recorded" 1 snap.samples
   | _ -> Alcotest.fail "missing rest_request snapshot");
  (match List.assoc_opt "signer" snaps with
   | Some snap -> Alcotest.(check bool) "signer label present" (Option.is_some snap) true
   | None -> Alcotest.fail "missing signer label");
  (* A venue with no measurements has no windows at all. *)
  Alcotest.(check bool)
    "unmeasured venue has no snapshots"
    (Network_latency.snapshots "ibkr" = [])
    true
;;

(** A single ws_ping window: fresh (with samples) or idle (no samples). *)
let ping_win ~fresh =
  if fresh
  then
    `Assoc
      [ "name", `String "t"
      ; "p50", `Float 5_000.0
      ; "p90", `Float 7_000.0
      ; "p99", `Float 9_000.0
      ; "p999", `Float 15_000.0
      ; "samples", `Int 10
      ; "sub_us_samples", `Int 0
      ; "overflow", `Int 0
      ; "executions", `Int 10
      ; "executions_per_sec", `Float 2.0
      ; "last_exec_time", `Float 999.0
      ; "window_start", `Float 900.0
      ; "window_end", `Float 999.0
      ; "max_cause", `Null
      ]
  else
    `Assoc
      [ "name", `String "t"
      ; "p50", `Float 0.0
      ; "p90", `Float 0.0
      ; "p99", `Float 0.0
      ; "p999", `Float 0.0
      ; "samples", `Int 0
      ; "sub_us_samples", `Int 0
      ; "overflow", `Int 0
      ; "executions", `Int 0
      ; "executions_per_sec", `Float 0.0
      ; "last_exec_time", `Float 0.0
      ; "window_start", `Float 900.0
      ; "window_end", `Float 999.0
      ; "max_cause", `Null
      ]
;;

let ping_json symbol ~fresh =
  `Assoc
    [ "timestamp", `Float 1000.0
    ; "strategies", `Assoc [ symbol, `Assoc [ "exchange", `String "hyperliquid" ] ]
    ; "latencies", `Assoc [ symbol, `Assoc [ "ws_ping", ping_win ~fresh ] ]
    ]
;;

let render_to_text ?(width = 180) ?(height = 20) img =
  let buf = Buffer.create 65536 in
  Notty.Render.to_buffer buf Notty.Cap.ansi (0, 0) (width, height) img;
  Buffer.contents buf
;;

let count_sub str sub =
  let len_s = String.length str in
  let len_sub = String.length sub in
  if len_sub = 0
  then 0
  else if len_s < len_sub
  then 0
  else (
    let found = ref 0 in
    let i = ref 0 in
    while !i <= len_s - len_sub do
      if String.sub str !i len_sub = sub then incr found;
      incr i
    done;
    !found)
;;

let contains_sub str sub = String.length sub = 0 || count_sub str sub > 0

(* A generic overlay instance builds no domain row (it executes inside its owner's
   domain), so it publishes its cycle span under "<venue>:<instrument>". It must nest
   under the asset that owns it instead of floating as a second root row, and two
   instances of one owner on the same coin at different venues must stay two rows: a carry
   short on Hyperliquid and a sale-funded long on Lighter are different legs. *)
let test_overlay_latency_row () =
  let open Dashboard_ui in
  let snap = latency_snapshot () in
  Latencies.set_page 0;
  let json =
    `Assoc
      [ "timestamp", `Float 1000.0
      ; "strategies", `Assoc [ "BTC/USDC", `Assoc [ "exchange", `String "hyperliquid" ] ]
      ; ( "latencies"
        , `Assoc
            [ ( "BTC/USDC"
              , `Assoc
                  [ "orderbook", snap
                  ; "execution", snap
                  ; "prep", snap
                  ; "strategy", snap
                  ; "cycle", snap
                  ] )
            ; "hyperliquid:BTC", `Assoc [ "strategy", snap ]
            ; "lighter:BTC", `Assoc [ "strategy", snap ]
            ] )
      ]
  in
  let text = render_to_text (Latencies.render_latencies 180 (Snapshot.of_json json)) in
  Alcotest.(check bool)
    "overlay instance row nests under its owning asset"
    (contains_sub text "\226\134\179BTC")
    true;
  Alcotest.(check int)
    "both perp legs of one asset keep their own row"
    (count_sub text "\226\134\179BTC")
    2
;;

(** A hedge perp whose ticker differs from the owner (QQQ -> xyz:XYZ100) must still nest
    under the owning grid; base-asset name matching alone leaves it as a root row. *)
let test_renamed_perp_latency_row () =
  let open Dashboard_ui in
  let snap = latency_snapshot () in
  Latencies.set_page 0;
  let json =
    `Assoc
      [ "timestamp", `Float 1000.0
      ; ( "strategies"
        , `Assoc
            [ ( "QQQ"
              , `Assoc
                  [ "exchange", `String "alpaca"
                  ; ( "perp"
                    , `Assoc
                        [ "exchange", `String "hyperliquid"
                        ; "coin", `String "xyz:XYZ100"
                        ] )
                  ] )
            ] )
      ; ( "latencies"
        , `Assoc
            [ "QQQ", `Assoc [ "cycle", snap ]
            ; "hyperliquid:xyz:XYZ100", `Assoc [ "strategy", snap ]
            ] )
      ]
  in
  let text = render_to_text (Latencies.render_latencies 180 (Snapshot.of_json json)) in
  Alcotest.(check bool)
    "renamed perp nests under its owning grid"
    (contains_sub text "\226\134\179XYZ100")
    true;
  Alcotest.(check bool)
    "renamed perp no longer renders as a root row"
    (contains_sub text "xyz:XYZ100")
    false
;;

(** The trend sparkline holds [history_len] samples per (symbol, metric). The table is
    shared by every domain and every metric, so a wide deployment must not reset it: one
    wholesale clear leaves each row drawing a single bar that restarts every snapshot. *)
let test_latency_trend_history () =
  let open Dashboard_ui in
  let symbols = List.init 12 (fun i -> Printf.sprintf "AST%02d/USDC" i) in
  let snap p99 =
    let window =
      `Assoc
        [ "p50", `Float p99
        ; "p99", `Float p99
        ; "p999", `Float p99
        ; "samples", `Int 100
        ; "union_samples", `Int 100
        ; "window_end", `Float 999.0
        ]
    in
    `Assoc
      [ "timestamp", `Float 1000.0
      ; ( "latencies"
        , `Assoc
            (List.map
               (fun s -> s, `Assoc [ "cycle", window; "native_run", window ])
               symbols) )
      ]
  in
  Latencies.ingest (Snapshot.of_json (snap 1.0));
  Latencies.ingest (Snapshot.of_json (snap 2.0));
  let hist = Latencies.hist_of "AST00/USDC" "cycle" in
  Alcotest.(check int) "history keeps its full length" 15 (Array.length hist);
  Alcotest.(check (float 1e-9))
    "the prior sample survives a wide snapshot"
    1.0
    hist.(Latencies.history_len - 2);
  Alcotest.(check (float 1e-9))
    "the newest sample is appended"
    2.0
    hist.(Latencies.history_len - 1);
  (* A metric a snapshot stops publishing is evicted, so the table tracks live keys rather
     than pinning every symbol it has ever seen. *)
  Latencies.ingest
    (Snapshot.of_json
       (`Assoc
         [ "timestamp", `Float 1000.0
         ; ( "latencies"
           , `Assoc
               [ ( "AST11/USDC"
                 , `Assoc
                     [ ( "cycle"
                       , `Assoc
                           [ "p99", `Float 3.0
                           ; "samples", `Int 100
                           ; "union_samples", `Int 100
                           ; "window_end", `Float 999.0
                           ] )
                     ] )
               ] )
         ]));
  Alcotest.(check (float 1e-9))
    "a retired series is dropped"
    0.0
    (Latencies.hist_of "AST00/USDC" "cycle").(Latencies.history_len - 1)
;;

(** The p999 cell is a percentile only once its basis holds 1000 samples. Below that the
    number is arithmetically the window maximum, so it must not be drawn; the count is
    shown instead, and the overflow marker flags samples past the histogram ceiling. *)
let test_latency_sample_gate () =
  let open Dashboard_ui in
  let window ~union_samples ~overflow =
    `Assoc
      [ "name", `String "gate"
      ; "p50", `Float 1.0
      ; "p90", `Float 2.0
      ; "p99", `Float 5.0
      ; "p999", `Float 4321.0
      ; "samples", `Int 10
      ; "union_samples", `Int union_samples
      ; "sub_us_samples", `Int 0
      ; "overflow", `Int overflow
      ; "max_us", `Float 4321.0
      ; "executions", `Int 10
      ; "executions_per_sec", `Float 2.0
      ; "last_exec_time", `Float 999.0
      ; "window_start", `Float 900.0
      ; "window_end", `Float 999.0
      ; "max_cause", `Null
      ]
  in
  let render ?(page = 0) union_samples overflow =
    let snap = window ~union_samples ~overflow in
    let json =
      `Assoc
        [ "timestamp", `Float 1000.0
        ; ( "strategies"
          , `Assoc [ "BTC/USDC", `Assoc [ "exchange", `String "hyperliquid" ] ] )
        ; (* The measured column must survive INTERNAL truncation: BOOK is first. *)
          "latencies", `Assoc [ "BTC/USDC", `Assoc [ "orderbook", snap ] ]
        ]
    in
    Latencies.set_page page;
    render_to_text (Latencies.render_latencies 180 (Snapshot.of_json json))
  in
  let thin = render 40 0 in
  Alcotest.(check bool) "p999 hidden below 1000 samples" (contains_sub thin "4.3ms") false;
  Alcotest.(check bool) "sample count drawn" (contains_sub thin "40") true;
  let deep = render 5_000 0 in
  Alcotest.(check bool) "p999 drawn above the floor" (contains_sub deep "4.3ms") true;
  Alcotest.(check bool) "count still drawn" (contains_sub deep "5000") true;
  let over = render 40 7 in
  Alcotest.(check bool) "overflow marked in the count" (contains_sub over "40+") true;
  (* INTERNAL carries six columns; TOTAL must survive truncation because it is what the
     trend plots, and it is not on DECISION. *)
  let internal_page = render ~page:0 40 0 in
  Alcotest.(check bool) "INTERNAL keeps TOTAL" (contains_sub internal_page "TOTAL") true;
  Alcotest.(check bool)
    "INTERNAL has no GATE column"
    (contains_sub internal_page "GATE")
    false;
  let decision_page = render ~page:1 40 0 in
  Alcotest.(check bool)
    "GATE column is on DECISION"
    (contains_sub decision_page "GATE")
    true;
  Latencies.set_page 0
;;

(* A venue reached only through an overlay instance (a Lighter perp funded by a spot grid
   elsewhere) has no strategy row, so it must still surface in the connectivity strip. *)
let test_footer_overlay_venue () =
  let open Dashboard_ui in
  let json =
    `Assoc
      [ "timestamp", `Float 1000.0
      ; "uptime_s", `Float 10.0
      ; ( "strategies"
        , `Assoc
            [ ( "BTC/USDC"
              , `Assoc
                  [ "exchange", `String "hyperliquid"
                  ; "market", `Assoc [ "bid", `Float 100.0; "ask", `Float 101.0 ]
                  ; ( "longs"
                    , `List
                        [ `Assoc
                            [ "exchange", `String "lighter"
                            ; "coin", `String "BTC"
                            ; "mark", `Float 100.0
                            ]
                        ] )
                  ] )
            ] )
      ]
  in
  let text = render_to_text (Footer.render_footer 180 (Snapshot.of_json json)) in
  Alcotest.(check bool)
    "overlay-only venue appears in the connectivity strip"
    (contains_sub text "lighter")
    true
;;

let test_latency_persistence () =
  let open Dashboard_ui in
  (* The network windows live on the last page, EXTERNAL. *)
  Latencies.set_page 2;
  (* Fresh window populates the persistence cache. *)
  ignore
    (Latencies.render_latencies
       180
       (Dashboard_ui.Snapshot.of_json (ping_json "AAA/USDC" ~fresh:true)));
  (* An idle window for the same symbol keeps the last measured values on screen instead
     of reverting to "idle" (short-lived metrics like ping stay visible between windows). *)
  let persisted =
    render_to_text
      (Latencies.render_latencies
         180
         (Dashboard_ui.Snapshot.of_json (ping_json "AAA/USDC" ~fresh:false)))
  in
  Alcotest.(check bool)
    "idle window persists the last value"
    (contains_sub persisted "5.0ms")
    true;
  (* A symbol that was never measured has no value to remember: it shows idle. *)
  let never =
    render_to_text
      (Latencies.render_latencies
         180
         (Dashboard_ui.Snapshot.of_json (ping_json "BBB/USDC" ~fresh:false)))
  in
  Alcotest.(check bool)
    "unmeasured symbol still shows idle"
    (contains_sub never "idle")
    true;
  Alcotest.(check bool)
    "unmeasured symbol carries no stale measurement"
    (not (contains_sub never "5.0ms"))
    true;
  Latencies.set_page 0
;;

let perp_json ?(qty = -1.0) ?(mark = 100.0) ?(buys = []) ?(sells = []) () =
  `Assoc
    [ "coin", `String "TEST"
    ; "side", `String (if qty < 0.0 then "short" else "long")
    ; "has_position", `Bool (Float.abs qty > 1e-12)
    ; "qty", `Float qty
    ; "abs_qty", `Float (Float.abs qty)
    ; "entry", `Float 100.0
    ; "mark", `Float mark
    ; "buy_orders", `List buys
    ; "sell_orders", `List sells
    ]
;;

(* A disabled ladder's perp rides on its balance row, so the short and its resting close
   stay visible after the strategy row is gone. *)
let test_balance_carries_perp () =
  let json =
    `Assoc
      [ "exchange", `String "hyperliquid"
      ; "asset", `String "TEST"
      ; "symbol", `String "TEST/USDC"
      ; "balance", `Float 0.0
      ; "perp", perp_json ~qty:(-0.5) ~buys:[ order_json "close" 98.0 0.5 ] ()
      ]
  in
  let b = Dashboard_ui.Snapshot.parse_balance json in
  match b.perp with
  | Some p ->
    Alcotest.(check bool) "position parsed" true p.has_position;
    Alcotest.(check (option (float 1e-9)))
      "close read from the short's buy"
      (Some 98.0)
      (Dashboard_ui.Holdings.perp_close_price p)
  | None -> Alcotest.fail "expected a perp on the balance row"
;;

let test_perp_close_distance () =
  let parse = Dashboard_ui.Snapshot.parse_perp in
  let dist p = Dashboard_ui.Holdings.perp_close_dist_pct p in
  let price p = Dashboard_ui.Holdings.perp_close_price p in
  let short =
    parse
      (perp_json
         ~buys:[ order_json "b1" 98.0 1.0; order_json "b2" 99.5 1.0 ]
         ~sells:[ order_json "s1" 101.0 1.0 ]
         ())
  in
  (match price short with
   | Some v -> Alcotest.(check (float 1e-9)) "short exits on the nearest buy" 99.5 v
   | None -> Alcotest.fail "expected a short close price");
  (match dist short with
   | Some v -> Alcotest.(check (float 1e-9)) "short exits on the nearest buy" (-0.5) v
   | None -> Alcotest.fail "expected a short close distance");
  let long =
    parse
      (perp_json
         ~qty:1.0
         ~buys:[ order_json "b1" 98.0 1.0 ]
         ~sells:[ order_json "s1" 101.0 1.0 ]
         ())
  in
  (match price long with
   | Some v -> Alcotest.(check (float 1e-9)) "long exits on the nearest sell" 101.0 v
   | None -> Alcotest.fail "expected a long close price");
  (match dist long with
   | Some v -> Alcotest.(check (float 1e-9)) "long exits on the nearest sell" 1.0 v
   | None -> Alcotest.fail "expected a long close distance");
  Alcotest.(check bool)
    "flat has no close distance"
    true
    (dist (parse (perp_json ~qty:0.0 ())) = None);
  Alcotest.(check bool)
    "no exit order has no close distance"
    true
    (dist (parse (perp_json ())) = None);
  Alcotest.(check bool)
    "stale mark has no close distance"
    true
    (dist (parse (perp_json ~mark:0.0 ~buys:[ order_json "b1" 99.0 1.0 ] ())) = None)
;;

let test_parse_long () =
  let json =
    `Assoc
      [ "exchange", `String "hyperliquid"
      ; "strategy", `Assoc [ "type", `String "Ladder" ]
      ; "market", `Assoc []
      ; ( "longs"
        , `List
            [ `Assoc
                [ "exchange", `String "lighter"
                ; "coin", `String "HYPE"
                ; "has_position", `Bool true
                ; "qty", `Float 0.6
                ; "entry", `Float 78.0
                ; "mark", `Float 78.3
                ; "unrealized_pnl", `Float 0.18
                ; "close_price", `Float 78.5
                ; "close_distance_pct", `Float 0.255
                ; ( "close_orders"
                  , `List
                      [ `Assoc
                          [ "id", `String "tp"; "price", `Float 78.5; "qty", `Float 0.6 ]
                      ] )
                ]
            ] )
      ]
  in
  let s = strategy_of_json json in
  match s.Dashboard_ui.Snapshot.longs with
  | [ l ] ->
    Alcotest.(check string) "venue" "lighter" l.long_venue;
    Alcotest.(check (float 1e-9)) "pnl" 0.18 l.long_unrealized_pnl;
    Alcotest.(check (option (float 1e-9)))
      "close distance"
      (Some 0.255)
      l.long_close_distance_pct;
    Alcotest.(check int) "close orders" 1 (List.length l.long_close_orders)
  | _ -> Alcotest.fail "expected one parsed long"
;;

let long_position_json () =
  `Assoc
    [ "exchange", `String "lighter"
    ; "coin", `String "TEST"
    ; "has_position", `Bool true
    ; "qty", `Float 0.6
    ; "entry", `Float 78.0
    ; "mark", `Float 78.3
    ; "unrealized_pnl", `Float 0.18
    ; "close_price", `Float 78.5
    ; "close_distance_pct", `Float 0.255
    ]
;;

let holdings_json ?(with_long = false) ?(with_short = false) () =
  let strategy =
    `Assoc
      [ "type", `String "Ladder"
      ; "buy_price", `Float 99.0
      ; "sell_orders", `List [ order_json "s1" 101.0 1.0 ]
      ; "sell_count", `Int 1
      ]
  in
  let market =
    `Assoc
      [ "bid", `Float 99.0
      ; "ask", `Float 101.0
      ; "base_asset", `String "TEST"
      ; "base_balance", `Float 1.0
      ; "buy_orders", `List [ order_json "b1" 99.0 1.0 ]
      ]
  in
  let perp_fields =
    if with_short
    then
      [ "perp", perp_json ~qty:(-0.5) ~buys:[ order_json "close" 98.0 0.5 ] () ]
    else []
  in
  `Assoc
    [ ( "strategies"
      , `Assoc
          [ ( "TEST/USDC"
            , `Assoc
                ( [ "exchange", `String "hyperliquid"
                  ; "strategy", strategy
                  ; "market", market
                  ; "grid_interval_lo", `Float 1.0
                  ; "longs"
                  , `List (if with_long then [ long_position_json () ] else [])
                  ]
                @ perp_fields ) )
          ] )
    ]
;;

let render_holdings ?(width = 180) ?with_long ?with_short () =
  render_to_text
    ~width
    (Dashboard_ui.Holdings.render_strategies
       ~selected_index:None
       width
       (Dashboard_ui.Snapshot.of_json (holdings_json ?with_long ?with_short ())))
;;

(* QQQ's hedge perp lives on hyperliquid xyz:XYZ100. The engine can synthesize a balance
   row for an unmatched position; the holdings table must still render it only on the QQQ
   strategy row, never as its own XYZ100 line. *)
let test_overlay_perp_grouped_with_parent () =
  let perp =
    `Assoc
      [ "exchange", `String "hyperliquid"
      ; "coin", `String "xyz:XYZ100"
      ; "side", `String "short"
      ; "has_position", `Bool true
      ; "qty", `Float (-0.0004)
      ; "abs_qty", `Float 0.0004
      ; "entry", `Float 27928.0
      ; "mark", `Float 27931.0
      ; "buy_orders", `List [ order_json "tp" 27839.38 0.0004 ]
      ; "sell_orders", `List []
      ]
  in
  let json =
    `Assoc
      [ "timestamp", `Float 1000.0
      ; ( "strategies"
        , `Assoc
            [ ( "QQQ"
              , `Assoc
                  [ "exchange", `String "alpaca"
                  ; "strategy", `Assoc [ "type", `String "Ladder" ]
                  ; ( "market"
                    , `Assoc
                        [ "bid", `Float 678.9
                        ; "ask", `Float 678.98
                        ; "base_asset", `String "QQQ"
                        ; "base_balance", `Float 0.0
                        ] )
                  ; "grid_interval_lo", `Float 0.25
                  ; "perp", perp
                  ] )
            ] )
      ; ( "all_balances"
        , `List
            [ `Assoc
                [ "exchange", `String "hyperliquid"
                ; "asset", `String "XYZ100"
                ; "symbol", `String "xyz:XYZ100"
                ; "balance", `Float 0.0
                ; "bid", `Float 27931.0
                ; "ask", `Float 27931.0
                ; "perp", perp
                ]
            ] )
      ]
  in
  let text =
    render_to_text
      ~width:220
      (Dashboard_ui.Holdings.render_strategies
         ~selected_index:None
         220
         (Dashboard_ui.Snapshot.of_json json))
  in
  Alcotest.(check bool)
    "parent QQQ row renders"
    (contains_sub text "QQQ(alpc)")
    true;
  Alcotest.(check bool)
    "overlay XYZ100 does not get a separate balance line"
    (contains_sub text "XYZ100")
    false
;;

let test_empty_columns_hide_before_width_compaction () =
  (* At 180 columns the old compact layout dropped Δ BUY / Δ SELL even though the long
     columns were all "--". Hide the three empty long columns first: the full spot
     layout then fits and no real data is lost. *)
  let text = render_holdings ~width:180 () in
  Alcotest.(check bool) "empty Δ L hidden" (contains_sub text "Δ L") false;
  Alcotest.(check bool) "empty L CLOSE @ hidden" (contains_sub text "L CLOSE @") false;
  Alcotest.(check bool) "empty L QTY hidden" (contains_sub text "L QTY") false;
  Alcotest.(check bool) "real Δ BUY kept" (contains_sub text "Δ BUY") true;
  Alcotest.(check bool) "real Δ SELL kept" (contains_sub text "Δ SELL") true;
  Alcotest.(check bool) "accounting columns kept" (contains_sub text "HOLD QTY") true
;;

let test_empty_columns_hide_at_full_width () =
  let text = render_holdings ~width:220 () in
  Alcotest.(check bool)
    "empty long columns hidden on wide terminal"
    (contains_sub text "Δ L")
    false;
  Alcotest.(check bool) "real spot columns kept" (contains_sub text "Δ BUY") true
;;

let test_long_columns_shown_with_data () =
  let compact = render_holdings ~width:180 ~with_long:true ~with_short:true () in
  Alcotest.(check bool) "populated Δ L shown" (contains_sub compact "Δ L") true;
  Alcotest.(check bool) "populated L CLOSE shown" (contains_sub compact "L CLOSE @") true;
  Alcotest.(check bool) "populated L QTY shown" (contains_sub compact "L QTY") true;
  Alcotest.(check bool)
    "width pressure still drops spot deltas in compact"
    (contains_sub compact "Δ BUY")
    false;
  let full = render_holdings ~width:220 ~with_long:true () in
  Alcotest.(check bool) "full width keeps spot deltas" (contains_sub full "Δ BUY") true
;;

let test_short_columns_hidden_without_positions () =
  let flat = render_holdings ~width:220 () in
  Alcotest.(check bool) "empty S QTY hidden" (contains_sub flat "S QTY") false;
  Alcotest.(check bool) "empty S CLOSE hidden" (contains_sub flat "S CLOSE @") false;
  Alcotest.(check bool) "empty Δ S hidden" (contains_sub flat "Δ S ") false;
  let short = render_holdings ~width:220 ~with_short:true () in
  Alcotest.(check bool) "populated S QTY shown" (contains_sub short "S QTY") true;
  Alcotest.(check bool) "populated S CLOSE shown" (contains_sub short "S CLOSE @") true;
  Alcotest.(check bool) "populated Δ S shown" (contains_sub short "Δ S ") true
;;

let () =
  Alcotest.run
    "dashboard_holdings"
    [ ( "pause state"
      , [ Alcotest.test_case
            "oracle verdict drives the paused state"
            `Quick
            test_oracle_inactive
        ; Alcotest.test_case
            "paused = oracle OR capital-low OR market closed"
            `Quick
            test_strategy_paused
        ] )
    ; ( "accum quantity"
      , [ Alcotest.test_case
            "staked + venue-available free base, no clamp collapse"
            `Quick
            test_accum_qty
        ] )
    ; ( "snapshot parsing"
      , [ Alcotest.test_case
            "available_balance distinguishes zero from unknown"
            `Quick
            test_available_balance_parse
        ] )
    ; ( "long overlay"
      , [ Alcotest.test_case "parses venue and close" `Quick test_parse_long ] )
    ; ( "perp close"
      , [ Alcotest.test_case
            "nearest exit distance uses the reducing side"
            `Quick
            test_perp_close_distance
        ; Alcotest.test_case
            "balance row carries a disabled ladder's perp"
            `Quick
            test_balance_carries_perp
        ] )
    ; ( "holdings columns"
      , [ Alcotest.test_case
            "empty columns hide before width compaction"
            `Quick
            test_empty_columns_hide_before_width_compaction
        ; Alcotest.test_case
            "empty columns hide at full width"
            `Quick
            test_empty_columns_hide_at_full_width
        ; Alcotest.test_case
            "populated long columns stay visible"
            `Quick
            test_long_columns_shown_with_data
        ; Alcotest.test_case
            "empty short columns hide without perp positions"
            `Quick
            test_short_columns_hidden_without_positions
        ; Alcotest.test_case
            "overlay perp stays grouped with its parent row"
            `Quick
            test_overlay_perp_grouped_with_parent
        ] )
    ; ( "latency formatting"
      , [ Alcotest.test_case
            "sub-microsecond latencies display at ns level"
            `Quick
            test_latency_format
        ; Alcotest.test_case "sample column format" `Quick test_sample_column
        ; Alcotest.test_case
            "p999 gated on the sample basis"
            `Quick
            test_latency_sample_gate
        ] )
    ; ( "latency pages"
      , [ Alcotest.test_case "page navigation wraps both ways" `Quick test_latency_pages
        ; Alcotest.test_case "every page renders rows" `Quick test_latency_page_render
        ; Alcotest.test_case
            "overlay instance gets a nested row"
            `Quick
            test_overlay_latency_row
        ; Alcotest.test_case
            "renamed hedge perp gets a nested row"
            `Quick
            test_renamed_perp_latency_row
        ; Alcotest.test_case
            "trend history survives a wide snapshot"
            `Quick
            test_latency_trend_history
        ] )
    ; ( "footer"
      , [ Alcotest.test_case
            "overlay-only venue gets a status icon"
            `Quick
            test_footer_overlay_venue
        ] )
    ; ( "network latency"
      , [ Alcotest.test_case
            "network windows publish under the EXTERNAL-page labels"
            `Quick
            test_network_latency
        ] )
    ; ( "latency persistence"
      , [ Alcotest.test_case
            "idle windows keep the last measured value"
            `Quick
            test_latency_persistence
        ] )
    ]
;;
