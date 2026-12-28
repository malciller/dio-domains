open Notty
open Theme

(** ENGINE LATENCY: paginated metric table, one row per domain.

    Columns are grouped into pages ([metric_pages]); only the active page's columns
    render. The rows, trend sparkline, and exec-rate columns adapt to the active page. To
    add a measurement, add its label to a page; the engine publishes it under the domain's
    latency map and it appears. Switch pages with ←/→ in the main view. *)

let history_len = 15

(** One rolling series plus the ingest epoch that last refreshed it. *)
type hist_entry =
  { samples : float array
  ; mutable epoch : int
  }

let hist_tbl : (string * string, hist_entry) Hashtbl.t = Hashtbl.create 64

(** Bumped once per snapshot; see [ingest]. *)
let hist_epoch = ref 0

(** Active page index into [metric_pages]; switched with [next_page]/[prev_page]. *)
let active_page_ref = ref 0

(** Exponential moving average of a history array; smooths windowed p99 samples so the
    sparkline tracks trend, not single-window noise. *)
let ema_smooth (arr : float array) ~alpha =
  let out = Array.copy arr in
  let prev = ref arr.(0) in
  for i = 1 to Array.length arr - 1 do
    prev := (alpha *. arr.(i)) +. ((1.0 -. alpha) *. !prev);
    out.(i) <- !prev
  done;
  out
;;

(** Rolling p99 history keyed by (symbol, metric), so each page keeps its own sparkline. A
    key the engine stops publishing is evicted on the next snapshot (see [ingest]), so the
    table tracks the live domain set instead of growing without bound - and no cap ever
    has to clear it wholesale, which would reset every sparkline mid-trend. *)
let update_hist symbol metric p99 =
  let key = symbol, metric in
  let entry =
    try Hashtbl.find hist_tbl key with
    | Not_found ->
      let e = { samples = Array.make history_len 0.0; epoch = !hist_epoch } in
      Hashtbl.add hist_tbl key e;
      e
  in
  entry.epoch <- !hist_epoch;
  let arr = entry.samples in
  for i = 0 to history_len - 2 do
    arr.(i) <- arr.(i + 1)
  done;
  arr.(history_len - 1) <- p99;
  arr
;;

(** Last measured window values per (symbol, metric), persisted across idle windows so
    event-driven metrics (signer, ws ping, rest request) keep their last value instead of
    flipping back to "idle". Only windows with samples refresh it; zero-sample windows
    keep prior values rendered dimmed. Clears when it exceeds [last_vals_max] entries. *)
let last_vals : (string * string, float * float * float * int) Hashtbl.t =
  Hashtbl.create 64
;;

let last_vals_max = 256
let last_value symbol metric = Hashtbl.find_opt last_vals (symbol, metric)

(** Compact sample count for a table cell: 4 columns, so 10000+ collapses to "12k" and a
    non-zero overflow replaces the last column with "+" rather than widening the cell. *)
let format_samples ?(overflow = 0) n =
  let s = if n >= 10_000 then Printf.sprintf "%dk" (n / 1000) else string_of_int n in
  if overflow <= 0
  then s
  else if String.length s < 4
  then s ^ "+"
  else String.sub s 0 3 ^ "+"
;;

(** A percentile needs ten observations above its rank to mean anything: p99 at ~1000
    samples, p999 at ~10,000. Below 1000 a p999 is arithmetically the window maximum, so
    the cell is left blank and the adjacent count carries the truth. *)
let p999_min_samples = 1_000

(** Current rolling p99 history for a (symbol, metric), or a zeroed array. *)
let hist_of symbol metric =
  match Hashtbl.find_opt hist_tbl (symbol, metric) with
  | Some e -> e.samples
  | None -> Array.make history_len 0.0
;;

(** Advance the sparkline history once per snapshot (data cadence), not per render: at up
    to 30 fps, shifting per frame would scroll the sparkline absurdly fast and force a
    redraw every frame. Series this snapshot did not refresh are dropped afterwards, so a
    domain that stops publishing does not pin its key forever. *)
let ingest (snapshot : Snapshot.t) =
  incr hist_epoch;
  List.iter
    (fun (symbol, metrics) ->
      List.iter
        (fun (label, (m : Snapshot.latency_metric)) ->
          if Snapshot.latency_basis m > 0 then ignore (update_hist symbol label m.p99))
        metrics)
    snapshot.latencies;
  Hashtbl.filter_map_inplace
    (fun _ e -> if e.epoch = !hist_epoch then Some e else None)
    hist_tbl
;;

(** Freshness tolerance per metric label: 600s for [oracle] (one analysis pass per ~5
    min + jitter), 15s for everything else. *)
let freshness_tolerance = function
  | "oracle" -> 600.0
  | _ -> 15.0
;;

(** A latency page: named group of per-domain metric columns. Every page renders the same
    domain rows with a different column set, so the section grows to arbitrarily many
    metrics without widening the table. *)
type metric_group =
  { page_label : string
  ; metrics : string list
  ; trend_metric : string (* metric label plotted in the trend column *)
  ; trend_label : string (* header shown above the trend column *)
  ; trend_max_us : float (* full-scale value for the trend sparkline *)
  ; is_external : bool (* venue I/O page: holds the venue-only rows and is ordered last *)
  }

(** Latency pages: two in-process pages, then the venue waits.

    - INTERNAL: the per-domain cycle in execution order. [orderbook] -> [execution] ->
      [prep] -> [strategy] are the sequential segments of one cycle and [cycle] is their
      sum, so truncating the page must never drop it. [oracle] is the capital-oracle's
      per-asset analysis pass on its own ~5 min cadence, so it is listed last: in-process,
      but not part of the cycle. A perp leg that runs inside its owner's domain (a generic
      overlay instance, or a carry controller sharing the hedge grid's domain) gets its
      own nested row keyed by venue. Its passes are charged to what woke them -
      [orderbook] for a book tick, [execution] for a fill, [strategy] otherwise - with its
      setup and persistence under [prep]. Its span is charged to the owner's STRATEGY
      cell, not PREP; the nested row breaks it down.
    - DECISION: the decision path in execution order. [wake] is the park -> running
      handoff, [gate] covers the book read through the strategy call, then the compiled
      strategy's phases [native_res] -> [native_bridge] -> [native_run] ->
      [native_actions].
    - EXTERNAL: waits on the venue, and how fast we react to one. [ws_feed] is
      clock-corrected one-way feed transit, [ws_ping] the WebSocket round trip,
      [rest_request] an HTTP round trip, [signer] the local signature before an order is
      sent, and [e2e] the tick-to-decision span those wakes drive. Not in-process work,
      and with their own budgets.

    No page carries more than six metric columns: at a typical terminal width six is what
    fits before the tail is truncated. *)
let metric_pages =
  [ { page_label = "INTERNAL"
    ; metrics = [ "orderbook"; "execution"; "prep"; "strategy"; "cycle"; "oracle" ]
    ; trend_metric = "cycle"
    ; trend_label = "(TOTAL P99)"
    ; trend_max_us = 100.0
    ; is_external = false
    }
    (* RUN's full scale is its own red line (5us warn, 10us crit): a wider scale leaves
       every healthy run under one block, and the sparkline never draws. *)
  ; { page_label = "DECISION"
    ; metrics =
        [ "wake"; "gate"; "native_res"; "native_bridge"; "native_run"; "native_actions" ]
    ; trend_metric = "native_run"
    ; trend_label = "(RUN P99)"
    ; trend_max_us = 10.0
    ; is_external = false
    }
  ; { page_label = "EXTERNAL"
    ; metrics = [ "ws_feed"; "ws_ping"; "rest_request"; "signer"; "e2e" ]
    ; trend_metric = "ws_feed"
    ; trend_label = "(FEED P99)"
    ; trend_max_us = 200_000.0
    ; is_external = true
    }
  ]
;;

(** Every metric label from the in-process pages. A row carrying none of them is a
    venue-only row (an overlay venue with no domain of its own). *)
let internal_labels =
  List.concat_map (fun p -> if p.is_external then [] else p.metrics) metric_pages
;;

let page_count () = List.length metric_pages
let current_page_index () = min !active_page_ref (max 0 (page_count () - 1))
let next_page () = active_page_ref := (current_page_index () + 1) mod page_count ()

let prev_page () =
  active_page_ref := (current_page_index () - 1 + page_count ()) mod page_count ()
;;

let set_page i = active_page_ref := max 0 (min (page_count () - 1) i)

let page_metrics i =
  match List.nth_opt metric_pages i with
  | Some p -> p.metrics
  | None -> []
;;

let page_trend_label i =
  match List.nth_opt metric_pages i with
  | Some p -> p.trend_label
  | None -> ""
;;

(** Width of the trend column (sparkline + header). The trend header label and the
    sparkline must both fit; a longer label would silently overrun the column and shift
    every border to its right out of alignment. Guarded by a test in
    test_dashboard_holdings. *)
let trend_col_w = 12

(** Widths of one percentile cell and of the sample-count cell that follows them. 7 fits
    every [Theme.format_latency_us] output ("1.2ms", "999µs", "123ns"); 4 fits the compact
    count. *)
let metric_cell_w = 7

let samples_cell_w = 4

(** Gutter between the p999 and sample cells: without it the count reads as a fourth
    percentile. *)
let samples_gap_w = 1

(** Short display header per latency metric: the INTERNAL cycle in execution order BOOK ->
    EVENTS -> PREP -> STRATEGY -> TOTAL, then ORACLE (the off-cycle analysis pass), the
    DECISION path WAKE -> GATE -> RESERVE -> BRIDGE -> RUN -> ACTIONS, and the EXTERNAL
    waits FEED / PING / REST / SIGN with the E2E reaction span. *)
let short_label = function
  | "oracle" -> "ORACLE"
  | "orderbook" -> "BOOK"
  | "execution" -> "EVENTS"
  | "gate" -> "GATE"
  | "prep" -> "PREP"
  | "strategy" -> "STRATEGY"
  | "cycle" -> "TOTAL"
  | "e2e" -> "E2E"
  | "wake" -> "WAKE"
  | "ws_ping" -> "PING"
  | "ws_feed" -> "FEED"
  | "rest_request" -> "REST"
  | "signer" -> "SIGN"
  | "native_res" -> "RESERVE"
  | "native_bridge" -> "BRIDGE"
  | "native_run" -> "RUN"
  | "native_actions" -> "ACTIONS"
  | l -> String.uppercase_ascii (truncate_string 6 l)
;;

let take_first n l =
  let rec aux acc n = function
    | [] -> List.rev acc
    | h :: t -> if n <= 0 then List.rev acc else aux (h :: acc) (n - 1) t
  in
  aux [] n l
;;

(** Section title with page tabs embedded: the active page is wrapped in ◀ ▶ (bold cyan),
    inactive pages are dim, and the ←/→ hint marks the switch keys. *)
let render_latency_title w (snapshot : Snapshot.t) =
  let t = Theme.current () in
  let left =
    I.string A.(fg t.c_title ++ bg t.c_bg ++ st bold) " ╭── ENGINE LATENCY ── "
  in
  let tabs =
    List.mapi
      (fun i p ->
        if i = current_page_index ()
        then I.string A.(fg t.c_cyan ++ bg t.c_bg ++ st bold) (" ◀" ^ p.page_label ^ "▶ ")
        else I.string t.a_dim ("  " ^ p.page_label ^ " "))
      metric_pages
  in
  let hint = I.string t.a_dim "←/→" in
  (* Panel selector: LATENCY is active here, LOGS is the alternative reached with `v`.
     Shown on both panels so the swap is discoverable from the default view. *)
  let selector =
    I.hcat
      [ I.string t.a_dim "  │ "
      ; I.string A.(fg t.c_label ++ bg t.c_bg) "LATENCY"
      ; I.string t.a_dim " · LOGS (v) "
      ]
  in
  let heap =
    I.hcat
      [ I.string t.a_dim "  │ HEAP "
      ; I.string t.a_text (Printf.sprintf "%d MB" snapshot.memory.heap_mb)
      ; I.string t.a_dim " · LIVE "
      ; I.string t.a_text (Printf.sprintf "%d MB" (snapshot.memory.live_kb / 1024))
        (* The sample column is the percentile basis: with rolling windows it spans
           several windows, so it is the only honest denominator for p99/p999. A trailing
           "+" marks samples above the histogram ceiling (counted, not lost). *)
      ; I.string t.a_dim " · n=samples (+ over range)"
      ]
  in
  let prefix =
    I.hcat (left :: (tabs @ [ hint; selector; heap; I.string A.(bg t.c_bg) " " ]))
  in
  let len = I.width prefix in
  let pad_count = max 0 (w - len - 1) in
  let left_rgb = t.accent_rgb in
  let right_rgb = t.bg_rgb in
  let gradient_lines =
    List.init pad_count (fun i ->
      let ratio = float i /. float (max 1 (pad_count - 1)) in
      let fade = ratio *. ratio in
      let c = color_blend left_rgb right_rgb fade in
      I.string A.(fg c ++ bg t.c_bg) "─")
  in
  let end_border = I.string A.(fg t.c_border ++ bg t.c_bg) "╮" in
  I.hcat ((prefix :: gradient_lines) @ [ end_border ])
;;

let render_latencies w (snapshot : Snapshot.t) =
  let t = Theme.current () in
  let lats = snapshot.latencies in
  (* Symbol -> exchange lookup from the strategies. *)
  let sym_to_exch =
    List.map (fun (sym, (s : Snapshot.strategy)) -> sym, s.exchange) snapshot.strategies
  in
  (* An overlay instance row is keyed "<venue>:<instrument>". A bare key with no '/' and
     no venue is a venue-only row, so the key names the exchange to colour it with. *)
  let split_row_key key =
    match String.index_opt key ':' with
    | Some i when i > 0 ->
      String.sub key 0 i, String.sub key (i + 1) (String.length key - i - 1)
    | _ -> "", key
  in
  let exch_of_row key =
    let venue, symbol = split_row_key key in
    if venue <> ""
    then venue
    else (
      match List.assoc_opt symbol sym_to_exch with
      | Some e when e <> "" -> e
      | _ -> if String.contains symbol '/' then "" else symbol)
  in
  (* Keep rows with at least one metric window fresh within its tolerance. A running
     domain publishes a window even with zero samples, so idle-but-running domains stay
     visible instead of flickering out between resets. Freshness is checked across all
     pages so rows stay stable when the user flips pages. *)
  let snapshot_ts = snapshot.timestamp in
  let all_page_labels = List.concat_map (fun p -> p.metrics) metric_pages in
  let row_is_active (_symbol, (metrics : (string * Snapshot.latency_metric) list)) =
    List.exists
      (fun label ->
        match List.assoc_opt label metrics with
        | Some m ->
          m.window_end > 0.0
          && snapshot_ts > 0.0
          && snapshot_ts -. m.window_end < freshness_tolerance label
        | None -> false)
      all_page_labels
  in
  let active_lats = List.filter row_is_active lats in
  (* The overlay-only perp domains (XMR/USDC, ETH/USDC, SOL/USDC, ADA/USD) are the carry
     controller's legs. Nest them under the grid row for the same base asset. A
     builder-deployed dex instrument is keyed "<dex>:<coin>" (xyz:SPCX), so the dex prefix
     has to come off before the base asset is compared - otherwise the leg matched no
     parent and rendered as a top-level row beside its own grid.
     The perp does not always share its parent's ticker (QQQ is hedged on xyz:XYZ100), so
     match the strategy's own perp identity first: the snapshot pairs each grid with the
     exchange/coin it actually trades. Base-asset matching stays as the fallback for
     venue-only overlay rows (e.g. a Lighter long beside a Hyperliquid short). *)
  let base_of_symbol symbol =
    let coin =
      match String.rindex_opt symbol ':' with
      | Some i when i + 1 < String.length symbol ->
        String.sub symbol (i + 1) (String.length symbol - i - 1)
      | _ -> symbol
    in
    match String.index_opt coin '/' with
    | Some i -> String.sub coin 0 i
    | None -> coin
  in
  let grid_symbols = List.map fst snapshot.strategies in
  let perp_parent_of ~venue symbol =
    List.find_map
      (fun (grid, (s : Snapshot.strategy)) ->
        match s.perp with
        | Some p
          when String.equal (String.lowercase_ascii p.exchange) venue
               && String.equal p.coin symbol -> Some grid
        | _ -> None)
      snapshot.strategies
  in
  let parent_of ~venue symbol =
    if venue = "" && List.mem symbol grid_symbols
    then None
    else (
      match perp_parent_of ~venue symbol with
      | Some parent -> Some parent
      | None ->
        let base = base_of_symbol symbol in
        List.find_opt (fun grid -> String.equal (base_of_symbol grid) base) grid_symbols)
  in
  let child_rows = Hashtbl.create 8 in
  List.iter
    (fun ((key, _) as row) ->
      let venue, symbol = split_row_key key in
      match parent_of ~venue symbol with
      | Some parent ->
        let previous =
          try Hashtbl.find child_rows parent with
          | Not_found -> []
        in
        Hashtbl.replace child_rows parent (row :: previous)
      | None -> ())
    active_lats;
  let ordered_rows =
    let emitted = Hashtbl.create 16 in
    let out = ref [] in
    let add (key, metrics) is_child =
      if not (Hashtbl.mem emitted key)
      then (
        Hashtbl.replace emitted key ();
        out := (key, metrics, is_child) :: !out)
    in
    List.iter
      (fun ((key, _) as row) ->
        let venue, symbol = split_row_key key in
        match parent_of ~venue symbol with
        | Some _ -> ()
        | None ->
          add row false;
          (match Hashtbl.find_opt child_rows symbol with
           | Some children ->
             List.iter
               (fun (ckey, cmetrics) ->
                 if not (Hashtbl.mem emitted ckey) then add (ckey, cmetrics) true)
               (List.rev children)
           | None -> ()))
      active_lats;
    List.iter
      (fun (key, metrics) ->
        if not (Hashtbl.mem emitted key) then add (key, metrics) false)
      active_lats;
    List.rev !out
  in
  if active_lats = []
  then I.empty
  else (
    (* Per-metric (warn_us, crit_us) thresholds. The four cycle segments (orderbook,
       execution, prep, strategy) share one budget: green < 10us, yellow 10-20us, red >
       20us. [cycle] is the whole-cycle sum with the wider end-to-end budget: green <
       50us, yellow 50-100us, red > 100us. [oracle] is the separate analysis pass. The
       EXTERNAL waits keep much larger budgets (venue round-trips, not in-process work).
       [f >= warn] is yellow, [f > crit] is red, else green. *)
    let latency_thresholds label =
      match label with
      | "cycle" -> 50.0, 100.0
      | "oracle" | "orderbook" | "gate" | "prep" | "strategy" | "execution" -> 10.0, 20.0
      | "native_run" -> 5.0, 10.0
      | "native_bridge" | "native_actions" | "native_res" -> 50.0, 100.0
      (* Application-layer latency: tick published by the feed thread -> decision
         finished, and the wake half of it (futex round-trip plus the scheduler). *)
      | "e2e" -> 100.0, 500.0
      | "wake" -> 50.0, 200.0
      | "ws_ping" -> 20_000.0, 100_000.0
      | "ws_feed" -> 50_000.0, 200_000.0
      | "rest_request" -> 100_000.0, 500_000.0
      | "signer" -> 1_000.0, 10_000.0
      | _ -> 50.0, 100.0
    in
    let severity_of_value label f =
      let warn, crit = latency_thresholds label in
      if f > crit
      then 2 (* red *)
      else if f >= warn
      then 1 (* yellow *)
      else 0 (* green *)
    in
    let severity label f samples =
      if samples = 0 then 3 (* dim *) else severity_of_value label f
    in
    let page = List.nth metric_pages (current_page_index ()) in
    (* Venue-only rows carry network windows only; keep them off the in-process pages
       rather than draw a row of "--". *)
    let page_rows =
      if page.is_external
      then ordered_rows
      else
        List.filter
          (fun (_, metrics, _) ->
            List.exists (fun label -> List.mem_assoc label metrics) internal_labels)
          ordered_rows
    in
    let n_metrics = List.length page.metrics in
    let metric_block_w = (3 * metric_cell_w) + samples_gap_w + samples_cell_w in
    (* Fit as many whole columns as the terminal allows instead of falling back to two: a
       narrower window should lose the tail of the page, not every metric after the
       second. *)
    let fits = 1 + max 0 ((w - 62) / (metric_block_w + 3)) in
    let page_cols =
      if n_metrics <= fits
      then page.metrics
      else (
        (* Truncate from the tail, but never drop the column the trend plots: on INTERNAL
           that is TOTAL, and losing the whole cycle while its sparkline still shows it is
           the most confusing way to run out of width. *)
        let head = take_first (max 1 (fits - 1)) page.metrics in
        if List.exists (String.equal page.trend_metric) head
        then head
        else head @ [ page.trend_metric ])
    in
    let page_labels = List.map short_label page_cols in
    (* Two-row header: metric names on the first row, p50/p99/p999 sub-headers on the
       second. *)
    let header_row1 =
      I.hcat
        ([ I.string t.a_border " │  "
         ; col 13 t.a_label ""
         ; I.string t.a_border " │ "
         ; col trend_col_w t.a_label (pad_right trend_col_w "   TREND   ")
         ; I.string t.a_border " │ "
         ]
         @ List.mapi
             (fun i lbl ->
               let len = String.length lbl in
               let pad = (metric_block_w - len) / 2 in
               let s = String.make pad ' ' ^ lbl in
               let img = col metric_block_w t.a_label s in
               if i = 0 then img else I.hcat [ I.string t.a_border " │ "; img ])
             page_labels)
    in
    let header_row2 =
      I.hcat
        ([ I.string t.a_border " │  "
         ; col 13 t.a_label "DOMAIN"
         ; I.string t.a_border " │ "
         ; col trend_col_w t.a_dim (truncate_string trend_col_w page.trend_label)
         ; I.string t.a_border " │ "
         ]
         @ List.mapi
             (fun i _lbl ->
               let img =
                 I.hcat
                   [ col_right metric_cell_w t.a_dim "p50"
                   ; col_right metric_cell_w t.a_dim "p99"
                   ; col_right metric_cell_w t.a_dim "p999"
                   ; I.string t.a_dim (String.make samples_gap_w ' ')
                   ; col_right samples_cell_w t.a_dim "n"
                   ]
               in
               if i = 0 then img else I.hcat [ I.string t.a_border " │ "; img ])
             page_labels)
    in
    let header = I.vcat [ close_row w header_row1; close_row w header_row2 ] in
    let rows =
      List.mapi
        (fun i (key, metrics, is_child) ->
          let _, symbol = split_row_key key in
          let bg_color = if i mod 2 = 1 then t.c_panel else t.c_bg in
          let a_text = A.(t.a_text ++ bg bg_color) in
          let a_green = A.(t.a_green ++ bg bg_color) in
          let a_green_dark = A.(t.a_green_dark ++ bg bg_color) in
          let a_red = A.(t.a_red ++ bg bg_color) in
          let a_yellow = A.(t.a_yellow ++ bg bg_color) in
          let a_dim = A.(t.a_dim ++ bg bg_color) in
          let a_border = A.(t.a_border ++ bg bg_color) in
          let a_border_outer = A.(t.a_border ++ bg t.c_bg) in
          let a_bright = A.(t.a_bright ++ bg bg_color) in
          let exch_sym_attr ?dim exch =
            A.(Theme.exch_sym_attr ?dim exch ++ bg bg_color)
          in
          let attr_of_sev = function
            | 2 -> a_red
            | 1 -> a_yellow
            | 0 -> a_green
            | _ -> a_dim
          in
          let latency_cell_attr sev f = if Theme.is_sub_us f then a_green_dark else sev in
          let col w attr s = I.string attr (Theme.pad_right w s) in
          let col_right w attr s = I.string attr (Theme.pad_left w s) in
          let close_row w img =
            let d = w - I.width img - 2 in
            I.hcat
              [ img
              ; I.string A.(bg bg_color) (String.make (max 0 d) ' ')
              ; I.string A.(bg bg_color) " "
              ; I.string a_border_outer "│"
              ]
          in
          let render_sparkline_local w data max_val attr_fn =
            let len = Array.length data in
            let start_idx = max 0 (len - w) in
            let visible_len = min w len in
            let empty_w = w - visible_len in
            let blocks =
              List.init visible_len (fun idx ->
                let v = data.(start_idx + idx) in
                let ratio = if max_val > 0.0 then v /. max_val else 0.0 in
                let ratio = max 0.0 (min 1.0 ratio) in
                (* Any non-zero sample gets at least the bottom dots: flooring alone
                   leaves everything under a seventh of full scale invisible, so a live
                   but fast metric reads as a dead sparkline. *)
                let block_idx =
                  if v <= 0.0 then 0 else max 1 (int_of_float (ratio *. 7.0))
                in
                let block_idx = min 7 block_idx in
                I.string (attr_fn v) Theme.block_chars.(block_idx))
            in
            I.hcat (I.string a_dim (String.make empty_w ' ') :: blocks)
          in
          let mlist = metrics in
          (* The percentile basis, not the newest window's count: with rolling windows the
             published percentiles span several windows, so a per-window count understates
             them by up to the rolling depth. Frames from an engine that predates the
             field fall back to the per-window count. *)
          let basis = Snapshot.latency_basis in
          let find_metric label =
            match List.assoc_opt label mlist with
            | Some (m : Snapshot.latency_metric) ->
              m.p50, m.p99, m.p999, basis m, m.overflow
            | None -> 0.0, 0.0, 0.0, 0, 0
          in
          let worst_sev =
            List.fold_left
              (fun worst label ->
                let _, p99, _, samples, _ = find_metric label in
                if samples > 0
                then max worst (severity label p99 samples)
                else (
                  match last_value key label with
                  | Some (_, lp99, _, _) -> max worst (severity_of_value label lp99)
                  | None -> worst))
              0
              page_cols
          in
          let dot_attr = attr_of_sev worst_sev in
          let metric_cells =
            List.mapi
              (fun i label ->
                let p50, p99, p999, samples, overflow = find_metric label in
                let fresh = samples > 0 in
                let p50, p99, p999, samples, overflow, stale =
                  if fresh
                  then (
                    Hashtbl.replace last_vals (key, label) (p50, p99, p999, samples);
                    p50, p99, p999, samples, overflow, false)
                  else (
                    match last_value key label with
                    | Some (lp50, lp99, lp999, ln) -> lp50, lp99, lp999, ln, 0, true
                    | None -> 0.0, 0.0, 0.0, 0, 0, false)
                in
                (* p999 is a percentile only once the basis holds 1000 samples: below that
                   ceil(0.999*n) = n, so the number is the window maximum wearing a
                   percentile's name. Keep the cell width and draw a dash instead. *)
                let p999_shown = samples >= p999_min_samples in
                let value_cell v shown =
                  if stale
                  then col_right metric_cell_w a_dim (format_latency_us v)
                  else if shown
                  then
                    col_right
                      metric_cell_w
                      (latency_cell_attr (attr_of_sev (severity_of_value label v)) v)
                      (format_latency_us v)
                  else col_right metric_cell_w a_dim "-"
                in
                let img =
                  if fresh || stale
                  then
                    I.hcat
                      [ value_cell p50 true
                      ; value_cell p99 true
                      ; value_cell p999 p999_shown
                      ; I.string A.(bg bg_color) (String.make samples_gap_w ' ')
                      ; col_right
                          samples_cell_w
                          (if overflow > 0 then a_red else if stale then a_dim else a_text)
                          (format_samples ~overflow samples)
                      ]
                  else (
                    (* No window and no remembered value: the row has no data for this
                       metric (a perp leg has no oracle pass). *)
                    let pad = (metric_block_w - 4) / 2 in
                    col metric_block_w a_dim (String.make pad ' ' ^ "idle"))
                in
                if i = 0 then img else I.hcat [ I.string a_border " │ "; img ])
              page_cols
          in
          let t_smooth = ema_smooth (hist_of key page.trend_metric) ~alpha:0.5 in
          let trend_spark =
            render_sparkline_local trend_col_w t_smooth page.trend_max_us (fun v ->
              latency_cell_attr (attr_of_sev (severity_of_value page.trend_metric v)) v)
          in
          let exch = exch_of_row key in
          let sym_attr = if exch <> "" then exch_sym_attr exch else a_bright in
          let display_symbol =
            if is_child
            then " ↳" ^ truncate_string 8 (base_of_symbol symbol)
            else truncate_string 10 symbol
          in
          close_row
            w
            (I.hcat
               ([ I.string a_border_outer " │"
                ; I.string A.(bg bg_color) "  "
                ; I.string dot_attr "●"
                ; I.string a_text " "
                ; col 11 sym_attr display_symbol
                ; I.string a_border " │ "
                ; trend_spark
                ; I.string a_border " │ "
                ]
                @ metric_cells)))
        page_rows
    in
    let title = render_latency_title w snapshot in
    I.vcat ((title :: header :: rows) @ [ section_footer w ]))
;;
