open Notty
open Theme

(** INACTIVE oracle decision (oracle-paused; the grid places no new orders); [false] when
    no decision exists. Alias of [Snapshot.oracle_inactive] for existing callers/tests. *)
let oracle_inactive = Snapshot.oracle_inactive

let strategy_paused = Snapshot.strategy_paused

(** Free (uncommitted) base. Prefer [available], the venue's own hold-netted figure (total
    minus the base locked in resting orders, staking excluded): it is authoritative and
    needs no local bookkeeping. Only fall back to the [base - staked - pending] estimate
    when the venue reports nothing (older snapshots, venues with no available figure),
    because that estimate double-nets the exchange hold already inside [base] and clamps
    to zero whenever a stale locally-tracked sell over-counts [pending], silently dropping
    the whole free-spot term. *)
let free_base_of ~staked ~pending ~available base =
  match available with
  | Some a when Float.is_finite a && a >= 0.0 -> a
  | _ -> Float.max 0.0 (base -. staked -. pending)
;;

(** Accumulated quantity: inventory not committed to a resting sell. [staked] is part of
    [base] but non-tradeable, so it is never reduced by a resting sell. The result is
    clamped to [base]: [staked] is already included in the total holding, so a venue/feed
    that reports a staking-inclusive [available] figure must not inflate the accumulated
    quantity above what is actually held.
    @return [min base (staked + {!free_base_of})] *)
let accum_qty_of ~staked ~pending ~available base =
  let qty = staked +. free_base_of ~staked ~pending ~available base in
  if Float.is_finite base && base > 0.0 then Float.min base qty else qty
;;

(** Mark-to-close distance that counts as "about to execute" for the row flash. *)
let perp_close_flash_pct = 0.25

(** Nearest perp exit (the side that reduces the position) as a price. A short exits on
    its buys, a long on its sells; the order closest to the mark wins. *)
let perp_close_price (p : Snapshot.perp) =
  if (not p.has_position) || p.mark <= 0.0
  then None
  else (
    let exits = if p.qty < 0.0 then p.buy_orders else p.sell_orders in
    let exits = List.filter (fun (o : Snapshot.order) -> o.price > 0.0) exits in
    match exits with
    | [] -> None
    | first :: rest ->
      let nearest =
        List.fold_left
          (fun (best : Snapshot.order) (o : Snapshot.order) ->
            if abs_float (o.price -. p.mark) < abs_float (best.price -. p.mark)
            then o
            else best)
          first
          rest
      in
      Some nearest.price)
;;

(** Nearest perp exit as a percentage of the perp mark. Negative when a short's close sits
    below the mark, positive for a long's above. *)
let perp_close_dist_pct (p : Snapshot.perp) =
  match perp_close_price p with
  | Some price -> Some ((price -. p.mark) /. p.mark *. 100.0)
  | None -> None
;;

(** Resting buy price: the strategy's tracked price (follows amendments), else the
    lowest open exchange buy order. Keeps a committed buy visible when the domain is
    halted by an oracle INACTIVE decision and its state goes stale. *)
let strategy_buy_price (s : Snapshot.strategy) =
  if s.buy_price > 0.0
  then s.buy_price
  else (
    match List.filter Snapshot.is_grid_order s.market.buy_orders with
    | [] -> 0.0
    | o :: rest ->
      List.fold_left (fun acc (o : Snapshot.order) -> min acc o.price) o.price rest)
;;

let strategy_sell_orders (s : Snapshot.strategy) =
  if s.sell_orders <> []
  then s.sell_orders
  else List.filter Snapshot.is_grid_order s.market.sell_orders
;;

let strategy_long_positions (s : Snapshot.strategy) =
  List.filter (fun (l : Snapshot.long_position) -> l.long_has_position) s.longs
;;

let nearest_long_position (positions : Snapshot.long_position list) =
  List.fold_left
    (fun (best : Snapshot.long_position option) (l : Snapshot.long_position) ->
      match best with
      | None -> Some l
      | Some b ->
        (match b.long_close_distance_pct, l.long_close_distance_pct with
         | Some bd, Some ld -> if abs_float ld < abs_float bd then Some l else best
         | None, Some _ -> Some l
         | _ -> best))
    None
    positions
;;

let closest_sell_price_opt_of (orders : Snapshot.order list) =
  let sell_prices =
    List.filter_map
      (fun (o : Snapshot.order) -> if o.price > 0.0 then Some o.price else None)
      orders
  in
  match sell_prices with
  | [] -> None
  | prices -> Some (List.fold_left min (List.hd prices) prices)
;;

let closest_sell_dist_pct_of ~mid (orders : Snapshot.order list) =
  let sell_prices =
    List.filter_map
      (fun (o : Snapshot.order) ->
        if o.price > 0.0 && mid > 0.0
        then Some ((o.price -. mid) /. mid *. 100.0)
        else None)
      orders
  in
  match sell_prices with
  | [] -> None
  | prices ->
    Some
      (List.fold_left
         (fun acc p -> if abs_float p < abs_float acc then p else acc)
         (List.hd prices)
         prices)
;;

type flex_column =
  | Col_symbol
  | Col_price
  | Col_s_qty
  | Col_s_close
  | Col_d_s
  | Col_d_l
  | Col_l_close
  | Col_l_qty
  | Col_buy
  | Col_d_buy
  | Col_d_sell
  | Col_sell
  | Col_sells
  | Col_hold_qty
  | Col_hold_val
  | Col_accum_qty
  | Col_accum_val
;;

let flex_base_width ~compact = function
  | Col_symbol -> if compact then 14 else 15
  | Col_price -> 13
  | Col_s_qty -> 8
  | Col_s_close -> if compact then 12 else 11
  | Col_d_s -> if compact then 6 else 7
  | Col_d_l -> if compact then 6 else 7
  | Col_l_close -> if compact then 12 else 11
  | Col_l_qty -> 8
  | Col_buy -> 11
  | Col_d_buy -> 8
  | Col_d_sell -> 8
  | Col_sell -> 11
  | Col_sells -> 6
  | Col_hold_qty -> if compact then 10 else 12
  | Col_hold_val -> 10
  | Col_accum_qty -> if compact then 10 else 12
  | Col_accum_val -> 10
;;

let render_strategies ?(selected_index = None) w (snapshot : Snapshot.t) =
  let t = Theme.current () in
  let a_border = t.a_border in
  let a_label = t.a_label in
  let c_bg = t.c_bg in
  let c_panel = t.c_panel in
  let c_border = t.c_border in
  let c_green = t.c_green in
  let c_red = t.c_red in
  let c_cyan = t.c_cyan in
  let c_label = t.c_label in
  let c_bright = t.c_bright in
  let c_near_fill = t.c_near_fill in
  let c_near_sell = t.c_near_sell in
  let strats = snapshot.strategies in
  let all_balances = snapshot.balances in
  let active_rows_data, paused_rows_data =
    List.partition (fun (_symbol, s) -> not (strategy_paused s)) strats
  in
  let strat_keys =
    List.map
      (fun (sym, (s : Snapshot.strategy)) ->
        let base = if s.market.base_asset = "" then sym else s.market.base_asset in
        (s.exchange, sym), (s.exchange, base))
      strats
  in
  let valid_balances =
    List.filter
      (fun (b : Snapshot.balance) ->
        let is_strat_asset =
          List.exists
            (fun ((ex1, s1), (ex2, b2)) ->
              (ex1 = b.exchange && (s1 = b.symbol || s1 = b.asset))
              || (ex2 = b.exchange && b2 = b.asset))
            strat_keys
        in
        (* A synthesized row has no spot balance; its perp leg is the whole row. A perp
           leg already shown on its parent strategy row must not get a second line. *)
        (b.balance > 0.0 || Option.is_some b.perp)
        && (not is_strat_asset)
        && not (Snapshot.balance_matches_strategy_perp ~strategies:strats b))
      all_balances
  in
  let inactive_rows_data =
    List.filter
      (fun (b : Snapshot.balance) -> not (Snapshot.is_quote_asset b.asset))
      valid_balances
  in
  let quote_rows_data =
    List.filter
      (fun (b : Snapshot.balance) -> b.balance > 0.0 && Snapshot.is_quote_asset b.asset)
      all_balances
  in
  let displayed_balances = inactive_rows_data @ quote_rows_data in
  (* Hide optional columns whose cells are all empty across every row before width
     pressure hides any column that still carries real data. A long overlay that is not
     live leaves its three columns as "--"; removing them can keep the full spot layout
     visible on a narrower terminal instead of dropping Δ BUY / Δ SELL. *)
  let show_s_qty =
    List.exists
      (fun (_, (s : Snapshot.strategy)) ->
        match s.perp with
        | Some p -> p.has_position
        | None -> false)
      strats
    || List.exists
         (fun (b : Snapshot.balance) ->
           match b.perp with
           | Some p -> p.has_position
           | None -> false)
         displayed_balances
  in
  let show_s_close =
    List.exists
      (fun (_, (s : Snapshot.strategy)) ->
        match s.perp with
        | Some p -> Option.is_some (perp_close_price p)
        | None -> false)
      strats
    || List.exists
         (fun (b : Snapshot.balance) ->
           match b.perp with
           | Some p -> Option.is_some (perp_close_price p)
           | None -> false)
         displayed_balances
  in
  let show_d_s =
    List.exists
      (fun (_, (s : Snapshot.strategy)) ->
        match s.perp with
        | Some p -> Option.is_some (perp_close_dist_pct p)
        | None -> false)
      strats
    || List.exists
         (fun (b : Snapshot.balance) ->
           match b.perp with
           | Some p -> Option.is_some (perp_close_dist_pct p)
           | None -> false)
         displayed_balances
  in
  let strategy_rows = List.map snd strats in
  let long_positions_by_row = List.map strategy_long_positions strategy_rows in
  let nearest_longs = List.map nearest_long_position long_positions_by_row in
  let show_l_qty = List.exists (fun positions -> positions <> []) long_positions_by_row in
  let show_l_close =
    List.exists
      (function
        | Some (l : Snapshot.long_position) -> Option.is_some l.long_close_price
        | None -> false)
      nearest_longs
  in
  let show_d_l =
    List.exists
      (function
        | Some (l : Snapshot.long_position) ->
          Option.is_some l.long_close_distance_pct
        | None -> false)
      nearest_longs
  in
  let show_buy =
    List.exists (fun (s : Snapshot.strategy) -> strategy_buy_price s > 0.0) strategy_rows
  in
  let show_d_buy =
    List.exists
      (fun (s : Snapshot.strategy) ->
        strategy_buy_price s > 0.0 && s.market.mid > 0.0)
      strategy_rows
  in
  let show_sell =
    List.exists
      (fun (s : Snapshot.strategy) ->
        Option.is_some (closest_sell_price_opt_of (strategy_sell_orders s)))
      strategy_rows
    || List.exists
         (fun (b : Snapshot.balance) ->
           Option.is_some (closest_sell_price_opt_of b.sell_orders))
         displayed_balances
  in
  let show_d_sell =
    List.exists
      (fun (s : Snapshot.strategy) ->
        Option.is_some
          (closest_sell_dist_pct_of ~mid:s.market.mid (strategy_sell_orders s)))
      strategy_rows
    || List.exists
         (fun (b : Snapshot.balance) ->
           Option.is_some (closest_sell_dist_pct_of ~mid:b.mid b.sell_orders))
         displayed_balances
  in
  let show_sells = strats <> [] || inactive_rows_data <> [] in
  (* Fixed column widths total [base_w]; compact drops the spot deltas and narrows the
     perp cells. The compact threshold is the full layout's width after empty columns are
     removed: below it, the full row would be cropped. Spare viewport width is shared
     evenly across the flexible columns so the table reaches the right edge without
     opening a gulf in one block. *)
  let flex_columns ~compact =
    [ Col_symbol; Col_price ]
    @ (if show_s_qty then [ Col_s_qty ] else [])
    @ (if show_s_close then [ Col_s_close ] else [])
    @ (if show_d_s then [ Col_d_s ] else [])
    @ (if show_d_l then [ Col_d_l ] else [])
    @ (if show_l_close then [ Col_l_close ] else [])
    @ (if show_l_qty then [ Col_l_qty ] else [])
    @ (if show_buy then [ Col_buy ] else [])
    @ (if (not compact) && show_d_buy then [ Col_d_buy ] else [])
    @ (if (not compact) && show_d_sell then [ Col_d_sell ] else [])
    @ (if show_sell then [ Col_sell ] else [])
    @ (if show_sells then [ Col_sells ] else [])
    @ [ Col_hold_qty; Col_hold_val; Col_accum_qty; Col_accum_val ]
  in
  let spacer_count =
    (if show_s_qty && show_s_close then 1 else 0)
    + if show_l_qty && (show_d_l || show_l_close) then 1 else 0
  in
  let base_width ~compact =
    let cols = flex_columns ~compact in
    (* 3 cursor/prefix + 3 status + 2 left border + 17 spot gauge + 2 right border. *)
    27 + spacer_count
    + List.fold_left
        (fun acc col -> acc + flex_base_width ~compact col)
        0
        cols
  in
  let full_base_w = base_width ~compact:false in
  let is_compact = w - 2 < full_base_w in
  let cols = flex_columns ~compact:is_compact in
  let base_w = base_width ~compact:is_compact in
  let extra = max 0 (w - 2 - base_w) in
  let n_flex = max 1 (List.length cols) in
  let widen i =
    let share = extra / n_flex in
    share + if i < extra mod n_flex then 1 else 0
  in
  let widths =
    List.mapi
      (fun i col -> col, flex_base_width ~compact:is_compact col + widen i)
      cols
  in
  let width_of col =
    match List.assoc_opt col widths with
    | Some width -> width
    | None -> flex_base_width ~compact:is_compact col
  in
  let w_symbol = width_of Col_symbol in
  let w_price = width_of Col_price in
  let w_sqty = width_of Col_s_qty in
  let w_sclose = width_of Col_s_close in
  let w_ds = width_of Col_d_s in
  let w_dl = width_of Col_d_l in
  let w_lclose = width_of Col_l_close in
  let w_lqty = width_of Col_l_qty in
  let w_buy = width_of Col_buy in
  let w_sell = width_of Col_sell in
  let w_sells = width_of Col_sells in
  let w_hold_qty = width_of Col_hold_qty in
  let w_hold_val = width_of Col_hold_val in
  let w_accum_qty = width_of Col_accum_qty in
  let w_accum_val = width_of Col_accum_val in
  let w_dbuy = width_of Col_d_buy in
  let w_dsell = width_of Col_d_sell in
  let sym_width = if is_compact then 8 else 10 in
  (* Column header row; compact layout omits the spot deltas and narrows the perp cells.
     Columns with no data in any row are omitted from both layouts. *)
  let header_parts =
    [ I.string a_border " │ "
    ; col w_symbol a_label "SYMBOL"
    ; col 3 a_label "ST"
    ; col_right w_price a_label "PRICE"
    ; I.string a_border "│ "
    ]
    @ (if show_s_qty then [ col w_sqty a_label "S QTY" ] else [])
    @ (if show_s_qty && show_s_close then [ I.string a_border " " ] else [])
    @ (if show_s_close then [ col_right w_sclose a_label "S CLOSE @" ] else [])
    @ (if show_d_s then [ col_right w_ds a_label "Δ S" ] else [])
    @ (if show_d_l then [ col_right w_dl a_label "Δ L" ] else [])
    @ (if show_l_close then [ col_right w_lclose a_label "L CLOSE @" ] else [])
    @ (if show_l_qty && (show_d_l || show_l_close)
       then [ I.string a_border " " ]
       else [])
    @ (if show_l_qty then [ col w_lqty a_label "L QTY" ] else [])
    @ (if show_buy then [ col_right w_buy a_label "BUY @" ] else [])
    @ (if (not is_compact) && show_d_buy
       then [ col_right w_dbuy a_label "Δ BUY" ]
       else [])
    @ [ col 17 a_label "SPOT DIST" ]
    @ (if (not is_compact) && show_d_sell
       then [ col_right w_dsell a_label "Δ SELL" ]
       else [])
    @ (if show_sell then [ col_right w_sell a_label "SELL @" ] else [])
    @ (if show_sells then [ col_right w_sells a_label "SELLS" ] else [])
    @ [ I.string a_border "│ "
      ; col_right w_hold_qty a_label "HOLD QTY"
      ; col_right w_hold_val a_label "HOLD VAL"
      ; col_right w_accum_qty a_label "ACCUM QTY"
      ; col_right w_accum_val a_label "ACCUM VAL"
      ]
  in
  let header = close_row w (I.hcat header_parts) in
  let build_strategy_row ?(is_selected = false) is_even (symbol, (s : Snapshot.strategy)) =
    let exchange = s.exchange in
    let cap_low = s.capital_low in
    let expo_high = s.exposure_high in
    let mid = s.market.mid in
    let base_bal = s.market.base_balance in
    let staked_bal = s.market.staked_balance in
    let hold_value = base_bal *. mid in
    let buy_price = strategy_buy_price s in
    let sell_orders = strategy_sell_orders s in
    let pending_sell_qty =
      List.fold_left
        (fun qty_acc (o : Snapshot.order) ->
          if o.price > 0.0 && o.qty > 0.0 then qty_acc +. o.qty else qty_acc)
        0.0
        sell_orders
    in
    let accum_holding =
      accum_qty_of
        ~staked:staked_bal
        ~pending:pending_sell_qty
        ~available:s.market.available_balance
        base_bal
    in
    let accum_hold_value = accum_holding *. mid in
    (* The distance is a property of the resting order and the market, not of available
       capital: a book halted for capital still has a buy whose distance is the move
       needed to fill it. The status icon already reports the capital halt. *)
    let buy_dist_pct =
      if buy_price > 0.0 && mid > 0.0
      then Some ((buy_price -. mid) /. mid *. 100.0)
      else None
    in
    let closest_sell_dist_pct = closest_sell_dist_pct_of ~mid sell_orders in
    let grid_interval_lo = s.grid_interval_lo in
    let grid_interval = if grid_interval_lo > 0.0 then grid_interval_lo else 1.0 in
    let close_thresh = 0.5 *. grid_interval in
    let far_thresh = 2.0 *. grid_interval in
    let closest_sell_price_opt = closest_sell_price_opt_of sell_orders in
    let has_buy = (not cap_low) && (not expo_high) && buy_price > 0.0 && mid > 0.0 in
    let has_sell = closest_sell_price_opt <> None in
    let execution_proximity_opt =
      match has_buy, closest_sell_price_opt with
      | true, Some sell_price when mid > 0.0 && sell_price > buy_price ->
        let range = sell_price -. buy_price in
        Some ((mid -. buy_price) /. range *. 100.0)
      | true, None -> Some 0.0
      | false, Some _ -> Some 100.0
      | _ -> None
    in
    let close_price_opt =
      match s.perp with
      | Some p -> perp_close_price p
      | None -> None
    in
    let close_dist_pct =
      match s.perp with
      | Some p -> perp_close_dist_pct p
      | None -> None
    in
    let long_positions = strategy_long_positions s in
    let long_qty =
      List.fold_left
        (fun acc (l : Snapshot.long_position) -> acc +. abs_float l.long_qty)
        0.0
        long_positions
    in
    (* The displayed long close is the one nearest the mark, matching its distance. *)
    let nearest_long = nearest_long_position long_positions in
    let long_dist_pct =
      match nearest_long with
      | Some l -> l.long_close_distance_pct
      | None -> None
    in
    let long_close_price_opt =
      match nearest_long with
      | Some l -> l.long_close_price
      | None -> None
    in
    let near_buy, near_sell =
      let cap_pct_thresh = 0.25 in
      let abs_near_buy =
        match buy_dist_pct with
        | Some d -> abs_float d <= cap_pct_thresh
        | None -> false
      in
      let abs_near_sell =
        match closest_sell_dist_pct with
        | Some d -> abs_float d <= cap_pct_thresh
        | None -> false
      in
      match execution_proximity_opt with
      | Some pos -> pos < 25.0 && abs_near_buy, pos > 75.0 && abs_near_sell
      | None ->
        let is_near_buy =
          match buy_dist_pct with
          | Some d -> abs_float d < close_thresh && abs_near_buy
          | None -> false
        in
        is_near_buy, false
    in
    (* The close is an order too: reuse the side's near-fill tint. *)
    let near_close =
      match close_dist_pct with
      | Some d -> abs_float d <= perp_close_flash_pct
      | None -> false
    in
    let near_long_close =
      match long_dist_pct with
      | Some d -> abs_float d <= perp_close_flash_pct
      | None -> false
    in
    (* Blink the near-fill tint while price is close to execution; a solid tint (the
       previous [Anim.flash] behavior) reads as static and loses the "about to fill" cue. *)
    if near_buy || near_sell || near_close || near_long_close
    then Anim.motion_pending := true;
    let blink_on = Anim.blink () in
    let flash_grid_buy = near_buy && blink_on in
    let flash_grid_sell = near_sell && blink_on in
    let flash_short_close = near_close && blink_on in
    let flash_long_close = near_long_close && blink_on in
    let bg_color = if is_even then c_panel else c_bg in
    let a_text = A.(t.a_text ++ bg bg_color) in
    let a_green = A.(t.a_green ++ bg bg_color) in
    let a_yellow = A.(t.a_yellow ++ bg bg_color) in
    let a_cyan = A.(t.a_cyan ++ bg bg_color) in
    let a_dim = A.(t.a_dim ++ bg bg_color) in
    let a_border = A.(t.a_border ++ bg bg_color) in
    let a_border_outer = A.(t.a_border ++ bg c_bg) in
    let a_near_fill_green = A.(t.a_near_fill_green ++ bg c_near_fill) in
    let a_near_sell_red = A.(t.a_near_sell_red ++ bg c_near_sell) in
    let exch_sym_attr ?dim exch = A.(Theme.exch_sym_attr ?dim exch ++ bg bg_color) in
    let col w attr s = I.string attr (pad_right w (truncate_string w s)) in
    let col_right w attr s = I.string attr (pad_left w (truncate_string w s)) in
    let close_row w img = close_row w img in
    let cursor_img =
      if is_selected
      then I.string A.(fg c_cyan ++ bg bg_color ++ st bold) " ▶"
      else I.string a_border_outer " │"
    in
    let gauge_img =
      render_proximity_slider ~has_buy ~has_sell 17 execution_proximity_opt
    in
    let market_is_closed = s.market_is_closed in
    let oracle_paused = oracle_inactive s in
    let has_resting_buy = buy_price > 0.0 in
    let status_str, status_attr =
      if ((not has_resting_buy) && (oracle_paused || cap_low || expo_high))
         || market_is_closed
      then "⏸", a_yellow
      else "▶", a_green
    in
    let short_qty_str, short_qty_attr =
      match s.perp with
      | Some p when p.has_position -> format_qty (abs_float p.abs_qty), a_cyan
      | _ -> "--", a_dim
    in
    let short_qty_str = truncate_string 8 short_qty_str in
    let short_close_str, short_close_attr =
      match close_price_opt with
      | Some p -> format_price p, if flash_short_close then a_near_fill_green else a_green
      | None -> "--", a_dim
    in
    let short_dist_str, short_dist_attr =
      match close_dist_pct with
      | None -> "--", a_dim
      | Some d ->
        let abs_d = abs_float d in
        let attr =
          if abs_d < close_thresh
          then a_green
          else if abs_d < far_thresh
          then a_cyan
          else a_dim
        in
        format_pct d, attr
    in
    let short_dist_attr =
      if flash_short_close
      then A.(t.a_near_fill_green ++ bg c_near_fill)
      else short_dist_attr
    in
    let long_qty_str, long_qty_attr =
      match long_positions with
      | [] -> "--", a_dim
      | _ -> truncate_string 8 (format_qty long_qty), a_cyan
    in
    let long_close_str, long_close_attr =
      match long_close_price_opt with
      | Some p -> format_price p, if flash_long_close then a_near_sell_red else a_yellow
      | None -> "--", a_dim
    in
    let long_dist_str, long_dist_attr =
      match long_dist_pct with
      | None -> "--", a_dim
      | Some d ->
        let abs_d = abs_float d in
        let attr =
          if abs_d < close_thresh
          then a_green
          else if abs_d < far_thresh
          then a_cyan
          else a_dim
        in
        format_pct d, attr
    in
    let long_dist_attr =
      if flash_long_close then A.(t.a_near_sell_red ++ bg c_near_sell) else long_dist_attr
    in
    let exch_tag = exch_tag_of exchange in
    let buy_dist_str, buy_dist_attr =
      match buy_dist_pct with
      | None -> "--", a_dim
      | Some d ->
        let abs_d = abs_float d in
        let attr =
          if abs_d < close_thresh
          then a_green
          else if abs_d < far_thresh
          then a_cyan
          else a_dim
        in
        format_pct d, attr
    in
    let buy_dist_attr =
      if flash_grid_buy then A.(t.a_near_fill_green ++ bg c_near_fill) else buy_dist_attr
    in
    let sell_dist_str, sell_dist_attr =
      match closest_sell_dist_pct with
      | None -> "--", a_dim
      | Some d ->
        let abs_d = abs_float d in
        let attr =
          if abs_d < close_thresh
          then a_yellow
          else if abs_d < far_thresh
          then a_cyan
          else a_dim
        in
        format_pct d, attr
    in
    let sell_dist_attr =
      if flash_grid_sell then A.(t.a_near_sell_red ++ bg c_near_sell) else sell_dist_attr
    in
    let sell_price_str, sell_price_attr =
      match closest_sell_price_opt with
      | Some sp -> format_price sp, if flash_grid_sell then a_near_sell_red else a_yellow
      | None -> "--", a_dim
    in
    let sell_count_str, sell_count_attr =
      if s.sell_count > 0
      then add_commas (string_of_int s.sell_count), a_yellow
      else "0", a_dim
    in
    let row_text = a_text in
    let sym_attr = exch_sym_attr exchange in
    let p_fg =
      match buy_dist_pct, closest_sell_dist_pct with
      | Some b, Some s -> if abs_float b < abs_float s then c_green else c_red
      | Some _, None -> c_green
      | None, Some _ -> c_red
      | None, None -> c_border
    in
    let p_border_attr = A.(fg p_fg ++ bg bg_color) in
    let price_str = if mid > 0.0 then format_price mid else "--" in
    let price_cell =
      I.hcat
        [ I.string p_border_attr "["
        ; col_right (w_price - 2) row_text price_str
        ; I.string p_border_attr "]"
        ]
    in
    let row_parts =
      [ cursor_img
      ; I.string A.(bg bg_color) " "
      ; col
          w_symbol
          sym_attr
          (Printf.sprintf "%s(%s)" (truncate_string sym_width symbol) exch_tag)
      ; I.hcat [ I.string status_attr status_str; I.string a_text "  " ]
      ; price_cell
      ; I.string a_border "│ "
      ]
      @ (if show_s_qty then [ col w_sqty short_qty_attr short_qty_str ] else [])
      @ (if show_s_qty && show_s_close then [ I.string a_border " " ] else [])
      @ (if show_s_close
         then [ col_right w_sclose short_close_attr short_close_str ]
         else [])
      @ (if show_d_s then [ col_right w_ds short_dist_attr short_dist_str ] else [])
      @ (if show_d_l then [ col_right w_dl long_dist_attr long_dist_str ] else [])
      @ (if show_l_close
         then [ col_right w_lclose long_close_attr long_close_str ]
         else [])
      @ (if show_l_qty && (show_d_l || show_l_close)
         then [ I.string a_border " " ]
         else [])
      @ (if show_l_qty then [ col w_lqty long_qty_attr long_qty_str ] else [])
      @ (if show_buy
         then
           [ col_right
               w_buy
               (if flash_grid_buy
                then a_near_fill_green
                else if buy_price > 0.0
                then a_green
                else a_dim)
               (if buy_price > 0.0 then format_price buy_price else "--")
           ]
         else [])
      @ (if (not is_compact) && show_d_buy
         then [ col_right w_dbuy buy_dist_attr buy_dist_str ]
         else [])
      @ [ gauge_img ]
      @ (if (not is_compact) && show_d_sell
         then [ col_right w_dsell sell_dist_attr sell_dist_str ]
         else [])
      @ (if show_sell
         then [ col_right w_sell sell_price_attr sell_price_str ]
         else [])
      @ (if show_sells
         then [ col_right w_sells sell_count_attr sell_count_str ]
         else [])
      @ [ I.string a_border "│ "
        ; col_right
            w_hold_qty
            row_text
            (if base_bal > 0.0 then format_qty base_bal else "0")
        ; col_right
            w_hold_val
            row_text
            (if hold_value > 0.01 then format_usd hold_value else "--")
        ; col_right
            w_accum_qty
            row_text
            (if accum_holding > 0.0001 then format_qty accum_holding else "0")
        ; col_right
            w_accum_val
            row_text
            (if accum_hold_value > 0.01 then format_usd accum_hold_value else "--")
        ]
    in
    close_row w (I.hcat row_parts)
  in
  let build_balance_row ?(is_selected = false) is_even (b : Snapshot.balance) img_is_quote
    =
    let exchange = b.exchange in
    let asset = b.asset in
    let balance = b.balance in
    let exch_tag = exch_tag_of exchange in
    let mid = b.mid in
    let hold_value = balance *. mid in
    let sell_orders = b.sell_orders in
    let pending_sell_qty =
      List.fold_left
        (fun qty_acc (o : Snapshot.order) ->
          if o.price > 0.0 && o.qty > 0.0 then qty_acc +. o.qty else qty_acc)
        0.0
        sell_orders
    in
    let is_quote = img_is_quote in
    let staked_bal = b.staked_balance in
    let accum_holding =
      if is_quote
      then 0.0
      else
        accum_qty_of
          ~staked:staked_bal
          ~pending:pending_sell_qty
          ~available:b.available_balance
          balance
    in
    let accum_hold_value = accum_holding *. mid in
    let closest_sell_dist_pct = closest_sell_dist_pct_of ~mid sell_orders in
    let closest_sell_price_opt = closest_sell_price_opt_of sell_orders in
    let near_sell =
      match closest_sell_dist_pct with
      | Some d -> abs_float d <= 0.25
      | None -> false
    in
    if near_sell then Anim.motion_pending := true;
    let flash_sell = near_sell && Anim.blink () in
    let bg_color =
      if flash_sell then c_near_sell else if is_even then c_panel else c_bg
    in
    let a_text = A.(t.a_text ++ bg bg_color) in
    let a_green = A.(t.a_green ++ bg bg_color) in
    let a_red = A.(t.a_red ++ bg bg_color) in
    let a_yellow = A.(t.a_yellow ++ bg bg_color) in
    let a_cyan = A.(t.a_cyan ++ bg bg_color) in
    let a_dim = A.(t.a_dim ++ bg bg_color) in
    let a_border = A.(t.a_border ++ bg bg_color) in
    let a_border_outer = A.(t.a_border ++ bg c_bg) in
    let a_near_sell = A.(t.a_near_sell ++ bg bg_color) in
    let a_near_sell_red = A.(t.a_near_sell_red ++ bg bg_color) in
    let exch_sym_attr ?dim exch = A.(Theme.exch_sym_attr ?dim exch ++ bg bg_color) in
    let row_text = if flash_sell then a_near_sell else a_text in
    let sym_attr = if flash_sell then a_near_sell else exch_sym_attr ~dim:true exchange in
    let col w attr s = I.string attr (pad_right w (truncate_string w s)) in
    let col_right w attr s = I.string attr (pad_left w (truncate_string w s)) in
    let close_row w img = close_row w img in
    let cursor_img =
      if is_selected
      then I.string A.(fg c_cyan ++ bg bg_color ++ st bold) " ▶"
      else I.string a_border_outer " │"
    in
    let sell_dist_str, sell_dist_attr =
      match closest_sell_dist_pct with
      | None -> "--", a_dim
      | Some d ->
        let abs_d = abs_float d in
        let attr =
          if abs_d < 0.5 then a_yellow else if abs_d < 2.0 then a_cyan else a_dim
        in
        format_pct d, attr
    in
    let sell_price_str, sell_price_attr =
      match closest_sell_price_opt with
      | Some sp -> format_price sp, if flash_sell then a_near_sell_red else a_yellow
      | None -> "--", a_dim
    in
    let sell_count_str, sell_count_attr =
      if is_quote
      then "--", a_dim
      else if b.sell_count > 0
      then add_commas (string_of_int b.sell_count), a_yellow
      else "0", a_dim
    in
    (* A perp leg whose asset no longer runs a grid: the short and its resting close still
       live on the venue, so the row shows them in the short columns. *)
    let perp_qty_str, perp_qty_attr =
      match b.perp with
      | Some p when p.has_position ->
        truncate_string 8 (format_qty (abs_float p.abs_qty)), a_cyan
      | _ -> "--", a_dim
    in
    let perp_close_price_opt =
      match b.perp with
      | Some p -> perp_close_price p
      | None -> None
    in
    let perp_dist_pct =
      match b.perp with
      | Some p -> perp_close_dist_pct p
      | None -> None
    in
    let perp_close_str, perp_close_attr =
      match perp_close_price_opt with
      | Some p -> format_price p, a_green
      | None -> "--", a_dim
    in
    let perp_dist_str, perp_dist_attr =
      match perp_dist_pct with
      | None -> "--", a_dim
      | Some d ->
        let abs_d = abs_float d in
        let attr =
          if abs_d < 0.5 then a_green else if abs_d < 2.0 then a_cyan else a_dim
        in
        format_pct d, attr
    in
    let render_gauge b_pct s_pct =
      let half = 7 in
      let pos d =
        if d < 0.0
        then half
        else if d < 0.25
        then 0
        else if d < 0.75
        then 1
        else if d < 1.5
        then 2
        else if d < 3.0
        then 3
        else if d < 6.0
        then 4
        else if d < 12.0
        then 5
        else 6
      in
      let b_pos =
        match b_pct with
        | Some d -> pos (abs_float d)
        | None -> half + 1
      in
      let s_pos =
        match s_pct with
        | Some d -> pos (abs_float d)
        | None -> half + 1
      in
      let left_side =
        List.init half (fun i -> if half - 1 - i = b_pos then "B" else "─")
        |> String.concat ""
      in
      let right_side =
        List.init half (fun i -> if i = s_pos then "S" else "─") |> String.concat ""
      in
      I.hcat
        [ I.string a_border "["
        ; I.string (if b_pos <= 1 then a_green else a_dim) left_side
        ; I.string a_border "┼"
        ; I.string (if s_pos <= 1 then a_yellow else a_dim) right_side
        ; I.string a_border "]"
        ]
    in
    let gauge_img = render_gauge None closest_sell_dist_pct in
    let status_str, status_attr = if is_quote then "$", a_green else "⏹", a_red in
    let p_fg =
      match closest_sell_dist_pct with
      | Some _ -> c_red
      | None -> c_border
    in
    let p_border_attr = A.(fg p_fg ++ bg bg_color) in
    let price_str = if mid > 0.0 then format_price mid else "--" in
    let price_cell =
      I.hcat
        [ I.string p_border_attr "["
        ; col_right (w_price - 2) row_text price_str
        ; I.string p_border_attr "]"
        ]
    in
    let row_parts =
      [ cursor_img
      ; I.string A.(bg bg_color) " "
      ; col
          w_symbol
          sym_attr
          (Printf.sprintf "%s(%s)" (truncate_string sym_width asset) exch_tag)
      ; I.hcat [ I.string status_attr status_str; I.string row_text "  " ]
      ; price_cell
      ; I.string a_border "│ "
      ]
      @ (if show_s_qty then [ col w_sqty perp_qty_attr perp_qty_str ] else [])
      @ (if show_s_qty && show_s_close then [ I.string a_border " " ] else [])
      @ (if show_s_close
         then [ col_right w_sclose perp_close_attr perp_close_str ]
         else [])
      @ (if show_d_s then [ col_right w_ds perp_dist_attr perp_dist_str ] else [])
      @ (if show_d_l then [ col_right w_dl a_dim "--" ] else [])
      @ (if show_l_close then [ col_right w_lclose a_dim "--" ] else [])
      @ (if show_l_qty && (show_d_l || show_l_close)
         then [ I.string a_border " " ]
         else [])
      @ (if show_l_qty then [ col w_lqty a_dim "--" ] else [])
      @ (if show_buy then [ col_right w_buy a_dim "--" ] else [])
      @ (if (not is_compact) && show_d_buy
         then [ col_right w_dbuy a_dim "--" ]
         else [])
      @ [ gauge_img ]
      @ (if (not is_compact) && show_d_sell
         then [ col_right w_dsell sell_dist_attr sell_dist_str ]
         else [])
      @ (if show_sell
         then [ col_right w_sell sell_price_attr sell_price_str ]
         else [])
      @ (if show_sells
         then [ col_right w_sells sell_count_attr sell_count_str ]
         else [])
      @ [ I.string a_border "│ "
        ; col_right w_hold_qty row_text (format_qty balance)
        ; col_right
            w_hold_val
            row_text
            (if hold_value > 0.01 then format_usd hold_value else "--")
        ; col_right
            w_accum_qty
            row_text
            (if accum_holding > 0.0001 then format_qty accum_holding else "0")
        ; col_right
            w_accum_val
            row_text
            (if accum_hold_value > 0.01 then format_usd accum_hold_value else "--")
        ]
    in
    close_row w (I.hcat row_parts)
  in
  let curr_row_idx = ref 0 in
  let active_images =
    List.map
      (fun row_data ->
        let idx = !curr_row_idx in
        incr curr_row_idx;
        build_strategy_row
          ~is_selected:(selected_index = Some idx)
          (idx mod 2 = 1)
          row_data)
      active_rows_data
  in
  let paused_images =
    List.map
      (fun row_data ->
        let idx = !curr_row_idx in
        incr curr_row_idx;
        build_strategy_row
          ~is_selected:(selected_index = Some idx)
          (idx mod 2 = 1)
          row_data)
      paused_rows_data
  in
  let inactive_rows =
    List.map
      (fun (b : Snapshot.balance) ->
        let idx = !curr_row_idx in
        incr curr_row_idx;
        build_balance_row ~is_selected:(selected_index = Some idx) (idx mod 2 = 1) b false)
      inactive_rows_data
  in
  let quote_rows =
    List.mapi
      (fun idx (b : Snapshot.balance) ->
        build_balance_row ~is_selected:false (idx mod 2 = 1) b true)
      quote_rows_data
  in
  let total_up_strats, total_hold_strats, total_accum_val_strats =
    List.fold_left
      (fun (up_acc, hold_acc, accum_val_acc) (_symbol, (s : Snapshot.strategy)) ->
        let mid = s.market.mid in
        let base_bal = s.market.base_balance in
        let staked_bal = s.market.staked_balance in
        let sell_orders =
          if s.sell_orders <> []
          then s.sell_orders
          else List.filter Snapshot.is_grid_order s.market.sell_orders
        in
        let strat_up, pending_sell_qty =
          List.fold_left
            (fun (a, q_acc) (o : Snapshot.order) ->
              if o.price > 0.0 && o.qty > 0.0
              then a +. (o.price *. o.qty), q_acc +. o.qty
              else a, q_acc)
            (0.0, 0.0)
            sell_orders
        in
        let accum_holding =
          accum_qty_of
            ~staked:staked_bal
            ~pending:pending_sell_qty
            ~available:s.market.available_balance
            base_bal
        in
        let accum_hold_value = accum_holding *. mid in
        ( up_acc +. strat_up
        , hold_acc +. (base_bal *. mid)
        , accum_val_acc +. accum_hold_value ))
      (0.0, 0.0, 0.0)
      strats
  in
  let total_up_bals, total_hold_bals, total_accum_val_bals =
    List.fold_left
      (fun (up_acc, hold_acc, accum_val_acc) (b : Snapshot.balance) ->
        if b.balance <= 0.0
        then up_acc, hold_acc, accum_val_acc
        else (
          let mid = b.mid in
          let is_quote = Snapshot.is_quote_asset b.asset in
          let bal_up, pending_sell_qty =
            List.fold_left
              (fun (a, q_acc) (o : Snapshot.order) ->
                if o.price > 0.0 && o.qty > 0.0
                then a +. (o.price *. o.qty), q_acc +. o.qty
                else a, q_acc)
              (0.0, 0.0)
              b.sell_orders
          in
          let accum_holding =
            if is_quote
            then 0.0
            else
              accum_qty_of
                ~staked:b.staked_balance
                ~pending:pending_sell_qty
                ~available:b.available_balance
                b.balance
          in
          let accum_hold_value = accum_holding *. mid in
          ( up_acc +. bal_up
          , hold_acc +. (b.balance *. mid)
          , accum_val_acc +. accum_hold_value )))
      (0.0, 0.0, 0.0)
      all_balances
  in
  let total_up = total_up_strats +. total_up_bals in
  let total_hold_val = total_hold_strats +. total_hold_bals in
  let total_accum_val = total_accum_val_strats +. total_accum_val_bals in
  let total_quote_val =
    List.fold_left
      (fun acc (b : Snapshot.balance) ->
        if Snapshot.is_quote_asset b.asset && b.balance > 0.0
        then acc +. b.balance
        else acc)
      0.0
      all_balances
  in
  let title = section_title w "HOLDINGS & STRATEGY" in
  let thin_sep label =
    let lbl = " ├── " ^ label ^ " " in
    let lbl_img = I.string A.(fg c_border ++ bg c_bg) lbl in
    let pad_count = max 0 (w - I.width lbl_img - 1) in
    let pad_buf = Buffer.create (pad_count * 3) in
    for _ = 1 to pad_count do
      Buffer.add_string pad_buf "─"
    done;
    I.hcat
      [ lbl_img
      ; I.string A.(fg c_border ++ bg c_bg) (Buffer.contents pad_buf)
      ; I.string A.(fg c_border ++ bg c_bg) "┤"
      ]
  in
  let has_inactive = inactive_rows <> [] in
  let has_quote = quote_rows <> [] in
  let rows =
    [ title; header ]
    @ active_images
    @ paused_images
    @ (if has_inactive then [ thin_sep "balances" ] @ inactive_rows else [])
    @ if has_quote then [ thin_sep "cash" ] @ quote_rows else []
  in
  let main_table = I.vcat rows in
  let up_attr =
    if total_up >= 0.0
    then A.(fg c_green ++ bg c_bg ++ st bold)
    else A.(fg c_red ++ bg c_bg ++ st bold)
  in
  let pipe = I.string A.(fg c_border ++ bg c_bg) "  │  " in
  let kv lbl value_s vattr =
    I.hcat
      [ I.string A.(fg c_label ++ bg c_bg) ("  " ^ lbl ^ ": "); I.string vattr value_s ]
  in
  let summary_bar =
    let cash_t = Anim.tween ~key:"holdings.cash" ~target:total_quote_val ~tau:0.35 in
    let accum_t = Anim.tween ~key:"holdings.accum" ~target:total_accum_val ~tau:0.35 in
    let hold_t = Anim.tween ~key:"holdings.hold" ~target:total_hold_val ~tau:0.35 in
    let sell_t = Anim.tween ~key:"holdings.sell" ~target:total_up ~tau:0.35 in
    close_row
      w
      (I.hcat
         [ I.string A.(fg c_border ++ bg c_bg) " │"
         ; kv "Cash" (format_usd cash_t) A.(fg c_cyan ++ bg c_bg ++ st bold)
         ; pipe
         ; kv "Accum Val" (format_usd accum_t) A.(fg c_bright ++ bg c_bg ++ st bold)
         ; pipe
         ; kv "Hold Val" (format_usd hold_t) A.(fg c_bright ++ bg c_bg ++ st bold)
         ; pipe
         ; kv "Sell Val" (format_pnl sell_t) up_attr
         ])
  in
  let summary_section =
    I.vcat (List.filter (fun img -> I.height img > 0) [ thin_sep "summary"; summary_bar ])
  in
  I.vcat [ main_table; summary_section; section_footer w ]
;;
