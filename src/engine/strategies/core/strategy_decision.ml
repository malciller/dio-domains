(* Strategy decision procedures (strategy-agnostic).

   Owed-sell pricing and the buy leg (fact computation, excess cancel, initial placement,
   trailing amend), plus the sell leg's place/restore phases. Extracted from
   jacobs_ladder_execution; the grid and the config interpreter both call these. Policy
   here is to be ported into the strategy file. *)

open Strategy_common
open Strategy_state
open Strategy_venue
open Strategy_reservation
open Strategy_orders
open Strategy_lifecycle
module Sell_orders = Strategy_sell_orders

(** How long a fill's owed sell rung survives a blocked placement. The venue balance and
    the sell-commitment figures trail the execution by a tick or two, so a sell skipped in
    the fill's own cycle must keep its rung; past this window the same block is a verified
    dust resting state and the latch is consumed. *)
let sell_owed_settle_s = 120.0

(** Prices of the live sell commitments, snapshotted once per sell evaluation. Testing a
    rung against the hashtable folded every commitment for every rung, twice per cycle. *)
let commitment_prices ~(state : strategy_state) =
  Hashtbl.fold (fun _ (c : sell_commitment) acc -> c.sc_price :: acc) state.sell_commitments []
;;

let commitment_at_price prices price =
  let tol = Float.max (price *. 0.0001) 1e-9 in
  List.exists (fun committed -> abs_float (committed -. price) <= tol) prices
;;

(** True when an outstanding sell commitment already holds base at [price]. The commitment
    is armed at dispatch, before the venue ack or the open-order feed, so a rung
    dispatched in the current pass still reads as missing to the venue partition while its
    base is already charged against the sellable pool ([committed_total]). Such a rung
    must neither consume the free-base budget again nor be re-dispatched. Price matching
    mirrors the ack re-key in [handle_order_acknowledged]. *)
let sell_commitment_at_price ~(state : strategy_state) price =
  commitment_at_price (commitment_prices ~state) price
;;

(** Price at which a newly-owed sell would be placed, given the current book; the single
    source of truth shared by [evaluate_sell_leg] (which places the sell) and
    [evaluate_buy_leg] (which pre-clamps a fresh buy against the companion sell's
    restricted zone in the same tick).

    The buy leg runs first, so the companion sell is not yet in the open-order feed when
    the fresh buy is clamped. On a fill tick the sell leg then places a sell one rung
    lower than the closest sell the buy was clamped against, so the buy lands inside the
    new sell's [2*gi] zone and is amended back down the next tick. Clamping against this
    prospective price up front makes the placed buy equal to what the amend would have
    produced, without the round trip.

    Changes here must keep [evaluate_sell_leg]'s placement and this anticipation in
    lockstep; both callers pass identical inputs. *)
let owed_sell_price
  ~(state : strategy_state)
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~(capital_exhausted : bool)
  =
  let grid_interval = asset.grid_interval in
  let base_price_for_sell =
    match state.last_buy_fill_price with
    | Some fill_p
      when capital_exhausted
           || ((not state.resuming_after_balance_flag)
               && abs_float (bid_price -. fill_p) <= bid_price *. (grid_interval /. 100.0)
              ) -> fill_p
    | Some _ -> bid_price
    | None -> bid_price
  in
  let raw_sell_price =
    calculate_grid_price base_price_for_sell grid_interval true state
  in
  if ask_price > 0.0 then max raw_sell_price ask_price else raw_sell_price
;;

(** Evaluates buy placement, multi-buy cancellation, and buy trailing. *)
let buy_leg_facts ~state ~open_buy_count_from_scan ~has_recent_amend_buy =
  let buy_order_pending =
    List.exists (fun (_, side, _, _) -> side = Buy) state.pending_orders
  in
  let has_tracked_buy = state.last_buy_order_id <> None in
  let effective_buy_count =
    if has_tracked_buy && open_buy_count_from_scan = 0
    then 1
    else open_buy_count_from_scan
  in
  let should_cancel =
    effective_buy_count > 1
    && (not state.inflight_cancel_buy)
    && (not state.inflight_amend_buy)
    && not has_recent_amend_buy
  in
  buy_order_pending, effective_buy_count, should_cancel
;;

(** Branch: cancel every resting buy to restore the single-buy policy. *)
let buy_cancel_excess
  ~state
  ~now
  ~(asset : trading_config)
  ~iter_open_orders
  ~cycle
  ~effective_buy_count
  =
  (* A cancel+replace amendment (Hyperliquid/Alpaca) transiently lists BOTH the old id and
     the replacement, which trips the ">1 buys" branch. The old id is covered by the
     registry's [Pending]/[Replaced] phase; the replacement id is not registered at all,
     so without [is_replacement_target] it would be treated as a duplicate and cancelled -
     racing the amend (the amend then fails "order not found") and leaving buy tracking
     pointed at a dead order. Track what we actually cancelled so tracking is only cleared
     for orders that really left the book. *)
  (* Backstop for the same race: keep the old/replacement pair out of the rung reconcile
     while the tracked buy is still inside the event-driven amend lifecycle, even if the
     registry mapping lags. *)
  let tracked_recently_amended =
    state.inflight_amend_buy
    ||
    match state.last_buy_order_id with
    | Some tracked -> InFlightAmendments.is_amend_related tracked
    | None -> false
  in
  if tracked_recently_amended
  then (
    Logging.debug_f
      ~section
      "Skipping excess-buy cancel for %s: amend/replacement window is still active"
      asset.symbol;
    state.last_cycle <- cycle)
  else (
    let cancelled = ref [] in
    iter_open_orders (fun order_id _ _ side_str userref_opt ->
      let is_our_strategy = is_grid_order userref_opt in
      if is_our_strategy && side_str = "buy"
      then (
        let is_mid_amend =
          InFlightAmendments.is_amend_lifecycle_active order_id
          || InFlightAmendments.is_replacement_target order_id
          || List.exists
               (fun (id, _, _, _) ->
                 String.starts_with ~prefix:"pending_amend_" id
                 && String.length id > 14
                 && String.sub id 14 (String.length id - 14) = order_id)
               state.pending_orders
        in
        if is_mid_amend
        then
          Logging.debug_f
            ~section
            "Skipping cancel of mid-amendment buy order %s for %s (amend will replace it)"
            order_id
            asset.symbol
        else (
          let cancel_order =
            create_cancel_order order_id asset.symbol Ladder asset.exchange
          in
          ignore (push_order ~now ~state cancel_order);
          cancelled := order_id :: !cancelled;
          (* [push_order] emits the CANCEL block when the flow layer is on. *)
          if not (Flow_log.enabled ())
          then
            Logging.info_f
              ~section
              "Cancelling excess buy order: %s for %s"
              order_id
              asset.symbol)));
    if !cancelled <> []
    then (
      if not (Flow_log.enabled ())
      then
        Logging.info_f
          ~section
          "Found %d buy orders for %s, cancelled all cancellable buy orders to maintain \
           single buy order policy"
          effective_buy_count
          asset.symbol)
    else
      Logging.debug_f
        ~section
        "Found %d buy orders for %s, all mid-amendment - no cancellable excess"
        effective_buy_count
        asset.symbol;
    (* Only clear tracking when the tracked order itself was cancelled. If every candidate
       was mid-amendment (or the tracked id was the protected one), the resting buy (or
       its in-flight amend) is still live; clearing here would orphan it until the next
       feed scan adopts the best buy. *)
    (match state.last_buy_order_id with
     | Some tracked when List.exists (String.equal tracked) !cancelled ->
       state.last_buy_order_id <- None;
       state.last_buy_order_price <- None
     | _ -> ());
    state.last_cycle <- cycle)
;;

(** The buy-placement plan: the sizing and price computed for a fresh buy, plus the branch
    facts derived from the current state. Pure (only stamps [last_cycle]). *)
type buy_plan =
  { bp_qty : float
  ; bp_price : float
  ; bp_quote_needed : float
  ; bp_available : float
  ; bp_balance_ok : bool
  ; bp_capital_low : bool
  ; bp_crossing : bool
  ; bp_quote_nan : bool
  ; bp_cooldown : bool
  ; bp_inflight : bool
  }

(** Closest tracked sell price: the feed/pending sells plus the commitment ledger. The
    ledger survives a feed gap (and an Alpaca cancel+replace window), so the 2*gi clamp
    cannot vanish while a sell is still committed. *)
let closest_sell_price ~(state : strategy_state) ~closest_sell_order_initial =
  let best =
    match closest_sell_order_initial with
    | Some (_, p) when p > 0.0 -> ref (Some p)
    | _ -> ref None
  in
  let consider p =
    if p > 0.0
    then (
      match !best with
      | None -> best := Some p
      | Some b when p < b -> best := Some p
      | Some _ -> ())
  in
  List.iter
    (fun (_, side, price, _) -> if side = Sell then consider price)
    state.pending_orders;
  Hashtbl.iter
    (fun _ (c : sell_commitment) -> if c.sc_qty > 0.0 then consider c.sc_price)
    state.sell_commitments;
  !best
;;

(** Highest price the buy may rest at after a fill: one grid interval below the fill
    until a sell fills. [infinity] when no buy rung is owed. *)
let buy_rung_cap ~state ~(asset : trading_config) =
  if state.buy_rung_owed
  then (
    match state.last_buy_fill_price with
    | Some fill_p when fill_p > 0.0 ->
      let step = fill_p *. (asset.grid_interval /. 100.0) in
      state.cached_round_price (fill_p -. step)
    | _ -> Float.infinity)
  else Float.infinity
;;

(** Computes the fresh-buy price (grid rung clamped to the bid and to the closest or
    prospective sell's 2*gi zone) and the branch facts. *)
let buy_place_plan
  ~state
  ~now:_
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~quote_balance
  ~oracle_halted
  ~cycle
  ~locked_in_buys
  ~closest_sell_order_initial
  =
  let grid_interval = asset.grid_interval in
  let _bp_price = Strategy_state.sub_start state in
  let ref_price = compute_buy_ref_price ~bid_price ~ask_price in
  let raw_buy_price = calculate_grid_price ref_price grid_interval false state in
  let buy_price =
    if bid_price > 0.0 then min raw_buy_price bid_price else raw_buy_price
  in
  let floor_for_sell sell_price =
    sell_price -. (sell_price *. (2.0 *. grid_interval /. 100.0))
  in
  let buy_price =
    match closest_sell_price ~state ~closest_sell_order_initial with
    | Some sell_price -> min buy_price (floor_for_sell sell_price)
    | None -> buy_price
  in
  let buy_price =
    if state.just_filled_buy || state.resuming_after_balance_flag
    then (
      let companion_sell_price =
        owed_sell_price
          ~state
          ~asset
          ~bid_price
          ~ask_price
          ~capital_exhausted:(oracle_halted || state.capital_low || state.exposure_high)
      in
      min buy_price (floor_for_sell companion_sell_price))
    else buy_price
  in
  (* A filled rung is replaced below its fill: the live book alone can re-arm the same
     price (stale/wide quote) and refill one rung until the exposure cap. *)
  let buy_price = min buy_price (buy_rung_cap ~state ~asset) in
  Strategy_state.sub_stop state Strategy_state.Bplan_price _bp_price;
  let qty = order_qty ~price:buy_price ~exchange:asset.exchange state in
  let quote_needed = ask_price *. qty in
  let is_buy_on_cooldown = Hashtbl.mem state.amend_cooldowns "place_Buy" in
  let _bp_sells = Strategy_state.sub_start state in
  let has_crossing_sell =
    Sell_orders.exists_price_leq
      state.open_sell_orders
      (if bid_price > 0.0 then Float.max buy_price bid_price else buy_price)
    (* Only an evicted *sell* is a wash-trade hazard. An evicted buy is a venue-confirmed
       terminal buy (filled/canceled amend failure); counting it here deferred every
       replacement buy for the full eviction TTL. *)
    || Hashtbl.fold
         (fun _ (_expiry, side) acc -> acc || side = Sell)
         state.evicted_orders
         false
  in
  Strategy_state.sub_stop state Strategy_state.Bplan_sells _bp_sells;
  let quote_nan = Float.is_nan quote_balance in
  let available = quote_balance -. locked_in_buys in
  let balance_ok = (not quote_nan) && available >= buy_price *. qty in
  state.last_cycle <- cycle;
  { bp_qty = qty
  ; bp_price = buy_price
  ; bp_quote_needed = quote_needed
  ; bp_available = available
  ; bp_balance_ok = balance_ok
  ; bp_capital_low = state.capital_low
  ; bp_crossing = has_crossing_sell
  ; bp_quote_nan = quote_nan
  ; bp_cooldown = is_buy_on_cooldown
  ; bp_inflight = state.inflight_buy
  }
;;

(** Branch action: send the balanced fresh buy. Reserves its quote atomically against the
    overlay and grid ledgers first, so two grids cannot both spend the same quote. *)
let buy_place_send ~state ~now ~(asset : trading_config) ~qty ~buy_price ~raw_quote =
  if state.exposure_high
  then false
  else (
    state.last_buy_attempted_insufficient <- false;
    (* A fresh placement starts a new buy cycle. *)
    state.buy_clamp <- None;
    let reserve = buy_price *. qty in
    let prev_reserved = state.reserved_quote in
    let ok, _, _ =
      atomic_check_and_reserve
        state
        ~raw_quote
        ~quote_needed:reserve
        ~reserve_amount:reserve
    in
    if not ok
    then false
    else (
      let order =
        create_order
          state.duplicate_key_buy
          asset.symbol
          Buy
          qty
          (Some buy_price)
          true
          asset.exchange
      in
      if push_order ~now ~state order
      then (
        (* Don't overwrite a tracked buy's price: the rejection handlers match on it. *)
        if state.last_buy_order_id = None
        then state.last_buy_order_price <- Some buy_price;
        state.tif_recovery_pending <- false;
        state.force_buy_reanchor <- false;
        (* When the decision-flow layer is on, [push_order] already emitted a SEND block
           for this intent; skip the plain line so placement is not logged twice. *)
        if not (Flow_log.enabled ())
        then
          Logging.info_f
            ~section
            "Placed buy order for %s: %.8f @ %.4f"
            asset.symbol
            qty
            buy_price;
        true)
      else (
        set_asset_reserved_quote state prev_reserved;
        false)))
;;

(** Branch action: the balance snapshot is stale - attempt anyway (the exchange's verdict
    is the truth), marking the knowingly-underfunded attempt so a rejection does not latch
    [capital_low]. *)
let buy_place_send_insufficient
  ~state
  ~now
  ~(asset : trading_config)
  ~qty
  ~buy_price
  ~quote_needed
  ~available_quote_balance
  =
  if state.exposure_high
  then false
  else (
    Logging.warn_f
      ~section
      "Local balance low for %s buy (need %.2f, available %.2f, balance snapshot stale) \
       - attempting anyway, exchange will reject if truly insufficient"
      asset.symbol
      quote_needed
      available_quote_balance;
    state.last_buy_attempted_insufficient <- true;
    Hashtbl.replace state.amend_cooldowns "place_Buy" (now +. 2.0);
    let order =
      create_order
        state.duplicate_key_buy
        asset.symbol
        Buy
        qty
        (Some buy_price)
        true
        asset.exchange
    in
    if push_order ~now ~state order
    then (
      if state.last_buy_order_id = None then state.last_buy_order_price <- Some buy_price;
      true)
    else false)
;;

(** Branch action: fresh balance genuinely cannot fund the buy - latch [capital_low] until
    available quote covers the next buy, and set the retry cooldown. *)
let buy_place_latch_capital_low
  ~(quote_balance : float)
  ~(locked_in_buys : float)
  ~(buy_price : float)
  ~(qty : float)
  ~state
  ~now
  ~(asset : trading_config)
  ~quote_needed
  ~available_quote_balance
  =
  if state.exposure_high
  then ()
  else (
    if not state.capital_low
    then (
      state.capital_low <- true;
      state.capital_low_logged <- true;
      state.capital_low_at_balance <- -1.0;
      state.capital_low_last_log_at <- now;
      let venue_quote, overlay_reserved = capital_low_venue_figures ~asset in
      let grid_reserved = get_total_reserved_quote state in
      Logging.warn_f
        ~section
        "Local balance insufficient for %s buy (need %.2f, available %.2f; venue quote \
         %.2f, overlays reserved %.2f, grids reserved %.2f) - skipping placement until \
         balance recovers [balance_ok inputs: quote=%.4f locked_buys=%.4f price=%.6f \
         qty=%.8g]"
        asset.symbol
        quote_needed
        available_quote_balance
        venue_quote
        overlay_reserved
        grid_reserved
        quote_balance
        locked_in_buys
        buy_price
        qty);
    Hashtbl.replace state.amend_cooldowns "place_Buy" (now +. 2.0))
;;

(** Branch action: no quote-balance data available. *)
let buy_place_warn_quote ~(asset : trading_config) =
  Logging.warn_f ~section "No quote balance data available for %s buy order" asset.symbol
;;

(** Branch: no resting buy - place the initial (or resumed) buy. Returns whether an order
    was pushed ([buy_attempted]). Reference recombination of the plan/branch actions. *)
let buy_place_initial
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~quote_balance
  ~quote_balance_stale
  ~oracle_halted
  ~cycle
  ~locked_in_buys
  ~closest_sell_order_initial
  =
  if state.exposure_high
  then false
  else (
    let p =
      buy_place_plan
        ~state
        ~now
        ~asset
        ~bid_price
        ~ask_price
        ~quote_balance
        ~oracle_halted
        ~cycle
        ~locked_in_buys
        ~closest_sell_order_initial
    in
    let attempted = ref false in
    if p.bp_capital_low
    then
      Logging.debug_f
        ~section
        "Buy placement skipped for %s: capital_low flag is set"
        asset.symbol
    else if p.bp_crossing
    then
      Logging.debug_f
        ~section
        "Buy placement deferred for %s: active or evicted sell order price <= \
         buy_price/bid (wash trade protection)"
        asset.symbol
    else if not p.bp_quote_nan
    then
      if p.bp_cooldown || p.bp_inflight
      then
        Logging.debug_f
          ~section
          "Buy placement skipped for %s (cooldown=%B, inflight=%B)"
          asset.symbol
          p.bp_cooldown
          p.bp_inflight
      else if p.bp_balance_ok
      then
        attempted
        := buy_place_send
             ~state
             ~now
             ~asset
             ~qty:p.bp_qty
             ~buy_price:p.bp_price
             (* [quote_balance] is net of the overlay reservations at cycle start; add
                them back so the atomic gate subtracts the live total once. *)
             ~raw_quote:
               (quote_balance
                +. Dio_exchange.Capital_reservation.get_total
                     ~exchange:state.exchange_id)
      else if not (Hashtbl.mem state.amend_cooldowns "place_Buy")
      then
        if quote_balance_stale
        then
          attempted
          := buy_place_send_insufficient
               ~state
               ~now
               ~asset
               ~qty:p.bp_qty
               ~buy_price:p.bp_price
               ~quote_needed:p.bp_quote_needed
               ~available_quote_balance:p.bp_available
        else
          buy_place_latch_capital_low
            ~state
            ~now
            ~asset
            ~quote_needed:p.bp_quote_needed
            ~available_quote_balance:p.bp_available
            ~quote_balance
            ~locked_in_buys
            ~buy_price:p.bp_price
            ~qty:p.bp_qty
      else buy_place_warn_quote ~asset;
    !attempted)
;;

(** True when a resting, pending or committed sell is tracked (the 2*gi clamp applies). *)
let buy_amend_has_sell ~state ~closest_sell_order_initial =
  Option.is_some (closest_sell_price ~state ~closest_sell_order_initial)
;;

(** Branch: a sell is tracked - trail the buy, or amend it down to clear the sell's 2*gi
    restricted zone. *)
let buy_amend_with_sell
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~quote_balance
  ~cycle
  ~locked_in_buys
  ~closest_sell_order_initial
  =
  if state.exposure_high
  then (
    state.last_cycle <- cycle)
  else (
  let grid_interval = asset.grid_interval in
  let closest_sell_order_val = closest_sell_price ~state ~closest_sell_order_initial in
  (match closest_sell_order_val, state.last_buy_order_price, state.last_buy_order_id with
   | Some sell_price, Some current_buy_price, Some buy_order_id ->
     (* The 2*gi separation from the closest sell is anchored on the sell order and is
        price-independent: while a sell is tracked by order management, the buy never
        trails above sell - 2*gi, no matter where the perceived top of book sits. Price
        can dislocate above a resting sell without filling it; the ladder must not let the
        buy cross a sell that still exists. The clamp is released only when the sell is
        removed from tracking (fill/cancel/expiry); only then does the buy trail the top
        of book at the grid interval. [sell_price] is always a positive resting-order
        price, so there is no zero-reference hazard. *)
     let double_grid_interval = sell_price *. (2.0 *. grid_interval /. 100.0) in
     let ref_price = compute_buy_ref_price ~bid_price ~ask_price in
     let grid_buy_from_ref = calculate_grid_price ref_price grid_interval false state in
     let grid_buy_capped =
       if bid_price > 0.0 then min grid_buy_from_ref bid_price else grid_buy_from_ref
     in
     let exact_target = state.cached_round_price (sell_price -. double_grid_interval) in
     let proposed_buy_price = grid_buy_capped in
     let rung_cap = buy_rung_cap ~state ~asset in
     let target_buy_price = min (min proposed_buy_price exact_target) rung_cap in
     let current_buy_price_rounded = state.cached_round_price current_buy_price in
     let min_move_threshold = get_min_move_threshold state.cached_price_increment in
     (* A parked buy stays at its clamp: a republished grid interval must not walk it back
        up inside the deadzone. A sell at a new price has moved the clamp. *)
     let parked =
       match state.buy_clamp with
       | Some p when Float.abs (p -. sell_price) <= 1e-9 -> true
       | Some _ ->
         state.buy_clamp <- None;
         false
       | None -> false
     in
     (* A sizing re-anchor (the capital oracle published a changed grid interval - flagged
        by the domain worker on [force_buy_reanchor]) used to amend the resting buy in
        both directions. A downward amendment is warranted only by a sell-spacing
        violation (see below); a widened grid interval no longer snaps a valid resting buy
        down to the market rung. The ladder spacing is enforced where it matters: fresh
        placements clamp below the closest sell, and this leg corrects real intrusions
        into a sell's restricted zone. A qty-only oracle change does not re-anchor the
        price: the grid adopts the new size (Alpaca qty mismatch amend) or on the next
        placement, and the resting price only trails up. *)
     let reanchor_buy = state.force_buy_reanchor in
     (* Downward movement of the buy is initiated to correct an actual violation of the 2x
        grid_interval restricted zone below the closest sell (above sell - 2*gi). This
        clamp is price-independent and enforces the threshold whenever a resting buy sits
        inside the restricted zone (e.g. after an external upward amendment, book
        dislocation, or grid interval widening). A resting buy already outside the
        restricted zone is never snapped down. *)
     let trail_up = (not parked) && target_buy_price > current_buy_price in
     let zone_violation = (not trail_up) && current_buy_price_rounded > exact_target in
     let should_amend = trail_up || zone_violation in
     (* Release reanchor latch if no action is needed. *)
     if reanchor_buy && not should_amend then state.force_buy_reanchor <- false;
     if should_amend
     then (
       let effective_amend_price =
         min (if zone_violation then exact_target else target_buy_price) rung_cap
       in
       let effective_price_diff =
         state.cached_round_price
           (abs_float (effective_amend_price -. current_buy_price_rounded))
       in
       let allow =
         amend_allowed
           ~state
           ~symbol:asset.symbol
           ~order_id:buy_order_id
           ~target_price:effective_amend_price
           ~current_price_rounded:current_buy_price_rounded
           ~price_diff:effective_price_diff
           ~min_move_threshold
       in
       if allow
       then (
         let qty =
           order_qty ~price:effective_amend_price ~exchange:asset.exchange state
         in
         let quote_needed = ask_price *. qty in
         let quote_bal = quote_balance in
         (* An amend replaces the resting buy (cancel+create on Alpaca): the capital
            committed to that buy is released and re-committed at the new price, so the
            affordability check must add the committed notional ([locked_in_buys], sum of
            price*qty over open buys) back to the available balance. Without this the grid
            falsely reports "Insufficient quote balance" when trailing a funded buy up on
            committed capital. *)
         let available_for_amend = quote_bal +. locked_in_buys in
         if (not (Float.is_nan quote_balance))
            && can_place_buy_order qty available_for_amend quote_needed
         then (
           let order =
             create_amend_order
               buy_order_id
               asset.symbol
               Buy
               qty
               (Some effective_amend_price)
               true
               Ladder
               asset.exchange
           in
           if push_order ~now ~state order
           then (
             state.last_buy_order_price <- Some effective_amend_price;
             set_asset_reserved_quote state (effective_amend_price *. qty);
             let at_clamp =
               Float.abs (effective_amend_price -. exact_target)
               <= Float.max 1e-9 (state.cached_price_increment *. 0.5)
             in
             if at_clamp then state.buy_clamp <- Some sell_price;
             state.force_buy_reanchor <- false))
         else if not (Float.is_nan quote_balance)
         then
           Logging.debug_f
             ~section
             "Insufficient quote balance for %s trailing: need %.2f, have %.2f (incl. \
              committed %.2f)"
             asset.symbol
             quote_needed
             available_for_amend
             locked_in_buys
         else Logging.warn_f ~section "No quote balance for %s trailing" asset.symbol
         (* The re-anchor target is already where the buy sits (within the min-move
            threshold): nothing to amend, the sizing is applied. *))
       else if reanchor_buy && effective_price_diff < min_move_threshold
       then state.force_buy_reanchor <- false)
   | _ -> ());
  state.last_cycle <- cycle)
;;

(** Branch: no sell tracked - trail-up only (no downward warrant). *)
let buy_amend_no_sell
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~quote_balance
  ~cycle
  ~locked_in_buys
  ~closest_sell_order_initial:_
  =
  if state.exposure_high
  then (
    state.last_cycle <- cycle)
  else (
  let grid_interval = asset.grid_interval in
  (* No sell is tracked (the clamp includes the commitment ledger), so a park has no
     evidence left; the buy trails again. *)
  state.buy_clamp <- None;
  (match state.last_buy_order_price, state.last_buy_order_id with
   | Some current_buy_price, Some buy_order_id ->
     let ref_price = compute_buy_ref_price ~bid_price ~ask_price in
     let raw_target = calculate_grid_price ref_price grid_interval false state in
     let target_buy_price =
       if bid_price > 0.0 then min raw_target bid_price else raw_target
     in
     let target_buy_price = min target_buy_price (buy_rung_cap ~state ~asset) in
     let min_move_threshold = get_min_move_threshold state.cached_price_increment in
     let current_buy_price_rounded = state.cached_round_price current_buy_price in
     (* No resting sell on this symbol, so a downwards amendment has no warrant at all:
        the re-anchor contributes nothing beyond normal trail-up. A resting buy already
        within one grid interval of the reference is left alone. *)
     let reanchor_buy = state.force_buy_reanchor in
     let trail_up = target_buy_price > current_buy_price in
     (* Nothing warranted: release the latch so the sizing counts as adopted without
        moving the book. *)
     if reanchor_buy && not trail_up then state.force_buy_reanchor <- false;
     (* Sampled once per 100 cycles: the log otherwise only shows the amend that finally
        fired, never the ticks in between. *)
     if cycle mod 100 = 0
     then (
       let diff =
         state.cached_round_price
           (abs_float (target_buy_price -. current_buy_price_rounded))
       in
       if not trail_up
       then
         Logging.info_f
           ~section
           "buy amend idle for %s: target %.4f <= resting %.4f (diff %.4f, tick %.4f, \
            bid %.4f ask %.4f)"
           asset.symbol
           target_buy_price
           current_buy_price
           diff
           min_move_threshold
           bid_price
           ask_price
       else if diff < min_move_threshold
       then
         Logging.info_f
           ~section
           "buy amend held for %s: move %.4f < tick %.4f (target %.4f, resting %.4f)"
           asset.symbol
           diff
           min_move_threshold
           target_buy_price
           current_buy_price
       else if List.exists
                 (fun (id, _, _, _) ->
                   String.starts_with ~prefix:"pending_amend_" id
                   && String.sub id 14 (String.length id - 14) = buy_order_id)
                 state.pending_orders
       then
         Logging.info_f
           ~section
           "buy amend held for %s: amendment already pending"
           asset.symbol
       else if InFlightAmendments.is_in_flight buy_order_id
       then
         Logging.info_f
           ~section
           "buy amend held for %s: amendment in flight for %s"
           asset.symbol
           buy_order_id);
     if trail_up
     then (
       let effective_amend_price = target_buy_price in
       let effective_price_diff =
         state.cached_round_price
           (abs_float (effective_amend_price -. current_buy_price_rounded))
       in
       let allow =
         amend_allowed
           ~state
           ~symbol:asset.symbol
           ~order_id:buy_order_id
           ~target_price:effective_amend_price
           ~current_price_rounded:current_buy_price_rounded
           ~price_diff:effective_price_diff
           ~min_move_threshold
       in
       if allow
       then (
         let qty =
           order_qty ~price:effective_amend_price ~exchange:asset.exchange state
         in
         let quote_needed = ask_price *. qty in
         let quote_bal = quote_balance in
         (* See the with-sell branch: an amend releases the committed capital of the
            resting buy it replaces, so that committed notional is added back to the
            available balance before the affordability check (fixes the false
            "insufficient quote balance" warning when trailing a funded buy up). *)
         let available_for_amend = quote_bal +. locked_in_buys in
         if (not (Float.is_nan quote_balance))
            && can_place_buy_order qty available_for_amend quote_needed
         then (
           let order =
             create_amend_order
               buy_order_id
               asset.symbol
               Buy
               qty
               (Some effective_amend_price)
               true
               Ladder
               asset.exchange
           in
           if push_order ~now ~state order
           then (
             state.last_buy_order_price <- Some effective_amend_price;
             set_asset_reserved_quote state (effective_amend_price *. qty);
             state.force_buy_reanchor <- false))
         else if not (Float.is_nan quote_balance)
         then
           Logging.debug_f
             ~section
             "Insufficient quote balance to trail buy: need %.2f, have %.2f (incl. \
              committed %.2f)"
             quote_needed
             available_for_amend
             locked_in_buys
         else Logging.warn_f ~section "No quote balance for buy trailing"
         (* The re-anchor target is already where the buy sits: done. *))
       else if reanchor_buy && effective_price_diff < min_move_threshold
       then state.force_buy_reanchor <- false)
   | _ -> ());
  state.last_cycle <- cycle)
;;

(** Branch: exactly one resting buy - trail it up, or amend down to clear a sell's 2*gi
    restricted zone. Reference recombination of the two branches. *)
let buy_amend
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~quote_balance
  ~cycle
  ~locked_in_buys
  ~closest_sell_order_initial
  =
  if buy_amend_has_sell ~state ~closest_sell_order_initial
  then
    buy_amend_with_sell
      ~state
      ~now
      ~asset
      ~bid_price
      ~ask_price
      ~quote_balance
      ~cycle
      ~locked_in_buys
      ~closest_sell_order_initial
  else
    buy_amend_no_sell
      ~state
      ~now
      ~asset
      ~bid_price
      ~ask_price
      ~quote_balance
      ~cycle
      ~locked_in_buys
      ~closest_sell_order_initial
;;

let evaluate_buy_leg
  ~oracle_halted
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~quote_balance
  ~quote_balance_stale
  ~cycle
  ~iter_open_orders
  ~open_buy_count_from_scan
  ~has_recent_amend_buy
  ~locked_in_buys
  ~closest_sell_order_initial
  =
  let buy_order_pending, effective_buy_count, should_cancel =
    buy_leg_facts ~state ~open_buy_count_from_scan ~has_recent_amend_buy
  in
  if buy_order_pending
  then false
  else if should_cancel
  then (
    buy_cancel_excess ~state ~now ~asset ~iter_open_orders ~cycle ~effective_buy_count;
    false)
  else if effective_buy_count = 0
  then
    buy_place_initial
      ~state
      ~now
      ~asset
      ~bid_price
      ~ask_price
      ~quote_balance
      ~quote_balance_stale
      ~oracle_halted
      ~cycle
      ~locked_in_buys
      ~closest_sell_order_initial
  else if effective_buy_count > 0
  then (
    buy_amend
      ~state
      ~now
      ~asset
      ~bid_price
      ~ask_price
      ~quote_balance
      ~cycle
      ~locked_in_buys
      ~closest_sell_order_initial;
    false)
  else (
    state.last_cycle <- cycle;
    false)
;;

(** One sell action per cycle. The priority order is total: a pending ladder restore
    always outranks a fresh fill's companion rung, which outranks uncommitted-float and
    capital-exhaustion sweeps. Keeping this as a single decision prevents independent
    trigger booleans from silently overriding a restore. *)
type sell_intent =
  | Sell_none
  | Sell_restore_rung
  | Sell_owed_fill
  | Sell_uncommitted_float

(** Derived sell-leg state shared between the prepare/place/finalize phases.
    ([evaluate_sell_leg] below recombines the three phases, so the reference entry point
    is unchanged. The trigger/latch/sizing contract is documented on its sub-phases.) *)
type sell_pre =
  { mutable sp_is_alpaca : bool
  ; mutable sp_venue_balance : float
  ; mutable sp_base_balance_age : float option
  ; mutable sp_ledger_balance : float
  ; mutable sp_available_base : float
  ; mutable sp_restore_debt : float
  ; mutable sp_unallocated_base : float
  ; mutable sp_committed_sell : float
  ; mutable sp_committed_total : float
  ; mutable sp_unnetted_hold : float
  ; mutable sp_unreflected_credit : float
  ; mutable sp_capital_exhausted : bool
  ; mutable sp_asset_low_residual_ok : bool
  ; mutable sp_should_trigger_sell : bool
  ; mutable sp_is_sell_on_cooldown : bool
  ; mutable sp_missing_after_reconcile : (float * float) list ref
  ; mutable sp_sell_pushed : bool ref
  ; mutable sp_nothing_placeable : bool ref
  ; mutable sp_sell_transient : bool ref
  ; mutable sp_intent : sell_intent
  }

(** Sell leg phase 1: derived sizing/gate facts and the persisted-level reconcile. *)

let fresh_sell_pre () =
  { sp_is_alpaca = false
  ; sp_venue_balance = 0.0
  ; sp_base_balance_age = None
  ; sp_ledger_balance = 0.0
  ; sp_available_base = 0.0
  ; sp_restore_debt = 0.0
  ; sp_unallocated_base = 0.0
  ; sp_committed_sell = 0.0
  ; sp_committed_total = 0.0
  ; sp_unnetted_hold = 0.0
  ; sp_unreflected_credit = 0.0
  ; sp_capital_exhausted = false
  ; sp_asset_low_residual_ok = false
  ; sp_should_trigger_sell = false
  ; sp_is_sell_on_cooldown = false
  ; sp_missing_after_reconcile = ref []
  ; sp_sell_pushed = ref false
  ; sp_nothing_placeable = ref false
  ; sp_sell_transient = ref false
  ; sp_intent = Sell_none
  }
;;

let sell_leg_prepare_into
  ~pre
  ~persisted_reconcile
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~asset_balance
  ~buy_attempted
  ~(oracle_halted : bool)
  ~ecfg
  ~locked_in_sells
  ~base_balance_age
  =
  let missing_after_reconcile = pre.sp_missing_after_reconcile in
  missing_after_reconcile := [];
  let sell_pushed = pre.sp_sell_pushed in
  sell_pushed := false;
  let nothing_placeable = pre.sp_nothing_placeable in
  nothing_placeable := false;
  let sell_transient = pre.sp_sell_transient in
  sell_transient := false;
  let is_alpaca = Exchange.Types.exchange_of_string asset.exchange = Alpaca in
  (* Placed-sell holds the balance feed may not yet be netting: until a balance message
     newer than a placement arrives, the venue's [total - hold] figure still counts that
     base as free, and sizing against it is the reserved_base leak under volatility. *)
  let _sp_ov = Strategy_state.sub_start state in
  let unnetted_hold = unnetted_sell_hold ~state ~ecfg ~now ~base_balance_age in
  (* Sizing basis must match the venue's balance semantics. The position ledger holds the
     venue's reported figure on hold-netted venues (Hyperliquid), where that figure is
     already net of resting-order holds, so subtracting the full commitment again would
     double-count the hold and hide the free residual above [reserved_base]. On venues
     that report a gross balance, the whole commitment is subtracted.
     [effective_committed_sell_base] owns that venue split; [committed_total] is kept for
     the reserve headroom and placement telemetry, which need the full outstanding
     commitment regardless of how the venue reports it. *)
  let committed_total =
    Float.max
      (Float.max locked_in_sells (Sell_orders.sum_qty state.open_sell_orders))
      unnetted_hold
  in
  (* Alpaca's ledger is the venue's gross total (its free figure is a separate field), so
     the whole commitment is subtracted there; hold-netted venues report a tradeable
     ledger that already excludes it. *)
  let committed_sell =
    if is_alpaca
    then committed_total
    else
      effective_committed_sell_base
        ~ecfg
        ~ledger_total:locked_in_sells
        ~feed_total:state.feed_locked_sell_base
        ~unnetted_hold
  in
  (* Sizing reads the in-memory position ledger, not the raw venue snapshot: the ledger is
     the venue figure plus the timestamp-windowed buy credits the feed has not netted (see
     [unreflected_buy_credit]), so the 1:1 sell is placeable on the fill tick without
     waiting for the balance feed. Fall back to the snapshot when the ledger has not been
     seeded yet (direct callers/tests). *)
  let unreflected_credit = unreflected_buy_credit ~state ~base_balance_age ~now in
  let ledger_balance =
    (if state.position_initialized then state.position_base else asset_balance)
    +. unreflected_credit
  in
  (* Staked/earn base cannot be sold, so it backs the reservation first: only the reserved
     amount above the staked balance reduces the tradeable float. *)
  let staked = Float.max 0.0 state.staked_base in
  (* One sizing basis on every venue: the venue's own available figure, overlaid with buy
     fills it has not netted, minus the reserve and a sell placed but not yet netted.
     Alpaca is the only venue whose tradeable accessor is gross, so it uses
     [qty_available]; everywhere else [asset_balance] already is the tradeable figure.
     Staked base backs the reserve first. Bounded by the commitment ledger so base a
     resting/in-flight sell already holds is never offered again even if the venue's
     open-order feed drops the order. When the venue exposes no available figure (NaN),
     the ledger basis is the fallback. *)
  let venue_free = if is_alpaca then venue_available_base ~asset else asset_balance in
  let reserved_tradeable = Float.max 0.0 (state.reserved_base -. staked) in
  let ledger_basis =
    if Float.is_nan asset_balance
    then 0.0
    else Float.max 0.0 (ledger_balance -. reserved_tradeable -. committed_sell)
  in
  let available_base =
    if Float.is_nan venue_free
    then ledger_basis
    else
      Float.min
        ledger_basis
        (Platform_accounting.sellable_available
           ~venue_available:venue_free
           ~unreflected_credit
           ~reserved_base:state.reserved_base
           ~staked_base:staked
           ~unnetted_hold)
  in
  Strategy_state.sub_stop state Strategy_state.Splan_overlays _sp_ov;
  (* The persisted-sell grid is reconciled once per execution and the result is reused by
     the three persisted-sell branches below. After the pruning below rebuilds
     [persisted_sell_levels] to [open_levels @ kept_missing], a re-partition against the
     same open orders yields exactly [kept_missing] as the missing set, so later branches
     reuse it.

     [sync_open_orders] already computed this exact (open_levels, missing_levels) split
     during its scan (each open sell consumes one persisted level), so the missing set
     falls out in O(m). Only direct [evaluate_sell_leg] callers (tests) fall back to the
     partition. *)
  let pruned_missing = ref [] in
  let _sp_rec = Strategy_state.sub_start state in
  if ecfg.remaintain_expired_sells && state.persisted_sell_levels <> []
  then (
    let open_levels, missing_levels = persisted_reconcile in
    if not (Float.is_nan asset_balance)
    then (
      (* Fundable base comes from the LOCAL ledger, not the venue's [qty_available]:
         [position_total - reserved_base - committed_total] is base we hold that is not
         already committed to a resting/in-flight sell. The venue figure lags hold
         reconstruction (and freezes during REST poll timeouts), so sizing a restore
         against it can re-commit [reserved_base] that is already sitting inside a resting
         order. After a manual cancel the order leaves the committed set but its base
         stays in [position_total], so the headroom still funds the rung - by exactly
         [target_q - reserved_base]. *)
      let available_for_missing_sells = ledger_basis in
      let missing_desc =
        List.sort (fun (p1, _) (p2, _) -> Float.compare p2 p1) missing_levels
      in
      let rem_avail = ref available_for_missing_sells in
      let kept_missing = ref [] in
      let pruned = ref [] in
      (* One snapshot for every rung, not a fold per rung. *)
      let committed_prices = commitment_prices ~state in
      (* Top-down, as the file records the ladder: the highest rung is re-placed first,
         and once the sellable inventory is spent every rung below it is removed. A level
         left recorded without base behind it is re-tried forever and reports inventory
         the account does not hold. A rung already dispatched (its commitment is in
         flight) is excluded from the budget: its base is inside [committed_total]
         already, so charging it here would spend the free base twice and prune a fundable
         sibling. *)
      List.iter
        (fun ((target_p, target_q) as level) ->
          let min_order_size =
            if state.cached_qty_increment > 0.0 then state.cached_qty_increment else 1e-8
          in
          let in_flight = commitment_at_price committed_prices target_p in
          if target_q > 0.0
             && target_q >= min_order_size -. 1e-9
             && (in_flight || !rem_avail >= target_q -. 1e-6)
          then (
            kept_missing := level :: !kept_missing;
            if not in_flight then rem_avail := max 0.0 (!rem_avail -. target_q))
          else pruned := level :: !pruned)
        missing_desc;
      let new_persisted = open_levels @ List.rev !kept_missing in
      state.persisted_sell_levels <- dedupe_persisted_sell_levels new_persisted;
      (* After the rebuild the missing set is exactly the fundable [kept_missing] subset
         (descending, as [missing_desc] was). *)
      missing_after_reconcile := List.rev !kept_missing;
      pruned_missing := !pruned)
    else
      (* Balance unknown: persisted list is left untouched, so the later branches
         reconcile against it unchanged and see the full missing set from this single
         partition. *)
      missing_after_reconcile := missing_levels);
  if !pruned_missing <> []
  then (
    state.persistence_dirty <- true;
    List.iter
      (fun (p, q) ->
        Logging.info_f
          ~section
          "Pruned un-fundable ladder rung for %s @ %.4f (qty %.8f): the account no \
           longer holds base for it (cancelled rung, or sold before the restore)"
          asset.symbol
          p
          q)
      !pruned_missing);
  Strategy_state.sub_stop state Strategy_state.Splan_reconcile _sp_rec;
  (* Persisted rungs whose venue orders disappeared are restore obligations, not free
     float. Their base must be held back from every new-sell path so a fill companion or
     an inventory sweep can never absorb the ladder and consolidate it into one low
     rung. A rung already covered by an in-flight commitment/amend is excluded here
     because [committed_sell] above already deducts its base. *)
  let missing_levels_kept = !missing_after_reconcile in
  let restore_pending = missing_levels_kept <> [] in
  let restore_debt =
    List.fold_left
      (fun acc (p, q) ->
        if sell_commitment_at_price ~state p then acc else acc +. q)
      0.0
      missing_levels_kept
  in
  let unallocated_base = Float.max 0.0 (available_base -. restore_debt) in
  (* The inventory gate reads unallocated (rung-free) sellable inventory so new-sell
     paths can never offer base reserved for the restore ladder. Restore itself is gated
     on the full sellable basis below. *)
  let inventory_basis = unallocated_base in
  (* Inventory gate for sell placement: available non-accrued inventory must cover the
     VENUE MINIMUM accepted order size. The venue minimum is the exchange's floor -
     entirely separate from the grid's configured order [qty]. Venues express it two ways:
     - quote-notional venues (Alpaca) enforce a DOLLAR minimum order value
       ([cached_venue_min_notional] = $1): the available base must be worth at least that
       in the quote currency, so the comparison is in VALUE.
     - base-quantity venues enforce a base-amount floor ([cached_venue_min_qty]). *)
  let base_ref_price =
    if bid_price > 0.0
    then bid_price
    else (
      match state.last_buy_fill_price with
      | Some p when p > 0.0 -> p
      | Some _ -> ask_price
      | None -> ask_price)
  in
  let min_notional =
    if state.cached_venue_min_notional > 0.0
    then state.cached_venue_min_notional
    else if is_alpaca
    then 1.0
    else 0.0
  in
  (* [asset_low] is latched by a rejected sell for the full owed lot, but a free residual
     can still exist. [available_base] is net of [reserved_base] and every committed sell,
     so it is exactly what can still be offered; gate on the rounded residual clearing the
     venue floor, and the sell body clamps the owed qty to it. Below the floor the latch
     blocks as before. Restores use the full sellable basis because the recorded rung was
     already backed by held base. *)
  let asset_low_residual_ok =
    if not state.asset_low
    then false
    else (
      let min_order_size =
        if state.cached_qty_increment > 0.0 then state.cached_qty_increment else 1e-8
      in
      let min_qty = Float.max min_order_size state.cached_venue_min_qty in
      let residual =
        if Float.is_nan available_base
        then 0.0
        else Float.max 0.0 (round_qty available_base asset.symbol asset.exchange)
      in
      residual >= min_qty -. 1e-9
      && (min_notional <= 0.0 || residual *. base_ref_price >= min_notional -. 1e-9))
  in
  let inventory_ok =
    inventory_basis > 0.0
    &&
    if is_alpaca
    then inventory_basis *. base_ref_price >= min_notional -. 1e-9
    else inventory_basis >= state.cached_venue_min_qty -. 1e-9
  in
  (* Persist-then-restore is the only venue-specific trigger: Alpaca's fractional DAY
     orders expire at the session boundary, so a rung the venue dropped is re-placed at
     its recorded price. Empty-book maintenance re-arms the leg after the last sell. *)
  let restore_trigger =
    ecfg.remaintain_expired_sells
    && (restore_pending
        || (Sell_orders.is_empty state.open_sell_orders
            && Option.is_some state.last_buy_fill_price))
  in
  (* A resting sell suppresses the fill triggers, so free base that never got its own
     rung (a partial fill below the venue floor, or a ledger lag) sits forever. Sell
     only that genuinely uncommitted float. *)
  let inventory_owed =
    (not (state.just_filled_buy || buy_attempted || restore_pending || restore_trigger))
    && inventory_ok
    && (min_notional <= 0.0 || inventory_basis *. base_ref_price >= min_notional -. 1e-9)
    && not (Sell_orders.is_empty state.open_sell_orders)
  in
  (* Oracle-inactive/capital-exhausted inventory placement still runs on already-held
     base, but it may only offer unallocated base and never preempts restore. *)
  let capital_exhausted = oracle_halted || state.capital_low || state.exposure_high in
  let halt_inventory_check = capital_exhausted && inventory_ok && not restore_pending in
  (* An empty book with a known last buy fill still owes a rung on every venue. Alpaca
     rebuilds it from the persisted levels; every other venue places the owed sell. *)
  let empty_book_owed =
    Sell_orders.is_empty state.open_sell_orders
    && Option.is_some state.last_buy_fill_price
  in
  let restore_candidate =
    restore_pending
    && List.exists
         (fun (p, q) -> q > 0.0 && not (sell_commitment_at_price ~state p))
         missing_levels_kept
  in
  let fill_owed =
    state.just_filled_buy
    || state.resuming_after_balance_flag
    || ((not restore_pending) && empty_book_owed)
  in
  let intent =
    if restore_candidate
    then Sell_restore_rung
    else if restore_pending
    then Sell_none
    else if fill_owed
    then Sell_owed_fill
    else if halt_inventory_check || inventory_owed
    then Sell_uncommitted_float
    else Sell_none
  in
  (* A rejected sell placement leaves its base free at the venue for the cooldown window
     (and latches [asset_low] when the venue says the base is not available). That base is
     still owed its rung: the sell leg retries it once the cooldown clears. *)
  let is_sell_on_cooldown = Hashtbl.mem state.amend_cooldowns "place_Sell" in
  let should_trigger_sell =
    restore_pending
    || state.just_filled_buy
    || state.resuming_after_balance_flag
    || halt_inventory_check
    || restore_trigger
    || inventory_owed
    || ((not restore_pending) && empty_book_owed)
  in
  (* Surface every path that ends a triggered sell leg without placing, so sell placement
     cannot stay silently wedged (dust persisted levels, wiped position snapshots) while
     buys keep flowing.

     Not surfaced: the verified nothing-to-sell resting state (remaintain trigger armed,
     fresh balance below the venue floor). That state is not a wedge - the owed sell
     cannot place until inventory recovers, and the recovery paths (buy-fill event, the
     persistent grid-maintenance clause) re-trigger on their own - so the latch is
     consumed at the end of the leg with a one-time info line instead of a per-tick warn.
     A per-tick warn interpolating the live ref price would defeat the dedup window and
     spam the log for the life of a dust balance. *)
  let skip_reason =
    if should_trigger_sell
    then
      if Float.is_nan asset_balance
      then Some "asset balance snapshot unavailable (NaN) - inventory not evaluable"
      else if has_active_sell state
      then Some "a sell placement is in flight (has_active_sell)"
      else if state.asset_low && not asset_low_residual_ok
      then Some "asset_low flag latched (no non-reserved residual above the venue floor)"
      else if is_sell_on_cooldown
      then Some "sell placement cooldown active"
      else None
    else if Float.is_nan asset_balance
    then Some "asset balance snapshot unavailable (NaN) - inventory not evaluable"
    else None
  in
  (match skip_reason with
   | Some reason -> log_sell_block ~state ~now ~symbol:asset.symbol (fun () -> reason)
   | None -> ());
  pre.sp_is_alpaca <- is_alpaca;
  pre.sp_venue_balance <- asset_balance;
  pre.sp_base_balance_age <- base_balance_age;
  pre.sp_ledger_balance <- ledger_balance;
  pre.sp_available_base <- available_base;
  pre.sp_restore_debt <- restore_debt;
  pre.sp_unallocated_base <- unallocated_base;
  pre.sp_committed_sell <- committed_sell;
  pre.sp_committed_total <- committed_total;
  pre.sp_unnetted_hold <- unnetted_hold;
  pre.sp_unreflected_credit <- unreflected_credit;
  pre.sp_capital_exhausted <- capital_exhausted;
  pre.sp_asset_low_residual_ok <- asset_low_residual_ok;
  pre.sp_should_trigger_sell <- should_trigger_sell;
  pre.sp_is_sell_on_cooldown <- is_sell_on_cooldown;
  pre.sp_missing_after_reconcile <- missing_after_reconcile;
  pre.sp_sell_pushed <- sell_pushed;
  pre.sp_nothing_placeable <- nothing_placeable;
  pre.sp_sell_transient <- sell_transient;
  pre.sp_intent <- intent
;;

let sell_leg_prepare
  ~persisted_reconcile
  ~state
  ~now
  ~asset
  ~bid_price
  ~ask_price
  ~asset_balance
  ~buy_attempted
  ~oracle_halted
  ~ecfg
  ~locked_in_sells
  ~base_balance_age
  =
  let pre = fresh_sell_pre () in
  sell_leg_prepare_into
    ~pre
    ~persisted_reconcile
    ~state
    ~now
    ~asset
    ~bid_price
    ~ask_price
    ~asset_balance
    ~buy_attempted
    ~oracle_halted
    ~ecfg
    ~locked_in_sells
    ~base_balance_age;
  pre
;;

(** True when a fresh sell is placeable this cycle. [asset_low] blocks the leg only while
    no non-reserved residual clears the venue floor; a placeable residual is sold (clamped
    to [available_base] in the body) instead of being held behind the latch. *)
let sell_place_should ~state ~asset_balance ~pre =
  pre.sp_should_trigger_sell
  && pre.sp_intent <> Sell_none
  && (not (Float.is_nan asset_balance))
  && Platform_accounting.balance_fresh ~base_balance_age:pre.sp_base_balance_age
  && (not (has_active_sell state))
  && ((not state.asset_low) || pre.sp_asset_low_residual_ok)
  && not pre.sp_is_sell_on_cooldown
;;

(** Highest limit price among the buy orders the venue may still hold: the tracked resting
    buy plus any buy placement in flight. Venues reject a sell at or below a resting buy
    as a wash trade (self-cross), so the sell leg must not place into one. *)
let resting_buy_limit ~(state : strategy_state) =
  let best acc p =
    if p > 0.0
    then
      Some
        (match acc with
         | None -> p
         | Some b -> Float.max b p)
    else acc
  in
  let acc =
    match state.last_buy_order_price with
    | Some p -> best None p
    | None -> None
  in
  List.fold_left
    (fun acc (_, side, price, _) -> if side = Buy then best acc price else acc)
    acc
    state.pending_orders
;;

(** Drops the persisted sell level recorded at [price] (tolerance mirrors the restore
    key). Returns whether a level was removed. *)
let prune_persisted_sell_level ~(state : strategy_state) price =
  let tol = Float.max (price *. 0.0001) 1e-4 in
  let rec remove acc = function
    | [] -> List.rev acc
    | (p, _) :: rest when abs_float (p -. price) <= tol -> List.rev_append acc rest
    | item :: rest -> remove (item :: acc) rest
  in
  let levels = state.persisted_sell_levels in
  let pruned = remove [] levels in
  if pruned = levels
  then false
  else (
    state.persisted_sell_levels <- pruned;
    state.persistence_dirty <- true;
    true)
;;

(** Distinguishes ledger lag from dust below the venue floor. Top-level: no per-call
    closure on the hot path. *)
let shortfall_is_bookkeeping
  ~available
  ~venue_balance
  ~reserved_tradeable
  ~venue_min_qty
  ~min_notional
  ~sell_price
  =
  let min_placeable_base =
    if min_notional > 0.0 && sell_price > 0.0
    then Float.max venue_min_qty (min_notional /. sell_price)
    else venue_min_qty
  in
  if available <= 1e-12
  then venue_balance >= reserved_tradeable -. 1e-9
  else Float.max 0.0 (venue_balance -. reserved_tradeable) >= min_placeable_base -. 1e-9
;;

(** Branch: place the single sell action selected in [sell_leg_prepare_into]
    ([pre.sp_intent]). A pending ladder restore always outranks a fresh fill's owed rung;
    new-sell paths size only from unallocated base. *)
let sell_place_body ~state ~now ~(asset : trading_config) ~bid_price ~ask_price ~ecfg ~pre
  =
  if not (Platform_accounting.balance_fresh ~base_balance_age:pre.sp_base_balance_age)
  then
    log_sell_block
      ~state
      ~now
      ~symbol:asset.symbol
      ~kind:"balance snapshot stale"
      (fun () ->
         Printf.sprintf
           "base balance snapshot stale (age %s) - waiting for a fresh balance before \
            sizing a sell"
           (match pre.sp_base_balance_age with
            | Some a -> Printf.sprintf "%.2fs" a
            | None -> "unknown"))
  else (
  let is_alpaca = pre.sp_is_alpaca in
  (* The grid's own instrument class, printed on every placement so a spot rung can never
     be mistaken for a carry perp order in the log. *)
  let market_label = if String.equal asset.exchange "lighter" then "perp" else "spot" in
  let ledger_balance = pre.sp_ledger_balance in
  let committed_sell = pre.sp_committed_sell in
  let committed_total = pre.sp_committed_total in
  let unnetted_hold = pre.sp_unnetted_hold in
  let unreflected_credit = pre.sp_unreflected_credit in
  let capital_exhausted = pre.sp_capital_exhausted in
  let missing_after_reconcile = pre.sp_missing_after_reconcile in
  let sell_pushed = pre.sp_sell_pushed in
  let nothing_placeable = pre.sp_nothing_placeable in
  let sell_transient = pre.sp_sell_transient in
  let asset_bal = ledger_balance in
  let venue_balance = pre.sp_venue_balance in
  (* Restore is the only action allowed while the persisted ladder has missing rungs.
     Everything else sizes from unallocated (rung-free) base so it can never absorb the
     base backing a restore obligation. *)
  let is_restore = pre.sp_intent = Sell_restore_rung in
  let total_available = pre.sp_available_base in
  let unallocated_available = pre.sp_unallocated_base in
  let available = if is_restore then total_available else unallocated_available in
  let target_sell_price_opt, target_sell_qty_override =
    if is_restore
       && ecfg.remaintain_expired_sells
       && state.persisted_sell_levels <> []
    then (
      let missing_sorted_desc =
        List.sort (fun (p1, _) (p2, _) -> Float.compare p2 p1) !missing_after_reconcile
      in
      (* Highest recorded price first. A rung whose sell was dispatched this pass (or is
         still in flight) is not retried: the venue partition cannot see the commitment,
         and re-dispatching it only trips the dedupe key while holding the restore slot. *)
      let pick =
        match
          List.find_opt
            (fun (p, _) -> not (sell_commitment_at_price ~state p))
            missing_sorted_desc
        with
        | Some level -> Some level
        | None -> None
      in
      match pick with
      | Some (tp, tq) when tq > 0.0 ->
        (* A missing rung is restored at its OWN recorded price/qty, one per cycle. A
           restore never absorbs other base, so it cannot resurrect a dust level or
           balloon a rung into the whole balance. *)
        Some tp, Some tq
      | _ -> None, None)
    else None, None
  in
  (* New sells use only unallocated safe available: venue base plus un-netted buy credits,
     minus reserved_base, committed sells, un-netted holds, and pending restore debt. Only
     restore keeps its recorded size. *)
  let qty =
    match target_sell_qty_override with
    | Some tq -> tq
    | None -> if is_restore then 0.0 else unallocated_available
  in
  let sell_price =
    match target_sell_price_opt with
    | Some tp -> tp
    | None ->
      (* The owed sell price (fill/bid anchor + gi, lifted to the ask on non-Alpaca
         venues) lives in [owed_sell_price] so the fresh-buy leg can anticipate the exact
         same price when it clamps in this tick. Re-anchoring to the bid (rather than the
         drifted fill) is decided there, including the capital-exhaustion exception that
         keeps the recovery rung at fill + gi. *)
      owed_sell_price ~state ~asset ~bid_price ~ask_price ~capital_exhausted
  in
  let min_order_size =
    if state.cached_qty_increment > 0.0 then state.cached_qty_increment else 1e-8
  in
  (* Venues that enforce a base-quantity minimum (Kraken) reject a clamped residual below
     it even when the residual clears the lot step. Notional-floor venues
     (Hyperliquid/Alpaca) keep the historical qty-floor exemption. *)
  let venue_min_qty =
    if ecfg.enforce_venue_min_qty
    then Float.max min_order_size state.cached_venue_min_qty
    else min_order_size
  in
  let min_notional =
    if state.cached_venue_min_notional > 0.0
    then state.cached_venue_min_notional
    else if is_alpaca
    then 1.0
    else 0.0
  in
  let reserved_tradeable =
    Float.max 0.0 (state.reserved_base -. Float.max 0.0 state.staked_base)
  in
  let sell_mult = Float.min 1.0 (Float.max 0.0 state.cached_sell_mult) in
  (* Sell sizing. Kraken's lot size and grid interval are large enough to withhold the
     [(1 - sell_mult)] slice inside the order itself, so the sell is [qty * sell_mult].
     Hyperliquid cannot: that slice is below one lot, so it sells 1:1 and its buy-fill
     handler skims a whole lot into [reserved_base] from accumulated quote profit (see
     [strategy_events]); [qty] there is already the sellable remainder. *)
  let sell_qty =
    match target_sell_qty_override with
    | Some tq -> tq
    | None -> if ecfg.sell_uses_mult then qty *. sell_mult else qty
  in
  (* Non-accrued, uncommitted sellable inventory. Base committed to a resting or in-flight
     sell is subtracted on EVERY venue via [locked_in_sells] (the in-flight sell ledger),
     so it can never be offered again - not even when the venue reports a gross figure or
     its open-order feed momentarily drops a live order. *)
  let target_q = round_qty sell_qty asset.symbol asset.exchange in
  let effective_sell_qty, balance_ok =
    if ecfg.use_reserved_base_guard
    then (
      (* New sells already equal unallocated safe available; restore and sell_uses_mult
         keep their explicit size. A restore is never clamped to a partial quantity: it
         is either placed at its recorded qty or deferred while the venue/ledger catches
         up. *)
      if is_restore
      then (
        if target_q > 0.0 && available >= target_q -. 1e-6
        then
          if target_q >= min_order_size -. 1e-9
          then target_q, true
          else (
            log_sell_block
              ~state
              ~now
              ~symbol:asset.symbol
              ~kind:"sell qty below min_order_size"
              (fun () ->
                 Printf.sprintf
                   "sell qty %.8f below min_order_size %.8f"
                   target_q
                   min_order_size);
            0.0, false)
        else (
          sell_transient := true;
          log_sell_block
            ~state
            ~now
            ~symbol:asset.symbol
            ~kind:"restore rung not fundable yet"
            (fun () ->
               Printf.sprintf
                 "restore rung %.4f x %.8f deferred: sellable %.8f is below recorded qty                   (ledger %.8f, venue %.8f, committed %.8f, restore debt %.8f)"
                 sell_price
                 target_q
                 available
                 asset_bal
                 venue_balance
                 committed_sell
                 pre.sp_restore_debt);
          0.0, false))
      else if available >= target_q -. 1e-6 && target_q > 0.0
      then
        if target_q >= min_order_size -. 1e-9
        then target_q, true
        else (
          log_sell_block
            ~state
            ~now
            ~symbol:asset.symbol
            ~kind:"sell qty below min_order_size"
            (fun () ->
               Printf.sprintf
                 "sell qty %.8f below min_order_size %.8f"
                 target_q
                 min_order_size);
          0.0, false)
      else if available >= venue_min_qty -. 1e-9
      then
        let rounded_avail = round_qty available asset.symbol asset.exchange in
        if rounded_avail >= venue_min_qty -. 1e-9 && rounded_avail > 0.0
        then (
          Logging.debug_f
            ~section
            "Sell order clamped for %s: available %.8f (bal %.8f - reserved %.8f) < \
             target_q %.8f -> clamped to %.8f (min_order_size %.8f)"
            asset.symbol
            available
            asset_bal
            state.reserved_base
            target_q
            rounded_avail
            min_order_size;
          rounded_avail, true)
        else (
          (* Venue still covers the floor: ledger lag, not dust; keep the rung owed. *)
          if
            shortfall_is_bookkeeping
              ~available
              ~venue_balance
              ~reserved_tradeable
              ~venue_min_qty
              ~min_notional
              ~sell_price
          then sell_transient := true;
          log_sell_block
            ~state
            ~now
            ~symbol:asset.symbol
            ~kind:"available below min_order_size (rounded)"
            (fun () ->
               Printf.sprintf
                 "available %.8f (ledger %.8f [base %.8f + credit %.8f]; venue %.8f; \
                  reserved %.8f; hold %.8f; committed %.8f; age %s) rounds below \
                  min_order_size %.8f"
                 available
                 asset_bal
                 state.position_base
                 unreflected_credit
                 venue_balance
                 state.reserved_base
                 unnetted_hold
                 committed_sell
                 (match pre.sp_base_balance_age with
                  | Some a -> Printf.sprintf "%.2fs" a
                  | None -> "unknown")
                 min_order_size);
          0.0, false)
      else (
        if
          shortfall_is_bookkeeping
            ~available
            ~venue_balance
            ~reserved_tradeable
            ~venue_min_qty
            ~min_notional
            ~sell_price
        then sell_transient := true;
        log_sell_block
          ~state
          ~now
          ~symbol:asset.symbol
          ~kind:"available below min_order_size"
          (fun () ->
             Printf.sprintf
               "available %.8f (ledger %.8f [base %.8f + credit %.8f]; venue %.8f; \
                reserved %.8f; hold %.8f; committed %.8f; age %s) is below \
                min_order_size %.8f"
               available
               asset_bal
               state.position_base
               unreflected_credit
               venue_balance
               state.reserved_base
               unnetted_hold
               committed_sell
               (match pre.sp_base_balance_age with
                | Some a -> Printf.sprintf "%.2fs" a
                | None -> "unknown")
               min_order_size);
        0.0, false))
    else if target_q >= min_order_size -. 1e-9 && target_q > 0.0
    then target_q, true
    else (
      log_sell_block
        ~state
        ~now
        ~symbol:asset.symbol
        ~kind:"sell qty below min_order_size"
        (fun () ->
           Printf.sprintf
             "sell qty %.8f below min_order_size %.8f"
             target_q
             min_order_size);
      0.0, false)
  in
  if balance_ok
  then (
    (* The NOTIONAL gate: enforce both venue minimum quantity / increment floor and venue
       quote-notional minimum floor. *)
    let venue_min_ok q =
      q > 0.0
      && q >= venue_min_qty -. 1e-9
      && (min_notional <= 0.0 || q *. sell_price >= min_notional -. 1e-9)
    in
    (* Defense in depth: a non-restore sell must never offer more base than is genuinely
       unallocated. If a future trigger path regresses, refuse the dispatch loudly rather
       than consolidating the ladder into one low rung. *)
    let non_restore_exceeds_unallocated =
      (not is_restore)
      && effective_sell_qty
         > unallocated_available
           +. Float.max 1e-9 (Float.abs unallocated_available *. 1e-6)
    in
    let crossing_buy = resting_buy_limit ~state in
    let crosses_resting_buy =
      match crossing_buy with
      | Some b -> sell_price <= b +. 1e-9
      | None -> false
    in
    if crosses_resting_buy
    then (
      (* A sell at or below a resting buy is a self-cross the venue rejects as a wash
         trade. A restored rung recorded before the buy was placed drops out of the
         ladder; an owed sell stays owed and retries once the buy trails below it. *)
      let buy_limit = Option.value crossing_buy ~default:0.0 in
      (match target_sell_price_opt with
       | Some tp when prune_persisted_sell_level ~state tp ->
         Logging.info_f
           ~section
           "Pruned persisted sell level %.4f for %s: at or below the resting buy limit \
            %.4f (wash trade)"
           tp
           asset.symbol
           buy_limit
       | _ -> ());
      log_sell_block
        ~state
        ~now
        ~symbol:asset.symbol
        ~kind:"sell price at or below a resting buy (wash trade)"
        (fun () ->
           Printf.sprintf
             "sell %.4f <= resting buy limit %.4f - skipped"
             sell_price
             buy_limit))
    else if non_restore_exceeds_unallocated
    then (
      Logging.critical_f
        ~section
        "Refused non-restore sell for %s: qty %.8f exceeds unallocated %.8f (restore debt          %.8f, available %.8f)"
        asset.symbol
        effective_sell_qty
        unallocated_available
        pre.sp_restore_debt
        total_available;
      nothing_placeable := true)
    else if venue_min_ok effective_sell_qty
    then (
      let sell_order =
        create_order
          state.duplicate_key_sell
          asset.symbol
          Sell
          effective_sell_qty
          (Some sell_price)
          true
          asset.exchange
      in
      if push_order ~now ~state sell_order
      then (
        sell_pushed := true;
        state.asset_low <- false;
        state.last_sell_block_reason <- "";
        (* Arm the unnetted-hold guard for venues that opt in: until a value-changing
           balance adoption or a tradeable drop nets it, the venue's [total - hold] figure
           may still count this base as free, and sizing against it is the reserved_base
           leak under bursts. *)
        if ecfg.use_unnetted_sell_hold && effective_sell_qty > 0.0
        then (
          arm_sell_hold ~state ~qty:effective_sell_qty ~now;
          Logging.debug_f
            ~section
            "Sell hold guard armed for %s: +%.8f (release on next balance message or \
             %.0fs grace)"
            asset.symbol
            effective_sell_qty
            sell_hold_netting_grace_s);
        if ecfg.remaintain_expired_sells
           && target_sell_price_opt = None
           && effective_sell_qty > 0.0
        then (
          state.persisted_sell_levels
          <- dedupe_persisted_sell_levels
               (state.persisted_sell_levels @ [ sell_price, effective_sell_qty ]);
          state.persistence_dirty <- true);
        (* [push_order] emits the SEND block when the flow layer is on. *)
        if not (Flow_log.enabled ())
        then
          Logging.info_f
            ~section
            "Placed [%s] sell order for %s: %.8f @ %.4f"
            market_label
            asset.symbol
            effective_sell_qty
            sell_price;
        (* Placement-basis telemetry (placement-only, so the per-cycle cost is unchanged).
           Records the exact accounting the reserved-base guard just ran on plus the
           venue's senior quote reservation. Without it a later reserved dip can only be
           reconstructed from three independent feeds (balance store, open-order feed,
           accumulation store); with it the basis at the decision is on the record. *)
        let open_sell_base = Sell_orders.sum_qty state.open_sell_orders in
        let quote_reserved =
          match
            Dio_exchange.Exchange_intf.Registry.get_capital_reservation asset.exchange
          with
          | Some (module Cr : Dio_exchange.Exchange_intf.Capital_reservation.S) ->
            (try Cr.get_total () with
             | _ -> 0.0)
          | None -> 0.0
        in
        Logging.info_f
          ~section
          "Sell basis [%s] for %s: qty %.8f @ %.4f ledger %.8f position %.8f credit %.8f \
           reserved %.8f available %.8f restore_debt %.8f unallocated %.8f committed %.8f \
           unnetted %.8f open_sell_base %.8f quote_reserved %.8f"
          market_label
          asset.symbol
          effective_sell_qty
          sell_price
          asset_bal
          state.position_base
          unreflected_credit
          state.reserved_base
          total_available
          pre.sp_restore_debt
          unallocated_available
          committed_total
          unnetted_hold
          open_sell_base
          quote_reserved)
      else
        log_sell_block ~state ~now ~symbol:asset.symbol (fun () ->
          "order dispatch rejected (duplicate in-flight placement key)"))
    else (
      (match target_sell_qty_override, target_sell_price_opt with
       | Some _, Some tp ->
         (* A restoration level below the venue's real minimum can never be placed -
            notional floors are static per level, so retrying is a permanent wedge (legacy
            dust from clamped sizing). Prune it so the file keeps being a faithful record
            of what CAN be on the system. *)
         ignore (prune_persisted_sell_level ~state tp);
         log_sell_block ~state ~now ~symbol:asset.symbol (fun () ->
           Printf.sprintf
             "persisted sell level %.4f x %.8f below venue minimum $%.2f - pruned from \
              sell_levels_state.json (unplaceable)"
             sell_price
             effective_sell_qty
             min_notional)
       | _ ->
         log_sell_block
           ~state
           ~now
           ~symbol:asset.symbol
           ~kind:"sellable inventory below the venue minimum"
           (fun () ->
              Printf.sprintf
                "sellable inventory below the venue minimum (min qty %.8f, min notional \
                 $%.2f, sell_price %.4f, sell qty %.8f)"
                venue_min_qty
                min_notional
                sell_price
                effective_sell_qty));
      nothing_placeable := true))
  else if not !sell_transient
  then nothing_placeable := true)
;;

(** Sell leg phase 2: place the owed or restored sell. Reference recombination. *)
let sell_leg_place
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~asset_balance
  ~buy_attempted:_
  ~ecfg
  ~pre
  =
  if sell_place_should ~state ~asset_balance ~pre
  then sell_place_body ~state ~now ~asset ~bid_price ~ask_price ~ecfg ~pre
;;

(** Sell finalize phase 1: retry-latch bookkeeping. *)
let sell_leg_finalize_latch
  ~state
  ~now
  ~asset:(_ : trading_config)
  ~asset_balance:_
  ~buy_attempted:_
  ~ecfg:_
  ~pre
  =
  let sell_pushed = pre.sp_sell_pushed in
  let nothing_placeable = pre.sp_nothing_placeable in
  let restore_pending = !(pre.sp_missing_after_reconcile) <> [] in
  (* An owed rung is retried until placed. The sell leg also reports no push when it was
     merely skipped - a sell placement in flight, a cooldown, a self-cross against the
     resting buy - and clearing the latch there stranded the filled base as excess
     inventory. Retire it only for verified dust, or once the settle window (the venue
     balance lags a fill by a tick or two) has passed. A pending restore ladder keeps a
     real fill's obligation alive while it restores the older rungs first. *)
  let verified_dust =
    ((not restore_pending) && !nothing_placeable && not !(pre.sp_sell_transient))
    || (state.asset_low && not pre.sp_asset_low_residual_ok)
  in
  let owed_settling =
    state.just_filled_buy
    && (not verified_dust)
    && (restore_pending
        || state.just_filled_buy_at = 0.0
        || now -. state.just_filled_buy_at <= sell_owed_settle_s)
  in
  if state.just_filled_buy && restore_pending && not verified_dust
  then state.just_filled_buy_at <- now;
  if !sell_pushed && pre.sp_intent = Sell_restore_rung
  then (
    (* A restore placement must not consume a real fill's companion-sell obligation. *)
    if state.just_filled_buy then () else state.just_filled_buy <- false)
  else if !sell_pushed
  then state.just_filled_buy <- false
  else if owed_settling
  then ()
  else state.just_filled_buy <- false
;;

(** Sell finalize phase 3: clear the one-cycle resume marker. *)
let sell_finalize_end ~state = state.resuming_after_balance_flag <- false

(** Sell finalize: retry-latch bookkeeping and resume-marker clear. Reference
    recombination. *)
let sell_leg_finalize
  ~state
  ~now
  ~(asset : trading_config)
  ~asset_balance
  ~buy_attempted
  ~ecfg
  ~base_balance_age:_
  ~pre
  =
  sell_leg_finalize_latch ~state ~now ~asset ~asset_balance ~buy_attempted ~ecfg ~pre;
  sell_finalize_end ~state
;;

let evaluate_sell_leg
  ~persisted_reconcile
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price
  ~ask_price
  ~asset_balance
  ~buy_attempted
  ~(oracle_halted : bool)
  ~ecfg
  ~locked_in_sells
  ~base_balance_age
  =
  let pre =
    sell_leg_prepare
      ~persisted_reconcile
      ~state
      ~now
      ~asset
      ~bid_price
      ~ask_price
      ~asset_balance
      ~buy_attempted
      ~oracle_halted
      ~ecfg
      ~locked_in_sells
      ~base_balance_age
  in
  sell_leg_place
    ~state
    ~now
    ~asset
    ~bid_price
    ~ask_price
    ~asset_balance
    ~buy_attempted
    ~ecfg
    ~pre;
  sell_leg_finalize
    ~state
    ~now
    ~asset
    ~asset_balance
    ~buy_attempted
    ~ecfg
    ~base_balance_age
    ~pre
;;

(** Main strategy execution loop. [quote_balance_stale] is set by the caller (domain
    worker) when the quote-balance snapshot is older than the staleness threshold: a stale
    snapshot is not authoritative, so an under-funded buy is still attempted (the
    exchange's verdict is the truth); a fresh snapshot that cannot fund the buy is skipped
    instead of sent to be rejected.

    [oracle_halted] (the capital oracle published this asset INACTIVE) gates only the buy
    leg - no new buy placement, no buy trailing/amending. The sell leg always runs: a sell
    needs only inventory, not quote, so the sell for a just-filled buy is placed even when
    capital is exhausted and the asset is halted - the account's capital-recovery path.

    Exception - TIF recovery ([state.tif_recovery_pending]): a TIF/ALO/ post-only reject
    or transient placement failure that killed a previously-approved resting buy arms a
    recovery window during which the buy leg re-attempts through the halt. The window
    expires 900s after the last armed kill - each failed re-attempt re-arms and refreshes
    it by design, so recovery keeps re-attempting (2s cooldown) while the venue rejects,
    and the latch decays once kill events stop. Without it, the halt's "no open buy" rule
    turns a transient reject into an indefinite buyless gap. Re-placing the
    already-approved buy at the fresh price restores prior commitment (safer after a price
    drop), not new sizing: the halt still blocks new commitments and capital_low still
    gates every attempt. *)
let execute_strategy
  ?cached_state
  ?(quote_balance_stale = false)
  ?(oracle_halted = false)
  ?(get_open_orders_generation = fun () -> -1)
  ?(drain_open_order_changes = fun ~symbol:_ -> [], true)
  ~base_balance_age
  ~now
  (asset : trading_config)
  (current_price : float)
  (top_bid : float)
  (top_ask : float)
  (asset_balance : float)
  (quote_balance : float)
  (_open_buy_count : int)
  (_open_sell_count : int)
  (iter_open_orders : (string -> float -> float -> string -> int option -> unit) -> unit)
  (cycle : int)
  =
  let state =
    match cached_state with
    | Some s -> s
    | None -> get_strategy_state asset.symbol
  in
  if state.exchange_id = ""
  then (
    state.exchange_id <- asset.exchange;
    (* Register the full persistence store key and the per-strategy opt-in flags now that
       strategy name + venue are known. *)
    state.persistence_key
    <- Some
         (Dio_persistence.Base_accumulation_store.key_of
            ~strategy:asset.strategy
            ~symbol:asset.symbol
            ~venue:asset.exchange);
    state.base_accumulation_enabled <- asset.base_accumulation;
    state.sell_levels_enabled <- asset.sell_levels_persistence;
    state.cached_ecfg <- get_exchange_config asset.exchange;
    state.cached_round_price <- get_round_price_fn asset.symbol asset.exchange;
    state.cached_price_increment <- get_price_increment asset.symbol asset.exchange;
    state.cached_qty_increment <- get_qty_increment_val asset.symbol asset.exchange;
    (* Venue minimums (the exchange's minimum accepted order size), resolved once at init:
       the base-quantity floor [cached_venue_min_qty] and the quote-notional floor
       [cached_venue_min_notional]. These are the floors every order must clear - separate
       from the grid's configured [qty]. *)
    state.cached_venue_min_qty
    <- (match get_exchange_module asset.exchange with
        | Some (module Ex : Exchange.S) ->
          Option.value (Ex.get_qty_min ~symbol:asset.symbol) ~default:1.0
        | None -> 1.0);
    state.cached_venue_min_notional <- get_min_notional_val asset.symbol asset.exchange;
    state.qty_min_mult <- Option.value (qty_min_multiplier asset.qty) ~default:0.0;
    state.qty_min_plus_quote <- Option.value (qty_min_plus_quote asset.qty) ~default:0.0;
    state.exchange_reserved_atomic <- Some (get_exchange_reserved_atomic asset.exchange));
  if state.cached_venue_min_notional <= 0.0
  then state.cached_venue_min_notional <- get_min_notional_val asset.symbol asset.exchange;
  let ecfg = state.cached_ecfg in
  (* Realtime accumulation buffer (fear-and-greed resolved upstream); refreshed every
     cycle so fill-time reserve decisions see the latest value. *)
  state.accumulation_buffer <- asset.accumulation_buffer;
  (* Reset phase attribution so a short-circuit return (NaN price, stale balance) reports
     zeros rather than the previous execution's values. *)
  state.time_preamble_ns <- 0;
  state.time_cleanup_ns <- 0;
  state.time_sync_ns <- 0;
  state.time_sync_scan_ns <- 0;
  state.time_sync_rec_ns <- 0;
  state.sync_orders_seen <- 0;
  state.time_buy_ns <- 0;
  state.time_sell_ns <- 0;
  let t_preamble_start = Monotonic_clock.now_ns () in
  let lot_qty = venue_lot_qty state.grid_qty asset.exchange state in
  let unnetted_hold = unnetted_sell_hold ~state ~ecfg ~now ~base_balance_age in
  evaluate_asset_low_recovery
    ~state
    ~now
    ~base_balance_age
    ~ecfg
    ~asset
    ~asset_balance
    ~price:current_price
    ~lot_qty
    ~unnetted_hold;
  evaluate_capital_low_recovery ~state ~now ~asset ~quote_balance ~current_price ~lot_qty;
  if (not (Float.is_finite current_price)) || current_price <= 0.0
  then (
    if state.last_cycle <> cycle
    then
      Logging.info_f
        ~section
        "Waiting for price data for %s (no valid ticker received yet)"
        asset.symbol)
  else (
    let bid_price, ask_price =
      if Float.is_finite top_bid
         && top_bid > 0.0
         && Float.is_finite top_ask
         && top_ask > 0.0
      then top_bid, top_ask
      else current_price, current_price
    in
    (* Per-sub-phase attribution: minor-word allocation (cheap [Gc.minor_words] reads) and
       wall time ([Monotonic_clock], a 0-alloc immediate-int C stub). Read by the domain
       on its max cycle to localize where a wide-grid STRAT burst is produced. *)
    state.time_preamble_ns <- Monotonic_clock.now_ns () - t_preamble_start;
    let a_cleanup_start = Gc.minor_words () in
    let t_cleanup_start = Monotonic_clock.now_ns () in
    cleanup_pending_and_cooldowns ~state ~now ~asset;
    state.alloc_cleanup_words <- int_of_float (Gc.minor_words () -. a_cleanup_start);
    state.time_cleanup_ns <- Monotonic_clock.now_ns () - t_cleanup_start;
    let a_sync_start = Gc.minor_words () in
    let t_sync_start = Monotonic_clock.now_ns () in
    let ( open_buy_count_from_scan
        , has_recent_amend_buy
        , locked_in_buys
        , locked_in_sells
        , closest_sell_order
        , open_persisted_levels
        , missing_persisted_levels )
      =
      sync_open_orders
        ~state
        ~now
        ~asset
        ~bid_price
        ~lot_qty
        ~iter_open_orders
        ~get_open_orders_generation
        ~drain_open_order_changes
        ~ecfg
    in
    state.alloc_sync_words <- int_of_float (Gc.minor_words () -. a_sync_start);
    state.time_sync_ns <- Monotonic_clock.now_ns () - t_sync_start;
    if state.maker_fee <= 0.0 || cycle land 0x3ff = 0
    then
      state.maker_fee
      <- (match asset.maker_fee with
          | Some f -> f
          | None ->
            (match
               Fee_cache.get_maker_fee ~exchange:asset.exchange ~symbol:asset.symbol
             with
             | Some cached -> cached
             | None -> 0.0));
    let is_stale =
      ecfg.check_stale_balance
      && (Float.is_nan asset_balance || Float.is_nan quote_balance)
    in
    if is_stale
    then (
      state.last_cycle <- cycle;
      ())
    else (
      (* Oracle-halted: no buy placement, no buy trailing/amending - a halted asset must
         not commit more quote capital. The sell leg still runs (see the [oracle_halted]
         doc on execute_strategy). Exception - TIF recovery: a TIF/ALO/post-only reject
         (or a transient placement failure) killed a previously-approved resting buy.
         Re-attempting it at the fresh price is not a new capital commitment (after a
         price drop it improves survival margin), and without it the asset sits buyless
         for the entire oracle-inactive window. The latch expires (900s) so it cannot pin
         buys through a genuine, persistent capital halt. *)
      let recovery_expired =
        state.tif_recovery_pending
        && now -. state.tif_recovery_since >= tif_recovery_window_s
      in
      if recovery_expired
      then (
        state.tif_recovery_pending <- false;
        Logging.info_f
          ~section
          "TIF recovery window expired for %s - resuming normal oracle-gated buying"
          asset.symbol);
      let tif_recovery_active =
        state.tif_recovery_pending
        && now -. state.tif_recovery_since < tif_recovery_window_s
      in
      let a_buy_start = Gc.minor_words () in
      let t_buy_start = Monotonic_clock.now_ns () in
      let buy_attempted =
        if oracle_halted && not tif_recovery_active
        then false
        else
          evaluate_buy_leg
            ~oracle_halted
            ~state
            ~now
            ~asset
            ~bid_price
            ~ask_price
            ~quote_balance
            ~quote_balance_stale
            ~cycle
            ~iter_open_orders
            ~open_buy_count_from_scan
            ~has_recent_amend_buy
            ~locked_in_buys
            ~closest_sell_order_initial:closest_sell_order
      in
      state.alloc_buy_words <- int_of_float (Gc.minor_words () -. a_buy_start);
      state.time_buy_ns <- Monotonic_clock.now_ns () - t_buy_start;
      let a_sell_start = Gc.minor_words () in
      let t_sell_start = Monotonic_clock.now_ns () in
      evaluate_sell_leg
        ~persisted_reconcile:(open_persisted_levels, missing_persisted_levels)
        ~state
        ~now
        ~asset
        ~bid_price
        ~ask_price
        ~asset_balance
        ~buy_attempted
        ~oracle_halted
        ~ecfg
        ~locked_in_sells
        ~base_balance_age;
      state.alloc_sell_words <- int_of_float (Gc.minor_words () -. a_sell_start);
      state.time_sell_ns <- Monotonic_clock.now_ns () - t_sell_start))
;;
