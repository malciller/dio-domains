(* Platform/lifecycle accounting actions (strategy-agnostic).

   Sell-hold overlay, persisted-level reconcile, position ledger reconcile, low-flag
   recovery and cooldown expiry. Moved out of jacobs_ladder_execution; the grid and the
   config interpreter both call these. *)

open Strategy_common
open Strategy_state
open Strategy_venue
open Strategy_reservation
module Sell_orders = Strategy_sell_orders

(* Moved to Platform_accounting (milestone 2). *)
let price_key = Platform_accounting.price_key
let partition_persisted_sell_levels = Platform_accounting.partition_persisted_sell_levels
let price_within_tolerance = Platform_accounting.price_within_tolerance
let dedupe_persisted_sell_levels = Platform_accounting.dedupe_persisted_sell_levels

(** [persisted_rebuild_needed ~feed persisted] is true iff the [remaintain_expired_sells]
    rebuild would change [persisted] given [feed] (the scan's live open-sell store).

    It duplicates the rebuild's change condition exactly - no rung added, dropped,
    re-quantified, re-priced, or de-duplicated, and the list already price-descending with
    one rung per tolerance bucket - but without building the rebuilt list. The common
    cycle therefore skips the rebuild's two sorts, [List.map], and fold, which is the bulk
    of the sync stage's minor-word budget; a genuine change still takes the original path.

    Written with explicit recursion and index reads (no list conversion, no closures, no
    [Some] boxes) so the check itself is allocation-free. *)
let persisted_rebuild_needed ~(feed : Sell_orders.t) persisted =
  let flen = Sell_orders.length feed in
  let rec ordered has_prev prev_p = function
    | [] -> true
    | (p, _) :: rest ->
      let ok =
        (not has_prev)
        || (Float.compare prev_p p > 0 && not (price_within_tolerance ~reference:prev_p p))
      in
      ok && ordered true p rest
  in
  (* Max live qty whose price is within tolerance of [p]. Max is order-independent, so a
     right fold matches the original left fold. *)
  let rec live_qty p j =
    if j >= flen
    then 0.0
    else (
      let fp = Sell_orders.get_price feed j in
      let fq = Sell_orders.get_qty feed j in
      let acc = live_qty p (j + 1) in
      if fq > acc && price_within_tolerance ~reference:p fp then fq else acc)
  in
  let rec any_qty_changed = function
    | [] -> false
    | (p, q) :: rest ->
      let live = live_qty p 0 in
      if live > 0.0 && live <> q then true else any_qty_changed rest
  in
  let rec matches_persisted fp = function
    | [] -> false
    | (p, _) :: rest ->
      price_within_tolerance ~reference:p fp || matches_persisted fp rest
  in
  let rec any_adopted j =
    if j >= flen
    then false
    else (
      let fp = Sell_orders.get_price feed j in
      let fq = Sell_orders.get_qty feed j in
      if fq > 0.0 && not (matches_persisted fp persisted)
      then true
      else any_adopted (j + 1))
  in
  (not (ordered false 0.0 persisted)) || any_qty_changed persisted || any_adopted 0
;;

(** True when a sell amendment for the rung at [price] is still in flight. A
    cancel+replace venue removes the old order from the feed while its replacement is not
    listed yet; restoring the rung in that window races the replacement and the venue
    rejects the duplicate (HTTP 403 ["insufficient qty available"]). [pending_amend_*] is
    added at dispatch and retired by exactly one terminal event (ack, skip, or failure),
    so the cover closes with the amendment, not on a timer. Once acked, the replacement is
    pushed into [open_sell_orders] directly (see [handle_order_amended]). *)
let sell_amend_pending_at ~state price =
  List.exists
    (fun (id, side, amend_price, _ts) ->
      side = Sell
      && String.starts_with ~prefix:"pending_amend_" id
      && price_within_tolerance ~reference:price amend_price)
    state.pending_orders
;;

(** Reconciles the persisted-sell grid (Alpaca offline fill recovery). Computed once per
    execution and reused by the three persisted-sell branches. A rung whose amendment is
    in flight is treated as open: its absence from the feed is the amend's transient
    cancel, not a dropped level. *)
let reconcile_persisted_sell_levels ~state =
  let open_levels, missing_levels =
    partition_persisted_sell_levels
      state.persisted_sell_levels
      (Sell_orders.to_list state.open_sell_orders)
  in
  let covered, missing_levels =
    List.partition (fun (p, _) -> sell_amend_pending_at ~state p) missing_levels
  in
  open_levels @ covered, missing_levels
;;

(* Pure overlay constants and the freshness cutoff moved to Platform_accounting (milestone
   2). Aliased here so behavior is unchanged while the state-coupled overlays migrate
   next. *)
let sell_hold_netting_grace_s = Platform_accounting.sell_hold_netting_grace_s
let unreflected_cutoff ~balance_frame_at ~now ~base_balance_age =
  Platform_accounting.unreflected_cutoff ~balance_frame_at ~now ~base_balance_age
;;
let sweep_max_balance_age_s = Platform_accounting.sweep_max_balance_age_s
let ghost_buy_evict_ttl_s = Platform_accounting.ghost_buy_evict_ttl_s

(* Moved to Platform_accounting (milestone 2). Thin adapter keeps the grid's state field
   as the store; behavior is unchanged. *)
let unnetted_sell_hold ~state ~ecfg ~now ~base_balance_age =
  (* Pending buy credits can mask fills behind flat tradeable frames; pin holds so
     credits and holds cancel and neither lifts early. *)
  let has_pending_credits = state.buy_credits_since_balance <> [] in
  let allow_message_certify = (not state.balance_uses_gross) && not has_pending_credits in
  let balance_frame_at =
    if Float.is_finite state.balance_frame_at
    then Some state.balance_frame_at
    else None
  in
  let holds, amount =
    Platform_accounting.unnetted_sell_hold
      ~balance_frame_at
      ~pin_holds:has_pending_credits
      ~use_unnetted:ecfg.use_unnetted_sell_hold
      ~allow_message_certify
      ~holds:state.sell_holds_since_balance
      ~last_balance_delta:state.last_balance_delta
      ~now
      ~base_balance_age
  in
  state.sell_holds_since_balance <- holds;
  amount
;;

(* Moved to Platform_accounting (milestone 2). *)
let consume_sell_hold_netting ~state ~amount =
  state.sell_holds_since_balance
  <- Platform_accounting.consume_sell_hold_netting
       ~holds:state.sell_holds_since_balance
       ~amount
;;

(* Moved to Platform_accounting (milestone 2). *)
let arm_sell_hold ~state ~qty ~now =
  state.sell_holds_since_balance
  <- Platform_accounting.arm_sell_hold ~holds:state.sell_holds_since_balance ~qty ~now
;;

(** Kraken releases a filled sell's hold before its wallet total drops, so the composed
    tradeable figure rises by the sold base and the sell leg re-offers it each tick under
    capital_low. Hold that base like a placement hold until a balance drop or the grace
    retires it. *)
let arm_sell_fill_hold ~state ~(ecfg : Strategy_state.exchange_config) ~qty ~now =
  if qty > 1e-12
     && ecfg.use_unnetted_sell_hold
     && ecfg.balance_nets_open_order_holds
     && not ecfg.hold_netted_from_venue_state
  then arm_sell_hold ~state ~qty ~now
;;

(** Surfaces a sell-placement blocker at warn level. The same blocker re-fires every
    strategy tick (dust persisted level below the venue notional floor, a wiped position
    snapshot, a latched flag); deduplicated per reason with a 60s repeat window, and a
    reason change always logs immediately. [~kind] overrides the dedup key for reasons
    that interpolate tick-varying figures (a live ref price, a moving balance) so the
    window holds while the logged text keeps full detail. *)
let log_sell_block ?(kind = "") ~state ~now ~symbol reason =
  (* Dedup window: re-log only when the reason changes or 60s have passed. When [kind] is
     supplied the key is free, so the (allocating) [reason] closure is not called at all
     unless the line is actually emitted; otherwise it is built exactly once (the previous
     code built it a second time on every emitted line). *)
  let due = now -. state.last_sell_block_log_at >= 60.0 in
  if kind <> ""
  then (
    if kind <> state.last_sell_block_reason || due
    then (
      state.last_sell_block_reason <- kind;
      state.last_sell_block_log_at <- now;
      Logging.warn_f ~section "Sell placement blocked for %s: %s" symbol (reason ())))
  else (
    let key = reason () in
    if key <> state.last_sell_block_reason || due
    then (
      state.last_sell_block_reason <- key;
      state.last_sell_block_log_at <- now;
      Logging.warn_f ~section "Sell placement blocked for %s: %s" symbol key))
;;

(** Total base in the buy-credit overlay. *)
let buy_credit_total state =
  List.fold_left (fun acc (_, q) -> acc +. q) 0.0 state.buy_credits_since_balance
;;

(** Records a buy credit the venue snapshot does not include yet. The first outstanding
    credit anchors at the adopted figure; later credits stack for FIFO settlement. *)
let arm_buy_credit ~state ~qty ~now =
  if qty > 1e-12
  then (
    if state.buy_credits_since_balance = []
    then state.credit_anchor <- state.position_base;
    state.buy_credits_since_balance <- state.buy_credits_since_balance @ [ now, qty ])
;;

(** Retires credits FIFO against a real base movement (a venue snapshot reflecting the
    fill, or the base being sold). Returns the amount consumed. [credit_anchor] advances
    by the consumed qty so the remaining credits keep the correct settlement baseline. *)
let consume_buy_credits ~state ~qty =
  if qty <= 1e-12 || state.buy_credits_since_balance = []
  then 0.0
  else (
    let budget = ref qty in
    let rec go acc = function
      | [] -> List.rev acc
      | (ts, q) :: rest when !budget <= 1e-12 -> List.rev_append acc ((ts, q) :: rest)
      | (ts, q) :: rest ->
        let take = Float.min !budget q in
        budget := !budget -. take;
        state.credit_anchor <- state.credit_anchor +. take;
        let left = q -. take in
        if left > 1e-12 then List.rev_append acc ((ts, left) :: rest) else go acc rest
    in
    let before = buy_credit_total state in
    state.buy_credits_since_balance <- go [] state.buy_credits_since_balance;
    before -. buy_credit_total state)
;;

(** Retires the credits a venue snapshot proves it has incorporated: a snapshot at or
    above [credit_anchor] covers the credits up to the rise above that anchor. *)
let settle_buy_credits ~state ~snapshot =
  if state.buy_credits_since_balance <> []
  then (
    let rise = snapshot -. state.credit_anchor in
    if rise > 1e-12 then ignore (consume_buy_credits ~state ~qty:rise))
;;

(** Reconciles the position ledger to the venue balance feed.

    The venue figure is authoritative, but it is sampled and delivered independently of
    the execution feed, so arrival order is not fill order. Increases are adopted on every
    cycle; that recovers a lost or reordered update on the next tick. Decreases are
    adopted only for a new message: a lower figure is real (a sell, fees, or base moved to
    staking/earn). Buy credits are retired when a snapshot covers them
    ([settle_buy_credits]) or when the base is sold, not by age. *)
let adopt_venue_balance ~state ~snapshot ~allow_drop ~gross_rise =
  let current = state.position_base in
  if snapshot >= current
  then (
    let rise = snapshot -. current in
    (* Credits are base. On hold-netted venues a same-window sell hold can flatten the
       tradeable rise, so the gross rise is what covers them. *)
    let credit_rise = Float.max rise (Float.max 0.0 gross_rise) in
    let credited = consume_buy_credits ~state ~qty:credit_rise in
    let unexplained = Float.max 0.0 (credit_rise -. credited) in
    if unexplained > 1e-12
    then
      state.attributed_balance_increase
      <- Float.max 0.0 (state.attributed_balance_increase +. unexplained);
    state.position_base <- snapshot)
  else if allow_drop
  then (
    (* A lower tradeable figure is real: base sold, fees, or base moved to staking/earn.
       But a same-window buy fill can still sit under it - the venue subtracts the buy fee
       from the received base, so the figure falls by the fee while gross rose by the
       whole fill. Retire the credits that gross rise proves, or they stay outstanding
       forever and keep funding sells that dip into reserved_base. *)
    if gross_rise > 1e-12 then ignore (consume_buy_credits ~state ~qty:gross_rise);
    state.position_base <- snapshot)
  else settle_buy_credits ~state ~snapshot
;;

let reconcile_position
  ~state
  ~now
  ~base_balance_age
  ~asset_balance
  ~(local_ asset_gross : unit -> float option)
  =
  if not (Float.is_nan asset_balance)
  then (
    let venue_ts =
      match base_balance_age with
      | Some age -> now -. age
      | None -> now
    in
    (* A new message advanced the feed timestamp (preferred), or - when the feed exposes
       no freshness - changed the value. The epsilon absorbs the wall-clock jitter between
       capturing [now] and evaluating the age. *)
    let is_new_message =
      match base_balance_age with
      | Some _ -> venue_ts > state.position_venue_ts +. 0.001
      | None -> asset_balance <> state.last_seen_asset_balance
    in
    let predates_last_fill =
      (* Alpaca only: its balance timestamp is the positions request start, so it is
         comparable to the local fill clock. Other venues expose a venue-clock change time
         that can trail the local handler and would stall adoption if gated the same way. *)
      state.exchange_id = "alpaca"
      && state.position_initialized
      && state.last_base_fill_ts > 0.0
      && venue_ts <= state.last_base_fill_ts +. 0.001
    in
    if predates_last_fill
    then
      (* A sample requested before the last base fill can still report the pre-fill book,
         even though it was delivered after the fill. Adopting it resurrects base the fill
         already moved (a sell fill re-raises the ledger, and the next sell sizes into
         reserved_base). Keep the fill-aware ledger; the first post-fill sample adopts. *)
      ()
    else if (not state.position_initialized) || is_new_message
    then (
      (* The venue gross read (module lookup + two balance atomics) is paid only when a
         message is actually adopted, not every cycle. *)
      let asset_gross = asset_gross () in
      let was_initialized = state.position_initialized in
      (* Track how far the adopted figure moved since the last adoption. A positive move
         can already contain buy fills whose execution events have not arrived yet
         (executions and balances are independent feeds), so buy fills draw this down
         before entering the overlay - otherwise a balance message that arrives before its
         fill event is counted twice, once in [position_base] and once in the overlay, and
         a sell can size past the holdings. Deposits that arrive before their
         (nonexistent) fill merely under-credit, which is the safe direction; the
         value-based settle below re-adopts any venue figure the ledger falls behind. *)
      let delta = asset_balance -. state.position_base in
      if not was_initialized
      then (
        (* First message: there is no prior value to settle against. Drop credits this
           snapshot post-dates (generation time), then anchor the survivors at the seed. *)
        state.buy_credits_since_balance
        <- List.filter (fun (ts, _) -> ts >= venue_ts) state.buy_credits_since_balance;
        state.position_base <- asset_balance;
        state.credit_anchor <- state.position_base;
        state.attributed_balance_increase <- 0.0;
        state.last_balance_delta <- 0.0)
      else (
        (* Gross change of this message, when the venue exposes a gross total. [None] when
           no gross is available. *)
        let gross_delta =
          match asset_gross with
          | Some g when not (Float.is_nan state.position_gross) ->
            Some (g -. state.position_gross)
          | _ -> None
        in
        let gross_rise =
          match gross_delta with
          | Some d -> Float.max 0.0 d
          | None -> 0.0
        in
        (match gross_delta with
         | Some d_gross ->
           (* A genuine hold move is the gross/tradeable gap changing: an application
              (hold up) or a fill (hold down) both mean the venue has accounted for the
              committed base. Retire armed holds by that magnitude. A flat tradeable with
              a matching gross rise (buy fill + sell hold) therefore neither leaves the
              buy credit unabsorbed nor the sell hold netted. The rise itself is
              attributed by [adopt_venue_balance] below, which adds any increase not
              covered by pending buy credits to [attributed_balance_increase]. *)
           let d_hold = d_gross -. delta in
           if abs_float d_hold > 1e-12
           then consume_sell_hold_netting ~state ~amount:(abs_float d_hold)
         | None ->
           (* A tradeable DROP is the venue netting holds (or base leaving): retire the
              oldest outstanding sell holds by that amount. Buys only raise tradeable, so
              they never consume a hold. *)
           if delta < 0.0 then consume_sell_hold_netting ~state ~amount:(-.delta));
        (* Direction of this message, consumed by [unnetted_sell_hold]: only a flat/down
           move can have applied an outstanding sell hold. A buy-fill increase bumps the
           same per-asset freshness timestamp but nets no hold, so it must not retire the
           guard. *)
        state.last_balance_delta <- delta;
        adopt_venue_balance ~state ~snapshot:asset_balance ~allow_drop:true ~gross_rise);
      state.position_initialized <- true;
      (match asset_gross with
       | Some g ->
         state.position_gross <- g;
         state.balance_uses_gross <- true
       | None -> ());
      state.position_venue_ts <- venue_ts)
    else (
      (* No new timestamp: a venue figure above the whole ledger means an earlier adoption
         was lost or arrived stale. Adopt it; this branch only raises the ledger.

         Not when it predates the last base-reducing fill: it still reports the base that
         fill sold, and healing would resurrect it. *)
      let ledger = state.position_base +. buy_credit_total state in
      if asset_balance > ledger +. 1e-9 && venue_ts > state.last_base_fill_ts +. 0.001
      then (
        let healed = asset_balance -. ledger in
        if now -. state.last_balance_heal_log_at >= 10.0
        then (
          state.last_balance_heal_log_at <- now;
          Logging.warn_f
            ~section
            "Ledger corrected for %s: venue %.8f > tracked %.8f (+%.8f, credits %.8f)"
            state.duplicate_key_buy
            asset_balance
            ledger
            healed
            (buy_credit_total state));
        adopt_venue_balance
          ~state
          ~snapshot:asset_balance
          ~allow_drop:false
          ~gross_rise:0.0)
      else settle_buy_credits ~state ~snapshot:asset_balance))
;;

(* Moved to Platform_accounting (milestone 2). Thin adapter keeps the grid's state field
   as the store; behavior is unchanged. *)
(** Sum of buy-fill credits not yet reflected in the venue figure. Retired by value
    coverage or by a sale; see [settle_buy_credits]. *)
let unreflected_buy_credit ~state ~base_balance_age:_ ~now:_ = buy_credit_total state

(** Drains the resync request set during the cycle (ghost buy or dropped user frame). *)
let take_resync_request ~state =
  if state.needs_resync
  then (
    state.needs_resync <- false;
    true)
  else false
;;

(** Venue-authoritative immediately-sellable base for [asset], read straight from the
    venue module (Alpaca's [qty_available]: total minus base held by resting open orders).
    Returns NaN when the venue exposes no such figure or the lookup fails, so callers fall
    back to the local gross-minus-reconstructed-holds basis. Only Alpaca needs this today;
    the other venues' tradeable accessor is already hold-netted. *)
let venue_available_base ~(asset : trading_config) =
  if Exchange.Types.exchange_of_string asset.exchange <> Alpaca
  then Float.nan
  else (
    match get_exchange_module asset.exchange with
    | Some (module Ex : Exchange.S) ->
      (try Ex.get_available_balance_fast ~asset:asset.symbol () with
       | _ -> Float.nan)
    | None -> Float.nan)
;;

(** Gross per-asset base ([total] minus staked/delegated) for hold-netted venues that
    expose it, or [None] when unavailable. This is the basis the feed-lag overlays need to
    tell a buy fill (raises gross) apart from a sell hold (raises hold, not gross): the
    tradeable figure alone cannot, because a buy fill and a same-window sell hold cancel
    in it. Returns [None] on venues that do not net holds from their own state, and when
    the gross figure is missing/zero or inconsistent (below the reported tradeable), so
    callers fall back to the legacy net-delta reconciliation. *)
let venue_gross_base ~(hold_netted : bool) ~(asset : trading_config) ~spendable =
  if not hold_netted
  then None
  else (
    match get_exchange_module asset.exchange with
    | Some (module Ex : Exchange.S) ->
      (* Balance stores are keyed by base asset, but [asset.symbol] is the pair
         ("HYPE/USDC"). Reading the pair key resolves to an empty store and returns 0, so
         the gross basis was silently unavailable ([None]) on every slashed-pair venue -
         i.e. every Hyperliquid spot strategy, the venue this path exists for. Take the
         base asset before the lookup. Slash-less symbols ("SMH") pass through unchanged. *)
      let base_asset =
        match String.index_opt asset.symbol '/' with
        | Some i -> String.sub asset.symbol 0 i
        | None -> asset.symbol
      in
      let total =
        try Ex.get_total_balance ~asset:base_asset with
        | _ -> Float.nan
      in
      let staked =
        try Ex.get_staked_balance ~asset:base_asset with
        | _ -> Float.nan
      in
      if Float.is_nan total || Float.is_nan staked
      then None
      else (
        let gross = Float.max 0.0 (total -. staked) in
        if gross +. 1e-9 < spendable then None else Some gross)
    | None -> None)
;;

(** Trims persisted lots to the base the venue holds. Runs once, on the first balance
    adoption, when [position_base] is venue truth and [buy_lots] came from disk.

    Gross-holding venues only: Alpaca reports the whole position, so the lots and the skim
    reserve account for all of it. A hold-netted figure can be adopted as 0 before the
    venue's first snapshot, and trimming against that would erase real cost basis. *)
let reconcile_lots_to_inventory ~(asset : trading_config) ~state =
  if Exchange.Types.exchange_of_string asset.exchange = Alpaca
  then (
    (* [position_base] is gross, so it already includes base resting in sells. Credits are
       fills the venue has not adopted yet; staked base offsets the reserve. *)
    let reserved_tradeable =
      Float.max 0.0 (state.reserved_base -. Float.max 0.0 state.staked_base)
    in
    let sellable =
      Float.max 0.0 (state.position_base +. buy_credit_total state -. reserved_tradeable)
    in
    let lots, dropped =
      Dio_persistence.Base_accumulation_store.reconcile_lots
        ~sellable_base:sellable
        state.buy_lots
    in
    if dropped > 1e-12
    then (
      let before = List.length state.buy_lots in
      state.buy_lots <- lots;
      state.persistence_dirty <- true;
      Logging.warn_f
        ~section
        "Reconciled buy lots for %s: dropped %.8f base (%d -> %d lots) against \
         venue-held %.8f"
        asset.symbol
        dropped
        before
        (List.length lots)
        sellable))
;;

(** [reserved_base] only grows; if it claims more base than the account holds (a sell that
    offered a skimmed slice, a replay, a withdrawal) it blocks every sell. Clamp to the
    gross base held. A fresh venue reading only, with no un-adopted buy credit: on a fill
    tick the ledger legitimately reads below the reserve. *)
let max_reserved_reconcile_age_s = 30.0

let reconcile_reserved_base
  ~(state : strategy_state)
  ~symbol
  ~held_gross
  ~unreflected
  ~base_balance_age
  =
  let fresh =
    match base_balance_age with
    | Some age -> age >= 0.0 && age <= max_reserved_reconcile_age_s
    | None -> true
  in
  let staked = Float.max 0.0 state.staked_base in
  let reserved = Float.max 0.0 (state.reserved_base -. staked) in
  if fresh && Float.is_finite held_gross && held_gross >= 0.0 && unreflected <= 1e-12
  then (
    let tol = Float.max 1e-9 (held_gross *. 1e-6) in
    if reserved > held_gross +. tol
    then (
      let before = state.reserved_base in
      state.reserved_base <- held_gross +. staked;
      state.persistence_dirty <- true;
      Logging.warn_f
        ~section
        "Phantom reserve for %s: reserved_base %.8f exceeds the %.8f base held; clamped \
         (the reserve was claiming base the account no longer holds)"
        symbol
        before
        held_gross))
;;

(** Evaluates asset balance recovery and clears asset_low when available balance is
    restored. *)
let evaluate_asset_low_recovery
  ~state
  ~now
  ~base_balance_age
  ~ecfg
  ~(asset : trading_config)
  ~asset_balance
  ~price
  ~lot_qty:_
  ~unnetted_hold
  =
  if not (Float.is_nan asset_balance)
  then (
    let asset_gross () =
      venue_gross_base
        ~hold_netted:ecfg.hold_netted_from_venue_state
        ~asset
        ~spendable:asset_balance
    in
    let first_adoption = not state.position_initialized in
    reconcile_position ~state ~now ~base_balance_age ~asset_balance ~asset_gross;
    (* Load-time lot repair: the queue is trusted only until the venue's own holding can
       be compared against it. *)
    if first_adoption && state.base_accumulation_enabled
    then reconcile_lots_to_inventory ~asset ~state;
    let unreflected = unreflected_buy_credit ~state ~base_balance_age ~now in
    let asset_bal = state.position_base +. unreflected in
    let is_alpaca = Exchange.Types.exchange_of_string asset.exchange = Alpaca in
    let asset_available = venue_available_base ~asset in
    let committed_sell =
      if ecfg.use_reserved_base_guard
      then
        (* [asset_bal] is the gross ledger on non-Alpaca venues; the feed-collapsed
           commitment would make resting sells look free. *)
        Float.max (committed_sell_base state) (Sell_orders.sum_qty state.open_sell_orders)
      else 0.0
    in
    if (not first_adoption)
       && state.reserved_base
          > state.position_base +. committed_sell +. Float.max 0.0 state.staked_base
    then (
      let held_gross =
        match asset_gross () with
        | Some g -> g
        | None ->
          (* Hold-netted tradeable plus the base still held for resting sells. *)
          asset_bal +. committed_sell
      in
      reconcile_reserved_base
        ~state
        ~symbol:asset.symbol
        ~held_gross
        ~unreflected
        ~base_balance_age);
    (* Same sellable basis as the sell leg: the venue's available figure, buy credits it
       has not netted, the reserve (staked backs it first), and an un-netted sell hold.
       Alpaca's tradeable accessor is gross, so it uses [qty_available]; every other venue
       already reports the tradeable figure. *)
    let venue_free = if is_alpaca then asset_available else asset_balance in
    let reserved_tradeable =
      Float.max 0.0 (state.reserved_base -. Float.max 0.0 state.staked_base)
    in
    let ledger_basis =
      Float.max 0.0 (asset_bal -. reserved_tradeable -. committed_sell)
    in
    let available_asset =
      if Float.is_nan venue_free
      then ledger_basis
      else
        Float.min
          ledger_basis
          (Platform_accounting.sellable_available
             ~venue_available:venue_free
             ~unreflected_credit:unreflected
             ~reserved_base:state.reserved_base
             ~staked_base:state.staked_base
             ~unnetted_hold)
    in
    (* Clear on the venue minimum, not the full grid qty: the sell body clamps to free
       base, but a skim can leave less than one full order and would pin the latch. *)
    let min_order_size =
      if state.cached_qty_increment > 0.0 then state.cached_qty_increment else 1e-8
    in
    let min_notional =
      if state.cached_venue_min_notional > 0.0
      then state.cached_venue_min_notional
      else if is_alpaca
      then 1.0
      else 0.0
    in
    let base_floor =
      if ecfg.enforce_venue_min_qty
      then Float.max min_order_size state.cached_venue_min_qty
      else min_order_size
    in
    let min_placeable_base =
      if min_notional > 0.0 && Float.is_finite price && price > 0.0
      then Float.max base_floor (min_notional /. price)
      else base_floor
    in
    let asset_needed_fast = min_placeable_base in
    (* Compare the fill-aware ledger, not the raw venue snapshot. A just-filled buy raises
       [asset_bal] through the un-reflected credit before the balance feed nets it, and
       that fill is exactly the balance recovery this flag is waiting for. Testing the raw
       snapshot made the credit invisible, so a latched [asset_low] stayed set until the
       feed caught up (by then the credit had been consumed, and available could have
       re-crossed the threshold the other way). [last_seen_asset_balance] still tracks the
       raw snapshot for [reconcile_position], so the increase is measured against the
       venue's last confirmed figure and a still-pending credit keeps the flag clearable. *)
    let balance_actually_changed = asset_bal > state.last_seen_asset_balance in
    state.last_seen_asset_balance <- asset_balance;
    let is_sell_on_cooldown = Hashtbl.mem state.amend_cooldowns "place_Sell" in
    let should_clear =
      if ecfg.asset_low_requires_balance_change
      then available_asset >= asset_needed_fast && balance_actually_changed
      else available_asset >= asset_needed_fast && not is_sell_on_cooldown
    in
    if state.asset_low && should_clear
    then (
      state.asset_low <- false;
      state.inflight_sell <- false;
      state.resuming_after_balance_flag <- true;
      Hashtbl.remove state.amend_cooldowns "place_Sell";
      ignore (InFlightOrders.remove_in_flight_order state.duplicate_key_sell);
      Logging.info_f
        ~section
        "Asset balance restored for %s (have %.8f, reserved %.8f, locked_sells %.8f, \
         available %.8f, need %.8f) - resuming sell+buy placement"
        asset.symbol
        asset_bal
        state.reserved_base
        committed_sell
        available_asset
        asset_needed_fast))
;;

(** Repeat window for the latched-status line. *)
let capital_low_log_interval_s = 60.0

(** (venue raw quote, overlay reserved) for capital-low logs. *)
let capital_low_venue_figures ~(asset : trading_config) =
  ( venue_quote_balance ~exchange:asset.exchange ~symbol:asset.symbol
  , overlay_reserved_quote ~exchange:asset.exchange )
;;

(** Priority threshold and break-even for a capital-low log. [overlay_required] is the
    uncapped requirement: the pool is capped at free quote, so the visible reservation
    understates what must be released. [own_need]/[lot_qty] add the price at which the buy
    fits. Empty when the oracle has published no fresh plan. *)
let capital_resume_note
  ~(asset : trading_config)
  ~own_need
  ~lot_qty
  ~venue_quote
  ~overlay_reserved
  ~grid_reserved
  =
  match
    Strategy_capital_plan.resume ~exchange:asset.exchange ~symbol:asset.symbol ~own_need
  with
  | None -> ""
  | Some r ->
    let ahead =
      List.filter (fun (s : Strategy_capital_plan.slot) -> not s.resting_buy) r.ahead
      |> List.map (fun (s : Strategy_capital_plan.slot) ->
        Printf.sprintf "%s %.2f" s.symbol s.need_quote)
    in
    let composition =
      match ahead with
      | [] -> Printf.sprintf "this %.2f" own_need
      | l -> Printf.sprintf "%s + this %.2f" (String.concat " + " l) own_need
    in
    let overlay_required =
      Strategy_capital_plan.overlay_required ~exchange:asset.exchange
    in
    let absorbed =
      if Float.is_finite overlay_required && overlay_required > overlay_reserved
      then overlay_required
      else overlay_reserved
    in
    let break_even =
      if not (Float.is_finite venue_quote)
      then ""
      else (
        let venue_needed = r.threshold +. absorbed +. grid_reserved in
        let shortfall = venue_needed -. venue_quote in
        if shortfall <= 1e-9
        then ""
        else
          Printf.sprintf
            "; needs venue quote +%.2f (to %.2f; overlay absorbs %.2f)"
            shortfall
            venue_needed
            absorbed)
    in
    (* Cheaper asset, smaller lot cost; the overlay claim is spent first. *)
    let senior_need = r.threshold -. own_need in
    let price_note =
      if lot_qty <= 0.0 || not (Float.is_finite venue_quote)
      then ""
      else (
        let headroom = venue_quote -. absorbed -. grid_reserved -. senior_need in
        if headroom > 1e-9
        then Printf.sprintf "; or price <= %.6g" (headroom /. lot_qty)
        else "")
    in
    (* Requirement the pool may keep while still leaving this buy funded. Held against
       live marks of the other books, so an estimate. *)
    let release_note =
      let budget = venue_quote -. r.threshold -. grid_reserved in
      if (not (Float.is_finite budget)) || budget <= 0.0
      then ""
      else (
        match Strategy_capital_plan.overlay_release ~exchange:asset.exchange ~budget with
        | Some (release_coin, price) when Float.is_finite price && price > 0.0 ->
          Printf.sprintf "; or overlay short %s <= %.6g" release_coin price
        | _ -> "")
    in
    Printf.sprintf
      "; resume at %.2f free quote (priority %d/%d: %s%s%s%s)"
      r.threshold
      r.rank
      r.total
      composition
      break_even
      price_note
      release_note
;;

(** Evaluates capital (quote) balance recovery and clears capital_low flag. *)
let evaluate_capital_low_recovery
  ~state
  ~now
  ~(asset : trading_config)
  ~quote_balance
  ~current_price
  ~lot_qty
  =
  if not (Float.is_nan quote_balance)
  then (
    let quote_bal = quote_balance in
    let qty_f = lot_qty in
    let price_known = Float.is_finite current_price && current_price > 0.0 in
    let quote_needed_fast = if price_known then current_price *. qty_f else 0.0 in
    let total_reserved = get_total_reserved_quote state in
    let available_quote = quote_bal -. total_reserved in
    (* The overlay's own claim is added back: its release can land after this cycle, and
       the stand-in must not re-seed against a grid that is one release from trading. *)
    (* Missing price is not proof the parent is unfunded: keep the stand-in blocked until
       a known quote can actually price the next buy. *)
    let funded =
      (not price_known)
      || available_quote +. overlay_reserved_quote ~exchange:asset.exchange
         >= quote_needed_fast
    in
    (match state.funding_atomic with
     | Some atomic -> Strategy_capital_plan.publish_funded atomic funded
     | None ->
       let atomic =
         Strategy_capital_plan.funding_atomic
           ~exchange:asset.exchange
           ~symbol:asset.symbol
       in
       state.funding_atomic <- Some atomic;
       Strategy_capital_plan.publish_funded atomic funded);
    if state.capital_low && state.capital_low_at_balance < 0.0
    then state.capital_low_at_balance <- quote_bal;
    (* Recovery is affordability-based, matching the replay model (Grid_core clears once
       the quote can fund the next buy). Gating the clear on a balance increase latched
       the pause forever when a falling price made the same balance sufficient again, or
       when another asset's reclaim released reserved quote. The stamp below is for the
       log line only.

       A missing price cannot size the next buy, so it must not clear the latch: the
       requirement would be 0 and release the cooldown/guards even though no buy can
       place. *)
    if state.capital_low && ((not price_known) || available_quote < quote_needed_fast)
    then (
      if (* Long pause: per-cycle skip is debug; the latch warn may be stale. *)
         price_known && now -. state.capital_low_last_log_at >= capital_low_log_interval_s
      then (
        state.capital_low_last_log_at <- now;
        let venue_quote, overlay_reserved = capital_low_venue_figures ~asset in
        Logging.info_f
          ~section
          "Capital still low for %s (available %.2f, need %.2f%s; venue quote %.2f, \
           overlays reserved %.2f, grids reserved %.2f, at_balance %.2f) - buy placement \
           paused"
          asset.symbol
          available_quote
          quote_needed_fast
          (capital_resume_note
             ~asset
             ~own_need:quote_needed_fast
             ~lot_qty
             ~venue_quote
             ~overlay_reserved
             ~grid_reserved:total_reserved)
          venue_quote
          overlay_reserved
          total_reserved
          state.capital_low_at_balance))
    else if state.capital_low
    then (
      let was_at = state.capital_low_at_balance in
      state.capital_low <- false;
      state.capital_low_logged <- false;
      state.capital_low_at_balance <- 0.0;
      state.capital_low_last_log_at <- 0.0;
      state.resuming_after_balance_flag <- true;
      Hashtbl.remove state.amend_cooldowns "place_Buy";
      state.inflight_buy <- false;
      ignore (InFlightOrders.remove_in_flight_order state.duplicate_key_buy);
      let venue_quote, overlay_reserved = capital_low_venue_figures ~asset in
      Logging.info_f
        ~section
        "Capital restored for %s (available %.2f, need %.2f; venue quote %.2f, overlays \
         reserved %.2f, grids reserved %.2f, was_at %.2f) - resuming buy placement"
        asset.symbol
        available_quote
        quote_needed_fast
        venue_quote
        overlay_reserved
        total_reserved
        was_at
      (* Set from the live condition; an attempt-only latch stays stale when the oracle
         gates the buy before the grid attempts it. *))
    else if price_known
            && (not state.exposure_high)
            && available_quote < quote_needed_fast
    then (
      state.capital_low <- true;
      state.capital_low_logged <- true;
      state.capital_low_at_balance <- quote_bal;
      state.capital_low_last_log_at <- now;
      let venue_quote, overlay_reserved = capital_low_venue_figures ~asset in
      Logging.warn_f
        ~section
        "Capital low for %s (available %.2f, need %.2f%s; venue quote %.2f, overlays \
         reserved %.2f, grids reserved %.2f) - buy placement paused"
        asset.symbol
        available_quote
        quote_needed_fast
        (capital_resume_note
           ~asset
           ~own_need:quote_needed_fast
           ~lot_qty
           ~venue_quote
           ~overlay_reserved
           ~grid_reserved:total_reserved)
        venue_quote
        overlay_reserved
        total_reserved))
;;

(** Expires the placement/amend retry cooldowns (`place_Buy` / `place_Sell` / an order id)
    and ghost-order markers.

    Amendment success gating is event-driven ([InFlightAmendments]); the order-id keys
    here only hold back an amend whose failure left the order live at the venue, which
    emits no terminal event of its own. Pending tokens are not swept. A dispatched
    place/amend normally produces one terminal event (Ack/Failed,
    Amended/Amendment_skipped/Amendment_failed, or a recognized cancel) whose handler
    removes the token, flag, and registry entry, but delivery is best effort:
    [Strategy_events.enqueue_event] drops the event when its queue is full. An age-based
    sweep resolved state while the exchange could still be executing the request (Alpaca
    amends exceed 5s under SSL degradation), so a mid-flight cancel was no longer
    recognized as the amend's side effect and wrongly reset buy tracking. *)
let expire_amend_cooldowns ~state ~now ~(asset : trading_config) =
  if Hashtbl.length state.amend_cooldowns > 0
  then (
    let to_remove = ref [] in
    Hashtbl.iter
      (fun k v -> if now > v then to_remove := k :: !to_remove)
      state.amend_cooldowns;
    List.iter (Hashtbl.remove state.amend_cooldowns) !to_remove;
    if Hashtbl.length state.amend_cooldowns > 100
    then (
      Hashtbl.reset state.amend_cooldowns;
      Logging.warn_f
        ~section
        "amend_cooldowns exceeded 100 entries for %s, reset"
        asset.symbol))
;;

let evict_ghost_orders ~state ~now =
  if Hashtbl.length state.evicted_orders > 0
  then (
    let to_remove = ref [] in
    Hashtbl.iter
      (fun k (v, _side) -> if now > v then to_remove := k :: !to_remove)
      state.evicted_orders;
    List.iter (Hashtbl.remove state.evicted_orders) !to_remove)
;;

let cleanup_pending_and_cooldowns ~state ~now ~(asset : trading_config) =
  expire_amend_cooldowns ~state ~now ~asset;
  evict_ghost_orders ~state ~now
;;

(** True when [order_id] is known terminal to the strategy regardless of what the venue's
    open-order feed reports: evicted (a venue-terminal amend failure) or already filled
    ([processed_fills]). Such an id must never be adopted as the resting buy. *)
let is_terminal_order state order_id =
  Hashtbl.mem state.evicted_orders order_id || Hashtbl.mem state.processed_fills order_id
;;

(** Recompute the cached best buy from the persistent buy index. Called when the current
    best leaves, via a delta retraction or a terminal-order purge. *)
let recompute_cached_best_buy state =
  let best_id = ref "" in
  let best_p = Array.make 1 0.0 in
  let best_q = Array.make 1 0.0 in
  Hashtbl.iter
    (fun id (p, q) ->
      if p > best_p.(0)
      then (
        best_id := id;
        best_p.(0) <- p;
        best_q.(0) <- q))
    state.feed_buy_index;
  state.cached_best_buy_id <- !best_id;
  state.cached_best_buy_price <- best_p.(0);
  state.cached_best_buy_qty <- best_q.(0)
;;

(** Drop indexed buys the strategy already knows are terminal ([is_terminal_order]). The
    venue's REST snapshot and its trade stream are independent feeds, so a snapshot taken
    before a fill propagates can resurrect a filled order in the local open-order cache -
    and the generation-skip path republishes the cached best buy without rescanning.
    Without this purge the stale id is re-adopted as the resting buy and re-amended every
    cycle: a doomed venue-terminal amend whose failure re-evicts and clears tracking,
    forever, while the buy leg never places a replacement. O(open buys) per cycle. Returns
    the number purged. *)
let purge_terminal_feed_buys ~state =
  let to_drop =
    Hashtbl.fold
      (fun id (price, qty) acc ->
        if is_terminal_order state id then (id, price, qty) :: acc else acc)
      state.feed_buy_index
      []
  in
  if to_drop = []
  then 0
  else (
    let best_dropped = ref false in
    List.iter
      (fun (id, price, qty) ->
        Hashtbl.remove state.feed_buy_index id;
        state.cached_open_buy_count <- state.cached_open_buy_count - 1;
        state.cached_locked_in_buys <- state.cached_locked_in_buys -. (price *. qty);
        if state.cached_best_buy_id = id then best_dropped := true)
      to_drop;
    if !best_dropped then recompute_cached_best_buy state;
    List.length to_drop)
;;

(** Apply a drained per-order delta (venue change log) to the persistent feed indexes, the
    cached scan outputs ([cached_open_buy_count], [cached_locked_in_buys],
    [cached_feed_total], [cached_closest_sell_order], [cached_best_buy_*]),
    [cached_feed_sell_orders] and the sell-commitment ledger, in O(changes).

    This is the incremental replacement for the O(open-orders) [sync_open_orders] scan:
    the scan's per-order contribution (buy count/sum, sell list/total/closest, commitment
    upsert) is retracted and re-applied only for the ids the venue reported as changed.
    When the current top buy or closest sell leaves, the new extreme is recomputed from
    the corresponding index (O(index), but only on an extreme leaving - not per changed
    id). [changes] is [(id, snapshot option)] in chronological order ([None] = removed). *)
let apply_open_order_delta ~state ~now_time ~ecfg ~changes =
  let evicted_empty = Hashtbl.length state.evicted_orders = 0 in
  let sells_dirty = ref false in
  (* Set whenever a sell is retracted or added; resolved once after the whole delta by
     validating the cached closest against the final index (O(1)) and recomputing (O(n))
     only if it genuinely left. An amend that re-adds the closest at the same price - the
     common trailing case - therefore skips the scan entirely. *)
  let closest_dirty = ref false in
  let recompute_closest () =
    (* [float array] accumulator keeps this allocation-free; runs only when the closest
       sell genuinely leaves (see [closest_dirty] handling below). *)
    let best_id = ref "" in
    let best_p = Array.make 1 Float.infinity in
    Hashtbl.iter
      (fun id (p, _) ->
        if p < best_p.(0)
        then (
          best_id := id;
          best_p.(0) <- p))
      state.feed_sell_index;
    state.cached_closest_sell_order
    <- (if !best_id = "" then None else Some (!best_id, best_p.(0)))
  in
  let recompute_recent_amend () =
    let found = ref false in
    Hashtbl.iter
      (fun id _ -> if InFlightAmendments.is_amend_related id then found := true)
      state.feed_buy_index;
    state.cached_has_recent_amend_buy <- !found
  in
  List.iter
    (fun (oid, snap) ->
      (match Hashtbl.find_opt state.feed_buy_index oid with
       | Some (p, q) ->
         state.cached_open_buy_count <- state.cached_open_buy_count - 1;
         state.cached_locked_in_buys <- state.cached_locked_in_buys -. (p *. q);
         Hashtbl.remove state.feed_buy_index oid;
         if state.cached_best_buy_id = oid then recompute_cached_best_buy state;
         if state.cached_has_recent_amend_buy then recompute_recent_amend ()
       | None -> ());
      (match Hashtbl.find_opt state.feed_sell_index oid with
       | Some (_, q) ->
         state.cached_feed_total <- state.cached_feed_total -. q;
         ignore (Sell_orders.remove_by_id state.cached_feed_sell_orders oid);
         Hashtbl.remove state.feed_sell_index oid;
         sells_dirty := true;
         closest_dirty := true
       | None -> ());
      let is_our =
        match snap with
        | Some (_, _, _, userref) -> is_grid_order userref
        | None -> true
      in
      let keep =
        match snap with
        | Some (_, qty, _, _) ->
          qty > 0.0
          && is_our
          && (evicted_empty || not (Hashtbl.mem state.evicted_orders oid))
          && not (Hashtbl.mem state.processed_fills oid)
        | None -> false
      in
      if keep
      then (
        match snap with
        | Some (price_opt, qty, side_str, _) ->
          let price = Option.value price_opt ~default:0.0 in
          if side_str = "buy"
          then (
            Hashtbl.replace state.feed_buy_index oid (price, qty);
            state.cached_open_buy_count <- state.cached_open_buy_count + 1;
            state.cached_locked_in_buys <- state.cached_locked_in_buys +. (price *. qty);
            if price > state.cached_best_buy_price && price > 0.0
            then (
              state.cached_best_buy_id <- oid;
              state.cached_best_buy_price <- price;
              state.cached_best_buy_qty <- qty);
            if InFlightAmendments.is_amend_related oid
            then state.cached_has_recent_amend_buy <- true)
          else if side_str = "sell"
          then (
            add_tracked_order_id state oid;
            Hashtbl.replace state.feed_sell_index oid (price, qty);
            Sell_orders.push state.cached_feed_sell_orders oid price qty;
            state.cached_feed_total <- state.cached_feed_total +. qty;
            (match Hashtbl.find_opt state.sell_commitments oid with
             | Some c when c.sc_qty > qty +. 1e-12 ->
               (* A partial fill: the venue released the hold before the total caught up. *)
               arm_sell_fill_hold ~state ~ecfg ~qty:(c.sc_qty -. qty) ~now:now_time
             | _ -> ());
            upsert_sell_commitment ~state ~id:oid ~price ~qty ~seen:true ~acked:true;
            (* A newly-added sell at a price below the cached closest must become the
               cached closest immediately. The post-loop [valid] check only detects the
               cached closest LEAVING (or changing price); it does not see a new lower
               sell, so without this the buy leg keeps clamping against the stale higher
               sell and trails into the true closest sell's 2*gi zone. Mirrors the
               best-buy update on the buy-add branch above. *)
            (match state.cached_closest_sell_order with
             | Some (_, best) when price > 0.0 && price >= best -> ()
             | _ -> state.cached_closest_sell_order <- Some (oid, price));
            sells_dirty := true;
            closest_dirty := true)
        | None -> ())
      else (
        match Hashtbl.find_opt state.sell_commitments oid with
        | Some c when c.sc_seen || c.sc_acked ->
          (* A delta removal is not authoritative where the feed can omit a live sell for
             a cycle (Alpaca cancel+replace); keep it so the 2*gi clamp never vanishes. *)
          if ecfg.evict_unlisted_sells
          then (
            Hashtbl.remove state.sell_commitments oid;
            touch_commitments state)
          else (
            c.sc_listed <- false;
            state.sell_commitments_clean <- false)
        | _ -> ()))
    changes;
  (* Resolve the closest sell once, after every change is applied. The cached binding is
     validated against the final index in O(1); the O(n) rescan runs only when the closest
     genuinely left (an amend that re-adds it at the same price is the common case and
     keeps the binding valid). *)
  if !closest_dirty
  then (
    let valid =
      match state.cached_closest_sell_order with
      | Some (cid, cp) ->
        (match Hashtbl.find_opt state.feed_sell_index cid with
         | Some (fp, _) -> fp = cp
         | None -> false)
      | None -> false
    in
    if not valid then recompute_closest ());
  if !sells_dirty
  then (
    Sell_orders.blit ~src:state.cached_feed_sell_orders ~dst:state.open_sell_orders;
    state.sync_orders_seen <- List.length changes)
;;

(* [drain_open_order_changes] supplies the venue's per-order change log for the O(changes)
   incremental path; callers that have none pass [(fun ~symbol:_ -> [], true)] (or
   [Strategy_venue.no_open_order_changes]) to fall back to the full scan. *)
let sync_open_orders
  ~state
  ~now
  ~(asset : trading_config)
  ~bid_price:_
  ~lot_qty
  ~iter_open_orders
  ~get_open_orders_generation
  ~drain_open_order_changes
  ~ecfg
  =
  let now_time = now in
  let needs_sells_cleanup =
    let rec check_injected count = function
      | [] -> count > 20
      | (_, _, ts) :: rest ->
        if now_time -. ts >= 10.0 then true else check_injected (count + 1) rest
    in
    check_injected 0 state.recently_injected_sells
  in
  if needs_sells_cleanup
  then (
    state.recently_injected_sells
    <- List.filter (fun (_, _, ts) -> now_time -. ts < 10.0) state.recently_injected_sells;
    if List.length state.recently_injected_sells > 20
    then state.recently_injected_sells <- take 20 state.recently_injected_sells);
  (* Reconcile the persistent buy index against orders the strategy already knows are
     terminal before any cache-skip/delta publication. A venue snapshot can re-list a
     filled order, and the skip path republishes [cached_best_buy_id] without rescanning,
     so the purge must run every cycle, not only on a full scan. *)
  let purged = purge_terminal_feed_buys ~state in
  if purged > 0
  then
    Logging.debug_f
      ~section
      "Purged %d terminal buy order(s) still listed in the %s open-orders feed"
      purged
      asset.symbol;
  let s = state.sync_scratch in
  s.ss_best_buy_price <- 0.0;
  s.ss_best_buy_id <- "";
  s.ss_best_buy_qty <- 0.0;
  s.ss_open_buy_count <- 0;
  s.ss_has_recent_amend_buy <- false;
  s.ss_locked_in_buys <- 0.0;
  s.ss_locked_in_sells <- 0.0;
  s.ss_feed_total <- 0.0;
  s.ss_closest_sell_id <- "";
  s.ss_closest_sell_price <- nan;
  (* Rescan gate. The scan below is O(open orders) and dominated by string-keyed hashtable
     work; when the venue exposes an open-orders generation ([get_open_orders_generation])
     that has not moved since the last scan, reuse the last scan's outputs and skip the
     scan. This applies to every venue (including Alpaca/remaintain): an unchanged
     generation means the feed sells are identical, so the persisted-ladder rebuild below
     is a no-op and the ledger reconcile still runs. *)
  let generation = get_open_orders_generation () in
  (* Drain the venue's per-order change log (O(changes)). [has_changes] is true only when
     the venue reported mutations since the last drain; an overflow (or an unsupported
     venue, which returns [[], true]) forces the full scan. Draining on every cycle (even
     a skip) is deliberate: the feed appends to the log before it bumps the generation, so
     a mutation can be visible here while [generation] is unchanged - applying it now
     avoids losing it until the next publish. *)
  let changes, changes_overflow = drain_open_order_changes ~symbol:asset.symbol in
  let has_changes =
    match changes with
    | [] -> false
    | _ :: _ -> true
  in
  let generation_changed =
    (not state.open_orders_scan_valid)
    || generation < 0
    || state.open_orders_scan_generation <> generation
  in
  (* Alpaca has no WS open-order snapshot: generation stays -1 until its REST bootstrap
     lands, so an empty scan is not authoritative yet. *)
  let venue_ready = generation >= 0 in
  let can_skip = (not generation_changed) && not has_changes in
  (* A full snapshot was consulted this cycle (not a skip, not a delta-only pass). *)
  let full_scanned =
    (not can_skip) && not (state.feed_index_valid && not changes_overflow)
  in
  if can_skip
  then (
    Sell_orders.blit ~src:state.cached_feed_sell_orders ~dst:state.open_sell_orders;
    s.ss_open_buy_count <- state.cached_open_buy_count;
    s.ss_has_recent_amend_buy <- state.cached_has_recent_amend_buy;
    s.ss_locked_in_buys <- state.cached_locked_in_buys;
    (* Publish the cached best buy too: the adoption block below re-tracks a resting buy
       when tracking was cleared (cancel/amend clearance). Leaving these empty on a skip
       cycle meant a quiet symbol whose buy was untracked never got adopted - the buy leg
       then saw [open_buy_count > 0] with no [last_buy_order_id] and could neither amend
       nor replace it until the next order delta. *)
    s.ss_best_buy_id <- state.cached_best_buy_id;
    s.ss_best_buy_price <- state.cached_best_buy_price;
    s.ss_best_buy_qty <- state.cached_best_buy_qty;
    (match state.cached_closest_sell_order with
     | Some (id, p) ->
       s.ss_closest_sell_id <- id;
       s.ss_closest_sell_price <- p
     | None -> ());
    s.ss_feed_total <- state.cached_feed_total)
  else if state.feed_index_valid && not changes_overflow
  then (
    (* Incremental path: the persistent indexes are a complete snapshot and the venue gave
       us exactly the ids that moved, so apply O(changes) instead of rescanning every open
       order + walking every commitment. *)
    let t_scan_start = Monotonic_clock.now_ns () in
    if has_changes then apply_open_order_delta ~state ~now_time ~ecfg ~changes;
    state.time_sync_scan_ns <- Monotonic_clock.now_ns () - t_scan_start;
    s.ss_open_buy_count <- state.cached_open_buy_count;
    s.ss_has_recent_amend_buy <- state.cached_has_recent_amend_buy;
    s.ss_locked_in_buys <- state.cached_locked_in_buys;
    s.ss_best_buy_id <- state.cached_best_buy_id;
    s.ss_best_buy_price <- state.cached_best_buy_price;
    s.ss_best_buy_qty <- state.cached_best_buy_qty;
    s.ss_feed_total <- state.cached_feed_total;
    (match state.cached_closest_sell_order with
     | Some (id, p) ->
       s.ss_closest_sell_id <- id;
       s.ss_closest_sell_price <- p
     | None -> ());
    state.open_orders_scan_generation <- generation;
    state.open_orders_scan_valid <- venue_ready)
  else (
    (* Hot-path invariant (enforced): reaching the O(open-orders) scan means the
       persistent index was not a complete snapshot, which is only ever true before the
       first scan or after the venue's delta reported an overflow (clear/reconnect). A
       steady-state cycle must never get here - if it does, the delta/index contract has
       regressed and the cycle silently becomes O(n). *)
    assert ((not state.feed_index_valid) || changes_overflow);
    (* Mark every commitment "not listed" for this scan. The scan's
       [upsert_sell_commitment ~seen:true] flips it back on, and the reconcile below tests
       the flag instead of a separate [(string, unit)] membership table. That removes a
       whole hashtable plus a string-hash mem+replace per open sell and a string-hash
       lookup per ledger entry. The owning asset domain is the sole writer, so this is
       single-writer. O(ledger), no allocation. *)
    Hashtbl.iter (fun _ c -> c.sc_listed <- false) state.sell_commitments;
    (* A full scan rebuilds the commitment [sc_listed] flags and the persistent indexes
       from scratch, so the ledger is no longer known clean and the indexes are
       re-derived. *)
    state.sell_commitments_clean <- false;
    Hashtbl.reset state.feed_sell_index;
    Hashtbl.reset state.feed_buy_index;
    Sell_orders.clear state.open_sell_orders;
    state.sync_orders_seen <- 0;
    (* Loop-invariant: [evicted_orders] does not change during the scan. *)
    let evicted_empty = Hashtbl.length state.evicted_orders = 0 in
    let t_scan_start = Monotonic_clock.now_ns () in
    iter_open_orders (fun oid price qty side_str userref_opt ->
      state.sync_orders_seen <- state.sync_orders_seen + 1;
      let is_our_strategy = is_grid_order userref_opt in
      if qty > 0.0
         && is_our_strategy
         && (evicted_empty || not (Hashtbl.mem state.evicted_orders oid))
         && not (Hashtbl.mem state.processed_fills oid)
      then
        if side_str = "buy"
        then (
          s.ss_open_buy_count <- s.ss_open_buy_count + 1;
          s.ss_locked_in_buys <- s.ss_locked_in_buys +. (price *. qty);
          Hashtbl.replace state.feed_buy_index oid (price, qty);
          if price > s.ss_best_buy_price && price > 0.0
          then (
            s.ss_best_buy_price <- price;
            s.ss_best_buy_id <- oid;
            s.ss_best_buy_qty <- qty);
          if InFlightAmendments.is_amend_related oid
          then s.ss_has_recent_amend_buy <- true)
        else if side_str = "sell"
        then (
          add_tracked_order_id state oid;
          Sell_orders.push state.open_sell_orders oid price qty;
          Hashtbl.replace state.feed_sell_index oid (price, qty);
          (* A snapshot lists each order id at most once, so accumulate directly;
             [upsert_sell_commitment] flips [sc_listed] for the reconcile below. *)
          s.ss_feed_total <- s.ss_feed_total +. qty;
          (* A remaining-qty shrink between snapshots is a partial fill; hold the released
             base. *)
          (match Hashtbl.find_opt state.sell_commitments oid with
           | Some c when c.sc_qty > qty +. 1e-12 ->
             arm_sell_fill_hold ~state ~ecfg ~qty:(c.sc_qty -. qty) ~now:now_time
           | _ -> ());
          (* Refresh the in-flight ledger with the venue's live remaining qty; a sell
             adopted straight from the feed (no prior local arm) is entered here so it is
             reserved from now on. *)
          upsert_sell_commitment ~state ~id:oid ~price ~qty ~seen:true ~acked:true;
          if Float.is_nan s.ss_closest_sell_price || price < s.ss_closest_sell_price
          then (
            s.ss_closest_sell_id <- oid;
            s.ss_closest_sell_price <- price)));
    state.time_sync_scan_ns <- Monotonic_clock.now_ns () - t_scan_start;
    state.cached_feed_total <- s.ss_feed_total;
    state.cached_open_buy_count <- s.ss_open_buy_count;
    state.cached_has_recent_amend_buy <- s.ss_has_recent_amend_buy;
    state.cached_locked_in_buys <- s.ss_locked_in_buys;
    state.cached_closest_sell_order
    <- (if s.ss_closest_sell_id = ""
        then None
        else Some (s.ss_closest_sell_id, s.ss_closest_sell_price));
    (* Snapshot the feed sells for the generation-skip path. Kept for every venue: a
       remaintain venue skips on an unchanged generation just like the others, and the
       persisted rebuild reads [open_sell_orders] (blitted from here on a skip). *)
    Sell_orders.blit ~src:state.open_sell_orders ~dst:state.cached_feed_sell_orders;
    state.cached_best_buy_id <- s.ss_best_buy_id;
    state.cached_best_buy_price <- s.ss_best_buy_price;
    state.cached_best_buy_qty <- s.ss_best_buy_qty;
    state.feed_index_valid <- true;
    state.open_orders_scan_generation <- generation;
    state.open_orders_scan_valid <- venue_ready);
  (* Rebuild the persisted ladder from the feed deterministically: one rung per price
     (within the same tolerance the matcher uses), its qty the live order qty at that
     price; levels with no live order keep their recorded (missing) qty; feed prices
     absent from the ladder are adopted. The per-price qty is the MAX across order ids so
     an Alpaca amend (cancel+replace) window - which transiently lists the old id and its
     replacement at the same price - or a historical duplicate cannot flap the recorded
     qty. Replacing the old per-order 1-to-1 match/adopt is what removes the SMH/REMX
     "Updated ... -> ..." / "Adopted ..." churn: with two ids at one price the old code
     consumed the single level with the first id and re-adopted the second every scan.
     Runs on the incremental path too (the [remaintain_expired_sells] venue's ladder must
     track the feed's live prices between snapshots), hence outside the scan branches. *)
  if (not can_skip)
     && ecfg.remaintain_expired_sells
     && persisted_rebuild_needed ~feed:state.open_sell_orders state.persisted_sell_levels
  then (
    let feed = Sell_orders.to_list state.open_sell_orders in
    let live_qty_at p =
      List.fold_left
        (fun acc (_, fp, fq) ->
          if fq > acc && price_within_tolerance ~reference:p fp then fq else acc)
        0.0
        feed
    in
    let base =
      List.map
        (fun (p, recorded_q) ->
          let live_q = live_qty_at p in
          if live_q > 0.0 then p, live_q else p, recorded_q)
        (dedupe_persisted_sell_levels state.persisted_sell_levels)
    in
    (* Adopt feed orders whose price is not already represented, deduped within tolerance
       by the running accumulated list. *)
    let rebuilt_rev =
      List.fold_left
        (fun acc (_, fp, fq) ->
          if fq > 0.0
             && not
                  (List.exists (fun (p, _) -> price_within_tolerance ~reference:p fp) acc)
          then (fp, fq) :: acc
          else acc)
        (List.rev base)
        feed
    in
    let rebuilt = List.sort (fun (p1, _) (p2, _) -> Float.compare p2 p1) rebuilt_rev in
    if rebuilt <> state.persisted_sell_levels
    then (
      state.persisted_sell_levels <- rebuilt;
      state.persistence_dirty <- true;
      Logging.debug_f
        ~section
        "Persisted sell ladder for %s rebuilt from feed: %d level(s)"
        asset.symbol
        (List.length rebuilt)));
  let t_rec_start = Monotonic_clock.now_ns () in
  (* Reconcile the in-flight sell ledger with this scan's feed. The feed refreshes an
     order's remaining qty while it lists it. What an absence means is venue-specific (see
     [hold_netted_from_venue_state]):
     - Venues whose balance nets holds from their own state (Hyperliquid): the feed is
       authoritative and independent of hold netting, so an acked/seen order absent from
       the feed has truly left the book (fill / cancel / amend-away) and is dropped.
       Keeping it would strand a phantom sell and double-subtract base the venue already
       excludes.
     - Venues deriving holds from the same feed (Kraken): an acked/seen order absent from
       the feed stays reserved until its terminal event, so a truncated snapshot/reconnect
       cannot silently free live base. An order never listed and never acked is kept only
       within the dispatch window (a lost placement). Local-only commitments are merged
       back into [open_sell_orders] so the buy leg's wash-trade and 2*gi clamps still see
       them. [s.ss_locked_in_sells] is then the ledger total. *)
  (* A cache-hit cycle whose ledger is fully feed-listed has nothing to reconcile:
     [open_sell_orders] was just blitted from the cache (the feed's sells) and every
     commitment is listed, so no local-only entry is missing and none is stale. Skip the
     O(commitments) walk entirely. Otherwise one walk pushes unlisted local-only
     commitments back into [open_sell_orders] (so the buy leg's wash-trade / 2*gi clamps
     still see them) and drops commitments that aged out of the dispatch window. A
     seen/acked sell is never dropped here: a missing snapshot is not a terminal event,
     and Alpaca can omit a live sell for a cycle. *)
  if state.sell_commitments_clean
  then ()
  else (
    let any_unlisted = ref false in
    let to_remove = ref [] in
    Hashtbl.iter
      (fun id c ->
        if c.sc_listed
        then
          (* [upsert_sell_commitment] already wrote the feed's live price/qty onto this
             commitment during the scan, so the stored values are the feed values. *)
          ()
        else (
          any_unlisted := true;
          if c.sc_seen || c.sc_acked
          then
            if ecfg.evict_unlisted_sells
            then to_remove := id :: !to_remove
            else (
              if full_scanned then c.sc_unlisted_scans <- c.sc_unlisted_scans + 1;
              if c.sc_unlisted_scans > unlisted_sell_scan_limit
              then to_remove := id :: !to_remove
              else if not (Sell_orders.exists_id state.open_sell_orders id)
              then Sell_orders.push state.open_sell_orders id c.sc_price c.sc_qty)
          else if now_time -. c.sc_armed <= sell_commitment_in_flight_timeout_s
          then (
            if not (Sell_orders.exists_id state.open_sell_orders id)
            then Sell_orders.push state.open_sell_orders id c.sc_price c.sc_qty)
          else to_remove := id :: !to_remove))
      state.sell_commitments;
    List.iter (Hashtbl.remove state.sell_commitments) !to_remove;
    if !to_remove <> [] then state.sell_commitments_gen <- state.sell_commitments_gen + 1;
    state.sell_commitments_clean <- not !any_unlisted);
  state.time_sync_rec_ns <- Monotonic_clock.now_ns () - t_rec_start;
  state.feed_locked_sell_base <- s.ss_feed_total;
  s.ss_locked_in_sells <- committed_sell_base state;
  let is_amend_active =
    state.inflight_amend_buy
    || InFlightOrders.is_in_flight state.duplicate_key_buy
    ||
    match state.last_buy_order_id with
    | Some oid -> InFlightAmendments.is_amend_related oid
    | None -> false
  in
  (* Ghost-buy grace predicate moved to Platform_accounting (milestone 2). A freshly acked
     buy is not listed by the open-orders feed yet; after the grace, a buy still absent
     with no terminal event is recovered. *)
  if Platform_accounting.is_ghost_buy
       ~open_buy_count:s.ss_open_buy_count
       ~inflight_cancel_buy:state.inflight_cancel_buy
       ~inflight_buy:state.inflight_buy
       ~is_amend_active
       ~now:now_time
       ~last_buy_ack_ts:state.last_buy_ack_ts
  then (
    if Option.is_some state.last_buy_order_id || Option.is_some state.last_buy_order_price
    then (
      let oid = Option.value state.last_buy_order_id ~default:"none" in
      let p = Option.value state.last_buy_order_price ~default:0.0 in
      (* A feed that re-lists an order it just dropped re-adopts the same id on the next
         cycle, so this purge repeats: the strategy believes a buy rests (places no
         replacement; the dashboard row is a phantom) while every purge requests another
         user-state resync - and the resync is what re-lists the order. The same id
         ghosted twice is the signature of that flap. Evict it, which removes it from both
         the scan and the adoption path, and stop requesting resyncs that only bring it
         back. *)
      let repeat =
        (not (String.equal oid "none")) && String.equal oid state.last_ghost_buy_id
      in
      Logging.warn_f
        ~section
        "GHOST_BUY_DETECTED [%s] order %s @ %.2f in memory, but not in open orders feed. \
         Clearing."
        asset.symbol
        oid
        p;
      state.last_ghost_buy_id <- oid;
      state.last_buy_order_id <- None;
      state.last_buy_order_price <- None;
      set_asset_reserved_quote state 0.0;
      if repeat
      then
        Hashtbl.replace state.evicted_orders oid (now_time +. ghost_buy_evict_ttl_s, Buy)
      else
        (* A ghost is an absence, not a fill: resync, and let the outcome arm the sell. *)
        state.needs_resync <- true))
  else if (not state.inflight_cancel_buy)
          && (not state.inflight_buy)
          && not state.inflight_amend_buy
  then
    if s.ss_best_buy_id <> ""
    then (
      let best_order_id = s.ss_best_buy_id in
      let best_price = s.ss_best_buy_price in
      let recent_amend = InFlightAmendments.is_amend_related best_order_id in
      (* Defense-in-depth: the purge above should already have dropped any terminal id
         from the index/cache, but never adopt one even if a future path republishes it -
         the adopt -> doomed amend -> evict loop is what wedged the symbol. *)
      if (not recent_amend) && not (is_terminal_order state best_order_id)
      then (
        add_tracked_order_id state best_order_id;
        state.last_buy_order_price <- Some best_price;
        state.last_buy_order_id <- Some best_order_id;
        state.tif_recovery_pending <- false;
        let live_qty =
          if s.ss_best_buy_qty > 0.0 then s.ss_best_buy_qty else lot_qty
        in
        set_asset_reserved_quote state (best_price *. live_qty)));
  (* Split the persisted ladder into open/missing by whether a live order rests at each
     rung's price (within the matcher tolerance). The rebuild above already collapsed the
     list to one entry per price, so a membership partition is exact (no per-price count
     drain). Only the [remaintain_expired_sells] (Alpaca GTC) reconcile
     ([evaluate_sell_leg]) reads it, so other venues skip the O(m) work. *)
  let open_persisted_levels, missing_persisted_levels =
    if ecfg.remaintain_expired_sells && state.persisted_sell_levels <> []
    then (
      (* Index walk (no per-rung closure/predicate allocation). O(m) per rung is fine: m
         is the open-order count and this is the remaintain path only. *)
      let feedm = state.open_sell_orders in
      let flen = Sell_orders.length feedm in
      let feed_open p =
        let rec go j =
          if j >= flen
          then false
          else if price_within_tolerance ~reference:p (Sell_orders.get_price feedm j)
          then true
          else go (j + 1)
        in
        (* An amending rung is transiently absent from the feed. Treat it as open so the
           restore path does not race the replacement (venue 403). *)
        go 0 || sell_amend_pending_at ~state p
      in
      let missing_acc = ref [] in
      List.iter
        (fun ((p, _) as level) ->
          if not (feed_open p) then missing_acc := level :: !missing_acc)
        state.persisted_sell_levels;
      (* All rungs open (the common steady state): reuse the persisted list by pointer so
         the sell leg's [open_levels @ ...] and its dedupe stay allocation-free. Only a
         genuinely missing rung forces a fresh split. *)
      if !missing_acc = []
      then state.persisted_sell_levels, []
      else (
        let open_acc = ref [] in
        List.iter
          (fun ((p, _) as level) -> if feed_open p then open_acc := level :: !open_acc)
          state.persisted_sell_levels;
        List.rev !open_acc, List.rev !missing_acc))
    else [], []
  in
  ( s.ss_open_buy_count
  , s.ss_has_recent_amend_buy
  , s.ss_locked_in_buys
  , s.ss_locked_in_sells
  , (if s.ss_closest_sell_id = ""
     then None
     else Some (s.ss_closest_sell_id, s.ss_closest_sell_price))
  , open_persisted_levels
  , missing_persisted_levels )
;;

let compute_buy_ref_price ~bid_price ~ask_price =
  if bid_price > 0.0 then bid_price else ask_price
;;
