(* Strategy-agnostic per-symbol state: core types and the state registry. *)

let section = "jacobs_ladder"

open Strategy_common
module Exchange = Dio_exchange.Exchange_intf

(** Returns the first [n] elements of a list. Tail-recursive. *)
let take n lst =
  let rec aux acc n = function
    | [] -> List.rev acc
    | _ when n <= 0 -> List.rev acc
    | x :: xs -> aux (x :: acc) (n - 1) xs
  in
  aux [] n lst
;;

(** Case-sensitive substring search. Returns true if [s] contains [fragment]. *)
let contains_fragment s fragment =
  let sl = String.length s
  and fl = String.length fragment in
  let rec loop i = i + fl <= sl && (String.sub s i fl = fragment || loop (i + 1)) in
  loop 0
;;

(** Exchange-specific behavioral configuration. *)
type exchange_config =
  { time_in_force : string (** TIF value for limit orders ("Alo" or "GTC") *)
  ; track_pending_sells : bool (** Add sell orders to pending_orders tracking *)
  ; use_accumulation_sells : bool (** Enable profit-gated accumulation sell path *)
  ; sell_uses_mult : bool
  (** Size each sell at [qty * sell_mult], retaining the [(1 - sell_mult)] slice in the
      order itself. Kept for venues whose lot size and grid interval make the retained
      slice a tradeable quantity. *)
  ; sell_failure_sets_asset_low : bool
  (** Set asset_low on sell insufficient-balance rejection *)
  ; use_reserved_base_guard : bool
  (** Check reserved_base + locked_in_sells before selling *)
  ; enforce_venue_min_qty : bool
  (** True when the venue rejects an order below its advertised base-quantity minimum
      (Kraken). Notional-floor venues (Hyperliquid/Alpaca) keep their quote floor only. *)
  ; use_unnetted_sell_hold : bool
  (** Arm/consume the placed-sell hold overlay so a sell never sizes against base
      committed to a resting sell whose venue hold the balance feed has not netted.
      Per-venue opt-in: only venues whose tradeable figure (total - open-order hold)
      trails a placement need it. *)
  ; balance_nets_open_order_holds : bool
  (** true: the venue's reported holding already excludes base committed to open sell
      orders (netted at ingestion, or derived on read from the same open-order source as
      the in-flight ledger). Sellable then subtracts only the ledger's un-netted excess
      [max 0 (ledger_total - feed_total)], so a feed that drops a live order cannot free
      that base. false: the venue reports the gross holding and the full ledger total is
      subtracted. *)
  ; hold_netted_from_venue_state : bool
  (** true: the venue nets open-order holds from its own state (e.g. Hyperliquid's
      spotState [hold]), independent of our executions feed. The venue's tradeable figure
      is then authoritative even when our feed drops a live order, so the ledger's
      [ledger_total - feed_total] excess must not be subtracted again; only the short
      [unnetted_hold] dispatch overlay is. false: holds derive from the same open-order
      feed the ledger tracks (e.g. Kraken), so the excess is the gap compensation and is
      subtracted. *)
  ; evict_unlisted_sells : bool
  (** true: drop a sell commitment the open-order feed no longer lists. Only venue state
      that is authoritative on every scan (Hyperliquid's own hold ledger) qualifies.
      false: keep it until a terminal fill/cancel event; Alpaca's cancel+replace and REST
      resync can omit a live sell for a cycle, and dropping it removes the buy leg's 2*gi
      clamp, letting the buy amend into the sell zone and back out. *)
  ; asset_low_requires_balance_change : bool
  (** true: clear asset_low only on balance increase *)
  ; merge_preserved_sells : bool
  (** Merge recently_injected_sells into open_sell_orders *)
  ; check_stale_balance : bool
  (** Block strategy execution when balance data is missing *)
  ; remaintain_expired_sells : bool
  (** Re-submit missing sell grid levels (Alpaca GTC maintenance) *)
  }

(** How long a dispatched sell with no venue confirmation is kept as committed base. Owned
    here so [next_deadline] and the ledger cannot disagree. Applies only to a never-acked,
    never-seen (lost) dispatch; an acked order is kept until its terminal event. *)
let sell_commitment_timeout_s = 120.0

(** TIF-recovery window: a buy killed by the venue keeps retrying for this long. Owned
    here so the gate, the expiry and [next_deadline] share one value. *)
let tif_recovery_window_s = 900.0

(** Per-asset trading configuration. *)
type trading_config =
  { exchange : string
  ; symbol : string
  ; qty : string
  ; grid_interval : float
  ; sell_mult : string
  ; strategy : string
  ; maker_fee : float option
  ; taker_fee : float option
  ; accumulation_buffer : float
  ; base_accumulation : bool (** opt-in to base-accumulation persistence *)
  ; sell_levels_persistence : bool (** opt-in to pending-sell-level persistence *)
  }

(** One in-flight sell's share of the committed-base ledger. Mutable so the per-scan feed
    refresh ([upsert_sell_commitment]) updates price/qty/flags in place instead of
    allocating on every fill; only a first sighting allocates. Only the symbol's asset
    domain mutates it. *)
type sell_commitment =
  { mutable sc_price : float
  ; mutable sc_qty : float
  ; mutable sc_seen : bool
  ; mutable sc_acked : bool
  ; mutable sc_listed : bool
  ; mutable sc_unlisted_scans : int
  (** Consecutive snapshots this order was missing from. Bounds how long a seen/acked sell
      stays committed when the feed can omit a live order. *)
  ; sc_armed : float
  }

(** Reusable accumulation scratch for [sync_open_orders]. The owning asset domain is the
    sole user, so one record per symbol replaces nine refs allocated every cycle. *)
type sync_scratch =
  { mutable ss_best_buy_price : float
  ; mutable ss_best_buy_id : string
  ; mutable ss_best_buy_qty : float
  ; mutable ss_open_buy_count : int
  ; mutable ss_has_recent_amend_buy : bool
  ; mutable ss_locked_in_buys : float
  ; mutable ss_locked_in_sells : float
  ; mutable ss_feed_total : float
  ; mutable ss_closest_sell_id : string
  ; mutable ss_closest_sell_price : float
  }

(** Mutable per-symbol strategy state. *)
type strategy_state =
  { mutable last_buy_order_price : float option
  ; mutable last_buy_order_id : string option
  ; mutable buy_clamp : float option
      (* Price of the sell whose 2*gi floor the resting buy is parked at. Dropped by a buy
         placement, that sell's terminal event, or a moved clamp. *)
  ; mutable open_sell_orders : Strategy_sell_orders.t (* (order_id, price, qty) *)
  ; mutable persisted_sell_levels : (float * float) list
      (* (target_price, qty) stack for Alpaca GTC *)
  ; mutable recently_injected_sells : (string * float * float) list
      (* (order_id, price, timestamp) *)
  ; sell_commitments : (string, sell_commitment) Hashtbl.t
      (* (order_id -> committed-base entry). Authoritative in-flight sell ledger: every
         dispatched sell is recorded here the instant it is pushed (keyed by the temporary
         pending_sell_ id), rekeyed to the venue id on ack/amend (sc_acked := true),
         updated to the venue's remaining qty while the open-order feed lists it (sc_seen
         := true), and removed only on a terminal event (fill/cancel/reject/fail). The one
         source of "base committed to a sell" subtracted by every venue's sellable-base
         formula; a feed that drops a live resting sell (reconnect/truncation) cannot make
         that base look free. An order never seen in the feed is expired by the dispatch
         window only if also never acked; an acked order is real base held by the venue
         and is kept until its terminal event. *)
  ; mutable feed_locked_sell_base : float
      (* Total base the venue's own open-order feed reported committed to sells on the
         last [sync_open_orders] scan (0.0 before the first scan). Compared against the
         ledger total to derive the un-netted excess on net-balance venues. *)
  ; mutable pending_orders : (string * order_side * float * float) list
      (* (order_id, side, price, timestamp) *)
  ; mutable last_cycle : int
  ; mutable last_order_time : float (* Unix timestamp of most recent order submission *)
  ; mutable last_buy_ack_ts : float
      (* Unix timestamp of the most recent BUY placement acknowledgment. A freshly acked
         buy is not listed by the venue's open-orders feed for a short window; without
         this grace [sync_open_orders] mistook the lag for a vanished order, purged the
         buy ("GHOST_BUY_DETECTED"), and re-placed it, churning the grid. Ghost recovery
         is suppressed only within [buy_ack_ghost_grace_s] of this stamp, so a buy that
         genuinely leaves the book later is still recovered promptly. Stays 0.0 for buys
         adopted from the feed (never acked locally). *)
  ; mutable last_ghost_buy_id : string
      (* Order id most recently purged as a ghost buy ("" = none). A venue feed that
         re-lists an order it just dropped makes the adoption path re-track the same id,
         so the next scan purges it again: the grid alternates between "a buy rests" (no
         replacement placed, phantom row in the dashboard) and "it vanished", while every
         purge requests another user-state resync - the resync is what re-lists it. The
         same id ghosted twice is the signature of that flap: the id is then evicted (see
         [evicted_orders]) so both the scan and the adoption path ignore it, and no
         further resync is requested. A genuine one-off feed lag (an adopted buy has no
         ack grace) is still recovered on the first purge and can be re-adopted normally. *)
  ; mutable inflight_cancel_buy : bool
      (* true while buy cancel is pending confirmation via order channel *)
  ; mutable inflight_amend_buy : bool
      (* true while buy amend is in-flight; gates duplicate-buy cancel during
         inject/remove window *)
  ; mutable amend_cooldowns : (string, float) Hashtbl.t
      (* key -> expiry Unix timestamp. Holds the placement backoff keys (`place_Buy` /
         `place_Sell`) only; amendment gating lives in the event-driven
         [InFlightAmendments] registry. *)
  ; mutable last_cleanup_time : float
  ; mutable inflight_buy : bool (* true while buy Place is pending ack or reject *)
  ; mutable inflight_sell : bool (* true while sell Place is pending ack or reject *)
  ; mutable evicted_orders : (string, float * order_side) Hashtbl.t
      (* order_id -> (expiry_ts, side); blocks rebuilt orders. The side is recorded so the
         fresh-buy wash-trade guard can count only evicted *sells*: a buy eviction is a
         venue-confirmed terminal buy (filled/canceled) and must not block a replacement
         buy. *)
  ; mutable asset_low : bool
      (* set when asset balance is insufficient for next sell; pauses sell and buy *)
  ; mutable last_sell_block_reason : string
      (* Last sell-placement blocker surfaced at warn level; dedup key for the repeat
         window so per-tick evaluations cannot spam the log *)
  ; mutable last_sell_block_log_at : float
      (* unix time of the last deduplicated sell-block log entry *)
  ; mutable capital_low : bool
      (* set when quote balance is insufficient for next buy; pauses strategy *)
  ; mutable exposure_high : bool
      (* set when the optional max_exposure cap is reached; pauses new buys. Derivable
         from live valuation every cycle, never persisted, and independent of
         [capital_low]. *)
  ; mutable exposure_breach_known : bool
      (* [true] only when [exposure_high] is an actual cap breach on a known valuation,
         not the fail-closed pause for a missing price or unready exposure snapshot. *)
  ; mutable capital_low_logged : bool (* suppresses repeated capital-low log warnings *)
  ; mutable capital_low_at_balance : float
      (* quote_bal snapshot when capital_low was set (log context only). Created at 0.0;
         setters write -1.0 to mark it unstamped, and the next balance pass fills in the
         quote balance. Recovery is affordability-based: the flag clears once available
         quote covers the next buy (a price drop or released reservation counts, no
         balance increase required). *)
  ; mutable capital_low_last_log_at : float
      (* unix time of the last latched-status log; re-emitted every
         [capital_low_log_interval_s]. *)
  ; mutable last_buy_attempted_insufficient : bool
      (* true for the one cycle where a buy was placed despite a known local balance
         shortfall (stale balance snapshot): the resulting rejection is foreordained, so
         it must not latch capital_low again; the fresh balance on the next store update
         governs. Cleared when a buy is placed against sufficient balance or the order
         acks/fills. *)
  ; mutable sell_holds_since_balance : (float * float) list
      (* (placed_at, qty) of sell placements whose venue-side hold may not yet be
         reflected in the balance feed, oldest first. Applies to every accumulation venue:
         the tradeable figure (total - open-order hold) trails a placement, so
         [asset_balance] still counts just-sold base as free and a second trigger could
         size its sell against an overstated available and dip into reserved_base. Release
         is by consumption: each observed tradeable drop retires the oldest hold(s) FIFO,
         so an older hold cannot release a newer one early and over-offer a full lot. The
         grace bounds a dead feed. *)
  ; mutable resuming_after_balance_flag : bool
      (* true for one cycle after asset_low/capital_low clears; re-gates new sells on
         accumulation_buffer *)
  ; mutable just_filled_buy : bool
      (* true when a buy has filled: the sell for the completed buy is owed
         (retry-until-placed) until it is placed or verified nothing-to-sell. Also armed
         on a buy placement whose sell could not be placed, so the non-accrued inventory
         is sold once the transient blocker clears. *)
  ; mutable just_filled_buy_at : float
      (* Wall clock when [just_filled_buy] was armed; bounds the retry window so a
         permanently unplaceable rung (dust) is not retried forever. *)
  ; mutable buy_rung_owed : bool
      (* true until the rung of the last buy fill is replaced: the next buy must rest at
         least one grid interval below the fill. A frozen or wide book otherwise re-arms
         the same price and fills one rung until the exposure cap. *)
  ; mutable force_buy_reanchor : bool
      (* true when the sizing source (capital oracle) materialized the strategy or
         published a changed grid_interval: the buy-trailing leg rechecks the resting buy
         against ladder constraints. It amends DOWN only when the resting price violates
         one: it sits in the restricted zone below the closest resting sell (above sell -
         2*gi of the sell); a price within one grid interval of the reference is left
         alone (no sell within 2*gi = nothing to correct). Upward movement is normal
         trailing. Set by the domain worker on sizing change; cleared by the strategy once
         the resting price satisfies the constraints. *)
  ; mutable reserved_quote : float
      (* quote amount reserved by current open buy for this symbol *)
  ; mutable tif_recovery_pending : bool
      (* true when a TIF/ALO/post-only reject (or any terminal placement loss) killed the
         strategy's buy while it had one approved and resting. The buy leg must re-attempt
         (repriced, after the normal 2s cooldown) even while the capital oracle is
         INACTIVE: the oracle halt blocks new capital commitments, but the killed buy was
         already-approved sizing, and after a price drop re-placing it at the lower price
         strictly improves survival margin. Leaving the asset buyless while inactive (the
         [oracle_halted] "no open buy" rule) is the failure mode this latch prevents. Set
         by the TIF terminal paths in the event handlers (each failed re-attempt re-arms);
         cleared on buy ack/adoption (a resting buy exists again) and on a buy fill. *)
  ; mutable tif_recovery_since : float
      (* unix time the latch was last armed; the window expires 900s after the last armed
         kill (each failed re-attempt re-arms and refreshes it by design, so a violent
         move keeps retrying while the venue rejects). The expiry prevents a latch armed
         by a stray event from pinning buys through a genuine, persistent capital-survival
         halt once the kill events stop. *)
  ; mutable accumulated_profit : float
      (* realized PnL from buy/sell cycles; gates accumulation sell placement *)
  ; mutable profit_since_skim : float
      (* sell-fill and carry-credit profit since the last skim; the skim budget. Charged
         cost plus buffer per skim, so the buffer is re-earned each cycle. *)
  ; mutable carry_credit_seq : int
      (* highest carry recycle sequence already applied to [accumulated_profit]; the
         persistence guard against re-crediting a close after a restart *)
  ; mutable reserved_base : float
      (* base asset held out of selling; staked base backs it first *)
  ; mutable staked_base : float
      (* earn/staked base for this asset, refreshed each cycle; not sellable *)
  ; mutable last_buy_fill_price : float option
      (* fill price of most recent buy; cost basis for sell profit calc *)
  ; mutable last_sell_fill_price : float option
      (* fill price of most recent sell; cost basis for consecutive sells *)
  ; mutable last_buy_fill_qty : float option
      (* full received qty of the most recent buy; not reduced by a skim (cost basis) *)
  ; mutable last_sell_fill_qty : float option
      (* filled qty of most recent sell; accounting/diagnostics *)
  ; mutable buy_lots : (float * float) list
      (* unspent buy fills, newest first; one consumed per credited sell so a run of buys
         cannot be re-anchored to its deepest fill *)
  ; mutable grid_qty : float (* cached config qty; used by fill handler for profit calc *)
  ; mutable qty_min_mult : float
      (* 0.0 unless config qty is ["n(min)"]; then orders are floored up to [n] times the
         venue minimum at the price the order rests at (see [order_qty]) *)
  ; mutable qty_min_plus_quote : float
      (* 0.0 unless config qty is ["n + min"] or ["min + n"]; then orders are floored up
         to the venue minimum plus this many quote units at the price the order rests at *)
  ; mutable cached_sell_mult : float
      (* cached parsed sell_mult; avoids float_of_string per cycle *)
  ; mutable cached_ecfg : exchange_config
      (* cached exchange_config; avoids string comparison per cycle *)
  ; mutable maker_fee : float
      (* cached maker fee rate; used by fill handler for profit calc *)
  ; mutable taker_fee : float
      (* cached taker fee rate; selected when a fill crossed (non-post-only) *)
  ; mutable exchange_id : string (* cached exchange name; used for persistence routing *)
  ; mutable startup_replay : bool
      (* true during startup fill replay; suppresses profit calculation *)
  ; matched_persisted_indices : (int, unit) Hashtbl.t
  ; matched_level_counts : (int, int) Hashtbl.t
  ; persisted_idx : (int, (int * float * float) list) Hashtbl.t
  ; mutable persisted_idx_source : (float * float) list
      (* The [persisted_sell_levels] list the last [persisted_idx] build indexed. The
         levels list is immutable and only ever replaced wholesale, so a physical-equality
         check against it is a correct "unchanged" test, letting [sync_open_orders] skip
         the O(m) index rebuild on the common cycle. Starts as [[]], so a non-empty loaded
         list always differs and is indexed on the first execution. *)
  ; mutable alloc_cleanup_words : int
  ; mutable alloc_preamble_words : int
  ; mutable alloc_facts_words : int
  ; mutable time_facts_ns : int
  ; mutable alloc_sync_words : int
  ; mutable alloc_buy_words : int
  ; mutable alloc_buy_plan_words : int
  ; mutable time_buy_plan_ns : int
  ; mutable alloc_buy_amend_words : int
  ; mutable time_buy_amend_ns : int
  ; mutable alloc_sell_plan_words : int
  ; mutable time_sell_plan_ns : int
  ; mutable alloc_sell_place_words : int
  ; mutable time_sell_place_ns : int
  ; mutable alloc_sell_finalize_words : int
  ; mutable time_sell_finalize_ns : int
  ; mutable alloc_sfin_latch_words : int
  ; mutable time_sfin_latch_ns : int
  ; mutable alloc_sfin_sweep_words : int
  ; mutable time_sfin_sweep_ns : int
  ; mutable alloc_sfin_end_words : int
  ; mutable time_sfin_end_ns : int
      (* Sub-phase timers inside sell_leg_prepare / buy_place_plan. [profiling] is set
         once per cycle from the sampled-cycle flag; when false every sub-timer start
         returns 0 and records nothing, so the hot path pays only a field read + branch. *)
  ; mutable profiling : bool
  ; mutable time_splan_overlays_ns : int
  ; mutable time_splan_reconcile_ns : int
  ; mutable time_bplan_price_ns : int
  ; mutable time_bplan_sells_ns : int
  ; mutable alloc_sell_words : int
  ; mutable time_preamble_ns : int
  ; mutable time_cleanup_ns : int
  ; mutable time_sync_ns : int
  ; mutable time_sync_scan_ns : int
  ; mutable time_sync_rec_ns : int
  ; mutable sync_orders_seen : int
  ; mutable time_buy_ns : int
  ; mutable time_sell_ns : int
      (* Per-execution attribution for the STRAT sub-phases (preamble, cleanup,
         sync_open_orders, buy leg, sell leg), filled by [execute_strategy] at each
         boundary: minor-word allocation (words) and wall time (ns). Read by the domain on
         its max cycle to localize the [strat:] cost; allocation and CPU are separately
         visible because a wide grid can be cheap to allocate but expensive to scan (or
         vice versa). Plain ints, no allocation; scratch only. *)
  ; mutable open_orders_scan_generation : int
  ; mutable open_orders_scan_valid : bool
  ; mutable sell_commitments_clean : bool
      (* True when every [sell_commitments] entry is feed-listed (no reconcile work
         pending). Set false whenever an unlisted commitment is armed/rekeyed; recomputed
         at the end of each full scan. Lets [sync_open_orders] skip the O(commitments)
         reconcile walk on a cache-hit cycle. Conservative: stays false until a full scan
         proves otherwise. *)
  ; mutable sell_commitments_gen : int
      (* Bumped on every [sell_commitments] mutation; invalidates the
         [committed_sell_base] fold cache below. *)
  ; mutable committed_sell_base_cache : float
  ; mutable committed_sell_base_gen : int
      (* Cached [committed_sell_base] and the [sell_commitments_gen] it was computed at.
         The fold is O(commitments) and was run several times per cycle (HL carries ~60). *)
  ; mutable cached_feed_total : float
  ; mutable cached_open_buy_count : int
  ; mutable cached_has_recent_amend_buy : bool
  ; mutable cached_locked_in_buys : float
  ; mutable cached_closest_sell_order : (string * float) option
  ; mutable cached_feed_sell_orders : Strategy_sell_orders.t
      (* Last feed scan's derived outputs, reused by [sync_open_orders] when the venue's
         open-orders generation is unchanged: the scan is O(open orders) and dominated by
         string-keyed hashtable work, so skipping it when nothing changed makes the common
         strategy cycle O(1). The cache is split from the ledger reconcile, which still
         runs every cycle to age out lost placements and re-add locally-armed commitments.
         The feed-listed sell list is reused by pointer (never mutated in place). *)
  ; mutable feed_sell_index : (string, float * float) Hashtbl.t
      (* Persistent feed-sell index (id -> (price, remaining qty)) backing the O(changes)
         delta path in [sync_open_orders]: the venue's open-order change log updates only
         the ids that moved instead of the strategy rescanning all of them. *)
  ; mutable feed_buy_index : (string, float * float) Hashtbl.t
      (* Persistent feed-buy index (id -> (price, remaining qty)); same role on the buy
         side, and the source for the [best_buy] / [locked_in_buys] recompute when a buy
         is removed or amended. *)
  ; mutable feed_index_valid : bool
      (* false until the first full scan populates the two indexes; a delta is only
         applied when the indexes are a complete snapshot. Reset on overflow/reconnect so
         the next cycle falls back to a full scan. *)
  ; mutable cached_best_buy_id : string
  ; mutable cached_best_buy_price : float
  ; mutable cached_best_buy_qty : float
      (* Best (highest-priced) resting buy in the feed; maintained incrementally and
         recomputed from [feed_buy_index] when the top buy leaves. The live remaining
         qty sizes the quote reservation without drift. *)
  ; mutable last_fill_oid : string option
      (* OID of last profit-credited fill; replay resumption point *)
  ; mutable highest_startup_oid : string option
      (* highest fill OID observed during startup; bootstraps new strategies *)
  ; mutable skipped_fill_streak : int
      (* consecutive fills skipped by the replay guard; a non-trivial streak (>= 50)
         outside startup replay signals the persisted high-water mark is ahead of the
         venue's live id space and triggers a self-heal reset. Reset to 0 when startup
         replay completes (replay skips are by design and must not leak into live-mode
         counting) and on every processed fill. *)
  ; mutable skipped_fills_total : int
      (* lifetime count of replay-guard skips; surfaced in WARN/CRITICAL logs *)
  ; mutable position_base : float
      (* In-memory tracked base holdings: the sell-sizing source of truth. Seeded from and
         reconciled to the venue's reported figure on every new balance message, and
         overlaid by [buy_credits_since_balance] for fills the feed has not netted yet, so
         a just-filled buy is immediately sellable without waiting for the feed. The venue
         figure is adopted outright, never summed with a drifting accumulator (the removed
         anticipated-credit overlay); the only addition is the timestamp-windowed set of
         fills newer than the newest balance message. Same basis as the venue's reported
         figure (tradeable for accumulation venues, gross for Alpaca). *)
  ; mutable position_initialized : bool
      (* true once [position_base] has been seeded from a venue balance *)
  ; mutable position_gross : float
      (* Adopted GROSS base ([total] minus staked/delegated) for hold-netted venues that
         expose it; [nan] until seeded. The gross/hold split is what lets the overlays
         tell a buy fill apart from a sell hold: a buy raises gross, a sell hold does not. *)
  ; mutable balance_uses_gross : bool
      (* true once [position_gross] has been seeded; switches the feed-lag overlays to
         gross/hold reconciliation (see [reconcile_position]) so a buy fill offset by a
         same-window sell hold is still attributed and cannot inflate sellable inventory. *)
  ; mutable buy_credits_since_balance : (float * float) list
      (* (fill wall-clock time, credited qty) for buy fills not yet reflected in the
         balance feed, oldest first. Mirrors [sell_holds_since_balance]. Retired by value
         coverage (see [credit_anchor]) or when the base is sold. *)
  ; mutable credit_anchor : float
      (* [position_base] when the oldest outstanding buy credit was armed. A snapshot
         at/above [credit_anchor] plus the credit total covers them; a snapshot between
         covers part. *)
  ; mutable attributed_balance_increase : float
      (* Venue balance increase already adopted into [position_base] but not yet matched
         to a buy fill. The executions and balance feeds are independent, so a balance
         message that already contains a fill can be processed before the fill event;
         without this the fill would be counted twice (once in the adopted figure, once in
         the overlay) and a sell could size past the holdings. Each buy fill draws this
         down first; only the unmatched remainder enters the overlay. Deposits that arrive
         before their (nonexistent) fill merely under-credit - the safe direction. *)
  ; mutable position_venue_ts : float
      (* wall-clock time of the venue balance message last reconciled *)
  ; mutable last_seen_asset_balance : float
      (* previous asset_bal value; used to detect balance feed updates *)
  ; mutable last_balance_delta : float
      (* Signed change of the most recently adopted venue balance message ([asset_balance]
         minus the prior adopted figure). [unnetted_sell_hold] uses it to distinguish a
         message that NETS a sell hold (flat or down) from one that merely carries a buy
         fill increase: a buy fill raises the tradeable figure and bumps the same
         per-asset freshness timestamp, so a positive delta must not be treated as proof
         an outstanding sell hold was applied. 0.0 until the first message is adopted. *)
  ; mutable balance_frame_at : float
      (* Newest actual balance-frame time; 0.0 = none yet, [nan] = caller supplied none. *)
  ; mutable needs_resync : bool
      (* Set when the user-event stream is known to be incomplete (a dropped frame) or a
         tracked order vanished with no terminal event. The domain loop drains it after
         the cycle and asks the venue for a fresh balance/open-orders snapshot. *)
  ; mutable last_balance_heal_log_at : float
      (* Last time the ledger-recovery WARN was emitted. *)
  ; mutable last_base_fill_ts : float
      (* Wall-clock time of the last fill that reduced [position_base]. A balance message
         generated before it still reports the pre-fill base. 0.0 until the first such
         fill. *)
  ; mutable persistence_dirty : bool
      (* true when accumulation state changed; flushed by caller outside hotloop *)
  ; mutable persistence_key : string option
      (* "{strategy}:{symbol}:{venue}" store key, registered once the full
       trading config (strategy name + venue) is known at strategy init. None
       until then; hydration falls back to a symbol-segment scan. *)
  ; mutable base_accumulation_enabled : bool
      (* per-strategy opt-in flag from config.json; disabled means zero I/O *)
  ; mutable sell_levels_enabled : bool
      (* per-strategy opt-in flag from config.json; disabled means zero I/O *)
  ; mutable last_cycle_orders_hash : int (* tracks exchange state for 0-alloc diffing *)
  ; mutable last_cycle_buy_count : int
  ; mutable duplicate_key_buy : string
  ; mutable duplicate_key_sell : string
  ; mutable cached_round_price : float -> float
  ; mutable cached_price_increment : float
  ; mutable cached_qty_increment : float
  ; mutable accumulation_buffer : float
      (* realtime accumulation buffer (fear-and-greed resolved), refreshed each execution
         cycle; used at sell-fill time for the spec's profit-window reserve trigger *)
  ; mutable cached_venue_min_qty : float
      (* Venue minimum accepted order quantity for [symbol] in base-asset units (e.g.
         0.0005 BTC on Hyperliquid). The floor every sell must clear; independent of the
         grid's configured [qty]. Resolved from the live venue module at strategy init. *)
  ; mutable cached_venue_min_notional : float
      (* Venue minimum accepted order notional in quote terms (0.0 = unconstrained). Some
         venues express their minimum as an order value in the quote currency (Alpaca $1
         fractional minimum; Hyperliquid's 10 USDC spot/perp floor); resolved from the
         venue's oracle adapter at strategy init. The only sell-placement floor: sells are
         not floored at [cached_venue_min_qty] (accrual sells sell_mult x qty and residual
         inventory size below it legitimately). *)
  ; mutable exchange_reserved_atomic : float Atomic.t option
  (** Fresh, unlatched affordability of this grid's next buy, for its short overlay.
      Resolved once from {!Strategy_capital_plan.funding_atomic}. *)
  ; mutable funding_atomic : bool Atomic.t option
  ; processed_fills : (string, unit) Hashtbl.t
  ; processed_fills_queue : string Queue.t
  ; mutable applied_fill_ids : string list
  (** Newest-first booked fill ids, persisted. [last_fill_oid] cannot order UUID ids, so a
      restart would otherwise re-apply a replayed exec ring. *)
  ; fill_booked_qty : (string, float) Hashtbl.t
  (** Order id -> cumulative filled qty already booked, persisted. Partial fills book
      each new delta; the terminal event books only the remainder. *)
  ; mutable last_fill_ts : float option
  (** Newest execution-event timestamp already processed (persisted). Durable replay
      cutoff for venues with non-numeric order IDs. *)
  ; tracked_order_ids : (string, unit) Hashtbl.t
      (* Bounded set of venue order ids this strategy has ever tracked (acked, adopted, or
         filled), FIFO-evicted at 1024. Distinguishes a late WS cancel for a
         previously-tracked order (id present, no longer current - must not purge
         placement tokens or clobber a concurrent placement's guards) from a ghost cancel
         for a never-acked placement (id absent - purge and reset are required for
         liveness). A late cancel for an evicted order (>1024 orders back) falls back to
         the pre-fix ghost semantics - purge plus full reset - so the window bounds how
         far back the protection reaches without ever behaving worse than before. *)
  ; tracked_order_ids_queue : string Queue.t
  ; sync_scratch : sync_scratch
  }

let fill_progress_list state =
  Hashtbl.fold (fun oid qty acc -> (oid, qty) :: acc) state.fill_booked_qty []
;;

(** Default exchange configs referenced during state creation before full config load *)
let default_kraken_config =
  { time_in_force = "GTC"
  ; track_pending_sells = true
  ; use_accumulation_sells = true
  ; sell_uses_mult = true
  ; sell_failure_sets_asset_low = true
  ; use_reserved_base_guard = true
  ; enforce_venue_min_qty = true
  ; use_unnetted_sell_hold = true
  ; balance_nets_open_order_holds = true
  ; hold_netted_from_venue_state = false
  ; evict_unlisted_sells = false
  ; asset_low_requires_balance_change = true
  ; merge_preserved_sells = true
  ; check_stale_balance = true
  ; remaintain_expired_sells = false
  }
;;

(** Global registry of per-strategy states. Keyed by "strategy:symbol:venue" when the
    configured-strategy registry resolves the symbol uniquely, else by symbol (tests /
    pre-config access). Two strategies sharing a symbol must not share
    accumulation/hold/ledger state. *)
let strategy_states = Atomic.make Strategy_common.StringMap.empty

(** Symbol -> resolved state key, invalidated when the configured-strategy registry
    changes. Keeps the hot-path lookup off the O(entries) registry scan.

    Copy-on-write in an atomic cell: this is read from [get_strategy_state] on trading
    cycles, where a process-wide mutex blocks the domain thread (and its Lwt engine)
    behind whichever domain holds it. The table is tiny and changes once per config
    version, so a map copy on miss is cheaper than a lock on every hit. *)
let state_key_cache : (string * int) Strategy_common.StringMap.t Atomic.t =
  Atomic.make Strategy_common.StringMap.empty
;;

let state_key_mutex = Mutex.create ()

let state_key_of_symbol asset_symbol =
  let version =
    Dio_persistence.Persistence_orchestrator.current_configured_strategies_version ()
  in
  match Strategy_common.StringMap.find_opt asset_symbol (Atomic.get state_key_cache) with
  | Some (k, v) when v = version -> k
  | _ ->
    Mutex.lock state_key_mutex;
    let key =
      match
        Strategy_common.StringMap.find_opt asset_symbol (Atomic.get state_key_cache)
      with
      | Some (k, v) when v = version -> k
      | _ ->
        let k =
          match
            Dio_persistence.Persistence_orchestrator.unique_configured_strategy_for_symbol
              asset_symbol
          with
          | Some (strategy, venue) -> strategy ^ ":" ^ asset_symbol ^ ":" ^ venue
          | None -> asset_symbol
        in
        Atomic.set
          state_key_cache
          (Strategy_common.StringMap.add
             asset_symbol
             (k, version)
             (Atomic.get state_key_cache));
        k
    in
    Mutex.unlock state_key_mutex;
    key
;;

(** Retrieves or lazily initializes the strategy state for [asset_symbol]. *)
let rec get_strategy_state asset_symbol =
  let state_key = state_key_of_symbol asset_symbol in
  let map = Atomic.get strategy_states in
  match Strategy_common.StringMap.find_opt state_key map with
  | Some state -> state
  | None ->
    (* Hydrate from the split persistence stores. Strict opt-out: when a
       subsystem is disabled for this symbol (per-strategy config via the
       configured-strategy registry), the corresponding store is never touched -
       zero reads, zero writes. When the full strategy key is not known at first
       access (strategy name + venue arrive with the trading config), fall back
       to a unique symbol-segment scan of the store keys
       ("{strategy}:{symbol}:{venue}"). *)
    let base_accumulation_on =
      Dio_persistence.Persistence_orchestrator.base_accumulation_opted_in asset_symbol
    in
    let sell_levels_on =
      Dio_persistence.Persistence_orchestrator.sell_levels_opted_in asset_symbol
    in
    let persisted_accumulation =
      if base_accumulation_on
      then (
        match
          Dio_persistence.Base_accumulation_store.resolve_key_for_symbol
            ~symbol:asset_symbol
        with
        | Some key -> Some (Dio_persistence.Base_accumulation_store.load ~key)
        | None -> None)
      else None
    in
    let persisted_reserved_base =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.reserved_base
      | None -> 0.0
    in
    let persisted_accumulated_profit =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.accumulated_profit
      | None -> 0.0
    in
    let persisted_profit_since_skim =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.profit_since_skim
      | None -> 0.0
    in
    let persisted_carry_credit_seq =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.carry_credit_seq
      | None -> 0
    in
    let opt f =
      match persisted_accumulation with
      | Some a -> f a
      | None -> None
    in
    let persisted_last_fill_oid =
      opt (fun a -> a.Dio_persistence.Base_accumulation_store.last_fill_oid)
    in
    let persisted_last_buy_fill_price =
      opt (fun a -> a.Dio_persistence.Base_accumulation_store.last_buy_fill_price)
    in
    let persisted_last_sell_fill_price =
      opt (fun a -> a.Dio_persistence.Base_accumulation_store.last_sell_fill_price)
    in
    let persisted_last_buy_fill_qty =
      opt (fun a -> a.Dio_persistence.Base_accumulation_store.last_buy_fill_qty)
    in
    let persisted_last_sell_fill_qty =
      opt (fun a -> a.Dio_persistence.Base_accumulation_store.last_sell_fill_qty)
    in
    let persisted_buy_lots =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.buy_lots
      | None -> []
    in
    let persisted_applied_fill_ids =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.applied_fill_ids
      | None -> []
    in
    let persisted_fill_progress =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.fill_progress
      | None -> []
    in
    let persisted_last_fill_ts =
      match persisted_accumulation with
      | Some a -> a.Dio_persistence.Base_accumulation_store.last_fill_ts
      | None -> None
    in
    (* Seeds the in-memory guard; without it the replay would re-book. *)
    let processed_fills = Hashtbl.create 1024 in
    let processed_fills_queue = Queue.create () in
    List.iter
      (fun id ->
        if not (Hashtbl.mem processed_fills id)
        then (
          Queue.push id processed_fills_queue;
          Hashtbl.replace processed_fills id ()))
      persisted_applied_fill_ids;
    let fill_booked_qty = Hashtbl.create 32 in
    List.iter
      (fun (oid, qty) ->
        if (not (String.equal oid "")) && Float.is_finite qty && qty > 0.0
        then Hashtbl.replace fill_booked_qty oid qty)
      persisted_fill_progress;
    let persisted_sell_levels =
      if sell_levels_on
      then (
        match
          Dio_persistence.Sell_levels_store.resolve_key_for_symbol ~symbol:asset_symbol
        with
        | Some key ->
          List.filter_map
            (fun l ->
              if l.Dio_persistence.Sell_levels_store.price > 0.0
                 && l.Dio_persistence.Sell_levels_store.qty > 0.0
              then
                Some
                  ( l.Dio_persistence.Sell_levels_store.price
                  , l.Dio_persistence.Sell_levels_store.qty )
              else None)
            (Dio_persistence.Sell_levels_store.load ~key)
        | None -> [])
      else []
    in
    let new_state =
      { last_buy_order_price = None
      ; last_buy_order_id = None
      ; buy_clamp = None
      ; open_sell_orders = Strategy_sell_orders.create 16
      ; persisted_sell_levels
      ; recently_injected_sells = []
      ; sell_commitments = Hashtbl.create 64
      ; feed_locked_sell_base = 0.0
      ; pending_orders = []
      ; last_cycle = 0
      ; last_order_time = 0.0
      ; last_buy_ack_ts = 0.0
      ; last_ghost_buy_id = ""
      ; inflight_cancel_buy = false
      ; inflight_amend_buy = false
      ; amend_cooldowns = Hashtbl.create 16
      ; last_cleanup_time = 0.0
      ; inflight_buy = false
      ; inflight_sell = false
      ; evicted_orders = Hashtbl.create 16
      ; asset_low = false
      ; last_sell_block_reason = ""
      ; last_sell_block_log_at = 0.0
      ; capital_low = false
      ; exposure_high = false
      ; exposure_breach_known = false
      ; capital_low_logged = false
      ; capital_low_at_balance = 0.0
      ; capital_low_last_log_at = 0.0
      ; last_buy_attempted_insufficient = false
      ; resuming_after_balance_flag = false
      ; just_filled_buy = false
      ; just_filled_buy_at = 0.0
      ; buy_rung_owed = false
      ; force_buy_reanchor = false
      ; reserved_quote = 0.0
      ; tif_recovery_pending = false
      ; tif_recovery_since = 0.0
      ; sell_holds_since_balance = []
      ; accumulated_profit = persisted_accumulated_profit
      ; profit_since_skim = persisted_profit_since_skim
      ; carry_credit_seq = persisted_carry_credit_seq
      ; reserved_base = persisted_reserved_base
      ; staked_base = 0.0
      ; last_buy_fill_price = persisted_last_buy_fill_price
      ; last_sell_fill_price = persisted_last_sell_fill_price
      ; last_buy_fill_qty = persisted_last_buy_fill_qty
      ; last_sell_fill_qty = persisted_last_sell_fill_qty
      ; buy_lots = persisted_buy_lots
      ; grid_qty = 0.0
      ; qty_min_mult = 0.0
      ; qty_min_plus_quote = 0.0
      ; cached_sell_mult = 1.0
      ; cached_ecfg = default_kraken_config
      ; maker_fee = 0.0
      ; taker_fee = 0.0
      ; exchange_id = ""
      ; startup_replay = true
      ; matched_persisted_indices = Hashtbl.create 16
      ; matched_level_counts = Hashtbl.create 16
      ; persisted_idx = Hashtbl.create 16
      ; persisted_idx_source = []
      ; alloc_cleanup_words = 0
      ; alloc_sync_words = 0
      ; alloc_preamble_words = 0
      ; alloc_facts_words = 0
      ; time_facts_ns = 0
      ; alloc_buy_words = 0
      ; alloc_buy_plan_words = 0
      ; time_buy_plan_ns = 0
      ; alloc_buy_amend_words = 0
      ; time_buy_amend_ns = 0
      ; alloc_sell_plan_words = 0
      ; time_sell_plan_ns = 0
      ; alloc_sell_place_words = 0
      ; time_sell_place_ns = 0
      ; alloc_sell_finalize_words = 0
      ; time_sell_finalize_ns = 0
      ; alloc_sfin_latch_words = 0
      ; time_sfin_latch_ns = 0
      ; alloc_sfin_sweep_words = 0
      ; time_sfin_sweep_ns = 0
      ; alloc_sfin_end_words = 0
      ; time_sfin_end_ns = 0
      ; profiling = false
      ; time_splan_overlays_ns = 0
      ; time_splan_reconcile_ns = 0
      ; time_bplan_price_ns = 0
      ; time_bplan_sells_ns = 0
      ; alloc_sell_words = 0
      ; time_preamble_ns = 0
      ; time_cleanup_ns = 0
      ; time_sync_ns = 0
      ; time_sync_scan_ns = 0
      ; time_sync_rec_ns = 0
      ; sync_orders_seen = 0
      ; open_orders_scan_generation = -2
      ; open_orders_scan_valid = false
      ; sell_commitments_clean = false
      ; sell_commitments_gen = 0
      ; committed_sell_base_cache = 0.0
      ; committed_sell_base_gen = -1
      ; cached_feed_total = 0.0
      ; cached_open_buy_count = 0
      ; cached_has_recent_amend_buy = false
      ; cached_locked_in_buys = 0.0
      ; cached_closest_sell_order = None
      ; cached_feed_sell_orders = Strategy_sell_orders.create 16
      ; feed_sell_index = Hashtbl.create 64
      ; feed_buy_index = Hashtbl.create 8
      ; feed_index_valid = false
      ; cached_best_buy_id = ""
      ; cached_best_buy_price = 0.0
      ; cached_best_buy_qty = 0.0
      ; time_buy_ns = 0
      ; time_sell_ns = 0
      ; last_fill_oid = persisted_last_fill_oid
      ; highest_startup_oid = None
      ; skipped_fill_streak = 0
      ; skipped_fills_total = 0
      ; position_base = 0.0
      ; position_initialized = false
      ; position_gross = Float.nan
      ; balance_uses_gross = false
      ; buy_credits_since_balance = []
      ; credit_anchor = 0.0
      ; attributed_balance_increase = 0.0
      ; position_venue_ts = 0.0
      ; last_seen_asset_balance = 0.0
      ; last_balance_delta = 0.0
      ; balance_frame_at = Float.nan
      ; needs_resync = false
      ; last_balance_heal_log_at = 0.0
      ; last_base_fill_ts = 0.0
      ; persistence_dirty = false
      ; persistence_key = None
      ; base_accumulation_enabled = true
      ; sell_levels_enabled = true
      ; last_cycle_orders_hash = 0
      ; last_cycle_buy_count = 0
      ; duplicate_key_buy = Printf.sprintf "%s|buy|grid" asset_symbol
      ; duplicate_key_sell = Printf.sprintf "%s|sell|grid" asset_symbol
      ; cached_round_price = Float.round
      ; cached_price_increment = 0.01
      ; cached_qty_increment = 0.01
      ; accumulation_buffer = 0.0
      ; cached_venue_min_qty = 1.0
      ; cached_venue_min_notional = 0.0
      ; exchange_reserved_atomic = None
      ; funding_atomic = None
      ; processed_fills
      ; processed_fills_queue
      ; applied_fill_ids = persisted_applied_fill_ids
      ; fill_booked_qty
      ; last_fill_ts = persisted_last_fill_ts
      ; tracked_order_ids = Hashtbl.create 256
      ; tracked_order_ids_queue = Queue.create ()
      ; sync_scratch =
          { ss_best_buy_price = 0.0
          ; ss_best_buy_id = ""
          ; ss_best_buy_qty = 0.0
          ; ss_open_buy_count = 0
          ; ss_has_recent_amend_buy = false
          ; ss_locked_in_buys = 0.0
          ; ss_locked_in_sells = 0.0
          ; ss_feed_total = 0.0
          ; ss_closest_sell_id = ""
          ; ss_closest_sell_price = nan
          }
      }
    in
    if Atomic.compare_and_set
         strategy_states
         map
         (Strategy_common.StringMap.add state_key new_state map)
    then new_state
    else get_strategy_state asset_symbol
;;

(** Records a venue order id in the strategy's bounded ever-tracked set. Shared by the
    event handlers (ack/fill/amend) and the open-orders adoption scan; see
    [strategy_state.tracked_order_ids]. Only the symbol's asset domain mutates it. *)
let add_tracked_order_id state order_id =
  if not (Hashtbl.mem state.tracked_order_ids order_id)
  then (
    Queue.push order_id state.tracked_order_ids_queue;
    Hashtbl.replace state.tracked_order_ids order_id ();
    if Hashtbl.length state.tracked_order_ids > 1024
    then (
      try
        let oldest = Queue.pop state.tracked_order_ids_queue in
        Hashtbl.remove state.tracked_order_ids oldest
      with
      | _ -> ()))
;;

(** Sub-phase timing for the strategy decision bodies. [start] returns 0 (and records
    nothing) unless the runtime marked this cycle profiled, so the disabled path is a bool
    read + branch with no clock call. [stop] is a no-op for t0 = 0. *)
type sub_timer =
  | Splan_overlays
  | Splan_reconcile
  | Bplan_price
  | Bplan_sells

let[@inline] sub_start (s : strategy_state) =
  if s.profiling then Monotonic_clock.now_ns () else 0
;;

let sub_stop (s : strategy_state) (which : sub_timer) t0 =
  if t0 > 0
  then (
    let dt = Monotonic_clock.now_ns () - t0 in
    match which with
    | Splan_overlays -> s.time_splan_overlays_ns <- s.time_splan_overlays_ns + dt
    | Splan_reconcile -> s.time_splan_reconcile_ns <- s.time_splan_reconcile_ns + dt
    | Bplan_price -> s.time_bplan_price_ns <- s.time_bplan_price_ns + dt
    | Bplan_sells -> s.time_bplan_sells_ns <- s.time_bplan_sells_ns + dt)
;;

(** Zero every per-cycle phase-attribution scratch field. Called at the top of each
    strategy execution (before any [measure] span runs); without it the split-phase
    counters ([bplan]/[bamend]/[splan]/[splace]/[sfin*] and the sub-timers) accumulate
    across cycles and the dashboard STRAT breakdown reports lifetime totals instead of the
    cycle that produced the spike. [profiling] is set alongside so the sub-timers only pay
    a clock read on sampled cycles. *)
let reset_phase_metrics ?(profiling = false) (s : strategy_state) =
  s.profiling <- profiling;
  s.alloc_preamble_words <- 0;
  s.time_preamble_ns <- 0;
  s.alloc_facts_words <- 0;
  s.time_facts_ns <- 0;
  s.alloc_cleanup_words <- 0;
  s.time_cleanup_ns <- 0;
  s.alloc_sync_words <- 0;
  s.time_sync_ns <- 0;
  s.time_sync_scan_ns <- 0;
  s.time_sync_rec_ns <- 0;
  s.sync_orders_seen <- 0;
  s.alloc_buy_words <- 0;
  s.time_buy_ns <- 0;
  s.alloc_buy_plan_words <- 0;
  s.time_buy_plan_ns <- 0;
  s.alloc_buy_amend_words <- 0;
  s.time_buy_amend_ns <- 0;
  s.alloc_sell_words <- 0;
  s.time_sell_ns <- 0;
  s.alloc_sell_plan_words <- 0;
  s.time_sell_plan_ns <- 0;
  s.alloc_sell_place_words <- 0;
  s.time_sell_place_ns <- 0;
  s.alloc_sell_finalize_words <- 0;
  s.time_sell_finalize_ns <- 0;
  s.alloc_sfin_latch_words <- 0;
  s.time_sfin_latch_ns <- 0;
  s.alloc_sfin_sweep_words <- 0;
  s.time_sfin_sweep_ns <- 0;
  s.alloc_sfin_end_words <- 0;
  s.time_sfin_end_ns <- 0;
  s.time_splan_overlays_ns <- 0;
  s.time_splan_reconcile_ns <- 0;
  s.time_bplan_price_ns <- 0;
  s.time_bplan_sells_ns <- 0
;;

(** Earliest armed timer in Unix seconds, or [None]. Every entry is a state transition
    whose time is known when it is armed, so the domain sleeps until it instead of
    re-checking the clock on a periodic pass. *)
let next_deadline t =
  let at = ref nan in
  let take v = if Float.is_finite v && (Float.is_nan !at || v < !at) then at := v in
  Hashtbl.iter (fun _ expiry -> take expiry) t.amend_cooldowns;
  if t.tif_recovery_pending then take (t.tif_recovery_since +. tif_recovery_window_s);
  Hashtbl.iter (fun _ (expiry, _) -> take expiry) t.evicted_orders;
  Hashtbl.iter
    (fun _ (c : sell_commitment) ->
      if (not c.sc_seen) && not c.sc_acked
      then take (c.sc_armed +. sell_commitment_timeout_s))
    t.sell_commitments;
  if Float.is_nan !at then None else Some !at
;;
