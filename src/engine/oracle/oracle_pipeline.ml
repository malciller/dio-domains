(* Oracle_pipeline - one asset, one pass.

   Runs the pure core on merged price history: windowed references -> runway -> parameter
   search -> decision record. The only path from market data to a [decision]; downstream
   consumers (pools, execution) take the record as-is. *)

let section = "oracle_pipeline"

module Exchange = Dio_exchange.Exchange_intf

(** Inputs for one decision pass on one asset on one venue. *)
type inputs =
  { exchange : string
  ; symbol : string
  ; bars : Oracle_types.bar array (** Merged history (venue + deep). *)
  ; current_price : float (** Latest trade/quote price. *)
  ; available_quote : float (** Quote pool share allocated to this asset. *)
  ; sell_qty : float
  (** Base sell size from the venue pool accounting (base pool minus reserved_base minus
      resting-sell base). *)
  ; bounds : Oracle_core.bounds
  ; target_survival : float
  ; min_active_dsurv : float
  ; lookback_days : int (** Trailing window for the reference scan; 0 = all time. *)
  ; fees : Oracle_core.fee_model
  ; has_resting_buy : bool
  }

(** Everything a pass learned, for logging/telemetry. *)
type outcome =
  { refs : Oracle_core.references
  ; runway : Oracle_core.runway
  ; resolution : Oracle_core.resolution
  ; decision : Oracle_core.decision
  }

(** Current price of a series: the last bar's close. *)
let current_price_of_series (s : Oracle_types.series) : float option =
  let n = Array.length s.bars in
  if n = 0
  then None
  else
    let close = s.bars.(n - 1).close in
    if Float.is_finite close && close > 0.0 then Some close else None
;;

(** All-time merged history for one asset: registry-backed venue series delta-fetched
    against the disk cache, extended backwards with Yahoo deep history. Venue bars win on
    overlap; nothing is synthesized. No gap tolerance, no minimum length.

    When both sources are empty but the venue's live feed has priced the symbol, the
    in-progress session becomes the history: one observed bar is enough for a decision,
    and without one the asset never publishes a decision at all. *)
let history_of ~(offline : bool) ~(exchange : string) ~(symbol : string)
  : Oracle_types.series Lwt.t
  =
  let open Lwt.Infix in
  Oracle_fetch.fetch_series_for ~offline ~exchange ~symbol ()
  >>= fun venue ->
  (if offline
   then Lwt.return venue
   else Oracle_fetch.deepen_series ~no_deep_history:false ~offline:false venue >|= fst)
  >|= fun series ->
  if Array.length series.bars > 0
  then series
  else (
    match Exchange.Oracle.Live_session.bar ~exchange ~symbol with
    | None -> series
    | Some bar ->
      Logging.info_f
        ~section
        "%s/%s: no historical bars; cold start from the live session %s (%.4f..%.4f)"
        exchange
        symbol
        bar.date
        bar.low
        bar.high;
      { series with bars = [| bar |] })
;;

(** Decision pass from already-computed [refs]. Caching [refs] per history version keeps
    the O(history_len) reference scan off the per-pass path. *)
let decide_from_refs ~(refs : Oracle_core.references) ~(inputs : inputs) : outcome option =
  let runway =
    Oracle_core.runway_of
      ~current:inputs.current_price
      ~refs
      ~target_survival:inputs.target_survival
  in
  let resolution =
    Oracle_core.resolve
      ~regime:runway.regime
      ~current:inputs.current_price
      ~funded_floor:runway.funded_floor
      ~aggressiveness:runway.aggressiveness
      ~bounds:inputs.bounds
      ~quote:inputs.available_quote
      ~fees:inputs.fees
      ~target_survival:inputs.target_survival
      ()
  in
  let decision =
    Oracle_core.decision_of
      ~resolution
      ~sell_qty:inputs.sell_qty
      ~available_quote:inputs.available_quote
      ~current:inputs.current_price
      ~min_active_dsurv:inputs.min_active_dsurv
      ~has_resting_buy:inputs.has_resting_buy
      ()
  in
  Some { refs; runway; resolution; decision }
;;

(** One pure pass: history in, decision out. [None] on empty or all-invalid bars (no
    usable history). *)
let decide ~(inputs : inputs) : outcome option =
  match Oracle_core.references_of ~window_days:inputs.lookback_days ~bars:inputs.bars with
  | None -> None
  | Some refs -> decide_from_refs ~refs ~inputs
;;
