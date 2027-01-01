(** Explicit per-venue rule profiles for the v2 asset path.

    Rules that differ between venues are named here instead of inferred inside
    the decision core: balance semantics, whether the execution feed is
    authoritative for acks, price/quantity rounding source, funding cadence and
    market-hours requirements. *)

type t =
  { exchange : string
  ; uses_available_base_balance : bool
  ; execution_ack_is_authoritative : bool
  ; funding_apr_scale : float
  ; respects_market_hours : bool
  ; min_notional_floor : float
  }

let normalize exchange = Config.normalize_exchange exchange

let of_exchange exchange =
  match normalize exchange with
  | "hyperliquid" ->
    { exchange = "hyperliquid"
    ; uses_available_base_balance = false
    ; execution_ack_is_authoritative = false
    ; funding_apr_scale = 24.0 *. 365.0
    ; respects_market_hours = false
    ; min_notional_floor = 10.0
    }
  | "kraken" ->
    { exchange = "kraken"
    ; uses_available_base_balance = false
    ; execution_ack_is_authoritative = false
    ; funding_apr_scale = 24.0 *. 365.0
    ; respects_market_hours = false
    ; min_notional_floor = 0.0
    }
  | "lighter" ->
    { exchange = "lighter"
    ; uses_available_base_balance = false
    ; execution_ack_is_authoritative = false
    ; funding_apr_scale = 24.0 *. 365.0
    ; respects_market_hours = false
    ; min_notional_floor = 0.0
    }
  | "alpaca" ->
    { exchange = "alpaca"
    ; uses_available_base_balance = true
    ; execution_ack_is_authoritative = true
    ; funding_apr_scale = 0.0
    ; respects_market_hours = true
    ; min_notional_floor = 0.0
    }
  | "ibkr" ->
    { exchange = "ibkr"
    ; uses_available_base_balance = true
    ; execution_ack_is_authoritative = true
    ; funding_apr_scale = 0.0
    ; respects_market_hours = true
    ; min_notional_floor = 0.0
    }
  | other ->
    { exchange = other
    ; uses_available_base_balance = false
    ; execution_ack_is_authoritative = false
    ; funding_apr_scale = 24.0 *. 365.0
    ; respects_market_hours = false
    ; min_notional_floor = 0.0
    }
;;

let uses_available_base_balance exchange =
  (of_exchange exchange).uses_available_base_balance
;;
