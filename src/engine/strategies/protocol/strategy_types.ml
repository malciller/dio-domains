(** Configuration value types shared by config parsing, the oracle, the
    supervisor and the v2 asset orchestration.

    These are plain data types only; the strategy decision engine that
    previously lived beside them is retired. *)

(** Optional concentration cap for one strategy. Absent key = no cap. *)
type exposure_limit =
  { portfolio_pct : float option
  (** Total base held across the primary leg and its configured inventory legs, marked at
      the primary price, / total value across every connected venue. *)
  ; venue_pct : float option
  (** The primary venue leg's base holding, marked at the primary price, / that venue's
      total value. *)
  }

(** Per-symbol trading parameters parsed from config.json. *)
type trading_config =
  { exchange : string
  ; symbol : string
  ; qty : string
  ; grid_interval : float * float
  ; sell_mult : string
  ; min_usd_balance : string option
  ; max_exposure : exposure_limit option
  ; strategy : string
  ; maker_fee : float option
  ; taker_fee : float option
  ; testnet : bool
  ; hedge : bool
  ; accumulation_buffer : float * float
  ; data_feed : string option
  ; base_accumulation : bool
  ; sell_levels : bool
  ; cpu_priority : int
  }
