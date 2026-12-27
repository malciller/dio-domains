(** Per-symbol trading parameters. The [trading] section may be a flat array (legacy) or
    the grouped [{defaults, assets}] layout; grouped entries are flattened into this type
    by {!trading_entries_json}. *)
type trading_config = Dio_strategies.Strategy_common.trading_config =
  { exchange : string
  ; symbol : string
  ; qty : string
  ; grid_interval : float * float
  (** (min, max) grid interval percentages; resolved to equal bounds when a scalar is
      provided *)
  ; sell_mult : string
  ; min_usd_balance : string option
  ; max_exposure : Dio_strategies.Strategy_common.exposure_limit option
  ; strategy : string
  ; maker_fee : float option
  ; taker_fee : float option
  ; testnet : bool
  ; hedge : bool
  ; accumulation_buffer : float * float
  (** (min, max) quote profit buffer; interpolated at runtime via Fear and Greed index *)
  ; data_feed : string option
  ; base_accumulation : bool (** Per-strategy opt-in to base-accumulation persistence. *)
  ; sell_levels : bool (** Per-strategy opt-in to pending-sell-level persistence. *)
  ; cpu_priority : int
  (** Core-assignment priority (descending); ties keep config order. Default 0. *)
  }

type logging_config =
  { level : Logging.level
  ; sections : string list
  ; width : int option
  (** Fixed log-wrap width. None = auto: TTY width, else `COLUMNS` env var, else 200. *)
  }

(** Optional top-level "flow_log" section: the opt-in decision-flow telemetry stream
    rendered by {!Flow_log}. Absent = disabled (production default). *)
type flow_log_config =
  { enabled : bool
  ; min_interval_seconds : float
  ; heartbeat_seconds : float
  ; pulse_seconds : float
  ; price_ticks : bool
  }

type gc_config =
  { minor_heap_size : int
  ; space_overhead : int
  ; max_overhead : int
  ; window_size : int
  ; allocation_policy : int
  ; major_heap_increment : int
  }

(** Optional top-level "latency_journal" section: an append-only JSONL record of every
    published per-stage latency window, with bounded retention.

    The journal exists so percentile regressions are visible after the fact instead of
    only in a live dashboard. It runs on its own detached domain, reads the published
    snapshots that the trading domains already maintain, and never blocks or aborts them:
    low disk space or a failed write stops the journal, not the engine.

    [journal_interval_s] is clamped to at least 5s and to at least
    [latency_window_seconds], because a profiler publishes only its most recent window;
    sampling faster would journal duplicates. *)
type latency_journal_config =
  { journal_enabled : bool
  ; journal_interval_s : float
  ; journal_dir : string
  ; journal_retain_days : int
  ; journal_max_total_mb : int
  ; journal_min_free_mb : int
  }

(** Latency families that emit spike logs. [Spike_report_internal] covers the per-domain
    pipeline stages (OB/EXEC/PREP/STRAT/CYCLE); [Spike_report_network] covers per-venue
    ws_ping/ws_feed/rest_request/signer windows. Separate so the network tail can be
    silenced independently. *)
type latency_spike_report =
  | Spike_report_internal
  | Spike_report_network
  | Spike_report_both
  | Spike_report_none

type config =
  { cycle_mod : int
  ; logging : logging_config
  ; flow_log : flow_log_config
  ; gc : gc_config option
  ; trading : trading_config list
  ; oracle : Dio_oracle.Oracle_runtime.runtime_config option
  (** Capital-oracle runtime knobs from the top-level "oracle" section. [None] = engine
      uses [Oracle_runtime.default_config]. *)
  ; fng_check_threshold : float
  ; latency_window_seconds : float
  (** Per-domain latency accumulation window, in seconds: the histogram is snapshotted and
      reset each window. Shorter = faster dashboard movement, fewer samples per window. *)
  ; latency_journal : latency_journal_config
  (** Append-only per-stage latency journal. Enabled by default. *)
  ; latency_spike_threshold_us : float
  (** Per-stage latency ceiling, in microseconds. A window with samples above it emits one
      INFO line naming offending stages, worst spike, and breach count. Target: 10us. *)
  ; latency_spike_report : latency_spike_report
  (** Latency families that emit the spike logs. Default [Spike_report_internal]: internal
      ops only, network silenced. *)
  ; latency_spike_report_seconds : float
  (** Minimum wall-clock interval between per-domain internal spike log lines, in seconds.
      Percentile windows still publish on [latency_window_seconds]. Default 30; 0 logs
      every window. *)
  ; latency_network_spike_threshold_us : float
  (** Network-family latency ceiling, in microseconds. Separate from
      [latency_spike_threshold_us] because network metrics (ws ping/feed, REST, signer)
      are millisecond-scale and would flag every window at 10us. *)
  ; theme : string option (** Optional UI theme name for the terminal dashboard. *)
  ; strategy_trace : bool
  (** When true, the domain loop records per-cycle observable traces for the
      behavioral-equivalence harness. Default false: production behavior is unchanged
      unless explicitly enabled. *)
  }

(** Logging section identifier for this module. *)
let section = "config"

exception Config_schema_error

(** Base data directory: [/app/data] in the Docker image, [./data] locally. Single
    definition lives in {!Ds.Paths} so every writer agrees. *)
let data_dir () = Ds.Paths.data_dir ()

(** Accepts [Int] and [Float] JSON numbers; all else (including [Null]) is [None].
    Yojson's [to_float_option] raises on [Int], which aborts startup with an uncaught
    [Type_error]. *)
let to_float_opt = function
  | `Int i -> Some (float_of_int i)
  | `Float f -> Some f
  | _ -> None
;;

(** Normalizes a configured venue name to the canonical lowercase identifier used by the
    exchange registry. Built-in venue names are case-insensitive in config.json. *)
let normalize_exchange s = String.lowercase_ascii (String.trim s)

(** Base asset of a spot pair: [BTC/USD] -> [BTC]. Single [String.sub], no list. Called
    from per-cycle overlay paths, so it must not build the [String.split_on_char] list. *)
let base_coin_of_symbol symbol =
  match String.index_opt symbol '/' with
  | Some i -> String.sub symbol 0 i
  | None -> symbol
;;

(** Parses a [latency_spike_report] from its config string. Unknown values warn and fall
    back to internal-only. *)
let latency_spike_report_of_string s =
  match String.lowercase_ascii (String.trim s) with
  | "internal" -> Spike_report_internal
  | "network" -> Spike_report_network
  | "both" | "all" -> Spike_report_both
  | "none" | "off" -> Spike_report_none
  | other ->
    Logging.warn_f
      ~section
      "Unknown latency_spike_report '%s'; defaulting to 'internal'"
      other;
    Spike_report_internal
;;

(** [reports_internal r] is true when internal pipeline spikes are logged. *)
let reports_internal = function
  | Spike_report_internal | Spike_report_both -> true
  | Spike_report_network | Spike_report_none -> false
;;

(** [reports_network r] is true when network latency spikes should be logged. *)
let reports_network = function
  | Spike_report_network | Spike_report_both -> true
  | Spike_report_internal | Spike_report_none -> false
;;

(** Permitted key sets used by [validate_keys] for strict schema enforcement at each
    nesting level. *)
let known_top_level_keys =
  [ "logging_level"
  ; "logging_sections"
  ; "logging_width"
  ; "cycle_mod"
  ; "latency_window_seconds"
  ; "latency_spike_threshold_us"
  ; "latency_spike_report"
  ; "latency_spike_report_seconds"
  ; "latency_network_spike_threshold_us"
  ; "trading"
  ; "gc"
  ; "oracle"
  ; "fng_check_threshold"
  ; "theme"
  ; "strategy_trace"
  ; "flow_log"
  ; "latency_journal"
  ; "alert_level"
  ]
;;

let known_flow_log_keys =
  [ "enabled"
  ; "min_interval_seconds"
  ; "heartbeat_seconds"
  ; "pulse_seconds"
  ; "price_ticks"
  ]
;;

let known_latency_journal_keys =
  [ "enabled"; "interval_s"; "dir"; "retain_days"; "max_total_mb"; "min_free_mb" ]
;;

let known_gc_keys =
  [ "minor_heap_size"; "space_overhead"; "max_overhead"; "major_heap_increment" ]
;;

(** Permitted keys of the optional top-level "oracle" section (legacy layout) and of
    [trading.defaults.oracle] (grouped layout). All optional; absent keys fall back to
    [Oracle_runtime.default_config]. *)
let known_oracle_keys =
  [ "qty_cap_mult"
  ; "target_survival"
  ; "min_active_dsurv"
  ; "lookback_days"
  ; "refresh_seconds"
  ; "assets"
  ]
;;

(** Keys accepted inside each "oracle"."assets" entry (per-asset overrides, keyed by
    symbol). *)
let known_oracle_asset_keys =
  [ "target_survival"; "min_active_dsurv"; "qty_cap_mult"; "lookback_days" ]
;;

(** Keys accepted inside a [max_exposure] object. [null] disables that component, which
    lets an asset clear a limit inherited from a venue default. *)
let known_exposure_keys = [ "portfolio_pct"; "venue_pct" ]

let known_trading_keys =
  [ "symbol"
  ; "exchange"
  ; "qty"
  ; "grid_interval"
  ; "sell_mult"
  ; "min_usd_balance"
  ; "max_exposure"
  ; "strategy"
  ; "maker_fee"
  ; "taker_fee"
  ; "testnet"
  ; "hedge"
  ; "accumulation_buffer"
  ; "data_feed"
  ; "base_accumulation"
  ; "sell_levels"
  ; "cpu_priority"
  ; "overlay"
  ; "oracle"
  ]
;;

(** Grouped [trading] section. Each asset group has an optional primary [strategy], an
    optional [overlay], and balance-only [inventory] legs. Section names describe the
    role, not an authored strategy; the strategy file is named by [name]. [defaults] is
    shallow-merged into each declaration. *)
let known_grouped_trading_keys = [ "defaults"; "assets" ]

let known_trading_defaults_keys = [ "strategy"; "overlay"; "oracle" ]
let known_asset_group_keys = [ "asset"; "strategy"; "overlay"; "overlays"; "oracle" ]

(** Permitted keys inside a grouped [strategy] section. The file name moves to [name]
    there, so the section reads [strategy.name] rather than [strategy.strategy]. *)
let known_strategy_section_keys =
  List.filter
    (fun k -> not (List.mem k [ "strategy"; "overlay"; "oracle" ]))
    known_trading_keys
  @ [ "name" ]
;;

(** Balance-only inventory legs have no strategy of their own. *)
let known_inventory_keys = [ "exchange"; "symbol"; "testnet" ]

(** Keys of [trading.defaults.oracle]: the global oracle knobs. Per-asset overrides live
    on the asset group, not here. *)
let known_oracle_default_keys =
  [ "target_survival"
  ; "min_active_dsurv"
  ; "qty_cap_mult"
  ; "lookback_days"
  ; "refresh_seconds"
  ]
;;

(** Shallow JSON merge for the grouped layout: objects merge key-by-key, lists and scalars
    replace. *)
let rec json_merge ~base ~override =
  match base, override with
  | `Assoc bs, `Assoc os ->
    let keys =
      List.fold_left
        (fun acc (k, _) -> if List.mem_assoc k acc then acc else acc @ [ k, () ])
        []
        (bs @ os)
    in
    `Assoc
      (List.map
         (fun (k, ()) ->
           match List.assoc_opt k os, List.assoc_opt k bs with
           | Some o, Some b -> k, json_merge ~base:b ~override:o
           | Some o, None -> k, o
           | None, Some b -> k, b
           | None, None -> assert false)
         keys)
  | _, o -> o
;;

(** Replace [key] in a JSON object, preserving key order when the key already exists. *)
let json_set key value = function
  | `Assoc fields ->
    let rec go = function
      | [] -> `Assoc ([ key, value ] @ fields)
      | (k, _) :: _ as rest when String.equal k key -> `Assoc ((k, value) :: List.tl rest)
      | field :: rest ->
        (match go rest with
         | `Assoc out -> `Assoc (field :: out)
         | _ -> assert false)
    in
    go fields
  | other -> other
;;

(** Remove [key] from a JSON object. *)
let json_remove key = function
  | `Assoc fields -> `Assoc (List.filter (fun (k, _) -> not (String.equal k key)) fields)
  | other -> other
;;

(** Logs CRITICAL for each key of [json] not in [allowed]; returns [true] if any unknown
    keys are present. *)
let validate_keys ~context ~allowed json =
  let open Yojson.Basic.Util in
  let actual = json |> to_assoc |> List.map fst in
  let unknown = List.filter (fun k -> not (List.mem k allowed)) actual in
  List.iter
    (fun k -> Logging.critical_f ~section "Unknown config key '%s' in %s" k context)
    unknown;
  unknown <> []
;;

(** Parses "grid_interval": [min; max] list or a numeric/string scalar (promoted to equal
    bounds). Default (1.0, 1.0). *)
let parse_grid_interval json exchange symbol =
  let open Yojson.Basic.Util in
  let default = 1.0, 1.0 in
  let float_of_json = function
    | `Float f -> Some f
    | `Int i -> Some (float_of_int i)
    | `String s ->
      (try Some (float_of_string s) with
       | _ -> None)
    | _ -> None
  in
  match json |> member "grid_interval" with
  | `List [ lo; hi ] ->
    (match float_of_json lo, float_of_json hi with
     | Some a, Some b ->
       let low = min a b in
       let high = max a b in
       low, high
     | _ ->
       Logging.warn_f
         ~section
         "Invalid grid_interval list for %s/%s, using default %.2f-%.2f"
         exchange
         symbol
         (fst default)
         (snd default);
       default)
  | `List _ ->
    Logging.warn_f
      ~section
      "grid_interval must be a two-value list for %s/%s, using default %.2f-%.2f"
      exchange
      symbol
      (fst default)
      (snd default);
    default
  | (`Float _ | `Int _ | `String _) as v ->
    (match float_of_json v with
     | Some x -> x, x
     | None ->
       Logging.warn_f
         ~section
         "Invalid grid_interval value for %s/%s, using default %.2f-%.2f"
         exchange
         symbol
         (fst default)
         (snd default);
       default)
  | _ -> default
;;

(** Parses "accumulation_buffer": [min; max] list or a numeric/string scalar (promoted to
    equal bounds). Default (0.01, 0.01). *)
let parse_accumulation_buffer json exchange symbol =
  let open Yojson.Basic.Util in
  let default = 0.01, 0.01 in
  let float_of_json = function
    | `Float f -> Some f
    | `Int i -> Some (float_of_int i)
    | `String s ->
      (try Some (float_of_string s) with
       | _ -> None)
    | _ -> None
  in
  match json |> member "accumulation_buffer" with
  | `List [ lo; hi ] ->
    (match float_of_json lo, float_of_json hi with
     | Some a, Some b ->
       let low = min a b in
       let high = max a b in
       low, high
     | _ ->
       Logging.warn_f
         ~section
         "Invalid accumulation_buffer list for %s/%s, using default %.2f-%.2f"
         exchange
         symbol
         (fst default)
         (snd default);
       default)
  | `List _ ->
    Logging.warn_f
      ~section
      "accumulation_buffer must be a two-value list for %s/%s, using default %.2f-%.2f"
      exchange
      symbol
      (fst default)
      (snd default);
    default
  | (`Float _ | `Int _ | `String _) as v ->
    (match float_of_json v with
     | Some x -> x, x
     | None ->
       Logging.warn_f
         ~section
         "Invalid accumulation_buffer value for %s/%s, using default %.2f-%.2f"
         exchange
         symbol
         (fst default)
         (snd default);
       default)
  | _ -> default
;;

(** Parses the optional [max_exposure] object. Absent/null = no cap. A component set to
    null disables only that ratio, so an asset can clear a venue-default leg while keeping
    its own. *)
let parse_exposure_limit json =
  let open Yojson.Basic.Util in
  let fail key msg =
    Logging.critical_f ~section "max_exposure.%s: %s" key msg;
    raise Config_schema_error
  in
  match json with
  | `Null -> None
  | `Assoc _ as obj ->
    if validate_keys ~context:"max_exposure" ~allowed:known_exposure_keys obj then raise Config_schema_error;
    let pct key =
      match obj |> member key with
      | `Null -> None
      | `Int i -> Some (float_of_int i)
      | `Float f -> Some f
      | _ -> fail key "expected a number or null"
    in
    let check key = function
      | Some v when (not (Float.is_finite v)) || v < 0.0 ->
        fail key "expected a finite non-negative percentage"
      | _ -> ()
    in
    let portfolio_pct = pct "portfolio_pct" in
    let venue_pct = pct "venue_pct" in
    check "portfolio_pct" portfolio_pct;
    check "venue_pct" venue_pct;
    (match portfolio_pct, venue_pct with
     | None, None -> None
     | _ -> Some { Dio_strategies.Strategy_common.portfolio_pct; venue_pct })
  | _ -> fail "max_exposure" "expected an object or null"
;;

(** Parses one flattened entry of the trading section into a [trading_config]. Validates
    keys and venue restrictions; [raise Config_schema_error] on schema violation. *)
let parse_config json =
  (* [overlays] is the lowered form of additional declarations inside [overlay]; it is not
     an authoring key. *)
  let json = json_remove "overlays" json in
  if validate_keys ~context:"trading entry" ~allowed:known_trading_keys json then raise Config_schema_error;
  let open Yojson.Basic.Util in
  let symbol = json |> member "symbol" |> to_string in
  let exchange =
    json
    |> member "exchange"
    |> to_string_option
    |> Option.value ~default:"kraken"
    |> normalize_exchange
  in
  let exch_id = Dio_exchange.Exchange_intf.Types.exchange_of_string exchange in
  (* testnet/hedge are venue-limited; accumulation_buffer is valid on every venue (Kraken
     runs the same reserved_base accrual; see jacobs_ladder_config.kraken_config). *)
  (match exch_id with
   | Hyperliquid | Ibkr | Lighter | Alpaca | Kraken -> ()
   | Custom _ ->
     let restricted = [ "testnet"; "hedge"; "accumulation_buffer"; "data_feed" ] in
     let actual = json |> to_assoc |> List.map fst in
     let bad = List.filter (fun k -> List.mem k restricted) actual in
     if bad <> []
     then (
       List.iter
         (fun k ->
           Logging.critical_f
             ~section
             "Key '%s' is not valid for exchange '%s' (found in %s/%s)"
             k
             exchange
             exchange
             symbol)
         bad;
       raise Config_schema_error));
  (match exch_id with
   | Hyperliquid -> ()
   | _ ->
     let hl_only = [ "hedge" ] in
     let actual = json |> to_assoc |> List.map fst in
     let bad = List.filter (fun k -> List.mem k hl_only) actual in
     if bad <> []
     then (
       List.iter
         (fun k ->
           Logging.critical_f
             ~section
             "Key '%s' is only valid for hyperliquid (found in %s/%s)"
             k
             exchange
             symbol)
         bad;
       raise Config_schema_error));
  (match exch_id with
   | Hyperliquid | Ibkr | Lighter | Alpaca -> ()
   | Kraken | Custom _ ->
     let actual = json |> to_assoc |> List.map fst in
     if List.mem "testnet" actual
     then (
       Logging.critical_f
         ~section
         "Key 'testnet' is only valid for hyperliquid, ibkr, lighter, and alpaca (found \
          in %s/%s)"
         exchange
         symbol;
       raise Config_schema_error));
  (* An entry without [strategy] is an inventory-only declaration: it contributes a leg to
     a carry overlay but runs no grid. Its grid fields are therefore optional. *)
  let strategy =
    json |> member "strategy" |> to_string_option |> Option.value ~default:""
  in
  (* The strategy file convention is validated by [read_config] (not here) so the pure
     per-entry parser stays side-effect free for tests and tooling. *)
  (* grid_interval carries the hardened search bounds (gi_min, gi_max) walked by the
     oracle's parameter search. *)
  let testnet_default = match exch_id with Ibkr -> true | _ -> false in
  let testnet =
    json |> member "testnet" |> to_bool_option |> Option.value ~default:testnet_default
  in
  (match exch_id with
   | Lighter when testnet ->
     Logging.critical_f
       ~section
       "Lighter has no testnet implementation: 'testnet': true is not supported for \
        %s/%s (remove the key or set it to false)"
       exchange
       symbol;
     raise Config_schema_error
   | _ -> ());
  let grid_interval = parse_grid_interval json exchange symbol in
  let gi_lo, gi_hi = grid_interval in
  if (not (Float.is_finite gi_lo))
     || (not (Float.is_finite gi_hi))
     || gi_lo <= 0.0
     || gi_hi <= 0.0
     || gi_lo >= 100.0
     || gi_hi >= 100.0
  then (
    Logging.critical_f
      ~section
      "grid_interval for %s/%s must be finite and in (0, 100) (got %.6g..%.6g)"
      exchange
      symbol
      gi_lo
      gi_hi;
    raise Config_schema_error);
  let hedge = json |> member "hedge" |> to_bool_option |> Option.value ~default:false in
  let data_feed = json |> member "data_feed" |> to_string_option in
  { exchange
  ; symbol
  ; qty = json |> member "qty" |> to_string_option |> Option.value ~default:"0"
  ; grid_interval
  ; sell_mult =
      json |> member "sell_mult" |> to_string_option |> Option.value ~default:"1.0"
  ; min_usd_balance = json |> member "min_usd_balance" |> to_string_option
  ; max_exposure = parse_exposure_limit (json |> member "max_exposure")
  ; strategy
  ; maker_fee = json |> member "maker_fee" |> to_float_opt
  ; taker_fee = json |> member "taker_fee" |> to_float_opt
  ; testnet
  ; hedge
  ; accumulation_buffer = parse_accumulation_buffer json exchange symbol
  ; data_feed
  ; base_accumulation =
      json |> member "base_accumulation" |> to_bool_option |> Option.value ~default:true
  ; sell_levels =
      json |> member "sell_levels" |> to_bool_option |> Option.value ~default:false
  ; cpu_priority =
      json |> member "cpu_priority" |> to_int_option |> Option.value ~default:0
  }
;;

(** Parses "logging_level"/"logging_sections"/"logging_width". Defaults to INFO and no
    section filters when absent or invalid. *)
let parse_logging_config json : logging_config =
  let open Yojson.Basic.Util in
  let level_str =
    json |> member "logging_level" |> to_string_option |> Option.value ~default:"info"
  in
  let sections_str =
    json |> member "logging_sections" |> to_string_option |> Option.value ~default:""
  in
  let level =
    match Logging.level_of_string level_str with
    | Some lvl -> lvl
    | None ->
      Logging.warn_f
        ~section:"config"
        "Unknown logging level '%s', defaulting to INFO"
        level_str;
      Logging.INFO
  in
  let sections =
    sections_str
    |> String.split_on_char ','
    |> List.map String.trim
    |> List.filter (( <> ) "")
  in
  let width = json |> member "logging_width" |> to_int_option in
  { level; sections; width }
;;

(** [DIO_FLOW_LOG] env kill/boost switch for a quick demo without editing config.json. *)
let flow_log_env_enabled () =
  match Sys.getenv_opt "DIO_FLOW_LOG" with
  | Some s ->
    (match String.lowercase_ascii (String.trim s) with
     | "1" | "true" | "on" | "yes" -> true
     | _ -> false)
  | None -> false
;;

(** Parses the optional "flow_log" object. Absent = disabled unless [DIO_FLOW_LOG] is set.
    Exits on unknown sub-keys. *)
let parse_flow_log_config json : flow_log_config =
  let open Yojson.Basic.Util in
  match json |> member "flow_log" with
  | `Null ->
    { enabled = flow_log_env_enabled ()
    ; min_interval_seconds = 0.2
    ; heartbeat_seconds = 5.0
    ; pulse_seconds = 5.0
    ; price_ticks = true
    }
  | f ->
    if validate_keys ~context:"flow_log" ~allowed:known_flow_log_keys f then raise Config_schema_error;
    let enabled =
      f
      |> member "enabled"
      |> to_bool_option
      |> Option.value ~default:(flow_log_env_enabled ())
    in
    let optf key default = f |> member key |> to_float_opt |> Option.value ~default in
    { enabled
    ; min_interval_seconds = optf "min_interval_seconds" 0.2
    ; heartbeat_seconds = optf "heartbeat_seconds" 5.0
    ; pulse_seconds = optf "pulse_seconds" 5.0
    ; price_ticks =
        f |> member "price_ticks" |> to_bool_option |> Option.value ~default:true
    }
;;

(** [DIO_LATENCY_JOURNAL] env kill switch. Absent = enabled, because the journal is a
    permanent observation tool; the switch exists so a constrained box can turn it off
    without editing config.json. *)
let journal_env_enabled () =
  match Sys.getenv_opt "DIO_LATENCY_JOURNAL" with
  | Some s ->
    (match String.lowercase_ascii (String.trim s) with
     | "0" | "false" | "off" | "no" -> false
     | _ -> true)
  | None -> true
;;

(** Parses the optional "latency_journal" object. Absent = enabled with defaults.
    [DIO_LATENCY_DIR] overrides the directory (tests and sidecars). [interval_s] is
    clamped to at least 5s; the caller additionally clamps it to [latency_window_seconds].
    Exits on unknown sub-keys. *)
let parse_latency_journal_config json : latency_journal_config =
  let open Yojson.Basic.Util in
  let default_dir = Filename.concat (data_dir ()) "latency" in
  let resolve_dir j =
    match Sys.getenv_opt "DIO_LATENCY_DIR" with
    | Some d when String.trim d <> "" -> String.trim d
    | _ ->
      (match j |> member "dir" |> to_string_option with
       | Some d when String.trim d <> "" -> String.trim d
       | _ -> default_dir)
  in
  match json |> member "latency_journal" with
  | `Null ->
    { journal_enabled = journal_env_enabled ()
    ; journal_interval_s = 30.0
    ; journal_dir = resolve_dir (`Assoc [])
    ; journal_retain_days = 14
    ; journal_max_total_mb = 128
    ; journal_min_free_mb = 1024
    }
  | j ->
    if validate_keys ~context:"latency_journal" ~allowed:known_latency_journal_keys j
    then raise Config_schema_error;
    let optf key default = j |> member key |> to_float_opt |> Option.value ~default in
    let opti key default = j |> member key |> to_int_option |> Option.value ~default in
    let interval = optf "interval_s" 30.0 in
    if interval < 5.0
    then
      Logging.warn_f
        ~section
        "latency_journal.interval_s %.1f is below the 5s floor; using 5s"
        interval;
    { journal_enabled =
        j
        |> member "enabled"
        |> to_bool_option
        |> Option.value ~default:(journal_env_enabled ())
    ; journal_interval_s = Float.max 5.0 interval
    ; journal_dir = resolve_dir j
    ; journal_retain_days = max 1 (opti "retain_days" 14)
    ; journal_max_total_mb = max 1 (opti "max_total_mb" 128)
    ; journal_min_free_mb = max 0 (opti "min_free_mb" 1024)
    }
;;

(** Parses the optional "gc" object into OCaml GC tuning parameters. Returns [None] when
    the key is absent. Exits on unknown sub-keys. *)
let parse_gc_config json : gc_config option =
  let open Yojson.Basic.Util in
  match json |> member "gc" with
  | `Null -> None
  | gc_json ->
    if validate_keys ~context:"gc" ~allowed:known_gc_keys gc_json then raise Config_schema_error;
    let minor_heap_size =
      gc_json
      |> member "minor_heap_size"
      |> to_int_option
      |> Option.value ~default:33_554_432
    in
    let space_overhead =
      gc_json |> member "space_overhead" |> to_int_option |> Option.value ~default:120
    in
    let max_overhead =
      (* Compaction backstop. 1_000_000 is the "never compact" sentinel: with it the heap
         keeps whatever slack fragmentation created and every major slice scans that
         slack. 500 (compact when free space exceeds 5x live) only fires on real
         fragmentation, and is affordable now that the latency histograms no longer hold
         ~150MB live. *)
      gc_json |> member "max_overhead" |> to_int_option |> Option.value ~default:500
    in
    let major_heap_increment =
      gc_json
      |> member "major_heap_increment"
      |> to_int_option
      |> Option.value ~default:1048576
    in
    Some
      { minor_heap_size
      ; space_overhead
      ; max_overhead
      ; window_size = 0
      ; allocation_policy = 0
      ; major_heap_increment
      }
;;

let is_hyperliquid exchange = String.equal (normalize_exchange exchange) "hyperliquid"

(** Optional [overlay] object inside a **flat** "trading" entry (legacy layout). The
    grouped layout uses an [overlay] section named by [name] instead; this shape is the
    internal form [flatten_grouped_trading] emits.

    The trading entry is the *inventory leg*: it names the venue/symbol whose held balance
    is hedged. The overlay names the *hedge controller*: [overlay.exchange] (default: the
    owning entry) is the perp venue. A controller is keyed by hedge venue + perp coin, so
    multiple inventory legs (e.g. Kraken BTC and Hyperliquid BTC) attach to one controller
    and therefore one perp position. This is what prevents two overlays from fighting over
    the same short.

    [overlay.symbol] is optional and defaults to the owning symbol for same-venue
    overlays, or [<base>/USDC] on Hyperliquid for cross-venue overlays.

    The hedged quantity is the same whether or not a grid is active. By default it is the
    free spot balance not in pending sell orders, plus the staked balance, excluding
    auto-earn balances backing pending sells; [full_balance_ref] uses the full spot
    holding instead, including the base locked in sell orders. The grid's [reserved_base]
    is part of that spot figure; it is not added separately. The configured overlay ratio
    scales the selected basis.

    This is deliberately generic: the engine does not know what an overlay does, only that
    the named file is loaded and cycled by the controller domain. *)
let known_overlay_keys = [ "strategy"; "inventory_leg"; "exchange"; "symbol"; "params" ]

(** Permitted keys of the [overlay.params] object. These are specific to the built-in
    carry overlay; custom overlays read their own [tunable:] defaults instead. *)
let known_overlay_param_keys =
  [ "start_ratio_pct"
  ; "add_threshold_pct"
  ; "max_ratio_pct"
  ; "short_tp_roe"
  ; "recycle_base_share_pct"
  ; "min_entry_margin_ratio"
  ; "min_liq_mult"
  ; "min_funding_apr"
  ; "min_basis_premium"
  ; "stress_rise"
  ; "stress_buffer"
  ; "full_balance_ref"
  ]
;;

(** One declaration in an [overlay] list. [name] is the strategy file and its config key;
    [params] is a free object because each strategy file defines its own tunables. Engine
    behaviour comes from the strategy file's declared capabilities, never from the name. *)
let known_overlay_item_keys =
  [ "name"; "strategy"; "exchange"; "symbol"; "inventory"; "params" ]
;;

(** [trading.defaults.overlay] is keyed by overlay name, so the key supplies [name]. *)
let known_overlay_default_keys = [ "exchange"; "symbol"; "inventory"; "params" ]

(** Per-asset carry policy. Percentages are whole numbers in config.json (25, 10, 75, 1,
    50); [min_liq_mult] is a multiple of the mark (2.5), [min_entry_margin_ratio] is a
    margin ratio (2.0). Venue leverage is derived from instrument metadata at startup. *)
type overlay_params =
  { start_ratio_pct : float
  ; add_threshold_pct : float
  ; max_ratio_pct : float
  ; short_tp_roe : float
  ; recycle_base_share_pct : float
  ; min_entry_margin_ratio : float
  ; min_liq_mult : float
  ; min_funding_apr : float
  ; min_basis_premium : float
  ; stress_rise : float
  ; stress_buffer : float
  ; full_balance_ref : bool
  (** Reference total spot holdings instead of the accumulated basis. *)
  }

let default_overlay_params =
  { start_ratio_pct = 25.0
  ; add_threshold_pct = 10.0
  ; max_ratio_pct = 75.0
  ; short_tp_roe = 1.0
  ; recycle_base_share_pct = 50.0
  ; min_entry_margin_ratio = 2.0
  ; min_liq_mult = 2.5
  ; min_funding_apr = 0.0
  ; min_basis_premium = 0.0
  ; stress_rise = 0.10
  ; stress_buffer = 0.02
  ; full_balance_ref = false
  }
;;

(** One inventory source feeding a hedge controller. *)
type overlay_leg =
  { ol_strategy : string
  ; ol_exchange : string (** inventory venue *)
  ; ol_symbol : string (** inventory symbol *)
  ; ol_has_grid : bool (** true when the owning entry runs a primary strategy *)
  ; ol_testnet : bool
  }

(** One perp position owner. [oc_legs] are all inventory sources hedged by the same perp. *)
type overlay_controller =
  { oc_strategy : string
  ; oc_hedge_exchange : string
  ; oc_hedge_symbol : string (** controller domain symbol (spot-pair form) *)
  ; oc_hedge_coin : string (** perp coin, e.g. [BTC] *)
  ; oc_params : overlay_params
  ; oc_legs : overlay_leg list
  ; oc_testnet : bool
  ; oc_has_hl_spot_leg : bool
  (** true when a leg is on Hyperliquid. Classification only: recycle profit is credited
      as quote on every controller, so this is logged as [hl_leg]. *)
  }

(** Controllers in config.json first-seen order. *)
let overlay_controllers : overlay_controller list ref = ref []

(** Generic overlay-strategy instances, owned by a grid entry. *)
type overlay_instance =
  { oi_id : string
  ; oi_strategy : string
  ; oi_exchange : string
  ; oi_symbol : string
  ; oi_owner_exchange : string
  ; oi_owner_symbol : string
  ; oi_params : Yojson.Basic.t
  ; oi_capabilities : string list
  (** Capabilities declared by the strategy file. Populated during [read_config]; empty
      for fixtures that never load a file. *)
  ; oi_inventory_legs : (string * string) list
  (** Extra balance-only [inventory] legs declared on this overlay. The hedge sums them
      with its owner leg for the accumulated-inventory cap. *)
  }

let overlay_instances : overlay_instance list ref = ref []
let get_overlay_instances () = !overlay_instances

let overlay_instance_key ~owner_exchange ~owner_symbol ~id =
  normalize_exchange owner_exchange ^ "|" ^ owner_symbol ^ "|" ^ id
;;

let get_overlay_instances_for ~exchange ~symbol =
  let exchange = normalize_exchange exchange in
  List.filter
    (fun (o : overlay_instance) ->
      String.equal (normalize_exchange o.oi_owner_exchange) exchange
      && String.equal o.oi_owner_symbol symbol)
    !overlay_instances
;;

(** Legs in config.json order. *)
let overlay_legs : overlay_leg list ref = ref []

let hedge_key ~exchange ~coin =
  normalize_exchange exchange ^ "|" ^ String.uppercase_ascii coin
;;

let controller_key (c : overlay_controller) =
  hedge_key ~exchange:c.oc_hedge_exchange ~coin:c.oc_hedge_coin
;;

let get_overlay_controllers () = !overlay_controllers

(** The controller owned by the domain at [(exchange, symbol)]. The domain symbol is the
    hedge symbol; the key is the perp coin, so [BTC] and [BTC/USDC] resolve identically. *)
let get_overlay_controller ~exchange ~symbol =
  let key = hedge_key ~exchange ~coin:(base_coin_of_symbol symbol) in
  List.find_opt (fun c -> String.equal (controller_key c) key) !overlay_controllers
;;

let get_overlay_legs ~exchange ~symbol =
  match get_overlay_controller ~exchange ~symbol with
  | Some c -> c.oc_legs
  | None -> []
;;

(** Every venue/symbol holding this primary asset: the primary leg first, then the overlay
    inventory legs attached to it. Used by [max_exposure.portfolio_pct] so the numerator
    spans the same inventory the parent strategy actually owns. *)
let inventory_legs_for ~exchange ~symbol =
  let exchange = normalize_exchange exchange in
  let same_leg (l : overlay_leg) =
    String.equal (normalize_exchange l.ol_exchange) exchange
    && String.equal l.ol_symbol symbol
  in
  let legs =
    match
      List.find_opt
        (fun (c : overlay_controller) -> List.exists same_leg c.oc_legs)
        !overlay_controllers
    with
    | Some c ->
      (exchange, symbol)
      :: List.map (fun l -> normalize_exchange l.ol_exchange, l.ol_symbol) c.oc_legs
    | None ->
      (exchange, symbol)
      :: List.map
           (fun (exchange, symbol) -> normalize_exchange exchange, symbol)
           (List.concat_map
              (fun (oi : overlay_instance) -> oi.oi_inventory_legs)
              (get_overlay_instances_for ~exchange ~symbol))
  in
  let seen = Hashtbl.create 8 in
  List.filter
    (fun (exchange, symbol) ->
      let key = exchange ^ "|" ^ base_coin_of_symbol symbol in
      if Hashtbl.mem seen key
      then false
      else (
        Hashtbl.replace seen key ();
        true))
    legs
;;

let find_leg ~exchange ~symbol =
  let exchange = normalize_exchange exchange in
  List.find_opt
    (fun l -> String.equal l.ol_exchange exchange && String.equal l.ol_symbol symbol)
    !overlay_legs
;;

let get_overlay_strategy ~exchange ~symbol =
  Option.map (fun l -> l.ol_strategy) (find_leg ~exchange ~symbol)
;;

let get_overlay_params ~exchange ~symbol =
  match get_overlay_controller ~exchange ~symbol with
  | Some c -> c.oc_params
  | None ->
    (match find_leg ~exchange ~symbol with
     | Some l ->
       (match
          List.find_opt
            (fun c ->
              List.exists
                (fun x ->
                  String.equal x.ol_exchange l.ol_exchange
                  && String.equal x.ol_symbol l.ol_symbol)
                c.oc_legs)
            !overlay_controllers
        with
        | Some c -> c.oc_params
        | None -> default_overlay_params)
     | None -> default_overlay_params)
;;

(** True for a [trading] entry that only feeds a carry overlay and runs no grid. *)
let is_inventory_only ~exchange ~symbol =
  match find_leg ~exchange ~symbol with
  | Some l -> not l.ol_has_grid
  | None -> false
;;

let params_equal a b =
  let eq x y = Float.abs (x -. y) <= 1e-9 in
  eq a.start_ratio_pct b.start_ratio_pct
  && eq a.add_threshold_pct b.add_threshold_pct
  && eq a.max_ratio_pct b.max_ratio_pct
  && eq a.short_tp_roe b.short_tp_roe
  && eq a.recycle_base_share_pct b.recycle_base_share_pct
  && eq a.min_entry_margin_ratio b.min_entry_margin_ratio
  && eq a.min_liq_mult b.min_liq_mult
  && eq a.min_funding_apr b.min_funding_apr
  && eq a.min_basis_premium b.min_basis_premium
  && eq a.stress_rise b.stress_rise
  && eq a.stress_buffer b.stress_buffer
  && Bool.equal a.full_balance_ref b.full_balance_ref
;;

let config_error context fmt =
  Printf.ksprintf
    (fun msg ->
      Logging.critical_f ~section "%s: %s" context msg;
      raise Config_schema_error)
    fmt
;;

let require_object ~context = function
  | `Assoc _ as j -> j
  | _ -> config_error context "expected an object"
;;

let require_string ~context json key =
  match json |> Yojson.Basic.Util.member key |> Yojson.Basic.Util.to_string_option with
  | Some s when String.trim s <> "" -> s
  | _ -> config_error context "missing required string '%s'" key
;;

(** Merge an overlay declaration over its per-strategy defaults. [params] merges
    key-by-key so an asset can override one tunable without repeating the rest. *)
let merge_overlay_item ~base ~override =
  let merged = json_merge ~base ~override in
  match
    ( base |> Yojson.Basic.Util.member "params"
    , override |> Yojson.Basic.Util.member "params" )
  with
  | `Assoc _, `Assoc _ ->
    json_set
      "params"
      (json_merge
         ~base:(base |> Yojson.Basic.Util.member "params")
         ~override:(override |> Yojson.Basic.Util.member "params"))
      merged
  | _ -> merged
;;

let overlay_item_params ~context item =
  match item |> Yojson.Basic.Util.member "params" with
  | `Assoc _ as p -> p
  | `Null -> `Assoc []
  | _ -> config_error context "'params' must be an object"
;;

let overlay_item_symbol item =
  item |> Yojson.Basic.Util.member "symbol" |> Yojson.Basic.Util.to_string_option
;;

(** The flat [overlay] object the carry controller consumes, built from a declaration. *)
let controller_overlay_json ~context ~name item =
  let exchange =
    item |> Yojson.Basic.Util.member "exchange" |> Yojson.Basic.Util.to_string_option
  in
  `Assoc
    ([ "strategy", `String name ]
     @ (match exchange with
        | Some e -> [ "exchange", `String e ]
        | None -> [])
     @ (match overlay_item_symbol item with
        | Some s -> [ "symbol", `String s ]
        | None -> [])
     @ [ "params", overlay_item_params ~context item ])
;;

(** The generic overlay instance for an additional strategy on the same asset. *)
let instance_overlay_json ~context ~name item =
  let exchange = require_string ~context item "exchange" in
  `Assoc
    ([ "name", `String name; "exchange", `String exchange ]
     @ (match overlay_item_symbol item with
        | Some s -> [ "symbol", `String s ]
        | None -> [])
     @ (match item |> Yojson.Basic.Util.member "inventory" with
        | `List legs -> [ "inventory", `List legs ]
        | _ -> [])
     @ [ "params", overlay_item_params ~context item ])
;;

(** Pre-list configs put the carry params directly on the overlay object. Hoist them under
    [params] so both spellings keep working. *)
let hoist_overlay_params item =
  let flat, _ =
    List.partition
      (fun (k, _) -> List.mem k known_overlay_param_keys)
      (Yojson.Basic.Util.to_assoc item)
  in
  if flat = []
  then item
  else (
    let params =
      match item |> Yojson.Basic.Util.member "params" with
      | `Assoc _ as p -> json_merge ~base:(`Assoc flat) ~override:p
      | _ -> `Assoc flat
    in
    let item = List.fold_left (fun acc (k, _) -> json_remove k acc) item flat in
    json_set "params" params item)
;;

(** Normalize one [overlay] declaration. The name selects the strategy file and the params
    defaults; the file's capabilities select engine behaviour. *)
let normalize_overlay_item ~context ~defaults item =
  let item = require_object ~context item |> hoist_overlay_params in
  let name_of key =
    match item |> Yojson.Basic.Util.member key |> Yojson.Basic.Util.to_string_option with
    | Some n when String.trim n <> "" -> Some (String.trim n)
    | _ -> None
  in
  let name =
    match name_of "name" with
    | Some n -> n
    | None ->
      (match name_of "strategy" with
       | Some n -> n
       | None -> config_error context "missing required string 'name'")
  in
  let base =
    match defaults |> Yojson.Basic.Util.member name with
    | `Assoc _ as d -> d
    | _ -> `Assoc []
  in
  let item = merge_overlay_item ~base ~override:item in
  let item = json_set "name" (`String name) (json_remove "strategy" item) in
  if validate_keys ~context ~allowed:known_overlay_item_keys item then raise Config_schema_error;
  name, item
;;

(** [overlay] accepts one object (the inventory hedge) or a list of instances. The shape
    is the controller marker; no name is special. *)
let normalize_overlay_items ~context ~defaults json =
  let items =
    match json with
    | `Null -> []
    | `Assoc _ as item -> [ true, item ]
    | `List items -> List.map (fun item -> false, item) items
    | _ -> config_error context "'overlay' must be an object or an array of objects"
  in
  List.map
    (fun (is_controller, item) ->
      is_controller, normalize_overlay_item ~context ~defaults item)
    items
;;

(** At most one inventory-hedge controller per asset. *)
let overlay_controller_item ~context items =
  match List.filter (fun (is_controller, _) -> is_controller) items with
  | [] -> None
  | [ (_, item) ] -> Some item
  | _ -> config_error context "declares more than one inventory hedge overlay"
;;

(** Lower a flat entry's [overlay] list to the internal controller + instance shape. The
    grouped layout does this with defaults and inventory legs; a flat entry has neither. *)
let normalize_flat_entry entry =
  let items =
    normalize_overlay_items
      ~context:"overlay"
      ~defaults:(`Assoc [])
      (entry |> Yojson.Basic.Util.member "overlay")
  in
  let extra =
    match entry |> Yojson.Basic.Util.member "overlays" with
    | `List items ->
      List.map
        (fun item ->
          false, normalize_overlay_item ~context:"overlays" ~defaults:(`Assoc []) item)
        items
    | `Null -> []
    | _ -> config_error "overlays" "'overlays' must be an array"
  in
  match items @ extra with
  | [] -> entry
  | _ ->
    let controller =
      match overlay_controller_item ~context:"overlay" items with
      | Some (name, item) -> Some (controller_overlay_json ~context:"overlay" ~name item)
      | None -> None
    in
    let generics =
      List.filter_map
        (fun (is_controller, (name, item)) ->
          if is_controller
          then None
          else Some (instance_overlay_json ~context:"overlay" ~name item))
        items
    in
    let entry =
      match controller with
      | Some c -> json_set "overlay" c entry
      | None -> json_remove "overlay" entry
    in
    if generics = [] then entry else json_set "overlays" (`List generics) entry
;;

(** Flatten the grouped [trading] section into the flat entry list the engine consumes.

    One group = one asset. [strategy] is the primary section; [overlay] is a list of
    overlay declarations. The object form is the inventory hedge; a list (or an [overlays]
    list beside the object) lowers to generic instances attached to the primary entry.
    [inventory] legs are balance-only. The group's [oracle] rides on the primary entry for
    {!parse_oracle_config}. A flat [trading] array is lowered the same way, minus defaults
    and inventory legs. *)
let flatten_grouped_trading json =
  let open Yojson.Basic.Util in
  let section = json |> member "trading" in
  match section with
  | `List entries -> `List (List.map normalize_flat_entry entries)
  | `Assoc _ ->
    if validate_keys ~context:"trading" ~allowed:known_grouped_trading_keys section
    then raise Config_schema_error;
    let defaults =
      match section |> member "defaults" with
      | `Assoc _ as d ->
        if validate_keys
             ~context:"trading.defaults"
             ~allowed:known_trading_defaults_keys
             d
        then raise Config_schema_error;
        d
      | _ -> `Assoc []
    in
    let strategy_defaults =
      match defaults |> member "strategy" with
      | `Assoc _ as g ->
        List.iter
          (fun (venue, d) ->
            if validate_keys
                 ~context:(Printf.sprintf "trading.defaults.strategy.%s" venue)
                 ~allowed:known_strategy_section_keys
                 d
            then raise Config_schema_error)
          (to_assoc g);
        g
      | _ -> `Assoc []
    in
    let overlay_defaults =
      match defaults |> member "overlay" with
      | `Assoc _ as c ->
        List.iter
          (fun (name, d) ->
            match d with
            | `Assoc _ ->
              if validate_keys
                   ~context:(Printf.sprintf "trading.defaults.overlay.%s" name)
                   ~allowed:known_overlay_default_keys
                   d
              then raise Config_schema_error
            | _ ->
              config_error
                (Printf.sprintf "trading.defaults.overlay.%s" name)
                "expected an object")
          (to_assoc c);
        c
      | `Null -> `Assoc []
      | _ ->
        config_error "trading.defaults.overlay" "expected an object keyed by overlay name"
    in
    (match defaults |> member "oracle" with
     | `Assoc _ as o ->
       if validate_keys
            ~context:"trading.defaults.oracle"
            ~allowed:known_oracle_default_keys
            o
       then raise Config_schema_error
     | _ -> ());
    let groups =
      match section |> member "assets" with
      | `List gs -> gs
      | `Null -> []
      | _ -> config_error "trading.assets" "expected an array"
    in
    let out = ref [] in
    List.iter
      (fun group ->
        let group = require_object ~context:"trading.assets[]" group in
        if validate_keys
             ~context:"trading asset group"
             ~allowed:known_asset_group_keys
             group
        then raise Config_schema_error;
        let asset = require_string ~context:"trading asset group" group "asset" in
        let group_oracle =
          match group |> member "oracle" with
          | `Assoc _ as o ->
            if validate_keys
                 ~context:(Printf.sprintf "oracle for asset '%s'" asset)
                 ~allowed:known_oracle_asset_keys
                 o
            then raise Config_schema_error;
            o
          | `Null -> `Null
          | _ -> config_error "trading asset group" "'oracle' must be an object"
        in
        let overlay_context = Printf.sprintf "overlay for asset '%s'" asset in
        let overlay_items =
          normalize_overlay_items
            ~context:overlay_context
            ~defaults:overlay_defaults
            (group |> member "overlay")
        in
        let extra_overlay_items =
          match group |> member "overlays" with
          | `List items ->
            List.map
              (fun item ->
                ( false
                , normalize_overlay_item
                    ~context:overlay_context
                    ~defaults:overlay_defaults
                    item ))
              items
          | `Null -> []
          | _ -> config_error overlay_context "'overlays' must be an array"
        in
        let all_items = overlay_items @ extra_overlay_items in
        let inventory_of context item =
          match item |> member "inventory" with
          | `List legs -> legs
          | `Null -> []
          | _ ->
            config_error overlay_context "'inventory' for %s must be an array" context
        in
        let controller_item =
          overlay_controller_item ~context:overlay_context all_items
        in
        let overlay_json =
          match controller_item with
          | Some (name, item) ->
            Some (controller_overlay_json ~context:overlay_context ~name item)
          | None -> None
        in
        let overlays_section =
          List.filter_map
            (fun (is_controller, (name, item)) ->
              if is_controller
              then None
              else Some (instance_overlay_json ~context:overlay_context ~name item))
            all_items
        in
        let inventory =
          match controller_item with
          | Some (_, item) -> inventory_of "the controller" item
          | None -> []
        in
        let generic_inventory_items =
          List.concat_map
            (fun (is_controller, (name, item)) ->
              if is_controller
              then []
              else
                List.map
                  (fun leg -> name, leg)
                  (inventory_of ("overlay '" ^ name ^ "'") item))
            all_items
        in
        let has_strategy =
          match group |> member "strategy" with
          | `Assoc _ -> true
          | `Null -> false
          | _ -> config_error "trading asset group" "'strategy' must be an object"
        in
        if (not has_strategy) && Option.is_none overlay_json && overlays_section = []
        then
          config_error
            ("trading asset '" ^ asset ^ "'")
            "needs a 'strategy' or an 'overlay'";
        if overlays_section <> [] && not has_strategy
        then
          config_error
            ("trading asset '" ^ asset ^ "'")
            "'overlay' strategies require a primary 'strategy' section";
        if (match group_oracle with
            | `Null -> false
            | _ -> true)
           && not has_strategy
        then
          config_error
            ("trading asset '" ^ asset ^ "'")
            "'oracle' requires a 'strategy' section (oracle sizing is per \
             primary              strategy symbol)";
        (match group |> member "strategy" with
         | `Assoc _ as g ->
           let exchange =
             require_string ~context:("strategy for asset '" ^ asset ^ "'") g "exchange"
           in
           let base =
             match strategy_defaults |> member exchange with
             | `Assoc _ as d -> d
             | _ -> `Assoc []
           in
           let g = json_merge ~base ~override:g in
           ignore
             (require_string ~context:("strategy for asset '" ^ asset ^ "'") g "symbol");
           let name =
             require_string ~context:("strategy for asset '" ^ asset ^ "'") g "name"
           in
           let g = json_set "strategy" (`String name) (json_remove "name" g) in
           let g =
             match group_oracle with
             | `Assoc _ as o ->
               let existing =
                 match g |> member "oracle" with
                 | `Assoc _ as e -> e
                 | _ -> `Assoc []
               in
               json_set "oracle" (json_merge ~base:existing ~override:o) g
             | _ -> g
           in
           let g =
             match overlay_json with
             | Some o -> json_set "overlay" o g
             | None -> g
           in
           let g =
             if overlays_section = []
             then g
             else json_set "overlays" (`List overlays_section) g
           in
           out := g :: !out
         | _ -> ());
        (match overlay_json with
         | Some overlay_json ->
           if (not has_strategy) && inventory = []
           then
             config_error
               overlay_context
               "has no legs: add a strategy or an inventory entry";
           List.iter
             (fun inv ->
               let inv = require_object ~context:"overlay.inventory[]" inv in
               if validate_keys
                    ~context:("inventory leg for asset '" ^ asset ^ "'")
                    ~allowed:known_inventory_keys
                    inv
               then raise Config_schema_error;
               ignore
                 (require_string
                    ~context:("inventory leg for asset '" ^ asset ^ "'")
                    inv
                    "exchange");
               ignore
                 (require_string
                    ~context:("inventory leg for asset '" ^ asset ^ "'")
                    inv
                    "symbol");
               out := json_set "overlay" overlay_json inv :: !out)
             inventory
         | None -> ());
        (* Balance-only legs: emitted as entries so their venue feeds start; the marker
           registers the leg without creating a second overlay instance. *)
        List.iter
          (fun (overlay_name, inv) ->
            let inv = require_object ~context:"overlay.inventory[]" inv in
            if validate_keys
                 ~context:("inventory leg for asset '" ^ asset ^ "'")
                 ~allowed:known_inventory_keys
                 inv
            then raise Config_schema_error;
            ignore
              (require_string
                 ~context:("inventory leg for asset '" ^ asset ^ "'")
                 inv
                 "exchange");
            ignore
              (require_string
                 ~context:("inventory leg for asset '" ^ asset ^ "'")
                 inv
                 "symbol");
            out
            := json_set "overlay" (`Assoc [ "inventory_leg", `String overlay_name ]) inv
               :: !out)
          generic_inventory_items)
      groups;
    `List (List.rev !out)
  | _ -> `List []
;;

(** The flat trading entry list for either layout. Grouped sections are flattened; legacy
    arrays pass through. *)
let trading_entries_json json = flatten_grouped_trading json

let parse_overlays_from_trading trading_json =
  overlay_controllers := [];
  overlay_legs := [];
  let open Yojson.Basic.Util in
  let params_of_overlay overlay =
    let p name default =
      match overlay |> member "params" with
      | `Assoc _ as params ->
        (match params |> member name with
         | (`Int _ | `Float _) as v -> Option.value (to_float_opt v) ~default
         | _ -> default)
      | _ -> default
    in
    let b name default =
      match overlay |> member "params" with
      | `Assoc _ as params ->
        (match params |> member name with
         | `Bool v -> v
         | _ -> default)
      | _ -> default
    in
    { start_ratio_pct = p "start_ratio_pct" default_overlay_params.start_ratio_pct
    ; add_threshold_pct = p "add_threshold_pct" default_overlay_params.add_threshold_pct
    ; max_ratio_pct = p "max_ratio_pct" default_overlay_params.max_ratio_pct
    ; short_tp_roe = p "short_tp_roe" default_overlay_params.short_tp_roe
    ; recycle_base_share_pct =
        p "recycle_base_share_pct" default_overlay_params.recycle_base_share_pct
    ; min_entry_margin_ratio =
        p "min_entry_margin_ratio" default_overlay_params.min_entry_margin_ratio
    ; min_liq_mult = p "min_liq_mult" default_overlay_params.min_liq_mult
    ; min_funding_apr =
        p "min_funding_apr" default_overlay_params.min_funding_apr
    ; min_basis_premium =
        p "min_basis_premium" default_overlay_params.min_basis_premium
    ; stress_rise = p "stress_rise" default_overlay_params.stress_rise
    ; stress_buffer = p "stress_buffer" default_overlay_params.stress_buffer
    ; full_balance_ref = b "full_balance_ref" default_overlay_params.full_balance_ref
    }
  in
  let controllers = ref [] in
  let find_controller ~exchange ~coin =
    let key = hedge_key ~exchange ~coin in
    List.find_opt (fun c -> String.equal (controller_key c) key) !controllers
  in
  let register_leg ~owner_exchange ~owner_symbol ~owner_strategy ~owner_testnet overlay =
    let strategy =
      overlay |> member "strategy" |> to_string_option |> Option.value ~default:""
    in
    if strategy <> ""
    then (
      let declared_hedge =
        overlay
        |> member "exchange"
        |> to_string_option
        |> Option.map normalize_exchange
        |> Option.value ~default:owner_exchange
      in
      let candidate_symbol =
        match overlay |> member "symbol" |> to_string_option with
        | Some s -> s
        | None ->
          if String.equal declared_hedge owner_exchange
          then owner_symbol
          else if is_hyperliquid declared_hedge
          then base_coin_of_symbol owner_symbol ^ "/USDC"
          else owner_symbol
      in
      let hedge_symbol =
        if is_hyperliquid declared_hedge && not (String.contains candidate_symbol '/')
        then candidate_symbol ^ "/USDC"
        else candidate_symbol
      in
      let hedge_coin = base_coin_of_symbol hedge_symbol in
      let has_grid = owner_strategy <> "" in
      let params = params_of_overlay overlay in
      let leg =
        { ol_strategy = strategy
        ; ol_exchange = owner_exchange
        ; ol_symbol = owner_symbol
        ; ol_has_grid = has_grid
        ; ol_testnet = owner_testnet
        }
      in
      (match find_leg ~exchange:owner_exchange ~symbol:owner_symbol with
       | Some _ ->
         Logging.critical_f
           ~section
           "Duplicate carry inventory leg %s/%s: each venue/asset may feed only one \
            hedge controller"
           owner_exchange
           owner_symbol;
         raise Config_schema_error
       | None -> ());
      overlay_legs := leg :: !overlay_legs;
      match find_controller ~exchange:declared_hedge ~coin:hedge_coin with
      | Some c ->
        if not (String.equal c.oc_strategy strategy)
        then (
          Logging.critical_f
            ~section
            "Carry controller %s/%s declares strategy '%s' but leg %s/%s declares '%s'; \
             all legs of one hedge must share one overlay strategy"
            c.oc_hedge_exchange
            c.oc_hedge_symbol
            c.oc_strategy
            owner_exchange
            owner_symbol
            strategy;
          raise Config_schema_error);
        if not (params_equal c.oc_params params)
        then (
          Logging.critical_f
            ~section
            "Carry controller %s/%s has conflicting params: leg %s/%s differs from the \
             first leg. Legs of one hedge must share the same params."
            c.oc_hedge_exchange
            c.oc_hedge_symbol
            owner_exchange
            owner_symbol;
          raise Config_schema_error);
        let updated =
          { c with
            oc_legs = c.oc_legs @ [ leg ]
          ; oc_testnet = c.oc_testnet || owner_testnet
          ; oc_has_hl_spot_leg = c.oc_has_hl_spot_leg || is_hyperliquid owner_exchange
          }
        in
        controllers
        := List.map
             (fun x ->
               if String.equal (controller_key x) (controller_key c) then updated else x)
             !controllers
      | None ->
        controllers
        := !controllers
           @ [ { oc_strategy = strategy
               ; oc_hedge_exchange = declared_hedge
               ; oc_hedge_symbol = hedge_symbol
               ; oc_hedge_coin = hedge_coin
               ; oc_params = params
               ; oc_legs = [ leg ]
               ; oc_testnet = owner_testnet
               ; oc_has_hl_spot_leg = is_hyperliquid owner_exchange
               }
             ])
  in
  let entries =
    match trading_json with
    | `List entries -> entries
    | _ -> []
  in
  List.iter
    (fun entry ->
      match entry |> member "overlay" with
      | `Assoc _ as overlay ->
        let owner_exchange =
          entry
          |> member "exchange"
          |> to_string_option
          |> Option.value ~default:"kraken"
          |> normalize_exchange
        in
        let owner_symbol = entry |> member "symbol" |> to_string in
        let owner_strategy =
          entry |> member "strategy" |> to_string_option |> Option.value ~default:""
        in
        let owner_testnet =
          entry |> member "testnet" |> to_bool_option |> Option.value ~default:false
        in
        if validate_keys
             ~context:(Printf.sprintf "overlay for %s/%s" owner_exchange owner_symbol)
             ~allowed:known_overlay_keys
             overlay
        then raise Config_schema_error;
        (match overlay |> member "strategy" |> to_string_option with
         | Some strategy when String.trim strategy <> "" ->
           (match overlay |> member "params" with
            | `Assoc _ as params ->
              if validate_keys
                   ~context:
                     (Printf.sprintf
                        "overlay params for %s/%s"
                        owner_exchange
                        owner_symbol)
                   ~allowed:known_overlay_param_keys
                   params
              then raise Config_schema_error
            | _ -> ());
           register_leg
             ~owner_exchange
             ~owner_symbol
             ~owner_strategy
             ~owner_testnet
             overlay
         | _ ->
           (* Balance-only leg: accepted as inventory-only; owns no controller or
              instance. The declaring overlay sums it into its hedge cap. *)
           (match overlay |> member "inventory_leg" |> to_string_option with
            | Some strategy ->
              (match find_leg ~exchange:owner_exchange ~symbol:owner_symbol with
               | Some _ ->
                 Logging.critical_f
                   ~section
                   "Duplicate inventory leg %s/%s: each venue/asset may feed only one \
                    hedge"
                   owner_exchange
                   owner_symbol;
                 raise Config_schema_error
               | None ->
                 overlay_legs
                 := { ol_strategy = strategy
                    ; ol_exchange = owner_exchange
                    ; ol_symbol = owner_symbol
                    ; ol_has_grid = not (String.equal owner_strategy "")
                    ; ol_testnet = owner_testnet
                    }
                    :: !overlay_legs)
            | _ -> ()))
      | _ -> ())
    entries;
  overlay_legs := List.rev !overlay_legs;
  overlay_controllers := !controllers
;;

(** Parses overlay declarations from either layout. Grouped sections are flattened first. *)
let parse_overlays json = parse_overlays_from_trading (trading_entries_json json)

(** Parses additional overlay-strategy instances from the flattened trading entries. *)
let parse_overlay_instances_from_trading trading_json =
  overlay_instances := [];
  let open Yojson.Basic.Util in
  let entries =
    match trading_json with
    | `List entries -> entries
    | _ -> []
  in
  let instances = ref [] in
  List.iter
    (fun entry ->
      match entry |> member "overlays" with
      | `List overlays ->
        let owner_exchange =
          entry
          |> member "exchange"
          |> to_string_option
          |> Option.value ~default:"kraken"
          |> normalize_exchange
        in
        let owner_symbol = entry |> member "symbol" |> to_string in
        if String.equal owner_symbol ""
        then config_error "overlays" "owning entry has no symbol";
        let owner_strategy =
          entry |> member "strategy" |> to_string_option |> Option.value ~default:""
        in
        if String.equal owner_strategy ""
        then
          config_error
            ("overlay for " ^ owner_exchange ^ "/" ^ owner_symbol)
            "requires a primary strategy (overlay orders are driven by its events)";
        List.iter
          (fun overlay_json ->
            let o = require_object ~context:"overlays[]" overlay_json in
            let strategy =
              match o |> member "strategy" |> to_string_option with
              | Some s when String.trim s <> "" -> String.trim s
              | _ ->
                (match o |> member "name" |> to_string_option with
                 | Some s when String.trim s <> "" -> String.trim s
                 | _ ->
                   config_error
                     ("overlays for " ^ owner_exchange ^ "/" ^ owner_symbol)
                     "missing required 'name' or 'strategy'")
            in
            let exchange =
              o
              |> member "exchange"
              |> to_string_option
              |> Option.map normalize_exchange
              |> Option.value ~default:""
            in
            if String.equal exchange ""
            then config_error ("overlay " ^ strategy) "missing required string 'exchange'";
            let symbol =
              o
              |> member "symbol"
              |> to_string_option
              |> Option.value ~default:(base_coin_of_symbol owner_symbol)
            in
            let id =
              o |> member "id" |> to_string_option |> Option.value ~default:strategy
            in
            let params =
              match o |> member "params" with
              | `Assoc _ as p -> p
              | `Null -> `Assoc []
              | _ -> config_error ("overlay " ^ strategy) "'params' must be an object"
            in
            let context =
              "overlay inventory for " ^ owner_exchange ^ "/" ^ owner_symbol
            in
            let inventory_legs =
              match o |> member "inventory" with
              | `List legs ->
                List.map
                  (fun leg ->
                    let leg = require_object ~context leg in
                    if validate_keys ~context ~allowed:known_inventory_keys leg
                    then raise Config_schema_error;
                    ( require_string ~context leg "exchange"
                    , require_string ~context leg "symbol" ))
                  legs
              | `Null -> []
              | _ -> config_error context "'inventory' must be an array"
            in
            let instance =
              { oi_id = id
              ; oi_strategy = strategy
              ; oi_exchange = exchange
              ; oi_symbol = symbol
              ; oi_owner_exchange = owner_exchange
              ; oi_owner_symbol = owner_symbol
              ; oi_params = params
              ; oi_capabilities = []
              ; oi_inventory_legs = inventory_legs
              }
            in
            let key = overlay_instance_key ~owner_exchange ~owner_symbol ~id in
            if List.exists
                 (fun (x : overlay_instance) ->
                   String.equal
                     (overlay_instance_key
                        ~owner_exchange:x.oi_owner_exchange
                        ~owner_symbol:x.oi_owner_symbol
                        ~id:x.oi_id)
                     key)
                 !instances
            then
              config_error
                ("overlay " ^ strategy)
                "duplicate overlay instance id for this asset"
            else instances := instance :: !instances)
          overlays
      | `Null -> ()
      | _ -> config_error "overlays" "expected an array")
    entries;
  overlay_instances := List.rev !instances
;;

(** Parses overlay instances from either layout. *)
let parse_overlay_instances json =
  parse_overlay_instances_from_trading (trading_entries_json json)
;;

let asset_overrides_of_json ~context entry =
  let open Yojson.Basic.Util in
  if validate_keys ~context ~allowed:known_oracle_asset_keys entry then raise Config_schema_error;
  let okey key = entry |> member key |> to_float_opt in
  let okey_days key =
    match entry |> member key with
    | `Int i -> Some i
    | `Float f -> Some (int_of_float f)
    | _ -> None
  in
  ({ target_survival = okey "target_survival"
   ; min_active_dsurv = okey "min_active_dsurv"
   ; qty_cap_mult = okey "qty_cap_mult"
   ; lookback_days = okey_days "lookback_days"
   }
   : Dio_oracle.Oracle_runtime.asset_overrides)
;;

(** Parses the oracle configuration from either layout.

    Grouped layout: global defaults live in [trading.defaults.oracle]; per-asset overrides
    live on the asset group and ride the flattened strategy entry, so an override is never
    separated from the asset it sizes.

    Legacy layout: top-level ["oracle"] with ["assets"] remains accepted. *)
let parse_oracle_config json : Dio_oracle.Oracle_runtime.runtime_config option =
  let open Yojson.Basic.Util in
  let grouped =
    match json |> member "trading" with
    | `Assoc _ -> true
    | _ -> false
  in
  (match grouped, json |> member "oracle" with
   | true, `Assoc _ ->
     Logging.critical_f
       ~section
       "Top-level 'oracle' is not used with grouped trading: put global defaults in \
        trading.defaults.oracle and per-asset overrides on the asset group";
     raise Config_schema_error
   | _ -> ());
  let defaults_json =
    match json |> member "trading" with
    | `Assoc _ ->
      (match json |> member "trading" |> member "defaults" |> member "oracle" with
       | `Assoc _ as o -> o
       | _ -> `Assoc [])
    | _ ->
      (match json |> member "oracle" with
       | `Assoc _ as o -> o
       | _ -> `Assoc [])
  in
  if validate_keys ~context:"oracle defaults" ~allowed:known_oracle_keys defaults_json
  then raise Config_schema_error;
  let legacy_assets =
    match json |> member "oracle" with
    | `Assoc fields ->
      (match List.assoc_opt "assets" fields with
       | Some (`Assoc a) -> a
       | _ -> [])
    | _ -> []
  in
  let inline_assets =
    trading_entries_json json
    |> to_list
    |> List.filter_map (fun entry ->
      match entry |> member "oracle", entry |> member "symbol" with
      | (`Assoc _ as o), `String symbol -> Some (symbol, o)
      | _ -> None)
  in
  let assets =
    List.map
      (fun (symbol, entry) ->
        symbol, asset_overrides_of_json ~context:("oracle asset '" ^ symbol ^ "'") entry)
      (legacy_assets @ inline_assets)
  in
  let seen = Hashtbl.create 8 in
  List.iter
    (fun (symbol, _) ->
      if Hashtbl.mem seen symbol
      then (
        Logging.critical_f
          ~section
          "Duplicate oracle override for symbol '%s': declare it once, inline on the \
           asset group"
          symbol;
        raise Config_schema_error)
      else Hashtbl.add seen symbol ())
    assets;
  if assets = [] && defaults_json = `Assoc []
  then None
  else (
    let defaults = Dio_oracle.Oracle_runtime.default_config () in
    let opt_float key default =
      defaults_json |> member key |> to_float_opt |> Option.value ~default
    in
    let opt_days key default =
      match defaults_json |> member key with
      | `Int i -> i
      | `Float f -> int_of_float f
      | _ -> default
    in
    let cfg =
      { Dio_oracle.Oracle_runtime.target_survival =
          opt_float "target_survival" defaults.target_survival
      ; min_active_dsurv = opt_float "min_active_dsurv" defaults.min_active_dsurv
      ; qty_cap_mult = opt_float "qty_cap_mult" defaults.qty_cap_mult
      ; lookback_days = opt_days "lookback_days" defaults.lookback_days
      ; refresh_seconds = opt_float "refresh_seconds" defaults.refresh_seconds
      ; assets
      }
    in
    let finite = Float.is_finite in
    let bad name ok value =
      if not ok
      then (
        Logging.critical_f
          ~section
          "oracle.%s has invalid value %s"
          name
          value;
        raise Config_schema_error)
    in
    bad
      "target_survival"
      (finite cfg.target_survival && cfg.target_survival > 0.0
       && cfg.target_survival <= 1.0)
      (Printf.sprintf "%.6g (must be in (0, 1])" cfg.target_survival);
    bad
      "min_active_dsurv"
      (finite cfg.min_active_dsurv && cfg.min_active_dsurv >= 0.0
       && cfg.min_active_dsurv <= 1.0)
      (Printf.sprintf "%.6g (must be in [0, 1])" cfg.min_active_dsurv);
    bad
      "qty_cap_mult"
      (finite cfg.qty_cap_mult && cfg.qty_cap_mult >= 1.0)
      (Printf.sprintf "%.6g (must be >= 1)" cfg.qty_cap_mult);
    bad
      "lookback_days"
      (cfg.lookback_days >= 0)
      (string_of_int cfg.lookback_days);
    bad
      "refresh_seconds"
      (finite cfg.refresh_seconds && cfg.refresh_seconds > 0.0)
      (Printf.sprintf "%.6g (must be > 0)" cfg.refresh_seconds);
    List.iter
      (fun (symbol, (o : Dio_oracle.Oracle_runtime.asset_overrides)) ->
        (match o.target_survival with
         | Some v ->
           bad
             (Printf.sprintf "assets.%s.target_survival" symbol)
             (finite v && v > 0.0 && v <= 1.0)
             (Printf.sprintf "%.6g" v)
         | None -> ());
        (match o.min_active_dsurv with
         | Some v ->
           bad
             (Printf.sprintf "assets.%s.min_active_dsurv" symbol)
             (finite v && v >= 0.0 && v <= 1.0)
             (Printf.sprintf "%.6g" v)
         | None -> ());
        (match o.qty_cap_mult with
         | Some v ->
           bad
             (Printf.sprintf "assets.%s.qty_cap_mult" symbol)
             (finite v && v >= 1.0)
             (Printf.sprintf "%.6g" v)
         | None -> ());
        (match o.lookback_days with
         | Some d ->
           bad (Printf.sprintf "assets.%s.lookback_days" symbol) (d >= 0) (string_of_int d)
         | None -> ()))
      cfg.assets;
    Some cfg)
;;

(** Domain assets to spawn: primary-strategy entries plus one controller asset per hedge
    instrument. Inventory-only entries (no [strategy]) contribute a leg but no domain. A
    controller whose hedge venue/symbol already has a primary-strategy entry attaches to
    that existing domain instead of spawning a duplicate. *)
let domain_assets (trading : trading_config list) : trading_config list =
  let grid = List.filter (fun (t : trading_config) -> t.strategy <> "") trading in
  let synthesized =
    List.filter_map
      (fun (c : overlay_controller) ->
        let already =
          List.exists
            (fun (t : trading_config) ->
              String.equal (normalize_exchange t.exchange) c.oc_hedge_exchange
              && String.equal t.symbol c.oc_hedge_symbol)
            grid
        in
        if already
        then None
        else
          Some
            { exchange = c.oc_hedge_exchange
            ; symbol = c.oc_hedge_symbol
            ; qty = "0"
            ; grid_interval = 1.0, 1.0
            ; sell_mult = "1.0"
            ; min_usd_balance = None
            ; max_exposure = None
            ; strategy = ""
            ; maker_fee = None
            ; taker_fee = None
            ; testnet = c.oc_testnet
            ; hedge = false
            ; accumulation_buffer = 0.01, 0.01
            ; data_feed = None
            ; base_accumulation = true
            ; sell_levels = false
            ; cpu_priority = 0
            })
      !overlay_controllers
  in
  grid @ synthesized
;;

(** Last config that parsed successfully. [read_config] is re-run every 10 s and during
    shutdown; a deploy that copies over a live config.json must not kill the caller, so a
    transient parse failure reuses this. Startup has no cached value and still fails fast. *)
let last_good_config : config option ref = ref None

(** Last transient load error, so a persistently unreadable file logs once rather than
    every poll. *)
let last_config_error = ref ""

let note_config_error exn =
  let msg = Printexc.to_string exn in
  if not (String.equal msg !last_config_error)
  then (
    last_config_error := msg;
    Logging.warn_f
      ~section
      "config.json is temporarily unreadable (%s); keeping the last known good \
       configuration"
      msg)
;;

(** Hardcoded fallback used when the caller explicitly tolerates a missing config file.
    It carries no trading entries. *)
let default_config () : config =
  { cycle_mod = 10000
  ; logging = { level = Logging.INFO; sections = []; width = None }
  ; flow_log =
      { enabled = flow_log_env_enabled ()
      ; min_interval_seconds = 0.2
      ; heartbeat_seconds = 5.0
      ; pulse_seconds = 5.0
      ; price_ticks = true
      }
  ; gc = None
  ; oracle = None
  ; trading = []
  ; fng_check_threshold = 1.5
  ; latency_window_seconds = 5.0
  ; latency_journal =
      { journal_enabled = journal_env_enabled ()
      ; journal_interval_s = 30.0
      ; journal_dir = Filename.concat (data_dir ()) "latency"
      ; journal_retain_days = 14
      ; journal_max_total_mb = 128
      ; journal_min_free_mb = 1024
      }
  ; latency_spike_threshold_us = 10.0
  ; latency_spike_report = Spike_report_internal
  ; latency_spike_report_seconds = 30.0
  ; latency_network_spike_threshold_us = 20_000.0
  ; theme = None
  ; strategy_trace = false
  }
;;

(** [fatal_on_missing] defaults to true: an engine start with an unreadable config and no
    cached copy would load no assets and look healthy, so it exits 1. Internal readers that
    only want the optional GC section (a test or a tool with no config file) pass false and
    get [default_config] instead. *)
let read_config ?(fatal_on_missing = true) () : config =
  try
    (* DIO_CONFIG overrides the config path; default "config.json". Used to run the
       reference and config-driven candidate side by side. *)
    let config_path =
      match Sys.getenv_opt "DIO_CONFIG" with
      | Some p -> p
      | None -> "config.json"
    in
    let json = Jsonc.from_file config_path in
    let open Yojson.Basic.Util in
    if validate_keys ~context:"top-level" ~allowed:known_top_level_keys json then raise Config_schema_error;
    let cycle_mod =
      json |> member "cycle_mod" |> to_int_option |> Option.value ~default:10000
    in
    let logging = parse_logging_config json in
    let flow_log = parse_flow_log_config json in
    let latency_journal = parse_latency_journal_config json in
    let gc = parse_gc_config json in
    let oracle = parse_oracle_config json in
    let trading_json = trading_entries_json json in
    let trading = trading_json |> to_list |> List.map parse_config in
    (* Overlay declarations are parsed first: a trading entry without [strategy] is valid
       only as an inventory leg of a carry overlay. *)
    parse_overlays_from_trading trading_json;
    parse_overlay_instances_from_trading trading_json;
    (* Fail fast if any entry's strategy file is missing/invalid/name-mismatched: without
       it the domain starts but binds no strategy and trades nothing. Checked here (engine
       config load) rather than in [parse_config] so the pure parser stays side-effect
       free for tests and tooling. *)
    List.iter
      (fun (t : trading_config) ->
        if String.equal t.strategy ""
        then (
          if not (is_inventory_only ~exchange:t.exchange ~symbol:t.symbol)
          then (
            Logging.critical_f
              ~section
              "Trading entry %s/%s has no strategy and no carry overlay; it would \
               neither trade nor hedge. Add a \"strategy\" or an \"overlay\"."
              t.exchange
              t.symbol;
            raise Config_schema_error))
        else (
          match Dio_strategies.Strategy_loader.locate ~name:t.strategy with
          | None ->
            Logging.critical_f
              ~section
              "Strategy file for %s/%s does not exist (tried strategies/<name>.strategy \
               and strategies/<name>.json). Strategy files must be deployed alongside \
               config.json (e.g. /app/strategies); refusing to start with no strategy \
               bound."
              t.exchange
              t.symbol;
            raise Config_schema_error
          | Some path ->
            (match Dio_strategies.Strategy_loader.parse_file ~path with
             | Error msg ->
               Logging.critical_f
                 ~section
                 "Strategy file '%s' for %s/%s is invalid: %s"
                 path
                 t.exchange
                 t.symbol
                 msg;
               raise Config_schema_error
             | Ok file ->
               if not (String.equal file.name t.strategy)
               then (
                 Logging.critical_f
                   ~section
                   "Strategy name mismatch for %s/%s: config.json declares '%s' but \
                    strategy file '%s' declares '%s'"
                   t.exchange
                   t.symbol
                   t.strategy
                   path
                   file.name;
                 raise Config_schema_error))))
      trading;
    List.iter
      (fun (c : overlay_controller) ->
        let strategy = c.oc_strategy in
        match Dio_strategies.Strategy_loader.locate ~name:strategy with
        | None ->
          Logging.critical_f
            ~section
            "Overlay strategy file for %s/%s does not exist (tried \
             strategies/<name>.strategy and strategies/<name>.json). Refusing to start \
             with a half-bound overlay."
            c.oc_hedge_exchange
            c.oc_hedge_symbol;
          raise Config_schema_error
        | Some path ->
          (match Dio_strategies.Strategy_loader.parse_file ~path with
           | Error msg ->
             Logging.critical_f
               ~section
               "Overlay strategy file '%s' for %s/%s is invalid: %s"
               path
               c.oc_hedge_exchange
               c.oc_hedge_symbol
               msg;
             raise Config_schema_error
           | Ok file ->
             if not (String.equal file.name strategy)
             then (
               Logging.critical_f
                 ~section
                 "Overlay strategy name mismatch for %s/%s: config.json declares '%s' \
                  but strategy file '%s' declares '%s'"
                 c.oc_hedge_exchange
                 c.oc_hedge_symbol
                 strategy
                 path
                 file.name;
               raise Config_schema_error);
             if not (List.mem "inventory_hedge" file.capabilities)
             then (
               Logging.critical_f
                 ~section
                 "Overlay strategy '%s' is declared as the inventory hedge for %s/%s but \
                  does not declare the inventory_hedge capability"
                 strategy
                 c.oc_hedge_exchange
                 c.oc_hedge_symbol;
               raise Config_schema_error)))
      (get_overlay_controllers ());
    let instance_caps = Hashtbl.create 8 in
    List.iter
      (fun (o : overlay_instance) ->
        match Dio_strategies.Strategy_loader.locate ~name:o.oi_strategy with
        | None ->
          Logging.critical_f
            ~section
            "Overlay strategy file for %s/%s (%s) does not exist (tried \
             strategies/<name>.strategy and strategies/<name>.json). Refusing to start \
             with a half-bound overlay."
            o.oi_owner_exchange
            o.oi_owner_symbol
            o.oi_strategy;
          raise Config_schema_error
        | Some path ->
          (match Dio_strategies.Strategy_loader.parse_file ~path with
           | Error msg ->
             Logging.critical_f
               ~section
               "Overlay strategy file '%s' for %s/%s (%s) is invalid: %s"
               path
               o.oi_owner_exchange
               o.oi_owner_symbol
               o.oi_strategy
               msg;
             raise Config_schema_error
           | Ok file ->
             if not (String.equal file.name o.oi_strategy)
             then (
               Logging.critical_f
                 ~section
                 "Overlay strategy name mismatch for %s/%s: config.json declares '%s' \
                  but strategy file '%s' declares '%s'"
                 o.oi_owner_exchange
                 o.oi_owner_symbol
                 o.oi_strategy
                 path
                 file.name;
               raise Config_schema_error);
             Hashtbl.replace
               instance_caps
               (overlay_instance_key
                  ~owner_exchange:o.oi_owner_exchange
                  ~owner_symbol:o.oi_owner_symbol
                  ~id:o.oi_id)
               file.capabilities))
      (get_overlay_instances ());
    overlay_instances
    := List.map
         (fun (o : overlay_instance) ->
           let capabilities =
             Option.value
               (Hashtbl.find_opt
                  instance_caps
                  (overlay_instance_key
                     ~owner_exchange:o.oi_owner_exchange
                     ~owner_symbol:o.oi_owner_symbol
                     ~id:o.oi_id))
               ~default:[]
           in
           { o with oi_capabilities = capabilities })
         !overlay_instances;
    List.iter
      (fun (o : overlay_instance) ->
        if List.mem "inventory_hedge" o.oi_capabilities
        then (
          Logging.critical_f
            ~section
            "Overlay strategy '%s' declares inventory_hedge but is declared as an \
             instance for %s/%s; the inventory hedge must be the single overlay object"
            o.oi_strategy
            o.oi_owner_exchange
            o.oi_owner_symbol;
          raise Config_schema_error))
      (get_overlay_instances ());
    (* Behaviour is known only after the files load, so the shared-perp guards run here. *)
    let instances = get_overlay_instances () in
    let hedge_key_of_instance (o : overlay_instance) =
      hedge_key ~exchange:o.oi_exchange ~coin:(base_coin_of_symbol o.oi_symbol)
    in
    let has_cap cap (o : overlay_instance) = List.mem cap o.oi_capabilities in
    let shorts = List.filter (fun o -> has_cap "flow_short" o) instances in
    let longs = List.filter (fun o -> has_cap "sale_funded_long" o) instances in
    List.iter
      (fun (s : overlay_instance) ->
        List.iter
          (fun (l : overlay_instance) ->
            if String.equal (hedge_key_of_instance s) (hedge_key_of_instance l)
            then (
              Logging.critical_f
                ~section
                "flow_short and sale_funded_long overlays for %s/%s share one perp; they \
                 would share one net position"
                s.oi_owner_exchange
                s.oi_owner_symbol;
              raise Config_schema_error))
          longs)
      shorts;
    List.iter
      (fun (c : overlay_controller) ->
        let key = hedge_key ~exchange:c.oc_hedge_exchange ~coin:c.oc_hedge_coin in
        List.iter
          (fun (s : overlay_instance) ->
            if String.equal key (hedge_key_of_instance s)
            then (
              Logging.critical_f
                ~section
                "inventory_hedge and flow_short overlays for %s/%s share one perp; they \
                 would share one net position"
                s.oi_owner_exchange
                s.oi_owner_symbol;
              raise Config_schema_error))
          shorts)
      (get_overlay_controllers ());
    let fng_check_threshold =
      json |> member "fng_check_threshold" |> to_float_opt |> Option.value ~default:1.5
    in
    let latency_window_seconds =
      json |> member "latency_window_seconds" |> to_float_opt |> Option.value ~default:5.0
    in
    let latency_spike_threshold_us =
      json
      |> member "latency_spike_threshold_us"
      |> to_float_opt
      |> Option.value ~default:10.0
    in
    let latency_spike_report =
      json
      |> member "latency_spike_report"
      |> to_string_option
      |> Option.value ~default:"internal"
      |> latency_spike_report_of_string
    in
    let latency_spike_report_seconds =
      json
      |> member "latency_spike_report_seconds"
      |> to_float_opt
      |> Option.value ~default:30.0
    in
    let latency_network_spike_threshold_us =
      json
      |> member "latency_network_spike_threshold_us"
      |> to_float_opt
      |> Option.value ~default:20_000.0
    in
    let theme = json |> member "theme" |> to_string_option in
    let strategy_trace =
      json |> member "strategy_trace" |> to_bool_option |> Option.value ~default:false
    in
    let config =
      { cycle_mod
      ; logging
      ; flow_log
      ; gc
      ; oracle
      ; trading
      ; fng_check_threshold
      ; latency_window_seconds
      ; latency_journal
      ; latency_spike_threshold_us
      ; latency_spike_report
      ; latency_spike_report_seconds
      ; latency_network_spike_threshold_us
      ; theme
      ; strategy_trace
      }
    in
    last_good_config := Some config;
    last_config_error := "";
    config
  with
  | Yojson.Json_error msg ->
    (match !last_good_config with
     | Some config ->
       note_config_error (Yojson.Json_error msg);
       config
     | None ->
       Logging.critical_f ~section "Failed to parse config.json: %s" msg;
       exit 1)
  | Sys_error msg ->
    (match !last_good_config with
     | Some config ->
       note_config_error (Sys_error msg);
       config
     | None ->
       if fatal_on_missing
       then (
         (* Defaults carry no trading entries, so the process would come up with no assets
            and look healthy; fail instead. *)
         Logging.critical_f ~section "Cannot read config.json: %s" msg;
         exit 1)
       else default_config ())
  | Config_schema_error ->
    (match !last_good_config with
     | Some config ->
       note_config_error (Failure "config schema violation; keeping last known good configuration");
       config
     | None ->
       Logging.critical_f
         ~section
         "config.json violates the schema; refusing to start";
       exit 1)
  | exn ->
    (match !last_good_config with
     | Some config ->
       note_config_error exn;
       config
     | None -> raise exn)
;;

(** Cached GC config, parsed once on first access. Every domain calls [apply_gc_config],
    and OCaml 5's [Lazy.force] is not domain-safe: concurrent forcing of a shared lazy
    raised [CamlinternalLazy.Undefined] and killed the domain. A mutex-guarded memo gives
    the same parse-once behaviour without the lazy. *)
let gc_config_mutex = Mutex.create ()

let cached_gc_config : gc_config option ref = ref None
let gc_config_resolved = Atomic.make false

let get_gc_config () =
  if Atomic.get gc_config_resolved
  then !cached_gc_config
  else (
    Mutex.lock gc_config_mutex;
    let v =
      if Atomic.get gc_config_resolved
      then !cached_gc_config
      else (
        let gc = (read_config ~fatal_on_missing:false ()).gc in
        cached_gc_config := gc;
        Atomic.set gc_config_resolved true;
        gc)
    in
    Mutex.unlock gc_config_mutex;
    v)
;;

(** Applies GC tuning from the cached config. Must be called once per OCaml 5 domain (each
    domain has its own minor heap). No-op if [gc] is absent. *)
let apply_gc_config () =
  (* Arm the cross-domain major-GC counter even when no GC config is present: the canary
     uses its delta to tell a global GC pause from a host/scheduler pause. *)
  Gc_config.install_alarm ();
  match get_gc_config () with
  | None -> ()
  | Some gc ->
    let ctrl = Gc.get () in
    Logging.info_f
      ~section
      "GC config requested: minor_heap_size=%d words (%d MB) space_overhead=%d \
       max_overhead=%d window_size=%d allocation_policy=%d major_heap_increment=%d"
      gc.minor_heap_size
      (gc.minor_heap_size * 8 / 1_048_576)
      gc.space_overhead
      gc.max_overhead
      gc.window_size
      gc.allocation_policy
      gc.major_heap_increment;
    Gc.set
      { ctrl with
        minor_heap_size = gc.minor_heap_size
      ; space_overhead = gc.space_overhead
      ; max_overhead = gc.max_overhead
      ; window_size = gc.window_size
      ; allocation_policy = gc.allocation_policy
      ; major_heap_increment = gc.major_heap_increment
      };
    (* Log the values the runtime actually applied. The runtime may silently clamp any
       field (on OxCaml [window_size] and [allocation_policy] are ignored), and a large or
       small minor heap changes pause frequency/duration, so report every requested-vs-
       applied difference rather than only [minor_heap_size]. *)
    let eff = Gc.get () in
    let clamp_note =
      let diffs =
        List.filter_map
          (fun (name, requested, applied) ->
            if requested = applied
            then None
            else Some (Printf.sprintf "%s requested %d applied %d" name requested applied))
          [ "minor_heap_size", gc.minor_heap_size, eff.minor_heap_size
          ; "space_overhead", gc.space_overhead, eff.space_overhead
          ; "max_overhead", gc.max_overhead, eff.max_overhead
          ; "window_size", gc.window_size, eff.window_size
          ; "allocation_policy", gc.allocation_policy, eff.allocation_policy
          ; "major_heap_increment", gc.major_heap_increment, eff.major_heap_increment
          ]
      in
      match diffs with
      | [] -> ""
      | l -> " [runtime clamp: " ^ String.concat "; " l ^ "]"
    in
    Logging.info_f
      ~section
      "GC config effective: minor_heap_size=%d words (%d MB) space_overhead=%d \
       max_overhead=%d window_size=%d allocation_policy=%d major_heap_increment=%d%s"
      eff.minor_heap_size
      (eff.minor_heap_size * 8 / 1_048_576)
      eff.space_overhead
      eff.max_overhead
      eff.window_size
      eff.allocation_policy
      eff.major_heap_increment
      clamp_note
;;

(* config.json is the single source of truth: expose the applier to the lower-level
   libraries that spawn domains so they apply it too (see [Gc_config_hook]). *)
let () = Gc_config.install apply_gc_config
