(** Production orchestration for the event-driven asset task.

    Builds the parameterized [Asset_types.config] from a production
    [Config.trading_config] and the live configuration state: venue instrument
    metadata, fee schedule, overlay controllers/inventory legs, carry/campaign
    parameters and strategy-file bindings.

    The module also bridges the shared overlay inventory/reserve services into
    normalized task inputs. Decision state stays owned by the task; overlay and
    persistence code here only produce explicit events or seed durable fields. *)

open Dio_asset_runtime

module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

let section = "asset_orchestration"

let split_symbol symbol =
  match String.split_on_char '/' symbol with
  | [ base; quote ] when base <> "" && quote <> "" -> base, quote
  | _ -> symbol, "USD"
;;

let starts_with ~prefix s =
  let n = String.length prefix in
  String.length s >= n && String.equal (String.sub s 0 n) prefix
;;

let is_overlay_name s =
  let lower = String.lowercase_ascii s in
  starts_with ~prefix:"overlay" lower || starts_with ~prefix:"carry" lower
;;

let ceil_to_increment inc v =
  if inc <= 0.0 || not (Float.is_finite inc) || not (Float.is_finite v)
  then v
  else Float.ceil (v /. inc -. 1e-9) *. inc
;;

let parse_leading_number s =
  let b = Buffer.create 16 in
  let rec go i =
    if i < String.length s
       && ((s.[i] >= '0' && s.[i] <= '9') || s.[i] = '.')
    then (
      Buffer.add_char b s.[i];
      go (i + 1))
  in
  go 0;
  match float_of_string_opt (Buffer.contents b) with
  | Some v when v >= 0.0 -> Some v
  | _ -> None
;;

(** Resolve the configured qty string ("0.01", "min", "3(min)", "10+") into a
    concrete base quantity using the venue's lot minimum and increment. *)
let resolve_qty ~qty ~price ~qty_increment ~min_qty ~min_notional =
  let min_qty = Float.max min_qty qty_increment in
  let min_base =
    if min_notional > 0.0 && price > 0.0
    then Float.max min_qty (min_notional /. price)
    else min_qty
  in
  let text = String.lowercase_ascii (String.trim qty) in
  let raw =
    match float_of_string_opt text with
    | Some v -> v
    | None ->
      (match String.index_opt text '+' with
       | Some plus ->
         let n = parse_leading_number (String.sub text 0 plus) |> Option.value ~default:0.0 in
         if min_notional > 0.0 && price > 0.0
         then (min_notional /. price) +. (n /. price)
         else n /. price
       | None when String.contains text 'm' ->
         let mult =
           match String.index_opt text '(' with
           | Some i ->
             parse_leading_number (String.sub text 0 i) |> Option.value ~default:1.0
           | None -> 1.0
         in
         min_base *. Float.max 1.0 mult
       | None -> min_base)
  in
  ceil_to_increment qty_increment (Float.max raw min_qty)
;;

let venue_metadata ~exchange ~symbol =
  match Exchange.Registry.get exchange with
  | None -> 0.01, 0.0001, 0.0, 0.0, 0.0, 0.0
  | Some (module Ex : Exchange.S) ->
    let price_inc = Option.value (Ex.get_price_increment ~symbol) ~default:0.01 in
    let qty_inc = Option.value (Ex.get_qty_increment ~symbol) ~default:0.0001 in
    let min_qty = Option.value (Ex.get_qty_min ~symbol) ~default:0.0 in
    let min_notional =
      match Exchange.Oracle.Registry.get exchange with
      | Some (module V : Exchange.Oracle.S) -> V.min_notional ~symbol
      | None -> 0.0
    in
    let maker_fee, taker_fee = Ex.get_fees ~symbol in
    ( price_inc
    , qty_inc
    , min_qty
    , min_notional
    , Option.value maker_fee ~default:0.0
    , Option.value taker_fee ~default:0.0 )
;;

let resolve_accumulation_buffer ?fng (lo, hi) =
  if hi > 0.0
  then
    (match fng with
     | Some value when Float.is_finite value ->
       Cmc.Fear_and_greed.grid_value_for_fng
         ~grid_interval:(lo, hi)
         ~fear_and_greed:value
     | _ -> (lo +. hi) /. 2.0)
  else 1.0
;;

let json_float = function
  | `Float f -> Some f
  | `Int i -> Some (float_of_int i)
  | `Intlit s -> float_of_string_opt s
  | _ -> None
;;

let json_bool = function
  | `Bool b -> Some (if b then 1.0 else 0.0)
  | _ -> None
;;

(** Initial durable state map seeded from a bound strategy file's declared
    parameters and state slots. Native/file-bound state is part of the task's
    serializable root, not a hidden runtime object. *)
let strategy_file_initial_state (file : Dio_strategies.Strategy_file.t) =
  let params =
    List.filter_map
      (fun (p : Dio_strategies.Strategy_file.param) ->
        match p.p_default with
        | None -> None
        | Some j ->
          (match json_float j with
           | Some v -> Some ("param." ^ p.p_name, v)
           | None ->
             (match json_bool j with
              | Some v -> Some ("param." ^ p.p_name, v)
              | None -> None)))
      file.params
  in
  let states =
    List.map
      (fun (s : Dio_strategies.Strategy_file.state_decl) ->
        match s.s_kind with
        | Dio_strategies.Strategy_file.S_bool -> "state." ^ s.s_name, 0.0
        | Dio_strategies.Strategy_file.S_int -> "state." ^ s.s_name, 0.0
        | _ -> "state." ^ s.s_name, 0.0)
      file.state
  in
  let caps = List.map (fun c -> "capability." ^ c, 1.0) file.capabilities in
  let triggers = List.map (fun t -> "trigger." ^ t, 1.0) file.triggers in
  List.sort
    (fun (a, _) (b, _) -> String.compare a b)
    (("armed", 1.0) :: params @ states @ caps @ triggers)
;;

let load_strategy_file (asset : Config.trading_config)
  : ((string * Dio_strategies.Strategy_file.t) option, string) result
  =
  match Dio_strategies.Strategy_loader.locate ~name:asset.strategy with
  | None -> Ok None
  | Some path ->
    (match Dio_strategies.Strategy_loader.parse_file ~path with
     | Ok file ->
       Dio_strategies.Strategy_actions_builtin.register_all ();
       let diags = Dio_strategies.Strategy_compile.validate file in
       if Dio_strategies.Strategy_compile.has_errors diags
       then
         Error
           (Printf.sprintf
              "strategy file %s for %s has validation errors"
              path
              asset.symbol)
       else Ok (Some (path, file))
     | Error msg ->
       Error
         (Printf.sprintf
            "failed to parse strategy file for %s/%s: %s"
            asset.exchange
            asset.symbol
            msg))
;;

let param_float (file : Dio_strategies.Strategy_file.t) name default =
  match List.find_opt (fun p -> String.equal p.Dio_strategies.Strategy_file.p_name name) file.params with
  | Some { p_default = Some j; _ } ->
    (match json_float j with
     | Some v -> v
     | None -> default)
  | _ -> default
;;

let strategy_kind_of_asset (asset : Config.trading_config) ~file
  : (Asset_types.strategy_kind, string) result
  =
  let strategy = asset.strategy in
  let lower = String.lowercase_ascii strategy in
  match Config.get_overlay_controller ~exchange:asset.exchange ~symbol:asset.symbol with
  | Some controller ->
    let p = controller.Config.oc_params in
    let ladder = 8 in
    Ok
      (Asset_types.Overlay
         { Asset_types.start_ratio_pct = p.start_ratio_pct
         ; add_threshold_pct = p.add_threshold_pct
         ; max_ratio_pct = p.max_ratio_pct
         ; short_tp_roe = p.short_tp_roe
         ; funding_apr_threshold = p.min_funding_apr
         ; hedge_symbol = Some controller.oc_hedge_coin
         ; hedge_exchange = Some controller.oc_hedge_exchange
         ; max_adds = ladder
         ; leverage = 1.0
         })
  | None ->
    if starts_with ~prefix:"overlay" lower
    then Ok (Asset_types.Overlay Asset_types.default_overlay_config)
    else if starts_with ~prefix:"carry" lower
    then (
      let base, _ = split_symbol asset.symbol in
      Ok
        (Asset_types.Carry
           { Asset_types.default_carry_config with hedge_symbol = base }))
    else if String.equal lower "jacobs_ladder" || String.equal lower "grid"
    then Ok Asset_types.Grid
    else if starts_with ~prefix:"native" lower
    then
      (match file with
       | None ->
         Error (Printf.sprintf "native strategy file not found for %s" asset.strategy)
       | Some (path, parsed) ->
         let gi =
           let v = param_float parsed "grid_interval" nan in
           if Float.is_finite v && v > 0.0
           then v
           else
             (match asset.grid_interval with
              | _, hi when hi > 0.0 -> hi
              | lo, _ -> lo)
         in
         let qty =
           let v = param_float parsed "qty" (-1.0) in
           if Float.is_finite v && v > 0.0 then v else 0.001
         in
         Ok
           (Asset_types.Native
              { Asset_types.strategy_file = path
              ; seed = 0x9E3779B97F4A7C15L
              ; qty
              ; grid_interval_pct = gi
              }))
    else
      match file with
      | Some (_, parsed) -> Ok (Asset_types.File_bound parsed.Dio_strategies.Strategy_file.name)
      | None ->
        Error
          (Printf.sprintf
             "no strategy file for %s (strategy %S)"
             asset.symbol
             asset.strategy)
;;

(** Convert a production trading config into the deterministic task config. *)
let config_of_asset (asset : Config.trading_config) : (Asset_types.config, string) result =
  let exchange = Config.normalize_exchange asset.exchange in
  let base, quote = split_symbol asset.symbol in
  if exchange = ""
  then Error "empty exchange"
  else (
    match Exchange.Registry.get exchange with
    | None -> Error (Printf.sprintf "unknown exchange %s" exchange)
    | Some (module Ex : Exchange.S) ->
      let ( price_inc
          , qty_inc
          , min_qty
          , min_notional
          , venue_maker
          , venue_taker )
        =
        venue_metadata ~exchange ~symbol:asset.symbol
      in
      let fee_maker =
        Option.value asset.maker_fee ~default:venue_maker
      in
      let fee_taker =
        Option.value asset.taker_fee ~default:venue_taker
      in
      let resolve_price =
        match Ex.get_top_of_book_fast ~symbol:asset.symbol () with
        | Some (bid, _, ask, _)
          when Float.is_finite bid && Float.is_finite ask && bid > 0.0 && ask > 0.0 ->
          (bid +. ask) /. 2.0
        | _ -> 100.0
      in
      let lower_strategy = String.lowercase_ascii asset.strategy in
      let requires_file =
        not
          (Config.get_overlay_controller ~exchange ~symbol:asset.symbol <> None
           || starts_with ~prefix:"overlay" lower_strategy
           || starts_with ~prefix:"carry" lower_strategy
           || String.equal lower_strategy "jacobs_ladder"
           || String.equal lower_strategy "grid")
      in
      let file_result =
        if requires_file then load_strategy_file asset else Ok None
      in
      (match file_result with
       | Error e -> Error e
       | Ok file ->
         (match strategy_kind_of_asset asset ~file with
          | Error e -> Error e
          | Ok strategy_kind ->
            let initial_state =
              match file with
              | Some (_, parsed) -> strategy_file_initial_state parsed
              | None -> []
            in
            let strategy_file_source, file_ast =
              match file with
              | Some (_, parsed) ->
                ( Yojson.Basic.to_string
                    (Dio_strategies.Strategy_file.to_json parsed)
                , Some parsed )
              | None -> "", None
            in
            let grid_interval_pct =
              match asset.grid_interval with
              | _, hi when hi > 0.0 -> hi
              | lo, _ when lo > 0.0 -> lo
              | _ -> 1.0
            in
            let qty =
              resolve_qty
                ~qty:asset.qty
                ~price:resolve_price
                ~qty_increment:qty_inc
                ~min_qty
                ~min_notional
            in
            let accumulation_buffer =
              resolve_accumulation_buffer
                ?fng:(Cmc.Fear_and_greed.get_cached ())
                asset.accumulation_buffer
            in
            let min_usd_balance =
              match asset.min_usd_balance with
              | Some s ->
                (match float_of_string_opt (String.trim s) with
                 | Some v -> v
                 | None -> 0.0)
              | None -> 0.0
            in
            let inventory_legs =
              Config.inventory_legs_for ~exchange ~symbol:asset.symbol
            in
            let base_config =
              { (Asset_types.default_config
                   ~exchange
                   ~symbol:asset.symbol
                   ~base_asset:base
                   ~quote_asset:quote) with
                qty
              ; grid_interval_pct
              ; sell_mult =
                  (match float_of_string_opt (String.trim asset.sell_mult) with
                   | Some v when Float.is_finite v -> Float.max 0.0 (Float.min 1.0 v)
                   | _ -> 1.0)
              ; maker_fee = fee_maker
              ; taker_fee = fee_taker
              ; price_increment = if price_inc > 0.0 then price_inc else 0.01
              ; qty_increment = if qty_inc > 0.0 then qty_inc else 0.0001
              ; min_qty
              ; min_notional
              ; max_exposure = None
              ; accumulation_buffer
              ; strategy = asset.strategy
              ; strategy_kind
              ; base_accumulation = asset.base_accumulation
              ; sell_levels_persist = asset.sell_levels
              ; min_usd_balance
              ; inventory_legs
              ; native_initial_state = initial_state
              ; strategy_file_source
              ; file_ast
              }
            in
            Ok base_config)))
;;

let task_id_of_asset (asset : Config.trading_config) =
  Printf.sprintf "%s/%s" (Config.normalize_exchange asset.exchange) asset.symbol
;;

(** Overlay inventory snapshot for a controller, read from the shared
    [Overlay_inventory] service. Returns [None] when the asset is not a hedge
    controller. *)
let overlay_inventory_of_asset
      (asset : Config.trading_config)
      ~caches
  =
  match Config.get_overlay_controller ~exchange:asset.exchange ~symbol:asset.symbol with
  | None -> None
  | Some controller ->
    let snapshot = Overlay_inventory.aggregate_cached controller ~caches in
    Some (controller, snapshot)
;;

(** Event that carries the aggregated overlay inventory into the task as a
    normalized venue position event. *)
let overlay_position_event ~(controller : Config.overlay_controller) ~(snapshot : Overlay_inventory.snapshot)
      ~seq ~ts_ns
  =
  let funding_apr =
    match Exchange.Registry.get_market_context controller.oc_hedge_exchange with
    | None -> 0.0
    | Some (module Mc : Exchange.Market_context.S) ->
      (match Mc.get_funding ~coin:controller.oc_hedge_coin with
       | Some f -> f.funding *. 24.0 *. 365.0
       | None -> 0.0)
  in
  let entry_price =
    match Exchange.Registry.get_market_context controller.oc_hedge_exchange with
    | None -> 0.0
    | Some (module Mc : Exchange.Market_context.S) ->
      (match Mc.get_position ~coin:controller.oc_hedge_coin with
       | Some p when p.entry > 0.0 -> p.entry
       | _ ->
         (match Mc.get_funding ~coin:controller.oc_hedge_coin with
          | Some f when f.mark > 0.0 -> f.mark
          | _ -> 1.0))
  in
  Asset_events.position_event
    ~source:"venue"
    ~seq
    { Asset_events.inventory = snapshot.total
    ; entry_price
    ; funding_apr
    ; position_ts_ns = ts_ns
    }
;;
