(** Persistence bridge for the event-driven asset task.

    Durable accumulation profit, buy lots, applied fill ids, pending sell levels
    and overlay ladder state are owned by [Asset_types.t] and encoded in its
    checkpoint. This module seeds a fresh task from the existing

    persistence stores on first start and mirrors the task's durable fields back
    on checkpoint/shutdown, so a cutover does not lose accumulated state and a
    task restore does not depend on the stores for values already in the task
    snapshot. *)

open Dio_asset_runtime

let section = "asset_persistence"

let base_key (asset : Config.trading_config) =
  Dio_persistence.Base_accumulation_store.key_of
    ~strategy:asset.strategy
    ~symbol:asset.symbol
    ~venue:asset.exchange
;;

let sell_key (asset : Config.trading_config) =
  Dio_persistence.Sell_levels_store.key_of
    ~strategy:asset.strategy
    ~symbol:asset.symbol
    ~venue:asset.exchange
;;

let base_coin (asset : Config.trading_config) =
  Config.base_coin_of_symbol asset.symbol

let load_overlay (asset : Config.trading_config) =
  match Config.get_overlay_controller ~exchange:asset.exchange ~symbol:asset.symbol with
  | None -> None
  | Some controller ->
    Some
      ( controller
      , Dio_persistence.Overlay_state_store.load
          ~exchange:controller.oc_hedge_exchange
          ~base_coin:controller.oc_hedge_coin )
;;

let seed_of_asset (asset : Config.trading_config) ~(config : Asset_types.config)
      : Asset_events.seed
  =
  let base =
    if asset.base_accumulation
    then Dio_persistence.Base_accumulation_store.load ~key:(base_key asset)
    else Dio_persistence.Base_accumulation_store.default
  in
  let sell_levels =
    if asset.sell_levels
    then
      Dio_persistence.Sell_levels_store.load ~key:(sell_key asset)
      |> List.filter_map (fun (l : Dio_persistence.Sell_levels_store.level) ->
        if l.price > 0.0 && l.qty > 0.0 then Some (l.price, l.qty) else None)
    else []
  in
  let _overlay_anchor, overlay_entry, overlay_add_index =
    match load_overlay asset with
    | Some (_, st) when st.Dio_persistence.Overlay_state_store.anchor > 0.0 ->
      ( Some st.anchor
      , st.entry
      , st.add_index )
    | _ -> (None, 0.0, 0)
  in
  let file_state =
    let initial = config.Asset_types.native_initial_state in
    let loaded =
      match load_overlay asset with
      | Some (controller, st) ->
        [ "overlay.ratio", st.Dio_persistence.Overlay_state_store.ladder_ratio
        ; "overlay.rungs", float_of_int st.add_index
        ; "overlay.full_balance_ref",
          (if controller.Config.oc_params.full_balance_ref then 1.0 else 0.0)
        ]
      | None -> []
    in
    List.sort (fun (a, _) (b, _) -> String.compare a b) (loaded @ initial)
  in
  { Asset_events.accumulated_profit = base.accumulated_profit
  ; reserved_base = base.reserved_base
  ; profit_since_skim = base.profit_since_skim
  ; carry_credit_seq = base.carry_credit_seq
  ; recycle_seq = 0
  ; buy_lots = base.buy_lots
  ; applied_fill_ids = base.applied_fill_ids
  ; sell_levels
  ; file_state
  ; overlay_add_index
  ; overlay_entry
  ; open_orders = []
  }
;;

(** Persist the task's durable fields to the production stores. Safe to call on
    every checkpoint and shutdown; stores only receive enabled strategies. *)
let save_of_state (asset : Config.trading_config) (state : Asset_types.t) =
  let strat = state.Asset_types.strat in
  if asset.base_accumulation
  then (
    let key = base_key asset in
    let current = Dio_persistence.Base_accumulation_store.load ~key in
    let updated =
      { current with
        Dio_persistence.Base_accumulation_store.reserved_base = strat.reserved_base
      ; accumulated_profit = strat.accumulated_profit
      ; profit_since_skim = strat.profit_since_skim
      ; carry_credit_seq = max current.carry_credit_seq strat.carry_credit_seq
      ; buy_lots = strat.buy_lots
      ; applied_fill_ids = strat.applied_fill_ids
      }
    in
    Dio_persistence.Base_accumulation_store.save ~key updated);
  if asset.sell_levels
  then
    Dio_persistence.Sell_levels_store.save_async
      ~key:(sell_key asset)
      (List.map
         (fun (price, qty) ->
           { Dio_persistence.Sell_levels_store.price; qty })
         strat.sell_levels);
  (match load_overlay asset with
   | None -> ()
   | Some (controller, st) ->
     let updated =
       { st with
         Dio_persistence.Overlay_state_store.entry =
           (if strat.overlay_entry > 0.0 then strat.overlay_entry else st.entry)
       ; anchor =
           (match strat.overlay_anchor with
            | Some a when a > 0.0 -> a
            | _ -> st.anchor)
       ; add_index = strat.overlay_add_index
       ; updated_at = Unix.gettimeofday ()
       }
     in
     Dio_persistence.Overlay_state_store.save_async
       ~exchange:controller.oc_hedge_exchange
       ~base_coin:controller.oc_hedge_coin
       updated);
  ()
;;

let flush () = Dio_persistence.Persistence_orchestrator.flush_all ()
