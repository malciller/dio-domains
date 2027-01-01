open Config
module Exchange = Dio_exchange.Exchange_intf

let section = "domain_spawner"

let overlay_latency_key ~exchange ~symbol =
  Config.normalize_exchange exchange ^ ":" ^ symbol
;;

(** Mutable state tracked per supervised domain. *)
type domain_state =
  { asset : trading_config
  ; domain_handle : unit Domain.t option Atomic.t
  ; last_restart : float Atomic.t
  ; restart_count : int Atomic.t
  ; is_running : bool Atomic.t
  ; mutex : Mutex.t
  }

let domain_registry : (string, domain_state) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:32 ()
;;

let registry_mutex = Mutex.create ()
let shutdown_requested = Atomic.make false

let domain_key asset = Printf.sprintf "%s/%s" asset.exchange asset.symbol

(* Profiler caches retained for dashboard/latency rows. The v2 worker emits no
   per-cycle profiler samples; published snapshots are empty until a
   worker registers a row. *)
type domain_profilers =
  { prof_ob : Latency_profiler.t
  ; prof_exec : Latency_profiler.t
  ; prof_gate : Latency_profiler.t
  ; prof_wake : Latency_profiler.t
  ; prof_e2e : Latency_profiler.t
  ; prof_prep : Latency_profiler.t
  ; prof_strategy : Latency_profiler.t
  ; prof_cycle : Latency_profiler.t
  ; prof_native_bridge : Latency_profiler.t
  ; prof_native_run : Latency_profiler.t
  ; prof_native_actions : Latency_profiler.t
  ; prof_native_res : Latency_profiler.t
  }

let create_stage_profiler ?(bucket_us = 1) name =
  Latency_profiler.create_stage ~bucket_us name
;;

let domain_profiler_cache : (string, domain_profilers) Hashtbl.t = Hashtbl.create 8
let overlay_profiler_cache : (string, domain_profilers) Hashtbl.t = Hashtbl.create 8
let controller_profiler_cache : (string, domain_profilers) Hashtbl.t = Hashtbl.create 8
let profiler_cache_mutex = Mutex.create ()

let profiler_snapshots profs =
  [ "orderbook", Latency_profiler.published_snapshot profs.prof_ob
  ; "execution", Latency_profiler.published_snapshot profs.prof_exec
  ; "gate", Latency_profiler.published_snapshot profs.prof_gate
  ; "wake", Latency_profiler.published_snapshot profs.prof_wake
  ; "e2e", Latency_profiler.published_snapshot profs.prof_e2e
  ; "prep", Latency_profiler.published_snapshot profs.prof_prep
  ; "strategy", Latency_profiler.published_snapshot profs.prof_strategy
  ; "cycle", Latency_profiler.published_snapshot profs.prof_cycle
  ; "native_bridge", Latency_profiler.published_snapshot profs.prof_native_bridge
  ; "native_run", Latency_profiler.published_snapshot profs.prof_native_run
  ; "native_actions", Latency_profiler.published_snapshot profs.prof_native_actions
  ; "native_res", Latency_profiler.published_snapshot profs.prof_native_res
  ]
;;

let snapshots_of_table table =
  Mutex.lock profiler_cache_mutex;
  let rows = Hashtbl.fold (fun k v acc -> (k, v) :: acc) table [] in
  Mutex.unlock profiler_cache_mutex;
  List.map (fun (key, profs) -> key, profiler_snapshots profs) rows
;;

let get_overlay_profiler_snapshots () = snapshots_of_table overlay_profiler_cache
let get_controller_profiler_snapshots () = snapshots_of_table controller_profiler_cache
let get_domain_profiler_snapshots () = snapshots_of_table domain_profiler_cache

(** Derived ladder shape shared by the dashboard and v2 overlay adapter. *)
type overlay_ladder =
  { ol_start_ratio : float
  ; ol_add_threshold : float
  ; ol_add_first : float
  ; ol_add_growth : float
  ; ol_max_ratio : float
  ; ol_num_rungs : int
  ; ol_max_trail_pct : float
  }

let derive_overlay_ladder ?start_ratio ~leverage (p : overlay_params) =
  let start_ratio =
    match start_ratio with
    | Some s -> s
    | None -> p.start_ratio_pct /. 100.0
  in
  let start_ratio = Float.max 0.0 start_ratio in
  let add_threshold = p.add_threshold_pct /. 100.0 in
  let max_ratio = p.max_ratio_pct /. 100.0 in
  let start_ratio = Float.min max_ratio start_ratio in
  let gap = Float.max 0.0 (max_ratio -. start_ratio) in
  let num_rungs =
    if add_threshold <= 0.0 || gap <= 0.0
    then 0
    else int_of_float (Float.ceil (gap /. add_threshold))
  in
  let add_first, add_growth =
    if num_rungs = 0
    then 0.0, 1.0
    else if num_rungs = 1
    then gap, 1.0
    else (
      let first = Float.min gap (start_ratio *. add_threshold) in
      let f r = (first *. ((r ** float_of_int num_rungs) -. 1.0) /. (r -. 1.0)) -. gap in
      let lo = ref 1.000000001
      and hi = ref 8.0 in
      for _ = 1 to 200 do
        let mid = 0.5 *. (!lo +. !hi) in
        if f mid < 0.0 then lo := mid else hi := mid
      done;
      let growth = 0.5 *. (!lo +. !hi) in
      if Float.is_finite growth then first, growth else gap, 1.0)
  in
  let max_trail_pct =
    if leverage <= 0.0
    then 0.0
    else float_of_int num_rungs *. add_threshold /. leverage *. 100.0
  in
  { ol_start_ratio = start_ratio
  ; ol_add_threshold = add_threshold
  ; ol_add_first = add_first
  ; ol_add_growth = add_growth
  ; ol_max_ratio = max_ratio
  ; ol_num_rungs = num_rungs
  ; ol_max_trail_pct = max_trail_pct
  }
;;

let overlay_venue_leverage (c : overlay_controller) =
  match Exchange.Registry.get_market_context c.oc_hedge_exchange with
  | Some (module Mc : Exchange.Market_context.S) ->
    (match Mc.get_risk ~coin:c.oc_hedge_coin with
     | Some { Exchange.Market_context.max_leverage = Some l; _ } -> l
     | _ -> 0.0)
  | None -> 0.0
;;

type overlay_ladder_seed =
  { ls_anchor : float
  ; ls_add_index : int
  ; ls_rung_qty : float
  ; ls_carry : float
  ; ls_next_add : float
  }

let reconstruct_ladder (ladder : overlay_ladder) ~leverage ~entry ~short_qty ~accumulated ~mark =
  let r0 = ladder.ol_start_ratio in
  let threshold = ladder.ol_add_threshold in
  let first = ladder.ol_add_first in
  let growth = ladder.ol_add_growth in
  let n_max = ladder.ol_num_rungs in
  let step = if leverage > 0.0 then threshold /. leverage else 0.0 in
  let ratio = if accumulated > 0.0 then short_qty /. accumulated else 0.0 in
  let rung_size k = first *. (growth ** float_of_int k) in
  let rec walk k acc_ratio acc_price =
    if k >= n_max
    then k, acc_ratio, acc_price
    else (
      let size = rung_size k in
      let next_ratio = acc_ratio +. size in
      if next_ratio > ratio +. (1e-9 *. Float.max 1.0 (Float.abs ratio))
      then k, acc_ratio, acc_price
      else
        walk
          (k + 1)
          next_ratio
          (acc_price +. (size *. (1.0 +. (float_of_int (k + 1) *. step)))))
  in
  let filled, r_n, weighted = walk 0 r0 r0 in
  let anchor =
    if entry > 0.0 && r_n > 0.0 && weighted > 0.0
    then entry *. r_n /. weighted
    else if entry > 0.0
    then entry
    else mark
  in
  let price_rung =
    if mark > 0.0 && anchor > 0.0 && step > 0.0
    then int_of_float (Float.floor ((((mark /. anchor) -. 1.0) /. step) +. 1e-9))
    else filled
  in
  let price_rung = max 0 (min n_max price_rung) in
  let index, carry =
    if price_rung > filled
    then (
      let carry = ref 0.0 in
      for k = filled to price_rung - 2 do
        carry := !carry +. (rung_size k *. accumulated)
      done;
      price_rung - 1, !carry)
    else price_rung, 0.0
  in
  let rung_qty = if index < n_max then rung_size index *. accumulated else 0.0 in
  let next_add =
    if index < n_max && anchor > 0.0 && step > 0.0
    then anchor *. (1.0 +. (float_of_int (index + 1) *. step))
    else 0.0
  in
  { ls_anchor = anchor
  ; ls_add_index = index
  ; ls_rung_qty = rung_qty
  ; ls_carry = carry
  ; ls_next_add = next_add
  }
;;

let sale_funded_pending ~target ~open_long_base = target > open_long_base +. 1e-9

let register_domain asset =
  let key = domain_key asset in
  let state =
    { asset
    ; domain_handle = Atomic.make None
    ; last_restart = Atomic.make (Unix.time ())
    ; restart_count = Atomic.make 0
    ; is_running = Atomic.make false
    ; mutex = Mutex.create ()
    }
  in
  Mutex.lock registry_mutex;
  Ds.Cow_table.set domain_registry key state;
  Mutex.unlock registry_mutex;
  state
;;

let controller_ref : Asset_lane_controller.t option ref = ref None
let controller_thread_ref : Thread.t option ref = ref None
let controller_mutex = Mutex.create ()

let order_by_cpu_priority (assets : trading_config list) =
  List.stable_sort
    (fun (a : trading_config) b -> compare b.cpu_priority a.cpu_priority)
    assets
;;

let stop_controller () =
  Mutex.lock controller_mutex;
  let controller = !controller_ref in
  let thread = !controller_thread_ref in
  Mutex.unlock controller_mutex;
  match controller with
  | None -> ()
  | Some controller ->
    Asset_lane_controller.stop controller;
    (match thread with
     | Some thread ->
       (try Thread.join thread with
        | _ -> ())
     | None -> ());
    Asset_lane_controller.shutdown controller;
    Mutex.lock controller_mutex;
    controller_ref := None;
    controller_thread_ref := None;
    Mutex.unlock controller_mutex;
    Mutex.lock registry_mutex;
    Ds.Cow_table.iter
      (fun _ st -> Atomic.set st.is_running false)
      domain_registry;
    Mutex.unlock registry_mutex
;;

let get_asset_runtime_state ~exchange ~symbol =
  Mutex.lock controller_mutex;
  let controller = !controller_ref in
  Mutex.unlock controller_mutex;
  match controller with
  | None -> None
  | Some controller ->
    Asset_lane_controller.inspect_asset controller ~exchange ~symbol
;;

let spawn_supervised_domains_for_assets
  (config : config)
  (fee_fetcher : trading_config -> trading_config)
  (assets : trading_config list)
  : Thread.t
  =
  if assets <> [] then Exposure.start ();
  if Config.get_overlay_instances () <> [] || get_overlay_controllers () <> []
  then Aux_services.start ();
  let registered = List.map register_domain (order_by_cpu_priority assets) in
  Config.apply_gc_config ();
  let assets_with_fees = List.map fee_fetcher assets in
  let controller = Asset_lane_controller.create config assets_with_fees in
  Mutex.lock controller_mutex;
  controller_ref := Some controller;
  Mutex.unlock controller_mutex;
  List.iter (fun st -> Atomic.set st.is_running true) registered;
  let thread =
    Thread.create
      (fun () ->
        (try Asset_lane_controller.run controller with
         | exn ->
           Logging.critical_f
             ~section
             "asset lane controller crashed: %s"
             (Printexc.to_string exn));
        List.iter (fun st -> Atomic.set st.is_running false) registered)
      ()
  in
  Mutex.lock controller_mutex;
  controller_thread_ref := Some thread;
  Mutex.unlock controller_mutex;
  thread
;;

let get_domain_status () =
  Mutex.lock registry_mutex;
  let status =
    Ds.Cow_table.fold
      (fun key state acc ->
        let running = Atomic.get state.is_running in
        let restart_count = Atomic.get state.restart_count in
        let last_restart = Atomic.get state.last_restart in
        (key, (running, restart_count, last_restart)) :: acc)
      domain_registry
      ~init:[]
  in
  Mutex.unlock registry_mutex;
  status
;;

let clear_domain_registry () =
  stop_controller ();
  Mutex.lock registry_mutex;
  Ds.Cow_table.clear domain_registry;
  Mutex.unlock registry_mutex
;;

let stop_all_domains () =
  Logging.info ~section "Stopping all supervised asset lanes...";
  Atomic.set shutdown_requested true;
  stop_controller ();
  Asset_persistence.flush ()
;;

let () =
  Dio_strategies.Strategy_capital_plan.set_overlay_required (fun exchange ->
    try Overlay_reserve.required_net ~exchange with
    | _ -> Float.nan);
  Dio_strategies.Strategy_capital_plan.set_overlay_release (fun exchange budget ->
    try Aux_services.overlay_release_price ~exchange ~budget with
    | _ -> None)
;;
