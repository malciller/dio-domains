(* [Domain.spawn] is marked [do_not_spawn_domains] because unbounded domains degrade GC.
   This module spawns a bounded, supervised set of long-lived per-asset domains; the alert
   is acknowledged here. *)
[@@@alert "-unsafe_multidomain"]
[@@@alert "-do_not_spawn_domains"]

open Config
module Fear_and_greed = Cmc.Fear_and_greed

(* Capital-oracle runtime; explicit alias avoids opening Dio_oracle. *)
module Oracle_runtime = Dio_oracle.Oracle_runtime
module Oracle_types = Dio_oracle.Oracle_types
module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

let section = "domain_spawner"

(* Immutable; emitted every cycle, so reuse it instead of allocating one per pass. *)
let book_update_event = Dio_strategies.Strategy_runtime.make_event "book_update" []
let book_update_events = [ "book_update", [] ]

(** Round-robin CPU allocator for the per-asset trading domains: pins each to a P-core
    (see [Thread_affinity]) so a busy cycle cannot be migrated onto an E-core or preempted
    against other runnable threads - the source of the wall >> cpu p999 stalls. Returns
    [-1] (no pinning) when no CPU list is configured or the topology is unavailable.

    Built on first use, not at module init: the allocator snapshots the CPU-list
    environment variables, and dotenv has not run when this module is loaded. A mutex
    memo, not [Lazy.force], because domains may race the first allocation. *)
let cpu_alloc_mutex = Mutex.create ()

let cpu_alloc_cell : (unit -> int) option ref = ref None

let get_cpu_allocator () =
  match !cpu_alloc_cell with
  | Some f -> f
  | None ->
    Mutex.lock cpu_alloc_mutex;
    let f =
      match !cpu_alloc_cell with
      | Some f -> f
      | None ->
        let f = Thread_affinity.make_allocator () in
        cpu_alloc_cell := Some f;
        f
    in
    Mutex.unlock cpu_alloc_mutex;
    f
;;

(** Sampling mask for the per-cycle [Gc.quick_stat] capture, which allocates ~24 words and
    costs ~0.3us. Sampling every cycle was pure per-cycle overhead on the hot path; sample
    1-in-4 so a PREP tail spike is still attributed to a minor/major collection. *)
let gc_sample_mask = 0x3

(** Quote-balance age, in seconds, above which a snapshot is not authoritative. Stale
    snapshot: an under-funded buy is still attempted (the exchange's verdict rules). Fresh
    snapshot: an unfunded buy is skipped. Unknown age (no freshness tracking) is treated
    as stale. *)
let stale_balance_age_seconds = 60.0

(** True for crypto exchanges, mirroring the capital oracle's rule
    (Oracle_tasks.calendar_kind_of_exchange). Crypto assets blend Fear & Greed into
    sizing; equities are sized by the oracle alone and never consume F&G values. *)
let is_crypto_exchange = function
  | "hyperliquid" | "kraken" -> true
  | _ -> false
;;

(** Construct a unique registry key from exchange and symbol. *)
let domain_key asset = Printf.sprintf "%s/%s" asset.exchange asset.symbol

(* Execution-ring read position per asset. It survives a domain restart inside this
   process: a restarted domain that began at 0 replayed every historical execution and
   re-booked carry fills. A fresh process starts at 0 on purpose, because the first scan
   replays the venue snapshot to restore order tracking. *)
let exec_positions : (string, int) Hashtbl.t = Hashtbl.create 32
let exec_positions_mutex = Mutex.create ()

let load_exec_position key =
  Mutex.lock exec_positions_mutex;
  let pos = Option.value (Hashtbl.find_opt exec_positions key) ~default:0 in
  Mutex.unlock exec_positions_mutex;
  pos
;;

let save_exec_position key pos =
  Mutex.lock exec_positions_mutex;
  Hashtbl.replace exec_positions key pos;
  Mutex.unlock exec_positions_mutex
;;

(** Persisted accumulation entry that owns a carry controller's recycled profit: the leg
    with a primary strategy. Empty when the controller has no grid leg. *)
let credit_store_key (c : overlay_controller) =
  match List.find_opt (fun (l : overlay_leg) -> l.ol_has_grid) c.oc_legs with
  | None -> ""
  | Some l ->
    (match
       Dio_persistence.Persistence_orchestrator
       .unique_configured_strategy_for_symbol_and_venue
         ~symbol:l.ol_symbol
         ~venue:l.ol_exchange
     with
     | Some strategy ->
       Dio_persistence.Base_accumulation_store.key_of
         ~strategy
         ~symbol:l.ol_symbol
         ~venue:l.ol_exchange
     | None -> "")
;;

(** Mutable state tracked per supervised domain. *)
type domain_state =
  { asset : trading_config
  ; domain_handle : unit Domain.t option Atomic.t
  ; last_restart : float Atomic.t
  ; restart_count : int Atomic.t
  ; is_running : bool Atomic.t
  ; mutex : Mutex.t
  ; pinned_cpu : int
  (** Trading CPU assigned once at registration and reused on every restart, so a
      restarted domain returns to its own core. [-1] means no core was available (more
      domains than trading CPUs): the domain stays unpinned and shares. *)
  }

(* Global registry mapping domain keys to their supervisor state. Inserted and removed
   under [registry_mutex] by the supervisor, but read by each trading Domain at the top of
   its loop to fetch its own state — that read bypassed the lock, so a domain restarting
   while another reads was a live resize race. Copy-on-write makes the read lock-free. *)
let domain_registry : (string, domain_state) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:32 ()
;;

let registry_mutex = Mutex.create ()

(** Atomic flag set to true when graceful shutdown is requested. *)
let shutdown_requested = Atomic.make false

(** Per-symbol latency profiler cache. Persists across domain restarts so the profiler
    objects are allocated once per symbol, not per asset_domain_worker invocation. *)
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

(* Stage-profiler geometry lives in [Latency_profiler.create_stage]: 2000 one-microsecond
   buckets x 4 rolling windows instead of 10k x 8. The rings are live major-heap words and
   were ~150MB across the process, which the major GC then scanned on the trading domains'
   behalf. See the comment on [stage_max_latency_us]. *)
let create_stage_profiler ?(bucket_us = 1) name =
  Latency_profiler.create_stage ~bucket_us name
;;

let domain_profiler_cache : (string, domain_profilers) Hashtbl.t = Hashtbl.create 8

(** One generic overlay instance runs inside its owner's domain, so its cycle has no
    domain row of its own. This gives it one: keyed by the instance (stable across domain
    restarts) and published under "<venue>:<instrument>", so the latency table can nest it
    under the owning asset with the other overlay legs and colour each leg by its venue. *)
type overlay_profiler =
  { oip_exchange : string
  ; oip_symbol : string
  ; oip_profs : domain_profilers (* the leg's own phases, same columns as a domain *)
  }

let overlay_profiler_cache : (string, overlay_profiler) Hashtbl.t = Hashtbl.create 8
let profiler_cache_mutex = Mutex.create ()

(** Row key for an overlay instance's latency row. One owner can hold the same coin on two
    venues, so the venue is part of the key. *)
let overlay_latency_key ~exchange ~symbol =
  Config.normalize_exchange exchange ^ ":" ^ symbol
;;

let get_overlay_profiler ~owner_exchange ~owner_symbol ~id ~exchange ~symbol =
  let key = Config.overlay_instance_key ~owner_exchange ~owner_symbol ~id in
  Mutex.lock profiler_cache_mutex;
  let p =
    match Hashtbl.find_opt overlay_profiler_cache key with
    | Some p -> p
    | None ->
      let create suffix = create_stage_profiler (symbol ^ ":overlay:" ^ suffix) in
      let p =
        { oip_exchange = Config.normalize_exchange exchange
        ; oip_symbol = symbol
        ; oip_profs =
            { prof_ob = create "ob"
            ; prof_exec = create "exec"
            ; prof_gate = create "gate"
            ; prof_wake = create "wake"
            ; prof_e2e = create "e2e"
            ; prof_prep = create "prep"
            ; prof_strategy = create "strategy"
            ; prof_cycle = create "cycle"
            ; prof_native_bridge = create "native_bridge"
            ; prof_native_run = create "native_run"
            ; prof_native_actions = create "native_actions"
            ; prof_native_res = create "native_res"
            }
        }
      in
      Hashtbl.replace overlay_profiler_cache key p;
      p
  in
  Mutex.unlock profiler_cache_mutex;
  p
;;

(** Every overlay instance row, keyed by "<venue>:<instrument>". *)
let get_overlay_profiler_snapshots () =
  Mutex.lock profiler_cache_mutex;
  let rows =
    Hashtbl.fold
      (fun _ p acc ->
        (overlay_latency_key ~exchange:p.oip_exchange ~symbol:p.oip_symbol, p.oip_profs)
        :: acc)
      overlay_profiler_cache
      []
  in
  Mutex.unlock profiler_cache_mutex;
  List.map
    (fun (key, profs) ->
      ( key
      , [ "orderbook", Latency_profiler.published_snapshot profs.prof_ob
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
        ] ))
    rows
;;

(** One carry controller runs inside the domain of the instrument it hedges, so when a
    grid already owns that domain the controller has no row of its own. This gives each
    controller a row keyed by its hedge venue, so the perp leg is visible and timed even
    when it shares a domain with the grid. *)
let controller_profiler_cache : (string, domain_profilers) Hashtbl.t = Hashtbl.create 8

let get_controller_profiler ~exchange ~coin =
  let key = overlay_latency_key ~exchange ~symbol:coin in
  Mutex.lock profiler_cache_mutex;
  let p =
    match Hashtbl.find_opt controller_profiler_cache key with
    | Some p -> p
    | None ->
      let create suffix = create_stage_profiler (coin ^ ":carry:" ^ suffix) in
      let p =
        { prof_ob = create "ob"
        ; prof_exec = create "exec"
        ; prof_gate = create "gate"
        ; prof_wake = create "wake"
        ; prof_e2e = create "e2e"
        ; prof_prep = create "prep"
        ; prof_strategy = create "strategy"
        ; prof_cycle = create "cycle"
        ; prof_native_bridge = create "native_bridge"
        ; prof_native_run = create "native_run"
        ; prof_native_actions = create "native_actions"
        ; prof_native_res = create "native_res"
        }
      in
      Hashtbl.replace controller_profiler_cache key p;
      p
  in
  Mutex.unlock profiler_cache_mutex;
  p
;;

let get_controller_profiler_snapshots () =
  Mutex.lock profiler_cache_mutex;
  let rows =
    Hashtbl.fold (fun key profs acc -> (key, profs) :: acc) controller_profiler_cache []
  in
  Mutex.unlock profiler_cache_mutex;
  List.map
    (fun (key, profs) ->
      ( key
      , [ "orderbook", Latency_profiler.published_snapshot profs.prof_ob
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
        ] ))
    rows
;;

let get_domain_profilers symbol =
  Mutex.lock profiler_cache_mutex;
  let profs =
    match Hashtbl.find_opt domain_profiler_cache symbol with
    | Some p -> p
    | None ->
      let p =
        { prof_ob = create_stage_profiler (symbol ^ ":ob")
        ; prof_exec = create_stage_profiler (symbol ^ ":exec")
        ; prof_gate = create_stage_profiler (symbol ^ ":gate")
        ; prof_wake = create_stage_profiler (symbol ^ ":wake")
        ; prof_e2e = create_stage_profiler (symbol ^ ":e2e")
        ; prof_prep = create_stage_profiler (symbol ^ ":prep")
        ; prof_strategy = create_stage_profiler (symbol ^ ":strategy")
        ; prof_cycle = create_stage_profiler (symbol ^ ":cycle")
        ; prof_native_bridge = create_stage_profiler (symbol ^ ":native_bridge")
        ; prof_native_run = create_stage_profiler (symbol ^ ":native_run")
        ; prof_native_actions = create_stage_profiler (symbol ^ ":native_actions")
        ; prof_native_res = create_stage_profiler (symbol ^ ":native_res")
        }
      in
      Hashtbl.replace domain_profiler_cache symbol p;
      p
  in
  Mutex.unlock profiler_cache_mutex;
  profs
;;

(** Path of the strategy file bound to an entry by name convention
    ([strategies/<name>.strategy] preferred, then .json). *)
let strategy_file_path (asset : trading_config) =
  match Dio_strategies.Strategy_loader.locate ~name:asset.strategy with
  | Some path -> Some path
  | None -> None
;;

(** The compiled strategy file bound to an entry, if any. Data-driven dispatch: an asset's
    behaviour is selected by its bound file, never by the strategy name. *)
let load_bound_strategy (asset : trading_config) : Dio_strategies.Strategy_file.t option =
  match strategy_file_path asset with
  | None -> None
  | Some path ->
    (match Dio_strategies.Strategy_loader.parse_file ~path with
     | Ok f -> Some f
     | Error _ -> None)
;;

(** Whether an entry is backed by a strategy file (i.e. runs the config-driven engine). *)
let is_strategy_file_asset (asset : trading_config) =
  Option.is_some (load_bound_strategy asset)
;;

(** Derived ladder shape. Rung count, add sizes, and trail are all outputs of [start],
    [max], and the ROE [add_threshold]; none are configured.

    Bands are spaced from the ladder anchor. An entry-anchored band recedes as adds lift
    the average, so a fixed ROE step would buy a widening price gap. *)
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

(** Maximum venue leverage for an overlay's hedge asset, from startup instrument metadata.
    Seeds the ladder and take-profit only while no live position supplies the account's
    actual leverage. *)
let overlay_venue_leverage (c : overlay_controller) =
  match Dio_exchange.Exchange_intf.Registry.get_market_context c.oc_hedge_exchange with
  | Some (module Mc : Dio_exchange.Exchange_intf.Market_context.S) ->
    (match Mc.get_risk ~coin:c.oc_hedge_coin with
     | Some { Dio_exchange.Exchange_intf.Market_context.max_leverage = Some l; _ } -> l
     | _ -> 0.0)
  | None -> 0.0
;;

(** Reconstructed ladder position from an open short. *)
type overlay_ladder_seed =
  { ls_anchor : float
  ; ls_add_index : int
  ; ls_rung_qty : float
  ; ls_carry : float
  ; ls_next_add : float
  }

(* One generic additional overlay-strategy instance running inside the owner grid's
   domain. The strategy file owns its policy; the engine owns state persistence and event
   dispatch. *)

(** Remembered order intent for one dedup key. A compiled strategy emits a small fixed set
    of keys each pass (entry, take-profit), so one slot per key is enough to recognise a
    repeat. *)
type order_intent_memo =
  { mutable om_key : string
  ; mutable om_market : string
  ; mutable om_side : string
  ; mutable om_tif : string
  ; mutable om_qty : float
  ; mutable om_price : float
  ; mutable om_reduce_only : bool
  ; mutable om_valid : bool
  ; mutable om_gen : int
  }

let create_intent_memos n =
  Array.init n (fun _ ->
    { om_key = ""
    ; om_market = ""
    ; om_side = ""
    ; om_tif = ""
    ; om_qty = 0.0
    ; om_price = 0.0
    ; om_reduce_only = false
    ; om_valid = false
    ; om_gen = -1
    })
;;

type native_shadow =
  { ns_program : Dio_strategies.Strategy_program.program
  ; ns_env : Dio_strategies.Strategy_ir.env
  ; ns_sink : Dio_strategies.Strategy_program.sink
  ; ns_resolved : Dio_strategies.Strategy_program.resolved_slot array
  ; ns_state_slots : Dio_strategies.Strategy_program.resolved_slot array
      (* Last value synced out of each state slot. Publishing a state value boxes it, so
         the sync compares the unboxed env value first and touches the runtime only on a
         change; the compiled program rewrites most of its state every pass, but only a
         few values actually move. *)
  ; ns_sync_f : float array
  ; ns_sync_i : int array
  ; ns_sync_b : bool array
  ; ns_sync_s : string array
  (** Fact sink that writes into [ns_env] instead of the interpreter's platform table. *)
  ; ns_facts : Dio_strategies.Strategy_runtime.facts_io
      (* Per-key memory of the last executed order intent and the venue's open-orders
         generation right after it. A compressed overlay re-emits its resting orders on
         every book event, and the engine's replace scans the venue's order index to
         discover the order already matches. Skip when the intent is unchanged and the
         venue reports no order change since the execution that settled it. *)
  ; ns_memos : order_intent_memo array
  ; ns_oi_symbol : string
  ; ns_key : string (** identity in the promoted set: survives restarts *)
  ; mutable ns_live : bool
  }

(** Provider switch. The compiled path is on unless explicitly disabled; a new asset is
    picked up from the config like any other. *)

let native_value kind (env : Dio_strategies.Strategy_ir.env) index =
  match kind with
  | Dio_strategies.Strategy_ir.K_float ->
    Dio_strategies.Strategy_expr.V_float env.floats.(index)
  | K_int -> V_int env.ints.(index)
  | K_bool -> V_bool env.bools.(index)
  | K_string -> V_string env.strings.(index)
;;

let sync_native_state rt (ns : native_shadow) =
  Array.iter
    (fun (rs : Dio_strategies.Strategy_program.resolved_slot) ->
      let env = ns.ns_env in
      let publish () =
        Dio_strategies.Strategy_runtime.set_state_slot
          rt
          rs.rs_slot
          (native_value rs.rs_kind env rs.rs_env)
      in
      match rs.rs_kind with
      | Dio_strategies.Strategy_ir.K_float ->
        let v = env.Dio_strategies.Strategy_ir.floats.(rs.rs_env) in
        if not (Float.equal v ns.ns_sync_f.(rs.rs_env))
        then (
          ns.ns_sync_f.(rs.rs_env) <- v;
          publish ())
      | K_int ->
        let v = env.ints.(rs.rs_env) in
        if v <> ns.ns_sync_i.(rs.rs_env)
        then (
          ns.ns_sync_i.(rs.rs_env) <- v;
          publish ())
      | K_bool ->
        let v = env.bools.(rs.rs_env) in
        if Bool.equal v ns.ns_sync_b.(rs.rs_env)
        then ()
        else (
          ns.ns_sync_b.(rs.rs_env) <- v;
          publish ())
      | K_string ->
        let v = env.strings.(rs.rs_env) in
        if String.equal v ns.ns_sync_s.(rs.rs_env)
        then ()
        else (
          ns.ns_sync_s.(rs.rs_env) <- v;
          publish ()))
    ns.ns_state_slots
;;

(** Run one engine phase from the compiled command stream. The body lives in
    [Strategy_run], which replay and tests drive, so a live domain cannot drift from the
    path that is exercised by tests. *)
let run_engine_phase ctx rt id = Dio_strategies.Strategy_run.run_engine_phase ctx rt id

(** Venue open-order generation. One read per pass, not per intent: an execution that
    bumps the generation leaves the other intents' stamps one interval behind, which costs
    a single extra pass later and never skips a required one. *)
let open_orders_generation ctx (ns : native_shadow) =
  match ctx.Dio_strategies.Strategy_cycle_engine.cg_exchange_module with
  | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
    (try Ex.get_open_orders_generation ~symbol:ns.ns_oi_symbol with
     | _ -> -1)
  | None -> -1
;;

(** Executor for the order intents of one pass. Each intent is deduped against the last
    one placed under the same [dedup_key], and re-placed when the venue's open-order
    generation has moved since. A zero-size intent is a cancel. *)
let make_order_executor ctx (ns : native_shadow) ~orders ~gen_now =
  let next_order = ref 0 in
  fun () ->
    if !next_order < orders
    then (
      let o = ns.ns_sink.Dio_strategies.Strategy_program.orders.(!next_order) in
      incr next_order;
      (* One memo slot per dedup key: a pass emits entry plus take-profit, and a single
         slot would see each as a change of the other. *)
      let memo =
        match
          Array.find_opt
            (fun (m : order_intent_memo) ->
              m.om_valid && String.equal m.om_key o.dedup_key)
            ns.ns_memos
        with
        | Some m -> m
        | None ->
          (match
             Array.find_opt (fun (m : order_intent_memo) -> not m.om_valid) ns.ns_memos
           with
           | Some m ->
             m.om_valid <- true;
             m.om_key <- o.dedup_key;
             m
           | None ->
             let m = ns.ns_memos.(0) in
             m.om_valid <- true;
             m.om_key <- o.dedup_key;
             m)
      in
      (* A zero-size intent is a cancel: its price is only a placeholder the strategy
         re-reads from the book each tick, so comparing it would defeat the skip. *)
      let compares_price = o.Dio_strategies.Strategy_program.qty > 0.0 in
      let unchanged =
        memo.om_valid
        && Float.equal memo.om_qty o.qty
        && ((not compares_price) || Float.equal memo.om_price o.price)
        && Bool.equal memo.om_reduce_only o.reduce_only
        && String.equal memo.om_market o.market
        && String.equal memo.om_side o.side
        && String.equal memo.om_tif o.tif
      in
      if (not unchanged) || gen_now <> memo.om_gen
      then (
        Dio_strategies.Strategy_cycle_engine.order_replace
          ctx
          ~symbol:None
          ~market:o.Dio_strategies.Strategy_program.market
          ~side:o.side
          ~qty:o.qty
          ~price:(if o.price > 0.0 then Some o.price else None)
          ~tif:o.tif
          ~reduce_only:o.reduce_only
          ~post_only:false
          ~dedup_key:o.dedup_key;
        memo.om_market <- o.market;
        memo.om_side <- o.side;
        memo.om_qty <- o.qty;
        memo.om_price <- o.price;
        memo.om_tif <- o.tif;
        memo.om_reduce_only <- o.reduce_only;
        memo.om_gen <- gen_now;
        memo.om_valid <- true))
;;

(** Execute a compiled pass for a grid instance.

    Unlike an overlay pass, a grid's engine phases run inside the same command stream:
    state written by the file is pushed to the runtime before a phase runs, and state a
    phase writes is pulled back afterwards. *)
let execute_grid_native ctx rt (ns : native_shadow) ~price:_ ~now:_ ~event:_ =
  let module P = Dio_strategies.Strategy_program in
  let sink = ns.ns_sink in
  let orders = sink.P.order_count in
  let gen_now = if orders > 0 then open_orders_generation ctx ns else -1 in
  let exec_order = make_order_executor ctx ns ~orders ~gen_now in
  let dirty = ref true in
  for c = 0 to sink.P.cmd_count - 1 do
    match sink.cmds.(c) with
    | P.Cm_state -> dirty := true
    | P.Cm_phase id ->
      (* Push state only when the file assigned something since the last phase: a pass
         otherwise leaves the runtime's state untouched and a sync per phase would walk
         every slot for nothing. *)
      if !dirty
      then (
        sync_native_state rt ns;
        dirty := false);
      run_engine_phase ctx rt id;
      (* The phase writes state through the runtime; read it back before the next phase. *)
      Dio_strategies.Strategy_program.fill_state_slots ns.ns_program rt ns.ns_env
    | P.Cm_order ->
      (* A grid file may carry order intents alongside its engine phases (take-profit and
         re-hedge legs): run them in source order like the overlay executor does. *)
      exec_order ()
    | P.Cm_reserve amount ->
      Dio_strategies.Strategy_cycle_engine.quote_reserve ctx ~amount
    | P.Cm_release -> Dio_strategies.Strategy_cycle_engine.quote_reserve ctx ~amount:0.0
    | P.Cm_credit (seq, qty) ->
      Dio_strategies.Strategy_cycle_engine.credit_profit ctx ~qty ~seq
  done;
  sync_native_state rt ns
;;

(** One compiled pass for a grid asset: refresh the env from the runtime (a grid's runtime
    state is authoritative, because engine phases write it), run the program, then execute
    the command stream. Every grid event - a book tick or an order lifecycle event - goes
    through here, so a fill reaches the strategy file exactly as an interpreter would have
    seen it. *)
let run_compiled_grid
  ?(measure = false)
  ?(prof_strategy = None)
  ?(prof_bridge = None)
  ?(prof_run = None)
  ?(prof_actions = None)
  (ctx : Dio_strategies.Strategy_cycle_engine.ctx)
  (rt : Dio_strategies.Strategy_runtime.t)
  (ns : native_shadow)
  ~price
  ~now
  ~event
  ~event_kind
  ~event_fields
  =
  rt.Dio_strategies.Strategy_runtime.event <- Some event;
  let t0 = if measure then Monotonic_clock.now_ns () else 0 in
  Dio_strategies.Strategy_program.fill_env_resolved
    ~state:true
    ns.ns_resolved
    rt
    ns.ns_env
    ~price
    ~now
    ~event_kind
    ~event_fields;
  let t_fill1 = if t0 > 0 then Monotonic_clock.now_ns () else 0 in
  Dio_strategies.Strategy_program.run ns.ns_program ns.ns_env ns.ns_sink;
  let t_run1 = if t0 > 0 then Monotonic_clock.now_ns () else 0 in
  execute_grid_native ctx rt ns ~price ~now ~event:event_kind;
  if measure
  then (
    let t_end = Monotonic_clock.now_ns () in
    let total = t_end - t0 in
    if total > 0
    then Option.iter (fun p -> Latency_profiler.record_ns p total) prof_strategy;
    let bridge = t_fill1 - t0 in
    let run = t_run1 - t_fill1 in
    let acts = t_end - t_run1 in
    if bridge > 0
    then Option.iter (fun p -> Latency_profiler.record_ns p bridge) prof_bridge;
    if run > 0 then Option.iter (fun p -> Latency_profiler.record_ns p run) prof_run;
    if acts > 0 then Option.iter (fun p -> Latency_profiler.record_ns p acts) prof_actions)
;;

(** Run the compiled action sink straight against the engine. The interpreter path goes
    through [Strategy_runtime.handlers], which rebuilds an argument association list per
    action and re-parses it; the sink already holds typed fields, so call the same engine
    actions directly. *)
let execute_native ?(marks = [||]) ctx rt (ns : native_shadow) =
  let mark i = if Array.length marks > i then marks.(i) <- Monotonic_clock.now_ns () in
  mark 0;
  let sink = ns.ns_sink in
  let orders = sink.Dio_strategies.Strategy_program.order_count in
  let gen_now = if orders > 0 then open_orders_generation ctx ns else -1 in
  let exec_order = make_order_executor ctx ns ~orders ~gen_now in
  (* Replay the pass in source order: an engine phase and an order intent interleave
     exactly as the file lists them. *)
  for c = 0 to sink.Dio_strategies.Strategy_program.cmd_count - 1 do
    match sink.cmds.(c) with
    | Dio_strategies.Strategy_program.Cm_order -> exec_order ()
    | Cm_state -> ()
    | Cm_phase id -> run_engine_phase ctx rt id
    | Cm_reserve amount -> Dio_strategies.Strategy_cycle_engine.quote_reserve ctx ~amount
    | Cm_release -> Dio_strategies.Strategy_cycle_engine.quote_reserve ctx ~amount:0.0
    | Cm_credit (seq, qty) ->
      Dio_strategies.Strategy_cycle_engine.credit_profit ctx ~qty ~seq
  done;
  mark 1;
  mark 2;
  (* A live instance keeps its state in the env; no engine action in an overlay pass
     writes runtime state slots (the credit and reserve actions touch the strategy-state
     record and the venue ledgers), so the runtime copy is not maintained at all. A shadow
     still needs it, because the interpreter is the reference it is compared against. *)
  if not ns.ns_live then sync_native_state rt ns;
  mark 3
;;

let make_native_shadow ~file ~symbol ~key rt =
  ignore key;
  match Dio_strategies.Strategy_program.compile file with
  | Error m ->
    (* There is no interpreter to fall back to: a file the compiler cannot lower means
       this asset does not trade. Loud, at startup, rather than a quiet second engine. *)
    Logging.critical_f
      ~section:"native_shadow"
      "strategy %s failed to compile, %s will not trade: %s"
      file.Dio_strategies.Strategy_file.name
      symbol
      m;
    None
  | Ok program ->
    let l = program.Dio_strategies.Strategy_program.layout in
    let env : Dio_strategies.Strategy_ir.env =
      { floats = Array.make (max 1 l.float_count) 0.0
      ; ints = Array.make (max 1 l.int_count) 0
      ; bools = Array.make (max 1 l.bool_count) false
      ; strings = Array.make (max 1 l.string_count) ""
      ; price = 0.0
      ; now = 0.0
      ; event_kind = ""
      ; event_side = ""
      }
    in
    let sink = Dio_strategies.Strategy_program.create_sink () in
    let resolved = Dio_strategies.Strategy_program.resolve program in
    Dio_strategies.Strategy_program.fill_env_resolved
      resolved
      rt
      env
      ~price:0.0
      ~now:0.0
      ~event_kind:""
      ~event_fields:[];
    (* Startup self-check: the compiled pass cost on this host, logged once, so the
       per-window profile can be read against a known-cold baseline. *)
    (* Runs the file's unguarded state writes 20k times, so it must not touch the live
       env: overlay instances fill state only at creation and would keep the values. *)
    (let n = 20_000 in
     let saved =
       ( Array.copy env.Dio_strategies.Strategy_ir.floats
       , Array.copy env.Dio_strategies.Strategy_ir.ints
       , Array.copy env.Dio_strategies.Strategy_ir.bools
       , Array.copy env.Dio_strategies.Strategy_ir.strings )
     in
     let w0 = Monotonic_clock.minor_words () in
     let t0 = Monotonic_clock.now_ns () in
     for _ = 1 to n do
       Dio_strategies.Strategy_program.run program env sink
     done;
     let s_f, s_i, s_b, s_s = saved in
     Array.blit s_f 0 env.Dio_strategies.Strategy_ir.floats 0 (Array.length s_f);
     Array.blit s_i 0 env.Dio_strategies.Strategy_ir.ints 0 (Array.length s_i);
     Array.blit s_b 0 env.Dio_strategies.Strategy_ir.bools 0 (Array.length s_b);
     Array.blit s_s 0 env.Dio_strategies.Strategy_ir.strings 0 (Array.length s_s);
     let t1 = Monotonic_clock.now_ns () in
     let w1 = Monotonic_clock.minor_words () in
     Logging.info_f
       ~section:"native_shadow"
       "compiled %s: %d steps, %.0f ns/pass, %.2f words/pass"
       file.Dio_strategies.Strategy_file.name
       (Array.length program.Dio_strategies.Strategy_program.steps)
       (float (t1 - t0) /. float n)
       (float (w1 - w0) /. float n));
    Some
      { ns_program = program
      ; ns_env = env
      ; ns_sink = sink
      ; ns_resolved = resolved
      ; ns_state_slots =
          Array.of_list
            (Array.to_list resolved
             |> List.filter (fun (rs : Dio_strategies.Strategy_program.resolved_slot) ->
               rs.rs_scope = Dio_strategies.Strategy_expr.State))
      ; ns_sync_f = Array.make (max 1 program.layout.float_count) nan
      ; ns_sync_i = Array.make (max 1 program.layout.int_count) min_int
      ; ns_sync_b = Array.make (max 1 program.layout.bool_count) false
      ; ns_sync_s = Array.make (max 1 program.layout.string_count) ""
      ; ns_facts = Dio_strategies.Strategy_program.env_facts_io program env rt
      ; ns_memos = create_intent_memos 4
      ; ns_oi_symbol = symbol
      ; ns_key = key
      ; ns_live = true
      }
;;

type overlay_instance_rt =
  { oir_config : Config.overlay_instance
  ; oir_asset : Dio_strategies.Strategy_state.trading_config
  ; oir_ctx : Dio_strategies.Strategy_cycle_engine.ctx
  ; oir_rt : Dio_strategies.Strategy_runtime.t
  ; oir_state : Yojson.Basic.t ref
  ; mutable oir_seen_positions_at : float
  ; mutable oir_seen_margin_at : float
  ; mutable oir_diag_at : float (* blocked-log throttle *)
  (** Capabilities declared by the strategy file; selects engine integration. *)
  ; oir_capabilities : string list
  (** Balance-only inventory legs the hedge sums into its accumulated basis: the owner
      entry first, then every [inventory] leg declared on the overlay. *)
  ; oir_inventory_legs : (string * string) list
  (** Resting-sell caches aligned with [oir_inventory_legs]. *)
  ; oir_inventory_caches : Overlay_inventory.open_sell_cache array
  (** Generation-cached tradeable reader aligned with [oir_inventory_legs]. *)
  ; oir_inventory_free : (unit -> float) array
  ; oir_adopt_untagged : bool
  (** This instance owns its venue market exclusively and the venue drops the userref, so
      a resting order of the matching side and reduce-only flag is this book's own. *)
  ; oir_profs : domain_profilers (* this instance's own phases *)
  ; oir_native : native_shadow option
  ; oir_mark_key : string
  (** Prebuilt funding-store key for this instance's mark lookups, which run every tick. *)
  ; oir_venue : (module Dio_exchange.Exchange_intf.S) option
  ; oir_book_pos : unit -> int
  (** Ring position of the book this instance actually trades (its venue instrument), read
      through one cached closure. An overlay that hedges on a perp must be driven by that
      perp's book, not by the owner grid's spot book: on a venue whose spot pair is thin
      that difference is two orders of magnitude in re-evaluation rate. *)
  ; mutable oir_book_pos_seen : int
  ; oir_quote_free : unit -> float
  (** Generation-cached tradeable quote balance for this book's quote asset. *)
  ; mutable oir_save_at : float
  (** Last persistence snapshot request. The JSON build and store write run on a
      background domain; this domain only copies the persistent values. *)
  ; oir_save_names : string array
  ; oir_save_values : Dio_strategies.Strategy_expr.value array
  ; oir_reservation : Aux_services.reservation option
  (** Fresh (unlatched) affordability of the owner grid's next buy, resolved once at
      spawn. One [Atomic.get] per cycle; [None] when the owner runs no grid. *)
  ; oir_parent_funding : bool Atomic.t option
  }

(** State and platform reads for an instance. A live instance keeps the state the compiled
    program owns in its env and publishes platform facts there too; everything else - keys
    the file never references, a shadow's runtime mirror - is read from the runtime. *)
let instance_state ov name =
  match ov.oir_native with
  | Some ns
    when ns.ns_live && Dio_strategies.Strategy_program.has_state_key ns.ns_program name ->
    Dio_strategies.Strategy_program.env_value ns.ns_program ns.ns_env name
  | _ -> Dio_strategies.Strategy_runtime.get_state ov.oir_rt name
;;

let instance_state_float ov name =
  match instance_state ov name with
  | Dio_strategies.Strategy_expr.V_float f when Float.is_finite f -> f
  | _ -> 0.0
;;

let instance_platform ov name =
  match ov.oir_native with
  | Some ns
    when ns.ns_live && Dio_strategies.Strategy_program.has_platform_key ns.ns_program name
    -> Dio_strategies.Strategy_program.env_platform_value ns.ns_program ns.ns_env name
  | _ -> Dio_strategies.Strategy_runtime.get_platform ov.oir_rt name
;;

(** True when this instance runs the compiled strategy on every book event instead of the
    interpreter's resting-order gate. *)
let overlay_is_cutover (ov : overlay_instance_rt) =
  match ov.oir_native with
  | Some ns -> ns.ns_live
  | None -> false
;;

(** True while a sale-funded overlay owes exposure to its target. A pending target must
    keep the book cycle alive: gating it on a resting bid deadlocks the first entry after
    every spot sale. *)
let sale_funded_pending ~target ~open_long_base = target > open_long_base +. 1e-9

(** Venue market key. Perp coin and spot pair resolve to the same asset so an order routed
    through either symbol form is treated as one market. *)
let market_key ~exchange ~symbol =
  normalize_exchange exchange ^ "|" ^ base_coin_of_symbol symbol
;;

(** True when no other overlay, controller leg, or grid trades this venue market. On a
    venue that drops the userref, ownership then has to come from the venue's own flags,
    which is only safe when the book has the market to itself. *)
let overlay_market_exclusive
  ~(all_trading : trading_config list)
  ~(exchange : string)
  ~(symbol : string)
  ~(self : Config.overlay_instance option)
  =
  let key = market_key ~exchange ~symbol in
  let other_overlay =
    List.exists
      (fun (x : Config.overlay_instance) ->
        (match self with
         | Some oi ->
           not
             (String.equal
                (Config.overlay_instance_key
                   ~owner_exchange:x.oi_owner_exchange
                   ~owner_symbol:x.oi_owner_symbol
                   ~id:x.oi_id)
                (Config.overlay_instance_key
                   ~owner_exchange:oi.oi_owner_exchange
                   ~owner_symbol:oi.oi_owner_symbol
                   ~id:oi.oi_id))
         | None -> true)
        && String.equal (market_key ~exchange:x.oi_exchange ~symbol:x.oi_symbol) key)
      (Config.get_overlay_instances ())
  in
  let controller =
    List.exists
      (fun (c : Config.overlay_controller) ->
        String.equal
          (market_key ~exchange:c.oc_hedge_exchange ~symbol:c.oc_hedge_symbol)
          key
        || List.exists
             (fun (l : Config.overlay_leg) ->
               String.equal (market_key ~exchange:l.ol_exchange ~symbol:l.ol_symbol) key)
             c.oc_legs)
      (Config.get_overlay_controllers ())
  in
  let grid =
    List.exists
      (fun (t : trading_config) ->
        String.equal (market_key ~exchange:t.exchange ~symbol:t.symbol) key)
      all_trading
  in
  not (other_overlay || controller || grid)
;;

(** Number of flow-short books that publish a reserve requirement on [exchange]. Used when
    an overlay registers its reservation; the worker's cached copy keeps the steady-state
    path off [Config]. *)
let overlay_reserve_expected exchange =
  let key = Config.normalize_exchange exchange in
  let controllers =
    List.length
      (List.filter
         (fun (x : overlay_controller) ->
           String.equal (Config.normalize_exchange x.oc_hedge_exchange) key)
         (get_overlay_controllers ()))
  in
  let shorts =
    List.length
      (List.filter
         (fun (x : Config.overlay_instance) ->
           List.mem "flow_short" x.oi_capabilities
           && String.equal (Config.normalize_exchange x.oi_exchange) key)
         (Config.get_overlay_instances ()))
  in
  controllers + shorts
;;

(** Load every overlay instance owned by [owner]. A failed instance is logged and skipped;
    config validation has already checked the file exists and its name matches. *)
let load_overlay_instances ~(owner : trading_config) ~(all_trading : trading_config list)
  : overlay_instance_rt list
  =
  Config.get_overlay_instances_for ~exchange:owner.exchange ~symbol:owner.symbol
  |> List.filter_map (fun (oi : Config.overlay_instance) ->
    match Dio_strategies.Strategy_loader.load ~name:oi.oi_strategy with
    | Error msg ->
      Logging.critical_f
        ~section
        "overlay strategy %s for %s/%s failed to load: %s"
        oi.oi_strategy
        oi.oi_owner_exchange
        oi.oi_owner_symbol
        msg;
      None
    | Ok (path, file) ->
      let diags = Dio_strategies.Strategy_compile.validate file in
      if Dio_strategies.Strategy_compile.has_errors diags
      then (
        Logging.critical_f
          ~section
          "overlay strategy file %s has errors: %s"
          path
          (Dio_strategies.Strategy_compile.format diags);
        None)
      else (
        let asset : Dio_strategies.Strategy_state.trading_config =
          { exchange = oi.oi_exchange
          ; symbol = oi.oi_symbol
          ; qty = owner.qty
          ; grid_interval = fst owner.grid_interval
          ; sell_mult = owner.sell_mult
          ; strategy = oi.oi_strategy
          ; maker_fee = owner.maker_fee
          ; taker_fee = owner.taker_fee
          ; accumulation_buffer = fst owner.accumulation_buffer
          ; base_accumulation = owner.base_accumulation
          ; sell_levels_persistence = owner.sell_levels
          }
        in
        let inventory_legs =
          (* The owner leg always participates: without it a generic overlay falls back to
             the grid's accumulation ledger as [accumulated_balance] instead of the spot
             that actually backs the short. *)
          let key exchange symbol =
            Config.normalize_exchange exchange ^ "|" ^ Config.base_coin_of_symbol symbol
          in
          let seen = Hashtbl.create 8 in
          List.filter
            (fun (exchange, symbol) ->
              let k = key exchange symbol in
              if Hashtbl.mem seen k
              then false
              else (
                Hashtbl.add seen k ();
                true))
            ((oi.oi_owner_exchange, oi.oi_owner_symbol) :: oi.oi_inventory_legs)
        in
        let inventory_caches =
          Array.init (List.length inventory_legs) (fun _ ->
            Overlay_inventory.create_open_sell_cache ())
        in
        let inventory_free =
          Array.of_list
            (List.map
               (fun (exchange, symbol) ->
                 match Dio_strategies.Strategy_venue.get_exchange_module exchange with
                 | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
                   Ex.get_tradeable_balance_fast
                     ~asset:(Config.base_coin_of_symbol symbol)
                 | None -> fun () -> nan)
               inventory_legs)
        in
        let ctx = Dio_strategies.Strategy_cycle_engine.create () in
        ctx.cg_symbol <- oi.oi_symbol;
        (* Fixed at spawn: the owner grid's configured size, which the paused fallback
           stands in with. The runtime asset's qty is oracle-derived and up-sizes.
           ["n(min)"] and the ["n + min"] / ["min + n"] forms carry no base size: the
           overlay sizes its own venue's minimum times that multiplier, or plus that quote
           amount. *)
        ctx.cg_parent_config_min_mult
        <- Option.value
             (Dio_strategies.Strategy_venue.qty_min_multiplier owner.qty)
             ~default:0.0;
        ctx.cg_parent_config_plus_quote
        <- Option.value
             (Dio_strategies.Strategy_venue.qty_min_plus_quote owner.qty)
             ~default:0.0;
        ctx.cg_parent_config_qty
        <- (if ctx.cg_parent_config_min_mult > 0.0
               || ctx.cg_parent_config_plus_quote > 0.0
            then 0.0
            else (
              try Float.max 0.0 (float_of_string owner.qty) with
              | Failure _ -> 0.0));
        (* The venue's raw tradeable figure sweeps every quoting symbol's open orders on
           each read. Resolve the generation-cached reader once per instance: the reserve
           share and [market.facts] both need it on every tick. *)
        let quote_asset =
          match String.index_opt oi.oi_symbol '/' with
          | Some i -> String.sub oi.oi_symbol (i + 1) (String.length oi.oi_symbol - i - 1)
          | None -> "USDC"
        in
        let quote_free =
          match Dio_strategies.Strategy_venue.get_exchange_module oi.oi_exchange with
          | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
            Ex.get_tradeable_balance_fast ~asset:quote_asset
          | None -> fun () -> nan
        in
        if String.equal quote_asset "USDC" then ctx.cg_quote_free <- Some quote_free;
        (* Resolve the venue capabilities here too: a cutover executes orders on events
           where [market.facts] does not run, and the order path needs the module then. *)
        ctx.cg_exchange_module
        <- Dio_strategies.Strategy_venue.get_exchange_module oi.oi_exchange;
        ctx.cg_mc <- Dio_exchange.Exchange_intf.Registry.get_market_context oi.oi_exchange;
        ctx.cg_capital
        <- Dio_exchange.Exchange_intf.Registry.get_capital_reservation oi.oi_exchange;
        ctx.cg_venue <- oi.oi_exchange;
        ctx.cg_venue_cached <- true;
        (* Prebuild the store key both the reserve and market.facts read per event. *)
        ctx.cg_key_coin_for <- Config.base_coin_of_symbol oi.oi_symbol;
        ctx.cg_key_coin
        <- Dio_exchange.Market_context.key_of oi.oi_exchange ctx.cg_key_coin_for;
        (* [market.facts] otherwise resolves this on its first pass; do it once here so
           the hot path never pays the venue lookup. *)
        ctx.cg_min_notional
        <- Dio_strategies.Strategy_venue.get_min_notional_val oi.oi_symbol oi.oi_exchange;
        ctx.cg_min_notional_for <- oi.oi_symbol;
        let state =
          ref
            (Dio_persistence.Overlay_instance_store.load
               ~owner_exchange:oi.oi_owner_exchange
               ~owner_symbol:oi.oi_owner_symbol
               ~id:oi.oi_id)
        in
        let params =
          Dio_strategies.Overlay_instance_runtime.params_of_file file oi.oi_params
        in
        let rt = Dio_strategies.Strategy_runtime.create ~params file in
        Dio_strategies.Overlay_instance_runtime.seed rt !state;
        Logging.info_f
          ~section
          "overlay instance %s|%s: strategy=%s venue=%s/%s owner=%s/%s"
          oi.oi_owner_symbol
          oi.oi_id
          oi.oi_strategy
          oi.oi_exchange
          oi.oi_symbol
          oi.oi_owner_exchange
          oi.oi_owner_symbol;
        (* Wake this domain on the instrument's own book, even when it lives on another
           venue: the domain sleeps on its owner symbol, and the perp feed has no way to
           know which domain trades it. *)
        Concurrency.Exchange_wakeup.add_alias
          ~symbol:oi.oi_symbol
          ~target:oi.oi_owner_symbol;
        let native =
          make_native_shadow
            ~file
            ~symbol:oi.oi_symbol
            ~key:
              (Printf.sprintf
                 "overlay:%s|%s|%s"
                 oi.oi_owner_exchange
                 oi.oi_owner_symbol
                 oi.oi_id)
            rt
        in
        (match native with
         | Some _ ->
           Logging.info_f
             ~section:"native_shadow"
             "compiled overlay active for %s|%s"
             oi.oi_owner_symbol
             oi.oi_id
         | None -> ());
        let stress_rise =
          match oi.oi_params |> Yojson.Basic.Util.member "stress_rise" with
          | `Float f -> f
          | `Int i -> float_of_int i
          | _ -> 80.0
        in
        let maintenance = Overlay_reserve.maintenance_rate ~coin:ctx.cg_key_coin_for in
        let restored_float name =
          match Dio_strategies.Strategy_runtime.get_state rt name with
          | Dio_strategies.Strategy_expr.V_float f when Float.is_finite f -> f
          | _ -> 0.0
        in
        (* Only the flow-short book publishes a requirement; every other overlay reports a
           zero share without touching the pool. *)
        let reservation =
          if List.mem "flow_short" oi.oi_capabilities
          then (
            (* Resting sells on the hedge's own venue fund the short from the same quote
               balance. A split-venue pair has no such cash flow: full reserve. *)
            let sells =
              if String.equal oi.oi_owner_exchange oi.oi_exchange
              then (
                match
                  Dio_strategies.Strategy_venue.get_exchange_module oi.oi_exchange
                with
                | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
                  let owner_symbol = oi.oi_owner_symbol in
                  Some
                    ( owner_symbol
                    , fun () ->
                        try Ex.get_open_orders_generation ~symbol:owner_symbol with
                        | _ -> -1 )
                | None -> None)
              else None
            in
            Some
              (Aux_services.register_reservation
                 ~exchange:oi.oi_exchange
                 ~symbol:oi.oi_symbol
                 ~coin:ctx.cg_key_coin_for
                 ~key:ctx.cg_key_coin
                 ~expected:(overlay_reserve_expected oi.oi_exchange)
                 ~stress:stress_rise
                 ~maintenance
                 ~free:(quote_free ())
                 ~target:(Float.max 0.0 (restored_float "short_base_target"))
                 ~pending:(Float.max 0.0 (restored_float "pending_short_base"))
                 ~sells))
          else None
        in
        (* Resolved once so the stand-in short reads one bool per cycle, no key hashing. *)
        let parent_funding =
          if List.mem "flow_short" oi.oi_capabilities
          then
            Some
              (Dio_strategies.Strategy_capital_plan.funding_atomic
                 ~exchange:oi.oi_owner_exchange
                 ~symbol:oi.oi_owner_symbol)
          else None
        in
        let save_names =
          Array.of_list
            (List.filter_map
               (fun (d : Dio_strategies.Strategy_file.state_decl) ->
                 if d.s_persist then Some d.s_name else None)
               file.state)
        in
        let save_values =
          Array.make (Array.length save_names) Dio_strategies.Strategy_expr.V_unset
        in
        Some
          { oir_config = oi
          ; oir_asset = asset
          ; oir_ctx = ctx
          ; oir_rt = rt
          ; oir_state = state
          ; oir_seen_positions_at = -1.0
          ; oir_seen_margin_at = -1.0
          ; oir_diag_at = 0.0
          ; oir_capabilities = oi.oi_capabilities
          ; oir_inventory_legs = inventory_legs
          ; oir_inventory_caches = inventory_caches
          ; oir_inventory_free = inventory_free
          ; oir_adopt_untagged =
              Dio_strategies.Strategy_venue.drops_userref ~exchange:oi.oi_exchange
              && overlay_market_exclusive
                   ~all_trading
                   ~exchange:oi.oi_exchange
                   ~symbol:oi.oi_symbol
                   ~self:(Some oi)
          ; oir_native = native
          ; oir_mark_key = Dio_exchange.Market_context.key_of oi.oi_exchange oi.oi_symbol
          ; oir_venue = Dio_strategies.Strategy_venue.get_exchange_module oi.oi_exchange
          ; oir_book_pos =
              (match Dio_strategies.Strategy_venue.get_exchange_module oi.oi_exchange with
               | Some (module Ex : Dio_exchange.Exchange_intf.S) ->
                 Ex.get_orderbook_position_fast ~symbol:oi.oi_symbol
               | None -> fun () -> -1)
          ; oir_book_pos_seen = -1
          ; oir_quote_free = quote_free
          ; oir_save_at = 0.0
          ; oir_save_names = save_names
          ; oir_save_values = save_values
          ; oir_reservation = reservation
          ; oir_parent_funding = parent_funding
          ; oir_profs =
              (get_overlay_profiler
                 ~owner_exchange:oi.oi_owner_exchange
                 ~owner_symbol:oi.oi_owner_symbol
                 ~id:oi.oi_id
                 ~exchange:oi.oi_exchange
                 ~symbol:oi.oi_symbol)
                .oip_profs
          }))
;;

(** Rebuild the ladder from the live short instead of persisting it.

    A ladder is a deterministic function of its config, its anchor (the price the short
    was first opened at) and how many rungs have filled. A restart only knows the
    position: average entry [entry], short [short_qty], accumulated balance [accumulated],
    and the live [mark]. Invert it:

    - the size gives the last completed rung [n] (the geometric add sizes sum to
      [short_qty / accumulated] - start_ratio);
    - the average entry then gives the anchor [a] that produced it from rungs 0..n:
      [entry = a * (r0 + sum s_k * (1 + k*threshold/leverage)) / r_n].

    The bands below [mark] are rungs the price crossed while the process was down. Their
    size is carried into [add_carry] and the index is left one rung below the price, so
    the next arm places the missed size at the current mark instead of re-basing the
    trail. On a retrace the index stops at the price rung, so the rungs above it re-arm
    and their size is added again on the way back up. *)
let reconstruct_ladder
  (ladder : overlay_ladder)
  ~leverage
  ~entry
  ~short_qty
  ~accumulated
  ~mark
  =
  let r0 = ladder.ol_start_ratio in
  let threshold = ladder.ol_add_threshold in
  let first = ladder.ol_add_first in
  let growth = ladder.ol_add_growth in
  let n_max = ladder.ol_num_rungs in
  let step = if leverage > 0.0 then threshold /. leverage else 0.0 in
  let ratio = if accumulated > 0.0 then short_qty /. accumulated else 0.0 in
  let rung_size k = first *. (growth ** float_of_int k) in
  (* Walk the geometric schedule until the next rung would overshoot the live size. *)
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
  (* Rungs the price crossed but the book never filled. Leave the ladder at the band below
     the price and preload their size so the next arm places it at the current mark,
     instead of re-skipping the same bands after every restart. A retrace stops at the
     price rung so the rungs above it re-arm on the way back up. *)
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

(** Reconstruct the ladder from the current position and seed the runtime. Returns false
    for a flat position or a missing accumulated basis. *)
let seed_ladder_from_position
  (ladder : overlay_ladder)
  ~leverage
  ~exchange
  ~coin
  ~symbol
  ~accumulated
  rt
  =
  match Dio_exchange.Market_context.get_position ~exchange ~coin with
  | Some pos when pos.qty < -0.0001 && pos.entry > 0.0 && accumulated > 0.0 ->
    let short_qty = -.pos.qty in
    let ratio = short_qty /. accumulated in
    if ratio > ladder.ol_max_ratio +. 1e-9
    then
      Logging.warn_f
        ~section
        "carry %s: grandfathered ratio %.4f exceeds configured max %.4f; no adds until \
         the first profitable recycle"
        symbol
        ratio
        ladder.ol_max_ratio;
    let mark =
      match Dio_exchange.Market_context.get_funding ~exchange ~coin with
      | Some f when f.mark > 0.0 -> f.mark
      (* webData2 carries the mark indirectly as position value / size, so a retrace on
         boot re-arms even before the asset-context feed publishes. *)
      | _ when pos.qty <> 0.0 -> Float.abs (pos.position_value /. pos.qty)
      | _ -> 0.0
    in
    let seed =
      reconstruct_ladder ladder ~leverage ~entry:pos.entry ~short_qty ~accumulated ~mark
    in
    Logging.info_f
      ~section
      "carry ladder %s: entry=%.4f short=%.6f ratio=%.4f mark=%.4f -> anchor=%.4f \
       rung=%d/%d carry=%.6f next_add=%.4f"
      symbol
      pos.entry
      short_qty
      ratio
      mark
      seed.ls_anchor
      seed.ls_add_index
      ladder.ol_num_rungs
      seed.ls_carry
      seed.ls_next_add;
    Dio_strategies.Overlay_runtime.restore_ladder
      ~anchor:seed.ls_anchor
      ~add_index:seed.ls_add_index
      ~rung_qty:seed.ls_rung_qty
      ~carry:seed.ls_carry
      ~next_add:seed.ls_next_add
      ~first:ladder.ol_add_first
      ~growth:ladder.ol_add_growth
      ~rungs:ladder.ol_num_rungs
      ~ratio
      ~start_ratio:ladder.ol_start_ratio
      rt;
    true
  | _ -> false
;;

(** Core worker function executed by each OCaml domain for a trading asset. Runs the
    event-driven loop: consumes ring buffer events, executes strategy, and blocks on
    Exchange_wakeup between cycles. *)
let asset_domain_worker
  (config : config)
  (fee_fetcher : trading_config -> trading_config)
  (asset : trading_config)
  =
  Random.self_init ();
  (* Fetch exchange fee schedule at domain startup *)
  let asset_with_fees = fee_fetcher asset in
  (* Behavioral-equivalence tracing (default off): when enabled, record an observable
     trace per busy cycle and persist it periodically. *)
  let trace_recorder =
    if config.strategy_trace
    then (
      let r = Dio_strategies.Strategy_event_recorder.create () in
      Dio_strategies.Strategy_event_recorder.register asset_with_fees.symbol r;
      Some r)
    else None
  in
  let trace_path =
    let sanitize s = String.map (fun c -> if Char.equal c '/' then '_' else c) s in
    let suffix =
      match Sys.getenv_opt "DIO_TRACE_SUFFIX" with
      | Some s -> s
      | None -> ""
    in
    Printf.sprintf
      "data/strategy_trace_%s_%s%s.json"
      (sanitize asset_with_fees.exchange)
      (sanitize asset_with_fees.symbol)
      suffix
  in
  let trace_cycles = ref 0 in
  (* Strategy-file binding (data-driven dispatch): an entry whose [strategy] resolves to a
     parsable file under `strategies/` is a strategy-file asset. The engine selects the
     interpreter/handler by the bound file, never by the strategy name. *)
  let bound_strategy_file = load_bound_strategy asset_with_fees in
  let is_file_bound_strategy = Option.is_some bound_strategy_file in
  (* Resolves accumulation_buffer from Fear & Greed on every venue (Kraken runs the same
     reserved_base accrual; see jacobs_ladder_config.kraken_config). Only a live F&G
     reading resolves it; without one the grid places no orders. *)
  let fng_accumulation_buffer () =
    let exch_id =
      Dio_exchange.Exchange_intf.Types.exchange_of_string asset_with_fees.exchange
    in
    let is_accumulation_exch =
      match exch_id with
      | Hyperliquid | Ibkr | Lighter | Alpaca | Kraken -> true
      | Custom _ -> false
    in
    if is_accumulation_exch && is_file_bound_strategy
    then (
      match Fear_and_greed.get_cached () with
      | None -> None
      | Some fng ->
        let resolved =
          Fear_and_greed.grid_value_for_fng
            ~grid_interval:asset_with_fees.accumulation_buffer
            ~fear_and_greed:fng
        in
        let lo, hi = asset_with_fees.accumulation_buffer in
        Logging.debug_f
          ~section
          "Resolved accumulation_buffer for %s/%s: %.4f (F&G=%.2f, range %.4f-%.4f)"
          asset_with_fees.exchange
          asset_with_fees.symbol
          resolved
          fng
          lo
          hi;
        Some resolved)
    else None
  in
  let resolved_accumulation_buffer = fng_accumulation_buffer () in
  match Exchange.Registry.get asset_with_fees.exchange with
  | None ->
    Logging.error_f
      ~section
      "Unknown exchange '%s' for asset %s, aborting domain"
      asset_with_fees.exchange
      asset_with_fees.symbol
  | Some (module Ex) ->
    let exec_key = domain_key asset_with_fees in
    let exec_read_pos = ref (load_exec_position exec_key) in
    (* The first execution scan replays the feed's snapshot. Generic overlay instances
       must not treat those historical fills as new spot sells. *)
    let startup_replay = ref true in
    (* Terminal fills dispatched to generic overlays in this process. Covers feeds that
       forget evicted fills; 4096 exceeds the largest venue snapshot window. *)
    let overlay_filled_orders : (string, unit) Hashtbl.t = Hashtbl.create 128 in
    let overlay_filled_orders_queue : string Queue.t = Queue.create () in
    let remember_overlay_filled_order order_id =
      if (not (String.equal order_id ""))
         && not (Hashtbl.mem overlay_filled_orders order_id)
      then (
        Hashtbl.replace overlay_filled_orders order_id ();
        Queue.push order_id overlay_filled_orders_queue;
        if Hashtbl.length overlay_filled_orders > 4096
        then (
          let oldest = Queue.pop overlay_filled_orders_queue in
          Hashtbl.remove overlay_filled_orders oldest))
    in
    let orderbook_read_pos = ref 0 in
    (* Latest market data derived from consumed ring buffer events *)
    let current_price = ref nan in
    let spread_cap_frac = ref (-1.0) in
    let tob_bid = ref nan in
    let tob_ask = ref nan in
    let tob_bsize = ref nan in
    let tob_asize = ref nan in
    (* Event-driven flag: true when new data warrants a strategy execution *)
    let should_execute_strategy = ref true in
    (* Quiet-market tick. A venue that stops publishing quotes while it still trades - IEX
       after its close, prints only - would otherwise never run the strategy again: the
       loop parks on a book/event wake and no wake ever comes. These stamps let the loop
       re-run a pass once a second on a price the venue last gave us (armed as a deadline,
       not a periodic broadcast), instead of sitting idle until the next session. *)
    let last_book_at = ref (Unix.gettimeofday ()) in
    (* Earliest deadline this domain armed for itself. A wake at or past it is a timer
       edge and must run a pass; a plain producer wake still needs book/exec/intent work. *)
    let next_wake_at = ref nan in
    (* Intent-driven ticking. A pass otherwise runs only on a top-of-book change, a fill,
       or the quiet-market fallback, so a state change with no new tick (capital restored,
       oracle reactivated, grid gate opened) would sit until the next book tick. State
       changes bump [intent_gen]; the loop runs a pass within [intent_tick_s] of a bump it
       has not acted on yet. The bump coalesces, so a burst of changes costs one pass, and
       an idle domain with no pending intent never ticks. *)
    let intent_tick_s = 0.1 in
    let intent_gen = ref 0 in
    let intent_ran = ref 0 in
    let prev_capital_low = ref false in
    let last_intent_tick = ref 0.0 in
    (* Last open-orders generation acted on. A venue cancel/expiry is written to the
       open-order store, and on some venues (Alpaca DAY orders at the close) no exec event
       ever follows, so the store change is the only detector. Without an intent the
       restore would wait for the next book tick - minutes on a thin symbol, with only the
       300s quiet-market fallback behind it. *)
    let last_open_orders_gen = ref (-1) in
    (* Startup gate: blocks strategy execution until the initial snapshot's execution
       events have been consumed, so handle_order_acknowledged restores order state
       (last_buy_order_id, etc.) before new placements. Applies to all exchanges. *)
    let exec_ready = ref false in
    (* Set after the first exec position check; fallback that opens the exec_ready gate
       for assets with no open orders (empty snapshot). *)
    let exec_checked = ref false in
    let latency_active = ref false in
    let exec_ready_cycle = ref 0 in
    let open_orders_dirty = ref true in
    (* Per-cycle oracle decision lookup is cached against the publish generation, so idle
       cycles do no decision work. *)
    let oracle_gen_cached = ref (-1) in
    let oracle_decision_cached = ref None in
    (* Strategy config refs are initialized per strategy type. The capital-oracle runtime
       publishes a per-asset decision (qty, blended grid_interval, active) to a lock-free
       snapshot; while a decision exists, the oracle's blended qty/gi win. F&G enters that
       blend inside the oracle (parameter_components), never re-derived here. *)
    let baseline_price = ref None in
    (* [None] until a real F&G value is seen: a missing index means no live F&G signal;
       the per-cycle re-evaluation is skipped, not neutralized. *)
    let last_known_fng = ref None in
    let oracle_decision_at_startup =
      Oracle_runtime.decision_for
        ~exchange:asset_with_fees.exchange
        ~symbol:asset_with_fees.symbol
    in
    (* Last applied oracle halt state, so the per-cycle block logs only on
       active<->inactive transitions. Initialized from the startup decision. *)
    let oracle_halted_prev =
      ref
        (match oracle_decision_at_startup with
         | Some d -> not d.active
         | None -> false)
    in
    (* Max-exposure transitions only: the flag is re-derived every cycle, but only a
       change wakes the domain or logs. *)
    let exposure_high_prev = ref false in
    (* Cascade cancel state: a decision with [cancel_resting_buys] asks this domain to
       cancel its resting buys so committed capital returns to the venue pool for a
       higher-priority strategy. The cancel is a network op that can fail silently
       (dropped dispatch, exchange rejection, full ring buffer), so it is latched by
       [reclaim_cancel_issued]/[reclaim_cancel_at] rather than issued every cycle, and
       retried while the decision persists and eligible buys remain. The latch re-arms
       when the store shows no eligible buy (cancel landed) or the decision stops being a
       cascade; see [Dio_strategies.Strategy_api.reclaim_step]. Without the retry a single
       failed cancel leaves the pool permanently short. *)
    let reclaim_cancel_issued = ref false in
    let reclaim_cancel_at = ref 0.0 in
    (* Watchdog only: the normal reclaim path is the cancel's terminal execution event,
       which clears [eligible] and re-arms the latch on the same cycle. This bound only
       covers a dispatch that produced no event at all. *)
    let reclaim_retry_seconds = 1.0 in
    (* One-shot warning: startup-window-elapsed withhold messages fire at most once per
       domain (see the closed-gate branch below). *)
    let no_signal_warned = ref false in
    (* At startup the grid asset is pre-materialized only from an ACTIVE capital-oracle
       decision. With none (no decision or an INACTIVE one) the ref starts [None] and the
       startup gate stays closed: no fallback sizing exists, so the BUY leg places nothing
       until the oracle publishes. The loop's decision handler materializes an INACTIVE
       asset too, so its sell leg runs under halt. *)
    let grid_asset_of
      ?(qty = asset_with_fees.qty)
      ?(accumulation_buffer = resolved_accumulation_buffer)
      ~(grid_interval : float)
      ()
      =
      { Dio_strategies.Strategy_api.exchange = asset_with_fees.exchange
      ; symbol = asset_with_fees.symbol
      ; qty
      ; grid_interval
      ; sell_mult = asset_with_fees.sell_mult
      ; strategy = asset_with_fees.strategy
      ; maker_fee = asset_with_fees.maker_fee
      ; taker_fee = asset_with_fees.taker_fee
      ; accumulation_buffer = Option.value accumulation_buffer ~default:0.0
      ; base_accumulation = asset_with_fees.base_accumulation
      ; sell_levels_persistence = asset_with_fees.sell_levels
      }
    in
    (* The strategy materializes from the FIRST capital-oracle decision, ACTIVE or
       INACTIVE. No F&G or config fallback sizing exists: an ACTIVE startup decision sizes
       it here; an INACTIVE one is materialized by the decision handler below so the sell
       leg can run under halt. *)
    (* Data-driven dispatch: a strategy-file asset (bound file above). No name matching. *)
    let grid_strategy_asset_ref =
      if is_file_bound_strategy
      then (
        match oracle_decision_at_startup with
        | Some d when d.active ->
          ref
            (Some
               (grid_asset_of
                  ~qty:(Printf.sprintf "%.8g" d.buy_qty)
                  ~grid_interval:d.grid_interval
                  ()))
        | _ -> ref None)
      else ref None
    in
    (* Oracle startup gate: grid strategies withhold execution until the capital oracle
       publishes its first decision for this asset. The gate opens on any decision, ACTIVE
       or INACTIVE. There is no F&G or config fallback sizing path; with no decision,
       orders are withheld and a one-shot warning fires once the grace period elapses.
       While gated the domain clears its execute flag and blocks on
       [Exchange_wakeup.wait_since]. [oracle_gate_deadline] bounds when the warning may
       fire; it is checked on wakeups, never polled. *)
    let is_grid_strategy = is_file_bound_strategy in
    (* The primary strategy's instrument class. The grid consumes only executions for its
       own market: a spot grid must never consume a perp fill that lost its carry mapping,
       and a perp grid (Lighter) must still consume its own fills. *)
    let grid_market =
      match asset_with_fees.exchange with
      | "kraken" | "alpaca" | "ibkr" -> Types.Spot
      | "lighter" -> Types.Perp
      | _ -> if String.contains asset_with_fees.symbol '/' then Types.Spot else Types.Perp
    in
    let oracle_tracks_asset =
      Oracle_runtime.tracks_asset
        ~exchange:asset_with_fees.exchange
        ~symbol:asset_with_fees.symbol
    in
    (* Startup gate window: lets the oracle's first history refresh and pass publish
       before this domain starts trading. *)
    let oracle_startup_wait = 120.0 in
    let oracle_gate_open = ref (not is_grid_strategy) in
    let oracle_gate_deadline = ref (Unix.gettimeofday () +. oracle_startup_wait) in
    (* Pre-populate strategy state (exchange_id, grid_qty, maker_fee) so fill handlers
       invoked during exec-event consumption see correct values before the first
       execute_strategy call; otherwise profit calculations and persistence writes use
       zero defaults. *)
    if is_grid_strategy
    then (
      let st = Dio_strategies.Strategy_api.get_strategy_state asset_with_fees.symbol in
      st.exchange_id <- asset_with_fees.exchange;
      let initial_qty =
        match oracle_decision_at_startup with
        | Some d when d.active && d.buy_qty > 0.0 -> d.buy_qty
        | _ ->
          (* ["min"] is price-dependent. Use the live touch when the book is already
             loaded, otherwise the base floor: this is a placeholder for fill-handler math
             until the first oracle decision publishes the real size. *)
          let price =
            match Ex.get_top_of_book ~symbol:asset_with_fees.symbol with
            | Some (bid, _, _, _) when bid > 0.0 -> bid
            | Some (_, _, ask, _) when ask > 0.0 -> ask
            | _ -> nan
          in
          let q =
            Dio_strategies.Strategy_api.resolve_config_qty
              asset_with_fees.qty
              ~exchange:asset_with_fees.exchange
              ~symbol:asset_with_fees.symbol
              ~price
          in
          if q > 0.0 then q else 0.001
      in
      st.grid_qty <- initial_qty;
      st.cached_sell_mult
      <- (try float_of_string asset_with_fees.sell_mult with
          | Failure _ -> 1.0);
      st.cached_ecfg
      <- Dio_strategies.Strategy_api.get_exchange_config asset_with_fees.exchange;
      st.cached_round_price
      <- (fun p -> Ex.round_price ~symbol:asset_with_fees.symbol ~price:p);
      st.cached_price_increment
      <- Option.value
           (Ex.get_price_increment ~symbol:asset_with_fees.symbol)
           ~default:0.01;
      st.cached_qty_increment
      <- Option.value (Ex.get_qty_increment ~symbol:asset_with_fees.symbol) ~default:0.01;
      st.cached_venue_min_qty
      <- Option.value (Ex.get_qty_min ~symbol:asset_with_fees.symbol) ~default:0.01;
      st.cached_venue_min_notional
      <- Dio_strategies.Strategy_api.get_min_notional_val
           asset_with_fees.symbol
           asset_with_fees.exchange;
      st.qty_min_mult
      <- Option.value
           (Dio_strategies.Strategy_venue.qty_min_multiplier asset_with_fees.qty)
           ~default:0.0;
      st.qty_min_plus_quote
      <- Option.value
           (Dio_strategies.Strategy_venue.qty_min_plus_quote asset_with_fees.qty)
           ~default:0.0;
      st.persistence_dirty <- false;
      st.persistence_key
      <- Some
           (Dio_persistence.Base_accumulation_store.key_of
              ~strategy:asset_with_fees.strategy
              ~symbol:asset_with_fees.symbol
              ~venue:asset_with_fees.exchange);
      st.base_accumulation_enabled <- asset_with_fees.base_accumulation;
      st.sell_levels_enabled <- asset_with_fees.sell_levels;
      let default_maker, default_taker =
        Dio_oracle.Oracle_fees.default_or_configured_fees
          ~exchange:asset_with_fees.exchange
          ~symbol:asset_with_fees.symbol
          ~configured:
            (match asset_with_fees.maker_fee, asset_with_fees.taker_fee with
             | Some maker, Some taker -> Some (maker, taker)
             | _ -> None)
      in
      st.maker_fee
      <- Dio_strategies.Strategy_venue.resolve_fee_rate
           ~configured:asset_with_fees.maker_fee
           ~cached:
             (Dio_strategies.Fee_cache.get_maker_fee
                ~exchange:asset_with_fees.exchange
                ~symbol:asset_with_fees.symbol)
           ~current:default_maker;
      st.taker_fee
      <- Dio_strategies.Strategy_venue.resolve_fee_rate
           ~configured:asset_with_fees.taker_fee
           ~cached:
             (Dio_strategies.Fee_cache.get_taker_fee
                ~exchange:asset_with_fees.exchange
                ~symbol:asset_with_fees.symbol)
           ~current:default_taker;
      ());
    (* A first start replays from 0 so snapshot events pass through
       handle_order_acknowledged and restore last_buy_order_id and open sell tracking
       before the first strategy cycle. A restarted domain resumes from the position it
       already consumed, so the same snapshot is not booked twice. *)
    Logging.debug_f
      ~section
      "About to get execution feed position for %s"
      asset_with_fees.symbol;
    exec_read_pos := load_exec_position exec_key;
    (* Waits for the execution snapshot before entering the loop; otherwise the first
       cycle can see zero open orders and place duplicates. 15s timeout. *)
    let deadline = Unix.gettimeofday () +. 15.0 in
    while
      (not (Ex.has_execution_data ~symbol:asset_with_fees.symbol))
      && Unix.gettimeofday () < deadline
    do
      Thread.delay 0.05
    done;
    if not (Ex.has_execution_data ~symbol:asset_with_fees.symbol)
    then
      Logging.warn_f
        ~section
        "Execution data not ready for %s/%s after 15s, proceeding anyway"
        asset_with_fees.exchange
        asset_with_fees.symbol
    else
      Logging.debug_f
        ~section
        "Execution data confirmed ready for %s/%s"
        asset_with_fees.exchange
        asset_with_fees.symbol;
    Logging.debug_f
      ~section
      "Domain for %s/%s starting consumption from exec position 0 (full replay)"
      asset_with_fees.exchange
      asset_with_fees.symbol;
    (* Book revision starts at the current value, skipping stale ring-buffer data.
       Starting at 0 would replay up to 128 historical entries per symbol on each restart.
       The fast accessor is the revision (depth or touch), not the replay cursor. *)
    orderbook_read_pos
    := (Ex.get_orderbook_position_fast ~symbol:asset_with_fees.symbol) ();
    (* Seed current_price and top_of_book from the exchange live cache so the first cycle
       can execute immediately rather than waiting for the next incoming update. *)
    (match Ex.get_top_of_book ~symbol:asset_with_fees.symbol with
     | Some (bid_price, bid_size, ask_price, ask_size) ->
       let mid = (bid_price +. ask_price) /. 2.0 in
       if Float.is_finite mid && mid > 0.0
       then (
         tob_bid := bid_price;
         tob_ask := ask_price;
         tob_bsize := bid_size;
         tob_asize := ask_size;
         current_price := mid;
         Logging.debug_f
           ~section
           "Seeded initial price for %s from cache: %.4f"
           asset_with_fees.symbol
           !current_price)
     | None -> ());
    Logging.debug_f
      ~section
      "Domain initialized for asset: %s/%s (Strategy: %s)"
      asset_with_fees.exchange
      asset_with_fees.symbol
      asset_with_fees.strategy;
    let key = domain_key asset_with_fees in
    let state =
      match Ds.Cow_table.find_opt domain_registry key with
      | Some st -> st
      | None -> failwith (Printf.sprintf "domain state missing for key %s" key)
    in
    Logging.debug_f
      ~section
      "Entering domain loop for %s. is_running=%B"
      key
      (Atomic.get state.is_running);
    (* Parse base/quote currency pair from the symbol *)
    let base_asset, quote_currency =
      if String.contains asset_with_fees.symbol '/'
      then (
        let parts = String.split_on_char '/' asset_with_fees.symbol in
        List.nth parts 0, List.nth parts 1)
      else asset_with_fees.symbol, "USD"
    in
    (* Allocation-free cached balance closures. *)
    let base_balance_fn = Ex.get_tradeable_balance_fast ~asset:base_asset in
    let quote_balance_fn = Ex.get_tradeable_balance_fast ~asset:quote_currency in
    (* Cross-venue portfolio valuation inputs. Every domain reports a balance move, not
       only capped ones: one venue's fill changes the shared denominator of every cap. *)
    let exposure_last_base = ref Float.nan in
    let exposure_last_quote = ref Float.nan in
    (* Optional venue capability: senior quote reservations (overlays) reduce the quote
       available to the primary grid. Venues that do not register the capability keep the
       raw tradeable figure. *)
    let available_quote quote =
      match
        Dio_exchange.Exchange_intf.Registry.get_capital_reservation
          asset_with_fees.exchange
      with
      | Some (module Cr : Dio_exchange.Exchange_intf.Capital_reservation.S) ->
        Cr.available ~quote
      | None -> quote
    in
    (* Base-balance snapshot age. The sell-hold guard releases placed-sell holds once a
       balance message newer than the placement arrives (venue hold-netting is then
       included). *)
    let base_balance_age_fn = Ex.get_balance_age_fast ~asset:base_asset in
    (* Absolute timestamp closure for the (value, timestamp) seqlock pair. *)
    let base_balance_updated_at_fn = Ex.get_balance_updated_at_fast ~asset:base_asset in
    let quote_balance_updated_at_fn =
      Ex.get_balance_updated_at_fast ~asset:quote_currency
    in
    (* Quote-balance snapshot age: resolved once (the accessor captures the per-asset
       store and locks the global balance-store registry at construction), so the
       per-cycle read is a bare closure call instead of a fresh closure + registry lock
       every cycle. *)
    let quote_balance_age_fn = Ex.get_balance_age_fast ~asset:quote_currency in
    (* One consistent (value, timestamp) sample. [get_balance_updated_at_fast] moves
       exactly when the store's tradeable figure changes, so it works as a seqlock
       version: retry if a write lands between the value and the timestamp reads. *)
    let sample_balance ~updated_at ~balance =
      let rec go n =
        let t0 = updated_at () in
        let v = balance () in
        let t1 = updated_at () in
        if t0 = t1 || n >= 4 then v, t1 else go (n + 1)
      in
      go 0
    in
    (* Cached closures for latency-sensitive feed access in the hot loop *)
    let get_ob_pos_fn = Ex.get_orderbook_position_fast ~symbol:asset_with_fees.symbol in
    let get_tob_fn = Ex.get_top_of_book_fast ~symbol:asset_with_fees.symbol in
    let get_exec_pos_fn =
      Ex.get_execution_feed_position_fast ~symbol:asset_with_fees.symbol
    in
    let has_exec_fn = Ex.has_execution_data_fast ~symbol:asset_with_fees.symbol in
    let cycle_count = ref 0 in
    let { prof_ob
        ; prof_exec
        ; prof_gate
        ; prof_wake
        ; prof_e2e
        ; prof_prep
        ; prof_strategy
        ; prof_cycle
        ; prof_native_bridge
        ; prof_native_run
        ; prof_native_actions
        ; prof_native_res
        }
      =
      get_domain_profilers asset_with_fees.symbol
    in
    (* Rolling latency window: publish and reset each profiler every
       [latency_window_seconds] so the dashboard reads fresh percentiles. Publishing swaps
       an immutable snapshot into an Atomic cell, so the dashboard never scans a histogram
       being mutated by this domain. *)
    let latency_window_seconds = config.latency_window_seconds in
    let latency_spike_threshold_us = config.latency_spike_threshold_us in
    let latency_spike_report_seconds = config.latency_spike_report_seconds in
    let last_window_time = ref (Unix.gettimeofday ()) in
    (* Overlay-instance and controller profilers owned by this domain, rolled on the same
       window cadence so their rows publish alongside the domain's own. Filled once the
       instances are loaded below; empty for a domain with no overlay. *)
    let overlay_window_profs = ref ([] : Latency_profiler.t list) in
    (* The cycle only closes windows; the background publisher folds and logs them. *)
    let latency_group =
      Latency_publisher.register
        { Latency_publisher.key
        ; window_seconds = latency_window_seconds
        ; threshold_us = latency_spike_threshold_us
        ; report_seconds = latency_spike_report_seconds
        ; report = reports_internal config.latency_spike_report
        ; stages =
            [ "BOOK", prof_ob
            ; "EVENTS", prof_exec
            ; "GATE", prof_gate
            ; "E2E", prof_e2e
            ; "PREP", prof_prep
            ; "STRATEGY", prof_strategy
            ; "TOTAL", prof_cycle
            ]
        ; silent =
            Atomic.make
              (Order_executor.symbol_profilers asset_with_fees.symbol
               @ [ prof_wake
                 ; prof_native_bridge
                 ; prof_native_run
                 ; prof_native_actions
                 ; prof_native_res
                 ])
        ; last_report = 0.0
        }
    in
    let publish_windows () =
      (* The strategy window's execution count is the number of order actions pushed in
         the window (place/amend/cancel), so the dashboard's STRAT/S reports real order
         activity, not strategy-invocation cycles. Read before the window closes so it
         lands in the window being rotated out. *)
      Latency_profiler.set_executions
        prof_strategy
        (Dio_strategies.Strategy_common.Order_actions.snapshot_and_reset
           asset_with_fees.symbol);
      Latency_publisher.rotate latency_group
    in
    (* Publish an initial empty window so the dashboard renders this domain as idle
       immediately, and clear any stale snapshot from a previous incarnation. *)
    publish_windows ();
    last_window_time := Unix.gettimeofday ();
    (* Caches the equity market-hours evaluation, which does gmtime+mktime+DST math per
       call (alpaca_market_hours.ml:11-105). Session boundaries are minute-granular, so a
       30s TTL is correct. *)
    let mh_cache_seconds = 30.0 in
    let mh_cache = ref (None : (float * bool) option) in
    (* Cached strategy state refs, avoiding repeated mutex acquisition on the hot path.
       References are stable while is_running is true. *)
    let cached_grid_state =
      if is_grid_strategy
      then Some (Dio_strategies.Strategy_api.get_strategy_state asset_with_fees.symbol)
      else None
    in
    (* Cold-path exposure wiring: limits and the venue's snapshot slot are fixed at spawn.
       Every primary asset registers its holding legs so the dashboard can show the
       asset-level venue/portfolio concentration even without a max_exposure cap; a domain
       with no cap only pays one [None] match per cycle on the hot path. *)
    let exposure_limits = asset_with_fees.max_exposure in
    let exposure_venue_idx =
      match exposure_limits with
      | None -> -1
      | Some _ -> Exposure.venue_index ~exchange:asset_with_fees.exchange
    in
    let exposure_asset_idx =
      if String.equal asset_with_fees.strategy ""
      then -1
      else (
        let legs =
          Config.inventory_legs_for
            ~exchange:asset_with_fees.exchange
            ~symbol:asset_with_fees.symbol
        in
        Exposure.register_asset
          ~exchange:asset_with_fees.exchange
          ~symbol:asset_with_fees.symbol
          ~legs)
    in
    let cached_fng_check_threshold = config.fng_check_threshold in
    let wakeup_sync =
      Concurrency.Exchange_wakeup.get_sync_handle asset_with_fees.symbol
    in
    (* The carry controller owned by this domain, if any. The domain is keyed by the hedge
       venue/symbol, so a grid domain for the hedge instrument and an overlay-only
       controller domain resolve the same controller; inventory legs never place perp
       orders themselves. *)
    let overlay_controller =
      Config.get_overlay_controller
        ~exchange:asset_with_fees.exchange
        ~symbol:asset_with_fees.symbol
    in
    (* The pool uses this count to avoid splitting against a partial diag set at startup.
       Cache it: the controller reads it every cycle and the config does not change. *)
    let overlay_reserve_expected_cache = Hashtbl.create 8 in
    let overlay_reserve_expected exchange =
      let key = Config.normalize_exchange exchange in
      match Hashtbl.find_opt overlay_reserve_expected_cache key with
      | Some n -> n
      | None ->
        let n = overlay_reserve_expected exchange in
        Hashtbl.add overlay_reserve_expected_cache key n;
        n
    in
    let overlay_expected_controllers =
      match overlay_controller with
      | Some c -> overlay_reserve_expected c.oc_hedge_exchange
      | None -> 0
    in
    (* The controller needs its own row only when this domain also runs a grid: a domain
       that exists solely for the hedge already is the perp row. *)
    let controller_profs =
      match overlay_controller with
      | Some c when not (String.equal asset_with_fees.strategy "") ->
        Some (get_controller_profiler ~exchange:c.oc_hedge_exchange ~coin:c.oc_hedge_coin)
      | _ -> None
    in
    (* Controller-scoped values the overlay cycle needs every tick. Resolve them once here
       instead of re-normalizing the exchange and splitting the symbol in the loop. *)
    let overlay_coin =
      match overlay_controller with
      | Some c -> Config.base_coin_of_symbol c.oc_hedge_symbol
      | None -> ""
    in
    (* Open-sell sums per inventory leg, invalidated by the venue's open-orders
       generation. Without this the overlay walks every resting sell on every tick. *)
    (* The cache backs the resting-sell snapshot, which [sells_below*] needs on every
       overlay cycle, not just the accumulated-basis sum. [full_balance_ref] only skips
       the open-sell base inside [leg_q]; it does not make the snapshot unnecessary. *)
    let overlay_inventory_caches =
      match overlay_controller with
      | Some c -> Some (Overlay_inventory.create_caches c)
      | None -> None
    in
    let overlay_quote_asset =
      match overlay_controller with
      | Some c ->
        (match String.index_opt c.oc_hedge_symbol '/' with
         | Some i ->
           String.sub c.oc_hedge_symbol (i + 1) (String.length c.oc_hedge_symbol - i - 1)
         | None -> "USDC")
      | None -> "USDC"
    in
    let overlay_quote_free =
      try Ex.get_tradeable_balance_fast ~asset:overlay_quote_asset with
      | _ -> fun () -> nan
    in
    (* The fast reader caches the last open-buy figure in mutable refs, so the reserve
       domain gets its own reader. *)
    let overlay_quote_free_worker =
      try Ex.get_tradeable_balance_fast ~asset:overlay_quote_asset with
      | _ -> fun () -> nan
    in
    (* The controller's requirement, its resting-sell view and the venue pool split run on
       the reserve domain. This domain publishes the ladder inputs and reads one float. *)
    let controller_reservation =
      match overlay_controller with
      | Some c ->
        Some
          (Aux_services.register_controller
             ~exchange:c.oc_hedge_exchange
             ~diag_key:
               (Overlay_reserve.diag_key
                  ~exchange:c.oc_hedge_exchange
                  ~symbol:c.oc_hedge_symbol)
             ~expected:overlay_expected_controllers
             ~legs:c.oc_legs
             ~caches:(Overlay_inventory.create_caches c)
             ~quote_free:overlay_quote_free_worker)
      | None -> None
    in
    (* The engine startup path is not the CLI/test path that registers the builtin action
       inventory, so do it here before validating either runtime. Idempotent. *)
    Dio_strategies.Strategy_actions_builtin.register_all ();
    (* State the overlay may write accumulation into. A co-located grid reuses its state;
       an overlay-only controller hydrates/creates its own accumulation entry. *)
    let overlay_state =
      match overlay_controller with
      | None -> None
      | Some c ->
        (match cached_grid_state with
         | Some s -> Some s
         | None ->
           let st = Dio_strategies.Strategy_api.get_strategy_state c.oc_hedge_symbol in
           st.exchange_id <- c.oc_hedge_exchange;
           st.cached_ecfg
           <- Dio_strategies.Strategy_api.get_exchange_config c.oc_hedge_exchange;
           st.cached_round_price
           <- (fun p -> Ex.round_price ~symbol:c.oc_hedge_symbol ~price:p);
           st.cached_price_increment
           <- Option.value
                (Ex.get_price_increment ~symbol:c.oc_hedge_symbol)
                ~default:0.01;
           st.cached_qty_increment
           <- Option.value (Ex.get_qty_increment ~symbol:c.oc_hedge_symbol) ~default:0.01;
           st.cached_venue_min_qty
           <- Option.value (Ex.get_qty_min ~symbol:c.oc_hedge_symbol) ~default:0.01;
           st.cached_venue_min_notional
           <- Dio_strategies.Strategy_api.get_min_notional_val
                c.oc_hedge_symbol
                c.oc_hedge_exchange;
           st.persistence_dirty <- false;
           let persistence_key =
             Dio_persistence.Base_accumulation_store.key_of
               ~strategy:c.oc_strategy
               ~symbol:c.oc_hedge_symbol
               ~venue:c.oc_hedge_exchange
           in
           st.persistence_key <- Some persistence_key;
           st.base_accumulation_enabled <- true;
           st.sell_levels_enabled <- false;
           (* An overlay-only controller has no trading entry, so the normal
              configured-strategy hydration path does not know its accumulation key. Seed
              the ledger explicitly so a restart resumes the recycled base. *)
           let a = Dio_persistence.Base_accumulation_store.load ~key:persistence_key in
           st.reserved_base <- a.Dio_persistence.Base_accumulation_store.reserved_base;
           st.accumulated_profit
           <- a.Dio_persistence.Base_accumulation_store.accumulated_profit;
           st.profit_since_skim
           <- a.Dio_persistence.Base_accumulation_store.profit_since_skim;
           st.buy_lots <- a.Dio_persistence.Base_accumulation_store.buy_lots;
           st.applied_fill_ids
           <- a.Dio_persistence.Base_accumulation_store.applied_fill_ids;
           List.iter
             (fun id ->
               if not (Hashtbl.mem st.processed_fills id)
               then (
                 Queue.push id st.processed_fills_queue;
                 Hashtbl.replace st.processed_fills id ()))
             st.applied_fill_ids;
           Hashtbl.reset st.fill_booked_qty;
           List.iter
             (fun (oid, qty) ->
               if (not (String.equal oid "")) && Float.is_finite qty && qty > 0.0
               then Hashtbl.replace st.fill_booked_qty oid qty)
             a.Dio_persistence.Base_accumulation_store.fill_progress;
           st.last_fill_ts <- a.Dio_persistence.Base_accumulation_store.last_fill_ts;
           let default_maker, default_taker =
             Dio_oracle.Oracle_fees.default_or_configured_fees
               ~exchange:c.oc_hedge_exchange
               ~symbol:c.oc_hedge_symbol
               ~configured:None
           in
           st.maker_fee
           <- Dio_strategies.Strategy_venue.resolve_fee_rate
                ~configured:None
                ~cached:
                  (Dio_strategies.Fee_cache.get_maker_fee
                     ~exchange:c.oc_hedge_exchange
                     ~symbol:c.oc_hedge_symbol)
                ~current:default_maker;
           st.taker_fee
           <- Dio_strategies.Strategy_venue.resolve_fee_rate
                ~configured:None
                ~cached:
                  (Dio_strategies.Fee_cache.get_taker_fee
                     ~exchange:c.oc_hedge_exchange
                     ~symbol:c.oc_hedge_symbol)
                ~current:default_taker;
           Some st)
    in
    let overlay_ctx =
      match overlay_controller with
      | None -> None
      | Some c ->
        let ctx = Dio_strategies.Strategy_cycle_engine.create () in
        ctx.cg_symbol <- asset_with_fees.symbol;
        ctx.cg_credit_store_key <- credit_store_key c;
        ctx.cg_adopt_untagged_orders
        <- Dio_strategies.Strategy_venue.drops_userref ~exchange:c.oc_hedge_exchange
           && overlay_market_exclusive
                ~all_trading:config.trading
                ~exchange:c.oc_hedge_exchange
                ~symbol:c.oc_hedge_symbol
                ~self:None;
        Some ctx
    in
    (* Overlay runtime. It runs independently of the grid, including on a domain spawned
       only to own the hedge. Params are controller-scoped: every leg of one hedge shares
       the ladder policy. A controller with no Hyperliquid spot leg recycles 100% quote
       and places no spot order. *)
    let overlay_shadow : native_shadow option ref = ref None in
    let overlay_rt =
      match overlay_controller, overlay_ctx with
      | Some c, Some _ctx ->
        (match Dio_strategies.Strategy_loader.load ~name:c.oc_strategy with
         | Error msg ->
           Logging.critical_f
             ~section
             "overlay strategy %s for %s/%s failed to load: %s"
             c.oc_strategy
             c.oc_hedge_exchange
             c.oc_hedge_symbol
             msg;
           None
         | Ok (overlay_path, overlay_file) ->
           let overlay_diags = Dio_strategies.Strategy_compile.validate overlay_file in
           if Dio_strategies.Strategy_compile.has_errors overlay_diags
           then (
             Logging.critical_f
               ~section
               "overlay strategy file %s has errors: %s"
               overlay_path
               (Dio_strategies.Strategy_compile.format overlay_diags);
             None)
           else (
             let p = c.oc_params in
             let ladder = derive_overlay_ladder ~leverage:(overlay_venue_leverage c) p in
             let recycle_base_share = p.recycle_base_share_pct /. 100.0 in
             let params =
               [ "start_ratio", Dio_strategies.Strategy_expr.V_float ladder.ol_start_ratio
               ; ( "add_threshold"
                 , Dio_strategies.Strategy_expr.V_float ladder.ol_add_threshold )
               ; "add_first", Dio_strategies.Strategy_expr.V_float ladder.ol_add_first
               ; "add_growth", Dio_strategies.Strategy_expr.V_float ladder.ol_add_growth
               ; "max_ratio", Dio_strategies.Strategy_expr.V_float ladder.ol_max_ratio
               ; "num_adds", Dio_strategies.Strategy_expr.V_int ladder.ol_num_rungs
               ; "short_tp_roe", Dio_strategies.Strategy_expr.V_float p.short_tp_roe
               ; ( "recycle_base_share"
                 , Dio_strategies.Strategy_expr.V_float recycle_base_share )
               ; ( "min_entry_margin_ratio"
                 , Dio_strategies.Strategy_expr.V_float p.min_entry_margin_ratio )
               ; "min_liq_mult", Dio_strategies.Strategy_expr.V_float p.min_liq_mult
               ; "min_funding_apr", Dio_strategies.Strategy_expr.V_float p.min_funding_apr
               ; ( "min_basis_premium"
                 , Dio_strategies.Strategy_expr.V_float p.min_basis_premium )
               ; "stress_rise", Dio_strategies.Strategy_expr.V_float p.stress_rise
               ; "stress_buffer", Dio_strategies.Strategy_expr.V_float p.stress_buffer
               ]
             in
             Logging.info_f
               ~section
               "carry controller %s/%s: overlay %s, %d leg(s), hl_leg=%b, \
                full_balance_ref=%b, ladder=%d rung(s) to max, max trail +%.3f%%"
               c.oc_hedge_exchange
               c.oc_hedge_symbol
               overlay_path
               (List.length c.oc_legs)
               c.oc_has_hl_spot_leg
               c.oc_params.full_balance_ref
               ladder.ol_num_rungs
               ladder.ol_max_trail_pct;
             let rt = Dio_strategies.Strategy_runtime.create ~params overlay_file in
             overlay_shadow
             := make_native_shadow
                  ~file:overlay_file
                  ~symbol:c.oc_hedge_symbol
                  ~key:
                    (Printf.sprintf
                       "controller:%s|%s"
                       c.oc_hedge_exchange
                       c.oc_hedge_symbol)
                  rt;
             Some rt))
      | _ -> None
    in
    (* Additional generic overlays owned by this grid entry. They run in the same domain:
       no new process, and grid sell fills are available locally. *)
    let overlay_instances =
      load_overlay_instances ~owner:asset_with_fees ~all_trading:config.trading
    in
    let profilers_of (p : domain_profilers) =
      [ p.prof_ob
      ; p.prof_exec
      ; p.prof_gate
      ; p.prof_wake
      ; p.prof_e2e
      ; p.prof_prep
      ; p.prof_strategy
      ; p.prof_cycle
      ; p.prof_native_bridge
      ; p.prof_native_run
      ; p.prof_native_actions
      ; p.prof_native_res
      ]
    in
    (overlay_window_profs
     := List.concat_map (fun ov -> profilers_of ov.oir_profs) overlay_instances
        @
        match controller_profs with
        | Some profs -> profilers_of profs
        | None -> []);
    (* These publish on this domain's cadence but never appear in its spike log line. *)
    Latency_publisher.add_silent latency_group !overlay_window_profs;
    let has_overlay_work =
      Option.is_some overlay_ctx
      ||
      match overlay_instances with
      | [] -> false
      | _ -> true
    in
    (* Reused scratch for the overlay pass's latency accounting. These refs and arrays
       were allocated on every pass; the domain evaluates its overlay instances
       sequentially, so one set per domain is enough. *)
    let scratch_facts_ns = ref 0 in
    let scratch_fseg = ref [||] in
    let scratch_fae = ref [||] in
    let scratch_orders_marks = ref [||] in
    let scratch_alloc_ev = ref [||] in
    let scratch_oseg = ref [||] in
    let scratch_env_ns = ref 0 in
    let run_overlay_cycles (ov : overlay_instance_rt) ~now ~price ~events =
      let measured = !latency_active in
      let cutover = overlay_is_cutover ov in
      let profs = ov.oir_profs in
      let t0 = if measured then Monotonic_clock.now_ns () else 0 in
      let alloc_start = if measured then Monotonic_clock.minor_words () else 0 in
      let cpu_start = if measured then Monotonic_clock.thread_cpu_ns () else 0 in
      let major_start = if measured then Gc_config.major_gc_epoch () else 0 in
      let ctx = ov.oir_ctx in
      let asset = ov.oir_asset in
      let t_res0 = if measured then Monotonic_clock.now_ns () else 0 in
      let reserve_share =
        match ov.oir_reservation with
        | Some r ->
          Aux_services.publish_share
            r
            ~target:(Float.max 0.0 (instance_state_float ov "short_base_target"))
            ~pending:(Float.max 0.0 (instance_state_float ov "pending_short_base"))
            ~free:
              (try ov.oir_quote_free () with
               | _ -> nan)
        | None -> 0.0
      in
      let res_ns = if t_res0 > 0 then Monotonic_clock.now_ns () - t_res0 else 0 in
      if res_ns > 0 then Latency_profiler.record_ns profs.prof_native_res res_ns;
      let facts_ns = scratch_facts_ns in
      facts_ns := 0;
      let fseg = scratch_fseg in
      fseg := [||];
      let fae = scratch_fae in
      fae := [||];
      let take_scratch cell size =
        if Array.length !cell <> size then cell := Array.make size 0;
        Array.fill !cell 0 size 0;
        !cell
      in
      let orders_marks = if measured then take_scratch scratch_orders_marks 4 else [||] in
      let alloc_ev = if measured then take_scratch scratch_alloc_ev 5 else [||] in
      let oseg = scratch_oseg in
      oseg := [||];
      let env_ns = scratch_env_ns in
      env_ns := 0;
      ctx.cg_asset <- Some asset;
      ctx.cg_symbol <- asset.symbol;
      ctx.cg_adopt_untagged_orders <- ov.oir_adopt_untagged;
      ctx.cg_now <- now;
      ctx.cg_cycle <- !cycle_count;
      ctx.cg_price <- price;
      ctx.cg_bid <- price;
      ctx.cg_ask <- price;
      ctx.cg_overlay_accumulated <- -1.0;
      (* A generic overlay instance has no controller, so [market_facts] would otherwise
         publish the grid's [reserved_base + staked] ledger as [accumulated_balance]. Sum
         the owner and declared inventory legs with the rule carry uses, on their own
         venues, so the short cap sees the spot that actually backs the short. *)
      let t_inv0 = if measured then Monotonic_clock.now_ns () else 0 in
      let previous_inventory = ctx.cg_inventory_override in
      let inventory_override =
        if List.is_empty ov.oir_inventory_legs
        then -1.0
        else (
          let i = ref 0 in
          List.fold_left
            (fun acc (exchange, symbol) ->
              let cache = Array.unsafe_get ov.oir_inventory_caches !i in
              let free = Array.unsafe_get ov.oir_inventory_free !i in
              incr i;
              acc +. Overlay_inventory.leg_q_of_fast ~cache ~free ~exchange ~symbol ())
            0.0
            ov.oir_inventory_legs)
      in
      ctx.cg_inventory_override <- inventory_override;
      if Exposure.enabled ()
         && inventory_override >= 0.0
         && previous_inventory >= 0.0
         && inventory_override <> previous_inventory
      then Exposure.notify ();
      let inv_ns = if t_inv0 > 0 then Monotonic_clock.now_ns () - t_inv0 else 0 in
      ctx.cg_overlay_has_spot_leg <- false;
      ctx.cg_overlay_spot_symbol <- "";
      (* Credits land on the owner grid's accumulation row, as they do for a co-located
         carry controller. *)
      ctx.cg_state <- cached_grid_state;
      ctx.cg_credit_store_key
      <- (match cached_grid_state with
          | Some s -> Option.value s.persistence_key ~default:""
          | None -> "");
      ctx.cg_reserve_share <- reserve_share;
      ctx.cg_credit_key <- "";
      ctx.cg_quote_stale <- false;
      ctx.cg_oracle_halted <- false;
      ctx.cg_base_age <- None;
      ctx.cg_balance_frame_at <- None;
      ctx.cg_gen <- 0;
      ctx.cg_profile <- false;
      (* Parent funding state for the short overlay's unfunded fallback. The decision is
         published lock-free, but hashing its (exchange, symbol) key allocates, so refresh
         only when the oracle publishes (one atomic read per cycle otherwise). *)
      let t_orc0 = if measured then Monotonic_clock.now_ns () else 0 in
      if List.mem "flow_short" ov.oir_capabilities
      then (
        let gen = Oracle_runtime.get_publish_generation () in
        if gen <> ctx.cg_parent_gen
        then (
          ctx.cg_parent_gen <- gen;
          match
            Oracle_runtime.decision_for
              ~exchange:ov.oir_config.oi_owner_exchange
              ~symbol:ov.oir_config.oi_owner_symbol
          with
          | Some d ->
            ctx.cg_parent_oracle_active <- d.active;
            ctx.cg_parent_order_qty
            <- (if Float.is_finite d.buy_qty then Float.max 0.0 d.buy_qty else 0.0)
          | None ->
            ctx.cg_parent_oracle_active <- true;
            ctx.cg_parent_order_qty <- 0.0);
        (* The parent's local pauses do not wait for an oracle pass. Keep the two flags
           separate: capital_low and max exposure are different causes with the same
           outcome for this overlay. *)
        let parent_capital_low, parent_exposure_high, parent_exposure_breach_known =
          match cached_grid_state with
          | Some s -> s.capital_low, s.exposure_high, s.exposure_breach_known
          | None -> false, false, false
        in
        (* Fresh, unlatched: a close hands its margin back to the grid. *)
        ctx.cg_parent_fundable
        <- (match ov.oir_parent_funding with
            | Some atomic -> Atomic.get atomic
            | None -> false);
        let was_unfunded = ctx.cg_parent_unfunded in
        ctx.cg_parent_unfunded
        <- Exposure.parent_unfunded
             ~oracle_active:ctx.cg_parent_oracle_active
             ~capital_low:parent_capital_low
             ~exposure_high:parent_exposure_high
             ~exposure_breach_known:parent_exposure_breach_known;
        if was_unfunded <> ctx.cg_parent_unfunded
        then (
          let reason =
            if parent_exposure_high
            then "max_exposure"
            else if parent_capital_low
            then "capital_low"
            else "oracle_inactive"
          in
          Logging.info_f
            ~section
            "[%s/%s] parent %s: short fallback %s"
            asset_with_fees.exchange
            asset_with_fees.symbol
            reason
            (if ctx.cg_parent_unfunded then "active" else "clear")));
      let orc_ns = if t_orc0 > 0 then Monotonic_clock.now_ns () - t_orc0 else 0 in
      let t_prep = if measured then Monotonic_clock.now_ns () else 0 in
      let alloc_at_prep = if measured then Monotonic_clock.minor_words () else 0 in
      List.iter
        (fun (event_name, fields) ->
          let t_native0 = if measured && cutover then Monotonic_clock.now_ns () else 0 in
          (match ov.oir_native with
           | Some native ->
             let t_bridge0 =
               if measured && cutover then Monotonic_clock.now_ns () else 0
             in
             let a0 = if t_bridge0 > 0 then Monotonic_clock.minor_words () else 0 in
             let t_facts0 = ref 0 in
             if cutover
             then (
               let rt = ov.oir_rt in
               rt.price <- price;
               rt.now <- now;
               rt.event
               <- Some
                    (if String.equal event_name "book_update" && fields = []
                     then book_update_event
                     else Dio_strategies.Strategy_runtime.make_event event_name fields);
               (* The compiled path does not execute [context: market.facts], so refresh
                  the facts into its env before it reads them. Every event needs this, not
                  just a book tick: a fill step reads the same platform facts (mark, perp
                  margin) and would otherwise act on the last book's values. *)
               if t_bridge0 > 0 then t_facts0 := Monotonic_clock.now_ns ();
               ov.oir_ctx.cg_instrument <- t_bridge0 > 0;
               Dio_strategies.Strategy_cycle_engine.market_facts_io
                 native.ns_facts
                 ov.oir_ctx);
             let t_facts1 = if !t_facts0 > 0 then Monotonic_clock.now_ns () else 0 in
             let a1 = if t_facts1 > 0 then Monotonic_clock.minor_words () else 0 in
             Dio_strategies.Strategy_program.fill_env_resolved
               ~state:false
               ~platform:(not cutover)
               native.ns_resolved
               ov.oir_rt
               native.ns_env
               ~price
               ~now
               ~event_kind:event_name
               ~event_fields:fields;
             let t_bridge1 = if t_bridge0 > 0 then Monotonic_clock.now_ns () else 0 in
             let a2 = if t_bridge1 > 0 then Monotonic_clock.minor_words () else 0 in
             let t_run0 = if measured && cutover then Monotonic_clock.now_ns () else 0 in
             Dio_strategies.Strategy_program.run
               native.ns_program
               native.ns_env
               native.ns_sink;
             let t_run1 = if t_run0 > 0 then Monotonic_clock.now_ns () else 0 in
             let a3 = if t_run1 > 0 then Monotonic_clock.minor_words () else 0 in
             let t_act0 = if measured && cutover then Monotonic_clock.now_ns () else 0 in
             execute_native ~marks:orders_marks ov.oir_ctx ov.oir_rt native;
             let t_act1 = if t_act0 > 0 then Monotonic_clock.now_ns () else 0 in
             if cutover && measured
             then (
               let bridge = t_bridge1 - t_bridge0 in
               let run = t_run1 - t_run0 in
               let acts = t_act1 - t_act0 in
               if t_facts1 > 0
               then (
                 facts_ns := t_facts1 - !t_facts0;
                 env_ns := t_bridge1 - t_facts1;
                 let m = ov.oir_ctx.cg_marks in
                 (* Section order is execution order; marks 6 and 7 bisect the write phase
                    so its cost can be attributed. *)
                 let order = [| 0; 1; 2; 6; 7; 3; 4; 5 |] in
                 let segs arr =
                   Array.init 7 (fun i ->
                     let a = order.(i)
                     and b = order.(i + 1) in
                     if m.(a) > 0 && m.(b) > 0 then arr.(b) - arr.(a) else 0)
                 in
                 fseg := segs m;
                 fae := segs ov.oir_ctx.cg_alloc_marks);
               if bridge > 0
               then Latency_profiler.record_ns profs.prof_native_bridge bridge;
               if run > 0 then Latency_profiler.record_ns profs.prof_native_run run;
               if acts > 0 then Latency_profiler.record_ns profs.prof_native_actions acts;
               alloc_ev.(0) <- a1 - a0;
               alloc_ev.(1) <- a2 - a1;
               alloc_ev.(2) <- a3 - a2;
               alloc_ev.(3) <- Monotonic_clock.minor_words () - a3;
               oseg
               := Array.init 3 (fun i ->
                    if orders_marks.(i) > 0 && orders_marks.(i + 1) > 0
                    then orders_marks.(i + 1) - orders_marks.(i)
                    else 0))
           | None -> ());
          if t_native0 > 0
          then (
            let ns = Monotonic_clock.now_ns () - t_native0 in
            (* BOOK is the market-facts read that starts the pass, not the pass itself. *)
            let facts = !facts_ns in
            if facts > 0 then Latency_profiler.record_ns profs.prof_ob facts;
            (* One span per event stage. The compiled call was also recorded to STRATEGY
               inside the pass, so every event booked two different spans into the same
               column and the median meant neither. The whole pass (minus the leading
               facts read) is the stage. *)
            let prof =
              match event_name with
              | "filled" -> profs.prof_exec
              | _ -> profs.prof_strategy
            in
            let pass_ns = if facts > 0 && ns > facts then ns - facts else ns in
            if pass_ns > 0 then Latency_profiler.record_ns prof pass_ns))
        events;
      (* A long overlay that owes exposure but cannot size it is otherwise silent: no
         order is placed, no error is logged. Report the sizing inputs when it is blocked. *)
      if List.mem "sale_funded_long" ov.oir_capabilities
         && List.exists (fun (name, _) -> String.equal name "book_update") events
         && now -. ov.oir_diag_at >= 60.0
      then (
        ov.oir_diag_at <- now;
        let f name =
          match instance_state ov name with
          | Dio_strategies.Strategy_expr.V_float v -> v
          | _ -> Float.nan
        in
        let p name =
          match instance_platform ov name with
          | Dio_strategies.Strategy_expr.V_float v -> v
          | _ -> Float.nan
        in
        let pb name =
          match instance_platform ov name with
          | Dio_strategies.Strategy_expr.V_bool v -> v
          | _ -> false
        in
        let b name =
          match instance_state ov name with
          | Dio_strategies.Strategy_expr.V_bool v -> v
          | _ -> false
        in
        let target = f "long_base_target" in
        let open_long_base = f "last_open_long_base" in
        let pending = f "pending_long_base" in
        let max_add = f "long_base_add_max" in
        let min_base = f "long_min_base" in
        (* A zero cap with a live position is healthy; a zero cap while flat means the
           sizing facts are missing. A sub-minimum remainder is dust, not a failure. *)
        let blocked =
          sale_funded_pending ~target ~open_long_base
          && max_add <= 0.0
          && open_long_base <= 1e-12
        in
        if blocked
        then
          Logging.info_f
            ~section
            "overlay %s blocked %s|%s: target=%.8g open=%.8g pending=%.8g max=%.8g \
             denom=%.4f min_base=%.8g equity=%.2f free=%.2f maint=%.4f lev=%.2f \
             mark=%.4f bid=%.4f ask=%.4f wait=%b entry_pending=%b | perp_valid=%b \
             perp_qty=%.8g account_value=%.2f withdrawable=%.2f max_lev=%.2f \
             min_notional=%.4f"
            ov.oir_config.oi_strategy
            ov.oir_config.oi_owner_symbol
            ov.oir_config.oi_id
            target
            open_long_base
            pending
            max_add
            (f "long_cash_denom")
            min_base
            (f "long_equity")
            (f "long_cash_free")
            (f "long_maintenance")
            (f "long_leverage")
            (p "mark")
            (p "bid")
            (p "ask")
            (b "wait_for_sell")
            (b "entry_pending")
            (pb "perp_valid")
            (p "perp_qty")
            (p "perp_account_value")
            (p "perp_withdrawable")
            (p "perp_max_leverage")
            (p "min_notional"));
      let t_save = if measured then Monotonic_clock.now_ns () else 0 in
      let alloc_at_save = if measured then Monotonic_clock.minor_words () else 0 in
      if now -. ov.oir_save_at >= 1.0
      then (
        ov.oir_save_at <- now;
        let get_state =
          match ov.oir_native with
          | Some ns when ns.ns_live ->
            fun (rt : Dio_strategies.Strategy_runtime.t) name ->
              if Dio_strategies.Strategy_program.has_state_key ns.ns_program name
              then Dio_strategies.Strategy_program.env_value ns.ns_program ns.ns_env name
              else Dio_strategies.Strategy_runtime.get_state rt name
          | _ -> fun rt name -> Dio_strategies.Strategy_runtime.get_state rt name
        in
        let n = Array.length ov.oir_save_names in
        for i = 0 to n - 1 do
          ov.oir_save_values.(i) <- get_state ov.oir_rt ov.oir_save_names.(i)
        done;
        Aux_services.enqueue_save
          ~owner_exchange:ov.oir_config.oi_owner_exchange
          ~owner_symbol:ov.oir_config.oi_owner_symbol
          ~id:ov.oir_config.oi_id
          ~names:ov.oir_save_names
          ~values:(Array.copy ov.oir_save_values)
          ~previous:ov.oir_state);
      if not measured
      then 0
      else (
        let t_end = Monotonic_clock.now_ns () in
        let prep_ns = t_prep - t0 + (t_end - t_save) in
        if prep_ns > 0 then Latency_profiler.record_ns profs.prof_prep prep_ns;
        let ns = t_end - t0 in
        if ns > 0
        then (
          let alloc_end = Monotonic_clock.minor_words () in
          let cpu_end = Monotonic_clock.thread_cpu_ns () in
          let major_end = Gc_config.major_gc_epoch () in
          (* Cause only on a new window maximum. global_major counts major collections
             on *other* domains too, which a per-domain Gc.stat cannot see; a high wall
             with global_major=0 points at the host/scheduler, not the collector. *)
          if Latency_profiler.record_max_ns profs.prof_cycle ns
          then (
            let us ns = Latency_profiler.format_us (float ns /. 1000.0) in
            let cpu_ns = cpu_end - cpu_start in
            let stall_ns = max 0 (ns - cpu_ns) in
            Latency_profiler.set_cause
              profs.prof_cycle
              (Printf.sprintf
                 "ov work=%s prep=%s save=%s wall=%s cpu=%s stall=%s alloc=%dw[state=%d \
                  ev=%d save=%d] aev=[%d/%d/%d/%d] res=%s inv=%s orc=%s facts=%s[%s] \
                  fae=[%s] env=%s act=[%s] global_major=+%d"
                 (us (t_prep - t0))
                 (us prep_ns)
                 (us (t_end - t_save))
                 (us ns)
                 (us cpu_ns)
                 (us stall_ns)
                 (alloc_end - alloc_start)
                 (alloc_at_prep - alloc_start)
                 (alloc_at_save - alloc_at_prep)
                 (alloc_end - alloc_at_save)
                 alloc_ev.(0)
                 alloc_ev.(1)
                 alloc_ev.(2)
                 alloc_ev.(3)
                 (us res_ns)
                 (us inv_ns)
                 (us orc_ns)
                 (us !facts_ns)
                 (String.concat "/" (Array.to_list (Array.map us !fseg)))
                 (String.concat "/" (Array.to_list (Array.map string_of_int !fae)))
                 (us !env_ns)
                 (String.concat "/" (Array.to_list (Array.map us !oseg)))
                 (major_end - major_start))));
        ns)
    in
    let overlay_mark (ov : overlay_instance_rt) =
      match Dio_exchange.Market_context.get_funding_key ov.oir_mark_key with
      | Some f -> f.mark
      | None -> 0.0
    in
    let overlay_venue_changed (ov : overlay_instance_rt) ~now =
      match
        Dio_exchange.Exchange_intf.Registry.get_market_context ov.oir_config.oi_exchange
      with
      | None -> 0
      | Some (module Mc : Dio_exchange.Exchange_intf.Market_context.S) ->
        let positions_at = Option.value (Mc.get_positions_updated_at ()) ~default:0.0 in
        let margin_at =
          match Mc.get_margin () with
          | Some m -> m.updated_at
          | None -> 0.0
        in
        if positions_at > ov.oir_seen_positions_at || margin_at > ov.oir_seen_margin_at
        then (
          ov.oir_seen_positions_at <- positions_at;
          ov.oir_seen_margin_at <- margin_at;
          (* Return the pass so the owner can keep it out of its own PREP: the instance
             records the same span on its own row. *)
          run_overlay_cycles ov ~now ~price:(overlay_mark ov) ~events:book_update_events)
        else 0
    in
    (* Config-driven grid runtime (milestone 3, coarse wrapper; default off). When a
       strategy file is bound to the entry, the loop dispatches to the interpreter whose
       handler calls the same reference execute_strategy, so behavior is identical by
       construction. The strategy file is resolved by convention:
       strategies/<strategy>.json. *)
    let config_grid =
      if is_grid_strategy
      then (
        let path =
          match strategy_file_path asset_with_fees with
          | Some p -> p
          | None -> Printf.sprintf "strategies/%s.json" asset_with_fees.strategy
        in
        match bound_strategy_file with
        | None -> None
        | Some file ->
          let diags = Dio_strategies.Strategy_compile.validate file in
          if Dio_strategies.Strategy_compile.has_errors diags
          then (
            Logging.critical_f
              ~section
              "strategy file: %s has errors: %s"
              path
              (Dio_strategies.Strategy_compile.format diags);
            None)
          else (
            let ctx = Dio_strategies.Strategy_cycle_engine.create () in
            ctx.cg_symbol <- asset_with_fees.symbol;
            (* The grid leg of a carry controller drains the overlay's profit credits.
               Only the leg that owns the durable accumulation entry may drain: with more
               than one grid leg the destructive drain and the store write would land on
               different parents and double-count. *)
            (match
               Config.get_overlay_controller
                 ~exchange:asset_with_fees.exchange
                 ~symbol:asset_with_fees.symbol
             with
             | Some c
               when match
                      List.find_opt
                        (fun (l : Config.overlay_leg) -> l.ol_has_grid)
                        c.oc_legs
                    with
                    | Some l ->
                      String.equal l.ol_exchange asset_with_fees.exchange
                      && String.equal l.ol_symbol asset_with_fees.symbol
                    | None -> false ->
               ctx.cg_credit_key
               <- Dio_strategies.Accum_credit.key
                    ~exchange:c.oc_hedge_exchange
                    ~symbol:c.oc_hedge_symbol
             | _ -> ());
            Logging.info_f ~section "strategy: %s running %s" asset_with_fees.symbol path;
            let rt = Dio_strategies.Strategy_runtime.create file in
            (* Compile the grid beside the interpreter. The shadow runs the same file and
               compares the state the file itself assigns; it never executes the engine
               phases, so it cannot place a second order set. *)
            let shadow =
              make_native_shadow
                ~file
                ~symbol:asset_with_fees.symbol
                ~key:("grid:" ^ asset_with_fees.symbol)
                rt
            in
            (match shadow with
             | Some _ ->
               Logging.info_f
                 ~section:"native_shadow"
                 "compiled grid active for %s (%s)"
                 asset_with_fees.symbol
                 file.Dio_strategies.Strategy_file.name
             | None -> ());
            Some (ctx, rt, shadow)))
      else None
    in
    (* Durable carry state (trailing reference, recycle state machine, last actual fills).
       Keyed by the controller (hedge venue/symbol), so every leg shares one state. *)
    let overlay_carry =
      match overlay_rt with
      | Some _ ->
        Some
          (ref
             (Dio_strategies.Overlay_runtime.load
                ~exchange:asset_with_fees.exchange
                ~symbol:asset_with_fees.symbol))
      | None -> None
    in
    let carry_exit_fee_source =
      match overlay_controller with
      | Some c -> Some (c.oc_hedge_exchange, c.oc_hedge_symbol)
      | None -> None
    in
    let carry_exit_fee_gen = ref (-1) in
    let carry_exit_fee_rate = ref 0.0 in
    let refresh_carry_exit_fee () =
      match carry_exit_fee_source with
      | Some (exchange, symbol) ->
        let gen = Dio_strategies.Fee_cache.get_generation () in
        if gen <> !carry_exit_fee_gen
        then (
          let default_maker, _ =
            Dio_oracle.Oracle_fees.default_or_configured_fees
              ~exchange
              ~symbol
              ~configured:None
          in
          carry_exit_fee_rate
          := Dio_strategies.Strategy_venue.resolve_fee_rate
               ~configured:None
               ~cached:(Dio_strategies.Fee_cache.get_maker_fee ~exchange ~symbol)
               ~current:default_maker;
          carry_exit_fee_gen := gen)
      | None -> ()
    in
    let carry_funding_match =
      match overlay_controller with
      | Some c ->
        Some
          ( c.oc_hedge_exchange
          , Config.base_coin_of_symbol c.oc_hedge_symbol )
      | None -> None
    in
    let funding_cursor = ref 0 in
    let drain_overlay_funding () =
      match overlay_carry, carry_funding_match with
      | Some r, Some (venue, coin) ->
        funding_cursor
        := Concurrency.Funding_event_bus.iter_since
             !funding_cursor
             (fun (ev : Concurrency.Funding_event_bus.funding_event) ->
               if String.equal ev.venue venue && String.equal ev.coin coin
               then
                 ignore
                   (Dio_strategies.Overlay_runtime.record_funding
                      ~exchange:asset_with_fees.exchange
                      ~symbol:asset_with_fees.symbol
                      ~id:ev.id
                      ~amount:ev.amount
                      ~now:ev.timestamp
                      r))
      | _ -> ()
    in
    (match overlay_rt, overlay_ctx, overlay_controller, overlay_carry with
     | Some ort, Some ctx, Some controller, Some st ->
       Dio_strategies.Overlay_runtime.seed ort !st;
       let p = controller.oc_params in
       (* webData2 carries the position and its leverage. Wait for the first full frame so
          the ladder and the take-profit seed from the live position instead of the
          persisted ladder or a config fallback. A flat account has no position entry. *)
       let positions_ready () =
         Option.is_some
           (Dio_exchange.Market_context.get_positions_updated_at
              ~exchange:asset_with_fees.exchange)
       in
       let deadline = Unix.gettimeofday () +. 15.0 in
       while (not (positions_ready ())) && Unix.gettimeofday () < deadline do
         Thread.delay 0.05
       done;
       let position =
         Dio_exchange.Market_context.get_position
           ~exchange:asset_with_fees.exchange
           ~coin:base_asset
       in
       if not (positions_ready ())
       then
         Logging.warn_f
           ~section
           "position snapshot not ready for %s/%s after 15s, keeping the persisted ladder"
           asset_with_fees.exchange
           asset_with_fees.symbol;
       let position_leverage =
         match position with
         | Some pos -> Option.value pos.leverage ~default:0.0
         | None -> 0.0
       in
       (* The venue's leverage is the margin the bands and the take-profit are measured
          against. The live position wins; otherwise seed from the venue maximum derived
          at startup; persisted values only cover a flat or unseen position. *)
       let max_leverage = overlay_venue_leverage controller in
       let seeded_leverage, source =
         if position_leverage > 0.0
         then position_leverage, "position snapshot"
         else if max_leverage > 0.0
         then max_leverage, "venue max"
         else if !st.last_leverage > 0.0
         then !st.last_leverage, "carry state"
         else 0.0, "unknown"
       in
       ctx.cg_last_leverage <- seeded_leverage;
       if seeded_leverage > 0.0
       then
         Dio_strategies.Strategy_runtime.set_platform
           ort
           "perp_leverage"
           (Dio_strategies.Strategy_expr.V_float seeded_leverage);
       if seeded_leverage > 0.0
       then
         Logging.info_f
           ~section
           "carry leverage seed %s: %.2fx (%s)"
           asset_with_fees.symbol
           seeded_leverage
           source
       else
         Logging.info_f
           ~section
           "carry leverage seed %s: unknown; the first take-profit waits for the first \
            position snapshot or venue instrument metadata"
           asset_with_fees.symbol;
       (* Reconstruct the ladder from the live short: the average entry and size identify
          the anchor and the last completed rung. Bands the price crossed while the
          process was down stay ahead of [add_index], so the arming path fills them
          instead of re-basing the trail at the restart mark. A flat account has no rung
          to derive; the strategy starts one on its next entry. *)
       let ladder = derive_overlay_ladder ~leverage:max_leverage p in
       let mode_changed = !st.full_balance_ref <> p.full_balance_ref in
       let accumulated = (Overlay_inventory.aggregate controller).total in
       let seeded =
         seed_ladder_from_position
           ladder
           ~leverage:seeded_leverage
           ~exchange:asset_with_fees.exchange
           ~coin:base_asset
           ~symbol:asset_with_fees.symbol
           ~accumulated
           ort
       in
       if (not seeded) && mode_changed
       then
         Dio_strategies.Overlay_runtime.reset_ladder
           ~start_ratio:ladder.ol_start_ratio
           ort;
       if mode_changed then st := { !st with full_balance_ref = p.full_balance_ref }
     | _ -> ());
    (* Adopt carry orders that survived a restart. The order-id -> kind registry is
       in-memory, so a new process would otherwise not recognise a resting take-profit,
       recycle buy, or entry sell and would place a second one. The duplicate-cancel path
       in [order_replace] then removes any extras left by an earlier restart. *)
    (match overlay_controller with
     | None -> ()
     | Some c ->
       let adopt
         ~symbol
         ~instrument
         ~(market : Types.market)
         ~side
         ~kind
         ~maker
         ~reduce_only
         =
         match Ex.get_open_orders ~symbol with
         | orders ->
           let carry_market =
             match market with
             | Types.Perp -> Dio_strategies.Strategy_common.Carry_perp
             | Types.Spot -> Dio_strategies.Strategy_common.Carry_spot
           in
           List.iter
             (fun (o : Types.open_order) ->
               if o.user_ref = Some Dio_strategies.Strategy_common.strategy_userref_carry
                  && o.market = market
                  && o.side = side
                  && (o.status = Types.New || o.status = Types.PartiallyFilled)
               then (
                 (* [kind] is the registered logical kind (the TP carries the [|ro]
                    suffix). The in-flight key is rebuilt from the unsuffixed root, the
                    same way [overlay_inflight_key] builds it at placement. *)
                 let key_kind =
                   let n = String.length kind in
                   if n > 3 && String.equal (String.sub kind (n - 3) 3) "|ro"
                   then String.sub kind 0 (n - 3)
                   else kind
                 in
                 let key =
                   Dio_strategies.Strategy_common.overlay_inflight_key
                     ~dedup_key:key_kind
                     ~side:
                       (match side with
                        | Types.Buy -> "buy"
                        | Types.Sell -> "sell")
                     ~qty:0.0
                     ~price:None
                     ~exchange:c.oc_hedge_exchange
                     ~instrument
                     ~reduce_only
                 in
                 Dio_strategies.Strategy_common.register_carry_order_id
                   ~order_id:o.order_id
                   ~market:carry_market
                   ~maker
                   ~kind
                   ~key))
             orders
         | exception _ -> ()
       in
       let perp_symbol = Config.base_coin_of_symbol c.oc_hedge_symbol in
       (* Perp sells are entries; perp buys are reduce-only closes. *)
       adopt
         ~symbol:perp_symbol
         ~instrument:perp_symbol
         ~market:Types.Perp
         ~side:Types.Buy
         ~kind:"carry:recycle:close|ro"
         ~maker:false
         ~reduce_only:true;
       adopt
         ~symbol:perp_symbol
         ~instrument:perp_symbol
         ~market:Types.Perp
         ~side:Types.Sell
         ~kind:"carry:entry"
         ~maker:false
         ~reduce_only:false;
       if not (String.equal perp_symbol c.oc_hedge_symbol)
       then
         adopt
           ~symbol:c.oc_hedge_symbol
           ~instrument:c.oc_hedge_symbol
           ~market:Types.Spot
           ~side:Types.Buy
           ~kind:"carry:recycle"
           ~maker:true
           ~reduce_only:false);
    (* Terminal overlay fills are the only source of the actual close/spot prices used by
       the recycle split. Record the order's cumulative fill once, on its terminal event. *)
    let record_overlay_fill
      ~now_exec
      ~(market : Types.market)
      (event : Dio_exchange.Exchange_intf.Types.execution_event)
      =
      match overlay_carry, overlay_rt, overlay_ctx with
      | Some r, Some rt, Some _ ->
        let meta_opt =
          match
            Dio_strategies.Strategy_common.lookup_carry_order ~order_id:event.order_id
          with
          | Some m -> Some (m, false)
          | None when event.order_status = Types.Filled && event.filled_qty > 0.0 ->
            (* A carry order can lose its id mapping across a restart/amend/resync while
               still carrying the carry cloid. Infer the logical kind from the venue's
               market label and the side so the fill is still booked on the correct leg
               instead of being dropped (or, worse, routed to the grid). *)
            (match market, event.side with
             | Types.Perp, Types.Buy ->
               Some
                 ( { Dio_strategies.Strategy_common.com_market =
                       Dio_strategies.Strategy_common.Carry_perp
                   ; com_maker = false
                   ; com_kind = "carry:close:unmapped"
                   ; com_key = ""
                   ; com_at = now_exec
                   }
                 , true )
             | Types.Perp, Types.Sell ->
               Some
                 ( { Dio_strategies.Strategy_common.com_market =
                       Dio_strategies.Strategy_common.Carry_perp
                   ; com_maker = false
                   ; com_kind = "carry:entry:unmapped"
                   ; com_key = ""
                   ; com_at = now_exec
                   }
                 , true )
             | Types.Spot, Types.Buy ->
               Some
                 ( { Dio_strategies.Strategy_common.com_market =
                       Dio_strategies.Strategy_common.Carry_spot
                   ; com_maker = true
                   ; com_kind = "carry:recycle:unmapped"
                   ; com_key = ""
                   ; com_at = now_exec
                   }
                 , true )
             | Types.Spot, Types.Sell -> None)
          | None -> None
        in
        (match meta_opt with
         | None -> ()
         | Some (meta, synthetic) ->
           if synthetic
           then
             Logging.warn_f
               ~section
               "carry order %s was not in the id registry; booked the %s %s fill as %s \
                from the venue classification"
               event.order_id
               (Types.string_of_market market)
               (match event.side with
                | Types.Buy -> "buy"
                | Types.Sell -> "sell")
               meta.Dio_strategies.Strategy_common.com_kind;
           let registry_market =
             match meta.Dio_strategies.Strategy_common.com_market with
             | Dio_strategies.Strategy_common.Carry_perp -> Types.Perp
             | Dio_strategies.Strategy_common.Carry_spot -> Types.Spot
           in
           if registry_market <> market
           then
             Logging.warn_f
               ~section
               "carry order %s books as %s from the venue but was registered as %s; \
                using the venue classification"
               event.order_id
               (Types.string_of_market market)
               (Types.string_of_market registry_market);
           (* Retire the id -> kind mapping only on a terminal event. [New] and
              [PartiallyFilled] are live; retiring on the ack makes [order_replace] unable
              to recognize its own resting order. *)
           let terminal =
             Dio_strategies.Strategy_common.carry_order_terminal event.order_status
           in
           if event.filled_qty > 0.0
           then (
             let side =
               match event.side with
               | Types.Buy -> Dio_strategies.Strategy_common.Buy
               | Types.Sell -> Dio_strategies.Strategy_common.Sell
             in
             let completed_before = (!r).Dio_persistence.Overlay_state_store.recycle_seq in
               (* Perp fills use the hedge venue's schedule; spot fills use the inventory
                  leg's. *)
               let fee_exchange, fee_symbol, fee_configured_maker, fee_configured_taker =
                 match market with
                 | Types.Perp ->
                   let exchange, symbol =
                     match overlay_controller with
                     | Some c -> c.oc_hedge_exchange, c.oc_hedge_symbol
                     | None -> asset_with_fees.exchange, asset_with_fees.symbol
                   in
                   exchange, symbol, None, None
                 | Types.Spot ->
                   ( asset_with_fees.exchange
                   , asset_with_fees.symbol
                   , asset_with_fees.maker_fee
                   , asset_with_fees.taker_fee )
               in
               let default_maker, default_taker =
                 Dio_oracle.Oracle_fees.default_or_configured_fees
                   ~exchange:fee_exchange
                   ~symbol:fee_symbol
                   ~configured:
                     (match fee_configured_maker, fee_configured_taker with
                      | Some maker, Some taker -> Some (maker, taker)
                      | _ -> None)
               in
               let maker_fee =
                 Dio_strategies.Strategy_venue.resolve_fee_rate
                   ~configured:fee_configured_maker
                   ~cached:
                     (Dio_strategies.Fee_cache.get_maker_fee
                        ~exchange:fee_exchange
                        ~symbol:fee_symbol)
                   ~current:default_maker
               in
               let taker_fee =
                 Dio_strategies.Strategy_venue.resolve_fee_rate
                   ~configured:fee_configured_taker
                   ~cached:
                     (Dio_strategies.Fee_cache.get_taker_fee
                        ~exchange:fee_exchange
                        ~symbol:fee_symbol)
                   ~current:default_taker
               in
               let delta =
                 Dio_strategies.Overlay_runtime.record_execution_fill
                   ~exchange:asset_with_fees.exchange
                   ~symbol:asset_with_fees.symbol
                   ~order_id:event.order_id
                   ~cum_qty:event.filled_qty
                   ~terminal
                   ~market:
                     (if market = Types.Perp
                      then Dio_strategies.Strategy_common.Carry_perp
                      else Dio_strategies.Strategy_common.Carry_spot)
                   ~maker:meta.Dio_strategies.Strategy_common.com_maker
                   ~kind:meta.Dio_strategies.Strategy_common.com_kind
                   ~side
                   ~price:event.avg_price
                   ~now:now_exec
                   ~maker_fee
                   ~taker_fee
                   r
               in
               if delta > 1e-12
               then (
                 let completed_after =
                   (!r).Dio_persistence.Overlay_state_store.recycle_seq
                 in
                 if market = Types.Perp
                 then (
                   let setf key v =
                     Dio_strategies.Strategy_runtime.set_platform
                       rt
                       key
                       (Dio_strategies.Strategy_expr.V_float v)
                   in
                   match side with
                   | Dio_strategies.Strategy_common.Sell ->
                     setf "carry_entry_fill_price" event.avg_price;
                     setf "carry_entry_fill_qty" event.filled_qty;
                     setf "carry_entry_fill_at" now_exec
                   | Dio_strategies.Strategy_common.Buy ->
                     if completed_after > completed_before
                     then (
                       setf "carry_entry_fill_price" 0.0;
                       setf "carry_entry_fill_qty" 0.0;
                       setf "carry_entry_fill_at" 0.0));
                 Logging.info_f
                   ~section
                   "carry fill delta: %s %s %.8g @ %.8f (%s, terminal=%b)"
                   (Types.string_of_market market)
                   (match side with
                    | Dio_strategies.Strategy_common.Buy -> "buy"
                    | Dio_strategies.Strategy_common.Sell -> "sell")
                   delta
                   event.avg_price
                   meta.Dio_strategies.Strategy_common.com_kind
                   terminal));
           if terminal && not synthetic
           then (
             Dio_strategies.Strategy_common.retire_carry_order ~order_id:event.order_id;
             (* Terminal fill/cancel releases the placement latch, like the grid's
                [inflight_sell]. *)
             if not (String.equal meta.Dio_strategies.Strategy_common.com_key "")
             then
               ignore
                 (Dio_strategies.Strategy_common.InFlightOrders.remove_in_flight_order
                    meta.Dio_strategies.Strategy_common.com_key)))
      | _ -> ()
    in
    (* Overlay cycle inputs. The overlay is independent of the grid's oracle gate: it
       manages its own exposure and must run even when the primary strategy is halted. Its
       asset record only needs exchange/symbol for the generic actions; sizing lives in
       the overlay file. *)
    let overlay_asset : Dio_strategies.Strategy_state.trading_config =
      { Dio_strategies.Strategy_state.exchange = asset_with_fees.exchange
      ; symbol = asset_with_fees.symbol
      ; qty = asset_with_fees.qty
      ; grid_interval = fst asset_with_fees.grid_interval
      ; sell_mult = asset_with_fees.sell_mult
      ; strategy = asset_with_fees.strategy
      ; maker_fee = asset_with_fees.maker_fee
      ; taker_fee = asset_with_fees.taker_fee
      ; accumulation_buffer = fst asset_with_fees.accumulation_buffer
      ; base_accumulation = asset_with_fees.base_accumulation
      ; sell_levels_persistence = asset_with_fees.sell_levels
      }
    in
    let overlay_seen = ref false in
    let overlay_last_valid = ref false in
    let overlay_last_target = ref nan in
    (* capdiag log throttle (one line per controller per minute). *)
    let overlay_diag_log_at = ref 0.0 in
    (* Wake the oracle when this controller's reserve share moves so a release is not left
       until the next timed pass. *)
    let overlay_last_reserve_share = ref nan in
    (* M1 event ownership: route an execution event through the interpreter when the entry
       is file-bound, else call the reference handler directly. Both run on the owning
       asset domain. *)
    let route_exec
      ~kind
      ~now
      ?(order_id = "")
      ?(new_order_id = "")
      ?(side = "")
      ?(price = 0.0)
      ?(qty = 0.0)
      ?(cl_ord_id = None)
      ?(reason = "")
      ~ref_call
      ()
      =
      match config_grid with
      | Some (ctx, rt, shadow) ->
        let fields =
          [ "now", Dio_strategies.Strategy_expr.V_float now
          ; "order_id", Dio_strategies.Strategy_expr.V_string order_id
          ; "new_order_id", Dio_strategies.Strategy_expr.V_string new_order_id
          ; "side", Dio_strategies.Strategy_expr.V_string side
          ; "price", Dio_strategies.Strategy_expr.V_float price
          ; "qty", Dio_strategies.Strategy_expr.V_float qty
          ; ( "cl_ord_id"
            , match cl_ord_id with
              | Some s -> Dio_strategies.Strategy_expr.V_string s
              | None -> Dio_strategies.Strategy_expr.V_none )
          ; "reason", Dio_strategies.Strategy_expr.V_string reason
          ]
        in
        (match shadow with
         | Some ns ->
           run_compiled_grid
             ctx
             rt
             ns
             ~price:!current_price
             ~now
             ~event:(Dio_strategies.Strategy_runtime.make_event kind fields)
             ~event_kind:kind
             ~event_fields:fields
         | None -> ref_call ())
      | None -> ref_call ()
    in
    (* Fine-grained per-cycle instrumentation (phase timers + guard/arg timers +
       sub-timers) is separate from the outer STRATEGY span recording. It costs ~100
       [now_ns] calls/cycle plus a closure per action, which measured ~10-15us/cycle live,
       so it is OFF by default: set [DIO_PROFILE_DETAIL=1] for a diagnostic window when
       the per-phase breakdown is needed. The outer p50/p99/max and the whole-cycle cause
       are always recorded. Read once per domain. *)
    let profile_detail_enabled =
      match Sys.getenv_opt "DIO_PROFILE_DETAIL" with
      | Some ("1" | "true" | "on" | "yes") -> true
      | _ -> false
    in
    (* Minor-GC safepoint. The collector fires when the domain's minor heap fills, which
       can land inside PREP or STRATEGY. Draining it once a quarter of the heap is used,
       at the loop bottom, keeps three quarters of a heap of headroom for the next busy
       cycle
       - far more than one cycle allocates - so the next collection also happens at a safe
         point instead of mid-cycle, and each collection promotes a smaller survivor set.
         Production measurement (2026-11-07): quarter-heap beat half-heap and full-heap on
         p50/p90/max with unchanged CPU (~4%). Overridable for A/B testing; 0 disables. *)
    let gc_safepoint_words =
      let quarter = max 1 (Gc.get ()).minor_heap_size / 4 in
      match Sys.getenv_opt "DIO_GC_SAFEPOINT_WORDS" with
      | Some s ->
        (try int_of_string (String.trim s) with
         | _ -> quarter)
      | None -> quarter
    in
    let minor_words_at_gc = ref (Monotonic_clock.minor_words ()) in
    (* The domain's order rings are flushed at the bottom of each cycle, so the self-pipe
       write stays out of the STRATEGY and CYCLE spans. Other producers keep the immediate
       write. *)
    Dio_strategies.Strategy_common.OrderSignal.set_deferred true;
    while Atomic.get state.is_running do
      let latency_this_cycle = !latency_active in
      if !cycle_count = 0 then Logging.debug_f ~section "First cycle for %s" key;
      incr cycle_count;
      (* Capture the wakeup generation before reading producer state. Any signal from here
         to the [wait_since] at the loop bottom bumps the generation past this baseline,
         so the wait returns immediately instead of parking through data that landed
         mid-cycle. *)
      let wake_baseline = Concurrency.Exchange_wakeup.get_generation_fast wakeup_sync in
      let cycle_events = ref 0 in
      let lifecycle_events = ref 0 in
      (* Latency safepoint (profiling builds only). The EVENTS drain below runs
         synchronously on this domain thread and allocates; a minor collection triggered
         inside a multi-event batch would be charged to every event in it. Forcing the
         pending minor collection here, before any measured span, starts the drain with a
         free minor heap so the allocation counters are attributable. It must never run in
         the default path: one synchronous collection per exec batch is the largest
         self-inflicted pause on the trading domain. The exec position is sampled once and
         reused by the drain so gate and iteration see the same producer position. *)
      let current_pos = get_exec_pos_fn () in
      let did_exec = current_pos <> !exec_read_pos in
      (* Only drain here if the bottom-of-cycle safepoint could not (e.g. the heap filled
         during a long busy run). Normally it is a no-op: the safepoint keeps at least
         half a heap of headroom, far more than one cycle allocates. *)
      if did_exec
         && latency_this_cycle
         && Monotonic_clock.minor_words () - !minor_words_at_gc >= gc_safepoint_words
      then (
        Gc.minor ();
        minor_words_at_gc := Monotonic_clock.minor_words ());
      (* Per-cycle GC counters, captured at cycle start and at the cause site to attribute
         spikes to minor/major collections. The start capture is sampled per
         [gc_sample_mask]; taken before the stage markers so it is not charged to the ob
         bracket. *)
      let gc_sampled = latency_this_cycle && !cycle_count land gc_sample_mask = 0 in
      let stats_start = if gc_sampled then Gc_monitor.get_stats () else Gc_monitor.zero in
      (* Stage timing uses non-allocating [Monotonic_clock] rather than
         [Mtime_clock.now_ns] (3 boxed words per read), so the profiler's clock does not
         pollute the allocation counts it measures. *)
      let t1 = if latency_this_cycle then Monotonic_clock.now_ns () else 0 in
      let major_at_t1 = if latency_this_cycle then Gc_config.major_gc_epoch () else 0 in
      let cpu_at_t1 =
        if latency_this_cycle then Monotonic_clock.thread_cpu_ns () else 0
      in
      let alloc_start =
        if latency_this_cycle then Monotonic_clock.minor_words () else 0
      in
      (* Drain lifecycle events queued by the supervisor REST path. All handlers (REST-
         and WS-sourced) run on THIS domain thread at cycle top, so strategy state stays
         single-writer. Runs unconditionally; the queue is empty on the common cycle. *)
      if is_grid_strategy
      then (
        (* M1 event ownership: a file-bound asset routes lifecycle events through the
           interpreter (the strategy file owns the event surface); the reference path
           dispatches directly. Both run on the owning asset domain. *)
        match config_grid with
        | Some (ctx, rt, shadow) ->
          let now_ev = Unix.gettimeofday () in
          ctx.cg_state <- cached_grid_state;
          ctx.cg_asset <- !grid_strategy_asset_ref;
          ctx.cg_now <- now_ev;
          lifecycle_events
          := !lifecycle_events
             + Dio_strategies.Strategy_api.Strategy.drain_events_with
                 asset_with_fees.symbol
                 (fun ev ->
                    let runtime_event =
                      Dio_strategies.Strategy_api.runtime_event_of_lifecycle ev
                    in
                    match shadow with
                    | Some ns ->
                      (* The compiled program owns the event surface now: a fill must
                         reach the strategy file, not only the interpreter. *)
                      run_compiled_grid
                        ctx
                        rt
                        ns
                        ~price:!current_price
                        ~now:now_ev
                        ~event:runtime_event
                        ~event_kind:runtime_event.ev_kind
                        ~event_fields:runtime_event.ev_fields
                    | None -> ())
        | None ->
          lifecycle_events
          := !lifecycle_events
             + Dio_strategies.Strategy_api.Strategy.drain_events asset_with_fees.symbol);
      (* === ORDERBOOK HOT PATH === *)
      (* [t1] stays the cycle start for TOTAL; the book bracket starts after the lifecycle
         drain so it measures the book, not event handling. *)
      (* The venue's quote sanity cap follows this grid's spacing: a book wider than two
         grid intervals cannot price an order. Set once per interval change. *)
      let grid_interval =
        match !grid_strategy_asset_ref with
        | Some a -> a.grid_interval
        | None -> fst asset_with_fees.grid_interval
      in
      let spread_cap = 2.0 *. grid_interval /. 100.0 in
      if Float.abs (spread_cap -. !spread_cap_frac) > 1e-12
      then (
        spread_cap_frac := spread_cap;
        Dio_exchange.Market_context.set_spread_cap
          ~exchange:asset_with_fees.exchange
          ~coin:(Config.base_coin_of_symbol asset_with_fees.symbol)
          ~frac:spread_cap);
      let ob_t0 = if latency_this_cycle then Monotonic_clock.now_ns () else 0 in
      let ob_pos = get_ob_pos_fn () in
      let did_ob =
        ob_pos <> !orderbook_read_pos || (!orderbook_read_pos = 0 && ob_pos > 0)
      in
      if did_ob
      then (
        orderbook_read_pos := ob_pos;
        last_book_at := Unix.gettimeofday ();
        match get_tob_fn () with
        | Some (bid_price, bid_size, ask_price, ask_size) ->
          let changed = bid_price <> !tob_bid || ask_price <> !tob_ask in
          let prev_mid = !current_price in
          tob_bid := bid_price;
          tob_ask := ask_price;
          tob_bsize := bid_size;
          tob_asize := ask_size;
          let mid = (bid_price +. ask_price) /. 2.0 in
          if Float.is_finite mid && mid > 0.0 then current_price := mid;
          if changed
          then (
            should_execute_strategy := true;
            (* Decision-flow tick stream (opt-in): the raw top-of-book update, one block
               per observed tick, tagged with the asset's strategy and live sizing. This
               is the market-data firehose — deliberately unthrottled. *)
            if Flow_log.ticks_enabled ()
            then (
              let delta_bp =
                if prev_mid > 0.0 then (mid -. prev_mid) /. prev_mid *. 10000.0 else 0.0
              in
              let dir =
                if delta_bp > 0.0 then "▲" else if delta_bp < 0.0 then "▼" else "·"
              in
              let spr_bp =
                if mid > 0.0 then (ask_price -. bid_price) /. mid *. 10000.0 else 0.0
              in
              let imb =
                if bid_size +. ask_size > 0.0
                then bid_size /. (bid_size +. ask_size)
                else 0.0
              in
              let strat_ctx =
                match cached_grid_state, !grid_strategy_asset_ref with
                | Some s, Some a ->
                  Printf.sprintf
                    "%s · qty %.6g · gi %.4f%%"
                    asset_with_fees.strategy
                    s.grid_qty
                    a.grid_interval
                | _, _ -> asset_with_fees.strategy
              in
              Flow_log.tick
                ~section:asset_with_fees.symbol
                ~headline:
                  (Printf.sprintf
                     "%s · mid %.4f · %+.2fbp %s"
                     asset_with_fees.symbol
                     mid
                     delta_bp
                     dir)
                ~fields:
                  [ ( "book"
                    , Printf.sprintf
                        "bid %.4f×%.4g · ask %.4f×%.4g · spr %.2fbp · imb %.2f"
                        bid_price
                        bid_size
                        ask_price
                        ask_size
                        spr_bp
                        imb )
                  ; "strat", strat_ctx
                  ]))
        | None -> ());
      let t2 = if latency_this_cycle then Monotonic_clock.now_ns () else 0 in
      let alloc_at_t2 =
        if latency_this_cycle then Monotonic_clock.minor_words () else 0
      in
      if did_ob && latency_this_cycle && t2 > ob_t0
      then Latency_profiler.record_ns prof_ob (t2 - ob_t0);
      let was_exec_ready = !exec_ready in
      let event_count = ref 0 in
      if did_exec
      then (
        open_orders_dirty := true;
        let now_exec = Unix.gettimeofday () in
        (* Monotonic per scan: the credit is keyed by it so a replayed fill cannot be
           applied twice and two partials in one scan stay distinct. *)
        let overlay_fill_seq = ref (int_of_float (now_exec *. 1e6)) in
        (* Fee class of the fill for this instance's hedge venue, matching how
           [record_overlay_fill] books carry closes. *)
        let overlay_fill_fee (ov : overlay_instance_rt) (event : Types.execution_event) =
          let exchange = ov.oir_config.oi_exchange in
          let symbol = ov.oir_config.oi_symbol in
          let maker =
            match
              Dio_strategies.Strategy_common.lookup_carry_order ~order_id:event.order_id
            with
            | Some meta -> meta.Dio_strategies.Strategy_common.com_maker
            | None -> false
          in
          let default_maker, default_taker =
            Dio_oracle.Oracle_fees.default_or_configured_fees
              ~exchange
              ~symbol
              ~configured:None
          in
          let rate =
            Dio_strategies.Strategy_venue.resolve_fee_rate
              ~configured:None
              ~cached:
                (if maker
                 then Dio_strategies.Fee_cache.get_maker_fee ~exchange ~symbol
                 else Dio_strategies.Fee_cache.get_taker_fee ~exchange ~symbol)
              ~current:(if maker then default_maker else default_taker)
          in
          event.avg_price *. event.filled_qty *. rate
        in
        let dispatch_generic_overlay_fill (event : Types.execution_event) =
          if overlay_instances <> [] && event.order_status = Types.Filled
          then (
            let duplicate_fill =
              (not (String.equal event.order_id ""))
              && Hashtbl.mem overlay_filled_orders event.order_id
            in
            let is_replay = !startup_replay || duplicate_fill in
            remember_overlay_filled_order event.order_id;
            if event.market = Types.Spot && event.side = Types.Sell
            then
              Logging.info_f
                ~section
                "overlay spot sell fill %s/%s qty=%.8g order=%s replay=%b"
                asset_with_fees.exchange
                asset_with_fees.symbol
                event.filled_qty
                event.order_id
                is_replay
            else
              Logging.debug_f
                ~section
                "overlay fill %s/%s %s qty=%.8g order=%s replay=%b"
                asset_with_fees.exchange
                asset_with_fees.symbol
                (Types.string_of_market event.market)
                event.filled_qty
                event.order_id
                is_replay;
            let fill_seq =
              let seq = !overlay_fill_seq in
              incr overlay_fill_seq;
              seq
            in
            let fields =
              [ "now", Dio_strategies.Strategy_expr.V_float now_exec
              ; "order_id", Dio_strategies.Strategy_expr.V_string event.order_id
              ; "seq", Dio_strategies.Strategy_expr.V_int fill_seq
              ; ( "side"
                , Dio_strategies.Strategy_expr.V_string
                    (match event.side with
                     | Types.Buy -> "buy"
                     | Types.Sell -> "sell") )
              ; ( "market"
                , Dio_strategies.Strategy_expr.V_string
                    (Types.string_of_market event.market) )
              ; ( "is_perp"
                , Dio_strategies.Strategy_expr.V_float
                    (if event.market = Types.Perp then 1.0 else 0.0) )
              ; ( "is_buy"
                , Dio_strategies.Strategy_expr.V_float
                    (match event.side with
                     | Types.Buy -> 1.0
                     | Types.Sell -> 0.0) )
              ; "price", Dio_strategies.Strategy_expr.V_float event.avg_price
              ; "qty", Dio_strategies.Strategy_expr.V_float event.filled_qty
              ; "timestamp", Dio_strategies.Strategy_expr.V_float event.timestamp
              ; ( "is_replay"
                , Dio_strategies.Strategy_expr.V_float
                    (if is_replay then 1.0 else 0.0) )
              ]
            in
            (* A spot fill changes the sale-funded target, so evaluate the strategy now.
               Perp fills only change the venue position; the position timestamp drives
               that cycle, avoiding an interpreter run on every carry fill. *)
            let events =
              if event.market = Types.Spot
              then [ "filled", fields; "book_update", [] ]
              else [ "filled", fields ]
            in
            List.iter
              (fun (ov : overlay_instance_rt) ->
                let fee =
                  Dio_strategies.Strategy_expr.V_float (overlay_fill_fee ov event)
                in
                let events =
                  List.map
                    (fun (name, fs) ->
                      if String.equal name "filled"
                      then name, ("fee", fee) :: fs
                      else name, fs)
                    events
                in
                ignore
                  (run_overlay_cycles ov ~now:now_exec ~price:event.avg_price ~events))
              overlay_instances)
        in
        let new_pos =
          Ex.iter_execution_events
            ~symbol:asset_with_fees.symbol
            ~start_pos:!exec_read_pos
            (fun (event : Types.execution_event) ->
               incr event_count;
               incr cycle_events;
               (* Identify carry executions by the order registry first, the cloid second.
                  A venue amend lands as a new order id and need not carry a cloid, so a
                  cloid-only test drops the fill entirely: the close/entry fill is never
                  booked, its registry mapping is never retired, and every later replace
                  for that kind is silently suppressed. The registry is populated on the
                  place/amend ack, which always precedes the fill. *)
               let overlay_event =
                 match
                   Dio_strategies.Strategy_common.lookup_carry_order
                     ~order_id:event.order_id
                 with
                 | Some _ -> true
                 | None ->
                   (match event.cl_ord_id with
                    | Some clid ->
                      (match Dio_strategies.Strategy_common.userref_of_cloid clid with
                       | Some u ->
                         u = Dio_strategies.Strategy_common.strategy_userref_carry
                       | None -> false)
                    | None ->
                      (* Neither the id mapping nor the carry cloid: an order placed
                         outside the engine. On a hedge-perp domain book it as an overlay
                         fill so the close is recorded; a perp grid keeps its own fills. *)
                      Option.is_some overlay_carry
                      && event.market = Types.Perp
                      && grid_market <> Types.Perp)
               in
               (* The grid is a SPOT strategy. A perp execution must never reach its
                  fill/cancel handlers, even when the id -> carry mapping was lost (a
                  restart, an amend, a resync): the venue labelled the instrument, so use
                  that label rather than trusting the registry alone. *)
               let grid_event =
                 is_grid_strategy && (not overlay_event) && event.market = grid_market
               in
               if is_grid_strategy && (not overlay_event) && event.market <> grid_market
               then
                 Logging.warn_f
                   ~section
                   "ignoring %s %s execution for %s order %s: no carry mapping; refusing \
                    to route it to the %s grid"
                   (match event.order_status with
                    | Types.Filled -> "filled"
                    | Types.Canceled | Types.Rejected | Types.Expired -> "terminal"
                    | _ -> "open")
                   (Types.string_of_market event.market)
                   asset_with_fees.symbol
                   event.order_id
                   (Types.string_of_market grid_market);
               match event.order_status with
               | Types.Canceled | Types.Rejected | Types.Expired ->
                 should_execute_strategy := true;
                 (* The feed publishes terminal events to the oracle's ring directly. *)
                 let side =
                   match event.side with
                   | Types.Buy -> Dio_strategies.Strategy_common.Buy
                   | Types.Sell -> Dio_strategies.Strategy_common.Sell
                 in
                 if overlay_event
                 then record_overlay_fill ~now_exec ~market:event.market event;
                 if grid_event
                 then
                   Dio_strategies.Strategy_api.Strategy.record_exec_event
                     asset_with_fees.symbol
                     ~kind:"cancelled"
                     ~now:now_exec
                     ~order_id:event.order_id
                     ~side:
                       (match side with
                        | Dio_strategies.Strategy_common.Buy -> "buy"
                        | Dio_strategies.Strategy_common.Sell -> "sell")
                     ~price:event.avg_price
                     ~qty:event.filled_qty
                     ~cl_ord_id:event.cl_ord_id
                     ();
                 if grid_event
                 then
                   route_exec
                     ~kind:"cancelled"
                     ~now:now_exec
                     ~order_id:event.order_id
                     ~side:
                       (match side with
                        | Dio_strategies.Strategy_common.Buy -> "buy"
                        | Dio_strategies.Strategy_common.Sell -> "sell")
                     ~price:event.avg_price
                     ~qty:event.filled_qty
                     ~cl_ord_id:event.cl_ord_id
                     ~ref_call:(fun () ->
                       if event.filled_qty > 0.0 && event.avg_price > 0.0
                       then
                         Dio_strategies.Strategy_api.Strategy.handle_order_cancelled_with_fill
                           ~now:now_exec
                           ~event_ts:event.timestamp
                           asset_with_fees.symbol
                           event.order_id
                           side
                           ~filled_qty:event.filled_qty
                           ~avg_price:event.avg_price
                           event.cl_ord_id
                       else
                         Dio_strategies.Strategy_api.Strategy.handle_order_cancelled
                           ~now:now_exec
                           asset_with_fees.symbol
                           event.order_id
                           side
                           event.cl_ord_id)
                     ()
               | Types.Filled ->
                 should_execute_strategy := true;
                 (* The venue position snapshot trails the execution. Close the
                    reduce-only hold so this fill's cycle does not re-send the take-profit
                    it just filled; the next snapshot (strictly newer than this fill)
                    opens it and the position-driven cycle re-derives the close from the
                    venue book. *)
                 if event.market = Types.Perp && event.filled_qty > 0.0
                 then (
                   (match overlay_ctx with
                    | Some ctx ->
                      ctx.Dio_strategies.Strategy_cycle_engine.cg_perp_fill_at <- now_exec
                    | None -> ());
                   List.iter
                     (fun (ov : overlay_instance_rt) ->
                       ov.oir_ctx.Dio_strategies.Strategy_cycle_engine.cg_perp_fill_at
                       <- now_exec)
                     overlay_instances);
                 dispatch_generic_overlay_fill event;
                 (* The feed publishes fills to the oracle's ring directly. *)
                 let side =
                   match event.side with
                   | Types.Buy -> Dio_strategies.Strategy_common.Buy
                   | Types.Sell -> Dio_strategies.Strategy_common.Sell
                 in
                 if overlay_event
                 then (
                   (* The venue's own market label is authoritative for the fill event.
                      The registry supplies the logical carry kind; it must not decide
                      spot vs perp, or a lost/mis-bound id books a perp fill as spot. *)
                   let fill_market = Types.string_of_market event.market in
                   let fill_perp = event.market = Types.Perp in
                   record_overlay_fill ~now_exec ~market:event.market event;
                   (* Carry overlays are event-bound like the grid: dispatch the fill
                      through the compiled program in this event. A take-profit close then
                      re-places the replacement short immediately instead of waiting for
                      the next book tick or position snapshot. *)
                   match overlay_rt, overlay_ctx, !overlay_shadow with
                   | Some ort, Some octx, Some ns ->
                     (* Same market context the normal overlay pass publishes. Filling
                        only the asset/state left every ctx-driven fact (price, cycle,
                        bid/ask, accumulated override) at an older tick's value for an
                        event-bound fill. *)
                     octx.cg_asset <- Some overlay_asset;
                     octx.cg_symbol <- overlay_asset.symbol;
                     octx.cg_state <- overlay_state;
                     octx.cg_now <- now_exec;
                     octx.cg_cycle <- !cycle_count;
                     octx.cg_price <- event.avg_price;
                     octx.cg_bid <- event.avg_price;
                     octx.cg_ask <- event.avg_price;
                     octx.cg_overlay_accumulated <- -1.0;
                     drain_overlay_funding ();
                     refresh_carry_exit_fee ();
                     octx.cg_carry <- Option.map (fun r -> !r) overlay_carry;
                     octx.cg_carry_exit_fee_rate <- !carry_exit_fee_rate;
                     let fields =
                       [ "now", Dio_strategies.Strategy_expr.V_float now_exec
                       ; "order_id", Dio_strategies.Strategy_expr.V_string event.order_id
                       ; ( "side"
                         , Dio_strategies.Strategy_expr.V_string
                             (match event.side with
                              | Types.Buy -> "buy"
                              | Types.Sell -> "sell") )
                       ; "market", Dio_strategies.Strategy_expr.V_string fill_market
                       ; ( "is_perp"
                         , Dio_strategies.Strategy_expr.V_float
                             (if fill_perp then 1.0 else 0.0) )
                       ; ( "is_buy"
                         , Dio_strategies.Strategy_expr.V_float
                             (match event.side with
                              | Types.Buy -> 1.0
                              | Types.Sell -> 0.0) )
                       ; "price", Dio_strategies.Strategy_expr.V_float event.avg_price
                       ; "qty", Dio_strategies.Strategy_expr.V_float event.filled_qty
                       ]
                     in
                     Dio_strategies.Strategy_cycle_engine.with_lock octx (fun () ->
                       run_compiled_grid
                         octx
                         ort
                         ns
                         ~price:event.avg_price
                         ~now:now_exec
                         ~event:
                           (Dio_strategies.Strategy_runtime.make_event "filled" fields)
                         ~event_kind:"filled"
                         ~event_fields:fields)
                   | _ -> ());
                 if grid_event
                 then
                   Dio_strategies.Strategy_api.Strategy.record_exec_event
                     asset_with_fees.symbol
                     ~kind:"filled"
                     ~now:now_exec
                     ~order_id:event.order_id
                     ~side:
                       (match side with
                        | Dio_strategies.Strategy_common.Buy -> "buy"
                        | Dio_strategies.Strategy_common.Sell -> "sell")
                     ~price:event.avg_price
                     ~qty:event.filled_qty
                     ~cl_ord_id:event.cl_ord_id
                     ();
                 if grid_event
                 then
                   route_exec
                     ~kind:"filled"
                     ~now:now_exec
                     ~order_id:event.order_id
                     ~side:
                       (match side with
                        | Dio_strategies.Strategy_common.Buy -> "buy"
                        | Dio_strategies.Strategy_common.Sell -> "sell")
                     ~price:event.avg_price
                     ~qty:event.filled_qty
                     ~cl_ord_id:event.cl_ord_id
                     ~ref_call:(fun () ->
                       Dio_strategies.Strategy_api.Strategy.handle_order_filled
                         ~now:now_exec
                         ~event_ts:event.timestamp
                         asset_with_fees.symbol
                         event.order_id
                         side
                         ~fill_price:event.avg_price
                         ~fill_qty:event.filled_qty
                         event.cl_ord_id)
                     ()
               | Types.New | Types.PartiallyFilled ->
                 should_execute_strategy := true;
                 if event.order_status = Types.PartiallyFilled && overlay_event
                 then (
                   record_overlay_fill ~now_exec ~market:event.market event;
                   if event.market = Types.Perp && event.filled_qty > 0.0
                   then (
                     (match overlay_ctx with
                      | Some ctx ->
                        ctx.Dio_strategies.Strategy_cycle_engine.cg_perp_fill_at
                        <- now_exec
                      | None -> ());
                     List.iter
                       (fun (ov : overlay_instance_rt) ->
                         ov.oir_ctx.Dio_strategies.Strategy_cycle_engine.cg_perp_fill_at
                         <- now_exec)
                       overlay_instances));
                 (* Skip handle_order_acknowledged for in-place amendment confirmations
                    (Kraken exec_type=amended, status=new). The amendment lifecycle runs
                    through the supervisor's handle_order_amended callback on the REST
                    path; routing these here causes a dual-update race that corrupts
                    open_sell_orders tracking. *)
                 if event.is_amended
                 then (
                   Logging.debug_f
                     ~section
                     "AMENDED_WS_EVENT %s [%s] status=%s (updating strategy tracker)"
                     event.order_id
                     asset_with_fees.symbol
                     (match event.order_status with
                      | Types.New -> "New"
                      | Types.PartiallyFilled -> "PartiallyFilled"
                      | _ -> "Other");
                   match event.limit_price with
                   | Some price when price > 0.0 ->
                     let side =
                       match event.side with
                       | Types.Buy -> Dio_strategies.Strategy_common.Buy
                       | Types.Sell -> Dio_strategies.Strategy_common.Sell
                     in
                     if grid_event
                     then
                       Dio_strategies.Strategy_api.Strategy.record_exec_event
                         asset_with_fees.symbol
                         ~kind:"amended"
                         ~now:now_exec
                         ~order_id:event.order_id
                         ~new_order_id:event.order_id
                         ~side:
                           (match side with
                            | Dio_strategies.Strategy_common.Buy -> "buy"
                            | Dio_strategies.Strategy_common.Sell -> "sell")
                         ~price
                         ();
                     if grid_event
                     then
                       route_exec
                         ~kind:"amended"
                         ~now:now_exec
                         ~order_id:event.order_id
                         ~new_order_id:event.order_id
                         ~side:
                           (match side with
                            | Dio_strategies.Strategy_common.Buy -> "buy"
                            | Dio_strategies.Strategy_common.Sell -> "sell")
                         ~price
                         ~ref_call:(fun () ->
                           Dio_strategies.Strategy_api.Strategy.handle_order_amended
                             ~now:now_exec
                             asset_with_fees.symbol
                             event.order_id
                             event.order_id
                             side
                             price)
                         ()
                   | _ -> ())
                 else (
                   match event.limit_price with
                   | Some price when price > 0.0 ->
                     let side =
                       match event.side with
                       | Types.Buy -> Dio_strategies.Strategy_common.Buy
                       | Types.Sell -> Dio_strategies.Strategy_common.Sell
                     in
                     if grid_event
                     then
                       Dio_strategies.Strategy_api.Strategy.record_exec_event
                         asset_with_fees.symbol
                         ~kind:"acknowledged"
                         ~now:now_exec
                         ~order_id:event.order_id
                         ~side:
                           (match side with
                            | Dio_strategies.Strategy_common.Buy -> "buy"
                            | Dio_strategies.Strategy_common.Sell -> "sell")
                         ~price
                         ();
                     if grid_event
                     then
                       route_exec
                         ~kind:"acknowledged"
                         ~now:now_exec
                         ~order_id:event.order_id
                         ~side:
                           (match side with
                            | Dio_strategies.Strategy_common.Buy -> "buy"
                            | Dio_strategies.Strategy_common.Sell -> "sell")
                         ~price
                         ~ref_call:(fun () ->
                           Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
                             ~now:now_exec
                             asset_with_fees.symbol
                             event.order_id
                             side
                             price)
                         ()
                   | Some _ -> ()
                   | None -> ());
                 (* Partial fills are live orders: keep the order acknowledged/tracked and
                    book only the new cumulative-fill delta so inventory and P&L are
                    never delayed to the terminal event (which a cancel may never send). *)
                 if event.order_status = Types.PartiallyFilled
                    && event.filled_qty > 0.0
                    && event.avg_price > 0.0
                 then (
                   let side =
                     match event.side with
                     | Types.Buy -> Dio_strategies.Strategy_common.Buy
                     | Types.Sell -> Dio_strategies.Strategy_common.Sell
                   in
                   if grid_event
                   then
                     Dio_strategies.Strategy_api.Strategy.record_exec_event
                       asset_with_fees.symbol
                       ~kind:"partially_filled"
                       ~now:now_exec
                       ~order_id:event.order_id
                       ~side:
                         (match side with
                          | Dio_strategies.Strategy_common.Buy -> "buy"
                          | Dio_strategies.Strategy_common.Sell -> "sell")
                       ~price:event.avg_price
                       ~qty:event.filled_qty
                       ~cl_ord_id:event.cl_ord_id
                       ();
                   if grid_event
                   then
                     route_exec
                       ~kind:"partially_filled"
                       ~now:now_exec
                       ~order_id:event.order_id
                       ~side:
                         (match side with
                          | Dio_strategies.Strategy_common.Buy -> "buy"
                          | Dio_strategies.Strategy_common.Sell -> "sell")
                       ~price:event.avg_price
                       ~qty:event.filled_qty
                       ~cl_ord_id:event.cl_ord_id
                       ~ref_call:(fun () ->
                         Dio_strategies.Strategy_api.Strategy.handle_order_partially_filled
                           ~now:now_exec
                           ~event_ts:event.timestamp
                           asset_with_fees.symbol
                           event.order_id
                           side
                           ~fill_price:event.avg_price
                           ~cum_fill_qty:event.filled_qty
                           event.cl_ord_id)
                       ())
               | _ -> ())
        in
        if !event_count > 0
        then
          (* First exec batch received: open the startup gate for ALL exchanges *)
          if not !exec_ready
          then (
            exec_ready := true;
            exec_ready_cycle := !cycle_count;
            if is_grid_strategy
            then
              Dio_strategies.Strategy_api.Strategy.set_startup_replay_done
                asset_with_fees.symbol;
            Logging.debug_f
              ~section
              "[%s/%s] First exec event batch received, strategy now active"
              asset_with_fees.exchange
              asset_with_fees.symbol);
        exec_read_pos := new_pos;
        save_exec_position exec_key new_pos;
        exec_checked := true;
        startup_replay := false);
      let t3 = if latency_this_cycle then Monotonic_clock.now_ns () else 0 in
      (* GATE: the whole t2 -> t3 wall span. Lifecycle drain, carry lookup,
         gate/halt/reclaim checks, oracle apply and overlay setup sit between the
         top-of-book read and the strategy call with no stage of their own, so TOTAL
         exceeded the sum of its labelled segments by that amount (38us of a 50us median
         cycle for a busy grid). Recording the region closes the tiling
         t1->t2->t3->t3_strategy->t4. EVENTS stays the per-event average of this region,
         so the two answer different questions: GATE is "what did this cycle pay here",
         EVENTS is "what did one event cost". *)
      if latency_this_cycle && t3 > t2 then Latency_profiler.record_ns prof_gate (t3 - t2);
      let alloc_at_t3 =
        if latency_this_cycle then Monotonic_clock.minor_words () else 0
      in
      (* Per-event exec histogram writes are deferred until after [t4] so they are not
         charged to STRAT/CYCLE; with N events they would self-inflate the exec-heavy
         cycles that define the tail. *)
      (* [-1] means "no exec events this cycle" (sentinel, no option boxing). *)
      let exec_per_event_ns =
        if did_exec && latency_this_cycle && was_exec_ready && !event_count > 0
        then (
          let elapsed_ns = t3 - t2 in
          if !event_count > 1 then elapsed_ns / !event_count else elapsed_ns)
        else -1
      in
      (* Fallback gate for domains with no open orders: if no exec events arrived and the
         snapshot is ingested, open the gate so the strategy can place its initial order. *)
      if (not !exec_ready) && (not !exec_checked) && has_exec_fn ()
      then (
        let current_pos_now = get_exec_pos_fn () in
        if current_pos_now = !exec_read_pos
        then (
          exec_checked := true;
          (* No exec events and feed ready: fetch snapshot orders and inject them to
             restore strategy tracking state. *)
          (* Timestamp hoisted outside the per-order callback: one fewer gettimeofday
             syscall per open order. *)
          let now_inject = Unix.gettimeofday () in
          Ex.iter_open_orders_fast
            ~symbol:asset_with_fees.symbol
            (fun oid price _qty side_str userref_opt ->
               let order_side =
                 if side_str = "buy"
                 then Dio_strategies.Strategy_common.Buy
                 else Dio_strategies.Strategy_common.Sell
               in
               if is_grid_strategy
                  && Dio_strategies.Strategy_common.is_grid_order userref_opt
               then
                 route_exec
                   ~kind:"acknowledged"
                   ~now:now_inject
                   ~order_id:oid
                   ~side:
                     (match order_side with
                      | Dio_strategies.Strategy_common.Buy -> "buy"
                      | Dio_strategies.Strategy_common.Sell -> "sell")
                   ~price
                   ~ref_call:(fun () ->
                     Dio_strategies.Strategy_api.Strategy.handle_order_acknowledged
                       ~now:now_inject
                       asset_with_fees.symbol
                       oid
                       order_side
                       price)
                   ());
          exec_ready := true;
          exec_ready_cycle := !cycle_count;
          startup_replay := false;
          (* Mark startup replay complete to ungate profit calculation *)
          if is_grid_strategy
          then
            Dio_strategies.Strategy_api.Strategy.set_startup_replay_done
              asset_with_fees.symbol;
          Logging.debug_f
            ~section
            "[%s/%s] Snapshot done, injected open orders - strategy now active"
            asset_with_fees.exchange
            asset_with_fees.symbol));
      (* Execute strategy if new events have been consumed and feed is ready (event-driven
         gate) *)
      (* Equity market-hours gate: suppress strategy execution when the US equity market
         is closed. Otherwise the strategy amends against stale delayed data; the gateway
         rejects with error 354 (no market data) while in-memory state records the amend
         as successful, causing an infinite amend loop. *)
      let equity_market_closed =
        match asset_with_fees.exchange with
        | "ibkr" | "alpaca" ->
          let now_mh = Unix.gettimeofday () in
          (match !mh_cache with
           | Some (t, closed) when now_mh -. t < mh_cache_seconds -> closed
           | _ ->
             let closed =
               (asset_with_fees.exchange = "ibkr"
                && not (Ibkr.Market_hours.is_market_open ()))
               || (asset_with_fees.exchange = "alpaca"
                   && not (Alpaca.Market_hours.is_market_open ()))
             in
             mh_cache := Some (now_mh, closed);
             closed)
        | _ -> false
      in
      (* Capital-oracle decision application. Read every cycle (lock-free Atomic.get of an
         immutable snapshot) so a halted asset can re-activate as soon as the runtime
         publishes, not only on market events. Runs OUTSIDE the should_execute gate: an
         inactive asset never enters the execution block, so its re-activation must not
         depend on it. The lookup is cached per publish generation; [decision_for] is
         re-invoked only when a new pass is published. *)
      let oracle_decision =
        if !oracle_gen_cached <> Oracle_runtime.get_publish_generation ()
        then (
          oracle_gen_cached := Oracle_runtime.get_publish_generation ();
          oracle_decision_cached
          := Oracle_runtime.decision_for
               ~exchange:asset_with_fees.exchange
               ~symbol:asset_with_fees.symbol;
          (* A changed decision is an edge: run a pass now, not on the next book tick. *)
          should_execute_strategy := true;
          !oracle_decision_cached)
        else !oracle_decision_cached
      in
      (* A configured cap fails closed when valuation is unavailable;
         [exposure_breach_known] gates resting-order cancellation so missing valuation
         pauses buys without touching live orders. *)
      let exposure_high, exposure_breach_known =
        match exposure_limits, cached_grid_state with
        | Some limits, Some _ ->
          let snapshot = Exposure.current () in
          let price_ok = Float.is_finite !current_price && !current_price > 0.0 in
          let indices_ok =
            exposure_venue_idx >= 0
            && exposure_venue_idx < Array.length snapshot.venue_values
            && exposure_asset_idx >= 0
            && exposure_asset_idx < Array.length snapshot.asset_quantities
            && exposure_asset_idx < Array.length snapshot.venue_asset_quantities
          in
          if (not price_ok) || not indices_ok
          then true, false
          else (
            let total_qty = snapshot.asset_quantities.(exposure_asset_idx) in
            let venue_qty = snapshot.venue_asset_quantities.(exposure_asset_idx) in
            let venue_value = snapshot.venue_values.(exposure_venue_idx) in
            let venue_position_value = venue_qty *. !current_price in
            let portfolio_position_value = total_qty *. !current_price in
            let breached =
              Exposure.breached
                ~previously_breached:!exposure_high_prev
                ~venue_position_value
                ~portfolio_position_value
                ~portfolio_value:snapshot.portfolio_value
                ~venue_value
                ~limits:exposure_limits
            in
            let valuation_known =
              (match limits.Dio_strategies.Strategy_common.portfolio_pct with
               | None -> true
               | Some _ ->
                 Float.is_finite snapshot.portfolio_value
                 && snapshot.portfolio_value > 0.0
                 && Float.is_finite portfolio_position_value)
              &&
              match limits.Dio_strategies.Strategy_common.venue_pct with
              | None -> true
              | Some _ ->
                Float.is_finite venue_value
                && venue_value > 0.0
                && Float.is_finite venue_position_value
            in
            breached, breached && valuation_known)
        | _ -> false, false
      in
      (match cached_grid_state with
       | Some st ->
         st.exposure_high <- exposure_high;
         st.exposure_breach_known <- exposure_breach_known
       | None -> ());
      if exposure_high <> !exposure_high_prev
      then (
        exposure_high_prev := exposure_high;
        incr intent_gen;
        match cached_grid_state with
        | Some _ ->
          let snapshot = Exposure.current () in
          let price =
            if Float.is_finite !current_price && !current_price > 0.0
            then !current_price
            else 0.0
          in
          let total_qty =
            if exposure_asset_idx >= 0
               && exposure_asset_idx < Array.length snapshot.asset_quantities
            then snapshot.asset_quantities.(exposure_asset_idx)
            else 0.0
          in
          let venue_qty =
            if exposure_asset_idx >= 0
               && exposure_asset_idx < Array.length snapshot.venue_asset_quantities
            then snapshot.venue_asset_quantities.(exposure_asset_idx)
            else 0.0
          in
          let venue_value =
            if exposure_venue_idx >= 0
               && exposure_venue_idx < Array.length snapshot.venue_values
            then snapshot.venue_values.(exposure_venue_idx)
            else 0.0
          in
          let portfolio_pct, venue_pct =
            Exposure.ratios
              ~venue_position_value:(venue_qty *. price)
              ~portfolio_position_value:(total_qty *. price)
              ~portfolio_value:snapshot.portfolio_value
              ~venue_value
          in
          let portfolio_limit, venue_limit =
            match exposure_limits with
            | Some limits ->
              ( Option.value limits.portfolio_pct ~default:nan
              , Option.value limits.venue_pct ~default:nan )
            | None -> nan, nan
          in
          if exposure_high
          then
            Logging.info_f
              ~section
              "[%s/%s] Max exposure reached: %.2f%% of portfolio (limit %.2f%%), %.2f%% \
               of venue (limit %.2f%%); new buys paused"
              asset_with_fees.exchange
              asset_with_fees.symbol
              portfolio_pct
              portfolio_limit
              venue_pct
              venue_limit
          else
            Logging.info_f
              ~section
              "[%s/%s] Max exposure cleared: %.2f%% of portfolio, %.2f%% of venue; \
               resuming buys"
              asset_with_fees.exchange
              asset_with_fees.symbol
              portfolio_pct
              venue_pct
        | None -> ());
      (* A decision whose pool shrank after the pass must not transition the pause latch.
         The local affordability check and the venue's funds check still gate the order,
         so a stale active can only cause a rejected attempt. *)
      let capital_fresh =
        match oracle_decision with
        | Some d ->
          if d.capital_gen
             = Dio_exchange.Capital_reservation.generation ~exchange:d.exchange
          then true
          else (
            let now = Dio_exchange.Capital_reservation.get_total ~exchange:d.exchange in
            Oracle_runtime.capital_fresh ~reserved_now:now d)
        | None -> true
      in
      if not capital_fresh then Oracle_runtime.request_pass ();
      let oracle_halted =
        match oracle_decision with
        | Some d when d.cancel_resting_buys -> true
        | Some d when not d.active ->
          (* Allocation-free scan: [iter_open_orders_fast] yields primitives, no
             [Types.open_order] record per order per idle cycle. *)
          let has_open_buy = ref false in
          Ex.iter_open_orders_fast
            ~symbol:asset_with_fees.symbol
            (fun _oid _price qty side_str userref ->
               if qty > 0.0
                  && side_str = "buy"
                  && Dio_strategies.Strategy_common.is_grid_order userref
               then has_open_buy := true);
          not !has_open_buy
        | None ->
          (* If a decision was previously published and now disappeared (skipped/
             removed task), fail closed on buys instead of treating absence as active. *)
          !oracle_gate_open
        | Some _ -> false
      in
      (match oracle_decision, !grid_strategy_asset_ref with
       | Some d, None ->
         (* Materialize the grid strategy on the FIRST oracle decision, ACTIVE or
            INACTIVE. A halted asset must still run its sell leg (adopt resting inventory,
            track fills/cancels, place inventory sells); buys are withheld by
            [oracle_halted] inside execute_strategy, not by skipping execution. An
            INACTIVE decision may carry a zero/placeholder buy size, so fall back to the
            configured qty. *)
         let qty_str =
           if d.buy_qty > 0.0
           then Printf.sprintf "%.8g" d.buy_qty
           else
             (* ["min"] must never be materialized as a string: the grid needs a number.
                Resolve it at the current touch (base floor when no price is known yet). *)
             Printf.sprintf
               "%.8g"
               (Dio_strategies.Strategy_api.resolve_config_qty
                  asset_with_fees.qty
                  ~exchange:asset_with_fees.exchange
                  ~symbol:asset_with_fees.symbol
                  ~price:!current_price)
         in
         let st = Dio_strategies.Strategy_api.get_strategy_state asset_with_fees.symbol in
         grid_strategy_asset_ref
         := Some (grid_asset_of ~qty:qty_str ~grid_interval:d.grid_interval ());
         (try st.grid_qty <- float_of_string qty_str with
          | Failure _ -> ());
         (* Re-check any resting buy against the decision's spacing: it amends DOWN only
            when the resting price violates a ladder constraint (inside a sell's 2*gi
            restricted zone); an order within one grid interval of market is left to trail
            up. Armed only by an ACTIVE decision; under halt the buy leg places/re-anchors
            nothing. *)
         if d.active then st.force_buy_reanchor <- true;
         should_execute_strategy := true;
         incr intent_gen;
         Logging.debug_f
           ~section
           "[%s/%s] Capital oracle decision materialized (%s): qty %s gi %.4f%% (D_surv \
            %.1f%%)"
           asset_with_fees.exchange
           asset_with_fees.symbol
           (if d.active then "ACTIVE" else "INACTIVE")
           qty_str
           d.grid_interval
           (d.d_surv *. 100.0)
       | Some d, Some asset when d.active ->
         (* The oracle re-derives qty from the live pool every pass, so successive passes
            publish micro-different values (e.g. QQQ 0.03877239 -> 0.03877509). Exact
            string comparison would trip [qty_changed] every pass, forcing a buy re-anchor
            and an Alpaca amend (cancel+create) loop. Judge numerically with a 0.1%
            relative deadband so only a material re-size re-anchors. *)
         let qty_changed =
           let current_qty =
             try float_of_string asset.qty with
             | Failure _ -> 0.0
           in
           abs_float (d.buy_qty -. current_qty) > max (current_qty *. 0.001) 1e-9
         in
         let gi_changed = abs_float (d.grid_interval -. asset.grid_interval) > 1e-12 in
         if qty_changed || gi_changed
         then (
           let qty_str = Printf.sprintf "%.8g" d.buy_qty in
           let new_asset =
             { asset with qty = qty_str; grid_interval = d.grid_interval }
           in
           grid_strategy_asset_ref := Some new_asset;
           let st = Dio_strategies.Strategy_api.get_strategy_state asset.symbol in
           (try st.grid_qty <- float_of_string qty_str with
            | Failure _ -> ());
           (* A qty-only change is adopted without forcing a buy re-anchor: the grid's
              qty-mismatch amend (Alpaca) fixes size at the same price (buys only trail
              up), and other venues take the new size on the next placement. Forcing a
              price re-anchor on qty drift caused grid/oracle cancel+create churn. Only a
              grid-interval change re-checks the resting buy; the amend-down itself stays
              gated on a sell-spacing violation. *)
           if gi_changed then st.force_buy_reanchor <- true;
           should_execute_strategy := true;
           incr intent_gen;
           Logging.debug_f
             ~section
             "[%s/%s] Capital oracle updated sizing: qty %.8g gi %.4f%% (D_surv %.1f%%)"
             asset.exchange
             asset.symbol
             d.buy_qty
             d.grid_interval
             (d.d_surv *. 100.0))
       | _ -> ());
      (* Log only on active<->inactive transitions, not every cycle. A stale decision
         cannot transition the latch: its pool is already out of date. *)
      if capital_fresh && oracle_halted <> !oracle_halted_prev
      then (
        oracle_halted_prev := oracle_halted;
        (* Halt means cancel resting buys, reactivation means place: both need a pass, and
           neither arrives as a book tick. *)
        incr intent_gen;
        match oracle_decision with
        | Some d when d.active ->
          Logging.info_f
            ~section
            "[%s/%s] Capital oracle re-activated (qty %.8g gi %.4f%%); resuming orders"
            asset_with_fees.exchange
            asset_with_fees.symbol
            d.buy_qty
            d.grid_interval;
          if is_grid_strategy
          then (
            let st =
              Dio_strategies.Strategy_api.get_strategy_state asset_with_fees.symbol
            in
            st.capital_low <- false;
            st.capital_low_logged <- false;
            st.capital_low_at_balance <- 0.0;
            (* A reactivation is actionable now: let the decision bypass its placement
               cooldowns, as it does for a balance recovery. *)
            st.resuming_after_balance_flag <- true;
            (* The compiled guard runs before the pass and reads the *previous* cycle's
               facts. Its sticky [buy_capital_low] mirror routes the next pass into the
               latch branch even though capital was just restored, so the reactivation
               would wait a full pass (and, on a quiet feed, the next book tick) before a
               buy could go out. Clear the mirror and force a pass on this cycle. *)
            (match config_grid with
             | Some (_, rt, _) ->
               Dio_strategies.Strategy_runtime.set_platform_bool
                 rt
                 Dio_strategies.Strategy_fact_slots.buy_capital_low
                 false
             | None -> ());
            should_execute_strategy := true)
        | Some d ->
          (* Why the grid's buy pool emptied is otherwise invisible: the venue can still
             show quote while the senior overlay reservations have claimed all of it
             (unified collateral). Record both sides on the transition. *)
          let venue_quote =
            try Ex.get_tradeable_balance ~asset:quote_currency with
            | _ -> nan
          in
          let quote_reserved =
            match
              Dio_exchange.Exchange_intf.Registry.get_capital_reservation
                asset_with_fees.exchange
            with
            | Some (module Cr : Dio_exchange.Exchange_intf.Capital_reservation.S) ->
              (try Cr.get_total () with
               | _ -> 0.0)
            | None -> 0.0
          in
          Logging.warn_f
            ~section
            "[%s/%s] Capital oracle INACTIVE: %s (D_surv %.1f%%, qty %.8g, gi %.4f%%; \
             venue quote %.2f, reserved by overlays %.2f); new orders suspended, fills \
             still tracked"
            asset_with_fees.exchange
            asset_with_fees.symbol
            (if d.reason = "" then "capital reallocated" else d.reason)
            (d.d_surv *. 100.0)
            d.buy_qty
            d.grid_interval
            venue_quote
            quote_reserved
        | None ->
          Logging.info_f
            ~section
            "[%s/%s] No capital-oracle decision; sizing falls back to Fear & Greed alone \
             (orders withheld if no live F&G reading exists)"
            asset_with_fees.exchange
            asset_with_fees.symbol);
      let alloc_at_reclaim =
        if latency_this_cycle then Monotonic_clock.minor_words () else alloc_at_t3
      in
      (* Priority reclamation: an INACTIVE-with-reclaim decision asks this domain to
         cancel its resting buys so committed capital returns to the account pool for a
         higher-priority asset. Runs OUTSIDE the execution gate: a halted asset must still
         release capital. The cancel is pushed through the grid's order buffer into the
         supervisor pipeline (supervisor_orders dispatch_cancel -> Order_executor ->
         dashboard/order tracking), guarded like the grid's own excess-buy cancel
         (single-writer domain, mid-amendment buys skipped because Hyperliquid rejects
         canceling an order being amended). SELF-HEALING: the cancel is latched, not
         re-issued every cycle, but retried while the decision persists and eligible buys
         remain; the latch re-arms when the store shows no eligible buy or the decision
         stops being a reclaim. Without the retry, a single failed cancel leaves the asset
         paused permanently. Wakes the oracle ([request_pass]) so released capital is
         recognized even if the exchange WS cancel event is missed. *)
      let oracle_wants_cancel =
        match oracle_decision with
        | Some d -> d.cancel_resting_buys
        | None -> false
      in
      let exposure_cancel = exposure_high && exposure_breach_known in
      let cancel_resting_buys = exposure_cancel || oracle_wants_cancel in
      if cancel_resting_buys
      then (
        let now = Unix.gettimeofday () in
        (* Eligible = cancellable resting buys (not mid-amendment). [any_buy]
           distinguishes "store clean" from "only buys stuck mid-amendment": a mid-amend
           buy cannot be cancelled and is expected to resolve into a cancellable
           replacement. *)
         let eligible = ref 0 in
         let any_buy = ref false in
         (* Allocation-free: primitives only, no [Types.open_order] record. *)
         Ex.iter_open_orders_fast
           ~symbol:asset_with_fees.symbol
           (fun oid _price qty side_str userref ->
              if qty > 0.0
                 && side_str = "buy"
                 && Dio_strategies.Strategy_common.is_grid_order userref
              then (
                any_buy := true;
                if not
                     (Dio_strategies.Strategy_common.InFlightAmendments.is_in_flight oid)
                then incr eligible));
         (match
            Dio_strategies.Strategy_api.reclaim_step
              ~now
              ~retry_seconds:reclaim_retry_seconds
              ~issued:!reclaim_cancel_issued
              ~issued_at:!reclaim_cancel_at
              ~eligible:!eligible
              ~any_buy:!any_buy
          with
          | Dio_strategies.Strategy_api.Reclaim_rearm ->
            (* No buy remains: the cancel(s) landed or were never needed. Re-arm the latch
               so a later reclaim re-triggers cleanly, and wake the oracle so it re-sizes
               with the released capital. *)
            reclaim_cancel_issued := false;
            reclaim_cancel_at := 0.0;
            if oracle_wants_cancel then Oracle_runtime.request_pass ()
          | Dio_strategies.Strategy_api.Reclaim_cancel _ ->
            let n = ref 0 in
            Ex.iter_open_orders_fast
              ~symbol:asset_with_fees.symbol
              (fun oid _price qty side_str userref ->
                 if qty > 0.0
                    && side_str = "buy"
                    && Dio_strategies.Strategy_common.is_grid_order userref
                    && not
                         (Dio_strategies.Strategy_common.InFlightAmendments.is_in_flight
                            oid)
                 then (
                   let cancel =
                     Dio_strategies.Strategy_api.create_cancel_order
                       oid
                       asset_with_fees.symbol
                       Dio_strategies.Strategy_common.Ladder
                       asset_with_fees.exchange
                   in
                   ignore (Dio_strategies.Strategy_api.push_order ~now cancel);
                   incr n));
            reclaim_cancel_issued := true;
            reclaim_cancel_at := now;
            (* Wake the capital oracle so it re-sizes as soon as the release lands; the
               reclaim cycle does not depend on the exchange WS cancel event. *)
            if oracle_wants_cancel then Oracle_runtime.request_pass ();
            Logging.warn_f
              ~section
              "[%s/%s] Canceling %d resting buy(s): %s"
              asset_with_fees.exchange
              asset_with_fees.symbol
              !n
              (if exposure_cancel
               then "max exposure cap breached; hard cap freezes new buy exposure"
               else "capital oracle cascade for a higher-priority strategy")
          | Dio_strategies.Strategy_api.Reclaim_deferred -> ()))
      else (
        reclaim_cancel_issued := false;
        reclaim_cancel_at := 0.0);
      (* Oracle startup gate. Opens once, monotonically, on the first capital-oracle
         decision for this asset (ACTIVE or INACTIVE; an INACTIVE decision halts new
         orders through oracle_halted above). There is no F&G or config fallback sizing
         path: with no decision the execute flag stays cleared, the domain falls through
         to the per-symbol wakeup wait, and a one-shot warning fires once the grace period
         elapses. *)
      if not !oracle_gate_open
      then (
        (* Gate opens ONLY on a capital-oracle decision; no F&G/config fallback sizing
           exists. Until a decision arrives the strategy places nothing. One-shot warnings
           distinguish: cold start (first history refresh running), analysis failed (pass
           finished with no decision), startup elapsed (no pass completed), unmodeled (no
           capital-survival adapter). *)
        match oracle_decision with
        | Some d ->
          oracle_gate_open := true;
          should_execute_strategy := true;
          incr intent_gen;
          Logging.debug_f
            ~section
            "[%s/%s] Capital oracle first decision received (%s, qty %.8g gi %.4f%%, \
             D_surv %.1f%%); grid gate open"
            asset_with_fees.exchange
            asset_with_fees.symbol
            (if d.active then "ACTIVE" else "INACTIVE")
            d.buy_qty
            d.grid_interval
            (d.d_surv *. 100.0)
        | None ->
          should_execute_strategy := false;
          let startup_window_elapsed =
            Oracle_runtime.first_pass_attempt_done ()
            || Unix.gettimeofday () >= !oracle_gate_deadline
          in
          if startup_window_elapsed && not !no_signal_warned
          then (
            no_signal_warned := true;
            if not oracle_tracks_asset
            then
              Logging.info_f
                ~section
                "[%s/%s] Asset not modeled by the capital oracle; orders withheld"
                asset_with_fees.exchange
                asset_with_fees.symbol
            else (
              match Oracle_runtime.materialized () with
              | None ->
                Logging.warn_f
                  ~section
                  "[%s/%s] Capital-oracle first history refresh still in progress; \
                   orders withheld (no fallback sizing exists)"
                  asset_with_fees.exchange
                  asset_with_fees.symbol
              | Some _ when Oracle_runtime.first_pass_attempt_done () ->
                Logging.warn_f
                  ~section
                  "[%s/%s] Capital-oracle produced no decision for this asset (analysis \
                   failed); orders withheld"
                  asset_with_fees.exchange
                  asset_with_fees.symbol
              | Some _ ->
                Logging.warn_f
                  ~section
                  "[%s/%s] Capital-oracle never completed a pass; orders withheld"
                  asset_with_fees.exchange
                  asset_with_fees.symbol)))
      else ();
      (* The oracle halt gates only BUY placement (the [~oracle_halted] flag to
         execute_strategy); the SELL leg still runs. A sell is the capital- recovery path
         (needs inventory, not quote), so the sell for a just-filled buy is placed even
         under halt; otherwise the last fill's inventory stays unreclaimable. *)
      let now_loop = Unix.gettimeofday () in
      (* Capital recovery is the edge that most needs acting on immediately: the strategy
         clears the latch itself, but only a pass can place against the cleared balance.
         Watching the flag (rather than the clearing site) catches every clearer. *)
      (match cached_grid_state with
       | Some s ->
         let low = s.Dio_strategies.Strategy_state.capital_low in
         if low <> !prev_capital_low
         then (
           prev_capital_low := low;
           if not low then incr intent_gen)
       | None -> ());
      (* Feed the shared valuation service from the balance edge, not a timer. Every
         domain reports, including uncapped ones: one venue's fill moves the shared
         portfolio denominator. *)
      if Exposure.enabled ()
      then (
        let base = base_balance_fn () in
        let quote = quote_balance_fn () in
        let changed a b = not (a = b || (Float.is_nan a && Float.is_nan b)) in
        if changed base !exposure_last_base || changed quote !exposure_last_quote
        then (
          exposure_last_base := base;
          exposure_last_quote := quote;
          Exposure.notify ()));
      (* A changed open-order set means an order was added, amended, or vanished at the
         venue. The vanish case is what matters here: a cancelled/expired rung has no book
         tick of its own, so without this intent the restore waits for unrelated market
         data. The generation is monotonic per symbol; -1 means the venue exposes no
         signal and the snapshot is treated as changed on every call. *)
      (let orders_gen = Ex.get_open_orders_generation ~symbol:asset_with_fees.symbol in
       if orders_gen >= 0 && orders_gen <> !last_open_orders_gen
       then (
         last_open_orders_gen := orders_gen;
         incr intent_gen));
      let tradable =
        Float.is_finite !current_price
        && !current_price > 0.0
        && not equity_market_closed
      in
      (* A wake at or past the armed deadline is a timer edge and must run a pass; a plain
         producer wake still needs book/exec/intent work. Skip an untradable price: the
         pass would act on a NaN quote. *)
      if tradable && (not (Float.is_nan !next_wake_at)) && now_loop >= !next_wake_at
      then (
        next_wake_at := nan;
        should_execute_strategy := true);
      (* Coalesce intents only while the cycle already has book/exec work. An idle domain
         must act on the edge: a suppressed intent parks on [wait_since] with no deadline
         and waits for an unrelated tick. *)
      let busy_this_cycle = did_ob || did_exec in
      let intent_due =
        (not !should_execute_strategy)
        && !intent_gen <> !intent_ran
        && ((not busy_this_cycle) || now_loop -. !last_intent_tick >= intent_tick_s)
        && tradable
      in
      if intent_due
      then (
        last_intent_tick := now_loop;
        should_execute_strategy := true);
      (* Last resort, not the reaction path: with no book tick and no intent for five
         minutes, still run one pass so a wedged feed cannot leave the sell leg unmanned
         forever. *)
      let quiet_safety_s = 300.0 in
      let quiet_market_tick =
        (not !should_execute_strategy)
        && now_loop -. !last_book_at >= quiet_safety_s
        && now_loop -. !last_intent_tick >= 1.0
        && tradable
      in
      if quiet_market_tick
      then (
        last_intent_tick := now_loop;
        should_execute_strategy := true);
      let should_execute =
        !exec_ready
        && !should_execute_strategy
        && has_exec_fn ()
        && (not equity_market_closed)
        && !oracle_gate_open
      in
      (* This pass consumes every intent raised so far. An edge raised later in this cycle
         (the strategy clearing its own latch, the oracle republishing) leaves the
         generations unequal and schedules the follow-up pass. *)
      if should_execute then intent_ran := !intent_gen;
      (* Overlay cycle: independent of the grid's oracle gate. Triggered by a perp
         top-of-book change, a position/margin snapshot, a funding change, or a normal
         grid cycle. There is no timer. *)
      (* Overlays are event-driven by the domain loop itself: every wakeup is an exchange,
         balance, fill, or oracle event. Run the overlay on each one; its actions are
         idempotent (order replacement no-ops when the resting order already matches). *)
      (* Overlay work is strategy work, not prep: the carry controller aggregates
         inventory, re-derives the shared reserve and runs its own interpreter here. Time
         it so PREP stops absorbing it and STRATEGY is charged for it. Only domains that
         host an overlay (or an overlay instance) read the clock, so a plain grid domain's
         PREP measurement is unchanged. *)
      let t_overlay =
        if latency_this_cycle && has_overlay_work then Monotonic_clock.now_ns () else 0
      in
      let alloc_at_overlay_start =
        if latency_this_cycle then Monotonic_clock.minor_words () else alloc_at_reclaim
      in
      (match overlay_ctx, overlay_rt, overlay_controller with
       | Some ctx, Some ort, Some controller ->
         let now_ov = Unix.gettimeofday () in
         let inventory =
           match overlay_inventory_caches with
           | Some caches -> Overlay_inventory.aggregate_cached controller ~caches
           | None -> Overlay_inventory.aggregate controller
         in
         ctx.cg_asset <- Some overlay_asset;
         ctx.cg_state <- overlay_state;
         ctx.cg_symbol <- asset_with_fees.symbol;
         ctx.cg_price <- !current_price;
         ctx.cg_bid <- !tob_bid;
         ctx.cg_ask <- !tob_ask;
         (* Cached closures: the plain accessor rescans every symbol's resting buys on
            each call, which is O(symbols x open orders) inside the cycle. *)
         ctx.cg_abal
         <- (try base_balance_fn () with
             | _ -> nan);
         ctx.cg_qbal
         <- available_quote
              (try quote_balance_fn () with
               | _ -> nan);
         ctx.cg_now <- now_ov;
         ctx.cg_cycle <- !cycle_count;
         ctx.cg_quote_stale <- false;
         ctx.cg_oracle_halted <- false;
         ctx.cg_base_age <- None;
         ctx.cg_balance_frame_at <- None;
         ctx.cg_gen <- 0;
         ctx.cg_profile <- false;
         ctx.cg_overlay_accumulated <- inventory.total;
         ctx.cg_overlay_has_spot_leg <- inventory.has_spot_leg;
         ctx.cg_overlay_spot_symbol <- inventory.spot_symbol;
         let pbool key =
           match Dio_strategies.Strategy_runtime.get_platform ort key with
           | Dio_strategies.Strategy_expr.V_bool b -> b
           | _ -> false
         in
         let pfloat key =
           match Dio_strategies.Strategy_runtime.get_platform ort key with
           | Dio_strategies.Strategy_expr.V_float f -> f
           | _ -> nan
         in
         let sfloat key =
           match Dio_strategies.Strategy_runtime.get_state ort key with
           | Dio_strategies.Strategy_expr.V_float f -> f
           | _ -> nan
         in
         let sint key =
           match Dio_strategies.Strategy_runtime.get_state ort key with
           | Dio_strategies.Strategy_expr.V_int i -> i
           (* Counters incremented in the strategy go through the float path. *)
           | Dio_strategies.Strategy_expr.V_float f -> int_of_float f
           | _ -> 0
         in
         let p = controller.oc_params in
         let venue_leverage = overlay_venue_leverage controller in
         let ladder_ratio = sfloat "ladder_ratio" in
         let ladder_rungs = max 0 (sint "ladder_rungs") in
         let ladder_index = max 0 (sint "add_index") in
         let remaining_rungs = max 0 (ladder_rungs - ladder_index) in
         let add_growth = sfloat "ladder_growth" in
         let add_carry = sfloat "add_carry" in
         let max_trail_pct =
           if venue_leverage > 0.0
           then
             (* Full path from the reconstructed anchor to the terminal rung. *)
             float_of_int ladder_rungs
             *. (p.add_threshold_pct /. 100.0)
             /. venue_leverage
             *. 100.0
           else 0.0
         in
         let max_ratio =
           if Float.is_finite p.max_ratio_pct then p.max_ratio_pct /. 100.0 else 0.0
         in
         let anchor = sfloat "anchor" in
         let next_add = sfloat "next_add" in
         let max_qty = max_ratio *. inventory.total in
         let target_leg =
           match
             Overlay_reserve.pos_leg
               ~exchange:controller.oc_hedge_exchange
               ~coin:overlay_coin
           with
           | Some t -> t
           | None ->
             { Overlay_reserve.qty = 0.0; entry = 0.0; mark = 0.0; maintenance = 0.0 }
         in
         let acct_margin_used =
           match
             Dio_exchange.Market_context.get_margin ~exchange:controller.oc_hedge_exchange
           with
           | Some m -> m.margin_used
           | None -> nan
         in
         let pos =
           Dio_exchange.Market_context.get_position
             ~exchange:controller.oc_hedge_exchange
             ~coin:overlay_coin
         in
         let pos_margin_used =
           match pos with
           | Some s -> s.margin_used
           | None -> nan
         in
         let leverage =
           match pos with
           | Some s -> Option.value s.leverage ~default:venue_leverage
           | None -> venue_leverage
         in
         let p_top_guess =
           let scheduled =
             if Float.is_finite anchor && anchor > 0.0
             then anchor *. (1.0 +. (max_trail_pct /. 100.0))
             else if target_leg.mark > 0.0
             then target_leg.mark
             else target_leg.entry
           in
           if target_leg.mark > 0.0 && target_leg.mark > scheduled
           then target_leg.mark
           else scheduled
         in
         let stress_price =
           if p.min_liq_mult > 0.0 then p.min_liq_mult *. p_top_guess else p_top_guess
         in
         let share =
           match controller_reservation with
           | Some cr ->
             Aux_services.publish_controller
               cr
               ~target_qty:target_leg.qty
               ~target_entry:target_leg.entry
               ~target_mark:target_leg.mark
               ~maintenance:target_leg.maintenance
               ~max_qty
               ~leverage
               ~min_liq_mult:p.min_liq_mult
               ~anchor
               ~max_trail_pct
               ~next_add
               ~rungs:remaining_rungs
               ~add_growth
               ~p_top_guess
               ~stress_price
               ~position_margin:pos_margin_used
               ~account_margin:acct_margin_used
           | None -> 0.0
         in
         let share_changed =
           Float.is_finite !overlay_last_reserve_share
           && Float.abs (share -. !overlay_last_reserve_share) > 1e-6
         in
         ctx.cg_reserve_share <- share;
         drain_overlay_funding ();
         refresh_carry_exit_fee ();
         ctx.cg_carry <- Option.map (fun r -> !r) overlay_carry;
         ctx.cg_carry_exit_fee_rate <- !carry_exit_fee_rate;
         let t_ctl_prep =
           if latency_this_cycle && t_overlay > 0 then Monotonic_clock.now_ns () else 0
         in
         (match !overlay_shadow with
          | Some ns ->
            Dio_strategies.Strategy_cycle_engine.with_lock ctx (fun () ->
              run_compiled_grid
                ctx
                ort
                ns
                ~price:!current_price
                ~now:now_ov
                ~event:book_update_event
                ~event_kind:"book_update"
                ~event_fields:[])
          | None -> ());
         let t_ctl_strat =
           if latency_this_cycle && t_overlay > 0 then Monotonic_clock.now_ns () else 0
         in
         (match overlay_carry with
          | Some r ->
            Dio_strategies.Overlay_runtime.save_if_changed
              ~exchange:asset_with_fees.exchange
              ~symbol:asset_with_fees.symbol
              ort
              r
              ~now:now_ov
          | None -> ());
         (match overlay_state with
          | Some s when s.Dio_strategies.Strategy_state.persistence_dirty ->
            Dio_strategies.Strategy_api.Strategy.flush_persistence asset_with_fees.symbol
          | _ -> ());
         let valid = pbool "funding_valid" && pbool "perp_valid" in
         (* Only latch and wake after a valid cycle: an invalid feed stops the strategy's
            reserve step, so the share it would release is not applied. *)
         if valid
         then (
           if share_changed then Oracle_runtime.request_pass ();
           overlay_last_reserve_share := share);
         let strat_target = sfloat "target" in
         let target_changed =
           valid
           && (Float.is_nan !overlay_last_target
               || Float.abs (strat_target -. !overlay_last_target) > 1e-9)
         in
         if (not !overlay_seen) || valid <> !overlay_last_valid || target_changed
         then (
           overlay_seen := true;
           overlay_last_valid := valid;
           overlay_last_target := strat_target;
           let quote_reserved =
             match
               Dio_exchange.Exchange_intf.Registry.get_capital_reservation
                 asset_with_fees.exchange
             with
             | Some (module Cr : Dio_exchange.Exchange_intf.Capital_reservation.S) ->
               (try Cr.get_total () with
                | _ -> 0.0)
             | None -> 0.0
           in
           Logging.debug_f
             ~section
             "overlay %s: context_valid=%b funding_valid=%b perp_valid=%b \
              funding_apr=%.4f premium=%.6f mark=%.4f bid=%.4f ask=%.4f usdc_free=%.2f \
              quote_reserved=%.2f margin_ratio=%.3f target=%.8f short=%.8f \
              reserve_share=%.2f"
             asset_with_fees.symbol
             valid
             (pbool "funding_valid")
             (pbool "perp_valid")
             (pfloat "funding_apr")
             (pfloat "premium")
             (pfloat "mark")
             (pfloat "bid")
             (pfloat "ask")
             (pfloat "usdc_free")
             quote_reserved
             (pfloat "margin_ratio")
             (sfloat "target")
             (sfloat "short_qty")
             (sfloat "reserve_share"));
         if now_ov -. !overlay_diag_log_at >= 60.0
         then (
           overlay_diag_log_at := now_ov;
           (* Diagnostic only, once a minute: rebuild the requirement the reserve domain
              computed so the log keeps its full breakdown. *)
           let free = overlay_quote_free () in
           let spot_total =
             try Ex.get_total_balance ~asset:overlay_quote_asset with
             | _ -> nan
           in
           (* Each leg's resting-sell view is cached by the venue's open-orders
              generation. [overlay_inventory_caches] is aligned with [controller.oc_legs]. *)
           let leg_cache i =
             match overlay_inventory_caches with
             | Some c when i < Array.length c -> Some (Array.unsafe_get c i)
             | _ -> None
           in
           let sells_below max_price =
             let i = ref 0 in
             List.fold_left
               (fun acc (l : Config.overlay_leg) ->
                 let cache = leg_cache !i in
                 incr i;
                 if Config.is_hyperliquid l.ol_exchange
                 then
                   acc
                   +. Overlay_inventory.open_sell_proceeds_below
                        ?cache
                        ~exchange:l.ol_exchange
                        ~symbol:l.ol_symbol
                        ~max_price
                        ()
                 else acc)
               0.0
               controller.oc_legs
           in
           let sells_below2 price_a price_b =
             let i = ref 0 in
             List.fold_left
               (fun (a, b) (l : Config.overlay_leg) ->
                 let cache = leg_cache !i in
                 incr i;
                 if Config.is_hyperliquid l.ol_exchange
                 then (
                   let x, y =
                     Overlay_inventory.open_sell_proceeds_below2
                       ?cache
                       ~exchange:l.ol_exchange
                       ~symbol:l.ol_symbol
                       ~price_a
                       ~price_b
                       ()
                   in
                   a +. x, b +. y)
                 else a, b)
               (0.0, 0.0)
               controller.oc_legs
           in
           let sells_top, sells_stress = sells_below2 p_top_guess stress_price in
           let req =
             Aux_services.requirement_of_input
               ~sells_top
               ~sells_stress
               { Aux_services.target_qty = target_leg.qty
               ; target_entry = target_leg.entry
               ; target_mark = target_leg.mark
               ; maintenance = target_leg.maintenance
               ; max_qty
               ; leverage
               ; min_liq_mult = p.min_liq_mult
               ; anchor
               ; max_trail_pct
               ; next_add
               ; rungs = remaining_rungs
               ; add_growth
               ; p_top_guess
               ; stress_price
               ; position_margin = pos_margin_used
               ; account_margin = acct_margin_used
               ; quote_free = nan
               }
           in
           let pool =
             Overlay_reserve.pool_for
               ~exchange:controller.oc_hedge_exchange
               ~now:now_ov
               ~max_age:180.0
               ~margin_used:acct_margin_used
               ~free
           in
           let sells_all = sells_below Float.max_float in
           let ledger_total =
             match
               Dio_exchange.Exchange_intf.Registry.get_capital_reservation
                 controller.oc_hedge_exchange
             with
             | Some (module Cr : Dio_exchange.Exchange_intf.Capital_reservation.S) ->
               (try Cr.get_total () with
                | _ -> nan)
             | None -> 0.0
           in
           let reserve_net =
             if Float.is_finite pos_margin_used && Float.is_finite free
             then
               Float.min
                 free
                 (Float.max 0.0 (req.Overlay_reserve.rq_required -. pos_margin_used))
             else nan
           in
           Logging.info_f
             ~section
             "capdiag %s: short=%.6f max_qty=%.6f ratio=%.4f rung=%d/%d carry=%.6f \
              anchor=%.4f next_add=%.4f p_top=%.4f entry=%.4f entry_max=%.4f lev=%.2f \
              m=%.4f | IM_top=%.2f loss_top=%.2f MM_stress=%.2f loss_stress=%.2f | \
              sells_all=%.2f sells_top=%.2f sells_stress=%.2f | required=%.2f \
              pos_margin=%.2f acct_margin=%.2f free=%.2f spot_total=%.2f | ledger=%.2f \
              share=%.2f reserve_net=%.2f | pool n=%d gross=%.2f sells=%.2f margin=%.2f \
              required=%.2f own_net=%.2f reserve=%.2f"
             controller.oc_hedge_symbol
             req.Overlay_reserve.rq_short_qty
             req.Overlay_reserve.rq_max_qty
             ladder_ratio
             ladder_index
             ladder_rungs
             add_carry
             anchor
             next_add
             req.Overlay_reserve.rq_p_top
             req.Overlay_reserve.rq_entry
             req.Overlay_reserve.rq_entry_max
             req.Overlay_reserve.rq_leverage
             target_leg.maintenance
             req.Overlay_reserve.rq_im_top
             req.Overlay_reserve.rq_loss_top
             req.Overlay_reserve.rq_mm_stress
             req.Overlay_reserve.rq_loss_stress
             sells_all
             req.Overlay_reserve.rq_sells_top
             req.Overlay_reserve.rq_sells_stress
             req.Overlay_reserve.rq_required
             pos_margin_used
             acct_margin_used
             free
             spot_total
             ledger_total
             share
             reserve_net
             pool.pl_count
             pool.pl_gross
             pool.pl_sells
             pool.pl_margin
             pool.pl_required
             pool.pl_own_net
             pool.pl_reserve);
         (match controller_profs with
          | Some profs when t_ctl_prep > 0 ->
            let t_end = Monotonic_clock.now_ns () in
            (* The reserve/inventory work and persistence are preparation; the interpreter
               pass is charged to what woke the cycle: execution events, a book tick, or
               the strategy's own remaining work. *)
            let prep_ns = t_ctl_prep - t_overlay + (t_end - t_ctl_strat) in
            if prep_ns > 0 then Latency_profiler.record_ns profs.prof_prep prep_ns;
            let pass_prof =
              if !event_count > 0
              then profs.prof_exec
              else if did_ob
              then profs.prof_ob
              else profs.prof_strategy
            in
            let pass_ns = t_ctl_strat - t_ctl_prep in
            if pass_ns > 0 then Latency_profiler.record_ns pass_prof pass_ns;
            let cycle_ns = t_end - t_overlay in
            if cycle_ns > 0 then Latency_profiler.record_ns profs.prof_cycle cycle_ns
          | _ -> ())
       | _ -> ());
      (* Generic overlays run on their venue's position/margin changes. A resting entry is
         a live GTC limit and needs the book to reprice, so subscribe only while one
         exists; every other tick stays out of the interpreter. *)
      let instance_ns = ref 0 in
      List.iter
        (fun (ov : overlay_instance_rt) ->
          let now = Unix.gettimeofday () in
          (* A cutover instance is cheap enough to evaluate on every book event, and it
             must: the interpreter path rested until an entry existed because a pass cost
             ~100us, which also meant the first pass after an idle spell ran on cold code
             and caches. The compiled strategy decides for itself whether to act. *)
          (* The pass is driven by the instrument this instance trades. Riding the owner's
             book was wrong whenever the two differ: a perp hedge on a thin spot pair was
             re-evaluated at the spot book's rate. *)
          let pos = ov.oir_book_pos () in
          if pos <> ov.oir_book_pos_seen
          then (
            ov.oir_book_pos_seen <- pos;
            instance_ns
            := !instance_ns
               + run_overlay_cycles
                   ov
                   ~now
                   ~price:(overlay_mark ov)
                   ~events:book_update_events)
          else instance_ns := !instance_ns + overlay_venue_changed ov ~now)
        overlay_instances;
      (* Controller work stays on this domain's row. Every instance pass is charged to the
         instance's own row (its prep, event and cycle profilers), so [instance_ns] is
         removed from PREP below rather than counted on both rows. Only the unmeasured
         per-instance gate (entry check, timestamp, venue-change probe) stays in PREP. *)
      let overlay_ns =
        if t_overlay = 0 then 0 else Monotonic_clock.now_ns () - t_overlay - !instance_ns
      in
      (* PREP/STRATEGY boundary. [t3] ends the exec phase; the block below up to the
         strategy call (oracle apply, halt/reclaim, startup gate, balance reads, F&G
         re-evaluation) is PREP. [t3_strategy] is seeded here so idle cycles still report
         true prep cost. The [should_execute] branch below re-stamps it after the
         balance/F&G block, so STRAT is the strategy call alone plus the overlay span
         measured above. *)
      let alloc_at_overlay_end =
        ref
          (if latency_this_cycle
           then Monotonic_clock.minor_words ()
           else alloc_at_overlay_start)
      in
      let t3_strategy =
        ref (if latency_this_cycle then Monotonic_clock.now_ns () else t3)
      in
      let alloc_at_t3s = ref !alloc_at_overlay_end in
      (* Strategy-span end captured before the opt-in trace recorder runs, so enabling
         tracing (config strategy_trace) does not distort STRAT/TOTAL. *)
      let strat_end_ns = ref 0 in
      let alloc_strat_end = ref 0 in
      let cpu_strat_end = ref 0 in
      if should_execute
      then (
        should_execute_strategy := false;
        (* Single-pass open-order scan: counts by strategy and collects grid buy/sell
           lists, eliminating a second iter_open_orders plus orders_mutex acquisition
           inside the grid strategy. *)
        let iter_orders f = Ex.iter_open_orders_fast ~symbol:asset_with_fees.symbol f in
        (* Pass the iter_orders closure down directly, avoiding intermediate
           order-tracking list allocations (2-3ms STW pause) on the event path. *)
        (* Fast-path balance access without hashtable locks. Value and freshness are
           sampled as one pair: [get_balance_updated_at] moves exactly when the tradeable
           figure changes, so it works as a seqlock version. Reading the two atomics
           separately let a balance write land between them, pairing the old value with
           the new timestamp; the strategy adopted that as a fresh message and dropped the
           buy credit that should have funded the 1:1 sell. Retry on a version change. *)
        let asset_bal_val, base_updated_at =
          try
            sample_balance ~updated_at:base_balance_updated_at_fn ~balance:base_balance_fn
          with
          | _ -> nan, None
        in
        let quote_bal_val, quote_updated_at =
          try
            sample_balance
              ~updated_at:quote_balance_updated_at_fn
              ~balance:quote_balance_fn
          with
          | _ -> nan, None
        in
        (* Balance-snapshot staleness: a fresh quote balance is authoritative, so an
           under-funded buy is skipped; a stale snapshot may be wrong, so the grid
           attempts and lets the exchange decide. Unknown age (None) is treated as stale. *)
        let quote_balance_stale =
          match quote_updated_at with
          | Some ts -> Unix.gettimeofday () -. ts > stale_balance_age_seconds
          | None ->
            (match quote_balance_age_fn () with
             | Some age -> age > stale_balance_age_seconds
             | None -> true)
        in
        (* Trigger async Fear & Greed refresh on significant price movement *)
        if Float.is_finite !current_price && !current_price > 0.0
        then (
          let cp = !current_price in
          match !baseline_price with
          | None -> baseline_price := Some cp
          | Some base ->
            let diff_pct = abs_float ((cp -. base) /. base) *. 100.0 in
            if diff_pct >= cached_fng_check_threshold
            then (
              Logging.info_f
                ~section
                "[%s/%s] Price moved by %.2f%% from baseline $%.2f to $%.2f. Triggering \
                 dynamic Fear & Greed check."
                asset_with_fees.exchange
                asset_with_fees.symbol
                diff_pct
                base
                cp;
              baseline_price := Some cp;
              Fear_and_greed.force_fetch_async ()));
        (* Applies an updated Fear & Greed value if changed. A missing index (get_cached
           () = None) means no live signal: re-evaluation is skipped, never neutralized
           to 50. *)
        let current_fng_opt = Fear_and_greed.get_cached () in
        if current_fng_opt <> !last_known_fng
        then (
          last_known_fng := current_fng_opt;
          match current_fng_opt with
          | None -> ()
          | Some current_fng when not (is_crypto_exchange asset_with_fees.exchange) ->
            (* Equities are pure oracle: F&G never enters sizing. Log so the ignored
               signal is visible; last_known_fng bookkeeping still updates so a later
               change re-checks. *)
            Logging.debug_f
              ~section
              "[%s/%s] Fear & Greed updated to %.2f but ignored: equity asset sizes from \
               the capital oracle only (pure oracle)"
              asset_with_fees.exchange
              asset_with_fees.symbol
              current_fng
          | Some current_fng ->
            (* The capital oracle computes the crypto grid interval as a weighted blend of
               the F&G side, the per-asset range side, and the survival-constrained
               parameter. The decision is the sole sizing source; F&G does not size
               grid_interval. F&G still manages accumulation_buffer, which the oracle does
               not size. *)
            let update_accumulation_buffer () =
              let exch_id =
                Dio_exchange.Exchange_intf.Types.exchange_of_string
                  asset_with_fees.exchange
              in
              let is_accumulation_exch =
                match exch_id with
                | Hyperliquid | Ibkr | Lighter | Alpaca | Kraken -> true
                | Custom _ -> false
              in
              if is_accumulation_exch
              then (
                let ab_lo, ab_hi = asset_with_fees.accumulation_buffer in
                let new_ab =
                  Fear_and_greed.grid_value_for_fng
                    ~grid_interval:asset_with_fees.accumulation_buffer
                    ~fear_and_greed:current_fng
                in
                Logging.debug_f
                  ~section
                  "[%s/%s] Re-evaluated accumulation_buffer to %.4f (range %.4f-%.4f)"
                  asset_with_fees.exchange
                  asset_with_fees.symbol
                  new_ab
                  ab_lo
                  ab_hi;
                match !grid_strategy_asset_ref with
                | Some asset ->
                  let new_asset =
                    { asset with
                      Dio_strategies.Strategy_api.accumulation_buffer = new_ab
                    }
                  in
                  grid_strategy_asset_ref := Some new_asset
                | None -> ())
            in
            (match oracle_decision with
             | Some d when d.active ->
               (* Oracle owns sizing: log its published gi/qty/D_surv and touch only the
                  accumulation buffer. *)
               Logging.info_f
                 ~section
                 "[%s/%s] Fear & Greed updated to %.2f: oracle sizing gi %.4f%% · qty \
                  %.6g · D_surv %.1f%%"
                 asset_with_fees.exchange
                 asset_with_fees.symbol
                 current_fng
                 d.grid_interval
                 d.buy_qty
                 (d.d_surv *. 100.0);
               update_accumulation_buffer ()
             | Some _ ->
               (* Oracle decision exists but is INACTIVE: it owns sizing and orders are
                  withheld; no competing F&G value is applied. *)
               Logging.debug_f
                 ~section
                 "[%s/%s] F&G gi re-evaluation skipped: capital-oracle decision INACTIVE \
                  (orders withheld)"
                 asset_with_fees.exchange
                 asset_with_fees.symbol;
               update_accumulation_buffer ()
             | None ->
               (* No oracle decision yet: no config/F&G fallback sizing, so the strategy
                  places nothing. This only refreshes the F&G-resolved accumulation buffer
                  reference. *)
               Logging.debug_f
                 ~section
                 "[%s/%s] No capital-oracle decision yet; no fallback sizing (strategy \
                  stays quiet until the oracle publishes)"
                 asset_with_fees.exchange
                 asset_with_fees.symbol;
               update_accumulation_buffer ()));
        (* Wall-clock timestamp computed once per cycle for strategy use, eliminating
           gettimeofday syscalls inside the strategy. *)
        let now = Unix.gettimeofday () in
        (* Age of the same (value, timestamp) sample the strategy sees, so [cg_abal] and
           [cg_base_age] cannot disagree. *)
        let base_age =
          match base_updated_at with
          | Some ts -> Some (Float.max 0.0 (now -. ts))
          | None -> base_balance_age_fn ()
        in
        (* Actual balance-frame time. [base_updated_at] also moves on order-hold changes;
           [base_balance_age_fn] can reflect receive time (Alpaca), so take the older. *)
        let balance_frame_at =
          match base_balance_age_fn () with
          | Some age ->
            let frame = Float.max 0.0 (now -. age) in
            (match base_updated_at with
             | Some ts -> Float.min ts frame
             | None -> frame)
          | None -> 0.0
        in
        (* Activity tick so the dashboard reports executions/sec and last-execution time
           even with zero latency samples this window. *)
        Latency_profiler.tick_exec prof_strategy ~now;
        (* PREP/STRATEGY split: work above is charged to [prof_prep]; only the strategy
           call is STRAT. *)
        t3_strategy := if latency_this_cycle then Monotonic_clock.now_ns () else 0;
        alloc_at_t3s := if latency_this_cycle then Monotonic_clock.minor_words () else 0;
        (* Pre-execute domain-provided strategy knobs, recorded as replay inputs (the
           oracle sets these outside the strategy call; the strategy may clear them during
           execute, so the input value must be captured before execute runs). *)
        let trace_input_force_reanchor =
          match cached_grid_state with
          | Some s -> s.force_buy_reanchor
          | None -> false
        in
        let trace_input_capital_low =
          match cached_grid_state with
          | Some s -> s.capital_low
          | None -> false
        in
        let trace_input_exposure_high =
          match cached_grid_state with
          | Some s -> s.exposure_high
          | None -> false
        in
        (* Venue immediately-sellable base (Alpaca qty_available), distinct from the
           tradeable balance above; the strategy reads it via [get_available_balance_fast]
           and it must be recorded to replay the sell leg. *)
        let trace_input_venue_available =
          try Ex.get_available_balance_fast ~asset:asset_with_fees.symbol () with
          | _ -> nan
        in
        (* Snapshot the strategy state entering the FIRST traced cycle, so a replay seeds
           the exact state (earlier untraced startup cycles would otherwise be lost). *)
        (match trace_recorder, cached_grid_state with
         | Some r, Some st when !trace_cycles = 0 ->
           Dio_strategies.Strategy_event_recorder.record_state
             r
             (Strategy_replay.snapshot_entries st
              @ Strategy_replay.snapshot_collections st)
         | _ -> ());
        (match config_grid with
         | Some (ctx, rt, shadow) ->
           (* Config-driven grid (milestone 3): feed the engine context and run the
              strategy file's cycle. The handler calls the reference sub-functions, so
              behavior is identical by construction. The strategy-state mutex is held for
              the whole interpreter cycle (the fine actions do not lock). *)
           ctx.cg_asset <- !grid_strategy_asset_ref;
           ctx.cg_state <- cached_grid_state;
           ctx.cg_price <- !current_price;
           ctx.cg_bid <- !tob_bid;
           ctx.cg_ask <- !tob_ask;
           ctx.cg_abal <- asset_bal_val;
           ctx.cg_qbal <- available_quote quote_bal_val;
           ctx.cg_raw_qbal <- quote_bal_val;
           ctx.cg_now <- now;
           ctx.cg_cycle <- !cycle_count;
           ctx.cg_quote_stale <- quote_balance_stale;
           ctx.cg_oracle_halted <- oracle_halted;
           ctx.cg_base_age <- base_age;
           ctx.cg_balance_frame_at <- Some balance_frame_at;
           ctx.cg_gen <- Ex.get_open_orders_generation ~symbol:asset_with_fees.symbol;
           ctx.cg_iter <- iter_orders;
           ctx.cg_drain <- Ex.drain_open_order_changes;
           (* Per-cycle phase attribution: reset the scratch fields the fine actions
              accumulate into, and enable measurement only on sampled latency cycles (and
              only when fine instrumentation is on). *)
           let detail_profile = latency_this_cycle && profile_detail_enabled in
           (match cached_grid_state with
            | Some s ->
              Dio_strategies.Strategy_state.reset_phase_metrics
                ~profiling:detail_profile
                s
            | None -> ());
           ctx.cg_profile <- detail_profile;
           (* Collect the action sequence on sampled cycles, so the compiled command
              stream can be checked against what the interpreter actually ran. Collecting
              changes nothing but an allocation; the phases still run once. *)
           let grid_cutover =
             match shadow with
             | Some ns -> ns.ns_live
             | None -> false
           in
           if grid_cutover
           then (
             match shadow with
             | Some ns ->
               (* Charge the compiled pass to the same STRATEGY profiler the interpreter
                  fed, so the asset's latency row keeps reporting after cutover. *)
               run_compiled_grid
                 ~measure:latency_this_cycle
                 ~prof_strategy:(Some prof_strategy)
                 ~prof_bridge:(Some prof_native_bridge)
                 ~prof_run:(Some prof_native_run)
                 ~prof_actions:(Some prof_native_actions)
                 ctx
                 rt
                 ns
                 ~price:!current_price
                 ~now
                 ~event:book_update_event
                 ~event_kind:"book_update"
                 ~event_fields:[]
             | None -> ())
         | None ->
           (* A bound grid asset always has [config_grid]; this arm is unreachable for
              grid (an unbound asset is not [is_grid_strategy]). The reference grid entry
              point is retired (M3). *)
           ());
        (* A dropped user frame or a ghost buy leaves no terminal event. Ask the venue for
           a fresh balance/open-orders snapshot; the next cycle reconciles from it. *)
        (match cached_grid_state with
         | Some s when Dio_strategies.Strategy_api.take_resync_request ~state:s ->
           (try Ex.resync_market_state ~symbol:asset_with_fees.symbol () with
            | _ -> ())
         | _ -> ());
        strat_end_ns := if latency_this_cycle then Monotonic_clock.now_ns () else 0;
        alloc_strat_end
        := if latency_this_cycle then Monotonic_clock.minor_words () else 0;
        cpu_strat_end
        := if latency_this_cycle then Monotonic_clock.thread_cpu_ns () else 0;
        match trace_recorder with
        | Some r ->
          List.iter
            (fun (o : Types.open_order) ->
              let open Dio_strategies.Strategy_trace in
              Dio_strategies.Strategy_event_recorder.record_order_intent
                r
                { oi_symbol = asset_with_fees.symbol
                ; oi_side =
                    (match o.side with
                     | Types.Buy -> "buy"
                     | Types.Sell -> "sell")
                ; oi_qty = o.qty
                ; oi_price =
                    (match o.limit_price with
                     | Some p -> p
                     | None -> nan)
                ; oi_post_only = false
                ; oi_reduce_only = false
                ; oi_tif = None
                ; oi_order_id = Some o.order_id
                ; oi_userref = o.user_ref
                })
            (Ex.get_open_orders ~symbol:asset_with_fees.symbol);
          let grid_interval =
            match !grid_strategy_asset_ref with
            | Some a -> a.grid_interval
            | None -> nan
          in
          Dio_strategies.Strategy_event_recorder.record_state
            r
            [ "symbol", Dio_strategies.Strategy_expr.V_string asset_with_fees.symbol
            ; "price", Dio_strategies.Strategy_expr.V_float !current_price
            ; "bid", Dio_strategies.Strategy_expr.V_float !tob_bid
            ; "ask", Dio_strategies.Strategy_expr.V_float !tob_ask
            ; "asset_balance", Dio_strategies.Strategy_expr.V_float asset_bal_val
            ; "quote_balance", Dio_strategies.Strategy_expr.V_float quote_bal_val
            ; "oracle_halted", Dio_strategies.Strategy_expr.V_bool oracle_halted
            ; ( "quote_balance_stale"
              , Dio_strategies.Strategy_expr.V_bool quote_balance_stale )
            ; "grid_interval", Dio_strategies.Strategy_expr.V_float grid_interval
            ; ( "accumulation_buffer"
              , match resolved_accumulation_buffer with
                | Some f -> Dio_strategies.Strategy_expr.V_float f
                | None -> Dio_strategies.Strategy_expr.V_none )
            ; ( "force_buy_reanchor"
              , Dio_strategies.Strategy_expr.V_bool trace_input_force_reanchor )
            ; "capital_low", Dio_strategies.Strategy_expr.V_bool trace_input_capital_low
            ; ( "exposure_high"
              , Dio_strategies.Strategy_expr.V_bool trace_input_exposure_high )
            ; ( "venue_available"
              , Dio_strategies.Strategy_expr.V_float trace_input_venue_available )
            ; ( "grid_qty"
              , Dio_strategies.Strategy_expr.V_float
                  (match cached_grid_state with
                   | Some s -> s.grid_qty
                   | None -> nan) )
            ; "now", Dio_strategies.Strategy_expr.V_float now
            ; ( "generation"
              , Dio_strategies.Strategy_expr.V_int
                  (Ex.get_open_orders_generation ~symbol:asset_with_fees.symbol) )
            ; "cycle", Dio_strategies.Strategy_expr.V_int !cycle_count
            ; ( "balance_age"
              , match base_age with
                | Some a -> Dio_strategies.Strategy_expr.V_float a
                | None -> Dio_strategies.Strategy_expr.V_none )
            ; "balance_frame_at", Dio_strategies.Strategy_expr.V_float balance_frame_at
            ];
          Dio_strategies.Strategy_event_recorder.end_cycle r;
          incr trace_cycles;
          if !trace_cycles = 1 || !trace_cycles mod 50 = 0
          then (
            (* Share the immutable prefix; the reversal and the JSON write are O(cycles)
               and run on the maintenance domain, never on the trading domain. *)
            let snap_rev = Dio_strategies.Strategy_event_recorder.snapshot_reversed r in
            Aux_services.enqueue_background ~name:"strategy_trace" (fun () ->
              try Dio_strategies.Strategy_trace.save trace_path (List.rev snap_rev) with
              | exn ->
                Logging.warn_f
                  ~section
                  "strategy trace save failed: %s"
                  (Printexc.to_string exn)))
        | _ -> ());
      let t4 = !strat_end_ns in
      let alloc_at_t4 = !alloc_strat_end in
      (* PREP is recorded on every measured cycle: oracle apply / halt / reclaim / gate
         work runs on idle cycles too, and folding it into CYCLE made those cycles
         unattributable. STRAT is the grid strategy call plus the controller overlay span:
         the controller is a second interpreter running on this domain, so charging it to
         PREP made PREP report work it never did. Generic instance passes are already on
         the instance's own rows, so they are removed from PREP here too. *)
      if latency_this_cycle
      then (
        (* Never record a zero-span sample: a phase that did no work this cycle must leave
           the window with no sample, so the dashboard keeps the last meaningful value
           instead of resetting the cell to 0. *)
        let grid_strat_ns =
          if should_execute && t4 > !t3_strategy then t4 - !t3_strategy else 0
        in
        let prep_ns = !t3_strategy - t3 - overlay_ns - !instance_ns in
        let strat_ns = grid_strat_ns + overlay_ns in
        if prep_ns > 0 then Latency_profiler.record_ns prof_prep prep_ns;
        if strat_ns > 0 then Latency_profiler.record_ns prof_strategy strat_ns);
      (* Exec histogram writes deferred from [t3] (see above): now outside both the STRAT
         and CYCLE measured spans. *)
      if exec_per_event_ns > 0
      then
        for _ = 1 to !event_count do
          Latency_profiler.record_ns prof_exec exec_per_event_ns
        done;
      (* Flush deferred accumulation persistence outside the strategy hot path; file I/O
         only when the dirty flag was set during execute_strategy. Gate on the cached
         state ref so a clean cycle does not pay [get_strategy_state]'s registry lock +
         string lookup every cycle; [flush_persistence] re-checks the flag. *)
      if should_execute
      then
        if is_grid_strategy
        then (
          match cached_grid_state with
          | Some s when s.Dio_strategies.Strategy_state.persistence_dirty ->
            Dio_strategies.Strategy_api.Strategy.flush_persistence asset_with_fees.symbol
          | _ -> ());
      (* Records active cycle work time before blocking, excluding
         Exchange_wakeup.wait_since sleep. Only busy cycles are recorded; idle wakeups
         would pin cycle p50/p99 at 0us. *)
      let cycle_busy = did_ob || did_exec || should_execute in
      (* Tick-to-decision: from the last publish for this symbol by the feed thread to the
         end of the cycle that acted on it. The producer stamps [signal_ns] after writing
         the book and bumping the generation, so this spans the wake/park cost plus every
         stage: the latency the venue sees at the application layer, which no single stage
         column reports. *)
      (* TOTAL must sample the same cycles as the stage columns: a book cycle ends at the
         end of the prep span, a strategy cycle at [t4]. *)
      let cycle_end = if should_execute then t4 else !t3_strategy in
      if latency_this_cycle && (did_ob || did_exec) && cycle_end > 0
      then (
        let published = Concurrency.Exchange_wakeup.last_signal_ns_fast wakeup_sync in
        let delta = cycle_end - published in
        if published > 0 && delta > 0 && delta < 50_000_000
        then Latency_profiler.record_ns prof_e2e delta);
      if latency_this_cycle && cycle_busy && cycle_end > t1
      then
        if (* Cause string is built only for a new window maximum, avoiding a per-cycle
              closure and [alloc_start] box. *)
           Latency_profiler.record_max_ns prof_cycle (cycle_end - t1)
        then (
          let alloc_end =
            if should_execute then alloc_at_t4 else Monotonic_clock.minor_words ()
          in
          let alloc_diff = alloc_end - alloc_start in
          (* Wall vs thread-CPU over the cycle span: a large wall-minus-CPU gap means the
             thread was descheduled or caught in a stop-the-world pause, not doing work. *)
          let wall_ns = cycle_end - t1 in
          let cpu_end =
            if should_execute then !cpu_strat_end else Monotonic_clock.thread_cpu_ns ()
          in
          let cpu_ns = cpu_end - cpu_at_t1 in
          let stall_ns = wall_ns - cpu_ns in
          let wall_us = wall_ns / 1000 in
          let cpu_us = cpu_ns / 1000 in
          let stall_us = stall_ns / 1000 in
          let sched_str =
            let stw =
              if Canary.is_running ()
              then
                Printf.sprintf
                  " stw_window=%s"
                  (Latency_profiler.format_us
                     (float (Canary.last_window_max_ns ()) /. 1000.0))
              else " stw_window=n/a"
            in
            (if stall_us <= 0
             then Printf.sprintf " cpu=%dus stall=0us" cpu_us
             else if wall_us > 0 && stall_us * 100 / wall_us >= 50
             then
               Printf.sprintf
                 " cpu=%dus wall=%dus STALLED=%dus<%d%%>"
                 cpu_us
                 wall_us
                 stall_us
                 (stall_us * 100 / wall_us)
             else Printf.sprintf " cpu=%dus wall=%dus stall=%dus" cpu_us wall_us stall_us)
            ^ stw
          in
          let gc_str =
            let local =
              if gc_sampled
              then Gc_monitor.diff_to_string stats_start (Gc_monitor.get_stats ())
              else ""
            in
            (* A major collection on another domain pauses this one but leaves our own
               counters flat. Track the global epoch so the cause is not misread as
               scheduler stall. *)
            let global_major = Gc_config.major_gc_epoch () - major_at_t1 in
            if global_major > 0
            then local ^ Printf.sprintf " global_major=+%d" global_major
            else local
          in
          (* Grid STRAT sub-phase attribution, filled by [execute_strategy] via
             strategy-state scratch fields; meaningful only when the grid ran. *)
          (* Without DIO_PROFILE_DETAIL the per-phase counters are never updated. Printing
             them anyway made "0w/0ns" read as measured zero; omit the block instead. *)
          let phase_str =
            if not profile_detail_enabled
            then ""
            else (
              match cached_grid_state with
              | Some cs when should_execute ->
                let us ns = Latency_profiler.format_us (float ns /. 1000.0) in
                (* Interpreter attribution from the runtime: wall time in guard and action
                   argument evaluation, plus thread-CPU of the whole interpreter call. If
                   [cpu] << the STRATEGY sample, the span is waiting (lock/scheduling),
                   not doing strategy work. *)
                let interp = "" in
                Printf.sprintf
                  " strat[pre=%dw/%s facts=%dw/%s sync=%dw/%s(scan %s rec %s n %d) \
                   ledger=%d buy=%dw/%s bplan=%dw/%s bamend=%dw/%s sell=%dw/%s \
                   splan=%dw/%s splace=%dw/%s sfin=%dw/%s sfinL=%dw/%s sfinS=%dw/%s \
                   sfinE=%dw/%s cln=%dw/%s] sp[ov=%s rec=%s] bp[px=%s sells=%s]"
                  cs.alloc_preamble_words
                  (us cs.time_preamble_ns)
                  cs.alloc_facts_words
                  (us cs.time_facts_ns)
                  cs.alloc_sync_words
                  (us cs.time_sync_ns)
                  (us cs.time_sync_scan_ns)
                  (us cs.time_sync_rec_ns)
                  cs.sync_orders_seen
                  (Hashtbl.length cs.sell_commitments)
                  cs.alloc_buy_words
                  (us cs.time_buy_ns)
                  cs.alloc_buy_plan_words
                  (us cs.time_buy_plan_ns)
                  cs.alloc_buy_amend_words
                  (us cs.time_buy_amend_ns)
                  cs.alloc_sell_words
                  (us cs.time_sell_ns)
                  cs.alloc_sell_plan_words
                  (us cs.time_sell_plan_ns)
                  cs.alloc_sell_place_words
                  (us cs.time_sell_place_ns)
                  cs.alloc_sell_finalize_words
                  (us cs.time_sell_finalize_ns)
                  cs.alloc_sfin_latch_words
                  (us cs.time_sfin_latch_ns)
                  cs.alloc_sfin_sweep_words
                  (us cs.time_sfin_sweep_ns)
                  cs.alloc_sfin_end_words
                  (us cs.time_sfin_end_ns)
                  cs.alloc_cleanup_words
                  (us cs.time_cleanup_ns)
                  (us cs.time_splan_overlays_ns)
                  (us cs.time_splan_reconcile_ns)
                  (us cs.time_bplan_price_ns)
                  (us cs.time_bplan_sells_ns)
                ^ interp
              | _ -> "")
          in
          Latency_profiler.set_cause
            prof_cycle
            (Printf.sprintf
               "ob:%B ex:%d lev:%d st:%B al:%dw[ob:%d ex:%d orc:%d rm:%d ovl:%d prep:%d \
                strat:%d]%s%s%s"
               did_ob
               !cycle_events
               !lifecycle_events
               should_execute
               alloc_diff
               (alloc_at_t2 - alloc_start)
               (alloc_at_t3 - alloc_at_t2)
               (alloc_at_reclaim - alloc_at_t3)
               (alloc_at_overlay_start - alloc_at_reclaim)
               (!alloc_at_overlay_end - alloc_at_overlay_start)
               (!alloc_at_t3s - !alloc_at_overlay_end)
               (alloc_at_t4 - !alloc_at_t3s)
               gc_str
               sched_str
               phase_str));
      (* Roll the latency window on a fixed time cadence, not a cycle count: the old
         cycle_mod gate (10000 cycles) accumulated minutes before a wipe. *)
      let now_flush = Unix.gettimeofday () in
      if now_flush -. !last_window_time >= latency_window_seconds
      then (
        last_window_time := now_flush;
        publish_windows ());
      (* Decision-flow telemetry (opt-in: [flow_log.enabled], else a single boolean read).
         A structured digest of this cycle's decision, throttled so an unchanged decision
         signature collapses to the heartbeat and a changed signal/oracle/gate state emits
         immediately. The whole block is skipped when disabled. *)
      if Flow_log.enabled ()
      then (
        let mid = !current_price in
        let bid = !tob_bid
        and ask = !tob_ask in
        let bsz = !tob_bsize
        and asz = !tob_asize in
        let has_oracle = Option.is_some oracle_decision in
        let oracle_active =
          match oracle_decision with
          | Some d -> d.active
          | None -> false
        in
        let signature =
          Printf.sprintf
            "%.4f|%b|%b|%b|%b|%b"
            mid
            should_execute
            has_oracle
            oracle_active
            oracle_halted
            equity_market_closed
        in
        let us ns = Latency_profiler.format_us (float ns /. 1000.0) in
        Flow_log.digest
          ~section:asset_with_fees.symbol
          ~key:asset_with_fees.symbol
          ~signature
          ~category:(if should_execute then Flow_log.Signal else Flow_log.Gate)
          ~headline:
            (Printf.sprintf
               "%s · cycle #%d%s"
               asset_with_fees.symbol
               !cycle_count
               (if should_execute then " · EXEC" else ""))
          ~fields:(fun () ->
            let spread_bps = if mid > 0.0 then (ask -. bid) /. mid *. 10000.0 else nan in
            let imb = if bsz +. asz > 0.0 then bsz /. (bsz +. asz) else nan in
            let book =
              if not (Float.is_finite mid) || mid <= 0.0
              then "no book yet"
              else
                Printf.sprintf
                  "bid %.4f×%.4g · ask %.4f×%.4g · mid %.4f · spr %.2fbp · imb %.2f"
                  bid
                  bsz
                  ask
                  asz
                  mid
                  spread_bps
                  imb
            in
            let oracle =
              match oracle_decision with
              | Some d ->
                Printf.sprintf
                  "%s · qty %.6g · gi %.4f%% · D_surv %.1f%%"
                  (if d.active then "ACTIVE" else "INACTIVE")
                  d.buy_qty
                  d.grid_interval
                  (d.d_surv *. 100.0)
              | None -> "pending (no decision yet)"
            in
            let gate =
              Printf.sprintf
                "exec %s · market %s · oracle-gate %s · buys %s"
                (if should_execute then "ARMED" else "IDLE")
                (if equity_market_closed then "CLOSED" else "OPEN")
                (if !oracle_gate_open then "OPEN" else "CLOSED")
                (if oracle_halted then "HALTED" else "clear")
            in
            let base = [ "book", book; "oracle", oracle; "gate", gate ] in
            if latency_this_cycle
            then (
              (* On idle cycles [strat_end_ns] is never stamped (it is zero), so do not
                 subtract it from [t1]. STRAT still carries the controller overlay span (a
                 domain can host an overlay without executing its own grid); PREP excludes
                 both that span and every generic instance pass. *)
              let strat_ns =
                (if should_execute then t4 - !t3_strategy else 0) + overlay_ns
              in
              let prep_ns = !t3_strategy - t3 - overlay_ns - !instance_ns in
              let total_end_ns = if should_execute then t4 else !t3_strategy in
              let total_ns = total_end_ns - t1 in
              base
              @ [ ( "lat"
                  , Printf.sprintf
                      "ob %s · prep %s · strat %s · total %s"
                      (us (t2 - t1))
                      (us prep_ns)
                      (us strat_ns)
                      (us total_ns) )
                ])
            else base));
      (* Drain a quarter-full minor heap here, between cycles, so the collector does not
         fire inside the next cycle's PREP or STRATEGY span. *)
      if gc_safepoint_words > 0
      then (
        let mw = Monotonic_clock.minor_words () in
        if mw - !minor_words_at_gc >= gc_safepoint_words
        then (
          Gc.minor ();
          minor_words_at_gc := Monotonic_clock.minor_words ()));
      (* Ring the supervisor for any order pushed during this cycle, outside every
         measured span. Must precede the park: an order queued by the strategy is
         invisible to the supervisor until its byte is written, and the park has no other
         wake. *)
      Dio_strategies.Strategy_common.OrderSignal.flush ();
      (* Blocks until a producer signals new data or data is ready. Uses the cached
         has_exec_fn closure to avoid a Hashtbl lookup. [wait_since] returns immediately
         if a producer signalled while this cycle ran, so a racing signal is not lost to
         the park. *)
      (* Parks whenever this cycle produced no executable work. The execute flag stays
         set, so the next event-driven wake re-evaluates it; every condition that can
         unblock it (new book/exec frame, oracle publish, first data at session open) is a
         signal. No polling sleep. *)
      if not should_execute
      then (
        (* Arm the next timed transition (intent coalescing, reclaim retry, quiet
           backstop, strategy timer). The timer domain turns the earliest into a signal.
           Past deadlines are skipped: the pass that would consume them is gated off, so
           arming them would spin. *)
        let park_now = Unix.gettimeofday () in
        let at = ref nan in
        let take v =
          if Float.is_finite v && v > park_now && (Float.is_nan !at || v < !at)
          then at := v
        in
        if tradable && !intent_gen <> !intent_ran
        then take (!last_intent_tick +. intent_tick_s);
        if !reclaim_cancel_issued then take (!reclaim_cancel_at +. reclaim_retry_seconds);
        take (!last_book_at +. quiet_safety_s);
        if tradable && park_now -. !last_book_at >= quiet_safety_s
        then take (!last_intent_tick +. 1.0);
        (match cached_grid_state with
         | Some s ->
           (match Dio_strategies.Strategy_api.next_deadline s with
            | Some d -> take d
            | None -> ())
         | None -> ());
        (match overlay_state with
         | Some s
           when not
                  (match cached_grid_state with
                   | Some g -> g == s
                   | None -> false) ->
           (match Dio_strategies.Strategy_api.next_deadline s with
            | Some d -> take d
            | None -> ())
         | _ -> ());
        if Float.is_finite !at
        then Concurrency.Exchange_wakeup.schedule ~symbol:asset_with_fees.symbol ~at:!at;
        next_wake_at := !at;
        let parked_at = Monotonic_clock.now_ns () in
        Concurrency.Exchange_wakeup.wait_since_fast wakeup_sync ~since:wake_baseline;
        (* Wake latency: producer signal -> this domain running again. The cycle spans
           start after the park, so the futex round-trip and the scheduler delay it hides
           were never in any percentile. A signal stamped before [parked_at] was absorbed
           during the busy cycle, so its wake was already paid: only a fresher one is a
           wake. *)
        let woke = Monotonic_clock.now_ns () in
        let signalled = Concurrency.Exchange_wakeup.last_signal_ns_fast wakeup_sync in
        let delta = woke - signalled in
        (* A timer wake measures the timer domain's scheduling, not producer -> domain;
           exclude it so the histogram keeps one meaning. *)
        let timer_edge =
          (not (Float.is_nan !next_wake_at)) && Unix.gettimeofday () >= !next_wake_at
        in
        if (not timer_edge) && signalled >= parked_at && delta > 0 && delta < 50_000_000
        then Latency_profiler.record_ns prof_wake delta);
      if !exec_ready && (not !latency_active) && !cycle_count - !exec_ready_cycle >= 10
      then (
        latency_active := true;
        Logging.debug_f
          ~section
          "[%s/%s] Startup warmup complete (10 cycles post-ready). Latency measurements \
           active."
          asset_with_fees.exchange
          asset_with_fees.symbol);
      ()
    done;
    (* Orders pushed in the final cycle still need their ring. *)
    Dio_strategies.Strategy_common.OrderSignal.flush ();
    (* Flush the final trace on graceful shutdown. Periodic persistence is every 50 busy
       cycles, so without this a symbol that executed fewer cycles (or a short/slow run)
       writes no file at all. *)
    (match trace_recorder with
     | Some r ->
       let cycles = Dio_strategies.Strategy_event_recorder.snapshot r in
       if cycles <> [] then Dio_strategies.Strategy_trace.save trace_path cycles
     | None -> ())
;;

(** Create a new domain_state and register it in the global domain_registry. *)
let register_domain asset =
  let key = domain_key asset in
  let state =
    { asset
    ; domain_handle = Atomic.make None
    ; last_restart = Atomic.make (Unix.time ())
    ; restart_count = Atomic.make 0
    ; is_running = Atomic.make false
    ; mutex = Mutex.create ()
    ; pinned_cpu = (get_cpu_allocator ()) ()
    }
  in
  Mutex.lock registry_mutex;
  Ds.Cow_table.set domain_registry key state;
  Mutex.unlock registry_mutex;
  state
;;

(** Condition variable signalled on domain exit (crash or normal). Allows supervisor_loop
    to react immediately rather than waiting the full 5s tick. *)
let domain_died_mutex = Mutex.create ()

let domain_died_cond = Condition.create ()

(** Signal domain_died_cond to wake the supervisor after a domain exits. *)
let notify_domain_died () =
  Mutex.lock domain_died_mutex;
  Condition.signal domain_died_cond;
  Mutex.unlock domain_died_mutex
;;

(** Spawn a new OCaml domain for the given state, guarded by its mutex. Joins any previous
    domain handle before spawning. Returns false if the domain is already running. *)
let start_domain config state fee_fetcher =
  let asset = state.asset in
  let key = domain_key asset in
  Mutex.lock state.mutex;
  if Atomic.get state.is_running
  then (
    Mutex.unlock state.mutex;
    Logging.warn_f ~section "Domain %s is already running" key;
    false)
  else (
    Atomic.set state.last_restart (Unix.time ());
    Atomic.set state.restart_count (Atomic.get state.restart_count + 1);
    Atomic.set state.is_running true;
    (* Join the previous domain handle synchronously before spawning *)
    (match Atomic.get state.domain_handle with
     | Some old_handle ->
       (try Domain.join old_handle with
        | exn ->
          Logging.warn_f
            ~section
            "Exception joining old domain %s: %s"
            key
            (Printexc.to_string exn))
     | None -> ());
    let domain_handle =
      Domain.spawn (fun () ->
        (* Catch all exceptions including from apply_gc_config: a
           CamlinternalLazy.Undefined from concurrent Lazy.force on the shared
           cached_gc_config would otherwise silently kill the domain. *)
        try
          Config.apply_gc_config ();
          (* Pin this domain to its assigned trading core (stable across restarts). The
             allocator hands out each CPU once and returns -1 when the domain count
             exceeds the core count; those overflow domains stay unpinned and share the
             remaining cores. *)
          let cpu = state.pinned_cpu in
          (* An overflow domain must stay off the cores the pinned ones own: fully
             unpinned, CFS can place it on a trading P-core and preempt a whole timeslice.
             Share the background set instead. *)
          if cpu >= 0
          then Thread_affinity.pin_self cpu
          else Thread_affinity.pin_self_background ();
          (* Opt-in real-time priority: DIO_TRADING_RT_PRIO (e.g. 50) runs the domain
             SCHED_FIFO so no CFS thread can preempt it. Needs CAP_SYS_NICE (see
             Thread_affinity.set_self_rt). Only rung on for a domain that owns a core: an
             RT thread co-resident on a shared or unpinned core can starve its neighbours,
             so overflow domains stay CFS. *)
          (match Thread_affinity.configured_rt_prio () with
           | Some prio when cpu >= 0 -> Thread_affinity.set_self_rt prio
           | Some _ | None -> ());
          if cpu >= 0
          then
            Logging.info_f
              ~section
              "domain %s/%s pinned to cpu %d"
              asset.exchange
              asset.symbol
              cpu
          else
            Logging.info_f
              ~section
              "domain %s/%s pinned to the background CPU set (no trading core left)"
              asset.exchange
              asset.symbol;
          let clk_per_call, busy_wall_ns, busy_cpu_ns =
            Monotonic_clock.calibration_summary ()
          in
          Logging.info_f
            ~section
            "clock calibration: now_ns=%.0f ns/call; busy-loop wall=%d ns cpu=%d ns (cpu \
             should be <= wall for a single thread)"
            clk_per_call
            busy_wall_ns
            busy_cpu_ns;
          Logging.debug_f
            ~section
            "Domain for %s/%s started (restart #%d)"
            asset.exchange
            asset.symbol
            (Atomic.get state.restart_count);
          asset_domain_worker config fee_fetcher asset;
          Logging.info_f
            ~section
            "Domain for %s/%s completed normally"
            asset.exchange
            asset.symbol
        with
        | exn ->
          (* The cycle defers its order ring to the loop bottom, which a crash skips:
             flush here so an order queued before the failure still reaches the
             supervisor. *)
          Dio_strategies.Strategy_common.OrderSignal.flush ();
          Logging.critical_f
            ~section
            "Domain for %s/%s crashed (CAUGHT IN SPAWNER): %s"
            asset.exchange
            asset.symbol
            (Printexc.to_string exn);
          (* Mark stopped and notify the supervisor; domain_handle is preserved for join
             on the next start_domain call. *)
          Atomic.set state.is_running false;
          notify_domain_died ();
          ())
    in
    Atomic.set state.domain_handle (Some domain_handle);
    Mutex.unlock state.mutex;
    Logging.info_f ~section "Domain %s started successfully" key;
    true)
;;

(** Stop a running domain: set is_running to false, signal blocked workers via
    Exchange_wakeup, and join through a helper thread so shutdown can bound its wait.
    Live exchange orders are deliberately untouched; only local processing stops. *)
let stop_domain state =
  let key = domain_key state.asset in
  Mutex.lock state.mutex;
  Atomic.set state.is_running false;
  let symbol = state.asset.symbol in
  (* Unblock workers in Exchange_wakeup.wait_since so they observe is_running=false and
     exit the main loop. *)
  Concurrency.Exchange_wakeup.signal_all ();
  let handle = Atomic.get state.domain_handle in
  Mutex.unlock state.mutex;
  let cleanup_strategy_state () =
    (* Release strategy state only after the domain has exited. Cleaning first yanked
       the state out from under the still-running loop and its final persistence flush,
       which both read it and had nothing left to write. *)
    if is_strategy_file_asset state.asset
    then Dio_strategies.Strategy_api.Strategy.cleanup_strategy_state symbol
  in
  match handle with
  | Some handle ->
    Logging.info_f ~section "Stopping domain %s..." key;
    ignore
      (Thread.create
         (fun () ->
           (try Domain.join handle with
            | exn ->
              Logging.warn_f
                ~section
                "Exception joining domain %s: %s"
                key
                (Printexc.to_string exn));
           cleanup_strategy_state ();
           Mutex.lock state.mutex;
           Atomic.set state.domain_handle None;
           Mutex.unlock state.mutex)
         ())
  | None -> cleanup_strategy_state ()
;;

(** Returns true if the domain is stopped and no shutdown has been requested. *)
let domain_needs_restart state =
  Mutex.lock state.mutex;
  (* Suppress restart when shutdown is in progress *)
  let needs_restart =
    (not (Atomic.get state.is_running)) && not (Atomic.get shutdown_requested)
  in
  Mutex.unlock state.mutex;
  needs_restart
;;

(** Persistent waker thread: signals domain_died_cond every 5s so the supervisor loop
    wakes on a regular cadence even when no domain crashes. Allocated once at module load. *)
let _supervisor_waker_thread : Thread.t =
  Thread.create
    (fun () ->
      while not (Atomic.get shutdown_requested) do
        Thread.delay 5.0;
        Mutex.lock domain_died_mutex;
        Condition.signal domain_died_cond;
        Mutex.unlock domain_died_mutex
      done)
    ()
;;

(** Supervisor monitoring loop. Blocks on domain_died_cond, then iterates the registry and
    restarts any stopped domains with exponential backoff. *)
let supervisor_loop config fee_fetcher =
  let section = "domain_supervisor" in
  Logging.info ~section "Domain supervisor started";
  while not (Atomic.get shutdown_requested) do
    try
      (* Block until domain_died_cond is signalled by a crashed domain or the periodic 5s
         tick from _supervisor_waker_thread. *)
      Mutex.lock domain_died_mutex;
      Condition.wait domain_died_cond domain_died_mutex;
      Mutex.unlock domain_died_mutex;
      (* Re-check shutdown flag after waking *)
      if Atomic.get shutdown_requested then raise Exit;
      Mutex.lock registry_mutex;
      let domains =
        Ds.Cow_table.fold (fun _ st acc -> st :: acc) domain_registry ~init:[]
      in
      Mutex.unlock registry_mutex;
      List.iter
        (fun state ->
          (* Early exit if shutdown was requested during iteration *)
          if Atomic.get shutdown_requested then raise Exit;
          if domain_needs_restart state
          then (
            let key = domain_key state.asset in
            let last_restart = Atomic.get state.last_restart in
            let restart_count = Atomic.get state.restart_count in
            let time_since_restart = Unix.time () -. last_restart in
            (* Exponential backoff: 1s, 2s, 4s, 8s, ... capped at 30s *)
            let backoff_delay = min 30.0 (2.0 ** float_of_int (restart_count - 1)) in
            if time_since_restart >= backoff_delay
            then (
              Logging.warn_f
                ~section
                "Restarting crashed domain %s (attempt #%d, backoff %.1fs)"
                key
                restart_count
                backoff_delay;
              ignore (start_domain config state fee_fetcher))))
        domains
    with
    | exn ->
      (match exn with
       | Exit -> () (* Clean exit on shutdown *)
       | _ ->
         Logging.error_f
           ~section
           "Exception in domain supervisor: %s"
           (Printexc.to_string exn))
  done
;;

(** Order trading assets for core assignment: descending [cpu_priority], with ties keeping
    config order ([List.stable_sort]). Registration claims a trading CPU, so this decides
    who gets a P-core first when domains outnumber cores. *)
let order_by_cpu_priority (assets : trading_config list) =
  List.stable_sort
    (fun (a : trading_config) b -> compare b.cpu_priority a.cpu_priority)
    assets
;;

(** Initialize strategies, register all assets, start their domains, and launch the
    supervisor thread. Returns the supervisor Thread.t handle. *)
let spawn_supervised_domains_for_assets
  (config : config)
  (fee_fetcher : trading_config -> trading_config)
  (assets : trading_config list)
  : Thread.t
  =
  (* Initialize strategy module state *)
  Dio_strategies.Strategy_api.Strategy.init ();
  (* Start the off-cycle workers here, on the main domain, before any trading domain is
     pinned or promoted: a domain spawned from a trading domain inherits its CPU pin and
     scheduling policy for the window before it re-pins itself. *)
  if assets <> [] then Exposure.start ();
  if Config.get_overlay_instances () <> []
     || get_overlay_controllers () <> []
     || config.strategy_trace
  then Aux_services.start ();
  (* Register assets in core-assignment order: registration is where a trading CPU is
     claimed, so the highest [cpu_priority] claims a P-core first and ties keep config
     order. Priorities beyond the core count simply fall through to unpinned. *)
  List.iter (fun asset -> ignore (register_domain asset)) (order_by_cpu_priority assets);
  (* Surface an oversubscribed pinning plan: each trading CPU is handed to exactly one
     domain (P-cores first), and any domain beyond the core count runs unpinned and shares
     the remaining cores rather than doubling up on a P-core. Doubling up would, under
     SCHED_FIFO, put two real-time domains on one core and starve both. *)
  let domain_count = List.length assets in
  let p_cores = Thread_affinity.trading_cpu_count () in
  let total_cpus = List.length (Thread_affinity.trading_allocation_order ()) in
  if p_cores > 0 && domain_count > p_cores
  then
    Logging.warn_f
      ~section
      "affinity: %d trading domains on %d P-cores; the highest cpu_priority keep a \
       P-core and overflow takes a dedicated E-core before an SMT sibling (%d CPUs in \
       the allocation order, %d domains unpinned)"
      domain_count
      p_cores
      total_cpus
      (max 0 (domain_count - total_cpus));
  (* Pre-force the shared cached_gc_config Lazy before spawning domains: OCaml 5 domains
     concurrently forcing the same value race, and if the computing domain fails the
     others get CamlinternalLazy.Undefined. Forcing in the main domain eliminates the
     race. *)
  Config.apply_gc_config ();
  (* Spawn the initial domain for each registered asset *)
  Mutex.lock registry_mutex;
  let all_states =
    Ds.Cow_table.fold (fun _ st acc -> st :: acc) domain_registry ~init:[]
  in
  Mutex.unlock registry_mutex;
  List.iter (fun state -> ignore (start_domain config state fee_fetcher)) all_states;
  (* Launch the supervisor monitoring thread *)
  let supervisor_thread = Thread.create (supervisor_loop config) fee_fetcher in
  Logging.info ~section "Domain supervisor thread started";
  supervisor_thread
;;

(** Return a snapshot of all domain states for external monitoring. *)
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

(** Clear the domain registry. Intended for test teardown only. *)
let clear_domain_registry () =
  Mutex.lock registry_mutex;
  Ds.Cow_table.clear domain_registry;
  Mutex.unlock registry_mutex
;;

(** Returns latency profiler snapshots for all domains from their most recently completed
    windows. Result type: (symbol, [(label, snapshot option)]) list.

    Reads immutable snapshots published via [Latency_profiler.published_snapshot]
    (lock-free [Atomic.get]); no percentile scan touches a histogram being mutated by a
    domain thread. Safe to call from the dashboard. *)
let get_domain_profiler_snapshots () =
  Mutex.lock profiler_cache_mutex;
  let profiler_refs =
    Hashtbl.fold (fun symbol profs acc -> (symbol, profs) :: acc) domain_profiler_cache []
  in
  Mutex.unlock profiler_cache_mutex;
  List.map
    (fun (symbol, profs) ->
      let snaps =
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
      in
      symbol, snaps)
    profiler_refs
;;

(** Initiate graceful shutdown: signal supervisor, stop each domain, and wait up to 10s
    for all domains to terminate. *)
let stop_all_domains () =
  Logging.info ~section "Stopping all supervised domains...";
  (* Set shutdown flag to prevent supervisor from restarting domains *)
  Atomic.set shutdown_requested true;
  Mutex.lock registry_mutex;
  let all_states =
    Ds.Cow_table.fold (fun _ st acc -> st :: acc) domain_registry ~init:[]
  in
  Mutex.unlock registry_mutex;
  List.iter stop_domain all_states;
  (* Poll until every domain actually exited (its joiner clears domain_handle) or the
     bounded deadline expires. A wedged domain must not block shutdown forever. *)
  let deadline = Unix.gettimeofday () +. 10.0 in
  let rec wait_for_stop () =
    let all_stopped =
      List.for_all (fun state -> Atomic.get state.domain_handle = None) all_states
    in
    if all_stopped
    then (
      Logging.info ~section "All domains stopped successfully";
      true)
    else if Unix.gettimeofday () >= deadline
    then (
      Logging.warn ~section "Timeout waiting for domains to stop";
      false)
    else (
      Thread.delay 0.05;
      wait_for_stop ())
  in
  let all_stopped = wait_for_stop () in
  (* Final persistence flush. Each asset domain is the sole writer of its state, so the
     flush must not run while one is still alive: a wedged domain would race it. *)
  if all_stopped
  then
    List.iter
      (fun state ->
        if is_strategy_file_asset state.asset
        then Dio_strategies.Strategy_api.Strategy.flush_persistence state.asset.symbol)
      all_states
  else
    Logging.warn
      ~section
      "Skipping final persistence flush: a domain did not stop within 10s"
;;

(* Strategies cannot see the overlay pool; publish the uncapped requirement and the
   release price so the capital-low log can forecast a resume. *)
let () =
  Dio_strategies.Strategy_capital_plan.set_overlay_required (fun exchange ->
    try Overlay_reserve.required_net ~exchange with
    | _ -> Float.nan);
  Dio_strategies.Strategy_capital_plan.set_overlay_release (fun exchange budget ->
    try Aux_services.overlay_release_price ~exchange ~budget with
    | _ -> None)
;;
