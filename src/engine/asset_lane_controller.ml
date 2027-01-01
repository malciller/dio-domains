(** Process-sharded production controller for the event-driven asset runtime.

    Bounded lane worker processes host [Asset_task] schedulers; a single
    controller thread owns venue feed normalization, durable outboxes, account
    executor services and live placement/migration. Tasks are packed onto
    shared lanes by [Runtime_placement] so more strategies than cores is a
    normal configuration. Wakes arrive through a v2 mailbox hook driven by
    producer signals and lane/executor readiness; there is no per-asset
    [Domain.spawn], no per-asset CPU pinning, and no wall-clock checkpoint
    polling. *)

open Dio_runtime
open Dio_asset_runtime
open Runtime_protocol

let section = "asset_lane_controller"

let sanitize_id id =
  String.map
    (fun ch ->
      if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9')
      then ch
      else '_')
    id
;;

let mkdir_p path =
  let rec go p =
    if p = "" || p = "/" || p = "."
    then ()
    else if Sys.file_exists p
    then ()
    else (
      go (Filename.dirname p);
      try Unix.mkdir p 0o700 with
      | Unix.Unix_error (Unix.EEXIST, _, _) -> ())
  in
  go path
;;

let runtime_dir ~exchange ~symbol =
  let root =
    Filename.concat
      (Config.data_dir ())
      ("asset_runtime/" ^ sanitize_id (Config.normalize_exchange exchange)
       ^ "_"
       ^ sanitize_id symbol)
  in
  mkdir_p root;
  root
;;

let next_socket_id = Atomic.make 0

let socket_path_for prefix =
  let id = Atomic.fetch_and_add next_socket_id 1 in
  Filename.concat
    (Filename.get_temp_dir_name ())
    (Printf.sprintf "%s-%d-%d.sock" prefix (Unix.getpid ()) id)
;;

let lane_executable_path () =
  match Sys.getenv_opt "DIO_LANE_BIN" with
  | Some p when p <> "" -> p
  | _ ->
    let dir = Filename.dirname Sys.executable_name in
    let candidates =
      [ Filename.concat dir "dio-lane"
      ; Filename.concat dir "lane.exe"
      ; Filename.concat dir "lane"
      ; "dio-lane"
      ]
    in
    (match List.find_opt Sys.file_exists candidates with
     | Some p -> p
     | None -> "dio-lane")
;;

type lane =
  { lane_id : string
  ; mutable worker : Runtime_process.worker
  ; mutable task_ids : string list
  ; mutable next_deadline_ns : int64 option
  }

type asset_ctx =
  { asset : Config.trading_config
  ; config : Asset_types.config
  ; task_id : string
  ; feed : Asset_venue_feed.t
  ; executor : Asset_executor_service.t
  ; outbox : Runtime_outbox.t
  ; checkpoint_dir : string
  ; outbox_path : string
  ; overlay_caches : Overlay_inventory.open_sell_cache array
  ; mutable lane : lane
  ; mutable epoch : int64
  ; mutable events_since_checkpoint : int
  ; mutable seeded : bool
  ; mutable last_reconnect : int
  }

type inspect_slot =
  { mutable inspect_done : bool
  ; mutable inspect_state : Asset_types.t option
  }

type t =
  { config : Config.config
  ; assets : asset_ctx list
  ; lanes : lane list
  ; mutable running : bool
  ; mailbox_r : Unix.file_descr
  ; mailbox_w : Unix.file_descr
  ; mailbox_mutex : Mutex.t
  ; mutable mailbox_queue : string list
  ; mutable last_moved : (string * float) list
  ; wake_assets : (string, asset_ctx list) Hashtbl.t
  ; inspect_mutex : Mutex.t
  ; inspect_cond : Condition.t
  ; mutable inspect_queue : (string * inspect_slot) list
  ; mutable stop_requested : bool
  }

let find_asset_by_task t task_id =
  List.find_opt (fun (a : asset_ctx) -> String.equal a.task_id task_id) t.assets
;;

let enqueue_symbol t symbol =
  Mutex.lock t.mailbox_mutex;
  t.mailbox_queue <- t.mailbox_queue @ [ symbol ];
  Mutex.unlock t.mailbox_mutex;
  try
    let b = Bytes.make 1 '\000' in
    ignore (Unix.write t.mailbox_w b 0 1)
  with
  | _ -> ()
;;

let process_inspects t =
  Mutex.lock t.inspect_mutex;
  let pending = t.inspect_queue in
  t.inspect_queue <- [];
  Mutex.unlock t.inspect_mutex;
  List.iter
    (fun (task_id, slot) ->
      let state =
        match find_asset_by_task t task_id with
        | None -> None
        | Some ctx ->
          (match Runtime_process.call ctx.lane.worker (Inspect task_id) with
           | Ok { reply = Snapshot snap; _ } ->
             (try Some (Asset_codec.decode snap.envelope.payload) with
              | _ -> None)
           | Ok _ | Error _ -> None)
      in
      slot.inspect_state <- state;
      slot.inspect_done <- true;
      Mutex.lock t.inspect_mutex;
      Condition.broadcast t.inspect_cond;
      Mutex.unlock t.inspect_mutex)
    pending
;;

let fail_inspects t =
  Mutex.lock t.inspect_mutex;
  List.iter
    (fun (_, slot) ->
      slot.inspect_state <- None;
      slot.inspect_done <- true)
    t.inspect_queue;
  t.inspect_queue <- [];
  Condition.broadcast t.inspect_cond;
  Mutex.unlock t.inspect_mutex
;;

let inspect_task_state t task_id =
  if not t.running
  then None
  else (
    let slot = { inspect_done = false; inspect_state = None } in
    Mutex.lock t.inspect_mutex;
    if not t.running
    then (
      Mutex.unlock t.inspect_mutex;
      None)
    else (
      t.inspect_queue <- t.inspect_queue @ [ task_id, slot ];
      Mutex.unlock t.inspect_mutex;
      (try enqueue_symbol t "__inspect__" with
       | _ -> ());
      Mutex.lock t.inspect_mutex;
      while not slot.inspect_done do
        Condition.wait t.inspect_cond t.inspect_mutex
      done;
      let state = slot.inspect_state in
      Mutex.unlock t.inspect_mutex;
      state))
;;

let inspect_asset t ~exchange ~symbol =
  let task_id =
    Printf.sprintf "%s/%s" (Config.normalize_exchange exchange) symbol
  in
  match inspect_task_state t task_id with
  | None -> None
  | Some state ->
    (match find_asset_by_task t task_id with
     | Some ctx -> Some (ctx.config, state)
     | None -> None)
;;

let drain_mailbox t =
  let buf = Bytes.create 256 in
  let rec drain () =
    try
      let n = Unix.read t.mailbox_r buf 0 (Bytes.length buf) in
      if n > 0 then drain ()
    with
    | Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) -> ()
    | _ -> ()
  in
  drain ();
  Mutex.lock t.mailbox_mutex;
  let out = t.mailbox_queue in
  t.mailbox_queue <- [];
  Mutex.unlock t.mailbox_mutex;
  out
;;

let fresh_snapshot ~id ~(config : Asset_types.config) ~epoch =
  let sched = Runtime_scheduler.create [] in
  Runtime_scheduler.add_task sched (Asset_task.task ~id ~config ~epoch);
  Runtime_scheduler.run_ready sched;
  ignore (Runtime_scheduler.drain_effects sched);
  match Runtime_scheduler.freeze sched id with
  | Ok snap -> snap
  | Error e -> failwith ("initial snapshot failed: " ^ e)
;;

let configure_lane_worker worker ~task_id config =
  Runtime_process.configure
    worker
    ~task_id
    ~config_blob:(Asset_types.encode_config config)
;;

let call_or_fail ctx command =
  match Runtime_process.call ctx.lane.worker command with
  | Ok resp -> resp
  | Error e -> failwith (Printf.sprintf "lane worker failed for %s: %s" ctx.task_id e)
;;

let submit_effects ctx effects =
  let orders = ref [] in
  List.iter
    (fun (effect : effect) ->
      match
        Runtime_outbox.add
          ctx.outbox
          ~task_id:ctx.task_id
          ~owner_epoch:ctx.epoch
          effect
      with
      | Runtime_outbox.Conflict _ ->
        failwith ("outbox conflict for " ^ ctx.task_id)
      | Runtime_outbox.Added entry | Runtime_outbox.Existing entry ->
        let intent = Runtime_outbox.intent_of_entry entry in
        (match Asset_executor_service.accept ctx.executor intent with
         | Ok (Runtime_executor.Accepted ev)
         | Ok (Runtime_executor.Duplicate ev)
         | Ok (Runtime_executor.Rejected ev) ->
           ignore (Runtime_outbox.ack ctx.outbox entry);
           orders := !orders @ [ ev ]
         | Ok (Runtime_executor.Conflict { reason; _ }) ->
           failwith ("executor conflict for " ^ ctx.task_id ^ ": " ^ reason)
         | Ok (Runtime_executor.Stale_epoch _) ->
           failwith ("stale executor epoch for " ^ ctx.task_id)
         | Ok Runtime_executor.No_fence ->
           failwith ("executor has no fence for " ^ ctx.task_id)
         | Error e ->
           failwith ("executor unavailable for " ^ ctx.task_id ^ ": " ^ e)))
    effects;
  !orders
;;

let rec handle_response t (lane : lane) (resp : Runtime_worker_protocol.response) depth =
  if depth <= 0
  then failwith "effect dispatch did not quiesce"
  else (
    (match resp.reply with
     | Runtime_worker_protocol.Error e ->
       failwith (Printf.sprintf "lane %s error: %s" lane.lane_id e)
     | _ -> ());
    List.iter
      (fun (task_id, _epoch, effects) ->
        match find_asset_by_task t task_id with
        | None -> ()
        | Some ctx when effects <> [] ->
          let order_events = submit_effects ctx effects in
          List.iter
            (fun ev ->
              let resp2 =
                match Runtime_process.call ctx.lane.worker (Publish { source = "order"; event = Order ev }) with
                | Ok r -> r
                | Error e -> failwith ("order publish failed: " ^ e)
              in
              handle_response t ctx.lane resp2 (depth - 1))
            order_events
        | Some _ -> ())
      resp.effects)
;;

let publish_event t ctx ~source event =
  let resp =
    match Runtime_process.call ctx.lane.worker (Publish { source; event }) with
    | Ok r -> r
    | Error e -> failwith (Printf.sprintf "lane publish failed for %s: %s" ctx.task_id e)
  in
  handle_response t ctx.lane resp 16
;;

let source_of_event = function
  | Market { source; _ } -> source
  | Order _ -> "order"
  | Control _ -> "control"
  | Timer _ -> "timer"
;;

let publish_feed_position (feed : Asset_venue_feed.t) (p : Asset_events.position) =
  Asset_venue_feed.push_position feed p
;;

let pump_overlay_inventory (ctx : asset_ctx) =
  match
    Asset_orchestration.overlay_inventory_of_asset
      ctx.asset
      ~caches:ctx.overlay_caches
  with
  | None -> ()
  | Some (controller, snapshot) ->
    let ts_ns = Runtime_clock.now_ns () in
    let event =
      Asset_orchestration.overlay_position_event
        ~controller
        ~snapshot
        ~seq:0L
        ~ts_ns
    in
    (match event with
     | Market { payload; _ } ->
       (match Asset_events.decode_payload payload with
        | Ok (Asset_events.Position p) -> publish_feed_position ctx.feed p
        | _ -> ())
     | _ -> ())
;;

let pump_asset t (ctx : asset_ctx) =
  pump_overlay_inventory ctx;
  (match ctx.feed.Asset_venue_feed.reconnect_count > ctx.last_reconnect with
   | true ->
     ctx.last_reconnect <- ctx.feed.reconnect_count;
     Asset_venue_feed.force_resync ctx.feed;
     publish_event t ctx ~source:"control" (Control "resync")
   | false -> ());
  let count = ref 0 in
  let rec drain_rounds n =
    if n < 12
    then (
      let events, _lapped, more = Asset_venue_feed.next_events ctx.feed in
      List.iter
        (fun event ->
          incr count;
          publish_event t ctx ~source:(source_of_event event) event)
        events;
      if more then drain_rounds (n + 1))
  in
  drain_rounds 0;
  List.iter
    (fun (order_id, _cloid, _ev, kind) ->
      match
        Asset_executor_service.record_venue_event ctx.executor ~task_id:ctx.task_id kind
      with
      | Ok ev ->
        incr count;
        publish_event t ctx ~source:"order" (Order ev)
      | Error e ->
        Logging.warn_f
          ~section
          "execution outcome %s for %s rejected: %s"
          order_id
          ctx.task_id
          e)
    (Asset_venue_feed.read_executions ctx.feed);
  ctx.events_since_checkpoint <- ctx.events_since_checkpoint + !count;
  !count
;;

let refresh_lane_deadline (lane : lane) : int64 option =
  match Runtime_process.call lane.worker Next_deadline with
  | Ok { reply = Deadline d; _ } -> d
  | _ -> None
;;

let checkpoint_asset (ctx : asset_ctx) =
  let snapshot =
    match Runtime_process.call ctx.lane.worker (Freeze ctx.task_id) with
    | Ok { reply = Snapshot snap; _ } -> Some snap
    | _ -> None
  in
  (match snapshot with
   | Some snap ->
     (match Runtime_process.call ctx.lane.worker (Activate ctx.task_id) with
      | Ok { reply = Activated; _ } -> ()
      | _ -> failwith ("thaw failed for " ^ ctx.task_id));
     (match Runtime_checkpoint.save ~dir:ctx.checkpoint_dir ~task_id:ctx.task_id snap with
      | Ok () -> ()
      | Error e ->
        Logging.warn_f ~section "checkpoint failed for %s: %s" ctx.task_id e);
     (try
        let state = Asset_codec.decode snap.envelope.payload in
        Asset_persistence.save_of_state ctx.asset state
      with
      | _ -> ());
     ctx.events_since_checkpoint <- 0
   | None ->
     Logging.debug_f ~section "checkpoint deferred for %s" ctx.task_id)
;;

let move_ctx_ownership (ctx : asset_ctx) (from_lane : lane) (to_lane : lane) =
  from_lane.task_ids
  <- List.filter (fun id -> not (String.equal id ctx.task_id)) from_lane.task_ids;
  if not (List.exists (String.equal ctx.task_id) to_lane.task_ids)
  then to_lane.task_ids <- ctx.task_id :: to_lane.task_ids;
  ctx.lane <- to_lane
;;

let migrate_asset t (ctx : asset_ctx) (target : lane) epoch =
  if String.equal ctx.lane.lane_id target.lane_id
  then Ok ()
  else (
    match configure_lane_worker target.worker ~task_id:ctx.task_id ctx.config with
    | Error e -> Error e
    | Ok () ->
      let source = ctx.lane in
      let outcome =
        Runtime_process.migrate_workers_with_recovery
          ~reconcile:(fun ~task_id:_ ~epoch:_ ->
            Asset_executor_service.reconcile_all ctx.executor)
          ~warmup:(fun ~task_id:_ ~epoch:_ -> Ok ())
          ~source:source.worker
          ~target:target.worker
          ~task_id:ctx.task_id
          ~new_epoch:epoch
          ~fence:(fun ~task_id:_ ~epoch ->
            match
              Asset_executor_service.advance_fence
                ctx.executor
                ~task_id:ctx.task_id
                ~epoch
            with
            | Ok _ -> Runtime_migration.Fence_advanced
            | Error _ -> Runtime_migration.Fence_failed "executor rejected fence")
      in
      (match outcome with
       | Runtime_process.Committed _ ->
         move_ctx_ownership ctx source target;
         ctx.epoch <- epoch;
         Asset_venue_feed.force_resync ctx.feed;
         publish_event t ctx ~source:"control" (Control "resync");
         Ok ()
       | Runtime_process.Aborted { reason; _ } ->
         Error ("migration aborted: " ^ reason)
       | Runtime_process.Needs_recovery { reason; _ } ->
         Error ("migration needs recovery: " ^ reason)))
;;

let maybe_rebalance ?(force = false) t =
  let now_s =
    Int64.to_float (Runtime_clock.now_ns ()) /. 1e9
  in
  let lanes =
    List.map
      (fun (l : lane) ->
        { Runtime_placement.id = l.lane_id
        ; mode = Runtime_placement.Shared
        ; capacity = 1.0
        })
      t.lanes
  in
  let tasks =
    List.map
      (fun (a : asset_ctx) ->
        { Runtime_placement.id = a.task_id
        ; exclusive = false
        ; duty = 0.25
        ; no_migrate = false
        })
      t.assets
  in
  let current =
    List.map (fun (a : asset_ctx) -> a.task_id, a.lane.lane_id) t.assets
  in
  let policy : Runtime_placement.policy =
    { hysteresis = 0.05
    ; cooldown_s = 60.0
    ; max_migrations_per_tick = if force then 1 else 0
    ; high_water = 0.8
    }
  in
  let policy = if force then { policy with max_migrations_per_tick = 1 } else policy in
  let moves =
    Runtime_placement.suggest_moves
      policy
      ~lanes
      ~tasks
      ~current
      ~last_moved:t.last_moved
      ~now_s
  in
  List.iter
    (fun (move : Runtime_placement.move) ->
      match
        List.find_opt (fun (a : asset_ctx) -> String.equal a.task_id move.task_id) t.assets
      with
      | None -> ()
      | Some ctx ->
        (match List.find_opt (fun (l : lane) -> String.equal l.lane_id move.to_lane) t.lanes with
         | None -> ()
         | Some target ->
           let epoch = Int64.add ctx.epoch 1L in
           (match migrate_asset t ctx target epoch with
            | Ok () -> t.last_moved <- (ctx.task_id, now_s) :: t.last_moved
            | Error e ->
              Logging.warn_f
                ~section
                "rebalance move %s -> %s failed: %s"
                move.task_id
                move.to_lane
                e)))
    moves
;;

let create_lane ~lane_id =
  let socket_path = socket_path_for "dio-lane" in
  let executable = lane_executable_path () in
  let args = [ "--socket"; socket_path ] in
  match
    Runtime_process.spawn_exec
      ~executable
      ~args
      ~socket_path
      ()
  with
  | Ok worker -> { lane_id; worker; task_ids = []; next_deadline_ns = None }
  | Error e -> failwith ("lane process startup failed: " ^ e)
;;

let lane_count_for n =
  let cores =
    let c = Thread_affinity.trading_cpu_count () in
    if c > 0 then c else 2
  in
  (* Pack at least two shared tasks per lane where possible so the lane count is
     bounded below the strategy count and never exceeds available cores. *)
  let wanted = max 1 ((n + 1) / 2) in
  max 1 (min wanted cores)
;;

let placement_plan ~lane_count ~task_ids =
  let lanes =
    List.init lane_count (fun i ->
      { Runtime_placement.id = Printf.sprintf "lane-%d" i
      ; mode = Runtime_placement.Shared
      ; capacity = 1.0
      })
  in
  let tasks =
    List.map
      (fun id ->
        { Runtime_placement.id = id
        ; exclusive = false
        ; duty = 0.25
        ; no_migrate = false
        })
      task_ids
  in
  match Runtime_placement.plan ~lanes ~tasks with
  | Ok plan -> plan.assignment
  | Error _ ->
    List.mapi
      (fun i id ->
        id, Printf.sprintf "lane-%d" (i mod lane_count))
      task_ids
;;

let register_wake_assets t (ctx : asset_ctx) =
  let add symbol =
    let prev = Option.value (Hashtbl.find_opt t.wake_assets symbol) ~default:[] in
    Hashtbl.replace t.wake_assets symbol (ctx :: prev)
  in
  add ctx.asset.symbol;
  add (Config.base_coin_of_symbol ctx.asset.symbol);
  (match Config.get_overlay_controller ~exchange:ctx.asset.exchange ~symbol:ctx.asset.symbol with
   | None -> ()
   | Some controller ->
     add controller.oc_hedge_symbol;
     add controller.oc_hedge_coin;
     List.iter (fun (leg : Config.overlay_leg) -> add leg.ol_symbol) controller.oc_legs);
  Concurrency.Exchange_wakeup.add_alias
    ~symbol:ctx.asset.symbol
    ~target:ctx.asset.symbol
;;

let activate_initial
      t
      (ctx : asset_ctx)
      ~fresh
      snapshot
  =
  mkdir_p ctx.checkpoint_dir;
  (match configure_lane_worker ctx.lane.worker ~task_id:ctx.task_id ctx.config with
   | Ok () -> ()
   | Error e -> failwith ("configure failed: " ^ e));
  (match Runtime_process.call ctx.lane.worker (Load snapshot) with
   | Ok { reply = Loaded; _ } -> ()
   | Ok { reply = Error e; _ } | Error e -> failwith ("load failed: " ^ e)
   | Ok _ -> failwith "unexpected load reply");
  (match Runtime_process.call ctx.lane.worker (Activate ctx.task_id) with
   | Ok { reply = Activated; _ } -> ()
   | Ok { reply = Error e; _ } | Error e -> failwith ("activate failed: " ^ e)
   | Ok _ -> failwith "unexpected activate reply");
  (match
     Asset_executor_service.advance_fence ctx.executor ~task_id:ctx.task_id ~epoch:ctx.epoch
   with
   | Ok _ -> ()
   | Error current ->
     failwith
       (Printf.sprintf
          "executor fence rejected epoch %Ld for %s (current %Ld)"
          ctx.epoch
          ctx.task_id
          current));
  ctx.lane.task_ids <- ctx.task_id :: ctx.lane.task_ids;
  if fresh
  then (
    let seed = Asset_persistence.seed_of_asset ctx.asset ~config:ctx.config in
    let payload = Asset_events.encode_payload (Asset_events.Seed seed) in
    publish_event
      t
      ctx
      ~source:"control"
      (Market { source = "control"; seq = 1L; payload });
    ctx.seeded <- true)
  else (
    publish_event t ctx ~source:"control" (Control "replay_outbox");
    publish_event t ctx ~source:"control" (Control "warmup"));
  List.iter
    (fun ev -> publish_event t ctx ~source:"order" (Order ev))
    (Asset_executor_service.drain_events ctx.executor)
;;

let create_asset_ctx (lane : lane) (asset : Config.trading_config) = function
  | Error e ->
    Logging.error_f ~section "refusing to start %s/%s: %s" asset.exchange asset.symbol e;
    None
  | Ok config ->
    (match
       Asset_venue_feed.handlers_of_exchange
         ~exchange:asset.exchange
         ~symbol:asset.symbol
     with
     | None ->
       Logging.error_f
         ~section
         "no venue feed adapter for %s/%s"
         asset.exchange
         asset.symbol;
       None
     | Some handlers ->
       let task_id = Asset_orchestration.task_id_of_asset asset in
       let dir = runtime_dir ~exchange:asset.exchange ~symbol:asset.symbol in
       let checkpoint_dir = Filename.concat dir "checkpoints" in
       mkdir_p checkpoint_dir;
       let outbox_path = Filename.concat dir "outbox.wal" in
       let executor_journal = Filename.concat dir "executor.wal" in
       let executor =
         match
           Asset_executor_service.spawn
             ~durable:true
             ~exchange:asset.exchange
             ~symbol:asset.symbol
             ~journal_path:executor_journal
             ()
         with
         | Ok e -> e
         | Error e -> failwith ("executor service startup failed: " ^ e)
       in
       let outbox =
         match Runtime_outbox.create ~durable:true ~journal_path:outbox_path () with
         | Ok o -> o
         | Error e -> failwith ("outbox startup failed: " ^ e)
       in
       let feed = Asset_venue_feed.create ~asset ~handlers in
       let overlay_caches =
         match Config.get_overlay_controller ~exchange:asset.exchange ~symbol:asset.symbol with
         | None -> [||]
         | Some controller -> Overlay_inventory.create_caches controller
       in
       let ctx =
         { asset
         ; config
         ; task_id
         ; feed
         ; executor
         ; outbox
         ; checkpoint_dir
         ; outbox_path
         ; overlay_caches
         ; lane
         ; epoch = 1L
         ; events_since_checkpoint = 0
         ; seeded = false
         ; last_reconnect = 0
         }
       in
       Some ctx)
;;

(** Build the controller: plan lanes, spawn lane/executor processes, restore
    checkpoints, and register normalized task inputs. *)
let create (config : Config.config) (assets : Config.trading_config list) : t =
  let mailbox_r, mailbox_w = Unix.pipe ~cloexec:true () in
  Unix.set_nonblock mailbox_r;
  Unix.set_nonblock mailbox_w;
  let t =
    { config
    ; assets = []
    ; lanes = []
    ; running = false
    ; mailbox_r
    ; mailbox_w
    ; mailbox_mutex = Mutex.create ()
    ; mailbox_queue = []
    ; last_moved = []
    ; wake_assets = Hashtbl.create 32
    ; inspect_mutex = Mutex.create ()
    ; inspect_cond = Condition.create ()
    ; inspect_queue = []
    ; stop_requested = false
    }
  in
  let configs =
    List.filter_map
      (fun (asset : Config.trading_config) ->
        match Asset_orchestration.config_of_asset asset with
        | Error e ->
          Logging.error_f
            ~section
            "refusing to start %s/%s: %s"
            asset.exchange
            asset.symbol
            e;
          None
        | Ok cfg -> Some (asset, cfg))
      assets
  in
  let task_ids =
    List.map
      (fun (asset, _) -> Asset_orchestration.task_id_of_asset asset)
      configs
  in
  let n = List.length task_ids in
  let lane_count = if n = 0 then 0 else lane_count_for n in
  let lanes =
    List.init lane_count (fun i ->
      create_lane ~lane_id:(Printf.sprintf "lane-%d" i))
  in
  let assignment = if lane_count = 0 then [] else placement_plan ~lane_count ~task_ids in
  let lane_by_id id =
    match List.find_opt (fun (l : lane) -> String.equal l.lane_id id) lanes with
    | Some l -> l
    | None ->
      (match lanes with
       | l :: _ -> l
       | [] -> failwith "no lane available")
  in
  (* Fill lane pointers after contexts exist by using mutable assignment via
     temporary table: contexts are created with the first lane and moved to
     their planned lane before activation. *)
  let contexts = ref [] in
  List.iter
    (fun (asset, cfg) ->
      if lane_count > 0
      then
        match create_asset_ctx (List.hd lanes) asset (Ok cfg) with
        | None -> ()
        | Some ctx ->
          let planned =
            Option.value
              (List.assoc_opt ctx.task_id assignment)
              ~default:(List.hd lanes).lane_id
          in
          ctx.lane <- lane_by_id planned;
          contexts := ctx :: !contexts)
    configs;
  let assets = List.rev !contexts in
  let t = { t with assets; lanes; running = false } in
  List.iter (register_wake_assets t) assets;
  List.iter
    (fun (ctx : asset_ctx) ->
      let snapshot_result = Runtime_checkpoint.load ~dir:ctx.checkpoint_dir ~task_id:ctx.task_id in
      match snapshot_result with
      | Ok snap ->
        let max_epoch =
          match Asset_executor_service.current_fence ctx.executor ~task_id:ctx.task_id with
          | Some c -> if Int64.compare c snap.epoch > 0 then c else snap.epoch
          | None -> snap.epoch
        in
        let epoch = Int64.add max_epoch 1L in
        let snapshot = { snap with epoch } in
        ctx.epoch <- epoch;
        activate_initial t ctx ~fresh:false snapshot
      | Error _ ->
        let epoch =
          match Asset_executor_service.current_fence ctx.executor ~task_id:ctx.task_id with
          | Some c -> Int64.add c 1L
          | None -> 1L
        in
        ctx.epoch <- epoch;
        let snapshot =
          fresh_snapshot ~id:ctx.task_id ~config:ctx.config ~epoch
        in
        activate_initial t ctx ~fresh:true snapshot)
    assets;
  List.iter (fun (l : lane) -> l.next_deadline_ns <- refresh_lane_deadline l) lanes;
  t
;;

let all_lane_fds t =
  List.filter_map
    (fun (l : lane) -> Runtime_process.worker_fd l.worker)
    t.lanes
;;

let next_timeout t =
  let now = Runtime_clock.now_ns () in
  let min_deadline =
    List.fold_left
      (fun acc (l : lane) ->
        match l.next_deadline_ns with
        | None -> acc
        | Some d ->
          (match acc with
           | None -> Some d
           | Some cur when Int64.compare d cur < 0 -> Some d
           | Some _ -> acc))
      None
      t.lanes
  in
  match min_deadline with
  | None -> 86400.0
  | Some d ->
    if Int64.compare d now <= 0
    then 0.0
    else Float.min 3600.0 (Int64.to_float (Int64.sub d now) /. 1e9)
;;

let handle_timeout_due t =
  let now = Runtime_clock.now_ns () in
  List.iter
    (fun (l : lane) ->
      match l.next_deadline_ns with
      | Some d when Int64.compare d now <= 0 ->
        (match Runtime_process.call l.worker Run with
         | Ok resp ->
           handle_response t l resp 16;
           l.next_deadline_ns <- refresh_lane_deadline l
         | Error e ->
           Logging.warn_f ~section "lane %s run failed: %s" l.lane_id e)
      | _ -> ())
    t.lanes
;;

let checkpoint_due t (ctx : asset_ctx) =
  if ctx.events_since_checkpoint >= 256
  then (
    checkpoint_asset ctx;
    maybe_rebalance ~force:true t)
;;

let pump_woken t woken =
  let seen = Hashtbl.create 32 in
  let targets = ref [] in
  List.iter
    (fun symbol ->
      match Hashtbl.find_opt t.wake_assets symbol with
      | Some list ->
        List.iter
          (fun (ctx : asset_ctx) ->
            if not (Hashtbl.mem seen ctx.task_id)
            then (
              Hashtbl.add seen ctx.task_id ();
              targets := ctx :: !targets))
          list
      | None -> ())
    woken;
  List.iter
    (fun (ctx : asset_ctx) ->
      let count = pump_asset t ctx in
      if count > 0
      then (
        ctx.lane.next_deadline_ns <- refresh_lane_deadline ctx.lane;
        checkpoint_due t ctx))
    (List.rev !targets)
;;

let run t =
  Mutex.lock t.inspect_mutex;
  if not t.stop_requested then t.running <- true;
  Mutex.unlock t.inspect_mutex;
  Concurrency.Exchange_wakeup.set_v2_waker (fun symbol -> enqueue_symbol t symbol);
  Fun.protect
    ~finally:(fun () ->
      Concurrency.Exchange_wakeup.clear_v2_waker ();
      Mutex.lock t.inspect_mutex;
      t.running <- false;
      Mutex.unlock t.inspect_mutex;
      fail_inspects t)
    (fun () ->
      (* Initial snapshot for every asset. *)
      pump_woken t (List.map (fun (a : asset_ctx) -> a.asset.symbol) t.assets);
      while t.running do
        (* Drain any asynchronous lane effects produced by timers. *)
        List.iter
          (fun (l : lane) ->
            List.iter
              (fun resp -> handle_response t l resp 16)
              (Runtime_process.poll_async l.worker))
          t.lanes;
        let lane_fds = all_lane_fds t in
        let fds = t.mailbox_r :: lane_fds in
        let timeout = next_timeout t in
        let readable, _, _ =
          try Unix.select fds [] [] timeout with
          | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
        in
        if List.mem t.mailbox_r readable
        then (
          let woken = drain_mailbox t in
          if woken <> [] then pump_woken t woken);
        process_inspects t;
        List.iter
          (fun (l : lane) ->
            match Runtime_process.worker_fd l.worker with
            | Some fd when List.mem fd readable ->
              List.iter
                (fun resp -> handle_response t l resp 16)
                (Runtime_process.poll_async l.worker);
              l.next_deadline_ns <- refresh_lane_deadline l
            | _ -> ())
          t.lanes;
        if readable = [] then handle_timeout_due t
      done)
;;

let stop t =
  Mutex.lock t.inspect_mutex;
  t.stop_requested <- true;
  t.running <- false;
  Mutex.unlock t.inspect_mutex;
  try enqueue_symbol t "__stop__" with
  | _ -> ()
;;

let shutdown t =
  List.iter
    (fun (ctx : asset_ctx) ->
      (try checkpoint_asset ctx with
       | _ -> ());
      (try ignore (Asset_executor_service.shutdown ctx.executor) with
       | _ -> ());
      (try Runtime_outbox.close ctx.outbox with
       | _ -> ()))
    t.assets;
  List.iter
    (fun (l : lane) ->
      (try ignore (Runtime_process.shutdown l.worker) with
       | _ -> ()))
    t.lanes;
  (try Unix.close t.mailbox_r with
   | _ -> ());
  (try Unix.close t.mailbox_w with
   | _ -> ());
  Asset_persistence.flush ()
;;
