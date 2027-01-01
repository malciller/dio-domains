(** Event-driven lane scheduler for explicit-state tasks.

    A task exposes a deterministic [step] over owned serializable state and
    returns effects plus a wait descriptor; there is no continuation stack to
    capture. The scheduler owns readiness, source subscriptions, timers,
    freeze/thaw, snapshot export/import and per-task fault containment.

    This module is the single-threaded decision core. Process hosting, shared
    memory channels and durable journals wrap it; they are not required to test
    scheduling, wake protocol, migration snapshots or task failure isolation. *)

open Runtime_protocol

type wait =
  { sources : string list
  ; deadline_ns : int64 option
  }

module type TASK = sig
  type state

  val id : string
  val schema_version : int
  val code_hash : string
  val initial : state
  val encode_state : state -> string
  val decode_state : string -> state
  val step : state -> task_event list -> state * effect list * wait
end

(** Parameterized task definition. Production lanes host many task instances
    of the same code with different instrument/account configuration. The
    config digest is carried in the snapshot and must match before state is
    decoded. *)
module type PARAMETRIC_TASK = sig
  type config
  type state

  val schema_version : int
  val code_hash : string
  val config_digest : config -> string
  val initial : id:string -> config -> state
  val encode_state : state -> string
  val decode_state : id:string -> config -> string -> state

  val step
    :  id:string
    -> config
    -> state
    -> task_event list
    -> state * effect list * wait
end

type 's core =
  { module_ : (module TASK with type state = 's)
  ; mutable state : 's
  }

type 's param_core =
  { pmodule : (module PARAMETRIC_TASK with type state = 's)
  ; id : string
  ; config : Obj.t
  ; mutable pstate : 's
  }

type packed =
  | Pack : 's core -> packed
  | Param_pack : 's param_core -> packed

type phase =
  | Waiting
  | Ready
  | Frozen
  | Failed of string
  | Removed

type task =
  { id : string
  ; code_hash : string
  ; schema_version : int
  ; config_digest : string
  ; mutable epoch : int64
  ; mutable phase : phase
  ; mutable wait : wait
  ; mutable pending_rev : task_event list
  ; mutable ready_queued : bool
  ; packed : packed
  }

type t =
  { tasks : (string, task) Hashtbl.t
  ; mutable order : string list
  ; ready : string Queue.t
  ; sources : (string, task list) Hashtbl.t
  ; mutable effects_rev : (string * int64 * effect list) list
  ; mutable failures : (string * string) list
  }

let max_snapshot_bytes = 60 * 1024

let wait ?deadline_ns sources = { sources; deadline_ns }

let empty_wait = { sources = []; deadline_ns = None }

let is_waiting_for (wait : wait) source = List.exists (String.equal source) wait.sources

let remove_subscription t task source =
  match Hashtbl.find_opt t.sources source with
  | None -> ()
  | Some tasks ->
    let kept = List.filter (fun x -> not (String.equal x.id task.id)) tasks in
    if kept = []
    then Hashtbl.remove t.sources source
    else Hashtbl.replace t.sources source kept
;;

let remove_all_subscriptions t task =
  List.iter (remove_subscription t task) task.wait.sources
;;

let add_subscription t task source =
  match Hashtbl.find_opt t.sources source with
  | None -> Hashtbl.replace t.sources source [ task ]
  | Some tasks ->
    if List.exists (fun x -> String.equal x.id task.id) tasks
    then ()
    else Hashtbl.replace t.sources source (task :: tasks)
;;

let install_wait t (task : task) (wait : wait) =
  let new_sources = List.sort_uniq String.compare wait.sources in
  List.iter
    (fun source ->
      if not (is_waiting_for task.wait source) then add_subscription t task source)
    new_sources;
  List.iter
    (fun source ->
      if not (List.exists (String.equal source) new_sources)
      then remove_subscription t task source)
    task.wait.sources;
  task.wait <- { sources = new_sources; deadline_ns = wait.deadline_ns }
;;

let mark_ready t task =
  match task.phase with
  | Waiting | Ready ->
    task.phase <- Ready;
    if not task.ready_queued
    then (
      task.ready_queued <- true;
      Queue.push task.id t.ready)
  | Frozen | Failed _ | Removed -> ()
;;

let make_task (type s) (module M : TASK with type state = s) ~epoch =
  { id = M.id
  ; code_hash = M.code_hash
  ; schema_version = M.schema_version
  ; config_digest = ""
  ; epoch
  ; phase = Ready
  ; wait = empty_wait
  ; pending_rev = []
  ; ready_queued = false
  ; packed = Pack { module_ = (module M); state = M.initial }
  }
;;

let task_of_module (type s) (module M : TASK with type state = s) ~epoch =
  make_task (module M) ~epoch
;;

let task_of_parametric
      (type c s)
      (module M : PARAMETRIC_TASK with type config = c and type state = s)
      ~id
      ~(config : c)
      ~epoch
  =
  { id
  ; code_hash = M.code_hash
  ; schema_version = M.schema_version
  ; config_digest = M.config_digest config
  ; epoch
  ; phase = Ready
  ; wait = empty_wait
  ; pending_rev = []
  ; ready_queued = false
  ; packed = Param_pack { pmodule = (module M); id; config = Obj.repr config; pstate = M.initial ~id config }
  }
;;

let create tasks =
  let t =
    { tasks = Hashtbl.create 16
    ; order = []
    ; ready = Queue.create ()
    ; sources = Hashtbl.create 16
    ; effects_rev = []
    ; failures = []
    }
  in
  List.iter
    (fun task ->
      if Hashtbl.mem t.tasks task.id
      then invalid_arg (Printf.sprintf "duplicate task id %s" task.id);
      Hashtbl.add t.tasks task.id task;
      Queue.push task.id t.ready;
      task.phase <- Ready;
      task.ready_queued <- true)
    tasks;
  { t with order = List.map (fun task -> task.id) tasks }
;;

let add_task t task =
  if Hashtbl.mem t.tasks task.id
  then invalid_arg (Printf.sprintf "duplicate task id %s" task.id);
  Hashtbl.add t.tasks task.id task;
  t.order <- t.order @ [ task.id ];
  mark_ready t task
;;

let find_task t id = Hashtbl.find_opt t.tasks id

let publish t ~source (event : task_event) =
  match Hashtbl.find_opt t.sources source with
  | None -> 0
  | Some tasks ->
    let marked = ref 0 in
    List.iter
      (fun task ->
        match task.phase with
        | Waiting | Ready ->
          task.pending_rev <- event :: task.pending_rev;
          incr marked;
          mark_ready t task
        | Frozen -> ()
        | Failed _ | Removed -> ())
      tasks;
    !marked
;;

let publish_task t ~task_id (event : task_event) =
  match Hashtbl.find_opt t.tasks task_id with
  | None -> false
  | Some task ->
    (match task.phase with
     | Waiting | Ready ->
       task.pending_rev <- event :: task.pending_rev;
       mark_ready t task;
       true
     | Frozen -> false
     | Failed _ | Removed -> false)
;;

let due_deadline task now_ns =
  match task.phase, task.wait.deadline_ns with
  | (Waiting | Ready), Some deadline when Int64.compare deadline now_ns <= 0 -> true
  | _ -> false
;;

let fire_timers t ~now_ns =
  Hashtbl.iter
    (fun _ task ->
      if due_deadline task now_ns
      then (
        task.pending_rev <- Timer { deadline_ns = now_ns } :: task.pending_rev;
        mark_ready t task))
    t.tasks
;;

let run_one t task =
  task.ready_queued <- false;
  match task.phase with
  | Ready ->
    task.phase <- Waiting;
    let events = List.rev task.pending_rev in
    task.pending_rev <- [];
    (match task.packed with
     | Pack core ->
       let module M = (val core.module_ : TASK with type state = _) in
       (match M.step core.state events with
        | state, effects, wait ->
          core.state <- state;
          if effects <> []
          then t.effects_rev <- (task.id, task.epoch, effects) :: t.effects_rev;
          install_wait t task wait
        | exception exn ->
          let msg = Printexc.to_string exn in
          task.phase <- Failed msg;
          t.failures <- (task.id, msg) :: t.failures;
          remove_all_subscriptions t task)
     | Param_pack core ->
       let module M = (val core.pmodule : PARAMETRIC_TASK with type state = _) in
       (match M.step ~id:core.id (Obj.obj core.config : M.config) core.pstate events with
        | state, effects, wait ->
          core.pstate <- state;
          if effects <> []
          then t.effects_rev <- (task.id, task.epoch, effects) :: t.effects_rev;
          install_wait t task wait
        | exception exn ->
          let msg = Printexc.to_string exn in
          task.phase <- Failed msg;
          t.failures <- (task.id, msg) :: t.failures;
          remove_all_subscriptions t task))
  | Waiting | Frozen | Failed _ | Removed -> ()
;;

let rec run_ready t =
  match Queue.pop t.ready with
  | exception Queue.Empty -> ()
  | id ->
    (match Hashtbl.find_opt t.tasks id with
     | None -> ()
     | Some task ->
       if task.phase = Ready then run_one t task;
       run_ready t)
;;

let advance_to t ~now_ns =
  fire_timers t ~now_ns;
  run_ready t
;;

(** Earliest deadline among live waiting/ready tasks, in insertion order to
    keep tie-breaking deterministic. *)
let next_deadline t =
  List.fold_left
    (fun acc id ->
      match Hashtbl.find_opt t.tasks id with
      | Some { phase = (Waiting | Ready); wait = { deadline_ns = Some d; _ }; _ } ->
        (match acc with
         | None -> Some d
         | Some cur when Int64.compare d cur < 0 -> Some d
         | Some _ -> acc)
      | _ -> acc)
    None
    t.order
;;

let drain_effects t =
  let out = List.rev t.effects_rev in
  t.effects_rev <- [];
  out
;;

let drain_failures t =
  let out = List.rev t.failures in
  t.failures <- [];
  out
;;

let phase_of t id =
  match Hashtbl.find_opt t.tasks id with
  | None -> None
  | Some task -> Some task.phase
;;

let tasks t = List.filter_map (Hashtbl.find_opt t.tasks) t.order

type snapshot =
  { task_id : string
  ; config_digest : string
  ; envelope : state_envelope
  ; wait : wait
  ; epoch : int64
  }

let encode_payload task =
  match task.packed with
  | Pack core ->
    let module M = (val core.module_ : TASK with type state = _) in
    M.encode_state core.state
  | Param_pack core ->
    let module M = (val core.pmodule : PARAMETRIC_TASK with type state = _) in
    M.encode_state core.pstate
;;

let export_task t id : (snapshot, string) result =
  match Hashtbl.find_opt t.tasks id with
  | None -> Error (Printf.sprintf "unknown task %s" id)
  | Some task ->
    (try
       let payload = encode_payload task in
       if String.length payload > max_snapshot_bytes
       then
         Error
           (Printf.sprintf
              "task %s snapshot %d bytes exceeds %d budget"
              task.id
              (String.length payload)
              max_snapshot_bytes)
       else
         Ok
           { task_id = task.id
           ; config_digest = task.config_digest
           ; envelope =
               { code_hash = task.code_hash
               ; schema_version = task.schema_version
               ; payload
               }
           ; wait = task.wait
           ; epoch = task.epoch
           }
     with
     | exn -> Error ("snapshot encode: " ^ Printexc.to_string exn))
;;

let freeze t id =
  match Hashtbl.find_opt t.tasks id with
  | None -> Error (Printf.sprintf "unknown task %s" id)
  | Some task ->
    (match task.phase with
     | Failed msg -> Error ("task failed: " ^ msg)
     | Removed -> Error "task removed"
     | Ready -> Error "task has runnable work; drain cycle before freezing"
     | Waiting ->
       task.phase <- Frozen;
       remove_all_subscriptions t task;
       (match export_task t id with
        | Ok snap -> Ok snap
        | Error e ->
          task.phase <- Waiting;
          List.iter (add_subscription t task) task.wait.sources;
          Error e)
     | Frozen ->
       (match export_task t id with
        | Ok snap -> Ok snap
        | Error e -> Error e))
;;

let thaw t id =
  match Hashtbl.find_opt t.tasks id with
  | None -> false
  | Some task ->
    (match task.phase with
     | Frozen ->
       task.phase <- Waiting;
       List.iter (add_subscription t task) task.wait.sources;
       if task.pending_rev <> [] then mark_ready t task;
       true
     | _ -> false)
;;

let remove_task t id =
  match Hashtbl.find_opt t.tasks id with
  | None -> false
  | Some task ->
    remove_all_subscriptions t task;
    task.phase <- Removed;
    Hashtbl.remove t.tasks id;
    t.order <- List.filter (fun x -> not (String.equal x id)) t.order;
    true
;;

(** Install a static task module from a snapshot. *)
let import_task
      (type s)
      t
      (module M : TASK with type state = s)
      ?(frozen = false)
      (snapshot : snapshot)
  =
  if (not (String.equal snapshot.task_id ""))
     && not (String.equal M.id snapshot.task_id)
  then Error "state task id mismatch"
  else if not (String.equal M.code_hash snapshot.envelope.code_hash)
  then Error "state code hash mismatch"
  else if M.schema_version <> snapshot.envelope.schema_version
  then Error "state schema version mismatch"
  else if Hashtbl.mem t.tasks M.id
  then Error (Printf.sprintf "task %s already exists on target" M.id)
  else (
    try
      let state = M.decode_state snapshot.envelope.payload in
      let task =
        { id = M.id
        ; code_hash = M.code_hash
        ; schema_version = M.schema_version
        ; config_digest = ""
        ; epoch = snapshot.epoch
        ; phase = (if frozen then Frozen else Waiting)
        ; wait = empty_wait
        ; pending_rev = []
        ; ready_queued = false
        ; packed = Pack { module_ = (module M); state }
        }
      in
      Hashtbl.add t.tasks task.id task;
      t.order <- t.order @ [ task.id ];
      if frozen
      then
        task.wait
        <- { sources = List.sort_uniq String.compare snapshot.wait.sources
           ; deadline_ns = snapshot.wait.deadline_ns
           }
      else install_wait t task snapshot.wait;
      Ok task.id
    with
    | exn -> Error (Printexc.to_string exn))
;;

(** Install a parameterized task instance from a snapshot after validating
    task id, code/schema and configuration digest. *)
let import_parametric_task
      (type c s)
      t
      (module M : PARAMETRIC_TASK with type config = c and type state = s)
      ~id
      ~(config : c)
      ?(frozen = false)
      (snapshot : snapshot)
  =
  let digest = M.config_digest config in
  if not (String.equal snapshot.task_id id)
  then Error "state task id mismatch"
  else if not (String.equal M.code_hash snapshot.envelope.code_hash)
  then Error "state code hash mismatch"
  else if M.schema_version <> snapshot.envelope.schema_version
  then Error "state schema version mismatch"
  else if not (String.equal digest snapshot.config_digest)
  then Error "state config digest mismatch"
  else if Hashtbl.mem t.tasks id
  then Error (Printf.sprintf "task %s already exists on target" id)
  else (
    try
      let state = M.decode_state ~id config snapshot.envelope.payload in
      let task =
        { id
        ; code_hash = M.code_hash
        ; schema_version = M.schema_version
        ; config_digest = digest
        ; epoch = snapshot.epoch
        ; phase = (if frozen then Frozen else Waiting)
        ; wait = empty_wait
        ; pending_rev = []
        ; ready_queued = false
        ; packed =
            Param_pack
              { pmodule = (module M)
              ; id
              ; config = Obj.repr config
              ; pstate = state
              }
        }
      in
      Hashtbl.add t.tasks task.id task;
      t.order <- t.order @ [ task.id ];
      if frozen
      then
        task.wait
        <- { sources = List.sort_uniq String.compare snapshot.wait.sources
           ; deadline_ns = snapshot.wait.deadline_ns
           }
      else install_wait t task snapshot.wait;
      Ok task.id
    with
    | exn -> Error (Printexc.to_string exn))
;;

(** Replace a failed task with a fresh instance from [M.initial]. Used by the
    supervisor after task-level fault containment; the new task starts in the
    normal ready state and the caller must reconcile external state before it
    trades. *)
let restart_task
      (type s)
      t
      (module M : TASK with type state = s)
      ~epoch
  =
  (match Hashtbl.find_opt t.tasks M.id with
   | Some old -> remove_all_subscriptions t old
   | None -> ());
  let task = make_task (module M) ~epoch in
  Hashtbl.replace t.tasks M.id task;
  if not (List.exists (String.equal M.id) t.order)
  then t.order <- t.order @ [ M.id ];
  mark_ready t task;
  task.id
;;
