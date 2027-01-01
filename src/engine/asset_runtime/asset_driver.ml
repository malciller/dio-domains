(** Event-driven asset driver with durable outbox and account executor boundary.

    The driver owns one task scheduler, one task state and one account executor
    boundary. It never exposes the task state to I/O adapters: market/order
    events enter as [task_event] values and only semantic effects leave through
    the durable outbox and executor.

    The executor may be local ([Runtime_executor.t], used by single-process
    tests) or an out-of-process [Runtime_executor_process.t] service. Both are
    reached through the same [executor_ops] record so the driver has one effect
    and ownership path. *)

open Dio_runtime
open Runtime_protocol

type executor_ops =
  { advance_fence : task_id:string -> epoch:int64 -> (int64, int64) result
  ; accept : intent -> (Runtime_executor.accept_result, string) result
  ; drain_events : unit -> order_event list
  ; pending_intents : unit -> intent list
  ; reconcile_all : unit -> (unit, string) result
  }

let ops_of_executor (ex : Runtime_executor.t) : executor_ops =
  { advance_fence = (fun ~task_id ~epoch -> Runtime_executor.advance_fence ex ~task_id ~epoch)
  ; accept = (fun intent -> Ok (Runtime_executor.accept ex intent))
  ; drain_events = (fun () -> Runtime_executor.drain_events ex)
  ; pending_intents = (fun () -> Runtime_executor.pending_intents ex)
  ; reconcile_all = (fun () -> Runtime_executor.reconcile_all ex)
  }
;;

let ops_of_process (proc : Runtime_executor_process.t) : executor_ops =
  { advance_fence = (fun ~task_id ~epoch ->
      Runtime_executor_process.advance_fence proc ~task_id ~epoch)
  ; accept = (fun intent ->
      match Runtime_executor_process.call proc (Accept intent) with
      | Ok (RAccept res) -> Ok res
      | Ok (RError reason) -> Error reason
      | Ok _ -> Error "unexpected executor process reply"
      | Error reason -> Error reason)
  ; drain_events = (fun () -> Runtime_executor_process.drain_events proc)
  ; pending_intents = (fun () -> Runtime_executor_process.pending_intents proc)
  ; reconcile_all = (fun () -> Runtime_executor_process.reconcile_all proc)
  }
;;

type t =
  { task_id : string
  ; epoch : int64
  ; scheduler : Runtime_scheduler.t
  ; outbox : Runtime_outbox.t
  ; ops : executor_ops
  ; remote_process : Runtime_executor_process.t option
  ; on_effects : (effect list -> unit) option
  ; on_event : (task_event -> unit) option
  ; mutable halted : string option
  }

let create_with_ops
      ~task_id
      ~epoch
      ~config
      ~scheduler
      ~outbox_path
      ~(ops : executor_ops)
      ?remote_process
      ?on_effects
      ?on_event
      ?(durable = true)
      ()
  =
  match Runtime_outbox.create ~durable ~journal_path:outbox_path () with
  | Error e -> Error ("outbox: " ^ e)
  | Ok outbox ->
    if Option.is_some (Runtime_scheduler.find_task scheduler task_id)
    then Error ("task already present: " ^ task_id)
    else (
      match ops.advance_fence ~task_id ~epoch with
      | Error current ->
        Error (Printf.sprintf "executor fence rejected epoch %Ld (current %Ld)" epoch current)
      | Ok _ ->
        Runtime_scheduler.add_task
          scheduler
          (Asset_task.task ~id:task_id ~config ~epoch);
        Runtime_scheduler.run_ready scheduler;
        Ok
          { task_id
          ; epoch
          ; scheduler
          ; outbox
          ; ops
          ; remote_process
          ; on_effects
          ; on_event
          ; halted = None
          })
;;

let create
      ~task_id
      ~epoch
      ~config
      ~scheduler
      ~outbox_path
      ~executor
      ?on_effects
      ?on_event
      ?(durable = true)
      ()
  =
  create_with_ops
    ~task_id
    ~epoch
    ~config
    ~scheduler
    ~outbox_path
    ~ops:(ops_of_executor executor)
    ?on_effects
    ?on_event
    ~durable
    ()
;;

let create_remote
      ~task_id
      ~epoch
      ~config
      ~scheduler
      ~outbox_path
      ~process
      ?on_effects
      ?on_event
      ?(durable = true)
      ()
  =
  create_with_ops
    ~task_id
    ~epoch
    ~config
    ~scheduler
    ~outbox_path
    ~ops:(ops_of_process process)
    ~remote_process:process
    ?on_effects
    ?on_event
    ~durable
    ()
;;

let ack_outbox drv effect_id =
  let entries = Runtime_outbox.pending drv.outbox in
  List.iter
    (fun (e : Runtime_outbox.entry) ->
      if String.equal e.task_id drv.task_id && Int64.equal e.effect_id effect_id
      then ignore (Runtime_outbox.ack drv.outbox e))
    entries
;;

let submit_effects drv effects =
  let outcomes = ref [] in
  let emitted = ref [] in
  List.iter
    (fun (task_id, epoch, effects) ->
      if String.equal task_id drv.task_id
      then (
        emitted := !emitted @ effects;
        List.iter
          (fun (effect : effect) ->
            if Option.is_none drv.halted
            then
              match Runtime_outbox.add drv.outbox ~task_id ~owner_epoch:epoch effect with
              | Runtime_outbox.Conflict _ -> drv.halted <- Some "outbox conflict"
              | Runtime_outbox.Added entry | Runtime_outbox.Existing entry ->
                let intent = Runtime_outbox.intent_of_entry entry in
                (match drv.ops.accept intent with
                 | Ok
                     (Runtime_executor.Accepted ev
                      | Runtime_executor.Duplicate ev
                      | Runtime_executor.Rejected ev) ->
                   outcomes := !outcomes @ [ ev ]
                 | Ok (Runtime_executor.Conflict { reason; _ }) ->
                   drv.halted <- Some ("executor conflict: " ^ reason)
                 | Ok (Runtime_executor.Stale_epoch _) ->
                   drv.halted <- Some "stale executor epoch"
                 | Ok Runtime_executor.No_fence ->
                   drv.halted <- Some "executor has no ownership fence"
                 | Error reason -> drv.halted <- Some ("executor unavailable: " ^ reason)))
          effects))
    effects;
  (match drv.on_effects, !emitted with
   | Some f, (_ :: _ as effs) -> f effs
   | _ -> ());
  List.iter
    (fun (ev : order_event) ->
      ack_outbox drv ev.effect_id;
      ignore (Runtime_scheduler.publish drv.scheduler ~source:"order" (Order ev)))
    !outcomes
;;

let rec drain_rounds drv remaining =
  if Option.is_some drv.halted
  then ()
  else if remaining <= 0
  then drv.halted <- Some "effect dispatch did not quiesce"
  else (
    let effects = Runtime_scheduler.drain_effects drv.scheduler in
    if effects = []
    then ()
    else (
      submit_effects drv effects;
      if Option.is_none drv.halted
      then (
        Runtime_scheduler.run_ready drv.scheduler;
        drain_rounds drv (remaining - 1))))
;;

let dispatch_effects drv = drain_rounds drv 16

let restore_with_ops
      ~epoch
      ~config
      ~scheduler
      ~snapshot
      ~outbox_path
      ~(ops : executor_ops)
      ?remote_process
      ?on_effects
      ?on_event
      ?(durable = true)
      ?(warmup_first = false)
      ()
  =
  let task_id = snapshot.Runtime_scheduler.task_id in
  let snapshot = { snapshot with epoch } in
  match Runtime_outbox.create ~durable ~journal_path:outbox_path () with
  | Error e -> Error ("outbox: " ^ e)
  | Ok outbox ->
    (match Asset_task.import scheduler ~id:task_id ~config ~frozen:true snapshot with
     | Error e -> Error ("task import: " ^ e)
     | Ok _ ->
       (match ops.advance_fence ~task_id ~epoch with
        | Error current ->
          Error
            (Printf.sprintf
               "executor fence rejected epoch %Ld (current %Ld)"
               epoch
               current)
        | Ok _ ->
          if not (Runtime_scheduler.thaw scheduler task_id)
          then Error "restored task did not activate"
          else
            let drv =
              { task_id
              ; epoch
              ; scheduler
              ; outbox
              ; ops
              ; remote_process
              ; on_effects
              ; on_event
              ; halted = None
              }
            in
            (* Replay the task outbox at the new epoch. *)
            ignore
              (Runtime_scheduler.publish
                 scheduler
                 ~source:"control"
                 (Control "replay_outbox"));
            Runtime_scheduler.run_ready scheduler;
            dispatch_effects drv;
            (match drv.halted with
             | Some reason -> Error reason
             | None ->
               if warmup_first
               then (
                 ignore
                   (Runtime_scheduler.publish
                      scheduler
                      ~source:"control"
                      (Control "warmup"));
                 Runtime_scheduler.run_ready scheduler;
                 ignore (Runtime_scheduler.drain_effects scheduler));
               Ok drv)))
;;

let restore
      ~epoch
      ~config
      ~scheduler
      ~snapshot
      ~outbox_path
      ~executor
      ?on_effects
      ?on_event
      ?(durable = true)
      ?(warmup_first = false)
      ()
  =
  restore_with_ops
    ~epoch
    ~config
    ~scheduler
    ~snapshot
    ~outbox_path
    ~ops:(ops_of_executor executor)
    ?on_effects
    ?on_event
    ~durable
    ~warmup_first
    ()
;;

let restore_remote
      ~epoch
      ~config
      ~scheduler
      ~snapshot
      ~outbox_path
      ~process
      ?on_effects
      ?on_event
      ?(durable = true)
      ?(warmup_first = false)
      ()
  =
  restore_with_ops
    ~epoch
    ~config
    ~scheduler
    ~snapshot
    ~outbox_path
    ~ops:(ops_of_process process)
    ~remote_process:process
    ?on_effects
    ?on_event
    ~durable
    ~warmup_first
    ()
;;

let advance drv ~now_ns =
  if Option.is_none drv.halted
  then (
    Runtime_scheduler.advance_to drv.scheduler ~now_ns;
    dispatch_effects drv)
;;

let publish_market drv ~source ~seq payload =
  if Option.is_none drv.halted
  then (
    let event = Market { source; seq; payload } in
    (match drv.on_event with
     | Some f -> f event
     | None -> ());
    ignore (Runtime_scheduler.publish drv.scheduler ~source event);
    Runtime_scheduler.run_ready drv.scheduler;
    dispatch_effects drv)
;;

let publish_order drv (ev : order_event) =
  if Option.is_none drv.halted
  then (
    let event = Order ev in
    (match drv.on_event with
     | Some f -> f event
     | None -> ());
    ack_outbox drv ev.effect_id;
    ignore (Runtime_scheduler.publish drv.scheduler ~source:"order" event);
    Runtime_scheduler.run_ready drv.scheduler;
    dispatch_effects drv)
;;

(** Poll the executor boundary for terminal outcomes recorded outside the
    in-process accept path (venue fills, reconciliation). *)
let poll_order_events drv =
  if Option.is_none drv.halted
  then (
    let events = drv.ops.drain_events () in
    List.iter (fun ev -> publish_order drv ev) events;
    List.length events)
  else 0
;;

let reconcile_executor drv =
  if Option.is_none drv.halted
  then (
    match drv.ops.reconcile_all () with
    | Error e -> drv.halted <- Some ("executor reconcile: " ^ e)
    | Ok () -> ());
  poll_order_events drv
;;

let control drv ctrl =
  if Option.is_none drv.halted
  then (
    let event = Control ctrl in
    (match drv.on_event with
     | Some f -> f event
     | None -> ());
    ignore (Runtime_scheduler.publish drv.scheduler ~source:"control" event);
    Runtime_scheduler.run_ready drv.scheduler;
    dispatch_effects drv)
;;

let snapshot drv = Runtime_scheduler.freeze drv.scheduler drv.task_id

let state_of drv =
  match Runtime_scheduler.find_task drv.scheduler drv.task_id with
  | None -> None
  | Some _ ->
    (match Runtime_scheduler.export_task drv.scheduler drv.task_id with
     | Error _ -> None
     | Ok snap ->
       (try Some (Asset_codec.decode snap.envelope.payload) with
        | _ -> None))
;;

let close drv = Runtime_outbox.close drv.outbox

let close_remote drv =
  close drv;
  match drv.remote_process with
  | Some proc -> ignore (Runtime_executor_process.shutdown proc)
  | None -> ()
;;
