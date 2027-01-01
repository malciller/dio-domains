(** Live task migration between schedulers.

    The ordering is the fencing contract from the design:
      freeze source -> load target (inactive/frozen) -> advance executor fence
      -> activate target -> commit by removing source.

    Source may resume only when the target never became active and the fence
    either did not advance or failed before advancing. Once the fence advances,
    the source is never resumed: target activation failure is [Needs_recovery],
    not a rollback that could create a second owner. *)

type fence_result =
  | Fence_advanced
  | Fence_failed of string
  | Fence_unknown of string

type target =
  { load : Runtime_scheduler.snapshot -> (unit, string) result
  ; activate : unit -> (unit, string) result
  ; abort : unit -> unit
  }

type outcome =
  | Committed of
      { epoch : int64
      ; snapshot : Runtime_scheduler.snapshot
      }
  | Aborted of
      { reason : string
      ; source_restored : bool
      }
  | Needs_recovery of
      { reason : string
      ; epoch : int64
      ; snapshot : Runtime_scheduler.snapshot
      }
  | Invalid of string

let migrate
      ~task_id
      ~new_epoch
      ~(source : Runtime_scheduler.t)
      ~(fence : task_id:string -> epoch:int64 -> fence_result)
      ~(target : target)
  =
  match Runtime_scheduler.freeze source task_id with
  | Error reason -> Aborted { reason; source_restored = true }
  | Ok snapshot ->
    if Int64.compare new_epoch snapshot.epoch <= 0
    then (
      ignore (Runtime_scheduler.thaw source task_id);
      Invalid "new epoch must exceed current task epoch")
    else (
      let next_snapshot = { snapshot with epoch = new_epoch } in
      match target.load next_snapshot with
      | Error reason ->
        ignore (Runtime_scheduler.thaw source task_id);
        Aborted { reason; source_restored = true }
      | Ok () ->
        (match fence ~task_id ~epoch:new_epoch with
         | Fence_failed reason ->
           target.abort ();
           ignore (Runtime_scheduler.thaw source task_id);
           Aborted { reason; source_restored = true }
         | Fence_unknown reason ->
           Needs_recovery { reason; epoch = new_epoch; snapshot = next_snapshot }
         | Fence_advanced ->
           (match target.activate () with
            | Ok () ->
              ignore (Runtime_scheduler.remove_task source task_id);
              Committed { epoch = new_epoch; snapshot = next_snapshot }
            | Error reason ->
              Needs_recovery { reason; epoch = new_epoch; snapshot = next_snapshot })))
;;

(** Production handover with post-fence reconciliation and feed warmup.
    [reconcile] resolves executor/venue pending intents at the new epoch;
    [warmup] confirms feed cursors and rebuilt derived state. Both run while
    the target task is still frozen. Any failure after the fence advances is
    [Needs_recovery], never a rollback to a second owner. *)
let migrate_with_recovery
      ~task_id
      ~new_epoch
      ~(source : Runtime_scheduler.t)
      ~(fence : task_id:string -> epoch:int64 -> fence_result)
      ~(reconcile : epoch:int64 -> (unit, string) result)
      ~(warmup : epoch:int64 -> (unit, string) result)
      ~(target : target)
  =
  match Runtime_scheduler.freeze source task_id with
  | Error reason -> Aborted { reason; source_restored = true }
  | Ok snapshot ->
    if Int64.compare new_epoch snapshot.epoch <= 0
    then (
      ignore (Runtime_scheduler.thaw source task_id);
      Invalid "new epoch must exceed current task epoch")
    else (
      let next_snapshot = { snapshot with epoch = new_epoch } in
      match target.load next_snapshot with
      | Error reason ->
        ignore (Runtime_scheduler.thaw source task_id);
        Aborted { reason; source_restored = true }
      | Ok () ->
        (match fence ~task_id ~epoch:new_epoch with
         | Fence_failed reason ->
           target.abort ();
           ignore (Runtime_scheduler.thaw source task_id);
           Aborted { reason; source_restored = true }
         | Fence_unknown reason ->
           Needs_recovery { reason; epoch = new_epoch; snapshot = next_snapshot }
         | Fence_advanced ->
           (match reconcile ~epoch:new_epoch with
            | Error reason ->
              Needs_recovery { reason = "reconcile: " ^ reason; epoch = new_epoch; snapshot = next_snapshot }
            | Ok () ->
              (match warmup ~epoch:new_epoch with
               | Error reason ->
                 Needs_recovery
                   { reason = "warmup: " ^ reason; epoch = new_epoch; snapshot = next_snapshot }
               | Ok () ->
                 (match target.activate () with
                  | Ok () ->
                    ignore (Runtime_scheduler.remove_task source task_id);
                    Committed { epoch = new_epoch; snapshot = next_snapshot }
                  | Error reason ->
                    Needs_recovery { reason; epoch = new_epoch; snapshot = next_snapshot })))))
;;
