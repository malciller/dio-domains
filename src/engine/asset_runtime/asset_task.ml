(** Production task module adapter for {!Asset_types.t}. *)

open Dio_runtime
open Runtime_scheduler
open Asset_types

module Task : PARAMETRIC_TASK with type config = Asset_types.config and type state = Asset_types.t = struct
  type config = Asset_types.config
  type state = Asset_types.t

  let code_hash = Asset_types.code_hash
  let schema_version = Asset_types.schema_version
  let config_digest = Asset_types.config_digest
  let initial = Asset_types.initial

  let encode_state = Asset_codec.encode

  let decode_state ~id config raw =
    let s = Asset_codec.decode raw in
    if not (String.equal s.task_id id)
    then failwith "asset state task id mismatch";
    if not (String.equal s.config_digest (Asset_types.config_digest config))
    then failwith "asset state config digest mismatch";
    if not (Asset_types.invariant s)
    then failwith "asset state invariant violation";
    s
  ;;

  let step ~id:_ config state events = Asset_decide.step state config events
end

let task ~id ~config ~epoch =
  Runtime_scheduler.task_of_parametric (module Task) ~id ~config ~epoch
;;

let import sched ~id ~config ~frozen snapshot =
  Runtime_scheduler.import_parametric_task sched (module Task) ~id ~config ~frozen snapshot
;;
