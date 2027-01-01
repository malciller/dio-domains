(** Client for the deployed v2 account executor service.

    Production spawns [dio-executor] as a separate executable via
    [Unix.create_process] (never [fork] after OCaml domains exist), talks to it
    over a Unix domain socket using the framed [Runtime_executor_process]
    command/reply records, and maps it into [Asset_driver.executor_ops]. The
    service owns the durable journal, ownership fence, idempotent accepts and
    venue reconciliation; the trading domain owns none of that state. *)

open Dio_runtime
open Dio_asset_runtime

type t =
  { pid : int
  ; socket_path : string
  ; fd : Unix.file_descr
  ; mutable alive : bool
  }

let next_socket_id = Atomic.make 0

let socket_path_for () =
  let id = Atomic.fetch_and_add next_socket_id 1 in
  Filename.concat
    (Filename.get_temp_dir_name ())
    (Printf.sprintf "dio-executor-%d-%d.sock" (Unix.getpid ()) id)
;;

let executable_path () =
  match Sys.getenv_opt "DIO_EXECUTOR_BIN" with
  | Some p when p <> "" -> p
  | _ ->
    let dir = Filename.dirname Sys.executable_name in
    let candidates =
      [ Filename.concat dir "dio-executor"
      ; Filename.concat dir "executor.exe"
      ; Filename.concat dir "executor"
      ; "dio-executor"
      ]
    in
    (match List.find_opt Sys.file_exists candidates with
     | Some p -> p
     | None -> "dio-executor")
;;

let env_with_token token =
  let prefix = "DIO_EXECUTOR_TOKEN=" in
  let base =
    Array.to_list (Unix.environment ())
    |> List.filter (fun s ->
      String.length s < String.length prefix
      || not (String.equal (String.sub s 0 (String.length prefix)) prefix))
  in
  Array.of_list
    (match token with
     | Some t -> (prefix ^ t) :: base
     | None -> base)
;;

let reap t =
  if not t.alive
  then true
  else (
    try
      match Unix.waitpid [ Unix.WNOHANG ] t.pid with
      | 0, _ -> false
      | _ ->
        t.alive <- false;
        true
    with
    | Unix.Unix_error (Unix.ECHILD, _, _) ->
      t.alive <- false;
      true)
;;

let read_frame_blocking fd =
  match Runtime_executor_process.read_frame fd with
  | Ok raw -> Ok raw
  | Error e -> Error e
;;

let call t (cmd : Runtime_executor_process.command) : (Runtime_executor_process.reply, string) result =
  if reap t
  then Error "executor service is not alive"
  else (
    let raw = Runtime_executor_process.encode_command cmd in
    try
      Runtime_executor_process.write_frame t.fd raw;
      match read_frame_blocking t.fd with
      | Error e -> Error e
      | Ok reply_raw ->
        (try Ok (Runtime_executor_process.decode_reply reply_raw) with
         | exn -> Error (Printexc.to_string exn))
    with
    | exn -> Error (Printexc.to_string exn))
;;

(** Start the deployed executor executable for one venue/symbol partition. *)
let spawn
      ?(durable = true)
      ?(token = fun () -> Asset_auth.token ())
      ~exchange
      ~symbol
      ~journal_path
      ()
  : (t, string) result
  =
  let socket_path = socket_path_for () in
  let exe = executable_path () in
  let args =
    [ exe
    ; "--exchange"
    ; exchange
    ; "--symbol"
    ; symbol
    ; "--journal"
    ; journal_path
    ; "--socket"
    ; socket_path
    ; "--durable"
    ; (if durable then "1" else "0")
    ]
  in
  let argv = Array.of_list args in
  let env = env_with_token (token ()) in
  let pid =
    try Unix.create_process_env exe argv env Unix.stdin Unix.stdout Unix.stderr with
    | exn ->
      failwith
        (Printf.sprintf "cannot start executor executable %s: %s" exe (Printexc.to_string exn))
  in
  let deadline = Unix.gettimeofday () +. 10.0 in
  let rec connect () =
    if Unix.gettimeofday () >= deadline
    then Error "executor socket connect timeout"
    else
      try
        let fd = Unix.socket Unix.PF_UNIX Unix.SOCK_STREAM 0 in
        Unix.connect fd (Unix.ADDR_UNIX socket_path);
        Ok fd
      with
      | Unix.Unix_error ((Unix.ENOENT | Unix.ECONNREFUSED), _, _) ->
        Thread.delay 0.01;
        connect ()
      | exn -> Error (Printexc.to_string exn)
  in
  match connect () with
  | Error e ->
    (try Unix.kill pid Sys.sigkill with
     | _ -> ());
    (try ignore (Unix.waitpid [] pid) with
     | _ -> ());
    Error e
  | Ok fd ->
    (match
       try Ok (Runtime_executor_process.read_frame fd) with
       | exn -> Error (Printexc.to_string exn)
     with
     | Ok (Ok raw) ->
       (match Runtime_executor_process.decode_reply raw with
        | Runtime_executor_process.RUnit ->
          Ok { pid; socket_path; fd; alive = true }
        | Runtime_executor_process.RError e ->
          (try Unix.close fd with
           | _ -> ());
          (try Unix.kill pid Sys.sigkill with
           | _ -> ());
          (try ignore (Unix.waitpid [] pid) with
           | _ -> ());
          Error e
        | _ ->
          (try Unix.close fd with
           | _ -> ());
          Error "unexpected executor startup reply")
     | Ok (Error e) | Error e ->
       (try Unix.close fd with
        | _ -> ());
       (try Unix.kill pid Sys.sigkill with
        | _ -> ());
       (try ignore (Unix.waitpid [] pid) with
        | _ -> ());
       Error e)
;;

let advance_fence t ~task_id ~epoch =
  match call t (Runtime_executor_process.Advance_fence { task_id; epoch }) with
  | Ok (Runtime_executor_process.RFence (Runtime_executor_process.Fence_ok e)) -> Ok e
  | Ok (Runtime_executor_process.RFence (Runtime_executor_process.Fence_rejected current)) -> Error current
  | Ok (Runtime_executor_process.RError _) -> Error (-1L)
  | Ok _ -> Error (-1L)
  | Error _ -> Error (-1L)
;;

let accept t intent =
  match call t (Runtime_executor_process.Accept intent) with
  | Ok (Runtime_executor_process.RAccept res) -> Ok res
  | Ok (Runtime_executor_process.RError reason) -> Error reason
  | Ok _ -> Error "unexpected executor reply"
  | Error reason -> Error reason
;;

let record_venue_event t ~task_id kind =
  match call t (Runtime_executor_process.Record_venue_event { task_id; kind }) with
  | Ok (Runtime_executor_process.REvent r) -> r
  | Ok (Runtime_executor_process.RError e) -> Error e
  | Ok _ -> Error "unexpected executor reply"
  | Error e -> Error e
;;

let pending_intents t =
  match call t Runtime_executor_process.Pending with
  | Ok (Runtime_executor_process.RPending intents) -> intents
  | _ -> []
;;

let reconcile_all t =
  match call t Runtime_executor_process.Reconcile_all with
  | Ok (Runtime_executor_process.RReconcile r) -> r
  | Ok (Runtime_executor_process.RError e) -> Error e
  | Ok _ -> Error "unexpected reconcile reply"
  | Error e -> Error e
;;

let drain_events t =
  match call t Runtime_executor_process.Drain_events with
  | Ok (Runtime_executor_process.REvents evs) -> evs
  | _ -> []
;;

let current_fence t ~task_id =
  match call t (Runtime_executor_process.Current_fence task_id) with
  | Ok (Runtime_executor_process.RFenceValue opt) -> opt
  | _ -> None
;;

let shutdown t =
  let result =
    if t.alive
    then
      match call t Runtime_executor_process.Shutdown with
      | Ok Runtime_executor_process.RUnit -> Ok ()
      | Ok (Runtime_executor_process.RError e) -> Error e
      | Ok _ -> Error "unexpected shutdown reply"
      | Error e -> Error e
    else Ok ()
  in
  (try Unix.close t.fd with
   | _ -> ());
  (try Sys.remove t.socket_path with
   | _ -> ());
  (try
     let _, _ = Unix.waitpid [] t.pid in
     t.alive <- false
   with
   | _ -> t.alive <- false);
  result
;;

let kill t =
  if t.alive
  then (
    (try Unix.kill t.pid Sys.sigkill with
     | _ -> ());
    (try Unix.close t.fd with
     | _ -> ());
    (try Sys.remove t.socket_path with
     | _ -> ());
    (try
       let _, _ = Unix.waitpid [] t.pid in
       t.alive <- false
     with
     | _ -> t.alive <- false))
;;

let ops_of_service t : Asset_driver.executor_ops =
  { Asset_driver.advance_fence = (fun ~task_id ~epoch -> advance_fence t ~task_id ~epoch)
  ; accept = (fun intent -> accept t intent)
  ; drain_events = (fun () -> drain_events t)
  ; pending_intents = (fun () -> pending_intents t)
  ; reconcile_all = (fun () -> reconcile_all t)
  }
;;
