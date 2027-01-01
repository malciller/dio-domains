(** Standalone v2 lane worker process.

    Hosts a [Runtime_scheduler.t] with one or more [Asset_task] instances and
    speaks the framed [Runtime_process] worker protocol over a Unix domain
    socket. The controller configures task configs before loading their state
    snapshots, so task state moves between lanes without sharing memory. *)

[@@@alert "-unsafe_multidomain"]

open Dio_runtime
open Dio_asset_runtime

let parse_socket argv =
  let rec go i =
    if i + 1 >= Array.length argv
    then ""
    else if String.equal argv.(i) "--socket"
    then argv.(i + 1)
    else go (i + 1)
  in
  go 1
;;

let () =
  let socket_path = parse_socket Sys.argv in
  if socket_path = ""
  then (
    Printf.eprintf "usage: dio-lane --socket PATH\n";
    exit 2);
  let configs : (string, Asset_types.config) Hashtbl.t = Hashtbl.create 16 in
  let configure ~task_id ~config_blob =
    try
      let config = Asset_types.decode_config config_blob in
      Hashtbl.replace configs task_id config;
      Ok ()
    with
    | exn -> Error (Printexc.to_string exn)
  in
  let load_task ~task_id ~code_hash ~schema_version ~config_digest =
    if
      not (String.equal code_hash Asset_types.code_hash)
      || schema_version <> Asset_types.schema_version
    then None
    else
      match Hashtbl.find_opt configs task_id with
      | None -> None
      | Some config ->
        if String.equal (Asset_types.config_digest config) config_digest
        then Some (Runtime_process.Loader ((module Asset_task.Task), config))
        else None
  in
  let cfg : Runtime_process.service_config =
    { init = (fun () -> Runtime_scheduler.create [])
    ; configure
    ; load_task
    }
  in
  match Runtime_process.serve_socket_worker ~socket_path cfg () with
  | Ok () -> exit 0
  | Error e ->
    Printf.eprintf "dio-lane failed: %s\n" e;
    exit 1
;;
