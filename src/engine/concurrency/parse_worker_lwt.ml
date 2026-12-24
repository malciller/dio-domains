(** Lwt producer helpers for [Parse_worker]. Called only from the Lwt domain. *)

open Lwt.Infix

type outcome =
  | Queued
  | Unregistered
  | Stalled

let poll_s = 0.001

let await_submit ?(timeout_s = 5.0) handler payload =
  let deadline = Unix.gettimeofday () +. timeout_s in
  let rec loop () =
    match Parse_worker.try_submit handler payload with
    | Parse_worker.Queued -> Lwt.return Queued
    | Parse_worker.Unregistered -> Lwt.return Unregistered
    | Parse_worker.Full ->
      if Unix.gettimeofday () >= deadline
      then Lwt.return Stalled
      else Lwt_unix.sleep poll_s >>= loop
  in
  loop ()
;;

let await_submit_frame ?(timeout_s = 5.0) venue payload =
  let deadline = Unix.gettimeofday () +. timeout_s in
  let rec loop () =
    match Parse_worker.try_submit_frame venue payload with
    | Parse_worker.Queued -> Lwt.return Queued
    | Parse_worker.Unregistered -> Lwt.return Unregistered
    | Parse_worker.Full ->
      if Unix.gettimeofday () >= deadline
      then Lwt.return Stalled
      else Lwt_unix.sleep poll_s >>= loop
  in
  loop ()
;;
