(** Framed control commands and responses for a lane worker process. *)

open Runtime_codec
open Runtime_protocol

let version = 4

type command =
  | Publish of
      { source : string
      ; event : task_event
      }
  | Freeze of string
  | Load of Runtime_scheduler.snapshot
  | Activate of string
  | Remove of string
  | Run
  | Ping
  | Shutdown
  | Configure of
      { task_id : string
      ; config_blob : string
      }
  | Next_deadline
  | Inspect of string

type reply =
  | Pong
  | Published of int
  | Snapshot of Runtime_scheduler.snapshot
  | Loaded
  | Activated
  | Removed
  | Ran
  | Shutdown_ack
  | Error of string
  | Configured
  | Deadline of int64 option

type effects = (string * int64 * effect list) list

type response =
  { rid : int64
  ; reply : reply
  ; effects : effects
  }

type request =
  { rid : int64
  ; command : command
  }

let encode_snapshot (s : Runtime_scheduler.snapshot) =
  let w = Runtime_codec.writer () in
  write_string w s.task_id;
  write_string w s.config_digest;
  write_string w s.envelope.code_hash;
  write_u32 w s.envelope.schema_version;
  write_string w s.envelope.payload;
  write_u32 w (List.length s.wait.sources);
  List.iter (write_string w) s.wait.sources;
  (match s.wait.deadline_ns with
   | None -> write_u8 w 0
   | Some d ->
     write_u8 w 1;
     write_i64 w d);
  write_i64 w s.epoch;
  Runtime_codec.contents w
;;

let decode_snapshot raw =
  let r = Runtime_codec.reader raw in
  let task_id = read_string r in
  let config_digest = read_string r in
  let code_hash = read_string r in
  let schema_version = read_u32 r in
  let payload = read_string r in
  let n = read_u32 r in
  let sources = List.init n (fun _ -> read_string r) in
  let deadline_ns =
    match read_u8 r with
    | 0 -> None
    | 1 -> Some (read_i64 r)
    | n -> failwith (Printf.sprintf "invalid deadline tag %d" n)
  in
  let epoch = read_i64 r in
  finish r;
  { Runtime_scheduler.task_id = task_id
  ; config_digest
  ; envelope = { code_hash; schema_version; payload }
  ; wait = { sources; deadline_ns }
  ; epoch
  }
;;

let encode_command = function
  | Publish { source; event } ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 0;
    write_string w source;
    write_string w (encode_task_event event);
    contents w
  | Freeze id ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 1;
    write_string w id;
    contents w
  | Load snap ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 2;
    write_string w (encode_snapshot snap);
    contents w
  | Activate id ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 3;
    write_string w id;
    contents w
  | Remove id ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 4;
    write_string w id;
    contents w
  | Run ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 5;
    contents w
  | Ping ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 6;
    contents w
  | Shutdown ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 7;
    contents w
  | Configure { task_id; config_blob } ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 8;
    write_string w task_id;
    write_string w config_blob;
    contents w
  | Next_deadline ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 9;
    contents w
  | Inspect id ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 10;
    write_string w id;
    contents w
;;

let decode_command raw =
  let r = Runtime_codec.reader raw in
  let v = read_u8 r in
  if v <> version then failwith (Printf.sprintf "unsupported worker command version %d" v);
  match read_u8 r with
  | 0 ->
    let source = read_string r in
    let event = decode_task_event (read_string r) in
    finish r;
    Publish { source; event }
  | 1 ->
    let id = read_string r in
    finish r;
    Freeze id
  | 2 ->
    let snap = decode_snapshot (read_string r) in
    finish r;
    Load snap
  | 3 ->
    let id = read_string r in
    finish r;
    Activate id
  | 4 ->
    let id = read_string r in
    finish r;
    Remove id
  | 5 ->
    finish r;
    Run
  | 6 ->
    finish r;
    Ping
  | 7 ->
    finish r;
    Shutdown
  | 8 ->
    let task_id = read_string r in
    let config_blob = read_string r in
    finish r;
    Configure { task_id; config_blob }
  | 9 ->
    finish r;
    Next_deadline
  | 10 ->
    let id = read_string r in
    finish r;
    Inspect id
  | tag -> failwith (Printf.sprintf "invalid worker command tag %d" tag)
;;

let encode_reply = function
  | Pong ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 0;
    contents w
  | Published n ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 1;
    write_u32 w n;
    contents w
  | Snapshot snap ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 2;
    write_string w (encode_snapshot snap);
    contents w
  | Loaded ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 3;
    contents w
  | Activated ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 4;
    contents w
  | Removed ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 5;
    contents w
  | Ran ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 6;
    contents w
  | Shutdown_ack ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 7;
    contents w
  | Error msg ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 8;
    write_string w msg;
    contents w
  | Configured ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 9;
    contents w
  | Deadline deadline ->
    let w = Runtime_codec.writer () in
    write_u8 w version;
    write_u8 w 10;
    (match deadline with
     | None -> write_u8 w 0
     | Some d ->
       write_u8 w 1;
       write_i64 w d);
    contents w
;;

let decode_reply raw =
  let r = Runtime_codec.reader raw in
  let v = read_u8 r in
  if v <> version then failwith (Printf.sprintf "unsupported worker reply version %d" v);
  match read_u8 r with
  | 0 ->
    finish r;
    Pong
  | 1 ->
    let n = read_u32 r in
    finish r;
    Published n
  | 2 ->
    let snap = decode_snapshot (read_string r) in
    finish r;
    Snapshot snap
  | 3 ->
    finish r;
    Loaded
  | 4 ->
    finish r;
    Activated
  | 5 ->
    finish r;
    Removed
  | 6 ->
    finish r;
    Ran
  | 7 ->
    finish r;
    Shutdown_ack
  | 8 ->
    let msg = read_string r in
    finish r;
    Error msg
  | 9 ->
    finish r;
    Configured
  | 10 ->
    let has = read_u8 r in
    let deadline =
      if has = 1
      then Some (read_i64 r)
      else if has = 0
      then None
      else failwith (Printf.sprintf "invalid deadline tag %d" has)
    in
    finish r;
    Deadline deadline
  | tag -> failwith (Printf.sprintf "invalid worker reply tag %d" tag)
;;

let encode_effects effects =
  let w = Runtime_codec.writer () in
  write_u32 w (List.length effects);
  List.iter
    (fun (task_id, epoch, effs) ->
      write_string w task_id;
      write_i64 w epoch;
      write_u32 w (List.length effs);
      List.iter (fun e -> write_string w (encode_effect e)) effs)
    effects;
  contents w
;;

let decode_effects raw =
  let r = Runtime_codec.reader raw in
  let n = read_u32 r in
  let out =
    List.init n (fun _ ->
      let task_id = read_string r in
      let epoch = read_i64 r in
      let m = read_u32 r in
      let effs = List.init m (fun _ -> decode_effect (read_string r)) in
      task_id, epoch, effs)
  in
  finish r;
  out
;;

let encode_request req =
  let w = Runtime_codec.writer () in
  write_u8 w version;
  write_i64 w req.rid;
  write_string w (encode_command req.command);
  contents w
;;

let decode_request raw =
  let r = Runtime_codec.reader raw in
  let v = read_u8 r in
  if v <> version then failwith (Printf.sprintf "unsupported worker request version %d" v);
  let rid = read_i64 r in
  let command = decode_command (read_string r) in
  finish r;
  { rid; command }
;;

let encode_response (resp : response) =
  let w = Runtime_codec.writer () in
  write_u8 w version;
  write_i64 w resp.rid;
  write_string w (encode_reply resp.reply);
  write_string w (encode_effects resp.effects);
  contents w
;;

let decode_response raw : response =
  let r = Runtime_codec.reader raw in
  let v = read_u8 r in
  if v <> version then failwith (Printf.sprintf "unsupported worker response version %d" v);
  let rid = read_i64 r in
  let reply = decode_reply (read_string r) in
  let effects = decode_effects (read_string r) in
  finish r;
  { rid; reply; effects }
;;

let decode_request_or_error raw =
  try Ok (decode_request raw) with
  | Failure m | Runtime_codec.Decode_error m | Runtime_protocol.Invalid m -> Error m
  | exn -> Error (Printexc.to_string exn)
;;

let decode_response_or_error raw =
  try Ok (decode_response raw) with
  | Failure m | Runtime_codec.Decode_error m | Runtime_protocol.Invalid m -> Error m
  | exn -> Error (Printexc.to_string exn)
;;
