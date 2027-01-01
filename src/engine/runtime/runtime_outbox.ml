(** Durable task effect outbox.

    A task step updates state and records semantic effects in its own state.
    Before dispatching to the account executor, the driver mirrors each effect
    into this append-only outbox. Dispatch may be retried after a crash; the
    executor deduplicates by [(task_id, effect_id)] and rejects reuse of an
    effect id with a different intent hash. An ack removes the pending entry,
    and recovery replays every unacked entry with its original effect id. *)

open Runtime_protocol

type entry =
  { task_id : string
  ; owner_epoch : int64
  ; effect_id : int64
  ; kind : intent_kind
  ; hash : string
  }

type add_result =
  | Added of entry
  | Existing of entry
  | Conflict of entry

type t =
  { journal_path : string
  ; journal_fd : Unix.file_descr
  ; durable : bool
  ; entries : (string * int64, entry) Hashtbl.t
  }

let max_record = 1 lsl 20

let intent_of_entry (e : entry) : intent =
  { task_id = e.task_id
  ; effect_id = e.effect_id
  ; owner_epoch = e.owner_epoch
  ; kind = e.kind
  }
;;

(* Effect identity is (task_id, effect_id, intent kind). Owner epoch is fence
   metadata and legitimately changes when a task is migrated and replays an
   unacknowledged outbox entry. *)
let hash_of (i : intent) =
  Digest.to_hex
    (Digest.string
       (encode_intent { i with owner_epoch = 0L; task_id = ""; effect_id = 0L }))
;;

let write_all fd bytes =
  let rec go off =
    if off < Bytes.length bytes
    then
      match Unix.write fd bytes off (Bytes.length bytes - off) with
      | n -> go (off + n)
      | exception Unix.Unix_error (Unix.EINTR, _, _) -> go off
  in
  go 0
;;

let frame record =
  let payload = encode_intent record in
  let b = Buffer.create (5 + String.length payload) in
  let len = String.length payload in
  Buffer.add_char b 'P';
  Buffer.add_char b (Char.chr (len land 0xff));
  Buffer.add_char b (Char.chr ((len lsr 8) land 0xff));
  Buffer.add_char b (Char.chr ((len lsr 16) land 0xff));
  Buffer.add_char b (Char.chr ((len lsr 24) land 0xff));
  Buffer.add_string b payload;
  Buffer.contents b
;;

let frame_ack key =
  let b = Buffer.create (1 + String.length key) in
  Buffer.add_char b 'A';
  Buffer.add_string b key;
  Buffer.contents b
;;

let key_of task_id effect_id = Printf.sprintf "%s:%Ld" task_id effect_id

let append_framed t data =
  let bytes = Bytes.of_string data in
  write_all t.journal_fd bytes;
  if t.durable then Unix.fsync t.journal_fd
;;

let read_records path =
  if not (Sys.file_exists path)
  then [], 0
  else (
    let ic = open_in_bin path in
    let raw =
      Fun.protect ~finally:(fun () -> close_in_noerr ic) (fun () ->
        really_input_string ic (in_channel_length ic))
    in
    let len = String.length raw in
    let rec loop off acc =
      if off >= len
      then List.rev acc, off
      else (
        match raw.[off] with
        | 'P' ->
          if off + 5 > len
          then List.rev acc, off
          else (
            let b i = Char.code raw.[off + i] in
            let n = b 1 lor (b 2 lsl 8) lor (b 3 lsl 16) lor (b 4 lsl 24) in
            if n < 0 || n > max_record || off + 5 + n > len
            then List.rev acc, off
            else (
              let payload = String.sub raw (off + 5) n in
              (match decode_intent payload with
               | intent -> loop (off + 5 + n) (`Pending intent :: acc)
               | exception _ -> List.rev acc, off)))
        | 'A' ->
          (match String.index_from_opt raw (off + 1) '\n' with
           | Some nl ->
             let key = String.sub raw (off + 1) (nl - off - 1) in
             loop (nl + 1) (`Ack key :: acc)
           | None -> List.rev acc, off)
        | _ -> List.rev acc, off)
    in
    loop 0 [])
;;

let open_journal path =
  let records, good_len = read_records path in
  let fd = Unix.openfile path [ Unix.O_RDWR; Unix.O_CREAT ] 0o600 in
  (try Unix.ftruncate fd good_len with
   | _ -> ());
  ignore (Unix.lseek fd good_len Unix.SEEK_SET);
  fd, records
;;

let create ?(durable = true) ~journal_path () =
  try
    let fd, records = open_journal journal_path in
    let entries = Hashtbl.create 64 in
    List.iter
      (function
        | `Pending (i : intent) ->
          let e =
            { task_id = i.task_id
            ; owner_epoch = i.owner_epoch
            ; effect_id = i.effect_id
            ; kind = i.kind
            ; hash = hash_of i
            }
          in
          Hashtbl.replace entries (i.task_id, i.effect_id) e
        | `Ack key ->
          (match String.rindex_opt key ':' with
           | None -> ()
           | Some idx ->
             let task_id = String.sub key 0 idx in
             let effect_s = String.sub key (idx + 1) (String.length key - idx - 1) in
             (match Int64.of_string_opt effect_s with
              | Some effect_id -> Hashtbl.remove entries (task_id, effect_id)
              | None -> ())))
      records;
    Ok { journal_path; journal_fd = fd; durable; entries }
  with
  | exn -> Error (Printexc.to_string exn)
;;

let add t ~task_id ~owner_epoch (effect : effect) =
  let intent =
    { task_id; effect_id = effect.effect_id; owner_epoch; kind = effect.intent }
  in
  let hash = hash_of intent in
  match Hashtbl.find_opt t.entries (task_id, effect.effect_id) with
  | Some prior when String.equal prior.hash hash ->
    let refreshed = { prior with owner_epoch } in
    Hashtbl.replace t.entries (task_id, effect.effect_id) refreshed;
    Existing refreshed
  | Some prior -> Conflict prior
  | None ->
    let entry =
      { task_id
      ; owner_epoch
      ; effect_id = effect.effect_id
      ; kind = effect.intent
      ; hash
      }
    in
    append_framed t (frame intent);
    Hashtbl.replace t.entries (task_id, effect.effect_id) entry;
    Added entry
;;

let ack t entry =
  try
    let key = key_of entry.task_id entry.effect_id in
    append_framed t (frame_ack key ^ "\n");
    Hashtbl.remove t.entries (entry.task_id, entry.effect_id);
    Ok ()
  with
  | exn -> Error (Printexc.to_string exn)
;;

let pending t =
  Hashtbl.fold (fun _ e acc -> e :: acc) t.entries []
  |> List.sort (fun (a : entry) (b : entry) ->
    let c = String.compare a.task_id b.task_id in
    if c <> 0 then c else Int64.compare a.effect_id b.effect_id)
;;

let close t =
  (try Unix.fsync t.journal_fd with
   | _ -> ());
  Unix.close t.journal_fd
;;
