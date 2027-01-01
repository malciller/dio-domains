(** Durable task-state checkpoints.

    Checkpoints use the same snapshot envelope as live migration. Writes go to
    a temporary file, are synced, and are atomically renamed into place, so a
    crash leaves either the previous complete checkpoint or the new complete
    checkpoint, never a torn one. The file carries a digest and the code/schema
    envelope is validated again when the snapshot is decoded. *)

let magic = "DIOCK1\n"

let hex_of_string s = Digest.to_hex (Digest.string s)

let encode_file (snapshot : Runtime_scheduler.snapshot) =
  let payload = Runtime_worker_protocol.encode_snapshot snapshot in
  magic ^ hex_of_string payload ^ "\n" ^ payload
;;

let decode_file raw =
  let magic_len = String.length magic in
  if String.length raw < magic_len || String.sub raw 0 magic_len <> magic
  then Error "checkpoint magic mismatch"
  else (
    match String.index_from_opt raw magic_len '\n' with
    | None -> Error "checkpoint digest line missing"
    | Some nl ->
      let digest = String.sub raw magic_len (nl - magic_len) in
      let payload = String.sub raw (nl + 1) (String.length raw - nl - 1) in
      if not (String.equal digest (hex_of_string payload))
      then Error "checkpoint digest mismatch"
      else (
        try Ok (Runtime_worker_protocol.decode_snapshot payload) with
        | Runtime_codec.Decode_error m | Runtime_protocol.Invalid m | Failure m ->
          Error ("checkpoint decode: " ^ m)
        | exn -> Error ("checkpoint decode: " ^ Printexc.to_string exn)))
;;

let sanitize_id id =
  String.map
    (fun c ->
      if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
      then c
      else '_')
    id
;;

let path ~dir ~task_id = Filename.concat dir (sanitize_id task_id ^ ".ckpt")

let write_all fd data =
  let b = Bytes.unsafe_of_string data in
  let rec go off =
    if off < Bytes.length b
    then
      match Unix.write fd b off (Bytes.length b - off) with
      | n -> go (off + n)
      | exception Unix.Unix_error (Unix.EINTR, _, _) -> go off
  in
  go 0
;;

let fsync_dir dir =
  try
    let fd = Unix.openfile dir [ Unix.O_RDONLY ] 0 in
    Unix.fsync fd;
    Unix.close fd
  with
  | _ -> ()
;;

let save ~dir ~task_id snapshot =
  try
    if not (Sys.file_exists dir) then Unix.mkdir dir 0o700;
    let final = path ~dir ~task_id in
    let tmp =
      Printf.sprintf "%s.tmp.%d.%d" final (Unix.getpid ()) (Random.bits ())
    in
    let data = encode_file snapshot in
    let fd = Unix.openfile tmp [ Unix.O_WRONLY; Unix.O_CREAT; Unix.O_TRUNC ] 0o600 in
    let ok =
      try
        write_all fd data;
        Unix.fsync fd;
        Unix.close fd;
        Unix.rename tmp final;
        fsync_dir dir;
        Ok ()
      with
      | exn ->
        (try Unix.close fd with
         | _ -> ());
        (try Unix.unlink tmp with
         | _ -> ());
        Error (Printexc.to_string exn)
    in
    ok
  with
  | exn -> Error (Printexc.to_string exn)
;;

let load ~dir ~task_id =
  try
    let raw = In_channel.with_open_bin (path ~dir ~task_id) In_channel.input_all in
    decode_file raw
  with
  | Sys_error m -> Error m
  | exn -> Error (Printexc.to_string exn)
;;
