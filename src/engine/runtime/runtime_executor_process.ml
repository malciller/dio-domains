(** Out-of-process account executor service.

    One [Runtime_executor.t] lives in a dedicated forked process per
    [(venue, account)] partition. Task workers reach it over shared-memory SPSC
    command/response rings with a pipe doorbell: no strategy state or executor
    hashtable is shared between processes. The venue callback record is inherited
    by the child at [spawn] and never crosses the wire.

    The service exposes the same synchronous operations as [Runtime_executor]
    (fence, accept, record outcome, pending/reconcile, drain events). A worker
    crash is detected by [reap]; the journal is replayed by the replacement
    process, which reconciles ambiguous pending intents before serving new ones. *)

open Runtime_protocol

let command_capacity = 64
let command_slot = 65536
let response_capacity = 64
let response_slot = 131072
let version = 2

type task_fence =
  | Fence_ok of int64
  | Fence_rejected of int64

type reply =
  | RFence of task_fence
  | RAccept of Runtime_executor.accept_result
  | REvent of (order_event, string) result
  | REvents of order_event list
  | RPending of intent list
  | RReconcile of (unit, string) result
  | RFenceValue of int64 option
  | RUnit
  | RError of string

type command =
  | Advance_fence of
      { task_id : string
      ; epoch : int64
      }
  | Accept of intent
  | Record_venue_event of
      { task_id : string
      ; kind : order_event_kind
      }
  | Pending
  | Reconcile_all
  | Current_fence of string
  | Drain_events
  | Shutdown

let write_version w = Runtime_codec.write_u8 w version

let encode_accept_result res =
  let w = Runtime_codec.writer () in
  (match res with
   | Runtime_executor.Accepted ev ->
     Runtime_codec.write_u8 w 0;
     Runtime_codec.write_string w (encode_order_event ev)
   | Runtime_executor.Duplicate ev ->
     Runtime_codec.write_u8 w 1;
     Runtime_codec.write_string w (encode_order_event ev)
   | Runtime_executor.Rejected ev ->
     Runtime_codec.write_u8 w 2;
     Runtime_codec.write_string w (encode_order_event ev)
   | Runtime_executor.Conflict { existing; reason } ->
     Runtime_codec.write_u8 w 3;
     Runtime_codec.write_string w (encode_order_event existing);
     Runtime_codec.write_string w reason
   | Runtime_executor.Stale_epoch { current } ->
     Runtime_codec.write_u8 w 4;
     Runtime_codec.write_i64 w current
   | Runtime_executor.No_fence -> Runtime_codec.write_u8 w 5);
  Runtime_codec.contents w
;;

let decode_accept_result raw =
  let r = Runtime_codec.reader raw in
  let res =
    match Runtime_codec.read_u8 r with
    | 0 -> Runtime_executor.Accepted (decode_order_event (Runtime_codec.read_string r))
    | 1 -> Runtime_executor.Duplicate (decode_order_event (Runtime_codec.read_string r))
    | 2 -> Runtime_executor.Rejected (decode_order_event (Runtime_codec.read_string r))
    | 3 ->
      let existing = decode_order_event (Runtime_codec.read_string r) in
      let reason = Runtime_codec.read_string r in
      Runtime_executor.Conflict { existing; reason }
    | 4 ->
      let current = Runtime_codec.read_i64 r in
      Runtime_executor.Stale_epoch { current }
    | 5 -> Runtime_executor.No_fence
    | n -> failwith (Printf.sprintf "invalid accept result tag %d" n)
  in
  Runtime_codec.finish r;
  res
;;

let encode_command = function
  | Advance_fence { task_id; epoch } ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_string w task_id;
    Runtime_codec.write_i64 w epoch;
    Runtime_codec.contents w
  | Accept intent ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 1;
    Runtime_codec.write_string w (encode_intent intent);
    Runtime_codec.contents w
  | Record_venue_event { task_id; kind } ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 2;
    Runtime_codec.write_string w task_id;
    Runtime_codec.write_string w (encode_order_event_kind kind);
    Runtime_codec.contents w
  | Pending ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 3;
    Runtime_codec.contents w
  | Reconcile_all ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 4;
    Runtime_codec.contents w
  | Current_fence task_id ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 5;
    Runtime_codec.write_string w task_id;
    Runtime_codec.contents w
  | Drain_events ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 6;
    Runtime_codec.contents w
  | Shutdown ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 7;
    Runtime_codec.contents w
;;

let decode_command raw =
  let r = Runtime_codec.reader raw in
  let v = Runtime_codec.read_u8 r in
  if v <> version then failwith (Printf.sprintf "unsupported executor command version %d" v);
  let cmd =
    match Runtime_codec.read_u8 r with
    | 0 ->
      let task_id = Runtime_codec.read_string r in
      let epoch = Runtime_codec.read_i64 r in
      Advance_fence { task_id; epoch }
    | 1 -> Accept (decode_intent (Runtime_codec.read_string r))
    | 2 ->
      let task_id = Runtime_codec.read_string r in
      let kind = decode_order_event_kind (Runtime_codec.read_string r) in
      Record_venue_event { task_id; kind }
    | 3 -> Pending
    | 4 -> Reconcile_all
    | 5 -> Current_fence (Runtime_codec.read_string r)
    | 6 -> Drain_events
    | 7 -> Shutdown
    | n -> failwith (Printf.sprintf "invalid executor command tag %d" n)
  in
  Runtime_codec.finish r;
  cmd
;;

let encode_reply = function
  | RFence (Fence_ok epoch) ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_u8 w 1;
    Runtime_codec.write_i64 w epoch;
    Runtime_codec.contents w
  | RFence (Fence_rejected current) ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_i64 w current;
    Runtime_codec.contents w
  | RAccept res ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 1;
    Runtime_codec.write_string w (encode_accept_result res);
    Runtime_codec.contents w
  | REvent (Ok ev) ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 2;
    Runtime_codec.write_u8 w 1;
    Runtime_codec.write_string w (encode_order_event ev);
    Runtime_codec.contents w
  | REvent (Error msg) ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 2;
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_string w msg;
    Runtime_codec.contents w
  | REvents evs ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 3;
    Runtime_codec.write_u32 w (List.length evs);
    List.iter (fun ev -> Runtime_codec.write_string w (encode_order_event ev)) evs;
    Runtime_codec.contents w
  | RPending intents ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 4;
    Runtime_codec.write_u32 w (List.length intents);
    List.iter (fun i -> Runtime_codec.write_string w (encode_intent i)) intents;
    Runtime_codec.contents w
  | RReconcile (Ok ()) ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 5;
    Runtime_codec.write_u8 w 1;
    Runtime_codec.contents w
  | RReconcile (Error msg) ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 5;
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_string w msg;
    Runtime_codec.contents w
  | RFenceValue value ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 6;
    (match value with
     | None -> Runtime_codec.write_u8 w 0
     | Some epoch ->
       Runtime_codec.write_u8 w 1;
       Runtime_codec.write_i64 w epoch);
    Runtime_codec.contents w
  | RUnit ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 7;
    Runtime_codec.contents w
  | RError msg ->
    let w = Runtime_codec.writer () in
    write_version w;
    Runtime_codec.write_u8 w 8;
    Runtime_codec.write_string w msg;
    Runtime_codec.contents w
;;

let decode_reply raw =
  let r = Runtime_codec.reader raw in
  let v = Runtime_codec.read_u8 r in
  if v <> version then failwith (Printf.sprintf "unsupported executor reply version %d" v);
  let reply =
    match Runtime_codec.read_u8 r with
    | 0 ->
      let ok = Runtime_codec.read_u8 r in
      let epoch = Runtime_codec.read_i64 r in
      RFence (if ok = 1 then Fence_ok epoch else Fence_rejected epoch)
    | 1 -> RAccept (decode_accept_result (Runtime_codec.read_string r))
    | 2 ->
      let ok = Runtime_codec.read_u8 r in
      if ok = 1
      then REvent (Ok (decode_order_event (Runtime_codec.read_string r)))
      else REvent (Error (Runtime_codec.read_string r))
    | 3 ->
      let n = Runtime_codec.read_u32 r in
      REvents (List.init n (fun _ -> decode_order_event (Runtime_codec.read_string r)))
    | 4 ->
      let n = Runtime_codec.read_u32 r in
      RPending (List.init n (fun _ -> decode_intent (Runtime_codec.read_string r)))
    | 5 ->
      let ok = Runtime_codec.read_u8 r in
      if ok = 1
      then RReconcile (Ok ())
      else RReconcile (Error (Runtime_codec.read_string r))
    | 6 ->
      let has = Runtime_codec.read_u8 r in
      if has = 1
      then RFenceValue (Some (Runtime_codec.read_i64 r))
      else RFenceValue None
    | 7 -> RUnit
    | 8 -> RError (Runtime_codec.read_string r)
    | n -> failwith (Printf.sprintf "invalid executor reply tag %d" n)
  in
  Runtime_codec.finish r;
  reply
;;

let write_byte fd =
  try
    let b = Bytes.make 1 '\000' in
    ignore (Unix.write fd b 0 1)
  with
  | _ -> ()
;;

let drain_fd fd =
  let buf = Bytes.create 64 in
  let rec go () =
    try
      let n = Unix.read fd buf 0 (Bytes.length buf) in
      if n > 0 then go ()
    with
    | Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) -> ()
    | _ -> ()
  in
  go ()
;;

let handle_command (ex : Runtime_executor.t) = function
  | Advance_fence { task_id; epoch } ->
    (match Runtime_executor.advance_fence ex ~task_id ~epoch with
     | Ok e -> RFence (Fence_ok e)
     | Error current -> RFence (Fence_rejected current))
  | Accept intent -> RAccept (Runtime_executor.accept ex intent)
  | Record_venue_event { task_id; kind } ->
    REvent (Runtime_executor.record_venue_event ex ~task_id kind)
  | Pending -> RPending (Runtime_executor.pending_intents ex)
  | Reconcile_all -> RReconcile (Runtime_executor.reconcile_all ex)
  | Current_fence task_id -> RFenceValue (Runtime_executor.current_fence ex task_id)
  | Drain_events -> REvents (Runtime_executor.drain_events ex)
  | Shutdown ->
    Runtime_executor.close ex;
    RUnit
;;

let run_service ~ex ~shm ~cmd_lay ~resp_lay ~cmd_r ~resp_w =
  let qcmd = Runtime_ring.Spsc.attach shm cmd_lay in
  let qresp = Runtime_ring.Spsc.attach shm resp_lay in
  let should_stop = ref false in
  let send resp =
    let raw = encode_reply resp in
    let rec push () =
      match Runtime_ring.Spsc.push qresp raw with
      | Published _ -> write_byte resp_w
      | Full ->
        Domain.cpu_relax ();
        push ()
      | Too_large _ ->
        let fallback = RError "executor reply exceeds ring slot" in
        (match Runtime_ring.Spsc.push qresp (encode_reply fallback) with
         | Published _ -> write_byte resp_w
         | _ -> ())
    in
    push ()
  in
  while not !should_stop do
    let readable, _, _ =
      try Unix.select [ cmd_r ] [] [] 1.0 with
      | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
      | _ -> [ cmd_r ], [], []
    in
    if readable <> []
    then (
      drain_fd cmd_r;
      let rec loop () =
        match Runtime_ring.Spsc.pop qcmd with
        | Empty -> ()
        | Message { payload; _ } ->
          (match decode_command payload with
           | Shutdown ->
             send (handle_command ex Shutdown);
             should_stop := true
           | cmd ->
             let reply =
               try handle_command ex cmd with
               | exn -> RError (Printexc.to_string exn)
             in
             send reply;
             loop ()
           | exception exn ->
             send (RError (Printexc.to_string exn));
             loop ())
      in
      loop ()
    )
  done
;;

type t =
  { id : int
  ; pid : int
  ; shm : Runtime_shm.t
  ; cmd_lay : Runtime_ring.Spsc.layout
  ; resp_lay : Runtime_ring.Spsc.layout
  ; qcmd : Runtime_ring.Spsc.t
  ; qresp : Runtime_ring.Spsc.t
  ; cmd_w : Unix.file_descr
  ; resp_r : Unix.file_descr
  ; mutable alive : bool
  }

let next_id = Atomic.make 0

let read_exact fd len =
  let out = Bytes.create len in
  let rec go off =
    if off = len
    then true
    else
      match Unix.read fd out off (len - off) with
      | n -> go (off + n)
      | exception Unix.Unix_error (Unix.EINTR, _, _) -> go off
      | exception _ -> false
  in
  if go 0 then Some (Bytes.unsafe_to_string out) else None
;;

(** Spawn a dedicated executor process. Returns an error when the child cannot
    open/replay the journal or reconcile ambiguous intents. *)
let spawn ?(durable = true) ~journal_path ~venue () : (t, string) result =
  let id = Atomic.fetch_and_add next_id 1 in
  let cmd_lay =
    Runtime_ring.Spsc.layout ~base:0 ~capacity:command_capacity ~slot_size:command_slot
  in
  let resp_lay =
    Runtime_ring.Spsc.layout
      ~base:cmd_lay.bytes
      ~capacity:response_capacity
      ~slot_size:response_slot
  in
  let shm = Runtime_shm.create (cmd_lay.bytes + resp_lay.bytes) in
  ignore (Runtime_ring.Spsc.create shm cmd_lay);
  ignore (Runtime_ring.Spsc.create shm resp_lay);
  let cmd_r, cmd_w = Unix.pipe () in
  let resp_r, resp_w = Unix.pipe () in
  let ready_r, ready_w = Unix.pipe () in
  Unix.set_nonblock cmd_r;
  Unix.set_nonblock resp_r;
  match Unix.fork () with
  | 0 ->
    Unix.close cmd_w;
    Unix.close resp_r;
    Unix.close ready_r;
    let report_error msg =
      (try
         let len = Bytes.create 4 in
         let n = String.length msg in
         Bytes.set len 0 (Char.chr (n land 0xff));
         Bytes.set len 1 (Char.chr ((n lsr 8) land 0xff));
         Bytes.set len 2 (Char.chr ((n lsr 16) land 0xff));
         Bytes.set len 3 (Char.chr ((n lsr 24) land 0xff));
         ignore (Unix.write ready_w len 0 4);
         ignore (Unix.write ready_w (Bytes.unsafe_of_string msg) 0 n)
       with
       | _ -> ());
      Unix._exit 1
    in
    let ex =
      match Runtime_executor.create ~durable ~journal_path ~venue () with
      | Ok ex -> ex
      | Error e -> report_error e
      | exception exn -> report_error (Printexc.to_string exn)
    in
    (try ignore (Unix.write ready_w (Bytes.of_string "\001") 0 1) with
     | _ -> ());
    (try run_service ~ex ~shm ~cmd_lay ~resp_lay ~cmd_r ~resp_w with
     | _ -> ());
    Unix._exit 0
  | pid ->
    Unix.close cmd_r;
    Unix.close resp_w;
    Unix.close ready_w;
    (match read_exact ready_r 1 with
     | Some "\001" ->
       Unix.close ready_r;
       Ok
         { id
         ; pid
         ; shm
         ; cmd_lay
         ; resp_lay
         ; qcmd = Runtime_ring.Spsc.attach shm cmd_lay
         ; qresp = Runtime_ring.Spsc.attach shm resp_lay
         ; cmd_w
         ; resp_r
         ; alive = true
         }
     | _ ->
       let msg =
         match read_exact ready_r 4 with
         | Some raw ->
           let b i = Char.code raw.[i] in
           let n = b 0 lor (b 1 lsl 8) lor (b 2 lsl 16) lor (b 3 lsl 24) in
           (match read_exact ready_r n with
            | Some s -> s
            | None -> "executor process failed during startup")
         | None -> "executor process failed during startup"
       in
       Unix.close ready_r;
       (try Unix.close cmd_w with
        | _ -> ());
       (try Unix.close resp_r with
        | _ -> ());
       (try
          let _, _ = Unix.waitpid [] pid in
          ()
        with
        | _ -> ());
       Error msg)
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

let call ?(timeout_s = 10.0) t command : (reply, string) result =
  if reap t
  then Error "executor process is not alive"
  else (
    let raw = encode_command command in
    let rec push attempts =
      match Runtime_ring.Spsc.push t.qcmd raw with
      | Published _ ->
        write_byte t.cmd_w;
        true
      | Full when attempts > 0 ->
        Domain.cpu_relax ();
        push (attempts - 1)
      | Full -> false
      | Too_large _ -> false
    in
    if not (push 100_000)
    then Error "executor command queue unavailable"
    else (
      let deadline = Unix.gettimeofday () +. timeout_s in
      let result : (reply, string) result option ref = ref None in
      while Option.is_none !result do
        let remaining = deadline -. Unix.gettimeofday () in
        if remaining <= 0.0
        then result := Some (Error "executor response timeout")
        else (
          let readable, _, _ =
            try Unix.select [ t.resp_r ] [] [] (Float.min 0.05 remaining) with
            | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
          in
          if readable <> [] then drain_fd t.resp_r;
          let rec pop () =
            match Runtime_ring.Spsc.pop t.qresp with
            | Empty -> ()
            | Message { payload; _ } ->
              (match
                 try Ok (decode_reply payload) with
                 | exn -> Error (Printexc.to_string exn)
               with
               | Ok reply ->
                 if Option.is_none !result then result := Some (Ok reply);
                 pop ()
               | Error msg ->
                 if Option.is_none !result then result := Some (Error msg))
          in
          pop ();
          if Option.is_none !result && reap t
          then result := Some (Error "executor process exited while waiting for response"))
      done;
      Option.get !result))
;;

let advance_fence t ~task_id ~epoch =
  match call t (Advance_fence { task_id; epoch }) with
  | Ok (RFence (Fence_ok e)) -> Ok e
  | Ok (RFence (Fence_rejected current)) -> Error current
  | Ok (RError _) -> Error (-1L)
  | Ok _ -> Error (-1L)
  | Error _ -> Error (-1L)
;;

let accept t intent =
  match call t (Accept intent) with
  | Ok (RAccept res) -> res
  | Ok (RError reason) ->
    Runtime_executor.Rejected
      { task_id = intent.task_id; seq = 0L; effect_id = intent.effect_id
      ; kind = Rejected { reason }
      }
  | Ok _ -> Runtime_executor.No_fence
  | Error reason ->
    Runtime_executor.Rejected
      { task_id = intent.task_id; seq = 0L; effect_id = intent.effect_id
      ; kind = Rejected { reason }
      }
;;

let record_venue_event t ~task_id kind =
  match call t (Record_venue_event { task_id; kind }) with
  | Ok (REvent r) -> r
  | Ok (RError e) -> Error e
  | Ok _ -> Error "unexpected executor reply"
  | Error e -> Error e
;;

let pending_intents t =
  match call t Pending with
  | Ok (RPending intents) -> intents
  | _ -> []
;;

let reconcile_all t =
  match call t Reconcile_all with
  | Ok (RReconcile r) -> r
  | Ok (RError e) -> Error e
  | Ok _ -> Error "unexpected reconcile reply"
  | Error e -> Error e
;;

let drain_events t =
  match call t Drain_events with
  | Ok (REvents evs) -> evs
  | _ -> []
;;

let current_fence t ~task_id =
  match call t (Current_fence task_id) with
  | Ok (RFenceValue opt) -> opt
  | _ -> None
;;

let shutdown t =
  let result =
    if t.alive
    then
      match call t Shutdown with
      | Ok RUnit -> Ok ()
      | Ok (RError e) -> Error e
      | Ok _ -> Error "unexpected shutdown reply"
      | Error e -> Error e
    else Ok ()
  in
  (try Unix.close t.cmd_w with
   | _ -> ());
  (try Unix.close t.resp_r with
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
    (try Unix.close t.cmd_w with
     | _ -> ());
    (try Unix.close t.resp_r with
     | _ -> ());
    (try
       let _, _ = Unix.waitpid [] t.pid in
       t.alive <- false
     with
     | _ -> t.alive <- false))
;;

(* ---- Named Unix-socket service transport ----

   A deployed executor service is a separate executable (not forked from a
   process that already hosts OCaml domains). The parent and service exchange
   the same framed command/reply records over a Unix domain socket; startup
   waits for an explicit [RUnit] ready frame after journal replay and venue
   reconciliation succeed. *)

let write_all_fd fd data =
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

let read_all_fd fd len =
  let out = Bytes.create len in
  let rec go off =
    if off = len
    then Some (Bytes.unsafe_to_string out)
    else
      match Unix.read fd out off (len - off) with
      | 0 -> None
      | n -> go (off + n)
      | exception Unix.Unix_error (Unix.EINTR, _, _) -> go off
  in
  go 0
;;

let write_frame fd raw =
  let n = String.length raw in
  let hdr = Bytes.create 4 in
  Bytes.set hdr 0 (Char.chr (n land 0xff));
  Bytes.set hdr 1 (Char.chr ((n lsr 8) land 0xff));
  Bytes.set hdr 2 (Char.chr ((n lsr 16) land 0xff));
  Bytes.set hdr 3 (Char.chr ((n lsr 24) land 0xff));
  write_all_fd fd (Bytes.unsafe_to_string hdr);
  write_all_fd fd raw
;;

let read_frame fd =
  match read_all_fd fd 4 with
  | None -> Error "executor socket closed"
  | Some raw ->
    let b i = Char.code raw.[i] in
    let n = b 0 lor (b 1 lsl 8) lor (b 2 lsl 16) lor (b 3 lsl 24) in
    if n < 0 || n > 16 lsl 20
    then Error "executor frame too large"
    else
      (match read_all_fd fd n with
       | Some payload -> Ok payload
       | None -> Error "executor socket truncated")
;;

(** Run the executor service until a [Shutdown] command. The caller builds
    [venue] from process-local configuration; it is never serialized. *)
let serve_socket ~socket_path ~journal_path ~durable ~venue () : (unit, string) result =
  (try Sys.remove socket_path with
   | _ -> ());
  let sock = Unix.socket Unix.PF_UNIX Unix.SOCK_STREAM 0 in
  Fun.protect
    ~finally:(fun () ->
      (try Unix.close sock with
       | _ -> ());
      (try Sys.remove socket_path with
       | _ -> ()))
    (fun () ->
      try
        Unix.bind sock (Unix.ADDR_UNIX socket_path);
        Unix.listen sock 1;
        let client, _ = Unix.accept sock in
        Fun.protect
          ~finally:(fun () ->
            (try Unix.close client with
             | _ -> ()))
          (fun () ->
            match Runtime_executor.create ~durable ~journal_path ~venue () with
            | Error e ->
              write_frame client (encode_reply (RError e));
              Error e
            | Ok ex ->
              write_frame client (encode_reply RUnit);
              let should_stop = ref false in
              (try
                 while not !should_stop do
                   match read_frame client with
                   | Error e -> raise (Failure e)
                   | Ok raw ->
                     let reply, stop =
                       try
                         match decode_command raw with
                         | Shutdown -> handle_command ex Shutdown, true
                         | cmd -> handle_command ex cmd, false
                       with
                       | exn -> RError (Printexc.to_string exn), false
                     in
                     write_frame client (encode_reply reply);
                     if stop then should_stop := true
                 done;
                 Ok ()
               with
               | Failure e -> Error e
               | exn -> Error (Printexc.to_string exn)))
      with
      | Unix.Unix_error (e, fn, _) ->
        Error (Printf.sprintf "%s: %s" fn (Unix.error_message e))
      | exn -> Error (Printexc.to_string exn))
;;
