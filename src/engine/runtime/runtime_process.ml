(** Lane worker processes and cross-process migration.

    Each worker is a forked, single-threaded event loop hosting one
    [Runtime_scheduler.t] (tests/embedded harnesses), or a deployed standalone
    executable over a Unix domain socket. Commands and replies use the framed
    worker protocol with a shared-memory SPSC pair plus pipe doorbell for the
    forked transport, or length-prefixed frames for the socket transport. A
    worker can be killed independently, and task state moves between workers
    only through the freeze/load/fence/activate protocol. *)

open Runtime_worker_protocol

type loader =
  | Loader
      :  (module Runtime_scheduler.PARAMETRIC_TASK with type config = 'c)
      * 'c
      -> loader

type config =
  { init : unit -> Runtime_scheduler.t
  ; module_for :
      code_hash:string
      -> schema_version:int
      -> (module Runtime_scheduler.TASK) option
  }

type v2_config =
  { init : unit -> Runtime_scheduler.t
  ; module_for :
      code_hash:string
      -> schema_version:int
      -> (module Runtime_scheduler.TASK) option
  ; load_task :
      task_id:string
      -> code_hash:string
      -> schema_version:int
      -> config_digest:string
      -> loader option
  }

(** Configuration for the deployed socket worker executable. The executable
    decodes the opaque config blob when [Configure] arrives and returns it from
    [load_task] by task id/digest. *)
type service_config =
  { init : unit -> Runtime_scheduler.t
  ; configure : task_id:string -> config_blob:string -> (unit, string) result
  ; load_task :
      task_id:string
      -> code_hash:string
      -> schema_version:int
      -> config_digest:string
      -> loader option
  }

let command_capacity = 32
let command_slot = 65536
let response_capacity = 32
let response_slot = 131072

type transport =
  | Shm_transport of
      { shm : Runtime_shm.t
      ; cmd_lay : Runtime_ring.Spsc.layout
      ; resp_lay : Runtime_ring.Spsc.layout
      ; qcmd : Runtime_ring.Spsc.t
      ; qresp : Runtime_ring.Spsc.t
      ; cmd_w : Unix.file_descr
      ; resp_r : Unix.file_descr
      }
  | Socket_transport of
      { fd : Unix.file_descr
      ; socket_path : string
      }

type worker =
  { id : int
  ; pid : int
  ; transport : transport
  ; mutable next_rid : int64
  ; mutable alive : bool
  ; mutable async_responses : response list
  }

let next_id = Atomic.make 0
let now_ns = Runtime_clock.now_ns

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

let read_frame fd : (string, string) result =
  match read_all_fd fd 4 with
  | None -> Error "worker socket closed"
  | Some raw ->
    let b i = Char.code raw.[i] in
    let n = b 0 lor (b 1 lsl 8) lor (b 2 lsl 16) lor (b 3 lsl 24) in
    if n < 0 || n > 16 lsl 20
    then Error "worker frame too large"
    else
      (match read_all_fd fd n with
       | Some payload -> Ok payload
       | None -> Error "worker socket truncated")
;;

let send_response_ring qresp resp_w resp =
  let raw = encode_response resp in
  let rec push () =
    match Runtime_ring.Spsc.push qresp raw with
    | Published _ -> write_byte resp_w
    | Full ->
      Domain.cpu_relax ();
      push ()
    | Too_large _ ->
      let fallback =
        { rid = resp.rid; reply = Error "response exceeds worker ring slot"; effects = [] }
      in
      (match Runtime_ring.Spsc.push qresp (encode_response fallback) with
       | Published _ -> write_byte resp_w
       | _ -> ())
  in
  push ()
;;

let import_loader sched snap (Loader ((module M), config)) =
  Runtime_scheduler.import_parametric_task
    sched
    (module M)
    ~id:snap.Runtime_scheduler.task_id
    ~config
    ~frozen:true
    snap
;;

let handle_command ?load_task ?configure sched (cfg : config) = function
  | Publish { source; event } -> Published (Runtime_scheduler.publish sched ~source event)
  | Freeze task_id ->
    (match Runtime_scheduler.freeze sched task_id with
     | Ok snap -> Snapshot snap
     | Error e -> Error e)
  | Load snap ->
    let loaded : (unit, string) result =
      match load_task with
      | Some load ->
        (match
           load
             ~task_id:snap.task_id
             ~code_hash:snap.envelope.code_hash
             ~schema_version:snap.envelope.schema_version
             ~config_digest:snap.config_digest
         with
         | None -> Error "no compatible parametric task for state"
         | Some loader -> Result.map (fun _ -> ()) (import_loader sched snap loader))
      | None ->
        (match
           cfg.module_for
             ~code_hash:snap.envelope.code_hash
             ~schema_version:snap.envelope.schema_version
         with
         | None -> Error "no compatible task module for state"
         | Some (module M) ->
           (match Runtime_scheduler.import_task sched (module M) ~frozen:true snap with
            | Ok _ -> Ok ()
            | Error e -> Error e))
    in
    (match loaded with
     | Ok () -> Loaded
     | Error e -> Error e)
  | Activate task_id ->
    if Runtime_scheduler.thaw sched task_id
    then Activated
    else Error "task not frozen"
  | Remove task_id ->
    if Runtime_scheduler.remove_task sched task_id
    then Removed
    else Error "unknown task"
  | Run -> Ran
  | Ping -> Pong
  | Shutdown -> Shutdown_ack
  | Configure { task_id; config_blob } ->
    (match configure with
     | None -> Error "worker does not accept configure"
     | Some f ->
       (match f ~task_id ~config_blob with
        | Ok () -> Configured
        | Error e -> Error e))
  | Next_deadline -> Deadline (Runtime_scheduler.next_deadline sched)
  | Inspect task_id ->
    (match Runtime_scheduler.export_task sched task_id with
     | Ok snap -> Snapshot snap
     | Error e -> Error e)
;;

let run_worker ?load_task ?configure (cfg : config) ~shm ~cmd_lay ~resp_lay ~cmd_r ~resp_w =
  let qcmd = Runtime_ring.Spsc.attach shm cmd_lay in
  let qresp = Runtime_ring.Spsc.attach shm resp_lay in
  let sched = cfg.init () in
  Runtime_scheduler.run_ready sched;
  ignore (Runtime_scheduler.drain_effects sched);
  let should_stop = ref false in
  let max_batch = 256 in
  while not !should_stop do
    let now = now_ns () in
    Runtime_scheduler.advance_to sched ~now_ns:now;
    let due = Runtime_scheduler.drain_effects sched in
    if due <> [] then send_response_ring qresp resp_w { rid = -1L; reply = Ran; effects = due };
    let timeout_s =
      Runtime_clock.deadline_timeout_s ~now_ns:(now_ns ()) (Runtime_scheduler.next_deadline sched)
    in
    (try
       let readable, _, _ = Unix.select [ cmd_r ] [] [] timeout_s in
       if readable <> [] then drain_fd cmd_r
     with
     | Unix.Unix_error (Unix.EINTR, _, _) -> ()
     | _ -> ());
    let processed = ref 0 in
    let rec process () =
      if !processed < max_batch && not !should_stop
      then
        match Runtime_ring.Spsc.pop qcmd with
        | Empty -> ()
        | Message { payload; _ } ->
          incr processed;
          (match decode_request_or_error payload with
           | Error msg ->
             send_response_ring qresp resp_w
               { rid = -1L; reply = Error msg; effects = [] }
           | Ok req ->
             let reply = handle_command ?load_task ?configure sched cfg req.command in
             let is_shutdown = req.command = Shutdown in
             let effects =
               if is_shutdown
               then []
               else (
                 Runtime_scheduler.advance_to sched ~now_ns:(now_ns ());
                 Runtime_scheduler.drain_effects sched)
             in
             send_response_ring qresp resp_w
               { rid = req.rid; reply; effects };
             if is_shutdown then should_stop := true else process ())
    in
    if not !should_stop then process ()
  done
;;

let reap w =
  if not w.alive
  then true
  else (
    try
      match Unix.waitpid [ Unix.WNOHANG ] w.pid with
      | 0, _ -> false
      | _ ->
        w.alive <- false;
        true
    with
    | Unix.Unix_error (Unix.ECHILD, _, _) ->
      w.alive <- false;
      true)
;;

let spawn_impl ?load_task ?configure (cfg : config) =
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
  let qcmd = Runtime_ring.Spsc.create shm cmd_lay in
  let qresp = Runtime_ring.Spsc.create shm resp_lay in
  let cmd_r, cmd_w = Unix.pipe () in
  let resp_r, resp_w = Unix.pipe () in
  Unix.set_nonblock cmd_r;
  Unix.set_nonblock resp_r;
  match Unix.fork () with
  | 0 ->
    Unix.close cmd_w;
    Unix.close resp_r;
    (try run_worker ?load_task ?configure cfg ~shm ~cmd_lay ~resp_lay ~cmd_r ~resp_w with
     | _ -> ());
    Unix._exit 0
  | pid ->
    Unix.close cmd_r;
    Unix.close resp_w;
    { id
    ; pid
    ; transport =
        Shm_transport
          { shm; cmd_lay; resp_lay; qcmd; qresp; cmd_w; resp_r }
    ; next_rid = 1L
    ; alive = true
    ; async_responses = []
    }
;;

let spawn cfg = spawn_impl cfg

let spawn_v2 (cfg : v2_config) =
  spawn_impl
    ~load_task:cfg.load_task
    { init = cfg.init; module_for = cfg.module_for }
;;

let push_async w resp =
  w.async_responses <- w.async_responses @ [ resp ]
;;

let take_async w =
  let out = w.async_responses in
  w.async_responses <- [];
  out
;;

let recv_one_shm w rid timeout_s : (response, string) result =
  let deadline = Unix.gettimeofday () +. timeout_s in
  let result : ((response, string) result) option ref = ref None in
  while Option.is_none !result do
    let remaining = deadline -. Unix.gettimeofday () in
    if remaining <= 0.0
    then result := Some (Error "worker response timeout")
    else (
      match w.transport with
      | Shm_transport t ->
        let readable, _, _ =
          try Unix.select [ t.resp_r ] [] [] (Float.min 0.05 remaining) with
          | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
        in
        if readable <> [] then drain_fd t.resp_r;
        let rec pop () =
          match Runtime_ring.Spsc.pop t.qresp with
          | Empty -> ()
          | Message { payload; _ } ->
            (match decode_response_or_error payload with
             | Ok resp when Int64.equal resp.rid rid ->
               result := Some (Ok resp);
               pop ()
             | Ok resp ->
               push_async w resp;
               pop ()
             | Error msg ->
               if Option.is_none !result then result := Some (Error msg))
        in
        pop ();
        if Option.is_none !result && reap w
        then result := Some (Error "worker exited while waiting for response")
      | Socket_transport _ -> result := Some (Error "transport mismatch"))
  done;
  Option.get !result

let recv_one_socket w rid timeout_s : (response, string) result =
  let deadline = Unix.gettimeofday () +. timeout_s in
  let result : ((response, string) result) option ref = ref None in
  while Option.is_none !result do
    let remaining = deadline -. Unix.gettimeofday () in
    if remaining <= 0.0
    then result := Some (Error "worker response timeout")
    else (
      match w.transport with
      | Socket_transport t ->
        let readable, _, _ =
          try Unix.select [ t.fd ] [] [] (Float.min 0.05 remaining) with
          | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
        in
        if readable <> [] then (
          match read_frame t.fd with
          | Error e -> result := Some (Error e)
          | Ok raw ->
            (match decode_response_or_error raw with
             | Ok resp when Int64.equal resp.rid rid -> result := Some (Ok resp)
             | Ok resp -> push_async w resp
             | Error msg ->
               if Option.is_none !result then result := Some (Error msg)));
        if Option.is_none !result && reap w
        then result := Some (Error "worker exited while waiting for response")
      | Shm_transport _ -> result := Some (Error "transport mismatch"))
  done;
  Option.get !result

let call ?(timeout_s = 10.0) w command : (response, string) result =
  if reap w
  then Error "worker is not alive"
  else (
    let rid = w.next_rid in
    w.next_rid <- Int64.add rid 1L;
    let raw = encode_request { rid; command } in
    match w.transport with
    | Shm_transport t ->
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
      then Error "worker command queue unavailable"
      else recv_one_shm w rid timeout_s
    | Socket_transport t ->
      (try
         write_frame t.fd raw;
         recv_one_socket w rid timeout_s
       with
       | exn -> Error (Printexc.to_string exn)))
;;

let poll_async w : response list =
  let out = ref [] in
  (match w.transport with
   | Shm_transport t ->
     let rec pop () =
       match Runtime_ring.Spsc.pop t.qresp with
       | Empty -> ()
       | Message { payload; _ } ->
         (match decode_response_or_error payload with
          | Ok resp -> out := !out @ [ resp ]; pop ()
          | Error _ -> pop ())
     in
     pop ()
   | Socket_transport t ->
     let rec drain () =
       let readable, _, _ =
         try Unix.select [ t.fd ] [] [] 0.0 with
         | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
         | _ -> [], [], []
       in
       if readable <> []
       then
         match read_frame t.fd with
         | Ok raw ->
           (match decode_response_or_error raw with
            | Ok resp -> out := !out @ [ resp ]
            | Error _ -> ());
           drain ()
         | Error _ -> ()
     in
     drain ());
  let queued = take_async w in
  queued @ !out
;;

let worker_fd w =
  match w.transport with
  | Socket_transport t -> Some t.fd
  | Shm_transport _ -> None
;;

let configure w ~task_id ~config_blob =
  match call w (Configure { task_id; config_blob }) with
  | Ok { reply = Configured; _ } -> Ok ()
  | Ok { reply = Error e; _ } -> Error e
  | Ok _ -> Error "unexpected configure reply"
  | Error e -> Error e
;;

let next_deadline w =
  match call w Next_deadline with
  | Ok { reply = Deadline d; _ } -> Some d
  | _ -> None
;;

let connect_socket path deadline : (Unix.file_descr, string) result =
  let rec go () : (Unix.file_descr, string) result =
    if Unix.gettimeofday () >= deadline
    then Error "worker socket connect timeout"
    else
      try
        let fd = Unix.socket Unix.PF_UNIX Unix.SOCK_STREAM 0 in
        Unix.connect fd (Unix.ADDR_UNIX path);
        Ok fd
      with
      | Unix.Unix_error ((Unix.ENOENT | Unix.ECONNREFUSED), _, _) ->
        ignore (Unix.select [] [] [] 0.01);
        go ()
      | exn -> Error (Printexc.to_string exn)
  in
  go ()
;;

let spawn_exec ?(env = [||]) ~executable ~args ~socket_path () : (worker, string) result =
  let id = Atomic.fetch_and_add next_id 1 in
  let argv = Array.of_list (executable :: args) in
  (try Sys.remove socket_path with
   | _ -> ());
  let pid =
    try
      Unix.create_process_env
        executable
        argv
        env
        Unix.stdin
        Unix.stdout
        Unix.stderr
    with
    | exn ->
      failwith
        (Printf.sprintf
           "cannot start lane executable %s: %s"
           executable
           (Printexc.to_string exn))
  in
  let deadline = Unix.gettimeofday () +. 10.0 in
  match connect_socket socket_path deadline with
  | Error e ->
    (try Unix.kill pid Sys.sigkill with
     | _ -> ());
    (try ignore (Unix.waitpid [] pid) with
     | _ -> ());
    Error e
  | Ok fd ->
    (match read_frame fd with
     | Error e -> Error e
     | Ok raw ->
       (match decode_response_or_error raw with
        | Ok { rid = 0L; reply = Ran; _ } ->
          Ok
            { id
            ; pid
            ; transport = Socket_transport { fd; socket_path }
            ; next_rid = 1L
            ; alive = true
            ; async_responses = []
            }
        | Ok { reply = Error e; _ } | Error e -> Error e
        | Ok _ -> Error "unexpected worker startup reply"))
;;

let close_fds w =
  match w.transport with
  | Shm_transport t ->
    (try Unix.close t.cmd_w with
     | _ -> ());
    (try Unix.close t.resp_r with
     | _ -> ())
  | Socket_transport t ->
    (try Unix.close t.fd with
     | _ -> ());
    (try Sys.remove t.socket_path with
     | _ -> ())
;;

let shutdown w =
  let result =
    if w.alive
    then
      match call w Shutdown with
      | Ok { reply = Shutdown_ack; _ } -> Ok ()
      | Ok _ -> Error "unexpected shutdown response"
      | Error e -> Error e
    else Ok ()
  in
  close_fds w;
  (try
     let _, _ = Unix.waitpid [] w.pid in
     w.alive <- false
   with
   | _ -> w.alive <- false);
  result
;;

let kill w =
  if w.alive
  then (
    (try Unix.kill w.pid Sys.sigkill with
     | _ -> ());
    close_fds w;
    (try
       let _, _ = Unix.waitpid [] w.pid in
       w.alive <- false
     with
     | _ -> w.alive <- false))
;;

(** Serve one connected lane-worker client over a Unix socket. The executable
    passes its [service_config]; configuration blobs are decoded by [configure]
    and parametric state is restored by [load_task]. *)
let serve_socket_worker ~socket_path (cfg : service_config) () : (unit, string) result =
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
            let sched = cfg.init () in
            Runtime_scheduler.run_ready sched;
            ignore (Runtime_scheduler.drain_effects sched);
            let base_cfg =
              { init = cfg.init
              ; module_for = (fun ~code_hash:_ ~schema_version:_ -> None)
              }
            in
            let send resp =
              write_frame client (encode_response resp)
            in
            send { rid = 0L; reply = Ran; effects = [] };
            let should_stop = ref false in
            while not !should_stop do
              let previous_deadline = Runtime_scheduler.next_deadline sched in
              let timeout_s =
                Runtime_clock.deadline_timeout_s
                  ~now_ns:(now_ns ())
                  previous_deadline
              in
              let readable, _, _ =
                try Unix.select [ client ] [] [] timeout_s with
                | Unix.Unix_error (Unix.EINTR, _, _) -> [], [], []
              in
              Runtime_scheduler.advance_to sched ~now_ns:(now_ns ());
              let due = Runtime_scheduler.drain_effects sched in
              if due <> [] then send { rid = -1L; reply = Ran; effects = due };
              if readable <> [] then (
                match read_frame client with
                | Error e -> raise (Failure e)
                | Ok raw ->
                  (match decode_request_or_error raw with
                   | Error msg ->
                     send { rid = -1L; reply = Error msg; effects = [] }
                   | Ok req ->
                     let reply =
                       handle_command
                         ~load_task:cfg.load_task
                         ~configure:cfg.configure
                         sched
                         base_cfg
                         req.command
                     in
                     let is_shutdown = req.command = Shutdown in
                     let effects =
                       if is_shutdown
                       then []
                       else (
                         Runtime_scheduler.advance_to sched ~now_ns:(now_ns ());
                         Runtime_scheduler.drain_effects sched)
                     in
                     send { rid = req.rid; reply; effects };
                     if is_shutdown then should_stop := true))
            done;
            Ok ())
      with
      | Failure e -> Error e
      | Unix.Unix_error (e, fn, _) ->
        Error (Printf.sprintf "%s: %s" fn (Unix.error_message e))
      | exn -> Error (Printexc.to_string exn))
;;

type migration_outcome =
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

let migrate_workers_with_recovery
      ~(reconcile : task_id:string -> epoch:int64 -> (unit, string) result)
      ~(warmup : task_id:string -> epoch:int64 -> (unit, string) result)
      ~(source : worker)
      ~(target : worker)
      ~task_id
      ~new_epoch
      ~(fence : task_id:string -> epoch:int64 -> Runtime_migration.fence_result)
  =
  let reconcile _epoch = reconcile ~task_id ~epoch:new_epoch in
  let warmup _epoch = warmup ~task_id ~epoch:new_epoch in
  match call source (Freeze task_id) with
  | Error reason -> Aborted { reason; source_restored = true }
  | Ok { reply = Snapshot snapshot; _ } ->
    if Int64.compare new_epoch snapshot.epoch <= 0
    then Aborted { reason = "new epoch must exceed current epoch"; source_restored = true }
    else (
      let next_snapshot = { snapshot with epoch = new_epoch } in
      match call target (Load next_snapshot) with
      | Error reason | Ok { reply = Error reason; _ } ->
        ignore (call source (Activate task_id));
        Aborted { reason; source_restored = true }
      | Ok _ ->
        (match fence ~task_id ~epoch:new_epoch with
         | Runtime_migration.Fence_failed reason ->
           ignore (call target (Remove task_id));
           ignore (call source (Activate task_id));
           Aborted { reason; source_restored = true }
         | Runtime_migration.Fence_unknown reason ->
           Needs_recovery { reason; epoch = new_epoch; snapshot = next_snapshot }
         | Runtime_migration.Fence_advanced ->
           (match reconcile new_epoch with
            | Error reason ->
              Needs_recovery { reason = "reconcile: " ^ reason; epoch = new_epoch; snapshot = next_snapshot }
            | Ok () ->
              (match warmup new_epoch with
               | Error reason ->
                 Needs_recovery
                   { reason = "warmup: " ^ reason; epoch = new_epoch; snapshot = next_snapshot }
               | Ok () ->
                 (match call target (Activate task_id) with
                  | Ok { reply = Activated; _ } ->
                    ignore (call source (Remove task_id));
                    Committed { epoch = new_epoch; snapshot = next_snapshot }
                  | Ok { reply = Error reason; _ } | Error reason ->
                    Needs_recovery { reason; epoch = new_epoch; snapshot = next_snapshot }
                  | Ok _ ->
                    Needs_recovery
                      { reason = "unexpected activate reply"
                      ; epoch = new_epoch
                      ; snapshot = next_snapshot
                      })))))
  | Ok { reply = Error reason; _ } ->
    Aborted { reason; source_restored = true }
  | Ok _ ->
    Aborted { reason = "unexpected freeze reply"; source_restored = true }
;;

let migrate_workers
      ~(source : worker)
      ~(target : worker)
      ~task_id
      ~new_epoch
      ~(fence : task_id:string -> epoch:int64 -> Runtime_migration.fence_result)
  =
  migrate_workers_with_recovery
    ~reconcile:(fun ~task_id:_ ~epoch:_ -> Ok ())
    ~warmup:(fun ~task_id:_ ~epoch:_ -> Ok ())
    ~source
    ~target
    ~task_id
    ~new_epoch
    ~fence
;;
