(** Kraken Trading WebSocket Client. Manages an authenticated WebSocket connection to the
    Kraken v2 API for order placement, amendment, and cancellation. Provides connection
    lifecycle management, request/response correlation via req_id, automatic reconnection
    with subscription replay, and stale request cleanup. *)

open Lwt.Infix
open Concurrency

let section = "kraken_trading_client"

open Kraken_common_types

(** Re-export of shared Conduit TLS context constructor. *)
let get_conduit_ctx = get_conduit_ctx

(** Atomic flag indicating that a graceful shutdown has been requested. *)
let shutdown_requested = Atomic.make false

(** Atomic flag preventing concurrent execution of cleanup handlers. *)
let cleanup_handler_started = Atomic.make false

(** Sets [shutdown_requested] to true, causing reader and periodic loops to exit. *)
let signal_shutdown () = Atomic.set shutdown_requested true

let string_contains str substr =
  let str_len = String.length str
  and substr_len = String.length substr in
  if substr_len > str_len
  then false
  else (
    let rec loop i =
      if i + substr_len > str_len
      then false
      else if String.sub str i substr_len = substr
      then true
      else loop (i + 1)
    in
    loop 0)
;;

module Response_table = Hashtbl.Make (struct
    type t = int

    let equal = Int.equal
    let hash = Hashtbl.hash
  end)

module Heartbeat_bus = Event_bus.Make (struct
    type t = unit
  end)

module Connection_bus = Event_bus.Make (struct
    type t =
      [ `Connected
      | `Disconnected of string
      ]
  end)

type connection_with_generation =
  { conn : Ws_lwt.conn
  ; generation : int
  }

module RingBuffer = Ring_buffer.RingBuffer

let message_buffer = RingBuffer.create 32
let message_condition = Lwt_condition.create ()

type state =
  { mutex : Lwt_mutex.t
  ; mutable conn : connection_with_generation option
  ; mutable connecting : bool
  ; mutable connection_generation : int
  ; responses : (Kraken_common_types.ws_response Lwt.u * string * float) Response_table.t
  (** Pending requests keyed by req_id. Values: (wakener, expected_method,
      send_timestamp). *)
  ; mutable on_failure : (string -> unit) option
  ; connected : bool Atomic.t
  ; mutable subscriptions : Yojson.Safe.t list
  (** Registered subscription messages replayed on each reconnection. *)
  ; connection_ready : unit Lwt_condition.t
  (** Broadcast when a connection attempt completes, whether successful or failed. *)
  }

let state =
  { mutex = Lwt_mutex.create ()
  ; conn = None
  ; connecting = false
  ; connection_generation = 0
  ; responses = Response_table.create 32
  ; on_failure = None
  ; connected = Atomic.make false
  ; subscriptions = []
  ; connection_ready = Lwt_condition.create ()
  }
;;

(** Condition broadcast when the reader loop terminates for any reason.
    [ensure_connection] blocks on this signal so the supervisor detects connection loss
    without holding a persistent promise reference. *)
let reader_done : unit Lwt_condition.t = Lwt_condition.create ()

let get_message_buffer () = message_buffer
let get_message_condition () = message_condition
let heartbeat_bus = Heartbeat_bus.create "kraken_trading_heartbeat"
let connection_bus = Connection_bus.create "kraken_trading_connection"
let heartbeat_stream () = Heartbeat_bus.subscribe heartbeat_bus
let connection_stream () = Connection_bus.subscribe connection_bus
let notify_heartbeat () = Heartbeat_bus.publish heartbeat_bus ()
let notify_connection status = Connection_bus.publish connection_bus status

let rec json_to_string_precise ?field_name symbol json =
  match json with
  | `Null -> "null"
  | `Bool b -> if b then "true" else "false"
  | `Int i -> string_of_int i
  | `Float f ->
    let precision =
      match symbol with
      | Some sym ->
        (match Kraken_instruments_feed.get_precision_info sym with
         | Some (price_precision, qty_precision) ->
           (match field_name with
            | Some name when string_contains name "price" -> price_precision
            | Some name when string_contains name "qty" -> qty_precision
            | Some name when string_contains name "order_qty" -> qty_precision
            | Some name when string_contains name "limit_price" -> price_precision
            | Some name when string_contains name "trigger_price" -> price_precision
            | Some name when string_contains name "display_qty" -> qty_precision
            | _ -> qty_precision)
         | None -> 8)
      | None -> 8
    in
    Printf.sprintf "%.*f" precision f
  | `String s ->
    "\""
    ^ String.concat
        ""
        (List.map
           (function
             | '"' -> "\\\""
             | '\\' -> "\\\\"
             | '\b' -> "\\b"
             | '\012' -> "\\f"
             | '\n' -> "\\n"
             | '\r' -> "\\r"
             | '\t' -> "\\t"
             | c -> String.make 1 c)
           (List.init (String.length s) (String.get s)))
    ^ "\""
  | `List items ->
    "["
    ^ String.concat "," (List.map (json_to_string_precise ?field_name symbol) items)
    ^ "]"
  | `Assoc pairs ->
    "{"
    ^ String.concat
        ","
        (List.map
           (fun (k, v) ->
             "\"" ^ k ^ "\":" ^ json_to_string_precise ~field_name:k symbol v)
           pairs)
    ^ "}"
  | `Intlit s -> s
  | `Tuple _ | `Variant _ ->
    failwith "json_to_string_precise: Tuple and Variant not supported"
;;

let parse_ws_response json : Kraken_common_types.ws_response =
  let method_ =
    Yojson.Safe.Util.(
      member "method" json |> to_string_option |> Option.value ~default:"")
  in
  if String.equal method_ "pong"
  then (
    let req_id = Yojson.Safe.Util.(member "req_id" json |> to_int_option) in
    let time_in =
      Yojson.Safe.Util.(
        member "time_in" json |> to_string_option |> Option.value ~default:"")
    in
    let time_out =
      Yojson.Safe.Util.(
        member "time_out" json |> to_string_option |> Option.value ~default:"")
    in
    { method_
    ; success = true
    ; req_id
    ; time_in
    ; time_out
    ; result = None
    ; error = None
    ; warnings = None
    })
  else (
    let success =
      Yojson.Safe.Util.(
        member "success" json |> to_bool_option |> Option.value ~default:false)
    in
    let req_id = Yojson.Safe.Util.(member "req_id" json |> to_int_option) in
    let time_in =
      Yojson.Safe.Util.(
        member "time_in" json |> to_string_option |> Option.value ~default:"")
    in
    let time_out =
      Yojson.Safe.Util.(
        member "time_out" json |> to_string_option |> Option.value ~default:"")
    in
    let result = Yojson.Safe.Util.(member "result" json |> Option.some) in
    let error = Yojson.Safe.Util.(member "error" json |> to_string_option) in
    let warnings =
      match Yojson.Safe.Util.member "warnings" json with
      | `List lst -> Some (List.filter_map Yojson.Safe.Util.to_string_option lst)
      | _ -> None
    in
    { method_; success; req_id; time_in; time_out; result; error; warnings })
;;

let resolve_response req_id (response : Kraken_common_types.ws_response) =
  (* Acquire mutex only for the table lookup and removal. *)
  Lwt_mutex.with_lock state.mutex (fun () ->
    try
      let wakener, expected_method, _timestamp =
        Response_table.find state.responses req_id
      in
      Response_table.remove state.responses req_id;
      Lwt.return (Some (wakener, expected_method))
    with
    | Not_found -> Lwt.return None)
  >>= function
  | Some (wakener, expected_method) ->
    (* Validate that the response method matches the expected method. ping/pong is an
       allowed alias. *)
    let is_valid_response =
      expected_method = response.method_
      || (expected_method = "ping" && response.method_ = "pong")
    in
    if not is_valid_response
    then (
      Logging.error_f
        ~section
        "Response method mismatch for req_id=%d: expected '%s', got '%s' (response \
         discarded)"
        req_id
        expected_method
        response.method_;
      Lwt.return_unit)
    else (
      (* Resolve the promise outside the mutex to reduce contention. *)
      (try Lwt.wakeup_later wakener response with
       | Invalid_argument _ ->
         (* Promise already resolved, typically by a preceding timeout. *)
         Logging.debug_f
           ~section
           "Promise for req_id=%d was already resolved (likely timeout), response \
            discarded"
           req_id);
      Lwt.return_unit)
  | None ->
    Logging.warn_f
      ~section
      "No waiter found for req_id=%d (response arrived after timeout, method=%s, \
       success=%b)"
      req_id
      response.method_
      response.success;
    Lwt.return_unit
;;

let fail_all_pending reason =
  let pending =
    Lwt_mutex.with_lock state.mutex (fun () ->
      let wakers =
        Response_table.fold (fun _ (wak, _, _) acc -> wak :: acc) state.responses []
      in
      Response_table.clear state.responses;
      Lwt.return wakers)
  in
  pending
  >|= List.iter (fun wak ->
    try Lwt.wakeup_later_exn wak (Failure reason) with
    | Invalid_argument _ ->
      Logging.debug
        ~section
        "Attempted to wake already-resolved promise during fail_all_pending")
;;

let reset_state conn ~notify_failure reason =
  (* Snapshot and clear connection state under the mutex. *)
  Lwt_mutex.with_lock state.mutex (fun () ->
    match state.conn with
    | Some current when current.conn == conn ->
      let old_generation = state.connection_generation in
      let new_generation = old_generation + 1 in
      let wakers =
        Response_table.fold (fun _ (wak, _, _) acc -> wak :: acc) state.responses []
      in
      let pending_count = Response_table.length state.responses in
      ignore pending_count;
      Response_table.clear state.responses;
      state.conn <- None;
      state.connecting <- false;
      state.connection_generation <- new_generation;
      (* Unblock any ensure_connection callers waiting in the `Wait branch. *)
      Lwt_condition.broadcast state.connection_ready ();
      Atomic.set state.connected false;
      let failure_cb = if notify_failure then state.on_failure else None in
      Lwt.return (wakers, true, failure_cb, pending_count)
    | _ ->
      state.connecting <- false;
      Lwt_condition.broadcast state.connection_ready ();
      Lwt.return ([], false, None, 0))
  >>= fun (wakers, should_reset, failure_cb, pending_count) ->
  if not should_reset
  then Lwt.return_unit
  else (
    (* Reader loop terminates naturally upon detecting a generation mismatch. *)
    ignore pending_count;
    Lwt.catch (fun () -> Ws_lwt.close_transport conn) (fun _ -> Lwt.return_unit)
    >>= fun () ->
    List.iter
      (fun wak ->
        try Lwt.wakeup_later_exn wak (Failure reason) with
        | Invalid_argument _ -> ())
      wakers;
    notify_connection (`Disconnected reason);
    (match failure_cb with
     | Some f -> f reason
     | None -> ());
    Lwt.return_unit)
;;

let handle_frame frame ~expected_generation =
  Concurrency.Tick_event_bus.publish_tick ();
  notify_heartbeat ();
  let content = frame.Websocket.Frame.content in
  (* Offload executions and balances to the Parse_worker domain via a raw-string prefix
     check before the Yojson parse. Request/response frames always carry a "method" field
     and never match. Never decode inline while a worker owns the handler: a full queue
     awaits capacity (socket backpressure); a stalled queue fails the session so reconnect
     resynchronizes. *)
  let handle_inline () =
    try
      let json = Yojson.Safe.from_string content in
      let open Yojson.Safe.Util in
      let method_opt = member "method" json |> to_string_option in
      match method_opt with
      | Some _ ->
        let response = parse_ws_response json in
        (match response.req_id with
         | Some req_id ->
           (* Atomically check generation match or pending req_id presence; only discard
              if neither holds. *)
           Lwt_mutex.with_lock state.mutex (fun () ->
             let current_gen = state.connection_generation in
             let req_id_exists = Response_table.mem state.responses req_id in
             (* Process if current generation matches or req_id is still pending (delayed
                response). *)
             let should_process = expected_generation = current_gen || req_id_exists in
             Lwt.return (should_process, req_id_exists, current_gen))
           >>= fun (should_process, _, _) ->
           if not should_process
           then Lwt.return_unit
           else
             (* Resolve synchronously to prevent a timeout race. *)
             resolve_response req_id response >>= fun () -> Lwt.return_unit
         | None -> Lwt.return_unit)
      | None ->
        (match member "channel" json |> to_string_option with
         | Some "heartbeat" -> Lwt.return_unit
         | _ ->
           RingBuffer.write message_buffer json;
           Lwt_condition.broadcast message_condition ();
           Lwt.return_unit)
    with
    | exn ->
      Logging.error
        ~section
        (Printf.sprintf
           "Failed to handle trading frame synchronously: %s"
           (Printexc.to_string exn));
      Lwt.return_unit
  in
  let offload =
    if String.starts_with ~prefix:"{\"channel\":\"executions" content
       && not (Kraken_order_transport.execution_from_fix ())
    then Some (`Exec, content)
    else if String.starts_with ~prefix:"{\"channel\":\"balances" content
    then Some (`Balances, content)
    else None
  in
  match offload with
  | None -> handle_inline ()
  | Some (kind, raw) ->
    let status =
      match kind with
      | `Exec -> Concurrency.Parse_worker.try_submit "kraken_exec" raw
      | `Balances -> Concurrency.Parse_worker.try_submit_frame "kraken" raw
    in
    (match status with
     | Concurrency.Parse_worker.Queued -> Lwt.return_unit
     | Unregistered -> handle_inline ()
     | Full ->
       let wait =
         match kind with
         | `Exec -> Concurrency.Parse_worker_lwt.await_submit ~timeout_s:5.0 "kraken_exec" raw
         | `Balances ->
           Concurrency.Parse_worker_lwt.await_submit_frame ~timeout_s:5.0 "kraken" raw
       in
       wait
       >>= (function
        | Concurrency.Parse_worker_lwt.Queued -> Lwt.return_unit
        | Unregistered -> handle_inline ()
        | Stalled ->
          let reason =
            Printf.sprintf
              "Kraken %s parse queue stalled for 5.0s"
              (match kind with
               | `Exec -> "executions"
               | `Balances -> "balances")
          in
          Logging.error_f ~section "%s: reconnecting" reason;
          Lwt.fail (Failure reason)))
;;

(** Starts the WebSocket reader loop for a given connection generation. Each frame read
    spawns the next iteration via [Lwt.async] to prevent promise chain accumulation.
    Signals [reader_done] on termination. *)
let start_reader conn generation =
  let stream =
    Lwt_stream.from (fun () ->
      if Atomic.get shutdown_requested
      then Lwt.return_none
      else if state.connection_generation <> generation
      then Lwt.return_none
      else
        Lwt.catch
          (fun () -> Ws_lwt.read conn >>= fun frame -> Lwt.return_some frame)
          (function
            | End_of_file -> Lwt.return_none
            | exn -> Lwt.fail exn))
  in
  let process_frame = function
    | { Websocket.Frame.opcode = Websocket.Frame.Opcode.Close; _ } ->
      Logging.warn_f
        ~section
        "Trading WebSocket closed by server (generation %d)"
        generation;
      reset_state conn ~notify_failure:true "Connection closed by server"
      >>= fun () -> Lwt.return_unit
    | frame ->
      Lwt.catch
        (fun () -> handle_frame frame ~expected_generation:generation)
        (fun exn ->
          let reason = Printexc.to_string exn in
          Logging.error_f
            ~section
            "Error handling Kraken trading frame: %s"
            reason;
          let stalled =
            match exn with
            | Failure msg ->
              String.starts_with ~prefix:"Kraken " msg
              && Error_handling.string_contains msg "parse queue stalled"
            | _ -> false
          in
          if stalled then reset_state conn ~notify_failure:true reason else Lwt.return_unit)
  in
  let done_p =
    Lwt.catch
      (fun () -> Concurrency.Lwt_util.consume_stream_s process_frame stream)
      (fun exn ->
        match exn with
        | Failure msg when msg = "Connection closed by server" ->
          reset_state conn ~notify_failure:true "Connection closed by server"
        | _ ->
          let reason =
            Printf.sprintf
              "WebSocket read error (generation %d): %s"
              generation
              (Printexc.to_string exn)
          in
          Logging.error ~section reason;
          reset_state conn ~notify_failure:true reason)
  in
  Lwt.async (fun () ->
    done_p
    >>= fun () ->
    if Atomic.get shutdown_requested
    then (
      Logging.info_f ~section "Reader loop shutting down (generation %d)" generation;
      Lwt_condition.broadcast reader_done ();
      Lwt.return_unit)
    else if state.connection_generation <> generation
    then (
      Lwt_condition.broadcast reader_done ();
      Lwt.return_unit)
    else (
      Logging.warn_f
        ~section
        "Trading WebSocket connection closed unexpectedly (End_of_file, generation %d)"
        generation;
      reset_state conn ~notify_failure:true "Connection closed unexpectedly (End_of_file)"
      >>= fun () ->
      Lwt_condition.broadcast reader_done ();
      Lwt.return_unit));
  ()
;;

let connect _token : Ws_lwt.conn Lwt.t =
  let uri = Uri.of_string "wss://ws-auth.kraken.com/v2" in
  Logging.debug ~section "Connecting to Kraken authenticated WebSocket for trading...";
  let ctx = get_conduit_ctx () in
  (* Bounded dial across every A record: a half-open handshake would block the main loop. *)
  Ws_lwt.connect_failover
    ~ctx
    ~timeout_s:20.0
    ~tls_host:"ws-auth.kraken.com"
    ~port:443
    uri
  >>= fun (conn, dialed_ip) ->
  Logging.info_f ~section "Trading WebSocket connection established via %s" dialed_ip;
  Lwt.return conn
;;

let ensure_connection ?on_failure ?on_connected token =
  Lwt_mutex.with_lock state.mutex (fun () ->
    (match on_failure with
     | Some f -> state.on_failure <- Some f
     | None -> ());
    if state.conn <> None
    then (
      (* Reuse existing connection; invoke on_connected callback if registered. *)
      (match on_connected with
       | Some f -> f ()
       | None -> ());
      Lwt.return `Already)
    else if state.connecting
    then Lwt.return `Wait
    else (
      Logging.debug ~section "Starting new connection";
      state.connecting <- true;
      Lwt.return `Connect))
  >>= function
  | `Already -> Lwt.return_unit
  | `Wait ->
    (* Block on [connection_ready] condition until the in-progress attempt completes. *)
    let rec wait_for_connection () =
      Lwt_condition.wait state.connection_ready
      >>= fun () ->
      Lwt_mutex.with_lock state.mutex (fun () ->
        if state.conn <> None
        then (
          (match on_connected with
           | Some f -> f ()
           | None -> ());
          Lwt.return true)
        else if state.connecting
        then Lwt.return false
        else (* Connection attempt failed; stop waiting. *)
          Lwt.return true)
      >>= fun done_ -> if done_ then Lwt.return_unit else wait_for_connection ()
    in
    wait_for_connection ()
  | `Connect ->
    Lwt.catch
      (fun () ->
        connect token
        >>= fun conn ->
        Lwt_mutex.with_lock state.mutex (fun () ->
          let generation = state.connection_generation in
          state.connecting <- false;
          state.conn <- Some { conn; generation };
          Atomic.set state.connected true;
          Lwt_condition.broadcast state.connection_ready ();
          Lwt.return (Some (conn, generation))))
      (fun exn ->
        Lwt_mutex.with_lock state.mutex (fun () ->
          state.connecting <- false;
          Lwt_condition.broadcast state.connection_ready ();
          Lwt.return_unit)
        >>= fun () -> Lwt.fail exn)
    >>= (function
     | None ->
       Logging.error ~section "Connection establishment failed, no connection returned";
       Lwt.return_unit
     | Some (conn, generation) ->
       Logging.debug_f
         ~section
         "Connection established successfully (generation %d)"
         generation;
       start_reader conn generation;
       notify_connection `Connected;
       (* Replay all registered subscriptions on the new connection. *)
       Lwt_mutex.with_lock state.mutex (fun () -> Lwt.return state.subscriptions)
       >>= fun subs ->
       Lwt_list.iter_s
         (fun sub ->
           let content = Yojson.Safe.to_string sub in
           Ws_lwt.write conn (Websocket.Frame.create ~content ()))
         (List.rev subs)
       >>= fun () ->
       (match on_connected with
        | Some f -> f ()
        | None -> ());
       (* Wait on this generation's reader. A bare [reader_done] wait can be woken by a
          superseded reader and would resolve this promise while the socket is live. *)
       let rec await_reader_done () =
         Lwt_mutex.with_lock state.mutex (fun () ->
           Lwt.return (state.connection_generation <> generation))
         >>= fun gone ->
         if gone
         then Lwt.return_unit
         else
           Lwt.pick
             [ (Lwt_condition.wait reader_done >|= fun () -> ())
             ; (Lwt_unix.sleep 1.0 >|= fun () -> ())
             ]
           >>= await_reader_done
       in
       await_reader_done ()
       >>= fun () ->
       Logging.warn_f
         ~section
         "Reader completed (generation %d), connection function returning"
         generation;
       Lwt.return_unit)
;;

let cleanup_mvar : unit Lwt_mvar.t = Lwt_mvar.create_empty ()

let request_cleanup () =
  if Lwt_mvar.is_empty cleanup_mvar
  then Lwt.async (fun () -> Lwt_mvar.put cleanup_mvar ())
;;

let cleanup_stale_response_entries ~reason () =
  if Atomic.get shutdown_requested
  then Lwt.return_unit
  else
    Lwt.catch
      (fun () ->
        let now = Unix.time () in
        let stale_entries = ref [] in
        Lwt_mutex.with_lock state.mutex (fun () ->
          if Atomic.get shutdown_requested
          then Lwt.return_unit
          else (
            Response_table.iter
              (fun req_id (wakener, expected_method, timestamp) ->
                if now -. timestamp > 30.0
                then
                  stale_entries
                  := (req_id, wakener, expected_method, timestamp) :: !stale_entries)
              state.responses;
            List.iter
              (fun (req_id, wakener, _, timestamp) ->
                Response_table.remove state.responses req_id;
                (* Fail the stale promise to release associated memory. *)
                try
                  Lwt.wakeup_later_exn
                    wakener
                    (Failure
                       (Printf.sprintf "Request timed out after %.1fs" (now -. timestamp)))
                with
                | Invalid_argument _ -> ())
              !stale_entries;
            Lwt.return_unit)))
      (fun exn ->
        if not (Atomic.get shutdown_requested)
        then
          Logging.error_f
            ~section
            "Error during response table cleanup (reason=%s): %s"
            reason
            (Printexc.to_string exn);
        Lwt.return_unit)
;;

let periodic_tasks_started = Atomic.make false

let start_periodic_tasks () =
  if not (Atomic.exchange periodic_tasks_started true)
  then (
    let rec run () =
      Lwt_mvar.take cleanup_mvar
      >>= fun () ->
      cleanup_stale_response_entries ~reason:"backpressure" ()
      >>= fun () ->
      (* Spawn the next cleanup cycle asynchronously to break promise chain growth. *)
      Lwt.async run;
      Lwt.return_unit
    in
    Lwt.async run)
;;

let send_message ~message_str ~req_id ~expected_method ~timeout_ms =
  if Atomic.get shutdown_requested
  then Lwt.fail_with (Printf.sprintf "Request req_id %d cancelled due to shutdown" req_id)
  else
    (* The mutex guards [state.conn] and the response table, not the socket. Holding it
       across [Ws_lwt.write] put the process-wide trading lock in front of every other
       request for the duration of a write (and its flush). *)
    let frame = Websocket.Frame.create ~content:message_str () in
    Lwt_mutex.with_lock state.mutex (fun () ->
      match state.conn with
      | None ->
        Logging.warn_f
          ~section
          "Cannot send request req_id=%d: WebSocket not connected"
          req_id;
        Lwt.return `No_conn
      | Some conn_with_gen ->
        (* Guard against req_id collision before registering the wakener. *)
        if Response_table.mem state.responses req_id
        then (
          Logging.error_f
            ~section
            "Request ID collision detected: req_id %d already in use"
            req_id;
          Lwt.return `Collision)
        else (
          let waiter, wakener = Lwt.wait () in
          Response_table.add
            state.responses
            req_id
            (wakener, expected_method, Unix.time ());
          let pending_count = Response_table.length state.responses in
          Lwt.return (`Ready (conn_with_gen, waiter, pending_count))))
    >>= function
    | `No_conn -> Lwt.fail (Failure "Trading WebSocket not connected")
    | `Collision ->
      Lwt.fail
        (Failure
           (Printf.sprintf "Request ID collision detected: req_id %d already in use" req_id))
    | `Ready (conn_with_gen, waiter, pending_count) ->
      (if pending_count > 10
       then (
         Logging.warn_f
           ~section
           "Response table size is high: %d pending requests"
           pending_count;
         request_cleanup ()));
      Lwt.catch
        (fun () -> Ws_lwt.write conn_with_gen.conn frame >|= fun () -> waiter)
        (fun exn ->
          Logging.error_f
            ~section
            "Request req_id=%d: failed to write to WebSocket: %s"
            req_id
            (Printexc.to_string exn);
          Lwt_mutex.with_lock state.mutex (fun () ->
            Response_table.remove state.responses req_id;
            Lwt.return_unit)
          >>= fun () -> Lwt.fail exn)
      >>= fun waiter ->
      Lwt.on_cancel waiter (fun () ->
        Lwt.async (fun () ->
          Lwt_mutex.with_lock state.mutex (fun () ->
            if Response_table.mem state.responses req_id
            then (
              Response_table.remove state.responses req_id;
              Lwt.return_unit)
            else Lwt.return_unit)));
      let timeout = float_of_int timeout_ms /. 1000.0 in
      Lwt.pick
        [ (waiter >|= fun response -> `Response response)
        ; (Lwt_unix.sleep timeout >|= fun () -> `Timeout)
        ]
      >>= (function
       | `Response response -> Lwt.return response
       | `Timeout ->
         (* Atomically check pending status before evicting the timed-out entry. *)
         Lwt_mutex.with_lock state.mutex (fun () ->
           let still_pending = Response_table.mem state.responses req_id in
           if still_pending
           then (
             Response_table.remove state.responses req_id;
             Lwt.return `Was_pending)
           else Lwt.return `Already_removed)
         >>= fun removal_status ->
         (match removal_status with
          | `Was_pending ->
            (* Genuine timeout: request was still in the response table. *)
            Logging.warn_f
              ~section
              "Request timeout: req_id=%d, timeout_ms=%d, sent %.3fs ago"
              req_id
              timeout_ms
              timeout;
            Lwt.cancel waiter;
            Lwt.fail_with
              (Printf.sprintf "Timeout waiting for response to req_id %d" req_id)
          | `Already_removed ->
            (* Entry removed from table by resolve_response or reset_state. Yield to
               scheduler to let pending Lwt.wakeup_later execute. *)
            Lwt.pause ()
            >>= fun () ->
            if Lwt.is_sleeping waiter
            then (
              (* Waiter still unresolved after yield; should not occur in normal
                 operation. *)
              Logging.warn_f
                ~section
                "Request timeout (post-yield): req_id=%d, timeout_ms=%d, sent %.3fs ago"
                req_id
                timeout_ms
                timeout;
              Lwt.fail_with
                (Printf.sprintf "Timeout waiting for response to req_id %d" req_id))
            else
              (* Waiter resolved or failed by resolve_response or reset_state. *)
              waiter >|= fun response -> response))
;;

let get_connection () : Ws_lwt.conn Lwt.t =
  Lwt_mutex.with_lock state.mutex (fun () ->
    match state.conn with
    | Some conn_with_gen -> Lwt.return (Ok conn_with_gen.conn)
    | None -> Lwt.return (Error "Trading WebSocket not connected. Call init() first."))
  >>= function
  | Ok conn -> Lwt.return conn
  | Error msg -> Lwt.fail_with msg
;;

let send_ping ~req_id ~timeout_ms : Kraken_common_types.ws_response Lwt.t =
  (* Under the FIX transport the order path, and therefore the liveness that matters, is
     the FIX session: probe it instead of the WebSocket that only carries balances. The
     guard is on the execution source so this cannot recurse into itself. *)
  if Kraken_order_transport.execution_from_fix ()
  then (Kraken_order_transport.active ()).send_ping ~req_id ~timeout_ms
  else
    get_connection ()
    >>= fun _ ->
    let send_time = Mtime_clock.now_ns () in
    let message = `Assoc [ "method", `String "ping"; "req_id", `Int req_id ] in
    let message_str = json_to_string_precise None message in
    send_message ~message_str ~req_id ~expected_method:"ping" ~timeout_ms
    >>= fun response ->
    Network_latency.record_ping
      "kraken"
      (Mtime.Span.of_uint64_ns (Int64.sub (Mtime_clock.now_ns ()) send_time));
    Lwt.return response
;;

(** Send a request whose JSON body the caller already serialized. The order path builds
    the body once instead of an AST that this would serialize again. *)
let send_request_body ~body ~req_id ~expected_method ~timeout_ms =
  send_message ~message_str:body ~req_id ~expected_method ~timeout_ms
;;

let send_request ~symbol ~method_ ~params ~req_id ~timeout_ms
  : Kraken_common_types.ws_response Lwt.t
  =
  let message =
    `Assoc [ "method", `String method_; "params", params; "req_id", `Int req_id ]
  in
  let message_str = json_to_string_precise symbol message in
  send_message ~message_str ~req_id ~expected_method:method_ ~timeout_ms
  >>= fun response -> Lwt.return response
;;

let extract_channel_name message =
  try
    let open Yojson.Safe.Util in
    match member "params" message with
    | `Null -> None
    | params ->
      (match member "channel" params with
       | `Null -> None
       | channel_json -> Some (to_string channel_json))
  with
  | _ -> None
;;

let is_same_channel msg1 msg2 =
  match extract_channel_name msg1, extract_channel_name msg2 with
  | Some c1, Some c2 -> String.equal c1 c2
  | _ -> false
;;

let subscribe message =
  Lwt_mutex.with_lock state.mutex (fun () ->
    let has_channel =
      match extract_channel_name message with
      | Some _ -> true
      | None -> false
    in
    if has_channel
    then
      state.subscriptions
      <- message
         :: List.filter
              (fun existing -> not (is_same_channel message existing))
              state.subscriptions
    else if not (List.mem message state.subscriptions)
    then state.subscriptions <- message :: state.subscriptions;
    match state.conn with
    | Some conn_with_gen ->
      let content = Yojson.Safe.to_string message in
      Ws_lwt.write conn_with_gen.conn (Websocket.Frame.create ~content ())
    | None ->
      Logging.info_f
        ~section
        "Subscription registered, will be sent when connected: %s"
        (Yojson.Safe.to_string message);
      Lwt.return_unit)
;;

(** Returns true if the trading WebSocket connection is currently established. Under the
    FIX transport this reports the FIX session instead: it is what the order path needs. *)
let is_connected () =
  if Kraken_order_transport.execution_from_fix ()
  then (Kraken_order_transport.active ()).is_connected ()
  else Atomic.get state.connected
;;

let init token : unit Lwt.t =
  request_cleanup ();
  ensure_connection token
;;

let close () : unit Lwt.t =
  Lwt_mutex.with_lock state.mutex (fun () ->
    match state.conn with
    | None ->
      (* No attempt may survive a supervisor-driven teardown: a stale [connecting] flag
         would park the next connect function on [connection_ready] forever. *)
      state.connecting <- false;
      Lwt.return None
    | Some conn_with_gen ->
      state.conn <- None;
      state.connecting <- false;
      state.connection_generation <- state.connection_generation + 1;
      Atomic.set state.connected false;
      let pending =
        Response_table.fold (fun _ (wak, _, _) acc -> wak :: acc) state.responses []
      in
      Response_table.clear state.responses;
      Lwt.return (Some (conn_with_gen.conn, pending)))
  >>= function
  | None -> Lwt.return_unit
  | Some (conn, pending) ->
    List.iter
      (fun wak -> Lwt.wakeup_later_exn wak (Failure "Client requested close"))
      pending;
    notify_connection (`Disconnected "client_closed");
    Lwt.catch (fun () -> Ws_lwt.close_transport conn) (fun _ -> Lwt.return_unit)
;;

(** Establishes one supervised session and blocks until it dies.

    The supervisor re-invokes this only after marking the connection failed, so any socket
    still held here is stale and must be closed: a mute session keeps its transport open,
    and reusing it would make the reconnect a no-op. *)
let connect_and_monitor token ~on_failure ~on_connected =
  start_periodic_tasks ();
  Lwt.async (fun () -> cleanup_stale_response_entries ~reason:"connect" ());
  Lwt.catch close (fun _ -> Lwt.return_unit)
  >>= fun () -> ensure_connection ~on_failure ~on_connected token
;;

let heartbeat_stream = heartbeat_stream
let connection_stream = connection_stream
