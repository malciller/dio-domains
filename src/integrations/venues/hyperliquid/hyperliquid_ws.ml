[@@@ocaml.text
  " Hyperliquid WebSocket client. Manages a single persistent connection for market data\n\
  \    and user event subscriptions. Incoming frames are demultiplexed to subscriber \
   streams\n\
  \    and to a request/response table keyed by integer IDs. "]

open Lwt.Infix

let section = "hyperliquid_ws"

type subscription =
  { stream : Yojson.Safe.t Lwt_stream.t
  ; close : unit -> unit
  }
[@@ocaml.doc " Handle returned to consumers of [subscribe_market_data]. "]

let is_connected_ref = Atomic.make false
let is_connected () = Atomic.get is_connected_ref

let ws_connect_timeout_s = 20.0
[@@ocaml.doc
  " TLS + WebSocket upgrade handshake timeout. Without it a half-open TCP connection\n\
  \    blocks the reconnect (on the main Lwt loop) indefinitely; [Lwt_unix.with_timeout]\n\
  \    cancels the in-flight connect and closes its fd. "]
;;

let connected_wakeup : unit Lwt_mvar.t = Lwt_mvar.create_empty ()
[@@ocaml.doc
  " Mvar signaled each time a new connection is established. Consumers call\n\
  \    [wait_for_connected] to block on this rather than polling. Refilled after each\n\
  \    successful connect so subsequent callers also wake. "]
;;

let wait_for_connected () =
  if Atomic.get is_connected_ref then Lwt.return_unit else Lwt_mvar.take connected_wakeup
[@@ocaml.doc
  " Returns immediately if already connected, otherwise blocks until [connected_wakeup] is\n\
  \    signaled by a successful connection. "]
;;

let active_connection = ref None
let connection_mutex = Lwt_mutex.create ()

(** Incarnation counter. A supervisor reconnect steals and bumps it, so a reader left
    parked on the previous socket cannot unpublish or broadcast into its replacement. *)
let conn_generation = ref 0

let signal_new_data () = Concurrency.Exchange_wakeup.signal_all ()
[@@ocaml.doc
  " Broadcasts to [Concurrency.Exchange_wakeup] to unblock domain workers waiting on\n\
  \    Hyperliquid data. Called on every incoming frame and on disconnect. "]
;;

let pushers : (Yojson.Safe.t option -> bool) list ref = ref []
[@@ocaml.doc
  " Global list of subscriber push functions. Each entry accepts [Some json] to deliver a\n\
  \    message or [None] to close the stream. Returns [true] on success, [false] if the\n\
  \    message was dropped. "]
;;

let pushers_mutex = Mutex.create ()

let user_pushers : (Yojson.Safe.t option -> bool) list ref = ref []
[@@ocaml.doc
  " Subscribers for user channels (balances, fills, order updates), separate from the\n\
  \    market-data firehose so an l2Book burst cannot evict a spotState/userFills frame. A\n\
  \    full buffer sets [user_resync_needed]. "]
;;

let user_pushers_mutex = Mutex.create ()
let dropped_user_messages = Atomic.make 0
let user_resync_needed = Atomic.make false

let user_channels =
  [ "webData2"
  ; "spotState"
  ; "userEvents"
  ; "userFills"
  ; "orderUpdates"
  ; "userFundings"
  ; "userNonFundingLedgerUpdates"
  ; "userTwapSliceFills"
  ; "activeAssetCtx"
  ; "clearinghouseState"
  ; "allDexsClearinghouseState"
  ]
;;

(** Perp coin for a spot pair: [BTC/USDC] -> [BTC]. *)
let perp_coin_of_symbol symbol =
  match String.split_on_char '/' symbol with
  | base :: _ -> base
  | [] -> symbol
;;

let is_user_channel json =
  match json with
  | `Assoc _ ->
    (match Yojson.Safe.Util.member "channel" json with
     | `String c -> List.mem c user_channels
     | _ -> false)
  | _ -> false
;;

(** Consume the user-frame-loss latch. *)
let get_user_resync_needed () = Atomic.exchange user_resync_needed false

let note_user_resync_needed () = Atomic.set user_resync_needed true
let get_dropped_user_messages () = Atomic.get dropped_user_messages

module Response_table = Hashtbl.Make (struct
    type t = int

    let equal = Int.equal
    let hash = Hashtbl.hash
  end)

let responses : (Yojson.Safe.t Lwt.u * float) Response_table.t = Response_table.create 32
let responses_mutex = Lwt_mutex.create ()

let ping_failures = Atomic.make 0
[@@ocaml.doc " Counter of consecutive ping failures, read by the supervisor. "]
;;

let dropped_subscriber_messages = Atomic.make 0
let reset_ping_failures () = Atomic.set ping_failures 0
let get_ping_failures () = Atomic.get ping_failures
let incr_ping_failures () = Atomic.incr ping_failures

let last_pong_time = ref 0.0
[@@ocaml.doc
  " Pong tracking. Hyperliquid pongs carry no id, so [send_request]'s ID matching cannot\n\
  \    be used; [send_ping] waits on [pong_condition], broadcast when a channel \"pong\" \
   frame\n\
  \    arrives. "]
;;

let pong_condition = Lwt_condition.create ()

let fail_all_pending reason =
  Lwt.async (fun () ->
    Lwt_mutex.with_lock responses_mutex (fun () ->
      let count = Response_table.length responses in
      if count > 0
      then
        Logging.info_f
          ~section
          "Failing %d pending response waiters (reason: %s)"
          count
          reason;
      Response_table.iter
        (fun req_id (wakener, _timestamp) ->
          try
            Lwt.wakeup_later_exn
              wakener
              (Failure (Printf.sprintf "WebSocket disconnected: %s" reason))
          with
          | Invalid_argument _ ->
            Logging.debug_f
              ~section
              "Pending req_id %d already resolved during fail_all_pending"
              req_id)
        responses;
      Response_table.clear responses;
      Lwt.return_unit))
[@@ocaml.doc
  " Rejects all pending [send_request] waiters with a [Failure] exception. Called on\n\
  \    disconnect to prevent callers from blocking until their individual timeouts \
   expire. "]
;;

let cleanup_stale_responses () =
  Lwt_mutex.with_lock responses_mutex (fun () ->
    let now = Unix.time () in
    let stale = ref [] in
    Response_table.iter
      (fun req_id (wakener, timestamp) ->
        if now -. timestamp > 30.0 then stale := (req_id, wakener, timestamp) :: !stale)
      responses;
    List.iter
      (fun (req_id, wakener, timestamp) ->
        Response_table.remove responses req_id;
        Logging.debug_f
          ~section
          "Cleaned up stale response entry for req_id=%d (age: %.1fs)"
          req_id
          (now -. timestamp);
        try
          Lwt.wakeup_later_exn
            wakener
            (Failure (Printf.sprintf "Request timed out after %.1fs" (now -. timestamp)))
        with
        | Invalid_argument _ -> ())
      !stale;
    if !stale <> []
    then
      Logging.debug_f
        ~section
        "Cleaned up %d stale response table entries"
        (List.length !stale);
    Lwt.return_unit)
[@@ocaml.doc
  " Removes response table entries older than 30 seconds. Each stale waiter is rejected\n\
  \    with a timeout [Failure]. Prevents unbounded growth of the response table. "]
;;

let close_all_subscribers () =
  Mutex.lock pushers_mutex;
  let ps = !pushers in
  pushers := [];
  Mutex.unlock pushers_mutex;
  let count = List.length ps in
  if count > 0
  then (
    Logging.debug_f ~section "Closing %d subscriber streams on disconnect" count;
    List.iter
      (fun push ->
        try ignore (push None) with
        | _ -> ())
      ps);
  Mutex.lock user_pushers_mutex;
  let u_ps = !user_pushers in
  user_pushers := [];
  Mutex.unlock user_pushers_mutex;
  if u_ps <> []
  then (
    Logging.debug_f
      ~section
      "Closing %d user subscriber streams on disconnect"
      (List.length u_ps);
    List.iter
      (fun push ->
        try ignore (push None) with
        | _ -> ())
      u_ps)
[@@ocaml.doc
  " Pushes [None] to every subscriber stream to signal termination, then clears the\n\
  \    pushers list. Called on disconnect to unblock consumers waiting in \
   [Lwt_stream.iter]\n\
  \    and to release push closures. "]
;;

let broadcast_market_message json =
  Mutex.lock pushers_mutex;
  let ps = !pushers in
  Mutex.unlock pushers_mutex;
  let dead = ref [] in
  let dropped_this_frame = ref 0 in
  List.iter
    (fun push ->
      let ok =
        try push (Some json) with
        | _ ->
          dead := push :: !dead;
          false
      in
      if not ok
      then (
        incr dropped_this_frame;
        let n = Atomic.fetch_and_add dropped_subscriber_messages 1 + 1 in
        if n land (n - 1) = 0
        then
          Logging.warn_f
            ~section
            "Hyperliquid subscriber stream full: %d message(s) dropped cumulative \
             (bounded stream capacity exceeded; execution frames are at risk)"
            n))
    ps;
  if !dropped_this_frame > 0
  then
    Logging.warn_f
      ~section
      "Dropped %d subscriber message(s) this frame (stream full)"
      !dropped_this_frame;
  if !dead <> []
  then (
    Mutex.lock pushers_mutex;
    pushers := List.filter (fun p -> not (List.memq p !dead)) !pushers;
    Mutex.unlock pushers_mutex)
[@@ocaml.doc
  " Delivers a market-data JSON message to the registered subscribers. Push is\n\
  \    non-blocking: if a subscriber's bounded stream is full, the message is dropped for\n\
  \    that subscriber (correct backpressure for quote data) and dead pushers are \
   evicted. "]
;;

let seen_user_channels : (string, unit) Hashtbl.t = Hashtbl.create 8

let broadcast_user_message json =
  (try
     match Yojson.Safe.Util.member "channel" json with
     | `String c ->
       if not (Hashtbl.mem seen_user_channels c)
       then (
         Hashtbl.replace seen_user_channels c ();
         Logging.info_f ~section "user channel seen: %s" c)
     | _ -> ()
   with
   | _ -> ());
  Mutex.lock user_pushers_mutex;
  let ps = !user_pushers in
  Mutex.unlock user_pushers_mutex;
  if ps = []
  then ()
  else (
    let dead = ref [] in
    List.iter
      (fun push ->
        let ok =
          try push (Some json) with
          | _ ->
            dead := push :: !dead;
            false
        in
        if not ok
        then (
          (* A lost user frame is not acceptable: latch a resync so balances and open
             orders are rebuilt from the venue. *)
          Atomic.set user_resync_needed true;
          let n = Atomic.fetch_and_add dropped_user_messages 1 + 1 in
          if n land (n - 1) = 0
          then
            Logging.error_f
              ~section
              "Hyperliquid USER stream full: %d user message(s) dropped cumulative; \
               balance/order state will be resynced from the venue"
              n))
      ps;
    if !dead <> []
    then (
      Mutex.lock user_pushers_mutex;
      user_pushers := List.filter (fun p -> not (List.memq p !dead)) !user_pushers;
      Mutex.unlock user_pushers_mutex))
;;

(** User channels use the dedicated stream; market data keeps the bounded one. *)
let broadcast_message json =
  if is_user_channel json
  then broadcast_user_message json
  else broadcast_market_message json
;;

let subscribe_market_data () =
  let stream, push_source = Lwt_stream.create_bounded 16 in
  let push_fn item =
    match item with
    | None ->
      push_source#close;
      true
    | Some json ->
      let p = push_source#push json in
      if Lwt.is_sleeping p
      then (
        Lwt.cancel p;
        false)
      else true
  in
  Mutex.lock pushers_mutex;
  pushers := push_fn :: !pushers;
  Mutex.unlock pushers_mutex;
  let close () =
    Mutex.lock pushers_mutex;
    pushers := List.filter (fun p -> p != push_fn) !pushers;
    Mutex.unlock pushers_mutex
  in
  ({ stream; close } : subscription)
[@@ocaml.doc
  " Creates a bounded subscriber stream (capacity 16) for incoming messages. Returns a\n\
  \    [subscription] with the stream and a [close] function that removes the subscriber \
   from\n\
  \    the global list. Messages are silently dropped when the stream buffer is full. "]
;;

let subscribe_user_data () =
  (* Dedicated user-state stream, separate from market data. 4096 frames is minutes of
     user traffic; a full buffer counts as loss and triggers a resync. *)
  let stream, push_source = Lwt_stream.create_bounded 4096 in
  let push_fn item =
    match item with
    | None ->
      push_source#close;
      true
    | Some json ->
      let p = push_source#push json in
      if Lwt.is_sleeping p
      then (
        Lwt.cancel p;
        Atomic.set user_resync_needed true;
        false)
      else true
  in
  Mutex.lock user_pushers_mutex;
  user_pushers := push_fn :: !user_pushers;
  Mutex.unlock user_pushers_mutex;
  let close () =
    Mutex.lock user_pushers_mutex;
    user_pushers := List.filter (fun p -> p != push_fn) !user_pushers;
    Mutex.unlock user_pushers_mutex
  in
  ({ stream; close } : subscription)
[@@ocaml.doc
  " Dedicated stream for user-state messages (balances, fills, order updates). "]
;;

let subscribe json =
  Lwt_mutex.with_lock connection_mutex (fun () ->
    match !active_connection with
    | Some conn ->
      let msg = Yojson.Safe.to_string json in
      Logging.debug_f ~section "Sending subscription: %s" msg;
      Ws_lwt.write conn (Websocket.Frame.create ~content:msg ())
    | None ->
      Logging.warn ~section "Cannot subscribe: WebSocket not connected";
      Lwt.return_unit)
[@@ocaml.doc
  " Sends a JSON message over the active WebSocket connection. No-op with a warning if not\n\
  \    currently connected. "]
;;

let subscribe_to_feeds ~symbols ~wallet =
  if String.equal wallet ""
  then
    Logging.warn_f
      ~section
      "Hyperliquid user channels not subscribed: HYPERLIQUID_WALLET_ADDRESS is empty; \
       webData2/orderUpdates/fills will not arrive"
  else Logging.info_f ~section "Subscribing Hyperliquid user channels (wallet configured)";
  if wallet <> ""
  then (
    Lwt.async (fun () ->
      subscribe
        (`Assoc
          [ "method", `String "subscribe"
          ; ( "subscription"
            , `Assoc
                [ "type", `String "clearinghouseState"
                ; "user", `String wallet
                ; "dex", `String ""
                ] )
          ]));
    Lwt.async (fun () ->
      subscribe
        (`Assoc
          [ "method", `String "subscribe"
          ; ( "subscription"
            , `Assoc
                [ "type", `String "allDexsClearinghouseState"; "user", `String wallet ] )
          ])));
  let __ppx_lwt_0 =
    if wallet <> ""
    then (
      let __ppx_lwt_0 =
        subscribe
          (`Assoc
            [ "method", `String "subscribe"
            ; ( "subscription"
              , `Assoc [ "type", `String "webData2"; "user", `String wallet ] )
            ])
      in
      Lwt.backtrace_bind
        "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
        322
        (fun exn ->
          try Lwt.reraise exn with
          | exn -> exn)
        __ppx_lwt_0
        (fun () ->
          let __ppx_lwt_0 =
            subscribe
              (`Assoc
                [ "method", `String "subscribe"
                ; ( "subscription"
                  , `Assoc [ "type", `String "userEvents"; "user", `String wallet ] )
                ])
          in
          Lwt.backtrace_bind
            "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
            330
            (fun exn ->
              try Lwt.reraise exn with
              | exn -> exn)
            __ppx_lwt_0
            (fun () ->
              let __ppx_lwt_0 =
                subscribe
                  (`Assoc
                    [ "method", `String "subscribe"
                    ; ( "subscription"
                      , `Assoc [ "type", `String "spotState"; "user", `String wallet ] )
                    ])
              in
              Lwt.backtrace_bind
                "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
                338
                (fun exn ->
                  try Lwt.reraise exn with
                  | exn -> exn)
                __ppx_lwt_0
                (fun () ->
                  let __ppx_lwt_0 =
                    subscribe
                      (`Assoc
                        [ "method", `String "subscribe"
                        ; ( "subscription"
                          , `Assoc [ "type", `String "userFills"; "user", `String wallet ]
                          )
                        ])
                  in
                  Lwt.backtrace_bind
                    "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
                    346
                    (fun exn ->
                      try Lwt.reraise exn with
                      | exn -> exn)
                    __ppx_lwt_0
                    (fun () ->
                      let __ppx_lwt_0 =
                        subscribe
                          (`Assoc
                            [ "method", `String "subscribe"
                            ; ( "subscription"
                              , `Assoc
                                  [ "type", `String "userFundings"
                                  ; "user", `String wallet
                                  ] )
                            ])
                      in
                      Lwt.backtrace_bind
                        "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
                        354
                        (fun exn ->
                          try Lwt.reraise exn with
                          | exn -> exn)
                        __ppx_lwt_0
                        (fun () ->
                          let __ppx_lwt_0 =
                            subscribe
                              (`Assoc
                                [ "method", `String "subscribe"
                                ; ( "subscription"
                                  , `Assoc
                                      [ "type", `String "userNonFundingLedgerUpdates"
                                      ; "user", `String wallet
                                      ] )
                                ])
                          in
                          Lwt.backtrace_bind
                            "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
                            362
                            (fun exn ->
                              try Lwt.reraise exn with
                              | exn -> exn)
                            __ppx_lwt_0
                            (fun () ->
                              subscribe
                                (`Assoc
                                  [ "method", `String "subscribe"
                                  ; ( "subscription"
                                    , `Assoc
                                        [ "type", `String "orderUpdates"
                                        ; "user", `String wallet
                                        ] )
                                  ]))))))))
    else Lwt.return_unit
  in
  Lwt.backtrace_bind
    "src/integrations/venues/hyperliquid/hyperliquid_ws.ml"
    319
    (fun exn ->
      try Lwt.reraise exn with
      | exn -> exn)
    __ppx_lwt_0
    (fun () ->
      (* One l2Book + bbo subscription per distinct coin. Each configured symbol resolves
         to its exact market (spot pair -> @N, perp -> bare coin); a symbol the venue does
         not list is skipped instead of being aliased onto another market's coin.
         [fast: true] is required: the default public book is 20 levels every 2-5s, which
         starves a decision loop that reacts to book revisions. bbo is the venue's only
         low-latency public touch feed (~5-10Hz). *)
      let book_coins =
        symbols
        |> List.filter_map (fun symbol ->
          match Hyperliquid_instruments_feed.get_subscription_coin symbol with
          | "" -> None
          | coin -> Some coin)
        |> List.sort_uniq String.compare
      in
      Lwt_list.iter_s
        (fun coin ->
          Logging.debug_f ~section "Subscribing to l2Book/bbo (coin=%s)" coin;
          subscribe
            (`Assoc
              [ "method", `String "subscribe"
              ; ( "subscription"
                , `Assoc
                    [ "type", `String "l2Book"; "coin", `String coin; "fast", `Bool true ]
                )
              ])
          >>= fun () ->
          subscribe
            (`Assoc
              [ "method", `String "subscribe"
              ; "subscription", `Assoc [ "type", `String "bbo"; "coin", `String coin ]
              ]))
        book_coins
      >>= fun () ->
      (* Funding/mark context is perp-only, and is needed even when the perp book is not
         consumed (an overlay prices its hedge off the mark when the touch is absent). *)
      let coins =
        List.sort_uniq
          String.compare
          (List.filter
             Hyperliquid_instruments_feed.is_perp_coin
             (List.map perp_coin_of_symbol symbols))
      in
      Lwt_list.iter_s
        (fun coin ->
          Logging.debug_f ~section "Subscribing to activeAssetCtx (coin=%s)" coin;
          subscribe
            (`Assoc
              [ "method", `String "subscribe"
              ; ( "subscription"
                , `Assoc [ "type", `String "activeAssetCtx"; "coin", `String coin ] )
              ]))
        coins)
[@@ocaml.doc
  " Sends subscription messages for all configured channels. If [wallet] is non-empty,\n\
  \    subscribes to user-specific channels: webData2, userEvents, spotState, userFills,\n\
  \    userFundings, userNonFundingLedgerUpdates, orderUpdates. Subscribes to fast \
   [l2Book]\n\
  \    and [bbo] once per distinct coin resolved via [Hyperliquid_instruments_feed] (spot\n\
  \    pairs use [@N], perpetuals their bare coin), and to [activeAssetCtx] for each perp\n\
  \    coin. "]
;;

(* A book frame must never be decoded on this thread while the parse domain is running:
   the parse domain is the only writer of the book stores and their single-writer ring.
   When its queue is full, the read loop waits for a slot instead, which back-pressures
   the socket. The decoder is only called inline when no decoder is registered, i.e. when
   no parse domain exists to race. *)
(* Bounded. A retry that recursed through [>>=] until the queue accepted the frame grew
   the read loop's promise chain by one Forward node per attempt, forever, if the parse
   domain was wedged. Retry for a fixed window, then drop this frame: Hyperliquid pushes
   full l2Book snapshots, so the next push repairs the book. *)
let book_submit_deadline_s = 5.0

let submit_book_frame content =
  let started = Unix.gettimeofday () in
  let rec retry () =
    if Concurrency.Parse_worker.submit_frame "hyperliquid" content
    then Lwt.return_unit
    else if Unix.gettimeofday () -. started >= book_submit_deadline_s
    then (
      Logging.error_f
        ~section
        "Hyperliquid parse queue stalled for %.1fs: dropping a book frame (the next push \
         repairs the book)"
        book_submit_deadline_s;
      Lwt.return_unit)
    else Lwt_unix.sleep 0.001 >>= fun () -> retry ()
  in
  retry ()
;;

let dispatch_book_frame content =
  if Concurrency.Parse_worker.frame_decoder_registered "hyperliquid"
  then submit_book_frame content
  else (
    Hyperliquid_orderbook_feed.process_raw_market_data content;
    Lwt.return_unit)
;;

let dispatch_frame ~on_heartbeat (frame : Websocket.Frame.t) =
  match frame.Websocket.Frame.opcode with
  | Websocket.Frame.Opcode.Text ->
    Concurrency.Tick_event_bus.publish_tick ();
    on_heartbeat ();
    let content = frame.Websocket.Frame.content in
    let l2book = String.starts_with ~prefix:"{\"channel\":\"l2Book\"," content in
    let bbo = String.starts_with ~prefix:"{\"channel\":\"bbo\"," content in
    if l2book || bbo
    then (
      (* The shadow decodes l2Book depth only; feeding it bbo would count parse failures. *)
      if l2book then Hotpath_feed.submit ~recv_ns:(Monotonic_clock.now_ns ()) content;
      dispatch_book_frame content)
    else (
      (try
         let json = Yojson.Safe.from_string content in
         let channel =
           let open Yojson.Safe.Util in
           try member "channel" json |> to_string with
           | _ -> ""
         in
         if channel = "pong"
         then (
           last_pong_time := Unix.gettimeofday ();
           try Lwt_condition.broadcast pong_condition () with
           | _ -> ());
         let is_noisy = List.mem channel [ "pong" ] in
         if not is_noisy
         then (
           let log_msg =
             if String.length frame.Websocket.Frame.content > 1000
             then String.sub frame.Websocket.Frame.content 0 1000 ^ "... [TRUNCATED]"
             else frame.Websocket.Frame.content
           in
           if channel = "webData2"
           then Logging.debug_f ~section "webData2 received: %s" log_msg
           else Logging.debug_f ~section "Raw WS message: %s" log_msg);
         let is_response =
           let id_opt =
             let rec find_id node =
               match node with
               | `Assoc pairs ->
                 (match List.assoc_opt "id" pairs with
                  | Some (`Int id) -> Some id
                  | Some (`Intlit s) ->
                    (try Some (int_of_string s) with
                     | _ -> None)
                  | Some (`String s) ->
                    (try Some (int_of_string s) with
                     | _ -> None)
                  | Some (`Float f) -> Some (int_of_float f)
                  | _ ->
                    (match List.assoc_opt "data" pairs with
                     | Some next_node -> find_id next_node
                     | None ->
                       (match List.assoc_opt "response" pairs with
                        | Some next_node -> find_id next_node
                        | None -> None)))
               | _ -> None
             in
             find_id json
           in
           match id_opt with
           | Some id ->
             Lwt.async (fun () ->
               Lwt_mutex.with_lock responses_mutex (fun () ->
                 try
                   let wakener, _ = Response_table.find responses id in
                   Response_table.remove responses id;
                   Lwt.wakeup_later wakener json;
                   Lwt.return_unit
                 with
                 | Not_found ->
                   if channel = "post"
                   then
                     Logging.debug_f
                       ~section
                       "Received 'post' response for unknown req_id %d: %s"
                       id
                       (Yojson.Safe.to_string json);
                   Lwt.return_unit));
             true
           | None ->
             if channel = "post"
             then
               Logging.warn_f
                 ~section
                 "Received 'post' message without identifiable ID: %s"
                 (Yojson.Safe.to_string json);
             false
         in
         if not is_response
         then (
           if not is_noisy
           then
             if channel = "webData2"
             then Logging.debug ~section "Broadcasting webData2 data message"
             else Logging.debug_f ~section "Broadcasting data message: channel=%s" channel;
           broadcast_message json)
       with
       | exn ->
         Logging.warn_f ~section "Failed to parse WS message: %s" (Printexc.to_string exn));
      Lwt.return_unit)
  | Websocket.Frame.Opcode.Close ->
    Logging.debug_f ~section "WebSocket connection closed by server";
    Lwt_mutex.with_lock connection_mutex (fun () ->
      active_connection := None;
      Atomic.set is_connected_ref false;
      Lwt.return_unit)
    >>= fun () ->
    fail_all_pending "Connection closed by server";
    close_all_subscribers ();
    signal_new_data ();
    Lwt.return_unit
  | _ -> Lwt.return_unit
[@@ocaml.doc
  " Processes a single WebSocket frame. Text frames are parsed as JSON, then either\n\
  \    matched to a pending request via the response table or broadcast to all \
   subscribers.\n\
  \    Close frames trigger connection teardown and subscriber cleanup. "]
;;

(** Drops frames from a superseded connection: their Close/error side effects would fail
    the replacement's pending requests and close its subscribers. *)
let handle_frame ~generation ~on_heartbeat frame =
  if generation = !conn_generation
  then dispatch_frame ~on_heartbeat frame
  else Lwt.return_unit
;;

(** Clears connection state only if [generation] is still the current incarnation. Returns
    [false] for a superseded reader, which must not fail the replacement's pending
    requests or close its subscribers. *)
let release_if_current generation =
  Lwt_mutex.with_lock connection_mutex (fun () ->
    if !conn_generation = generation
    then (
      active_connection := None;
      Atomic.set is_connected_ref false;
      Lwt.return true)
    else Lwt.return false)
;;

let connect_and_monitor ~on_failure ~on_connected ~on_heartbeat ~testnet =
  let base_url =
    if testnet then "api.hyperliquid-testnet.xyz" else "api.hyperliquid.xyz"
  in
  let url = Printf.sprintf "wss://%s/ws" base_url in
  let hostname = base_url in
  let port = 443 in
  Logging.debug_f ~section "Connecting to Hyperliquid WebSocket: %s" url;
  let uri = Uri.of_string url in
  (* Steal and close the previous incarnation before dialing. The supervisor reconnects
     only a connection it has declared dead, so a socket still held here is stale; leaving
     it open lets its reader keep dispatching into the replacement's state. *)
  Lwt_mutex.with_lock connection_mutex (fun () ->
    incr conn_generation;
    let my_gen = !conn_generation in
    let old = !active_connection in
    active_connection := None;
    Atomic.set is_connected_ref false;
    Lwt.return (my_gen, old))
  >>= fun (my_gen, old) ->
  (match old with
   | None -> Lwt.return_unit
   | Some old ->
     (* Abort, not close: [Lwt_io.close] flushes first and a dead peer never drains, so a
        timed-out close would strand the socket's fds for the process lifetime. *)
     Lwt.catch
       (fun () -> Ws_lwt.abort_transport old)
       (fun exn ->
         Logging.debug_f
           ~section
           "Closing previous WebSocket failed: %s"
           (Printexc.to_string exn);
         Lwt.return_unit))
  >>= fun () ->
  Lwt.catch
    (fun () ->
      let ctx = Ws_lwt.resolve_ctx () in
      Ws_lwt.connect_failover
        ~ctx
        ~timeout_s:ws_connect_timeout_s
        ~tls_host:hostname
        ~port
        uri
      >>= fun (conn, dialed_ip) ->
      Logging.info_f ~section "WebSocket established via %s" dialed_ip;
      Lwt_mutex.with_lock connection_mutex (fun () ->
        let current = !conn_generation = my_gen in
        if current
        then (
          active_connection := Some conn;
          Atomic.set is_connected_ref true;
          if Lwt_mvar.is_empty connected_wakeup
          then Lwt.async (fun () -> Lwt_mvar.put connected_wakeup ()));
        Lwt.return current)
      >>= fun current ->
      if not current
      then (
        (* Superseded while the handshake was in flight: publish nothing and close the
           socket so it cannot keep a second session alive on the venue. *)
        Logging.debug_f
          ~section
          "WebSocket handshake superseded (gen %d); closing the new socket"
          my_gen;
        Lwt.catch (fun () -> Ws_lwt.abort_transport conn) (fun _ -> Lwt.return_unit))
      else (
        let stream =
          Lwt_stream.from (fun () ->
            if not (Atomic.get is_connected_ref)
            then Lwt.return_none
            else
              Lwt.catch
                (fun () -> Ws_lwt.read conn >>= fun frame -> Lwt.return_some frame)
                (function
                  | End_of_file -> Lwt.return_none
                  | exn -> Lwt.fail exn))
        in
        (* Awaited, not detached: book frames must stay in wire order, and a full parse
           queue must stall the read loop rather than drop or decode a frame from here. *)
        let process_frame frame =
          Lwt.catch
            (fun () -> handle_frame ~generation:my_gen ~on_heartbeat frame)
            (fun exn ->
              Logging.error_f
                ~section
                "Error handling Hyperliquid frame: %s"
                (Printexc.to_string exn);
              Lwt.return_unit)
        in
        let done_p =
          Lwt.catch
            (fun () -> Concurrency.Lwt_util.consume_stream_s process_frame stream)
            (fun _exn -> Lwt.return_unit)
        in
        let reader =
          Lwt.catch
            (fun () -> done_p)
            (function
              | End_of_file ->
                Logging.debug_f
                  ~section
                  "WebSocket connection closed unexpectedly (End_of_file)";
                release_if_current my_gen
                >>= fun current ->
                if not current
                then Lwt.return_unit
                else (
                  fail_all_pending "Connection closed unexpectedly (End_of_file)";
                  close_all_subscribers ();
                  Lwt.fail_with "Connection closed unexpectedly (End_of_file)")
              | exn ->
                Logging.debug_f
                  ~section
                  "WebSocket read error: %s"
                  (Printexc.to_string exn);
                release_if_current my_gen
                >>= fun current ->
                if not current
                then Lwt.return_unit
                else (
                  fail_all_pending (Printexc.to_string exn);
                  close_all_subscribers ();
                  Lwt.fail exn))
          >>= fun () ->
          release_if_current my_gen
          >>= fun current ->
          if not current
          then Lwt.return_unit
          else (
            fail_all_pending "WebSocket closed by server";
            close_all_subscribers ();
            Lwt.fail_with "WebSocket closed by server")
        in
        (* [on_connected] awaits request/response round trips whose replies only arrive
           through the reader; run it concurrently or it stalls until every timeout.
           Failure aborts the transport so the read loop reports the connection dead.
           [still_current] lets the callback withhold readiness when a replacement has
           taken over while it was waiting. *)
        let still_current () = !conn_generation = my_gen in
        Lwt.async (fun () ->
          Lwt.catch
            (fun () ->
              on_connected ~still_current ()
              >>= fun () ->
              (* A superseded wave must not reset the replacement's ping counters. *)
              if still_current () then reset_ping_failures ();
              Lwt.return_unit)
            (fun exn ->
              Logging.error_f
                ~section
                "Connection setup failed, closing socket: %s"
                (Printexc.to_string exn);
              Lwt.catch (fun () -> Ws_lwt.abort_transport conn) (fun _ -> Lwt.return_unit)));
        reader))
    (fun exn ->
      let error_msg = Printexc.to_string exn in
      Logging.debug_f ~section "WebSocket connection error: %s" error_msg;
      release_if_current my_gen
      >>= fun current ->
      if not current
      then Lwt.return_unit
      else (
        fail_all_pending error_msg;
        close_all_subscribers ();
        on_failure error_msg;
        Lwt.return_unit))
[@@ocaml.doc
  " Establishes a TLS WebSocket connection to the Hyperliquid API. Resolves the hostname,\n\
  \    connects via TLS, then enters a read loop that dispatches frames through\n\
  \    [handle_frame]. On connection loss, cleans up state, fails pending requests, closes\n\
  \    subscribers, and invokes [on_failure]. The supervisor is responsible for \
   reconnection. "]
;;

let close () : unit Lwt.t =
  Lwt_mutex.with_lock connection_mutex (fun () ->
    (* Invalidate the live reader before releasing the socket. *)
    incr conn_generation;
    match !active_connection with
    | None -> Lwt.return None
    | Some conn ->
      active_connection := None;
      Atomic.set is_connected_ref false;
      Lwt.return (Some conn))
  >>= function
  | None -> Lwt.return_unit
  | Some conn ->
    Logging.debug ~section "Closing Hyperliquid WebSocket connection";
    fail_all_pending "Client requested close";
    close_all_subscribers ();
    signal_new_data ();
    Lwt.catch (fun () -> Ws_lwt.close_transport conn) (fun _ -> Lwt.return_unit)
[@@ocaml.doc
  " Gracefully closes the Hyperliquid WebSocket connection. Clears the active connection\n\
  \    reference, marks the connection as disconnected, fails all pending request waiters,\n\
  \    closes all subscriber streams, and tears down the underlying TLS transport. "]
;;

(** Send a pre-serialized JSON frame. The order path uses this so it does not build and
    serialize a second [Yojson] envelope per request. *)
let subscribe_raw msg =
  Lwt_mutex.with_lock connection_mutex (fun () ->
    match !active_connection with
    | Some conn ->
      if Logging.will_log Logging.DEBUG section
      then Logging.debug_f ~section "Sending: %s" msg;
      Ws_lwt.write conn (Websocket.Frame.create ~content:msg ())
    | None ->
      Logging.warn ~section "Cannot subscribe: WebSocket not connected";
      Lwt.return_unit)
;;

let request_response ~req_id ~timeout_ms ~send =
  let waiter, wakener = Lwt.wait () in
  Lwt_mutex.with_lock responses_mutex (fun () ->
    let pending_count = Response_table.length responses in
    if pending_count > 10
    then
      Logging.warn_f
        ~section
        "Response table size is high: %d pending requests"
        pending_count;
    Response_table.add responses req_id (wakener, Unix.time ());
    Lwt.return_unit)
  >>= fun () ->
  send ()
  >>= fun () ->
  let timeout = float_of_int timeout_ms /. 1000.0 in
  Lwt.pick
    [ waiter
    ; (Lwt_unix.sleep timeout
       >>= fun () ->
       Lwt_mutex.with_lock responses_mutex (fun () ->
         if Response_table.mem responses req_id
         then (
           Response_table.remove responses req_id;
           Lwt.return `Timeout)
         else Lwt.return `Resolved)
       >>= function
       | `Timeout ->
         Lwt.fail_with (Printf.sprintf "Timeout waiting for response to req_id %d" req_id)
       | `Resolved -> waiter)
    ]
;;

let send_request ~json ~req_id ~timeout_ms =
  request_response ~req_id ~timeout_ms ~send:(fun () -> subscribe json)
[@@ocaml.doc
  " Sends a JSON request over the WebSocket and blocks until a response with the matching\n\
  \    [req_id] arrives or [timeout_ms] elapses. Logs a warning when the response table\n\
  \    exceeds 10 pending entries. "]
;;

let send_request_raw ~body ~req_id ~timeout_ms =
  request_response ~req_id ~timeout_ms ~send:(fun () -> subscribe_raw body)
;;

let send_ping ~req_id:_ ~timeout_ms =
  let ping_msg = `Assoc [ "method", `String "ping" ] in
  let send_time = Unix.gettimeofday () in
  Lwt.catch
    (fun () ->
      subscribe ping_msg
      >>= fun () ->
      let timeout = float_of_int timeout_ms /. 1000.0 in
      Lwt.pick
        [ (Lwt_condition.wait pong_condition
           >>= fun () ->
           Logging.debug ~section "Pong received";
           reset_ping_failures ();
           Network_latency.record_ping_s "hyperliquid" (Unix.gettimeofday () -. send_time);
           Lwt.return true)
        ; (Lwt_unix.sleep timeout
           >>= fun () ->
           if !last_pong_time > send_time
           then (
             reset_ping_failures ();
             Network_latency.record_ping_s
               "hyperliquid"
               (Unix.gettimeofday () -. send_time);
             Lwt.return true)
           else (
             Logging.warn ~section "Ping timed out (no pong received)";
             incr_ping_failures ();
             Lwt.return false))
        ])
    (fun exn ->
      Logging.warn_f ~section "Ping send failed: %s" (Printexc.to_string exn);
      incr_ping_failures ();
      Lwt.return false)
[@@ocaml.doc
  " Sends a ping and waits for a pong within [timeout_ms]. Returns [true] if a pong was\n\
  \    received, [false] on timeout or send failure. Uses [pong_condition] since \
   Hyperliquid\n\
  \    pong responses carry no id field. Falls back to checking [last_pong_time] in case \
   the\n\
  \    condition signal was delivered before this function began waiting. "]
;;
