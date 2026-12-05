open Notty
open Theme

(* OxCaml marks [Sys.set_signal] as [unsafe_multidomain]. The dashboard installs its
   alarm/hangup handlers once from its own (single) domain, and they close over local UI
   state, so [Sys.Safe.set_signal]'s [portable] requirement does not fit. *)
[@@@alert "-unsafe_multidomain"]

(** Dashboard UI main loop: connects to the engine's Unix domain socket, processes the
    JSON snapshot stream, and runs the frame renderer each cycle. *)

let socket_path = ref ""

(** Default socket path matching the engine's fixed location. *)
let default_socket_path = "/var/run/dio/dashboard.sock"

let discover_socket_candidates () =
  let fixed =
    [ default_socket_path; "/tmp/dio/dashboard.sock" ] |> List.filter Sys.file_exists
  in
  if fixed <> []
  then fixed
  else (
    let entries =
      try Sys.readdir "/tmp" with
      | _ -> [||]
    in
    Array.to_list entries
    |> List.filter (fun f ->
      String.length f > 4
      && String.sub f 0 4 = "dio-"
      &&
      let len = String.length f in
      String.sub f (len - 5) 5 = ".sock")
    |> List.sort (fun a b -> String.compare b a)
    |> List.map (fun f -> "/tmp/" ^ f))
;;

let connect_and_watch path =
  let fd = Unix.socket Unix.PF_UNIX Unix.SOCK_STREAM 0 in
  try
    Unix.connect fd (Unix.ADDR_UNIX path);
    (* The socket is non-blocking so the render loop never stalls mid-payload: a blocked
       read delays renders, causes missed heartbeats, and the server prunes the client,
       leaving the dashboard blank on every engine cycle. *)
    Unix.set_nonblock fd;
    let _ = Unix.write_substring fd "W" 0 1 in
    fd
  with
  | exn ->
    (try Unix.close fd with
     | _ -> ());
    raise exn
;;

(** Frame buffer reused across render cycles to avoid per-frame allocation; cleared and
    refilled on each cycle. *)
let frame_buf = Buffer.create 65536

let render_to_stdout_buf (draw : Buffer.t -> unit) =
  Buffer.clear frame_buf;
  draw frame_buf;
  Buffer.output_buffer stdout frame_buf;
  flush stdout
;;

let stdout_alive () =
  try Unix.isatty Unix.stdout with
  | Unix.Unix_error _ -> false
;;

exception Render_timeout

(** [SIGALRM] handler is installed once in [run], not saved/restored per frame.
    [Unix.alarm] is armed only around a render and cleared immediately after, so one
    handler suffices. *)
let render_to_stdout_safe ~timeout_s draw =
  let completed = ref false in
  (try
     ignore (Unix.alarm timeout_s);
     render_to_stdout_buf draw;
     ignore (Unix.alarm 0);
     completed := true
   with
   | Render_timeout -> ignore (Unix.alarm 0)
   | exn ->
     ignore (Unix.alarm 0);
     raise exn);
  !completed
;;

let render_wait_screen w h msg =
  let t = Theme.current () in
  let img =
    I.string A.(fg t.c_yellow ++ bg t.c_bg) msg
    |> I.hsnap ~align:`Left w
    |> I.vsnap ~align:`Top h
  in
  render_to_stdout_buf (fun buf ->
    Buffer.add_string buf "\027[?2026h";
    Buffer.add_string buf "\027[H";
    Render.to_buffer buf Cap.ansi (0, 0) (w, I.height img) img;
    Buffer.add_string buf "\027[J";
    Buffer.add_string buf "\027[?2026l")
;;

(** Incremental, non-blocking frame assembler for the UDS stream.

    The engine pushes a full state snapshot every ~500 ms; those frames can be large, and
    a blocking read mid-payload would stall the render loop (no pongs -> the server prunes
    the client -> blank dashboard + reconnect flicker). The fd is non-blocking: whatever
    is available is drained into [buf], complete length-prefixed frames are extracted, and
    the loop never blocks on the socket. *)
type frame_assembler = { buf : Buffer.t }

let assem_create () = { buf = Buffer.create 65536 }

let assem_drain fd (assem : frame_assembler) : [ `Data | `Eof | `Error ] =
  let tmp = Bytes.create 8192 in
  let rec loop () =
    match Unix.read fd tmp 0 8192 with
    | 0 -> `Eof
    | n ->
      Buffer.add_subbytes assem.buf tmp 0 n;
      loop ()
    | exception Unix.Unix_error ((Unix.EAGAIN | Unix.EWOULDBLOCK), _, _) -> `Data
    | exception Unix.Unix_error _ -> `Error
  in
  loop ()
;;

(** Extract one complete length-prefixed frame if available. *)
let assem_extract (assem : frame_assembler) : string option =
  let buf = assem.buf in
  let len = Buffer.length buf in
  if len < 4
  then None
  else (
    let header = Buffer.sub buf 0 4 in
    let frame_len =
      (Char.code header.[0] lsl 24)
      lor (Char.code header.[1] lsl 16)
      lor (Char.code header.[2] lsl 8)
      lor Char.code header.[3]
    in
    if frame_len > 10_000_000
    then (
      (* Oversized frame (> 10 MB): drop the whole buffer so the stream can resynchronize
         at the next frame boundary. *)
      Buffer.clear buf;
      None)
    else if len < 4 + frame_len
    then None
    else (
      let frame = Buffer.sub buf 4 frame_len in
      (* Remove the consumed frame, keeping any trailing partial bytes. *)
      let rest = Buffer.sub buf (4 + frame_len) (len - 4 - frame_len) in
      Buffer.clear buf;
      Buffer.add_string buf rest;
      Some frame))
;;

let run ?(config_file = "config.json") ?(theme_override = "") () =
  (* The engine config file is the single source of truth for the theme. *)
  (try Theme.load_theme_from_config ~config_file () with
   | Theme.Unknown_theme id ->
     Printf.eprintf
       "Unknown theme '%s' in %s. Run 'dio-dashboard --theme list' to see the available \
        themes.\n\
        %!"
       id
       config_file;
     exit 1);
  (* An explicit --theme wins over the config value for this session. *)
  if theme_override <> ""
  then
    if not (Theme.set_theme_by_id theme_override)
    then (
      Printf.eprintf
        "Unknown theme '%s'. Run 'dio-dashboard --theme list' to see the available themes.\n\
         %!"
        theme_override;
      exit 1);
  (* The severity that raises the alert popup, from the top-level `alert_level` config key
     (off | info | warn | error | critical). Default warn. *)
  let alerts_threshold =
    if not (Sys.file_exists config_file)
    then Alerts.Warn
    else (
      try
        let j = Jsonc.from_file config_file in
        match Yojson.Basic.Util.member "alert_level" j with
        | `String s -> Alerts.threshold_of_string s
        | _ -> Alerts.Warn
      with
      | _ -> Alerts.Warn)
  in
  (* DIO_MOTION=off|0|false|no enables reduced motion; DIO_FPS (> 0) caps the animated
     frame rate (default 30). *)
  (match Sys.getenv_opt "DIO_MOTION" with
   | Some s ->
     (match String.lowercase_ascii (String.trim s) with
      | "off" | "0" | "false" | "no" -> Anim.reduced_motion := true
      | _ -> ())
   | None -> ());
  (match Sys.getenv_opt "DIO_FPS" with
   | Some s ->
     (match float_of_string_opt (String.trim s) with
      | Some f when f > 0.0 -> Anim.target_fps := f
      | _ -> ())
   | None -> ());
  (* GC tuning for the single-domain render loop. A small minor heap enables frequent
     collection of short-lived frame data; moderate compaction keeps the heap from
     fragmenting over multi-hour runs. *)
  Gc.set
    { (Gc.get ()) with
      minor_heap_size = 4_194_304
    ; (* 32MB: the render loop allocates heavily per frame (image trees, gradients,
         formatted cells); a large minor heap cuts minor-GC frequency. Measured with
         test/engine/dashboard/bench_dashboard.exe: detail render ~2.4ms at 256KB vs
         ~1.6ms at 32MB. *)
      space_overhead = 40
    ; (* major GC targets 1.4x live data, overriding the engine's o=2000 *)
      major_heap_increment = 65536
    ; (* 512KB: grow the major heap slowly *)
      max_overhead = 500 (* compact when free space exceeds 5x live data *)
    };
  let saved_termios = Unix.tcgetattr Unix.stdin in
  let raw_termios =
    { saved_termios with
      Unix.c_icanon = false
    ; Unix.c_echo = false
    ; Unix.c_isig = false
    ; Unix.c_vmin = 0
    ; Unix.c_vtime = 0
    }
  in
  Unix.tcsetattr Unix.stdin Unix.TCSAFLUSH raw_termios;
  Printf.printf "\027[?1049h\027[?25l%!";
  at_exit (fun () ->
    Printf.printf "\027[?25h\027[?1049l%!";
    Unix.tcsetattr Unix.stdin Unix.TCSAFLUSH saved_termios);
  let snapshot = ref (Snapshot.of_json (`Assoc [])) in
  let last_raw = ref "" in
  let has_cached_data = ref false in
  (* Live log feed. Seeded from each full snapshot's [flow_log] backfill, then extended by
     the engine's fast [type="flow"] delta frames so the panel scrolls at the record rate
     rather than jumping once per 500 ms snapshot. Bounded to keep memory flat. *)
  let feed_entries : Snapshot.log_entry list ref = ref [] in
  let feed_last_seq = ref 0 in
  let feed_cap = 500 in
  (* Unacknowledged alerts (batched, newest first) and a cursor so each log line is
     evaluated once. The popup opens on the first qualifying line and stays until the user
     acknowledges it. *)
  let alerts_ref : Alerts.entry list ref = ref [] in
  let alerts_last_seq = ref 0 in
  let alerts_modal_open = ref false in
  (* Feed newly-seen log lines through the alert threshold; opens the popup on any hit. *)
  let note_alerts (entries : Snapshot.log_entry list) =
    let fresh =
      List.filter (fun (e : Snapshot.log_entry) -> e.le_seq > !alerts_last_seq) entries
    in
    if fresh <> []
    then (
      List.iter
        (fun (e : Snapshot.log_entry) ->
          if e.le_seq > !alerts_last_seq then alerts_last_seq := e.le_seq)
        fresh;
      let added = ref false in
      List.iter
        (fun (e : Snapshot.log_entry) ->
          if Alerts.notifies alerts_threshold e.le_level
          then (
            alerts_ref
            := Alerts.add
                 !alerts_ref
                 ~level:e.le_level
                 ~section:e.le_section
                 ~message:e.le_message;
            added := true))
        fresh;
      if !added then alerts_modal_open := true)
  in
  let quit = ref false in
  let input_buf = Bytes.create 64 in
  let view_mode_ref = ref `MainView in
  (* Which panel occupies the shared main-view slot: the latency table or the flow feed.
     Toggled with `v`. *)
  let panel_ref = ref `Latency in
  let selected_index_ref = ref 0 in
  let theme_modal_open = ref false in
  let theme_cursor_idx = ref 0 in
  let original_theme_id = ref "" in
  let find_asset_index key assets =
    let rec aux i = function
      | [] -> None
      | (a : Snapshot.selectable_asset) :: rest ->
        if a.key = key then Some i else aux (i + 1) rest
    in
    aux 0 assets
  in
  let parse_key_bytes buf n =
    let rec parse i acc =
      if i >= n
      then acc
      else (
        let ch = Bytes.get buf i in
        if ch = '\027'
        then
          if i + 2 < n && Bytes.get buf (i + 1) = '['
          then (
            match Bytes.get buf (i + 2) with
            | 'A' -> parse (i + 3) (`Key_up :: acc)
            | 'B' -> parse (i + 3) (`Key_down :: acc)
            | 'C' -> parse (i + 3) (`Key_right :: acc)
            | 'D' -> parse (i + 3) (`Key_left :: acc)
            | _ -> parse (i + 3) (`Key_back :: acc))
          else parse (i + 1) (`Key_back :: acc)
        else (
          match ch with
          | 't' | 'T' -> parse (i + 1) (`Key_theme :: acc)
          | 'q' | 'Q' -> parse (i + 1) (`Key_quit :: acc)
          | 'k' | 'K' -> parse (i + 1) (`Key_up :: acc)
          | 'j' | 'J' -> parse (i + 1) (`Key_down :: acc)
          | 'h' | 'H' -> parse (i + 1) (`Key_left :: acc)
          | 'l' | 'L' -> parse (i + 1) (`Key_right :: acc)
          | '\r' | '\n' | ' ' -> parse (i + 1) (`Key_enter :: acc)
          | '=' | '+' -> parse (i + 1) (`Key_zoom_in :: acc)
          | '-' | '_' -> parse (i + 1) (`Key_zoom_out :: acc)
          | 'b' | 'B' | '\b' | '\127' -> parse (i + 1) (`Key_back :: acc)
          | 'v' | 'V' -> parse (i + 1) (`Key_view :: acc)
          | _ -> parse (i + 1) acc))
    in
    List.rev (parse 0 [])
  in
  (* Frame-render alarm handler, installed once for the whole session. *)
  Runtime_compat.set_signal
    Sys.sigalrm
    (Sys.Signal_handle (fun _ -> raise Render_timeout));
  Runtime_compat.set_signal Sys.sighup (Sys.Signal_handle (fun _ -> quit := true));
  let fd_ref : Unix.file_descr option ref = ref None in
  let try_connect () =
    let candidates =
      if !socket_path <> "" && !fd_ref = None
      then [ !socket_path ]
      else discover_socket_candidates ()
    in
    let rec try_candidates = function
      | [] -> None
      | p :: rest ->
        (try
           let fd = connect_and_watch p in
           fd_ref := Some fd;
           (* A restarted engine restarts its log sequence at 1; a cursor left over from
              the previous session would drop every new line. *)
           feed_last_seq := 0;
           alerts_last_seq := 0;
           Some fd
         with
         | Unix.Unix_error ((Unix.ECONNREFUSED | Unix.ENOENT), _, _) ->
           (* Only a refused (no listener) or absent socket is stale. Unlinking on any
              other error removed the engine's live socket file, so the dashboard server
              kept listening on an unlinked inode and no client could ever reconnect. *)
           (try Unix.unlink p with
            | _ -> ());
           try_candidates rest
         | Unix.Unix_error _ -> try_candidates rest)
    in
    if List.length candidates > 1
    then Printf.eprintf "Warning: multiple engine sockets found, trying newest first\n%!";
    try_candidates candidates
  in
  let disconnect fd =
    fd_ref := None;
    (* Retain the last known state so a dropped connection does not blank the dashboard:
       cached snapshot renders with frozen engine status until a reconnect delivers fresh
       data. *)
    (try
       let _ = Unix.write_substring fd "Q" 0 1 in
       ()
     with
     | _ -> ());
    try Unix.close fd with
    | _ -> ()
  in
  (* Line-level frame diffing: render the whole frame each cycle (~1 ms), split the ANSI
     stream into per-row strings, and re-emit only rows whose bytes changed, addressed
     absolutely. Every row is cropped to the terminal height and written with an explicit
     cursor position, so content taller than the screen never scrolls the terminal. Only
     changed rows are transmitted, making localized animation cheap over SSH. *)
  let split_nel s =
    let parts = ref [] in
    let buf = Buffer.create 128 in
    let n = String.length s in
    let i = ref 0 in
    while !i < n do
      if !i + 1 < n
         && String.unsafe_get s !i = '\x1b'
         && String.unsafe_get s (!i + 1) = 'E'
      then (
        parts := Buffer.contents buf :: !parts;
        Buffer.clear buf;
        i := !i + 2)
      else (
        Buffer.add_char buf (String.unsafe_get s !i);
        incr i)
    done;
    parts := Buffer.contents buf :: !parts;
    List.rev !parts
  in
  let prev_lines : string array option ref = ref None in
  (* DIO_DAMAGE=off|0|false|no forces full-frame redraws if a terminal renders the
     incremental updates incorrectly. *)
  let damage_enabled =
    match Sys.getenv_opt "DIO_DAMAGE" with
    | Some s ->
      (match String.lowercase_ascii (String.trim s) with
       | "off" | "0" | "false" | "no" -> false
       | _ -> true)
    | None -> true
  in
  (* Blank row between stacked sections: with no gap a section's closing border sits
     directly on the next title, so the two read as one block. Empty sections are dropped
     first so a hidden feed does not leave a doubled gap. *)
  let stack_sections ~gap imgs =
    match List.filter (fun img -> I.height img > 0) imgs with
    | [] -> I.empty
    | first :: rest -> I.vcat (first :: List.concat_map (fun img -> [ gap; img ]) rest)
  in
  let draw_frame w h =
    Anim.reset_frame ();
    let t = Theme.current () in
    let draw buf =
      Buffer.add_string buf "\027[?2026h";
      let content_img =
        match !view_mode_ref with
        | `MainView ->
          let gap = I.string A.(bg t.c_bg) (String.make w ' ') in
          stack_sections
            ~gap
            [ Ticker_feed.render_ticker w !snapshot
            ; Holdings.render_strategies
                ~selected_index:(Some !selected_index_ref)
                w
                !snapshot
            ; Recent_fills_feed.render_fills w !snapshot
            ; (match !panel_ref with
               | `Logs -> Log_feed.render_logs w !snapshot !feed_entries
               | `Latency -> Latencies.render_latencies w !snapshot)
            ; Footer.render_footer w !snapshot
            ]
          |> I.hsnap ~align:`Left w
        | `DetailView asset_key ->
          Asset_graph.render_asset_detail w h asset_key !snapshot
          |> I.hsnap ~align:`Left w
      in
      let content_img =
        if I.height content_img < h
        then I.vsnap ~align:`Middle h content_img
        else I.vsnap ~align:`Top h content_img
      in
      let content_img =
        if I.width content_img < w
        then I.hsnap ~align:`Middle w content_img
        else I.hsnap ~align:`Left w content_img
      in
      (* Overlay stack (top first): alerts modal, then theme modal, over the base view. *)
      let base = I.(content_img </> I.char A.(bg t.c_bg) ' ' w h) in
      let base =
        if !theme_modal_open
        then
          I.(
            Theme.render_theme_modal ~target_w:w ~target_h:h ~cursor_idx:!theme_cursor_idx
            </> base)
        else base
      in
      let img =
        if !alerts_modal_open && !alerts_ref <> []
        then (
          (* Dim the dashboard behind the alert with a checkerboard scrim (opaque dark
             cells alternating with transparent ones), so the red modal clearly reads as a
             modal and the still-visible dashboard reads as background. Notty has no
             opacity, so a dither is the closest thing to a fade. *)
          let scrim_cell = I.char A.(bg black) ' ' 1 1 in
          let hollow = I.void 1 1 in
          let row_a =
            I.hcat (List.init w (fun x -> if x land 1 = 0 then scrim_cell else hollow))
          in
          let row_b =
            I.hcat (List.init w (fun x -> if x land 1 = 1 then scrim_cell else hollow))
          in
          let scrim =
            I.vcat (List.init h (fun y -> if y land 1 = 0 then row_a else row_b))
          in
          I.(Alerts.render_modal ~target_w:w ~target_h:h !alerts_ref </> scrim </> base))
        else base
      in
      let scratch = Buffer.create 65536 in
      Render.to_buffer scratch Cap.ansi (0, 0) (w, I.height img) img;
      let lines = Array.of_list (split_nel (Buffer.contents scratch)) in
      if not damage_enabled then prev_lines := None;
      (match !prev_lines with
       | Some prev when Array.length prev = Array.length lines ->
         Array.iteri
           (fun i line ->
             if line <> prev.(i)
             then (
               Buffer.add_string buf (Printf.sprintf "\027[%d;1H" (i + 1));
               Buffer.add_string buf line))
           lines
       | _ ->
         Array.iteri
           (fun i line ->
             Buffer.add_string buf (Printf.sprintf "\027[%d;1H" (i + 1));
             Buffer.add_string buf line)
           lines);
      prev_lines := Some lines;
      Buffer.add_string buf "\027[?2026l"
    in
    render_to_stdout_safe ~timeout_s:2 draw
  in
  (* Render throttle: draw on change at up to [Anim.target_fps], else every
     [Anim.idle_interval] as a keep-alive. A frame exceeding the 2s alarm is skipped, not
     fatal; the loop retries. *)
  let render_if_due ~(now : float) ~(last_render : float ref) ~(interval : float) =
    if now -. !last_render < interval
    then `Not_due
    else (
      last_render := now;
      if not (stdout_alive ())
      then `Dead
      else (
        let w, h =
          match Notty_unix.winsize Unix.stdout with
          | Some (w, h) -> w, h
          | None -> 80, 24
        in
        if draw_frame w h then `Ok else `Skipped))
  in
  let rec wait_for_engine () =
    if !quit
    then ()
    else (
      match try_connect () with
      | Some fd -> run_event_loop fd
      | None ->
        let w, h =
          match Notty_unix.winsize Unix.stdout with
          | Some (w, h) -> w, h
          | None -> 80, 24
        in
        (* With cached state, keep the last dashboard visible (stale but real) while
           reconnecting; only a true first run shows the wait screen. *)
        if !has_cached_data
        then ignore (draw_frame w h)
        else render_wait_screen w h "Waiting for engine...  (q to quit)";
        let ready, _, _ =
          try Unix.select [ Unix.stdin ] [] [] 1.0 with
          | Unix.Unix_error _ -> [], [], []
        in
        if List.mem Unix.stdin ready
        then (
          let n =
            try Unix.read Unix.stdin input_buf 0 64 with
            | _ -> 0
          in
          if n = 0
          then quit := true
          else
            for i = 0 to n - 1 do
              match Bytes.get input_buf i with
              | 'q' | 'Q' | '\027' -> quit := true
              | _ -> ()
            done);
        if not !quit then wait_for_engine ())
  and run_event_loop fd =
    (* A fresh connection may follow a disturbed screen; force a full repaint. *)
    prev_lines := None;
    let lost_connection = ref false in
    let last_render_time = ref (Unix.gettimeofday ()) in
    let last_pong_time = ref (Unix.gettimeofday ()) in
    let dirty = ref true in
    let assem = assem_create () in
    while (not !quit) && not !lost_connection do
      let now = Unix.gettimeofday () in
      (* Heartbeat runs on a fixed 1s cadence, decoupled from rendering: the server prunes
         clients that miss pongs for about three seconds, so a slow frame or a large
         snapshot parse must never cost the connection. *)
      if now -. !last_pong_time >= 1.0
      then (
        last_pong_time := now;
        try
          let _ = Unix.write_substring fd "P" 0 1 in
          ()
        with
        | _ -> ());
      let render_interval =
        if !Anim.reduced_motion
        then if !dirty then 0.5 else 2.0
        else if !dirty || Anim.pending () || Anim.active ()
        then 1.0 /. max 1.0 !Anim.target_fps
        else !Anim.idle_interval
      in
      let next_render = render_interval -. (now -. !last_render_time) in
      let next_pong = 1.0 -. (now -. !last_pong_time) in
      let timeout = max 0.0 (Float.min next_render next_pong) in
      let ready, _, _ =
        try Unix.select [ fd; Unix.stdin ] [] [] timeout with
        | Unix.Unix_error _ -> [], [], []
      in
      if List.mem Unix.stdin ready
      then (
        let n =
          try Unix.read Unix.stdin input_buf 0 64 with
          | _ -> 0
        in
        if n = 0
        then quit := true
        else (
          let actions = parse_key_bytes input_buf n in
          let assets = !snapshot.assets in
          let asset_count = List.length assets in
          List.iter
            (fun action ->
              if !alerts_modal_open
              then (
                (* Acknowledge and clear: Enter or Esc dismisses the alert popup. *)
                match action with
                | `Key_enter | `Key_back ->
                  alerts_modal_open := false;
                  alerts_ref := []
                | _ -> ())
              else if !theme_modal_open
              then (
                let num_themes = Theme.theme_count () in
                match action with
                | `Key_up ->
                  theme_cursor_idx := max 0 (!theme_cursor_idx - 1);
                  Theme.set_theme_by_index !theme_cursor_idx
                | `Key_down ->
                  theme_cursor_idx := min (num_themes - 1) (!theme_cursor_idx + 1);
                  Theme.set_theme_by_index !theme_cursor_idx
                | `Key_enter ->
                  Theme.set_theme_by_index !theme_cursor_idx;
                  theme_modal_open := false
                | `Key_theme | `Key_back ->
                  (* Cancel: revert to the original theme. *)
                  if !original_theme_id <> ""
                  then ignore (Theme.set_theme_by_id !original_theme_id);
                  theme_modal_open := false
                | `Key_quit -> theme_modal_open := false
                | _ -> ())
              else (
                match !view_mode_ref with
                | `MainView ->
                  (match action with
                   | `Key_theme ->
                     theme_modal_open := true;
                     theme_cursor_idx := Theme.current_theme_index ();
                     original_theme_id := (Theme.current ()).id
                   | `Key_quit -> quit := true
                   | `Key_up ->
                     if asset_count > 0
                     then selected_index_ref := max 0 (!selected_index_ref - 1)
                   | `Key_down ->
                     if asset_count > 0
                     then
                       selected_index_ref
                       := min (asset_count - 1) (!selected_index_ref + 1)
                   | `Key_enter ->
                     if asset_count > 0
                     then (
                       let idx = min (asset_count - 1) (max 0 !selected_index_ref) in
                       let asset = List.nth assets idx in
                       view_mode_ref := `DetailView asset.key)
                   | `Key_back -> quit := true
                   | `Key_view ->
                     panel_ref
                     := (match !panel_ref with
                          | `Latency -> `Logs
                          | `Logs -> `Latency)
                   | `Key_left -> Latencies.prev_page ()
                   | `Key_right -> Latencies.next_page ()
                   | _ -> ())
                | `DetailView curr_key ->
                  (match action with
                   | `Key_theme ->
                     theme_modal_open := true;
                     theme_cursor_idx := Theme.current_theme_index ();
                     original_theme_id := (Theme.current ()).id
                   | `Key_quit -> quit := true
                   | `Key_back -> view_mode_ref := `MainView
                   | `Key_up | `Key_left ->
                     if asset_count > 0
                     then (
                       let curr_idx =
                         match find_asset_index curr_key assets with
                         | Some i -> i
                         | None -> 0
                       in
                       let new_idx =
                         if curr_idx > 0 then curr_idx - 1 else asset_count - 1
                       in
                       selected_index_ref := new_idx;
                       let new_asset = List.nth assets new_idx in
                       view_mode_ref := `DetailView new_asset.key)
                   | `Key_down | `Key_right ->
                     if asset_count > 0
                     then (
                       let curr_idx =
                         match find_asset_index curr_key assets with
                         | Some i -> i
                         | None -> 0
                       in
                       let new_idx =
                         if curr_idx < asset_count - 1 then curr_idx + 1 else 0
                       in
                       selected_index_ref := new_idx;
                       let new_asset = List.nth assets new_idx in
                       view_mode_ref := `DetailView new_asset.key)
                   | `Key_zoom_in -> Asset_graph.zoom_in curr_key
                   | `Key_zoom_out -> Asset_graph.zoom_out curr_key
                   | _ -> ())))
            actions;
          dirty := true));
      if List.mem fd ready && not !quit
      then (
        (* Non-blocking drain: complete frames are parsed immediately; partial payloads
           wait in the assembler, and the loop never blocks on the socket. *)
        match assem_drain fd assem with
        | `Eof ->
          disconnect fd;
          lost_connection := true
        | `Error ->
          disconnect fd;
          lost_connection := true
        | `Data ->
          let rec take_frames () =
            match assem_extract assem with
            | None -> ()
            | Some msg ->
              (try
                 let json = Yojson.Basic.from_string msg in
                 match Snapshot.frame_type json with
                 | "log" ->
                   (* Fast delta: append the new records (dedup against the last id seen). *)
                   let seq, fresh = Snapshot.parse_log_frame json in
                   let fresh =
                     List.filter
                       (fun (e : Snapshot.log_entry) -> e.le_seq > !feed_last_seq)
                       fresh
                   in
                   note_alerts fresh;
                   if fresh <> []
                   then (
                     let all = !feed_entries @ fresh in
                     let len = List.length all in
                     feed_entries
                     := if len > feed_cap
                        then List.filteri (fun i _ -> i >= len - feed_cap) all
                        else all;
                     feed_last_seq := seq;
                     dirty := true)
                 | _ ->
                   if msg <> !last_raw
                   then (
                     let new_snapshot = Snapshot.of_json json in
                     last_raw := msg;
                     snapshot := new_snapshot;
                     note_alerts new_snapshot.logs;
                     (* Backfill the feed from the snapshot, keeping the id cursor
                        monotonic so the next delta does not duplicate these entries. *)
                     feed_entries := new_snapshot.logs;
                     List.iter
                       (fun (e : Snapshot.log_entry) ->
                         if e.le_seq > !feed_last_seq then feed_last_seq := e.le_seq)
                       new_snapshot.logs;
                     has_cached_data := true;
                     Anim.note_activity ();
                     Asset_graph.record_all_prices new_snapshot;
                     Latencies.ingest new_snapshot;
                     dirty := true)
               with
               | _ -> ());
              take_frames ()
          in
          take_frames ());
      if (not !quit) && not !lost_connection
      then (
        match
          render_if_due
            ~now:(Unix.gettimeofday ())
            ~last_render:last_render_time
            ~interval:render_interval
        with
        | `Dead ->
          disconnect fd;
          quit := true
        | `Skipped -> dirty := false
        | `Ok -> dirty := false
        | `Not_due -> ())
    done;
    (match !fd_ref with
     | Some fd -> disconnect fd
     | None -> ());
    if not !quit then wait_for_engine ()
  in
  wait_for_engine ()
;;
