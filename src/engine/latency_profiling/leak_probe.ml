(** Live survivor profiler for leak hunting.

    [Gc.Memprof] samples allocations and, via the tracker callbacks, lets us follow each
    sampled block from allocation through promotion to deallocation. Counting
    [+1 on alloc, -1 on dealloc] per allocation site yields the *live* sample count per
    site, so the leaking allocation site (the one whose live count grows over time)
    surfaces directly — no guessing about which hashtable queue is unbounded.

    Enabled with [DIO_MEMPROF_LIVE=1]; sampling rate [DIO_MEMPROF_RATE] (default 1e-4).
    [report ()] logs the top live sites and their growth since the previous report. All
    dominated by survivor count, not total allocation, so a steady high-traffic site that
    does not leak stays flat.

    Diagnostics only: the callbacks run on the allocating thread and add overhead, so the
    production builds leave this off. *)

let section = "leak_probe"
let started = Atomic.make false
let live : (string, int) Hashtbl.t = Hashtbl.create 256
let prev : (string, int) Hashtbl.t = Hashtbl.create 256
let mutex = Mutex.create ()

let frame_of (a : Gc.Memprof.allocation) =
  let entries = Printexc.raw_backtrace_entries a.callstack in
  let describe slot =
    let name =
      match Printexc.Slot.name slot with
      | Some n -> n
      | None -> "?"
    in
    let loc =
      match Printexc.Slot.location slot with
      | Some l -> Printf.sprintf "%s:%d" (Filename.basename l.filename) l.line_number
      | None -> "?"
    in
    name ^ " @ " ^ loc
  in
  (* Three frames separate the allocating primitive from its caller; more only bloats the
     aggregation key. *)
  let rec go i acc =
    if i >= Array.length entries || List.length acc >= 3
    then (
      match List.rev acc with
      | [] -> "<no-debug-info>"
      | frames -> String.concat " <- " frames)
    else (
      match Printexc.backtrace_slots_of_raw_entry entries.(i) with
      | Some slots when Array.length slots > 0 -> go (i + 1) (describe slots.(0) :: acc)
      | _ -> go (i + 1) acc)
  in
  go 0 []
;;

(* [try_lock]: the memprof callback can fire on a thread that already holds [mutex] - the
   report path allocates while holding it and sampling is active in that thread, so the
   alloc callback re-enters here. A blocking lock then raises
   [Sys_error "Mutex.lock: Resource deadlock avoided"]. Dropping the sample on contention
   is correct for a profiler. *)
(** [true] when the sample was counted, [false] when [mutex] was contended and the
    sample was dropped. An allocation callback must return [None] on a dropped bump: it
    still decides whether memprof tracks the block, and a tracked block whose +1 was
    dropped decrements on dealloc, driving the live count negative. *)
let bump site d =
  if Mutex.try_lock mutex
  then (
    Hashtbl.replace
      live
      site
      ((try Hashtbl.find live site with
        | Not_found -> 0)
       + d);
    Mutex.unlock mutex;
    true)
  else false
;;

let enabled () =
  match Sys.getenv_opt "DIO_MEMPROF_LIVE" with
  | Some s ->
    (match String.lowercase_ascii (String.trim s) with
     | "1" | "true" | "on" | "yes" -> true
     | _ -> false)
  | None -> false
;;

let start () =
  if enabled () && not (Atomic.exchange started true)
  then (
    let rate =
      match Sys.getenv_opt "DIO_MEMPROF_RATE" with
      | Some s ->
        (try float_of_string s with
         | _ -> 1e-4)
      | None -> 1e-4
    in
    let tracker : (string, string) Gc.Memprof.tracker =
      { alloc_minor =
          (fun a ->
            let k = frame_of a in
            if bump k 1 then Some k else None)
      ; alloc_major =
          (fun a ->
            let k = frame_of a in
            if bump k 1 then Some k else None)
      ; promote = (fun k -> Some k)
      ; dealloc_minor = (fun k -> ignore (bump k (-1)))
      ; dealloc_major = (fun k -> ignore (bump k (-1)))
      }
    in
    ignore (Gc.Memprof.start ~sampling_rate:rate ~callstack_size:16 tracker);
    Logging.info_f ~section "live survivor profiler started (rate %g)" rate)
;;

(** Counts this process's open file descriptors. Both Linux [/proc/self/fd] and the macOS
    [/dev/fd] view list the descriptor used to read the directory itself, hence the [-1].
    A socket leak shows up here before it becomes an EMFILE or a poller stall. *)
let open_fds () =
  let dir = if Sys.file_exists "/proc/self/fd" then "/proc/self/fd" else "/dev/fd" in
  try max 0 (Array.length (Sys.readdir dir) - 1) with
  | _ -> -1
;;

(** Log the sites with the most live samples and their growth since the last call. The
    leaked site shows both a large absolute count and steady positive growth. *)
let report () =
  if Atomic.get started && Mutex.try_lock mutex
  then (
    (* Never let a diagnostic crash the trading loop. *)
    try
      let rows = Hashtbl.fold (fun k v acc -> (k, v) :: acc) live [] in
      (* Read the previous report BEFORE overwriting [prev]. The original code reset
         [prev] first, so every growth column was [v - 0] and printed [+0] forever - the
         probe could show a site growing but never its rate. *)
      let prevc k =
        try Hashtbl.find prev k with
        | Not_found -> 0
      in
      let rows = List.map (fun (k, v) -> k, v, v - prevc k) rows in
      Hashtbl.reset prev;
      Hashtbl.iter (fun k v -> Hashtbl.replace prev k v) live;
      Mutex.unlock mutex;
      let rows = List.sort (fun (_, a, _) (_, b, _) -> compare b a) rows in
      Logging.info_f ~section "live survivor sites (samples; growth since last report):";
      List.iteri
        (fun i (k, v, growth) ->
          if i < 12 then Logging.info_f ~section "  %6d  (%+d)  %s" v growth k)
        rows;
      (* A slow leak can sit below the absolute-count top 12: rank the positive growers
         separately so the site adding survivors is visible even when its total is small. *)
      let growers =
        List.filter (fun (_, _, growth) -> growth > 0) rows
        |> List.sort (fun (_, _, a) (_, _, b) -> compare b a)
      in
      if growers <> [] then Logging.info_f ~section "fastest-growing survivor sites:";
      List.iteri
        (fun i (k, v, growth) ->
          if i < 8 then Logging.info_f ~section "  (+%d)  %6d  %s" growth v k)
        growers
    with
    | e ->
      (try Mutex.unlock mutex with
       | _ -> ());
      Logging.warn_f ~section "leak probe report failed: %s" (Printexc.to_string e))
;;
