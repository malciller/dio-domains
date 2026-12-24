(** Shared persistence infrastructure for the split persistence stores.

    One [t] instance owns one data file. It provides:
    - directory resolution (/app/data in Docker, ./data locally)
    - lazy disk read plus an in-memory JSON tree mirror; saves re-serialize the cached
      tree instead of re-reading disk, keeping the background writer's allocations from
      triggering major-GC stop-the-world pauses in strategy domains
    - a per-store mutex, O(1) cached reads, and latest-wins coalescing async saves drained
      by a dedicated background domain
    - atomic writes: temp file -> flush -> fsync -> rename
    - corrupt-file backup (<name>.corrupt.<ts>) instead of silent discard

    No domain logic lives here: stores supply [parse]/[serialize] for their own value type
    and register a migration hook via [register_migrate_hook]. [migrate_if_legacy] detects
    the legacy flat symbol-keyed accumulated_state.json and fans each entry out to the
    registered hooks. *)

(* OxCaml marks [Domain.spawn] as [do_not_spawn_domains]. This module spawns one bounded
   background drain domain per store instance (a small fixed set) so async saves never
   block a trading domain. [put] is synchronous and writes plus fsyncs on the caller. *)
[@@@alert "-unsafe_multidomain"]
[@@@alert "-do_not_spawn_domains"]

let section = "persistence_orchestrator"

(* Cumulative failed disk writes, surfaced on every failure warn so a persistent condition
   (ENOSPC, EACCES) is visible instead of buried in repeating lines. *)
let save_failures = Atomic.make 0

(* Drain closures registered at creation so [flush_all] can synchronously flush every
   store at shutdown. A closure hides the per-store ['a], keeping the registry
   homogeneous. *)
let drainers : (unit -> unit) list ref = ref []

(** Base directory for state files: /app/data in Docker, ./data locally; [DIO_DATA_DIR]
    overrides (tests use it for hermetic fixtures). Computed per call so tests can
    redirect before touching a store. *)
let state_dir () =
  match Sys.getenv_opt "DIO_DATA_DIR" with
  | Some dir -> dir
  | None -> if Sys.file_exists "/app" then "/app/data" else "data"
;;

let ensure_dir () =
  let dir = state_dir () in
  if not (Sys.file_exists dir)
  then (
    try Sys.mkdir dir 0o755 with
    | Sys_error msg -> Logging.warn_f ~section "Could not create state dir %s: %s" dir msg)
;;

type 'a t =
  { filename : string
  ; parse : Yojson.Basic.t -> (string * 'a) list
  ; serialize : 'a -> Yojson.Basic.t
  ; file_mutex : Mutex.t
  ; mutable file_tree : Yojson.Basic.t option
  ; cache : (string, 'a) Hashtbl.t
  ; cache_mutex : Mutex.t
  ; versions : (string, int) Hashtbl.t
  (** Latest logical version per key, bumped under [cache_mutex] by every mutation. *)
  ; durable_versions : (string, int) Hashtbl.t
  (** Highest version written to disk, guarded by [file_mutex]. Older queued/worker
      batches are discarded so a slow writer cannot roll a key back. *)
  ; save_queue : (string, 'a * int) Hashtbl.t
  ; save_queue_mutex : Mutex.t
  ; save_cond : Condition.t
  ; mutable worker_busy : bool
  ; mutable flushing : bool
  ; worker_done : Condition.t
  }

let next_version t key =
  let v = Option.value (Hashtbl.find_opt t.versions key) ~default:0 + 1 in
  Hashtbl.replace t.versions key v;
  v
;;

let file_path t = Filename.concat (state_dir ()) t.filename

(** Atomic write: temp file -> flush -> fsync -> rename. Keeps the in-memory tree mirror
    in sync so the next save serializes without re-reading disk. MUST be called under
    [t.file_mutex]. *)
let write_file_unsafe t tree =
  ensure_dir ();
  let path = file_path t in
  (* The store still builds the JSON either way; what leaves the process is the fsync and
     the rename, plus the helper's own allocation. The helper terminates the file, so the
     engine never builds a second copy of the document just to append a newline. *)
  let contents = Yojson.Basic.pretty_to_string tree in
  if Persist_ipc.is_enabled ()
  then (
    Persist_ipc.send ~filename:path ~contents;
    t.file_tree <- Some tree)
  else (
    let tmp = path ^ ".tmp" in
    let oc = open_out tmp in
    Fun.protect
      ~finally:(fun () -> close_out_noerr oc)
      (fun () ->
        output_string oc contents;
        output_char oc '\n';
        flush oc;
        (* fsync the temp file before rename so a crash after rename cannot leave a
           truncated/empty target (power-loss durability). Do not swallow failure: a
           failed fsync must count as a failed save. *)
        Unix.fsync (Unix.descr_of_out_channel oc));
    Sys.rename tmp path;
    Persist_ipc.fsync_dir (Filename.dirname path);
    t.file_tree <- Some tree)
;;

(** Extract every [key : { balanced-object }] pair from [text], tolerating garbage between
    pairs: stray braces, commas, doubled documents, truncated tails. Each candidate is
    validated with the real JSON parser; keys keep their last occurrence (latest-wins).
    Operators hand-edit these files, and the store must not zero accruals over a syntax
    slip such as appending a second top-level object instead of a key inside the existing
    one. *)
let salvage_assoc (text : string) : (string * Yojson.Basic.t) list =
  let len = String.length text in
  let is_ws c = c = ' ' || c = '\n' || c = '\r' || c = '\t' in
  let rec skip_string j =
    if j >= len
    then len
    else (
      match text.[j] with
      | '\\' -> if j + 1 < len then skip_string (j + 2) else len
      | '"' -> j
      | _ -> skip_string (j + 1))
  in
  let rec match_brace j depth =
    if j >= len
    then None
    else (
      match text.[j] with
      | '"' -> match_brace (skip_string j + 1) depth
      | '{' -> match_brace (j + 1) (depth + 1)
      | '}' -> if depth = 1 then Some j else match_brace (j + 1) (depth - 1)
      | _ -> match_brace (j + 1) depth)
  in
  let results : (string, Yojson.Basic.t) Hashtbl.t = Hashtbl.create 8 in
  let i = ref 0 in
  while !i < len do
    if text.[!i] = '"'
    then (
      match String.index_from_opt text (!i + 1) '"' with
      | None -> i := len
      | Some q ->
        let key = String.sub text (!i + 1) (q - !i - 1) in
        let j = ref (q + 1) in
        while !j < len && (is_ws text.[!j] || text.[!j] = ':') do
          incr j
        done;
        let close = if !j < len && text.[!j] = '{' then match_brace !j 0 else None in
        (match close with
         | None -> i := q + 1
         | Some c ->
           let obj_text = String.sub text !j (c - !j + 1) in
           let parsed =
             try Some (Yojson.Basic.from_string obj_text) with
             | _ -> None
           in
           (match parsed with
            | Some v -> Hashtbl.replace results key v
            | None -> ());
           i := c + 1))
    else incr i
  done;
  List.rev (Hashtbl.fold (fun k v acc -> (k, v) :: acc) results [])
;;

(** Read and parse the store's data file; empty assoc when missing or unreadable. On
    corrupt JSON, salvage every well-formed key/object pair first (recovers the common
    hand-edit mistake of appending a second top-level document), write the cleaned merge
    back, and back the original up to <name>.corrupt.<ts>; nothing salvageable is silently
    discarded. MUST be called under [t.file_mutex]. *)
let read_file_unsafe t : Yojson.Basic.t =
  let path = file_path t in
  if not (Sys.file_exists path)
  then (
    Logging.info_f ~section "No state file %s; starting fresh for this store" path;
    `Assoc [])
  else (
    let text =
      let ic = open_in_bin path in
      Fun.protect
        ~finally:(fun () -> close_in_noerr ic)
        (fun () -> really_input_string ic (in_channel_length ic))
    in
    match Yojson.Basic.from_string text with
    | tree ->
      t.file_tree <- Some tree;
      tree
    | exception Yojson.Json_error msg ->
      let salvaged = salvage_assoc text in
      let backup = Printf.sprintf "%s.corrupt.%d" path (int_of_float (Unix.time ())) in
      (try Sys.rename path backup with
       | Sys_error rename_msg ->
         Logging.warn_f ~section "Could not back up corrupt file %s: %s" path rename_msg);
      let salvaged_tree = `Assoc salvaged in
      if salvaged = []
      then
        Logging.warn_f
          ~section
          "Corrupt state file %s (%s); nothing salvageable; backed up to %s and starting \
           fresh"
          path
          msg
          backup
      else (
        Logging.warn_f
          ~section
          "Corrupt state file %s (%s); salvaged %d entr%s into memory; original backed \
           up to %s"
          path
          msg
          (List.length salvaged)
          (if List.length salvaged = 1 then "y" else "ies")
          backup;
        write_file_unsafe t salvaged_tree);
      t.file_tree <- Some salvaged_tree;
      salvaged_tree
    | exception Sys_error msg ->
      Logging.warn_f ~section "Cannot read state file %s: %s" path msg;
      `Assoc [])
;;

(** Read-modify-write of one key's entry under file_mutex. A version older than the
    durable version for the key is discarded (an out-of-order sync/worker write cannot
    roll the on-disk value back). *)
let update_entry_versioned t key version entry_json =
  Mutex.lock t.file_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock t.file_mutex)
    (fun () ->
      let up_to_date () =
        match Hashtbl.find_opt t.durable_versions key with
        | Some durable -> version <= durable
        | None -> false
      in
      let attempt () =
        if not (up_to_date ())
        then (
          let tree =
            match t.file_tree with
            | Some tree -> tree
            | None -> read_file_unsafe t
          in
          let open Yojson.Basic.Util in
          let entries =
            try tree |> to_assoc with
            | _ -> []
          in
          let updated = List.filter (fun (k, _) -> k <> key) entries in
          write_file_unsafe t (`Assoc ((key, entry_json) :: updated));
          Hashtbl.replace t.durable_versions key version)
      in
      try attempt () with
      | Sys_error _ | Unix.Unix_error _ ->
        (* Transient disk failure (ENOSPC, EACCES, rename race): retry once after a short
           pause before surfacing. Runs under file_mutex on the rare failure path;
           update_entry is never called from a hot domain. *)
        (try Thread.delay 0.05 with
         | _ -> ());
        (try attempt () with
         | exn ->
           let n = Atomic.fetch_and_add save_failures 1 in
           Logging.error_f
             ~section
             "Failed to persist %s entry %s (cumulative failures=%d): %s"
             t.filename
             key
             n
             (Printexc.to_string exn))
      | exn ->
        let n = Atomic.fetch_and_add save_failures 1 in
        Logging.error_f
          ~section
          "Failed to persist %s entry %s (cumulative failures=%d): %s"
          t.filename
          key
          n
          (Printexc.to_string exn))
;;

(** Read-modify-write of several keys in one file rewrite. Entries whose version is not
    newer than the durable version are skipped so an older serialized batch cannot
    overwrite a newer synchronous [put]/drain. *)
let update_entries_versioned t entries =
  if entries <> []
  then (
    Mutex.lock t.file_mutex;
    Fun.protect
      ~finally:(fun () -> Mutex.unlock t.file_mutex)
      (fun () ->
        let attempt () =
          let fresh_entries =
            List.filter
              (fun (k, version, _) ->
                match Hashtbl.find_opt t.durable_versions k with
                | Some durable -> version > durable
                | None -> true)
              entries
          in
          if fresh_entries <> []
          then (
            let tree =
              match t.file_tree with
              | Some tree -> tree
              | None -> read_file_unsafe t
            in
            let open Yojson.Basic.Util in
            let current =
              try tree |> to_assoc with
              | _ -> []
            in
            let keys = List.map (fun (k, _, _) -> k) fresh_entries in
            let kept = List.filter (fun (k, _) -> not (List.mem k keys)) current in
            let json_entries =
              List.map (fun (k, _, json) -> k, json) fresh_entries
            in
            write_file_unsafe t (`Assoc (json_entries @ kept));
            List.iter
              (fun (k, version, _) -> Hashtbl.replace t.durable_versions k version)
              fresh_entries)
        in
        try attempt () with
        | Sys_error _ | Unix.Unix_error _ ->
          (try Thread.delay 0.05 with
           | _ -> ());
          (try attempt () with
           | exn ->
             let n = Atomic.fetch_and_add save_failures 1 in
             Logging.error_f
               ~section
               "Failed to persist %s entries (%d) (cumulative failures=%d): %s"
               t.filename
               (List.length entries)
               n
               (Printexc.to_string exn))
        | exn ->
          let n = Atomic.fetch_and_add save_failures 1 in
          Logging.error_f
            ~section
            "Failed to persist %s entries (%d) (cumulative failures=%d): %s"
            t.filename
            (List.length entries)
            n
            (Printexc.to_string exn)))
;;

(** Parse the whole file into the per-key cache (lazy first read). MUST be called under
    both mutexes in the caller-chosen order. Cached entries win: the cache can be ahead of
    disk while a coalesced save is still queued, and a stale disk value must not regress
    it. *)
let populate_cache_unsafe t =
  let tree = read_file_unsafe t in
  let entries = t.parse tree in
  List.iter
    (fun (k, v) -> if not (Hashtbl.mem t.cache k) then Hashtbl.add t.cache k v)
    entries;
  Logging.info_f
    ~section
    "Loaded %d entr%s for %s from %s"
    (List.length entries)
    (if List.length entries = 1 then "y" else "ies")
    (Filename.basename t.filename)
    (state_dir ())
;;

let load t ~key =
  Mutex.lock t.cache_mutex;
  match Hashtbl.find_opt t.cache key with
  | Some v ->
    Mutex.unlock t.cache_mutex;
    Some v
  | None ->
    Mutex.unlock t.cache_mutex;
    Mutex.lock t.file_mutex;
    Mutex.lock t.cache_mutex;
    let result =
      if Hashtbl.mem t.cache key
      then Hashtbl.find_opt t.cache key
      else (
        populate_cache_unsafe t;
        Hashtbl.find_opt t.cache key)
    in
    Mutex.unlock t.cache_mutex;
    Mutex.unlock t.file_mutex;
    result
;;

let put t ~key value =
  Mutex.lock t.cache_mutex;
  let version = next_version t key in
  Hashtbl.replace t.cache key value;
  Mutex.unlock t.cache_mutex;
  update_entry_versioned t key version (t.serialize value)
;;

(** Coalesced async save, latest-wins per key. Each snapshot carries full state, so the
    queue is a table that overwrites and the worker writes each key once. This collapses
    redundant full-file rewrites when a hot loop marks the store dirty every cycle.

    The worker does not touch [t.cache]. [put_async] is the only producer, and it
    publishes to the cache synchronously before enqueueing, so re-applying [pending] here
    only ever raced it: the drain captures [pending] under the queue lock and applies it
    in a separate critical section, so a [put_async] landing in between got its newer
    value overwritten by the older snapshot. Reads then went backwards — for the
    sell-levels store, the strategy resting on a previous cycle's levels. *)
let rec background_worker t () =
  Mutex.lock t.save_queue_mutex;
  while Hashtbl.length t.save_queue = 0 || t.flushing do
    Condition.wait t.save_cond t.save_queue_mutex
  done;
  let pending = Hashtbl.copy t.save_queue in
  Hashtbl.reset t.save_queue;
  t.worker_busy <- true;
  Mutex.unlock t.save_queue_mutex;
  (try
     let batch = ref [] in
     Hashtbl.iter
       (fun k (v, version) ->
         (* Serialize is evaluated before the write's internal try, so an exception here
            would escape the worker and kill the persistence domain (all future saves
            lost). Guard per key: skip the bad entry, keep the rest. *)
         match t.serialize v with
         | json -> batch := (k, version, json) :: !batch
         | exception exn ->
           Logging.error_f
             ~section
             "Failed to serialize %s entry %s: %s (skipped)"
             t.filename
             k
             (Printexc.to_string exn))
       pending;
     (* One durable rewrite for the whole batch, not one per key. *)
     update_entries_versioned t (List.rev !batch)
   with
   | exn ->
     (* Any other escaping exception must not kill the persistence domain, or every future
        save is lost. Log and keep draining. *)
     Logging.critical_f
       ~section
       "Persistence worker for %s aborted a drain cycle (%s); continuing"
       t.filename
       (Printexc.to_string exn));
  Mutex.lock t.save_queue_mutex;
  t.worker_busy <- false;
  Condition.broadcast t.worker_done;
  Mutex.unlock t.save_queue_mutex;
  background_worker t ()
;;

let put_async t ~key value =
  (* Cache and queue are updated under one lock, in cache -> queue order. With two
     separate critical sections a writer that was preempted after the cache write could
     enqueue its older snapshot after a newer writer had enqueued, so the worker persisted
     the older value over the newer one on disk. *)
  Mutex.lock t.cache_mutex;
  let version = next_version t key in
  Hashtbl.replace t.cache key value;
  Mutex.lock t.save_queue_mutex;
  Hashtbl.replace t.save_queue key (value, version);
  Condition.signal t.save_cond;
  Mutex.unlock t.save_queue_mutex;
  Mutex.unlock t.cache_mutex
;;

let create ~filename ~parse ~serialize =
  let t =
    { filename
    ; parse
    ; serialize
    ; file_mutex = Mutex.create ()
    ; file_tree = None
    ; cache = Hashtbl.create 16
    ; cache_mutex = Mutex.create ()
    ; versions = Hashtbl.create 16
    ; durable_versions = Hashtbl.create 16
    ; save_queue = Hashtbl.create 16
    ; save_queue_mutex = Mutex.create ()
    ; save_cond = Condition.create ()
    ; worker_busy = false
    ; flushing = false
    ; worker_done = Condition.create ()
    }
  in
  Logging.info_f ~section "Persistence store %s using data dir %s" filename (state_dir ());
  let drain () =
    (* Serialize with the background worker: wait for any in-flight older batch, stop a
       new one starting, then drain the newest queue synchronously. *)
    Mutex.lock t.save_queue_mutex;
    while t.worker_busy do
      Condition.wait t.worker_done t.save_queue_mutex
    done;
    t.flushing <- true;
    let pending = Hashtbl.copy t.save_queue in
    Hashtbl.reset t.save_queue;
    Mutex.unlock t.save_queue_mutex;
    Fun.protect
      ~finally:(fun () ->
        Mutex.lock t.save_queue_mutex;
        t.flushing <- false;
        Condition.broadcast t.worker_done;
        Condition.broadcast t.save_cond;
        Mutex.unlock t.save_queue_mutex)
      (fun () ->
        let batch = ref [] in
        Hashtbl.iter
          (fun k (v, version) ->
            match t.serialize v with
            | json -> batch := (k, version, json) :: !batch
            | exception exn ->
              Logging.error_f
                ~section
                "flush_all: failed to serialize %s entry %s: %s"
                t.filename
                k
                (Printexc.to_string exn))
          pending;
        update_entries_versioned t (List.rev !batch))
  in
  drainers := drain :: !drainers;
  ignore
    (Domain.spawn (fun () ->
       Gc_config.apply ();
       background_worker t ()));
  t
;;

(** Synchronously drain every store's coalesced save queue. Used at shutdown so in-memory
    state (accumulation P&L, reserved_base, last_fill_oid, sell levels) reaches disk
    before exit instead of being dropped by the coalesce window; queued background writes
    are otherwise lost on SIGTERM/SIGINT. When the out-of-process helper is attached, the
    final step waits for it to become durable; with no helper that step is a no-op. *)
let flush_all () =
  List.iter (fun drain -> drain ()) !drainers;
  Persist_ipc.flush ()
;;

(** All keys currently known to the store (cache + file). *)
let keys t =
  Mutex.lock t.file_mutex;
  Mutex.lock t.cache_mutex;
  let from_file =
    match t.file_tree with
    | Some tree ->
      let open Yojson.Basic.Util in
      (try tree |> to_assoc |> List.map fst with
       | _ -> [])
    | None ->
      let tree = read_file_unsafe t in
      let open Yojson.Basic.Util in
      (try tree |> to_assoc |> List.map fst with
       | _ -> [])
  in
  let key_set = Hashtbl.create 16 in
  List.iter (fun k -> Hashtbl.replace key_set k ()) from_file;
  Hashtbl.iter (fun k _ -> Hashtbl.replace key_set k ()) t.cache;
  let result = Hashtbl.fold (fun k () acc -> k :: acc) key_set [] in
  Mutex.unlock t.cache_mutex;
  Mutex.unlock t.file_mutex;
  result
;;

(** Atomic read-modify-write of one cached entry. [f] runs under [cache_mutex] with the
    current value, so concurrent writers cannot lose an update. Returns its second
    component. Publishing is coalesced like [put_async]: the cache is current immediately
    and the background worker writes it. *)
let update_async t ~key f =
  Mutex.lock t.cache_mutex;
  if not (Hashtbl.mem t.cache key)
  then (
    Mutex.unlock t.cache_mutex;
    Mutex.lock t.file_mutex;
    Mutex.lock t.cache_mutex;
    if not (Hashtbl.mem t.cache key) then populate_cache_unsafe t;
    Mutex.unlock t.file_mutex);
  let updated, result = f (Hashtbl.find_opt t.cache key) in
  let version = next_version t key in
  Hashtbl.replace t.cache key updated;
  (* Keep cache_mutex held while enqueueing, matching put_async's lock order so a slower
     writer cannot enqueue an older snapshot after a newer one. *)
  Mutex.lock t.save_queue_mutex;
  Hashtbl.replace t.save_queue key (updated, version);
  Condition.signal t.save_cond;
  Mutex.unlock t.save_queue_mutex;
  Mutex.unlock t.cache_mutex;
  result
;;

(** Configured strategies registered at startup from config.json's trading entries:
    (strategy_name, symbol, venue, base_accumulation, sell_levels). Migration uses this to
    map legacy symbol-keyed entries to full strategy keys when exactly one configured
    strategy matches the symbol. The opt-in flags give strict opt-out: when a subsystem is
    disabled for a symbol, hydration skips that store entirely (zero reads, not just zero
    writes). *)
let configured_strategies : (string * string * string * bool * bool) list ref = ref []

(** Bumped whenever the configured-strategy registry is registered, so callers caching a
    symbol -> strategy:venue resolution can invalidate. *)
let configured_strategies_version = Atomic.make 0

let register_configured_strategies entries =
  configured_strategies := entries;
  Atomic.incr configured_strategies_version
;;

let current_configured_strategies_version () = Atomic.get configured_strategies_version

(** The unique configured strategy matching [symbol], or [None] for zero or ambiguous
    matches. *)
let unique_configured_strategy_for_symbol symbol =
  let matches =
    List.filter (fun (_, sym, _, _, _) -> sym = symbol) !configured_strategies
  in
  match matches with
  | [ (strategy, _, venue, _, _) ] -> Some (strategy, venue)
  | _ -> None
;;

(** The unique configured strategy matching [symbol] on [venue], or [None] for zero or
    ambiguous matches. Used to resolve a store key when the symbol alone could collide
    across venues (for example a coin listed on both Kraken and Hyperliquid). *)
let unique_configured_strategy_for_symbol_and_venue ~symbol ~venue =
  let norm v = String.lowercase_ascii v in
  let matches =
    List.filter
      (fun (_, sym, ven, _, _) -> sym = symbol && String.equal (norm ven) (norm venue))
      !configured_strategies
  in
  match matches with
  | [ (strategy, _, _, _, _) ] -> Some strategy
  | _ -> None
;;

(** Per-strategy persistence opt-in flags for [symbol] when exactly one configured
    strategy matches; [None] otherwise. Unknown symbols use the spec defaults
    (base_accumulation: true, sell_levels: false). *)
let opt_in_flags_for_symbol symbol =
  let matches =
    List.filter (fun (_, sym, _, _, _) -> sym = symbol) !configured_strategies
  in
  match matches with
  | [ (_, _, _, base_accumulation, sell_levels) ] -> Some (base_accumulation, sell_levels)
  | [] -> Some (true, false)
  | _ ->
    Logging.warn_f
      ~section
      "Ambiguous configured strategies for symbol %s; using spec-default opt-in \
       (base_accumulation=true, sell_levels=false)"
      symbol;
    Some (true, false)
;;

let base_accumulation_opted_in symbol =
  match opt_in_flags_for_symbol symbol with
  | Some (b, _) -> b
  | None -> true
;;

let sell_levels_opted_in symbol =
  match opt_in_flags_for_symbol symbol with
  | Some (_, s) -> s
  | None -> false
;;

(* ------------------------------------------------------------------ *)
(* Legacy migration *)
(* ------------------------------------------------------------------ *)

(** Hooks registered by concrete stores: each receives one legacy entry (symbol, raw JSON)
    and decides what to import and under which key. *)
let migrate_hooks : (string -> Yojson.Basic.t -> unit) list ref = ref []

let register_migrate_hook f = migrate_hooks := f :: !migrate_hooks
let legacy_file () = Filename.concat (state_dir ()) "accumulated_state.json"

(** Detect the legacy flat symbol-keyed accumulated_state.json, split every entry into the
    new stores via registered hooks, and rename the original to
    accumulated_state.json.migrated.<ts>. Called once at startup, before any strategy
    hydrates. *)
let migrate_if_legacy () =
  let path = legacy_file () in
  if Sys.file_exists path
  then (
    let timestamp = int_of_float (Unix.time ()) in
    Logging.info_f ~section "Legacy %s detected; migrating" path;
    let migrated = ref false in
    (try
       let tree = Yojson.Basic.from_file path in
       let open Yojson.Basic.Util in
       let entries =
         try tree |> to_assoc with
         | _ -> []
       in
       List.iter
         (fun (symbol, entry) -> List.iter (fun hook -> hook symbol entry) !migrate_hooks)
         entries;
       migrated := true
     with
     | exn ->
       Logging.warn_f
         ~section
         "Failed to migrate legacy %s: %s (file left in place)"
         path
         (Printexc.to_string exn));
    if !migrated
    then (
      let renamed = Printf.sprintf "%s.migrated.%d" path timestamp in
      try Sys.rename path renamed with
      | Sys_error msg ->
        Logging.warn_f ~section "Could not rename migrated file %s: %s" path msg))
;;
