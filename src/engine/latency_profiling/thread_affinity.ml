(** CPU-affinity placement for the trading domains.

    The engine runs one OCaml domain per asset plus a few background domains. On a hybrid
    (P-core/E-core) host the scheduler is free to migrate a busy domain between core types
    and to preempt it against other runnable threads, which is what turns a fast cycle
    into a multi-hundred-microsecond p999 stall. This module pins each domain to a chosen
    CPU so the operator can keep the P-cores for the trading domains and everything else
    on the E-cores. A trading domain that outnumbers the P-cores gets a dedicated E-core
    before it shares a P-core's SMT sibling.

    Placement is configured with [DIO_TRADING_CPUS] (a comma-separated CPU list, e.g.
    [0,2,4,6,8,10]); when unset it is auto-detected from the sysfs topology (the CPUs
    whose [cpuinfo_max_freq] is at the package maximum, one logical CPU per physical
    core). With no [DIO_BACKGROUND_CPUS], background work prefers CPUs on cores no trading
    domain uses (the E-cores), then falls back to the unused SMT siblings. All calls are
    best-effort: a failure to pin is logged and ignored, never fatal.

    The background allocator is built by {!configure}, called from [main] after
    [Logging.load_dotenv]. Building it at module-init time read [DIO_BACKGROUND_CPUS]
    before [.env] was loaded and silently ignored the setting. *)

external pin_current_thread : int -> bool = "dio_pin_current_thread"
external pin_current_thread_range : int -> int -> bool = "dio_pin_current_thread_range"
external allowed_cpu_count : unit -> int = "dio_allowed_cpu_count"
external set_current_idle : unit -> bool = "dio_set_current_idle"
external set_current_rt : int -> bool = "dio_set_current_rt"
external set_current_other : unit -> bool = "dio_set_current_other"

let ( let* ) = Option.bind

let read_file path =
  try
    let ic = open_in path in
    Fun.protect
      ~finally:(fun () -> close_in_noerr ic)
      (fun () ->
        try Some (String.trim (input_line ic)) with
        | End_of_file -> None)
  with
  | Sys_error _ -> None
;;

(** True when the CPU is in the kernel's isolated set ([isolcpus]), i.e. the scheduler
    will not place other runnable work there. A domain that busy-spins on a shared core
    turns every neighbour into a latency spike, so the spin mode checks this before
    enabling. *)
let is_isolated cpu =
  match read_file "/sys/devices/system/cpu/isolated" with
  | None -> false
  | Some spec ->
    let spec = String.trim spec in
    if String.equal spec ""
    then false
    else (
      let hit = ref false in
      String.split_on_char ',' spec
      |> List.iter (fun part ->
        match String.split_on_char '-' part with
        | [ a; b ] ->
          (match int_of_string_opt (String.trim a), int_of_string_opt (String.trim b) with
           | Some lo, Some hi -> if cpu >= lo && cpu <= hi then hit := true
           | _ -> ())
        | [ a ] ->
          (match int_of_string_opt (String.trim a) with
           | Some x when x = cpu -> hit := true
           | _ -> ())
        | _ -> ());
      !hit)
;;

let max_freq_khz cpu =
  match
    read_file
      (Printf.sprintf "/sys/devices/system/cpu/cpu%d/cpufreq/cpuinfo_max_freq" cpu)
  with
  | Some s ->
    (try Some (int_of_string s) with
     | _ -> None)
  | None -> None
;;

let core_id cpu =
  match
    read_file (Printf.sprintf "/sys/devices/system/cpu/cpu%d/topology/core_id" cpu)
  with
  | Some s ->
    (try Some (int_of_string s) with
     | _ -> None)
  | None -> None
;;

let package_id cpu =
  match
    read_file
      (Printf.sprintf "/sys/devices/system/cpu/cpu%d/topology/physical_package_id" cpu)
  with
  | Some s ->
    (try Some (int_of_string s) with
     | _ -> None)
  | None -> None
;;

(** Physical core key, shared by SMT siblings. [None] when the topology files are absent. *)
let core_key cpu =
  match package_id cpu, core_id cpu with
  | Some p, Some k -> Some (p, k)
  | _ -> None
;;

(** Parse a kernel CPU list ("0-15", "14,15", "0-3,8"). *)
let parse_cpu_ranges spec =
  String.split_on_char ',' spec
  |> List.concat_map (fun part ->
    let part = String.trim part in
    match String.split_on_char '-' part with
    | [ a; b ] ->
      (match int_of_string_opt a, int_of_string_opt b with
       | Some lo, Some hi when hi >= lo -> List.init (hi - lo + 1) (fun i -> lo + i)
       | _ -> [])
    | [ a ] ->
      (match int_of_string_opt a with
       | Some x -> [ x ]
       | None -> [])
    | _ -> [])
;;

(** CPUs this cgroup may pin to. [sched_getaffinity] cannot distinguish a cpuset from
    [isolcpus], and isolated CPUs stay pinnable by an explicit request, so read the cpuset
    instead. *)
let cpuset_cpus () =
  let of_file path =
    match read_file path with
    | Some s when String.trim s <> "" -> parse_cpu_ranges s
    | _ -> []
  in
  match of_file "/sys/fs/cgroup/cpuset.cpus.effective" with
  | [] -> of_file "/sys/fs/cgroup/cpuset/cpuset.cpus.effective"
  | cpus -> cpus
;;

(** Online CPU ids, not the process's initial affinity mask. [isolcpus] shrinks that mask
    to the non-isolated CPUs, but an explicit [sched_setaffinity] to an isolated CPU is
    still permitted, and that is where the trading threads are pinned. *)
let online_cpus () =
  let online =
    match read_file "/sys/devices/system/cpu/online" with
    | Some s when String.trim s <> "" -> parse_cpu_ranges s
    | _ ->
      let n = max 1 (allowed_cpu_count ()) in
      List.init n Fun.id
  in
  match cpuset_cpus () with
  | [] -> online
  | allowed -> List.filter (fun c -> List.mem c allowed) online
;;

(** The CPUs that sit on a P-core: one logical CPU per physical core, chosen as the
    lowest-numbered sibling, restricted to the cores whose max frequency equals the
    package maximum. Returns [[]] when the topology/frequency files are unavailable (e.g.
    a VM), in which case the caller leaves affinity alone. *)
let detect_p_core_cpus () =
  let cpus = online_cpus () in
  let freqs =
    List.filter_map (fun c -> Option.map (fun f -> c, f) (max_freq_khz c)) cpus
  in
  match freqs with
  | [] -> []
  | _ ->
    let top = List.fold_left (fun a (_, f) -> max a f) 0 freqs in
    (* P-cores sit within ~15% of the top turbo bin; E-cores fall well below (3.5 vs 4.7
       GHz on the i7-12650H, which itself reports two P-core bins). An exact match on
       [top] would keep only one bin and drop half the P-cores. *)
    let is_p f = f * 100 >= top * 85 in
    (* Group the P-core CPUs by physical core, keep the lowest sibling of each. *)
    let seen = Hashtbl.create 16 in
    let cores =
      List.filter_map
        (fun (c, f) ->
          if not (is_p f)
          then None
          else (
            match package_id c, core_id c with
            | Some p, Some k ->
              let key = p, k in
              if Hashtbl.mem seen key
              then None
              else (
                Hashtbl.replace seen key ();
                Some c)
            | _ -> Some c))
        (List.sort compare freqs)
    in
    List.sort compare cores
;;

let parse_cpu_list s =
  String.split_on_char ',' s
  |> List.filter_map (fun part ->
    let part = String.trim part in
    if part = ""
    then None
    else (
      try Some (int_of_string part) with
      | _ -> None))
;;

(** Parse an operator CPU list and keep only CPUs that exist on this host (and are in
    the container's cpuset). A deploy can be replicated to a host with a different CPU
    topology, so an out-of-range pin must fall back to topology detection instead of
    silently disabling affinity. Returns [None] when the variable is unset or names no
    CPU available here. *)
let configured_cpus name =
  match Sys.getenv_opt name with
  | None -> None
  | Some s when String.trim s = "" -> None
  | Some s ->
    let requested = parse_cpu_list s in
    let available = online_cpus () in
    let valid = List.filter (fun cpu -> List.mem cpu available) requested in
    if valid = []
    then (
      Logging.warn_f
        ~section:"affinity"
        "%s=%s names no CPUs available on this host (available: %s); auto-detecting"
        name
        s
        (String.concat "," (List.map string_of_int available));
      None)
    else (
      if List.length valid <> List.length requested
      then
        Logging.warn_f
          ~section:"affinity"
          "%s=%s names CPUs outside this host's available set (%s); using %s"
          name
          s
          (String.concat "," (List.map string_of_int available))
          (String.concat "," (List.map string_of_int valid));
      Some valid)
;;

(** The trading CPU list to hand out round-robin: [DIO_TRADING_CPUS] if set and valid on
    this host, else the detected P-cores, else [[]] (no pinning). *)
let trading_cpus () =
  match configured_cpus "DIO_TRADING_CPUS" with
  | Some cpus -> cpus
  | None -> detect_p_core_cpus ()
;;

(** Pin the calling domain to [cpu] (best-effort). *)
let pin_self cpu =
  if cpu < 0
  then ()
  else if not (pin_current_thread cpu)
  then
    Logging.debug_f
      ~section:"affinity"
      "could not pin current thread to cpu %d (continuing unpinned)"
      cpu
;;

(** Number of trading CPUs available for pinning (0 when no list/topology is available). *)
let trading_cpu_count () = List.length (trading_cpus ())

(** The configured real-time priority, if any. [DIO_TRADING_RT_PRIO] must parse to a
    positive integer; unset, 0, or garbage disables RT. Read per domain. *)
let configured_rt_prio () =
  match Sys.getenv_opt "DIO_TRADING_RT_PRIO" with
  | None -> None
  | Some s ->
    (try
       let p = int_of_string (String.trim s) in
       if p > 0 then Some p else None
     with
     | _ -> None)
;;

(** Trading CPU order: one thread per P-core, then every remaining physical core (E-cores,
    other sockets), then the P-cores' SMT siblings. A lowest-priority strategy gets a
    slower dedicated core before it shares a P-core with a live strategy. *)
let trading_allocation_order () =
  let primary = trading_cpus () in
  if primary = []
  then []
  else (
    let primary_cores = List.filter_map core_key primary |> List.sort_uniq compare in
    let rest = List.filter (fun c -> not (List.mem c primary)) (online_cpus ()) in
    let others =
      List.filter
        (fun c ->
          match core_key c with
          | Some k -> not (List.mem k primary_cores)
          | None -> false)
        rest
    in
    let siblings =
      List.filter
        (fun c ->
          match core_key c with
          | Some k -> List.mem k primary_cores
          | None -> false)
        rest
    in
    primary @ others @ siblings)
;;

(** Allocator over the trading CPU order that hands out each CPU at most once and returns
    [-1] (unpinned) once the list is exhausted. The cursor is an [Atomic], not a [ref]:
    every trading domain allocates concurrently from its own domain. Never reusing a CPU
    matters: two domains on one thread time-slice, and under SCHED_FIFO they starve each
    other badly enough to wedge startup. *)
let make_allocator () =
  let cpus = Array.of_list (trading_allocation_order ()) in
  let n = Array.length cpus in
  let cursor = Atomic.make 0 in
  fun () ->
    let i = Atomic.fetch_and_add cursor 1 in
    if i < n then cpus.(i) else -1
;;

(** Number of trading domains configured at startup; [-1] keeps the pre-count behaviour
    (reserve only [trading_cpus]) for callers that never pass it to {!configure}. *)
let trading_domain_count = Atomic.make (-1)

let take n xs =
  let rec go n acc = function
    | _ when n <= 0 -> List.rev acc
    | [] -> List.rev acc
    | x :: rest -> go (n - 1) (x :: acc) rest
  in
  go n [] xs
;;

(** CPUs the trading allocator will hand to the configured domains: the first
    [domain_count] entries of {!trading_allocation_order}, including any overflow onto
    E-cores. Background work must stay off all of them, not just the primary P-cores. *)
let trading_allocated_cpus () =
  let n = Atomic.get trading_domain_count in
  if n < 0 then trading_cpus () else take n (trading_allocation_order ())
;;

(** The background CPU list: [DIO_BACKGROUND_CPUS] if set, else every online CPU that is
    not an allocated trading CPU, with CPUs on cores no trading domain uses first. The
    unused SMT siblings come last: an idle-priority spinner or a parse worker on a
    sibling still competes for the trading core's execution ports, so E-cores are the
    better default. *)
let background_cpus () =
  match configured_cpus "DIO_BACKGROUND_CPUS" with
  | Some cpus -> cpus
  | None ->
    let trading = trading_allocated_cpus () in
    let trading_cores = List.filter_map core_key trading |> List.sort_uniq compare in
    let free = List.filter (fun c -> not (List.mem c trading)) (online_cpus ()) in
    let non_sibling, sibling =
      List.partition
        (fun c ->
          match core_key c with
          | Some k -> not (List.mem k trading_cores)
          | None -> true)
        free
    in
    non_sibling @ sibling
;;

(** Round-robin allocator over the background CPU list. Cursor is atomic: overflow trading
    domains allocate from it concurrently while they are spawned. *)
let make_background_allocator () =
  let cpus = Array.of_list (background_cpus ()) in
  let n = Array.length cpus in
  let i = Atomic.make 0 in
  fun () ->
    if n = 0
    then -1
    else (
      let k = Atomic.fetch_and_add i 1 in
      cpus.(k mod n))
;;

(** Shared background allocator so distinct background domains/threads land on distinct
    (E-)cores instead of all piling onto the first one.

    Built by {!configure} after [.env] is loaded. The fallback builds on first use for
    callers that never configure (tests, embedded use); the mutex is needed because
    domains can spawn concurrently, and OCaml 5's [Lazy] is not safe under that race. *)
let background_alloc_mutex = Mutex.create ()

let background_alloc : (unit -> int) option ref = ref None

let background_allocator () =
  Mutex.lock background_alloc_mutex;
  let f =
    match !background_alloc with
    | Some f -> f
    | None ->
      let f = make_background_allocator () in
      background_alloc := Some f;
      f
  in
  Mutex.unlock background_alloc_mutex;
  f
;;

(** Read [DIO_TRADING_CPUS]/[DIO_BACKGROUND_CPUS] and rebuild the background allocator.
    [trading_domains] is the number of trading domains that will claim CPUs; when given,
    the background set excludes those overflow cores too. Call after
    [Logging.load_dotenv], before any domain spawns. *)
let configure ?trading_domains () =
  Atomic.set trading_domain_count (Option.value ~default:(-1) trading_domains);
  Mutex.lock background_alloc_mutex;
  background_alloc := Some (make_background_allocator ());
  Mutex.unlock background_alloc_mutex
;;

(** Next background CPU for a newly spawned thread, or [-1] when none is configured. *)
let next_background_cpu () = (background_allocator ()) ()

(** Pin the calling thread to a background CPU (best-effort): keeps feed parsing,
    persistence and the supervisor off the trading P-cores so they cannot preempt a
    trading cycle. *)
let pin_self_background () = pin_self (next_background_cpu ())

(** Dedicated parse CPUs: [DIO_PARSE_CPUS]. Parsing is on the feed critical path, so an
    operator who supplies P-cores here gets one shard per core. Unset leaves the scheduler
    in charge. Read at spawn, after dotenv. *)
let parse_cpus () = Option.value ~default:[] (configured_cpus "DIO_PARSE_CPUS")

let parse_cursor = Atomic.make 0

let pin_self_parse () =
  match parse_cpus () with
  | [] -> ()
  | cpus ->
    let i = Atomic.fetch_and_add parse_cursor 1 in
    pin_self (List.nth cpus (i mod List.length cpus))
;;

(** Pin the calling domain to a fixed background range [lo, hi] (best-effort). Used to
    keep the busy-spin canary and other polling work off the trading cores. *)
let pin_self_to_range lo hi =
  if lo > hi || lo < 0
  then ()
  else if not (pin_current_thread_range lo hi)
  then
    Logging.debug_f
      ~section:"affinity"
      "could not pin current thread to cpus %d-%d (continuing unpinned)"
      lo
      hi
;;

(** Drop the calling thread to SCHED_IDLE (best-effort): it then only runs when nothing
    else is runnable. Intended for pure busy-spin helpers so they can never preempt a
    trading cycle. *)
let set_self_idle () =
  if not (set_current_idle ())
  then
    Logging.debug_f
      ~section:"affinity"
      "could not set SCHED_IDLE on current thread (continuing with default policy)"
;;

(** Return the calling thread to SCHED_OTHER (best-effort). A domain spawned by a trading
    domain inherits its scheduling policy, so a background helper must drop SCHED_FIFO
    before it does any work. *)
let set_self_other () =
  if not (set_current_other ())
  then
    Logging.debug_f
      ~section:"affinity"
      "could not set SCHED_OTHER on current thread (continuing with inherited policy)"
;;

(** Promote the calling trading domain to SCHED_FIFO at [prio] (best-effort). A real-time
    thread cannot be preempted by any CFS thread, which is the only way to remove the
    scheduling component of the p999 tail. Needs CAP_SYS_NICE (see deploy: --cap-add
    SYS_NICE and running as root); without it the call fails and we log once and keep the
    default policy. *)
let set_self_rt prio =
  if not (set_current_rt prio)
  then
    Logging.warn_f
      ~section:"affinity"
      "could not set SCHED_FIFO priority %d on a trading domain (need CAP_SYS_NICE); \
       continuing with the default scheduling policy"
      prio
;;

let describe () =
  let t = trading_allocated_cpus () in
  let b = background_cpus () in
  let shared = List.filter (fun c -> not (is_isolated c)) t in
  Printf.sprintf
    "affinity: trading cpus=[%s] background cpus=[%s] (online=%d%s)"
    (String.concat "," (List.map string_of_int t))
    (String.concat "," (List.map string_of_int b))
    (List.length (online_cpus ()))
    (if shared = []
     then ", isolated"
     else
       Printf.sprintf
         "; %d trading cpu(s) are not [isol]ated from the scheduler"
         (List.length shared))
;;

(** Busy-spin needs cores the scheduler will not otherwise use. Report the pairing so a
    spin mode is not enabled on a shared core by accident. *)
let spin_isolation_warning ~busy_spin =
  if not busy_spin
  then None
  else (
    let shared = List.filter (fun c -> not (is_isolated c)) (trading_allocated_cpus ()) in
    if shared = []
    then None
    else
      Some
        (Printf.sprintf
           "DIO_BUSY_SPIN is on but %d trading cpu(s) are not isolated ([%s]): \
            other             runnable threads will preempt a spinning domain, which is \
            worse than parking.             See isolcpus/cpuset before enabling."
           (List.length shared)
           (String.concat "," (List.map string_of_int shared))))
;;
