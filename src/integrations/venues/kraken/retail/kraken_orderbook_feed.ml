(** Kraken V2 WebSocket orderbook feed. Maintains per-symbol orderbook state via lock-free
    ring buffers. Samples CRC32 checksums per Kraken specification on every tenth accepted
    frame. Sequence tracking enforces strict ordering; gaps or rollbacks trigger
    resynchronization. *)

open Lwt.Infix

let section = "kraken_orderbook"

type state_t =
  { mutable active_conn : Ws_lwt.conn option
  ; mutex : Lwt_mutex.t
  }

let state = { active_conn = None; mutex = Lwt_mutex.create () }

(** Monotone incarnation counter for the orderbook socket. A read loop from an earlier
    incarnation must stop feeding frames: two live subscriptions interleave snapshots and
    deltas from different sequence spaces into the same store. *)
let conn_generation = ref 0

let get_conduit_ctx = Kraken_common_types.get_conduit_ctx
let orderbook_depth = Kraken_common_types.default_orderbook_depth
let ring_buffer_size = Kraken_common_types.default_ring_buffer_size_orderbook

(** TLS + WebSocket upgrade handshake timeout, seconds. Bounds a half-open TCP connection
    that would otherwise block the main-Lwt-loop reconnect indefinitely. *)
let ws_connect_timeout_s = 20.0

(** Atomic flag indicating whether cleanup handlers have been initialized. *)
let cleanup_handlers_started = Atomic.make false

(** CRC32 lookup table (IEEE 802.3 polynomial 0xEDB88320). *)
let crc32_table =
  Array.init 256 (fun n ->
    let c = ref (Int32.of_int n) in
    for _ = 0 to 7 do
      if Int32.logand !c 1l <> 0l
      then c := Int32.logxor (Int32.shift_right_logical !c 1) 0xEDB88320l
      else c := Int32.shift_right_logical !c 1
    done;
    !c)
;;

let crc32_zlib s =
  let crc = ref 0xFFFFFFFFl in
  for i = 0 to String.length s - 1 do
    let byte = Char.code s.[i] in
    let idx = Int32.to_int (Int32.logand (Int32.logxor !crc (Int32.of_int byte)) 0xFFl) in
    crc := Int32.logxor crc32_table.(idx) (Int32.shift_right_logical !crc 8)
  done;
  Int32.logxor !crc 0xFFFFFFFFl
;;

let update_crc crc char =
  let byte = Char.code char in
  let idx = Int32.to_int (Int32.logand (Int32.logxor crc (Int32.of_int byte)) 0xFFl) in
  Int32.logxor crc32_table.(idx) (Int32.shift_right_logical crc 8)
;;

let add_normalized_to_crc crc s =
  let len = String.length s in
  let rec find_first i =
    if i >= len
    then crc
    else (
      let c = s.[i] in
      if c = '0' || c = '.'
      then find_first (i + 1)
      else (
        let rec feed c_state j =
          if j >= len
          then c_state
          else (
            let c2 = s.[j] in
            if c2 = '.' then feed c_state (j + 1) else feed (update_crc c_state c2) (j + 1))
        in
        feed crc i))
  in
  find_first 0
;;

type level =
  { price : string (** Canonical fixed-decimals rendering; used as the map key. *)
  ; price_wire : string
  (** Price exactly as received on the wire. Kraken's CRC32 is computed over wire strings
      (dots removed, leading zeros stripped, trailing zeros preserved), not over a
      re-formatted value; padding or rounding here changes the CRC and invalidates every
      check. *)
  ; size : string
  ; price_float : float
  ; size_float : float
  }

type orderbook =
  { symbol : string
  ; bids : level array
  ; asks : level array
  ; sequence : int64 option
  ; checksum : int32 option (** CRC32 checksum received from Kraken for validation. *)
  ; timestamp : float
  }

(** Returns the first [n] elements of a list. Returns all elements if the list has fewer
    than [n]. *)
let take n lst =
  let rec take_aux acc n = function
    | [] -> List.rev acc
    | h :: t when n > 0 -> take_aux (h :: acc) (n - 1) t
    | _ -> List.rev acc
  in
  take_aux [] n lst
;;

let to_decimal_str ?(trim_trailing = true) ?dec json =
  match json with
  | `String s -> s
  | `Float f ->
    let d =
      match dec with
      | Some d -> d
      | None -> 12
    in
    let s = Printf.sprintf "%.*f" d f in
    if (not (String.contains s '.')) || not trim_trailing
    then s
    else (
      let parts = String.split_on_char '.' s in
      match parts with
      | [ whole; frac ] ->
        if trim_trailing
        then (
          let len = String.length frac in
          let rec rtrim i =
            if i <= 0
            then ""
            else if frac.[i - 1] = '0'
            then rtrim (i - 1)
            else String.sub frac 0 i
          in
          let frac_clean = rtrim len in
          if String.length frac_clean = 0 then whole else whole ^ "." ^ frac_clean)
        else whole ^ "." ^ frac
      | _ -> s)
  | `Int i -> string_of_int i
  | `Intlit s -> s
  | _ -> "0"
;;

(** Parses price and quantity strings from JSON values for checksum input. *)
let parse_checksum_level price_json qty_json =
  let price_str = to_decimal_str ~trim_trailing:true price_json in
  let qty_str = to_decimal_str ~trim_trailing:true qty_json in
  price_str, qty_str
;;

(** CRC32 over the top 10 levels per side, computed from raw JSON values so original
    string precision is preserved. *)
let calculate_checksum_from_json symbol bids_json asks_json : int32 =
  let parse_checksum_levels json =
    match json with
    | `List entries ->
      List.filter_map
        (fun entry ->
          match entry with
          | `Assoc fields ->
            (match List.assoc_opt "price" fields, List.assoc_opt "qty" fields with
             | Some price_json, Some qty_json ->
               let price_str, qty_str = parse_checksum_level price_json qty_json in
               Some (price_str, qty_str)
             | _ -> None)
          | `List [ price_json; qty_json ] ->
            Some (parse_checksum_level price_json qty_json)
          | `List [ price_json; qty_json; _ ] ->
            Some (parse_checksum_level price_json qty_json)
          | _ -> None)
        entries
    | _ -> []
  in
  let bids_levels = parse_checksum_levels bids_json in
  let asks_levels = parse_checksum_levels asks_json in
  let is_effectively_zero qty_str =
    let rec has_non_zero s i =
      if i >= String.length s
      then false
      else if s.[i] <> '0' && s.[i] <> '.'
      then true
      else has_non_zero s (i + 1)
    in
    not (has_non_zero qty_str 0)
  in
  let valid_bids =
    List.filter (fun (_, qty_str) -> not (is_effectively_zero qty_str)) bids_levels
  in
  let valid_asks =
    List.filter (fun (_, qty_str) -> not (is_effectively_zero qty_str)) asks_levels
  in
  let sorted_bids =
    List.sort
      (fun (p1, _) (p2, _) -> Float.compare (float_of_string p2) (float_of_string p1))
      valid_bids
  in
  let sorted_asks =
    List.sort
      (fun (p1, _) (p2, _) -> Float.compare (float_of_string p1) (float_of_string p2))
      valid_asks
  in
  (* Top 10 levels per side; no padding per Kraken specification. *)
  let top_bids = take (min 10 (List.length sorted_bids)) sorted_bids in
  let top_asks = take (min 10 (List.length sorted_asks)) sorted_asks in
  Logging.debug_f
    ~section
    "Checksum input: symbol=%s bids=%d asks=%d | levels used: bids=%d asks=%d"
    symbol
    (List.length bids_levels)
    (List.length asks_levels)
    (List.length top_bids)
    (List.length top_asks);
  let crc = ref 0xFFFFFFFFl in
  List.iter
    (fun (price_str, qty_str) ->
      crc := add_normalized_to_crc !crc price_str;
      crc := add_normalized_to_crc !crc qty_str)
    top_asks;
  List.iter
    (fun (price_str, qty_str) ->
      crc := add_normalized_to_crc !crc price_str;
      crc := add_normalized_to_crc !crc qty_str)
    top_bids;
  let result = Int32.logxor !crc 0xFFFFFFFFl in
  Logging.debug_f ~section "Checksum CRC32: result=%ld (0x%08lx)" result result;
  result
;;

(** Lock-free ring buffer for orderbook snapshots. Aliases the shared implementation. *)
module RingBuffer = Concurrency.Ring_buffer.RingBuffer

module PriceMap = Map.Make (struct
    type t = string

    let compare = String.compare
  end)

(** Per-symbol mutable orderbook state, including bid/ask maps, ring buffer, and
    synchronization metadata. *)
type store =
  { buffer : orderbook RingBuffer.t
  ; bids : (string, level) Hashtbl.t
  ; asks : (string, level) Hashtbl.t
  ; ready : bool Atomic.t
  ; has_snapshot : bool Atomic.t
  (** True after an initial snapshot has been received. Updates are rejected until set. *)
  ; last_sequence : int64 option Atomic.t
  (** Last processed sequence number. Used for gap and rollback detection. *)
  ; last_update_ns : int64 Atomic.t
  (** Mtime_clock monotonic nanoseconds of the most recent data write. Atomic: written by
      the parse domain, read by trading domains. Monotonic: staleness is immune to
      wall-clock (NTP) steps. *)
  ; mutable checksum_tick : int
  (** Increments per book update. The checksum recompute (2 extra fold+sort+array passes)
      runs only every [checksum_every_n] ticks. *)
  }

(** (pair_decimals, lot_decimals) precision tuple from AssetPairs API. *)
type decimals = int * int

let stores = Ds.Cow_table.create ~shard_count:32 ()

(* Symbol -> (price_decimals, lot_decimals), learned once from /AssetPairs. Filled from a
   concurrent [Lwt_list.iter] over the API response while the orderbook and execution
   paths read it with no lock, so inserts raced lookups. Copy-on-write: reads stay
   lock-free and a partially-inserted batch is never observed mid-resize. *)
let decimals_tbl : (string, decimals) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:16 ()
;;

(** All subscribed symbols (configured + dynamic), preserved across disconnects and resets
    so dynamic subscriptions survive connection restart. *)
let all_subscribed_symbols : string list ref = ref []

let subscribed_mutex = Mutex.create ()

(** Lock-free copy of [all_subscribed_symbols] for the parse-domain staleness scan, which
    must not take [subscribed_mutex] on the frame path. Republished only when the symbol
    set changes (startup and dynamic subscriptions), not per frame. *)
let subscribed_snapshot : string array Atomic.t = Atomic.make [||]

let get_all_subscribed_symbols () =
  Mutex.lock subscribed_mutex;
  let syms = !all_subscribed_symbols in
  Mutex.unlock subscribed_mutex;
  syms
;;

let add_subscribed_symbols symbols =
  Mutex.lock subscribed_mutex;
  let new_syms =
    List.filter (fun s -> not (List.mem s !all_subscribed_symbols)) symbols
  in
  all_subscribed_symbols := !all_subscribed_symbols @ new_syms;
  let total = !all_subscribed_symbols in
  if new_syms <> [] then Atomic.set subscribed_snapshot (Array.of_list total);
  Mutex.unlock subscribed_mutex;
  total
;;

(* Frame parse/dispatch runs on the Parse_worker domain; the dispatch path must not touch
   Lwt primitives. Readiness is an Atomic flag polled by the startup waiter; sequence-gap
   resubscribes go through [pending_resubscribes], drained by an Lwt watcher on the main
   domain. *)
let resubscribe_symbol_ref : (string -> unit Lwt.t) option ref = ref None

(** Symbols awaiting a resubscribe after a sequence gap/rollback. Appended from the parse
    domain via CAS; drained by the Lwt watcher. *)
let pending_resubscribes : string list Atomic.t = Atomic.make []

let resubscribe_watcher_started = Atomic.make false

(* Checksum-triggered resubscribe cooldown state. Written only from the parse domain
   (single-threaded message processing), so no lock is required. *)
let resubscribe_cooldown : (string, float) Hashtbl.t = Hashtbl.create 16
let resubscribe_cooldown_s = Kraken_common_types.default_resubscribe_cooldown_s

let[@inline] request_resubscribe symbol =
  let rec loop () =
    let current = Atomic.get pending_resubscribes in
    if List.mem symbol current
    then ()
    else if Atomic.compare_and_set pending_resubscribes current (symbol :: current)
    then ()
    else loop ()
  in
  loop ()
;;

(** Checksum recompute interval, in updates per symbol. The rebuild costs 2 extra
    fold+sort+array passes per tick; once per 10 updates is sufficient for the exchange's
    drift window. *)
let checksum_every_n = 10

(** Retrieves price and quantity precision from the instruments feed cache. Returns None
    on failure. *)
let get_precision_from_instruments symbol =
  try Kraken_instruments_feed.get_precision_info symbol with
  | _ -> None
;;

let canonicalize_kraken_name s =
  let uppercase = String.uppercase_ascii s in
  let no_xbt =
    if String.length uppercase >= 4 && String.sub uppercase 0 4 = "XXBT"
    then "BTC" ^ String.sub uppercase 4 (String.length uppercase - 4)
    else if String.length uppercase >= 3 && String.sub uppercase 0 3 = "XBT"
    then "BTC" ^ String.sub uppercase 3 (String.length uppercase - 3)
    else if String.length uppercase >= 5 && String.sub uppercase 0 5 = "XXETH"
    then "ETH" ^ String.sub uppercase 5 (String.length uppercase - 5)
    else if String.length uppercase >= 4 && String.sub uppercase 0 4 = "XETH"
    then "ETH" ^ String.sub uppercase 4 (String.length uppercase - 4)
    else uppercase
  in
  if String.length no_xbt >= 4 && String.sub no_xbt (String.length no_xbt - 4) 4 = "ZUSD"
  then String.sub no_xbt 0 (String.length no_xbt - 4) ^ "USD"
  else if String.length no_xbt >= 4
          && String.sub no_xbt (String.length no_xbt - 4) 4 = "ZEUR"
  then String.sub no_xbt 0 (String.length no_xbt - 4) ^ "EUR"
  else no_xbt
;;

let calculate_checksum symbol bids asks : int32 =
  let pd, _ld =
    match get_precision_from_instruments symbol with
    | Some (p, q) -> p, q
    | None ->
      (try Ds.Cow_table.find decimals_tbl symbol with
       | Not_found -> 8, 8)
  in
  let crc = ref 0xFFFFFFFFl in
  (* Process top 10 asks (ascending price) *)
  let n_asks = min 10 (Array.length asks) in
  for i = 0 to n_asks - 1 do
    let lvl = asks.(i) in
    let s_p = to_decimal_str ~trim_trailing:false ~dec:pd (`String lvl.price_wire) in
    let s_q = to_decimal_str ~trim_trailing:false (`String lvl.size) in
    crc := add_normalized_to_crc !crc s_p;
    crc := add_normalized_to_crc !crc s_q
  done;
  (* Process top 10 bids (descending price) *)
  let n_bids = min 10 (Array.length bids) in
  for i = 0 to n_bids - 1 do
    let lvl = bids.(i) in
    let s_p = to_decimal_str ~trim_trailing:false ~dec:pd (`String lvl.price_wire) in
    let s_q = to_decimal_str ~trim_trailing:false (`String lvl.size) in
    crc := add_normalized_to_crc !crc s_p;
    crc := add_normalized_to_crc !crc s_q
  done;
  let result = Int32.logxor !crc 0xFFFFFFFFl in
  Logging.debug_f
    ~section
    "Checksum CRC32 for %s: result=%ld (0x%08lx)"
    symbol
    result
    result;
  result
;;

let ensure_store symbol =
  match Ds.Cow_table.find_opt stores symbol with
  | Some store -> store
  | None ->
    let store =
      { buffer = RingBuffer.create ring_buffer_size
      ; bids = Hashtbl.create 1024
      ; asks = Hashtbl.create 1024
      ; ready = Atomic.make false
      ; has_snapshot = Atomic.make false
      ; last_sequence = Atomic.make None
      ; last_update_ns = Atomic.make (Mtime_clock.now_ns ())
      ; checksum_tick = 0
      }
    in
    Ds.Cow_table.set stores symbol store;
    store
;;

let store_opt symbol = Ds.Cow_table.find_opt stores symbol

(** Per-symbol silence budget before a targeted resubscribe. Above [max_book_age] so the
    read path has already rejected the frame by then. *)
let book_stale_resubscribe_s = Kraken_common_types.default_book_stale_resubscribe_s

(* Staleness-triggered resubscribe cooldown, separate from the checksum one: a venue-side
   stall persists, so retrying every few seconds would churn unsubscribe/subscribe
   messages for hours. Parse-domain state, no lock. *)
let stale_resubscribe_cooldown : (string, float) Hashtbl.t = Hashtbl.create 8

let stale_resubscribe_cooldown_s =
  Kraken_common_types.default_book_stale_resubscribe_cooldown_s
;;

let staleness_scan_interval_ns =
  Int64.of_float (Kraken_common_types.default_book_staleness_scan_interval_s *. 1e9)
;;

(** Next permitted scan, monotonic ns. The scan is event-driven (every inbound frame calls
    [maybe_check_book_staleness]) but throttled here, so the O(subscribed symbols) pass
    runs at most once per [default_book_staleness_scan_interval_s] no matter the frame
    rate. *)
let next_staleness_scan_ns : int64 Atomic.t = Atomic.make 0L

(** Scans subscribed symbols and requests a resubscribe for any whose last book write is
    older than [book_stale_resubscribe_s]. Runs on the parse domain: [request_resubscribe]
    is a CAS on [pending_resubscribes], drained by the Lwt watcher, and
    [resubscribe_cooldown] is parse-domain state (the checksum path writes it from the
    same domain). A symbol that has not yet received a snapshot is left alone until the
    next full reconnect: [ensure_store] seeds [last_update_ns], so a fresh subscription
    never trips this immediately. *)
let check_book_staleness ~now_ns =
  Array.iter
    (fun symbol ->
      match store_opt symbol with
      | None -> ()
      | Some store ->
        let age_s =
          Int64.to_float (Int64.sub now_ns (Atomic.get store.last_update_ns)) /. 1e9
        in
        if age_s > book_stale_resubscribe_s
        then (
          let now = Unix.gettimeofday () in
          let last =
            match Hashtbl.find_opt stale_resubscribe_cooldown symbol with
            | Some t -> t
            | None -> 0.0
          in
          if now -. last >= stale_resubscribe_cooldown_s
          then (
            Hashtbl.replace stale_resubscribe_cooldown symbol now;
            Logging.warn_f
              ~section
              "Orderbook for %s silent for %.1fs (last frame age exceeds %.1fs) - \
               requesting resubscribe"
              symbol
              age_s
              book_stale_resubscribe_s;
            request_resubscribe symbol)))
    (Atomic.get subscribed_snapshot)
;;

let[@inline] maybe_check_book_staleness () =
  let now_ns = Mtime_clock.now_ns () in
  let due = Atomic.get next_staleness_scan_ns in
  if Int64.compare now_ns due >= 0
     && Atomic.compare_and_set
          next_staleness_scan_ns
          due
          (Int64.add now_ns staleness_scan_interval_ns)
  then check_book_staleness ~now_ns
;;

let notify_ready ~symbol store =
  if not (Atomic.get store.ready)
  then
    (* Atomic flag only: safe from the Parse_worker domain; the startup waiter polls it. *)
    Atomic.set store.ready true;
  Concurrency.Exchange_wakeup.signal ~symbol
;;

let is_effectively_zero size =
  let rec has_non_zero s i =
    if i >= String.length s
    then false
    else if s.[i] <> '0' && s.[i] <> '.' && s.[i] <> '-'
    then true
    else has_non_zero s (i + 1)
  in
  not (has_non_zero size 0)
;;

let int64_of_json json =
  match json with
  | `Int i -> Some (Int64.of_int i)
  | `Intlit s ->
    (try Some (Int64.of_string s) with
     | _ -> None)
  | `Float f ->
    (try Some (Int64.of_float f) with
     | _ -> None)
  | `String s ->
    (try Some (Int64.of_string s) with
     | _ -> None)
  | _ -> None
;;

let int32_of_json json =
  match json with
  | `Int i -> Some (Int32.of_int i)
  | `Intlit s ->
    (try Some (Int32.of_string s) with
     | _ -> None)
  | `Float f ->
    (try Some (Int32.of_float f) with
     | _ -> None)
  | `String s ->
    (try Some (Int32.of_string s) with
     | _ -> None)
  | _ -> None
;;

(** True when the token in [i, j) is a JSON float (contains a fraction or
    exponent marker), matching Yojson's lexer rule that any [. e E] token is a
    [Float]; otherwise the token is an integer ([Int] or [Intlit]). *)
let span_contains_float_marker s i j =
  let rec go k = k < j && (s.[k] = '.' || s.[k] = 'e' || s.[k] = 'E' || go (k + 1)) in
  go i
;;

(** Span analogues of [int64_of_json]/[int32_of_json]: reproduce the DOM classification
    from the raw token, including the string case and the float-vs-integer split. Exactly
    one [String.sub]/[string_of_span] per scalar, versus two variant nodes plus the token
    string under the DOM. *)
let int64_of_span s i j =
  if i >= j
  then None
  else if s.[i] = '"'
  then (
    try Some (Int64.of_string (Json_scan.string_of_span s i j)) with
    | _ -> None)
  else if span_contains_float_marker s i j
  then (
    try Some (Int64.of_float (float_of_string (String.sub s i (j - i)))) with
    | _ -> None)
  else (
    try Some (Int64.of_string (String.sub s i (j - i))) with
    | _ -> None)
;;

let int32_of_span s i j =
  if i >= j
  then None
  else if s.[i] = '"'
  then (
    try Some (Int32.of_string (Json_scan.string_of_span s i j)) with
    | _ -> None)
  else if span_contains_float_marker s i j
  then (
    try Some (Int32.of_float (float_of_string (String.sub s i (j - i)))) with
    | _ -> None)
  else (
    let token = String.sub s i (j - i) in
    (* Mirror the DOM split: a native-int token is [Int i] and goes through
       [Int32.of_int], which wraps modulo 2^32. Only beyond native int does Yojson emit
       [Intlit s], whose [Int32.of_string] raises past 2^31 and is caught to [None]. Real
       Kraken checksums (e.g. 3310070434) fall in the wrap case, so this must not raise. *)
    match int_of_string_opt token with
    | Some n -> Some (Int32.of_int n)
    | None ->
      (try Some (Int32.of_string token) with
       | _ -> None))
;;

(** Span analogue of [to_decimal_str ~trim_trailing:false] (the hot-path call shape used
    by the checksum inputs), with bit-identical output:
    - strings pass through verbatim (unescaped, as Yojson's lexer yields);
    - float tokens re-render via [float_of_string] on the exact substring, then
      [sprintf "%.*f"], so the rounded decimal string matches the DOM bit for bit even at
      last-ulp boundaries ([Json_scan.float_of_span] does not);
    - integer tokens are re-normalized through [int_of_string_opt] (["-0"] -> ["0"],
      matching [Int 0]); a token beyond OCaml's native int overflows to [None] and is
      passed through verbatim, exactly the [Intlit] case. The single slice alloc is the
      rendered price/qty payload itself. *)
let decimal_str_of_span ?dec s i j =
  if i >= j
  then "0"
  else if s.[i] = '"'
  then Json_scan.string_of_span s i j
  else if span_contains_float_marker s i j
  then (
    let d =
      match dec with
      | Some d -> d
      | None -> 12
    in
    Printf.sprintf "%.*f" d (float_of_string (String.sub s i (j - i))))
  else (
    let token = String.sub s i (j - i) in
    match int_of_string_opt token with
    | Some n -> string_of_int n
    | None -> token)
;;

let parse_level symbol price_json size_json =
  let pd, ld =
    match get_precision_from_instruments symbol with
    | Some (price_prec, qty_prec) -> price_prec, qty_prec
    | None ->
      (try Ds.Cow_table.find decimals_tbl symbol with
       | Not_found -> 8, 8)
  in
  (* No trailing-zero trimming: checksum input must be the exchange's fixed-decimal
     representation. The live v2 feed sends numbers (not the documented strings), so
     numeric fields are re-rendered at full pair/lot precision (qty 5.1e-05 at
     lot_decimals=8 -> "0.00005100", normalized "5100"); trimming would yield "51" and
     invalidate every checksum. String inputs pass through verbatim. *)
  let price_str_raw = to_decimal_str ~trim_trailing:false ~dec:pd price_json in
  let qty_str = to_decimal_str ~trim_trailing:false ~dec:ld size_json in
  let price_float =
    try float_of_string price_str_raw with
    | _ -> 0.0
  in
  let qty_float =
    try float_of_string qty_str with
    | _ -> 0.0
  in
  let price_str = Printf.sprintf "%.*f" pd price_float in
  Some
    { price = price_str
    ; price_wire = price_str_raw
    ; size = qty_str
    ; price_float
    ; size_float = qty_float
    }
;;

(** Parses JSON levels and applies them directly to the store's Hashtbl to avoid
    intermediate list allocations. *)
let parse_and_apply_levels symbol tbl json =
  match json with
  | `List entries ->
    List.iter
      (fun entry ->
        match entry with
        (* Object format: {"price": ..., "qty": ...} *)
        | `Assoc fields ->
          (match List.assoc_opt "price" fields, List.assoc_opt "qty" fields with
           | Some price_json, Some qty_json ->
             (match parse_level symbol price_json qty_json with
              | Some lvl ->
                if is_effectively_zero lvl.size
                then Hashtbl.remove tbl lvl.price
                else Hashtbl.replace tbl lvl.price lvl
              | None -> ())
           | _ -> ())
        (* Array format: [price, qty] or [price, qty, timestamp] *)
        | `List [ price_json; size_json ] | `List [ price_json; size_json; _ ] ->
          (match parse_level symbol price_json size_json with
           | Some lvl ->
             if is_effectively_zero lvl.size
             then Hashtbl.remove tbl lvl.price
             else Hashtbl.replace tbl lvl.price lvl
           | None -> ())
        | _ -> ())
      entries
  | _ -> ()
;;

(** Price/qty decimal precision for [symbol]. Resolved once per frame: doing it per level
    ran the instrument lookup twice for every level in the book. *)
let resolve_precision symbol =
  match get_precision_from_instruments symbol with
  | Some (price_prec, qty_prec) -> price_prec, qty_prec
  | None ->
    (try Ds.Cow_table.find decimals_tbl symbol with
     | Not_found -> 8, 8)
;;

(** Span analogue of [parse_level]: renders price/qty from their value spans instead of
    JSON values. Same precision and fixed-decimal re-render, so [price_wire]/[size] (the
    checksum inputs) are bit-identical to the DOM path. *)
let parse_level_from_span ~pd ~ld s p_lo p_hi q_lo q_hi =
  let price_str_raw = decimal_str_of_span ~dec:pd s p_lo p_hi in
  let qty_str = decimal_str_of_span ~dec:ld s q_lo q_hi in
  let price_float =
    try float_of_string price_str_raw with
    | _ -> 0.0
  in
  let qty_float =
    try float_of_string qty_str with
    | _ -> 0.0
  in
  let price_str = Printf.sprintf "%.*f" pd price_float in
  { price = price_str
  ; price_wire = price_str_raw
  ; size = qty_str
  ; price_float
  ; size_float = qty_float
  }
;;

(** Mirror of the DOM level-array patterns `[price; qty]` and `[price; qty; timestamp]`:
    returns the price/qty element spans only when the level array holds exactly 2 or 3
    elements (fewer or more are skipped, as the DOM pattern match does). Local-returning
    so the span tuples stay on the caller's stack frame. *)
let level_price_qty_spans s i j = exclave_
  let lo, hi = Json_scan.array_interior s i j in
  let p_lo = Json_scan.skip_ws s lo hi in
  if p_lo >= hi
  then None
  else (
    let p_hi = Json_scan.skip_value s p_lo hi in
    let after_p = Json_scan.skip_ws s p_hi hi in
    if after_p >= hi || s.[after_p] <> ','
    then None
    else (
      let q_lo = Json_scan.skip_ws s (after_p + 1) hi in
      if q_lo >= hi
      then None
      else (
        let q_hi = Json_scan.skip_value s q_lo hi in
        let after_q = Json_scan.skip_ws s q_hi hi in
        if after_q >= hi
        then Some ((p_lo, p_hi), (q_lo, q_hi))
        else if s.[after_q] <> ','
        then None
        else (
          let t_lo = Json_scan.skip_ws s (after_q + 1) hi in
          if t_lo >= hi
          then Some ((p_lo, p_hi), (q_lo, q_hi))
          else (
            let t_hi = Json_scan.skip_value s t_lo hi in
            let after_t = Json_scan.skip_ws s t_hi hi in
            if after_t >= hi then Some ((p_lo, p_hi), (q_lo, q_hi)) else None)))))
[@@zero_alloc]
;;

(** Span analogue of [parse_and_apply_levels]: applies a level array (object or
    scalar-pair form) straight into the store's Hashtbl without building a DOM. Non-array
    values (and malformed levels) are ignored exactly as the DOM path ignores non-`List`
    inputs and non-matching entries. *)
let apply_levels_from_span symbol s tbl i j =
  if i < j && s.[i] = '['
  then (
    let pd, ld = resolve_precision symbol in
    let lo, hi = Json_scan.array_interior s i j in
    Json_scan.array_fold s lo hi () (fun () e0 e1 ->
      if e0 < e1 && s.[e0] = '{'
      then (
        (* Object format: {"price": ..., "qty": ...} *)
        let olo, ohi = Json_scan.object_interior s e0 e1 in
        match
          Json_scan.find_field s olo ohi "price", Json_scan.find_field s olo ohi "qty"
        with
        | Some (p_lo, p_hi), Some (q_lo, q_hi) ->
          let lvl = parse_level_from_span ~pd ~ld s p_lo p_hi q_lo q_hi in
          if is_effectively_zero lvl.size
          then Hashtbl.remove tbl lvl.price
          else Hashtbl.replace tbl lvl.price lvl
        | _ -> ())
      else if e0 < e1 && s.[e0] = '['
      then (
        (* Array format: [price, qty] or [price, qty, timestamp] *)
        match level_price_qty_spans s e0 e1 with
        | Some ((p_lo, p_hi), (q_lo, q_hi)) ->
          let lvl = parse_level_from_span ~pd ~ld s p_lo p_hi q_lo q_hi in
          if is_effectively_zero lvl.size
          then Hashtbl.remove tbl lvl.price
          else Hashtbl.replace tbl lvl.price lvl
        | None -> ())
      else ()))
  else ()
;;

let empty_level =
  { price = ""; price_wire = ""; size = ""; price_float = 0.0; size_float = 0.0 }
;;

(** Converts a Hashtbl to a sorted level array truncated to [depth] entries. [sort_desc]
    controls descending (bids) vs ascending (asks) order. Inserts into a fixed [depth]
    array in one pass, so each call avoids the list copy and sort. *)
let levels_to_array ?(sort_desc = false) tbl depth =
  if depth <= 0
  then [||]
  else (
    let out = Array.make depth empty_level in
    let len = ref 0 in
    let before a b =
      if sort_desc
      then Float.compare b.price_float a.price_float < 0
      else Float.compare a.price_float b.price_float < 0
    in
    Hashtbl.iter
      (fun _ (lvl : level) ->
        if !len < depth
        then (
          let i = ref !len in
          while !i > 0 && before lvl out.(!i - 1) do
            out.(!i) <- out.(!i - 1);
            decr i
          done;
          out.(!i) <- lvl;
          incr len)
        else if before lvl out.(depth - 1)
        then (
          let i = ref (depth - 1) in
          while !i > 0 && before lvl out.(!i - 1) do
            out.(!i) <- out.(!i - 1);
            decr i
          done;
          out.(!i) <- lvl))
      tbl;
    if !len = depth then out else Array.sub out 0 !len)
;;

(** Rebuilds a Hashtbl containing only the top [max_levels] entries. Used to bound map
    size. *)
let truncate_hashtbl tbl sort_desc max_levels =
  let levels_array = levels_to_array ~sort_desc tbl max_levels in
  Hashtbl.clear tbl;
  Array.iter (fun lvl -> Hashtbl.replace tbl lvl.price lvl) levels_array
;;

(** Constructs an [orderbook] record from the current store state, the parsed entry
    sequence, and the wire checksum. The caller extracts the scalars (DOM member access or
    span scan) so this is shared by both paths. *)
let make_orderbook store symbol ~sequence ~checksum =
  let bids = levels_to_array ~sort_desc:true store.bids orderbook_depth in
  let asks = levels_to_array ~sort_desc:false store.asks orderbook_depth in
  { symbol; bids; asks; sequence; checksum; timestamp = Unix.time () }
;;

(** Fetch price and lot decimal precision for the given symbols. Skips the AssetPairs REST
    call if all symbols already have precision data from the instruments feed. *)
let fetch_decimals symbols =
  let all_have_instruments_data =
    List.for_all
      (fun symbol ->
        match Kraken_instruments_feed.get_precision_info symbol with
        | Some _ -> true
        | None -> false)
      symbols
  in
  if all_have_instruments_data
  then (
    Logging.debug_f
      ~section
      "All symbols have instruments precision data, skipping AssetPairs API call";
    Lwt.return ())
  else (
    Logging.debug_f
      ~section
      "Some symbols missing instruments precision data, fetching from AssetPairs API";
    let uri = Uri.of_string "https://api.kraken.com/0/public/AssetPairs" in
    Cohttp_lwt_unix.Client.get uri
    >>= fun (_resp, body) ->
    Cohttp_lwt.Body.to_string body
    >>= fun body_str ->
    try
      let json = Yojson.Safe.from_string body_str in
      let open Yojson.Safe.Util in
      match member "error" json with
      | `List [] ->
        let result = member "result" json in
        let pairs = to_assoc result in
        List.iter
          (fun (_pair_name, pair_json) ->
            let altname = to_string_option (member "altname" pair_json) in
            let wsname = to_string_option (member "wsname" pair_json) in
            let pd = to_int (member "pair_decimals" pair_json) in
            let ld = to_int (member "lot_decimals" pair_json) in
            List.iter
              (fun sym ->
                let norm = sym in
                let no_slash = String.concat "" (String.split_on_char '/' sym) in
                let is_ws_match =
                  match wsname with
                  | Some n -> canonicalize_kraken_name n = norm || n = norm
                  | None -> false
                in
                let is_alt_match =
                  match altname with
                  | Some n -> canonicalize_kraken_name n = no_slash || n = no_slash
                  | None -> false
                in
                if is_ws_match || is_alt_match
                then Ds.Cow_table.set decimals_tbl sym (pd, ld))
              symbols)
          pairs;
        Lwt.return ()
      | _ -> Lwt.fail_with "Error fetching asset pairs"
    with
    | exn ->
      Logging.warn_f ~section "Failed to fetch decimals: %s" (Printexc.to_string exn);
      Lwt.return ())
;;

let notified_symbols_reusable : (string, store) Hashtbl.t = Hashtbl.create 16

(** Shared per-entry book processing for the DOM and span paths. Callers extract the entry
    scalars (symbol, sequence, checksum) their own way and hand the level application in
    as [apply_levels]; everything from sequence validation onward is path-independent:
    state mutation, truncation, checksum validation, ring write, readiness, heartbeat.
    [reset] selects snapshot (full replacement) vs incremental update semantics. *)
let process_book_entry
  ~reset
  ~symbol
  ~sequence
  ~checksum
  ~apply_levels
  on_heartbeat
  notified_symbols
  =
  try
    let store = ensure_store symbol in
    if reset
    then (
      (* Snapshot: clear existing state and reinitialize from this message. *)
      Hashtbl.clear store.bids;
      Hashtbl.clear store.asks;
      Atomic.set store.has_snapshot true;
      Atomic.set store.last_sequence sequence;
      Logging.debug_f
        ~section
        "Received snapshot for %s (sequence=%s), ready for updates"
        symbol
        (match sequence with
         | Some s -> Int64.to_string s
         | None -> "none"))
    else (
      (* Incremental update: discard if no snapshot has been received yet. *)
      if not (Atomic.get store.has_snapshot)
      then (
        Logging.debug_f
          ~section
          "Ignoring update for %s: waiting for snapshot after reconnect"
          symbol;
        raise Exit);
      (* Validate monotonic sequence ordering. Rollbacks and gaps trigger full resync. *)
      let last_seq_opt = Atomic.get store.last_sequence in
      match sequence, last_seq_opt with
      | Some curr_seq, Some last_seq when Int64.compare curr_seq last_seq <= 0 ->
        Logging.info_f
          ~section
          "Sequence rollback for %s: current=%Ld last=%Ld, marking out-of-sync"
          symbol
          curr_seq
          last_seq;
        Hashtbl.clear store.bids;
        Hashtbl.clear store.asks;
        RingBuffer.clear store.buffer;
        Atomic.set store.has_snapshot false;
        Atomic.set store.last_sequence None;
        (* domain-safe trigger - the Lwt watcher drains this. *)
        request_resubscribe symbol;
        raise Exit
      | Some curr_seq, Some last_seq
        when Int64.compare curr_seq (Int64.add last_seq 1L) > 0 ->
        let gap = Int64.sub curr_seq last_seq in
        Logging.info_f
          ~section
          "Sequence gap for %s: current=%Ld last=%Ld (gap=%Ld), marking out-of-sync"
          symbol
          curr_seq
          last_seq
          gap;
        Hashtbl.clear store.bids;
        Hashtbl.clear store.asks;
        RingBuffer.clear store.buffer;
        Atomic.set store.has_snapshot false;
        Atomic.set store.last_sequence None;
        (* domain-safe trigger - the Lwt watcher drains this. *)
        request_resubscribe symbol;
        raise Exit
      | _ -> ());
    apply_levels store;
    Atomic.set store.last_update_ns (Mtime_clock.now_ns ());
    (* Kraken v2 book contract: levels that fall out of the subscribed scope never receive
       a qty:0 removal. Retaining entries beyond [orderbook_depth] accumulates stale
       levels that re-enter the computed top-10 during removal cascades and desync
       checksum validation. Truncate to the subscribed depth after every message. *)
    if Hashtbl.length store.bids > orderbook_depth
    then truncate_hashtbl store.bids true orderbook_depth;
    if Hashtbl.length store.asks > orderbook_depth
    then truncate_hashtbl store.asks false orderbook_depth;
    let orderbook = make_orderbook store symbol ~sequence ~checksum in
    (* CRC32 from current state over the top 10 levels per side. If [orderbook_depth] <
       10, validation is bypassed (the map lacks the requisite levels). The recompute is
       throttled to every [checksum_every_n] updates; the book is still built and written
       per tick, only the redundant CRC pass is slowed. *)
    store.checksum_tick <- store.checksum_tick + 1;
    let checksum_valid =
      if orderbook_depth >= 10 && store.checksum_tick mod checksum_every_n = 0
      then (
        (* Reuse the arrays [make_orderbook] already built: same elements, same order, so
           the checksum input is identical to re-deriving them, without two more full
           fold+sort passes per checksum tick. Clamped because a thin book yields fewer
           than ten levels, where [levels_to_array] also returned a short array. *)
        let top10 a = Array.sub a 0 (min 10 (Array.length a)) in
        let calculated_checksum =
          calculate_checksum symbol (top10 orderbook.bids) (top10 orderbook.asks)
        in
        match orderbook.checksum with
        | Some received_checksum ->
          if Int32.compare calculated_checksum received_checksum <> 0
          then (
            (* Cooldown: a persistently failing validator must degrade to periodic heals,
               not hot-loop unsub/resub. Touched only from the parse domain; no locking
               needed. *)
            let now = Unix.gettimeofday () in
            let last =
              match Hashtbl.find_opt resubscribe_cooldown symbol with
              | Some t -> t
              | None -> 0.0
            in
            Logging.warn_f
              ~section
              "Checksum mismatch for %s: received=%ld (0x%08lx) calculated=%ld (0x%08lx) \
               - book desynced, requesting resubscribe"
              symbol
              received_checksum
              received_checksum
              calculated_checksum
              calculated_checksum;
            Hashtbl.clear store.bids;
            Hashtbl.clear store.asks;
            RingBuffer.clear store.buffer;
            Atomic.set store.has_snapshot false;
            Atomic.set store.last_sequence None;
            if now -. last >= resubscribe_cooldown_s
            then (
              Hashtbl.replace resubscribe_cooldown symbol now;
              request_resubscribe symbol)
            else
              Logging.debug_f
                ~section
                "Resubscribe for %s suppressed by cooldown (%.1fs)"
                symbol
                (resubscribe_cooldown_s -. (now -. last));
            raise Exit)
          else true
        | None -> true)
      else true
    in
    if checksum_valid
    then (
      RingBuffer.write store.buffer orderbook;
      Hashtbl.replace notified_symbols symbol store;
      Atomic.set store.last_sequence sequence);
    on_heartbeat ()
  with
  | Exit ->
    () (* Control flow: entry skipped due to missing snapshot or sequence error. *)
  | exn ->
    Logging.warn_f
      ~section
      "Failed to process orderbook entry: %s"
      (Printexc.to_string exn)
;;

(** Process a single orderbook WebSocket message via the DOM. Kept as the reference path:
    state parity with the span version is enforced by [test_kraken_span_orderbook].
    [reset] selects snapshot vs update semantics. Returns [Some ()] on successful parse,
    [None] on failure. *)
let process_orderbook_message ~reset json on_heartbeat =
  let open Yojson.Safe.Util in
  try
    let data = member "data" json |> to_list in
    Hashtbl.clear notified_symbols_reusable;
    let notified_symbols = notified_symbols_reusable in
    List.iter
      (fun entry ->
        try
          let symbol = member "symbol" entry |> to_string in
          let sequence = int64_of_json (member "sequence" entry) in
          (* Skip checksum extraction when depth < 10: validation is bypassed anyway, and
             the DOM field allocates Int32 boxes per frame. *)
          let checksum =
            if orderbook_depth >= 10
            then int32_of_json (member "checksum" entry)
            else None
          in
          let bids_json = member "bids" entry in
          let asks_json = member "asks" entry in
          process_book_entry
            ~reset
            ~symbol
            ~sequence
            ~checksum
            ~apply_levels:(fun store ->
              parse_and_apply_levels symbol store.bids bids_json;
              parse_and_apply_levels symbol store.asks asks_json)
            on_heartbeat
            notified_symbols
        with
        | Exit ->
          () (* Control flow: entry skipped due to missing snapshot or sequence error. *)
        | exn ->
          Logging.warn_f
            ~section
            "Failed to process orderbook entry: %s"
            (Printexc.to_string exn))
      data;
    (* Broadcast readiness and signal exchange wakeup for each symbol that received a
       valid write. *)
    Hashtbl.iter (fun symbol store -> notify_ready ~symbol store) notified_symbols;
    Some ()
  with
  | exn ->
    Logging.warn_f
      ~section
      "Failed to parse orderbook message: %s"
      (Printexc.to_string exn);
    None
;;

(** Process a single orderbook WebSocket message via the allocation-light scan. Same book
    semantics as [process_orderbook_message]; enforceable state parity is verified by
    [test_kraken_span_orderbook]. Each data entry's scalars are located as spans and the
    levels applied without a DOM. Returns [Some ()] on successful parse, [None] on
    failure. *)
let process_orderbook_message_span ~reset message on_heartbeat =
  try
    let dlen = String.length message in
    match Json_scan.find_field message 1 (max 0 (dlen - 1)) "data" with
    | Some (di, dj) when di < dj && message.[di] = '[' ->
      let ilo, ihi = Json_scan.array_interior message di dj in
      Hashtbl.clear notified_symbols_reusable;
      let notified_symbols = notified_symbols_reusable in
      Json_scan.array_fold message ilo ihi () (fun () e0 e1 ->
        if e0 < e1 && message.[e0] = '{'
        then (
          try
            let olo, ohi = Json_scan.object_interior message e0 e1 in
            let symbol =
              match Json_scan.find_field message olo ohi "symbol" with
              | Some (si, sj) when Json_scan.value_is_string message si ->
                Json_scan.string_of_span message si sj
              | _ -> raise Exit
            in
            let sequence =
              match Json_scan.find_field message olo ohi "sequence" with
              | Some (si, sj) -> int64_of_span message si sj
              | None -> None
            in
            let checksum =
              if orderbook_depth >= 10
              then (
                match Json_scan.find_field message olo ohi "checksum" with
                | Some (si, sj) -> int32_of_span message si sj
                | None -> None)
              else None
            in
            let bids_span = Json_scan.find_field message olo ohi "bids" in
            let asks_span = Json_scan.find_field message olo ohi "asks" in
            process_book_entry
              ~reset
              ~symbol
              ~sequence
              ~checksum
              ~apply_levels:(fun store ->
                (match bids_span with
                 | Some (b0, b1) -> apply_levels_from_span symbol message store.bids b0 b1
                 | None -> ());
                match asks_span with
                | Some (a0, a1) -> apply_levels_from_span symbol message store.asks a0 a1
                | None -> ())
              on_heartbeat
              notified_symbols
          with
          | Exit -> () (* Control flow: entry skipped or state reset. *)
          | exn ->
            Logging.warn_f
              ~section
              "Failed to process orderbook entry: %s"
              (Printexc.to_string exn))
        else ());
      (* Broadcast readiness and signal exchange wakeup for each symbol that received a
         valid write. *)
      Hashtbl.iter (fun symbol store -> notify_ready ~symbol store) notified_symbols;
      Some ()
    | _ -> None
  with
  | exn ->
    Logging.warn_f
      ~section
      "Failed to parse orderbook message: %s"
      (Printexc.to_string exn);
    None
;;

let[@inline always] get_latest_orderbook symbol =
  match store_opt symbol with
  | Some store -> RingBuffer.read_latest store.buffer
  | None -> None
;;

(** Max age of a ring-buffer frame before it is considered stale and rejected. Without
    this guard a desynced/stalled feed serves its last frame forever, making both the
    dashboard and the sizing loop act on a frozen price. *)
let max_book_age = Kraken_common_types.default_max_book_age_s

let max_book_age_ns = Int64.of_float (max_book_age *. 1e9)

(* Monotonic clock: immune to wall-clock (NTP) steps. *)
let[@inline always] book_age_ns store =
  Int64.sub (Mtime_clock.now_ns ()) (Atomic.get store.last_update_ns)
;;

let[@inline always] fresh_frame store =
  match RingBuffer.read_latest store.buffer with
  | Some ({ bids; asks; _ } as ob)
    when Array.length bids > 0
         && Array.length asks > 0
         && Int64.compare (book_age_ns store) max_book_age_ns <= 0 -> Some ob
  | _ -> None
;;

let[@inline always] get_best_bid_ask symbol =
  match store_opt symbol with
  | Some store ->
    (match fresh_frame store with
     | Some { bids; asks; _ } ->
       let bid = bids.(0) in
       let ask = asks.(0) in
       Some (bid.price_float, bid.size_float, ask.price_float, ask.size_float)
     | None -> None)
  | None -> None
;;

let[@inline always] get_best_bid_ask_into symbol (buf : float array) =
  match store_opt symbol with
  | Some store ->
    (match fresh_frame store with
     | Some { bids; asks; _ } ->
       let bid = bids.(0) in
       let ask = asks.(0) in
       buf.(0) <- bid.price_float;
       buf.(1) <- bid.size_float;
       buf.(2) <- ask.price_float;
       buf.(3) <- ask.size_float;
       true
     | None -> false)
  | None -> false
;;

let[@inline always] get_best_bid_ask_fast symbol =
  let store = ensure_store symbol in
  fun () ->
    match fresh_frame store with
    | Some { bids; asks; _ } ->
      let bid = bids.(0) in
      let ask = asks.(0) in
      Some (bid.price_float, bid.size_float, ask.price_float, ask.size_float)
    | None -> None
;;

(** Read all orderbook snapshots written since [last_pos]. Returns an empty list if the
    symbol is unknown. *)
let[@inline always] read_orderbook_events symbol last_pos =
  match store_opt symbol with
  | Some store -> RingBuffer.read_since store.buffer last_pos
  | None -> []
;;

(** Iterate over orderbook snapshots since [last_pos] without allocating an intermediate
    list. Returns the new read position. *)
let[@inline always] iter_orderbook_events symbol last_pos f =
  match store_opt symbol with
  | Some store -> RingBuffer.iter_since store.buffer last_pos f
  | None -> last_pos
;;

(** Returns the current ring buffer write position for the given symbol. Returns 0 if
    unknown. *)
let[@inline always] get_current_position symbol =
  match store_opt symbol with
  | Some store -> RingBuffer.get_position store.buffer
  | None -> 0
;;

let[@inline always] get_current_position_fast symbol =
  let store = ensure_store symbol in
  fun () -> RingBuffer.get_position store.buffer
;;

let get_top_levels ?(depth = orderbook_depth) symbol =
  match get_latest_orderbook symbol with
  | None -> [||], [||]
  | Some ob ->
    let trim arr =
      let count = min depth (Array.length arr) in
      Array.init count (fun idx -> arr.(idx))
    in
    trim ob.bids, trim ob.asks
;;

let has_orderbook_data symbol =
  match store_opt symbol with
  | Some store when Atomic.get store.ready ->
    Option.is_some (RingBuffer.read_latest store.buffer)
  | _ -> false
;;

(** Resets all per-symbol stores: clears bid/ask maps, replaces ring buffers, and unsets
    readiness flags. Must run on the domain that owns the stores: the parse domain when
    its worker is live, otherwise the sole caller. *)
let clear_stores_now () =
  Ds.Cow_table.iter
    (fun symbol store ->
      Logging.debug_f ~section "Clearing orderbook store for %s" symbol;
      Hashtbl.clear store.bids;
      Hashtbl.clear store.asks;
      RingBuffer.clear store.buffer;
      Atomic.set store.ready false;
      Atomic.set store.has_snapshot false;
      Atomic.set store.last_sequence None;
      Atomic.set store.last_update_ns (Mtime_clock.now_ns ()))
    stores
;;

(* Reset coordination. Reconnect and the supervisor run on the Lwt domain, but the parse
   domain owns the store maps; clearing them from Lwt was a data race with in-flight
   deltas. A cross-domain caller only records a generation here, and the parse domain
   applies the clear at the top of the next frame, before that frame is applied. The
   initial connection has no worker yet, so the caller still clears inline. *)
let reset_requested = Atomic.make 0
let reset_applied = Atomic.make 0

let clear_all_stores () =
  ignore (Atomic.fetch_and_add reset_requested 1);
  if not (Concurrency.Parse_worker.worker_running "kraken")
  then (
    clear_stores_now ();
    Atomic.set reset_applied (Atomic.get reset_requested))
;;

(** Apply a requested store reset on the owning domain. Called before the first store
    write of a frame, so the reset always precedes the frame that follows it. *)
let apply_pending_store_reset () =
  let requested = Atomic.get reset_requested in
  if requested <> Atomic.get reset_applied
  then (
    clear_stores_now ();
    Atomic.set reset_applied requested)
;;

(** Removes stores inactive for over 30 minutes and trims oversized price maps to
    [max_price_levels]. Prevents unbounded memory growth from abandoned subscriptions or
    accumulated levels. *)
let prune_stale_data () =
  let now_ns = Mtime_clock.now_ns () in
  let stale_threshold_ns = Int64.of_float (30.0 *. 60.0 *. 1e9) in
  let max_price_levels = 100 in
  let stores_to_remove = ref [] in
  let trimmed_stores = ref [] in
  let total_stores_before = Ds.Cow_table.length stores in
  Ds.Cow_table.iter
    (fun symbol store ->
      let age = Int64.sub now_ns (Atomic.get store.last_update_ns) in
      if Int64.compare age stale_threshold_ns > 0
      then (
        (* Never prune a store whose symbol is still subscribed: the exchange-side
           subscription survives the prune, stranding the symbol snapshot-less; the health
           monitor then re-subscribes every 15s and Kraken answers "Already subscribed" in
           a loop. Store count stays bounded by the subscribed symbol list. *)
        let still_subscribed =
          Mutex.lock subscribed_mutex;
          let sub = List.mem symbol !all_subscribed_symbols in
          Mutex.unlock subscribed_mutex;
          sub
        in
        if still_subscribed then () else stores_to_remove := symbol :: !stores_to_remove)
      else (
        let bids_count = Hashtbl.length store.bids in
        let asks_count = Hashtbl.length store.asks in
        let trimmed = ref false in
        if bids_count > max_price_levels
        then (
          truncate_hashtbl store.bids true max_price_levels;
          trimmed := true);
        if asks_count > max_price_levels
        then (
          truncate_hashtbl store.asks false max_price_levels;
          trimmed := true);
        if !trimmed then trimmed_stores := symbol :: !trimmed_stores))
    stores;
  List.iter
    (fun symbol ->
      Ds.Cow_table.remove stores symbol;
      Logging.debug_f ~section "Removed stale orderbook store for %s (age > 30min)" symbol)
    !stores_to_remove;
  if !trimmed_stores <> []
  then
    Logging.debug_f
      ~section
      "Trimmed price levels for %d active stores: %s"
      (List.length !trimmed_stores)
      (String.concat ", " !trimmed_stores);
  let stores_removed = List.length !stores_to_remove in
  let stores_trimmed = List.length !trimmed_stores in
  let total_stores_after = Ds.Cow_table.length stores in
  if stores_removed > 0 || stores_trimmed > 0
  then
    Logging.info_f
      ~section
      "Orderbook cleanup: removed %d stale stores, trimmed %d active stores (%d -> %d \
       total stores)"
      stores_removed
      stores_trimmed
      total_stores_before
      total_stores_after
;;

(** Asynchronously triggers orderbook pruning. [reason] is logged for diagnostics. *)
let trigger_orderbook_cleanup ~reason () =
  Lwt.async (fun () ->
    Logging.debug_f ~section "Triggering orderbook cleanup (reason=%s)" reason;
    prune_stale_data ();
    Lwt.return_unit)
;;

(* Per-connection heartbeat closure, published so the Parse_worker handler can invoke it
   from the parse domain (domain-safe: mutex + timestamp update). One orderbook connection
   exists at a time. *)
let current_on_heartbeat : (unit -> unit) option Atomic.t = Atomic.make None

(** Records the clock-corrected one-way network latency of each [book] data entry from its
    RFC3339 server [timestamp]. No-op for entries without one. Recorded only on book data
    so heartbeats don't mask a stalled book feed. *)
let record_book_latency json =
  let open Yojson.Safe.Util in
  match member "data" json with
  | `List entries ->
    List.iter
      (fun entry ->
        match entry |> member "timestamp" |> to_string_option with
        | Some ts ->
          (match Network_latency.unix_of_rfc3339 ts with
           | Some event -> Network_latency.record_feed_event_s "kraken" ~event ()
           | None -> ())
        | None -> ())
      entries
  | _ -> ()
;;

(** Span analogue of [record_book_latency]: extracts each data entry's [timestamp] string
    directly from the frame with no DOM. The parse worker's receive time is used, so the
    one-way latency excludes parse-domain queueing. *)
let record_book_latency_span message =
  let dlen = String.length message in
  let recv =
    match Concurrency.Parse_worker.current_recv_wall () with
    | Some t -> t
    | None -> Unix.gettimeofday ()
  in
  match Json_scan.find_field message 1 (max 0 (dlen - 1)) "data" with
  | Some (di, dj) when di < dj && message.[di] = '[' ->
    let ilo, ihi = Json_scan.array_interior message di dj in
    (* One timestamp per frame is enough for network latency: every entry in a book frame
       carries the same arrival. Scanning every level and rendering its RFC3339 string was
       a second full pass over the frame for the same number. *)
    let recorded = ref false in
    Json_scan.array_fold message ilo ihi () (fun () e0 e1 ->
      if (not !recorded) && e0 < e1 && message.[e0] = '{'
      then (
        let olo, ohi = Json_scan.object_interior message e0 e1 in
        match Json_scan.find_field message olo ohi "timestamp" with
        | Some (ti, tj) when Json_scan.value_is_string message ti ->
          (match
             Network_latency.unix_of_rfc3339 (Json_scan.string_of_span message ti tj)
           with
           | Some event ->
             Network_latency.record_feed_event_s "kraken" ~event ~recv ();
             recorded := true
           | None -> ())
        | _ -> ()))
  | _ -> ()
;;

let extract_symbol_opt json =
  let open Yojson.Safe.Util in
  match member "symbol" json with
  | `String s -> Some s
  | _ ->
    (match member "result" json with
     | `Assoc _ as result ->
       (match member "symbol" result with
        | `String s -> Some s
        | _ -> None)
     | _ ->
       (match member "params" json with
        | `Assoc _ as params ->
          (match member "symbol" params with
           | `String s -> Some s
           | _ -> None)
        | _ -> None))
;;

(** Dispatch of an already-parsed frame on the Parse_worker domain; no Lwt primitives.
    Sequence-gap resubscribes go through the pending queue; readiness through Atomics;
    logging/profiling/wakeups are domain-safe. *)
let handle_dispatch json on_heartbeat =
  let open Yojson.Safe.Util in
  let channel = member "channel" json |> to_string_option in
  let msg_type = member "type" json |> to_string_option in
  let method_type = member "method" json |> to_string_option in
  match channel, msg_type, method_type with
  (* Heartbeats keep the socket alive but prove nothing about the book: [on_heartbeat] is
     reserved for frames that actually wrote a book, so the supervisor's data timeout
     measures data, not socket noise. *)
  | Some "heartbeat", _, _ -> ()
  | _, _, Some "heartbeat" -> ()
  | Some "book", Some "snapshot", _ ->
    record_book_latency json;
    ignore (process_orderbook_message ~reset:true json on_heartbeat)
  | Some "book", Some "update", _ ->
    record_book_latency json;
    ignore (process_orderbook_message ~reset:false json on_heartbeat)
  | _, _, Some "subscribe" ->
    let success = member "success" json |> to_bool_option |> Option.value ~default:true in
    let symbol_opt = extract_symbol_opt json in
    let symbol = Option.value symbol_opt ~default:"unknown" in
    if not success
    then (
      let err_msg =
        member "error" json |> to_string_option |> Option.value ~default:"Unknown error"
      in
      let is_already_subscribed = String.equal err_msg "Already subscribed" in
      (* A dedup reply is expected health-monitor churn, not a hard failure. *)
      if is_already_subscribed
      then
        Logging.warn_f
          ~section
          "Kraken orderbook subscription deduplicated for %s: %s"
          symbol
          err_msg
      else
        Logging.error_f
          ~section
          "Kraken orderbook subscription failed for %s: %s"
          symbol
          err_msg;
      if is_already_subscribed
      then (
        (* Kraken dedups per connection: the subscription is active but the local store
           may be missing (pruned after 30 min) or snapshot-less. No snapshot arrives on
           its own, deltas are discarded, and the health monitor re-subscribes every 15s
           in a loop. Recover event-driven: recreate the store if needed and force one
           unsubscribe+resubscribe cycle to obtain a fresh snapshot. *)
        match symbol_opt with
        | Some sym ->
          (match store_opt sym with
           | Some store
             when (not (Atomic.get store.has_snapshot))
                  || (Hashtbl.length store.bids = 0 && Hashtbl.length store.asks = 0) ->
             (* Snapshot-less, or a snapshot left an empty book: top-of-book stays invalid
                and the health monitor re-subscribes every 15s. *)
             Logging.warn_f
               ~section
               "Kraken is already subscribed to %s but local store has no usable book; \
                requesting resubscribe"
               sym;
             request_resubscribe sym
           | None ->
             Logging.warn_f
               ~section
               "Kraken is already subscribed to %s but local store was pruned; \
                recreating store and requesting resubscribe"
               sym;
             let _store = ensure_store sym in
             request_resubscribe sym
           | Some _ -> ())
        | None -> ()))
    else Logging.debug_f ~section "Subscribed to %s orderbook feed" symbol
  | _, _, Some "unsubscribe" ->
    let success = member "success" json |> to_bool_option |> Option.value ~default:true in
    let symbol = extract_symbol_opt json |> Option.value ~default:"unknown" in
    if success
    then Logging.debug_f ~section "Unsubscribed from %s orderbook feed" symbol
    else (
      let err_msg =
        member "error" json |> to_string_option |> Option.value ~default:"Unknown error"
      in
      Logging.warn_f
        ~section
        "Kraken orderbook unsubscription failed for %s: %s"
        symbol
        err_msg)
  | Some "status", _, _ -> Logging.debug_f ~section "Status message received"
  | _ ->
    Logging.info_f ~section "Unhandled orderbook payload: %s" (Yojson.Safe.to_string json)
;;

(** Parse-domain body: parse + dispatch without publishing a tick (the WS fiber owns tick
    accounting) and with the connection's current heartbeat. Shared by the legacy
    "kraken_ob" handler and the uniform venue decoder. Book frames (the hot path) are read
    with the allocation-light scan; heartbeats carry no data and do not refresh the data
    heartbeat; everything else (subscribe/unsubscribe/status/control) falls back to the
    DOM [handle_dispatch]. *)
let process_parse_domain_frame message =
  try
    apply_pending_store_reset ();
    (* Every inbound frame is the event that drives the staleness scan; the scan itself is
       throttled inside [maybe_check_book_staleness], so this is one atomic read and one
       clock read per frame. *)
    maybe_check_book_staleness ();
    let on_heartbeat =
      match Atomic.get current_on_heartbeat with
      | Some f -> f
      | None -> fun () -> ()
    in
    let len = String.length message in
    let top_level_field key =
      (* The scanner needs the top-level object interior; frames are tight (no leading
         whitespace), matching [Kraken_impl.decode_frame]. *)
      match Json_scan.find_field message 1 (max 0 (len - 1)) key with
      | Some (i, j) when Json_scan.value_is_string message i ->
        Json_scan.string_of_span message i j
      | _ -> ""
    in
    let channel = top_level_field "channel" in
    let msg_type = top_level_field "type" in
    let method_type = top_level_field "method" in
    match channel, msg_type, method_type with
    (* Liveness is book-only: a heartbeat frame is not a data point. *)
    | "heartbeat", _, _ | _, _, "heartbeat" -> ()
    | "book", "snapshot", _ ->
      record_book_latency_span message;
      ignore (process_orderbook_message_span ~reset:true message on_heartbeat)
    | "book", "update", _ ->
      record_book_latency_span message;
      ignore (process_orderbook_message_span ~reset:false message on_heartbeat)
    | _ ->
      (* Non-book control frames are rare; keep the DOM router for them. *)
      handle_dispatch (Yojson.Safe.from_string message) on_heartbeat
  with
  | exn ->
    Logging.error_f
      ~section
      "Error parsing message: %s - %s"
      (Printexc.to_string exn)
      message
;;

(** Parse-worker entry point: parse + dispatch on the parse domain. *)
let () = Concurrency.Parse_worker.register "kraken_ob" process_parse_domain_frame

(** Synchronous path: parse + dispatch inline on the calling thread. Used as the overload
    fallback and by tests. Book frames refresh the heartbeat from [process_book_entry];
    frames that only keep the socket alive must not. *)
let handle_message message on_heartbeat =
  Concurrency.Tick_event_bus.publish_tick ();
  try
    let json = Yojson.Safe.from_string message in
    handle_dispatch json on_heartbeat
  with
  | exn ->
    Logging.error_f
      ~section
      "Error parsing message: %s - %s"
      (Printexc.to_string exn)
      message
;;

(** Queue a book frame for the parse domain, waiting for capacity instead of parsing it
    inline. Inline parsing mutates the per-symbol book from the Lwt domain while the parse
    domain applies the next delta, a data race on the same maps. The caller awaits, which
    back-pressures the socket read loop; frames are never dropped because a lost delta
    desyncs the book until the next snapshot. *)
(* Bounded. A retry that recursed through [>>=] until the queue accepted the frame grew
   the read loop's promise chain by one Forward node per attempt, without limit if the
   parse domain was wedged. Retry for a fixed window, then drop the frame. A dropped delta
   leaves a sequence gap, and the gap/checksum path forces a resubscribe, so the book
   repairs itself instead of the reader hanging forever. *)
let book_submit_deadline_s = 5.0

let submit_book_frame message =
  let started = Unix.gettimeofday () in
  let rec retry () =
    if Concurrency.Parse_worker.submit_frame "kraken" message
    then Lwt.return_unit
    else if Unix.gettimeofday () -. started >= book_submit_deadline_s
    then (
      Logging.error_f
        ~section
        "Parse queue stalled for %.1fs: dropping a book frame (the sequence gap forces a \
         resync)"
        book_submit_deadline_s;
      Lwt.return_unit)
    else Lwt_unix.sleep 0.001 >>= fun () -> retry ()
  in
  retry ()
;;

(** Async path for the WS read loop: tick accounting and heartbeat stay on the Lwt fiber;
    JSON parse and dispatch run on the Parse_worker domain. When the decoder is not
    registered no parse domain exists, so the inline path is the only writer. *)
let handle_message_async message on_heartbeat =
  Concurrency.Tick_event_bus.publish_tick ();
  Atomic.set current_on_heartbeat (Some on_heartbeat);
  if Concurrency.Parse_worker.frame_decoder_registered "kraken"
  then submit_book_frame message
  else (
    handle_message message on_heartbeat;
    Lwt.return_unit)
;;

let wait_for_orderbook_data_lwt symbols timeout_seconds =
  let start_time = Unix.gettimeofday () in
  let rec wait_loop () =
    if List.for_all has_orderbook_data symbols
    then Lwt.return_true
    else (
      let elapsed = Unix.gettimeofday () -. start_time in
      if elapsed >= timeout_seconds
      then
        Lwt.return_false
        (* Poll per-store ready flags; readiness is published from the Parse_worker
           domain, which must not touch Lwt primitives. The 25ms poll runs only during
           startup gating (bounded by the timeout), never on a hot path. *)
      else Lwt_unix.sleep 0.025 >>= fun () -> wait_loop ())
  in
  wait_loop ()
;;

let wait_for_orderbook_data = wait_for_orderbook_data_lwt

(** Subscribe to orderbook channels and enter the asynchronous read loop. Invokes
    [on_failure] on connection loss; resolves the returned promise when the loop
    terminates. *)
let start_message_handler ~my_gen conn symbols on_failure on_heartbeat =
  let subscribe_msg =
    `Assoc
      [ "method", `String "subscribe"
      ; ( "params"
        , `Assoc
            [ "channel", `String "book"
            ; "symbol", `List (List.map (fun s -> `String s) symbols)
            ; "depth", `Int (max 10 orderbook_depth)
            ] )
      ]
  in
  let msg_str = Yojson.Safe.to_string subscribe_msg in
  Ws_lwt.write conn (Websocket.Frame.create ~content:msg_str ())
  >>= fun () ->
  let stream =
    Lwt_stream.from (fun () ->
      Lwt.catch
        (fun () -> Ws_lwt.read conn >>= fun frame -> Lwt.return_some frame)
        (function
          | End_of_file -> Lwt.return_none
          | exn -> Lwt.fail exn))
  in
  let failed = ref false in
  let notify_failure reason =
    if not !failed
    then (
      failed := true;
      Lwt_mutex.with_lock state.mutex (fun () ->
        (* Physical equality: [conn] holds closures ([read_frame]/[write_frame]), so
           structural [=] raises Invalid_argument("compare: functional value"), aborting
           [notify_failure] and leaving [active_conn] on the dead socket. *)
        if match state.active_conn with
           | Some c -> c == conn
           | None -> false
        then state.active_conn <- None;
        Lwt.return_unit)
      >>= fun () ->
      (* A superseded socket was closed by [connect_and_subscribe]; reporting it as a
         failure would make the supervisor reconnect on top of the replacement. *)
      if my_gen <> !conn_generation
      then Lwt.return_unit
      else (
        on_failure reason;
        Lwt.return_unit))
    else Lwt.return_unit
  in
  let process_frame = function
    | { Websocket.Frame.opcode = Websocket.Frame.Opcode.Close; _ } ->
      Logging.warn ~section "Orderbook WebSocket closed by server";
      notify_failure "Connection closed by server"
    | frame ->
      (* A superseded incarnation must not feed the parse queue: its frames belong to an
         older sequence space and would race the new connection's snapshot. *)
      if my_gen <> !conn_generation
      then Lwt.return_unit
      else
        (* parse+dispatch run on the Parse_worker domain; awaiting only the queue slot
           keeps the WS read loop tight without ever parsing a book frame here. *)
        handle_message_async frame.Websocket.Frame.content on_heartbeat
  in
  Lwt_mutex.with_lock state.mutex (fun () ->
    state.active_conn <- Some conn;
    Lwt.return_unit)
  >>= fun () ->
  let done_p =
    Lwt.catch
      (fun () -> Concurrency.Lwt_util.consume_stream_s process_frame stream)
      (fun exn ->
        match exn with
        | Failure msg when msg = "Connection closed by server" -> Lwt.return_unit
        | _ ->
          Logging.debug_f
            ~section
            "Orderbook WebSocket error during read: %s"
            (Printexc.to_string exn);
          notify_failure (Printf.sprintf "WebSocket error: %s" (Printexc.to_string exn)))
  in
  let final_done_p =
    done_p
    >>= fun () ->
    if not !failed
    then (
      Logging.warn
        ~section
        "Orderbook WebSocket connection closed unexpectedly (End_of_file)";
      notify_failure "Connection closed unexpectedly (End_of_file)")
    else Lwt.return_unit
  in
  final_done_p
;;

(* Per-symbol consecutive-failure counters for resubscribe backoff. Only touched from Lwt
   fibers on the main domain, so no mutex is required. *)
let resubscribe_attempts : (string, int) Hashtbl.t = Hashtbl.create 8

let resubscribe_backoff_delay_s attempt =
  let base = Kraken_common_types.default_resubscribe_backoff_base_s in
  let cap = Kraken_common_types.default_resubscribe_backoff_cap_s in
  let d = base *. (2. ** Float.of_int attempt) in
  (* +-25% jitter so concurrent symbol retries don't synchronize. *)
  let jitter = 0.75 +. Random.float 0.5 in
  Float.min (d *. jitter) cap
;;

let rec subscribe_symbols symbols =
  resubscribe_symbol_ref := Some (fun s -> resubscribe_symbol s);
  let _ = add_subscribed_symbols symbols in
  (* Drain sequence-gap resubscribe requests raised on the Parse_worker domain. The
     watcher runs on the Lwt main domain, where [resubscribe_symbol] is safe. Started
     once; 50ms poll. *)
  if not (Atomic.get resubscribe_watcher_started)
  then (
    Atomic.set resubscribe_watcher_started true;
    let rec watcher () =
      let pending = Atomic.get pending_resubscribes in
      (match pending with
       | [] -> ()
       | _ ->
         if Atomic.compare_and_set pending_resubscribes pending []
         then
           List.iter
             (fun s ->
               (* [resubscribe_with_retry] owns failure handling: backoff, jitter, bounded
                  attempts. A dropped symbol here would stay snapshot-less forever,
                  discarding all deltas. *)
               Lwt.async (fun () -> resubscribe_with_retry s))
             pending
         else ());
      Lwt_unix.sleep 0.05
      >>= fun () ->
      (* Spawn the next poll independently. A recursive [sleep >>= watcher] chain is never
         resolved - the loop runs for the process lifetime - so it retains one Lwt
         Forward/task per 50ms tick (about 0.6 MB/min at the observed object size). *)
      Lwt.async watcher;
      Lwt.return_unit
    in
    Lwt.async watcher);
  let missing_meta =
    List.filter
      (fun symbol ->
        match Kraken_instruments_feed.get_precision_info symbol with
        | Some _ -> false
        | None -> true)
      symbols
  in
  (if missing_meta <> []
   then
     Kraken_instruments_feed.fetch_from_rest missing_meta
     >>= fun () -> fetch_decimals missing_meta
   else Lwt.return_unit)
  >>= fun () ->
  List.iter
    (fun symbol ->
      let _ = ensure_store symbol in
      ())
    symbols;
  Lwt_mutex.with_lock state.mutex (fun () -> Lwt.return state.active_conn)
  >>= function
  | Some conn ->
    let subscribe_msg =
      `Assoc
        [ "method", `String "subscribe"
        ; ( "params"
          , `Assoc
              [ "channel", `String "book"
              ; "symbol", `List (List.map (fun s -> `String s) symbols)
              ; "depth", `Int (max 10 orderbook_depth)
              ] )
        ]
    in
    let msg_str = Yojson.Safe.to_string subscribe_msg in
    Logging.debug_f
      ~section
      "Sending dynamic orderbook subscription for %d symbols: %s"
      (List.length symbols)
      (String.concat ", " symbols);
    Ws_lwt.write conn (Websocket.Frame.create ~content:msg_str ())
  | None ->
    Logging.warn_f
      ~section
      "Registered %d symbols for dynamic subscription on next connect: %s"
      (List.length symbols)
      (String.concat ", " symbols);
    Lwt.return_unit

and resubscribe_symbol symbol =
  Lwt_mutex.with_lock state.mutex (fun () -> Lwt.return state.active_conn)
  >>= function
  | Some conn ->
    let unsub_msg =
      `Assoc
        [ "method", `String "unsubscribe"
        ; ( "params"
          , `Assoc
              [ "channel", `String "book"
              ; "symbol", `List [ `String symbol ]
              ; "depth", `Int (max 10 orderbook_depth)
              ] )
        ]
    in
    let msg_str = Yojson.Safe.to_string unsub_msg in
    Logging.info_f ~section "Unsubscribing %s before re-subscribing" symbol;
    (* The venue's snapshot only touches the levels it sends, so a resubscribe that starts
       from a partially populated book fails its first checksum and loops. *)
    (match store_opt symbol with
     | Some store ->
       Hashtbl.clear store.bids;
       Hashtbl.clear store.asks;
       RingBuffer.clear store.buffer;
       Atomic.set store.has_snapshot false;
       Atomic.set store.last_sequence None;
       (* Restart the staleness clock: the new subscription owns the next deadline, so the
          scan does not re-fire against data we just discarded. *)
       Atomic.set store.last_update_ns (Mtime_clock.now_ns ())
     | None -> ());
    Ws_lwt.write conn (Websocket.Frame.create ~content:msg_str ())
    >>= fun () -> Lwt_unix.sleep 0.25 >>= fun () -> subscribe_symbols [ symbol ]
  | None ->
    (* A missing connection is a failure, not a silent success. Raising routes into
       [resubscribe_with_retry]'s backoff loop; if the socket is dead, the supervisor
       reconnect path owns recovery (clears stores, resubscribes all symbols). *)
    failwith "orderbook WS not connected"

(** Drives one resubscribe to completion with exponential backoff + jitter, bounded by
    [default_max_resubscribe_attempts]. Success resets the counter; exhausting attempts
    logs an error and stops - recovery is then owned by the supervisor reconnect, which
    clears stores and resubscribes all symbols. *)
and resubscribe_with_retry symbol =
  let max_attempts = Kraken_common_types.default_max_resubscribe_attempts in
  let attempt =
    match Hashtbl.find_opt resubscribe_attempts symbol with
    | Some n -> n
    | None -> 0
  in
  if attempt >= max_attempts
  then (
    Hashtbl.remove resubscribe_attempts symbol;
    Logging.error_f
      ~section
      "Resubscribe for %s failed %d times - giving up until next sequence event or \
       reconnect"
      symbol
      attempt;
    Lwt.return_unit)
  else
    Lwt.catch
      (fun () ->
        resubscribe_symbol symbol
        >>= fun () ->
        Hashtbl.remove resubscribe_attempts symbol;
        Logging.info_f ~section "Resubscribe for %s completed" symbol;
        Lwt.return_unit)
      (fun exn ->
        let next = attempt + 1 in
        Hashtbl.replace resubscribe_attempts symbol next;
        let delay = resubscribe_backoff_delay_s attempt in
        Logging.warn_f
          ~section
          "Resubscribe for %s failed (%s) - attempt %d/%d, retrying in %.1fs"
          symbol
          (Printexc.to_string exn)
          next
          max_attempts
          delay;
        Lwt_unix.sleep delay
        >>= fun () ->
        Lwt.async (fun () -> resubscribe_with_retry symbol);
        Lwt.return_unit)
;;

let connect_and_subscribe symbols ~on_failure ~on_heartbeat ~on_connected =
  let all_syms = add_subscribed_symbols symbols in
  let uri = Uri.of_string "wss://ws.kraken.com/v2" in
  Logging.debug_f ~section "Connecting to Kraken orderbook WebSocket...";
  (* Tear down the previous incarnation first: on a data timeout the supervisor reconnects
     while the old read loop is still parked in [Ws_lwt.read] on a dead-but-open socket,
     which keeps the old subscription alive server-side. Bump and steal under
     [state.mutex] so two callers cannot each supersede and then close the other's socket. *)
  Lwt_mutex.with_lock state.mutex (fun () ->
    let my_gen = !conn_generation + 1 in
    conn_generation := my_gen;
    let old = state.active_conn in
    state.active_conn <- None;
    Lwt.return (my_gen, old))
  >>= fun (my_gen, old) ->
  (match old with
   | None -> Lwt.return_unit
   | Some old ->
     Lwt.catch
       (fun () -> Lwt_unix.with_timeout 2.0 (fun () -> Ws_lwt.close_transport old))
       (fun exn ->
         Logging.debug_f
           ~section
           "Closing previous orderbook socket failed: %s"
           (Printexc.to_string exn);
         Lwt.return_unit))
  >>= fun () ->
  (* Clear after the old socket is gone so no straggler delta can land in a book the new
     snapshot is about to initialise. The supervisor also calls this; idempotent. When the
     parse worker owns the stores the clear is deferred to the parse domain and lands
     before the first frame of the new connection. *)
  clear_all_stores ();
  let ctx = get_conduit_ctx () in
  Ws_lwt.connect_failover
    ~ctx
    ~timeout_s:ws_connect_timeout_s
    ~tls_host:"ws.kraken.com"
    ~port:443
    uri
  >>= fun (conn, dialed_ip) ->
  if my_gen <> !conn_generation
  then (
    (* Superseded while the handshake was in flight. Publish nothing, and close the socket
       so it cannot keep a second subscription alive on the venue. *)
    Logging.debug_f
      ~section
      "Orderbook handshake superseded (gen %d); closing the new socket"
      my_gen;
    Lwt.catch (fun () -> Ws_lwt.close_transport conn) (fun _exn -> Lwt.return_unit))
  else
    Lwt_mutex.with_lock state.mutex (fun () ->
      state.active_conn <- Some conn;
      Lwt.return_unit)
    >>= fun () ->
    Logging.info_f
      ~section
      "Orderbook WebSocket established via %s, subscribing..."
      dialed_ip;
    on_connected ();
    start_message_handler ~my_gen conn all_syms on_failure on_heartbeat
    >>= fun () ->
    Logging.debug_f ~section "Orderbook WebSocket connection closed";
    Lwt.return_unit
;;

let initialize symbols =
  let _ = add_subscribed_symbols symbols in
  Logging.debug_f
    ~section
    "Initializing orderbook feed for %d symbols"
    (List.length symbols);
  fetch_decimals symbols
  >>= fun () ->
  List.iter
    (fun symbol ->
      let _ = ensure_store symbol in
      Logging.debug_f ~section "Created orderbook store for %s" symbol)
    symbols;
  Logging.debug_f ~section "Orderbook feed stores initialized";
  Lwt.return_unit
;;
