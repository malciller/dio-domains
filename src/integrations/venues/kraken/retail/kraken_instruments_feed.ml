(** Kraken instrument metadata feed.

    Maintains a local cache of per-pair trading parameters (tick sizes, quantity
    constraints, cost minimums, trading status) sourced from the Kraken REST API
    ([/0/public/AssetPairs]). A WebSocket-based feed path is stubbed but not yet
    implemented; [initialize_symbols] populates the cache via REST.

    Consumers (e.g. [Kraken_module]) query the cache synchronously through
    [get_price_increment], [get_qty_increment], [get_qty_min], etc. *)

open Lwt.Infix

let section = "kraken_instrument"

(** Trading status of a Kraken pair as reported by the API. *)
type pair_status =
  | Online
  | CancelOnly
  | Delisted
  | LimitOnly
  | Maintenance
  | PostOnly
  | ReduceOnly
  | WorkInProgress
  | Unknown

(** Parses a Kraken API status string into a [pair_status]. *)
let status_of_string = function
  | "online" -> Online
  | "cancel_only" -> CancelOnly
  | "delisted" -> Delisted
  | "limit_only" -> LimitOnly
  | "maintenance" -> Maintenance
  | "post_only" -> PostOnly
  | "reduce_only" -> ReduceOnly
  | "work_in_progress" -> WorkInProgress
  | _ -> Unknown
;;

(** Serializes a [pair_status] into its Kraken API string form. *)
let status_to_string = function
  | Online -> "online"
  | CancelOnly -> "cancel_only"
  | Delisted -> "delisted"
  | LimitOnly -> "limit_only"
  | Maintenance -> "maintenance"
  | PostOnly -> "post_only"
  | ReduceOnly -> "reduce_only"
  | WorkInProgress -> "work_in_progress"
  | Unknown -> "unknown"
;;

(** Returns [true] only when the status is [Online]. *)
let is_tradeable = function
  | Online -> true
  | _ -> false
;;

(** Cached instrument metadata for a single trading pair. *)
type pair_info =
  { symbol : string (** Canonical pair symbol (e.g. "BTC/USD"). *)
  ; base : string (** Base asset identifier. *)
  ; quote : string (** Quote asset identifier. *)
  ; status : pair_status (** Current trading status. *)
  ; qty_precision : int (** Decimal places for order quantities. *)
  ; qty_increment : float (** Minimum quantity step size. *)
  ; qty_min : float (** Minimum allowed order quantity. *)
  ; price_precision : int (** Decimal places for prices. *)
  ; price_increment : float (** Minimum price tick size. *)
  ; cost_precision : int (** Decimal places for cost values. *)
  ; cost_min : float (** Minimum notional order cost. *)
  ; marginable : bool (** Whether margin trading is available. *)
  ; has_index : bool (** Whether an index price exists. *)
  ; last_updated : float (** Unix timestamp of last cache write. *)
  }

(** In-memory symbol-to-[pair_info] cache.

    The keyspace is the venue's whole pair universe (several hundred symbols), but the
    read side is the hottest instrument lookup in the engine: [get_price_increment] and
    friends are called on every strategy decision cycle and on every order encode, from
    whichever domain happens to be running.

    It is therefore a [Cow_table], not a [Hashtbl]. A plain [Hashtbl] shared across
    domains cannot be read while another domain writes it — the WS/REST warm-up inserts
    cause resizes, which rewrite the bucket array in place, and a concurrent reader can
    observe a torn bucket pointer. Reads here take no lock at all: each bucket is an
    immutable table published through its own [Atomic], and a published bucket is never
    mutated again. Writes copy only the one bucket they touch. *)
let pair_cache : (string, pair_info) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:Concurrency.Cache_limits.kraken_pair_cache_buckets ()
;;

(** Parses a single pair JSON object (WebSocket schema) into a [pair_info]. Returns [None]
    if any required field is missing or malformed. *)
let parse_pair_info json : pair_info option =
  try
    let open Yojson.Safe.Util in
    Some
      { symbol = json |> member "symbol" |> to_string
      ; base = json |> member "base" |> to_string
      ; quote = json |> member "quote" |> to_string
      ; status = json |> member "status" |> to_string |> status_of_string
      ; qty_precision = json |> member "qty_precision" |> to_int
      ; qty_increment = json |> member "qty_increment" |> to_float
      ; qty_min = json |> member "qty_min" |> to_float
      ; price_precision = json |> member "price_precision" |> to_int
      ; price_increment = json |> member "price_increment" |> to_float
      ; cost_precision = json |> member "cost_precision" |> to_int
      ; cost_min = json |> member "cost_min" |> to_float
      ; marginable = json |> member "marginable" |> to_bool
      ; has_index = json |> member "has_index" |> to_bool
      ; last_updated = Unix.time ()
      }
  with
  | _ -> None
;;

(** Inserts or replaces [info] in [pair_cache]. Logs a warning on status transitions and a
    debug line on first insertion.

    No mutex: [Cow_table.set] is lock-free. The [prev_status] read used only to decide
    what to log, so reading it outside the write is harmless — a concurrent writer may
    make a transition line go missing, which costs a log line and nothing else. *)
let update_pair_info info =
  let prev_status =
    Ds.Cow_table.find_opt pair_cache info.symbol |> Option.map (fun p -> p.status)
  in
  Ds.Cow_table.set pair_cache info.symbol info;
  (match prev_status with
   | Some prev when prev <> info.status ->
     Logging.warn_f
       ~section
       "Pair %s status changed: %s -> %s"
       info.symbol
       (status_to_string prev)
       (status_to_string info.status)
   | None ->
     Logging.debug_f
       ~section
       "Pair %s initialized: status=%s, qty_min=%.8f, price_inc=%.8f"
       info.symbol
       (status_to_string info.status)
       info.qty_min
       info.price_increment
   | _ -> ());
  Lwt.return_unit
;;

(** Looks up [symbol] in the pair cache. Lock-free; the [Lwt] wrapper is kept for
    interface stability with callers that compose it into an effect chain. *)
let get_pair_info symbol : pair_info option Lwt.t =
  Lwt.return (Ds.Cow_table.find_opt pair_cache symbol)
;;

(** Returns [true] if [symbol] exists in the cache with [Online] status. *)
let is_pair_tradeable symbol : bool Lwt.t =
  get_pair_info symbol
  >|= function
  | None -> false
  | Some info -> is_tradeable info.status
;;

(** Processes a full instrument data snapshot (WebSocket schema). Extracts the ["pairs"]
    array from the ["data"] envelope and updates the cache for each successfully parsed
    pair. *)
let process_instrument_data json =
  try
    let open Yojson.Safe.Util in
    let data = member "data" json in
    let pairs = member "pairs" data |> to_list in
    Lwt_list.iter_s
      (fun pair_json ->
        match parse_pair_info pair_json with
        | Some info -> update_pair_info info
        | None -> Lwt.return_unit)
      pairs
  with
  | exn ->
    Logging.error_f
      ~section
      "Failed to process instrument data: %s"
      (Printexc.to_string exn);
    Lwt.return_unit
;;

(** Placeholder for a future WebSocket-based instrument feed subscription. Currently a
    no-op; the cache is populated via [fetch_from_rest] instead. *)
let connect_and_subscribe () : unit Lwt.t =
  Logging.info
    ~section
    "WebSocket instrument stream not yet implemented; using REST API fallback";
  Lwt.return_unit
;;

(** Fetches pair metadata from [GET /0/public/AssetPairs] and populates the cache for each
    symbol in [symbols].

    Symbol matching accounts for Kraken naming conventions: the function normalises the
    requested symbol to uppercase, strips slashes, and compares against both the [wsname]
    and [altname] fields in the API response, including legacy aliases (e.g. XBT/USD for
    BTC/USD). *)
let fetch_from_rest symbols =
  Lwt.catch
    (fun () ->
      let open Cohttp_lwt_unix in
      let url = Uri.of_string "https://api.kraken.com/0/public/AssetPairs" in
      Client.get url
      >>= fun (_resp, body) ->
      Cohttp_lwt.Body.to_string body
      >>= fun body_str ->
      Logging.debug_f
        ~section
        "Fetched AssetPairs data (%d bytes)"
        (String.length body_str);
      let open Yojson.Safe.Util in
      let json = Yojson.Safe.from_string body_str in
      let result = member "result" json in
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
        if String.length no_xbt >= 4
           && String.sub no_xbt (String.length no_xbt - 4) 4 = "ZUSD"
        then String.sub no_xbt 0 (String.length no_xbt - 4) ^ "USD"
        else if String.length no_xbt >= 4
                && String.sub no_xbt (String.length no_xbt - 4) 4 = "ZEUR"
        then String.sub no_xbt 0 (String.length no_xbt - 4) ^ "EUR"
        else no_xbt
      in
      Lwt_list.iter_s
        (fun symbol ->
          let norm = String.uppercase_ascii symbol in
          let no_slash =
            String.map (fun c -> if c = '/' then '\000' else c) norm
            |> String.split_on_char '\000'
            |> String.concat ""
          in
          let pairs_assoc = to_assoc result in
          let matches_pair (_, pair_json) =
            try
              let altname = member "altname" pair_json |> to_string_option in
              let wsname = member "wsname" pair_json |> to_string_option in
              let ws_match = function
                | Some n -> canonicalize_kraken_name n = norm || n = norm
                | None -> false
              in
              let alt_match = function
                | Some n -> canonicalize_kraken_name n = no_slash || n = no_slash
                | None -> false
              in
              ws_match wsname || alt_match altname
            with
            | _ -> false
          in
          let found = List.find_opt matches_pair pairs_assoc in
          match found with
          | None ->
            Logging.info_f
              ~section
              "No REST data found for %s, will use default instrument data"
              symbol;
            Lwt.return_unit
          | Some (pair_name, pair_json) ->
            Logging.debug_f
              ~section
              "Found pair data for %s: pair_name=%s"
              symbol
              pair_name;
            let safe_get fn def field =
              try fn (member field pair_json) with
              | _ -> def
            in
            let qty_prec = safe_get to_int 8 "lot_decimals" in
            let qty_inc = 10.0 ** -.float_of_int qty_prec in
            let qty_min =
              safe_get (fun m -> to_string m |> float_of_string) 0.0001 "ordermin"
            in
            let price_inc =
              safe_get (fun m -> to_string m |> float_of_string) 0.01 "tick_size"
            in
            let cost_min =
              safe_get (fun m -> to_string m |> float_of_string) 0.5 "costmin"
            in
            (* Derive price precision: prefer explicit JSON fields, fall back to counting
               decimal digits in tick_size. *)
            let price_prec =
              try member "pair_decimals" pair_json |> to_int with
              | _ ->
                (try member "decimals" pair_json |> to_int with
                 | _ ->
                   (* Infer precision from tick_size by counting decimal places. *)
                   let rec count_decimals v count =
                     if count > 12
                     then count (* Cap at 12 to avoid float rounding drift. *)
                     else (
                       let scaled = v *. (10.0 ** float_of_int count) in
                       if Float.abs (scaled -. Float.round scaled) < 1e-9
                       then count
                       else count_decimals v (count + 1))
                   in
                   count_decimals price_inc 0)
            in
            let pair_info =
              { symbol
              ; base = safe_get to_string "" "base"
              ; quote = safe_get to_string "" "quote"
              ; status =
                  (try status_of_string (member "status" pair_json |> to_string) with
                   | _ -> Online)
              ; qty_precision = qty_prec
              ; qty_increment = qty_inc
              ; qty_min
              ; price_precision = price_prec
              ; price_increment = price_inc
              ; cost_precision = safe_get to_int 5 "cost_decimals"
              ; cost_min
              ; marginable = safe_get (fun m -> to_int m > 0) false "margin_call"
              ; has_index = true
              ; last_updated = Unix.time ()
              }
            in
            Logging.debug_f
              ~section
              "Instrument data for %s: status=%s, qty_precision=%d, qty_increment=%.8f, \
               qty_min=%.8f, price_precision=%d, price_increment=%.8f, \
               cost_precision=%d, cost_min=%.2f, marginable=%b"
              symbol
              (status_to_string pair_info.status)
              pair_info.qty_precision
              pair_info.qty_increment
              pair_info.qty_min
              pair_info.price_precision
              pair_info.price_increment
              pair_info.cost_precision
              pair_info.cost_min
              pair_info.marginable;
            update_pair_info pair_info)
        symbols)
    (fun exn ->
      Logging.error_f
        ~section
        "Failed to fetch instrument data from REST: %s"
        (Printexc.to_string exn);
      Lwt.return_unit)
;;

(** Rounds [value] to the nearest multiple of [increment]. *)
let round_to_increment value increment = Float.round (value /. increment) *. increment

(** Floors [value] to a multiple of [increment], tolerating floating-point drift such as
    0.29 / 0.01 = 28.999999999999996 without rounding quantity upward past inventory. *)
let floor_to_increment value increment =
  if increment <= 0.0
  then value
  else (
    let scaled = value /. increment in
    let eps = Float.max 1e-9 (Float.abs scaled *. 1e-12) in
    (if scaled >= 0.0 then Float.floor (scaled +. eps) else Float.ceil (scaled -. eps))
    *. increment)
;;

(** Floors [qty] to a valid quantity step for [info]. *)
let round_quantity info qty = floor_to_increment qty info.qty_increment

(** Floors [price] to a valid tick for [info]. *)
let round_price info price = floor_to_increment price info.price_increment

(** Validates [qty] and [price] against the constraints in [info]. Rounds both values to
    their respective increments, then checks minimum quantity, minimum cost (qty * price),
    and tradeable status. Returns [Ok (rounded_qty, rounded_price, cost)] or [Error msg]. *)
let validate_order info ~qty ~price =
  let rqty = round_quantity info qty in
  let rprice = round_price info price in
  let cost = rqty *. rprice in
  if rqty < info.qty_min
  then Error (Printf.sprintf "Quantity %.8f below minimum %.8f" rqty info.qty_min)
  else if cost < info.cost_min
  then Error (Printf.sprintf "Order cost %.5f below minimum %.5f" cost info.cost_min)
  else if not (is_tradeable info.status)
  then
    Error
      (Printf.sprintf
         "Pair %s not tradeable (status: %s)"
         info.symbol
         (status_to_string info.status))
  else Ok (rqty, rprice, cost)
;;

(** Populates the instrument cache for [symbols] via the REST API. Intended to be called
    once at application startup before trading begins. *)
let initialize_symbols symbols : unit Lwt.t =
  Logging.debug_f
    ~section
    "Initializing instrument data for %d symbols"
    (List.length symbols);
  fetch_from_rest symbols
;;

(** The synchronous instrument lookups below are the hottest reads in the engine — called
    on every strategy decision cycle and every order encode — so they are lock-free and
    allocation-free. They are safe against the REST/WS warm-up writes because [pair_cache]
    publishes immutable buckets; see the [Cow_table] note above. *)

(** Returns [(price_precision, qty_precision)] for [symbol], or [None]. *)
let get_precision_info symbol : (int * int) option =
  match Ds.Cow_table.find_opt pair_cache symbol with
  | Some info -> Some (info.price_precision, info.qty_precision)
  | None -> None
;;

(** Returns the minimum price tick size for [symbol], or [None]. *)
let get_price_increment symbol : float option =
  match Ds.Cow_table.find_opt pair_cache symbol with
  | Some info -> Some info.price_increment
  | None -> None
;;

(** Returns the price precision for [symbol]. Raises [Failure] if not cached. *)
let get_price_precision_exn symbol : int =
  match get_precision_info symbol with
  | Some (price_prec, _) -> price_prec
  | None -> failwith (Printf.sprintf "No price precision found for symbol %s" symbol)
;;

(** Returns the minimum order quantity for [symbol], or [None]. *)
let get_qty_min symbol : float option =
  match Ds.Cow_table.find_opt pair_cache symbol with
  | Some info -> Some info.qty_min
  | None -> None
;;

(** Returns the minimum order cost (quote notional) for [symbol], or 0.0 when the pair
    metadata is not cached yet. *)
let get_cost_min symbol : float =
  match Ds.Cow_table.find_opt pair_cache symbol with
  | Some info -> info.cost_min
  | None -> 0.0
;;

(** Returns the minimum quantity step size for [symbol], or [None]. *)
let get_qty_increment symbol : float option =
  match Ds.Cow_table.find_opt pair_cache symbol with
  | Some info -> Some info.qty_increment
  | None -> None
;;

(** Number of pairs currently cached. For monitoring. *)
let cache_size () = Ds.Cow_table.length pair_cache

let () =
  Concurrency.Cache_metrics.register "kraken.pair_cache" (fun () ->
    { Concurrency.Cache_metrics.name = "kraken.pair_cache"
    ; metrics = [ "entries", Concurrency.Cache_metrics.Count (cache_size ()) ]
    })
;;
