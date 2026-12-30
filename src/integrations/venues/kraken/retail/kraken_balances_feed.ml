(** Kraken authenticated balances WebSocket feed. Maintains per-asset balance state in
    atomic variables for lock-free reads; mutated by WebSocket balance snapshot and update
    messages. *)

open Lwt.Infix
open Concurrency

let section = "kraken_balances"

(* Per-connection heartbeat closure, published so the parse-domain handler can invoke it
   from the parse domain. One authenticated connection exists at a time. *)
let current_on_heartbeat : (unit -> unit) option Atomic.t = Atomic.make None

open Kraken_common_types

(** Normalizes asset names by stripping staking/earn suffixes (e.g. BTC.HOLD -> BTC) and
    mapping legacy Kraken REST codes (e.g. XXBT -> BTC). *)
let normalize_asset asset =
  let base =
    if String.contains asset '.'
    then (
      match String.split_on_char '.' asset with
      | base :: _ -> base
      | [] -> asset)
    else asset
  in
  match base with
  | "XXBT" | "XBT" -> "BTC"
  | "XETH" -> "ETH"
  | "ZUSD" -> "USD"
  | "ZEUR" -> "EUR"
  | other -> other
;;

(** Re-exports conduit context constructor with TLS error handling. *)
let get_conduit_ctx = get_conduit_ctx

(** Per-asset balance record aggregated across wallet types. *)
type balance_data =
  { asset : string
  ; balance : float
  ; wallet_type : string
  ; wallet_id : string
  ; last_updated : float
  }

(** Thread-safe per-asset balance store supporting multiple wallet entries. *)
module BalanceStore = struct
  type wallet_balance =
    { balance : float
    ; wallet_type : string
    ; wallet_id : string
    ; last_updated : float
    }

  (* Upper bound on wallet entries per asset to prevent unbounded memory growth. Kraken
     broadcasts events across wallet types: spot, earn, transfer, margin. *)
  let max_wallets = 10

  type t =
    { (* Maps wallet_type/wallet_id keys to their balance records. *)
      wallets : (string, wallet_balance) Hashtbl.t
    ; mutex : Mutex.t
    ; total_balance : float Atomic.t
        (* Cached sum of all wallet balances for this asset. *)
    ; trading_balance :
        float Atomic.t (* Cached sum of trading (non-earn) wallet balances. *)
    ; last_updated : float Atomic.t
    ; venue_updated_at : float Atomic.t
    ; projection : Projected_balance.t
    (* Fills applied since the last balance frame, on top of [trading_balance]. *)
    }

  let create () =
    { wallets = Hashtbl.create 4
    ; (* Small initial capacity; most assets have few wallets. *)
      mutex = Mutex.create ()
    ; total_balance = Atomic.make 0.0
    ; trading_balance = Atomic.make 0.0
    ; last_updated = Atomic.make 0.0
    ; venue_updated_at = Atomic.make 0.0
    ; projection = Projected_balance.create ~label:(section ^ "/applied_ids") ()
    }
  ;;

  let is_ws_earn_key key =
    if String.contains key '/'
    then (
      match String.split_on_char '/' key with
      | "earn" :: ("flexible" | "bonded" | "locked") :: _ -> true
      | _ -> false)
    else false
  ;;

  let has_any_ws_earn store =
    let found = ref false in
    Hashtbl.iter (fun key _ -> if is_ws_earn_key key then found := true) store.wallets;
    !found
  ;;

  (* Updates a single wallet entry and recomputes the aggregate total. [venue_time] is the
     ledger entry's venue timestamp; 0.0 when the frame carries none. *)
  let update_wallet ?(venue_time = 0.0) store balance wallet_type wallet_id original_asset
    =
    let wallet_key = wallet_type ^ "/" ^ wallet_id ^ "/" ^ original_asset in
    let now = Unix.time () in
    let wallet_data = { balance; wallet_type; wallet_id; last_updated = now } in
    let prev_trading = Atomic.get store.trading_balance in
    Mutex.lock store.mutex;
    let is_updating_ws_earn =
      wallet_type = "earn"
      && (wallet_id = "flexible" || wallet_id = "bonded" || wallet_id = "locked")
    in
    if is_updating_ws_earn
    then (
      (* Remove all non-WS earn wallets to avoid double counting *)
      let to_remove = ref [] in
      Hashtbl.iter
        (fun k _ ->
          if (not (is_ws_earn_key k)) && String.starts_with ~prefix:"earn/" k
          then to_remove := k :: !to_remove)
        store.wallets;
      List.iter (Hashtbl.remove store.wallets) !to_remove;
      Hashtbl.replace store.wallets wallet_key wallet_data)
    else if wallet_type = "earn"
    then
      (* This is a REST earn wallet. Only add/update if there are no WS earn wallets. *)
      if has_any_ws_earn store
      then Hashtbl.remove store.wallets wallet_key
      else Hashtbl.replace store.wallets wallet_key wallet_data
    else
      (* Spot, margin, transfer etc. *)
      Hashtbl.replace store.wallets wallet_key wallet_data;
    (* Evict the oldest wallet entry when capacity is exceeded. *)
    if Hashtbl.length store.wallets > max_wallets
    then (
      let oldest_key = ref "" in
      let oldest_time = ref Float.infinity in
      Hashtbl.iter
        (fun k (v : wallet_balance) ->
          if v.last_updated < !oldest_time
          then (
            oldest_time := v.last_updated;
            oldest_key := k))
        store.wallets;
      if !oldest_key <> "" then Hashtbl.remove store.wallets !oldest_key);
    let total =
      Hashtbl.fold (fun _ wallet acc -> acc +. wallet.balance) store.wallets 0.0
    in
    let trading =
      Hashtbl.fold
        (fun _ wallet acc ->
          if wallet.wallet_type = "earn" then acc else acc +. wallet.balance)
        store.wallets
        0.0
    in
    Atomic.set store.total_balance total;
    Atomic.set store.trading_balance trading;
    Atomic.set store.last_updated now;
    if venue_time <= 0.0
    then Atomic.set store.venue_updated_at 0.0
    else if venue_time > Atomic.get store.venue_updated_at
    then Atomic.set store.venue_updated_at venue_time;
    (* The frame is the venue's absolute truth for this asset: whatever it already
       contains, the local projection is superseded. *)
    Projected_balance.clear store.projection;
    Mutex.unlock store.mutex;
    if trading <> prev_trading then Concurrency.Oracle_wakeup.notify_balance ()
  ;;

  (** Returns the trading balance for this asset. *)
  let get_balance store = Atomic.get store.trading_balance

  let get_total_balance store = Atomic.get store.total_balance

  (** Returns the wall-clock timestamp of the last wallet update for this asset (0.0 =
      never updated). Used for balance-snapshot staleness. *)
  let get_last_updated store = Atomic.get store.last_updated

  (** Venue timestamp of the last ledger frame that carried one (0.0 = none). *)
  let get_venue_updated_at store = Atomic.get store.venue_updated_at

  (** Fills applied since the last balance frame. *)
  let get_projected store = Projected_balance.get store.projection

  let get_all store =
    { asset = ""
    ; (* Populated by the caller with the asset name. *)
      balance = Atomic.get store.total_balance
    ; wallet_type = "aggregated"
    ; (* Sentinel indicating a multi-wallet aggregate. *)
      wallet_id = "all"
    ; last_updated = Atomic.get store.last_updated
    }
  ;;
end

(** Event bus for broadcasting balance mutation events to subscribers. *)
module BalanceUpdateEventBus = Event_bus.Make (struct
    type t = balance_data
  end)

(** Singleton event bus instance for balance updates. *)
let balance_update_event_bus = BalanceUpdateEventBus.create "balance_update"

(** Global per-asset balance store registry, protected by mutex. *)
let balance_stores : (string, BalanceStore.t) Hashtbl.t = Hashtbl.create 32

let balance_stores_mutex = Mutex.create ()
let initialized = Atomic.make false

(** Tracks the last update timestamp per asset for staleness detection. *)
let last_balance_update : (string, float) Hashtbl.t = Hashtbl.create 32

let balance_update_mutex = Mutex.create ()

(** Maximum number of dynamically discovered assets to retain in memory. *)
let dynamic_assets_cap = Kraken_common_types.default_dynamic_assets_cap

(** Set of statically configured assets; these are exempt from dynamic eviction. *)
let configured_assets : (string, unit) Hashtbl.t = Hashtbl.create 16

let configured_assets_mutex = Mutex.create ()

(** Guards singleton registration of cleanup event handlers. *)
let cleanup_handlers_started = Atomic.make false

(** Returns true if the given asset has not been updated within [threshold_seconds]. *)
let is_balance_stale asset threshold_seconds =
  let asset = normalize_asset asset in
  try
    Mutex.lock balance_update_mutex;
    match Hashtbl.find_opt last_balance_update asset with
    | Some last_update ->
      let age = Unix.time () -. last_update in
      Mutex.unlock balance_update_mutex;
      age > threshold_seconds
    | None ->
      Mutex.unlock balance_update_mutex;
      true (* No recorded update; treat as stale. *)
  with
  | _ -> true
;;

(** Records the current time as the latest update timestamp for [asset]. *)
let update_balance_timestamp asset =
  let asset = normalize_asset asset in
  Mutex.lock balance_update_mutex;
  Hashtbl.replace last_balance_update asset (Unix.time ());
  Mutex.unlock balance_update_mutex
;;

(** Returns the balance store for [asset], creating one lazily if absent. *)
let get_balance_store asset =
  let asset = normalize_asset asset in
  Mutex.lock balance_stores_mutex;
  let store =
    match Hashtbl.find_opt balance_stores asset with
    | Some store -> store
    | None ->
      (* Lazy initialization fallback; stores should be pre-created via [initialize]. *)
      let store = BalanceStore.create () in
      Hashtbl.add balance_stores asset store;
      Logging.debug_f
        ~section
        "Created balance store on-the-fly for %s (should be pre-initialized)"
        asset;
      store
  in
  Mutex.unlock balance_stores_mutex;
  store
;;

(** Returns the tradeable balance for [asset]. Inlined for hot-path performance. *)
let[@inline always] get_balance asset =
  let store = get_balance_store asset in
  BalanceStore.get_balance store
;;

let[@inline always] get_total_balance asset =
  let store = get_balance_store asset in
  BalanceStore.get_total_balance store
;;

(** Applies one execution fill's effect on [asset]'s tradeable figure. The venue's next
    balance frame supersedes it; [id] dedupes a replayed fill. A frame whose ledger time is
    at or after the fill's venue time already contains it; comparing local receive time to
    venue time double-counted fills under clock skew. *)
let apply_tradeable_delta ~asset ~delta ~id ~event_time =
  let store = get_balance_store asset in
  Mutex.lock store.mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock store.mutex)
    (fun () ->
       let frame_venue_at = BalanceStore.get_venue_updated_at store in
       let frame_local_at = BalanceStore.get_last_updated store in
       let already_in_frame =
         event_time > 0.0
         &&
         if frame_venue_at > 0.0
         then frame_venue_at >= event_time
         else frame_local_at > 0.0 && frame_local_at >= event_time
       in
       if not already_in_frame
       then Projected_balance.apply store.projection ~delta ~id)
;;

let get_projected asset = BalanceStore.get_projected (get_balance_store asset)

(** Returns the earn/staked balance for [asset]: funds held in earn wallets, which are
    part of the total but not tradeable. Kraken wallet snapshots report gross balances, so
    this is the total minus the trading (non-earn) figure. *)
let[@inline always] get_staked_balance asset =
  let store = get_balance_store asset in
  Float.max 0.0 (BalanceStore.get_total_balance store -. BalanceStore.get_balance store)
;;

(** Returns a [balance_data] record with aggregated balances for [asset]. *)
let get_balance_data asset =
  let asset = normalize_asset asset in
  let store = get_balance_store asset in
  let data = BalanceStore.get_all store in
  { data with asset }
;;

(** Returns true if the balance store for [asset] has received at least one update. *)
let has_balance_data asset =
  try
    let store = get_balance_store asset in
    let last_updated = Atomic.get store.last_updated in
    last_updated > 0.0
  with
  | _ -> false
;;

(** Returns a list of all assets currently tracked in the balance store. *)
let get_all_assets () =
  Mutex.lock balance_stores_mutex;
  let assets = ref [] in
  Hashtbl.iter (fun asset _store -> assets := asset :: !assets) balance_stores;
  Mutex.unlock balance_stores_mutex;
  !assets
;;

(** Blocks until all [assets] have balance data or [timeout_seconds] elapses. Returns true
    if all assets were populated, false on timeout. *)
let wait_for_balance_data_lwt assets timeout_seconds =
  (* Balances are decoded on the venue's parse domain, which must not touch Lwt, so the
     readiness flag is polled. Startup-only; bounded by the timeout. *)
  let start_time = Unix.gettimeofday () in
  let rec loop () =
    if List.for_all has_balance_data assets
    then Lwt.return_true
    else if Unix.gettimeofday () -. start_time >= timeout_seconds
    then Lwt.return_false
    else
      let open Lwt.Infix in
      Lwt_unix.sleep 0.025 >>= loop
  in
  loop ()
;;

let wait_for_balance_data = wait_for_balance_data_lwt

(** Evicts dynamically discovered assets exceeding [dynamic_assets_cap]. Statically
    configured assets are never removed. *)
let cleanup_dynamic_assets () =
  Mutex.lock balance_stores_mutex;
  Mutex.lock configured_assets_mutex;
  let all_assets = ref [] in
  Hashtbl.iter (fun asset _ -> all_assets := asset :: !all_assets) balance_stores;
  let configured = ref [] in
  let dynamic = ref [] in
  List.iter
    (fun asset ->
      if Hashtbl.mem configured_assets asset
      then configured := asset :: !configured
      else dynamic := asset :: !dynamic)
    !all_assets;
  let dynamic_with_times =
    List.map
      (fun asset ->
        let last_update =
          try
            Mutex.lock balance_update_mutex;
            let time = Hashtbl.find last_balance_update asset in
            Mutex.unlock balance_update_mutex;
            time
          with
          | Not_found ->
            Mutex.unlock balance_update_mutex;
            0.0 (* Never updated; lowest eviction priority. *)
        in
        last_update)
      !dynamic
  in
  let dynamic_sorted =
    List.sort
      (fun (_, t1) (_, t2) -> Float.compare t2 t1)
      (List.combine !dynamic dynamic_with_times)
  in
  let dynamic_to_keep =
    List.map fst (List.filteri (fun i _ -> i < dynamic_assets_cap) dynamic_sorted)
  in
  let dynamic_to_remove =
    List.filter (fun asset -> not (List.mem asset dynamic_to_keep)) !dynamic
  in
  let removed_count = List.length dynamic_to_remove in
  List.iter
    (fun asset ->
      Hashtbl.remove balance_stores asset;
      Mutex.lock balance_update_mutex;
      Hashtbl.remove last_balance_update asset;
      Mutex.unlock balance_update_mutex;
      Logging.debug_f ~section "Removed dynamic balance asset: %s" asset)
    dynamic_to_remove;
  Mutex.unlock configured_assets_mutex;
  Mutex.unlock balance_stores_mutex;
  if removed_count > 0
  then
    Logging.info_f
      ~section
      "Cleaned up %d dynamic balance assets, keeping %d configured + %d recent dynamic"
      removed_count
      (List.length !configured)
      (List.length dynamic_to_keep)
;;

(** Schedules asynchronous cleanup of dynamic assets without blocking the caller. *)
let trigger_dynamic_asset_cleanup ~reason () =
  Lwt.async (fun () ->
    Logging.debug_f ~section "Triggering dynamic asset cleanup (reason=%s)" reason;
    cleanup_dynamic_assets ();
    Lwt.return_unit)
;;

let maybe_cleanup_after_balance_update () =
  (* Check store size outside the critical section to avoid holding the lock. *)
  let asset_count =
    Mutex.lock balance_stores_mutex;
    let count = Hashtbl.length balance_stores in
    Mutex.unlock balance_stores_mutex;
    count
  in
  if asset_count > dynamic_assets_cap
  then trigger_dynamic_asset_cleanup ~reason:"dynamic_asset_cap_exceeded" ()
;;

(** Parses a balance snapshot message, populating wallet stores for each asset. *)
let parse_snapshot json on_heartbeat =
  try
    let open Yojson.Safe.Util in
    let data = member "data" json |> to_list in
    List.iter
      (fun asset_data ->
        try
          let asset = member "asset" asset_data |> to_string in
          let base_asset = normalize_asset asset in
          let store = get_balance_store base_asset in
          let wallets = member "wallets" asset_data |> to_list in
          List.iter
            (fun wallet ->
              try
                let wallet_type = member "type" wallet |> to_string in
                let wallet_id = member "id" wallet |> to_string in
                let balance = member "balance" wallet |> to_float in
                BalanceStore.update_wallet store balance wallet_type wallet_id asset;
                Logging.debug_f
                  ~section
                  "Balance snapshot wallet: %s %s/%s = %.8f"
                  asset
                  wallet_type
                  wallet_id
                  balance
              with
              | exn ->
                Logging.warn_f
                  ~section
                  "Failed to parse wallet in snapshot: %s"
                  (Printexc.to_string exn))
            wallets;
          update_balance_timestamp base_asset;
          let total_balance = BalanceStore.get_balance store in
          Logging.debug_f
            ~section
            "Balance snapshot total: %s = %.8f"
            base_asset
            total_balance;
          (* Signal heartbeat to confirm connection liveness. *)
          on_heartbeat ()
        with
        | exn ->
          Logging.warn_f
            ~section
            "Failed to parse balance snapshot item: %s"
            (Printexc.to_string exn))
      data;
    (* Mark pre-initialized zero-balance assets as updated if untouched. *)
    let now = Unix.time () in
    Mutex.lock balance_stores_mutex;
    let all_assets = Hashtbl.fold (fun asset _ acc -> asset :: acc) balance_stores [] in
    Mutex.unlock balance_stores_mutex;
    List.iter
      (fun asset ->
        let store = get_balance_store asset in
        if Atomic.get store.last_updated <= 0.0
        then (
          Atomic.set store.last_updated now;
          update_balance_timestamp asset;
          Logging.debug_f
            ~section
            "Balance snapshot: Marked zero-balance asset %s as updated"
            asset))
      all_assets;
    maybe_cleanup_after_balance_update ();
    Some ()
  with
  | exn ->
    Logging.warn_f
      ~section
      "Failed to parse balance snapshot: %s"
      (Printexc.to_string exn);
    None
;;

(** Parses incremental balance update (ledger transaction) messages. *)
let parse_update json on_heartbeat =
  try
    let open Yojson.Safe.Util in
    let data = member "data" json |> to_list in
    List.iter
      (fun ledger_tx ->
        try
          let asset = member "asset" ledger_tx |> to_string in
          let balance = member "balance" ledger_tx |> to_float in
          let amount = member "amount" ledger_tx |> to_float in
          let tx_type = member "type" ledger_tx |> to_string in
          let wallet_type = member "wallet_type" ledger_tx |> to_string in
          let wallet_id = member "wallet_id" ledger_tx |> to_string in
          let venue_time =
            match member "timestamp" ledger_tx |> to_string_option with
            | Some s ->
              Option.value
                (Kraken_executions_feed.parse_rfc3339_utc_opt (String.trim s))
                ~default:0.0
            | None -> 0.0
          in
          let base_asset = normalize_asset asset in
          let store = get_balance_store base_asset in
          BalanceStore.update_wallet
            ~venue_time
            store
            balance
            wallet_type
            wallet_id
            asset;
          update_balance_timestamp base_asset;
          let balance_data = BalanceStore.get_all store in
          let event_data =
            { asset = base_asset
            ; balance = balance_data.balance
            ; wallet_type = balance_data.wallet_type
            ; wallet_id = balance_data.wallet_id
            ; last_updated = balance_data.last_updated
            }
          in
          BalanceUpdateEventBus.publish balance_update_event_bus event_data;
          Logging.debug_f
            ~section
            "Balance update: %s %+.8f (new: %.8f) [%s]"
            asset
            amount
            balance
            tx_type;
          (* Signal heartbeat to confirm connection liveness. *)
          on_heartbeat ()
        with
        | exn ->
          Logging.warn_f
            ~section
            "Failed to parse balance update item: %s"
            (Printexc.to_string exn))
      data;
    maybe_cleanup_after_balance_update ();
    Some ()
  with
  | exn ->
    Logging.warn_f ~section "Failed to parse balance update: %s" (Printexc.to_string exn);
    None
;;

(** Connection id whose status frame was last surfaced at INFO. Kraken emits periodic
    [status] frames on the live authenticated connection, so a change in connection id is
    the only signal of a genuinely new socket; periodic repeats drop to DEBUG to avoid
    presenting them as reconnections. *)
let last_status_connection_id : string option Atomic.t = Atomic.make None

(** Extracts the [connection_id] from a status payload. It can exceed the native int
    range, in which case Yojson yields an [Intlit] rather than an [Int]. *)
let status_connection_id data =
  match Yojson.Safe.Util.member "connection_id" data with
  | `Int i -> Some (string_of_int i)
  | `Intlit s -> Some s
  | `Float f -> Some (Printf.sprintf "%.0f" f)
  | `String s -> Some s
  | _ -> None
;;

(** Logs an exchange [status] frame. A new connection id (a new socket) is logged at INFO;
    routine periodic repeats drop to DEBUG. *)
let log_status_frame json =
  let open Yojson.Safe.Util in
  let data =
    match member "data" json with
    | `List (first :: _) -> first
    | _ -> `Null
  in
  let system =
    member "system" data |> to_string_option |> Option.value ~default:"unknown"
  in
  let connection_id = status_connection_id data in
  let is_new_connection =
    match connection_id with
    | Some id -> Atomic.get last_status_connection_id <> Some id
    | None -> false
  in
  if is_new_connection
  then (
    (match connection_id with
     | Some id -> Atomic.set last_status_connection_id (Some id)
     | None -> ());
    Logging.info_f
      ~section
      "Connected to Kraken authenticated WebSocket (connection_id=%s, system=%s)"
      (Option.value connection_id ~default:"unknown")
      system)
  else
    Logging.debug_f
      ~section
      "Kraken status update: system=%s, connection_id=%s"
      system
      (Option.value connection_id ~default:"unknown")
;;

(** Routes a parsed JSON WebSocket message to the appropriate handler by channel and type. *)
let handle_message_json json on_heartbeat =
  try
    let open Yojson.Safe.Util in
    let channel = member "channel" json |> to_string_option in
    let msg_type = member "type" json |> to_string_option in
    let method_type = member "method" json |> to_string_option in
    match channel, msg_type, method_type with
    | Some "balances", Some "snapshot", _ ->
      if Logging.will_log Logging.DEBUG section
      then
        Logging.debug_f
          ~section
          "Balances snapshot received: %s"
          (Yojson.Safe.to_string json);
      let _ = parse_snapshot json on_heartbeat in
      ()
    | Some "balances", Some "update", _ ->
      if Logging.will_log Logging.DEBUG section
      then
        Logging.debug_f
          ~section
          "Balances update received: %s"
          (Yojson.Safe.to_string json);
      let _ = parse_update json on_heartbeat in
      ()
    | Some "heartbeat", _, _ -> on_heartbeat ()
    | _, _, Some "subscribe" ->
      let open Yojson.Safe.Util in
      let success = member "success" json |> to_bool_option in
      (match success with
       | Some true -> Logging.info ~section "Subscribed to balances feed"
       | Some false ->
         let error = member "error" json |> to_string_option in
         Logging.error_f
           ~section
           "Subscription failed: %s"
           (Option.value error ~default:"Unknown error")
       | None -> ())
    | Some "status", _, _ -> log_status_frame json
    | _ -> ()
  with
  | exn -> Logging.error_f ~section "Error handling message: %s" (Printexc.to_string exn)
;;

(** Parse-domain body: parse and dispatch without publishing a tick (the WS fiber owns
    tick accounting), invoking the connection's current heartbeat. Used by the uniform
    venue decoder. *)
let process_parse_domain_frame message =
  let heartbeat =
    match Atomic.get current_on_heartbeat with
    | Some f -> f
    | None -> fun () -> ()
  in
  try
    let json = Yojson.Safe.from_string message in
    handle_message_json json heartbeat
  with
  | exn ->
    Logging.error_f
      ~section
      "Error handling message: %s - %s"
      (Printexc.to_string exn)
      message
;;

(** Parses a raw text WebSocket message as JSON and dispatches it. *)
let handle_message message on_heartbeat =
  Concurrency.Tick_event_bus.publish_tick ();
  try
    let json = Yojson.Safe.from_string message in
    handle_message_json json on_heartbeat
  with
  | exn ->
    Logging.error_f
      ~section
      "Error handling message: %s - %s"
      (Printexc.to_string exn)
      message
;;

(** Quote value held in resting BUY orders across every pair priced in [quote_asset]: sum
    of remaining_qty * limit_price. Kraken wallet snapshots report TOTAL balances, so this
    hold is subtracted on read to obtain the tradeable figure; a buy hold reduces
    tradeable quote as a sell hold reduces tradeable base. *)
let get_pending_buy_quote_value quote_asset =
  let suffix = "/" ^ quote_asset in
  let all_symbols = Kraken_executions_feed.get_all_symbols () in
  let matching = List.filter (fun sym -> String.ends_with ~suffix sym) all_symbols in
  let open_orders =
    List.concat_map (fun symbol -> Kraken_executions_feed.get_open_orders symbol) matching
  in
  List.fold_left
    (fun acc (o : Kraken_executions_feed.open_order) ->
      match o.side with
      | Kraken_executions_feed.Buy ->
        acc +. (o.remaining_qty *. Option.value o.limit_price ~default:0.0)
      | Kraken_executions_feed.Sell -> acc)
    0.0
    open_orders
;;

(** Base quantity held in resting SELL orders across every pair whose base is [asset]
    (e.g. "XMR" over "XMR/USD"). Kraken wallet snapshots report TOTAL balances, so this
    hold is subtracted to obtain the tradeable figure. *)
let get_pending_sell_qty base_asset =
  let prefix = base_asset ^ "/" in
  let all_symbols = Kraken_executions_feed.get_all_symbols () in
  let matching = List.filter (fun sym -> String.starts_with ~prefix sym) all_symbols in
  let open_orders =
    List.concat_map (fun symbol -> Kraken_executions_feed.get_open_orders symbol) matching
  in
  List.fold_left
    (fun acc (o : Kraken_executions_feed.open_order) ->
      match o.side with
      | Kraken_executions_feed.Sell -> acc +. o.remaining_qty
      | Kraken_executions_feed.Buy -> acc)
    0.0
    open_orders
;;

(** A key that cannot use Earn/Allocations (no Earn product, permission, or a key type
    that does not expose it) will not gain it during this process. Stop polling instead of
    logging an error every 10s. *)
let earn_allocations_unavailable = Atomic.make false

(** Fetches Earn allocations from private REST API to support Bitcoin Vault balance. *)
let poll_earn_allocations () =
  let endpoint = "https://api.kraken.com" in
  let fetch_once () =
    Kraken_common_types.with_private_request (fun () ->
      Lwt.catch
        (fun () ->
          Kraken_get_fee.get_api_credentials_from_env ()
          >>= fun (api_key, api_secret) ->
          let path = "/0/private/Earn/Allocations" in
          let nonce = Kraken_common_types.nonce () in
          let encoded_body =
            Uri.encoded_of_query
              [ "nonce", [ nonce ]; "hide_zero_allocations", [ "true" ] ]
          in
          let signature =
            Kraken_common_types.sign ~secret:api_secret ~path ~body:encoded_body ~nonce
          in
          let headers =
            Cohttp.Header.of_list
              [ "API-Key", api_key
              ; "API-Sign", signature
              ; "Content-Type", "application/x-www-form-urlencoded"
              ]
          in
          let rest_start = Mtime_clock.now_ns () in
          Lwt_unix.with_timeout 10.0 (fun () ->
            Cohttp_lwt_unix.Client.post
              ~headers
              ~body:(Cohttp_lwt.Body.of_string encoded_body)
              (Uri.of_string (endpoint ^ path)))
          >>= fun (resp, body) ->
          Cohttp_lwt.Body.to_string body
          >>= fun body_str ->
          Network_latency.record_rest
            "kraken"
            (Mtime.Span.of_uint64_ns (Int64.sub (Mtime_clock.now_ns ()) rest_start));
          let status = Cohttp.Response.status resp |> Cohttp.Code.code_of_status in
          if status <> 200
          then
            Lwt.return
              (Error (Printf.sprintf "Earn/Allocations HTTP %d: %s" status body_str))
          else if Error_handling.string_contains body_str "EAPI:Invalid nonce"
          then Lwt.return (Error "Earn/Allocations EAPI:Invalid nonce")
          else Lwt.return (Ok body_str))
        (fun exn -> Lwt.return (Error (Printexc.to_string exn))))
  in
  Error_handling.retry_with_backoff
    ~section
    ~config:Error_handling.default_retry_config
    ~f:fetch_once
    ~is_retriable_override:(fun err ->
      Error_handling.is_retriable_error err
      || Error_handling.string_contains err "Invalid nonce")
    ()
  >>= function
  | Ok body_str ->
    Logging.debug_f ~section "Earn/Allocations raw response: %s" body_str;
    (try
       let json = Yojson.Safe.from_string body_str in
       let open Yojson.Safe.Util in
       match member "error" json with
       | `List (_ :: _ as errs) ->
         let msg = errs |> filter_string |> String.concat "; " in
         let lower = String.lowercase_ascii msg in
         if Error_handling.string_contains lower "unknown method"
            || Error_handling.string_contains lower "permission denied"
         then (
           if not (Atomic.exchange earn_allocations_unavailable true)
           then
             Logging.warn_f
               ~section
               "Earn/Allocations unavailable for this Kraken API key (%s); Vault \
                balances fall back to the wallet figure"
               msg)
         else Logging.error_f ~section "Earn/Allocations API error: %s" msg;
         Lwt.return_unit
       | _ ->
         let result = member "result" json in
         let allocations_list =
           match member "items" result with
           | `List l -> l
           | _ -> []
         in
         let float_member field j =
           match member field j with
           | `Float f -> f
           | `Int i -> float_of_int i
           | `String s ->
             (try float_of_string s with
              | _ -> 0.0)
           | `Intlit s ->
             (try float_of_string s with
              | _ -> 0.0)
           | _ -> 0.0
         in
         List.iter
           (fun allocation ->
             try
               let asset = member "native_asset" allocation |> to_string in
               let strategy_id = member "strategy_id" allocation |> to_string in
               let base_asset = normalize_asset asset in
               let amount_allocated = member "amount_allocated" allocation in
               let total = member "total" amount_allocated in
               let native_val = float_member "native" total in
               if native_val > 0.0
               then (
                 let pending_sell = get_pending_sell_qty base_asset in
                 let adjusted_val = max 0.0 (native_val -. pending_sell) in
                 let store = get_balance_store base_asset in
                 BalanceStore.update_wallet store adjusted_val "earn" strategy_id asset;
                 update_balance_timestamp base_asset;
                 let balance_data = BalanceStore.get_all store in
                 let event_data =
                   { asset = base_asset
                   ; balance = balance_data.balance
                   ; wallet_type = balance_data.wallet_type
                   ; wallet_id = balance_data.wallet_id
                   ; last_updated = balance_data.last_updated
                   }
                 in
                 BalanceUpdateEventBus.publish balance_update_event_bus event_data;
                 Logging.debug_f
                   ~section
                   "Updated Kraken %s Vault balance from REST (%s): %.8f (raw: %.8f, \
                    pending_sell: %.8f)"
                   base_asset
                   strategy_id
                   adjusted_val
                   native_val
                   pending_sell)
             with
             | e ->
               Logging.warn_f
                 ~section
                 "Failed to parse Earn allocation: %s"
                 (Printexc.to_string e))
           allocations_list;
         Lwt.return_unit
     with
     | exn ->
       Logging.error_f
         ~section
         "Failed to parse Earn Allocations JSON: %s"
         (Printexc.to_string exn);
       Lwt.return_unit)
  | Error err ->
    Logging.error_f ~section "Failed to fetch Earn Allocations: %s" err;
    Lwt.return_unit
;;

(** Deprecated message handler stub. Connection management is handled by
    [Kraken_trading_client]. *)
let start_message_handler _conn _token _on_failure _on_heartbeat = Lwt.return_unit

(** Subscribes to the balances channel on the unified authenticated WebSocket connection.
    Registers a ring buffer consumer to process incoming balance messages. *)
let connect_and_subscribe token ~on_failure:_ ~on_heartbeat ~on_connected =
  Logging.debug
    ~section
    "Registering balances subscription on unified authenticated connection";
  Atomic.set current_on_heartbeat (Some on_heartbeat);
  let subscribe_msg =
    `Assoc
      [ "method", `String "subscribe"
      ; ( "params"
        , `Assoc
            [ "channel", `String "balances"
            ; "token", `String token
            ; "snapshot", `Bool true
            ] )
      ]
  in
  Kraken_trading_client.subscribe subscribe_msg
  >>= fun () ->
  on_connected ();
  if not (Atomic.exchange cleanup_handlers_started true)
  then (
    let buffer = Kraken_trading_client.get_message_buffer () in
    let condition = Kraken_trading_client.get_message_condition () in
    let read_pos = ref (Ring_buffer.RingBuffer.get_position buffer) in
    let rec earn_poll_loop () =
      if Atomic.get Kraken_trading_client.shutdown_requested
         || Atomic.get earn_allocations_unavailable
      then Lwt.return_unit
      else
        poll_earn_allocations ()
        >>= fun () ->
        Lwt_unix.sleep 10.0
        >>= fun () ->
        (* Spawn the next poll independently: a recursive [sleep >>= loop] chain runs for
           the process lifetime and retains one Lwt node per interval. *)
        Lwt.async earn_poll_loop;
        Lwt.return_unit
    in
    Lwt.async earn_poll_loop;
    let rec loop () =
      Lwt_condition.wait condition
      >>= fun () ->
      let new_messages = Ring_buffer.RingBuffer.read_since buffer !read_pos in
      read_pos := Ring_buffer.RingBuffer.get_position buffer;
      List.iter (fun json -> handle_message_json json on_heartbeat) new_messages;
      if Atomic.get Kraken_trading_client.shutdown_requested
      then Lwt.return_unit
      else (
        Lwt.async loop;
        Lwt.return_unit)
    in
    Lwt.async loop);
  Lwt.return_unit
;;

(** Pre-creates balance stores for the given assets and default fiat currencies. Must be
    called before the WebSocket feed begins producing messages. *)
let initialize assets =
  Logging.debug_f ~section "Initializing balances feed for %d assets" (List.length assets);
  let assets = List.map normalize_asset assets in
  let all_assets =
    List.sort_uniq
      String.compare
      (assets @ Kraken_common_types.default_configured_currencies)
  in
  (* Record which assets are statically configured (exempt from dynamic eviction). *)
  Mutex.lock configured_assets_mutex;
  List.iter (fun asset -> Hashtbl.replace configured_assets asset ()) assets;
  Mutex.unlock configured_assets_mutex;
  (* Pre-allocate balance stores under a single lock acquisition. *)
  Mutex.lock balance_stores_mutex;
  List.iter
    (fun asset ->
      if not (Hashtbl.mem balance_stores asset)
      then (
        let store = BalanceStore.create () in
        Hashtbl.add balance_stores asset store;
        Logging.debug_f ~section "Created thread-safe balance store for %s" asset))
    all_assets;
  Mutex.unlock balance_stores_mutex;
  Atomic.set initialized true;
  Logging.debug ~section "Balance stores initialized - now thread-safe";
  ()
;;

(** Logs warnings for any assets whose balance data exceeds the staleness threshold. *)
let check_stale_balances assets =
  let stale_count = ref 0 in
  List.iter
    (fun asset ->
      if is_balance_stale asset Kraken_common_types.default_balance_staleness_threshold_s
      then (
        Logging.warn_f ~section "Balance data for %s is stale (>5 minutes old)" asset;
        incr stale_count)
      else Logging.debug_f ~section "Balance data for %s is fresh" asset)
    assets;
  if !stale_count > 0
  then Logging.warn_f ~section "%d assets have stale balance data" !stale_count
;;

(** Deprecated reconnection stub retained for interface compatibility. Reconnection is now
    managed by [Kraken_trading_client] via heartbeat monitoring. *)
let restart_connection () = Lwt.return_unit

(** Returns a stream and close function for subscribing to balance update events. *)
let subscribe_balance_updates () =
  let subscription = BalanceUpdateEventBus.subscribe balance_update_event_bus in
  subscription.stream, subscription.close
;;
