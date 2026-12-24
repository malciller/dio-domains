[@@@ocaml.text
  " Real-time balance tracking for Lighter.\n\n\
  \    Base assets (ETH, etc.) come from the [account_all_assets/{ACCOUNT_ID}] WS channel.\n\
  \    USDC depends on account mode: split accounts report USDC in the assets array; \
   unified\n\
  \    accounts hold USDC as account-level collateral, read from the [user_stats] \
   channel and\n\
  \    seeded at startup via REST /api/v1/account.\n\n\
  \    Messages are processed synchronously from the WS frame handler in \
   [lighter_ws.ml], so\n\
  \    nothing is lost to bounded-stream backpressure. "]

let section = "lighter_balances"

type balance_data =
  { asset : string
  ; balance : float
  ; wallet_type : string
  ; wallet_id : string
  ; last_updated : float
  }
[@@ocaml.doc
  " Per-asset balance snapshot; the last-update timestamp supports staleness checks by\n\
  \    callers. "]

module BalanceStore = struct
  type wallet_balance =
    { balance : float
    ; wallet_type : string
    ; wallet_id : string
    ; last_updated : float
    }

  type t =
    { wallets : (string, wallet_balance) Hashtbl.t
    ; mutex : Mutex.t
    ; total_balance : float Atomic.t
    ; last_updated : float Atomic.t
    }

  let create () =
    { wallets = Hashtbl.create 4
    ; mutex = Mutex.create ()
    ; total_balance = Atomic.make 0.0
    ; last_updated = Atomic.make 0.0
    }
  ;;

  let update_wallet store balance wallet_type wallet_id =
    let wallet_key = wallet_type ^ "/" ^ wallet_id in
    let now = Unix.time () in
    let wallet_data = { balance; wallet_type; wallet_id; last_updated = now } in
    Mutex.lock store.mutex;
    Fun.protect
      ~finally:(fun () -> Mutex.unlock store.mutex)
      (fun () ->
        Hashtbl.replace store.wallets wallet_key wallet_data;
        let total =
          Hashtbl.fold (fun _ wallet acc -> acc +. wallet.balance) store.wallets 0.0
        in
        Atomic.set store.total_balance total;
        Atomic.set store.last_updated now)
  ;;

  let get_balance store = Atomic.get store.total_balance

  let get_all store =
    { asset = ""
    ; balance = Atomic.get store.total_balance
    ; wallet_type = "aggregated"
    ; wallet_id = "all"
    ; last_updated = Atomic.get store.last_updated
    }
  ;;
end
[@@ocaml.doc
  " Thread-safe per-asset store: a wallets hashtable guarded by a mutex, with the\n\
  \    aggregate total exposed via atomics for lock-free reads. "]

module BalanceUpdateEventBus = Concurrency.Event_bus.Make (struct
    type t = balance_data
  end)

let balance_update_event_bus = BalanceUpdateEventBus.create "balance_update"

(* Read-mostly registry, same reasoning as the Hyperliquid one: the overlay cycle resolves
   a store per inventory leg on every tick, so a process-wide mutex here serialises every
   Lighter domain. Shards are published immutably; a read is one [Atomic.get]. *)
let balance_stores : (string, BalanceStore.t) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:16 ()
;;

let is_ready = Atomic.make false
let ready_doorbell = Concurrency.Domain_doorbell.create ()

let get_balance_store asset =
  match Ds.Cow_table.find_opt balance_stores asset with
  | Some store -> store
  | None ->
    let store = BalanceStore.create () in
    ignore (Ds.Cow_table.add_if_absent balance_stores asset store : bool);
    (* A racing creator may have won; always hand back the resident store so both callers
       accumulate into the same balance state. *)
    (match Ds.Cow_table.find_opt balance_stores asset with
     | Some resident -> resident
     | None -> store)
;;

let get_balance asset =
  let store = get_balance_store asset in
  BalanceStore.get_balance store
;;

let get_all_balances () =
  Ds.Cow_table.fold
    (fun asset store acc -> (asset, BalanceStore.get_balance store) :: acc)
    balance_stores
    ~init:[]
;;

let get_balance_data asset =
  let store = get_balance_store asset in
  let data = BalanceStore.get_all store in
  { data with asset }
;;

let has_balance_data asset =
  try
    let store = get_balance_store asset in
    let last_updated = Atomic.get store.last_updated in
    last_updated > 0.0
  with
  | _ -> false
;;

let get_all_assets () =
  Ds.Cow_table.fold (fun asset _store acc -> asset :: acc) balance_stores ~init:[]
;;

(* Account frames are decoded on the parse domain, which must not touch Lwt: flip the
   flag, then ring the doorbell that wakes the Lwt waiter. *)
let notify_ready () =
  if not (Atomic.exchange is_ready true)
  then Concurrency.Domain_doorbell.ring ready_doorbell
;;

let wait_for_balance_data_lwt assets timeout_seconds =
  let start_time = Unix.gettimeofday () in
  let rec wait_loop () =
    if List.for_all has_balance_data assets
    then Lwt.return_true
    else if Unix.gettimeofday () -. start_time >= timeout_seconds
    then Lwt.return_false
    else
      let open Lwt.Infix in
      Lwt_unix.sleep 0.025 >>= wait_loop
  in
  wait_loop ()
;;

(* Re-check after each wake: a ring between the flag read and the wait leaves a byte
   pending, so the wait returns immediately instead of sleeping. *)
let wait_until_ready () =
  let open Lwt.Infix in
  let rec wait_loop () =
    if Atomic.get is_ready
    then Lwt.return_true
    else Concurrency.Domain_doorbell.wait ready_doorbell >>= wait_loop
  in
  wait_loop ()
;;

let wait_for_balance_data = wait_for_balance_data_lwt

let subscribe_balance_updates () =
  let subscription = BalanceUpdateEventBus.subscribe balance_update_event_bus in
  subscription.stream, subscription.close
;;

let publish_balance_update storage_key balance =
  let store = get_balance_store storage_key in
  BalanceStore.update_wallet store balance "spot" "account";
  let event_data = BalanceStore.get_all store in
  BalanceUpdateEventBus.publish
    balance_update_event_bus
    { asset = storage_key
    ; balance = event_data.balance
    ; wallet_type = event_data.wallet_type
    ; wallet_id = event_data.wallet_id
    ; last_updated = event_data.last_updated
    }
;;

(** Zero balances that were present in a previous authoritative snapshot but are
    omitted from the new one. Omitted keys in incremental [update] frames are not
    touched; only full snapshots replace the whole balance map. *)
let clear_omitted_balances ~keep =
  List.iter
    (fun asset ->
      if not (Hashtbl.mem keep asset)
      then (
        let store = get_balance_store asset in
        if BalanceStore.get_balance store <> 0.0
        then publish_balance_update asset 0.0))
    (get_all_assets ())
;;

let process_asset_balances json =
  let open Yojson.Safe.Util in
  let account_data =
    let v = member "account_all" json in
    if v <> `Null
    then v
    else (
      let v2 = member "data" json in
      if v2 <> `Null then v2 else json)
  in
  let extract_float_opt key =
    let v = member key account_data in
    if v <> `Null
    then (
      try Some (Lighter_types.parse_json_float v) with
      | _ -> None)
    else None
  in
  let val_of o = Option.value o ~default:0.0 in
  let acct_collateral_opt = extract_float_opt "collateral" in
  let acct_available_opt = extract_float_opt "available_balance" in
  let acct_margin_opt = extract_float_opt "margin_balance" in
  let acct_collateral = val_of acct_collateral_opt in
  let acct_available = val_of acct_available_opt in
  let acct_margin = val_of acct_margin_opt in
  let unified_usdc = max acct_collateral (max acct_available acct_margin) in
  let updated_keys : (string, unit) Hashtbl.t = Hashtbl.create 8 in
  let published_any = ref false in
  (* Publish zero too when the account-level fields are present: an all-zero snapshot
     must clear the previous positive collateral rather than leaving stale buying power. *)
  if Option.is_some acct_collateral_opt
     || Option.is_some acct_available_opt
     || Option.is_some acct_margin_opt
  then (
    publish_balance_update "USDC" unified_usdc;
    Hashtbl.replace updated_keys "USDC" ();
    published_any := true;
    Logging.debug_f
      ~section
      "Unified USDC updated from account_all: %.6f (col:%.2f avail:%.2f)"
      unified_usdc
      acct_collateral
      acct_available);
  let assets_node = member "assets" account_data in
  let assets_present =
    match assets_node with
    | `Assoc _ -> true
    | _ -> false
  in
  let assets =
    if assets_present then assets_node |> to_assoc else []
  in
  let raw_type =
    try member "type" json |> to_string with
    | _ -> "unknown"
  in
  let is_full_snapshot =
    String.starts_with ~prefix:"snapshot" raw_type
    || String.starts_with ~prefix:"subscribed" raw_type
  in
  if (not assets_present) || assets = []
  then
    Logging.debug_f
      ~section
      "Balance update has no assets field (type=%s, content=%s)"
      raw_type
      (Yojson.Safe.to_string account_data)
  else (
    published_any := true;
    List.iter
      (fun (asset_id, balance_json) ->
        try
          let storage_key =
            match balance_json with
            | `Assoc _ ->
              let sym = member "symbol" balance_json in
              if sym <> `Null
              then (
                try to_string sym with
                | _ -> asset_id)
              else asset_id
            | _ -> asset_id
          in
          let normalized_key =
            if String.uppercase_ascii storage_key = "USDC" then "USDC" else storage_key
          in
          (* [None] means the object carried no recognisable amount. A field that is
             present and zero is a real balance: a withdrawal to zero must be published,
             or the engine keeps sizing orders against funds that are gone. *)
          let balance =
            match balance_json with
            | `Assoc _ ->
              let try_field key =
                let v = member key balance_json in
                if v <> `Null then Some (Lighter_types.parse_json_float v) else None
              in
              let rec first = function
                | [] -> None
                | key :: rest ->
                  (match try_field key with
                   | Some _ as v -> v
                   | None -> first rest)
              in
              first [ "balance"; "collateral"; "margin_balance"; "available"; "free" ]
            | _ -> Some (Lighter_types.parse_json_float balance_json)
          in
          (match balance with
           | Some balance ->
             publish_balance_update normalized_key balance;
             Hashtbl.replace updated_keys normalized_key ();
             Logging.debug_f ~section "Balance update: %s = %.8f" normalized_key balance
           | None ->
             Logging.warn_f
               ~section
               "Balance object for %s has unknown structure: %s (ignored)"
               normalized_key
               (Yojson.Safe.to_string balance_json))
        with
        | exn ->
          Logging.warn_f
            ~section
            "Failed to parse balance for %s: %s"
            asset_id
            (Printexc.to_string exn))
      assets);
  (* A full snapshot is authoritative for the whole asset map: an asset withdrawn to
     zero and therefore omitted must clear its previous positive balance. *)
  if is_full_snapshot && assets_present
  then (
    clear_omitted_balances ~keep:updated_keys;
    published_any := true);
  if !published_any then notify_ready ()
[@@ocaml.doc
  " Handles [account_all]/[account_all_assets] payloads: extracts account-level USDC\n\
  \    collateral (unified accounts) plus the per-asset balances map. "]
;;

let process_user_stats json =
  let open Yojson.Safe.Util in
  let stats =
    let s = member "stats" json in
    if s <> `Null
    then s
    else (
      let us = member "user_stats" json in
      if us <> `Null
      then member "stats" us
      else (
        let d = member "data" json in
        if d <> `Null then member "stats" d else `Null))
  in
  if stats <> `Null
  then (
    let extract_float_opt key =
      let v = member key stats in
      if v <> `Null
      then (
        try Some (Lighter_types.parse_json_float v) with
        | _ -> None)
      else None
    in
    let c_opt = extract_float_opt "collateral" in
    let m_opt = extract_float_opt "margin_balance" in
    let w_opt = extract_float_opt "wallet_balance" in
    let a_opt = extract_float_opt "account_value" in
    let fields_present =
      Option.is_some c_opt
      || Option.is_some m_opt
      || Option.is_some w_opt
      || Option.is_some a_opt
    in
    let val_of o = Option.value o ~default:0.0 in
    let c = val_of c_opt in
    let m = val_of m_opt in
    let w = val_of w_opt in
    let a = val_of a_opt in
    let usdc_balance = max (max c m) (max w a) in
    if fields_present
    then (
      (* An authoritative all-zero snapshot clears prior collateral. *)
      publish_balance_update "USDC" usdc_balance;
      Logging.debug_f
        ~section
        "USDC updated from user_stats: %.6f (col:%.2f mb:%.2f wb:%.2f av:%.2f)"
        usdc_balance
        c
        m
        w
        a;
      notify_ready ()))
[@@ocaml.doc
  " Processes user_stats to maintain USDC balance for unified accounts. In\n\
  \    unified/cross-margin mode, USDC collateral lives at the account level (reported via\n\
  \    user_stats), not in the assets array (account_all_assets). "]
;;

let process_market_data json =
  let open Yojson.Safe.Util in
  let msg_type =
    let raw_type =
      try member "type" json |> to_string with
      | _ -> ""
    in
    let channel =
      try member "channel" json |> to_string with
      | _ -> ""
    in
    if channel <> ""
    then (
      let ch_prefix =
        try
          String.sub
            channel
            0
            (min
               (try String.index channel '/' with
                | Not_found -> String.length channel)
               (try String.index channel ':' with
                | Not_found -> String.length channel))
        with
        | _ -> channel
      in
      if raw_type = "update" || raw_type = "snapshot" || raw_type = "subscribed"
      then raw_type ^ "/" ^ ch_prefix
      else raw_type)
    else raw_type
  in
  match msg_type with
  | "update/account_all"
  | "snapshot/account_all"
  | "subscribed/account_all"
  | "update/account_all_assets"
  | "snapshot/account_all_assets"
  | "subscribed/account_all_assets" ->
    (try process_asset_balances json with
     | exn ->
       Logging.error_f
         ~section
         "Failed to process asset balance update: %s"
         (Printexc.to_string exn))
  | "update/user_stats" | "snapshot/user_stats" | "subscribed/user_stats" ->
    (try process_user_stats json with
     | exn ->
       Logging.error_f
         ~section
         "Failed to process user_stats update: %s"
         (Printexc.to_string exn))
  | _ -> ()
[@@ocaml.doc " Routes WS frames to the balance processors by message type/channel. "]
;;

let last_refresh_request = Atomic.make 0.0
[@@ocaml.doc " Timestamp of the last balance refresh request (debounce gate). "]
;;

let refresh_doorbell = Concurrency.Domain_doorbell.create ()
let refresh_loop_started = Atomic.make false

let do_balance_refresh () =
  Lwt.catch
    (fun () ->
      let open Lwt.Infix in
      Lwt_unix.sleep 0.3
      >>= fun () ->
      let account_index =
        match Sys.getenv_opt "LIGHTER_ACCOUNT_INDEX" |> Option.map String.trim with
        | Some s ->
          (try int_of_string s with
           | _ -> 0)
        | None -> 0
      in
      let base_url = Lighter_endpoints.api_base_url in
      let url =
        Printf.sprintf "%s/api/v1/account?by=index&value=%d" base_url account_index
      in
      let uri = Uri.of_string url in
      let __ppx_lwt_0 = Cohttp_lwt_unix.Client.get uri in
      Lwt.backtrace_bind
        "src/integrations/venues/lighter/lighter_balances.ml"
        461
        (fun exn ->
          try Lwt.reraise exn with
          | exn -> exn)
        __ppx_lwt_0
        (fun (resp, body) ->
          let status = Cohttp.Response.status resp |> Cohttp.Code.code_of_status in
          let __ppx_lwt_0 = Cohttp_lwt.Body.to_string body in
          Lwt.backtrace_bind
            "src/integrations/venues/lighter/lighter_balances.ml"
            463
            (fun exn ->
              try Lwt.reraise exn with
              | exn -> exn)
            __ppx_lwt_0
            (fun body_str ->
              if status >= 200 && status < 300
              then (
                let trimmed = String.trim body_str in
                if trimmed <> "" && trimmed <> "{}"
                then (
                  let json = Yojson.Safe.from_string trimmed in
                  Lighter_positions.process_rest_account json;
                  let open Yojson.Safe.Util in
                  let accounts =
                    try member "accounts" json |> to_list with
                    | _ -> []
                  in
                  match accounts with
                  | account :: _ ->
                    let assets =
                      try member "assets" account |> to_list with
                      | _ -> []
                    in
                    let assets_assoc =
                      List.map
                        (fun asset_json ->
                          let asset_id =
                            try
                              member "asset_id" asset_json |> to_int |> string_of_int
                            with
                            | _ -> "?"
                          in
                          asset_id, asset_json)
                        assets
                    in
                    let is_usdc_asset aj =
                      try member "symbol" aj |> to_string = "USDC" with
                      | _ -> false
                    in
                    let has_positive_usdc_in_assets =
                      List.exists
                        (fun (_id, aj) ->
                          is_usdc_asset aj
                          &&
                          (try
                             Lighter_types.parse_json_float (member "balance" aj) > 0.0
                           with
                           | _ -> false))
                        assets_assoc
                    in
                    let final_assets =
                      if has_positive_usdc_in_assets
                      then assets_assoc
                      else (
                        let collateral_opt =
                          match member "collateral" account with
                          | `Null -> None
                          | v ->
                            (try Some (Lighter_types.parse_json_float v) with
                             | _ -> None)
                        in
                        let available_opt =
                          match member "available_balance" account with
                          | `Null -> None
                          | v ->
                            (try Some (Lighter_types.parse_json_float v) with
                             | _ -> None)
                        in
                        let usdc_balance =
                          max
                            (Option.value collateral_opt ~default:0.0)
                            (Option.value available_opt ~default:0.0)
                        in
                        if Option.is_some collateral_opt || Option.is_some available_opt
                        then (
                          (* Include zero so a fully withdrawn unified balance clears
                             the cached USDC instead of keeping the old value. *)
                          let other_assets =
                            List.filter (fun (_id, aj) -> not (is_usdc_asset aj)) assets_assoc
                          in
                          other_assets
                          @ [ ( "3"
                              , `Assoc
                                  [ "symbol", `String "USDC"
                                  ; "asset_id", `Int 3
                                  ; ( "balance"
                                    , `String (Printf.sprintf "%.6f" usdc_balance) )
                                  ; "locked_balance", `String "0.000000"
                                  ] )
                            ])
                        else assets_assoc)
                    in
                    let synthetic_json =
                      `Assoc
                        [ "type", `String "snapshot/account_all_assets"
                        ; ( "channel"
                          , `String (Printf.sprintf "account_all_assets/%d" account_index)
                          )
                        ; "account_all", `Assoc [ "assets", `Assoc final_assets ]
                        ]
                    in
                    process_market_data synthetic_json;
                    let usdc_bal = get_balance "USDC" in
                    Logging.info_f ~section "Balance refresh complete: USDC=%.6f" usdc_bal
                  | [] -> Logging.warn_f ~section "Balance refresh: empty accounts array");
                Lwt.return_unit)
              else (
                Logging.warn_f ~section "Balance refresh failed: HTTP %d" status;
                Lwt.return_unit))))
    (fun exn ->
      Logging.error_f ~section "Balance refresh exception: %s" (Printexc.to_string exn);
      Lwt.return_unit)
;;

(** Runs on the Lwt domain. The fill path only rings the doorbell, so it is safe to call
    from a parse domain; the wake is immediate (no poll interval). *)
let rec refresh_loop () =
  let open Lwt.Infix in
  Concurrency.Domain_doorbell.wait refresh_doorbell
  >>= fun () ->
  do_balance_refresh ()
  >>= fun () ->
  (* Spawn the next wait independently: a chained loop retains one Lwt node per refresh. *)
  Lwt.async refresh_loop;
  Lwt.return_unit
;;

let start_refresh_loop () =
  if Atomic.compare_and_set refresh_loop_started false true then Lwt.async refresh_loop
;;

let request_balance_refresh () =
  let now = Unix.gettimeofday () in
  let last = Atomic.get last_refresh_request in
  if now -. last > 2.0
  then (
    Atomic.set last_refresh_request now;
    Logging.info_f ~section "Balance refresh requested (fill-triggered)";
    Concurrency.Domain_doorbell.ring refresh_doorbell)
;;

let initialize assets =
  start_refresh_loop ();
  Logging.info_f
    ~section
    "Initializing Lighter balances feed for %d assets"
    (List.length assets);
  List.iter (fun asset -> ignore (get_balance_store asset)) assets;
  Logging.info ~section "Lighter balance stores initialized"
;;
