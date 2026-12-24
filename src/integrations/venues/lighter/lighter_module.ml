[@@@ocaml.text
  " [Exchange_intf] implementation for Lighter L2: wires the WebSocket feeds, FFI signer,\n\
  \    action endpoints, and instrument metadata behind the venue-agnostic interface \
   consumed\n\
  \    by strategies. "]

open Lwt.Infix
module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types

(* Installed once [fetch_open_orders] exists below: the impl is defined before the REST
   helpers, and a rejected amend must be able to reach the open-orders snapshot. *)
let resync_open_orders_hook : (unit -> unit) ref = ref (fun () -> ())

module Lighter_impl = struct
  let name = "lighter"
  let order_budget_s = Lighter_actions.order_budget_s
  let section = "lighter_module"
  let fee_cache : (string, float * float) Hashtbl.t = Hashtbl.create 16

  let status_of_lighter_status = function
    | Lighter_executions_feed.PendingStatus -> Types.Pending
    | Lighter_executions_feed.NewStatus -> Types.New
    | Lighter_executions_feed.PartiallyFilledStatus -> Types.PartiallyFilled
    | Lighter_executions_feed.FilledStatus -> Types.Filled
    | Lighter_executions_feed.CanceledStatus -> Types.Canceled
    | Lighter_executions_feed.ExpiredStatus -> Types.Expired
    | Lighter_executions_feed.RejectedStatus -> Types.Rejected
    | Lighter_executions_feed.UnknownStatus s -> Types.Unknown s
  ;;

  let side_of_lighter_side = function
    | Lighter_executions_feed.Buy -> Types.Buy
    | Lighter_executions_feed.Sell -> Types.Sell
  ;;

  let place_order
    ~token:_
    ~order_type
    ~side
    ~qty
    ~symbol
    ?limit_price
    ?time_in_force
    ?post_only
    ?reduce_only
    ?order_userref
    ?cl_ord_id:_
    ?trigger_price:_
    ?display_qty:_
    ?retry_config:_
    ()
    =
    let is_buy =
      match side with
      | Types.Buy -> true
      | Types.Sell -> false
    in
    let px =
      match limit_price with
      | Some p -> p
      | None ->
        (match order_type with
         | Types.Market ->
           (match Lighter_orderbook_feed.get_best_bid_ask symbol with
            | Some (bid, _, ask, _) -> if is_buy then ask *. 1.05 else bid *. 0.95
            | None ->
              Logging.warn_f ~section "No orderbook data for market order on %s" symbol;
              0.0)
         | _ -> 0.0)
    in
    let tif =
      match time_in_force with
      | Some t -> t
      | None -> Types.GTC
    in
    let post_only_val = Option.value post_only ~default:false in
    let reduce_only_val = Option.value reduce_only ~default:false in
    let px_rounded = Lighter_instruments_feed.round_price_for_symbol symbol px in
    let sz_rounded = Lighter_instruments_feed.round_qty_for_symbol symbol qty in
    Lighter_actions.place_order
      ~symbol
      ~is_buy
      ~qty:sz_rounded
      ~price:px_rounded
      ?order_userref
      ~order_type
      ~tif
      ~post_only:post_only_val
      ~reduce_only:reduce_only_val
      ()
    >|= function
    | Ok res -> Ok res
    | Error msg -> Error msg
  [@@ocaml.doc
    " Places an order; rounds price/qty to the instrument's tick and lot sizes before\n\
    \      submission. "]
  ;;

  let amend_order
    ~token:_
    ~order_id
    ?cl_ord_id:_
    ?qty
    ?limit_price
    ?post_only:_
    ?reduce_only:_
    ?time_in_force:_
    ?trigger_price:_
    ?display_qty:_
    ?symbol
    ?retry_config:_
    ()
    =
    let existing = Lighter_executions_feed.find_order_everywhere order_id in
    let sym =
      match symbol with
      | Some s -> s
      | None ->
        (match existing with
         | Some o -> o.symbol
         | None -> "")
    in
    if sym = ""
    then Lwt.return (Error "Cannot amend: symbol unknown and order not found")
    else if Option.is_none existing
    then Lwt.return (Error (Printf.sprintf "Order not found for amendment: %s" order_id))
    else (
      let new_qty =
        match qty with
        | Some q -> Lighter_instruments_feed.round_qty_for_symbol sym q
        | None ->
          (match existing with
           | Some o -> o.order_qty
           | None -> 0.0)
      in
      let new_price =
        match limit_price with
        | Some p -> Lighter_instruments_feed.round_price_for_symbol sym p
        | None ->
          (match existing with
           | Some o ->
             (match o.limit_price with
              | Some p -> p
              | None -> 0.0)
           | None -> 0.0)
      in
      Lighter_actions.modify_order ~symbol:sym ~order_id ~new_qty ~new_price
      >|= function
      | Ok res -> Ok res
      | Error msg -> Error msg)
  [@@ocaml.doc
    " Amends qty/price of an existing order in place, without a cancel-and-replace \
     cycle. "]
  ;;

  let cancel_orders
    ~token:_
    ?order_ids
    ?cl_ord_ids:_
    ?order_userrefs:_
    ?symbol
    ?retry_config:_
    ()
    =
    let ids =
      match order_ids with
      | Some ids -> ids
      | None -> []
    in
    if ids = []
    then Lwt.return (Error "No order IDs to cancel")
    else (
      let results =
        Lwt_list.map_s
          (fun order_id ->
            let sym =
              match symbol with
              | Some s -> s
              | None ->
                (match Lighter_executions_feed.find_order_everywhere order_id with
                 | Some o -> o.symbol
                 | None -> "")
            in
            if sym = ""
            then
              Lwt.return
                (Error (Printf.sprintf "Cannot cancel %s: symbol unknown" order_id))
            else Lighter_actions.cancel_order ~symbol:sym ~order_id)
          ids
      in
      results
      >|= fun res_list ->
      let successes =
        List.filter_map
          (function
            | Ok r -> Some r
            | Error _ -> None)
          res_list
      in
      let errors =
        List.filter_map
          (function
            | Error msg -> Some msg
            | Ok _ -> None)
          res_list
      in
      if errors = [] then Ok successes else Error (String.concat "; " errors))
  [@@ocaml.doc
    " Cancels a list of orders, resolving each symbol from the executions feed when not\n\
    \      supplied. "]
  ;;

  let subscribe_orderbook ~symbols = Lighter_ws.subscribe_public_orderbook ~symbols
  let get_top_of_book ~symbol = Lighter_orderbook_feed.get_best_bid_ask symbol

  let get_top_of_book_into ~symbol buf =
    Lighter_orderbook_feed.get_best_bid_ask_into symbol buf
  ;;

  let get_top_of_book_fast ~symbol = Lighter_orderbook_feed.get_best_bid_ask_fast symbol
  let has_orderbook_data ~symbol = Lighter_orderbook_feed.has_orderbook_data symbol
  let get_tradeable_balance ~asset = Lighter_balances.get_balance asset

  let get_tradeable_balance_fast ~asset =
    let store = Lighter_balances.get_balance_store asset in
    fun () -> Lighter_balances.BalanceStore.get_balance store
  ;;

  let get_available_balance_fast = get_tradeable_balance_fast
  let get_balance_age_fast ~asset:_ () = None
  let get_balance_updated_at ~asset:_ = None
  let get_balance_updated_at_fast ~asset:_ () = None

  (* Account-wide on Lighter: the open-orders snapshot covers every symbol. *)
  let resync_market_state ~symbol:_ () = !resync_open_orders_hook ()
  let get_total_balance ~asset = Lighter_balances.get_balance asset
  let get_staked_balance ~asset:_ = 0.0
  let get_all_balances () = Lighter_balances.get_all_balances ()

  let get_open_order ~symbol ~order_id =
    match Lighter_executions_feed.get_open_order symbol order_id with
    | Some o ->
      Some
        { Types.order_id = o.order_id
        ; symbol = o.symbol
        ; market = Types.Perp
        ; side = side_of_lighter_side o.side
        ; qty = o.order_qty
        ; cum_qty = o.cum_qty
        ; remaining_qty = o.remaining_qty
        ; limit_price = o.limit_price
        ; status = status_of_lighter_status o.order_status
        ; user_ref = o.order_userref
        ; reduce_only = o.order_reduce_only
        ; cl_ord_id = o.cl_ord_id
        }
    | None -> None
  ;;

  let get_open_orders ~symbol =
    let orders = Lighter_executions_feed.get_open_orders symbol in
    List.map
      (fun (o : Lighter_executions_feed.open_order) ->
        { Types.order_id = o.order_id
        ; symbol = o.symbol
        ; market = Types.Perp
        ; side = side_of_lighter_side o.side
        ; qty = o.order_qty
        ; cum_qty = o.cum_qty
        ; remaining_qty = o.remaining_qty
        ; limit_price = o.limit_price
        ; status = status_of_lighter_status o.order_status
        ; user_ref = o.order_userref
        ; reduce_only = o.order_reduce_only
        ; cl_ord_id = o.cl_ord_id
        })
      orders
  ;;

  let get_all_orders_for_asset ~asset =
    let all_symbols = Lighter_executions_feed.get_all_symbols () in
    let matching =
      List.filter
        (fun symbol -> symbol = asset || Lighter_types.base_coin symbol = asset)
        all_symbols
    in
    List.concat_map (fun symbol -> get_open_orders ~symbol) matching
  ;;

  let fold_open_orders ~symbol ~init ~f =
    Lighter_executions_feed.fold_open_orders
      symbol
      ~init
      ~f:(fun acc (o : Lighter_executions_feed.open_order) ->
        f
          acc
          { Types.order_id = o.order_id
          ; symbol = o.symbol
          ; market = Types.Perp
          ; side = side_of_lighter_side o.side
          ; qty = o.order_qty
          ; cum_qty = o.cum_qty
          ; remaining_qty = o.remaining_qty
          ; limit_price = o.limit_price
          ; status = status_of_lighter_status o.order_status
          ; user_ref = o.order_userref
          ; reduce_only = o.order_reduce_only
          ; cl_ord_id = o.cl_ord_id
          })
  ;;

  let iter_open_orders_fast ~symbol f =
    Lighter_executions_feed.fold_open_orders
      symbol
      ~init:()
      ~f:(fun () (o : Lighter_executions_feed.open_order) ->
        let limit_price =
          match o.limit_price with
          | Some p -> p
          | None -> 0.0
        in
        let side_str =
          match o.side with
          | Lighter_executions_feed.Buy -> "buy"
          | Sell -> "sell"
        in
        f o.order_id limit_price o.remaining_qty side_str o.order_userref)
  ;;

  let get_open_orders_generation ~symbol:_ =
    Lighter_executions_feed.get_orders_generation ()
  ;;

  let drain_open_order_changes ~symbol =
    Lighter_executions_feed.drain_open_order_changes ~symbol
  ;;

  let get_execution_feed_position ~symbol =
    Lighter_executions_feed.get_current_position symbol
  ;;

  let get_execution_feed_position_fast ~symbol =
    Lighter_executions_feed.get_current_position_fast symbol
  ;;

  let has_execution_data ~symbol = Lighter_executions_feed.has_execution_data symbol

  let has_execution_data_fast ~symbol =
    Lighter_executions_feed.has_execution_data_fast symbol
  ;;

  let read_execution_events ~symbol ~start_pos =
    let events = Lighter_executions_feed.read_execution_events symbol start_pos in
    List.map
      (fun (e : Lighter_executions_feed.execution_event) ->
        { Types.order_id = e.order_id
        ; market = Types.Perp
        ; order_status = status_of_lighter_status e.order_status
        ; limit_price = e.limit_price
        ; side = side_of_lighter_side e.side
        ; remaining_qty = max 0.0 (e.order_qty -. e.cum_qty)
        ; filled_qty = e.cum_qty
        ; avg_price = e.avg_price
        ; timestamp = e.timestamp
        ; venue_time = 0.0
        ; is_amended = e.is_amended
        ; cl_ord_id = e.cl_ord_id
        ; fee = None
        ; is_maker = None
        })
      events
  ;;

  let iter_execution_events ~symbol ~start_pos f =
    Lighter_executions_feed.iter_execution_events
      symbol
      start_pos
      (fun (e : Lighter_executions_feed.execution_event) ->
         f
           { Types.order_id = e.order_id
           ; market = Types.Perp
           ; order_status = status_of_lighter_status e.order_status
           ; limit_price = e.limit_price
           ; side = side_of_lighter_side e.side
           ; remaining_qty = max 0.0 (e.order_qty -. e.cum_qty)
           ; filled_qty = e.cum_qty
           ; avg_price = e.avg_price
           ; timestamp = e.timestamp
           ; venue_time = 0.0
           ; is_amended = e.is_amended
           ; cl_ord_id = e.cl_ord_id
           ; fee = None
           ; is_maker = None
           })
  ;;

  let get_orderbook_position ~symbol = Lighter_orderbook_feed.get_current_position symbol

  let get_orderbook_position_fast ~symbol =
    Lighter_orderbook_feed.get_current_position_fast symbol
  ;;

  let read_orderbook_events ~symbol ~start_pos =
    let events = Lighter_orderbook_feed.read_orderbook_events symbol start_pos in
    List.map
      (fun (ob : Lighter_orderbook_feed.orderbook) ->
        let map_levels levels =
          Array.map (fun (l : Lighter_orderbook_feed.level) -> l.price, l.size) levels
        in
        { Types.bids = map_levels ob.bids
        ; asks = map_levels ob.asks
        ; timestamp = ob.timestamp
        })
      events
  ;;

  let iter_orderbook_events ~symbol ~start_pos f =
    Lighter_orderbook_feed.iter_orderbook_events
      symbol
      start_pos
      (fun (ob : Lighter_orderbook_feed.orderbook) ->
         let map_levels levels =
           Array.map (fun (l : Lighter_orderbook_feed.level) -> l.price, l.size) levels
         in
         f
           { Types.bids = map_levels ob.bids
           ; asks = map_levels ob.asks
           ; timestamp = ob.timestamp
           })
  ;;

  let iter_top_of_book_events ~symbol ~start_pos f =
    Lighter_orderbook_feed.iter_orderbook_events
      symbol
      start_pos
      (fun (ob : Lighter_orderbook_feed.orderbook) ->
         if Array.length ob.bids > 0 && Array.length ob.asks > 0
         then (
           let bid = ob.bids.(0) in
           let ask = ob.asks.(0) in
           f bid.price bid.size ask.price ask.size))
  [@@ocaml.doc " Iterates best bid/ask (price, size) per snapshot since [start_pos]. "]
  ;;

  [@@@ocaml.text
    " Instrument spec queries: tick/lot increments, minimums, and rounding. "]

  let get_price_increment ~symbol = Lighter_instruments_feed.get_price_increment symbol
  let get_qty_increment ~symbol = Lighter_instruments_feed.get_qty_increment symbol
  let get_qty_min ~symbol = Lighter_instruments_feed.get_qty_min symbol

  let round_price ~symbol ~price =
    Lighter_instruments_feed.round_price_for_symbol symbol price
  ;;

  let get_fees ~symbol =
    match Hashtbl.find_opt fee_cache symbol with
    | Some (maker, taker) -> Some maker, Some taker
    | None ->
      (match Lighter_instruments_feed.lookup_info symbol with
       | Some info ->
         Hashtbl.replace fee_cache symbol (info.maker_fee, info.taker_fee);
         Some info.maker_fee, Some info.taker_fee
       | None -> None, None)
  ;;

  let decode_frame content =
    try ignore (Lighter_ws.decode_text_frame content) with
    | exn ->
      Logging.warn_f
        ~section:Lighter_ws.section
        "Failed to decode frame: %s"
        (Printexc.to_string exn)
  ;;
end

let wait_for_ws_connected () = Lighter_ws.wait_for_connected ()
[@@ocaml.doc " Blocks until both Lighter WS connections are up. "]
;;

let initialize_signer () =
  let section = "lighter_startup" in
  let private_key =
    match Sys.getenv_opt "LIGHTER_API_PRIVATE_KEY" |> Option.map String.trim with
    | Some k when k <> "" -> k
    | _ -> failwith "LIGHTER_API_PRIVATE_KEY env var is required"
  in
  let api_key_index =
    match Sys.getenv_opt "LIGHTER_API_KEY_INDEX" |> Option.map String.trim with
    | Some s ->
      (try int_of_string s with
       | _ -> 0)
    | None -> 0
  in
  let account_index =
    match Sys.getenv_opt "LIGHTER_ACCOUNT_INDEX" |> Option.map String.trim with
    | Some s ->
      (try int_of_string s with
       | _ -> 0)
    | None -> 0
  in
  let base_url = Lighter_endpoints.api_base_url in
  match
    Lighter_signer.initialize
      ~base_url
      ~private_key
      ~key_index:api_key_index
      ~acct_index:account_index
  with
  | Ok () ->
    Logging.info_f ~section "Lighter signer initialized successfully";
    Lighter_signer.initialize_nonce ~base_url ~api_key_index ~account_index ()
  | Error msg ->
    Logging.error_f ~section "Failed to initialize Lighter signer: %s" msg;
    Lwt.return_unit
;;

let initialize_instruments ~symbols =
  let base_url = Lighter_endpoints.api_base_url in
  Lighter_instruments_feed.fetch_and_initialize ~base_url ~required_symbols:symbols
[@@ocaml.doc
  " Fetches instrument metadata over REST for [symbols] into the instruments feed. "]
;;

let fetch_open_orders ?(quiet = false) () =
  let section = if quiet then "lighter_resync" else "lighter_startup" in
  let requested_at = Unix.gettimeofday () in
  let account_index =
    match Sys.getenv_opt "LIGHTER_ACCOUNT_INDEX" |> Option.map String.trim with
    | Some s ->
      (try int_of_string s with
       | _ -> 0)
    | None -> 0
  in
  let base_url = Lighter_endpoints.api_base_url in
  let token = Lighter_signer.get_auth_token () in
  let url =
    Printf.sprintf
      "%s/api/v1/accountActiveOrders?account_index=%d&auth=%s"
      base_url
      account_index
      token
  in
  Lwt.catch
    (fun () ->
      let uri = Uri.of_string url in
      let __ppx_lwt_0 = Cohttp_lwt_unix.Client.get uri in
      Lwt.backtrace_bind
        "src/integrations/venues/lighter/lighter_module.ml"
        529
        (fun exn ->
          try Lwt.reraise exn with
          | exn -> exn)
        __ppx_lwt_0
        (fun (resp, body) ->
          let status = Cohttp.Response.status resp |> Cohttp.Code.code_of_status in
          let __ppx_lwt_0 = Cohttp_lwt.Body.to_string body in
          Lwt.backtrace_bind
            "src/integrations/venues/lighter/lighter_module.ml"
            531
            (fun exn ->
              try Lwt.reraise exn with
              | exn -> exn)
            __ppx_lwt_0
            (fun body_str ->
              if status < 200 || status >= 300
              then (
                Logging.error_f
                  ~section
                  "openOrders request failed: HTTP %d (body=%s)"
                  status
                  (if String.length body_str > 200
                   then String.sub body_str 0 200 ^ "..."
                   else body_str);
                Lighter_executions_feed.set_startup_snapshot_done ();
                Lwt.return_unit)
              else (
                let trimmed = String.trim body_str in
                if trimmed = "" || trimmed = "{}" || trimmed = "[]"
                then (
                  (if quiet then Logging.debug_f else Logging.info_f)
                    ~section
                    "No open orders on Lighter (empty response)";
                  Lighter_executions_feed.set_startup_snapshot_done ();
                  Lwt.return_unit)
                else (
                  let json = Yojson.Safe.from_string trimmed in
                  let code_ok =
                    let open Yojson.Safe.Util in
                    match member "code" json with
                    | `Null -> true
                    | `Int n -> n = 200
                    | `String s ->
                      (try int_of_string (String.trim s) = 200 with
                       | _ -> false)
                    | _ -> true
                  in
                  if not code_ok
                  then (
                    Logging.error_f
                      ~section
                      "openOrders response code is not 200 - keeping tracked orders";
                    Lighter_executions_feed.set_startup_snapshot_done ();
                    Lwt.return_unit)
                  else (
                    Lighter_executions_feed.handle_snapshot ~since:requested_at json;
                    Lighter_executions_feed.set_startup_snapshot_done ();
                    Logging.debug_f ~section "Fetched and injected open orders";
                    Lwt.return_unit))))))
    (fun exn ->
      Logging.error_f ~section "Failed to fetch open orders: %s" (Printexc.to_string exn);
      Lighter_executions_feed.set_startup_snapshot_done ();
      Lwt.return_unit)
[@@ocaml.doc
  " Pulls open orders for the account over REST and feeds them into the executions feed to\n\
  \    reconcile state after a reconnect. "]
;;

let fetch_balances ?(quiet = false) () =
  let section = if quiet then "lighter_resync" else "lighter_startup" in
  let account_index =
    match Sys.getenv_opt "LIGHTER_ACCOUNT_INDEX" |> Option.map String.trim with
    | Some s ->
      (try int_of_string s with
       | _ -> 0)
    | None -> 0
  in
  let base_url = Lighter_endpoints.api_base_url in
  let url = Printf.sprintf "%s/api/v1/account?by=index&value=%d" base_url account_index in
  Lwt.catch
    (fun () ->
      let uri = Uri.of_string url in
      let __ppx_lwt_0 = Cohttp_lwt_unix.Client.get uri in
      Lwt.backtrace_bind
        "src/integrations/venues/lighter/lighter_module.ml"
        580
        (fun exn ->
          try Lwt.reraise exn with
          | exn -> exn)
        __ppx_lwt_0
        (fun (resp, body) ->
          let status = Cohttp.Response.status resp |> Cohttp.Code.code_of_status in
          let __ppx_lwt_0 = Cohttp_lwt.Body.to_string body in
          Lwt.backtrace_bind
            "src/integrations/venues/lighter/lighter_module.ml"
            582
            (fun exn ->
              try Lwt.reraise exn with
              | exn -> exn)
            __ppx_lwt_0
            (fun body_str ->
              if status < 200 || status >= 300
              then (
                Logging.error_f
                  ~section
                  "Lighter account request failed: HTTP %d (body=%s)"
                  status
                  (if String.length body_str > 300
                   then String.sub body_str 0 300 ^ "..."
                   else body_str);
                Lwt.return_unit)
              else (
                let trimmed = String.trim body_str in
                (if quiet then Logging.debug_f else Logging.info_f)
                  ~section
                  "Lighter account response: %s"
                  (if String.length trimmed > 500
                   then String.sub trimmed 0 500 ^ "..."
                   else trimmed);
                let json = Yojson.Safe.from_string trimmed in
                Lighter_positions.process_rest_account json;
                let open Yojson.Safe.Util in
                let accounts =
                  try member "accounts" json |> to_list with
                  | _ -> []
                in
                match accounts with
                | [] ->
                  Logging.error_f ~section "Lighter account response has no accounts";
                  Lwt.return_unit
                | account :: _ ->
                  let assets =
                    try member "assets" account |> to_list with
                    | _ -> []
                  in
                  let assets_assoc =
                    List.map
                      (fun asset_json ->
                        let asset_id =
                          try member "asset_id" asset_json |> to_int |> string_of_int with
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
                  let final_assets =
                    if has_positive_usdc_in_assets
                    then assets_assoc
                    else (
                      let collateral = Option.value collateral_opt ~default:0.0 in
                      let available = Option.value available_opt ~default:0.0 in
                      let usdc_balance = max collateral available in
                      if Option.is_some collateral_opt || Option.is_some available_opt
                      then (
                        Logging.info_f
                          ~section
                          "Unified account detected: injecting USDC from account-level \
                           collateral=%.6f available=%.6f -> %.6f"
                          collateral
                          available
                          usdc_balance;
                        let other_assets =
                          List.filter
                            (fun (_id, aj) -> not (is_usdc_asset aj))
                            assets_assoc
                        in
                        (* Include zero so a fully withdrawn unified balance clears the
                           cached USDC instead of retaining stale buying power. *)
                        other_assets
                        @ [ ( "3"
                            , `Assoc
                                [ "symbol", `String "USDC"
                                ; "asset_id", `Int 3
                                ; "balance", `String (Printf.sprintf "%.6f" usdc_balance)
                                ; "locked_balance", `String "0.000000"
                                ] )
                          ])
                      else assets_assoc)
                  in
                  let synthetic_json =
                    `Assoc
                      [ "type", `String "snapshot/account_all_assets"
                      ; ( "channel"
                        , `String (Printf.sprintf "account_all_assets/%d" account_index) )
                      ; "account_all", `Assoc [ "assets", `Assoc final_assets ]
                      ]
                  in
                  Lighter_balances.process_market_data synthetic_json;
                  let usdc_bal = Lighter_balances.get_balance "USDC" in
                  (if quiet then Logging.debug_f else Logging.info_f)
                    ~section
                    "Lighter balances fetched via REST: USDC=%.6f (%d assets from array, \
                     %d total injected)"
                    usdc_bal
                    (List.length assets)
                    (List.length final_assets);
                  Lwt.return_unit))))
    (fun exn ->
      Logging.error_f
        ~section
        "Failed to fetch Lighter balances: %s"
        (Printexc.to_string exn);
      Lwt.return_unit)
[@@ocaml.doc
  " Fetches all asset balances, positions, and margin via the REST API. Seeds them at\n\
  \    startup and re-seeds on the periodic resync (see [start_account_resync]); [quiet]\n\
  \    demotes the per-refresh log. Handles unified accounts (USDC is account-level\n\
  \    collateral) and split accounts (USDC is in the assets array). "]
;;

(** Deadline for one REST call inside a resync pass. A bare [Cohttp_lwt_unix.Client.get]
    can stay pending forever on a half-open socket; the loop below is the only source of
    position and open-order truth after startup, so a call that never returns would freeze
    it for the life of the process. *)
let resync_call_timeout_s = 20.0

let with_resync_guard ?(timeout_s = resync_call_timeout_s) label f =
  Lwt.catch
    (fun () -> Lwt_unix.with_timeout timeout_s f)
    (fun exn ->
      let reason =
        match exn with
        | Lwt_unix.Timeout -> Printf.sprintf "timed out after %.0fs" timeout_s
        | exn -> Printexc.to_string exn
      in
      Logging.error_f
        ~section:"lighter_resync"
        "Lighter resync pass (%s) failed: %s"
        label
        reason;
      Lwt.return_unit)
[@@ocaml.doc
  " Runs one bounded resync step. Never raises: the caller must be able to re-arm."]
;;

(* One snapshot at a time: a failed amend nudges this from every tick of every symbol. *)
let open_orders_resync_running = Atomic.make false

let () =
  resync_open_orders_hook
  := fun () ->
       if not (Atomic.exchange open_orders_resync_running true)
       then
         Lwt.async (fun () ->
           Lwt.finalize
             (fun () ->
               with_resync_guard "open orders" (fun () ->
                 fetch_open_orders ~quiet:true ()))
             (fun () ->
               Atomic.set open_orders_resync_running false;
               Lwt.return_unit))
;;

(** Periodic REST re-seed of the account snapshot. [account_all] frames are the only live
    position source after startup, so a dropped frame otherwise leaves positions stale
    until a restart. Open orders are re-read in the same pass: it both restores a cache
    lost to a bad snapshot and supplies the second look that confirms a missed order.

    The next pass is armed before the current one runs and each call is independently
    bounded, so a hung request costs one pass instead of the loop. *)
let start_account_resync ?(interval_s = 60.0) () =
  let rec loop () =
    Lwt_unix.sleep interval_s
    >>= fun () ->
    (* Arm first: nothing below may be able to stop the schedule. *)
    Lwt.async loop;
    with_resync_guard "balances" (fun () -> fetch_balances ~quiet:true ())
    >>= fun () ->
    with_resync_guard "open orders" (fun () -> fetch_open_orders ~quiet:true ())
  in
  Lwt.async loop
;;

let () = Exchange.Registry.register (module Lighter_impl)
let () = Exchange.Oracle.Registry.register (module Lighter_oracle)

(** Register the optional perp capabilities when this module loads. *)
let () =
  let module Registry = Dio_exchange.Exchange_intf.Registry in
  Registry.register_market_context (module Lighter_market_context.Impl);
  Registry.register_capital_reservation (module Lighter_capital_reservation.Impl)
;;

let () =
  Concurrency.Parse_worker.register_venue_decoder
    ~venue:"lighter"
    Lighter_impl.decode_frame
;;
