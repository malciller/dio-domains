(** Hyperliquid funding-payment parsing and startup history reconciliation.

    REST [userFunding] rows and WebSocket [userFundings] rows share one event ID:
    [coin + millisecond timestamp]. Backfill can therefore publish alongside the live
    stream without double-counting. *)

open Lwt.Infix

let section = "hyperliquid_funding_history"

let float_of_json = function
  | `Float f -> Some f
  | `Int i -> Some (float_of_int i)
  | `Intlit s | `String s -> (try Some (float_of_string s) with | _ -> None)
  | _ -> None
;;

let publish_row (row : Yojson.Safe.t) =
  let open Yojson.Safe.Util in
  let delta =
    match row |> member "delta" with
    | `Assoc _ as d -> Some d
    | _ -> None
  in
  let field name alternate =
    match delta with
    | Some d ->
      (match d |> member alternate with
       | `Null -> row |> member name
       | v -> v)
    | None -> row |> member name
  in
  try
    let coin = field "coin" "coin" |> to_string |> String.trim in
    let amount_json = field "funding" "usdc" in
    let amount =
      match float_of_json amount_json with
      | Some f -> f
      | None -> 0.0
    in
    let time_s =
      match float_of_json (row |> member "time") with
      | Some t when t > 1e12 -> t /. 1000.0
      | Some t -> t
      | None -> Unix.gettimeofday ()
    in
    if String.equal coin "" || amount = 0.0 || not (Float.is_finite amount)
    then false
    else (
      let time_ms = int_of_float ((time_s *. 1000.0) +. 0.5) in
      Concurrency.Funding_event_bus.publish
        { Concurrency.Funding_event_bus.venue = "hyperliquid"
        ; coin
        ; amount
        ; timestamp = time_s
        ; id = Printf.sprintf "hl:%s:%d" coin time_ms
        };
      true)
  with
  | _ -> false
;;

let publish_rows = function
  | `List rows ->
    List.fold_left (fun n row -> if publish_row row then n + 1 else n) 0 rows
  | _ -> 0
;;

let fetch_page ~testnet ~wallet ~start_ms ~end_ms () =
  let base_url =
    if testnet
    then "https://api.hyperliquid-testnet.xyz"
    else "https://api.hyperliquid.xyz"
  in
  let url = Uri.of_string (base_url ^ "/info") in
  let body =
    `Assoc
      [ "type", `String "userFunding"
      ; "user", `String wallet
      ; "startTime", `Intlit (Int64.to_string start_ms)
      ; "endTime", `Intlit (Int64.to_string end_ms)
      ]
    |> Yojson.Safe.to_string
    |> Cohttp_lwt.Body.of_string
  in
  let headers = Cohttp.Header.init_with "Content-Type" "application/json" in
  Lwt.catch
    (fun () ->
      Lwt_unix.with_timeout 10.0 (fun () ->
        Cohttp_lwt_unix.Client.post ~headers ~body url
        >>= fun (resp, resp_body) ->
        let status = Cohttp.Response.status resp |> Cohttp.Code.code_of_status in
        if status < 200 || status >= 300
        then Lwt.return (Error (Printf.sprintf "HTTP %d" status))
        else
          Cohttp_lwt.Body.to_string resp_body
          >|= fun body_str ->
          (try
             let json = Yojson.Safe.from_string body_str in
             let rows = match json with `List rows -> rows | _ -> [] in
             ignore (publish_rows (`List rows));
             let count = List.length rows in
             let last_ms =
               List.fold_left
                 (fun acc row ->
                   match float_of_json (Yojson.Safe.Util.member "time" row) with
                   | Some t when t > 1e12 -> Float.max acc t
                   | Some t -> Float.max acc (t *. 1000.0)
                   | None -> acc)
                 0.0
                 rows
             in
             let last_ms =
               if last_ms > 0.0 then Some (Int64.of_float last_ms) else None
             in
             Ok (count, last_ms)
           with
           | exn -> Error (Printexc.to_string exn))))
    (fun exn -> Lwt.return (Error (Printexc.to_string exn)))
;;

let backfill ~testnet ?(lookback_hours = 720.0) ?(max_pages = 40) () =
  match Sys.getenv_opt "HYPERLIQUID_WALLET_ADDRESS" with
  | None | Some "" -> Lwt.return_unit
  | Some wallet ->
    let wallet = String.trim wallet in
    let now_ms = Int64.of_float (Unix.gettimeofday () *. 1000.0) in
    let lookback_ms = Int64.of_float (lookback_hours *. 3600.0 *. 1000.0) in
    let initial_start = Int64.sub now_ms lookback_ms in
    let rec loop page start_ms =
      if page >= max_pages || start_ms >= now_ms
      then Lwt.return_unit
      else
        fetch_page ~testnet ~wallet ~start_ms ~end_ms:now_ms ()
        >>= function
        | Error msg ->
          Logging.warn_f ~section "Funding backfill page %d failed: %s" page msg;
          Lwt.return_unit
        | Ok (0, _) -> Lwt.return_unit
        | Ok (count, last_ms) ->
          Logging.info_f
            ~section
            "Funding backfill page %d received %d event(s)"
            page
            count;
          if count < 500
          then Lwt.return_unit
          else (
            match last_ms with
            | Some last_ms when last_ms > start_ms ->
              loop (page + 1) last_ms
            | _ -> Lwt.return_unit)
    in
    loop 0 initial_start
;;
