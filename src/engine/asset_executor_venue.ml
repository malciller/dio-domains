(** Production venue adapter for the out-of-process account executor.

    The executor service calls this record's operations from its own process.
    Each operation maps the canonical [Runtime_protocol.intent_kind] directly
    onto the venue's [Exchange.S] order API. *)

module Exchange = Dio_exchange.Exchange_intf
module Types = Exchange.Types
open Dio_runtime
open Runtime_protocol

let protocol_side = function
  | Types.Buy -> Buy
  | Types.Sell -> Sell
;;

let venue_order_of_exchange ~symbol ~price ~qty (o : Types.open_order)
  : Runtime_executor.venue_order
  =
  let state =
    match o.status with
    | Types.New | Types.PartiallyFilled | Types.Pending | Types.Unknown _ ->
      Runtime_executor.Open
    | Types.Filled -> Runtime_executor.Filled
    | Types.Canceled | Types.Expired | Types.Rejected -> Runtime_executor.Cancelled
  in
  { Runtime_executor.order_id = o.order_id
  ; client_order_id = Option.value o.cl_ord_id ~default:""
  ; symbol = if String.equal o.symbol "" then symbol else o.symbol
  ; side = protocol_side o.side
  ; price = Option.value o.limit_price ~default:price
  ; qty = if o.qty > 0.0 then o.qty else qty
  ; state
  }
;;

let of_exchange
      ?(token = fun () -> Asset_auth.token ())
      ~exchange
      ~symbol
      ()
  : Runtime_executor.venue
  =
  let exchange = Config.normalize_exchange exchange in
  let resolve_token () = Option.value (token ()) ~default:"" in
  let lookup_client cid =
    match Exchange.Registry.get exchange with
    | None -> Error ("Exchange '" ^ exchange ^ "' not found in registry")
    | Some (module Ex : Exchange.S) ->
      (try
         match
           List.find_opt
             (fun (o : Types.open_order) ->
               match o.cl_ord_id with
               | Some c -> String.equal c cid
               | None -> false)
             (Ex.get_open_orders ~symbol)
         with
         | Some o ->
           Ok
             (Some
                (venue_order_of_exchange
                   ~symbol
                   ~price:(Option.value o.limit_price ~default:0.0)
                   ~qty:o.qty
                   o))
         | None -> Ok None
       with
       | exn -> Error (Printexc.to_string exn))
  in
  let lookup_order order_id =
    match Exchange.Registry.get exchange with
    | None -> Error ("Exchange '" ^ exchange ^ "' not found in registry")
    | Some (module Ex : Exchange.S) ->
      (try
         match Ex.get_open_order ~symbol ~order_id with
         | Some o ->
           Ok
             (Some
                (venue_order_of_exchange
                   ~symbol
                   ~price:(Option.value o.limit_price ~default:0.0)
                   ~qty:o.qty
                   o))
         | None -> Ok None
       with
       | exn -> Error (Printexc.to_string exn))
  in
  { Runtime_executor.place =
      (fun ~client_order_id ~symbol ~side ~price ~qty ->
        match Exchange.Registry.get exchange with
        | None -> Error ("Exchange '" ^ exchange ^ "' not found in registry")
        | Some (module Ex : Exchange.S) ->
          let token = resolve_token () in
          let side = match side with Buy -> Types.Buy | Sell -> Types.Sell in
          (try
             match
               Lwt_main.run
                 (Ex.place_order
                    ~token
                    ~order_type:Types.Limit
                    ~side
                    ~qty
                    ~symbol
                    ~limit_price:price
                    ~time_in_force:Types.GTC
                    ~post_only:true
                    ~cl_ord_id:client_order_id
                    ())
             with
             | Ok ack ->
               Ok
                 { Runtime_executor.order_id = ack.order_id
                 ; client_order_id =
                     Option.value ack.cl_ord_id ~default:client_order_id
                 ; symbol
                 ; side = protocol_side side
                 ; price
                 ; qty
                 ; state = Runtime_executor.Open
                 }
             | Error e -> Error e
           with
           | exn -> Error (Printexc.to_string exn)))
  ; cancel =
      (fun ~order_id ->
        match Exchange.Registry.get exchange with
        | None -> Error ("Exchange '" ^ exchange ^ "' not found in registry")
        | Some (module Ex : Exchange.S) ->
          let token = resolve_token () in
          (try
             match
               Lwt_main.run
                 (Ex.cancel_orders
                    ~token
                    ~order_ids:[ order_id ]
                    ~symbol
                    ())
             with
             | Ok _ ->
               Ok
                 { Runtime_executor.order_id = order_id
                 ; client_order_id = ""
                 ; symbol
                 ; side = Buy
                 ; price = 0.0
                 ; qty = 0.0
                 ; state = Runtime_executor.Cancelled
                 }
             | Error e -> Error e
           with
           | exn -> Error (Printexc.to_string exn)))
  ; amend =
      (fun ~order_id ~price ~qty ->
        match Exchange.Registry.get exchange with
        | None -> Error ("Exchange '" ^ exchange ^ "' not found in registry")
        | Some (module Ex : Exchange.S) ->
          let token = resolve_token () in
          (try
             match
               Lwt_main.run
                 (Ex.amend_order
                    ~token
                    ~order_id
                    ~qty
                    ~limit_price:price
                    ~symbol
                    ())
             with
             | Ok ack ->
               Ok
                 { Runtime_executor.order_id = ack.new_order_id
                 ; client_order_id = Option.value ack.cl_ord_id ~default:""
                 ; symbol
                 ; side = Buy
                 ; price
                 ; qty
                 ; state = Runtime_executor.Open
                 }
             | Error e -> Error e
           with
           | exn -> Error (Printexc.to_string exn)))
  ; lookup_client
  ; lookup_order
  }
;;
