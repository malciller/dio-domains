(** Deterministic market/venue simulator for the event-driven asset task.

    Tests drive scripted prices, balances, funding/position events and virtual
    limit-order execution. Fills happen because the test moves the book through
    a resting limit price, never because a live venue threshold happened to be
    crossed. Every outcome is emitted as a normal order event with a contiguous
    sequence number. *)

open Dio_runtime
open Runtime_protocol

type sim_order =
  { effect_id : int64
  ; order_id : string
  ; side : side
  ; price : float
  ; qty : float
  ; mutable remaining : float
  }

type step =
  { cycle : int
  ; price : float
  ; effects : effect list
  ; fills : int
  }

type result =
  { steps : step list
  ; state : Asset_types.t
  ; venue_fills : int
  ; venue_orders : sim_order list
  }

type run =
  { mutable state : Asset_types.t
  ; mutable orders : sim_order list
  ; mutable seq : int64
  ; mutable next_order_id : int
  ; mutable base_balance : float
  ; mutable quote_balance : float
  ; mutable fills : int
  ; mutable pending_events : order_event list
  ; mutable steps : step list
  }

let simulate_fills r (config : Asset_types.config) price =
  let tick = Float.max config.price_increment 0.0 in
  let bid = price -. tick in
  let ask = price +. tick in
  let fills_this = ref 0 in
  let kept = ref [] in
  List.iter
    (fun (o : sim_order) ->
      let crosses =
        match o.side with
        | Buy -> ask <= o.price
        | Sell -> bid >= o.price
      in
      if crosses && o.remaining > 0.0
      then (
        r.seq <- Int64.add r.seq 1L;
        incr fills_this;
        let qty = o.remaining in
        let notional = qty *. o.price in
        let fee = notional *. config.maker_fee in
        (match o.side with
         | Buy ->
           r.base_balance <- r.base_balance +. qty;
           r.quote_balance <- r.quote_balance -. notional -. fee
         | Sell ->
           r.base_balance <- Float.max 0.0 (r.base_balance -. qty);
           r.quote_balance <- r.quote_balance +. notional -. fee);
        r.pending_events
        <- r.pending_events
           @ [ { task_id = r.state.task_id
               ; seq = r.seq
               ; effect_id = o.effect_id
               ; kind = Filled { order_id = o.order_id; qty; price = o.price }
               }
             ])
      else kept := o :: !kept)
    r.orders;
  r.orders <- List.rev !kept;
  r.fills <- r.fills + !fills_this;
  !fills_this
;;

let apply_effects r (config : Asset_types.config) effects =
  let accepted = ref [] in
  List.iter
    (fun (e : effect) ->
      match e.intent with
      | Place { symbol = _; side; price; qty } ->
        r.next_order_id <- r.next_order_id + 1;
        let oid = Printf.sprintf "sim-%d" r.next_order_id in
        let o =
          { effect_id = e.effect_id
          ; order_id = oid
          ; side
          ; price
          ; qty
          ; remaining = qty
          }
        in
        r.orders <- r.orders @ [ o ];
        r.seq <- Int64.add r.seq 1L;
        accepted
        := !accepted
           @ [ { task_id = r.state.task_id
               ; seq = r.seq
               ; effect_id = e.effect_id
               ; kind = Accepted { order_id = oid; client_order_id = oid }
               }
             ]
      | Cancel { symbol = _; order_id } ->
        (match List.find_opt (fun (o : sim_order) -> String.equal o.order_id order_id) r.orders with
         | Some o ->
           r.orders <- List.filter (fun x -> not (String.equal x.order_id order_id)) r.orders;
           r.seq <- Int64.add r.seq 1L;
           accepted
           := !accepted
              @ [ { task_id = r.state.task_id
                  ; seq = r.seq
                  ; effect_id = e.effect_id
                  ; kind = Cancelled { order_id = o.order_id; reason = "sim" }
                  }
                ]
         | None -> ())
      | Amend { symbol = _; order_id; price; qty } ->
        r.orders
        <- List.map
             (fun (o : sim_order) ->
               if String.equal o.order_id order_id
               then { o with price; remaining = qty }
               else o)
             r.orders;
        r.seq <- Int64.add r.seq 1L;
        accepted
        := !accepted
           @ [ { task_id = r.state.task_id
               ; seq = r.seq
               ; effect_id = e.effect_id
               ; kind = Amended { order_id; price; qty }
               }
             ])
    effects;
  ignore config;
  r.pending_events <- r.pending_events @ !accepted
;;

let run_task
      ~(config : Asset_types.config)
      ~(prices : float list)
      ~(initial_base : float)
      ~(initial_quote : float)
      ()
  : result
  =
  let r =
    { state = Asset_types.initial ~id:"sim" config
    ; orders = []
    ; seq = 0L
    ; next_order_id = 0
    ; base_balance = initial_base
    ; quote_balance = initial_quote
    ; fills = 0
    ; pending_events = []
    ; steps = []
    }
  in
  let market_seq = ref 0L in
  List.iteri
    (fun cycle price ->
      let tick = Float.max config.price_increment 0.0 in
      let bid = price -. tick in
      let ask = price +. tick in
      let outcome_events = r.pending_events in
      r.pending_events <- [];
      (* Process acks from the previous cycle before matching resting orders
         against the new book. *)
      let events = ref (List.map (fun e -> Order e) outcome_events) in
      let fills_before = r.fills in
      simulate_fills r config price |> ignore;
      List.iter (fun e -> events := !events @ [ Order e ]) r.pending_events;
      r.pending_events <- [];
      market_seq := Int64.add !market_seq 1L;
      let book_payload =
        Asset_events.encode_payload
          (Asset_events.Book
             { bid
             ; ask
             ; bid_qty = 1.0
             ; ask_qty = 1.0
             ; ts_ns = Int64.mul (Int64.of_int (cycle + 1)) 1_000_000_000L
             })
      in
      events
      := !events
         @ [ Market { source = "market"; seq = !market_seq; payload = book_payload } ];
      let balance_payload =
        Asset_events.encode_payload
          (Asset_events.Balance
             { base = r.base_balance
             ; quote = r.quote_balance
             ; ts_ns = Int64.mul (Int64.of_int (cycle + 1)) 1_000_000_000L
             })
      in
      events
      := !events
         @ [ Market
               { source = "account"
               ; seq = !market_seq
               ; payload = balance_payload
               }
           ];
      let next, effects, _ = Asset_decide.step r.state config !events in
      r.state <- next;
      apply_effects r config effects;
      r.steps
      <- r.steps
         @ [ { cycle; price; effects; fills = r.fills - fills_before } ])
    prices;
  { steps = r.steps
  ; state = r.state
  ; venue_fills = r.fills
  ; venue_orders = r.orders
  }
;;
