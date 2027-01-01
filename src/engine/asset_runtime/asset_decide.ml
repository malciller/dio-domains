(** Deterministic decision transitions for the asset task.

    Every function updates only the owned task state, consumes explicit events,
    and produces semantic effects. There is no I/O, clock read, global lookup or
    hidden mutable state in this module. *)

open Dio_runtime
open Runtime_protocol
open Asset_types
module Expr = Dio_strategies.Strategy_expr

let sources = [ "market"; "account"; "order"; "control"; "venue" ]

let to_proto_side (s : Asset_types.side) : Runtime_protocol.side =
  match s with
  | Asset_types.Buy -> Runtime_protocol.Buy
  | Asset_types.Sell -> Runtime_protocol.Sell
;;

let is_finite x = Float.is_finite x

let round_to inc v =
  if (not (is_finite v)) || inc <= 0.0 || not (is_finite inc)
  then v
  else Float.round (v /. inc) *. inc
;;

let floor_to inc v =
  if (not (is_finite v)) || inc <= 0.0 || not (is_finite inc)
  then v
  else Float.floor (v /. inc +. 1e-9) *. inc
;;

let ceil_to inc v =
  if (not (is_finite v)) || inc <= 0.0 || not (is_finite inc)
  then v
  else Float.ceil (v /. inc -. 1e-9) *. inc
;;

let max_time s ts =
  if Int64.compare ts s.logical_time_ns > 0 then s.logical_time_ns <- ts
;;

let remember_control s c =
  let kept = List.filter (fun x -> not (String.equal x c)) s.seen_control in
  s.seen_control <- List.rev (c :: List.rev kept) |> List.filteri (fun i _ -> i < 16)
;;

let has_outbox_place s side =
  List.exists
    (fun (e : outbox_entry) ->
      match e.intent with
      | Place { side = sd; _ } ->
        (match side, sd with
         | Buy, Buy | Sell, Sell -> true
         | _ -> false)
      | _ -> false)
    s.outbox
;;

let has_order s side =
  List.exists
    (fun (o : order) ->
      (match side, o.side with
       | Buy, Buy | Sell, Sell -> true
       | _ -> false)
      &&
      match o.status with
      | Pending_accept | Open -> true
      | Cancelled | Filled -> false)
    s.open_orders
;;

let find_outbox s effect_id =
  List.find_opt (fun (e : outbox_entry) -> Int64.equal e.effect_id effect_id) s.outbox
;;

let remove_outbox s effect_id =
  s.outbox <- List.filter (fun (e : outbox_entry) -> not (Int64.equal e.effect_id effect_id)) s.outbox
;;

let emit s kind : effect =
  let effect_id = s.next_effect_id in
  s.next_effect_id <- Int64.add effect_id 1L;
  let effect : effect = { effect_id; intent = kind } in
  s.outbox <- s.outbox @ [ { effect_id; intent = kind } ];
  (match kind with
   | Place { side = Sell; price; qty; _ } when price > 0.0 && qty > 0.0 ->
     s.strat.sell_levels
     <- List.filter (fun (p, _) -> Float.abs (p -. price) > 1e-9) s.strat.sell_levels
        @ [ price, qty ]
   | _ -> ());
  effect
;;

let remove_sell_level s price =
  s.strat.sell_levels
  <- List.filter (fun (p, _) -> Float.abs (p -. price) > 1e-9) s.strat.sell_levels
;;

let file_state_get s key default =
  match List.assoc_opt key s.strat.file_state with
  | Some v -> v
  | None -> default
;;

let file_state_set s key value =
  let rest = List.filter (fun (k, _) -> not (String.equal k key)) s.strat.file_state in
  s.strat.file_state <- List.sort (fun (a, _) (b, _) -> String.compare a b) ((key, value) :: rest)
;;

let apply_seed s (sd : Asset_events.seed) =
  s.strat.accumulated_profit <- sd.accumulated_profit;
  s.strat.reserved_base <- sd.reserved_base;
  s.strat.profit_since_skim <- sd.profit_since_skim;
  s.strat.carry_credit_seq <- sd.carry_credit_seq;
  s.strat.recycle_seq <- sd.recycle_seq;
  s.strat.buy_lots <- sd.buy_lots;
  s.strat.applied_fill_ids <- sd.applied_fill_ids;
  s.strat.sell_levels <- sd.sell_levels;
  s.strat.file_state
  <- List.sort (fun (a, _) (b, _) -> String.compare a b) sd.file_state;
  s.strat.overlay_add_index <- sd.overlay_add_index;
  s.strat.overlay_entry <- sd.overlay_entry;
  let seeded_orders =
    List.filter_map
      (fun (order_id, side_s, price, qty) ->
        if String.equal order_id "" || price <= 0.0 || qty <= 0.0
        then None
        else
          let side =
            if String.equal (String.lowercase_ascii side_s) "sell" then Sell else Buy
          in
          Some
            { effect_id = 0L
            ; venue_order_id = Some order_id
            ; side
            ; price
            ; qty
            ; remaining = qty
            ; status = Open
            ; created_ns = s.logical_time_ns
            ; updated_ns = s.logical_time_ns
            })
      sd.open_orders
  in
  s.open_orders <- seeded_orders;
  List.iter
    (fun (_, _, price, qty) ->
      if price > 0.0 && qty > 0.0
      then
        s.strat.sell_levels
        <- List.filter (fun (p, _) -> Float.abs (p -. price) > 1e-9) s.strat.sell_levels
           @ [ price, qty ])
    (List.filter (fun (_, side, _, _) -> String.equal (String.lowercase_ascii side) "sell") sd.open_orders)
;;

let consume_buy_lots s ~price ~qty =
  let rec go remaining profit lots acc =
    if remaining <= 1e-12
    then profit, List.rev_append acc lots
    else
      match lots with
      | [] -> profit, List.rev acc
      | (lot_price, lot_qty) :: rest ->
        let matched = Float.min lot_qty remaining in
        let profit = profit +. ((price -. lot_price) *. matched) in
        let left = lot_qty -. matched in
        let lots = if left > 1e-12 then (lot_price, left) :: rest else rest in
        go (remaining -. matched) profit lots ((lot_price, matched) :: acc)
  in
  let profit, leftover = go qty 0.0 s.strat.buy_lots [] in
  s.strat.buy_lots <- leftover;
  profit
;;

let effects_of_outbox s : effect list =
  List.map
    (fun (e : outbox_entry) -> ({ effect_id = e.effect_id; intent = e.intent } : effect))
    s.outbox
;;

let refresh_phase s =
  if s.risk_halted = None
  then
    match s.book, s.balances with
    | Some _, Some _ ->
      if s.phase = Warming then s.phase <- Trading
    | _ -> ()
;;

let feed_mark s src =
  match List.assoc_opt src s.strat.feed_marks with
  | Some seq -> seq
  | None -> 0L
;;

let note_feed s src seq =
  if Int64.compare seq (feed_mark s src) <= 0
  then false
  else (
    let marks =
      (src, seq)
      :: List.filter (fun (k, _) -> not (String.equal k src)) s.strat.feed_marks
    in
    s.strat.feed_marks <- List.sort (fun (a, _) (b, _) -> String.compare a b) marks;
    true)
;;

let handle_funding s (f : Asset_events.funding) =
  if is_finite f.apr && is_finite f.basis
  then (
    s.strat.funding_apr <- f.apr;
    s.strat.basis <- f.basis;
    s.strat.last_funding_ts <- f.funding_ts_ns;
    max_time s f.funding_ts_ns)
  else s.phase <- Halted "invalid funding"
;;

let handle_position s (p : Asset_events.position) =
  if is_finite p.inventory && is_finite p.entry_price && is_finite p.funding_apr
  then (
    s.strat.inventory <- p.inventory;
    s.strat.funding_apr <- p.funding_apr;
    s.strat.last_position_ts <- p.position_ts_ns;
    max_time s p.position_ts_ns)
  else s.phase <- Halted "invalid position"
;;

let handle_oracle s (o : Asset_events.oracle) =
  max_time s o.oracle_ts_ns;
  if o.active
  then (
    match s.risk_halted with
    | Some r when String.equal r "oracle_inactive" ->
      s.risk_halted <- None;
      (match s.phase with
       | Halted _ -> s.phase <- Warming
       | _ -> ());
      refresh_phase s
    | _ -> ())
  else (
    s.risk_halted <- Some "oracle_inactive";
    s.phase <- Halted "oracle_inactive")
;;

let handle_book s ~seq (b : Asset_events.book) =
  if Int64.compare seq s.market_seq <= 0
  then ()
  else if (not (is_finite b.bid))
          || (not (is_finite b.ask))
          || b.bid <= 0.0
          || b.ask <= 0.0
          || Float.compare b.bid b.ask > 0
  then s.phase <- Halted "invalid book"
  else (
    s.market_seq <- seq;
    s.book <- Some (b.bid, b.ask, b.ts_ns);
    max_time s b.ts_ns;
    match s.anchor_price with
    | Some _ -> ()
    | None ->
      let mid = (b.bid +. b.ask) /. 2.0 in
      s.anchor_price <- Some mid;
    refresh_phase s)
;;

let handle_balance s ~seq (b : Asset_events.balances) =
  if Int64.compare seq s.account_seq <= 0
  then ()
  else if (not (is_finite b.base)) || (not (is_finite b.quote)) || b.base < 0.0 || b.quote < 0.0
  then s.phase <- Halted "invalid balance"
  else (
    s.account_seq <- seq;
    s.balances <- Some (b.base, b.quote, b.ts_ns);
    max_time s b.ts_ns;
    refresh_phase s)
;;

let apply_fill s ~side ~price ~qty (c : config) =
  let fee_rate = if qty > 0.0 then c.maker_fee else 0.0 in
  let notional = price *. qty in
  let fee = notional *. fee_rate in
  match side with
  | Buy ->
    s.position_base <- s.position_base +. qty;
    s.anchor_price <- Some price;
    s.strat.buy_rung_owed <- true;
    if c.base_accumulation && price > 0.0 && qty > 0.0
    then
      s.strat.buy_lots
      <- (List.filteri (fun i _ -> i < 63) s.strat.buy_lots) @ [ price, qty ];
    (match s.balances with
     | Some (base, quote, ts) ->
       s.balances <- Some (base +. qty, quote -. notional -. fee, ts)
     | None -> ());
    s.realized_quote <- s.realized_quote -. fee
  | Sell ->
    s.position_base <- Float.max 0.0 (s.position_base -. qty);
    s.strat.buy_rung_owed <- false;
    remove_sell_level s price;
    (match s.balances with
     | Some (base, quote, ts) ->
       s.balances <- Some (Float.max 0.0 (base -. qty), quote +. notional -. fee, ts)
     | None -> ());
    s.realized_quote <- s.realized_quote +. notional -. fee;
    let matched_profit = consume_buy_lots s ~price ~qty in
    let net = matched_profit -. fee in
    if matched_profit <> 0.0 || net <> 0.0
    then (
      s.strat.accumulated_profit <- s.strat.accumulated_profit +. net;
      s.strat.profit_since_skim <- s.strat.profit_since_skim +. net)
;;

let update_order_by_id s ~order_id f =
  s.open_orders
  <- List.map
       (fun (o : order) ->
         match o.venue_order_id with
         | Some oid when String.equal oid order_id -> f o
         | _ -> o)
       s.open_orders
;;

let remove_order_by_id s order_id =
  s.open_orders
  <- List.filter
       (fun (o : order) ->
         match o.venue_order_id with
         | Some oid -> not (String.equal oid order_id)
         | None -> true)
       s.open_orders
;;

let handle_order s (c : config) (e : order_event) =
  if not (String.equal e.task_id s.task_id)
  then ()
  else if Int64.compare e.seq s.order_event_seq <= 0
  then remove_outbox s e.effect_id (* duplicate outcome still acks a restored outbox *)
  else if Int64.compare s.order_event_seq 0L > 0
          && not (Int64.equal (Int64.add s.order_event_seq 1L) e.seq)
  then s.phase <- Halted (Printf.sprintf "order event gap %Ld -> %Ld" s.order_event_seq e.seq)
  else (
    s.order_event_seq <- e.seq;
    let pending_entry = find_outbox s e.effect_id in
    remove_outbox s e.effect_id;
    match e.kind with
    | Accepted { order_id; client_order_id = _ } ->
      (match pending_entry with
       | Some { intent = Place { side; price; qty; _ }; _ } ->
         let order =
           { effect_id = e.effect_id
           ; venue_order_id = Some order_id
           ; side = (match side with Buy -> Buy | Sell -> Sell)
           ; price
           ; qty
           ; remaining = qty
           ; status = Open
           ; created_ns = s.logical_time_ns
           ; updated_ns = s.logical_time_ns
           }
         in
         s.open_orders <- s.open_orders @ [ order ];
         s.last_order_ack_ns <- Some s.logical_time_ns
       | _ -> ())
    | Rejected { reason } ->
      s.risk_halted <- Some ("order rejected: " ^ reason);
      s.phase <- Halted ("order rejected: " ^ reason)
    | Filled { order_id; qty; price } ->
      (match
         List.find_opt
           (fun (o : order) ->
             match o.venue_order_id with
             | Some oid -> String.equal oid order_id
             | None -> false)
           s.open_orders
       with
       | None -> ()
       | Some o ->
         let fill_key =
           Printf.sprintf "%Ld:%s:%.8g:%.8g" e.seq order_id qty price
         in
         let already_applied =
           List.exists (String.equal fill_key) s.strat.applied_fill_ids
         in
         if already_applied
         then ()
         else (
           let fill_qty = Float.min qty o.remaining in
           if fill_qty > 0.0
           then (
             apply_fill s ~side:o.side ~price ~qty:fill_qty c;
             s.strat.applied_fill_ids
             <- fill_key
                :: List.filteri (fun i _ -> i < 127) s.strat.applied_fill_ids;
             o.remaining <- o.remaining -. fill_qty;
             o.updated_ns <- s.logical_time_ns;
             if o.remaining <= 1e-12
             then (
               o.status <- Filled;
               remove_order_by_id s order_id))))
    | Cancelled { order_id; reason = _ } ->
      (match
         List.find_opt
           (fun (o : order) ->
             match o.venue_order_id with
             | Some oid -> String.equal oid order_id
             | None -> false)
           s.open_orders
       with
       | Some o when o.side = Sell -> remove_sell_level s o.price
       | _ -> ());
      remove_order_by_id s order_id
    | Amended { order_id; price; qty } ->
      let amended_side =
        List.find_map
          (fun (o : order) ->
            match o.venue_order_id with
            | Some oid when String.equal oid order_id -> Some o.side
            | _ -> None)
          s.open_orders
      in
      if amended_side = Some Buy then s.strat.last_buy_limit <- Some price;
      update_order_by_id s ~order_id (fun o ->
        o.price <- price;
        o.qty <- qty;
        o.remaining <- qty;
        o.updated_ns <- s.logical_time_ns;
        o)
    | Reconciled { order_id; detail = _ } ->
      if not
           (List.exists
              (fun (o : order) ->
                match o.venue_order_id with
                | Some oid -> String.equal oid order_id
                | None -> false)
              s.open_orders)
      then ()
    ;
    refresh_phase s)
;;

let market_ts s =
  match s.book with
  | Some (_, _, ts) -> ts
  | None -> s.logical_time_ns
;;

let percent_down anchor pct = anchor *. (1.0 -. (pct /. 100.0))
let percent_up anchor pct = anchor *. (1.0 +. (pct /. 100.0))

let min_order_ok (c : config) qty price =
  qty > 0.0
  && qty >= c.min_qty
  && price > 0.0
  && qty *. price >= c.min_notional
;;

let open_order s side =
  List.find_opt
    (fun (o : order) ->
      (match side, o.side with
       | Buy, Buy | Sell, Sell -> true
       | _ -> false)
      &&
      match o.status with
      | Pending_accept | Open -> true
      | Cancelled | Filled -> false)
    s.open_orders
;;

let outbox_has_amend_for s order_id =
  List.exists
    (fun (e : outbox_entry) ->
      match e.intent with
      | Amend { order_id = oid; _ } -> String.equal oid order_id
      | _ -> false)
    s.outbox
;;

let decide_grid (s : t) (c : config) =
  match s.phase with
  | Trading ->
    (match s.book, s.balances with
     | Some (bid, ask, _), Some (base_bal, quote_bal, _) ->
       let gi = c.grid_interval_pct in
       let owed_sell_price_for base =
         let raw = round_to c.price_increment (percent_up base gi) in
         if is_finite ask && ask > 0.0 then Float.max raw ask else raw
       in
       let companion_sell_price_for base =
         let base =
           match s.anchor_price with
           | Some fill_p
             when fill_p > 0.0
                  && is_finite bid
                  && Float.abs (bid -. fill_p) <= Float.abs bid *. (gi /. 100.0) -> fill_p
           | _ -> base
         in
         owed_sell_price_for base
       in
       let sell_base =
         match s.anchor_price with
         | Some fill_p
           when is_finite bid
                && is_finite fill_p
                && fill_p > 0.0
                && Float.abs (bid -. fill_p) <= Float.abs bid *. (gi /. 100.0) -> fill_p
         | _ -> if is_finite bid && bid > 0.0 then bid else ask
       in
       let raw_sell = owed_sell_price_for sell_base in
       let sell_price =
         if is_finite ask && ask > 0.0 then Float.max raw_sell ask else raw_sell
       in
       let buy_ref = if is_finite bid && bid > 0.0 then bid else ask in
       let raw_buy =
         round_to c.price_increment (percent_down buy_ref gi)
       in
       let buy_price =
         if is_finite bid && bid > 0.0 then Float.min raw_buy bid else raw_buy
       in
       (* After a buy fill, clip the replacement buy below the fill rung until the
          companion sell fills ([buy_rung_cap]). *)
       let buy_price =
         if s.strat.buy_rung_owed
         then
           match s.anchor_price with
           | Some fill when fill > 0.0 ->
             Float.min
               buy_price
               (round_to c.price_increment (percent_down fill gi))
           | _ -> buy_price
         else buy_price
       in
       (* Keep the buy outside the 2*gi zone below the closest resting sell. *)
       let sell_prices =
         List.filter_map
           (fun (o : order) ->
             if o.side = Sell && (o.status = Open || o.status = Pending_accept)
             then Some o.price
             else None)
           s.open_orders
         @ List.filter_map
             (fun (e : outbox_entry) ->
               match e.intent with
               | Place { side = Sell; price; _ } -> Some price
               | Amend { price; order_id; _ } ->
                 (match open_order s Sell with
                  | Some o when Option.equal String.equal o.venue_order_id (Some order_id) ->
                    Some price
                  | _ -> None)
               | _ -> None)
             s.outbox
       in
       let buy_price =
         match sell_prices with
         | [] -> buy_price
         | ps ->
           let closest = List.fold_left Float.min Float.infinity ps in
           Float.min buy_price (closest -. (closest *. (2.0 *. gi /. 100.0)))
       in
       let buy_price =
         if s.strat.buy_rung_owed
         then
           let companion =
             companion_sell_price_for
               (if is_finite bid && bid > 0.0 then bid else ask)
           in
           Float.min
             buy_price
             (companion -. (companion *. (2.0 *. gi /. 100.0)))
         else buy_price
       in
       let open_buy = open_order s Buy in
       let open_sell = open_order s Sell in
       let buy_pending_place = has_outbox_place s Buy in
       let sell_pending_place = has_outbox_place s Sell in
       let qty = c.qty in
       let exposure_ok =
         match c.max_exposure with
         | None -> true
         | Some max_exp -> (s.position_base +. qty) *. buy_price <= max_exp
       in
       let buy_action_effects =
         match open_buy with
         | Some o ->
           (match o.venue_order_id with
            | Some oid
              when (not (outbox_has_amend_for s oid))
                   && buy_price > o.price +. (c.price_increment *. 0.5) ->
              [ emit s
                  (Amend
                     { symbol = c.symbol
                     ; order_id = oid
                     ; price = buy_price
                     ; qty
                     })
              ]
            | _ -> [])
         | None ->
           if buy_pending_place
           then []
           else if
             exposure_ok
             && quote_bal >= (qty *. buy_price *. (1.0 +. c.maker_fee))
             && min_order_ok c qty buy_price
           then
             [ emit s
                 (Place
                    { symbol = c.symbol
                    ; side = Buy
                    ; price = buy_price
                    ; qty
                    })
             ]
           else []
       in
       let open_sell_qty =
         List.fold_left
           (fun acc (o : order) ->
             if o.side = Sell && (o.status = Open || o.status = Pending_accept)
             then acc +. o.remaining
             else acc)
           0.0
           s.open_orders
       in
       let sellable = Float.max 0.0 (base_bal -. open_sell_qty) in
       let sell_mult = Float.min 1.0 (Float.max 0.0 c.sell_mult) in
       let sell_qty = round_to c.qty_increment (sellable *. sell_mult) in
       let resting_buy_limit =
         let candidates =
           (match s.strat.last_buy_limit with Some p -> [ p ] | None -> [])
           @ List.filter_map
               (fun (o : order) ->
                 if o.side = Buy && (o.status = Open || o.status = Pending_accept)
                 then Some o.price
                 else None)
               s.open_orders
           @ List.filter_map
               (fun (e : outbox_entry) ->
                 match e.intent with
                 | Place { side = Buy; price; _ } -> Some price
                 | Amend { price; order_id; _ } ->
                   (match open_order s Buy with
                    | Some o when Option.equal String.equal o.venue_order_id (Some order_id) ->
                      Some price
                    | _ -> None)
                 | _ -> None)
               s.outbox
         in
         List.fold_left (fun acc p -> Float.max acc p) Float.neg_infinity candidates
       in
       let sell_action_effects =
         if sell_pending_place
         then []
         else if
           sell_qty > 0.0
           && s.position_base >= c.min_qty
           && min_order_ok c sell_qty sell_price
           && not
                (open_sell = None
                 && Float.is_finite resting_buy_limit
                 && sell_price <= resting_buy_limit +. 1e-9)
         then
           [ emit s
               (Place
                  { symbol = c.symbol
                  ; side = Sell
                  ; price = sell_price
                  ; qty = sell_qty
                  })
           ]
         else []
       in
       let effects = buy_action_effects @ sell_action_effects in
       s.last_decision_ns <- max (market_ts s) s.logical_time_ns;
       effects
     | _ -> [])
  | Warming | Halted _ -> []
;;

let advance_native_state s key seed =
  s.rng_state
  <- Int64.add
       (Int64.mul s.rng_state 6364136223846793005L)
       (Int64.logxor seed 1442695040888963407L);
  let step = file_state_get s key 0.0 +. 1.0 in
  file_state_set s key step;
  file_state_set s (key ^ ".rng") (Int64.to_float (Int64.shift_right_logical s.rng_state 16))
;;

let string_digest_number s =
  let h = ref 5381 in
  String.iter
    (fun c ->
      h := ((!h lsl 5) + !h) lxor Char.code c;
      h := !h land 0x3fffffff)
    s;
  float_of_int !h
;;

let qualify_hedge_symbol (c : config) exchange_opt symbol =
  match exchange_opt with
  | Some ex when ex <> "" && not (String.equal (String.lowercase_ascii ex) (String.lowercase_ascii c.exchange)) ->
    String.lowercase_ascii ex ^ ":" ^ symbol
  | _ -> symbol
;;

let semi_exchange_symbol_name symbol =
  match String.index_opt symbol ':' with
  | Some i when i > 0 -> String.sub symbol 0 i
  | _ -> ""
;;

let grid_config_with_file_params s (c : config) =
  let positive key default =
    let v = file_state_get s key nan in
    if is_finite v && v > 0.0 then v else default
  in
  let gi =
    positive
      "param.grid_interval"
      (positive "param.grid_interval_pct" c.grid_interval_pct)
  in
  let qty =
    positive "param.qty" (positive "param.qty_override" c.qty)
  in
  { c with grid_interval_pct = gi; qty }
;;

let file_string_get s key default =
  match List.assoc_opt key s.strat.file_strings with
  | Some v -> v
  | None -> default
;;

let file_string_set s key value =
  let rest = List.filter (fun (k, _) -> not (String.equal k key)) s.strat.file_strings in
  s.strat.file_strings <- List.sort (fun (a, _) (b, _) -> String.compare a b) ((key, value) :: rest)
;;

let file_state_key_aliases key =
  if String.length key > 6 && String.equal (String.sub key 0 6) "state."
  then [ key; String.sub key 6 (String.length key - 6) ]
  else [ key; "state." ^ key ]
;;

let file_value_get s key =
  let keys = file_state_key_aliases key in
  let rec find_string = function
    | [] -> None
    | k :: rest ->
      (match List.assoc_opt k s.strat.file_strings with
       | Some v -> Some (Expr.V_string v)
       | None -> find_string rest)
  in
  match find_string keys with
  | Some v -> v
  | None ->
    let rec find_float = function
      | [] -> Expr.V_unset
      | k :: rest ->
        (match List.assoc_opt k s.strat.file_state with
         | Some f -> Expr.V_float f
         | None -> find_float rest)
    in
    find_float keys
;;

let file_remove_key s key =
  let keys = file_state_key_aliases key in
  s.strat.file_state
  <- List.filter (fun (k, _) -> not (List.mem k keys)) s.strat.file_state;
  s.strat.file_strings
  <- List.filter (fun (k, _) -> not (List.mem k keys)) s.strat.file_strings
;;

let file_value_set s key = function
  | Expr.V_string v ->
    file_remove_key s key;
    file_string_set s key v
  | Expr.V_none | Expr.V_unset -> file_remove_key s key
  | Expr.V_float f ->
    file_remove_key s key;
    file_state_set s key f
  | Expr.V_int i ->
    file_remove_key s key;
    file_state_set s key (float_of_int i)
  | Expr.V_bool b ->
    file_remove_key s key;
    file_state_set s key (if b then 1.0 else 0.0)
;;

let count_open s side =
  List.fold_left
    (fun acc (o : order) ->
      if o.side = side && (o.status = Open || o.status = Pending_accept)
      then acc + 1
      else acc)
    0
    s.open_orders
;;

let platform_fact s (c : config) raw_key =
  let key = String.map (fun ch -> if ch = '_' then '.' else ch) raw_key in
  let mid =
    match s.book with
    | Some (bid, ask, _) -> (bid +. ask) /. 2.0
    | None -> nan
  in
  let bid = match s.book with Some (b, _, _) -> b | None -> nan in
  let ask = match s.book with Some (_, a, _) -> a | None -> nan in
  let base_bal = match s.balances with Some (b, _, _) -> b | None -> nan in
  let quote_bal = match s.balances with Some (_, q, _) -> q | None -> nan in
  let reserved_quote = file_state_get s "quote.reserved" 0.0 in
  let in_flight_side side = has_outbox_place s side || has_order s side in
  let b key default =
    match List.assoc_opt key s.strat.file_state with
    | Some f -> f <> 0.0
    | None -> default
  in
  match key with
  | "symbol" -> Expr.V_string c.symbol
  | "base.coin" | "base.coin.name" -> Expr.V_string c.base_asset
  | "quote.coin" | "quote.coin.name" -> Expr.V_string c.quote_asset
  | "exchange" -> Expr.V_string c.exchange
  | "price" -> Expr.V_float mid
  | "bid" -> Expr.V_float bid
  | "ask" -> Expr.V_float ask
  | "asset.balance" -> Expr.V_float base_bal
  | "quote.balance" -> Expr.V_float (quote_bal -. reserved_quote)
  | "quote.balance.reserved" -> Expr.V_float reserved_quote
  | "asset.balance.nan" -> Expr.V_bool (not (is_finite base_bal))
  | "quote.balance.nan" -> Expr.V_bool (not (is_finite quote_bal))
  | "price.nan" -> Expr.V_bool (not (is_finite mid))
  | "check.stale.balance" | "quote.balance.stale" -> Expr.V_bool false
  | "oracle.halted" -> Expr.V_bool (match s.risk_halted with Some _ -> true | None -> s.phase = Halted "oracle_inactive")
  | "open.buy.count" -> Expr.V_int (count_open s Buy)
  | "open.sell.count" -> Expr.V_int (count_open s Sell)
  | "has.pending.buy" -> Expr.V_bool (has_outbox_place s Buy)
  | "has.pending.sell" -> Expr.V_bool (has_outbox_place s Sell)
  | "buy.inflight" -> Expr.V_bool (in_flight_side Buy)
  | "sell.inflight" -> Expr.V_bool (in_flight_side Sell)
  | "buy.balance.ok" ->
    Expr.V_bool
      (is_finite quote_bal
       && quote_bal -. reserved_quote
          >= c.qty *. mid *. (1.0 +. c.maker_fee))
  | "buy.capital.low" | "exposure.high" | "asset.low" | "capital.low" -> Expr.V_bool false
  | "buy.crossing" -> Expr.V_bool false
  | "buy.cooldown" -> Expr.V_bool false
  | "buy.place.should" | "sell.place.should" -> Expr.V_bool false
  | "grid.interval" -> Expr.V_float c.grid_interval_pct
  | "accumulation.buffer" -> Expr.V_float c.accumulation_buffer
  | "maker.fee" -> Expr.V_float c.maker_fee
  | "taker.fee" -> Expr.V_float c.taker_fee
  | "margin.used" | "perp.entry" | "perp.qty" | "perp.margin" | "perp.leverage" ->
    Expr.V_float (file_state_get s key 0.0)
  | "funding.apr" -> Expr.V_float s.strat.funding_apr
  | "basis" -> Expr.V_float s.strat.basis
  | "position.base" -> Expr.V_float s.position_base
  | "realized.quote" -> Expr.V_float s.realized_quote
  | "accumulated.profit" -> Expr.V_float s.strat.accumulated_profit
  | "reserved.base" -> Expr.V_float s.strat.reserved_base
  | _ ->
    if String.length key > 7 && String.sub key 0 7 = "stale."
    then Expr.V_bool false
    else if String.length key > 8 && String.sub key 0 8 = "pending."
    then
      (let name = String.sub key 8 (String.length key - 8) in
       match name with
       | "buy" -> Expr.V_bool (has_outbox_place s Buy || has_order s Buy)
       | "sell" -> Expr.V_bool (has_outbox_place s Sell || has_order s Sell)
       | _ -> Expr.V_bool (b key false))
    else
      (match file_value_get s ("platform." ^ key) with
       | Expr.V_unset -> Expr.V_bool (b key false)
       | v -> v)
;;

let run_file_program s (c : config) (file : Dio_strategies.Strategy_file.t) =
  if s.phase <> Trading
  then []
  else (
    let effects = ref [] in
    let cycle = file_state_get s "file_step" 0.0 +. 1.0 in
    let grid_done = ref false in
    let normalize_phase name =
      String.map
        (fun ch -> if ch = '.' then '_' else ch)
        (String.lowercase_ascii (String.trim name))
    in
    let grid_phases =
      List.map
        normalize_phase
        [ "buy_place_plan"
        ; "buy_place_send"
        ; "buy_place_send_insufficient"
        ; "buy_place_latch_capital_low"
        ; "buy_amend"
        ; "buy_amend_has_sell"
        ; "buy_amend_with_sell"
        ; "buy_amend_no_sell"
        ; "plan_sell_order"
        ; "sell_place"
        ; "sell_place_body"
        ]
    in
    let engine_phase name =
      if
        (not !grid_done)
        && List.exists (String.equal (normalize_phase name)) grid_phases
      then (
        grid_done := true;
        effects := !effects @ decide_grid s (grid_config_with_file_params s c))
    in
    let emit_program_order ~market:_ ~side ~qty ~price ~tif:_ ~reduce_only:_ ~dedup_key =
      let side_l = String.lowercase_ascii (String.trim side) in
      let side_opt =
        match side_l with
        | "buy" -> Some Buy
        | "sell" -> Some Sell
        | _ -> None
      in
      match side_opt with
      | None -> ()
      | Some side ->
        let ref_price =
          match s.book with
          | Some (bid, ask, _) ->
            (match side with
             | Buy -> if price > 0.0 then price else ask
             | Sell -> if price > 0.0 then price else bid)
          | None -> price
        in
        if is_finite ref_price && ref_price > 0.0 && qty > 0.0 then (
          let dedup =
            if String.equal dedup_key ""
            then Printf.sprintf "%s:%s" c.symbol side_l
            else dedup_key
          in
          let sigv = Printf.sprintf "%s|%.12g|%.12g" side_l ref_price qty in
          let prior = file_string_get s ("file.emit." ^ dedup) "" in
          if (not (String.equal prior sigv)) && min_order_ok c qty ref_price
          then (
            file_string_set s ("file.emit." ^ dedup) sigv;
            effects
            := !effects
               @ [ emit s
                     (Place
                        { symbol = c.symbol
                        ; side = to_proto_side side
                        ; price = round_to c.price_increment ref_price
                        ; qty = round_to c.qty_increment qty
                        })
                 ]))
    in
    let event_fields =
      List.filter_map
        (fun (k, v) ->
          if String.length k > 6 && String.sub k 0 6 = "event."
          then Some (String.sub k 6 (String.length k - 6), Expr.V_string v)
          else None)
        s.strat.file_strings
    in
    let handlers : Asset_file_program.handlers =
      { get_state = (fun key -> file_value_get s key)
      ; set_state = (fun key v -> file_value_set s key v)
      ; get_param =
          (fun key ->
            match file_value_get s ("param." ^ key) with
            | Expr.V_unset ->
              (match file_value_get s ("param." ^ key ^ "_f") with
               | Expr.V_unset -> Expr.V_unset
               | v -> v)
            | v -> v)
      ; get_signal = (fun key -> file_value_get s ("signal." ^ key))
      ; get_platform = (fun key -> platform_fact s c key)
      ; emit_order = emit_program_order
      ; engine_phase
      ; quote_reserve =
          (fun amount ->
            let current = file_state_get s "quote.reserved" 0.0 in
            file_state_set s "quote.reserved" (Float.max current amount))
      ; quote_release = (fun () -> file_state_set s "quote.reserved" 0.0)
      ; credit_profit =
          (fun ~seq ~qty ->
            let qty =
              if Float.is_finite qty && qty <> 0.0 then qty else 0.0
            in
            if qty <> 0.0
            then (
              s.strat.accumulated_profit <- s.strat.accumulated_profit +. qty;
              s.strat.profit_since_skim <- s.strat.profit_since_skim +. qty;
              if seq > s.strat.carry_credit_seq
              then (
                s.strat.carry_credit_seq <- seq;
                s.strat.recycle_seq <- seq)))
      ; price =
          (match s.book with
           | Some (bid, ask, _) -> (bid +. ask) /. 2.0
           | None -> nan)
      ; now = Int64.to_float s.logical_time_ns /. 1e9
      ; event_kind = file_string_get s "event.kind" "book_update"
      ; event_side = file_string_get s "event.side" ""
      ; event_fields
      }
    in
    ignore (Asset_file_program.run file handlers);
    file_state_set s "file_step" cycle;
    file_state_set s "file_decisions" cycle;
    file_state_set s "file_mid"
      (match s.book with
       | Some (bid, ask, _) -> (bid +. ask) /. 2.0
       | None -> 0.0);
    if !effects <> []
    then
      file_state_set
        s
        "file_last_trade_step"
        cycle;
    !effects)
;;

let decide_file_bound s c file =
  let armed =
    file_state_get s "armed" 1.0 <> 0.0
    && file_state_get s "state.armed" 1.0 <> 0.0
  in
  if not armed
  then []
  else (
    file_state_set s "file_digest" (string_digest_number file);
    match c.file_ast with
    | Some ast -> run_file_program s c ast
    | None ->
      if String.equal c.strategy_file_source ""
      then []
      else
        (try
           let ast =
             Dio_strategies.Strategy_file.parse
               (Yojson.Basic.from_string c.strategy_file_source)
           in
           run_file_program s c ast
         with
         | _ -> []))
;;

let decide_native s (c : config) (n : native_config) =
  if not s.strat.native_armed
  then []
  else (
    advance_native_state s "native_decisions" n.seed;
    file_state_set s "native.file_digest" (string_digest_number n.strategy_file);
    let effects =
      match c.file_ast with
      | Some ast -> run_file_program s c ast
      | None ->
        if String.equal c.strategy_file_source ""
        then []
        else
          (try
             let ast =
               Dio_strategies.Strategy_file.parse
                 (Yojson.Basic.from_string c.strategy_file_source)
             in
             run_file_program s c ast
           with
           | _ -> [])
    in
    if effects <> [] then s.strat.native_counter <- s.strat.native_counter + 1;
    effects)
;;

let decide_overlay s (c : config) (oc : overlay_config) =
  match s.phase, s.book, s.balances, s.anchor_price with
  | Trading, Some (bid, ask, _), Some (base_bal, quote_bal, _), Some _anchor ->
    let mid = (bid +. ask) /. 2.0 in
    let inv = s.strat.inventory in
    let equity = (Float.abs inv *. mid) +. Float.max 0.0 quote_bal in
    let ratio_pct =
      if equity <= 0.0 then 0.0 else Float.abs inv *. mid /. equity *. 100.0
    in
    let base_symbol = Option.value oc.hedge_symbol ~default:c.symbol in
    let symbol = qualify_hedge_symbol c oc.hedge_exchange base_symbol in
    let pending side = has_order s side || has_outbox_place s side in
    let entry = s.strat.overlay_entry in
    let roe_pct_some =
      if entry <= 0.0
      then None
      else
        match s.strat.hedge_side with
        | Some Sell -> Some (((entry -. mid) /. entry) *. oc.leverage *. 100.0)
        | Some Buy -> Some (((mid -. entry) /. entry) *. oc.leverage *. 100.0)
        | None -> None
    in
    let want_close =
      match s.strat.hedge_side, roe_pct_some with
      | Some _, Some roe when oc.short_tp_roe > 0.0 && roe >= oc.short_tp_roe -> true
      | Some _, _ -> ratio_pct <= oc.add_threshold_pct
      | None, _ -> false
    in
    let close_effect =
      match s.strat.hedge_side with
      | Some side when want_close ->
        let qty = s.strat.hedge_qty in
        let close_side = match side with Buy -> Sell | Sell -> Buy in
        if qty <= 0.0 || pending close_side
        then []
        else (
          let close_symbol =
            if oc.hedge_exchange <> None && semi_exchange_symbol_name symbol <> ""
            then symbol
            else symbol
          in
          s.strat.hedge_side <- None;
          s.strat.hedge_qty <- 0.0;
          s.strat.overlay_add_index <- 0;
          s.strat.overlay_entry <- 0.0;
          let price =
            match close_side with
            | Buy -> ceil_to c.price_increment ask
            | Sell -> floor_to c.price_increment bid
          in
          if min_order_ok c qty price
          then
            [ emit s
                (Place
                   { symbol = close_symbol
                   ; side = to_proto_side close_side
                   ; price
                   ; qty
                   })
            ]
          else [])
      | _ -> []
    in
    if close_effect <> []
    then close_effect
    else if inv <> 0.0 then (
      let side = if inv > 0.0 then Sell else Buy in
      let threshold_ok =
        if oc.funding_apr_threshold > 0.0
        then s.strat.funding_apr >= oc.funding_apr_threshold
        else if oc.funding_apr_threshold < 0.0
        then s.strat.funding_apr <= oc.funding_apr_threshold
        else true
      in
      let add_index = s.strat.overlay_add_index in
      let can_open = s.strat.hedge_side = None && ratio_pct >= oc.start_ratio_pct in
      let can_add =
        match s.strat.hedge_side with
        | Some existing when existing = side ->
          add_index < oc.max_adds
          && ratio_pct
             >= oc.start_ratio_pct
                +. (float_of_int add_index *. oc.add_threshold_pct)
        | _ -> false
      in
      let ratio_ok = ratio_pct < oc.max_ratio_pct && oc.max_ratio_pct > 0.0 in
      let adds_ok = add_index < oc.max_adds in
      if
        (can_open || can_add)
        && ratio_ok
        && adds_ok
        && threshold_ok
        && not (pending side)
      then (
        let fraction_pct =
          if add_index = 0 then oc.start_ratio_pct else oc.add_threshold_pct
        in
        let qty = Float.abs inv *. (fraction_pct /. 100.0) in
        let remaining_ratio = Float.max 0.0 (oc.max_ratio_pct -. ratio_pct) in
        let max_qty = if mid > 0.0 then remaining_ratio /. 100.0 *. equity /. mid else 0.0 in
        let qty =
          if max_qty > 0.0 then Float.min qty max_qty else qty
        in
        let price =
          match side with
          | Buy -> ceil_to c.price_increment ask
          | Sell -> floor_to c.price_increment bid
        in
        let affordable =
          match side with
          | Buy -> quote_bal >= qty *. price
          | Sell -> base_bal +. Float.abs inv >= qty || s.position_base >= qty
        in
        if qty > 0.0 && affordable && min_order_ok c qty price
        then (
          let new_qty =
            match s.strat.hedge_side with
            | Some existing when existing = side -> s.strat.hedge_qty +. qty
            | _ -> qty
          in
          let new_entry =
            match s.strat.hedge_side with
            | Some existing when existing = side && new_qty > 0.0 ->
              ((s.strat.overlay_entry *. s.strat.hedge_qty) +. (mid *. qty)) /. new_qty
            | _ -> mid
          in
          s.strat.hedge_side <- Some side;
          s.strat.hedge_qty <- new_qty;
          s.strat.overlay_anchor <- Some mid;
          s.strat.overlay_entry <- new_entry;
          s.strat.overlay_add_index <- add_index + 1;
          [ emit s (Place { symbol; side = to_proto_side side; price; qty }) ])
        else [])
      else [])
    else []
  | _ -> []
;;

let decide_carry s (c : config) (cc : carry_config) =
  match s.phase, s.book, s.balances with
  | Trading, Some (bid, ask, _), Some (_, quote_bal, _) when quote_bal >= 0.0 ->
    let mid = (bid +. ask) /. 2.0 in
    let hedge_symbol = qualify_hedge_symbol c (Some cc.hedge_exchange) cc.hedge_symbol in
    let pending =
      has_order s Buy || has_outbox_place s Buy
      || has_order s Sell || has_outbox_place s Sell
    in
    if s.strat.carry_open
       && (s.strat.funding_apr <= cc.exit_funding_apr
           || s.strat.basis <= cc.exit_basis_premium)
    then (
      let qty = c.qty in
      let close_short_price = ceil_to c.price_increment ask in
      let close_long_price = floor_to c.price_increment bid in
      let gross_profit =
        match s.strat.carry_side with
        | Some Sell -> (s.strat.carry_entry_price -. mid) *. qty
        | Some Buy -> (mid -. s.strat.carry_entry_price) *. qty
        | None -> 0.0
      in
      let share = Float.max 0.0 (Float.min 1.0 cc.recycle_share) in
      let recycle = gross_profit *. share in
      if recycle <> 0.0
      then (
        s.strat.accumulated_profit <- s.strat.accumulated_profit +. recycle;
        s.strat.profit_since_skim <- s.strat.profit_since_skim +. recycle;
        s.strat.recycle_seq <- s.strat.recycle_seq + 1;
        s.strat.carry_credit_seq <- s.strat.recycle_seq;
        file_state_set s "carry.recycle_credit" recycle);
      s.strat.carry_open <- false;
      s.strat.carry_side <- None;
      s.strat.carry_funding_cursor <- s.strat.last_funding_ts;
      if min_order_ok c qty close_short_price && min_order_ok c qty close_long_price
      then
        [ emit s
            (Place
               { symbol = hedge_symbol
               ; side = Buy
               ; price = close_short_price
               ; qty
               })
        ; emit s
            (Place
               { symbol = c.symbol
               ; side = Sell
               ; price = close_long_price
               ; qty
               })
        ]
      else [])
    else if pending
    then []
    else if (not s.strat.carry_open)
            && s.strat.funding_apr >= cc.funding_apr_threshold
            && s.strat.basis >= cc.basis_premium
            && Int64.compare s.strat.last_funding_ts s.strat.carry_funding_cursor > 0
    then (
      let qty = c.qty in
      let short_price = floor_to c.price_increment bid in
      let long_price = ceil_to c.price_increment ask in
      let cost = qty *. long_price in
      if quote_bal >= cost
         && min_order_ok c qty short_price
         && min_order_ok c qty long_price
      then (
        s.strat.carry_open <- true;
        s.strat.carry_side <- Some Sell;
        s.strat.carry_entry_price <- mid;
        s.strat.carry_entry_funding <- s.strat.funding_apr;
        file_state_set s "carry.hedge_exchange_digest"
          (string_digest_number cc.hedge_exchange);
        file_state_set s "carry.recycle_share" (Float.max 0.0 (Float.min 1.0 cc.recycle_share));
        [ emit s
            (Place { symbol = hedge_symbol; side = Sell; price = short_price; qty })
        ; emit s (Place { symbol = c.symbol; side = Buy; price = long_price; qty })
        ])
      else [])
    else []
  | _ -> []
;;

let decide (s : t) (c : config) =
  match c.strategy_kind with
  | Grid -> decide_grid s c
  | File_bound file -> decide_file_bound s c file
  | Native n -> decide_native s c n
  | Overlay oc -> decide_overlay s c oc
  | Carry cc -> decide_carry s c cc
;;

let control s c ctrl =
  remember_control s ctrl;
  let effects = [] in
  if String.equal ctrl "warmup"
  then (
    s.phase <- Warming;
    s.book <- None;
    s.balances <- None;
    effects)
  else if String.equal ctrl "trading_enabled"
  then (
    (match s.risk_halted with
     | None -> s.phase <- (match s.book, s.balances with Some _, Some _ -> Trading | _ -> Warming)
     | Some r -> s.phase <- Halted r);
    if s.phase = Trading then decide s c else effects)
  else if String.equal ctrl "replay_outbox"
  then effects_of_outbox s
  else if String.equal ctrl "resume"
  then (
    s.phase
    <- (match s.risk_halted with
        | Some r -> Halted r
        | None ->
          (match s.book, s.balances with
           | Some _, Some _ -> Trading
           | _ -> Warming));
    if s.phase = Trading then decide s c else effects)
  else if String.equal ctrl "clear_halt"
  then (
    s.risk_halted <- None;
    refresh_phase s;
    if s.phase = Trading then decide s c else effects)
  else if String.equal ctrl "native_arm"
  then (
    s.strat.native_armed <- true;
    effects)
  else if String.equal ctrl "native_disarm"
  then (
    s.strat.native_armed <- false;
    effects)
  else if String.equal ctrl "resync"
  then (
    s.book <- None;
    s.balances <- None;
    if s.phase = Trading then s.phase <- Warming;
    effects)
  else if String.length ctrl > 5 && String.sub ctrl 0 5 = "halt:"
  then (
    let reason = String.sub ctrl 5 (String.length ctrl - 5) in
    s.risk_halted <- Some reason;
    s.phase <- Halted reason;
    effects)
  else effects
;;

let event_kind_of_order_kind = function
  | Accepted _ -> "acknowledged"
  | Filled _ -> "filled"
  | Cancelled _ -> "cancelled"
  | Amended _ -> "amended"
  | Rejected _ -> "rejected"
  | Reconciled _ -> "order_lifecycle"
;;

let order_side_of_id s order_id =
  List.find_map
    (fun (o : order) ->
      match o.venue_order_id with
      | Some oid when String.equal oid order_id ->
        Some (match o.side with Buy -> "buy" | Sell -> "sell")
      | _ -> None)
    s.open_orders
;;

let step (s : t) (c : config) (events : task_event list) : t * effect list * Runtime_scheduler.wait =
  let effects = ref [] in
  let event_kind = ref None in
  let event_kind_rank = ref (-1) in
  let note_event kind rank =
    if rank >= !event_kind_rank
    then (
      event_kind_rank := rank;
      event_kind := Some kind)
  in
  List.iter
    (function
      | Order ev ->
        let kind = event_kind_of_order_kind ev.kind in
        note_event kind 6;
        file_string_set s "event.order_id" ev.task_id;
        (match ev.kind with
         | Accepted { order_id; _ } -> file_string_set s "event.order_id" order_id
         | Filled { order_id; _ } ->
           file_string_set s "event.order_id" order_id;
           (match order_side_of_id s order_id with
            | Some side -> file_string_set s "event.side" side
            | None -> file_string_set s "event.side" "")
         | Cancelled { order_id; _ } -> file_string_set s "event.order_id" order_id
         | Amended { order_id; _ } -> file_string_set s "event.order_id" order_id
         | Rejected { reason } -> file_string_set s "event.reason" reason
         | Reconciled { order_id; detail } ->
           file_string_set s "event.order_id" order_id;
           file_string_set s "event.reason" detail)
      | Market { source; payload; _ } ->
        (match Asset_events.decode_payload payload with
         | Ok (Asset_events.Book _) -> note_event "book_update" 5
         | Ok (Asset_events.Balance _) -> note_event "balance_update" 4
         | Ok (Asset_events.Oracle _) -> note_event "oracle_publish" 4
         | Ok (Asset_events.Funding _) | Ok (Asset_events.Position _) ->
           note_event "balance_update" 4
         | Ok (Asset_events.Seed _) -> note_event "control" 2
         | Error _ ->
           note_event
             (if String.equal source "control" then "control" else "book_update")
             3)
      | Control _ -> note_event "control" 2
      | Timer _ -> note_event "timer" 1)
    events;
  (match !event_kind with
   | Some kind -> file_string_set s "event.kind" kind
   | None -> ());
  let _ =
    List.iter
      (function
        | Market { source; seq; payload } ->
          (match Asset_events.decode_payload payload with
           | Ok (Asset_events.Book b) -> handle_book s ~seq b
           | Ok (Asset_events.Balance b) -> handle_balance s ~seq b
           | Ok (Asset_events.Funding f) ->
             if note_feed s source seq then handle_funding s f
           | Ok (Asset_events.Position p) ->
             if note_feed s source seq then handle_position s p
           | Ok (Asset_events.Oracle o) ->
             if note_feed s source seq then handle_oracle s o
           | Ok (Asset_events.Seed sd) -> apply_seed s sd
           | Error _ -> s.phase <- Halted "malformed market payload")
        | Order e -> handle_order s c e
        | Timer { deadline_ns } ->
          max_time s deadline_ns;
          if s.outbox <> []
          then effects := !effects @ effects_of_outbox s
        | Control ctrl ->
          effects := !effects @ control s c ctrl)
      events
  in
  (* If order events were handled, decisions may now be possible. *)
  if s.phase = Trading
  then (
    (* Avoid duplicate evaluation after a control event that already decided:
       emit only newly-created effects from this evaluation. *)
    let before = s.outbox in
    let new_effects = decide s c in
    ignore before;
    effects := !effects @ new_effects);
  let wait =
    let deadline =
      match s.outbox with
      | [] -> None
      | _ when Int64.compare s.logical_time_ns 0L > 0 ->
        Some (Int64.add s.logical_time_ns c.order_timeout_ns)
      | _ -> None
    in
    { Runtime_scheduler.sources = sources; deadline_ns = deadline }
  in
  s, !effects, wait
;;
