(** Pure venue sizing helpers shared by the oracle and CLI tooling.

    The previous strategy core that owned these helpers is retired; the
    active asset runtime resolves sizing in [Asset_orchestration]. *)

module Exchange = Dio_exchange.Exchange_intf

let section = "strategy_sizing"

let[@inline always] hl_like_spot_fee_exchange id =
  match Exchange.Types.exchange_of_string id with
  | Hyperliquid | Lighter -> true
  | Kraken | Ibkr | Alpaca | Custom _ -> false
;;

let _exchange_module_cache : (string, (module Exchange.S)) Ds.Cow_table.t =
  Ds.Cow_table.create ~shard_count:4 ()
;;

let get_exchange_module exchange =
  match Ds.Cow_table.find_opt _exchange_module_cache exchange with
  | Some m -> Some m
  | None ->
    (match Exchange.Registry.get exchange with
     | Some m ->
       Ds.Cow_table.set _exchange_module_cache exchange m;
       Some m
     | None -> None)
;;

let get_qty_increment_val symbol exchange =
  match get_exchange_module exchange with
  | Some (module Ex : Exchange.S) ->
    (match Ex.get_qty_increment ~symbol with
     | Some inc -> inc
     | None ->
       Logging.warn_f
         ~section
         "No qty increment info for %s/%s (venue metadata missing); using default 0.01"
         exchange
         symbol;
       0.01)
  | None ->
    Logging.warn_f
      ~section
      "No qty increment info for %s/%s (exchange module not registered); using default \
       0.01"
      exchange
      symbol;
    0.01
;;

let ceil_to_inv value inv =
  if inv <= 0.0 || not (Float.is_finite inv)
  then value
  else (
    let scaled = value *. inv in
    ceil (scaled -. (1e-9 *. Float.max 1.0 (Float.abs scaled))) /. inv)
;;

let get_qty_min_val symbol exchange =
  match get_exchange_module exchange with
  | Some (module Ex : Exchange.S) -> Option.value (Ex.get_qty_min ~symbol) ~default:0.0
  | None -> 0.0
;;

let get_min_notional_val symbol exchange =
  match Exchange.Oracle.Registry.get exchange with
  | Some (module V) -> V.min_notional ~symbol
  | None -> 0.0
;;

let qty_min_plus_quote (qty : string) : float option =
  let s = String.lowercase_ascii (String.trim qty) in
  let n = String.length s in
  let k = 3 in
  let parse_amount amount =
    match float_of_string_opt (String.trim amount) with
    | Some q when Float.is_finite q && q > 0.0 -> Some q
    | _ ->
      Logging.warn_f
        ~section
        "Invalid qty '%s' (want 'n + min' or 'min + n' with n > 0); using the venue \
         minimum"
        qty;
      Some 0.0
  in
  if n <= k
  then None
  else if String.equal (String.sub s (n - k) k) "min"
  then (
    let prefix = String.trim (String.sub s 0 (n - k)) in
    let p = String.length prefix in
    if p = 0 || not (Char.equal prefix.[p - 1] '+')
    then None
    else parse_amount (String.sub prefix 0 (p - 1)))
  else if String.equal (String.sub s 0 k) "min"
  then (
    let rest = String.trim (String.sub s k (n - k)) in
    let p = String.length rest in
    if p = 0 || not (Char.equal rest.[0] '+')
    then None
    else parse_amount (String.sub rest 1 (p - 1)))
  else None
;;

let qty_min_multiplier (qty : string) : float option =
  let s = String.lowercase_ascii (String.trim qty) in
  if String.equal s "min"
  then Some 1.0
  else (
    let suffix = "(min)" in
    let n = String.length s in
    let k = String.length suffix in
    if n > k && String.equal (String.sub s (n - k) k) suffix
    then (
      let prefix = String.trim (String.sub s 0 (n - k)) in
      match float_of_string_opt prefix with
      | Some m when Float.is_finite m && m >= 1.0 -> Some m
      | _ ->
        Logging.warn_f
          ~section
          "Invalid qty multiplier '%s' (want n(min) with n >= 1); using the venue minimum"
          qty;
        Some 1.0)
    else None)
;;

let min_order_base ~qty_min ~qty_increment ~min_notional ~price =
  if (not (price > 0.0)) || not (Float.is_finite price)
  then qty_min
  else if min_notional > 0.0 && qty_increment > 0.0
  then Float.max qty_min (ceil_to_inv (min_notional /. price) (1.0 /. qty_increment))
  else qty_min
;;

let venue_min_qty ~mult ~exchange ~symbol ~price =
  let increment = get_qty_increment_val symbol exchange in
  let base =
    min_order_base
      ~qty_min:(get_qty_min_val symbol exchange)
      ~qty_increment:increment
      ~min_notional:(get_min_notional_val symbol exchange)
      ~price
  in
  if mult <= 1.0 then base else ceil_to_inv (mult *. base) (1.0 /. increment)
;;

let add_quote_base ~extra_quote ~base ~qty_increment ~price =
  if extra_quote <= 0.0 || (not (price > 0.0)) || not (Float.is_finite price)
  then base
  else ceil_to_inv (base +. (extra_quote /. price)) (1.0 /. qty_increment)
;;

let venue_min_qty_plus_quote ~extra_quote ~exchange ~symbol ~price =
  let increment = get_qty_increment_val symbol exchange in
  let base =
    min_order_base
      ~qty_min:(get_qty_min_val symbol exchange)
      ~qty_increment:increment
      ~min_notional:(get_min_notional_val symbol exchange)
      ~price
  in
  add_quote_base ~extra_quote ~base ~qty_increment:increment ~price
;;
