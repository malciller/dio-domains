(* Durable carry-overlay state.

   The overlay's ladder (anchor/ratio/add index/next band), profit-recycle state machine,
   trailing reference/value, and last actual close/spot fills. Separate from the grid's
   accumulation store; the only shared field is the reserved-base ledger. *)

let section = "overlay_state_store"

type fill =
  { price : float
  ; qty : float
  ; realized : float
  ; fee : float
  ; market : string (** ["perp"] or ["spot"]. *)
  ; kind : string
  ; ts : float
  }

type close_campaign =
  { cc_id : int
  ; cc_target_qty : float
  ; cc_closed_qty : float
  ; cc_started_at : float
  }

type t =
  { entry : float
  ; anchor : float
  ; ladder_ratio : float
  ; add_index : int
  ; next_add : float
  ; add_armed : bool
  ; risk_paused : bool
  ; recycle_pending : bool
  ; pending_close : bool
  ; close_fill_seen : bool
  ; pending_gain : float
  ; pending_base_quote : float
  ; pending_base : float
  ; tp_book_price : float
  ; close_entry : float
  ; close_qty : float
  ; close_started_at : float
  ; entry_fee_total : float
  (** Accumulated fee paid on perp short entries still represented by [entry_fee_qty];
      amortized into realized close PnL when the short is closed. *)
  ; entry_fee_qty : float
  ; close_seq : int
  ; close_seq_seen : int
  ; close_realized_total : float
  ; close_realized_seen : float
  ; recycle_seq : int
  ; recycle_seq_seen : int
  ; recycle_realized_total : float
  ; recycle_realized_seen : float
  ; last_close : fill option
  ; spot_seq : int
  ; spot_seq_seen : int
  ; last_recycle_base : float
  ; last_spot : fill option
  ; last_leverage : float
  ; full_balance_ref : bool
  ; fill_progress : (string * float) list
  (** Highest cumulative filled quantity booked for each live overlay order. *)
  ; close_campaign : close_campaign option
  (** Quantity-complete close; advances [recycle_seq] once across replacements. *)
  ; recycle_credit_seq : int
  (** Advances on every recycle close fill. *)
  ; recycle_credit_seen : int
  (** Credit cursor; prevents double credit after a crash. *)
  ; episode_started_at : float
  (** Open-short fill timestamp; funding earlier than this belongs to no live episode. *)
  ; funding_unallocated : float
  (** Signed funding not yet allocated to a closed quantity. Positive = received. *)
  ; funding_total : float
  ; funding_seen_ids : string list
  ; updated_at : float
  }

let default =
  { entry = 0.0
  ; anchor = 0.0
  ; ladder_ratio = 0.0
  ; add_index = 0
  ; next_add = 0.0
  ; add_armed = false
  ; risk_paused = false
  ; recycle_pending = false
  ; pending_close = false
  ; close_fill_seen = false
  ; pending_gain = 0.0
  ; pending_base_quote = 0.0
  ; pending_base = 0.0
  ; tp_book_price = 0.0
  ; close_entry = 0.0
  ; close_qty = 0.0
  ; close_started_at = 0.0
  ; entry_fee_total = 0.0
  ; entry_fee_qty = 0.0
  ; close_seq = 0
  ; close_seq_seen = 0
  ; close_realized_total = 0.0
  ; close_realized_seen = 0.0
  ; recycle_seq = 0
  ; recycle_seq_seen = 0
  ; recycle_realized_total = 0.0
  ; recycle_realized_seen = 0.0
  ; last_close = None
  ; spot_seq = 0
  ; spot_seq_seen = 0
  ; last_recycle_base = 0.0
  ; last_spot = None
  ; last_leverage = 0.0
  ; full_balance_ref = false
  ; fill_progress = []
  ; close_campaign = None
  ; recycle_credit_seq = 0
  ; recycle_credit_seen = 0
  ; episode_started_at = 0.0
  ; funding_unallocated = 0.0
  ; funding_total = 0.0
  ; funding_seen_ids = []
  ; updated_at = 0.0
  }
;;

let key_of ~exchange ~base_coin = Printf.sprintf "%s:%s" exchange base_coin

(* -- Serialization --------------------------------------------------- *)

let get_float json field default =
  try Yojson.Basic.Util.(json |> member field |> to_float) with
  | _ -> default
;;

let get_int json field default =
  try Yojson.Basic.Util.(json |> member field |> to_int) with
  | _ -> default
;;

let get_bool json field default =
  try Yojson.Basic.Util.(json |> member field |> to_bool) with
  | _ -> default
;;

let get_string json field default =
  try Yojson.Basic.Util.(json |> member field |> to_string) with
  | _ -> default
;;

let fill_of_json json =
  let f field default = get_float json field default in
  { price = f "price" 0.0
  ; qty = f "qty" 0.0
  ; realized = f "realized" 0.0
  ; fee = f "fee" 0.0
  ; market = get_string json "market" ""
  ; kind = get_string json "kind" ""
  ; ts = f "ts" 0.0
  }
;;

let fill_to_json (x : fill) =
  `Assoc
    [ "price", `Float x.price
    ; "qty", `Float x.qty
    ; "realized", `Float x.realized
    ; "fee", `Float x.fee
    ; "market", `String x.market
    ; "kind", `String x.kind
    ; "ts", `Float x.ts
    ]
;;

let get_float_list_pairs json field =
  try
    Yojson.Basic.Util.(json |> member field |> to_list)
    |> List.filter_map (fun row ->
      try
        match Yojson.Basic.Util.to_list row with
        | `String id :: q :: _ -> Some (id, Yojson.Basic.Util.to_float q)
        | _ -> None
      with
      | _ -> None)
  with
  | _ -> []
;;

let get_string_list json field =
  try
    Yojson.Basic.Util.(json |> member field |> to_list)
    |> List.filter_map (fun row ->
      try Some (Yojson.Basic.Util.to_string row) with
      | _ -> None)
  with
  | _ -> []
;;

let campaign_of_json json =
  match Yojson.Basic.Util.member "close_campaign" json with
  | `Assoc _ as v ->
    Some
      { cc_id = get_int v "id" 0
      ; cc_target_qty = get_float v "target_qty" 0.0
      ; cc_closed_qty = get_float v "closed_qty" 0.0
      ; cc_started_at = get_float v "started_at" 0.0
      }
  | _ -> None
;;

let campaign_to_json (c : close_campaign) =
  `Assoc
    [ "id", `Int c.cc_id
    ; "target_qty", `Float c.cc_target_qty
    ; "closed_qty", `Float c.cc_closed_qty
    ; "started_at", `Float c.cc_started_at
    ]
;;

let of_json json =
  let base =
    { entry = get_float json "entry" 0.0
  ; anchor = get_float json "anchor" 0.0
  ; ladder_ratio = get_float json "ladder_ratio" 0.0
  ; add_index = get_int json "add_index" 0
  ; next_add = get_float json "next_add" 0.0
  ; add_armed = get_bool json "add_armed" false
  ; risk_paused = get_bool json "risk_paused" false
  ; recycle_pending = get_bool json "recycle_pending" false
  ; pending_close = get_bool json "pending_close" false
  ; close_fill_seen = get_bool json "close_fill_seen" false
  ; pending_gain = get_float json "pending_gain" 0.0
  ; pending_base_quote = get_float json "pending_base_quote" 0.0
  ; pending_base = get_float json "pending_base" 0.0
  ; tp_book_price = get_float json "tp_book_price" 0.0
  ; close_entry = get_float json "close_entry" 0.0
  ; close_qty = get_float json "close_qty" 0.0
  ; close_started_at = get_float json "close_started_at" 0.0
  ; entry_fee_total = get_float json "entry_fee_total" 0.0
  ; entry_fee_qty = get_float json "entry_fee_qty" 0.0
  ; close_seq = get_int json "close_seq" 0
  ; close_seq_seen = get_int json "close_seq_seen" 0
  ; close_realized_total = get_float json "close_realized_total" 0.0
  ; close_realized_seen =
      get_float json "close_realized_seen" 0.0
      (* Historical files used the old trailing-drawdown names. Read them as a fallback so
         the first deploy after the policy change does not lose the close/split cursors. *)
  ; recycle_seq = get_int json "recycle_seq" (get_int json "drawdown_seq" 0)
  ; recycle_seq_seen =
      get_int json "recycle_seq_seen" (get_int json "drawdown_seq_seen" 0)
  ; recycle_realized_total =
      get_float
        json
        "recycle_realized_total"
        (get_float json "drawdown_realized_total" 0.0)
  ; recycle_realized_seen =
      get_float json "recycle_realized_seen" (get_float json "drawdown_realized_seen" 0.0)
  ; last_close =
      (match Yojson.Basic.Util.member "last_close" json with
       | `Assoc _ as v -> Some (fill_of_json v)
       | _ -> None)
  ; spot_seq = get_int json "spot_seq" 0
  ; spot_seq_seen = get_int json "spot_seq_seen" 0
  ; last_recycle_base = get_float json "last_recycle_base" 0.0
  ; last_spot =
      (match Yojson.Basic.Util.member "last_spot" json with
       | `Assoc _ as v -> Some (fill_of_json v)
       | _ -> None)
  ; last_leverage = get_float json "last_leverage" 0.0
  ; full_balance_ref = get_bool json "full_balance_ref" false
  ; fill_progress = get_float_list_pairs json "fill_progress"
  ; close_campaign = campaign_of_json json
  ; recycle_credit_seq = 0
  ; recycle_credit_seen = 0
  ; episode_started_at = 0.0
  ; funding_unallocated = get_float json "funding_unallocated" 0.0
  ; funding_total = get_float json "funding_total" 0.0
  ; funding_seen_ids = get_string_list json "funding_seen_ids"
  ; updated_at = get_float json "updated_at" 0.0
  }
  in
  let recycle_credit_seq =
    get_int json "recycle_credit_seq" base.recycle_seq
  in
  let recycle_credit_seen =
    get_int json "recycle_credit_seen" recycle_credit_seq
  in
  let episode_started_at =
    match get_float json "episode_started_at" (-1.0) with
    | x when x >= 0.0 -> x
    | _ -> if base.entry_fee_qty > 1e-12 then base.updated_at else 0.0
  in
  { base with recycle_credit_seq; recycle_credit_seen; episode_started_at }
;;

let fill_field name = function
  | Some (x : fill) -> [ name, fill_to_json x ]
  | None -> []
;;

let to_json (x : t) =
  `Assoc
    ([ "entry", `Float x.entry
     ; "anchor", `Float x.anchor
     ; "ladder_ratio", `Float x.ladder_ratio
     ; "add_index", `Int x.add_index
     ; "next_add", `Float x.next_add
     ; "add_armed", `Bool x.add_armed
     ; "risk_paused", `Bool x.risk_paused
     ; "recycle_pending", `Bool x.recycle_pending
     ; "pending_close", `Bool x.pending_close
     ; "close_fill_seen", `Bool x.close_fill_seen
     ; "pending_gain", `Float x.pending_gain
     ; "pending_base_quote", `Float x.pending_base_quote
     ; "pending_base", `Float x.pending_base
     ; "tp_book_price", `Float x.tp_book_price
     ; "close_entry", `Float x.close_entry
     ; "close_qty", `Float x.close_qty
     ; "close_started_at", `Float x.close_started_at
     ; "entry_fee_total", `Float x.entry_fee_total
     ; "entry_fee_qty", `Float x.entry_fee_qty
     ; "close_seq", `Int x.close_seq
     ; "close_seq_seen", `Int x.close_seq_seen
     ; "close_realized_total", `Float x.close_realized_total
     ; "close_realized_seen", `Float x.close_realized_seen
     ; "recycle_seq", `Int x.recycle_seq
     ; "recycle_seq_seen", `Int x.recycle_seq_seen
     ; "recycle_realized_total", `Float x.recycle_realized_total
     ; "recycle_realized_seen", `Float x.recycle_realized_seen
     ; "spot_seq", `Int x.spot_seq
     ; "spot_seq_seen", `Int x.spot_seq_seen
     ; "last_recycle_base", `Float x.last_recycle_base
     ; "last_leverage", `Float x.last_leverage
     ; "full_balance_ref", `Bool x.full_balance_ref
     ; "recycle_credit_seq", `Int x.recycle_credit_seq
     ; "recycle_credit_seen", `Int x.recycle_credit_seen
     ; "episode_started_at", `Float x.episode_started_at
     ; "funding_unallocated", `Float x.funding_unallocated
     ; "funding_total", `Float x.funding_total
     ; ( "fill_progress"
       , `List
           (List.map
              (fun (id, q) -> `List [ `String id; `Float q ])
              x.fill_progress) )
     ; ( "funding_seen_ids"
       , `List (List.map (fun id -> `String id) x.funding_seen_ids) )
     ; "updated_at", `Float x.updated_at
     ]
     @ (match x.close_campaign with
        | Some c -> [ "close_campaign", campaign_to_json c ]
        | None -> [])
     @ fill_field "last_close" x.last_close
     @ fill_field "last_spot" x.last_spot)
;;

let orchestrator =
  Persistence_orchestrator.create
    ~filename:"carry_state.json"
    ~parse:(fun tree ->
      let open Yojson.Basic.Util in
      try tree |> to_assoc |> List.map (fun (k, v) -> k, of_json v) with
      | _ -> [])
    ~serialize:to_json
;;

let load ~exchange ~base_coin =
  match Persistence_orchestrator.load orchestrator ~key:(key_of ~exchange ~base_coin) with
  | Some t -> t
  | None -> default
;;

let save ~exchange ~base_coin t =
  Persistence_orchestrator.put orchestrator ~key:(key_of ~exchange ~base_coin) t
;;

let save_async ~exchange ~base_coin t =
  Persistence_orchestrator.put_async orchestrator ~key:(key_of ~exchange ~base_coin) t
;;

(* -- Pure state transitions ------------------------------------------ *)

let is_recycle_close_kind kind =
  String.equal kind "carry:recycle:close|ro" || String.equal kind "carry:drawdown|ro"
;;

(** Fee share attributable to closing [qty] of the open perp short. *)
let entry_fee_for_close t ~qty =
  if t.entry_fee_total <= 0.0 || t.entry_fee_qty <= 1e-12 || qty <= 0.0
  then 0.0
  else
    let frac = Float.min 1.0 (Float.max 0.0 (qty /. t.entry_fee_qty)) in
    t.entry_fee_total *. frac
;;

let qty_eps qty = Float.max 1e-9 (Float.abs qty *. 1e-8)

(** Book a cumulative order fill and return the previously unbooked quantity. *)
let book_order_fill t ~order_id ~cum_qty =
  let prev =
    match List.assoc_opt order_id t.fill_progress with
    | Some q -> q
    | None -> 0.0
  in
  let cum = Float.max 0.0 cum_qty in
  let delta = Float.max 0.0 (cum -. prev) in
  let progress =
    if cum > prev
    then
      (order_id, cum)
      :: List.filter (fun (id, _) -> not (String.equal id order_id)) t.fill_progress
    else t.fill_progress
  in
  { t with fill_progress = progress }, delta
;;

let finish_order_fill t ~order_id =
  let progress =
    List.filter (fun (id, _) -> not (String.equal id order_id)) t.fill_progress
  in
  if List.length progress = List.length t.fill_progress
  then t
  else { t with fill_progress = progress }
;;

(** Signed funding allocated to closing [qty] of the currently open short. *)
let funding_for_close t ~qty =
  if t.funding_unallocated = 0.0 || t.entry_fee_qty <= 1e-12 || qty <= 0.0
  then 0.0
  else
    let frac = Float.min 1.0 (Float.max 0.0 (qty /. t.entry_fee_qty)) in
    t.funding_unallocated *. frac
;;

let record_funding t ~amount ~ts =
  if not (Float.is_finite amount) || amount = 0.0
  then t
  else
    { t with
      funding_unallocated = t.funding_unallocated +. amount
    ; funding_total = t.funding_total +. amount
    ; updated_at = ts
    }
;;

let remember_funding_id t ~id =
  if String.equal id ""
  then t
  else if List.mem id t.funding_seen_ids
  then t
  else { t with funding_seen_ids = id :: List.filteri (fun i _ -> i < 4095) t.funding_seen_ids }
;;

let apply_funding_payment t ~id ~amount ~ts =
  if List.mem id t.funding_seen_ids
  then t, false
  else
    (record_funding (remember_funding_id t ~id) ~amount ~ts, true)
;;

(** Record a perp short entry/add fill: its fee is carried and amortized into the close
    PnL of the quantity it opened. *)
let record_entry_fill t ~qty ~fee ~kind:_ ~ts =
  let added = Float.max 0.0 qty in
  let close_campaign =
    match t.close_campaign with
    | Some c -> Some { c with cc_target_qty = c.cc_target_qty +. added }
    | None -> None
  in
  let episode_started_at =
    if t.entry_fee_qty <= 1e-12 && added > 0.0
    then ts
    else t.episode_started_at
  in
  { t with
    entry_fee_total = t.entry_fee_total +. Float.max 0.0 fee
  ; entry_fee_qty = t.entry_fee_qty +. added
  ; episode_started_at
  ; close_campaign
  ; updated_at = ts
  }
;;

(** Record a close fill; [realized] is net of fees and allocated funding. Partial fills
    keep the campaign open; [recycle_seq] advances only at quantity completion. *)
let record_close_fill
  t
  ~price
  ~qty
  ~realized
  ~fee
  ~entry_fee
  ~funding_alloc
  ~kind
  ~ts
  =
  let is_recycle = is_recycle_close_kind kind in
  let open_before = t.entry_fee_qty in
  let closed_qty = Float.min (Float.max 0.0 qty) open_before in
  let remaining_qty = Float.max 0.0 (open_before -. closed_qty) in
  let remaining_fee =
    if remaining_qty <= 1e-12
    then 0.0
    else Float.max 0.0 (t.entry_fee_total -. entry_fee)
  in
  let campaign, completed =
    if not is_recycle
    then
      (match t.close_campaign with
       | None -> None, false
       | Some c ->
         let target = c.cc_target_qty -. closed_qty in
         if target <= qty_eps c.cc_target_qty
         then None, false
         else Some { c with cc_target_qty = target }, false)
    else
      let c =
        match t.close_campaign with
        | Some c -> c
        | None ->
          { cc_id = t.recycle_seq + 1
          ; cc_target_qty = open_before
          ; cc_closed_qty = 0.0
          ; cc_started_at = ts
          }
      in
      let closed = c.cc_closed_qty +. closed_qty in
      let done_ = closed >= c.cc_target_qty -. qty_eps c.cc_target_qty in
      ( (if done_ then None else Some { c with cc_closed_qty = closed })
      , done_ )
  in
  let remaining_funding =
    if remaining_qty <= 1e-12
    then 0.0
    else t.funding_unallocated -. funding_alloc
  in
  let remaining_qty, remaining_fee, remaining_funding =
    if completed then 0.0, 0.0, 0.0 else remaining_qty, remaining_fee, remaining_funding
  in
  { t with
    close_seq = t.close_seq + 1
  ; close_realized_total = t.close_realized_total +. realized
  ; recycle_credit_seq = t.recycle_credit_seq + (if is_recycle then 1 else 0)
  ; recycle_seq = t.recycle_seq + (if completed then 1 else 0)
  ; recycle_realized_total =
      (t.recycle_realized_total +. if is_recycle then realized else 0.0)
  ; entry_fee_total = remaining_fee
  ; entry_fee_qty = remaining_qty
  ; episode_started_at =
      (if remaining_qty <= 1e-12 then 0.0 else t.episode_started_at)
  ; close_campaign = campaign
  ; funding_unallocated = remaining_funding
  ; last_close = Some { price; qty; realized; fee; market = "perp"; kind; ts }
  ; updated_at = ts
  }
;;

(** Record an actual spot recycle buy. *)
let record_spot_fill t ~price ~qty ~realized ~fee ~kind ~ts =
  { t with
    spot_seq = t.spot_seq + 1
  ; last_spot = Some { price; qty; realized; fee; market = "spot"; kind; ts }
  ; updated_at = ts
  }
;;
