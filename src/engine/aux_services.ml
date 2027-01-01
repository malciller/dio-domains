(** Off-hot-path overlay services: the reserve-share pool and persistence snapshots.

    Both are cross-book/IO work that does not belong on a trading domain's cycle. The
    trading domain publishes a small input snapshot and reads one atomic; a background
    domain owns the expensive half and is woken by an input delta, never by a poll. *)

let section = "aux_services"

(* Two detached coordination domains, not a per-request fan-out. *)
[@@@alert "-unsafe_multidomain"]
[@@@alert "-do_not_spawn_domains"]

let same_float a b = a = b || (Float.is_nan a && Float.is_nan b)

(* ------------------------------------------------------------------ *)
(* Reserve share *)
(* ------------------------------------------------------------------ *)

(** The requirement inputs, plus the store generations that move it. Written under
    [reserve_mutex] only when one of them changes, and read under the same mutex by the
    reserve domain, so a snapshot is always consistent. The no-change path is a plain
    comparison: no lock, no allocation. *)
type reserve_input =
  { mutable target : float
  ; mutable pending : float
  ; mutable free : float
  ; mutable positions_at : float
  ; mutable margin_at : float
  (** Owner spot open-orders generation. Resting sells hold base, not quote, so no field
      above moves when a rung is cancelled: without this the share keeps crediting it. *)
  ; mutable sells_at : int
  }

type reservation =
  { exchange : string
  ; coin : string
  ; key : string
  ; diag_key : string
  ; expected : int
  ; stress : float
  ; maintenance : float
  ; input : reserve_input
  ; share : float Atomic.t
  (** [(owner spot symbol, generation reader)] on a same-venue pair, whose sells fund the
      short from the same balance. [None] on a split venue: no such cash flow. *)
  ; sells : (string * (unit -> int)) option
  }

let reservations : reservation list Atomic.t = Atomic.make []
let reserve_mutex = Mutex.create ()
let reserve_wake = Condition.create ()
let reserve_epoch = Atomic.make 0
let reserve_started = Atomic.make false

(** Store generations the requirement depends on. Both are keyed lookups, no allocation. *)
let generations ~exchange =
  let positions_at =
    try
      Option.value
        (Dio_exchange.Market_context.get_positions_updated_at ~exchange)
        ~default:(-1.0)
    with
    | _ -> -1.0
  in
  let margin_at =
    match Dio_exchange.Market_context.get_margin ~exchange with
    | Some m -> m.updated_at
    | None -> -1.0
  in
  positions_at, margin_at
;;

(** Publish this book's inputs and return its share. A delta wakes the reserve domain; an
    unchanged cycle costs two store reads and five float comparisons. *)
let publish_share r ~target ~pending ~free =
  let i = r.input in
  let positions_at, margin_at = generations ~exchange:r.exchange in
  let sells_at =
    match r.sells with
    | Some (_, gen) ->
      (try gen () with
       | _ -> -1)
    | None -> -2
  in
  if not
       (same_float i.target target
        && same_float i.pending pending
        && same_float i.free free
        && same_float i.positions_at positions_at
        && same_float i.margin_at margin_at
        && i.sells_at = sells_at)
  then (
    Mutex.lock reserve_mutex;
    i.target <- target;
    i.pending <- pending;
    i.free <- free;
    i.positions_at <- positions_at;
    i.margin_at <- margin_at;
    i.sells_at <- sells_at;
    Atomic.incr reserve_epoch;
    Condition.signal reserve_wake;
    Mutex.unlock reserve_mutex);
  Atomic.get r.share
;;

(** Requirement of one reservation book at a hypothetical mark. [None] when the book has
    no size, no usable mark, or no leverage. [mark_override] lets the release forecast
    price the same book at a lower mark without touching the live diag. [sells_cache] is
    shared across a price solve so the order book is walked once, not per step. *)
let requirement_at ?sells_cache r ~target ~pending ~mark_override =
  let key = r.key in
  let funding_mark =
    match Dio_exchange.Market_context.get_funding_key key with
    | Some f when f.mark > 0.0 -> f.mark
    | _ -> 0.0
  in
  let open_short, entry, live_mark =
    match Overlay_reserve.pos_leg_key ~coin:r.coin ~key with
    | Some leg ->
      ( Float.max 0.0 (-.leg.Overlay_reserve.qty)
      , (if leg.Overlay_reserve.entry > 0.0
         then leg.Overlay_reserve.entry
         else leg.Overlay_reserve.mark)
      , leg.Overlay_reserve.mark )
    | None -> 0.0, funding_mark, funding_mark
  in
  let mark = Option.value mark_override ~default:live_mark in
  let total_qty =
    if open_short > 1e-9 || pending > 1e-9 then open_short +. pending else target
  in
  if total_qty <= 1e-9 || mark <= 0.0
  then None
  else (
    let position = Dio_exchange.Market_context.get_position_key key in
    let position_leverage =
      match position with
      | Some p -> Option.value p.leverage ~default:0.0
      | None -> 0.0
    in
    let leverage =
      if position_leverage > 0.0
      then position_leverage
      else (
        match Dio_exchange.Exchange_intf.Registry.get_market_context r.exchange with
        | Some (module Mc : Dio_exchange.Exchange_intf.Market_context.S) ->
          (match Mc.get_risk ~coin:r.coin with
           | Some { Dio_exchange.Exchange_intf.Market_context.max_leverage = Some l; _ }
             -> l
           | _ -> 0.0)
        | None -> 0.0)
    in
    if leverage <= 0.0
    then None
    else (
      let target_leg : Overlay_reserve.leg =
        { qty = -.total_qty
        ; entry = (if entry > 0.0 then entry else mark)
        ; mark
        ; maintenance = r.maintenance
        }
      in
      (* Mirrors [compute_requirement]'s prices at a zero trail: top is max(mark, entry)
         and stress is that lifted by [stress] percent. Sells below each fund the matching
         leg. *)
      let p_top = if mark > target_leg.entry then mark else target_leg.entry in
      let stress_price = (1.0 +. (r.stress /. 100.0)) *. p_top in
      let sells_top, sells_stress =
        match r.sells with
        | None -> 0.0, 0.0
        | Some (sell_symbol, _) ->
          (try
             Overlay_inventory.open_sell_proceeds_below2
               ?cache:sells_cache
               ~exchange:r.exchange
               ~symbol:sell_symbol
               ~price_a:p_top
               ~price_b:stress_price
               ()
           with
           | _ -> 0.0, 0.0)
      in
      let req =
        Overlay_reserve.compute_requirement
          ~target:target_leg
          ~max_qty:total_qty
          ~leverage
          ~min_liq_mult:(1.0 +. (r.stress /. 100.0))
          ~anchor:target_leg.entry
          ~max_trail_pct:0.0
          ~next_add:0.0
          ~rungs:0
          ~add_growth:1.0
          ~sells_top
          ~sells_stress
      in
      let position_margin_used =
        match position with
        | Some p -> p.margin_used
        | None -> 0.0
      in
      if not
           (Float.is_finite req.Overlay_reserve.rq_gross
            && Float.is_finite req.Overlay_reserve.rq_required)
      then None
      else
        Some
          ( req.Overlay_reserve.rq_required
          , req.Overlay_reserve.rq_gross
          , position_margin_used
          , live_mark
          , req.Overlay_reserve.rq_sells_applied )))
;;

let compute_reservation r ~target ~pending ~free =
  let now = Unix.gettimeofday () in
  let exchange = r.exchange in
  let publish_zero () =
    Overlay_reserve.update_diag
      { Overlay_reserve.dg_key = r.diag_key
      ; dg_exchange = exchange
      ; dg_at = Overlay_reserve.live_at
      ; dg_gross = 0.0
      ; dg_sells = 0.0
      ; dg_required = 0.0
      ; dg_margin = 0.0
      };
    0.0
  in
  match requirement_at r ~target ~pending ~mark_override:None with
  | None -> publish_zero ()
  | Some (required, gross, position_margin_used, _mark, sells_applied) ->
    Overlay_reserve.update_diag
      { Overlay_reserve.dg_key = r.diag_key
      ; dg_exchange = exchange
      ; dg_at = Overlay_reserve.live_at
      ; dg_gross = gross
      ; dg_sells = sells_applied
      ; dg_required = required
      ; dg_margin = position_margin_used
      };
    if not (Float.is_finite free)
    then 0.0
    else (
      let own_share = Float.min free (Float.max 0.0 (required -. position_margin_used)) in
      let account_margin_used =
        match Dio_exchange.Market_context.get_margin ~exchange with
        | Some m -> m.margin_used
        | None -> nan
      in
      let pool =
        Overlay_reserve.pool_for
          ~exchange
          ~now
          ~max_age:180.0
          ~margin_used:account_margin_used
          ~free
      in
      (* The pool splits by [gross], but a book whose resting sells already pay for its
         loss has a [required] well under its gross. Never hold more than the net need:
         the surplus stays with the grids instead of being claimed by a covered book. *)
      if pool.Overlay_reserve.pl_count >= r.expected
      then Float.min own_share (Overlay_reserve.allocation pool ~gross)
      else own_share)
;;

(* ------------------------------------------------------------------ *)
(* Carry controllers *)
(* ------------------------------------------------------------------ *)

(** Everything a controller's requirement is a function of. The controller resolves these
    from the ladder state and the venue; the arithmetic and the pool split run here. *)
type controller_input =
  { target_qty : float
  ; target_entry : float
  ; target_mark : float
  ; maintenance : float
  ; max_qty : float
  ; leverage : float
  ; min_liq_mult : float
  ; anchor : float
  ; max_trail_pct : float
  ; next_add : float
  ; rungs : int
  ; add_growth : float
  ; p_top_guess : float
  ; stress_price : float
  ; position_margin : float
  ; account_margin : float
  ; quote_free : float
  }

type controller_reservation =
  { ctl_exchange : string
  ; ctl_diag_key : string
  ; ctl_expected : int
  ; ctl_legs : Config.overlay_leg list
  ; ctl_caches : Overlay_inventory.open_sell_cache array
  ; ctl_quote_free : unit -> float
  ; mutable ctl_input : controller_input
  ; mutable ctl_gen : float * float
  ; mutable ctl_ready : bool
  ; ctl_version : int Atomic.t
  ; ctl_compute_mutex : Mutex.t
  ; ctl_share : float Atomic.t
  }

let controller_reservations : controller_reservation list Atomic.t = Atomic.make []

let requirement_of_input (i : controller_input) ~sells_top ~sells_stress =
  let target : Overlay_reserve.leg =
    { qty = i.target_qty
    ; entry = i.target_entry
    ; mark = i.target_mark
    ; maintenance = i.maintenance
    }
  in
  Overlay_reserve.compute_requirement
    ~target
    ~max_qty:i.max_qty
    ~leverage:i.leverage
    ~min_liq_mult:i.min_liq_mult
    ~anchor:i.anchor
    ~max_trail_pct:i.max_trail_pct
    ~next_add:i.next_add
    ~rungs:i.rungs
    ~add_growth:i.add_growth
    ~sells_top
    ~sells_stress
;;

(** Resting-sell proceeds under the top and stress prices. This worker owns its own cache
    array: the trading domain's aggregate pass refreshes a different one. *)
let controller_sells r (i : controller_input) =
  let cached idx =
    if idx < Array.length r.ctl_caches
    then Some (Array.unsafe_get r.ctl_caches idx)
    else None
  in
  let i_leg = ref 0 in
  List.fold_left
    (fun (a, b) (l : Config.overlay_leg) ->
      let cache = cached !i_leg in
      incr i_leg;
      if Config.is_hyperliquid l.ol_exchange
      then (
        let x, y =
          Overlay_inventory.open_sell_proceeds_below2
            ?cache
            ~exchange:l.ol_exchange
            ~symbol:l.ol_symbol
            ~price_a:i.p_top_guess
            ~price_b:i.stress_price
            ()
        in
        a +. x, b +. y)
      else a, b)
    (0.0, 0.0)
    r.ctl_legs
;;

(** Same sum without touching the shared cache: the release forecast runs on a trading
    domain, and refreshing that cache here would race the reserve worker's own reads. *)
let controller_sells_uncached r (i : controller_input) =
  List.fold_left
    (fun (a, b) (l : Config.overlay_leg) ->
      if Config.is_hyperliquid l.ol_exchange
      then (
        let x, y =
          Overlay_inventory.open_sell_proceeds_below2
            ~exchange:l.ol_exchange
            ~symbol:l.ol_symbol
            ~price_a:i.p_top_guess
            ~price_b:i.stress_price
            ()
        in
        a +. x, b +. y)
      else a, b)
    (0.0, 0.0)
    r.ctl_legs
;;

let share_of_input r (i : controller_input) =
  let sells_top, sells_stress = controller_sells r i in
  let free = i.quote_free in
  let req = requirement_of_input i ~sells_top ~sells_stress in
  let publish_zero () =
    Overlay_reserve.update_diag
      { Overlay_reserve.dg_key = r.ctl_diag_key
      ; dg_exchange = r.ctl_exchange
      ; dg_at = Overlay_reserve.live_at
      ; dg_gross = 0.0
      ; dg_sells = 0.0
      ; dg_required = 0.0
      ; dg_margin = 0.0
      };
    0.0
  in
  if not
       (Float.is_finite req.Overlay_reserve.rq_gross
        && Float.is_finite req.Overlay_reserve.rq_required)
  then publish_zero ()
  else (
    Overlay_reserve.update_diag
      { Overlay_reserve.dg_key = r.ctl_diag_key
      ; dg_exchange = r.ctl_exchange
      ; dg_at = Overlay_reserve.live_at
      ; dg_gross = req.Overlay_reserve.rq_gross
      ; dg_sells = req.Overlay_reserve.rq_sells_applied
      ; dg_required = req.Overlay_reserve.rq_required
      ; dg_margin = i.position_margin
      };
    let own_share =
      if Float.is_finite i.position_margin && Float.is_finite free
      then
        Float.min
          free
          (Float.max 0.0 (req.Overlay_reserve.rq_required -. i.position_margin))
      else 0.0
    in
    let pool =
      Overlay_reserve.pool_for
        ~exchange:r.ctl_exchange
        ~now:(Unix.gettimeofday ())
        ~max_age:180.0
        ~margin_used:i.account_margin
        ~free
    in
    (* Split by [gross], then capped at the book's own net need: a controller whose
       resting sells already cover its loss must not claim a gross-sized share. *)
    if pool.Overlay_reserve.pl_count >= r.ctl_expected
    then
      Float.min
        own_share
        (Overlay_reserve.allocation pool ~gross:req.Overlay_reserve.rq_gross)
    else own_share)
;;

(** Serialize cache-array access: [publish_controller] may compute inline while the
    reserve domain is recomputing another/older snapshot for the same controller. *)
let compute_controller_share r input =
  Mutex.lock r.ctl_compute_mutex;
  Fun.protect
    ~finally:(fun () -> Mutex.unlock r.ctl_compute_mutex)
    (fun () -> share_of_input r input)
;;

(** Publish the controller's inputs and return its share. The first call computes inline
    so the first cycle after a restart does not size against a zero reserve; every later
    cycle reads the atomic unless an input moved. *)
let publish_controller
  r
  ~target_qty
  ~target_entry
  ~target_mark
  ~maintenance
  ~max_qty
  ~leverage
  ~min_liq_mult
  ~anchor
  ~max_trail_pct
  ~next_add
  ~rungs
  ~add_growth
  ~p_top_guess
  ~stress_price
  ~position_margin
  ~account_margin
  =
  let i = r.ctl_input in
  let first = not r.ctl_ready in
  let quote_free =
    try r.ctl_quote_free () with
    | _ -> nan
  in
  (* A balance can move on a clearinghouse snapshot that leaves every published field
     alone, so the store generations count as inputs too. Quote free is sampled directly
     because fills/withdrawals can change it without touching the position/margin
     generations. *)
  let gen = generations ~exchange:r.ctl_exchange in
  let changed =
    first
    || gen <> r.ctl_gen
    || not
         (same_float i.target_qty target_qty
          && same_float i.target_entry target_entry
          && same_float i.target_mark target_mark
          && same_float i.maintenance maintenance
          && same_float i.max_qty max_qty
          && same_float i.leverage leverage
          && same_float i.min_liq_mult min_liq_mult
          && same_float i.anchor anchor
          && same_float i.max_trail_pct max_trail_pct
          && same_float i.next_add next_add
          && i.rungs = rungs
          && same_float i.add_growth add_growth
          && same_float i.p_top_guess p_top_guess
          && same_float i.stress_price stress_price
          && same_float i.position_margin position_margin
          && same_float i.account_margin account_margin
          && same_float i.quote_free quote_free)
  in
  let version =
    if changed
    then (
      Mutex.lock reserve_mutex;
      r.ctl_input
      <- { target_qty
         ; target_entry
         ; target_mark
         ; maintenance
         ; max_qty
         ; leverage
         ; min_liq_mult
         ; anchor
         ; max_trail_pct
         ; next_add
         ; rungs
         ; add_growth
         ; p_top_guess
         ; stress_price
         ; position_margin
         ; account_margin
         ; quote_free
         };
      r.ctl_gen <- gen;
      r.ctl_ready <- true;
      let v = Atomic.fetch_and_add r.ctl_version 1 + 1 in
      Atomic.incr reserve_epoch;
      Condition.signal reserve_wake;
      Mutex.unlock reserve_mutex;
      v)
    else Atomic.get r.ctl_version
  in
  if first || changed
  then (
    (* Return a share computed from the inputs just published, not last cycle's value.
       The reservation domain still fans out to the other controllers. *)
    let input =
      { target_qty
      ; target_entry
      ; target_mark
      ; maintenance
      ; max_qty
      ; leverage
      ; min_liq_mult
      ; anchor
      ; max_trail_pct
      ; next_add
      ; rungs
      ; add_growth
      ; p_top_guess
      ; stress_price
      ; position_margin
      ; account_margin
      ; quote_free
      }
    in
    let share = compute_controller_share r input in
    if Atomic.get r.ctl_version = version then Atomic.set r.ctl_share share;
    share)
  else Atomic.get r.ctl_share
;;

(** One overlay book's requirement as a function of its coin's mark. [rb_now] is the
    requirement at the live mark. *)
type release_book =
  { rb_coin : string
  ; rb_mark : float
  ; rb_now : float
  ; rb_required_at : float -> float
  }

let reservation_release_book r =
  (* One order-book walk for the whole solve: [required_at] runs ~40 times. *)
  let sells_cache = Overlay_inventory.create_open_sell_cache () in
  match
    requirement_at
      ~sells_cache
      r
      ~target:r.input.target
      ~pending:r.input.pending
      ~mark_override:None
  with
  | Some (required, _, _, mark, _) when mark > 0.0 && Float.is_finite required ->
    let required_at p =
      match
        requirement_at
          ~sells_cache
          r
          ~target:r.input.target
          ~pending:r.input.pending
          ~mark_override:(Some p)
      with
      | Some (q, _, _, _, _) -> q
      | None -> required
    in
    Some
      { rb_coin = r.coin
      ; rb_mark = mark
      ; rb_now = required
      ; rb_required_at = required_at
      }
  | _ -> None
;;

let controller_release_book r =
  let i = r.ctl_input in
  if i.target_mark <= 0.0
  then None
  else (
    let coin =
      match String.rindex_opt r.ctl_diag_key '|' with
      | Some k ->
        Overlay_reserve.base_coin_of_symbol
          (String.sub r.ctl_diag_key (k + 1) (String.length r.ctl_diag_key - k - 1))
      | None -> r.ctl_diag_key
    in
    let sells_top, sells_stress = controller_sells_uncached r i in
    let required_at p =
      if p <= 0.0
      then 0.0
      else (
        let scale = p /. i.target_mark in
        let i' =
          { i with
            target_mark = p
          ; stress_price = i.stress_price *. scale
          ; p_top_guess = i.p_top_guess *. scale
          }
        in
        let req = requirement_of_input i' ~sells_top ~sells_stress in
        if Float.is_finite req.Overlay_reserve.rq_required
        then req.Overlay_reserve.rq_required
        else 0.0)
    in
    let now = required_at i.target_mark in
    if Float.is_finite now && now > 1e-9
    then
      Some
        { rb_coin = coin
        ; rb_mark = i.target_mark
        ; rb_now = now
        ; rb_required_at = required_at
        }
    else None)
;;

(** Mark at which each coin's overlay requirement falls to [budget], so grids see capital
    again. Other coins held at live marks: an estimate. [None] when no decline suffices. *)
let overlay_release_price ~exchange ~budget =
  if budget <= 0.0 || not (Float.is_finite budget)
  then None
  else (
    let live =
      Atomic.get reservations
      |> List.filter (fun r -> String.equal r.exchange exchange)
      |> List.filter_map reservation_release_book
    in
    let controlled =
      Atomic.get controller_reservations
      |> List.filter (fun r -> String.equal r.ctl_exchange exchange)
      |> List.filter_map controller_release_book
    in
    let books = live @ controlled in
    if books = []
    then None
    else (
      let diags =
        Overlay_reserve.diag_snapshot ~exchange ~now:(Unix.gettimeofday ()) ~max_age:180.0
      in
      let total_now =
        let computed =
          List.fold_left (fun acc b -> acc +. Float.max 0.0 b.rb_now) 0.0 books
        in
        let diag_total =
          List.fold_left (fun acc d -> acc +. d.Overlay_reserve.dg_required) 0.0 diags
        in
        if Float.is_finite diag_total && diag_total > computed
        then diag_total
        else computed
      in
      let margin_used =
        match Dio_exchange.Market_context.get_margin ~exchange with
        | Some m when Float.is_finite m.margin_used -> m.margin_used
        | _ -> List.fold_left (fun acc d -> acc +. d.Overlay_reserve.dg_margin) 0.0 diags
      in
      let groups : (string, float * float * (float -> float) list) Hashtbl.t =
        Hashtbl.create 8
      in
      List.iter
        (fun b ->
          let k = String.uppercase_ascii b.rb_coin in
          match Hashtbl.find_opt groups k with
          | Some (mark, now, fns) ->
            Hashtbl.replace
              groups
              k
              (mark, now +. Float.max 0.0 b.rb_now, b.rb_required_at :: fns)
          | None ->
            Hashtbl.replace
              groups
              k
              (b.rb_mark, Float.max 0.0 b.rb_now, [ b.rb_required_at ]))
        books;
      let candidates =
        Hashtbl.fold
          (fun coin (mark, now, fns) acc -> (coin, mark, now, fns) :: acc)
          groups
          []
        |> List.sort (fun (_, _, a, _) (_, _, b, _) -> compare b a)
      in
      let solve (coin, mark, now, fns) =
        if now <= 1e-9 || mark <= 0.0
        then None
        else (
          let others = Float.max 0.0 (total_now -. now) in
          let cap = budget +. margin_used -. others in
          let required_at p = List.fold_left (fun acc f -> acc +. f p) 0.0 fns in
          (* Next to zero, the ladder entry keeps the requirement at its floor; a floor
             above [cap] means no price decline can release enough. *)
          let floor_price = 1e-6 in
          if now <= cap +. 1e-9 || required_at floor_price > cap +. 1e-9
          then None
          else (
            let lo = ref floor_price in
            let hi = ref mark in
            for _ = 1 to 40 do
              let mid = 0.5 *. (!lo +. !hi) in
              if required_at mid <= cap +. 1e-9 then lo := mid else hi := mid
            done;
            Some (coin, !lo)))
      in
      let rec first = function
        | [] -> None
        | g :: rest ->
          (match solve g with
           | Some hit -> Some hit
           | None -> first rest)
      in
      first candidates))
;;

(** Sleeps until an input moves. A pass that changes the pool recomputes every book once
    more before sleeping, so a book's share never waits on another book's next event. *)
let start_reserve_service () =
  if Atomic.compare_and_set reserve_started false true
  then (
    Logging.info_f ~section "reserve domain started";
    ignore
      (Domain.spawn (fun () ->
         Thread_affinity.set_self_other ();
         Thread_affinity.pin_self_background ();
         Gc_config.apply ();
         let seen_epoch = ref 0 in
         let seen_gen = ref (Overlay_reserve.diagnostics_generation ()) in
         let backlog = ref false in
         let rec loop () =
           Mutex.lock reserve_mutex;
           let epoch = Atomic.get reserve_epoch in
           if epoch = !seen_epoch && not !backlog
           then (
             Condition.wait reserve_wake reserve_mutex;
             Mutex.unlock reserve_mutex)
           else (
             let work =
               List.map
                 (fun r ->
                   let i = r.input in
                   r, i.target, i.pending, i.free)
                 (Atomic.get reservations)
             in
             let ctl_work =
               List.filter_map
                 (fun r ->
                   if r.ctl_ready
                   then Some (r, r.ctl_input, Atomic.get r.ctl_version)
                   else None)
                 (Atomic.get controller_reservations)
             in
             seen_epoch := epoch;
             let extra = !backlog in
             backlog := false;
             Mutex.unlock reserve_mutex;
             List.iter
               (fun (r, target, pending, free) ->
                 (* One bad book must not kill this domain: its share would then freeze at
                    the last value for the rest of the process. *)
                 try
                   Atomic.set r.share (compute_reservation r ~target ~pending ~free)
                 with
                 | exn ->
                   Logging.error_f
                     ~section
                     "reserve compute failed for %s: %s (keeping the last share)"
                     r.diag_key
                     (Printexc.to_string exn))
               work;
             List.iter
               (fun (r, input, version) ->
                 try
                   let share = compute_controller_share r input in
                   (* Discard a result computed from a snapshot superseded by a newer
                      publish_controller call. *)
                   if Atomic.get r.ctl_version = version
                   then Atomic.set r.ctl_share share
                 with
                 | exn ->
                   Logging.error_f
                     ~section
                     "reserve compute failed for %s: %s (keeping the last share)"
                     r.ctl_diag_key
                     (Printexc.to_string exn))
               ctl_work;
             let gen = Overlay_reserve.diagnostics_generation () in
             if gen <> !seen_gen
             then (
               seen_gen := gen;
               (* One extra pass when this pass moved the pool. Never re-arm it: a
                  diagnostic that keeps changing would spin this domain forever. *)
               if not extra then backlog := true));
           loop ()
         in
         loop ())))
;;

let register_reservation
  ~exchange
  ~symbol
  ~coin
  ~key
  ~expected
  ~stress
  ~maintenance
  ~free
  ~target
  ~pending
  ~sells
  =
  let r =
    { exchange
    ; coin
    ; key
    ; diag_key = Overlay_reserve.diag_key ~exchange ~symbol
    ; expected
    ; stress
    ; maintenance
    ; input =
        { target; pending; free; positions_at = -1.0; margin_at = -1.0; sells_at = -2 }
    ; share = Atomic.make 0.0
    ; sells
    }
  in
  (* One inline pass so a restart with a live short does not open its first cycle with a
     zero share. *)
  Atomic.set r.share (compute_reservation r ~target ~pending ~free);
  Mutex.lock reserve_mutex;
  let rec add () =
    let old = Atomic.get reservations in
    if not (Atomic.compare_and_set reservations old (r :: old)) then add ()
  in
  add ();
  Atomic.incr reserve_epoch;
  Condition.signal reserve_wake;
  Mutex.unlock reserve_mutex;
  start_reserve_service ();
  r
;;

let register_controller ~exchange ~diag_key ~expected ~legs ~caches ~quote_free =
  let r =
    { ctl_exchange = exchange
    ; ctl_diag_key = diag_key
    ; ctl_expected = expected
    ; ctl_legs = legs
    ; ctl_caches = caches
    ; ctl_quote_free = quote_free
    ; ctl_input =
        { target_qty = 0.0
        ; target_entry = 0.0
        ; target_mark = 0.0
        ; maintenance = 0.0
        ; max_qty = 0.0
        ; leverage = 0.0
        ; min_liq_mult = 0.0
        ; anchor = 0.0
        ; max_trail_pct = 0.0
        ; next_add = 0.0
        ; rungs = 0
        ; add_growth = 1.0
        ; p_top_guess = 0.0
        ; stress_price = 0.0
        ; position_margin = nan
        ; account_margin = nan
        ; quote_free = nan
        }
    ; ctl_gen = -1.0, -1.0
    ; ctl_ready = false
    ; ctl_version = Atomic.make 0
    ; ctl_compute_mutex = Mutex.create ()
    ; ctl_share = Atomic.make nan
    }
  in
  Mutex.lock reserve_mutex;
  let rec add () =
    let old = Atomic.get controller_reservations in
    if not (Atomic.compare_and_set controller_reservations old (r :: old)) then add ()
  in
  add ();
  Mutex.unlock reserve_mutex;
  start_reserve_service ();
  r
;;

(* ------------------------------------------------------------------ *)
(* Persistence snapshots *)
(* ------------------------------------------------------------------ *)

type save_job =
  { owner_exchange : string
  ; owner_symbol : string
  ; id : string
  ; names : string array
  ; values : Dio_strategies.Strategy_expr.value array
  ; previous : Yojson.Basic.t ref
  }

let save_jobs : save_job Queue.t = Queue.create ()

(** One-shot work handed to the maintenance domain: JSON trace snapshots and other
    callbacks that must never run I/O on a trading domain. Bounded so a slow disk cannot
    grow the queue without limit; the oldest entry is dropped and reported. *)
let task_jobs : (string * (unit -> unit)) Queue.t = Queue.create ()

let task_capacity = 8
let tasks_dropped = Atomic.make 0
let save_mutex = Mutex.create ()
let save_wake = Condition.create ()
let save_started = Atomic.make false

(** Non-persistent work multiplexed onto the same low-priority background domain. The
    registry is a callback list so this module never depends on its users. *)
let maintenance_tasks : (string * (unit -> unit)) list Atomic.t = Atomic.make []

(** Bumped by [signal_maintenance]; the worker compares it under [save_mutex] so a
    notification that lands just before [Condition.wait] cannot be lost. *)
let maintenance_epoch = Atomic.make 0

let save_one (j : save_job) =
  let json =
    `Assoc
      (Array.to_list
         (Array.map2
            (fun name v ->
              let json =
                match v with
                | Dio_strategies.Strategy_expr.V_float f -> `Float f
                | V_int i -> `Int i
                | V_bool b -> `Bool b
                | V_string s -> `String s
                | V_none | V_unset -> `Null
              in
              name, json)
            j.names
            j.values))
  in
  if json <> !(j.previous)
  then (
    j.previous := json;
    Dio_persistence.Overlay_instance_store.save_async
      ~owner_exchange:j.owner_exchange
      ~owner_symbol:j.owner_symbol
      ~id:j.id
      json)
;;

let start_save_service () =
  if Atomic.compare_and_set save_started false true
  then (
    Logging.info_f ~section "maintenance domain started";
    ignore
      (Domain.spawn (fun () ->
         Thread_affinity.set_self_other ();
         Thread_affinity.pin_self_background ();
         Gc_config.apply ();
         let seen_maintenance = ref (-1) in
         while true do
           Mutex.lock save_mutex;
           let has_task = not (Queue.is_empty task_jobs) in
           let has_save = not (Queue.is_empty save_jobs) in
           let has_jobs = has_task || has_save in
           let epoch = Atomic.get maintenance_epoch in
           if (not has_jobs) && epoch = !seen_maintenance
           then (
             Condition.wait save_wake save_mutex;
             Mutex.unlock save_mutex)
           else (
             let task = if has_task then Some (Queue.pop task_jobs) else None in
             let job = if has_save then Some (Queue.pop save_jobs) else None in
             seen_maintenance := epoch;
             Mutex.unlock save_mutex;
             (* Maintenance first: a slow persistence write must not delay a risk
                snapshot. One save job per pass keeps the two interleaved. *)
             List.iter
               (fun (name, run) ->
                 try run () with
                 | exn ->
                   Logging.error_f
                     ~section
                     "maintenance task '%s' failed: %s"
                     name
                     (Printexc.to_string exn))
               (Atomic.get maintenance_tasks);
             (match task with
              | Some (name, f) ->
                (try f () with
                 | exn ->
                   Logging.error_f
                     ~section
                     "background task '%s' failed: %s"
                     name
                     (Printexc.to_string exn))
              | None -> ());
             match job with
             | Some j -> save_one j
             | None -> ())
         done)))
;;

(** Wake the shared maintenance domain. Safe from any domain; the epoch closes the
    check-then-wait race. *)
let signal_maintenance () =
  Atomic.incr maintenance_epoch;
  Mutex.lock save_mutex;
  Condition.signal save_wake;
  Mutex.unlock save_mutex
;;

let register_maintenance ~name ~run =
  let rec add () =
    let old = Atomic.get maintenance_tasks in
    if List.mem_assoc name old
    then ()
    else if Atomic.compare_and_set maintenance_tasks old ((name, run) :: old)
    then ()
    else add ()
  in
  add ();
  start_save_service ();
  signal_maintenance ()
;;

let enqueue_save ~owner_exchange ~owner_symbol ~id ~names ~values ~previous =
  Mutex.lock save_mutex;
  Queue.push { owner_exchange; owner_symbol; id; names; values; previous } save_jobs;
  Condition.signal save_wake;
  Mutex.unlock save_mutex;
  start_save_service ()
;;

(** Hand one-shot work to the maintenance domain. [name] identifies the task in an error
    log. Called from a trading domain, so it must stay a queue push and a signal. *)
let enqueue_background ~name f =
  let dropped = ref 0 in
  Mutex.lock save_mutex;
  if Queue.length task_jobs >= task_capacity
  then (
    ignore (Queue.pop task_jobs);
    dropped := Atomic.fetch_and_add tasks_dropped 1 + 1);
  Queue.push (name, f) task_jobs;
  Condition.signal save_wake;
  Mutex.unlock save_mutex;
  (* Power-of-two rate limit: a stuck writer drops every task, and an unthrottled warn
     would turn that into a log storm from a trading domain. *)
  let n = !dropped in
  if n > 0 && n land (n - 1) = 0
  then
    Logging.warn_f
      ~section
      "background task '%s' dropped (%d total; oldest replaced)"
      name
      n;
  start_save_service ()
;;

(** Start both workers. Called once from the main domain at engine startup; the lazy
    starts stay as a safety net for tests and embedded callers. *)
let start () =
  start_save_service ();
  start_reserve_service ()
;;
