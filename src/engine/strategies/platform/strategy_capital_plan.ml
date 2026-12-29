(** Per-venue capital priority walk, published by the oracle each pass so the
    execution-side capital-low log can report the free-quote threshold at which a strategy
    resumes. Slots are in config presentation order: smaller [priority] claims first. *)

type slot =
  { symbol : string
  ; priority : int (** Config presentation position; smaller is senior. *)
  ; need_quote : float (** Quote the next buy costs at the pass price. *)
  ; resting_buy : bool (** Already funded from the pool; consumes no free quote. *)
  }

type plan =
  { updated_at : float
  ; slots : slot list
  }

type resume =
  { rank : int (** 1-based position in the walk. *)
  ; total : int
  ; threshold : float (** Free quote at which every senior claim plus this buy fits. *)
  ; ahead : slot list (** Senior slots in claim order, self excluded. *)
  }

(* A stale plan (oracle stopped publishing) must not decorate logs with numbers that no
   longer describe the live pool. *)
let plan_ttl_s = 300.0
let plans : (string, plan) Hashtbl.t = Hashtbl.create 8
let plans_mutex = Mutex.create ()

(** Uncapped overlay requirement for a venue, registered by the engine at load. The pool
    absorbs every quote up to this figure before a grid sees capital, so it is the number
    a resume forecast must clear. [nan] until registered or outside the engine. *)
let overlay_required_hook : (string -> float) ref = ref (fun _ -> Float.nan)

let set_overlay_required f = overlay_required_hook := f

let overlay_required ~exchange =
  try !overlay_required_hook exchange with
  | _ -> Float.nan
;;

(** Coin and price at which the venue's overlay requirement falls enough for [budget]
    quote to remain free, registered by the engine. [None] when no solvable book remains
    or no decline reaches the budget. *)
let overlay_release_hook : (string -> float -> (string * float) option) ref =
  ref (fun _ _ -> None)
;;

let set_overlay_release f = overlay_release_hook := f

let overlay_release ~exchange ~budget =
  try !overlay_release_hook exchange budget with
  | _ -> None
;;

(** Fresh affordability of one grid's next buy, for its co-located short overlay.
    [capital_low] is a latch: it says the parent was unfunded, not that it still is. One
    atomic per (venue, symbol); callers resolve it once. Defaults to [true]: an overlay
    must not open a stand-in short before its parent has actually published an unfunded
    verdict. *)
let funding : (string, bool Atomic.t) Hashtbl.t = Hashtbl.create 8

let funding_mutex = Mutex.create ()

let funding_atomic ~exchange ~symbol =
  let key = exchange ^ "|" ^ symbol in
  Mutex.lock funding_mutex;
  let a =
    match Hashtbl.find_opt funding key with
    | Some a -> a
    | None ->
      let a = Atomic.make true in
      Hashtbl.replace funding key a;
      a
  in
  Mutex.unlock funding_mutex;
  a
;;

let publish_funded atomic value = Atomic.set atomic value

let publish ~exchange slots =
  Mutex.lock plans_mutex;
  Hashtbl.replace plans exchange { updated_at = Unix.gettimeofday (); slots };
  Mutex.unlock plans_mutex
;;

let snapshot ~exchange =
  Mutex.lock plans_mutex;
  let plan = Hashtbl.find_opt plans exchange in
  Mutex.unlock plans_mutex;
  match plan with
  | Some p when Unix.gettimeofday () -. p.updated_at <= plan_ttl_s -> Some p
  | _ -> None
;;

(** Walk the venue's slots in priority order and return [symbol]'s rank and the cumulative
    free quote required to reach its buy. [own_need] is the caller's live buy cost, which
    may differ slightly from the pass-time figure in the plan. *)
let resume ~exchange ~symbol ~own_need =
  match snapshot ~exchange with
  | None -> None
  | Some { slots; _ } ->
    let slots =
      List.stable_sort (fun (a : slot) b -> compare a.priority b.priority) slots
    in
    let total = List.length slots in
    let rec walk rank ahead = function
      | [] -> None
      | (s : slot) :: rest ->
        if String.equal s.symbol symbol
        then (
          let threshold =
            List.fold_left
              (fun acc (a : slot) -> if a.resting_buy then acc else acc +. a.need_quote)
              own_need
              ahead
          in
          Some { rank = rank + 1; total; threshold; ahead = List.rev ahead })
        else walk (rank + 1) (s :: ahead) rest
    in
    walk 0 [] slots
;;
