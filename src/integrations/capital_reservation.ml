(** Venue-agnostic quote-capital reservations.

    An overlay that needs quote capital for margin can reserve it here. The grid reads the
    total reservation for its exchange and sizes new buys from the remainder. This is a
    dynamic senior claim, not a static split: the owner replaces its amount every cycle
    and releases it when the claim is gone.

    Keys are [exchange ^ "|" ^ owner]. Copy-on-write keeps reads lock-free.

    Table and per-exchange mutation counter share one atomic record, so [snapshot] returns
    a consistent [(total, generation)]. A write bumps the counter only when the stored
    amount changes; an unchanged cycle keeps in-flight oracle decisions valid. *)

type store =
  { gens : (string, int) Hashtbl.t
  ; table : (string, float) Hashtbl.t
  }

let store : store Atomic.t =
  Atomic.make { gens = Hashtbl.create 4; table = Hashtbl.create 8 }
;;

let key exchange owner = exchange ^ "|" ^ owner

let gen_of s ~exchange =
  try Hashtbl.find s.gens exchange with
  | Not_found -> 0
;;

(** Sets (or replaces) [owner]'s reservation. Bumps the exchange generation only on a real
    change. A non-positive amount removes the claim. *)
let set ~exchange ~owner ~amount =
  let k = key exchange owner in
  let rec loop () =
    let old = Atomic.get store in
    match Hashtbl.find_opt old.table k with
    | Some a when amount > 0.0 && Float.equal a amount -> ()
    | None when amount <= 0.0 -> ()
    | _ ->
      let table = Hashtbl.copy old.table in
      if amount > 0.0 then Hashtbl.replace table k amount else Hashtbl.remove table k;
      let gens = Hashtbl.copy old.gens in
      Hashtbl.replace gens exchange (gen_of old ~exchange + 1);
      if Atomic.compare_and_set store old { gens; table } then () else loop ()
  in
  loop ()
;;

let release ~exchange ~owner = set ~exchange ~owner ~amount:0.0

(** True when [k] is an [exchange|...] key. Compared in place: the table is keyed by
    [exchange ^ "|" ^ owner], and slicing the exchange out allocated once per reservation
    on every read - the fact refresh reads this on every event. *)
let key_belongs_to ~exchange k =
  let n = String.length exchange in
  String.length k > n
  && Char.equal (String.unsafe_get k n) '|'
  && String.starts_with ~prefix:exchange k
;;

(** Consistent [(reserved total, generation)] for [exchange] from one atomic read. *)
let snapshot ~exchange =
  let s = Atomic.get store in
  let total =
    Hashtbl.fold
      (fun k v acc -> if key_belongs_to ~exchange k then acc +. v else acc)
      s.table
      0.0
  in
  total, gen_of s ~exchange
;;

(** Total reserved quote for [exchange]. *)
let get_total ~exchange =
  Hashtbl.fold
    (fun k v acc -> if key_belongs_to ~exchange k then acc +. v else acc)
    (Atomic.get store).table
    0.0
;;

(** Mutation counter for [exchange]. *)
let generation ~exchange = gen_of (Atomic.get store) ~exchange

(** Available quote after the senior reservations, clamped at zero. *)
let available ~exchange ~quote = Float.max 0.0 (quote -. get_total ~exchange)
