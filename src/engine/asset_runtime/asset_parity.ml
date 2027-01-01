(** Canonical effect comparison utilities shared by golden-trace conformance

    and shadow reports. They compare two semantic effect streams and never run
    the task themselves; the reference stream must come from recorded pre-cutover /
    golden decisions. *)

open Dio_runtime
open Runtime_protocol

type divergence =
  { step : int
  ; expected : string list
  ; actual : string list
  }

let side_key (s : side) =
  match s with
  | Buy -> "buy"
  | Sell -> "sell"
;;

let fmt_float f = Printf.sprintf "%.12g" f

let canonical_intent (k : intent_kind) =
  match k with
  | Place { symbol; side; price; qty } ->
    Printf.sprintf
      "place:%s:%s:%s:%s"
      symbol
      (side_key side)
      (fmt_float price)
      (fmt_float qty)
  | Amend { symbol; order_id; price; qty } ->
    Printf.sprintf
      "amend:%s:%s:%s:%s"
      symbol
      order_id
      (fmt_float price)
      (fmt_float qty)
  | Cancel { symbol; order_id } ->
    Printf.sprintf "cancel:%s:%s" symbol order_id
;;

let canonical_effects (effects : effect list) =
  List.map (fun (e : effect) -> canonical_intent e.intent) effects
;;

let compare_canonical ~step ~expected ~actual =
  if expected = actual
  then Ok ()
  else Error { step; expected; actual }
;;

let compare_effects ~step ~expected ~actual =
  compare_canonical
    ~step
    ~expected:(canonical_effects expected)
    ~actual:(canonical_effects actual)
;;

let format_divergence (d : divergence) =
  let show label xs =
    match xs with
    | [] -> label ^ "=[]"
    | _ -> label ^ "=[" ^ String.concat "; " xs ^ "]"
  in
  Printf.sprintf
    "step %d: %s expected %s"
    d.step
    (show "actual" d.actual)
    (show "shadow" d.expected)
;;
