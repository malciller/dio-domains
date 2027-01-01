(** Deterministic interpreter for a parsed strategy file AST.

    This executes the actual [Strategy_file.t] program (guards, let bindings,
    set_gate/state updates, order_replace, quote reserve/release, credit_profit
    and engine-phase dispatch) over the task's serializable state and explicit
    market/account facts. It has no I/O, clock read, or global lookup: all
    inputs come through [handlers]. *)

module File = Dio_strategies.Strategy_file
module Expr = Dio_strategies.Strategy_expr

type value = Expr.value

type handlers =
  { get_state : string -> value
  ; set_state : string -> value -> unit
  ; get_param : string -> value
  ; get_signal : string -> value
  ; get_platform : string -> value
  ; emit_order :
      market:string
      -> side:string
      -> qty:float
      -> price:float
      -> tif:string
      -> reduce_only:bool
      -> dedup_key:string
      -> unit
  ; engine_phase : string -> unit
  ; quote_reserve : float -> unit
  ; quote_release : unit -> unit
  ; credit_profit : seq:int -> qty:float -> unit
  ; price : float
  ; now : float
  ; event_kind : string
  ; event_side : string
  ; event_fields : (string * value) list
  }

let value_to_float = function
  | Expr.V_float f -> f
  | Expr.V_int i -> float_of_int i
  | Expr.V_bool b -> if b then 1.0 else 0.0
  | Expr.V_string s -> (try float_of_string (String.trim s) with _ -> 0.0)
  | Expr.V_none | Expr.V_unset -> 0.0
;;

let value_to_int v = int_of_float (value_to_float v)

let value_to_bool = function
  | Expr.V_bool b -> b
  | Expr.V_float f -> f <> 0.0
  | Expr.V_int i -> i <> 0
  | Expr.V_string s -> String.equal (String.lowercase_ascii (String.trim s)) "true"
  | Expr.V_none | Expr.V_unset -> false
;;

let value_to_string = function
  | Expr.V_string s -> s
  | Expr.V_float f -> string_of_float f
  | Expr.V_int i -> string_of_int i
  | Expr.V_bool b -> string_of_bool b
  | Expr.V_none | Expr.V_unset -> ""
;;

let state_kind (file : File.t) name =
  match List.find_opt (fun (s : File.state_decl) -> String.equal s.s_name name) file.state with
  | Some s -> Some s.s_kind
  | None -> None
;;

let coerce_state kind v =
  match kind with
  | Some File.S_bool -> Expr.V_bool (value_to_bool v)
  | Some File.S_int -> Expr.V_int (value_to_int v)
  | Some File.S_float | Some File.S_float_opt -> Expr.V_float (value_to_float v)
  | Some File.S_string | Some File.S_buy_intent_opt | Some File.S_sell_intent_opt
  | Some File.S_reserve_policy -> Expr.V_string (value_to_string v)
  | None -> v
;;

let param_kind (file : File.t) name =
  match List.find_opt (fun (p : File.param) -> String.equal p.p_name name) file.params with
  | Some p -> Some p.p_kind
  | None -> None
;;

let coerce_param kind v =
  match kind with
  | Some File.P_bool -> Expr.V_bool (value_to_bool v)
  | Some File.P_int -> Expr.V_int (value_to_int v)
  | Some File.P_float | Some File.P_range -> Expr.V_float (value_to_float v)
  | Some File.P_string | Some File.P_decimal_str | Some File.P_enum _ ->
    Expr.V_string (value_to_string v)
  | None -> v
;;

let key_of_path path = String.concat "." path

let resolve_ref
      ~file
      ~locals
      (h : handlers)
      (r : Expr.ref_)
      : value
  =
  match r.Expr.scope with
  | Expr.State ->
    coerce_state (state_kind file (key_of_path r.path)) (h.get_state (key_of_path r.path))
  | Expr.Param ->
    let key = key_of_path r.path in
    let raw = h.get_param key in
    let raw =
      match raw with
      | Expr.V_unset ->
        (match List.find_opt (fun (p : File.param) -> String.equal p.p_name key) file.params with
         | Some { p_default = Some j; _ } ->
           (match j with
            | `Bool b -> Expr.V_bool b
            | `Int i -> Expr.V_int i
            | `Float f -> Expr.V_float f
            | `String s -> Expr.V_string s
            | `List (`Float a :: _) -> Expr.V_float a
            | `List (`Int a :: _) -> Expr.V_float (float_of_int a)
            | _ -> Expr.V_unset)
         | _ -> Expr.V_unset)
      | v -> v
    in
    coerce_param (param_kind file key) raw
  | Expr.Signal -> h.get_signal (key_of_path r.path)
  | Expr.Platform -> h.get_platform (key_of_path r.path)
  | Expr.Price -> Expr.V_float h.price
  | Expr.Now -> Expr.V_float h.now
  | Expr.Local ->
    (match r.path with
     | name :: _ ->
       (match Hashtbl.find_opt locals name with
        | Some v -> v
        | None -> Expr.V_unset)
     | [] -> Expr.V_unset)
  | Expr.Event ->
    let key = key_of_path r.path in
    (match key with
     | "kind" -> Expr.V_string h.event_kind
     | "side" -> Expr.V_string h.event_side
     | _ ->
       (match List.assoc_opt key h.event_fields with
        | Some v -> v
        | None -> Expr.V_unset))
;;

let rec eval_value ~file ~locals h (e : Expr.expr) : value =
  match e with
  | Expr.Lit_float f -> Expr.V_float f
  | Lit_int i -> V_int i
  | Lit_bool b -> V_bool b
  | Lit_string s -> V_string s
  | Ref r -> resolve_ref ~file ~locals h r
  | Neg a -> V_float (-.eval_float ~file ~locals h a)
  | Add (a, b) -> V_float (eval_float ~file ~locals h a +. eval_float ~file ~locals h b)
  | Sub (a, b) -> V_float (eval_float ~file ~locals h a -. eval_float ~file ~locals h b)
  | Mul (a, b) -> V_float (eval_float ~file ~locals h a *. eval_float ~file ~locals h b)
  | Div (a, b) -> V_float (eval_float ~file ~locals h a /. eval_float ~file ~locals h b)
  | Lt (a, b) -> V_bool (eval_float ~file ~locals h a < eval_float ~file ~locals h b)
  | Le (a, b) -> V_bool (eval_float ~file ~locals h a <= eval_float ~file ~locals h b)
  | Gt (a, b) -> V_bool (eval_float ~file ~locals h a > eval_float ~file ~locals h b)
  | Ge (a, b) -> V_bool (eval_float ~file ~locals h a >= eval_float ~file ~locals h b)
  | Eq (a, b) -> V_bool (Expr.value_eq (eval_value ~file ~locals h a) (eval_value ~file ~locals h b))
  | Ne (a, b) -> V_bool (not (Expr.value_eq (eval_value ~file ~locals h a) (eval_value ~file ~locals h b)))
  | And (a, b) -> V_bool (eval_bool ~file ~locals h a && eval_bool ~file ~locals h b)
  | Or (a, b) -> V_bool (eval_bool ~file ~locals h a || eval_bool ~file ~locals h b)
  | Not a -> V_bool (not (eval_bool ~file ~locals h a))

and eval_float ~file ~locals h (e : Expr.expr) : float =
  match e with
  | Expr.Lit_float f -> f
  | Lit_int i -> float_of_int i
  | Neg a -> -.eval_float ~file ~locals h a
  | Add (a, b) -> eval_float ~file ~locals h a +. eval_float ~file ~locals h b
  | Sub (a, b) -> eval_float ~file ~locals h a -. eval_float ~file ~locals h b
  | Mul (a, b) -> eval_float ~file ~locals h a *. eval_float ~file ~locals h b
  | Div (a, b) -> eval_float ~file ~locals h a /. eval_float ~file ~locals h b
  | _ -> value_to_float (eval_value ~file ~locals h e)

and eval_bool ~file ~locals h (e : Expr.expr) : bool =
  match e with
  | Expr.Lit_bool b -> b
  | Not a -> not (eval_bool ~file ~locals h a)
  | And (a, b) -> eval_bool ~file ~locals h a && eval_bool ~file ~locals h b
  | Or (a, b) -> eval_bool ~file ~locals h a || eval_bool ~file ~locals h b
  | Lt (a, b) -> eval_float ~file ~locals h a < eval_float ~file ~locals h b
  | Le (a, b) -> eval_float ~file ~locals h a <= eval_float ~file ~locals h b
  | Gt (a, b) -> eval_float ~file ~locals h a > eval_float ~file ~locals h b
  | Ge (a, b) -> eval_float ~file ~locals h a >= eval_float ~file ~locals h b
  | Eq (a, b) -> Expr.value_eq (eval_value ~file ~locals h a) (eval_value ~file ~locals h b)
  | Ne (a, b) -> not (Expr.value_eq (eval_value ~file ~locals h a) (eval_value ~file ~locals h b))
  | _ -> value_to_bool (eval_value ~file ~locals h e)

let eval_source ~file ~locals h src =
  match Expr.parse src with
  | Ok e ->
    (try Some (eval_value ~file ~locals h e) with
     | _ -> None)
  | Error _ -> None
;;

let interpolate ~file ~locals h s =
  if not (String.contains s '$')
  then Expr.V_string s
  else (
    let out = Buffer.create (String.length s) in
    let i = ref 0 in
    let n = String.length s in
    while !i < n do
      if Char.equal s.[!i] '$'
      then (
        let j = ref (!i + 1) in
        while !j < n && Expr.is_ref_char s.[!j] do
          incr j
        done;
        if !j > !i + 1
        then (
          let raw = String.sub s (!i + 1) (!j - !i - 1) in
          (match Expr.parse_ref raw with
           | Ok r ->
             (try Buffer.add_string out (value_to_string (resolve_ref ~file ~locals h r)) with
              | _ -> ())
           | Error _ -> ());
          i := !j)
        else (
          Buffer.add_char out '$';
          incr i))
      else (
        Buffer.add_char out s.[!i];
        incr i)
    done;
    Expr.V_string (Buffer.contents out))
;;

let eval_arg ~file ~locals h j =
  match j with
  | `Bool b -> Expr.V_bool b
  | `Int i -> Expr.V_int i
  | `Float f -> Expr.V_float f
  | `Null -> Expr.V_none
  | `String s ->
    (match Expr.parse s with
     | Ok e ->
       (try eval_value ~file ~locals h e with
        | _ -> interpolate ~file ~locals h s)
     | Error _ -> interpolate ~file ~locals h s)
  | _ -> Expr.V_unset
;;

let eval_arg_src ~file ~locals h src =
  match Expr.parse src with
  | Ok e ->
    (try eval_value ~file ~locals h e with
     | _ -> interpolate ~file ~locals h src)
  | Error _ -> interpolate ~file ~locals h src
;;

let normalize_event_name s =
  let s =
    String.map
      (fun ch -> if ch = '.' then '_' else ch)
      (String.lowercase_ascii (String.trim s))
  in
  match s with
  | "book_updates" | "book_update" -> "book_update"
  | "balance_updates" | "balance_update" -> "balance_update"
  | "oracle_publishes" | "oracle_publish" -> "oracle_publish"
  | "order_fills" | "fill_happens" -> "filled"
  | "any_order_event" | "order_event" -> ""
  | _ -> s
;;

let lifecycle_events =
  [ "filled"
  ; "cancelled"
  ; "acknowledged"
  ; "amended"
  ; "failed"
  ; "rejected"
  ; "amendment_skipped"
  ; "amendment_failed"
  ; "cancel_cleanup"
  ]
;;

let event_matches expected actual =
  let expected = normalize_event_name expected in
  let actual = normalize_event_name actual in
  if String.equal expected ""
  then List.mem actual lifecycle_events
  else String.equal expected actual
;;

let rec eval_guard ~file ~locals h (g : File.guard) =
  match g with
  | File.G_event e -> event_matches e h.event_kind
  | G_side s -> String.equal h.event_side s
  | G_all gs -> List.for_all (eval_guard ~file ~locals h) gs
  | G_any gs -> List.exists (eval_guard ~file ~locals h) gs
  | G_not g -> not (eval_guard ~file ~locals h g)
  | G_expr s ->
    (match Expr.parse s with
     | Ok e ->
       (try eval_bool ~file ~locals h e with
        | _ -> false)
     | Error _ -> false)
  | G_is_none r | G_is_some r ->
    let is_none = match g with File.G_is_none _ -> true | _ -> false in
    let value =
      let src = if String.length r > 0 && Char.equal r.[0] '$' then r else "$" ^ r in
      match Expr.parse src with
      | Ok e ->
        (try Some (eval_value ~file ~locals h e) with
         | _ -> None)
      | Error _ -> None
    in
    let none =
      match value with
      | None | Some Expr.V_none | Some Expr.V_unset -> true
      | Some _ -> false
    in
    if is_none then none else not none
  | G_cooldown { since; seconds } ->
    let since_v = value_to_float (eval_arg_src ~file ~locals h since) in
    let secs = value_to_float (eval_arg_src ~file ~locals h seconds) in
    h.now -. since_v >= secs
  | G_capacity kvs ->
    List.for_all
      (fun (k, v) -> String.equal (value_to_string (h.get_platform ("capacity." ^ k))) v)
      kvs
  | G_order kvs ->
    List.for_all
      (fun (k, v) -> String.equal (value_to_string (h.get_platform ("order." ^ k))) v)
      kvs
  | G_signal kvs ->
    List.for_all
      (fun (k, v) -> String.equal (value_to_string (h.get_platform ("signal." ^ k))) v)
      kvs
  | G_engine kvs ->
    List.for_all
      (fun (k, v) -> String.equal (value_to_string (h.get_platform ("engine." ^ k))) v)
      kvs
  | G_pending s -> value_to_bool (h.get_platform ("pending." ^ s))
;;

let run_actions ~file ~locals h effects_ref action_list =
  List.iter
    (fun (a : File.action) ->
      match a.a_name with
      | "set_gate" ->
        let name =
          match List.assoc_opt "name" a.a_args with
          | Some j -> value_to_string (eval_arg ~file ~locals h j)
          | None -> ""
        in
        let value =
          match List.assoc_opt "value" a.a_args with
          | Some j -> eval_arg ~file ~locals h j
          | None -> Expr.V_none
        in
        if name <> "" then h.set_state name value
      | "order_replace" | "order.replace" ->
        let arg name = List.assoc_opt name a.a_args in
        let market =
          match arg "market" with
          | Some j -> value_to_string (eval_arg ~file ~locals h j)
          | None -> "spot"
        in
        let side =
          match arg "side" with
          | Some j -> value_to_string (eval_arg ~file ~locals h j)
          | None -> ""
        in
        let qty =
          match arg "qty" with
          | Some j -> value_to_float (eval_arg ~file ~locals h j)
          | None -> 0.0
        in
        let price =
          match arg "price" with
          | Some j -> value_to_float (eval_arg ~file ~locals h j)
          | None -> 0.0
        in
        let tif =
          match arg "tif" with
          | Some j -> value_to_string (eval_arg ~file ~locals h j)
          | None -> "GTC"
        in
        let reduce_only =
          match arg "reduce_only" with
          | Some j -> value_to_bool (eval_arg ~file ~locals h j)
          | None -> false
        in
        let dedup_key =
          match arg "dedup_key" with
          | Some j -> value_to_string (eval_arg ~file ~locals h j)
          | None -> ""
        in
        h.emit_order ~market ~side ~qty ~price ~tif ~reduce_only ~dedup_key
      | "quote_reserve" | "quote.reserve" ->
        let amount =
          match List.assoc_opt "amount" a.a_args with
          | Some j -> value_to_float (eval_arg ~file ~locals h j)
          | None -> 0.0
        in
        h.quote_reserve amount
      | "quote_release" | "quote.release" -> h.quote_release ()
      | "credit_profit" ->
        let qty =
          match List.assoc_opt "qty" a.a_args with
          | Some j -> value_to_float (eval_arg ~file ~locals h j)
          | None -> 0.0
        in
        let seq =
          match List.assoc_opt "seq" a.a_args with
          | Some j -> value_to_int (eval_arg ~file ~locals h j)
          | None -> 0
        in
        h.credit_profit ~seq ~qty
      | "market_facts" | "market.facts" | "context" -> ()
      | phase -> h.engine_phase phase;
        ignore effects_ref)
    action_list
;;

let run (file : File.t) (h : handlers) : bool =
  let stopped = ref false in
  List.iter
    (fun (st : File.step) ->
      if not !stopped
      then (
        let locals = Hashtbl.create 8 in
        List.iter
          (fun (name, src) ->
            match eval_source ~file ~locals h src with
            | Some v -> Hashtbl.replace locals name v
            | None -> ())
          st.st_let;
        let pass =
          match st.st_when with
          | None -> true
          | Some g ->
            (try eval_guard ~file ~locals h g with
             | _ -> false)
        in
        let actions = if pass then st.st_then else st.st_else in
        let dummy = ref [] in
        run_actions ~file ~locals h dummy actions;
        if pass && st.st_stop then stopped := true))
    file.steps;
  !stopped
;;
