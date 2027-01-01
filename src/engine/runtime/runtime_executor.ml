(** Account-scoped order executor core.

    The executor is the sole writer for one (venue, account) partition. It
    fences task ownership epochs, deduplicates intents by stable effect id,
    journals intent/outcome transitions before acting on the venue, and
    reconciles ambiguous pending intents against the venue on recovery.
    Venue transport is an injected adapter so the protocol, recovery and
    exactly-once bookkeeping can be tested without a real venue. *)

open Runtime_protocol

type order_state =
  | Open
  | Filled
  | Cancelled

type venue_order =
  { order_id : string
  ; client_order_id : string
  ; symbol : string
  ; side : side
  ; price : float
  ; qty : float
  ; state : order_state
  }

type venue =
  { place :
      client_order_id:string
      -> symbol:string
      -> side:side
      -> price:float
      -> qty:float
      -> (venue_order, string) result
  ; cancel : order_id:string -> (venue_order, string) result
  ; amend : order_id:string -> price:float -> qty:float -> (venue_order, string) result
  ; lookup_client : string -> (venue_order option, string) result
  ; lookup_order : string -> (venue_order option, string) result
  }

type accept_result =
  | Accepted of order_event
  | Duplicate of order_event
  | Rejected of order_event
  | Conflict of
      { existing : order_event
      ; reason : string
      }
  | Stale_epoch of { current : int64 }
  | No_fence

type journal_record =
  | JFence of
      { task_id : string
      ; epoch : int64
      }
  | JPending of intent
  | JOutcome of order_event
  | JVenueEvent of order_event

type t =
  { venue : venue
  ; journal_path : string
  ; journal_fd : Unix.file_descr
  ; durable : bool
  ; fences : (string, int64) Hashtbl.t
  ; pending : (string * int64, intent) Hashtbl.t
  ; intents : (string * int64, intent) Hashtbl.t
  ; dedupe : (string * int64, order_event) Hashtbl.t
  ; orders : (string, string) Hashtbl.t
  ; order_owner : (string, string) Hashtbl.t
  ; next_seq : (string, int64) Hashtbl.t
  ; mutable events : order_event list
  }

let max_journal_record = 1 lsl 20

let write_all fd bytes =
  let rec go off =
    if off < Bytes.length bytes
    then
      match Unix.write fd bytes off (Bytes.length bytes - off) with
      | n -> go (off + n)
      | exception Unix.Unix_error (Unix.EINTR, _, _) -> go off
  in
  go 0
;;

let encode_record = function
  | JFence { task_id; epoch } ->
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u8 w 0;
    Runtime_codec.write_string w task_id;
    Runtime_codec.write_i64 w epoch;
    Runtime_codec.contents w
  | JPending intent ->
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u8 w 1;
    Runtime_codec.write_string w (encode_intent intent);
    Runtime_codec.contents w
  | JOutcome ev ->
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u8 w 2;
    Runtime_codec.write_string w (encode_order_event ev);
    Runtime_codec.contents w
  | JVenueEvent ev ->
    let w = Runtime_codec.writer () in
    Runtime_codec.write_u8 w 3;
    Runtime_codec.write_string w (encode_order_event ev);
    Runtime_codec.contents w
;;

let decode_record raw =
  let r = Runtime_codec.reader raw in
  match Runtime_codec.read_u8 r with
  | 0 ->
    let task_id = Runtime_codec.read_string r in
    let epoch = Runtime_codec.read_i64 r in
    Runtime_codec.finish r;
    JFence { task_id; epoch }
  | 1 ->
    let payload = Runtime_codec.read_string r in
    Runtime_codec.finish r;
    JPending (decode_intent payload)
  | 2 ->
    let payload = Runtime_codec.read_string r in
    Runtime_codec.finish r;
    JOutcome (decode_order_event payload)
  | 3 ->
    let payload = Runtime_codec.read_string r in
    Runtime_codec.finish r;
    JVenueEvent (decode_order_event payload)
  | tag -> failwith (Printf.sprintf "invalid executor journal tag %d" tag)
;;

let append_record t record =
  let payload = encode_record record in
  let frame = Bytes.create (4 + String.length payload) in
  let len = String.length payload in
  let set32 i v =
    Bytes.set frame i (Char.chr (v land 0xff));
    Bytes.set frame (i + 1) (Char.chr ((v lsr 8) land 0xff));
    Bytes.set frame (i + 2) (Char.chr ((v lsr 16) land 0xff));
    Bytes.set frame (i + 3) (Char.chr ((v lsr 24) land 0xff))
  in
  set32 0 len;
  Bytes.blit_string payload 0 frame 4 len;
  write_all t.journal_fd frame;
  if t.durable then Unix.fsync t.journal_fd
;;

let read_journal path =
  if not (Sys.file_exists path)
  then [], 0
  else
    let ic = open_in_bin path in
    Fun.protect
      ~finally:(fun () -> close_in_noerr ic)
      (fun () ->
        let len = in_channel_length ic in
        let data = really_input_string ic len in
        let rec loop off records =
          if off + 4 > len
          then List.rev records, off
          else (
            let b i = Char.code data.[off + i] in
            let n = b 0 lor (b 1 lsl 8) lor (b 2 lsl 16) lor (b 3 lsl 24) in
            if n < 0 || n > max_journal_record || off + 4 + n > len
            then List.rev records, off
            else (
              let raw = String.sub data (off + 4) n in
              match decode_record raw with
              | record -> loop (off + 4 + n) (record :: records)
              | exception _ -> List.rev records, off))
        in
        loop 0 [])
;;

let fsync_dir path =
  try
    let dir = Filename.dirname path in
    let fd = Unix.openfile dir [ Unix.O_RDONLY ] 0 in
    Unix.fsync fd;
    Unix.close fd
  with
  | _ -> ()
;;

let client_order_id task_id effect_id =
  Printf.sprintf "dio-%s-%Ld" task_id effect_id
;;

let event_for t task_id effect_id kind =
  let seq =
    match Hashtbl.find_opt t.next_seq task_id with
    | Some s -> s
    | None -> 1L
  in
  Hashtbl.replace t.next_seq task_id (Int64.add seq 1L);
  { task_id; seq; effect_id; kind }
;;

(* A pending marker must be removed when the outcome is recorded. *)
let remove_pending t task_id effect_id = Hashtbl.remove t.pending (task_id, effect_id)

let record_outcome t ev ~journal =
  remove_pending t ev.task_id ev.effect_id;
  Hashtbl.replace t.dedupe (ev.task_id, ev.effect_id) ev;
  t.events <- ev :: t.events;
  if journal then append_record t (JOutcome ev)
;;

let order_for_intent t (intent : intent) =
  match intent.kind with
  | Place _ -> Ok ""
  | Amend { order_id; _ } | Cancel { order_id; _ } ->
    (match Hashtbl.find_opt t.order_owner order_id with
     | Some owner when String.equal owner intent.task_id -> Ok order_id
     | Some _ -> Error "order belongs to another task"
     | None -> Error "unknown order")
;;

let apply_venue_order t (intent : intent) (vo : venue_order) =
  Hashtbl.replace t.orders vo.order_id vo.client_order_id;
  Hashtbl.replace t.order_owner vo.order_id intent.task_id;
  vo
;;

let outcome_kind_of_intent _t (intent : intent) (order : venue_order) : order_event_kind =
  match intent.kind with
  | Place _ -> Accepted { order_id = order.order_id; client_order_id = order.client_order_id }
  | Cancel { order_id; _ } -> Cancelled { order_id; reason = "requested" }
  | Amend { order_id; _ } -> Amended { order_id; price = order.price; qty = order.qty }
;;

let dispatch_intent t (intent : intent) =
  match intent.kind with
  | Place { symbol; side; price; qty } ->
    let cid = client_order_id intent.task_id intent.effect_id in
    (match t.venue.place ~client_order_id:cid ~symbol ~side ~price ~qty with
     | Ok vo ->
       let vo = apply_venue_order t intent vo in
       Ok vo
     | Error e -> Error e)
  | Cancel { order_id; _ } ->
    (match t.venue.cancel ~order_id with
     | Ok vo ->
       let vo = apply_venue_order t intent vo in
       Ok vo
     | Error e -> Error e)
  | Amend { order_id; price; qty; _ } ->
    (match t.venue.amend ~order_id ~price ~qty with
     | Ok vo ->
       let vo = apply_venue_order t intent vo in
       Ok vo
     | Error e -> Error e)
;;

let reject_event t (intent : intent) reason =
  let ev = event_for t intent.task_id intent.effect_id (Rejected { reason }) in
  record_outcome t ev ~journal:true;
  ev
;;

let same_effect_identity (a : intent) (b : intent) =
  String.equal a.task_id b.task_id
  && Int64.equal a.effect_id b.effect_id
  && String.equal
       (encode_intent { a with owner_epoch = 0L; task_id = ""; effect_id = 0L })
       (encode_intent { b with owner_epoch = 0L; task_id = ""; effect_id = 0L })
;;

let accept t (intent : intent) =
  match Hashtbl.find_opt t.fences intent.task_id with
  | None -> No_fence
  | Some fence when Int64.compare intent.owner_epoch fence <> 0 ->
    Stale_epoch { current = fence }
  | Some _ ->
    (match Hashtbl.find_opt t.dedupe (intent.task_id, intent.effect_id) with
     | Some ev ->
       (match Hashtbl.find_opt t.intents (intent.task_id, intent.effect_id) with
        | Some prior when same_effect_identity prior intent -> Duplicate ev
        | Some _ ->
          Conflict { existing = ev; reason = "effect id reused with different intent" }
        | None -> Conflict { existing = ev; reason = "missing prior intent for effect id" })
     | None ->
       (match order_for_intent t intent with
        | Error reason ->
          let ev = reject_event t intent reason in
          Rejected ev
        | Ok _ ->
          append_record t (JPending intent);
          Hashtbl.replace t.intents (intent.task_id, intent.effect_id) intent;
          Hashtbl.replace t.pending (intent.task_id, intent.effect_id) intent;
          (match dispatch_intent t intent with
           | Error reason ->
             let ev = reject_event t intent reason in
             Rejected ev
           | Ok vo ->
             let kind = outcome_kind_of_intent t intent vo in
             let ev = event_for t intent.task_id intent.effect_id kind in
             record_outcome t ev ~journal:true;
             Accepted ev)))
;;

let advance_fence t ~task_id ~epoch =
  match Hashtbl.find_opt t.fences task_id with
  | Some current when Int64.compare epoch current = 0 -> Ok current
  | Some current when Int64.compare epoch current < 0 -> Error current
  | _ ->
    Hashtbl.replace t.fences task_id epoch;
    append_record t (JFence { task_id; epoch });
    Ok epoch
;;

(** Reconcile an intent that was journaled before the executor went down.
    Place is resolved by deterministic client-order id; cancel/amend inspect
    the venue order. Only when the venue proves the action did not happen may
    it be dispatched again. *)
let reconcile_pending t (intent : intent) =
  match intent.kind with
  | Place _ ->
    let cid = client_order_id intent.task_id intent.effect_id in
    (match t.venue.lookup_client cid with
     | Error e -> Error e
     | Ok (Some vo) ->
       let vo = apply_venue_order t intent vo in
       let ev = event_for t intent.task_id intent.effect_id (outcome_kind_of_intent t intent vo) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok None ->
       (* The venue proves the place never landed; resubmitting with the same
          deterministic client id is safe and is the only resend allowed. *)
       (match dispatch_intent t intent with
        | Error e -> Error e
        | Ok vo ->
          let ev = event_for t intent.task_id intent.effect_id (outcome_kind_of_intent t intent vo) in
          record_outcome t ev ~journal:true;
          Ok ev))
  | Cancel { order_id; _ } ->
    (match t.venue.lookup_order order_id with
     | Error e -> Error e
     | Ok None ->
       let ev = event_for t intent.task_id intent.effect_id (Rejected { reason = "order not found on reconciliation" }) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok (Some { state = Cancelled; _ }) ->
       let ev = event_for t intent.task_id intent.effect_id (Cancelled { order_id; reason = "reconciled" }) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok (Some { state = Filled; _ }) ->
       let ev = event_for t intent.task_id intent.effect_id (Rejected { reason = "order already filled" }) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok (Some { state = Open; _ }) ->
       (match dispatch_intent t intent with
        | Error e -> Error e
        | Ok vo ->
          let ev = event_for t intent.task_id intent.effect_id (outcome_kind_of_intent t intent vo) in
          record_outcome t ev ~journal:true;
          Ok ev))
  | Amend { order_id; price; qty; _ } ->
    (match t.venue.lookup_order order_id with
     | Error e -> Error e
     | Ok None ->
       let ev = event_for t intent.task_id intent.effect_id (Rejected { reason = "order not found on reconciliation" }) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok (Some vo) when vo.price = price && vo.qty = qty ->
       let ev = event_for t intent.task_id intent.effect_id (Amended { order_id; price; qty }) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok (Some { state = Cancelled; _ }) | Ok (Some { state = Filled; _ }) ->
       let ev = event_for t intent.task_id intent.effect_id (Rejected { reason = "order no longer open" }) in
       record_outcome t ev ~journal:true;
       Ok ev
     | Ok (Some _) ->
       (match dispatch_intent t intent with
        | Error e -> Error e
        | Ok vo ->
          let ev = event_for t intent.task_id intent.effect_id (outcome_kind_of_intent t intent vo) in
          record_outcome t ev ~journal:true;
          Ok ev))
;;

let create ?(durable = true) ~journal_path ~venue () =
  let records, good_len = read_journal journal_path in
  let fd = Unix.openfile journal_path [ Unix.O_RDWR; Unix.O_CREAT ] 0o600 in
  (try Unix.ftruncate fd good_len with
   | _ -> ());
  ignore (Unix.lseek fd good_len Unix.SEEK_SET);
  let t =
    { venue
    ; journal_path
    ; journal_fd = fd
    ; durable
    ; fences = Hashtbl.create 16
    ; pending = Hashtbl.create 16
    ; intents = Hashtbl.create 64
    ; dedupe = Hashtbl.create 64
    ; orders = Hashtbl.create 64
    ; order_owner = Hashtbl.create 64
    ; next_seq = Hashtbl.create 16
    ; events = []
    }
  in
  List.iter
    (function
      | JFence { task_id; epoch } -> Hashtbl.replace t.fences task_id epoch
      | JPending intent ->
        Hashtbl.replace t.intents (intent.task_id, intent.effect_id) intent;
        Hashtbl.replace t.pending (intent.task_id, intent.effect_id) intent
      | JOutcome ev ->
        remove_pending t ev.task_id ev.effect_id;
        Hashtbl.replace t.dedupe (ev.task_id, ev.effect_id) ev;
        let next =
          match Hashtbl.find_opt t.next_seq ev.task_id with
          | Some s -> Int64.max s (Int64.add ev.seq 1L)
          | None -> Int64.add ev.seq 1L
        in
        Hashtbl.replace t.next_seq ev.task_id next;
        (match ev.kind with
         | Accepted { order_id; client_order_id } ->
           Hashtbl.replace t.orders order_id client_order_id;
           Hashtbl.replace t.order_owner order_id ev.task_id
         | _ -> ())
      | JVenueEvent ev ->
        let next =
          match Hashtbl.find_opt t.next_seq ev.task_id with
          | Some s -> Int64.max s (Int64.add ev.seq 1L)
          | None -> Int64.add ev.seq 1L
        in
        Hashtbl.replace t.next_seq ev.task_id next)
    records;
  let pending =
    Hashtbl.fold (fun _ (intent : intent) acc -> intent :: acc) t.pending []
    |> List.sort (fun (a : intent) (b : intent) ->
      let c = String.compare a.task_id b.task_id in
      if c <> 0 then c else Int64.compare a.effect_id b.effect_id)
  in
  let rec reconcile = function
    | [] -> Ok t
    | (intent : intent) :: rest ->
      (match reconcile_pending t (intent : intent) with
       | Ok _ -> reconcile rest
       | Error e ->
         Unix.close fd;
         Error (Printf.sprintf "reconcile %s/%Ld: %s" intent.task_id intent.effect_id e))
  in
  reconcile pending
;;

let close t =
  (try Unix.fsync t.journal_fd with
   | _ -> ());
  Unix.close t.journal_fd
;;

let drain_events t =
  let out = List.rev t.events in
  t.events <- [];
  out
;;

let current_fence t task_id = Hashtbl.find_opt t.fences task_id
let journal_path t = t.journal_path

let order_id_of_kind (kind : order_event_kind) =
  match kind with
  | Accepted { order_id; _ }
  | Filled { order_id; _ }
  | Cancelled { order_id; _ }
  | Amended { order_id; _ }
  | Reconciled { order_id; _ } -> Some order_id
  | Rejected _ -> None
;;

let record_venue_event t ~task_id kind =
  match Hashtbl.find_opt t.fences task_id with
  | None -> Error "no fence for task"
  | Some _ ->
    let owner_ok =
      match order_id_of_kind kind with
      | None -> true
      | Some order_id ->
        (match Hashtbl.find_opt t.order_owner order_id with
         | Some owner -> String.equal owner task_id
         | None -> true)
    in
    if not owner_ok
    then Error "venue order belongs to another task"
    else (
      let ev = event_for t task_id 0L kind in
      append_record t (JVenueEvent ev);
      t.events <- ev :: t.events;
      Ok ev)
;;

let pending_intents t =
  Hashtbl.fold (fun _ (intent : intent) acc -> intent :: acc) t.pending []
  |> List.sort (fun (a : intent) (b : intent) ->
    let c = String.compare a.task_id b.task_id in
    if c <> 0 then c else Int64.compare a.effect_id b.effect_id)
;;

let reconcile_all t =
  let rec go = function
    | [] -> Ok ()
    | (intent : intent) :: rest ->
      (match reconcile_pending t intent with
       | Ok _ -> go rest
       | Error e ->
         Error
           (Printf.sprintf
              "reconcile %s/%Ld: %s"
              intent.task_id
              intent.effect_id
              e))
  in
  go (pending_intents t)
;;
;;
