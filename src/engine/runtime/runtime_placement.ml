(** Deterministic lane placement and rebalancing policy.

    Placement is a pure function of lane capacity and task duty estimates so a
    startup plan is reviewable. Rebalancing is deliberately conservative:
    only shared, migratable tasks move; moves require an overloaded source
    lane, a lower projected target load by more than hysteresis, no recent
    migration of that task, and a per-tick move budget. Exclusive assignments
    are not changed by this policy. *)

type mode =
  | Exclusive
  | Shared

type lane =
  { id : string
  ; mode : mode
  ; capacity : float
  }

type task =
  { id : string
  ; exclusive : bool
  ; duty : float
  ; no_migrate : bool
  }

type plan =
  { assignment : (string * string) list
  ; projected_load : (string * float) list
  ; warnings : string list
  }

type policy =
  { hysteresis : float
  ; cooldown_s : float
  ; max_migrations_per_tick : int
  ; high_water : float
  }

type move =
  { task_id : string
  ; from_lane : string
  ; to_lane : string
  ; projected_gain : float
  ; reason : string
  }

let validate lanes tasks =
  let lane_ids = Hashtbl.create 8 in
  let rec check_lanes = function
    | [] -> Ok ()
    | (l : lane) :: rest ->
      if Hashtbl.mem lane_ids l.id
      then Error ("duplicate lane " ^ l.id)
      else if l.capacity <= 0.0
      then Error ("non-positive capacity on lane " ^ l.id)
      else (
        Hashtbl.add lane_ids l.id l;
        check_lanes rest)
  in
  match check_lanes lanes with
  | Error e -> Error e
  | Ok () ->
    let task_ids = Hashtbl.create 16 in
    let rec check_tasks = function
      | [] -> Ok ()
      | (t : task) :: rest ->
        if Hashtbl.mem task_ids t.id
        then Error ("duplicate task " ^ t.id)
        else if t.duty < 0.0
        then Error ("negative duty on task " ^ t.id)
        else (
          Hashtbl.add task_ids t.id t;
          check_tasks rest)
    in
    check_tasks tasks
;;

let plan ~lanes ~tasks =
  match validate lanes tasks with
  | Error e -> Error e
  | Ok () ->
    let lanes = List.sort (fun (a : lane) (b : lane) -> String.compare a.id b.id) lanes in
    let exclusive_lanes =
      List.filter (fun (l : lane) -> l.mode = Exclusive) lanes |> Array.of_list
    in
    let shared_lanes =
      List.filter (fun (l : lane) -> l.mode = Shared) lanes |> Array.of_list
    in
    let exclusive_tasks =
      List.filter (fun (t : task) -> t.exclusive) tasks
      |> List.sort (fun (a : task) (b : task) -> String.compare a.id b.id)
    in
    let shared_tasks =
      List.filter (fun (t : task) -> not t.exclusive) tasks
      |> List.sort (fun (a : task) (b : task) ->
        let c = Float.compare b.duty a.duty in
        if c <> 0 then c else String.compare a.id b.id)
    in
    if List.length exclusive_tasks > Array.length exclusive_lanes
    then Error "more exclusive tasks than exclusive lanes"
    else if shared_tasks <> [] && Array.length shared_lanes = 0
    then Error "shared tasks configured but no shared lanes"
    else (
      let assignment = ref [] in
      let loads = Hashtbl.create 16 in
      List.iter (fun (l : lane) -> Hashtbl.replace loads l.id 0.0) lanes;
      List.iteri
        (fun i t ->
          let lane = exclusive_lanes.(i) in
          assignment := (t.id, lane.id) :: !assignment;
          Hashtbl.replace loads lane.id (Hashtbl.find loads lane.id +. t.duty))
        exclusive_tasks;
      List.iter
        (fun (t : task) ->
          let best =
            Array.fold_left
              (fun acc (lane : lane) ->
                let projected =
                  (Hashtbl.find loads lane.id +. t.duty) /. lane.capacity
                in
                match acc with
                | None -> Some (projected, lane)
                | Some (best_proj, best_lane) ->
                  if projected < best_proj
                     || (projected = best_proj && String.compare lane.id best_lane.id < 0)
                  then Some (projected, lane)
                  else acc)
              None
              shared_lanes
          in
          match best with
          | None -> ()
          | Some (_, lane) ->
            assignment := (t.id, lane.id) :: !assignment;
            Hashtbl.replace loads lane.id (Hashtbl.find loads lane.id +. t.duty))
        shared_tasks;
      let lane_by_id = Hashtbl.create 8 in
      List.iter (fun (l : lane) -> Hashtbl.add lane_by_id l.id l) lanes;
      let warnings =
        Hashtbl.fold
          (fun id load acc ->
            let lane = Hashtbl.find lane_by_id id in
            if load > lane.capacity +. 1e-9
            then
              Printf.sprintf
                "lane %s projected load %.3f exceeds capacity %.3f"
                id
                load
                lane.capacity
              :: acc
            else acc)
          loads
          []
        |> List.sort String.compare
      in
      Ok
        { assignment = List.sort compare !assignment
        ; projected_load =
            Hashtbl.fold (fun k v acc -> (k, v) :: acc) loads [] |> List.sort compare
        ; warnings
        })
;;

(** Propose conservative rebalances for one control tick. [last_moved] maps
    task id to the wall-clock time of its last migration. *)
let suggest_moves
      (policy : policy)
      ~lanes
      ~tasks
      ~current
      ~(last_moved : (string * float) list)
      ~now_s
  =
  let task_by_id =
    List.fold_left (fun acc (t : task) -> Hashtbl.replace acc t.id t; acc) (Hashtbl.create 16) tasks
  in
  let load = Hashtbl.create 8 in
  List.iter (fun (l : lane) -> Hashtbl.replace load l.id 0.0) lanes;
  List.iter
    (fun (task_id, lane_id) ->
      match Hashtbl.find_opt task_by_id task_id with
      | Some task when Hashtbl.mem load lane_id ->
        Hashtbl.replace load lane_id (Hashtbl.find load lane_id +. task.duty)
      | _ -> ())
    current;
  let shared_lanes = List.filter (fun (l : lane) -> l.mode = Shared) lanes in
  let overloaded =
    shared_lanes
    |> List.filter (fun (l : lane) -> Hashtbl.find load l.id > l.capacity *. policy.high_water)
    |> List.sort (fun (a : lane) (b : lane) ->
      let c = Float.compare (Hashtbl.find load b.id) (Hashtbl.find load a.id) in
      if c <> 0 then c else String.compare a.id b.id)
  in
  let moves = ref [] in
  let moved_from = Hashtbl.create 4 in
  let moved_to = Hashtbl.create 4 in
  List.iter
    (fun (source : lane) ->
      if List.length !moves < policy.max_migrations_per_tick
         && not (Hashtbl.mem moved_from source.id)
      then (
        let candidates =
          List.filter_map
            (fun (task_id, lane_id) ->
              if not (String.equal lane_id source.id)
              then None
              else
                match Hashtbl.find_opt task_by_id task_id with
                | None -> None
                | Some (t : task) ->
                  let recent =
                    match List.assoc_opt t.id last_moved with
                    | Some at -> now_s -. at < policy.cooldown_s
                    | None -> false
                  in
                  if t.exclusive || t.no_migrate || recent
                  then None
                  else Some t)
            current
          |> List.sort (fun (a : task) (b : task) ->
            let c = Float.compare b.duty a.duty in
            if c <> 0 then c else String.compare a.id b.id)
        in
        let source_load = Hashtbl.find load source.id in
        let rec try_candidates = function
          | [] -> ()
          | (t : task) :: rest ->
            let target =
              shared_lanes
              |> List.filter (fun (l : lane) -> not (String.equal l.id source.id))
              |> List.filter (fun (l : lane) -> not (Hashtbl.mem moved_to l.id))
              |> List.sort (fun (a : lane) (b : lane) ->
                let la = Hashtbl.find load a.id and lb = Hashtbl.find load b.id in
                let c = Float.compare la lb in
                if c <> 0 then c else String.compare a.id b.id)
              |> List.find_opt (fun (l : lane) ->
                let after = Hashtbl.find load l.id +. t.duty in
                after <= l.capacity *. policy.high_water
                && after <= source_load -. t.duty -. policy.hysteresis)
            in
            (match target with
             | None -> try_candidates rest
             | Some (l : lane) ->
               let target_before = Hashtbl.find load l.id in
               let gain =
                 (source_load -. t.duty) -. (target_before +. t.duty)
               in
               moves :=
                 { task_id = t.id
                 ; from_lane = source.id
                 ; to_lane = l.id
                 ; projected_gain = gain
                 ; reason =
                     Printf.sprintf
                       "lane %s load %.3f over high-water %.3f"
                       source.id
                       source_load
                       (source.capacity *. policy.high_water)
                 }
                 :: !moves;
               Hashtbl.replace load source.id (source_load -. t.duty);
               Hashtbl.replace load l.id (target_before +. t.duty);
               Hashtbl.replace moved_from source.id ();
               Hashtbl.replace moved_to l.id ())
        in
        try_candidates candidates))
    overloaded;
  List.rev !moves
;;
