(* Regression for the background allocator's init order: it used to be built at module
   init, before [Logging.load_dotenv], so DIO_BACKGROUND_CPUS from .env was ignored.

   This test mutates the process environment before configuring, so it opts out of the
   OxCaml environment-mutation alert. *)

[@@@alert "-unsafe_multidomain"]

let available_cpus () =
  match Thread_affinity.online_cpus () with
  | [] -> [ 0 ]
  | cpus -> cpus
;;

let check_cpu = Alcotest.(check int)

let test_configure_after_env () =
  let cpus = available_cpus () in
  let first = List.hd cpus in
  let second = List.nth cpus (1 mod List.length cpus) in
  Unix.putenv "DIO_BACKGROUND_CPUS" (Printf.sprintf "%d,%d" first second);
  Thread_affinity.configure ();
  check_cpu "first" first (Thread_affinity.next_background_cpu ());
  check_cpu "second" second (Thread_affinity.next_background_cpu ());
  check_cpu "wraps" first (Thread_affinity.next_background_cpu ())
;;

let test_configure_rebuilds () =
  let cpus = available_cpus () in
  let expected = List.nth cpus (List.length cpus - 1) in
  Unix.putenv "DIO_BACKGROUND_CPUS" (string_of_int expected);
  Thread_affinity.configure ();
  check_cpu "reconfigured" expected (Thread_affinity.next_background_cpu ())
;;

let test_invalid_cpus_fall_back () =
  let cpus = available_cpus () in
  let invalid = List.fold_left max 0 cpus + 1000 in
  Unix.putenv "DIO_BACKGROUND_CPUS" (Printf.sprintf "%d,%d" invalid (invalid + 1));
  Thread_affinity.configure ();
  let background = Thread_affinity.background_cpus () in
  Alcotest.(check bool)
    "invalid background list falls back to available CPUs"
    true
    (background <> []
     && not (List.exists (fun c -> c = invalid || c = invalid + 1) background));
  Unix.putenv "DIO_PARSE_CPUS" (string_of_int invalid);
  Alcotest.(check (list int))
    "invalid parse list is ignored"
    []
    (Thread_affinity.parse_cpus ())
;;

let () =
  Alcotest.run
    "thread_affinity"
    [ ( "env"
      , [ Alcotest.test_case
            "configure reads the env after module load"
            `Quick
            test_configure_after_env
        ; Alcotest.test_case
            "configure rebuilds the allocator"
            `Quick
            test_configure_rebuilds
        ; Alcotest.test_case
            "out-of-range cpu pins fall back to detected topology"
            `Quick
            test_invalid_cpus_fall_back
        ] )
    ]
;;
