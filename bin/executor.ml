(** Standalone v2 account executor service process.

    Launched by [Asset_executor_service] as a separate executable (never a
    forked trading domain). Hosts one [Runtime_executor.t] for a (venue,
    symbol/account) partition over a Unix domain socket. *)

[@@@alert "-unsafe_multidomain"]

open Dio_engine
open Dio_runtime

let () =
  ignore Kraken.Kraken_module.Kraken_impl.name;
  ignore Hyperliquid.Module.Hyperliquid_impl.name;
  ignore Lighter.Module.Lighter_impl.name;
  ignore Alpaca.Module.Alpaca_impl.name
;;

let parse_args argv =
  let exchange = ref ""
  and symbol = ref ""
  and journal = ref ""
  and socket = ref ""
  and durable = ref true in
  let rec go i =
    if i >= Array.length argv
    then ()
    else
      match argv.(i) with
      | "--exchange" when i + 1 < Array.length argv ->
        exchange := argv.(i + 1);
        go (i + 2)
      | "--symbol" when i + 1 < Array.length argv ->
        symbol := argv.(i + 1);
        go (i + 2)
      | "--journal" when i + 1 < Array.length argv ->
        journal := argv.(i + 1);
        go (i + 2)
      | "--socket" when i + 1 < Array.length argv ->
        socket := argv.(i + 1);
        go (i + 2)
      | "--durable" when i + 1 < Array.length argv ->
        durable := not (String.equal argv.(i + 1) "0");
        go (i + 2)
      | _ -> go (i + 1)
  in
  go 1;
  !exchange, !symbol, !journal, !socket, !durable
;;

let () =
  let exchange, symbol, journal, socket, durable = parse_args Sys.argv in
  if exchange = "" || symbol = "" || journal = "" || socket = ""
  then (
    Printf.eprintf
      "usage: dio-executor --exchange V --symbol S --journal PATH --socket PATH \
       [--durable 0|1]\n";
    exit 2);
  let token () = Sys.getenv_opt "DIO_EXECUTOR_TOKEN" in
  let venue =
    Asset_executor_venue.of_exchange
      ~token
      ~exchange
      ~symbol
      ()
  in
  match
    Runtime_executor_process.serve_socket
      ~socket_path:socket
      ~journal_path:journal
      ~durable
      ~venue
      ()
  with
  | Ok () -> exit 0
  | Error e ->
    Logging.error_f ~section:"executor_service" "executor service failed: %s" e;
    exit 1
;;
