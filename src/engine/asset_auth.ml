(** Credential access for the v2 executor service.

    The supervisor publishes the auth token provider once credentials are
    available; the executor client and its helper process read it through this
    single hook. *)

let provider : (unit -> string option) ref =
  ref (fun () -> Sys.getenv_opt "DIO_AUTH_TOKEN")
;;

let set_provider f = provider := f
let token () = !provider ()
