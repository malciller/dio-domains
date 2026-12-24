(** In-tree stand-in for the mirage-crypto-rng package.

    [Mirage_crypto_rng_unix.use_default ()] is called in [bin/main.ml]. WebSocket masking
    keys and handshake nonces are produced by [Websocket.Rng], which reads from
    [generate] below (the OS CSPRNG).

    No cryptographic primitive in this tree uses this module: secp256k1 and OpenSSL keep
    their own CSPRNGs. [generate] reads from the OS CSPRNG so any caller gets real
    entropy. *)

let generate ~len =
  let ic = open_in_bin "/dev/urandom" in
  let b = Bytes.create len in
  Fun.protect ~finally:(fun () -> close_in_noerr ic) (fun () -> really_input ic b 0 len);
  Bytes.unsafe_to_string b
;;
