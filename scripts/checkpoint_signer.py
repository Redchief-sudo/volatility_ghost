"""External checkpoint signing service (IA-EXT-02). Run as its own OS user,
on its own host for institutional deployment.

Signing key (exactly one):
  --pkcs11-module LIB --token-label T --key-label K --pin-file F
        A non-exportable Ed25519 key inside a PKCS#11 token (hardware HSM,
        cloud HSM, or SoftHSM for tests). Production.
  --key FILE --allow-exportable-key
        A key file. Exportable by whoever controls the signer account, so it
        is accepted only with the explicit SIMULATED classification.

Listener (exactly one):
  --socket PATH --allow-uid UID ...
        Unix socket on the runtime's host; clients authenticated by
        kernel-reported uid (SO_PEERCRED).
  --listen HOST:PORT --tls-cert C --tls-key K --client-ca CA --allow-client-cert-sha256 FP ...
        Mutual-TLS (TLS 1.3) TCP for a signer on a separate host; clients
        authenticated by certificate fingerprint.

Commands:
  serve       run the service (prints READY <key id> once listening)
  init-hsm    generate the non-exportable key in the token and write the
              trust file (public key only) for the runtime
  rotate      offline rotation with the service stopped: the current key
              signs the introduction of the new one (never over the network)

See persistence/signer_service.py for what the service enforces.
"""
from __future__ import annotations

import argparse
import logging
import signal
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from persistence.checkpoint import CheckpointError, SigningKey, load_trusted_roots, write_trusted_roots
from persistence.signer_service import SignerService, TlsServerSettings, rotate_offline


def _hsm_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--pkcs11-module", type=Path)
    parser.add_argument("--token-label")
    parser.add_argument("--key-label")
    parser.add_argument("--pin-file", type=Path)


def _open_key(args: argparse.Namespace) -> Any:
    if not args.pkcs11_module:
        return None
    from persistence.hsm_signer import Pkcs11SigningKey

    return Pkcs11SigningKey.open(module=args.pkcs11_module, token_label=args.token_label, key_label=args.key_label, pin_file=args.pin_file)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve")
    _hsm_args(serve)
    serve.add_argument("--key", type=Path, help="key file (SIMULATED only, with --allow-exportable-key)")
    serve.add_argument("--allow-exportable-key", action="store_true")
    serve.add_argument("--log", type=Path, required=True)
    serve.add_argument("--trust", type=Path, required=True)
    serve.add_argument("--socket", type=Path)
    serve.add_argument("--allow-uid", type=int, action="append")
    serve.add_argument("--listen")
    serve.add_argument("--tls-cert", type=Path)
    serve.add_argument("--tls-key", type=Path)
    serve.add_argument("--client-ca", type=Path)
    serve.add_argument("--allow-client-cert-sha256", action="append")
    serve.add_argument("--max-skew-seconds", type=float, default=300.0)
    serve.add_argument("--keyed-chains", action="store_true", help="ledgers use HMAC-keyed chains (VG_LEDGER_HMAC_KEY): check linkage only")
    serve.add_argument("--allow-ledger", action="append", default=None, help="ledger ids this signer anchors (default: any, from allowed clients)")

    init = sub.add_parser("init-hsm")
    _hsm_args(init)
    init.add_argument("--trust", type=Path, required=True)

    rotate = sub.add_parser("rotate")
    _hsm_args(rotate)
    rotate.add_argument("--new-key-label", help="label of the new key, generated in the same token")
    rotate.add_argument("--key", type=Path)
    rotate.add_argument("--new-key", type=Path)
    rotate.add_argument("--allow-exportable-key", action="store_true")
    rotate.add_argument("--log", type=Path, required=True)
    rotate.add_argument("--trust", type=Path, required=True)

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        if args.command == "init-hsm":
            from persistence.hsm_signer import Pkcs11SigningKey

            key = Pkcs11SigningKey.generate(module=args.pkcs11_module, token_label=args.token_label, key_label=args.key_label, pin_file=args.pin_file)
            write_trusted_roots(args.trust, [key], custody="pkcs11")  # the operator's attestation: generated in this token
            print(f"generated non-exportable key {key.key_id} in token {args.token_label!r}; trust file {args.trust}")
            return 0
        roots = load_trusted_roots(args.trust)
        if args.command == "rotate":
            # current: the active key (token key, or a legacy key file being
            # migrated into a token); new: a token key, or (SIMULATED) a file.
            if args.key:
                if not args.allow_exportable_key:
                    raise CheckpointError("a key file is exportable: pass --allow-exportable-key (SIMULATED, or migrating a legacy file key into a token)")
                current = lambda: SigningKey.load(args.key)  # noqa: E731
            elif args.pkcs11_module:
                current = lambda: _open_key(args)  # noqa: E731
            else:
                raise CheckpointError("name the current key: token arguments or --key")
            if args.new_key_label:
                if not args.pkcs11_module:
                    raise CheckpointError("--new-key-label needs the token arguments")
                from persistence.hsm_signer import Pkcs11SigningKey

                new = lambda: Pkcs11SigningKey.generate(  # noqa: E731
                    module=args.pkcs11_module, token_label=args.token_label, key_label=args.new_key_label, pin_file=args.pin_file
                )
            elif args.new_key:
                if not args.allow_exportable_key:
                    raise CheckpointError("a new key file is exportable: SIMULATED only (--allow-exportable-key)")
                new = lambda: SigningKey.generate(args.new_key)  # noqa: E731
            else:
                raise CheckpointError("name the new key: --new-key-label (token) or --new-key (SIMULATED)")
            entry, new_key = rotate_offline(current=current, new=new, log_path=args.log, trusted_roots=roots, clock=lambda: datetime.now(timezone.utc))
            print(f"rotated to {new_key.key_id} (anchor cseq {entry.cseq}); restart the service with the new key")
            return 0
        key = _open_key(args)
        listen = tls = None
        if args.listen:
            host, _, port = args.listen.rpartition(":")
            listen = (host, int(port))
            tls = TlsServerSettings(args.tls_cert, args.tls_key, args.client_ca, frozenset(f.lower() for f in args.allow_client_cert_sha256 or ()))
        service = SignerService(
            key=key, key_path=None if key is not None else args.key, allow_exportable_key=args.allow_exportable_key,
            log_path=args.log, trusted_roots=roots, socket_path=args.socket, allowed_uids=set(args.allow_uid or ()),
            listen=listen, tls=tls, max_skew=timedelta(seconds=args.max_skew_seconds),
            allowed_ledgers=set(args.allow_ledger) if args.allow_ledger else None, keyed_chains=args.keyed_chains,
        )
    except CheckpointError as exc:
        print(f"checkpoint signer: {exc}", file=sys.stderr)
        return 2

    def stop(*_: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    service.bind()
    where = f"{service.listen[0]}:{service.listen[1]}" if service.listen else str(service.socket_path)
    print(f"READY {service.signer.key_id} {service.custody} {where}", flush=True)
    try:
        service.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        service.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
