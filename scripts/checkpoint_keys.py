"""Checkpoint signing keys (VG-09/VG-16).

    python -m scripts.checkpoint_keys init --key PATH --trust PATH
        Create a new Ed25519 signing key (mode 0600) and a trust file holding
        its public key. Keep the key off the ledger's storage (ideally on a
        separate host or KMS-backed volume) and the trust file read-only.

    python -m scripts.checkpoint_keys rotate --config CFG --new-key PATH
        authority local_simulated only (SIMULATED evidence; the signing
        service rotates with scripts/checkpoint_signer.py rotate).
        With the runtime stopped: verify the ledger against its anchors, then
        append a rotation entry, signed by the current key, that introduces
        the new key. Afterwards point paper.checkpoint.signing_key_path at
        the new key. The trust file keeps only the original root: history
        signed by every earlier key stays verifiable through the rotation chain.
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from core.paper_config import load_paper_config
from persistence.checkpoint import AnchorLog, CheckpointManager, SigningKey, load_trusted_roots, write_trusted_roots
from execution.fencing import new_owner_id
from persistence.ledger import Ledger, OwnershipConflict


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    init = sub.add_parser("init")
    init.add_argument("--key", type=Path, required=True)
    init.add_argument("--trust", type=Path, required=True)
    rotate = sub.add_parser("rotate")
    rotate.add_argument("--config", type=Path, required=True)
    rotate.add_argument("--new-key", type=Path, required=True)
    args = parser.parse_args(argv)

    if args.command == "init":
        if args.trust.exists():
            print(f"refusing to overwrite trust file {args.trust}", file=sys.stderr)
            return 2
        key = SigningKey.generate(args.key)
        write_trusted_roots(args.trust, [key])
        print(f"created signing key {key.key_id} at {args.key}; trust file {args.trust}")
        return 0

    cfg = load_paper_config(args.config)
    if cfg.checkpoint.authority != "local_simulated":
        print("this configuration uses the external signing service: rotate its key with "
              "'python -m scripts.checkpoint_signer rotate' as the signer user, with the service stopped", file=sys.stderr)
        return 2
    ledger = Ledger(cfg.ledger_path)
    try:
        log = AnchorLog(cfg.checkpoint.anchor_log_path, load_trusted_roots(cfg.checkpoint.trusted_keys_path))
        manager = CheckpointManager(ledger, log, SigningKey.load(cfg.checkpoint.signing_key_path), clock=lambda: datetime.now(timezone.utc))
        manager.verify_startup()
        try:
            # Hold the single-writer lease for the rotation (refused while the runtime owns the ledger).
            ledger.acquire_ownership(new_owner_id(), 30.0, skew_seconds=0.0, min_token=manager.max_anchored_token())
        except OwnershipConflict as exc:
            print(f"{exc}: stop the runtime first", file=sys.stderr)
            return 2
        new_key = SigningKey.generate(args.new_key)
        entry = manager.rotate_key(new_key)
        ledger.release_ownership()
        print(f"rotated to key {new_key.key_id} (anchor cseq {entry.cseq}); set paper.checkpoint.signing_key_path: {args.new_key}")
    finally:
        ledger.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
