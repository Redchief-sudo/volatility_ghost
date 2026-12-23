"""Externally anchored, signed ledger checkpoints (VG-09, VG-16).

The ledger's hash chain detects edits to recorded history but not rollback to
an older valid state, truncation of the tail, or wholesale rebuilding by
someone holding the chain key. Checkpoints close those gaps: the chain head is
written, signed with an Ed25519 key that is not stored with the ledger, to an
append-only anchor log kept on separate storage.

Checkpoint protocol (VG-16)
---------------------------
* **Which events.** Every financial event (``persistence.ledger.
  FINANCIAL_EVENTS``: fills, deposits, VOID decisions, kill-switch changes,
  liquidation obligations, ownership takeovers) is anchored synchronously,
  immediately after its ledger commit and before the runtime acts on it.
  Other ledger records are covered by the next anchor (periodic, on every
  financial event, and at shutdown), since each anchor covers the whole chain.
* **Anchor unavailable.** The commit is never undone (a venue fill is a
  fact). The manager turns unhealthy, records the first unanchored chain
  sequence, and the runtime blocks new risk (entries) while protective and
  risk-reducing actions continue. Nothing is silently skipped.
* **Interrupted checkpoint.** An append is one line written, flushed and
  fsynced. A torn final line left by a crash is detected on open, truncated,
  and the repair is recorded in the next entry. Damage anywhere else is an
  integrity failure.
* **Unanchored tail.** Before anchoring again after an outage the manager
  re-verifies the chain from the last anchored head to the tip (no rewrite,
  no gap); the runtime additionally requires exact ledger/venue accounting
  before the tail is anchored and the hold lifted.
* **Rollback/truncation.** At startup the latest anchor for this ledger must
  be contained in the ledger's chain. A ledger restored from a backup taken
  before the latest anchor, or truncated, fails this check and must not
  trade. The ledger also remembers the last anchor sequence it saw, so an
  anchor log that was rolled back or replaced is detected too.
* **Key rotation.** A rotation entry, signed by the active key, introduces
  the next key; entries after it must be signed by the new key. Verification
  needs only the trusted root public keys, so history stays verifiable after
  any number of rotations. Signing keys are never written to the anchor log.
"""
from __future__ import annotations

import base64
import fcntl
import hashlib
import json
import logging
import os
import stat
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from persistence.ledger import Ledger, LedgerIntegrityError

logger = logging.getLogger(__name__)

ANCHOR_FORMAT = 1


class CheckpointError(LedgerIntegrityError):
    """Checkpoint evidence is missing, inconsistent or forged."""


def _canonical(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode()


def _public_raw(key: Ed25519PublicKey) -> bytes:
    return key.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)


def key_id(key: Ed25519PublicKey) -> str:
    return hashlib.sha256(_public_raw(key)).hexdigest()[:16]


# ------------------------------------------------------------------ keys
class SigningKey:
    def __init__(self, private: Ed25519PrivateKey):
        self._private = private
        self.public = private.public_key()
        self.key_id = key_id(self.public)

    @classmethod
    def generate(cls, path: Path) -> SigningKey:
        """Create a new key file (mode 0600). Refuses to overwrite."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        private = Ed25519PrivateKey.generate()
        pem = private.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(pem)
        return cls(private)

    @classmethod
    def load(cls, path: Path) -> SigningKey:
        path = Path(path)
        mode = stat.S_IMODE(path.stat().st_mode)
        if mode & 0o077:
            raise CheckpointError(f"signing key {path} is accessible to group/other (mode {oct(mode)}); require 0600")
        private = serialization.load_pem_private_key(path.read_bytes(), password=None)
        if not isinstance(private, Ed25519PrivateKey):
            raise CheckpointError(f"{path} is not an Ed25519 private key")
        return cls(private)

    def sign(self, message: bytes) -> str:
        return base64.b64encode(self._private.sign(message)).decode()

    def public_b64(self) -> str:
        return base64.b64encode(_public_raw(self.public)).decode()


def load_trusted_roots(path: Path) -> dict[str, Ed25519PublicKey]:
    """Trusted root public keys: ``{"keys": {key_id: base64-raw-public}}``."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    roots: dict[str, Ed25519PublicKey] = {}
    for kid, b64 in data.get("keys", {}).items():
        pub = Ed25519PublicKey.from_public_bytes(base64.b64decode(b64))
        if key_id(pub) != kid:
            raise CheckpointError(f"trusted key id {kid} does not match its public key")
        roots[kid] = pub
    if not roots:
        raise CheckpointError(f"no trusted checkpoint keys in {path}")
    return roots


def write_trusted_roots(path: Path, keys: list[Any], *, custody: str | None = None) -> None:
    """Trusted root public keys, with the operator's custody attestation per
    key (``pkcs11`` for a non-exportable token key)."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {"keys": {k.key_id: k.public_b64() for k in keys}}
    if custody:
        data["custody"] = {k.key_id: custody for k in keys}
    Path(path).write_text(json.dumps(data, indent=2), encoding="utf-8")


def load_root_custody(path: Path) -> dict[str, str]:
    """Custody the trust file's author attests for each root key."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return {str(k): str(v) for k, v in data.get("custody", {}).items()}


# ------------------------------------------------------------- anchor log
@dataclass(frozen=True, slots=True)
class Anchor:
    cseq: int
    type: str
    ledger_id: str
    chain_seq: int
    chain_hash: str
    token: int | None
    reason: str
    ts: str
    key_id: str
    entry_hash: str


class ChainVerifier:
    """Verifies anchor-log lines one at a time: format, sequence, link to the
    previous line, signer (a trusted root first, then the key each rotation
    introduces) and signature. Used for the file log and for a log read from
    the signing service, so a reader never trusts the writer's word."""

    def __init__(self, roots: dict[str, Ed25519PublicKey], custody: dict[str, str] | None = None):
        self.roots = roots
        self.trusted = dict(roots)
        # Custody of each signing key, from the trust file for roots and from
        # the signed rotation entry for every key a rotation introduces -
        # never from a checkpoint entry's claim about itself (IA-EXT-02).
        self.key_custody: dict[str, str] = {k: v for k, v in (custody or {}).items() if k in roots}
        self.active: str | None = None
        self.prev = "0" * 64
        self.entries: list[dict[str, Any]] = []

    def feed(self, line: str) -> dict[str, Any]:
        n = len(self.entries) + 1
        try:
            entry = json.loads(line)
        except json.JSONDecodeError as exc:
            raise CheckpointError(f"anchor log line {n} is not valid JSON") from exc
        if entry.get("v") != ANCHOR_FORMAT:
            raise CheckpointError(f"anchor log line {n}: unsupported format {entry.get('v')}")
        if entry.get("cseq") != n:
            raise CheckpointError(f"anchor log line {n}: sequence {entry.get('cseq')} (gap, reorder or deletion)")
        if entry.get("prev") != self.prev:
            raise CheckpointError(f"anchor log line {n}: link to previous entry broken")
        kid = entry.get("key_id")
        if self.active is None:
            if kid not in self.roots:
                raise CheckpointError(f"anchor log line {n}: first signer {kid} is not a trusted root")
        elif kid != self.active:
            raise CheckpointError(f"anchor log line {n}: signed by {kid}, active key is {self.active}")
        body = {k: v for k, v in entry.items() if k != "sig"}
        try:
            self.trusted[kid].verify(base64.b64decode(entry["sig"]), _canonical(body))
        except (InvalidSignature, KeyError, TypeError, ValueError) as exc:
            raise CheckpointError(f"anchor log line {n}: signature invalid") from exc
        self.active = kid
        if entry["type"] == "key_rotation":
            new_pub = Ed25519PublicKey.from_public_bytes(base64.b64decode(entry["new_key"]))
            if key_id(new_pub) != entry["new_key_id"]:
                raise CheckpointError(f"anchor log line {n}: rotated key id mismatch")
            self.trusted[entry["new_key_id"]] = new_pub
            if entry.get("custody"):
                self.key_custody[entry["new_key_id"]] = str(entry["custody"])  # attested by the previous key's signature
            self.active = entry["new_key_id"]
        self.prev = hashlib.sha256(line.encode()).hexdigest()
        self.entries.append(entry)
        return entry


def latest_entry(entries: list[dict[str, Any]], ledger_id: str, type_: str = "checkpoint") -> Anchor | None:
    for entry in reversed(entries):
        if entry["type"] == type_ and entry["ledger_id"] == ledger_id:
            return anchor_of(entry)
    return None


def max_token_of(entries: list[dict[str, Any]], ledger_id: str) -> int:
    return max((e["token"] for e in entries if e["ledger_id"] == ledger_id and e.get("token") is not None), default=0)


def anchor_of(entry: dict[str, Any]) -> Anchor:
    line = json.dumps(entry, sort_keys=True, separators=(",", ":"))
    return Anchor(entry["cseq"], entry["type"], entry["ledger_id"], entry["chain_seq"], entry["chain_hash"], entry.get("token"), entry["reason"], entry["ts"], entry["key_id"], hashlib.sha256(line.encode()).hexdigest())


class AnchorLog:
    """Append-only JSON-lines file of signed checkpoint entries."""

    def __init__(self, path: Path, roots: dict[str, Ed25519PublicKey], custody: dict[str, str] | None = None):
        self.custody = custody or {}
        self._key_custody: dict[str, str] = {k: v for k, v in self.custody.items() if k in roots}
        self.path = Path(path)
        self.roots = roots
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.repaired = False
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)  # never repair a line another writer is appending
            self._reload()
        finally:
            os.close(fd)

    def _reload(self) -> None:
        """(Re)read the log from disk: repair a torn tail, verify everything.
        Caller holds the log's exclusive lock."""
        self.repaired = self._repair_torn_tail() or self.repaired
        self.entries: list[dict[str, Any]] = []
        self.active_key: str | None = None
        self._prev = "0" * 64
        self._lines: list[str] = []
        self._load_and_verify()
        self._size = self.path.stat().st_size if self.path.exists() else 0
        self._poisoned = False

    def _repair_torn_tail(self) -> bool:
        if not self.path.exists():
            return False
        data = self.path.read_bytes()
        if not data or data.endswith(b"\n"):
            return False
        cut = data.rfind(b"\n") + 1
        logger.warning("anchor_log_torn_tail_truncated", extra={"path": str(self.path), "bytes": len(data) - cut})
        with open(self.path, "r+b") as fh:
            fh.truncate(cut)
            fh.flush()
            os.fsync(fh.fileno())
        return True

    def _load_and_verify(self) -> None:
        if not self.path.exists():
            return
        verifier = ChainVerifier(self.roots, self.custody)
        for line in self.path.read_text(encoding="utf-8").splitlines():
            verifier.feed(line)
        self._key_custody = verifier.key_custody
        self.entries = verifier.entries
        self.active_key = verifier.active
        self._prev = verifier.prev
        self._lines = self.path.read_text(encoding="utf-8").splitlines()

    def signer_custody(self, entry: dict[str, Any]) -> str | None:
        return self._key_custody.get(entry["key_id"])

    def lines_after(self, cseq: int) -> list[str]:
        """Raw, signed lines after ``cseq`` (for remote verifiers)."""
        return self._lines[cseq:]

    @property
    def last_hash(self) -> str:
        return self._prev

    def latest(self, ledger_id: str, *, type_: str = "checkpoint") -> Anchor | None:
        return latest_entry(self.entries, ledger_id, type_)

    def max_token(self, ledger_id: str) -> int:
        return max_token_of(self.entries, ledger_id)

    def append(self, signer: SigningKey, body: dict[str, Any]) -> Anchor:
        """Append one signed entry. Appends are serialized across processes
        with an exclusive lock; the in-memory view is re-read from disk if
        the file changed (another writer) or after any failed append (the
        line may or may not have reached the disk), so sequence numbers and
        links always follow what is actually on disk."""
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        new_file = os.fstat(fd).st_size == 0
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            if self._poisoned or os.fstat(fd).st_size != self._size:
                self._reload()
            if self.active_key is not None and signer.key_id != self.active_key:
                raise CheckpointError(f"signer {signer.key_id} is not the active checkpoint key {self.active_key}")
            if self.active_key is None and signer.key_id not in self.roots:
                raise CheckpointError(f"signer {signer.key_id} is not a trusted root")
            entry = {"v": ANCHOR_FORMAT, "cseq": len(self.entries) + 1, "prev": self.last_hash, "key_id": signer.key_id, **body}
            if self.repaired:
                entry["repaired_torn_tail"] = True
            entry["sig"] = signer.sign(_canonical(entry))
            line = json.dumps(entry, sort_keys=True, separators=(",", ":"))
            data = (line + "\n").encode()
            try:
                written = os.write(fd, data)  # one O_APPEND write per record
                if written != len(data):
                    raise OSError(f"short write to anchor log ({written} of {len(data)} bytes)")
                os.fsync(fd)
                if new_file:
                    dir_fd = os.open(self.path.parent, os.O_RDONLY)
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)
            except BaseException:
                self._poisoned = True  # disk state unknown: reload before the next append
                raise
            self.entries.append(entry)
            self._lines.append(line)
            self._prev = hashlib.sha256(line.encode()).hexdigest()
            self._size += len(data)
            self.repaired = False
            self.active_key = entry["new_key_id"] if entry["type"] == "key_rotation" else signer.key_id
            if entry["type"] == "key_rotation" and entry.get("custody"):
                self._key_custody[entry["new_key_id"]] = str(entry["custody"])
            return anchor_of(entry)
        finally:
            os.close(fd)  # closing releases the lock


# --------------------------------------------------------------- authority
LOCAL_SIMULATED = "local-simulated"
SERVICE = "service"


class AnchorAuthority:
    """Who signs and appends anchors. ``view`` is a verified, read-only view
    of the anchor log (``entries``, ``active_key``, ``roots``, ``latest``,
    ``max_token``)."""

    kind: str
    view: Any

    @property
    def key_id(self) -> str:
        raise NotImplementedError

    def append(self, body: dict[str, Any], proof: dict[str, Any] | None = None) -> Anchor:
        raise NotImplementedError

    def rotate(self, new_signer: SigningKey, body: dict[str, Any]) -> Anchor:
        raise CheckpointError("key rotation is an administrative command of the signing service (scripts/checkpoint_signer.py rotate)")


class LocalSimulatedAuthority(AnchorAuthority):
    """In-process signing with a key file this process can read. Permitted
    only for explicitly SIMULATED evidence (tests, deterministic paper
    simulation): its anchors are marked ``authority: local-simulated`` and a
    runtime configured for the signing service refuses a ledger anchored this
    way. It is not an external signing authority (IA-EXT-02)."""

    kind = LOCAL_SIMULATED

    def __init__(self, log: AnchorLog, signer: SigningKey):
        self.view = log
        self.log = log
        self.signer = signer

    @property
    def key_id(self) -> str:
        return self.signer.key_id

    def append(self, body: dict[str, Any], proof: dict[str, Any] | None = None) -> Anchor:
        return self.log.append(self.signer, {**body, "authority": LOCAL_SIMULATED})

    def rotate(self, new_signer: SigningKey, body: dict[str, Any]) -> Anchor:
        entry = self.log.append(self.signer, {**body, "authority": LOCAL_SIMULATED})
        self.signer = new_signer
        return entry


# ----------------------------------------------------------------- manager
class CheckpointManager:
    """Anchors the ledger chain head per the protocol in the module docstring.

    ``CheckpointManager(ledger, authority)`` with an ``AnchorAuthority``, or
    ``CheckpointManager(ledger, log, signer)`` as shorthand for a
    ``LocalSimulatedAuthority`` (SIMULATED evidence only)."""

    def __init__(
        self,
        ledger: Ledger,
        authority: AnchorAuthority | AnchorLog,
        signer: SigningKey | None = None,
        *,
        clock: Callable[[], datetime],
        on_unhealthy: Callable[[str], None] | None = None,
        expected_ledger_id: str | None = None,
    ):
        self.expected_ledger_id = expected_ledger_id
        if isinstance(authority, AnchorLog):
            if signer is None:
                raise TypeError("a local anchor log needs a signing key")
            authority = LocalSimulatedAuthority(authority, signer)
        elif signer is not None:
            raise TypeError("pass either an authority or a log and a signer")
        self.ledger = ledger
        self.authority = authority
        self.clock = clock
        self.on_unhealthy = on_unhealthy
        self.healthy = True
        self.unanchored_from: int | None = None
        self.last_error: str | None = None

    @property
    def log(self) -> Any:
        """The verified anchor-log view (local file log or remote view)."""
        return self.authority.view

    # ------------------------------------------------------------ startup
    def verify_startup(self) -> dict[str, Any]:
        """Rollback / truncation / substitution detection. Writes nothing:
        it runs before this process owns the ledger."""
        ledger_id = self.ledger.ledger_id
        signer_key = self.authority.key_id
        if self.log.active_key is not None and signer_key != self.log.active_key:
            raise CheckpointError(
                f"configured signing key {signer_key} is not the anchor log's active key {self.log.active_key} (stale key after rotation?)"
            )
        if self.log.active_key is None and signer_key not in self.log.roots:
            raise CheckpointError(f"configured signing key {signer_key} is not a trusted root")
        if self.authority.kind == SERVICE:
            if getattr(self.authority, "require_non_exportable", False):
                # Custody of the key that signed each anchor (trust file for
                # roots, signed rotations for successors). Anchors before the
                # ledger's first token-key anchor are pre-custody history (a
                # ledger migrating to a token key); from that point on, every
                # anchor must be signed by a non-exportable token key, and so
                # must every new one (ServiceAuthority.append).
                custody = self.log.signer_custody
                mine = [e for e in self.log.entries if e["ledger_id"] == ledger_id and e["type"] == "checkpoint"]
                first = next((i for i, e in enumerate(mine) if custody(e) == "pkcs11"), None)
                weak = [e["cseq"] for e in (mine[first:] if first is not None else []) if custody(e) != "pkcs11"]
                if weak:
                    raise CheckpointError(
                        f"ledger {ledger_id} carries anchors not signed by a non-exportable token key after its first token-key anchor (cseq {weak[:5]}); "
                        "set allow_exportable_signer_key only for SIMULATED evidence"
                    )
            local = [e["cseq"] for e in self.log.entries if e["ledger_id"] == ledger_id and e.get("authority") != SERVICE]
            if local:
                raise CheckpointError(
                    f"ledger {ledger_id} carries anchors not issued by the signing service (cseq {local[:5]}): simulated evidence cannot back a service-anchored ledger"
                )
        if self.expected_ledger_id is not None and ledger_id != self.expected_ledger_id:
            raise CheckpointError(f"ledger {ledger_id} is not the configured ledger {self.expected_ledger_id}: wrong, replaced or substituted ledger")
        latest = self.log.latest(ledger_id)
        recorded = self.ledger.binding("last_anchor_cseq")
        if latest is None:
            others = sorted({e["ledger_id"] for e in self.log.entries if e["type"] == "checkpoint"})
            # A local log belongs to one ledger. The signing service's log
            # serves many: there a new ledger is legitimate once the operator
            # pins it explicitly (checkpoint.ledger_id), never implicitly.
            if others and not (self.authority.kind == SERVICE and self.expected_ledger_id == ledger_id):
                hint = f"; to start ledger {ledger_id} deliberately, set paper.checkpoint.ledger_id: {ledger_id}" if self.authority.kind == SERVICE else ""
                raise CheckpointError(f"anchor log holds checkpoints for ledger(s) {others} but none for this ledger {ledger_id}: wrong, replaced or substituted ledger{hint}")
            if recorded is not None:
                raise CheckpointError(f"ledger was anchored (cseq {recorded}) but the anchor log holds no checkpoint for it: log lost or replaced")
            return {"anchored": False}
        if recorded is not None and int(recorded) > latest.cseq:
            raise CheckpointError(f"anchor log rolled back: ledger saw cseq {recorded}, log ends at {latest.cseq}")
        chain = self.ledger.verify_chain(expect_head=(latest.chain_seq, latest.chain_hash))
        if not chain["ok"]:
            raise CheckpointError("ledger does not contain its latest external checkpoint (rollback, truncation or rewrite): " + "; ".join(chain["problems"]))
        return {"anchored": True, "cseq": latest.cseq, "chain_seq": latest.chain_seq, "tip": chain["head"]}

    def max_anchored_token(self) -> int:
        return self.log.max_token(self.ledger.ledger_id)

    # ------------------------------------------------------------- anchor
    def anchor(self, reason: str) -> Anchor:
        seq, head = self.ledger.chain_head()
        body: dict[str, Any] = {
            "type": "checkpoint",
            "ledger_id": self.ledger.ledger_id,
            "chain_seq": seq,
            "chain_hash": head,
            "token": self.ledger.fence_token,
            "reason": reason,
            "ts": self.clock().isoformat(),
        }
        proof: dict[str, Any] | None = None
        if self.authority.kind == SERVICE:
            # Read the signer's log as it is now: an earlier anchor whose answer
            # was lost, or one by another process, moved the last anchored
            # head; a proof from a stale view would be refused forever.
            self.log.refresh()
            last = self.log.latest(self.ledger.ledger_id)
            if last is not None:
                # The signer accepts a new head only with the chain records
                # linking it to the last head it anchored for this ledger.
                proof = {"links": self.ledger.chain_links(last.chain_seq, seq), "keyed": self.ledger.chain_keyed}
        entry = self.authority.append(body, proof) if proof is not None else self.authority.append(body)
        self.ledger.set_binding("last_anchor_cseq", str(entry.cseq))
        return entry

    def on_financial_event(self, kind: str, ref: str) -> None:
        """Ledger listener: synchronous anchor after each financial commit."""
        if not self.healthy:
            return  # tail is accumulating; recover() anchors it after verification
        try:
            self.anchor(f"{kind}:{ref}")
        except Exception as exc:
            self._mark_unhealthy(f"{type(exc).__name__}: {exc}")

    def _mark_unhealthy(self, error: str) -> None:
        self.healthy = False
        self.last_error = error
        latest = self.log.latest(self.ledger.ledger_id)
        self.unanchored_from = (latest.chain_seq + 1) if latest else 1
        logger.error("checkpoint_unavailable", extra={"error": error, "unanchored_from": self.unanchored_from})
        if self.on_unhealthy is not None:
            self.on_unhealthy(error)

    def recover(self) -> bool:
        """Re-verify the unanchored tail and anchor it. Caller must already
        have confirmed exact ledger/venue accounting."""
        if self.authority.kind == SERVICE:
            try:
                self.log.refresh()
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                return False
        latest = self.log.latest(self.ledger.ledger_id)
        chain = self.ledger.verify_chain(expect_head=(latest.chain_seq, latest.chain_hash) if latest else None)
        if not chain["ok"]:
            raise CheckpointError("unanchored ledger tail failed verification: " + "; ".join(chain["problems"]))
        try:
            self.anchor(f"tail reconciliation from chain seq {self.unanchored_from}")
        except Exception as exc:
            self.last_error = f"{type(exc).__name__}: {exc}"
            return False
        logger.warning("checkpoint_recovered", extra={"from_seq": self.unanchored_from, "to_seq": chain["head"]["seq"]})
        self.healthy = True
        self.unanchored_from = None
        self.last_error = None
        return True

    # ----------------------------------------------------------- rotation
    def rotate_key(self, new_signer: SigningKey) -> Anchor:
        """Local (SIMULATED) authority only; the signing service rotates its
        key through its own administrative command."""
        seq, head = self.ledger.chain_head()
        return self.authority.rotate(
            new_signer,
            {
                "type": "key_rotation",
                "ledger_id": self.ledger.ledger_id,
                "chain_seq": seq,
                "chain_hash": head,
                "token": self.ledger.fence_token,
                "reason": "key rotation",
                "ts": self.clock().isoformat(),
                "new_key_id": new_signer.key_id,
                "new_key": new_signer.public_b64(),
            },
        )


def checkpoint_authority(settings: Any) -> AnchorAuthority:
    """Build the configured authority (core.paper_config.CheckpointSettings)."""
    roots = load_trusted_roots(settings.trusted_keys_path)
    if settings.authority == "service":
        from persistence.signer_service import ServiceAuthority, SignerClient, TlsClientSettings

        custody = load_root_custody(settings.trusted_keys_path)
        if settings.signer_address:
            host, _, port = settings.signer_address.rpartition(":")
            tls = TlsClientSettings(settings.signer_tls_ca, settings.signer_tls_cert, settings.signer_tls_key, settings.signer_server_sha256)
            client = SignerClient(address=(host, int(port)), tls=tls, timeout=settings.signer_timeout_seconds)
        else:
            client = SignerClient(settings.signer_socket, expected_uid=settings.signer_uid, timeout=settings.signer_timeout_seconds)
        return ServiceAuthority(client, roots, custody=custody, require_non_exportable=not settings.allow_exportable_signer_key)
    if settings.authority == "local_simulated":
        logger.warning("checkpoint_authority_local_simulated", extra={"note": "SIMULATED evidence only: not an external signing authority"})
        return LocalSimulatedAuthority(AnchorLog(settings.anchor_log_path, roots), SigningKey.load(settings.signing_key_path))
    raise CheckpointError(f"unknown checkpoint authority {settings.authority!r}")
