"""External checkpoint signing authority (IA-EXT-02).

The trading runtime holds no private key and cannot write the anchor log.
A separate process - this service, run as its own OS user - is the only
holder of the signing key and the only writer of the anchor log. The runtime
asks it, over a Unix domain socket, to anchor a chain head; it reads the log
back through the same socket and verifies every line itself against the
trusted root public keys (it never takes the signer's word for history).

What the service enforces independently of the runtime
------------------------------------------------------
* **Who may ask.** The kernel-reported peer uid (SO_PEERCRED) of every
  connection must be on the configured allowlist; the runtime in turn checks
  the server's uid, so neither side can be impersonated by another local
  user. The socket is created 0660 inside a directory the operator restricts.
* **What may be anchored.** Only ``checkpoint`` entries, with a well-formed
  ledger id, chain sequence, 64-hex chain hash, fencing token and a
  timestamp within ``max_skew`` of the signer's own clock. The signer adds
  ``signed_at`` from its own clock and ``authority: service``.
* **Sequencing, per ledger.** The chain sequence never decreases; an equal
  sequence must carry the identical hash (a different one is a fork); the
  fencing token never decreases (a fenced owner cannot anchor once its
  successor has). The anchor-log sequence (``cseq``) is assigned only here.
* **Single instance.** The service holds an exclusive lock next to the log
  for its lifetime; key rotation (``scripts/checkpoint_signer.py rotate``)
  is a local administrative command that takes the same lock, so it runs
  only while the service is stopped, and never over the socket.

Key custody
-----------
The key is an Ed25519 private key in a file readable only by the signer's
user (mode 0600, refused otherwise). That separates it from the runtime's
user and host, but a file key is exportable by whoever controls the signer
account. Non-exportability requires an HSM/KMS signing backend; none is
available in this environment, so it is a deployment requirement recorded in
docs/RUNBOOK_RECOVERY.md, not a property this code can provide.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import re
import socket
import socketserver
import ssl
import struct
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from persistence.checkpoint import (
    SERVICE,
    Anchor,
    AnchorAuthority,
    AnchorLog,
    ChainVerifier,
    CheckpointError,
    SigningKey,
    anchor_of,
    latest_entry,
    max_token_of,
)

logger = logging.getLogger(__name__)

PKCS11 = "pkcs11"
FILE_EXPORTABLE = "file-exportable"
MAX_MESSAGE_BYTES = 32 * 1024 * 1024
MAX_TLS_CONNECTIONS = 32  # concurrent connections served; more are refused
MAX_TOKEN = 2**62  # SQLite INTEGER range with headroom
MAX_TOKEN_STEP = 1_000_000
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_LEDGER_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")


def _is_token_key(key: Any) -> bool:
    try:
        from persistence.hsm_signer import Pkcs11SigningKey
    except ImportError:  # pragma: no cover
        return False
    return isinstance(key, Pkcs11SigningKey)


def peer_uid(sock: socket.socket) -> int:
    """Kernel-reported uid of the process at the other end of a Unix socket."""
    creds = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    _pid, uid, _gid = struct.unpack("3i", creds)
    return uid


def _read_line(sock: socket.socket) -> bytes:
    buf = bytearray()
    while not buf.endswith(b"\n"):
        chunk = sock.recv(65536)
        if not chunk:
            break
        buf += chunk
        if len(buf) > MAX_MESSAGE_BYTES:
            raise CheckpointError("signer message too large")
    return bytes(buf)


# ----------------------------------------------------------------- service
@dataclass(frozen=True)
class TlsServerSettings:
    """Mutual TLS for a signer on its own host. Clients are authenticated by
    the SHA-256 fingerprint of their certificate (allowlist), on top of the
    chain to ``client_ca``."""

    cert: Path
    key: Path
    client_ca: Path
    allowed_client_sha256: frozenset[str]


@dataclass(frozen=True)
class TlsClientSettings:
    """The runtime pins the signer's certificate fingerprint and presents its
    own client certificate."""

    ca: Path
    cert: Path
    key: Path
    server_sha256: str


def cert_sha256(der: bytes) -> str:
    return hashlib.sha256(der).hexdigest()


class SignerService:
    """See module docstring. Exactly one listener: a Unix socket
    (``socket_path`` + ``allowed_uids``) or mutual-TLS TCP (``listen`` +
    ``tls``). The signing key is a ``Pkcs11SigningKey`` (non-exportable,
    production) or, only with ``allow_exportable_key`` (SIMULATED), a file."""

    def __init__(
        self,
        *,
        log_path: Path,
        trusted_roots: dict[str, Any],
        key: Any | None = None,
        key_path: Path | None = None,
        allow_exportable_key: bool = False,
        socket_path: Path | None = None,
        allowed_uids: set[int] | None = None,
        listen: tuple[str, int] | None = None,
        tls: TlsServerSettings | None = None,
        max_skew: timedelta = timedelta(seconds=300),
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        allowed_ledgers: set[str] | None = None,
        keyed_chains: bool = False,
    ):
        self.allowed_ledgers = set(allowed_ledgers) if allowed_ledgers else None
        # Chain mode is the signer operator's configuration, never the
        # client's claim: unkeyed (default) means every hash is recomputed.
        self.keyed_chains = keyed_chains
        if (socket_path is None) == (listen is None):
            raise CheckpointError("configure exactly one listener: a Unix socket or a mutual-TLS address")
        if socket_path is not None and not allowed_uids:
            raise CheckpointError("the signer needs an explicit allowlist of client uids")
        if listen is not None and (tls is None or not tls.allowed_client_sha256):
            raise CheckpointError("a TCP listener requires mutual TLS with an allowlist of client certificate fingerprints")
        if (key is None) == (key_path is None):
            raise CheckpointError("configure exactly one signing key: a PKCS#11 token key or (SIMULATED) a key file")
        if key_path is not None and not allow_exportable_key:
            raise CheckpointError(
                "a key file is exportable by whoever controls the signer account: use a PKCS#11 token key "
                "(HSM / cloud HSM / SoftHSM for tests), or pass allow_exportable_key for SIMULATED evidence"
            )
        self.socket_path = Path(socket_path) if socket_path is not None else None
        self.allowed_uids = set(allowed_uids or ())
        self.listen = listen
        self.tls = tls
        self.max_skew = max_skew
        self.clock = clock
        self._mutex = threading.Lock()
        self._instance_fd = _take_instance_lock(Path(log_path))
        try:
            self.signer = key if key is not None else SigningKey.load(Path(key_path))  # type: ignore[arg-type]
            self.custody = PKCS11 if key is not None and _is_token_key(key) else FILE_EXPORTABLE
            self.log = AnchorLog(Path(log_path), trusted_roots)
            if self.log.active_key is not None and self.signer.key_id != self.log.active_key:
                raise CheckpointError(f"signer key {self.signer.key_id} is not the anchor log's active key {self.log.active_key}")
            if self.log.active_key is None and self.signer.key_id not in trusted_roots:
                raise CheckpointError(f"signer key {self.signer.key_id} is not a trusted root")
        except BaseException:
            os.close(self._instance_fd)
            raise
        self._server: socketserver.BaseServer | None = None

    # ------------------------------------------------------------ requests
    def handle(self, request: dict[str, Any], peer: Any) -> dict[str, Any]:
        """``peer`` is the kernel-reported uid (Unix socket) or the client
        certificate's SHA-256 fingerprint (mutual TLS)."""
        if isinstance(peer, int):
            allowed = self.socket_path is not None and peer in self.allowed_uids
            who = f"uid {peer}"
        else:
            allowed = self.tls is not None and peer in self.tls.allowed_client_sha256
            who = f"client certificate {peer}"
        uid = peer
        if not allowed:
            logger.error("signer_peer_refused", extra={"peer": str(peer)})
            return {"ok": False, "error": f"{who} is not allowed to use the signing service"}
        op = request.get("op")
        try:
            if op == "status":
                return {"ok": True, "key_id": self.signer.key_id, "entries": len(self.log.entries), "custody": self.custody}
            if op == "read":
                start = request.get("after", 0)
                if not isinstance(start, int) or start < 0:
                    raise CheckpointError("read: 'after' must be a nonnegative integer")
                with self._mutex:
                    return {"ok": True, "lines": self.log.lines_after(start)}
            if op == "anchor":
                with self._mutex:
                    anchor, line = self._anchor(request.get("body"), request.get("proof"))
                return {"ok": True, "cseq": anchor.cseq, "line": line}
            raise CheckpointError(f"unknown operation {op!r}")
        except CheckpointError as exc:
            logger.error("signer_request_refused", extra={"op": op, "uid": uid, "error": str(exc)})
            return {"ok": False, "error": str(exc)}

    def _anchor(self, body: Any, proof: Any = None) -> tuple[Anchor, str]:
        body = self._validate(body)
        ledger_id = body["ledger_id"]
        if self.allowed_ledgers is not None and ledger_id not in self.allowed_ledgers:
            raise CheckpointError(f"ledger {ledger_id} is not registered with this signer")
        last = latest_entry(self.log.entries, ledger_id)
        if last is not None:
            if body["chain_seq"] < last.chain_seq:
                raise CheckpointError(f"chain sequence {body['chain_seq']} is behind the last anchor {last.chain_seq} for {ledger_id} (rollback)")
            if body["chain_seq"] == last.chain_seq and body["chain_hash"] != last.chain_hash:
                raise CheckpointError(f"chain sequence {body['chain_seq']} anchored before with a different hash (fork)")
            if body["chain_seq"] > last.chain_seq:
                _check_extension(proof, last.chain_seq, last.chain_hash, body["chain_seq"], body["chain_hash"], keyed=self.keyed_chains)
        top = max_token_of(self.log.entries, ledger_id)
        if body["token"] < top:
            raise CheckpointError(f"fencing token {body['token']} is behind {top} already anchored for {ledger_id} (stale owner)")
        if body["token"] > top + MAX_TOKEN_STEP:
            # Also bounds a ledger's first anchor: tokens start near 1.
            raise CheckpointError(f"fencing token {body['token']} jumps more than {MAX_TOKEN_STEP} past {top} (implausible; would lock out every owner)")
        entry = {**body, "authority": SERVICE, "custody": self.custody, "signed_at": self.clock().isoformat()}
        anchor = self.log.append(self.signer, entry)
        return anchor, self.log.lines_after(anchor.cseq - 1)[0]

    def _validate(self, body: Any) -> dict[str, Any]:
        if not isinstance(body, dict):
            raise CheckpointError("anchor body must be an object")
        allowed = {"type", "ledger_id", "chain_seq", "chain_hash", "token", "reason", "ts"}
        extra = set(body) - allowed
        if extra:
            raise CheckpointError(f"anchor body has unexpected fields {sorted(extra)}")
        if body.get("type") != "checkpoint":
            raise CheckpointError("only checkpoint entries can be requested (rotation is a local administrative command)")
        if not isinstance(body.get("ledger_id"), str) or not _LEDGER_ID.match(body["ledger_id"]):
            raise CheckpointError("invalid ledger id")
        if not isinstance(body.get("chain_seq"), int) or isinstance(body["chain_seq"], bool) or body["chain_seq"] < 0:
            raise CheckpointError("invalid chain sequence")
        if not isinstance(body.get("chain_hash"), str) or not _HEX64.match(body["chain_hash"]):
            raise CheckpointError("invalid chain hash")
        if not isinstance(body.get("token"), int) or isinstance(body["token"], bool) or not 1 <= body["token"] <= MAX_TOKEN:
            raise CheckpointError(f"a fencing token in [1, {MAX_TOKEN}] is required")
        if not isinstance(body.get("reason"), str) or not 0 < len(body["reason"]) <= 512:
            raise CheckpointError("invalid reason")
        try:
            ts = datetime.fromisoformat(body["ts"])
        except (TypeError, ValueError) as exc:
            raise CheckpointError("invalid timestamp") from exc
        if ts.tzinfo is None:
            raise CheckpointError("timestamp must carry a time zone")
        if abs(ts - self.clock()) > self.max_skew:
            raise CheckpointError(f"timestamp {body['ts']} is outside the signer's clock window (±{self.max_skew.total_seconds():.0f} s)")
        return dict(body)

    # -------------------------------------------------------------- server
    def bind(self) -> socketserver.BaseServer:
        """Create the listening socket (call before announcing readiness)."""
        return self._bind()

    def serve_forever(self) -> None:
        (self._server or self._bind()).serve_forever()

    def start_background(self) -> threading.Thread:
        server = self._bind()
        thread = threading.Thread(target=server.serve_forever, name="checkpoint-signer", daemon=True)
        thread.start()
        return thread

    def shutdown(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self.socket_path is not None:
            try:
                self.socket_path.unlink()
            except FileNotFoundError:
                pass
        if self._instance_fd >= 0:
            os.close(self._instance_fd)
            self._instance_fd = -1

    def _bind(self) -> socketserver.BaseServer:
        service = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                sock = self.request
                sock.settimeout(10)
                try:
                    if service.tls is not None and context is not None:
                        # Handshake here, in this connection's own thread: a
                        # slow or idle peer never blocks the accept loop.
                        try:
                            sock = context.wrap_socket(sock, server_side=True)
                        except (OSError, ssl.SSLError) as exc:
                            logger.warning("signer_tls_handshake_failed", extra={"error": str(exc)})
                            self.request.close()
                            return
                        der = sock.getpeercert(binary_form=True)
                        if not der:
                            raise ValueError("no client certificate")
                        peer: Any = cert_sha256(der)
                    else:
                        peer = peer_uid(sock)
                    raw = _read_line(sock)
                    request = json.loads(raw) if raw.strip() else {}
                    if not isinstance(request, dict):
                        raise ValueError("request must be an object")
                    response = service.handle(request, peer)
                except Exception as exc:  # malformed request: answer, never crash the service
                    response = {"ok": False, "error": f"bad request: {type(exc).__name__}: {exc}"}
                try:
                    sock.sendall((json.dumps(response, sort_keys=True) + "\n").encode())
                except OSError:
                    pass

        context: ssl.SSLContext | None = None
        if self.listen is not None:
            assert self.tls is not None
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.minimum_version = ssl.TLSVersion.TLSv1_3
            context.verify_mode = ssl.CERT_REQUIRED
            context.load_cert_chain(str(self.tls.cert), str(self.tls.key))
            context.load_verify_locations(str(self.tls.client_ca))

            slots = threading.BoundedSemaphore(MAX_TLS_CONNECTIONS)

            class TlsServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
                daemon_threads = True
                allow_reuse_address = True

                held: set[int] = set()

                def verify_request(self, request, client_address):  # type: ignore[no-untyped-def]
                    # Bounded concurrency: beyond the limit a connection is
                    # closed at once, so idle peers cannot exhaust threads.
                    if not slots.acquire(blocking=False):
                        logger.warning("signer_connection_limit", extra={"client": str(client_address)})
                        return False
                    self.held.add(id(request))
                    return True

                def shutdown_request(self, request):  # type: ignore[no-untyped-def]
                    try:
                        super().shutdown_request(request)
                    finally:
                        if id(request) in self.held:
                            self.held.discard(id(request))
                            slots.release()

                def handle_error(self, request, client_address):  # type: ignore[no-untyped-def]
                    logger.warning("signer_tls_connection_failed", extra={"client": str(client_address)})

            server: socketserver.BaseServer = TlsServer(self.listen, Handler)
            bound: Any = server.server_address
            self.listen = (str(bound[0]), int(bound[1]))  # resolved port when 0 was asked for
            self._server = server
            logger.info("checkpoint_signer_listening", extra={"address": f"{bound[0]}:{bound[1]}", "key_id": self.signer.key_id, "custody": self.custody})
            return server

        class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
            daemon_threads = True

        assert self.socket_path is not None
        self.socket_path.parent.mkdir(parents=True, exist_ok=True)
        if self.socket_path.exists():
            self.socket_path.unlink()  # stale socket; the instance lock proves no other signer runs
        old = os.umask(0o117)
        try:
            server = Server(str(self.socket_path), Handler)
        finally:
            os.umask(old)
        self._server = server
        logger.info("checkpoint_signer_listening", extra={"socket": str(self.socket_path), "key_id": self.signer.key_id, "custody": self.custody})
        return server


def _check_extension(proof: Any, last_seq: int, last_hash: str, seq: int, head: str, *, keyed: bool) -> None:
    """The new head must extend the last anchored head: the chain records in
    between must be contiguous and hash-linked from ``last_hash`` to
    ``head``. With unkeyed (SHA-256) ledger chains - the signer's default,
    set by its operator (``--keyed-chains`` otherwise), never by the client -
    each hash is also recomputed; with HMAC-keyed chains only the linkage can
    be checked here. Either way this proves descent from the anchored head
    (a fork, e.g. a restored backup that diverged, is refused), not
    genuineness: a client able to write arbitrary records can present a
    well-formed chain of fabricated ones. Content is attested by the ledger
    owner."""
    if not isinstance(proof, dict) or not isinstance(proof.get("links"), list):
        raise CheckpointError(f"new head {seq} needs the chain records linking it to the last anchored head {last_seq}")
    links = proof["links"]
    if len(links) != seq - last_seq:
        raise CheckpointError(f"extension proof has {len(links)} records, {seq - last_seq} needed")
    prev = last_hash
    for expected_seq, link in enumerate(links, start=last_seq + 1):
        if not (isinstance(link, list) and len(link) == 6):
            raise CheckpointError("malformed chain record in extension proof")
        lseq, kind, ref, digest, prev_hash, hash_ = link
        if lseq != expected_seq or prev_hash != prev or not (isinstance(hash_, str) and _HEX64.match(hash_)):
            raise CheckpointError(f"extension proof broken at chain seq {expected_seq} (fork or gap)")
        if not keyed:
            recomputed = hashlib.sha256(f"{prev_hash}|{lseq}|{kind}|{ref}|{digest}".encode()).hexdigest()
            if recomputed != hash_:
                raise CheckpointError(f"chain record {lseq} does not hash to its recorded value")
        prev = hash_
    if prev != head:
        raise CheckpointError("extension proof does not end at the requested head")


def _take_instance_lock(log_path: Path) -> int:
    lock_path = log_path.with_name(log_path.name + ".signer.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        os.close(fd)
        raise CheckpointError(f"another signer (or a key rotation) holds {lock_path}") from exc
    return fd


def rotate_offline(
    *, current: Callable[[], Any], new: Callable[[], Any], log_path: Path, trusted_roots: dict[str, Any], clock: Callable[[], datetime]
) -> tuple[Anchor, Any]:  # current/new: factories, called under the lock
    """Administrative key rotation, with the service stopped (instance lock).
    ``current()`` opens the active key and ``new()`` creates the next one;
    both are called only once the lock is held, so a refused rotation leaves
    nothing behind. Returns (rotation anchor, new key)."""
    fd = _take_instance_lock(log_path)
    try:
        current_key: Any = current()
        log = AnchorLog(log_path, trusted_roots)
        if log.active_key is not None and current_key.key_id != log.active_key:
            raise CheckpointError(f"the current key {current_key.key_id} is not the active key {log.active_key}")
        last = log.entries[-1] if log.entries else None
        new_key: Any = new()
        entry = log.append(
            current_key,
            {
                "type": "key_rotation",
                "ledger_id": "signer",
                "chain_seq": 0,
                "chain_hash": "0" * 64,
                "token": None,
                "reason": f"key rotation after cseq {last['cseq'] if last else 0}",
                "ts": clock().isoformat(),
                "authority": SERVICE,
                "custody": PKCS11 if _is_token_key(new_key) else FILE_EXPORTABLE,
                "new_key_id": new_key.key_id,
                "new_key": new_key.public_b64(),
            },
        )
        return entry, new_key
    finally:
        os.close(fd)


# ------------------------------------------------------------------ client
class SignerClient:
    """Unix socket (``socket_path`` + ``expected_uid``: the server's uid is
    kernel-checked) or mutual TLS (``address`` + ``tls``: the server's
    certificate fingerprint is pinned)."""

    def __init__(
        self,
        socket_path: Path | None = None,
        *,
        expected_uid: int | None = None,
        address: tuple[str, int] | None = None,
        tls: TlsClientSettings | None = None,
        timeout: float = 5.0,
    ):
        if (socket_path is None) == (address is None):
            raise CheckpointError("configure exactly one signer endpoint: a Unix socket or a TLS address")
        if socket_path is not None and expected_uid is None:
            raise CheckpointError("a Unix-socket signer needs the expected server uid")
        if address is not None and tls is None:
            raise CheckpointError("a TCP signer requires mutual TLS")
        self.socket_path = Path(socket_path) if socket_path is not None else None
        self.expected_uid = expected_uid
        self.address = address
        self.tls = tls
        self.timeout = timeout
        self._context: ssl.SSLContext | None = None
        if tls is not None:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.minimum_version = ssl.TLSVersion.TLSv1_3
            context.load_verify_locations(str(tls.ca))
            context.load_cert_chain(str(tls.cert), str(tls.key))
            context.check_hostname = False  # identity is the pinned certificate fingerprint below
            context.verify_mode = ssl.CERT_REQUIRED
            self._context = context

    def _endpoint(self) -> str:
        return str(self.socket_path) if self.socket_path is not None else f"{self.address[0]}:{self.address[1]}"  # type: ignore[index]

    def _connect(self) -> socket.socket:
        if self.socket_path is not None:
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            sock.settimeout(self.timeout)
            sock.connect(str(self.socket_path))
            server_uid = peer_uid(sock)
            if server_uid != self.expected_uid:
                sock.close()
                raise CheckpointError(f"signing socket is served by uid {server_uid}, expected the signer's uid {self.expected_uid}")
            return sock
        assert self._context is not None and self.address is not None and self.tls is not None
        raw = socket.create_connection(self.address, timeout=self.timeout)
        try:
            sock = self._context.wrap_socket(raw, server_hostname=None)
        except Exception:
            raw.close()
            raise
        der = sock.getpeercert(binary_form=True) or b""
        if cert_sha256(der) != self.tls.server_sha256.lower():
            sock.close()
            raise CheckpointError(f"signing service certificate {cert_sha256(der)} is not the pinned signer certificate")
        return sock

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        try:
            sock = self._connect()
        except CheckpointError:
            raise
        except (OSError, ssl.SSLError) as exc:
            raise CheckpointError(f"signing service unreachable at {self._endpoint()}: {exc}") from exc
        try:
            sock.sendall((json.dumps(request, sort_keys=True) + "\n").encode())
            raw = _read_line(sock)
        except TimeoutError as exc:
            raise CheckpointError(f"signing service timed out after {self.timeout} s") from exc
        except (OSError, ssl.SSLError) as exc:
            raise CheckpointError(f"signing service connection failed: {exc}") from exc
        finally:
            sock.close()
        try:
            response = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise CheckpointError("signing service sent an unreadable answer") from exc
        if not response.get("ok"):
            raise CheckpointError(f"signing service refused: {response.get('error')}")
        return response


class RemoteAnchorView:
    """The service's anchor log, read through the socket and verified here
    line by line against the trusted roots (signatures, sequence, links,
    rotations). Exposes the same read interface as ``AnchorLog``."""

    def __init__(self, client: SignerClient, roots: dict[str, Any], custody: dict[str, str] | None = None):
        self.client = client
        self.roots = roots
        self._verifier = ChainVerifier(roots, custody)
        self.refresh()

    def signer_custody(self, entry: dict[str, Any]) -> str | None:
        """Custody of the key that signed ``entry`` (trust file / rotations)."""
        return self._verifier.key_custody.get(entry["key_id"])

    def refresh(self) -> None:
        lines = self.client.call({"op": "read", "after": len(self._verifier.entries)})["lines"]
        for line in lines:
            self._verifier.feed(line)

    @property
    def entries(self) -> list[dict[str, Any]]:
        return self._verifier.entries

    @property
    def active_key(self) -> str | None:
        return self._verifier.active

    def latest(self, ledger_id: str, *, type_: str = "checkpoint") -> Anchor | None:
        return latest_entry(self.entries, ledger_id, type_)

    def max_token(self, ledger_id: str) -> int:
        return max_token_of(self.entries, ledger_id)


class ServiceAuthority(AnchorAuthority):
    """Anchors through the external signing service."""

    kind = SERVICE

    def __init__(self, client: SignerClient, roots: dict[str, Any], *, custody: dict[str, str] | None = None, require_non_exportable: bool = True):
        self.client = client
        self.require_non_exportable = require_non_exportable
        self.view = RemoteAnchorView(client, roots, custody)

    @property
    def key_id(self) -> str:
        return str(self.client.call({"op": "status"})["key_id"])

    def append(self, body: dict[str, Any], proof: dict[str, Any] | None = None) -> Anchor:
        request: dict[str, Any] = {"op": "anchor", "body": body}
        if proof is not None:
            request["proof"] = proof
        response = self.client.call(request)
        self.view.refresh()
        cseq = response["cseq"]
        if not (0 < cseq <= len(self.view.entries)):
            raise CheckpointError(f"signing service reported cseq {cseq} that its log does not contain")
        entry = self.view.entries[cseq - 1]
        if json.loads(response["line"]) != entry or any(entry.get(k) != v for k, v in body.items()) or entry.get("authority") != SERVICE:
            raise CheckpointError("signing service's answer does not match the verified log entry")
        if self.require_non_exportable and self.view.signer_custody(entry) != PKCS11:
            raise CheckpointError(
                f"anchor signed by key {entry['key_id']} whose custody is {self.view.signer_custody(entry)!r} per the trust file and rotation chain: "
                "a non-exportable token key is required"
            )
        return anchor_of(entry)
