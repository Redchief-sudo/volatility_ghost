"""Account-level exclusivity (Rev.2.5.2 review): one process per venue
account on this host, whatever ledger file it uses.

Ownership leases fence processes that share a ledger; two ledgers for the same
account would each grant their own lease. The account lock closes that gap:
a non-blocking exclusive ``flock`` on ``<lock_dir>/<venue account>.lock``,
held for the life of the process that binds the account (the Kraken adapter
takes it when ``OrderManager`` binds its execution authority). The ledger
also records the account it is bound to and refuses any other.

Deployment restrictions enforced (Rev.2.5.3, K252-EXT-08):
* a production (non-loopback) client always locks in the one system-wide
  directory ``PRODUCTION_LOCK_DIR`` - no setting or environment variable can
  move it, so every process and user on the host contends for the same lock
  (``$VG_ACCOUNT_LOCK_DIR`` is honoured for SIMULATED loopback venues only);
* a ledger is bound to the host that first traded the account; another host
  is refused unless the operator migrates explicitly (recorded in the ledger).

Limits (disclosed - not mechanically excludable from one host):
* a second host with its *own* ledger and lock on the same Kraken account;
* the account identity is what the operator declares (Kraken exposes no
  account id): every API key of one account must carry the same label.
"""
from __future__ import annotations

import fcntl
import os
import re
from pathlib import Path
from typing import Any

DEFAULT_LOCK_DIR = "~/.volatility_ghost/locks"  # simulated venues only
PRODUCTION_LOCK_DIR = "/run/lock/volatility_ghost"
LEDGER_ACCOUNT_KEY = "venue_account"
LEDGER_HOST_KEY = "venue_account_host"
LEDGER_HOST_MIGRATIONS_KEY = "venue_account_host_migrations"


def host_identity() -> str:
    """This machine: its /etc/machine-id (stable across hostname changes and
    reboots); the hostname only where no machine id exists (some containers -
    recreating such a container changes the identity and needs --migrate-host)."""
    import socket

    try:
        machine = Path("/etc/machine-id").read_text().strip()[:32]
    except OSError:
        machine = ""
    return f"machine-id:{machine}" if machine else f"hostname:{socket.gethostname()}"


def lock_directory(*, simulated: bool, configured: str | os.PathLike[str] | None = None) -> Path:
    """Where the account lock lives. Production: always ``PRODUCTION_LOCK_DIR``."""
    if not simulated:
        if configured is not None and Path(configured).expanduser() != Path(PRODUCTION_LOCK_DIR):
            raise AccountLocked(f"a production account lock lives only in {PRODUCTION_LOCK_DIR}, not {configured}")
        return Path(PRODUCTION_LOCK_DIR)
    return Path(configured or os.environ.get("VG_ACCOUNT_LOCK_DIR") or DEFAULT_LOCK_DIR).expanduser()


class AccountLocked(RuntimeError):
    pass


class AccountLock:
    def __init__(self, account: str, lock_dir: str | os.PathLike[str] | None = None, *, simulated: bool = True):
        if not account or account == "unspecified":
            raise AccountLocked("an account lock needs a concrete account identity")
        directory = lock_directory(simulated=simulated, configured=lock_dir)
        try:
            directory.mkdir(parents=True, exist_ok=True)
            if not simulated and directory.stat().st_uid == os.getuid():
                # mkdir's mode is masked by the umask: make the shared directory world-writable
                # and sticky explicitly, so every user's process contends for the same lock.
                os.chmod(directory, 0o1777)
        except OSError as exc:
            raise AccountLocked(f"account lock directory {directory} unavailable: {exc}") from exc
        self.account = account
        self.path = directory / (re.sub(r"[^A-Za-z0-9_.-]", "_", account) + ".lock")
        self._handle: Any = None

    def acquire(self) -> AccountLock:
        try:
            fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o666)
            if os.fstat(fd).st_uid == os.getuid():
                os.fchmod(fd, 0o666)  # lockable by every user (umask-independent)
            handle = os.fdopen(fd, "a+")
        except OSError as exc:
            raise AccountLocked(f"account lock {self.path} cannot be opened: {exc}") from exc
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            handle.close()
            raise AccountLocked(f"venue account {self.account} is held by another process ({self.path})") from None
        handle.seek(0)
        handle.truncate()
        handle.write(f"{os.getpid()}\n")
        handle.flush()
        self._handle = handle
        return self

    def release(self) -> None:
        if self._handle is not None:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
            self._handle.close()
            self._handle = None

    @property
    def held(self) -> bool:
        return self._handle is not None


def bind_ledger_to_account(ledger: Any, account: str, *, host: str | None = None, migrate_host: bool = False) -> None:
    """A ledger serves exactly one venue account from one host, both recorded
    on first use. Moving it to another host needs ``migrate_host`` (the
    operator's explicit decision, appended to the ledger's migration record)."""
    import json
    from datetime import datetime, timezone

    host = host or host_identity()
    bound = ledger.get_meta(LEDGER_ACCOUNT_KEY)
    if bound is None:
        ledger.set_meta(LEDGER_ACCOUNT_KEY, account)
    elif bound != account:
        raise AccountLocked(f"this ledger is bound to venue account {bound}, not {account}")
    bound_host = ledger.get_meta(LEDGER_HOST_KEY)
    if bound_host is None:
        ledger.set_meta(LEDGER_HOST_KEY, host)
    elif bound_host != host:
        if not migrate_host:
            raise AccountLocked(f"this ledger trades {account} from host {bound_host}, not {host}: stop it there, then migrate explicitly")
        history = json.loads(ledger.get_meta(LEDGER_HOST_MIGRATIONS_KEY) or "[]")
        history.append({"from": bound_host, "to": host, "at": datetime.now(timezone.utc).isoformat()})
        ledger.set_meta(LEDGER_HOST_MIGRATIONS_KEY, json.dumps(history))
        ledger.set_meta(LEDGER_HOST_KEY, host)
