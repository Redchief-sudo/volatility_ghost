"""Test-wide isolation."""
from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _isolated_account_locks(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> None:
    # Venue-account locks (execution.account_lock) live in a per-test directory,
    # never in the operator's ~/.volatility_ghost/locks.
    monkeypatch.setenv("VG_ACCOUNT_LOCK_DIR", str(tmp_path_factory.mktemp("account-locks")))
