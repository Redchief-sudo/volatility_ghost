"""SoftHSM tokens for tests: a real PKCS#11 token (software, so custody
evidence from it is SIMULATED) in which the checkpoint key is generated
non-exportable, exactly as on a hardware or cloud HSM."""
from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

MODULE_CANDIDATES = (
    Path("/usr/lib/softhsm/libsofthsm2.so"),
    Path("/usr/lib/x86_64-linux-gnu/softhsm/libsofthsm2.so"),
    Path("/usr/local/lib/softhsm/libsofthsm2.so"),
    Path("/opt/homebrew/lib/softhsm/libsofthsm2.so"),
)


def module_path() -> Path | None:
    return next((p for p in MODULE_CANDIDATES if p.exists()), None)


def available() -> bool:
    try:
        import pkcs11  # noqa: F401
    except ImportError:
        return False
    return module_path() is not None and shutil.which("softhsm2-util") is not None


SKIP_REASON = "SoftHSM 2.6+ and python-pkcs11 are required (apt install softhsm2; pip install -r requirements-hsm.txt)"


@dataclass
class Token:
    module: Path
    conf: Path
    label: str
    pin_file: Path

    @property
    def env(self) -> dict[str, str]:
        return {**os.environ, "SOFTHSM2_CONF": str(self.conf)}


def make_token(directory: Path, *, label: str = "vg-signer", owner_uid: int | None = None) -> Token:
    directory.mkdir(parents=True, exist_ok=True)
    tokens = directory / "tokens"
    tokens.mkdir(exist_ok=True)
    conf = directory / "softhsm2.conf"
    conf.write_text(f"directories.tokendir = {tokens}\nobjectstore.backend = file\nlog.level = ERROR\n")
    pin_file = directory / "pin"
    pin_file.write_text("2468\n")
    pin_file.chmod(0o600)
    subprocess.run(["softhsm2-util", "--init-token", "--free", "--label", label, "--so-pin", "13579", "--pin", "2468"],
                   check=True, capture_output=True, env={**os.environ, "SOFTHSM2_CONF": str(conf)})
    token = Token(module_path(), conf, label, pin_file)  # type: ignore[arg-type]
    if owner_uid is not None:
        chown_tree(directory, owner_uid)
    return token


def chown_tree(directory: Path, uid: int) -> None:
    for root, _dirs, files in os.walk(directory):
        os.chown(root, uid, -1)
        for name in files:
            os.chown(os.path.join(root, name), uid, -1)
