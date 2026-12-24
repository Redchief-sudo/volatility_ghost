"""Non-exportable checkpoint signing key in a PKCS#11 token (IA-EXT-02).

The signing service signs with an Ed25519 key that exists only inside a
PKCS#11 token: a hardware HSM, a cloud HSM exposing PKCS#11 (AWS CloudHSM,
Azure Managed HSM, Google Cloud HSM via its PKCS#11 library), or SoftHSM for
development and tests. The key is generated inside the token with
``CKA_EXTRACTABLE = false`` and ``CKA_SENSITIVE = true``. The token refuses to
reveal or export it, so a compromise of the signer host yields signing use
while the session lasts, never the key.

``Pkcs11SigningKey.open`` refuses a key that the token reports as extractable,
not sensitive, or not generated in the token (``CKA_NEVER_EXTRACTABLE`` and
``CKA_ALWAYS_SENSITIVE``), so non-exportability is checked at every start,
not assumed.

Evidence classification: the test suite exercises this with SoftHSM
(software token, SIMULATED custody). That a particular deployment uses a
hardware or cloud HSM is a deployment fact to evidence separately.
"""
from __future__ import annotations

import base64
import threading
from pathlib import Path
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from persistence.checkpoint import CheckpointError, key_id

ED25519_OID = "1.3.101.112"


def _pkcs11() -> Any:
    try:
        import pkcs11  # python-pkcs11
    except ImportError as exc:  # pragma: no cover - exercised where the extra is missing
        raise CheckpointError("PKCS#11 signing needs the 'python-pkcs11' package (requirements-hsm.txt)") from exc
    return pkcs11


def _read_pin(pin_file: Path) -> str:
    import os
    import stat

    mode = stat.S_IMODE(os.stat(pin_file).st_mode)
    if mode & 0o077:
        raise CheckpointError(f"token PIN file {pin_file} is accessible to group/other (mode {oct(mode)}); require 0600")
    pin = Path(pin_file).read_text(encoding="utf-8").strip()
    if not pin:
        raise CheckpointError(f"token PIN file {pin_file} is empty")
    return pin


def _session(token: Any, pin_file: Path, *, rw: bool = False) -> Any:
    """Open a session, logging in once: PKCS#11 login state belongs to the
    application, so a second session after a login must not log in again."""
    from pkcs11.exceptions import UserAlreadyLoggedIn

    try:
        return token.open(user_pin=_read_pin(pin_file), rw=rw)
    except UserAlreadyLoggedIn:
        return token.open(rw=rw)


def _raw_point(ec_point: bytes) -> bytes:
    # CKA_EC_POINT is a DER OCTET STRING (04 20 || 32 bytes) for Ed25519.
    if len(ec_point) == 34 and ec_point[0] == 0x04 and ec_point[1] == 0x20:
        return ec_point[2:]
    if len(ec_point) == 32:
        return ec_point
    raise CheckpointError("token returned an unexpected Ed25519 public point encoding")


class Pkcs11SigningKey:
    """Same interface as ``persistence.checkpoint.SigningKey`` (``key_id``,
    ``public``, ``sign``, ``public_b64``), backed by a token key."""

    def __init__(self, session: Any, private: Any, public_raw: bytes, label: str, reopen: Any = None):
        self._session = session
        self._private = private
        self._reopen = reopen  # () -> (session, private): a fresh session after a token/session failure
        self._lock = threading.Lock()
        self.label = label
        self.public = Ed25519PublicKey.from_public_bytes(public_raw)
        self.key_id = key_id(self.public)

    @classmethod
    def open(cls, *, module: Path, token_label: str, key_label: str, pin_file: Path) -> Pkcs11SigningKey:
        pkcs11 = _pkcs11()
        from pkcs11 import Attribute, KeyType, ObjectClass

        try:
            token = pkcs11.lib(str(module)).get_token(token_label=token_label)
            session = _session(token, pin_file)
            private = session.get_key(object_class=ObjectClass.PRIVATE_KEY, key_type=KeyType.EC_EDWARDS, label=key_label)
            public = session.get_key(object_class=ObjectClass.PUBLIC_KEY, key_type=KeyType.EC_EDWARDS, label=key_label)
        except CheckpointError:
            raise
        except Exception as exc:
            raise CheckpointError(f"PKCS#11 key {key_label!r} in token {token_label!r} unavailable: {type(exc).__name__}: {exc}") from exc
        custody = {
            "extractable": private[Attribute.EXTRACTABLE],
            "sensitive": private[Attribute.SENSITIVE],
            "never_extractable": private[Attribute.NEVER_EXTRACTABLE],
            "always_sensitive": private[Attribute.ALWAYS_SENSITIVE],
        }
        if custody["extractable"] or not custody["sensitive"] or not custody["never_extractable"] or not custody["always_sensitive"]:
            session.close()
            raise CheckpointError(f"token key {key_label!r} is not non-exportable ({custody}): refused as a checkpoint signing key")
        def reopen() -> tuple[Any, Any]:
            fresh = cls.open(module=module, token_label=token_label, key_label=key_label, pin_file=pin_file)
            return fresh._session, fresh._private

        return cls(session, private, _raw_point(public[Attribute.EC_POINT]), key_label, reopen)

    @classmethod
    def generate(cls, *, module: Path, token_label: str, key_label: str, pin_file: Path) -> Pkcs11SigningKey:
        """Generate a new non-exportable Ed25519 key pair inside the token."""
        pkcs11 = _pkcs11()
        from pkcs11 import Attribute, KeyType, Mechanism, ObjectClass
        from pkcs11.util.ec import encode_named_curve_parameters

        token = pkcs11.lib(str(module)).get_token(token_label=token_label)
        with _session(token, pin_file, rw=True) as session:
            existing = list(session.get_objects({Attribute.LABEL: key_label, Attribute.CLASS: ObjectClass.PRIVATE_KEY}))
            if existing:
                raise CheckpointError(f"token already holds a key labelled {key_label!r}; refusing to overwrite")
            params = session.create_domain_parameters(
                KeyType.EC_EDWARDS, {Attribute.EC_PARAMS: encode_named_curve_parameters(ED25519_OID)}, local=True
            )
            params.generate_keypair(
                store=True,
                label=key_label,
                mechanism=Mechanism.EC_EDWARDS_KEY_PAIR_GEN,
                private_template={Attribute.EXTRACTABLE: False, Attribute.SENSITIVE: True, Attribute.TOKEN: True, Attribute.PRIVATE: True},
                public_template={Attribute.TOKEN: True},
            )
        return cls.open(module=module, token_label=token_label, key_label=key_label, pin_file=pin_file)

    def sign(self, message: bytes) -> str:
        from pkcs11 import Mechanism

        with self._lock:  # PKCS#11 sessions are not safe for concurrent use
            try:
                signature = self._private.sign(message, mechanism=Mechanism.EDDSA)
            except Exception:
                if self._reopen is None:
                    raise
                # Token, session or network HSM failure: one fresh session,
                # re-checked for non-exportable custody, then one retry.
                try:
                    self._session.close()
                except Exception:
                    pass
                self._session, self._private = self._reopen()
                signature = self._private.sign(message, mechanism=Mechanism.EDDSA)
        self.public.verify(signature, message)  # the token signed with the key we attest to
        return base64.b64encode(signature).decode()

    def public_b64(self) -> str:
        from cryptography.hazmat.primitives import serialization

        return base64.b64encode(self.public.public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)).decode()

    def close(self) -> None:
        try:
            self._session.close()
        except Exception:
            pass
