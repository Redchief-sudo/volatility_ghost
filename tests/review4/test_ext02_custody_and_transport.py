"""IA-EXT-02 (custody and hosting): the checkpoint key is non-exportable and
the signer can run on its own host.

* The production key lives in a PKCS#11 token, generated with
  CKA_EXTRACTABLE=false / CKA_SENSITIVE=true. The tests use SoftHSM (a real
  PKCS#11 token in software): custody evidence from it is SIMULATED; the same
  code drives a hardware or cloud HSM through its PKCS#11 library.
* A key file is refused unless explicitly classified SIMULATED, and a
  service-anchored ledger refuses anchors not signed by a token key.
* The signer can listen on mutual-TLS TCP (TLS 1.3): the runtime pins the
  signer's certificate, the signer allowlists client certificates.
"""
from __future__ import annotations

import datetime as dt
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from persistence.checkpoint import CheckpointError, SigningKey, load_trusted_roots, write_trusted_roots
from persistence.signer_service import SignerClient, SignerService, TlsClientSettings, TlsServerSettings, cert_sha256
from tests.integration.test_venue_stops import Harness
from tests.review3.test_ext02_signing_service import SIGNER_UID, Chain, Signer, _anchor, _body, needs_root
from tests.support import softhsm

REPO = Path(__file__).resolve().parents[2]
needs_hsm = pytest.mark.skipif(not softhsm.available(), reason=softhsm.SKIP_REASON)


@pytest.fixture
def base():
    path = Path(tempfile.mkdtemp(prefix="vg-custody-"))
    path.chmod(0o755)
    yield path
    shutil.rmtree(path, ignore_errors=True)


def _in_token(token: softhsm.Token, code: str) -> subprocess.CompletedProcess:
    """Run PKCS#11 code in its own process (one SoftHSM configuration per process)."""
    return subprocess.run([sys.executable, "-c", textwrap.dedent(code)], cwd=REPO, env=token.env, capture_output=True, text=True)


# ---------------------------------------------------------------- custody
@needs_hsm
def test_token_key_cannot_be_read_or_exported(base):
    token = softhsm.make_token(base / "hsm")
    done = _in_token(token, f"""
        from pathlib import Path
        from persistence.hsm_signer import Pkcs11SigningKey
        from pkcs11 import Attribute
        key = Pkcs11SigningKey.generate(module=Path({str(token.module)!r}), token_label={token.label!r}, key_label="k", pin_file=Path({str(token.pin_file)!r}))
        sig = key.sign(b"anchor")
        print("signed", len(sig))
        for attr in (Attribute.VALUE,):
            try:
                key._private[attr]
                print("EXPORTED")
            except Exception as exc:
                print("refused", type(exc).__name__)
        print("extractable", key._private[Attribute.EXTRACTABLE], "never_extractable", key._private[Attribute.NEVER_EXTRACTABLE])
    """)
    assert done.returncode == 0, done.stderr
    assert "EXPORTED" not in done.stdout and "refused AttributeSensitive" in done.stdout
    assert "extractable False never_extractable True" in done.stdout


@needs_hsm
def test_extractable_token_key_is_refused_as_signing_key(base):
    token = softhsm.make_token(base / "hsm")
    done = _in_token(token, f"""
        from pathlib import Path
        import pkcs11
        from pkcs11 import Attribute, KeyType, Mechanism
        from pkcs11.util.ec import encode_named_curve_parameters
        from persistence.hsm_signer import Pkcs11SigningKey
        from persistence.checkpoint import CheckpointError
        tok = pkcs11.lib({str(token.module)!r}).get_token(token_label={token.label!r})
        with tok.open(user_pin="2468", rw=True) as s:
            p = s.create_domain_parameters(KeyType.EC_EDWARDS, {{Attribute.EC_PARAMS: encode_named_curve_parameters("1.3.101.112")}}, local=True)
            p.generate_keypair(store=True, label="weak", mechanism=Mechanism.EC_EDWARDS_KEY_PAIR_GEN,
                               private_template={{Attribute.EXTRACTABLE: True, Attribute.SENSITIVE: False}})
        try:
            Pkcs11SigningKey.open(module=Path({str(token.module)!r}), token_label={token.label!r}, key_label="weak", pin_file=Path({str(token.pin_file)!r}))
            print("ACCEPTED")
        except CheckpointError as exc:
            print("refused:", exc)
    """)
    assert done.returncode == 0, done.stderr
    assert "ACCEPTED" not in done.stdout and "is not non-exportable" in done.stdout


def test_file_key_refused_without_simulated_classification(tmp_path):
    key, trust = tmp_path / "k.pem", tmp_path / "t.json"
    write_trusted_roots(trust, [SigningKey.generate(key)])
    with pytest.raises(CheckpointError, match="exportable"):
        SignerService(key_path=key, log_path=tmp_path / "a.jsonl", trusted_roots=load_trusted_roots(trust), socket_path=tmp_path / "s.sock", allowed_uids={os.geteuid()})
    done = subprocess.run([sys.executable, "-m", "scripts.checkpoint_signer", "serve", "--key", str(key), "--log", str(tmp_path / "a.jsonl"),
                           "--trust", str(trust), "--socket", str(tmp_path / "s.sock"), "--allow-uid", "0"], cwd=REPO, capture_output=True, text=True)
    assert done.returncode == 2 and "exportable" in done.stderr


@needs_root
async def test_service_ledger_refuses_anchors_from_an_exportable_key(tmp_path, base):
    """Even a running file-key signer (SIMULATED) cannot back a ledger whose
    runtime requires non-exportable custody."""
    s = Signer(base, file_key=True).start()
    try:
        h = Harness(tmp_path, checkpoint={"authority": "service", "anchor_log_path": None, "signing_key_path": None,
                                          "trusted_keys_path": str(s.trust), "signer_socket": str(s.socket), "signer_uid": SIGNER_UID})
        await h.rt.restore()
        assert not h.rt.checkpoints.healthy and "non-exportable token key" in h.rt.checkpoints.last_error
    finally:
        s.stop()


@needs_root
@needs_hsm
async def test_runtime_anchors_with_non_exportable_custody(tmp_path, base):
    s = Signer(base).start()  # SoftHSM token key
    try:
        assert s.ready[2] == "pkcs11"
        h = Harness(tmp_path, checkpoint={"authority": "service", "anchor_log_path": None, "signing_key_path": None,
                                          "trusted_keys_path": str(s.trust), "signer_socket": str(s.socket), "signer_uid": SIGNER_UID})
        await h.open_long()
        mine = [e for e in h.rt.checkpoints.log.entries if e["ledger_id"] == h.rt.ledger.ledger_id]
        assert mine and {e["custody"] for e in mine} == {"pkcs11"} and h.rt.checkpoints.healthy
        assert not list(base.glob("**/*.pem")), "no key file exists anywhere"
    finally:
        s.stop()


# -------------------------------------------------------------- transport
def _cert(name: str, issuer=None, issuer_key=None, ca: bool = False):
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])
    now = dt.datetime.now(dt.timezone.utc)
    builder = (x509.CertificateBuilder().subject_name(subject).issuer_name(issuer.subject if issuer else subject)
               .public_key(key.public_key()).serial_number(x509.random_serial_number())
               .not_valid_before(now - dt.timedelta(minutes=1)).not_valid_after(now + dt.timedelta(days=1))
               .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True))
    cert = builder.sign(issuer_key or key, hashes.SHA256())
    return cert, key


def _write(directory: Path, name: str, cert, key) -> tuple[Path, Path]:
    c, k = directory / f"{name}.crt", directory / f"{name}.key"
    c.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    k.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    k.chmod(0o600)
    return c, k


class Pki:
    def __init__(self, d: Path):
        d.mkdir(parents=True, exist_ok=True)
        self.ca_cert, self.ca_key = _cert("vg-ca", ca=True)
        self.ca = d / "ca.crt"
        self.ca.write_bytes(self.ca_cert.public_bytes(serialization.Encoding.PEM))
        server, skey = _cert("vg-signer", self.ca_cert, self.ca_key)
        client, ckey = _cert("vg-runtime", self.ca_cert, self.ca_key)
        rogue, rkey = _cert("rogue", self.ca_cert, self.ca_key)  # same CA, not allowlisted
        self.server_cert, self.server_key = _write(d, "server", server, skey)
        self.client_cert, self.client_key = _write(d, "client", client, ckey)
        self.rogue_cert, self.rogue_key = _write(d, "rogue", rogue, rkey)
        self.server_fp = cert_sha256(server.public_bytes(serialization.Encoding.DER))
        self.client_fp = cert_sha256(client.public_bytes(serialization.Encoding.DER))


def _tls_service(tmp_path, pki: Pki) -> SignerService:
    key, trust = tmp_path / "k" / "s.pem", tmp_path / "k" / "t.json"
    write_trusted_roots(trust, [SigningKey.generate(key)])
    service = SignerService(key_path=key, allow_exportable_key=True, log_path=tmp_path / "a" / "log.jsonl", trusted_roots=load_trusted_roots(trust),
                            listen=("127.0.0.1", 0), tls=TlsServerSettings(pki.server_cert, pki.server_key, pki.ca, frozenset({pki.client_fp})))
    service.start_background()
    return service


def test_mutual_tls_signer_accepts_only_allowlisted_clients_and_is_pinned(tmp_path):
    pki = Pki(tmp_path / "pki")
    service = _tls_service(tmp_path, pki)
    try:
        address = service.listen
        good = SignerClient(address=address, tls=TlsClientSettings(pki.ca, pki.client_cert, pki.client_key, pki.server_fp))
        chain = Chain()
        chain.grow(3)
        assert _anchor(good, _body(chain))["ok"]
        rogue = SignerClient(address=address, tls=TlsClientSettings(pki.ca, pki.rogue_cert, pki.rogue_key, pki.server_fp))
        with pytest.raises(CheckpointError, match="not allowed"):
            rogue.call({"op": "status"})
        impostor_pin = SignerClient(address=address, tls=TlsClientSettings(pki.ca, pki.client_cert, pki.client_key, "0" * 64))
        with pytest.raises(CheckpointError, match="not the pinned signer certificate"):
            impostor_pin.call({"op": "status"})
        import socket
        import ssl

        anonymous = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        anonymous.check_hostname = False
        anonymous.verify_mode = ssl.CERT_NONE
        with socket.create_connection(address, timeout=5) as raw:
            with pytest.raises((ssl.SSLError, ConnectionResetError, BrokenPipeError, OSError)):
                with anonymous.wrap_socket(raw) as tls_sock:
                    tls_sock.sendall(b'{"op":"status"}\n')
                    if not tls_sock.recv(10):
                        raise ConnectionResetError("closed without an answer")
    finally:
        service.shutdown()


def test_tcp_listener_without_mutual_tls_is_refused(tmp_path):
    key, trust = tmp_path / "k.pem", tmp_path / "t.json"
    write_trusted_roots(trust, [SigningKey.generate(key)])
    with pytest.raises(CheckpointError, match="mutual TLS"):
        SignerService(key_path=key, allow_exportable_key=True, log_path=tmp_path / "a.jsonl", trusted_roots=load_trusted_roots(trust), listen=("127.0.0.1", 0))


@needs_root
@needs_hsm
async def test_runtime_anchors_over_mutual_tls_to_a_token_backed_signer(tmp_path, base):
    """End to end: separate signer process (own uid), non-exportable token
    key, reached by TCP with mutual TLS (as from a separate host)."""
    pki = Pki(base / "pki")
    softhsm.chown_tree(base / "pki", SIGNER_UID)
    s = Signer(base)
    s.args = [a for a in s.args]  # replace the Unix listener with mutual TLS
    i = s.args.index("--socket")
    del s.args[i:i + 2]
    s.args = [a for j, a in enumerate(s.args) if not (a == "--allow-uid" or (j > 0 and s.args[j - 1] == "--allow-uid"))]
    s.args += ["--listen", "127.0.0.1:0", "--tls-cert", str(pki.server_cert), "--tls-key", str(pki.server_key), "--client-ca", str(pki.ca),
               "--allow-client-cert-sha256", pki.client_fp]
    s.start()
    try:
        host, port = s.ready[3].rsplit(":", 1)
        h = Harness(tmp_path, checkpoint={
            "authority": "service", "anchor_log_path": None, "signing_key_path": None, "trusted_keys_path": str(s.trust),
            "signer_address": f"{host}:{port}", "signer_tls_ca": str(pki.ca), "signer_tls_cert": str(pki.client_cert),
            "signer_tls_key": str(pki.client_key), "signer_server_sha256": pki.server_fp,
        })
        await h.open_long()
        mine = [e for e in h.rt.checkpoints.log.entries if e["ledger_id"] == h.rt.ledger.ledger_id]
        assert mine and {e["custody"] for e in mine} == {"pkcs11"} and h.rt.checkpoints.healthy
        report = await h.rt.drain_and_shutdown()
        assert report["verification"]["ok"], report["verification"]["problems"]
    finally:
        s.stop()


# ------------------------------------------------ round-7 re-review (R7-F8..F15)
def test_r7_f8_idle_unauthenticated_peer_cannot_stall_the_signer(tmp_path):
    import socket
    import time

    pki = Pki(tmp_path / "pki")
    service = _tls_service(tmp_path, pki)
    idle = []
    try:
        for _ in range(3):
            idle.append(socket.create_connection(service.listen, timeout=5))  # connect, never handshake
        client = SignerClient(address=service.listen, tls=TlsClientSettings(pki.ca, pki.client_cert, pki.client_key, pki.server_fp), timeout=2.0)
        started = time.monotonic()
        assert client.call({"op": "status"})["ok"]
        assert time.monotonic() - started < 2.0
    finally:
        for sock in idle:
            sock.close()
        service.shutdown()


def test_r7_f10_custody_is_the_keys_not_the_signers_claim(tmp_path):
    """A modified signer holding a file key writes custody 'pkcs11' into its
    anchors; the runtime goes by the trust file / rotation chain and refuses."""
    from persistence.signer_service import PKCS11, ServiceAuthority

    key, trust = tmp_path / "k" / "s.pem", tmp_path / "k" / "t.json"
    write_trusted_roots(trust, [SigningKey.generate(key)])  # no custody attestation for this root
    service = SignerService(key_path=key, allow_exportable_key=True, log_path=tmp_path / "a" / "log.jsonl", trusted_roots=load_trusted_roots(trust),
                            socket_path=tmp_path / "r" / "s.sock", allowed_uids={os.geteuid()})
    service.custody = PKCS11  # the lie
    service.start_background()
    try:
        from persistence.checkpoint import load_root_custody

        client = SignerClient(tmp_path / "r" / "s.sock", expected_uid=os.geteuid())
        authority = ServiceAuthority(client, load_trusted_roots(trust), custody=load_root_custody(trust))
        chain = Chain()
        chain.grow(2)
        with pytest.raises(CheckpointError, match="custody is None per the trust file"):
            authority.append(_body(chain))
    finally:
        service.shutdown()


@needs_root
@needs_hsm
async def test_r7_f9_legacy_file_key_ledger_migrates_into_a_token_key(tmp_path, base):
    """A ledger anchored with a (legacy) file key moves to a token key by an
    offline rotation (signed by the legacy key); the runtime then starts
    without the SIMULATED flag and every new anchor is token-signed."""
    legacy = Signer(base, file_key=True).start()
    cfg = {"authority": "service", "anchor_log_path": None, "signing_key_path": None, "trusted_keys_path": str(legacy.trust),
           "signer_socket": str(legacy.socket), "signer_uid": SIGNER_UID}
    try:
        h = Harness(tmp_path, checkpoint={**cfg, "allow_exportable_signer_key": True})  # the legacy deployment
        await h.open_long()
        report = await h.rt.drain_and_shutdown()
        assert report["verification"]["ok"], report["verification"]["problems"]
        end_t = h.t
    finally:
        legacy.stop()
    token = softhsm.make_token(base / "signer" / "hsm", owner_uid=SIGNER_UID)
    legacy.env = token.env
    legacy._cli("rotate", "--key", str(legacy.key), "--allow-exportable-key", "--pkcs11-module", str(token.module), "--token-label", token.label,
                "--pin-file", str(token.pin_file), "--new-key-label", "ckpt-hsm", "--log", str(legacy.log), "--trust", str(legacy.trust))
    migrated = Signer(base, key_label="ckpt-hsm", file_key=False).start()
    try:
        assert migrated.ready[2] == "pkcs11"
        h2 = Harness(tmp_path, checkpoint=cfg)  # custody now required
        h2.t = end_t
        h2.clock.observe(end_t)
        await h2.rt.restore()
        assert h2.rt.checkpoints.healthy, h2.rt.checkpoints.last_error
        await h2.book("100.00")
        view = h2.rt.checkpoints.log
        mine = [e for e in view.entries if e["ledger_id"] == h2.rt.ledger.ledger_id and e["type"] == "checkpoint"]
        custody = [view.signer_custody(e) for e in mine]
        assert custody[0] is None and custody[-1] == "pkcs11"  # pre-custody history, then token-signed
        first = custody.index("pkcs11")
        assert all(c == "pkcs11" for c in custody[first:])
    finally:
        migrated.stop()


@needs_hsm
def test_r7_f15_signing_survives_a_lost_token_session(base):
    token = softhsm.make_token(base / "hsm")
    done = _in_token(token, f"""
        from pathlib import Path
        from persistence.hsm_signer import Pkcs11SigningKey
        key = Pkcs11SigningKey.generate(module=Path({str(token.module)!r}), token_label={token.label!r}, key_label="k", pin_file=Path({str(token.pin_file)!r}))
        key._session.close()  # the token session is gone (HSM restart, network HSM failover)
        print("signed after reopen", len(key.sign(b"anchor")))
    """)
    assert done.returncode == 0, done.stderr
    assert "signed after reopen" in done.stdout


def test_r8_n5_connection_flood_is_bounded_and_service_recovers(tmp_path, monkeypatch):
    import socket
    import threading
    import time

    import persistence.signer_service as svc

    monkeypatch.setattr(svc, "MAX_TLS_CONNECTIONS", 4, raising=False)
    pki = Pki(tmp_path / "pki")
    service = _tls_service(tmp_path, pki)
    baseline = threading.active_count()
    flood = []
    try:
        for _ in range(20):
            flood.append(socket.create_connection(service.listen, timeout=5))
        time.sleep(0.3)
        assert threading.active_count() - baseline <= 4, "idle peers each hold a handler thread (unbounded)"
        for sock in flood:
            sock.close()
        time.sleep(0.2)
        client = SignerClient(address=service.listen, tls=TlsClientSettings(pki.ca, pki.client_cert, pki.client_key, pki.server_fp), timeout=11.0)
        deadline = time.monotonic() + 12
        while True:  # slots come back as idle peers' handshakes time out or close
            try:
                assert client.call({"op": "status"})["ok"]
                break
            except CheckpointError:
                assert time.monotonic() < deadline, "signer never recovered from the flood"
                time.sleep(0.2)
    finally:
        service.shutdown()
