"""IA-EXT-02: checkpoints are signed by a genuinely external authority.

The signer runs as a separate OS process under its own uid (``nobody`` when
the suite runs as root), owns the private key and the anchor log, checks the
kernel-reported uid of its clients, and enforces per-ledger sequencing on its
own. The runtime holds only public keys and verifies every line it reads.

The paper harness runs on a replay clock (March 2026); for those tests the
signer is started with a wide clock window, and the clock-window check itself
is exercised with the default window against a direct client."""
from __future__ import annotations

import json
import os
import shutil
import tempfile
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from core.exceptions import ConfigurationError
from core.paper_config import load_paper_config
from persistence.checkpoint import (
    SERVICE,
    CheckpointError,
    CheckpointManager,
    SigningKey,
    load_trusted_roots,
    write_trusted_roots,
)
from persistence.signer_service import RemoteAnchorView, ServiceAuthority, SignerClient, SignerService
from tests.fixtures.synthetic_market import write_config
from tests.integration.test_venue_stops import Harness
from tests.support import softhsm

REPO = Path(__file__).resolve().parents[2]
SIGNER_UID = 65534 if os.geteuid() == 0 else os.geteuid()
ME = os.geteuid()
REPLAY_WINDOW = str(400 * 24 * 3600)  # harness clock is a 2026-03 replay

needs_root = pytest.mark.skipif(os.geteuid() != 0, reason="cross-uid signer needs root to start the signer as another user")


HSM = softhsm.available()


class Signer:
    """A real signer process under its own uid. By default its key is a
    non-exportable Ed25519 key in a SoftHSM token (PKCS#11), generated with
    ``checkpoint_signer init-hsm``; ``file_key=True`` uses an exportable key
    file, accepted only with ``--allow-exportable-key`` (SIMULATED)."""

    def __init__(self, base: Path, *, allow=(ME,), skew=REPLAY_WINDOW, key: Path | None = None, key_label: str = "ckpt",
                 file_key: bool | None = None):
        self.dir = base / "signer"
        self.dir.mkdir(exist_ok=True)
        self.file_key = (not HSM) if file_key is None else file_key
        self.trust = base / "trust" / "trusted.json"
        self.log = self.dir / "anchors.jsonl"
        self.socket = base / "run" / "signer.sock"
        self.socket.parent.mkdir(exist_ok=True)
        self.key_label = key_label
        self.env = None
        if self.file_key:
            self.key = key or self.dir / "signing.pem"
            if not self.key.exists():
                write_trusted_roots(self.trust, [SigningKey.generate(self.key)])
            key_args = ["--key", str(self.key), "--allow-exportable-key"]
        else:
            token_dir = self.dir / "hsm"
            if not token_dir.exists():
                self.token = softhsm.make_token(token_dir, owner_uid=SIGNER_UID)
                self.env = self.token.env
                self.trust.parent.mkdir(parents=True, exist_ok=True)
                os.chown(self.trust.parent, SIGNER_UID, -1)
                self._cli("init-hsm", *self.hsm_args(), "--trust", str(self.trust))
            else:
                self.token = softhsm.Token(softhsm.module_path(), token_dir / "softhsm2.conf", "vg-signer", token_dir / "pin")
                self.env = self.token.env
            key_args = self.hsm_args()
        for path in (self.dir, self.socket.parent, *[p for p in self.dir.iterdir() if p.is_file()]):
            os.chown(path, SIGNER_UID, -1)
        os.chmod(self.dir, 0o700)  # the runtime's uid cannot read the key material... (root still can: see test_runtime_holds_no_key)
        os.chmod(self.socket.parent, 0o755)
        self.args = [*key_args, "--log", str(self.log), "--trust", str(self.trust), "--socket", str(self.socket),
                     *[a for uid in allow for a in ("--allow-uid", str(uid))], "--max-skew-seconds", skew]
        self.proc = None

    def hsm_args(self, label: str | None = None) -> list[str]:
        return ["--pkcs11-module", str(self.token.module), "--token-label", self.token.label, "--key-label", label or self.key_label,
                "--pin-file", str(self.token.pin_file)]

    def _cli(self, *args: str) -> subprocess.CompletedProcess:
        done = subprocess.run([sys.executable, "-m", "scripts.checkpoint_signer", *args], cwd=REPO, user=SIGNER_UID,
                              capture_output=True, text=True, env=self.env)
        assert done.returncode == 0, done.stderr
        return done

    def start(self) -> Signer:
        self.proc = subprocess.Popen([sys.executable, "-m", "scripts.checkpoint_signer", "serve", *self.args], cwd=REPO, user=SIGNER_UID,
                                     stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=self.env)
        line = self.proc.stdout.readline()
        assert line.startswith("READY"), (line, self.proc.stderr.read() if self.proc.poll() is not None else "")
        self.ready = line.split()
        return self

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=10)

    def client(self, **kw) -> SignerClient:
        return SignerClient(self.socket, expected_uid=kw.pop("expected_uid", SIGNER_UID), **kw)


@pytest.fixture
def base():
    """Signer state outside pytest's private (0700) tmp root, so the signer's
    own uid can reach it; the runtime's files stay in tmp_path."""
    path = Path(tempfile.mkdtemp(prefix="vg-signer-"))
    path.chmod(0o755)
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def signer(base):
    s = Signer(base).start()
    yield s
    s.stop()


def _service_harness(tmp_path, signer: Signer, **extra) -> Harness:
    cfg = {"authority": "service", "anchor_log_path": None, "signing_key_path": None, "trusted_keys_path": str(signer.trust),
           "signer_socket": str(signer.socket), "signer_uid": SIGNER_UID, **extra}
    if signer.file_key:
        cfg["allow_exportable_signer_key"] = True  # SIMULATED: no PKCS#11 token in this environment
    return Harness(tmp_path, checkpoint=cfg)


class Chain:
    """A real (unkeyed, SHA-256) ledger-style hash chain to anchor."""

    def __init__(self):
        self.records = []  # [seq, kind, ref, digest, prev_hash, hash]

    def grow(self, n: int, tag: str = "x") -> None:
        import hashlib

        for _ in range(n):
            seq = len(self.records) + 1
            prev = self.records[-1][5] if self.records else "0" * 64
            digest = hashlib.sha256(f"{tag}{seq}".encode()).hexdigest()
            self.records.append([seq, "fill", f"{tag}{seq}", digest, prev, hashlib.sha256(f"{prev}|{seq}|fill|{tag}{seq}|{digest}".encode()).hexdigest()])

    def head(self, seq=None):
        seq = seq or len(self.records)
        return seq, self.records[seq - 1][5]

    def proof(self, after, upto=None):
        return {"links": [list(r) for r in self.records[after:upto or len(self.records)]], "keyed": False}


def _body(chain=None, seq=None, **kw):
    if chain is not None:
        seq, head = chain.head(seq)
        kw = {"chain_seq": seq, "chain_hash": head, **kw}
    body = {"type": "checkpoint", "ledger_id": "ledger-a", "chain_seq": 5, "chain_hash": "a" * 64, "token": 3, "reason": "probe",
            "ts": datetime.now(timezone.utc).isoformat()}
    body.update(kw)
    return body


def _anchor(client, body, proof=None):
    request = {"op": "anchor", "body": body}
    if proof is not None:
        request["proof"] = proof
    return client.call(request)


# ---------------------------------------------------------------- runtime
@needs_root
async def test_runtime_anchors_through_external_signer_and_holds_no_key(tmp_path, signer):
    h = _service_harness(tmp_path, signer)
    await h.open_long()
    cfg = h.rt.cfg.checkpoint
    assert cfg.authority == "service" and cfg.signing_key_path is None and cfg.anchor_log_path is None
    authority = h.rt.checkpoints.authority
    assert isinstance(authority, ServiceAuthority) and not hasattr(authority, "signer")
    # every anchor for this ledger was issued by the service, not the runtime
    mine = [e for e in h.rt.checkpoints.log.entries if e["ledger_id"] == h.rt.ledger.ledger_id]
    assert mine and all(e["authority"] == SERVICE and "signed_at" in e for e in mine)
    assert h.rt.checkpoints.healthy
    # the log the runtime reads is the file only the signer writes
    on_disk = signer.log.read_text().splitlines()
    assert [json.loads(line) for line in on_disk] == h.rt.checkpoints.log.entries
    report = await h.rt.drain_and_shutdown()
    assert report["verification"]["ok"], report["verification"]


@needs_root
async def test_signer_outage_blocks_entries_and_recovers(tmp_path, signer):
    h = _service_harness(tmp_path, signer)
    await h.open_long()
    signer.stop()
    h.rt.kill_switch.engage("financial event during signer outage")
    h.rt.kill_switch.reset()
    assert not h.rt.checkpoints.healthy and "unreachable" in h.rt.checkpoints.last_error
    assert not h.rt._risk_permitted()
    signer.start()
    h.advance(h.t + timedelta(seconds=1))
    await h.rt._recover_checkpoints()
    assert h.rt.checkpoints.healthy


def test_config_refuses_a_private_key_for_the_service_authority(tmp_path):
    with pytest.raises(ConfigurationError, match="holds no private key"):
        load_paper_config(write_config(tmp_path / "c.yaml", tmp_path / "led" / "l.db", checkpoint={
            "authority": "service", "anchor_log_path": None, "signer_socket": str(tmp_path / "s.sock"), "signer_uid": 1}))
    with pytest.raises(ConfigurationError, match="authority must be"):
        load_paper_config(write_config(tmp_path / "c.yaml", tmp_path / "led" / "l.db", checkpoint={"authority": None}))


async def test_service_runtime_refuses_simulated_anchor_history(tmp_path):
    """A ledger anchored by the local (SIMULATED) authority cannot be passed off
    as service-anchored."""
    h = Harness(tmp_path)
    await h.open_long()
    local = h.rt.checkpoints.authority

    class Impersonated:
        kind = SERVICE
        view = local.view
        key_id = local.key_id

    manager = CheckpointManager(h.rt.ledger, Impersonated(), clock=h.clock.now)
    with pytest.raises(CheckpointError, match="not issued by the signing service"):
        manager.verify_startup()


# ------------------------------------------------------- independent rules
@needs_root
def test_signer_enforces_sequencing_independently(base):
    s = Signer(base, skew="300").start()
    try:
        c = s.client()
        chain = Chain()
        chain.grow(5)
        _anchor(c, _body(chain))  # first head of a ledger: nothing to extend
        chain.grow(4)  # honest growth to seq 9
        fork = Chain()
        fork.grow(9, tag="forged")  # a different history ahead of the anchor
        refusals = {
            "rollback": (_body(chain, seq=4), None),
            "fork at same seq": (_body(chain, seq=5, chain_hash="b" * 64), None),
            "fork ahead of the anchor": (_body(fork), fork.proof(5)),
            "head without proof": (_body(chain), None),
            "proof with a gap": (_body(chain), {"links": chain.proof(5)["links"][1:], "keyed": False}),
            "proof not ending at head": (_body(chain, chain_hash="c" * 64), chain.proof(5)),
            "stale owner": (_body(chain, token=2), chain.proof(5)),
            "token beyond range": (_body(chain, token=2**63), chain.proof(5)),
            "token jump": (_body(chain, token=3 + 10**7), chain.proof(5)),
            "rotation": (_body(chain, type="key_rotation"), chain.proof(5)),
            "clock": (_body(chain, ts=(datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()), chain.proof(5)),
            "naive time": (_body(chain, ts=datetime.now().isoformat()), chain.proof(5)),
            "unexpected field": (_body(chain, authority="service"), chain.proof(5)),
            "no token": (_body(chain, token=None), chain.proof(5)),
            "bad hash": (_body(chain, chain_hash="zz"), chain.proof(5)),
        }
        tampered = chain.proof(5)
        tampered["links"][2] = [*tampered["links"][2][:3], "f" * 64, *tampered["links"][2][4:]]  # digest changed, hash kept
        refusals["record that does not hash"] = (_body(chain), tampered)
        for name, (body, proof) in refusals.items():
            with pytest.raises(CheckpointError, match="refused"):
                _anchor(c, body, proof)
                pytest.fail(f"signer accepted a {name} anchor")
        _anchor(c, _body(chain, seq=5))  # identical head: idempotent re-anchor
        _anchor(c, _body(chain, token=4), chain.proof(5))  # successor owner moves forward, with proof
        chain.grow(1)
        with pytest.raises(CheckpointError, match="stale owner"):
            _anchor(c, _body(chain, token=3), chain.proof(9))  # predecessor is now refused
        entries = RemoteAnchorView(c, load_trusted_roots(s.trust)).entries
        assert [e["chain_seq"] for e in entries] == [5, 5, 9]
        assert all("links" not in e and "proof" not in e for e in entries)  # proof checked, not stored
    finally:
        s.stop()


@needs_root
def test_signer_ledger_registry(base):
    s = Signer(base)
    s.args += ["--allow-ledger", "ledger-a"]
    s.start()
    try:
        _anchor(s.client(), _body())
        with pytest.raises(CheckpointError, match="not registered"):
            _anchor(s.client(), _body(ledger_id="ledger-b"))
    finally:
        s.stop()


@needs_root
def test_peer_credentials_are_checked_both_ways(base):
    s = Signer(base, allow=(54321,)).start()  # our uid is not allowed
    try:
        with pytest.raises(CheckpointError, match="not allowed"):
            s.client().call({"op": "status"})
        with pytest.raises(CheckpointError, match="served by uid"):
            s.client(expected_uid=4242).call({"op": "status"})  # impostor socket owner
    finally:
        s.stop()


@needs_root
def test_rotation_is_offline_only_and_history_stays_verifiable(base):
    s = Signer(base).start()
    try:
        chain = Chain()
        chain.grow(5)
        _anchor(s.client(), _body(chain))
        if s.file_key:
            rotate = ["rotate", "--key", str(s.key), "--new-key", str(s.dir / "k2.pem"), "--allow-exportable-key"]
        else:
            rotate = ["rotate", *s.hsm_args(), "--new-key-label", "ckpt2"]
        rotate += ["--log", str(s.log), "--trust", str(s.trust)]
        busy = subprocess.run([sys.executable, "-m", "scripts.checkpoint_signer", *rotate], cwd=REPO, user=SIGNER_UID, capture_output=True, text=True, env=s.env)
        assert busy.returncode == 2 and "holds" in busy.stderr  # refused while the service runs
    finally:
        s.stop()
    s._cli(*rotate)
    s2 = (Signer(base, key=s.dir / "k2.pem") if s.file_key else Signer(base, key_label="ckpt2")).start()
    try:
        c = s2.client()
        chain.grow(1)
        _anchor(c, _body(chain), chain.proof(5))
        view = RemoteAnchorView(c, load_trusted_roots(s.trust))  # only the original root is trusted
        assert view.active_key == s2.ready[1] != s.ready[1]
        assert [e["type"] for e in view.entries] == ["checkpoint", "key_rotation", "checkpoint"]
        if not s.file_key:
            assert {e["custody"] for e in view.entries} == {"pkcs11"}
    finally:
        s2.stop()


def test_runtime_rejects_forged_or_altered_lines_from_the_service(tmp_path):
    """The runtime verifies what the signer sends: a compromised or buggy
    service cannot feed it an altered history."""
    key_path, trust = tmp_path / "k" / "s.pem", tmp_path / "k" / "t.json"
    write_trusted_roots(trust, [SigningKey.generate(key_path)])
    service = SignerService(key_path=key_path, log_path=tmp_path / "a" / "log.jsonl", trusted_roots=load_trusted_roots(trust),
                            socket_path=tmp_path / "r" / "s.sock", allowed_uids={ME}, allow_exportable_key=True)
    service.start_background()
    try:
        client = SignerClient(tmp_path / "r" / "s.sock", expected_uid=ME)
        client.call({"op": "anchor", "body": _body()})
        real = service.handle

        def tampering(request, uid):
            response = real(request, uid)
            if request.get("op") == "read" and response.get("lines"):
                entry = json.loads(response["lines"][0])
                entry["chain_seq"] = 999  # history rewritten after signing
                response["lines"][0] = json.dumps(entry, sort_keys=True, separators=(",", ":"))
            return response

        service.handle = tampering
        with pytest.raises(CheckpointError, match="signature invalid"):
            RemoteAnchorView(client, load_trusted_roots(trust))
    finally:
        service.shutdown()


def test_second_signer_instance_is_refused(tmp_path):
    key_path, trust = tmp_path / "k" / "s.pem", tmp_path / "k" / "t.json"
    write_trusted_roots(trust, [SigningKey.generate(key_path)])
    kw = dict(key_path=key_path, allow_exportable_key=True, log_path=tmp_path / "a" / "log.jsonl", trusted_roots=load_trusted_roots(trust), allowed_uids={ME})
    first = SignerService(socket_path=tmp_path / "r" / "1.sock", **kw)
    try:
        with pytest.raises(CheckpointError, match="another signer"):
            SignerService(socket_path=tmp_path / "r" / "2.sock", **kw)
    finally:
        first.shutdown()


# ---------------------------------------- round-3 re-review: shared log (R3-F5)
@needs_root
async def test_second_ledger_on_the_service_requires_an_explicit_pin(tmp_path, signer):
    (tmp_path / "a").mkdir()
    a = _service_harness(tmp_path / "a", signer)
    await a.open_long()
    await a.rt.drain_and_shutdown()
    (tmp_path / "b").mkdir()
    b = _service_harness(tmp_path / "b", signer)
    b.clock.observe(a.t)
    with pytest.raises(CheckpointError, match="set paper.checkpoint.ledger_id"):
        await b.rt.restore()  # an unknown ledger is never accepted implicitly
    ledger_b = b.rt.ledger.ledger_id
    b.rt.ledger.close()
    pinned = Harness(tmp_path / "b", checkpoint={"authority": "service", "anchor_log_path": None, "signing_key_path": None,
                                                 "trusted_keys_path": str(signer.trust), "signer_socket": str(signer.socket),
                                                 "signer_uid": SIGNER_UID, "ledger_id": ledger_b, "allow_exportable_signer_key": signer.file_key or None})
    pinned.clock.observe(a.t)
    await pinned.rt.restore()  # deliberately registered: anchored alongside ledger A
    ids = {e["ledger_id"] for e in pinned.rt.checkpoints.log.entries}
    assert {a.rt.ledger.ledger_id, ledger_b} <= ids


@needs_root
async def test_pinned_ledger_id_detects_substitution(tmp_path, signer):
    h = Harness(tmp_path, checkpoint={"authority": "service", "anchor_log_path": None, "signing_key_path": None,
                                      "trusted_keys_path": str(signer.trust), "signer_socket": str(signer.socket),
                                      "signer_uid": SIGNER_UID, "ledger_id": "some-other-ledger", "allow_exportable_signer_key": signer.file_key or None})
    with pytest.raises(CheckpointError, match="not the configured ledger"):
        await h.rt.restore()


async def test_replay_refuses_the_production_signer(tmp_path):
    from runtime.bootstrap import run_replay

    cfg = write_config(tmp_path / "c.yaml", tmp_path / "led" / "l.db", checkpoint={
        "authority": "service", "anchor_log_path": None, "signing_key_path": None, "signer_socket": str(tmp_path / "s.sock"), "signer_uid": 1})
    with pytest.raises(ConfigurationError, match="replay must not use the production signing service"):
        await run_replay(cfg, [], ledger_path=tmp_path / "replay" / "r.db")


async def test_deployment_entry_point_refuses_local_signing_without_explicit_classification(tmp_path):
    from runtime.bootstrap import run_paper

    cfg = write_config(tmp_path / "c.yaml", tmp_path / "led" / "l.db")  # authority: local_simulated
    with pytest.raises(ConfigurationError, match="simulated-checkpoints"):
        await run_paper(cfg)


# ---------------------------------------------- round-4 re-review (R4-N1/N5/N6)
@needs_root
async def test_lost_anchor_answer_does_not_wedge_checkpoints(tmp_path, signer, monkeypatch):
    """The signer appended an anchor but its answer was lost: the runtime's
    view is stale. Recovery must re-read the signer's log, not stay wedged."""
    h = _service_harness(tmp_path, signer)
    await h.open_long()
    client = h.rt.checkpoints.authority.client
    real = client.call
    state = {"drop": True}

    def lossy(request):
        response = real(request)
        if request.get("op") == "anchor" and state["drop"]:
            state["drop"] = False
            raise CheckpointError("signing service timed out after 5.0 s")  # appended; answer lost
        return response

    monkeypatch.setattr(client, "call", lossy)
    h.rt.checkpoints.on_financial_event("probe", "x")
    assert not h.rt.checkpoints.healthy
    h.rt.ledger.set_binding("more", "records")
    assert h.rt.checkpoints.recover(), h.rt.checkpoints.last_error
    assert h.rt.checkpoints.healthy


@needs_root
def test_chain_mode_is_the_signers_not_the_clients(base):
    s = Signer(base, skew="300").start()  # unkeyed chains (default)
    try:
        c = s.client()
        chain = Chain()
        chain.grow(5)
        _anchor(c, _body(chain))
        chain.grow(2)
        forged = chain.proof(5)
        forged["links"][0] = [*forged["links"][0][:3], "e" * 64, *forged["links"][0][4:]]  # content changed, hashes kept
        forged["keyed"] = True  # client claims a keyed chain to skip recomputation
        with pytest.raises(CheckpointError, match="does not hash"):
            _anchor(c, _body(chain), forged)
        with pytest.raises(CheckpointError, match="jumps more than"):
            _anchor(c, _body(chain, ledger_id="ledger-new", token=2**62))  # first anchor of a new ledger is bounded too
    finally:
        s.stop()
