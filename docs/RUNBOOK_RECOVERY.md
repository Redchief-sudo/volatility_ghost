# Runbook: unresolved orders, integrity holds and recovery

Applies to the Phase I-A production line (ledger schema v4). Each situation
gives the signal, what the system has already done automatically, and the
operator procedure. Never edit the ledger, the paper venue store or the anchor
log by hand: every change must go through the tools below so it is fenced,
journaled, hash-chained and externally anchored.

Contents
1. Order disposition unresolved
2. Kill switch latched
3. Ledger integrity failure (held fills)
4. Checkpoint unavailable (entries blocked)
5. Startup refused: rollback, truncation or anchor-log mismatch
6. Runtime fenced (exit code 4) or takeover waiting
7. Checkpoint key rotation
8. Backup and restore drill

---

## 1. Order disposition unresolved

**Signal.** Critical alert `order disposition unresolved - operator review
required` (log event `order_disposition_unresolved`) with `client_order_id`,
`status` and `why`. `/state` lists the order under `orders`.

**Already done automatically.**
* "Not found" was **not** taken as evidence. The order stays open, so:
  * entries on its symbol are blocked (the open order counts against the symbol);
  * exits and stop re-arming continue. On spot, the venue reserves base for any
    live order, so nothing can oversell.
* A never-acknowledged order (PENDING/UNKNOWN) is re-evaluated by the
  disposition resolver every reconcile cycle. It becomes VOID by itself as
  soon as the evidence is complete (see `execution/disposition.py`).
* Venue executions found in history for known orders are booked automatically
  under the venue's trade id.

**Read `why`.** It lists every missing piece of evidence. Typical causes:

| `why` contains | Meaning | Action |
|---|---|---|
| `acknowledged order no longer visible at venue` | The venue once confirmed the order and now cannot find it | Check the venue UI or support for this client order id |
| `venue history incomplete` / `does not cover` / `begins after` | History pages missing, or beyond the venue's retention | Wait one cycle (transient); if persistent, obtain a venue statement |
| `not attributable` / `unattributed ... movement` | Activity on the account that this system did not create (manual trade, delayed fee, rebate, transfer) | Stop all manual activity on the account; identify the movement with the venue |
| `venue total` / `venue locked` | Balances or reservations differ from the ledger | Treat as an integrity incident (section 3) |
| `no journaled request deadline` | Order created before Phase I-A (no deadline recorded) | Resolve with venue evidence (below) |

**There is no operator override (IA-EXT-01).** Operator authority is not
financial proof. Every disposition (VOID, CANCELED, FILLED, ...) comes from the
venue's own evidence through the one authoritative path, and an order that
cannot be proven stays open and contained. Operators supply what is missing
*at the venue*: make the venue answer for the order, or obtain complete
history covering it.

To record what you found and re-run the authoritative path:

1. Stop the runtime (`systemctl stop volatility-ghost-paper`). A clean stop
   releases ownership, so step 2 can start immediately.
2. Run:
   ```
   python -m scripts.resolve_order --config config/settings.yaml \
       --order <client_order_id> --operator <your name> \
       --evidence "<ticket id / what the venue shows>"
   ```
   The tool restores and reconciles against the venue (books any execution
   found in venue history), re-runs the disposition resolver for the order,
   and records your identity and evidence as an audited `operator_attestation`
   ledger event. That event **never changes the order**. Exit 0 means the venue's
   evidence resolved the order. Exit 3 means it is still unresolved, and the
   remaining evidence gaps are printed; the order stays contained. Ownership is
   handed back either way.
3. Start the runtime. An order that stays unresolved keeps entries on its
   symbol blocked. If the venue can never supply the evidence (for example
   history beyond retention), stop trading that account: reconstruct it from
   the venue's account statement under change control and independent review
   (section 5, last paragraph). This is outside automated tooling by design.

## 2. Kill switch latched

**Signal.** `kill_switch_engaged` with a reason. The switch persists across
restarts.

**Already done automatically.** Entries were cancelled. If `flatten_on_kill`
is set, a durable liquidation obligation drives the position flat (retried,
escalated after 30 s blocked).

**Procedure.** Find and fix the cause, then stop the runtime and run
```
python -m scripts.reset_kill_switch --config config/settings.yaml --operator <name> --reason "<cause and fix>"
```
It refuses unless `full_reconciliation` passes and no fills are held, and
checkpoints are healthy. `full_reconciliation` is the same single
consistency authority used by checkpoint recovery and the final shutdown
verification. It requires exact totals and locked funds; the same open orders on
both sides; attributable venue history; exactly one venue stop per position,
sized to it; no contradictory fill; and no unresolved order. The reset is recorded with
the operator and reason (as the switch's record), checkpointed, and ownership
is handed back. Never clear the switch any other way: the ledger refuses writes
from a process that does not own it while the runtime holds the lease.

## 3. Ledger integrity failure (held fills)

**Signal.** Critical alert `ledger integrity failure` (kinds `fill_persist_failed`,
`fill_for_unknown_order`, `fill_id_collision`, `venue_trade_unattributable`,
`venue_history_incomplete`, …).

**Already done automatically.** The fill is held, never dropped. In-memory state
was rolled back to match the ledger, the kill switch latched, and every timer
tick retries booking and rebuilds accounting from the ledger. A venue
execution missed during a crash is booked from venue history at the next
restore.

**Contradictory fill (`fill_conflict`).** The venue delivered one execution id
with different terms. Neither copy is booked over the other: the deliveries are
recorded durably in the ledger (chained `fill_conflict:<id>`), survive
restarts, and the runtime halts. The conflict concludes **only** on the venue's
authoritative record. That needs complete account history covering the venue's
whole history window, under the same rules as VOID, holding the trade:
* if its terms equal the booked copy, the stray delivery is concluded;
* if nothing was booked, the venue's record is booked and the delivered
  copies are discarded.

The runtime retries at every restore and integrity tick. The conclusion,
carrying the venue evidence, is recorded next to the deliveries. If the venue's
record contradicts the **booked** copy, or the venue has no such trade, it
stays contained: that is a genuine ledger/venue incident. Reconcile with the
venue's statement under change control. There is no operator override.

**Procedure.** Fix the underlying cause (disk, permissions). Watch for
`ledger integrity recovered`, then follow section 2. If the kind is
`venue_trade_unattributable`, someone traded on the account outside this
system: stop it, reconcile with the venue statement, and keep the kill switch
latched until the account holds only this system's activity.

## 4. Checkpoint unavailable (entries blocked)

**Signal.** Critical alert `ledger checkpoint unavailable - entries blocked`
(log `checkpoint_unavailable` with `error` and `unanchored_from`).

**Already done automatically.** The ledger commit stood (a fill is a fact). New
entries are blocked; exits, stops and liquidations continue. Every timer tick
tries to recover. It requires `full_reconciliation` to pass (section 2) and no
held fills, re-verifies the chain from the last anchor to the tip, then anchors
the tail (`tail reconciliation from chain seq N`). It then sends `ledger
checkpoint restored - entries re-enabled`.

**Procedure.** Check the signing service (`systemctl status
volatility-ghost-signer`, its log). The runtime's `error` says which failure it hit:
* `unreachable`: the service is down or the socket path is wrong;
* `served by uid`: the socket is not served by the configured signer user.
  Treat it as an incident;
* `refused: ...`: the signer rejected the request. Read the reason:
  * `stale owner` or `rollback`: a second, fenced runtime is running
    (section 6);
  * `clock window`: the host clocks disagree.

The anchor log lives in the signer's state directory, on a local or
lock-correct filesystem. Do not delete or edit it. If the outage outlasts the
session, a shutdown verification will report `ledger tail not externally
checkpointed` (exit code 3).

## 5. Startup refused: rollback, truncation or anchor-log mismatch

**Signal.** `CheckpointError` at startup, with one of these messages:

* `ledger does not contain its latest external checkpoint`: the ledger file
  is older than, or diverges from, what was anchored. Typical causes are a
  backup restored over it, a truncated tail, or a rewrite.
* `anchor log rolled back`: the anchor log is older than the ledger
  remembers.
* `anchor log holds no checkpoint for it`: the anchor log was lost or
  replaced.
* `configured signing key ... is not the anchor log's active key`: the config
  still points at a key superseded by rotation (section 7).
* `anchor log holds checkpoints for ledger(s) [...] but none for this ledger`:
  the ledger file is not the one this deployment anchors. It may be a wrong
  path, a substituted file, or an edited identity.
* `paper venue store ... is missing or replaced` / `belongs to ledger ...`:
  the venue's own record is gone or belongs to another ledger. A venue record
  is evidence and cannot be recreated from the ledger. Restore the venue
  store from the same backup set as the ledger; never start a fresh one next
  to an existing ledger.

**Procedure.** Do not trade and do not "fix" the files. Find the most recent
ledger copy that contains the latest anchor: a backup taken after the last
anchor, or the original volume. Restore it (section 8) and start again. If no
such copy exists, the ledger cannot be proven complete. Reconstruct from the
venue's account statement under change control and an independent review. This
is outside automated tooling by design.

## 6. Runtime fenced (exit code 4) or takeover waiting

* **`ownership_fenced` / exit code 4.** Another process holds a newer fencing
  token. This process stopped and wrote or sent nothing after losing
  ownership. systemd does not restart it (`RestartPreventExitStatus=4`). Find
  the other process: there must be exactly one owner per ledger.
* **`OwnershipConflict` at start.** Another live owner holds the lease. Stop
  it first. `ledger write lock held by another process` means a process,
  typically a suspended previous owner, is frozen inside a write
  transaction. It cannot be fenced while it holds the lock: kill it, then
  start.
* **Shutdown and protection.** Before stopping, the runtime re-arms every
  venue stop at the intended protection level, bypassing the replace throttle
  (a trailing stop may lag inside it). After a crash a lagging stop is
  converged on the next start's first market event. Until then
  `reset_kill_switch` refuses with `protective stop trigger ... is not the
  protection level`: start the runtime, let it converge, stop it, then reset.
* **Exit code 5 (lease expired).** This process's lease ran out, for example
  after a long stall, before it renewed. It wrote and sent nothing after
  expiry. systemd restarts it, and it reacquires ownership through the normal
  takeover wait and reconciliation.
* **`ownership_takeover_waiting`.** The previous owner died without a clean
  release. The new owner waits until that lease has expired (plus clock skew),
  when anything it could have sent is dead at the venue. It then reconciles
  every request it left unconcluded before dispatching (`dispatch_journal_reconciled`).

## 7. Checkpoint signing service and key rotation

**Deployment (IA-EXT-02).** The runtime never holds the private key, and
the signer never holds it in a form that can be exported:

* **Key custody.** The signing key is an Ed25519 key inside a PKCS#11 token: a
  hardware HSM, a cloud HSM through its PKCS#11 client, or SoftHSM for
  non-production. It is generated in the token with `CKA_EXTRACTABLE=false`
  and `CKA_SENSITIVE=true`. At every start the signer refuses a key that the
  token reports as extractable, not sensitive, or not generated in the token.
  Each anchor records `custody: pkcs11`. A service-configured runtime refuses
  anchors without it unless `allow_exportable_signer_key: true` is set, which
  is for SIMULATED evidence only. A key file (`--key`) is refused unless
  `--allow-exportable-key` is passed (SIMULATED).
* **Hosting.** Run `deploy/systemd/volatility-ghost-signer.service` as a
  dedicated `vg-signer` user, on its own host for institutional deployment.
  It exposes one of two listeners:
  * **Unix socket**, on the runtime's host. Clients are authenticated by
    kernel uid (`--allow-uid`). The runtime checks that the socket is served
    by `signer_uid`.
  * **Mutual TLS 1.3 over TCP**, for a separate host (`--listen`). The signer
    allowlists client certificates by SHA-256 fingerprint
    (`--allow-client-cert-sha256`). The runtime pins the signer's
    certificate (`signer_server_sha256`) and presents its own client
    certificate (`signer_tls_cert`/`signer_tls_key`). The runtime's TLS key
    authenticates the runtime; it cannot sign checkpoints.
* The anchor log lives in the signer's state directory. The runtime reads it
  only through the signer and verifies every line against the public
  `trusted.json`.

Create the key once, as the signer user:
`sudo -u vg-signer python -m scripts.checkpoint_signer init-hsm --pkcs11-module <lib.so> --token-label vg-signer --key-label ckpt-1 --pin-file /etc/vg-signer/pin --trust /etc/volatility-ghost/checkpoint/trusted.json`
The PIN file must be mode 0600. Then make `trusted.json` root-owned and
read-only. **Evidence:** SoftHSM keeps the key in software, non-exportable by
token policy rather than by hardware. That a deployment uses a hardware or
cloud HSM is a deployment fact to evidence separately: the module path, the
token model, and the key attributes printed by `init-hsm`.

The signer's log serves every ledger it anchors. On first start a deployment
runtime refuses a new ledger while the log already holds others, unless
`paper.checkpoint.ledger_id` pins it. The error message prints the id to pin.
Once set, the pin also refuses any substituted ledger file. Optionally restrict
the signer with `--allow-ledger <id>`. Replays never use the signer: give them a
`local_simulated` configuration, because replay evidence is non-production.

**Rotation** (offline; never over the network):
1. `systemctl stop volatility-ghost-paper volatility-ghost-signer`.
2. As `vg-signer`: `python -m scripts.checkpoint_signer rotate --pkcs11-module <lib.so> --token-label vg-signer --key-label ckpt-1 --pin-file /etc/vg-signer/pin --new-key-label ckpt-2 --log /var/lib/vg-signer/anchors.jsonl --trust /etc/volatility-ghost/checkpoint/trusted.json`.
   This needs the service's instance lock, so it is refused while the
   service runs. Nothing is generated until the lock is held.
3. Point the unit's `--key-label` at the new key and start the signer, then
   the runtime. Leave `trusted.json` unchanged. History stays verifiable
   through the signed rotation chain.
4. Destroy the old key object in the token once the new one is confirmed in use.

`scripts/checkpoint_keys rotate` applies only to `authority: local_simulated`
(SIMULATED evidence: tests and deterministic simulation), where the runtime
signs locally and its anchors are marked as such. A service-configured runtime
refuses a ledger carrying such anchors.

## 8. Backup and restore drill

* **Backup.** Use `Ledger.backup(path)` (SQLite online backup) on the ledger, and
  copy the paper venue store with the runtime stopped. The two form one set and
  must be restored together, because each is bound to the other. Keep the anchor log on
  separate storage: it is the reference that proves a backup is current.
* **Drill.** This must be performed and recorded before Phase I-A acceptance.
  1. Take a backup.
  2. Trade until at least one new fill is anchored.
  3. Restore the backup and start: startup must refuse with `ledger does not
     contain its latest external checkpoint`.
  4. Restore a backup taken after the latest anchor: startup must succeed and
     reconcile `matched`.

  `tests/integration/test_phase1a_checkpoints.py` automates this on the paper
  venue (classification SIMULATED). A drill on the deployment's real storage
  is still required.
