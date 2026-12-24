# Phase I-A delivery report: core financial and execution integrity

This report follows AGENTS.md section 12. Evidence is classified per AGENTS.md section 8. Everything in
this report is **SIMULATED** (paper venue, fake processes, deterministic
tests) unless stated otherwise. No exchange was contacted.

* **Branch:** `phase-1a`, from Rev.2.4 (`ebe83e9`).
* **Revisions delivered for external audit:**
  * `8daa9c4`: first audit, NO-GO (IA-EXT-01..09);
  * `3a0910a`: second audit, NO-GO (IA-EXT-11..15, IA-EXT-02 custody).
* **This revision:** the remediation of the second audit, commits `c5c4475..HEAD`. The package manifest records the exact revision. Section 00 describes it; section 0 describes the first remediation; sections 1–9 are the original delivery report.
* **Ledger schema:** v4 (unchanged). The paper venue store gains order timestamps and intake-rejection records; older stores are read with reconstructed timestamps.
* **Recommendation:** **submit to the external auditor for re-audit. Not GO
  for any live or venue-integrated use, and do not merge Phase I-A or Rev.2.5,
  until the auditor returns GO.**

## 00. Remediation of the second external audit (IA-EXT-11..15, IA-EXT-02)

### 00.1 Invariants now enforced at their authoritative boundaries

The auditor's diagnosis: primary paths were fixed while secondary paths could still break the same guarantee. Each invariant is now enforced where the state is produced or persisted, not only where it was observed:

| Invariant | Enforced at | Finding |
|---|---|---|
| VOID is decided only by the disposition resolver | `ManagedOrder.transition` (sealed authorization for that order); venue boundary (`apply_venue_state` halts on a reported VOID); ledger (`_guard_void`: evidence must name the journaled deadline and post-date it; `begin_dispatch` refuses VOID); static inventory test | IA-EXT-11, R7-F12 |
| A never-acknowledged order is closed only on the venue's own record | `apply_venue_state`: a terminal status from a lookup or push needs a matching order-history record, else integrity halt | R7-F1 |
| The venue's order record is the disposition | Evidence contract (`order_history`, `order_history_audit`, intake rejections recorded); resolver; acknowledged-but-invisible orders; consistency in both directions | IA-EXT-12, R7-F1/F11/F13 |
| Order evidence matches in every term, with no duplicates | `order_term_problems` (all terms, required evidence), `_coverage` (duplicate ids) | IA-EXT-13 |
| Protection is what the venue acknowledged | `_record_stop_outcome` (acknowledged / rejected / ambiguous), `_protection_failed` on every stop and exit path, `protection_failures` in state and consistency | IA-EXT-14, R7-F2/F5/F6, R8-N1 |
| No obligation exempts an exposed position | `full_reconciliation`: one verified stop, or one working exit for the whole position; a position without a level keeps its stop | IA-EXT-15, R7-F7 |
| The signing key is non-exportable | `Pkcs11SigningKey.open` (token attributes checked every start); key files only as SIMULATED; custody bound to keys (trust file, signed rotations); runtime requires token custody | IA-EXT-02, R7-F9/F10 |
| The signer can be separately hosted | Mutual TLS 1.3 (pinned server certificate, client-certificate allowlist), handshakes off the accept loop, bounded connections | IA-EXT-02, R7-F8, R8-N5 |

### 00.2 Review and tests

* **Probes.** The auditor's probe file did not reach us. `tests/review4/` reproduces each probe as the audit describes it. Every reproduction was confirmed to fail on `3a0910a` and pass now. Please run your probe file against this revision too.
* **Internal review.** A fresh-context internal reviewer, which had not seen the code before, reviewed the remediation twice:
  * **Round 7:** 15 confirmed findings.
  * **Round 8:** 11 of those 15 closed, 2 mitigated, 2 open, plus 2 new.
  * **Fixes:** all were fixed except the items listed in 00.4. Each regression fails on the commit before its fix.
* **The round-8 fixes have not been re-reviewed.**

| Command | Result |
|---|---|
| `python -m pytest -q -p no:cacheprovider` | **344 passed** (`3a0910a` had 285). SoftHSM tests run when SoftHSM 2.6+ and `python-pkcs11` are installed and are skipped otherwise, with the reason given. Here all ran |
| `VG_CRASH_ITERATIONS=15 VG_CRASH_SEED=7 … test_crash_consistency.py` | passed: 8 of 15 killed mid-trading (4 with a working venue stop), all recovered exactly |
| `VG_RESTORE_KILLS=25 VG_CRASH_SEED=5 … test_phase1a_restore_crash.py` | passed: 15 of 25 restores killed mid-restore |
| `ruff check --select F,E9,B .` / `mypy` vs Rev.2.4 | no new findings |

**Changed expectations:**
* `test_filled_but_invisible_order_is_never_voided` now expects the order to resolve FILLED from the venue's order-history record, with its fills booked exactly under the venue's trade ids. The old expectation was "left ACCEPTED, escalated". The escalation path is kept in a new test, for the case where the venue has no order history.
* The signer tests now run on a SoftHSM token, the production custody path. File keys appear only in tests explicitly labelled SIMULATED.

### 00.3 Migration

* **Signing host.**
  * Install `requirements-hsm.txt` and the token's PKCS#11 library.
  * Create the key with `checkpoint_signer init-hsm`.
  * Start the signer with the token arguments (`deploy/systemd/volatility-ghost-signer.service`; RUNBOOK section 7).
* **Existing file-key deployments.** Stop the signer, then rotate into a token key: `checkpoint_signer rotate --key <file> --allow-exportable-key <token args> --new-key-label …`. Then destroy every copy of the file key.
* **Runtime config.**
  * For a signer on its own host: `signer_address`, `signer_tls_ca`, `signer_tls_cert`, `signer_tls_key`, `signer_server_sha256`.
  * `allow_exportable_signer_key: true` only for SIMULATED evidence.
* **Venue integrations.** VOID now requires `order_history_audit`. A venue without complete order history never VOIDs; its ambiguous orders escalate.

### 00.4 Open items and limits

* **HSM evidence class.** The custody tests run on SoftHSM, a software token, so this evidence is SIMULATED. Hardware or cloud-HSM custody must be evidenced for the actual deployment: module, token model, and the key attributes printed by `init-hsm`.
* **R8-N2.** Code inside the process can forge a VOID with consistent, post-deadline evidence. `full_reconciliation` detects it against the venue's record.
* **R8-N3.** Venues without order history (Binance and Bybit, which are out of execution) do not get the record check. A future venue must declare history and its visibility delay.
* **R8-N4.** During migration, a copy of the legacy file key could sign a rotation. Retire the file key promptly.
* **R7-F14.** Order-history scans grow with run length. This is off the hot path.
* **Earlier items still apply.** These include the spot cancel-before-replace residual (R6-S2), the signer's lease-unawareness (R4-N7), and the descent-not-genuineness limit of chain proofs (section 0.5).

## 0. Remediation of the external forensic audit (IA-EXT)

### 0.1 What changed, by defect class

| Finding | Defect class corrected | Main files |
|---|---|---|
| IA-EXT-01 (Critical) | Disposition had two evidence standards. The operator override (`resolve_by_operator`) is removed. `scripts/resolve_order.py` re-runs the one authoritative path and records an audited attestation that never changes status | `execution/order_manager.py`, `scripts/resolve_order.py` |
| IA-EXT-02 (High) | The signing authority lived inside the attested process. New external signing service (`persistence/signer_service.py`, `scripts/checkpoint_signer.py`, systemd unit): a separate process and uid; SO_PEERCRED checked both ways; independent per-ledger sequencing (monotonic sequence, fork refusal, chain-extension proofs, bounded tokens, own clock window, ledger registry); offline-only rotation; single instance. The runtime holds public keys only and verifies every line it reads. Local signing remains only as an explicitly classified `local_simulated` authority | `persistence/checkpoint.py`, `persistence/signer_service.py`, `core/paper_config.py`, `runtime/bootstrap.py`, `deploy/` |
| IA-EXT-03 (High) | Dedupe compared ids, not economic terms. Now one terms comparison runs on every path. Contested ids are never booked. Conflict evidence is durable and concluded only on authoritative venue history whose movements reconcile | `execution/order_manager.py`, `persistence/ledger.py`, `runtime/paper.py` |
| IA-EXT-04 (High) | Lease expiry was not enforced on writes or renewals. Now it is enforced inside every ledger write transaction and on renewal; exit code 5 | `persistence/ledger.py`, `execution/fencing.py`, `runtime/` |
| IA-EXT-05 (High) | Activity metadata was not validated. It is now validated against the **requested** window, on both the VOID and the consistency paths | `execution/disposition.py`, `runtime/paper.py` |
| IA-EXT-06 | Cumulative-fill synthesis is removed; snapshot-only executions halt | `execution/order_manager.py` |
| IA-EXT-07 / 09 | There was no single consistency authority. `full_reconciliation` now checks: exact books and locks; open-order set and terms; venue-held stops verified by terms; attributable history; no in-doubt orders; no conflicts. Checkpoint recovery, kill-switch reset and final verification all use it. Stops are never cancelled unless their replacement is admitted, and shutdown converges protection | `runtime/paper.py`, `execution/exchange/base.py`, `execution/simulator.py` |
| IA-EXT-08 | The token is now revalidated at the send boundary | `execution/order_manager.py` |
| IA-EXT-10 | An owner suspended inside a write transaction now gets an explicit refusal | `persistence/ledger.py` |

`git diff --stat 8daa9c4..HEAD` lists the changed files.

### 0.2 Independent review of the remediation

This review does not replace the external audit. A fresh-context internal reviewer, which did not write the code, attacked the remediation in four rounds (numbered 3–6, after the two Phase I-A rounds). Every confirmed finding got a failing reproduction before its fix. The reproductions live in `tests/review3/`. Each test was run against the commit before its fix and confirmed to fail there.

| Round | Code | Result |
|---|---|---|
| 3 | `f137ac9` | 7 confirmed defects, mostly IA-EXT classes surviving on secondary paths (R3-F1..F10). Fixed in `3b93a74` |
| 4 | `3b93a74` | All round-3 probes fixed; 3 Medium and 3 Low introduced by those fixes (R4-N1..N8). Fixed in `057c835` |
| 5 | `057c835` | N1–N6 closed. 1 High introduced by the N2 fix (R5-R1: a refused replacement left no stop; the ordering predates the remediation) and 3 Low. Fixed in `33de6a6` |
| 6 | `33de6a6` | R1–R5 closed. 1 High (R6-S1: shutdown cancelled a pending exit after its stop pass, leaving no stop) and 1 Low/Medium (R6-S2). Fixed in the following commit. **These last fixes have not been re-reviewed** |

Full detail is in `docs/audit/FINDINGS_REGISTRY.md` (IA-EXT, R3, R4 and R5 series). Every item is **FIXED, AWAITING CLOSURE** until the external auditor closes it.

### 0.3 Tests executed (this revision)

| Command | Result |
|---|---|
| `python -m pytest -q -p no:cacheprovider` | **285 passed** (8daa9c4 had 222). 61 are in `tests/review3`. The signer tests start the signer as a separate process under uid 65534 |
| Per-finding regression tests against the pre-fix commit (worktree) | Each failed before its fix and passes after (registry lists them) |
| `VG_CRASH_ITERATIONS=15 VG_CRASH_SEED=7 … test_crash_consistency.py` | passed. 8 of 15 processes killed mid-trading (2 with a working venue stop); all recovered exactly |
| `VG_RESTORE_KILLS=25 VG_CRASH_SEED=5 … test_phase1a_restore_crash.py` | passed. 18 of 25 restores killed mid-restore; final restore consistent |
| `ruff check --select F,E9,B .` vs Rev.2.4 | no new findings |
| `mypy --ignore-missing-imports core execution persistence runtime risk` vs Rev.2.4 | no new errors (28 pre-existing) |

**Test changes that alter earlier expectations, and why:**

* `test_order_manager_writes_ahead_and_resolves_unknown` was rewritten as `…_never_synthesizes_fills`. It encoded the synthesis that IA-EXT-06 removes.
* `test_order_manager_restore_after_restart`, `test_f03_operator_resolution…` and `test_resolve_order_script_applies_audited_decision` were rewritten to the attestation-only contract (IA-EXT-01). The old versions asserted the defect.
* `test_f05_shutdown_drains…` now opens its position with a protection plan, as the runtime does, and additionally asserts the drained position is protected.
* `test_suspended_owner_process_is_fenced_after_takeover` now suspends deterministically between transactions. The mid-transaction case got its own test (IA-EXT-10).
* Harness tests that moved the replay clock by hand now model lease renewal (`Harness.advance`). The two dedicated EXT-04 tests exercise expiry. No assertion was weakened.

### 0.4 Migration

The ledger schema is unchanged (v4). The configuration changes:

* `paper.checkpoint.authority` is now required. Use `service` for deployment, with `signer_socket`, `signer_uid` and `trusted_keys_path`, plus `ledger_id` to pin.
* Use `local_simulated` (with `anchor_log_path` and `signing_key_path`) for SIMULATED or REPLAY runs only. `run_paper` additionally requires `--simulated-checkpoints` with it.

Deploying the signer:

1. Create the `vg-signer` user.
2. Create the key as that user (`scripts.checkpoint_keys init`).
3. Install `deploy/systemd/volatility-ghost-signer.service`.
4. Remove the key from the runtime's reach.

See RUNBOOK section 7.

An existing `local_simulated` anchor history cannot back a service-anchored ledger. That is refused by design. A paper ledger moving to the service starts a fresh ledger, pinned. LiveOrderResult gained optional order-term fields. Venues that do not report stop terms make protection "unproven", which fails closed.

### 0.5 Remaining risks, unverified behaviour, open items

* **Key custody (IA-EXT-02):** the signing key is a 0600 file of the signer user, which is exportable by that account. Non-exportable custody needs an HSM/KMS backend; none exists here. This is an OPEN deployment requirement, along with running the signer on a host separate from the runtime.
* **The signer proves descent, not genuineness.** A client able to write arbitrary ledger records can present a well-formed fabricated chain. A fork from the anchored head, such as a diverged backup, is refused. With HMAC-keyed chains (`--keyed-chains`) only linkage is checked.
* **The signer is lease-unaware (R4-N7).** An owner whose lease expired can still anchor the current head. Accepted pending reviewer decision.
* **A signer outage at startup** keeps the runtime from starting (R3-F10b), which is fail-closed. Venue-held stops remain.
* **Stop replacement on spot (R6-S2 residual):** the venue reserves the base for the working stop, so a replacement can only be placed after the cancel. An unforeseeable dispatch failure in that gap leaves the position without a venue stop until the next pass. It raises a critical alert, and verification reports it. The engine-side stop covers it while the runtime runs.
* **Stop convergence.** While the runtime runs, consistency checks report a trailing stop that lags inside the replace throttle. This is truthful and transient. After a crash, the next start converges it.
* **Fill conflicts** whose booked copy contradicts the venue's record are never concluded by code. They need manual reconciliation under change control.
* The external auditor's own probes were not available to me. The regression tests reproduce the defect classes as described in the audit.
* All earlier remaining risks (section 8) still apply. These include: IR-P1 (late stale cancels, blocking for live venues), no real venue exercised, VG-11 fee booking, and IA-07 (Kraken market data).

### 0.6 Acceptance recommendation

Submit this revision to the external auditor for re-audit of IA-EXT-01..10 and of the R3–R6 series. The round-6 fixes have no internal re-review yet; the auditor should treat them as fresh code. Until the auditor returns GO, Phase I-A remains unmerged and NO-GO for live or venue-integrated use. Rev.2.5 may continue in isolation.

## 1. Authorized scope (original delivery, 8daa9c4)

Phase Plan v3.1, Phase I-A, plus the v3.1 review's mandatory implementation
requirements for I-A:

* **VG-02:** ambiguous-order proof.
* **VG-09:** ledger rollback and truncation.
* **VG-10:** split brain and fencing.
* **VG-16:** checkpoint durability.
* The reviewer's 14-point Phase I-A checklist.

Out of scope:

* Phase II venue adapters (Rev.2.5 Kraken continues on its isolated branch, unmerged).
* VG-11 fee booking (Rev.2.5).
* Every Phase II–VIII requirement.

## 2. What changed

| Area | Change | Main files |
|---|---|---|
| Venue contract | Each venue client declares `VenueCapabilities`: deadline enforcement, audited history, visibility lag, retention, clock skew. `account_activity()` returns paginated trades, balance movements, open orders and balances with a completeness attestation. Order placement carries a venue-enforced `expires_at`. Clients that cannot provide a capability raise `CapabilityUnavailable` instead of ignoring it (Binance and Bybit declare neither). | `execution/exchange/base.py`, `binance.py`, `bybit.py` |
| Independent paper venue | The paper venue keeps its own durable store: balances, orders including terminal history, trades and movements, in a separate SQLite file. It commits before notifying the client, and restores from its own record instead of from the ledger. In-flight requests expire across a venue restart. **Single writer:** each new ledger owner claims the store with its fencing token after the identity check, and every commit re-checks the claim. Venue records carry venue time. Store and ledger are bound to each other; a missing or replaced store refuses startup. Pre-v4 ledgers migrate once, atomically; venue history then starts at the migration time. | `execution/paper_venue_store.py`, `execution/simulator.py` |
| VG-02 disposition | `DispositionResolver` is the single VOID authority (rules listed in its module docstring). The Rev.2.4 balance-only rule is removed, along with the duplicate VOID logic in `OrderReconciliationLoop`, which was dead in production. Executions found in venue history are booked under the venue's trade ids. Evidence (window, deadline, token, digest) is recorded with each VOID. | `execution/disposition.py`, `execution/order_manager.py` |
| Fill recovery | Restore books venue trades the ledger missed in a crash window, once and idempotently. Unattributable venue trades are integrity failures. | `runtime/paper.py` (`recover_venue_fills`) |
| VG-10 fencing | Ownership lease with a strictly increasing fencing token. Every ledger write transaction re-checks the token under the write lock. A process without ownership cannot write while another owner's lease is live. Every venue request is journaled under the token before it is sent (`dispatch_events`). Authorizations carry a deadline inside the lease, and a request older than its budget is abandoned unsent. A takeover waits for the previous lease plus skew, then reconciles every unconcluded request before dispatching. A fenced runtime stops, writes nothing, and exits with code 4 (systemd does not restart it). | `execution/fencing.py`, `persistence/ledger.py`, `execution/order_manager.py`, `runtime/paper.py`, `runtime/bootstrap.py` |
| VG-09/VG-16 checkpoints | Ed25519-signed, hash-linked, append-only external anchor log, one per ledger. Appends are serialized with `flock`, reloaded on change, and reloaded after any failed append. Ledger identity and anchor bookkeeping live in a chained `bindings` table; deleted rows are detected. Every financial event (fill, deposit, VOID, kill switch, liquidation, ownership) is anchored synchronously, plus periodic and shutdown anchors. An anchor outage blocks entries while exits continue; the tail is re-verified and accounting proven before re-anchoring. A torn final line is repaired and the repair recorded. Key rotation is verifiable from root keys only. At startup the runtime refuses: a ledger that does not contain its latest anchor (rollback or truncation), an anchor log older than the ledger remembers, a lost anchor log, or a stale signing key. `Ledger.backup()` is provided. | `persistence/checkpoint.py`, `persistence/ledger.py` |
| Operator tools | `scripts/resolve_order.py` (audited disposition), `scripts/reset_kill_switch.py` (refuses unless the books reconcile; records operator and reason), `scripts/checkpoint_keys.py` (init/rotate). All three acquire ownership, reconcile first, anchor, and hand ownership back without trading. | `scripts/`, `execution/order_manager.py`, `risk/kill_switch.py` |
| Config & deploy | Required `paper.checkpoint` section, rejected inside the ledger's directory. `venue_store_path`; `ops.lease_seconds`, `request_deadline_seconds`, `checkpoint_interval_seconds`. `ambiguous_order_settle_seconds` is rejected as removed. systemd and Docker paths for anchors and a read-only key mount. `cryptography` pinned. | `core/paper_config.py`, `config/settings.yaml`, `deploy/`, `docker-compose.yml`, `requirements.txt` |
| Docs | Recovery runbook; persistent findings registry. | `docs/RUNBOOK_RECOVERY.md`, `docs/audit/FINDINGS_REGISTRY.md` |

55 files changed (+5111 / −542) versus `ebe83e9`; `git diff --stat ebe83e9..HEAD` lists them.

## 3. Defects corrected

Details are in `docs/audit/FINDINGS_REGISTRY.md`.

* **VG-02 (Critical).** The balance-only VOID rule in Rev.2.4 was replaced.
* **IA-01 (High).** Synthesized cumulative fills (`…:cum:<qty>`) would have been double-booked once history recovery booked the venue's real trades. Fixed for the whole class: with audited history, only venue trades are booked, under venue ids.
* **IA-02 (Medium).** A stale signing key after rotation degraded into a silent outage. It now fails startup.
* **IA-03 (High).** `OrderReconciliationLoop` was a duplicate VOID authority; removed.
* **IA-04 (High).** There was no audited operator-resolution path in production; added.
* **IA-05 (High).** The documented kill-switch reset wrote the ledger without ownership. Non-owners are now refused, and an audited tool replaces it.
* **Internal review, round 1: 7 confirmed defects.**
  * IR-C1 (stale engine writing the venue record), IR-C2 (venue evidence rebuilt from the ledger), IR-C3 (anchor log bricked by a failed append or a second writer) and IR-C4 (rollback detection bypassed through unauthenticated `meta`), all High.
  * IR-C5 (time domains), IR-C6 (an acknowledged order could be voided) and IR-C7 (`Fenced` escaping `run`/shutdown), all Medium.
  * All fixed; the reviewer confirmed each fixed as a class.
* **Internal review, round 2: 2 confirmed defects in those fixes.** IR2-N1 (a local refusal reported as split brain) and IR2-N2 (venue store claimed before its identity was checked). Both fixed, with the reviewer's reproductions passing, but not re-reviewed.

## 4. Phase I-A checklist (reviewer's 14 items)

| # | Item | Status | Evidence (SIMULATED) |
|---|---|---|---|
| 1 | Replace Rev.2.4 balance-only VOID rule | Done | `test_phase1a_disposition.py` (12 tests: one per missing-evidence case plus the positive case) |
| 2 | Verify transactional order-intent journal | Done | `dispatch_events` begin/end; `test_inflight_request_of_dead_owner_is_reconciled_on_takeover`, `test_request_not_sent_when_authorization_outlives_its_budget`, SIGKILL suites |
| 3 | Single-writer ownership and dispatch fencing | Done | `test_phase1a_fencing.py`, `test_process_without_ownership_cannot_write_while_runtime_owns_ledger` |
| 4 | Externally anchored ledger checkpoints | Done | `test_every_fill_is_anchored_before_the_runtime_acts`, outage/recovery test |
| 5 | Rollback and tail-truncation detection | Done | backup-restore refusal, truncation, anchor-log rollback/loss, forgery, torn-line tests |
| 6 | Process kills during restoration | Done | `test_phase1a_restore_crash.py` |
| 7 | Delayed fills and delayed fees | Delayed fills: done. Delayed fees: **detected only** (VOID blocked, divergence halts). Booking fee adjustments is VG-11, Rev.2.5. | `test_fill_lost_in_crash_window_is_recovered_on_restart`, `test_executed_but_invisible_order_is_booked_from_history_never_voided`, `test_delayed_fee_adjustment_blocks_void_and_halts` |
| 8 | Incomplete and inconsistent venue histories | Done | incomplete, late-start, foreign trade, term mismatch, foreign open order, unexplained balance tests |
| 9 | Stale workers attempting submission | Done (real processes) | `test_suspended_owner_process_is_fenced_after_takeover` (SIGSTOP past lease, takeover, SIGCONT: the process is refused at its next ledger write and exits 4; no late journal rows, no late venue trades) |
| 10 | Unresolved-order recovery runbook | Done | `docs/RUNBOOK_RECOVERY.md` |
| 11 | Full existing and new regression suites | Done | 207 passed (section 5) |
| 12 | Independent source-code forensic audit | **Open** | Needs your reviewer. Two internal fresh-context review rounds were run (section 7); they do not replace the independent audit. |
| 13 | SHA-256 evidence manifest | Done | `EVIDENCE_MANIFEST.sha256` in the package |
| 14 | Independent GO/NO-GO | **Open** | Reviewer |

## 5. Tests executed and results

The environment was Linux, Python 3.13.18, in the repository root.

| Command | Result |
|---|---|
| `python -m pytest -q -p no:cacheprovider` | **222 passed** (Rev.2.4 had 167). Includes the reviewer's 13 reproductions under `tests/review` and `tests/review2` |
| `VG_CRASH_ITERATIONS=15 VG_CRASH_SEED=7 python -m pytest -q -s tests/integration/test_crash_consistency.py` | passed. 8 of 15 processes killed mid-trading (70–250 fills, 4 with a working venue stop), 7 killed before the ledger existed; all killed ledgers recovered exactly |
| `VG_RESTORE_KILLS=25 VG_CRASH_SEED=5 python -m pytest -q -s tests/integration/test_phase1a_restore_crash.py` | passed. 19 of 25 restore processes killed inside `restore()`; the final restore reconciled `matched`, no open dispatches, chain and anchors verify, tokens strictly increasing |
| `ruff check --select F,E9,B .` compared with Rev.2.4 | no new findings (26 pre-existing, IA-10) |
| `mypy --ignore-missing-imports --explicit-package-bases execution persistence runtime core` + new scripts | no new errors (28 pre-existing, IA-10) |

### Test changes from the baseline, and why

| Change | Reason |
|---|---|
| Removed `test_reconciliation_loop_never_infers_rejection_from_absence` and `test_loop_voids_only_on_consecutive_proofs` | They tested `OrderReconciliationLoop`, removed as a duplicate authority (IA-03). The behaviour they protected (absence never concludes; no VOID without evidence) is covered against the single authority in `test_phase1a_disposition.py` and `test_order_manager_never_infers_rejection_from_absence`. |
| F-03 tests rewritten | Same requirement, now against `OrderManager` (tracking, then operator resolution) |
| `test_n02_unknown_exit_never_reaching_venue_is_resolved` | Now asserts the VG-02 rule (finality, then venue-history proof, with evidence recorded) instead of the removed balance-only rule |
| `test_restore_order_closed_at_venue_but_not_yet_in_ledger` | The venue now keeps terminal history, so restore applies the venue's answer. The acknowledged-but-unknown case got its own test, which asserts containment and escalation and that nothing is concluded. |
| `test_order_manager_restore_after_restart` | `mark_abandoned` (abandon on restart) was removed; the test now asserts open-until-resolved plus audited operator resolution |
| `test_restore_from_ledger_recomputes_exact_reservation` | Replaced by a venue-store round trip, an in-flight-expiry test and the migration reservation test |
| Restart helpers (`_restart`, crash-test restore) | A crash restart now happens after the dead owner's lease expires, as VG-10 requires |
| `test_filled_but_invisible_order_is_never_voided` | The balance-proof call became a resolver call; the test also asserts the independent venue record shows the execution |
| Fixtures (`write_config`, `Harness`) | They supply the now-required checkpoint configuration |
| Ledger schema assertion | v4 |
| F-03 stuck-venue test | Restored to UNKNOWN (timeout) answers, now asserting escalation past the deadline. The reviewer had flagged the earlier ACCEPTED version as weaker |
| `test_request_not_sent_when_authorization_outlives_its_budget` | Expects `DispatchRefused` instead of `Fenced`: the earlier expectation encoded defect IR2-N1 |
| Reviewer reproductions (`tests/review`, `tests/review2`) | Added. Three were adjusted after the fix (R1 test 2, R3 rollback via meta, R6), each with an "Adjusted after the fix" note. The reviewer judged all three fair and stronger than the originals |

No assertion was weakened to make the suite pass.

## 6. Migration and rollback

**Upgrade** (with the runtime stopped):

1. Take a backup of the ledger with `Ledger.backup()` and keep it. Rev.2.4 code refuses a v4 ledger.
2. Create the checkpoint keys:
   `python -m scripts.checkpoint_keys init --key /etc/volatility-ghost/checkpoint/signing.pem --trust /etc/volatility-ghost/checkpoint/trusted.json`.
   Put the anchor log on separate storage.
3. Remove `paper.ops.ambiguous_order_settle_seconds` from the config and add the `paper.checkpoint` section (see `config/settings.yaml`).
4. Start the runtime. On first start:
   * The ledger migrates to v4 in place.
   * The paper venue store is created from the ledger once (marked `migrated-from-ledger`).
   * Legacy `sim_orders` rows are cleared (chained).
   * The first anchor is written.

Orders created before the upgrade have no journaled deadline. If they are ever ambiguous they stay contained until an operator resolves them (`no journaled request deadline`).

Ledgers created by intermediate, unreleased Phase I-A commits (before `a00cb8c`) are **not supported**: they keep their identity in `meta` and are refused with `ledger has no identity binding`. Only Rev.2.4 (v3) and older ledgers migrate (IR2-N3).

**Rollback.** Stop the runtime, restore the pre-upgrade backup and run Rev.2.4. Anything traded after the upgrade is not in that backup, so a rollback means reconciling against the venue.

## 7. Internal adversarial review (two rounds)

A separate reviewer with no prior context examined the diff against VG-02, VG-09, VG-10, VG-16 and AGENTS.md. Every confirmed finding came with a failing reproduction; those tests now live in `tests/review` and `tests/review2`.

| Round | Code reviewed | Result |
|---|---|---|
| 1 | `9264e2f` | **NO-GO.** 7 confirmed (4 High: IR-C1 to C4; 3 Medium: IR-C5 to C7), 5 plausible (IR-P1 to P5) |
| 2 | `a00cb8c` | All 7 fixed as a class; 3 adjusted tests fair. **NO-GO** pending 2 new defects (IR2-N1, IR2-N2) and IR2-N3 disclosure |
| Fixes | `0446506` | IR2-N1, IR2-N2, IR2-Q1 and IR2-Q2 fixed; their reproductions pass. **Not yet re-reviewed** |

Full detail and dispositions are in `docs/audit/FINDINGS_REGISTRY.md` (IA, IR and IR2 series).

## 8. Remaining risks and unverified behaviour

* **No real venue has been exercised.** Every guarantee depends on the venue honouring its capability declaration (request deadlines, history completeness, visibility lag, skew). These must be verified per venue in Phase I-B before an adapter's evidence counts. Binance and Bybit declare these capabilities absent and cannot be used for execution.
* **IR-P1 / IA-06: late stale cancels. Accepted for the paper venue only; blocking for any live venue.** A previous owner's cancel cannot be bounded, because venues have no cancel deadline. On the paper venue cancels are in-process and cannot arrive late. Before any live venue is enabled, Phase I-B must treat a previous owner's cancels as possibly in flight until a venue-specific bound, and re-verify protective orders after it.
* **IR-P2.** Takeover allows dispatch while dispatches of contained UNKNOWN orders remain open. Their venue deadlines have passed (`ready_at`), so they can no longer act; the orders stay open and contained.
* **IR-P4, residual.** Simulator balances change in memory before the durable commit. A commit I/O failure halts processing, and a restart reloads the venue's store.
* **IR2-Q4.** The anchor log requires a local or lock-correct filesystem (`flock`).
* **IA-08.** Separating the key and the anchor log from the ledger host is a deployment obligation that has not been demonstrated here. In paper tests they share a host.
* **Fee adjustments (VG-11)** are detected but not booked; booking is Rev.2.5.
* **Clock domains.** Lease and deadline logic uses the runtime clock: wall clock live, event time in replay. Live correctness assumes the venue clock is within `max_clock_skew_seconds`; the paper venue shares the runtime clock.
* **IA-07.** Paper market data still comes from Binance/Bybit public feeds, which are unavailable in WA. Kraken data arrives in Rev.2.5.
* The restore-kill test aims at a ~70 ms restore window measured on a small ledger. Larger ledgers make restore longer, not less safe.

## 9. Acceptance recommendation

Phase I-A is complete in code with SIMULATED evidence. Checklist items 12 (independent forensic audit) and 14 (GO/NO-GO) remain. **Do not merge into the accepted production line, and do not merge Rev.2.5, until the independent audit returns GO.**
