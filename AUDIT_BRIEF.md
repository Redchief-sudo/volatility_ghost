# Audit brief: Volatility Ghost Rev.2.4

For the independent reviewer. Each claim below names the test that is meant to prove
it, so the claim can be checked or broken directly.

```bash
pip install -r requirements-dev.txt && python3 -m pytest -q     # expect 167 passed (crash test ~20s; VG_CRASH_ITERATIONS=25 for a stress run)
git log --oneline                                               # one commit per change set
```

## Claims under review

### A. Prior findings F-01..F-05 (Rev.2.1) remain fixed
`tests/unit/test_rev21_fault_injection.py`, `tests/integration/test_fault_injection_runtime.py`

### B. Accounting integrity
| Claim | Test |
|---|---|
| A venue fill is never lost or double-counted, including across persistence failure, retry and venue polls | `test_f01_*`, `test_persistence_failure_mid_run_halts_recovers_and_verifies` |
| Ledger rebuild == in-memory portfolio == venue balances, checked at every shutdown | `verify_accounting` in `runtime/paper.py`; asserted in integration tests via `shutdown.verification.ok` |
| Fill IDs are unique across restarts | `test_restart_mid_position_restores_and_protects` |

### C. Tamper evidence
| Claim | Test |
|---|---|
| Out-of-band edit, insert or delete of any covered row is detected | `test_out_of_band_edits_are_detected` (10 cases) |
| A recomputed SHA-256 forgery is detected in HMAC mode | `test_recomputed_chain_is_caught_by_hmac_key` |
| Tail truncation is detected against a logged head anchor | `test_truncation_detected_only_with_external_anchor` |
| A v1 ledger migrates and verifies; newer schema and mismatched key mode are refused | `test_v1_ledger_migrates_in_place_and_verifies`, `test_newer_schema_refused`, `test_chain_mode_mismatch_refuses_to_open` |

### D. Venue protective stops
| Claim | Test |
|---|---|
| Every position gets one venue stop for its full sellable quantity, with base reserved | `test_entry_fill_arms_venue_stop_for_full_position` |
| The stop executes with the engine inactive (process death) | `test_venue_stop_protects_without_the_engine` |
| No double sell: TP cancels the stop before exiting, and the stop isn't re-armed under a working exit | `test_take_profit_cancels_stop_before_exit_no_double_sell` |
| Gap through a stop-limit escalates to an engine exit after the configured window | `test_gap_through_stop_limit_escalates_to_engine_exit` |
| Partial exit leaves the remainder protected | `test_partial_exit_rearms_stop_for_remainder` |
| A blocked liquidation keeps the venue stop in place | `test_blocked_liquidation_keeps_venue_stop_in_place` |
| Trailing replacement is rate-limited; restart re-arms stops | `test_trailing_stop_replacement_is_rate_limited`, `test_restart_rearms_venue_stop` |
| Simulator stop semantics: last-price trigger, latency, gap leaves the limit resting, stop-market walks the book, validation | `tests/unit/test_simulator.py` (stop section) |

### E. Rev.2.2 audit findings N-01..N-05
| Claim | Test |
|---|---|
| Liquidation obligations survive a crash and resume | `test_n01_liquidation_obligation_survives_crash` |
| Failed or ambiguous exits never leave the position without a venue stop; never-arrived orders resolve | `test_n02_*` |
| Event-processing failures fail closed and fail final verification | `test_n03_*` |
| Paper venue orders (incl. stops, partial fills) survive restart with exact reservations | `test_n04_paper_venue_orders_survive_restart`, `test_restore_from_ledger_recomputes_exact_reservation`, `test_restore_order_closed_at_venue_but_not_yet_in_ledger` |
| SIGKILL at random points always leaves a verifiable, restorable, reconciling ledger | `test_sigkill_at_random_points_leaves_recoverable_ledger` |
| Exchange conformance | `scripts/venue_conformance.py` **must be run on testnet** (N-05); attach both JSON reports to the review |

### F. R23-01: ambiguous (not found) orders
| Claim | Test |
|---|---|
| "Not found" never concludes an order, in either reconciler | `test_reconciliation_loop_never_infers_rejection_from_absence`, `test_order_manager_never_infers_rejection_from_absence` |
| An order that executed but is invisible is never voided; the mismatch halts trading and escalates | `test_filled_but_invisible_order_is_never_voided` |
| VOID requires settle time + 2 consecutive exact balance proofs | `test_n02_unknown_exit_never_reaching_venue_is_resolved`, `test_loop_voids_only_on_consecutive_proofs` |
| Bybit spot fees parsed from `cumFeeDetail` | `test_bybit_spot_fee_from_cum_fee_detail` |

Policy details: `REV2_4_CHANGES.md`. Please challenge the balance proof specifically. Is there any way an ambiguous order could have an effect that keeps both totals and locked amounts exactly equal to the ledger and the known reservations?

## Suggested adversarial checks (not yet covered by tests)
1. ~~Random `kill -9`~~ Now automated (see E). Extend it with kills *during restore* (a crash inside the restart path).
2. Run concurrent fill and cancel races on the stop against the live clients on the venue testnets. These can only be done outside this environment.
3. Review the canonical serialization in `persistence/ledger.py` (`_canonical`, `_row_payload`) for ambiguity that could let two different rows share a digest.
4. Confirm the Bybit `tpslOrder` status names when it triggers, on the testnet.

## Out of scope for this revision
Live order submission (still disabled), strategy edge, and the Phase 2 intelligence work.
