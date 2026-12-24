# Rev.2.1: response to the Rev.2 forensic audit

Every finding was first reproduced by a failing fault-injection test against
unmodified Rev.2 code (7/7 failed), then fixed. Suite: **115 passed** (was 102).

| Finding | Verdict | Fix | Tests |
|---|---|---|---|
| **F-01** Simulator fills can go unrecorded | Confirmed | `OrderManager` fails closed. An unbookable fill (persistence error, unknown order, ID collision, inconsistent with order) is held in `pending_fills`, never dropped. In-memory order state is rolled back to match the ledger, an integrity failure halts trading, and `retry_pending_fills` books it later. | `test_f01_*`, `test_persistence_failure_mid_run_halts_recovers_and_verifies` |
| **F-01b** *(new, found while fixing F-01)* A held fill plus a venue status poll synthesized a replacement delta fill, so a retry would have **double-counted** | Confirmed | Delta-fill synthesis is deferred while the order has held fills | `test_f01_held_fill_is_not_double_counted_by_venue_state_polls` |
| **F-02** Listener exception after commit leaves state partial | Confirmed | Each listener is isolated. A failure raises an integrity failure, and the runtime rebuilds the portfolio and protections deterministically from the ledger | `test_f02_*`, `test_listener_failure_triggers_deterministic_rebuild` |
| **F-03** Unresolved orders dropped from reconciliation | Confirmed (the class was not used by the paper runtime, but it was defective) | Non-terminal orders are never dropped. Escalated orders go to an `unresolved` exception queue and are polled at reduced cadence. They leave only on a venue-confirmed terminal state or `resolve_manually(...)`. The runtime also re-queries open orders every reconcile cycle and alerts on orders open more than 5 minutes | `test_f03_*` |
| **F-04** Risk controls can block emergency exits | Confirmed in part | Exits are exempt from the order-rate throttle and the open-order cap. A flatten is now a tracked liquidation obligation: retried on every event and timer, escalated with a critical alert after 30s blocked, cleared only when flat, with residual dust reported. Market-data, lot/tick and min-notional checks are **kept on purpose** (see note) | `test_f04_*`, `test_blocked_liquidation_is_retried_escalated_and_completed` |
| **F-05** Shutdown doesn't drain queued events | Confirmed, and worse than reported: the feed was cancelled *after* shutdown | Shutdown barrier: stop the feed, drain the queue (bounded, with discards counted explicitly), cancel, book held fills, reconcile, then a three-way verification (ledger rebuild = in-memory = venue). `run_paper` exits with code 3 if verification fails | `test_f05_*`, `test_shutdown_discards_only_beyond_budget_and_reports_it` |
| *(new)* Simulator activated latency-elapsed orders only on a book update | Confirmed | Activation is also time-driven from trade events | `test_latency_elapsed_order_activates_on_trade_without_new_book` |

## Two deliberate deviations from the audit's suggested corrections
- **F-01: "a rejected persistence must prevent the fill from being committed to simulator balances."** Not done, deliberately. A venue fill is a fact. A real exchange cannot un-fill an order because our database failed, and the simulator models that exchange. Rolling the simulated venue back would make paper mode behave in a way live mode never can. The invariant enforced instead is that the fill is never lost or double-counted, trading halts while the books disagree, and the fill is booked on retry.
- **F-04: market-data checks on exits are kept.** Pricing an exit off a stale or unsynchronized book is unsafe, and lot/min-notional orders are rejected by the venue regardless. What changed is that a blocked exit can no longer fail silently: it's retried until it succeeds and escalated if it doesn't.

## Integrity-failure behaviour (operator view)
1. The kill switch latches with reason `ledger integrity failure: <kind>`, a critical alert fires, and working entry orders are cancelled.
2. Each timer tick retries held fills, rebuilds accounting from the ledger, and reconciles against the venue.
3. Once consistent, a `ledger integrity recovered` alert fires and positions are flattened if `flatten_on_kill` is set. The kill switch **stays latched** until an operator resets it.
4. `/state` exposes `integrity`, `liquidations` and `dust`.
