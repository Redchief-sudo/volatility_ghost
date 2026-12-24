# Rev.2.3: response to the Rev.2.2 forensic audit

Suite: **162 passed** (Rev.2.2: 147), stable in a clean venv and on repeat runs.
Every finding was first reproduced by a test that **failed on unmodified Rev.2.2**
(`tests/integration/test_rev23_findings.py`: 5 of 6 failed).

| Finding | Verdict | Fix |
|---|---|---|
| **N-01** Liquidations lost on crash | Confirmed | New `liquidations` ledger table (hash-chained). An obligation is written **before** acting, updated on escalation, and removed only when flat. `restore()` resumes it. |
| **N-02** Stop gap during exit submission | Confirmed in part | A *definitive* failure (REJECTED) already re-armed the stop in Rev.2.2, via a terminal state re-queuing the stop; the reproduction for that case passed. The *ambiguous* case (exit left UNKNOWN) did leave the position bare and is fixed: an UNKNOWN exit no longer suspends stop re-arming. This is safe on spot because the venue reserves base for a live order, so if the exit is really working the venue rejects the stop for insufficient balance (no oversell is possible) and the runtime retries. UNKNOWN orders the venue reports as not found on 3 consecutive polls are concluded REJECTED. |
| **N-03** Drain failures pass verification | Confirmed | Any event-processing failure, in the run loop or the drain, latches the kill switch (`event processing failure: …`), alerts, and cancels entries. The drain report counts `failed_events`, and final verification **fails** if any event failed processing during the session. |
| **N-04** Paper venue not durable | Confirmed (limitation removed) | Venue-side order state is persisted in `sim_orders` (hash-chained). Restore rebuilds working orders: fills and quantities come from the ledger (authoritative), and reservations are **recomputed exactly** from order terms and booked fills. Venue stops now stay working across shutdown and restart, as on a real exchange. In-flight IOC/market orders at crash time are expired. |
| **N-05** Exchange behaviour unverified | Cannot be closed from this environment (exchange access is blocked) | `scripts/venue_conformance.py` runs the real clients against the Binance/Bybit **testnets**. It covers market fill and price/fee parsing, stop-limit acceptance and reservation, cancel, resting limit, unfillable IOC, unknown-order mapping, invalid-order rejection and flatten. It records raw venue status strings next to our mapping and exits 1 on any failure. Its offline helpers are unit-tested; the harness itself still has to be run by you. |

## Crash consistency (the "crash durability still needs validation" note on F-01)
`tests/integration/test_crash_consistency.py` runs a long replay in a real subprocess and
`SIGKILL`s it at random points, with no graceful shutdown. Every surviving ledger must verify its
audit chain, pass the soak invariants, and restore into a fresh runtime whose venue
reconciles exactly. In a stress run of 25 kills (`VG_CRASH_ITERATIONS=25 VG_CRASH_SEED=99`), 24 died mid-trading at
0–333 fills, several with a working venue stop, and all recovered exactly.

**It found a real defect.** If the venue closed an order and the crash landed before the ledger recorded the
closure, restore misclassified the order as "never reached venue" (an illegal ACCEPTED→REJECTED
transition). It is now classified as closed at the venue with its booked fills standing, and covered by a
deterministic regression test.

## On the two items assessed as "not completely" fixed
- **F-04 (emergency exits).** Exits are never throttled or capped. The remaining checks on exits are market-data freshness, lot/tick and min-notional. Those stay deliberately: a venue rejects lot/notional violations anyway, and pricing an exit from a stale book is unsafe. A blocked exit is now durable (N-01), keeps the venue stop in place, retries on every update and escalates. We consider this the correct end state; it is open for the reviewer to dispute.
- **F-05 (shutdown exceptions).** This is closed by N-03: an exception is no longer just logged, it fails closed and fails verification.

## Schema
The ledger is now v3, adding `liquidations` and `sim_orders`. v1 and v2 ledgers migrate in place, and newer schemas are refused.
