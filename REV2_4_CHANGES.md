# Rev.2.4: response to finding R23-01 (missing-order inference)

Suite: **167 passed** (Rev.2.3: 162). Clean venv and repeat runs are stable; a SIGKILL crash stress run of 15 kills (seed 7) is green.

## Verdict: confirmed, and broader than reported
The reported site (`execution/reconciliation.py`) concluded REJECTED after 5 "not found" polls.
**The same unsafe inference existed in `OrderManager.reconcile_open_orders`** (added in Rev.2.3, 3 polls).
Unlike the standalone loop, that one is on the runtime path. Both were reproduced by failing tests first
(`tests/integration/test_r23_01_ambiguous_orders.py`).

Venue documentation confirms that absence is not proof on either supported exchange:
- **Binance:** the order-query and all-orders docs don't say what happens to canceled or expired no-fill orders, or whether they become unqueryable over time.
- **Bybit:** cancelled, rejected and deactivated spot orders are only queryable for 24 hours, and returned data may lag because creation and cancellation are asynchronous.

## New policy
A venue response that **returns the order** is the only thing that changes its state.
"Not found" never does. An order the venue cannot find is handled as follows:

| Prior state | Outcome |
|---|---|
| Acknowledged (ACCEPTED/PARTIALLY_FILLED) | Left exactly as last confirmed, flagged **unresolved**, critical alert, operator review. Nothing inferred. |
| Never acknowledged (UNKNOWN/PENDING) | Stays UNKNOWN. It may become **VOID** only when, at least `ambiguous_order_settle_seconds` (default 30) after submission and on **2 consecutive** polls, exact balance reconciliation proves it **neither filled nor is working**. Otherwise: unresolved, alert, operator. |

**VOID** is a new terminal status. It deliberately does *not* claim the venue never received the order, only that the order has no effect.

**The proof** (`PaperTradingRuntime._no_effect_evidence`), per asset and exact:
- venue total (free + locked) == ledger total, so nothing filled that isn't booked;
- venue locked == reservations of orders *known* to be working, computed from order terms and booked fills (`execution/reservations.py`), so nothing else is resting.

Any mismatch withholds the proof, including activity outside this system or held fills. If an "invisible" order actually executed, the proof can't succeed. The same mismatch then trips ledger/venue reconciliation and halts trading (`test_filled_but_invisible_order_is_never_voided`).

**Containment while unresolved:**
- An open ambiguous order blocks new entries on its symbol.
- UNKNOWN exits no longer block exit retries or stop re-arming. On spot the venue reserves base for any live order, so a retry or stop against a working "unknown" exit is rejected for insufficient balance. It can never oversell.

The standalone `OrderReconciliationLoop` follows the same rule. It has no balance access of its own, so it auto-closes only if given a `no_effect_evidence` callback; otherwise it never does.

## Also fixed (found while verifying R23-01 against venue docs)
- **Bybit spot fees:** Bybit's docs mark `cumExecFee` deprecated for spot in favour of `cumFeeDetail`. The client now parses `cumFeeDetail` (coin → amount), including the fee asset; multi-coin fees are flagged MIXED, never silently summed.
- `get_balance_detail()` (free and locked per asset) added to the venue interface, Binance, Bybit and the simulator.

## Conformance harness additions (N-05, still yours to run on testnet)
- The stop reservation check is now venue-neutral (Bybit included).
- New informational check: whether a just-cancelled zero-fill order is still findable. This gathers evidence about venue behaviour; the policy above holds regardless of the result.
