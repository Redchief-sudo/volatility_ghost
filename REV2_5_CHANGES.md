# Rev.2.5.x — Kraken Spot venue (isolated development)

**Version: Rev.2.5.7** (from the `VERSION` file; every package states it).

| Version | Revision | What |
|---|---|---|
| Rev.2.5 | `26fe4e3` | Kraken adapter as first delivered; externally audited — NO-GO (K25-01..15) |
| Rev.2.5.1 | `68a289f` (tag `rev-2.5.1`) | K25 remediation, rounds 1–4 (sections 8–11); externally audited — NO-GO (K251-01..10) |
| Rev.2.5.2 | `907f361` (tag `rev-2.5.2`) | Unified execution-authority boundary; K251 remediation (section 12); externally audited — NO-GO (K252-EXT-01..08) |
| Rev.2.5.3 | `896fb97` (tag `rev-2.5.3`) | Execution-outcome, inventory-obligation and run-completion authority; K252-EXT remediation (section 13); probe rerun provisionally accepted, source review pending |
| Rev.2.5.4 | `e3d8407` (tag `rev-2.5.4`) | Auditor probes as permanent regressions (section 14); production source identical to Rev.2.5.3; forensic evidence accepted, production source HOLD (R254-01/02) |
| Rev.2.5.5 | `4d18813` (tag `rev-2.5.5`) | Completion judged on one complete, current body of evidence; R254-01/02 remediation (section 15); externally audited — production NO-GO (R255-01..03) |
| Rev.2.5.6 | `db6ff8a` (tag `rev-2.5.6`) | Confirmed account snapshot, typed venue identities, atomic conflict conclusion; R255-01..03 remediation (section 16); externally audited — corrections accepted for the inspected scope, approval HOLD (R256-01, fencing test) |
| Rev.2.5.7 | branch tip at packaging (see the package manifest) | One rule for repeated venue records on every path; R256-01 verified not reachable, R256-02 corrected (section 17); not yet audited |

**Git history.** The build workspace was replaced after Rev.2.5.5. The repository was rebuilt from the delivered
Rev.2.5.5 package (SHA-256 `f805ccde…0dfae`, the audited one; every manifest entry verified): its first commit is that
package, unchanged. Commit ids up to `4d18813` refer to the earlier repository and exist only in the delivered packages.

Every set of edits delivered after a package bumps the version (Rev.2.5.2, Rev.2.5.3, …); the delivered revision is
tagged `rev-<version>` in git.

**Status:** isolated development on branch `rev-2.5`, built on Phase I-A package revision `16464b1`.
Nothing is merged into `phase-1a`. The second external audit's decision applies: Rev.2.5 isolated development **GO**,
Rev.2.5 production integration **NO-GO**, live trading **NO-GO**. Rev.2.5 is not proposed for integration until
Phase I-A passes its re-audit.

**Evidence class of everything in this revision: SIMULATED.** The build workspace cannot reach `api.kraken.com`
or `ws.kraken.com`. Every Kraken behaviour was implemented from docs.kraken.com (checked 2026-11-24) and exercised
against a protocol-level fake venue (`tests/fixtures/fake_kraken.py`) and documented known-answer vectors. No
claim here is SANDBOX, PRODUCTION_READ_ONLY or LIVE evidence. Kraken has no spot sandbox; those classes come only
from the operator running `scripts/kraken_conformance.py` (section 5).

## 1. What was built

| Area | Module | Summary |
|---|---|---|
| Market data | `data/feeds/live/kraken.py` | WS v2 book: snapshot/update, depth truncation, CRC32 checksum over exact decimal text, resubscribe on mismatch or malformed message; trades; REST OHLC closed bars (open candle dropped); closed-bar poller that retries until the just-closed bar is published |
| Execution | `execution/exchange/kraken.py` | `KrakenSpotClient` on the full Phase I-A venue contract (orders, cancel, lookup, balances, `account_activity`, capabilities) |
| Rules | `execution/venue_rules.py` | AssetPairs → rules keyed by canonical symbol (`XBT/USD` → `BTCUSD`); only `online` pairs |
| Runtime | `runtime/bootstrap.py`, `core/paper_config.py`, `data/feeds/live/rest_backfill.py` | `paper.venue: kraken` (market data only; paper execution stays on the simulated venue); Kraken intervals only; AssetPairs required at start |
| Accounting | `execution/order_state.py`, `portfolio/accounting.py`, `execution/reservations.py`, `execution/disposition.py`, `persistence/ledger.py` | venue-reported fill cost (`Fill.cost`, `VenueTrade.cost`, `notional`), ledger schema v5 |
| Conformance | `scripts/kraken_conformance.py` | operator tool: PRODUCTION_READ_ONLY and LIVE_CONFORMANCE runs with a JSON report |

## 2. Changes to Phase I-A core (disclosed)

Kraken rounds a trade's `cost` to the pair's `cost_decimals` and balances move by that rounded amount. Computing
quote movement as `quantity × price` would create false reconciliation breaks. Therefore:

* `Fill.cost: Decimal | None` (validated positive) and `Fill.notional` (= `cost` when present, else `quantity × price`);
  `terms()` / `differences()` include `notional`, so a differing venue cost is a fill conflict, never silently equal.
* `Portfolio.apply_fill`, reservation spend and disposition legs use `notional`.
* Ledger schema **v5**: `fills.cost TEXT`; migration v4→v5 adds the column and a chain record. `_row_payload` omits an
  optional column when it is NULL, so every pre-v5 row hashes exactly as before; setting a cost on an old row, or
  editing one, is detected (`tests/unit/test_ledger_audit_chain.py`).

For venues that report no cost (simulated, Binance, Bybit) behaviour is unchanged: `cost` is `None` and
`notional == quantity × price`.

## 3. Kraken client — behaviour and source

| Concern | Behaviour | Source / status |
|---|---|---|
| Signing | `HMAC-SHA512(b64decode(secret), path + SHA256(nonce+postdata))` | Kraken worked example reproduced exactly (test) |
| Nonce | microseconds, strictly increasing, private calls serialized | docs: must increase per key |
| Deadline | the fenced dispatch `expires_at` is sent as RFC3339 `deadline`; outside now+2 s..now+60 s (after skew margin) refused locally, not sent | docs |
| Client id | `cl_ord_id` = UUIDv5 of our id; only ids registered by the runtime are attributed back | docs (UUID or ≤18 chars) |
| Fees | `oflags=fciq` on every order → fee in quote | docs |
| Ambiguity | transport error, HTTP 5xx, non-JSON body, `EService:Unavailable/Busy`, `EGeneral:Internal error`, `EService:Deadline elapsed` → UNKNOWN, resolved by lookup, never resubmitted | docs: "the order may have been placed despite the timeout" |
| Status map | pending/open → ACCEPTED or PARTIALLY_FILLED; closed full → FILLED; closed partial → EXPIRED; canceled → CANCELED; expired → EXPIRED | docs (statuses); partial-close meaning **I-B** |
| Evidence | OpenOrders snapshot first, then ClosedOrders(closetime=close) up to after it, cursor-paginated TradesHistory and Ledgers (integer bounds), BalanceEx; trades whose order is outside the window resolved with QueryOrders; fee asset from Ledgers | docs; any page error, repeated cursor, page limit, count > records without cursor, or malformed record → `complete=False` |
| Balances | `available = balance − hold_trade`; `.F/.S/.M/.B/.T` sub-balances ignored | docs |

## 4. Open items for Phase I-B (to be closed by the conformance run, not by assertion)

1. WS v2 accepts the canonical symbol (`BTC/USD`) for legacy-coded assets.
2. Kraken's status (and `reason`) for an unfilled IOC; the fake models `canceled`.
3. Meaning of `closed` with `vol_exec < vol` (mapped to EXPIRED: remainder not executed).
4. History visibility delay (default 10 s, ASSUMED) and retention (unset).
5. Cost rounding mode (fake: half-even) — only the venue's reported cost is used, so this affects the fake only.
6. Error wording for an unknown order and a duplicate `cl_ord_id` (not documented; the client never branches on it).
7. Cursor protocol on each history endpoint (guarded: a `count` larger than the records returned without a cursor is incompleteness).
8. OHLC commit lag after a bar's end (poller retries every 2 s; measured by `--measure-ohlc-lag`).

## 5. Operator conformance run

**Do not run either command until the auditor has accepted the K25 remediation** (the external audit's decision on
this harness was NO-GO pending remediation). When authorised, on a machine that can reach Kraken, with a dedicated
Kraken account and a key that has **query and trade permissions only** (no withdrawal):

```
export KRAKEN_API_KEY=... KRAKEN_API_SECRET=...
python3 -m scripts.kraken_conformance --symbol BTCUSD --measure-ohlc-lag --report kraken_read_only.json
# real funds, only if separately authorised; every limit is mandatory:
python3 -m scripts.kraken_conformance --symbol BTCUSD --live --confirm-live --max-order-notional 15 \
    --max-session-notional 60 --max-orders 6 --max-loss 2 --max-slippage 0.005 --rate-tier starter --report kraken_live.json
```

The tool only talks to Kraken's production endpoints (or, with `--simulated`, to a loopback fake venue using the
separate `KRAKEN_SIM_API_*` credentials, producing SIMULATED evidence). The live phase is entered only if every
preflight check passed. Reports carry provenance and go to the reviewer unedited. A LIVE_CONFORMANCE report enables
Kraken VOID authority only after the reviewer accepts it and its path and SHA-256 are pinned in `KrakenSettings`.

## 6. Verification (this workspace, SIMULATED)

* Full suite: 595 passed in Rev.2.5.2 (584 after K25 round 4, 573 after round 3, 547 after round 2, 506 after round 1, 425 before the K25 remediation, 353 at the start of Rev.2.5).
* New tests: `tests/unit/test_kraken_market_data.py` (12), `test_kraken_execution.py` (31), `test_kraken_conformance_harness.py` (4),
  `test_venue_cost_accounting.py` (3), ledger v5 migration/tamper (3), `tests/integration/test_live_path_fake_kraken.py` (1, end to end).
* ruff (F, E9, B) and mypy: no new findings against the Phase I-A baselines.
* Phase I-A crash-consistency (15 iterations) and restore-crash (25 kills) stress suites pass on this branch.
* Independent review: see section 7.

## 6a. Second-audit independent probes

The auditor's `vg_phase1a_independent_probes.py` (received 2026-11-28) was run unmodified against Phase I-A revision
`16464b1` and against this branch; the outputs are identical (ids aside). Every probe fails closed: a venue-claimed VOID
is refused as an integrity failure (P1); duplicate (P2) and contradictory (P3) open-order evidence fails reconciliation;
a rejected stop replacement is alerted and not counted as placed (P4); a liquidation with no cover fails reconciliation
and accounting (P5); a lost submit that the venue accepted and cancelled is never VOID and resolves to CANCELED from
venue order history (P6). They are kept as regression tests in `tests/review5/test_auditor_independent_probes.py`.

## 7. Independent review

A fresh-context reviewer (not the author) reviewed `16464b1..05dd2c7` adversarially against the Kraken docs and AGENTS.md,
with probes. Every finding is a defect class; each fix carries a regression test that was confirmed to **fail on the
reviewed code** (the pre-fix client and order manager were swapped back in and the new tests run against them).

| # | Sev. | Finding | Disposition |
|---|---|---|---|
| R1 | High | `account_activity` read ClosedOrders before OpenOrders: an order closed between the reads was in neither list and the answer was still `complete=True` (could authorise VOID) | **Fixed.** OpenOrders is read first; ClosedOrders runs to *after* that snapshot; closed wins over open. `test_order_closed_while_evidence_is_read_is_never_missing` (both race points) |
| R2 | High | After a restart no caller registered ledger ids, so venue answers came back as `kraken:<uuid>` and were dropped by `OrderManager` | **Fixed.** Contract hook `ExchangeClient.register_client_orders` (default no-op); `OrderManager.restore` registers every ledger order, `submit` registers before dispatch; Kraken lookups/cancels register their id. `tests/integration/test_kraken_order_manager_restart.py` drives the client through `OrderManager` across a restart (cancel, fill while down) |
| R3 | High | Live conformance had a single notional cap, uncapped slippage, and no enforced cleanup | **Fixed.** `--live` refuses to start without `--confirm-live`, per-order cap, session cap, max orders and max loss; worst-case notional includes slippage and is re-checked after execution; market orders are settled by polling; cleanup always runs (`finally`), cancels every run order still open or unknown, sells acquired base back, and verifies both. Harness tests cover each refusal, a mid-run budget stop and a failed cancel |
| R4 | Med | Fee asset hard-coded to quote (fciq is a request, AGENTS §5) | **Fixed.** The charged fee asset and amount come from the trade's Ledgers entry; a trade with no ledger entries yet, several fee entries, or a fee without a ledger fee is incomplete. Fake can charge in base; `test_fee_charged_in_base_is_booked_in_base` |
| R5 | Med | Conformance skew check passed when Time failed (offset 0), ignoring 1 s resolution and round trip | **Fixed.** `clock_offset()` raises when time is unavailable and reports uncertainty (500 ms resolution midpoint + half RTT); the check uses worst case |
| R6 | Med | Persistent checksum mismatch → unsubscribe+subscribe on every message | **Fixed.** Book invalidated immediately, unsubscribe immediately, resubscribe after per-symbol exponential backoff (0.5 s .. 60 s, one pending at a time, reset on a verified message, error-level log from the 5th). Tests bound it |
| R7 | Low | Fractional start/end sent to history endpoints documented as integer | **Fixed.** Integer bounds widened outward, records filtered locally; the fake now rejects non-integer bounds |
| R8 | Low | `closed` record without `vol` mapped to FILLED; unknown status still counted as complete | **Fixed.** Missing/invalid `vol`/`vol_exec` → UNKNOWN; any UNKNOWN or untimed order record makes activity incomplete |
| R9 | Low | Backoff checked outside the lock; some rate-limit errors not backed off | **Fixed.** Checked under the lock (a queued request cannot slip out); `EAuth:Rate limit exceeded`, `EAuth:Too many requests`, `EOrder:Domain rate limit exceeded` added. `test_backoff_holds_requests_already_queued` |
| R10 | Low | Declared max deadline 60 s while the client accepts ≤ 58 s | **Fixed** for the maximum: capability now declares 58 s (60 − skew margin), which `OwnershipManager` already validates at start. A configured deadline below 4 s is still refused per order (fails closed, not validated at start) — **open, low**: the contract has no minimum field; to be added with Coinbase/Gemini (Rev.2.6/2.7) when a second venue defines one |
| R11 | Low | Weak tests / lenient fake: synthetic v4 ledger; missing `maker` defaulted to taker; cost 0 raised later | Missing `maker` and non-positive cost/qty/price now make the record unparseable (incomplete). The reviewer re-verified the migration against a real v4 ledger built from `16464b1` (verifies; later `fills.cost` tamper detected); a checked-in real-v4 fixture is **open, low**. FOK: the AddOrder docs list GTC/IOC/GTD/FOK, so it stays |

Areas the reviewer found clean: no uncertain outcome reported as REJECTED; ledger v5 chain (old chains verify, setting
or clearing `cost` detected); `Fill.terms` unchanged for `cost=None` fills (Phase I-A replay unaffected); nonce/signing;
checksum algorithm; OHLC poller ordering/duplicates.

After the fixes: 419 tests pass (425 with the auditor's probes); ruff (F, E9, B) and mypy show no new findings against the Phase I-A baselines.

## 8. External audit of Rev.2.5 (K25-series) — remediation in Rev.2.5.1

The external forensic audit of package `26fe4e3` returned NO-GO with 15 findings (3 critical, 10 high, 2 medium). All
fifteen were remediated in `8e1e69f` and, after an internal review found that round incomplete, again in `013415b`
(section 9) as defect classes; the registry (`docs/audit/FINDINGS_REGISTRY.md`, K25-series)
holds the root cause, remediation and regression tests for each. Status of every one: **FIXED, AWAITING CLOSURE** —
closure is the auditor's.

| ID | Sev. | Remediation (summary) |
|---|---|---|
| K25-01 | Critical | Mandatory preflight gate: no real order unless every preflight check passed; a preflight step that raises is a failed check |
| K25-02 | Critical | One hard budget for every order, cleanup included; cleanup capacity reserved at admission; projected worst-case loss before and running loss after each order; any breach stops the sequence; buys are price-capped IOC limits and cleanup two price-floored IOC sells (no live market order); post-run checks always run |
| K25-03 | High | Strict parsing of balances, order records, trades and ledger entries; malformed → error / UNKNOWN / incomplete, never zero or a guessed value |
| K25-04 | Critical | `VenueCapabilities.finality_evidence`; the resolver refuses VOID without it; Kraken sets it only from a pinned LIVE_CONFORMANCE report that passes `verify_finality_evidence` (class, production endpoints, all checks, provenance, visibility margin, SHA-256) |
| K25-05 | High | No Kraken order is built or sent without a timezone-aware deadline in Kraken's window and the approval of a `dispatch_guard` (runtime: the fenced dispatch journal; conformance tool: its budget) |
| K25-06 | High | Explicit definitive-rejection list; undocumented, contradictory or malformed answers → UNKNOWN; exactly one txid required |
| K25-07 | High | Documented two-phase completeness: `count` from one request without `with_cursor` (Kraken returns 0/null in cursor mode), then cursor pages until no `cursor.next`; exactly `count` records, every counted record present; OpenOrders one unlimited answer |
| K25-08 | High | Production endpoints exactly or loopback with `--simulated`; evidence class from the environment; separate simulated credentials |
| K25-09 | High | Kraken runtime start requires online AssetPairs rules; no configured fallback |
| K25-10 | High | Two-sided residual on the run's own inventory |
| K25-11 | High | Exact per-asset conservation: end = start + ledger movements = start + our trades |
| K25-12 | High | Rebates (negative fees) accepted end to end (`Fill`, `Position`, Kraken parsing) |
| K25-13 | High | Exclusive ownership: no open orders and no recent activity before; no foreign activity during; the run's inventory comes from the venue trade record (fee asset from Ledgers) and only it is sold back |
| K25-14 | Medium | Report provenance: revision, SHA-256 of tool, client modules and config, environment, purpose, host, Python, times |
| K25-15 | Medium | `LiveOrderResult.raw` carries the venue record each mapping was made from |

Phase I-A core touched by this remediation (disclosed): `execution/disposition.py` (finality gate before VOID),
`execution/exchange/base.py` (`finality_evidence`), `execution/simulator.py` (declares SIMULATED finality by
construction), `execution/order_state.py` and `execution/position.py` (finite fees of either sign).
Round 2 adds `KrakenSpotClient(dispatch_guard=...)` and `journal_guard` (Kraken-side; no Phase I-A module changed in round 2).

Found while remediating: when a limit stopped the live sequence, the early return skipped the post-run loss and
reconciliation checks (fixed: they always run). The fake-Kraken end-to-end test was timing-sensitive under CPU load
(the fake's book could quote above bars delivered by a lagging accelerated poller); the fixture now tolerates one bar
of lag and runs at half the speed; it passed 5/5 under full CPU load.

## 9. Rev.2.5.1 — internal review of the K25 remediation (round 2)

A fresh-context reviewer found the first remediation round (`8e1e69f`) incomplete; the most serious point is confirmed
by Kraken's documentation: `count` is 0 (TradesHistory, ClosedOrders) or null (Ledgers) whenever `with_cursor` is
set, so the round-1 completeness rule could never pass a non-empty window on real Kraken — and the fake had hidden it
by returning a real count. All points are registered as K25R-1..11 in `docs/audit/FINDINGS_REGISTRY.md` and fixed in
`013415b` (K25R-10 open, low; K25R-11 an accepted-limitation proposal). The fake venue now mirrors the documented
cursor-mode `count`. Each new rule was mutation-checked: reverting it in a scratch copy makes its tests fail
(completeness count source, two-sided residual, exception isolation, venue-record run book).

## 10. Rev.2.5.1 — internal re-review of round 2 (round 3)

A second fresh-context reviewer confirmed the round-2 completeness rule against Kraken's documentation and found further
defects, registered as K25R3-1..9 and fixed: interrupts (Ctrl-C) could skip cleanup and still write a passing report;
`--max-loss` did not include the exit; the finality-evidence verifier accepted reports that do not establish finality;
contradictory order/trade records; an unfenced, unwired journal guard; Kraken's REST counter (Starter max 15, decay
0.33/s, history calls cost 2) would have been tripped by polling. `--max-loss` now bounds the losses the tool's own
orders realize; inventory it declines to sell at a loss beyond the limit is held, exposed to the market, and reported
for manual action. A sub-minimum remainder (below `ordermin`) can stay after cleanup. Sixteen mutations of the new
rules were each caught by the tests. Full suite: 573 passed; Phase I-A crash and restore stress suites pass.

## 11. Rev.2.5.1 — internal re-review of round 3 (round 4)

A third fresh-context reviewer found one high-severity defect: after a failed cancel the sequence continued and cleanup
sold beneath a still-live stop. Now nothing more is sent, and nothing is sold, while any run order is not confirmed
terminal; that case ends in manual action. Also fixed: the fee rate is checked against the account's TradeVolume fees;
the REST limiter no longer makes orders queue behind history reads (the dispatch guard is evaluated at the final
send boundary); SIGTERM/SIGHUP are handled like Ctrl-C; cleanup sells are capped individually and together; and five
rules that no test exercised now have tests (registry K25R4-1..9). Twelve mutations of the round-4 rules were each
caught. Full suite: 584 passed; Phase I-A crash and restore stress suites pass. **This round has not yet had an
internal re-review.**

Operator note: write conformance reports outside the repository or anywhere convenient — untracked files no longer
mark the source tree dirty. `--max-fee-rate` must be at least the account's current taker and maker fees.

## 12. Rev.2.5.2 — unified execution-authority boundary (K251 remediation)

The external audit of Rev.2.5.1 (NO-GO; 2 critical, 4 high reproduced, 4 high by inspection) asked for one execution
authority rather than ten patches. Rev.2.5.2 builds it on what Phase I-A already provides:

1. **Intent and reservation** (`execution/intent.py`). `OrderManager.submit` journals, write-ahead and under the current
   fencing token, the order's canonical intent (venue, account, symbol, side, type, quantity, limit, trigger, time in
   force, client order id, deadline) and the risk reservation it was admitted against.
2. **Authority at the send boundary** (`JournalAuthority`, bound by `OrderManager`). The Kraken adapter rebuilds the
   intent from the exact body it is about to sign and, under its private lock, sends only if: this process is the current
   owner; the journal holds an open dispatch for that order under the current token; the body is canonical (per-type key
   allowlist, plain unsigned decimals - a `+` price is a Kraken offset - fixed `oflags`/`trigger`, fixed keys win over
   parameters) and is exactly the rendering of an intent that matches the journaled one field for field; the reservation
   covers it (a buy only through a venue-enforced limit, qty × limit ≤ reserved - market and stop-market buys are never
   covered; a sell by reserved quantity); and the ledger records, durably and once, that this dispatch authorised a send
   (`authorize` row, hash-chained, before signing). Cancels require a journaled cancel by the current owner for an order
   this ledger submitted to the same venue account. Without an authority the adapter sends nothing; the signed transport
   reaches allowlisted endpoints only. Requests refused locally are journaled `sent=False`.
   Exclusivity is per venue account: an `flock` per account is taken when the authority is bound, and a ledger is bound to
   one account. Kraken exposes no account identifier, so the account is the operator-declared label (`--account`), the
   same for every key of that account; a key rotation keeps the ledger and its orders.
3. **The conformance tool on that path.** A live run opens the account's dedicated ledger (`--ledger`), whose write lock
   and ownership lease exclude the runtime and other tools; orders and cancels go through `OrderManager`; the budget's
   admission *is* the journaled reservation; policy is enforced in `run()` and `Budget`, not only the CLI; exclusivity is
   re-checked before every risk-increasing order; every order's executed notional and the session turnover are verified;
   a failed lease renewer stops the run; the run record lives in the ledger and `--recover` completes an interrupted run
   (it never declares a run recovered while an order is unresolved or activity incomplete - the run stays
   `needs-recovery` and `--recover` can be repeated; a request journaled for ledger authorisation that never received one
   is proven unsent once its deadline has passed, and is concluded as never sent - REJECTED, dispatch `sent=False`);
   the report is rewritten after every check.
4. **Transport and evidence.** No redirects anywhere; a 3xx is uncertain; the client accepts only Kraken production or
   loopback; strict envelope on private and public reads (HTTP 200, exactly `{error, result}`), including the prices
   that size conformance orders; a redirected market-data WebSocket handshake is closed before any frame is read
   (aiohttp cannot refuse WebSocket redirects); contents of a record read twice must agree.
5. **Kraken finality.** The activation path for Kraken VOID is removed (K251-09): Kraken documents no bound on history
   visibility, so Kraken UNKNOWN orders stay contained until the venue's own record resolves them.

Phase I-A core touched (disclosed): `execution/order_manager.py` (intent and reservation journaled; cancel detail names
venue/account; uncovered orders refused before journaling; `sent` journaled truthfully), `execution/exchange/base.py`
(`account_id`, `bind_dispatch_authority`, `LiveOrderResult.not_sent`), `persistence/ledger.py` (`authorize` dispatch
rows, `dispatch_send_authorized`), `runtime/paper.py` (every entry, exit and protective stop carries a reservation),
`runtime/bootstrap.py` (an unusable AssetPairs answer is a configuration error), `data/feeds/live/adapters.py`
(redirected WebSocket refused); new `execution/intent.py`, `execution/account_lock.py`.

Pre-delivery independent review of the first Rev.2.5.2 build found 11 further defects (registry K252-b..l: declared
price bounds covering market buys, a projection rather than the signed body being judged, per-ledger exclusivity, a
recovery dead end, unreserved runtime orders, a redirect-following price read, inaccurate `sent` journaling, an
in-memory one-send record, an unrestricted signed transport, a silent lease renewer, and untested checks). A second
independent review of those fixes found a new recovery dead end, key-based (not account-based) identity, a proof that
trusted absence for legacy dispatches, an authorisation recorded before the rate-ban check, a release that left the
authority bound, a leak when a session failed to open, and wrong counts in this document (K252-m..s). All are fixed in
this version.

Disclosed limits: the account lock covers one host and one lock directory; the account label is a declared fact; a buy
reservation bounds notional, not the quote fee on top; a ledger backup taken while a dispatch was open must not be
restored for recovery (it may lack the send authorisation).

Verification: 663 tests pass (full suite); Phase I-A crash (15 iterations) and restore (25 kills) stress suites pass;
ruff (F, E9, B) and mypy show no new findings against the baselines; 34 mutations of the new rules each caught. Found
while remediating: an interrupt inside `OrderManager.submit` could leave a live order unknown to the in-memory run book
(registry K252-a) — cleanup and recovery now read the journal.

Operator changes: `--live` and `--recover` require `--ledger` (the account's dedicated ledger, not the paper runtime's)
and `--account` (the Kraken account's label; use the same label for every key of that account).
Account locks live in `$VG_ACCOUNT_LOCK_DIR` (default `~/.volatility_ghost/locks`); one process per venue account per
host. A run left `needs-recovery` is finished by re-running `--recover` once Kraken's record settles the unresolved order.

## 13. Rev.2.5.3 — execution outcomes, obligations and completion (K252-EXT remediation)

The Rev.2.5.2 audit kept the execution-authority architecture and found its discipline missing where outcomes are
consumed and where runs are declared finished. Rev.2.5.3 applies it there.

1. **Inventory obligations (EXT-01).** `Budget` tracks inventory promised to every sell not yet confirmed terminal
   (fee-inclusive). A sell is admitted only if the run's own inventory (venue record) covers it on top of everything
   already promised; a cleanup sell is never admitted while an earlier one is unresolved. A cleanup IOC that is not
   terminal is cancelled; if it still is not terminal, no further sell is sent and the run is left `needs-recovery`.
2. **One completion authority (EXT-02/04).** `_completion_gate` decides `done` (live) and `recovered` (`--recover`);
   nothing else does. Complete means: every run dispatch concluded; every run order terminal on fresh venue evidence
   (or concluded never-sent by the journal proof); the activity record complete; each order's exchange identity and
   filled quantity agree across order record, trade record and ledger; no contradictory evidence on record; residual
   run inventory zero, unsellable dust (below `ordermin`/lot), or exactly what an operator attested to keeping; and,
   for a live run, the final reconciliation passed (its every check). Otherwise the run stays `needs-recovery` with
   the unresolved obligations recorded, `--live` stays blocked and `--recover` stays available. Residual inventory is
   resolved by `--recover --sell-residual` (price-floored IOC, one at a time, `--max-order-notional`,
   `--max-slippage`, fee-inclusive, never a second sell while one is unresolved) or `--recover --attest-residual
   "<reason>"` (the operator's recorded decision to keep exactly that quantity — never a sale).
3. **Immutable exchange identity (EXT-03).** `OrderManager.apply_venue_state`: the first acknowledgement establishes
   an order's exchange id; venue evidence naming another is recorded durably (`Ledger.record_identity_conflict`,
   chained), halts through the integrity listeners, is not applied at all (neither identity nor status), survives
   restart (`restore`), and makes `is_consistent` false. The conformance tool admits nothing further while any
   contradiction is on record; the runtime's reconciliation reports it.
4. **Mandatory stop on a breach (EXT-05).** An executed-notional or session-turnover breach stops the budget: nothing
   risk-increasing is admitted afterwards; only the separately bounded cleanup runs.
5. **Fee-inclusive capital (EXT-06).** `Reservation.max_fee_rate` is required. A buy is covered only if notional plus a
   quote fee at that rate fits `max_notional` (the most cash it can consume); a sell only if quantity plus a base fee
   fits `max_quantity` (the most inventory it can consume) — no fee asset is assumed. The Kraken authority refuses a
   reservation whose rate is below the account's current TradeVolume rate (read before signing, refreshed every
   5 minutes; unreadable → not sent). The runtime reserves at its configured maker/taker maximum; the conformance
   budget at `--max-fee-rate` (checked against TradeVolume at preflight).
6. **Takeover on fresh evidence (EXT-07).** `reconcile_dispatch_journal` concludes an earlier owner's dispatch only on a
   fresh venue lookup that knows the order and agrees with the ledger's identity (recorded with the conclusion), or on
   the journal's never-signed proof; anything else stays open and contained. Local status alone concludes nothing.
7. **Deployment restrictions (EXT-08).** A production client always locks in `/run/lock/volatility_ghost` (no
   setting or environment variable moves it; `$VG_ACCOUNT_LOCK_DIR` applies to SIMULATED loopback venues only). A
   ledger is bound to the host that first traded the account; another host is refused unless the operator passes
   `--migrate-host` (recorded). Not mechanically excludable from one host, and disclosed: a second host with its own
   ledger on the same account, and an account label that does not match the real account.

Operator changes: `--recover --sell-residual` / `--attest-residual`; `--recover --attest-foreign IDS --attest-reason
TEXT`; `--migrate-host`; `--max-fee-rate` is now the
fee-inclusive reservation rate and must cover the account's TradeVolume rates. Kraken's published tier-1 spot rates
differ between its regional fee pages (seen on 2026-12-03: 0.25%/0.40% and 0.40%/0.80% maker/taker), so the 0.004
default may be too low: the preflight check and the adapter's refusal go by the account's own TradeVolume answer.

Disclosed limits: a fee-tier change between the TradeVolume read and execution (at most 5 minutes stale); the
deployment limits in item 7; a ledger backup taken while a dispatch was open must not be restored for recovery.

Pre-delivery independent review of this revision (fresh reviewer, adversarial probes) found that EXT-02/03/04/08 were
only partly closed and reported two new High defects plus two dead ends carried over from Rev.2.5.2 (registry K253-a..j).
All are fixed in this version:

* **Contradicting answers are never terminal evidence (K253-a).** `_venue_state` reports any order with a
  contradiction on record as UNKNOWN; cleanup sells nothing while any contradictory evidence is on record.
* **Recovery sells cannot collide (K253-b).** Recovery attempts are persisted before anything is sent; each recovery
  sell's key is unique (random component) - a reused key had dropped a killed sell's fills from the residual.
* **Identity conflicts can be concluded - by evidence only (K253-c).** `--recover` concludes a conflict when the
  venue's complete order history holds exactly one record for the order and it, and every trade of the order, name
  the established identity; otherwise it stays open for investigation. An identity is never replaced by code.
* **History-only contradictions are caught during the run (K253-d).** Before every risk order, every exchange id the
  venue record names for a run order must be the established one; a mismatch is contained and stops the run.
* **Recovery re-reconciles the run window (K253-e).** The live run persists its start balances and reconciliation
  verdict. `--recover` of a run whose final reconciliation did not pass (or never ran) must reconcile the window again
  from the venue record - complete activity, no unattested foreign activity, no run order open, exact asset
  conservation. Foreign activity an operator has investigated is attested by id (`--attest-foreign IDS
  --attest-reason TEXT`, recorded); conservation must still be exact. A recovery that does nothing no longer clears it.
* **Venue-rejected orders (K253-f) and legacy dispatches (K253-g).** An order the venue rejected outright is not an
  obligation once the complete record holds no order or trade for it; the live sequence stops at a rejection instead
  of looking it up. A submit journaled before ledger send authorisations is looked up at the venue on takeover, and
  can be cancelled through the ledger's account binding.
* **Lock permissions and host identity (K253-h).** The production lock directory is made 1777 and lock files 0666
  explicitly (umask-independent); a lock that cannot be opened is a refused account, not an unhandled error; the
  paper unit may write `/run/lock`. The host identity is `/etc/machine-id` (hostname only where none exists).
* **Smaller items (K253-i).** Residual recorded as unknown, not zero, when activity is incomplete; dust includes the
  pair's `costmin` at the current bid; the fee rate is refreshed with a 2-minute margin before signing; `--sell-residual`
  sells a residual above `--max-order-notional` in pieces (up to 10 sequential sells per invocation); a cleanup sell
  refused unsent is not counted as dispatched; takeover requires a fresh answer to name the established identity.

Disclosed (not changed): `--sell-residual` is bounded by `--max-slippage` (< 5%) and `--max-order-notional`, not by
`--max-loss` (the run's loss book is not available to recovery); a TradeVolume outage blocks cleanup and recovery
sells (fail-closed); the paper runtime reserves at its simulator fee, which the Kraken authority would refuse - the
runtime does not execute on Kraken (Rev.2.6 must reserve at the account's rate); two layers are deliberately
redundant and their individual mutations survive (the uuid in recovery keys beside the persisted attempt counter; the
conformance `submit()` stop on contradictory evidence beside the cancel step's terminal check).

Verification (SIMULATED): 701 tests pass (full suite on an otherwise idle machine; an earlier run under heavy
concurrent load timed out `test_run_paper_on_fake_kraken_market_data`'s 45 s wait and passed on rerun); Phase I-A
crash (15 iterations) and restore (25 kills) stress suites pass; ruff (F, E9, B) and mypy show no new findings against
the baselines; 68 mutations of the Rev.2.5.2/2.5.3 rules each caught, 2 survive by the redundancy above, 3 Rev.2.5.2
mutations are obsolete (the code they targeted was replaced by the completion gate). The test that expected a second
recovery to be refused despite residual inventory now asserts the opposite. One review-guard allowlist entry was
added: `reconcile_dispatch_journal` reads `OrderStatus.VOID` (comparison only; the resolver remains the only
producer).

## 14. Rev.2.5.4 — the auditor's probes as permanent regressions (E253-01..03)

The auditor's review of the Rev.2.5.3 probe rerun provisionally accepted the corrective evidence and found three
evidence-quality weaknesses in my supplementary scripts: any assertion failure was read as "defect absent"
(E253-01), overlap was recorded but not enforced (E253-02), and recovery outcomes were printed but not asserted
(E253-03). Rev.2.5.4 replaces those scripts with `tests/forensic/test_auditor_rev252_probes.py`. **No production file
changed**: `git diff rev-2.5.3 -- ':!tests' ':!docs' ':!REV2_5_CHANGES.md' ':!VERSION'` is empty.

* The auditor's two probe files are kept byte for byte in `tests/forensic/auditor_probes/` with `SHA256SUMS`
  (`ae635550…5a10e` independent probes, `01342e08…320aad` final-reconciliation probe), enforced by a test.
* A probe that asserts the Rev.2.5.2 defect must fail *at that assertion* (file and line, and the line must be an
  `assert`); a failure anywhere else fails the test (E253-01). The exact corrected state is then asserted: phase,
  recorded obligations, residual quantity (0.00005041 BTC), venue orders, identity-conflict record.
* Overlap is enforced (E253-02): instrumented beneath the probe's own AddOrder wrapper, a sell submitted while
  another sell is open at the venue fails the test, and a confirmed cancel must separate consecutive cleanup sells;
  the account's own 0.01 BTC must be untouched.
* Recovery outcomes are asserted (E253-03): incomplete history at final reconciliation → `needs-recovery`
  (reconciliation `failed`); recovery on complete evidence → `recovered`, window reconciliation passed with no
  problems; negative control: recovery while history stays incomplete → still `needs-recovery`, residual `unknown`.
* Both residual-inventory resolution paths are exercised on the auditor's EXT-02 scenario: `--sell-residual` (one
  IOC sell, never more than the run's inventory, residual left below ordermin, run `recovered`, account no longer
  blocked by the run record) and `--attest-residual` (nothing sold, exact quantity and reason recorded); an
  attestation that no longer matches the residual reopens the obligation.
* `VG_FORENSIC_EVIDENCE_DIR=<dir>` keeps each scenario's ledger file and a JSON summary (run state, orders, dispatch
  journal, identity conflicts, hash-chain verification, venue open orders and balances) as raw ledger evidence.

Verification (SIMULATED): the 10 forensic tests pass; 7 mutations reverting the EXT-01/02/03/04 corrections each make
them fail; full suite 711 passed (production code unchanged, so the Rev.2.5.3 stress, lint and type results stand).

## 15. Rev.2.5.5 — completion on one complete, current body of evidence (R254-01/02)

The auditor's comparative audit of Rev.2.5.4 accepted its evidence and raised two source-level concerns. **Both were
real.** Six behavioural scenarios written against the unmodified Rev.2.5.4 code all completed when they should have
been refused:

* **R254-01** - a deposit, a withdrawal, or an unexplained balance change during `--sell-residual` ended `recovered`:
  recovery reused the stored `reconciliation: passed` instead of reconciling what happened afterwards.
* **R254-02** - a ledger fill whose price, fee or trade id differed from the venue's trade ended `done`: the gate
  compared the venue's records with each other, never with the ledger's own fills.

Common root cause: the completion gate did not judge one complete, current body of evidence. Correction (only
`scripts/kraken_conformance.py` changes in production code):

1. **No stored verdict is an input (R254-01).** `_completion_gate` reconciles the whole run window every time, on one
   snapshot (activity, then balances) read after the last order lookup: nothing foreign unattested, no order open,
   every asset conserved exactly. It runs again after recovery sells and after an attestation. A movement between the
   two reads breaks conservation and refuses. `reconciliation_ok` from a live run can only add a failure.
2. **The ledger's fills are part of the evidence (R254-02).** `_ledger_problems` compares the ledger with the venue
   trade by trade on every economic term, and per order on filled quantity, in memory and as persisted - at
   completion and before every risk-increasing order. A late fill is booked through the one booking path; a
   difference is recorded durably and never changed to match.

A fresh independent review of these two corrections could not defeat either, and found six further defects
(registry K255-a..f), all fixed here:

* **K255-a (Medium, introduced by item 2).** One defective trade answer left a durable fill conflict the tool could
  not conclude. `--recover` now concludes it on the rule the runtime already uses: complete record, trade equal to its
  own ledger entries, not adjusted later, equal to the booked fill. A record that contradicts the booked fill stays
  contained.
* **K255-b (Medium, also in Rev.2.5.4).** A run could be `done` while the ledger still held an order as UNKNOWN,
  blocking the next `--live` with `--recover` refused. The ledger's status must be terminal and equal to the venue's.
* **K255-c (Low, also in Rev.2.5.4).** Conservation was checked only as totals per asset, so offsetting errors passed.
  Every trade must equal its own ledger entries; an entry that is not a trade or fee leg is foreign, whatever
  reference it carries.
* **K255-d (Low, also in Rev.2.5.4).** An attestation named an id, not its content. It now records the exact terms
  and covers only those; an id that is not foreign activity in the window is refused.
* **K255-e (Low, also in Rev.2.5.4).** A movement while the start balances were read could never be reconciled. The
  run now confirms a quiet account after reading them and otherwise stops before any order.
* **K255-f (Low, also in Rev.2.5.4).** `--sell-residual` after the operator had sold the residual by hand sold other
  holdings. It is refused once foreign activity took the asset out of the account; `--attest-residual` resolves it.

Operator changes: the live phase starts with one extra visibility wait (about 10 s); foreign activity between a run and
its recovery must be attested, by id, for the trade, its order and its ledger entries (the report lists every id); an
attestation recorded by Rev.2.5.3/2.5.4 must be given again; a foreign order still open cannot be attested.

Disclosed: an order the venue reported rejected but executed, and a venue record that contradicts a booked fill, never
complete - they need investigation, and no code path settles them.

Verification (SIMULATED): 744 tests pass (full suite; 33 new); Phase I-A crash (15 iterations) and restore (25 kills)
stress suites pass; ruff (F, E9, B) and mypy show no new findings against the baselines; 28 mutations of the new rules
each caught. The fixes for K255-a..f have not themselves been independently re-reviewed.

## 16. Rev.2.5.6 — confirmed snapshot, typed identities, atomic conclusion (R255-01..03)

Scope: the three findings of the consolidated audit of Rev.2.5.3-2.5.5, nothing else. **All three were real.** Each was
first reproduced end to end on the unmodified Rev.2.5.5 (fake venue, real order manager, real SQLite ledger): six
R255-01 scenarios ended `done`, the R255-02 scenario ended `recovered`, and in R255-03 the reopened ledger held a
concluded conflict and no fill.

**R255-01 — one account state, confirmed.** Kraken offers no atomic read of activity and balances, so a snapshot made of
two reads can mix two states. `_completion_gate` now gives a verdict of complete only after a second full read, taken
after the venue's history-visibility delay, agrees with the first on every trade, order, open order, balance movement
and every free and held amount (`_changed_since`). This is not a comparison of balance totals: an order placed and
cancelled, or movements that cancel out, change no balance but are in the second read's history. A failed or incomplete
second read refuses. The verdict's cutoff is the first read (`reconciled_as_of`).

* Capital held at the venue with no open order is itself a refusal, even if it reads the same every time.
* The live phase starts only if no capital is held and the start balances read the same again after the wait.

**R255-02 — typed identities.** Foreign activity is keyed `trade:ID`, `order:ID` or `movement:ID`, so records of
different types can never replace one another. Two records of one type under one id - the run's own included - refuse
completion, refuse an attestation, and cannot settle a fill conflict. An attestation records the account and covers only
that account.

**R255-03 — booking and conclusion are one transaction.** `Ledger.conclude_fill_conflict` takes the venue's fill: it books
it (with the order state it produces) and writes the conclusion in one SQLite transaction, or confirms that the booked
fill has exactly those terms. The ledger offers no other way to conclude. `OrderManager.resolve_fill_conflict` applies it,
undoes the in-memory order on failure, and returns why not; no caller ignores the answer. The paper runtime
(`runtime/paper.py`) had the same defect and uses the same method. A conclusion that Rev.2.5.5 or earlier recorded without
its fill counts as open again; `--recover` (or a runtime restart) then books and concludes it, keeping the old conclusion
on record.

Changes outside the conformance tool: `persistence/ledger.py`, `execution/order_manager.py`, `execution/order_state.py`,
`runtime/paper.py` (the shared conflict path). No schema change.

Operator changes: a completing run takes one extra visibility wait (about 10 s) and one more full read; an id carried by
more than one type of record must be given with its type; attestations recorded by Rev.2.5.5 or earlier must be given again.

Disclosed limits:

* Activity after the second read, and any activity from another host or the Kraken website after it, cannot be excluded by
  this tool. Exclusivity is enforced by one lock per account and host and by refusing any foreign record; beyond that it is
  the operator's obligation.
* The history-visibility delay is Kraken behaviour assumed from documentation, as is `hold_trade` returning to zero once no
  order is open. Neither has been observed on a real account. If a real hold clears late, the run is refused and
  `--recover` completes it.

Known intermittent test (older than this revision, left unchanged as out of scope):
`tests/integration/test_phase1a_fencing.py::test_suspended_owner_process_is_fenced_after_takeover` failed once in three full
runs here, and 2 times in 25 on the unmodified Rev.2.5.5. The simulated venue lives inside the process the test freezes.
If the freeze falls between the venue receiving an order and executing it, the trade is stamped after the takeover. In 11
such cases provoked on purpose, every order had been journaled and received before the freeze and within its deadline:
nothing was sent after the takeover. The test should judge by time of receipt; that change is left for Phase I-A.

Verification (SIMULATED): see the package's evidence README for the figures of the packaged revision. The auditor's own
probes are preserved byte for byte and pass; the auditor's R255 probe script was not supplied, so the reproductions are ours.
This revision has had **no independent review** before delivery; it is submitted for one.

## 17. Rev.2.5.7 — no copy of a repeated venue record is ever selected (R256-01/02)

Scope: the open finding of the independent audit of Rev.2.5.6, its defect class, and the intermittent fencing test.
The workspace was replaced again: this repository's first commit is the delivered, audited Rev.2.5.6 package (SHA-256
`0e6e4164…84f3`), unchanged.

**R256-01 — verified on the unmodified Rev.2.5.6: not reachable.** The auditor reported that
`runtime/paper.py::conclude_fill_conflicts` builds a dictionary by trade id, so that the last of two contradictory records
would settle a conflict. The dictionary is there, but `DispositionResolver._coverage` runs first and refused any history
with a repeated trade id. Contradictory (either order) and identical records, with the fill booked and not booked: 6 of 6
refused, conflict open, ledger unchanged. With that one rule disabled, the wrong conclusion follows (4 of 6), so the probe
does detect it. **But no test protected the rule:** with it removed, the whole Rev.2.5.6 suite still passed (786 passed,
6 skipped). It is now tested directly.

**R256-02 — the same class, reachable from the account-history interface, found by us.** Three paths booked trades from
venue history without that check: restart recovery (`recover_venue_fills`), `book_from_venue_history`, and the delayed fills
the disposition resolver returns. If the ledger lacked the fill and the history held two contradictory records, the first was
booked. Reproduced at restart: 107.01 booked where the trade was 100.01. The second record was contained and the kill
switch engaged, but the wrong fill stayed booked after the history was clean again. The conformance runner's `_sync` and
`_ledger_problems` collapsed copies in the same way; there the completion gate refused afterwards. An order's disposition was
taken from the last of several history records.

Reachability: neither shipped venue can produce this today. The paper venue's store has a UNIQUE constraint on the trade id,
and the Kraken adapter reads trades from objects keyed by id and checks them against Kraken's own count. It matters for the
next adapter, and because the ledger must not depend on it.

Correction:

* `execution/disposition.py::repeated_identities` is the one rule; the conformance runner's own copy is gone. Coverage uses it.
* `OrderManager.book_venue_fills` is the one way from history to booking. A repeated trade that is neither booked nor held is
  not booked from any copy: every copy is recorded durably as a fill conflict. Once the history holds the trade exactly once,
  the existing conclusion path books it. Repeats are judged on the whole record, since a copy may name another order.
* Several history records for one order dispose of nothing: the order stays unresolved.
* The resolver's evidence digest failed (`TypeError`) on a repeated trade id with one record naming no order. Corrected.

Behaviour change: an unbooked trade that history repeats *identically* is now contained too (kill switch), not booked.

**Fencing test corrected.** `test_suspended_owner_process_is_fenced_after_takeover` judged by the trade's time; it now judges
by when the venue received the order (section 16 explains the cause). With the freeze forced between receipt and execution,
the old assertion failed 8 of 8 and the new one passed 8 of 8. With deadline enforcement removed at the venue, so that a
request is received after the takeover and executed, the new one failed 8 of 8. No production fencing code changed.

No schema change; no operator action. Rollback: Rev.2.5.6 reads the same ledger.

Verification (SIMULATED): see the package's evidence README. **No independent review** before delivery; submitted for one.
