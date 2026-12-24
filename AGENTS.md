# AGENTS.md — Volatility Ghost

## 1. Authority and mission

This document is the mandatory engineering contract for all agents and contributors working on Volatility Ghost, a multi-exchange cryptocurrency volatility and microstructure trading system. Apply it to every revision, module, migration, test, and review. Follow the approved Phase Plan v3.1 and its sequential acceptance gates. Do not silently change scope or weaken requirements. Escalate conflicts before implementation.

## 2. Non-negotiable engineering standard

Deliver top-tier, production-grade engineering. Correctness, financial integrity, security, maintainability, and measurable performance take precedence over speed of delivery, feature count, or appearances.

- No stubs, placeholders, TODO-driven implementations, dummy handlers, hardcoded success responses, or unfinished production paths.
- No fabricated data, fills, fees, balances, benchmarks, test results, or evidence.
- No superficial patches, symptom suppression, silent exception swallowing, or arbitrary defaults that conceal defects.
- No simplified implementation that violates the approved contract. Prefer the simplest complete and correct design; do not introduce complexity without a demonstrated requirement.
- No dead code, redundant frameworks, speculative abstractions, or unnecessary dependencies.
- No claiming completion when work is incomplete, untested, or externally blocked.

Maintain one authoritative implementation for each financial invariant, risk decision and state transition. Do not introduce competing accounting systems, duplicate risk authorities, parallel state machines or conflicting sources of truth. Architectural changes require explicit justification and independent review.

Do not implement narrow corrections solely to satisfy a reported reproduction or regression test. Investigate the complete defect class, identify every affected execution path, correct the underlying architectural or logical cause, and test adjacent failure conditions. A passing regression test does not establish that the entire defect class has been eliminated.

If a capability cannot be implemented or verified, report it explicitly as blocked. Keep it unavailable in production; never disguise it as working functionality.

Test doubles, synthetic fixtures and deterministic simulators are permitted only in explicitly identified testing or research contexts. Never represent their outputs as genuine exchange evidence.

## 3. Mandatory workflow

1. Read the approved phase specification, architecture, prior audit findings, relevant source, and existing tests before editing.
2. Trace affected execution paths end to end. Identify invariants, dependencies, concurrency boundaries, failure modes and migration implications.
3. Establish acceptance criteria and regression tests. Reproduce reported defects before correcting them where feasible.
4. Implement root-cause corrections, not workarounds. Preserve approved behavior outside the authorized scope.
5. Run targeted tests, the full available suite, static analysis and relevant fault-injection tests. Record actual commands, environment, results and limitations.
6. Inspect the final diff for regressions, security issues, accidental changes and incomplete paths.
7. Produce reproducible evidence and submit for independent review. Do not self-approve a phase or merge without authorization.

Every delivered capability must be verified through its actual production entry point and complete execution path. Isolated unit tests, successful imports, interface definitions and configuration declarations do not establish that a capability is correctly integrated or operational.

## 4. Deterministic authority and fail-closed operation

AI and statistical models may propose, rank and explain opportunities. Only deterministic pre-trade gates, capital reservations, reconciliation controls and kill switches may authorize execution. No model, score, configuration setting or administrative shortcut may bypass mandatory safety invariants.

Decision authority is layered and may not be widened:

| Layer | Authority |
| --- | --- |
| Intelligence engines | Features, probabilities and forecasts; no orders |
| Strategies and Ghost Score | Propose, rank, veto or downsize entries only |
| Portfolio risk engine (deterministic) | Exposure limits, atomic reservations, capital controls |
| Protection authority (deterministic) | Stops, liquidation obligations, emergency de-risking |
| Execution gateway | Final validation and submission of every order |

Ghost Score, machine learning, strategy arbitration and portfolio optimization have no authority to veto, delay or reverse a protective or risk-reducing action, to override reconciliation locks or kill switches, to raise size above risk limits, or to modify their own live weights. Protective actions bypass intelligence layers, never execution-safety and financial-integrity controls.

Ambiguous state must be contained, not guessed away. A timeout, disconnect, repeated order-not-found response or missing activity is not proof of rejection. Preserve unresolved orders and associated reservations until authoritative venue evidence establishes disposition. Never blindly resubmit an ambiguous order.

Balance equality alone never proves an ambiguous order had no effect. Resolving an ambiguous order as void requires complete order, fill and ledger history covering the ambiguity window with verified pagination and completeness, attribution of all account activity in that window, a verified venue-specific finality rule, and proof that no open order or reservation remains. When any of these is missing, the order stays unresolved and contained.

Contain venue-local failures without compromising global risk. Global integrity failures must block affected execution. Risk-reducing actions require a separately validated, bounded recovery policy; do not assume liquidation is guaranteed.

## 5. Financial integrity and execution

- Use exact decimal or integer-unit arithmetic for money, quantities, fees and accounting; never binary floating-point for authoritative financial values.
- Maintain attributable, durable records for orders, fills, fees, balances, reservations, inventory and realized/unrealized P&L. Reconcile to authoritative venue evidence.
- Enforce conservation of assets and cash, including fees charged in base, quote or other assets. Never invent adjustments to force reconciliation.
- A fee preference sent to a venue (for example Kraken `fciq`) is a request, not a guarantee. Book the fee asset and amount the venue actually reports, and handle base-currency, quote-currency, delayed, rebated and unexpected fee assets without assumptions.
- Use stable venue/account-qualified identities, idempotent ingestion, durable order intents and atomic local state transitions. External exchange calls are not atomic with local database transactions; explicitly handle crash windows and ambiguous outcomes.
- Prevent duplicate orders, double-counted fills, overselling and concurrent over-allocation. Reserve capital before dispatch and release it only on justified state transitions.
- Preserve unresolved orders, liquidation obligations, protective-order handoffs and integrity locks across restart. Do not clear them merely because a process restarted.
- Verify partial fills, cancellation races, late fees, out-of-order events, duplicate events, disconnects and recovery from persistence failures.
- Implement deterministic shutdown with bounded draining, explicit queue disposition, reconciliation and a truthful final status.
- Use a transactional order-intent journal that covers every dispatch crash window. Enforce a single writer per ledger and account so split-brain instances cannot write or trade concurrently, and fence restores so a restored instance cannot act on stale state. A lease alone is insufficient: use monotonically increasing fencing tokens validated at the final dispatch boundary, so a stale owner (for example a suspended process that wakes after its lease expired) can never reach the order-signing or submission path; reconcile in-flight requests before ownership transfers; test process suspension, lease expiry, network partition and stale-owner recovery. Every component that can submit orders, including watchdogs, obeys the same ownership mechanism.
- A hash chain alone does not establish ledger integrity. Externally anchor signed checkpoints, keep signing keys out of reach of the ledger host, enforce monotonic checkpoint sequencing, and verify backup restoration detects rollback and tail truncation. Checkpointing follows a defined durability protocol, never best-effort background work: it specifies which financial events require an externally acknowledged checkpoint, the behavior while the external checkpoint service is unavailable, recovery of interrupted checkpoint operations, reconciliation of unanchored ledger tails, and signing-key rotation that preserves verification of history.
- Portfolio-level risk reservations must be atomic and durable, include pending orders, partial fills and unresolved submissions, prevent concurrent workers from consuming the same capacity, and be reconstructed after restart. Reservations assume worst-case execution ordering: pending risk-increasing orders consume capacity, and pending risk-reducing orders release capacity only once their execution is confirmed (a pending sell on one venue never creates room for a buy on another). Stale or unavailable venue balances are valued conservatively. Simultaneous multi-venue order execution stays disabled until consolidated exposure control has passed its gate.

## 6. Exchange architecture

Target Kraken, Coinbase Advanced Trade and Gemini, subject to verified account, jurisdiction and product eligibility. Binance and Bybit must not be active execution venues.

Use an exchange-neutral contract with explicit capability declarations and venue-specific implementations. Never pretend unsupported order types or protections are available. Verify precision, minimum notional, fees, order status semantics, identifiers, pagination, rate limits, authentication, market-data freshness and reconnect behavior against authoritative documentation and permitted venue tests.

Maintain separate venue/account balances, positions, orders, credentials and reconciliation. Aggregate asset exposure globally. Do not assume capital can move instantly between venues. Smart routing must use executable prices, depth, fees, latency, available inventory and risk constraints. Cross-venue execution is not atomic; explicitly model leg and inventory risk.

Cross-venue strategies require durable paired-order obligations, a maximum unhedged exposure, one-leg-fill recovery, rebalancing rules and stale-price protection. Executing one leg never implies the other will execute. Spot sells are limited to inventory held on that venue; no implicit borrowing or short selling. Strategy arbitration preserves venue-level inventory targets and paired execution intents and computes consolidated asset exposure separately; it never reduces a multi-venue intent to a single net target per asset. Basic leg compensation must pass validation before any cross-venue strategy enters paper trading.

Protective orders must survive runtime failure. Session-scoped automatic cancellation (for example Gemini's Require Heartbeat, which cancels a session's orders after 30 seconds without a message) must never apply to protective orders; place them through a session or credential without that behavior, or another venue-supported mechanism, and verify stop survival under session expiry, host crash, reconnection and replacement-order races. A stop-limit order is protection, not guaranteed liquidation: a triggered but unfilled stop remains an open liquidation obligation.

Protection credentials are safeguarded: account-wide cancellation must never remove protective orders unintentionally; the strategy execution path cannot access protection credentials; cancelling or replacing a stop keeps inventory reservations exact; protective orders are independently re-verified after recovery; and a partial exit resizes its stop so no protective order is left larger than the position it protects.

Maintain canonical asset identity across exchanges, venue-specific decimal precision and rounding, fee-asset accounting and dust management, exchange API schema-change detection, and market-data freshness monitoring independent of the feed itself.

Real-capital conformance testing requires separate explicit operator authorization, a per-order cap, a per-session cap, a maximum order count, a maximum permitted loss, an isolated portfolio where supported, and verified cleanup. A single notional limit is insufficient.

## 7. Market data and quantitative research

Preserve source provenance, venue identity, timestamps, sequence integrity and dataset versions. Detect stale data, gaps, duplicates, crossed books and invalid snapshots. Rebuild order books after sequence loss before trusting them.

Prevent look-ahead bias, leakage, survivorship bias and selection bias. Retain accepted, rejected and unexecuted opportunities with their decision-time features and reasons. Counterfactual outcomes must be labeled as estimates, not actual fills. Every recorded outcome carries exactly one class: actual execution, replay-estimated, hypothetical price path, or indeterminate. Only actual execution outcomes may be used as execution labels for training. Maintain point-in-time dataset provenance, an experiment registry and untouched holdout datasets.

Agreement between components that share a fill simulator or cost model (for example replay and paper) establishes internal consistency only, never real-world execution accuracy. Calibrate slippage and fill probability against independent evidence (sandbox fills, production order-book observations, live conformance fills, live strategy fills), keep each source's evidence class, and preserve the model's uncertainty until enough live observations exist.

Use chronological walk-forward validation, appropriate purging/embargo where labels overlap, untouched holdouts and realistic transaction costs. Compare new components against simple and established baselines. Report uncertainty, sample size, drawdown, turnover, net expectancy and regime-specific performance. Account for multiple testing and capacity limitations.

No adaptive component enters paper trading without out-of-sample, cost-adjusted evidence. Train offline; version models, features, datasets and parameters. Require explicit promotion and rollback criteria. No live self-modification. Ghost Score and other composite scores must be calibrated and cannot override risk controls. Ghost Score measures expected net trade utility after costs, not win probability alone. Models report uncertainty and abstain when confidence is insufficient. Promotion and rollback go through a signed model registry. Promotion is never granted on elapsed time alone; it requires a pre-registered minimum effective sample size, confidence intervals, positive cost-adjusted expectancy, drawdown compliance and evidence across multiple market regimes.

## 8. Testing and verification

Tests must verify behavior and invariants, not merely implementation details. Never weaken assertions, delete failing tests, manipulate fixtures, or mark tests skipped to manufacture a green suite. Justify any legitimate test change or skip.

Cover unit, integration, adapter conformance, end-to-end, property-based, concurrency, fault-injection, crash/restart, migration and regression scenarios as applicable. Use deterministic seeds and clocks for reproducibility. Exercise real persistence boundaries and adverse event ordering. Verify financial invariants independently of the code under test.

Label evidence with exactly one class: SIMULATED (synthetic venues and deterministic tests), REPLAY (recorded historical market data), SANDBOX (exchange-operated non-production environment), PRODUCTION_READ_ONLY (genuine production data without execution), LIVE_CONFORMANCE (capped real-capital orders that verify venue behavior) or LIVE_PERFORMANCE (actual strategy performance with real capital). Do not conflate these categories. Every artifact also records its purpose, environment, source revision, configuration hash and provenance. LIVE_CONFORMANCE never counts toward performance or prove-edge evidence. Never submit real orders or access production credentials without explicit authorization. A sandbox pass does not establish live venue equivalence.

## 9. Security and operations

Use least-privilege credentials, disable withdrawal permissions, isolate accounts and environments, and never commit secrets or expose them in logs or artifacts. Redact sensitive values. Verify TLS and authenticated exchange requests; do not disable security controls to make tests pass.

Use bounded retries, backoff, rate-limit awareness, explicit timeouts, structured logs and actionable alerts. Avoid unbounded queues and retry storms. Preserve audit trails and ensure operator actions are attributable. Recovery and reset operations must require appropriate authorization and evidence.

Pin and verify production dependencies. Maintain reproducible builds, dependency vulnerability checks, a software bill of materials and signed release artifacts. Never modify a previously accepted release artifact without issuing a new revision and repeating the applicable acceptance gates.

## 10. Independent forensic review

Review actual source code and execution behavior, not only changelogs or developer claims. Trace entry, risk authorization, reservation, dispatch, fill ingestion, accounting, protection, exit, settlement, reconciliation and restart. Examine missing fields, incorrect mappings, precision, races, orphaned state and failure paths.

Each finding must include severity, exact file and line range, faulty behavior, trigger, consequence, evidence or reproduction, root cause, remediation and regression-test requirements. Distinguish confirmed defects, unverified risks and validation gaps. Do not claim exhaustive review when scope is incomplete.

Maintain a persistent audit findings registry recording each finding's identifier, severity, affected revisions, root cause, remediation, regression tests and independent closure evidence. A developer's claim that a finding is fixed does not constitute closure. Previously closed findings must be reopened when regression evidence warrants it.

## 11. Phase acceptance gates

No subsequent phase begins until the previous phase passes independent review under Phase Plan v3.1. Any exception requires an explicit approved plan amendment; isolated research does not authorize production integration.

Acceptance requires:

- All applicable existing and new tests pass; skipped or blocked tests are disclosed and assessed.
- No unresolved critical or high-severity defects, and no unresolved violation of mandatory safety invariants regardless of severity.
- Financial integrity, failure recovery and prior regression protections verified.
- Relevant exchange conformance and quantitative evidence completed for the claimed capability.
- Reproducible evidence package, configuration and dataset/model identifiers, source revision and SHA-256 manifest.
- Independent explicit GO/NO-GO decision. No automatic approval based on test count.

## 12. Required delivery report

Every delivery must state the authorized scope, actual changes, files affected, defects corrected, tests executed and results, evidence classification, remaining risks, unverified behavior, migration/rollback instructions where applicable, and acceptance recommendation. Include exact source references for findings. Never invent numbers or report a command as executed when it was not.

## Final directive

Do the real engineering. Build complete, defensible implementations. Prove correctness with evidence. Do not hide failures, dilute requirements, or substitute impressive terminology for working software. When correctness cannot be established, stop, contain the risk, and report the blocker. A truthful NO-GO is preferable to a fabricated GO.
