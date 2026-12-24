# Rev.2.2: Phase 1 close-out

Suite: **147 passed** (Rev.2.1: 115). Clean-venv install and three repeat runs, no flakes.

## 1. Venue-held protective stops
Every open position is mirrored by one stop order **held at the venue**, so it keeps
protecting the position if the process dies.

| Piece | Where |
|---|---|
| `place_stop_order` on the venue interface | `execution/exchange/base.py` |
| Binance: `STOP_LOSS_LIMIT` (stop_limit) or `STOP_LOSS` (stop_market) | `execution/exchange/binance.py` |
| Bybit: spot `tpslOrder`, Limit. It reserves assets *before* trigger; `StopOrder` does not and is deliberately not used. Market conditional orders aren't documented for spot, so `stop_market` + bybit is a config error | `execution/exchange/bybit.py`, `core/paper_config.py` |
| Simulator: quantity reserved at placement, triggered by **last trade price** (not book), then a GTC limit or market against the current book. A gap through a stop-limit price leaves it resting unfilled, as on a real venue | `execution/simulator.py` |
| Stop manager: converges to exactly one stop per position, sized to the full sellable quantity; trailing replacement is rate-limited | `runtime/paper.py` `_sync_stop` |
| Coordination: an exit is gate-checked **while the stop is still in place**, then the stop is cancelled to free the base, then the exit is sent. Stops are not re-armed under a working exit or liquidation, and are re-armed after any order resolves | `runtime/paper.py` `_submit_exit`, `_on_status` |
| Escalation: if the bid stays through the stop for `stop_escalation_seconds` (gap past a stop-limit, missed trigger), the engine cancels the stop and exits itself (IOC, then market after 3 misses) | `runtime/paper.py` `_manage_position` |
| Restart: paper venue state is not durable, so stops are closed at shutdown and re-armed on the first live update after restore | `restore`, `_stops_dirty` |

Config: `paper.entries.venue_stops`, `protective_stop_type`, `protective_stop_limit_bps`,
`stop_escalation_seconds`, `stop_replace_min_seconds`.

Two coordination defects were found by self-review during this work. Both were reproduced by failing tests before they were fixed:
- A partially filled take-profit exit left the remainder with **no venue stop**. Fixed: blocked syncs re-queue, and terminal orders re-queue their symbol.
- `_submit_exit` cancelled the stop **before** the gate check, so a liquidation blocked by stale data left the position unprotected. Fixed by gating first.

## 2. Tamper-evident ledger (schema v2)
- `audit_chain` table: each ledger write appends `H(prev_hash | seq | table | key | sha256(row))` **in the same transaction** as the row itself.
- `verify_chain()` proves four things: every link recomputes; every append-only row (deposits, fills, order_events, equity_snapshots) matches exactly one entry; no recorded row was deleted; every mutable row (orders, protections, kill_switch, risk_state) equals its latest entry.
- **HMAC mode:** set `VG_LEDGER_HMAC_KEY` (stored outside the DB), so an attacker with write access can't recompute the chain. The mode is fixed at creation, and opening with a mismatched key configuration is refused.
- **Truncation:** this is only detectable against an external anchor. The runtime logs `ledger_chain_head` (seq, hash) every reconcile cycle into the separate log stream, and `soak_report --expect-head SEQ:HASH` proves the ledger still contains it.
- **Migration:** v1 ledgers (Rev.2.1) are migrated in place. The `trigger_price` column is added and every existing row is chained under a `migration` entry. Schemas newer than the code are refused.
- Shutdown verification and `soak_report` both include chain verification.

## Known limitations (unchanged scope)
- A chain without HMAC is tamper-*evident* against ordinary edits only. Use the key for real assurance.
- Bybit `tpslOrder` status names during trigger aren't documented on the pages checked. The client maps the known set (`Untriggered`, `Triggered`, …) and treats unknown names as UNKNOWN, which is fail-safe. Confirm on the Bybit testnet before live use.
- The Binance symbol's `orderTypes` must include `STOP_LOSS_LIMIT` / `STOP_LOSS`. Not every spot symbol allows `STOP_LOSS`, so check exchangeInfo per symbol.
- Live order submission is still disabled. These clients have not been run against testnets in this environment, where exchange access is blocked.
