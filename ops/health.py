from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from typing import Any

from aiohttp import web

logger = logging.getLogger(__name__)


def _prom_line(name: str, value: float, labels: dict[str, str] | None = None) -> str:
    label_text = ""
    if labels:
        label_text = "{" + ",".join(f'{k}="{v}"' for k, v in sorted(labels.items())) + "}"
    return f"vg_{name}{label_text} {value}"


class HealthServer:
    """HTTP endpoints for supervisors and monitoring.

    * ``GET /health`` – 200 when market data is live and trading is permitted,
      503 otherwise (body explains why). Suitable for liveness/readiness probes.
    * ``GET /metrics`` – Prometheus text exposition.
    * ``GET /state`` – full JSON runtime state (positions, balances, risk).
    """

    def __init__(self, state: Callable[[], dict[str, Any]], *, host: str, port: int, max_book_age_seconds: float):
        self._state = state
        self.host = host
        self.port = port
        self.max_book_age_seconds = max_book_age_seconds
        self.started = time.monotonic()
        self._runner: web.AppRunner | None = None
        self.app = web.Application()
        self.app.add_routes([web.get("/health", self.health), web.get("/metrics", self.metrics), web.get("/state", self.state)])

    async def start(self) -> None:
        self._runner = web.AppRunner(self.app, access_log=None)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()
        logger.info("health_server_started", extra={"host": self.host, "port": self.port})

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()

    def evaluate(self) -> tuple[bool, list[str], dict[str, Any]]:
        state = self._state()
        problems: list[str] = []
        if state["kill_switch"]["engaged"]:
            problems.append(f"kill switch engaged: {state['kill_switch']['reason']}")
        for symbol, feed in state["market"].items():
            if not feed["book_synced"]:
                problems.append(f"{symbol}: order book not synchronized")
            elif feed["book_age_s"] < 0 or feed["book_age_s"] > self.max_book_age_seconds:
                problems.append(f"{symbol}: order book stale ({feed['book_age_s']}s)")
        if state["metrics"].get("reconcile_mismatches", 0):
            problems.append("ledger/venue reconciliation mismatch recorded")
        return not problems, problems, state

    async def health(self, request: web.Request) -> web.Response:
        ok, problems, state = self.evaluate()
        body = {"status": "ok" if ok else "degraded", "problems": problems, "uptime_s": round(time.monotonic() - self.started, 1), "equity": state["equity"]}
        return web.json_response(body, status=200 if ok else 503)

    async def state(self, request: web.Request) -> web.Response:
        return web.Response(text=json.dumps(self._state(), default=str, indent=2), content_type="application/json")

    async def metrics(self, request: web.Request) -> web.Response:
        ok, _, state = self.evaluate()
        lines = [
            "# TYPE vg_up gauge",
            _prom_line("up", 1),
            _prom_line("healthy", 1 if ok else 0),
            _prom_line("uptime_seconds", round(time.monotonic() - self.started, 1)),
            _prom_line("kill_switch_engaged", 1 if state["kill_switch"]["engaged"] else 0),
        ]
        if state["equity"] is not None:
            lines.append(_prom_line("equity", float(state["equity"])))
        for key, value in state["metrics"].items():
            if key != "equity":
                lines.append(_prom_line(key + "_total", float(value)))
        for asset, amount in state["balances"].items():
            lines.append(_prom_line("balance", float(amount), {"asset": asset}))
        for symbol, pos in state["positions"].items():
            lines.append(_prom_line("position_quantity", float(pos["quantity"]), {"symbol": symbol}))
            lines.append(_prom_line("realized_pnl", float(pos["realized_pnl"]), {"symbol": symbol}))
            lines.append(_prom_line("unrealized_pnl", float(pos["unrealized_pnl"]), {"symbol": symbol}))
        for symbol, feed in state["market"].items():
            lines.append(_prom_line("book_age_seconds", float(feed["book_age_s"]), {"symbol": symbol}))
            lines.append(_prom_line("book_resyncs_total", float(feed["resyncs"]), {"symbol": symbol}))
            lines.append(_prom_line("bar_gaps_backfilled_total", float(feed["gaps_backfilled"]), {"symbol": symbol}))
        for status, count in state["orders"]["orders_by_status"].items():
            lines.append(_prom_line("orders", float(count), {"status": status}))
        for reason, count in state["pretrade_rejections"].items():
            lines.append(_prom_line("pretrade_rejections_total", float(count), {"reason": reason}))
        return web.Response(text="\n".join(lines) + "\n", content_type="text/plain")
