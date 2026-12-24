"""In-process Binance Spot stand-in speaking the real wire formats.

REST: /api/v3/exchangeInfo, /api/v3/depth, /api/v3/klines
WS:   /stream?streams=<sym>@trade/<sym>@depth@100ms/<sym>@kline_1m
The book is stateful: snapshots and diff updates are mutually consistent,
so the client's documented sync procedure is exercised for real.
"""
from __future__ import annotations

import asyncio
import random
import time
from decimal import Decimal

from aiohttp import web

TICK = Decimal("0.01")


class FakeBinance:
    def __init__(self, symbol: str = "BTCUSDT", price: float = 100.0, drift_per_bar: float = 0.004, seed: int = 3):
        self.symbol = symbol
        self.price = Decimal(str(price))
        self.drift = Decimal(str(drift_per_bar))
        self.rng = random.Random(seed)
        self.update_id = 1000
        self.bids: dict[Decimal, Decimal] = {}
        self.asks: dict[Decimal, Decimal] = {}
        self._rebuild()
        now_min = int(time.time() // 60) * 60
        self.next_bar_open = now_min  # first WS bar opens at the current minute
        self.ws_connections = 0
        self.app = web.Application()
        self.app.add_routes(
            [
                web.get("/api/v3/exchangeInfo", self.exchange_info),
                web.get("/api/v3/depth", self.depth),
                web.get("/api/v3/klines", self.klines),
                web.get("/stream", self.stream),
            ]
        )
        self.runner: web.AppRunner | None = None
        self.port: int | None = None

    def _rebuild(self) -> None:
        mid = self.price.quantize(TICK)
        self.bids = {mid - TICK * (i + 1): Decimal("2") for i in range(20)}
        self.asks = {mid + TICK * (i + 1): Decimal("2") for i in range(20)}

    async def start(self) -> int:
        self.runner = web.AppRunner(self.app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]
        return self.port

    async def stop(self) -> None:
        if self.runner:
            await self.runner.cleanup()

    # ------------------------------------------------------------------ REST
    async def exchange_info(self, request: web.Request) -> web.Response:
        return web.json_response(
            {
                "symbols": [
                    {
                        "symbol": self.symbol,
                        "status": "TRADING",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.01000000"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.00100000", "minQty": "0.00100000"},
                            {"filterType": "NOTIONAL", "minNotional": "5.00000000"},
                        ],
                    }
                ]
            }
        )

    async def depth(self, request: web.Request) -> web.Response:
        return web.json_response(
            {
                "lastUpdateId": self.update_id,
                "bids": [[str(p), str(q)] for p, q in sorted(self.bids.items(), reverse=True)],
                "asks": [[str(p), str(q)] for p, q in sorted(self.asks.items())],
            }
        )

    async def klines(self, request: web.Request) -> web.Response:
        limit = int(request.query.get("limit", "500"))
        rows = []
        price = float(self.price)
        for i in range(limit, 0, -1):
            open_ms = (self.next_bar_open - 60 * i) * 1000
            p = price * (1 + self.rng.uniform(-0.0006, 0.0006))
            rows.append([open_ms, f"{p:.2f}", f"{p * 1.001:.2f}", f"{p * 0.999:.2f}", f"{p:.2f}", "10", open_ms + 59_999, "0", 0, "0", "0", "0"])
        return web.json_response(rows)

    # -------------------------------------------------------------------- WS
    async def stream(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse(heartbeat=20)
        await ws.prepare(request)
        self.ws_connections += 1
        sym = self.symbol.lower()
        bar_open = self.price
        steps = 0
        try:
            while not ws.closed:
                await asyncio.sleep(0.05)
                steps += 1
                self.price *= 1 + self.drift / 10
                old_bids, old_asks = dict(self.bids), dict(self.asks)
                self._rebuild()
                updates_b = [[str(p), "0"] for p in old_bids if p not in self.bids] + [[str(p), str(q)] for p, q in self.bids.items()]
                updates_a = [[str(p), "0"] for p in old_asks if p not in self.asks] + [[str(p), str(q)] for p, q in self.asks.items()]
                first = self.update_id + 1
                self.update_id += 2
                now_ms = int(time.time() * 1000)
                await ws.send_json({"stream": f"{sym}@depth@100ms", "data": {"e": "depthUpdate", "E": now_ms, "s": self.symbol, "U": first, "u": self.update_id, "b": updates_b, "a": updates_a}})
                best_ask = min(self.asks)
                await ws.send_json({"stream": f"{sym}@trade", "data": {"e": "trade", "E": now_ms, "s": self.symbol, "t": steps, "p": str(best_ask), "q": "0.1", "T": now_ms, "m": False}})
                if steps % 10 == 0:  # one closed 1m bar every 10 steps (accelerated)
                    o, c = float(bar_open), float(self.price)
                    t = self.next_bar_open * 1000
                    await ws.send_json(
                        {"stream": f"{sym}@kline_1m", "data": {"e": "kline", "E": now_ms, "s": self.symbol, "k": {
                            "t": t, "T": t + 59_999, "s": self.symbol, "i": "1m", "o": f"{o:.2f}", "c": f"{c:.2f}",
                            "h": f"{max(o, c) * 1.0005:.2f}", "l": f"{min(o, c) * 0.9995:.2f}", "v": "10", "x": True}}}
                    )
                    self.next_bar_open += 60
                    bar_open = self.price
        except (ConnectionResetError, RuntimeError):
            pass
        return ws


async def wait_for(predicate, timeout: float = 10.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = await predicate()
        if result:
            return result
        await asyncio.sleep(interval)
    raise TimeoutError("condition not met")

