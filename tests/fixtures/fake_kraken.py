"""Protocol-level Kraken Spot stand-in (REST public + private, WS v2 market data).

Evidence class: SIMULATED. Everything the client sees is shaped as Kraken
documents it (docs.kraken.com/api, checked 2026-11-24):

* private requests are authenticated exactly as Kraken does it - the
  ``API-Sign`` is recomputed and compared, and nonces must strictly increase;
* AddOrder validates pair, side, order type, volume (``ordermin``, lot
  decimals), price ticks, ``cl_ord_id`` (UUID or <= 18 chars, unique among
  open orders), ``oflags`` and ``deadline`` (RFC3339, now+2 s .. now+60 s;
  already elapsed -> ``EService:Deadline elapsed``);
* trades carry the venue ``cost`` rounded to the pair's ``cost_decimals``;
  balances move by that cost; ``oflags=fciq`` puts the fee in quote;
* ``TradesHistory`` / ``Ledgers`` / ``ClosedOrders`` / ``OpenOrders`` honour
  ``start`` (exclusive), ``end`` (inclusive), ``closetime`` and opaque
  ``with_cursor`` / ``cursor`` pagination (50 per page);
* ``BalanceEx`` reports ``balance`` and ``hold_trade``.

What Kraken does not document is modelled conservatively and marked
``ASSUMED`` - the Phase I-B conformance run is what confirms it: the error
text for an unknown order and a duplicate ``cl_ord_id``, the status of an
unfilled IOC (``canceled``), the cost rounding mode (half-even), and the
cursor format (opaque).

Fault injection (each a counter of remaining occurrences):
``fail_after_processing`` (order placed, answer is ``EService:Unavailable``),
``drop_after_processing`` (order placed, connection closed without answer),
``unavailable_before_processing`` (nothing placed), ``page_errors[path]``
(that endpoint answers ``EService:Unavailable``), ``repeat_cursor[path]``
(the cursor does not advance), ``cloudflare`` (HTML 503 body) and
``history_lag_seconds`` (a trade is invisible in TradesHistory for that long).
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import copy
import itertools
import json
import re
import time
import uuid
import zlib
from collections import defaultdict
from datetime import datetime, timezone
from decimal import ROUND_DOWN, ROUND_HALF_EVEN, Decimal
from typing import Any
from urllib.parse import parse_qsl

from aiohttp import WSMsgType, web

from data.feeds.live.kraken import canonical_symbol
from execution.exchange.kraken import sign

# The fake enforces no REST counter unless asked; unit tests run the client's
# limiter with an effectively unbounded decay so they stay fast.
SIM_RATE = {"rate_decay_per_second": 1e6}


class AllowAllAuthority:
    """SIMULATED unit tests of the adapter only: approves every request.
    Production paths use ``JournalAuthority`` (bound by ``OrderManager``)."""

    def authorize_submit(self, intent: Any) -> None:
        return None

    def authorize_cancel(self, venue: str, account: str, client_order_id: str) -> None:
        return None


ALLOW_ALL = AllowAllAuthority()


SECRET = base64.b64encode(b"fake-kraken-secret-for-tests-only-0123456789").decode()
API_KEY = "fake-key"
D = Decimal
FEE_RATE = {"maker": D("0.0025"), "taker": D("0.004")}

ASSET_PAIRS: dict[str, dict[str, Any]] = {
    "XXBTZUSD": {
        "altname": "XBTUSD", "wsname": "XBT/USD", "base": "XXBT", "quote": "ZUSD", "pair_decimals": 1,
        "cost_decimals": 5, "lot_decimals": 8, "lot_multiplier": 1, "ordermin": "0.00005", "costmin": "0.5",
        "tick_size": "0.1", "status": "online", "fees": [], "fees_maker": [],
    },
    "XETHZUSD": {
        "altname": "ETHUSD", "wsname": "ETH/USD", "base": "XETH", "quote": "ZUSD", "pair_decimals": 2,
        "cost_decimals": 5, "lot_decimals": 8, "lot_multiplier": 1, "ordermin": "0.002", "costmin": "0.5",
        "tick_size": "0.01", "status": "online", "fees": [], "fees_maker": [],
    },
}


def checksum(asks: list[tuple[str, str]], bids: list[tuple[str, str]]) -> int:
    fmt = lambda v: v.replace(".", "").lstrip("0")  # noqa: E731
    text = "".join(fmt(p) + fmt(q) for p, q in asks[:10]) + "".join(fmt(p) + fmt(q) for p, q in bids[:10])
    return zlib.crc32(text.encode()) & 0xFFFFFFFF


class _Reject(Exception):
    pass


class _Drop(Exception):
    pass


def _valid_cl_ord_id(value: str) -> bool:
    try:
        uuid.UUID(value)
        return True
    except ValueError:
        return 0 < len(value) <= 18 and value.isascii() and value.isprintable()


def _num(value: Decimal) -> str:
    return format(value.normalize(), "f") if value != 0 else "0.00000000"


class FakeKraken:
    def __init__(self, prices: dict[str, str] | None = None):
        self.prices = {k: D(v) for k, v in (prices or {"XXBTZUSD": "43210.1", "XETHZUSD": "2300.00"}).items()}
        self.balances: dict[str, Decimal] = defaultdict(lambda: D("0"), {"ZUSD": D("10000"), "XXBT": D("0"), "XETH": D("0")})
        self.orders: dict[str, dict[str, Any]] = {}
        self.trades: dict[str, dict[str, Any]] = {}
        self.ledger: dict[str, dict[str, Any]] = {}
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.signature_failures = 0
        self.last_nonce = 0
        self.clock_offset = 0.0
        self._ids = itertools.count(1)
        self._ts = 0.0
        # fault injection
        self.fail_after_processing = 0
        self.drop_after_processing = 0
        self.unavailable_before_processing = 0
        self.cloudflare = 0
        self.page_errors: dict[str, int] = defaultdict(int)
        self.repeat_cursor: dict[str, int] = defaultdict(int)
        self.history_lag_seconds = 0.0
        self.asset_pairs = copy.deepcopy(ASSET_PAIRS)  # what AssetPairs answers (tests may halt a pair)
        self.asset_pairs_unavailable = False
        self.mutate_add: Any = None
        self.rate_limit: tuple[float, float] | None = None  # (max, decay/s): enforce Kraken's REST counter
        self._rate = (0.0, time.monotonic())
        self.rate_violations = 0
        self.rewrite: dict[str, Any] = {}  # method -> fn(result) returning the whole payload sent back
        self.before: dict[str, Any] = {}  # method -> fn() run just before the venue answers it (races between endpoints)
        self.charge_fee_in_base = False  # fault: the venue charges the fee in base despite fciq (fciq is a request)
        self.key_can_withdraw = False  # AGENTS.md: trade + query keys only
        self.ignore_cursor: set[str] = set()  # methods that answer one page with a count, without a cursor
        self.corrupt: dict[str, Any] = {}  # method -> fn(records) mutating the answered records (malformed venue output)
        self.ws_bad_checksum = 0
        # market model for the runtime path: bars and the book follow a
        # deterministic trend on an optionally accelerated market clock
        self.t0 = time.time()
        self.speed = 1.0  # market seconds per real second (60 -> one 1m bar per second)
        self.drift_per_bar = D("0")
        self.base_prices = dict(self.prices)
        self.ws_period = 0.1
        self.ws_messages = 0
        self.ws_clients: list[web.WebSocketResponse] = []
        self.app = web.Application()
        self.app.add_routes([
            web.get("/0/public/Time", self._time),
            web.get("/0/public/AssetPairs", self._asset_pairs),
            web.get("/0/public/OHLC", self._ohlc),
            web.get("/0/public/Ticker", self._ticker),
            web.post("/0/private/{method}", self._private),
            web.get("/v2", self._ws),
        ])
        self._runner: web.AppRunner | None = None

    # ---------------------------------------------------------- lifecycle
    async def start(self) -> int:
        self._runner = web.AppRunner(self.app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "127.0.0.1", 0)
        await site.start()
        return site._server.sockets[0].getsockname()[1]  # type: ignore[union-attr]

    async def stop(self) -> None:
        for ws in list(self.ws_clients):
            await ws.close()
        if self._runner:
            await self._runner.cleanup()

    def now(self) -> float:
        # strictly increasing venue time so record ordering is total
        self._ts = max(self._ts + 1e-6, time.time() + self.clock_offset)
        return round(self._ts, 6)

    def _id(self, prefix: str) -> str:
        n = next(self._ids)
        return f"{prefix}{n:05d}-FAKE-{uuid.uuid5(uuid.NAMESPACE_URL, str(n)).hex[:6].upper()}"

    # ------------------------------------------------------------- public
    async def _time(self, request: web.Request) -> web.Response:
        t = self.now()
        return web.json_response({"error": [], "result": {"unixtime": int(t), "rfc1123": ""}})

    async def _asset_pairs(self, request: web.Request) -> web.Response:
        if self.asset_pairs_unavailable:
            return web.Response(status=503, text="unavailable")
        return web.json_response({"error": [], "result": self.asset_pairs})

    def market_time(self) -> float:
        return self.t0 + (time.time() - self.t0) * self.speed

    def trend_price(self, pid: str, at: float, step: int = 60) -> Decimal:
        bars = int((at - self.t0) // step)
        tick = D(ASSET_PAIRS[pid]["tick_size"])
        return (self.base_prices[pid] * (1 + self.drift_per_bar) ** bars).quantize(tick)

    async def _ticker(self, request: web.Request) -> web.Response:
        try:
            pid = self._pair_id(request.query.get("pair", ""))
        except _Reject as exc:
            return web.json_response({"error": [str(exc)]})
        asks, bids = self.book_levels(pid, 1)
        return web.json_response({"error": [], "result": {pid: {"a": [asks[0][0], "1", "1.000"], "b": [bids[0][0], "1", "1.000"], "c": [str(self.prices[pid]), "0.1"]}}})

    async def _ohlc(self, request: web.Request) -> web.Response:
        try:
            pid = self._pair_id(request.query.get("pair", ""))
        except _Reject as exc:
            return web.json_response({"error": [str(exc)]})
        step = int(request.query.get("interval", "1")) * 60
        now = self.market_time()
        current = int(now) // step * step
        rows = []
        for o in range(current - 720 * step + step, current + step, step):  # at most 720; the final row is the open candle
            close = self.trend_price(pid, o + step - 1, step)
            open_ = self.trend_price(pid, o - 1, step)
            hi, lo = max(open_, close), min(open_, close)
            rows.append([o, str(open_), str(hi), str(lo), str(close), str(close), "1.00000000", 3])
        return web.json_response({"error": [], "result": {pid: rows, "last": current - step}})

    # ------------------------------------------------------------ private
    async def _private(self, request: web.Request) -> web.StreamResponse:
        method = request.match_info["method"]
        path = f"/0/private/{method}"
        body = await request.text()
        params = dict(parse_qsl(body, keep_blank_values=True))
        self.requests.append((method, params))
        if self.cloudflare > 0:
            self.cloudflare -= 1
            return web.Response(status=503, text="<html><body>Cloudflare: origin unreachable</body></html>", content_type="text/html")
        nonce = params.get("nonce", "")
        try:
            expected = sign(path, nonce, body, SECRET)
        except (binascii.Error, ValueError):
            expected = ""
        if request.headers.get("API-Key") != API_KEY or request.headers.get("API-Sign") != expected:
            self.signature_failures += 1
            return web.json_response({"error": ["EAPI:Invalid key"]})
        if not nonce.isdigit() or int(nonce) <= self.last_nonce:
            return web.json_response({"error": ["EAPI:Invalid nonce"]})
        self.last_nonce = int(nonce)
        if self.page_errors[method] > 0:
            self.page_errors[method] -= 1
            return web.json_response({"error": ["EService:Unavailable"]})
        if self.rate_limit is not None and method not in ("AddOrder", "CancelOrder"):
            cap, decay = self.rate_limit
            level, at = self._rate
            now = time.monotonic()
            level = max(0.0, level - (now - at) * decay) + (2.0 if method in ("Ledgers", "TradesHistory", "QueryLedgers", "QueryTrades") else 1.0)
            if level > cap:
                self.rate_violations += 1
                self._rate = (level - (2.0 if method in ("Ledgers", "TradesHistory") else 1.0), now)
                return web.json_response({"error": ["EAPI:Rate limit exceeded"]})
            self._rate = (level, now)
        if method in self.before:
            self.before.pop(method)()
        handler = getattr(self, f"_p_{method}", None)
        if handler is None:
            return web.json_response({"error": ["EGeneral:Unknown method"]})
        try:
            result = handler(params)
        except _Reject as exc:
            return web.json_response({"error": [str(exc)]})
        except _Drop:
            assert request.transport is not None
            request.transport.close()  # processed, but no answer reaches the client
            raise
        if method in self.rewrite:  # adversarial venue answer: fn(result) -> full JSON payload
            return web.Response(text=json.dumps(self.rewrite[method](result), default=str), content_type="application/json")
        if method == "AddOrder" and self.fail_after_processing > 0:
            self.fail_after_processing -= 1
            return web.json_response({"error": ["EService:Unavailable"]})
        return web.Response(text=json.dumps({"error": [], "result": result}), content_type="application/json")

    def _pair_id(self, name: str) -> str:
        """REST names: the pair id or altname (``XXBTZUSD``, ``XBTUSD``)."""
        for pid, entry in ASSET_PAIRS.items():
            if name.upper() in (pid, entry["altname"]):
                return pid
        raise _Reject("EQuery:Unknown asset pair")

    def _ws_pair_id(self, symbol: str) -> str:
        """WS v2 symbols use canonical codes (``BTC/USD``) - I-B: confirm."""
        for pid, entry in ASSET_PAIRS.items():
            if canonical_symbol(entry["wsname"]) == symbol.replace("/", "").upper():
                return pid
        raise KeyError(symbol)

    # orders ----------------------------------------------------------
    def _p_AddOrder(self, p: dict[str, str]) -> dict[str, Any]:
        if self.mutate_add is not None:
            p = self.mutate_add(dict(p))  # fault: the venue executes something other than what was asked
        if self.unavailable_before_processing > 0:
            self.unavailable_before_processing -= 1
            raise _Reject("EService:Unavailable")
        pid = self._pair_id(p.get("pair", ""))
        spec = ASSET_PAIRS[pid]
        side, kind = p.get("type"), p.get("ordertype")
        if side not in ("buy", "sell") or kind not in ("market", "limit", "stop-loss", "stop-loss-limit"):
            raise _Reject("EGeneral:Invalid arguments")
        try:
            vol = D(p["volume"])
        except (KeyError, ArithmeticError):
            raise _Reject("EGeneral:Invalid arguments:volume") from None
        if vol.as_tuple().exponent < -spec["lot_decimals"]:  # type: ignore[operator]
            raise _Reject("EGeneral:Invalid arguments:volume")
        if vol < D(spec["ordermin"]):
            raise _Reject("EOrder:Order minimum not met")
        cl = p.get("cl_ord_id")
        if cl is not None:
            if "userref" in p or not _valid_cl_ord_id(cl):
                raise _Reject("EGeneral:Invalid arguments:cl_ord_id")
            if any(o["cl_ord_id"] == cl and o["status"] in ("pending", "open") for o in self.orders.values()):
                raise _Reject("EOrder:Duplicate cl_ord_id")  # ASSUMED wording
        tif = p.get("timeinforce", "GTC")
        if tif not in ("GTC", "IOC", "FOK", "GTD"):
            raise _Reject("EGeneral:Invalid arguments:timeinforce")
        oflags = set(filter(None, p.get("oflags", "").split(",")))
        if not oflags <= {"post", "fcib", "fciq", "nompp", "viqc"}:
            raise _Reject("EGeneral:Invalid arguments:oflags")
        if "deadline" in p:
            try:
                deadline = datetime.fromisoformat(p["deadline"].replace("Z", "+00:00")).timestamp()
            except ValueError:
                raise _Reject("EGeneral:Invalid arguments:deadline") from None
            now = time.time() + self.clock_offset
            if deadline <= now:
                raise _Reject("EService:Deadline elapsed")
            if not now + 2 <= deadline <= now + 60:
                raise _Reject("EGeneral:Invalid arguments:deadline")
        tick = D(spec["tick_size"])
        price = price2 = None
        if kind != "market":
            try:
                price = D(p["price"])
                price2 = D(p["price2"]) if kind == "stop-loss-limit" else None
            except (KeyError, ArithmeticError):
                raise _Reject("EGeneral:Invalid arguments:price") from None
            for value in filter(None, (price, price2)):
                if value <= 0 or value % tick != 0:
                    raise _Reject("EGeneral:Invalid arguments:price")
        reference = price2 or price or self.prices[pid]
        base, quote = spec["base"], spec["quote"]
        needed = vol * reference * (1 + FEE_RATE["taker"]) if side == "buy" else vol
        asset = quote if side == "buy" else base
        if needed > self.balances[asset] - self._held(asset):
            raise _Reject("EOrder:Insufficient funds")
        if p.get("validate") == "true":
            return {"descr": {"order": f"{side} {vol} {spec['altname']} @ {kind}"}}  # validated only, nothing placed
        txid = self._id("O")
        now = self.now()
        order = {
            "refid": None, "userref": 0, "cl_ord_id": cl, "status": "open", "opentm": now, "starttm": 0, "expiretm": 0,
            "descr": {"pair": spec["altname"], "type": side, "ordertype": kind, "price": str(price or 0), "price2": str(price2 or 0),
                      "leverage": "none", "order": f"{side} {vol} {spec['altname']} @ {kind}", "close": ""},
            "vol": f"{vol:.8f}", "vol_exec": "0.00000000", "cost": "0.00000", "fee": "0.00000", "price": "0.00000",
            "stopprice": str(price) if kind.startswith("stop") else "0.00000", "limitprice": str(price2 or price or 0),
            "misc": "", "oflags": ",".join(sorted(oflags)), "time_in_force": tif.lower(), "reason": None,
            "_pair": pid, "_tif": tif, "_triggered": False,
        }
        self.orders[txid] = order
        self._match(txid, taker=True)
        if self.drop_after_processing > 0:
            self.drop_after_processing -= 1
            raise _Drop()
        return {"descr": {"order": order["descr"]["order"]}, "txid": [txid]}

    def _held(self, asset: str) -> Decimal:
        held = D("0")
        for o in self.orders.values():
            if o["status"] != "open":
                continue
            spec = ASSET_PAIRS[o["_pair"]]
            remaining = D(o["vol"]) - D(o["vol_exec"])
            if o["descr"]["type"] == "buy" and asset == spec["quote"]:
                ref = D(o["descr"]["price2"]) or D(o["descr"]["price"]) or self.prices[o["_pair"]]
                held += remaining * ref * (1 + FEE_RATE["taker"])
            elif o["descr"]["type"] == "sell" and asset == spec["base"]:
                held += remaining
        return held

    def _match(self, txid: str, *, taker: bool) -> None:
        o = self.orders[txid]
        if o["status"] != "open":
            return
        pid, side, kind = o["_pair"], o["descr"]["type"], o["descr"]["ordertype"]
        market = self.prices[pid]
        if kind.startswith("stop") and not o["_triggered"]:
            trigger = D(o["descr"]["price"])
            if (side == "sell" and market <= trigger) or (side == "buy" and market >= trigger):
                o["_triggered"] = True
                taker = True
            else:
                return
        if kind in ("market", "stop-loss"):
            self._execute(txid, market, "taker")
            return
        limit = D(o["descr"]["price2"] if kind == "stop-loss-limit" else o["descr"]["price"])
        crosses = market <= limit if side == "buy" else market >= limit
        if crosses:
            self._execute(txid, market if taker else limit, "taker" if taker else "maker")
        elif o["_tif"] in ("IOC", "FOK"):
            self._close(txid, "canceled", "Immediate or cancel")  # ASSUMED: status of an unfilled IOC

    def _execute(self, txid: str, price: Decimal, liquidity: str) -> None:
        o = self.orders[txid]
        spec = ASSET_PAIRS[o["_pair"]]
        qty = D(o["vol"]) - D(o["vol_exec"])
        cost = (qty * price).quantize(D(1).scaleb(-spec["cost_decimals"]), rounding=ROUND_HALF_EVEN)  # ASSUMED rounding mode
        fee = (cost * FEE_RATE[liquidity]).quantize(D(1).scaleb(-spec["cost_decimals"]), rounding=ROUND_HALF_EVEN)
        base, quote = spec["base"], spec["quote"]
        side = o["descr"]["type"]
        now = self.now()
        trade_txid = self._id("T")
        flags = set(o["oflags"].split(","))
        in_base = self.charge_fee_in_base or ("fcib" in flags and "fciq" not in flags)
        base_fee = (fee / price).quantize(D(1).scaleb(-spec["lot_decimals"]), rounding=ROUND_HALF_EVEN) if in_base else D("0")
        quote_fee = D("0") if in_base else fee
        self.balances[base] += (qty if side == "buy" else -qty) - base_fee
        self.balances[quote] += (-cost if side == "buy" else cost) - quote_fee
        ledger_base, ledger_quote = self._id("L"), self._id("L")
        self.ledger[ledger_base] = {"refid": trade_txid, "time": now, "type": "trade", "subtype": "", "aclass": "currency", "asset": base,
                                    "amount": _num(qty if side == "buy" else -qty), "fee": _num(base_fee), "balance": _num(self.balances[base])}
        self.ledger[ledger_quote] = {"refid": trade_txid, "time": now, "type": "trade", "subtype": "", "aclass": "currency", "asset": quote,
                                     "amount": _num(-cost if side == "buy" else cost), "fee": _num(quote_fee), "balance": _num(self.balances[quote])}
        self.trades[trade_txid] = {
            "ordertxid": txid, "postxid": "", "pair": o["_pair"], "time": now, "type": side, "ordertype": o["descr"]["ordertype"],
            "price": str(price), "cost": str(cost), "fee": str(fee), "vol": f"{qty:.8f}", "margin": "0.00000", "misc": "",
            "maker": liquidity == "maker", "trade_id": next(self._ids), "ledgers": [ledger_base, ledger_quote],
        }
        executed = D(o["vol_exec"]) + qty
        total_cost = D(o["cost"]) + cost
        o.update(vol_exec=f"{executed:.8f}", cost=str(total_cost), fee=str(D(o["fee"]) + fee),
                 price=str((total_cost / executed).quantize(D("0.00001"), rounding=ROUND_DOWN)))
        self._close(txid, "closed", None)

    def _close(self, txid: str, status: str, reason: str | None) -> None:
        o = self.orders[txid]
        o.update(status=status, reason=reason, closetm=self.now())

    def deposit(self, asset: str, amount: str) -> str:
        """A funding movement (not a trade): balance and ledger entry. Returns the ledger id."""
        qty = D(amount)
        self.balances[asset] += qty
        lid = self._id("L")
        self.ledger[lid] = {"refid": self._id("Q"), "time": self.now(), "type": "deposit", "subtype": "", "aclass": "currency", "asset": asset,
                            "amount": _num(qty), "fee": _num(D("0")), "balance": _num(self.balances[asset])}
        return lid

    def set_price(self, pair: str, price: str) -> None:
        """Move the market; resting orders that now cross execute as maker,
        triggered stops as taker."""
        pid = self._pair_id(pair)
        self.prices[pid] = D(price)
        for txid, o in list(self.orders.items()):
            if o["_pair"] == pid:
                self._match(txid, taker=False)

    def fill_partially(self, txid: str, qty: str) -> None:
        """Execute part of a resting order at its limit (maker), leaving it open."""
        o = self.orders[txid]
        part, price = D(qty), D(o["descr"]["price"])
        vol = D(o["vol"])
        o["vol"] = f"{part + D(o['vol_exec']):.8f}"
        self._execute(txid, price, "maker")
        o.update(vol=f"{vol:.8f}", status="open", reason=None)
        o.pop("closetm", None)

    def _public(self, txid: str) -> dict[str, Any]:
        return {k: v for k, v in self.orders[txid].items() if not k.startswith("_")}

    def _p_QueryOrders(self, p: dict[str, str]) -> dict[str, Any]:
        wanted = [t for t in p.get("txid", "").split(",") if t]
        if not wanted or len(wanted) > 50:
            raise _Reject("EGeneral:Invalid arguments:txid")
        found = {t: self._public(t) for t in wanted if t in self.orders}
        if not found:
            raise _Reject("EOrder:Unknown order")  # ASSUMED wording
        return found

    def _p_CancelOrder(self, p: dict[str, str]) -> dict[str, Any]:
        if "cl_ord_id" in p:
            targets = [t for t, o in self.orders.items() if o["cl_ord_id"] == p["cl_ord_id"] and o["status"] == "open"]
        else:
            targets = [t for t in [p.get("txid", "")] if t in self.orders and self.orders[t]["status"] == "open"]
        if not targets:
            raise _Reject("EOrder:Unknown order")  # ASSUMED wording
        for t in targets:
            self._close(t, "canceled", "User requested")
        return {"count": len(targets), "pending": False}

    # history ---------------------------------------------------------
    def _window(self, p: dict[str, str], when: Any) -> bool:
        start, end = p.get("start"), p.get("end")
        for bound in (start, end):
            if bound is not None and not bound.lstrip("-").isdigit():
                raise _Reject("EGeneral:Invalid arguments:start/end must be integers")  # documented as integer
        t = D(str(when))
        return (start is None or t > D(start)) and (end is None or t <= D(end))

    def _page(self, method: str, key: str, records: list[tuple[str, dict[str, Any]]], p: dict[str, str]) -> dict[str, Any]:
        records.sort(key=lambda r: (-r[1]["_t"], r[0]))  # newest first, as Kraken lists
        clean = [(k, {f: v for f, v in r.items() if f != "_t"}) for k, r in records]
        if method in self.corrupt:
            self.corrupt[method](clean)
        if p.get("with_cursor") != "true" or method in self.ignore_cursor:
            return {key: dict(clean[:50]), "count": len(clean)}
        offset = int(base64.urlsafe_b64decode(p["cursor"]).decode()) if p.get("cursor") else 0
        chunk = clean[offset : offset + 50]
        # Documented: in cursor mode TradesHistory/ClosedOrders return count 0 and Ledgers null;
        # the cursor object is present only when more results are available.
        result: dict[str, Any] = {key: dict(chunk), "count": None if method == "Ledgers" else 0}
        if offset + 50 < len(clean):
            if self.repeat_cursor[method] > 0 and p.get("cursor"):
                self.repeat_cursor[method] -= 1
                result["cursor"] = {"next": p["cursor"]}  # fault: the cursor does not advance
            else:
                result["cursor"] = {"next": base64.urlsafe_b64encode(str(offset + 50).encode()).decode()}
        return result

    def _p_TradesHistory(self, p: dict[str, str]) -> dict[str, Any]:
        visible = time.time() + self.clock_offset - self.history_lag_seconds
        rows = [(k, {**t, "_t": t["time"]}) for k, t in self.trades.items() if t["time"] <= visible and self._window(p, t["time"])]
        return self._page("TradesHistory", "trades", rows, p)

    def _p_Ledgers(self, p: dict[str, str]) -> dict[str, Any]:
        rows = [(k, {**e, "_t": e["time"]}) for k, e in self.ledger.items() if self._window(p, e["time"])]
        return self._page("Ledgers", "ledger", rows, p)

    def _p_ClosedOrders(self, p: dict[str, str]) -> dict[str, Any]:
        field = {"open": "opentm", "close": "closetm"}.get(p.get("closetime", "both"))
        rows = []
        for txid, o in self.orders.items():
            if o["status"] in ("pending", "open") or ("cl_ord_id" in p and o["cl_ord_id"] != p["cl_ord_id"]):
                continue
            stamps = [o[field]] if field else [o["opentm"], o["closetm"]]
            if any(self._window(p, s) for s in stamps):
                rows.append((txid, {**self._public(txid), "_t": o["closetm"]}))
        return self._page("ClosedOrders", "closed", rows, p)

    def _p_OpenOrders(self, p: dict[str, str]) -> dict[str, Any]:
        rows = [(t, {**self._public(t), "_t": o["opentm"]}) for t, o in self.orders.items()
                if o["status"] in ("pending", "open") and ("cl_ord_id" not in p or o["cl_ord_id"] == p["cl_ord_id"])]
        if p.get("with_cursor") != "true":
            return {"open": dict((k, {f: v for f, v in r.items() if f != "_t"}) for k, r in rows)}
        return self._page("OpenOrders", "open", rows, p)

    def _p_WithdrawMethods(self, p: dict[str, str]) -> dict[str, Any]:
        if self.key_can_withdraw:
            return [{"asset": p.get("asset"), "method": "Bank", "network": None, "minimum": "1"}]  # type: ignore[return-value]
        raise _Reject("EGeneral:Permission denied")

    def _p_TradeVolume(self, p: dict[str, str]) -> dict[str, Any]:
        pid = self._pair_id(p.get("pair", ""))
        return {"currency": "ZUSD", "volume": "0.0000",
                "fees": {pid: {"fee": str(FEE_RATE["taker"] * 100), "minfee": "0.1000", "maxfee": "0.4000", "nextfee": None, "tiervolume": "0", "nextvolume": None}},
                "fees_maker": {pid: {"fee": str(FEE_RATE["maker"] * 100), "minfee": "0.0000", "maxfee": "0.2500", "nextfee": None, "tiervolume": "0", "nextvolume": None}}}

    def _p_BalanceEx(self, p: dict[str, str]) -> dict[str, Any]:
        out = {a: {"balance": _num(b), "hold_trade": _num(self._held(a))} for a, b in self.balances.items()}
        out["XXBT.F"] = {"balance": "0.5", "hold_trade": "0"}  # earn sub-balance: not spot-tradable
        return out

    # ----------------------------------------------------------------- ws
    def book_levels(self, pid: str, depth: int = 10) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
        spec = ASSET_PAIRS[pid]
        tick = D(spec["tick_size"])
        mid = self.prices[pid]
        q = lambda i: f"{D('0.5') + D(i) / 10:.8f}"  # noqa: E731
        asks = [(f"{mid + tick * (i + 1):.{spec['pair_decimals']}f}", q(i)) for i in range(depth)]
        bids = [(f"{mid - tick * (i + 1):.{spec['pair_decimals']}f}", q(i)) for i in range(depth)]
        return asks, bids

    async def _ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.ws_clients.append(ws)
        books: dict[str, tuple[dict[str, str], dict[str, str]]] = {}
        streamer = asyncio.create_task(self._stream(ws, books))
        try:
            async for msg in ws:
                if msg.type is not WSMsgType.TEXT:
                    continue
                req = json.loads(msg.data)
                if req.get("method") == "ping":
                    await ws.send_str(json.dumps({"method": "pong", "req_id": req.get("req_id"), "time_in": "", "time_out": ""}))
                elif req.get("method") == "unsubscribe" and req["params"]["channel"] == "book":
                    for symbol in req["params"]["symbol"]:
                        books.pop(symbol, None)
                elif req.get("method") == "subscribe" and req["params"]["channel"] == "book":
                    for symbol in req["params"]["symbol"]:
                        books[symbol] = await self.send_book_snapshot(ws, symbol, req["params"].get("depth", 10))
        finally:
            streamer.cancel()
            self.ws_clients.remove(ws)
        return ws

    async def _stream(self, ws: web.WebSocketResponse, books: dict[str, tuple[dict[str, str], dict[str, str]]]) -> None:
        """Book updates (changed and deleted levels, checksummed) as the trend moves."""
        while not ws.closed:
            await asyncio.sleep(self.ws_period)
            for symbol, (old_asks, old_bids) in list(books.items()):
                pid = self._ws_pair_id(symbol)
                self.set_price(pid, str(self.trend_price(pid, self.market_time() - 120)))  # quotes at or below the last two closed bars: tolerates a poller one bar behind under load
                asks, bids = self.book_levels(pid, len(old_asks) or 10)
                new_asks, new_bids = dict(asks), dict(bids)
                upd_a = [(p, "0") for p in old_asks if p not in new_asks] + [(p, q) for p, q in asks if old_asks.get(p) != q]
                upd_b = [(p, "0") for p in old_bids if p not in new_bids] + [(p, q) for p, q in bids if old_bids.get(p) != q]
                books[symbol] = (new_asks, new_bids)
                if upd_a or upd_b:
                    await self._send_book(ws, "update", symbol, upd_a, upd_b, checksum(asks, bids))

    async def send_book_snapshot(self, ws: web.WebSocketResponse, symbol: str, depth: int = 10) -> tuple[dict[str, str], dict[str, str]]:
        pid = self._ws_pair_id(symbol)
        asks, bids = self.book_levels(pid, depth)
        await self._send_book(ws, "snapshot", symbol, asks, bids, checksum(asks, bids))
        return dict(asks), dict(bids)

    async def _send_book(self, ws: web.WebSocketResponse, kind: str, symbol: str, asks: list[tuple[str, str]], bids: list[tuple[str, str]], crc: int) -> None:
        if self.ws_bad_checksum > 0:
            self.ws_bad_checksum -= 1
            crc ^= 1
        level = lambda lv: [{"price": "@" + p, "qty": "@" + q} for p, q in lv]  # noqa: E731
        stamp = datetime.fromtimestamp(time.time(), tz=timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        text = json.dumps({"channel": "book", "type": kind, "data": [{"symbol": symbol, "bids": level(bids), "asks": level(asks), "checksum": crc, "timestamp": stamp}]})
        self.ws_messages += 1
        await ws.send_str(re.sub(r'"@([0-9.]+)"', r"\1", text))  # exact decimal text, unquoted - as Kraken sends numbers
