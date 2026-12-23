from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp

from core.exceptions import ConfigurationError
from execution.orders import ExchangeRules

logger = logging.getLogger(__name__)


def _d(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed > 0 else None


def parse_binance_rules(info: Mapping[str, Any]) -> dict[str, ExchangeRules]:
    rules: dict[str, ExchangeRules] = {}
    for entry in info.get("symbols") or []:
        if not isinstance(entry, Mapping) or entry.get("status") != "TRADING":
            continue
        filters = {f.get("filterType"): f for f in entry.get("filters") or [] if isinstance(f, Mapping)}
        lot = filters.get("LOT_SIZE", {})
        price = filters.get("PRICE_FILTER", {})
        notional = filters.get("NOTIONAL") or filters.get("MIN_NOTIONAL") or {}
        step, min_qty, tick = _d(lot.get("stepSize")), _d(lot.get("minQty")), _d(price.get("tickSize"))
        if None in (step, min_qty, tick):
            continue
        rules[str(entry["symbol"]).upper()] = ExchangeRules(
            quantity_step=step, minimum_quantity=min_qty, minimum_notional=_d(notional.get("minNotional")) or Decimal("0"), tick_size=tick
        )
    return rules


def parse_bybit_rules(info: Mapping[str, Any]) -> dict[str, ExchangeRules]:
    rules: dict[str, ExchangeRules] = {}
    rows = ((info.get("result") or {}).get("list")) or []
    for entry in rows:
        if not isinstance(entry, Mapping) or entry.get("status") != "Trading":
            continue
        lot = entry.get("lotSizeFilter") or {}
        price = entry.get("priceFilter") or {}
        step, min_qty, tick = _d(lot.get("basePrecision")), _d(lot.get("minOrderQty")), _d(price.get("tickSize"))
        if None in (step, min_qty, tick):
            continue
        rules[str(entry["symbol"]).upper()] = ExchangeRules(
            quantity_step=step, minimum_quantity=min_qty, minimum_notional=_d(lot.get("minOrderAmt")) or Decimal("0"), tick_size=tick
        )
    return rules


def parse_kraken_rules(result: Mapping[str, Any]) -> dict[str, ExchangeRules]:
    """AssetPairs ``result`` -> rules keyed by canonical symbol (``XBT/USD`` -> ``BTCUSD``).

    lot step = 10^-lot_decimals; tick = tick_size (else 10^-pair_decimals);
    min qty = ordermin (base); min notional = costmin (quote). Only pairs with
    status ``online`` are tradable for this engine (cancel_only/post_only/
    limit_only/reduce_only would reject market or IOC orders).
    """
    rules: dict[str, ExchangeRules] = {}
    for entry in result.values():
        wsname = entry.get("wsname")
        if not wsname or entry.get("status") != "online":
            continue
        lot_decimals = entry.get("lot_decimals")
        if lot_decimals is None:
            continue
        step = Decimal(1).scaleb(-int(lot_decimals))
        tick = _d(entry.get("tick_size")) or (Decimal(1).scaleb(-int(entry["pair_decimals"])) if entry.get("pair_decimals") is not None else None)
        min_qty = _d(entry.get("ordermin"))
        if tick is None or min_qty is None:
            continue
        from data.feeds.live.kraken import canonical_symbol

        rules[canonical_symbol(wsname)] = ExchangeRules(  # XBT/USD -> BTCUSD
            quantity_step=step, minimum_quantity=min_qty, minimum_notional=_d(entry.get("costmin")) or Decimal("0"), tick_size=tick
        )
    return rules


def _parse_kraken_payload(payload: Mapping[str, Any], status: int = 200) -> dict[str, ExchangeRules]:
    from data.feeds.live.kraken import kraken_public_result

    return parse_kraken_rules(kraken_public_result(status, payload, "AssetPairs"))


async def fetch_public_rules(
    session: aiohttp.ClientSession, venue: str, symbols: Iterable[str], rest_base: str | None = None
) -> dict[str, ExchangeRules]:
    symbols = [s.upper() for s in symbols]
    parser: Callable[[Mapping[str, Any]], dict[str, ExchangeRules]]
    if venue == "binance":
        url = f"{(rest_base or 'https://api.binance.com').rstrip('/')}/api/v3/exchangeInfo"
        params: dict[str, str] = {"symbols": "[" + ",".join(f'"{s}"' for s in symbols) + "]"}
        parser = parse_binance_rules
    elif venue == "kraken":
        url = f"{(rest_base or 'https://api.kraken.com').rstrip('/')}/0/public/AssetPairs"
        params = {}  # all pairs: legacy codes (XBT, XDG) make a derived pair name unreliable; filtered below
        parser = _parse_kraken_payload
    elif venue == "bybit":
        url = f"{(rest_base or 'https://api.bybit.com').rstrip('/')}/v5/market/instruments-info"
        params = {"category": "spot"}
        parser = parse_bybit_rules
    else:
        raise ValueError(f"unsupported venue {venue}")
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15), allow_redirects=False) as response:
        if venue == "kraken":
            try:
                body = await response.json(content_type=None)
            except ValueError:
                body = None
            parsed = _parse_kraken_payload(body, response.status)  # strict: 200 + exact envelope, no redirect read
        else:
            response.raise_for_status()
            parsed = parser(await response.json(content_type=None))
    return {s: parsed[s] for s in symbols if s in parsed}


def resolve_rules(
    symbols: Iterable[str], fetched: Mapping[str, ExchangeRules], configured: Mapping[str, ExchangeRules]
) -> dict[str, ExchangeRules]:
    """Venue metadata wins; configured rules are the fallback. Missing both is fatal."""
    resolved: dict[str, ExchangeRules] = {}
    for symbol in symbols:
        if symbol in fetched:
            resolved[symbol] = fetched[symbol]
            if symbol in configured and configured[symbol] != fetched[symbol]:
                logger.warning("configured_rules_overridden_by_venue", extra={"symbol": symbol})
        elif symbol in configured:
            logger.warning("using_configured_rules", extra={"symbol": symbol})
            resolved[symbol] = configured[symbol]
        else:
            raise ConfigurationError(f"no exchange rules for {symbol}: venue metadata unavailable and none configured")
    return resolved
