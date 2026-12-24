from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal

from core.constants import OrderSide
from execution.order_state import Fill

_KNOWN_QUOTES = ("FDUSD", "USDT", "USDC", "TUSD", "BUSD", "DAI", "EUR", "USD", "TRY", "BTC", "ETH", "BNB")


@dataclass(frozen=True, slots=True)
class Instrument:
    symbol: str
    base: str
    quote: str

    @classmethod
    def parse(cls, symbol: str, overrides: Mapping[str, tuple[str, str]] | None = None) -> "Instrument":
        s = symbol.strip().upper()
        if overrides and s in overrides:
            base, quote = overrides[s]
            return cls(s, base.upper(), quote.upper())
        for quote in _KNOWN_QUOTES:
            if s.endswith(quote) and len(s) > len(quote):
                return cls(s, s[: -len(quote)], quote)
        raise ValueError(f"cannot infer base/quote for {symbol}; configure it explicitly")


@dataclass(slots=True)
class PositionState:
    symbol: str
    quantity: Decimal = Decimal("0")
    cost_basis: Decimal = Decimal("0")  # total quote spent on the open quantity, fees included
    realized_pnl: Decimal = Decimal("0")
    fees_quote: Decimal = Decimal("0")

    @property
    def average_cost(self) -> Decimal:
        return self.cost_basis / self.quantity if self.quantity > 0 else Decimal("0")

    def unrealized_pnl(self, mark: Decimal) -> Decimal:
        return self.quantity * mark - self.cost_basis


class Portfolio:
    """Deterministic spot accounting rebuilt from deposits and fills.

    * Asset balances move exactly as a venue's would: buy credits base and
      debits quote; sell the reverse; fees debit ``fee_asset``.
    * Average-cost P&L in quote currency. Fees charged in the base asset
      reduce the received quantity; fees in quote are added to cost (buys)
      or subtracted from proceeds (sells). Fees in a third asset (e.g. BNB)
      debit that asset and are tracked in ``third_party_fees`` (their quote
      value requires a mark and is not folded into realized P&L).
    """

    def __init__(self, instruments: Iterable[Instrument]):
        self.instruments = {i.symbol: i for i in instruments}
        self.balances: dict[str, Decimal] = defaultdict(lambda: Decimal("0"))
        self.positions: dict[str, PositionState] = {s: PositionState(s) for s in self.instruments}
        self.third_party_fees: dict[str, Decimal] = defaultdict(lambda: Decimal("0"))
        self._applied: set[str] = set()

    @property
    def fill_count(self) -> int:
        return len(self._applied)

    def deposit(self, asset: str, amount: Decimal) -> None:
        self.balances[asset.upper()] += amount

    def apply_fill(self, fill: Fill) -> bool:
        if fill.fill_id in self._applied:
            return False
        instrument = self.instruments.get(fill.symbol)
        if instrument is None:
            raise ValueError(f"fill for unconfigured instrument {fill.symbol}")
        position = self.positions[fill.symbol]
        base, quote = instrument.base, instrument.quote
        notional = fill.notional  # the venue's quote amount when it reports one
        fee_asset = fill.fee_asset.upper()

        if fill.side is OrderSide.BUY:
            self.balances[quote] -= notional
            self.balances[base] += fill.quantity
            received = fill.quantity
            cost = notional
            if fee_asset == base:
                received -= fill.fee
            elif fee_asset == quote:
                cost += fill.fee
                position.fees_quote += fill.fee
            else:
                self.third_party_fees[fee_asset] += fill.fee
            self.balances[fee_asset] -= fill.fee
            position.quantity += received
            position.cost_basis += cost
            if fee_asset == base:
                position.fees_quote += fill.fee * fill.price
        else:
            if fill.quantity > position.quantity:
                raise ValueError(f"sell fill {fill.fill_id} exceeds position {position.quantity}")
            self.balances[base] -= fill.quantity
            self.balances[quote] += notional
            proceeds = notional
            sold = fill.quantity
            if fee_asset == quote:
                proceeds -= fill.fee
                position.fees_quote += fill.fee
            elif fee_asset == base:
                sold += fill.fee
                position.fees_quote += fill.fee * fill.price
                if sold > position.quantity:
                    raise ValueError(f"sell fill {fill.fill_id} plus base fee exceeds position")
            else:
                self.third_party_fees[fee_asset] += fill.fee
            self.balances[fee_asset] -= fill.fee
            released_cost = position.average_cost * sold
            position.realized_pnl += proceeds - released_cost
            position.quantity -= sold
            position.cost_basis -= released_cost
            if position.quantity == 0:
                position.cost_basis = Decimal("0")
        self._applied.add(fill.fill_id)
        return True

    def equity(self, marks: Mapping[str, Decimal], quote: str) -> Decimal:
        """Value in ``quote``: quote balance plus every configured position at its mark."""
        value = self.balances.get(quote, Decimal("0"))
        for symbol, position in self.positions.items():
            if position.quantity == 0:
                continue
            instrument = self.instruments[symbol]
            if instrument.quote != quote:
                raise ValueError(f"{symbol} is not quoted in {quote}; cross-quote valuation is not supported")
            mark = marks.get(symbol)
            if mark is None:
                raise KeyError(f"no mark price for open position {symbol}")
            value += position.quantity * mark
        return value

    def gross_exposure(self, marks: Mapping[str, Decimal]) -> Decimal:
        return sum(
            (p.quantity * marks[s] for s, p in self.positions.items() if p.quantity > 0 and s in marks),
            Decimal("0"),
        )

    def nonzero_balances(self) -> dict[str, Decimal]:
        return {asset: amount for asset, amount in self.balances.items() if amount != 0}
