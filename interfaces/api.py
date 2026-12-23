from __future__ import annotations

from typing import Any

from core.app import TradingApp


class DecisionService:
    """Framework-independent application service for a future HTTP boundary."""

    def __init__(self, app: TradingApp):
        self.app = app

    def evaluate(self, payload: dict[str, Any]) -> dict[str, Any]:
        required = {"balance", "prices", "entry", "stop_loss"}
        missing = required.difference(payload)
        if missing:
            return {
                "ok": False,
                "error": f"missing fields: {', '.join(sorted(missing))}",
            }
        try:
            decision = self.app.run_once(
                balance=float(payload["balance"]),
                prices=payload["prices"],
                entry=float(payload["entry"]),
                stop_loss=float(payload["stop_loss"]),
                symbol=str(payload.get("symbol", "BTCUSDT")).upper(),
                risk_fraction=float(payload.get("risk_fraction", 0.01)),
                mark_price=(
                    float(payload["mark_price"])
                    if payload.get("mark_price") is not None
                    else None
                ),
                equity_history=payload.get("equity_history"),
            )
        except (TypeError, ValueError) as exc:
            return {"ok": False, "error": str(exc)}
        return {"ok": True, "decision": decision}
