from __future__ import annotations

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from ops.alerts import AlertManager
from ops.health import HealthServer


def _state(**overrides):
    state = {
        "equity": "10050.5",
        "balances": {"USDT": "8000", "BTC": "0.02"},
        "positions": {"BTCUSDT": {"quantity": "0.02", "realized_pnl": "10", "unrealized_pnl": "40.5"}},
        "kill_switch": {"engaged": False, "reason": None},
        "orders": {"orders_by_status": {"filled": 3}, "open": 0},
        "pretrade_rejections": {"spread": 2},
        "market": {"BTCUSDT": {"book_synced": True, "book_age_s": 0.4, "resyncs": 1, "gaps_backfilled": 0}},
        "metrics": {"fills": 3, "reconcile_mismatches": 0, "equity": 10050.5},
    }
    state.update(overrides)
    return state


async def test_health_endpoints_report_ok_and_metrics():
    server = HealthServer(lambda: _state(), host="127.0.0.1", port=0, max_book_age_seconds=5)
    async with TestClient(TestServer(server.app)) as client:
        health = await client.get("/health")
        assert health.status == 200 and (await health.json())["status"] == "ok"
        text = await (await client.get("/metrics")).text()
        assert "vg_healthy 1" in text
        assert 'vg_balance{asset="BTC"} 0.02' in text
        assert 'vg_pretrade_rejections_total{reason="spread"} 2.0' in text
        state = await (await client.get("/state")).json()
        assert state["equity"] == "10050.5"


async def test_health_degrades_on_kill_switch_and_stale_book():
    state = _state(
        kill_switch={"engaged": True, "reason": "maximum drawdown reached"},
        market={"BTCUSDT": {"book_synced": True, "book_age_s": 12.0, "resyncs": 0, "gaps_backfilled": 0}},
    )
    server = HealthServer(lambda: state, host="127.0.0.1", port=0, max_book_age_seconds=5)
    async with TestClient(TestServer(server.app)) as client:
        response = await client.get("/health")
        body = await response.json()
        assert response.status == 503
        assert any("kill switch" in p for p in body["problems"])
        assert any("stale" in p for p in body["problems"])


async def test_alert_webhook_posts_and_dedupes():
    received = []

    async def hook(request):
        received.append(await request.json())
        return web.Response(status=200)

    app = web.Application()
    app.router.add_post("/hook", hook)
    async with TestServer(app) as server:
        async with TestClient(server) as client:
            alerts = AlertManager(client.session, str(server.make_url("/hook")), dedupe_seconds=60)
            await alerts("critical", "kill switch engaged", {"reason": "drawdown"})
            await alerts("critical", "kill switch engaged", {"reason": "drawdown"})  # deduped
            await alerts("warning", "feed degraded", {})
    assert len(received) == 2
    assert received[0]["severity"] == "critical" and "kill switch engaged" in received[0]["text"]
    assert alerts.sent == 2 and alerts.failed == 0


async def test_alert_without_webhook_only_logs(caplog):
    alerts = AlertManager(None, None)
    await alerts("error", "something", {"x": 1})
    assert any(r.getMessage() == "alert" for r in caplog.records)
