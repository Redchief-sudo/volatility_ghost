from __future__ import annotations

import asyncio
import logging
import os
import time
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)


class AlertManager:
    """Structured alerts: always logged; optionally POSTed to a webhook.

    The webhook body is ``{"text": ..., "severity": ..., "title": ..., "detail": {...}}``,
    accepted as-is by Slack incoming webhooks and generic JSON receivers
    (Discord accepts it when ``discord=True``, which adds ``content``).
    Identical alerts are suppressed for ``dedupe_seconds``.
    """

    def __init__(
        self,
        session: aiohttp.ClientSession | None,
        webhook_url: str | None,
        *,
        service: str = "volatility_ghost",
        dedupe_seconds: float = 300.0,
        discord: bool = False,
    ):
        self.session = session
        self.webhook_url = webhook_url
        self.service = service
        self.dedupe_seconds = dedupe_seconds
        self.discord = discord
        self._last_sent: dict[tuple[str, str], float] = {}
        self.sent = 0
        self.failed = 0

    @classmethod
    def from_env(cls, session: aiohttp.ClientSession | None, env_name: str | None, **kwargs: Any) -> "AlertManager":
        url = os.getenv(env_name, "").strip() if env_name else ""
        if env_name and not url:
            logger.warning("alert_webhook_not_configured", extra={"env": env_name})
        return cls(session, url or None, discord="discord.com" in url, **kwargs)

    async def __call__(self, severity: str, title: str, detail: dict[str, Any]) -> None:
        log = logger.error if severity in {"critical", "error"} else logger.warning
        log("alert", extra={"severity": severity, "title": title, "detail": detail})
        if self.webhook_url is None or self.session is None:
            return
        key = (severity, title)
        now = time.monotonic()
        if now - self._last_sent.get(key, -1e18) < self.dedupe_seconds:
            return
        self._last_sent[key] = now
        text = f"[{severity.upper()}] {self.service}: {title} {detail}"
        body: dict[str, Any] = {"text": text, "severity": severity, "title": title, "detail": detail, "service": self.service}
        if self.discord:
            body["content"] = text[:1900]
        try:
            async with self.session.post(self.webhook_url, json=body, timeout=aiohttp.ClientTimeout(total=5)) as response:
                if response.status >= 300:
                    self.failed += 1
                    logger.warning("alert_webhook_failed", extra={"status": response.status})
                else:
                    self.sent += 1
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            self.failed += 1
            logger.warning("alert_webhook_error", extra={"error": str(exc)})
