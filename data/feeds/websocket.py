from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Mapping
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)


class JsonWebSocketFeed:
    """Reconnectable JSON WebSocket transport with async backoff."""

    def __init__(
        self,
        session: aiohttp.ClientSession,
        url: str,
        subscription: Mapping[str, Any] | None = None,
    ):
        if not url.startswith(("wss://", "ws://")):
            raise ValueError("WebSocket URL must use ws:// or wss://")
        self.session = session
        self.url = url
        self.subscription = dict(subscription) if subscription else None

    async def messages(self) -> AsyncIterator[dict[str, Any]]:
        attempt = 0
        while True:
            try:
                async with self.session.ws_connect(
                    self.url, heartbeat=20, receive_timeout=60
                ) as socket:
                    attempt = 0
                    if self.subscription is not None:
                        await socket.send_json(self.subscription)
                    async for message in socket:
                        if message.type is aiohttp.WSMsgType.TEXT:
                            try:
                                payload = json.loads(message.data)
                            except json.JSONDecodeError:
                                logger.warning(
                                    "websocket_payload_rejected",
                                    extra={"url": self.url, "reason": "invalid JSON"},
                                )
                                continue
                            if isinstance(payload, dict):
                                yield payload
                        elif message.type in {
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        }:
                            break
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                logger.warning(
                    "websocket_disconnected",
                    extra={"url": self.url, "error": str(exc)},
                )
            attempt += 1
            await asyncio.sleep(min(2 ** min(attempt, 5), 30))
