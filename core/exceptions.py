from __future__ import annotations


class VolatilityGhostError(Exception):
    """Base exception for startup and boundary failures."""


class ConfigurationError(VolatilityGhostError):
    """Raised when configuration is absent, malformed, or unsafe."""


class MarketDataError(VolatilityGhostError):
    """Raised when external market data violates the normalized contract."""


class ExecutionError(VolatilityGhostError):
    """Raised at an execution boundary before an order can be accepted."""
