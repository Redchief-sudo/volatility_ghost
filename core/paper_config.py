from __future__ import annotations

import os
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Mapping

import yaml

from core.config import AppConfig, load_config
from core.constants import RuntimeMode
from core.exceptions import ConfigurationError
from data.feeds.live.adapters import interval_seconds


def _section(raw: Mapping[str, Any], key: str, path: str, *, required: bool = True) -> Mapping[str, Any]:
    value = raw.get(key)
    if value is None and not required:
        return {}
    if not isinstance(value, Mapping):
        raise ConfigurationError(f"{path}.{key} must be a mapping")
    return value


def _dec(raw: Mapping[str, Any], key: str, path: str, *, default: Any = None, minimum: Decimal | None = Decimal("0"), strict_min: bool = False, maximum: Decimal | None = None) -> Decimal:
    value = raw.get(key, default)
    if value is None:
        raise ConfigurationError(f"{path}.{key} is required")
    if isinstance(value, bool):
        raise ConfigurationError(f"{path}.{key} must be numeric")
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ConfigurationError(f"{path}.{key} must be numeric") from exc
    if minimum is not None and (parsed < minimum or (strict_min and parsed == minimum)):
        raise ConfigurationError(f"{path}.{key} must be {'>' if strict_min else '>='} {minimum}")
    if maximum is not None and parsed > maximum:
        raise ConfigurationError(f"{path}.{key} must be <= {maximum}")
    return parsed


def _int(raw: Mapping[str, Any], key: str, path: str, default: int, minimum: int = 0) -> int:
    value = raw.get(key, default)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigurationError(f"{path}.{key} must be an integer")
    if value < minimum:
        raise ConfigurationError(f"{path}.{key} must be >= {minimum}")
    return value


@dataclass(frozen=True, slots=True)
class InstrumentConfig:
    symbol: str
    base: str
    quote: str
    tick_size: Decimal | None
    quantity_step: Decimal | None
    minimum_quantity: Decimal | None
    minimum_notional: Decimal | None

    @property
    def has_rules(self) -> bool:
        return None not in (self.tick_size, self.quantity_step, self.minimum_quantity, self.minimum_notional)


@dataclass(frozen=True, slots=True)
class SimulatorSettings:
    maker_fee_bps: Decimal
    taker_fee_bps: Decimal
    latency_ms: int
    fee_mode: str
    queue_participation: Decimal


@dataclass(frozen=True, slots=True)
class EntrySettings:
    atr_period: int
    stop_atr_multiple: Decimal
    take_profit_r: Decimal
    max_entry_slippage_bps: Decimal
    max_exit_slippage_bps: Decimal
    reentry_cooldown_bars: int
    trailing_stop: bool
    venue_stops: bool = True
    protective_stop_type: str = "stop_limit"
    protective_stop_limit_bps: Decimal = Decimal("50")
    stop_escalation_seconds: Decimal = Decimal("10")
    stop_replace_min_seconds: Decimal = Decimal("5")


@dataclass(frozen=True, slots=True)
class PreTradeSettings:
    max_order_notional: Decimal
    max_gross_exposure_fraction: Decimal
    max_spread_bps: Decimal
    max_book_age_seconds: Decimal
    price_band_bps: Decimal
    max_open_orders_per_symbol: int
    max_orders_per_minute: int


@dataclass(frozen=True, slots=True)
class OpsSettings:
    health_host: str
    health_port: int
    equity_interval_seconds: int
    reconcile_interval_seconds: int
    alert_webhook_env: str | None
    flatten_on_shutdown: bool
    flatten_on_kill: bool
    anomaly_threshold: Decimal
    log_config: Path | None
    # Single-writer ownership (VG-10)
    lease_seconds: Decimal = Decimal("30")
    request_deadline_seconds: Decimal = Decimal("10")
    checkpoint_interval_seconds: int = 60


@dataclass(frozen=True, slots=True)
class CheckpointSettings:
    """External checkpoint anchoring (VG-09/VG-16, IA-EXT-02).

    ``authority: service`` - production. Anchors are signed and appended by
    the separate signing service (persistence/signer_service.py) reached at
    ``signer_socket`` and served by uid ``signer_uid``. The runtime holds
    only the trusted root *public* keys; configuring a signing key or an
    anchor-log path here is refused.

    ``authority: local_simulated`` - SIMULATED evidence only (tests,
    deterministic simulation). The runtime signs with a key file it can read
    and appends to a local log; anchors are marked as such and a
    service-anchored ledger refuses them. Not an external authority."""

    authority: str
    trusted_keys_path: Path
    anchor_log_path: Path | None = None
    signing_key_path: Path | None = None
    signer_socket: Path | None = None
    signer_uid: int | None = None
    signer_timeout_seconds: float = 5.0
    ledger_id: str | None = None  # service: pins the ledger this deployment anchors
    # service over mutual TLS (signer on its own host) instead of a Unix socket
    signer_address: str | None = None
    signer_tls_ca: Path | None = None
    signer_tls_cert: Path | None = None
    signer_tls_key: Path | None = None
    signer_server_sha256: str | None = None
    # SIMULATED only: accept anchors from a signer whose key is an exportable file
    allow_exportable_signer_key: bool = False


@dataclass(frozen=True, slots=True)
class PaperConfig:
    app: AppConfig
    venue: str
    symbols: tuple[str, ...]
    interval: str
    warmup_bars: int
    quote_asset: str
    ledger_path: Path
    record_path: Path | None
    instruments: dict[str, InstrumentConfig]
    simulator: SimulatorSettings
    entries: EntrySettings
    pretrade: PreTradeSettings
    ops: OpsSettings
    checkpoint: CheckpointSettings
    venue_store_path: Path
    rest_base: str | None = None
    ws_base: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)


def default_venue_store_path(ledger_path: Path) -> Path:
    return ledger_path.with_name(ledger_path.stem + ".paper_venue.db")


def _checkpoint_settings(raw: Mapping[str, Any], cpp: str, ledger_path: Path) -> CheckpointSettings:
    authority = raw.get("authority")
    if authority not in ("service", "local_simulated"):
        raise ConfigurationError(f"{cpp}.authority must be 'service' (external signing service) or 'local_simulated' (SIMULATED evidence only)")

    def path(key: str) -> Path:
        if not raw.get(key):
            raise ConfigurationError(f"{cpp}.{key} is required with authority {authority}")
        value = Path(str(raw[key]))
        if value.resolve().parent == ledger_path.resolve().parent:
            raise ConfigurationError(f"{cpp}.{key} must not be in the ledger's directory (it is evidence against that ledger)")
        return value

    trusted = path("trusted_keys_path")
    if authority == "service":
        held = [k for k in ("signing_key_path", "anchor_log_path") if raw.get(k)]
        if held:
            raise ConfigurationError(f"{cpp}: {held} must not be configured with authority service: the runtime holds no private key and never writes the anchor log")
        exportable = raw.get("allow_exportable_signer_key")
        exportable = False if exportable is None else exportable
        if not isinstance(exportable, bool):
            raise ConfigurationError(f"{cpp}.allow_exportable_signer_key must be true or false")
        if raw.get("signer_address"):
            if raw.get("signer_socket") or raw.get("signer_uid") is not None:
                raise ConfigurationError(f"{cpp}: configure the signer either by signer_address (mutual TLS) or by signer_socket/signer_uid, not both")
            address = str(raw["signer_address"])
            host, _, port = address.rpartition(":")
            if not host or not port.isdigit():
                raise ConfigurationError(f"{cpp}.signer_address must be host:port")
            fp = str(raw.get("signer_server_sha256") or "").lower()
            if len(fp) != 64 or any(c not in "0123456789abcdef" for c in fp):
                raise ConfigurationError(f"{cpp}.signer_server_sha256 (the pinned signer certificate fingerprint) is required")
            timeout = raw.get("signer_timeout_seconds", 5.0)
            if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= 60:
                raise ConfigurationError(f"{cpp}.signer_timeout_seconds must be in (0, 60]")
            ledger_id = raw.get("ledger_id")
            return CheckpointSettings(
                "service", trusted, signer_timeout_seconds=float(timeout), ledger_id=ledger_id, signer_address=address,
                signer_tls_ca=path("signer_tls_ca"), signer_tls_cert=path("signer_tls_cert"), signer_tls_key=path("signer_tls_key"),
                signer_server_sha256=fp, allow_exportable_signer_key=exportable,
            )
        uid = raw.get("signer_uid")
        if isinstance(uid, bool) or not isinstance(uid, int) or uid < 0:
            raise ConfigurationError(f"{cpp}.signer_uid (the signing service's OS user id) is required")
        timeout = raw.get("signer_timeout_seconds", 5.0)
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= 60:
            raise ConfigurationError(f"{cpp}.signer_timeout_seconds must be in (0, 60]")
        ledger_id = raw.get("ledger_id")
        if ledger_id is not None and (not isinstance(ledger_id, str) or not ledger_id.strip()):
            raise ConfigurationError(f"{cpp}.ledger_id must be the ledger's identity string")
        return CheckpointSettings("service", trusted, signer_socket=path("signer_socket"), signer_uid=uid, signer_timeout_seconds=float(timeout), ledger_id=ledger_id,
                                  allow_exportable_signer_key=exportable)
    service_only = [k for k in ("signer_socket", "signer_uid", "ledger_id", "signer_address", "allow_exportable_signer_key") if raw.get(k) is not None]
    if service_only:
        raise ConfigurationError(f"{cpp}: {service_only} apply only to authority service")
    return CheckpointSettings("local_simulated", trusted, anchor_log_path=path("anchor_log_path"), signing_key_path=path("signing_key_path"))


def with_ledger(cfg: PaperConfig, ledger_path: Path) -> PaperConfig:
    """The same configuration against another ledger. The paper venue store
    and the anchor log both belong to exactly one ledger, so both move with it
    (the anchor log stays in the configured anchor directory)."""
    from dataclasses import replace

    checkpoint = cfg.checkpoint
    if checkpoint.anchor_log_path is not None:  # local log: one per ledger; the service keys entries by ledger id
        checkpoint = replace(checkpoint, anchor_log_path=checkpoint.anchor_log_path.parent / f"{ledger_path.stem}.anchors.jsonl")
    return replace(cfg, ledger_path=ledger_path, venue_store_path=default_venue_store_path(ledger_path), checkpoint=checkpoint)


def load_paper_config(path: Path) -> PaperConfig:
    app = load_config(path)
    if app.mode is not RuntimeMode.PAPER:
        raise ConfigurationError(f"paper runtime requires mode: paper (got {app.mode.value})")
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    paper = _section(raw, "paper", "config")
    p = "config.paper"

    venue = str(paper.get("venue", "")).lower()
    if venue not in {"binance", "bybit", "kraken"}:
        raise ConfigurationError(f"{p}.venue must be binance, bybit or kraken (market data source; paper execution is always simulated)")
    symbols_raw = paper.get("symbols")
    if not isinstance(symbols_raw, list) or not symbols_raw:
        raise ConfigurationError(f"{p}.symbols must be a non-empty list")
    symbols = tuple(dict.fromkeys(str(s).strip().upper() for s in symbols_raw))
    interval = str(paper.get("interval", ""))
    try:
        interval_seconds(interval)
    except ValueError as exc:
        raise ConfigurationError(f"{p}.interval: {exc}") from exc
    if venue == "kraken":
        from data.feeds.live.kraken import OHLC_MINUTES

        if interval not in OHLC_MINUTES:
            raise ConfigurationError(f"{p}.interval: Kraken publishes {sorted(OHLC_MINUTES)} bars only (got {interval})")
    quote = str(paper.get("quote_asset", "")).strip().upper()
    if not quote:
        raise ConfigurationError(f"{p}.quote_asset is required")

    instruments_raw = _section(paper, "instruments", p)
    instruments: dict[str, InstrumentConfig] = {}
    for symbol in symbols:
        spec = instruments_raw.get(symbol)
        if not isinstance(spec, Mapping):
            raise ConfigurationError(f"{p}.instruments.{symbol} is required (base/quote at minimum)")
        ip = f"{p}.instruments.{symbol}"
        base = str(spec.get("base", "")).upper()
        iq = str(spec.get("quote", "")).upper()
        if not base or not iq:
            raise ConfigurationError(f"{ip} requires base and quote")
        if iq != quote:
            raise ConfigurationError(f"{ip}.quote must equal paper.quote_asset ({quote}); cross-quote books are not supported")

        def opt(key: str, spec: Mapping[str, Any] = spec, ip: str = ip) -> Decimal | None:
            return _dec(spec, key, ip, strict_min=True) if spec.get(key) is not None else None

        instruments[symbol] = InstrumentConfig(symbol, base, iq, opt("tick_size"), opt("quantity_step"), opt("minimum_quantity"), opt("minimum_notional"))

    sim = _section(paper, "simulator", p)
    sp = f"{p}.simulator"
    simulator = SimulatorSettings(
        maker_fee_bps=_dec(sim, "maker_fee_bps", sp),
        taker_fee_bps=_dec(sim, "taker_fee_bps", sp),
        latency_ms=_int(sim, "latency_ms", sp, 50),
        fee_mode=str(sim.get("fee_mode", "received")),
        queue_participation=_dec(sim, "queue_participation", sp, default="1", strict_min=True, maximum=Decimal("1")),
    )
    if simulator.fee_mode not in {"received", "quote"}:
        raise ConfigurationError(f"{sp}.fee_mode must be received or quote")

    ent = _section(paper, "entries", p)
    ep = f"{p}.entries"
    entries = EntrySettings(
        atr_period=_int(ent, "atr_period", ep, 14, 2),
        stop_atr_multiple=_dec(ent, "stop_atr_multiple", ep, strict_min=True),
        take_profit_r=_dec(ent, "take_profit_r", ep, strict_min=True),
        max_entry_slippage_bps=_dec(ent, "max_entry_slippage_bps", ep),
        max_exit_slippage_bps=_dec(ent, "max_exit_slippage_bps", ep),
        reentry_cooldown_bars=_int(ent, "reentry_cooldown_bars", ep, 0),
        trailing_stop=bool(ent.get("trailing_stop", False)),
        venue_stops=bool(ent.get("venue_stops", True)),
        protective_stop_type=str(ent.get("protective_stop_type", "stop_limit")),
        protective_stop_limit_bps=_dec(ent, "protective_stop_limit_bps", ep, default="50"),
        stop_escalation_seconds=_dec(ent, "stop_escalation_seconds", ep, default="10"),
        stop_replace_min_seconds=_dec(ent, "stop_replace_min_seconds", ep, default="5"),
    )
    if entries.protective_stop_type not in {"stop_limit", "stop_market"}:
        raise ConfigurationError(f"{ep}.protective_stop_type must be stop_limit or stop_market")
    if entries.protective_stop_type == "stop_market" and venue == "bybit":
        raise ConfigurationError(f"{ep}.protective_stop_type stop_market is not supported on bybit spot; use stop_limit")

    pre = _section(paper, "pretrade", p)
    pp = f"{p}.pretrade"
    pretrade = PreTradeSettings(
        max_order_notional=_dec(pre, "max_order_notional", pp, strict_min=True),
        max_gross_exposure_fraction=_dec(pre, "max_gross_exposure_fraction", pp, strict_min=True, maximum=Decimal("1")),
        max_spread_bps=_dec(pre, "max_spread_bps", pp, strict_min=True),
        max_book_age_seconds=_dec(pre, "max_book_age_seconds", pp, strict_min=True),
        price_band_bps=_dec(pre, "price_band_bps", pp, strict_min=True),
        max_open_orders_per_symbol=_int(pre, "max_open_orders_per_symbol", pp, 2, 1),
        max_orders_per_minute=_int(pre, "max_orders_per_minute", pp, 30, 1),
    )

    ops_raw = _section(paper, "ops", p)
    op = f"{p}.ops"
    log_config = ops_raw.get("log_config")
    ops = OpsSettings(
        health_host=os.getenv("VG_HEALTH_HOST") or str(ops_raw.get("health_host", "127.0.0.1")),
        health_port=_int(ops_raw, "health_port", op, 8787, 0),
        equity_interval_seconds=_int(ops_raw, "equity_interval_seconds", op, 10, 1),
        reconcile_interval_seconds=_int(ops_raw, "reconcile_interval_seconds", op, 60, 1),
        alert_webhook_env=str(ops_raw["alert_webhook_env"]) if ops_raw.get("alert_webhook_env") else None,
        flatten_on_shutdown=bool(ops_raw.get("flatten_on_shutdown", False)),
        flatten_on_kill=bool(ops_raw.get("flatten_on_kill", True)),
        anomaly_threshold=_dec(ops_raw, "anomaly_threshold", op, default="8", strict_min=True),
        log_config=Path(log_config) if log_config else None,
        lease_seconds=_dec(ops_raw, "lease_seconds", op, default="30", strict_min=True),
        request_deadline_seconds=_dec(ops_raw, "request_deadline_seconds", op, default="10", strict_min=True, maximum=Decimal("60")),
        checkpoint_interval_seconds=_int(ops_raw, "checkpoint_interval_seconds", op, 60, 1),
    )
    if "ambiguous_order_settle_seconds" in ops_raw:
        raise ConfigurationError(
            f"{op}.ambiguous_order_settle_seconds was removed: ambiguous orders are resolved only by venue evidence past the venue finality rule (VG-02)"
        )

    ledger_path = Path(str(paper.get("ledger_path", "state/paper_ledger.db")))
    cp_raw = _section(paper, "checkpoint", p)
    checkpoint = _checkpoint_settings(cp_raw, f"{p}.checkpoint", ledger_path)
    venue_store_path = Path(str(paper.get("venue_store_path") or default_venue_store_path(ledger_path)))
    if venue_store_path.resolve() == ledger_path.resolve():
        raise ConfigurationError(f"{p}.venue_store_path must differ from ledger_path")

    record_path = paper.get("record_path")
    return PaperConfig(
        app=app,
        venue=venue,
        symbols=symbols,
        interval=interval,
        warmup_bars=_int(paper, "warmup_bars", p, 200, 1),
        quote_asset=quote,
        ledger_path=ledger_path,
        record_path=Path(str(record_path)) if record_path else None,
        instruments=instruments,
        simulator=simulator,
        entries=entries,
        pretrade=pretrade,
        ops=ops,
        checkpoint=checkpoint,
        venue_store_path=venue_store_path,
        rest_base=str(paper["rest_base"]) if paper.get("rest_base") else None,
        ws_base=str(paper["ws_base"]) if paper.get("ws_base") else None,
    )
