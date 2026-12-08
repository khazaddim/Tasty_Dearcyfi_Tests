"""Validated DXFeed candles and a single-subscription test adapter."""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from statistics import median
from typing import Protocol

from Tastyware_Demo_Scripts.demo_shared import (
    DemoConfigurationError,
    load_runtime_config,
    managed_async_resource,
)


class StreamError(Exception):
    """Safe, user-facing stream failure."""


class ReloadRequired(StreamError):
    """The chart cannot safely consume this event incrementally."""


CRYPTO_SYMBOLS = ("BTC/USD", "ETH/USD", "SOL/USD")


def trace(message: str) -> None:
    print(f"[DXFeed {datetime.now(UTC).isoformat(timespec='seconds')}] {message}", flush=True)


def safe_symbol(symbol: str) -> str:
    return re.sub(r"[^A-Za-z0-9./:_{}=,+-]", "?", symbol[:120])


@dataclass(frozen=True)
class StreamRequest:
    symbol: str = "SPY"
    interval: str = "1m"
    lookback_days: int = 7
    bootstrap_seconds: float = 15
    quiet_seconds: float = 2
    event_limit: int = 10000
    idle_seconds: float = 120
    streamer_symbol: str | None = None

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[A-Z][A-Z0-9./-]{0,19}", self.symbol):
            raise StreamError("Enter an equity/ETF symbol or BTC/USD, ETH/USD, SOL/USD.")
        if self.symbol.endswith("/USD") and not self.is_crypto:
            raise StreamError("Supported spot crypto symbols are BTC/USD, ETH/USD, and SOL/USD.")
        if self.interval not in ("1m", "5m"):
            raise StreamError("Supported intervals are 1m and 5m.")
        if not 1 <= self.lookback_days <= 30 or not 2 <= self.event_limit <= 50000:
            raise StreamError("Lookback must be 1-30 days; event limit must be 2-50000.")
        for value in (self.bootstrap_seconds, self.quiet_seconds, self.idle_seconds):
            if not math.isfinite(value) or value <= 0:
                raise StreamError("Timeouts must be finite and positive.")
        if self.quiet_seconds > self.bootstrap_seconds:
            raise StreamError("Quiet period must not exceed bootstrap timeout.")

    @property
    def seconds(self) -> int:
        return 60 if self.interval == "1m" else 300

    @property
    def is_crypto(self) -> bool:
        return self.symbol in CRYPTO_SYMBOLS

    @property
    def event_symbol(self) -> str:
        symbol = self.streamer_symbol or self.symbol
        session = "" if self.is_crypto else ",tho=true"
        return f"{symbol}{{={self.interval}{session}}}"


class CandleEvent(Protocol):
    event_symbol: str
    event_flags: int
    index: int
    time: int
    open: object
    high: object
    low: object
    close: object
    volume: object


@dataclass(frozen=True)
class Candle:
    timestamp: float
    open: float
    high: float
    low: float
    close: float
    volume: float

    def values(self) -> dict[str, float]:
        return {name: getattr(self, name) for name in ("open", "high", "low", "close", "volume")}


def validate_identity(event: CandleEvent, request: StreamRequest) -> None:
    expected = request.event_symbol
    canonical = expected.replace("{=1m", "{=m", 1) if request.interval == "1m" else expected
    if event.event_symbol not in (expected, canonical):
        raise StreamError("Candle identity differs from the requested symbol/interval/session.")


def normalize(event: CandleEvent, request: StreamRequest) -> Candle:
    validate_identity(event, request)
    try:
        timestamp = float(event.time) / 1000
        prices = [float(getattr(event, name)) for name in ("open", "high", "low", "close")]
        volume = float(event.volume)
    except (TypeError, ValueError, OverflowError) as exc:
        raise StreamError("Candle contains missing or nonnumeric timestamp/OHLCV.") from exc
    if not math.isfinite(timestamp) or timestamp <= 0:
        raise StreamError("Candle timestamp must be a positive UTC Unix timestamp.")
    if abs(timestamp / request.seconds - round(timestamp / request.seconds)) > 1e-6:
        raise StreamError("Candle timestamp is not aligned to the selected interval.")
    if not all(math.isfinite(p) and p > 0 for p in prices):
        raise StreamError("Candle prices must be finite and positive.")
    opening, high, low, close = prices
    if low > min(opening, close) or high < max(opening, close) or low > high:
        raise StreamError("Candle OHLC bounds are inconsistent.")
    if not math.isfinite(volume) or volume < 0:
        raise StreamError("Candle volume must be finite and nonnegative.")
    return Candle(timestamp, opening, high, low, close, volume)


def ordered_history(rows: Sequence[Candle], request: StreamRequest) -> list[Candle]:
    ordered = sorted({row.timestamp: row for row in rows}.values(), key=lambda row: row.timestamp)
    if len(ordered) < 2:
        raise StreamError("Insufficient history: need at least two candles. Try a longer lookback.")
    cadence = median(b.timestamp - a.timestamp for a, b in zip(ordered, ordered[1:]))
    if not math.isclose(cadence, request.seconds, abs_tol=1e-6):
        raise StreamError("History cadence does not match the chart interval; reload a denser history.")
    return ordered


class Axis(Protocol):
    def fit(self) -> None: ...


class Chart(Protocol):
    X1: Axis
    Y1: Axis
    def set_data(self, **kwargs) -> None: ...
    def check_last_candle(self, timestamp: float) -> tuple[bool, float | None]: ...
    def update_last_candle(self, **kwargs) -> None: ...
    def append_candle(self, **kwargs) -> None: ...


class ChartConsumer:
    def __init__(self, chart: Chart, request: StreamRequest):
        self.chart = chart
        self.request = request
        self.latest: Candle | None = None

    def load(self, rows: Sequence[Candle]) -> None:
        history = ordered_history(rows, self.request)
        self.chart.set_data(
            dates=[row.timestamp for row in history],
            volume=[row.volume for row in history],
            **{name + "s": [getattr(row, name) for row in history]
               for name in ("open", "high", "low", "close")},
        )
        self.latest = history[-1]
        self.chart.X1.fit()
        self.chart.Y1.fit()

    def apply(self, row: Candle) -> str:
        latest = self.latest
        if latest is None:
            raise StreamError("Load history before applying live candles.")
        if row.timestamp < latest.timestamp:
            incoming = datetime.fromtimestamp(row.timestamp, UTC).isoformat()
            current = datetime.fromtimestamp(latest.timestamp, UTC).isoformat()
            raise ReloadRequired(
                f"Older candle received: {incoming}; latest chart candle: {current}. "
                "It may be late history or a correction. Streaming stopped; chart unchanged "
                "and possibly stale. Reload to rebuild sorted history."
            )
        if row == latest:
            return "duplicate"
        if row.timestamp == latest.timestamp:
            matches, _ = self.chart.check_last_candle(row.timestamp)
            if not matches:
                raise ReloadRequired("Chart interval mismatch. Streaming stopped; reload required.")
            self.chart.update_last_candle(**row.values())
            action = "revision"
        else:
            self.chart.append_candle(timestamp=row.timestamp, **row.values())
            action = "append"
        self.latest = row
        return action


async def consume(
    events, request: StreamRequest,
    on_history: Callable[[Sequence[Candle]], None],
    on_candle: Callable[[Candle], None],
    on_status: Callable[[str], None],
) -> None:
    """Keep a pending read across quiet-period boundaries; never cancel the iterator."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + request.bootstrap_seconds
    rows: dict[int, Candle] = {}
    snapshot = False
    transaction = False
    snapshot_end: str | None = None
    live = False
    count = 0

    def finish_history(reason: str) -> None:
        nonlocal live
        history = ordered_history(list(rows.values()), request)
        trace(f"Bootstrap complete: reason={reason} unique_candles={len(history)}; history is partial.")
        on_history(history)
        on_status(f"Streaming; history PARTIAL ({reason}, not complete market coverage).")
        live = True

    trace(
        f"Bootstrap started: deadline={request.bootstrap_seconds:g}s "
        f"quiet={request.quiet_seconds:g}s limit={request.event_limit}; "
        f"expected_event_symbol={safe_symbol(request.event_symbol)}."
    )
    pending = asyncio.create_task(anext(events))
    try:
        while True:
            timeout = request.idle_seconds if live else min(
                max(0, deadline - loop.time()), request.quiet_seconds
            )
            done, _ = await asyncio.wait({pending}, timeout=timeout)
            if not done:
                if live:
                    trace(f"Live idle timeout after {request.idle_seconds:g}s; received_events={count}.")
                    raise StreamError("No candle received within idle timeout. Chart stale; reload to retry.")
                trace(
                    f"Bootstrap wait: elapsed={request.bootstrap_seconds - max(0, deadline - loop.time()):.1f}s "
                    f"received_events={count} retained_events={len(rows)} "
                    f"unique_candles={len({row.timestamp for row in rows.values()})} "
                    f"snapshot_open={snapshot} transaction_pending={transaction}."
                )
                if snapshot or transaction:
                    if loop.time() >= deadline:
                        raise StreamError("Incomplete snapshot/transaction at bootstrap timeout.")
                    continue
                if len({row.timestamp for row in rows.values()}) < 2 and loop.time() < deadline:
                    continue
                finish_history("quiet/timeout boundary")
                continue
            try:
                event = pending.result()
            except StopAsyncIteration as exc:
                raise StreamError("Candle channel closed. Chart stale; reload to retry.") from exc
            count += 1
            flags = event.event_flags
            if count <= 5 or count % 100 == 0:
                trace(
                    f"{'Live' if live else 'Bootstrap'} event #{count}: "
                    f"symbol={safe_symbol(event.event_symbol)} time_ms={event.time} flags=0x{flags:x}."
                )
            validate_identity(event, request)
            if flags & ~0x5F:
                raise StreamError("Unsupported candle event flags.")
            if live and flags & 0x2:
                raise ReloadRequired("Candle removal received. Streaming stopped; reload required.")
            if live and flags:
                raise ReloadRequired(
                    "Snapshot/transaction flags received during streaming. "
                    "Chart unchanged for this event; reload required."
                )
            if flags & 0x4:
                if rows:
                    rows.clear()
                    trace("New snapshot began; discarded previous bootstrap rows.")
                snapshot = True
                snapshot_end = None
            if flags & (0x8 | 0x10):
                if not snapshot or flags & 0x18 == 0x18:
                    raise StreamError("Unexpected or conflicting snapshot end flags.")
                snapshot_end = "SNAPSHOT_SNIP" if flags & 0x10 else "SNAPSHOT_END"
            transaction = bool(flags & 0x1)
            if flags & 0x2:
                if not snapshot:
                    raise ReloadRequired("Candle removal received. Streaming stopped; reload required.")
                if not isinstance(event.index, int) or isinstance(event.index, bool):
                    raise StreamError("Candle event index must be an integer.")
                rows.pop(event.index, None)
            else:
                row = normalize(event, request)
                if live:
                    on_candle(row)
                else:
                    if not isinstance(event.index, int) or isinstance(event.index, bool):
                        raise StreamError("Candle event index must be an integer.")
                    rows.pop(event.index, None)
                    rows[event.index] = row
            if not live and snapshot_end is not None and not transaction:
                snapshot = False
                finish_history(snapshot_end)
            if not live and (count >= request.event_limit or loop.time() >= deadline):
                reason = "event limit" if count >= request.event_limit else "deadline"
                trace(
                    f"Bootstrap {reason}: received_events={count} retained_events={len(rows)} "
                    f"unique_candles={len({row.timestamp for row in rows.values()})} "
                    f"snapshot_open={snapshot} transaction_pending={transaction}."
                )
                if snapshot or transaction:
                    raise StreamError("Bootstrap limit reached during snapshot/transaction.")
                finish_history("bootstrap limit reached")
            pending = asyncio.create_task(anext(events))
    finally:
        pending.cancel()
        try:
            await pending
        except (asyncio.CancelledError, StopAsyncIteration):
            pass
        await events.aclose()


class TastytradeAdapter:
    async def run(self, request, on_history, on_candle, on_status) -> None:
        from tastytrade.dxfeed import Candle as SDKCandle
        from tastytrade.instruments import Cryptocurrency
        from tastytrade.session import Session
        from tastytrade.streamer import DXLinkStreamer

        config = load_runtime_config()
        trace(
            f"Start: symbol={request.symbol} interval={request.interval} lookback_days={request.lookback_days} "
            f"session={'all-hours' if request.is_crypto else 'regular-hours'} "
            f"connection_timeout={config.timeout_seconds:g}s."
        )
        on_status("Connecting to Tastytrade DXLink...")
        # Retain timeout ownership around SDK task-group contexts, but disable its
        # deadline once connected so the stream itself can run indefinitely.
        async with asyncio.timeout(config.timeout_seconds) as connection:
            async with managed_async_resource(Session(
                provider_secret=config.client_secret, refresh_token=config.refresh_token
            )) as session:
                trace("Session opened.")
                if request.is_crypto:
                    on_status(f"Resolving {request.symbol} spot-crypto streaming symbol...")
                    instruments = await Cryptocurrency.get(session, [request.symbol])
                    instrument = next(
                        (item for item in instruments if item.symbol == request.symbol), None
                    )
                    if instrument is None or not instrument.active or not instrument.streamer_symbol:
                        raise StreamError(
                            f"No active streaming instrument for {request.symbol}. "
                            "Check Tastytrade crypto availability and market-data access."
                        )
                    request = replace(request, streamer_symbol=instrument.streamer_symbol)
                    trace(f"Crypto instrument resolved: {request.symbol} -> {safe_symbol(request.streamer_symbol)}.")
                    on_status(f"{request.symbol}: requesting all-hours candles via resolved feed symbol.")
                async with DXLinkStreamer(session) as streamer:
                    connection.reschedule(None)
                    trace("DXLink connection opened.")
                    try:
                        start_time = datetime.now(UTC) - timedelta(days=request.lookback_days)
                        trace(
                            f"Subscribing: feed_symbol={safe_symbol(request.streamer_symbol or request.symbol)} "
                            f"expected_event_symbol={safe_symbol(request.event_symbol)} "
                            f"from_utc={start_time.isoformat(timespec='seconds')}."
                        )
                        async with asyncio.timeout(config.timeout_seconds):
                            await streamer.subscribe_candle(
                                [request.streamer_symbol or request.symbol], request.interval,
                                start_time,
                                extended_trading_hours=request.is_crypto,
                            )
                        trace("Subscription request sent; this does not confirm data receipt.")
                        on_status("Collecting bounded history...")
                        await consume(streamer.listen(SDKCandle), request, on_history, on_candle, on_status)
                    finally:
                        trace("Unsubscribing and closing DXLink resources.")
                        connection.reschedule(asyncio.get_running_loop().time() + config.timeout_seconds)
                        async with asyncio.timeout(config.timeout_seconds):
                            await streamer.unsubscribe_candle(
                                request.streamer_symbol or request.symbol,
                                request.interval, request.is_crypto,
                            )
                        trace("Unsubscription request sent.")


def safe_failure(exc: Exception) -> str:
    if exc.__context__ is not None and isinstance(exc.__context__, ReloadRequired):
        return f"{exc.__context__} Cleanup also failed ({type(exc).__name__})."
    if isinstance(exc, (StreamError, DemoConfigurationError)):
        return str(exc)
    if isinstance(exc, BaseExceptionGroup):
        return "; ".join(safe_failure(child) for child in exc.exceptions if isinstance(child, Exception))
    return f"{type(exc).__name__}: provider/operation failed. Chart stale; check access and reload."


class StreamController:
    """Serializes lifecycle; all callbacks run on the GUI's asyncio loop."""

    def __init__(self, chart, adapter, on_status, on_warning):
        self.chart = chart
        self.adapter = adapter
        self.on_status = on_status
        self.on_warning = on_warning
        self.task: asyncio.Task | None = None
        self.lock = asyncio.Lock()

    async def start(self, request: StreamRequest) -> None:
        async with self.lock:
            if self.task is not None and not self.task.done():
                self.on_status("Stream already running or stopping.")
                return
            self.task = asyncio.create_task(self._run(request))

    async def stop(self) -> None:
        async with self.lock:
            task = self.task
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            self.task = None
            self.on_status("Stopped. Retained chart is not live.")

    async def _run(self, request: StreamRequest) -> None:
        consumer = ChartConsumer(self.chart, request)

        def candle(row):
            action = consumer.apply(row)
            self.on_status(f"Streaming {request.symbol}: {action}; history PARTIAL.")

        try:
            await self.adapter.run(request, consumer.load, candle, self.on_status)
            raise StreamError("Feed ended. Chart stale; reload to retry.")
        except asyncio.CancelledError:
            trace("Stream cancelled.")
            raise
        except Exception as exc:
            # UI boundary: never expose SDK exception text (may include tokens).
            message = safe_failure(exc)
            trace(f"Stream stopped: {message}")
            self.on_status(message)
            self.on_warning(message)
