"""Load bounded DXFeed history and continue streaming on the same subscription.

``TastytradeAdapter`` owns the session and subscription, ``consume`` validates
and separates historical from live events, and ``ChartConsumer`` applies the
result to DearCyFi. ``StreamController`` owns the task and reports failures to
the GUI. This is a conservative test adapter, not a complete implementation
of DXFeed's indexed-event model or a guarantee of complete market history.
"""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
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


CANDLE_WEIGHT = 0.35


def trace(message: str) -> None:
    print(f"[DXFeed {datetime.now(UTC).isoformat(timespec='seconds')}] {message}", flush=True)


def safe_symbol(symbol: str) -> str:
    return re.sub(r"[^A-Za-z0-9./:_{}=,+-]", "?", symbol[:120])


@dataclass(frozen=True)
class StreamRequest:
    """Describe the instrument and bound bootstrap and live waiting times.

    ``lookback_days`` specifies the subscription's UTC start time, not a
    promise that the provider will return that much history. Bootstrap ends on
    a completed snapshot, a quiet period, or a deadline/event limit; live
    waiting uses ``idle_seconds``. Defaults are a 15-second bootstrap deadline,
    a 2-second quiet period, 10,000 received events, and 120 seconds of live
    inactivity.
    """

    symbol: str = "SPY"
    interval: str = "1m"
    lookback_days: int = 7
    bootstrap_seconds: float = 15
    quiet_seconds: float = 2
    event_limit: int = 10000
    idle_seconds: float = 120
    extended_trading_hours: bool = False

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[A-Z][A-Z0-9./-]{0,19}", self.symbol) or self.symbol.endswith("/USD"):
            raise StreamError("Enter an equity/ETF symbol; crypto pairs are not supported.")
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
    def event_symbol(self) -> str:
        session = "" if self.extended_trading_hours else ",tho=true"
        return f"{self.symbol}{{={self.interval}{session}}}"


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
    """Reject the wrong feed symbol, interval, or session; accept DXFeed's =m alias."""
    expected = request.event_symbol
    canonical = expected.replace("{=1m", "{=m", 1) if request.interval == "1m" else expected
    if event.event_symbol not in (expected, canonical):
        raise StreamError("Candle identity differs from the requested symbol/interval/session.")


def normalize(event: CandleEvent, request: StreamRequest) -> Candle:
    """Validate a data-bearing event and convert Unix milliseconds to seconds.

    Require interval-aligned positive timestamps, finite positive OHLC values
    with consistent bounds, and finite nonnegative volume. Missing volume is
    rejected rather than fabricated. Removal markers bypass this function;
    their OHLCV fields need not describe a candle.
    """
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
    """Sort history and keep the latest retained arrival per timestamp.

    At least two distinct candles are needed, and their median spacing must
    match the requested interval. Gaps are preserved rather than filled.
    """
    ordered = sorted({row.timestamp: row for row in rows}.values(), key=lambda row: row.timestamp)
    if len(ordered) < 2:
        raise StreamError("Insufficient history: need at least two candles. Try a longer lookback.")
    cadence = median(b.timestamp - a.timestamp for a, b in zip(ordered, ordered[1:]))
    if not math.isclose(cadence, request.seconds, abs_tol=1e-6):
        raise StreamError("History cadence does not match the chart interval; reload a denser history.")
    return ordered


class Axis(Protocol):
    def fit(self) -> None: ...
    min: float
    max: float


class Chart(Protocol):
    X1: Axis
    Y1: Axis
    def set_data(self, **kwargs) -> None: ...
    def check_last_candle(self, timestamp: float) -> tuple[bool, float | None]: ...
    def update_last_candle(self, **kwargs) -> None: ...
    def append_candle(self, **kwargs) -> None: ...


class ChartConsumer:
    """Load sorted history, then apply only safe incremental chart mutations."""

    def __init__(self, chart: Chart, request: StreamRequest):
        self.chart = chart
        self.request = request
        self.latest: Candle | None = None

    def load(self, rows: Sequence[Candle]) -> None:
        """Replace chart data and establish the latest candle for live updates."""
        history = ordered_history(rows, self.request)
        self.chart.set_data(
            dates=[row.timestamp for row in history],
            volume=[row.volume for row in history],
            **{name + "s": [getattr(row, name) for row in history]
               for name in ("open", "high", "low", "close")},
            candle_weight=CANDLE_WEIGHT,
        )
        self.latest = history[-1]
        window_start = max(history[0].timestamp, history[-1].timestamp - 5 * 24 * 60 * 60)
        window_end = history[-1].timestamp + self.request.seconds
        self.chart.X1.min = window_start
        self.chart.X1.max = window_end
        self.chart.Y1.fit()

    def apply(self, row: Candle) -> str:
        """Ignore duplicates, replace the current candle, or append a newer one.

        A revision replaces OHLCV, including volume; it is not accumulated.
        Newer timestamps may have gaps. An older timestamp could be a late
        backfill or correction, so stop without changing the chart and require
        a reload. Also require a reload if DearCyFi rejects the current-candle
        interval match.
        """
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
    """Bootstrap history, then forward live events from the same iterator.

    During bootstrap, retain normalized candles by DXFeed event index. A new
    SNAPSHOT_BEGIN (0x04) clears any previous bootstrap rows. SNAPSHOT_END
    (0x08) or SNAPSHOT_SNIP (0x10) ends the snapshot, but loading waits until
    TX_PENDING (0x01) is clear. Conflicting or unexpected end flags fail.
    REMOVE_EVENT (0x02) removes its index during a snapshot; an unknown index
    is a no-op. An observed start-boundary marker can combine removal and end
    flags with invalid OHLCV, so it is handled as a removal, not plotted.
    An end flag alone does not imply the event is a removal marker.

    Without an open snapshot or pending transaction, a quiet period, deadline,
    or event limit can also finish bootstrap if usable history was received.
    An incomplete snapshot or transaction at a limit fails instead. Retained
    rows are deduplicated by timestamp, sorted, and validated before
    ``on_history`` is called. Every result is labeled PARTIAL, including
    SNAPSHOT_END: it does not prove full market coverage. The same subscription
    then delivers events to ``on_candle``; there is no second subscription or
    automatic reconnect. SDK-decoded events are all this adapter can inspect;
    it cannot recover malformed events the SDK has already skipped.

    In live mode, removals and any nonzero flags require a reload rather than
    attempting indexed corrections. Invalid identity, data or flags, a closed
    feed, a live idle timeout, and callback errors stop consumption. One pending
    read remains active across quiet-period waits; on exit it is cancelled and
    awaited and the iterator is closed.
    """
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
    """Own Tastytrade authentication, DXLink subscription, and teardown."""

    async def run(self, request, on_history, on_candle, on_status) -> None:
        """Subscribe from the lookback start and consume until stopped or failed.

        Equities and ETFs request regular-hours candles by default; extended
        hours can be requested explicitly. Symbol validation checks syntax but
        does not verify the instrument type with the provider. The
        connection and subscribe operations are bounded by the configured
        timeout, which is disabled while consuming. After entering the
        subscription block, exit attempts a bounded unsubscribe, including on
        cancellation or failure; the streamer and session contexts then close.
        Sending a subscription does not establish that data will arrive.
        """
        from tastytrade.dxfeed import Candle as SDKCandle
        from tastytrade.session import Session
        from tastytrade.streamer import DXLinkStreamer

        config = load_runtime_config()
        trace(
            f"Start: symbol={request.symbol} interval={request.interval} lookback_days={request.lookback_days} "
            f"session={'extended-hours' if request.extended_trading_hours else 'regular-hours'} "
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
                async with DXLinkStreamer(session) as streamer:
                    connection.reschedule(None)
                    trace("DXLink connection opened.")
                    try:
                        start_time = datetime.now(UTC) - timedelta(days=request.lookback_days)
                        trace(
                            f"Subscribing: feed_symbol={safe_symbol(request.symbol)} "
                            f"expected_event_symbol={safe_symbol(request.event_symbol)} "
                            f"from_utc={start_time.isoformat(timespec='seconds')}."
                        )
                        async with asyncio.timeout(config.timeout_seconds):
                            await streamer.subscribe_candle(
                                [request.symbol], request.interval,
                                start_time,
                                extended_trading_hours=request.extended_trading_hours,
                            )
                        trace("Subscription request sent; this does not confirm data receipt.")
                        on_status("Collecting bounded history...")
                        await consume(streamer.listen(SDKCandle), request, on_history, on_candle, on_status)
                    finally:
                        trace("Unsubscribing and closing DXLink resources.")
                        connection.reschedule(asyncio.get_running_loop().time() + config.timeout_seconds)
                        async with asyncio.timeout(config.timeout_seconds):
                            await streamer.unsubscribe_candle(
                                request.symbol, request.interval, request.extended_trading_hours,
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
    """Serialize start/stop and run chart callbacks on the GUI's asyncio loop.

    The GUI explicitly starts, stops, or replaces a stream; there is no
    automatic reconnect. Failures leave retained chart data potentially stale
    and are reported via status and a warning without exposing SDK error text.
    """

    def __init__(self, chart, adapter, on_status, on_warning):
        self.chart = chart
        self.adapter = adapter
        self.on_status = on_status
        self.on_warning = on_warning
        self.task: asyncio.Task | None = None
        self.lock = asyncio.Lock()

    async def start(self, request: StreamRequest) -> None:
        """Start one task unless another is still running or stopping."""
        async with self.lock:
            if self.task is not None and not self.task.done():
                self.on_status("Stream already running or stopping.")
                return
            self.task = asyncio.create_task(self._run(request))

    async def stop(self) -> None:
        """Cancel and await the active task so its subscription can clean up."""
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
        """Bridge the adapter to the chart and surface non-cancellation failures."""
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
