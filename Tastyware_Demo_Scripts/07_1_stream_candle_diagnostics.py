"""Print bounded raw DXLink candle events, including snapshot and removal flags.

The purpose of this script is to understand the flags that sometimes get set in candles such as:
- TX_PENDING
- REMOVE_EVENT
- SNAPSHOT_BEGIN
- SNAPSHOT_END
- SNAPSHOT_SNIP
- SNAPSHOT_MODE

These get set in the candle events received from the raw market feed.

Run: .\\.venv\\Scripts\\python.exe .\\Tastyware_Demo_Scripts\\07_1_stream_candle_diagnostics.py
Requires Tasty_SECRET, Tasty_Refresh and TASTYTRADE_ENV=production.
"""

from __future__ import annotations

import asyncio
import math
import os
import re
from datetime import UTC, datetime, timedelta

from tastytrade.session import Session

try:
    from Tastyware_Demo_Scripts.collector_core import Observation, RawMarketStreamer, source_time
    from Tastyware_Demo_Scripts.demo_shared import (
        DemoConfigurationError, DemoHelperError, classify_failure, load_runtime_config,
        managed_async_resource, parse_bool, parse_positive_int, parse_timeout_seconds,
        run_callable_with_timeout,
    )
except ModuleNotFoundError as exc:
    if exc.name != "Tastyware_Demo_Scripts":
        raise
    from collector_core import Observation, RawMarketStreamer, source_time
    from demo_shared import (
        DemoConfigurationError, DemoHelperError, classify_failure, load_runtime_config,
        managed_async_resource, parse_bool, parse_positive_int, parse_timeout_seconds,
        run_callable_with_timeout,
    )


FLAGS = ((0x1, "TX_PENDING"), (0x2, "REMOVE_EVENT"), (0x4, "SNAPSHOT_BEGIN"),
         (0x8, "SNAPSHOT_END"), (0x10, "SNAPSHOT_SNIP"), (0x40, "SNAPSHOT_MODE"))


class CandleDiagnostic:
    def __init__(self, event_limit: int, from_time: datetime):
        self.event_limit = event_limit
        self.from_ms = round(from_time.timestamp() * 1000)
        self.done = asyncio.Event()
        self.count = 0
        self.suppressed = 0
        self.removals = 0
        self.snapshot = False
        self.snapshot_end_pending = False
        self.snapshot_complete = False
        self.previous_time: int | None = None

    def receive(self, observation: Observation) -> None:
        if self.count >= self.event_limit:
            self.suppressed += 1
            return
        fields = observation.fields
        flags = fields.get("event_flags")
        timestamp = fields.get("time")
        if not isinstance(flags, int) or isinstance(flags, bool) or flags < 0:
            raise ValueError("Invalid candle event flags in raw feed.")
        if not isinstance(timestamp, int) or isinstance(timestamp, bool):
            raise ValueError("Invalid candle timestamp in raw feed.")
        if flags & 0x4:
            self.snapshot = True
            self.snapshot_end_pending = False
            self.snapshot_complete = False
        phase = "snapshot" if self.snapshot else (
            "after_snapshot" if self.snapshot_complete else "unconfirmed"
        )
        if flags & (0x8 | 0x10):
            self.snapshot_end_pending = True
        if self.snapshot_end_pending and not flags & 0x1:
            self.snapshot = False
            self.snapshot_end_pending = False
            self.snapshot_complete = True
        self.count += 1
        if flags & 0x2:
            self.removals += 1
        direction = "first" if self.previous_time is None else (
            "older" if timestamp < self.previous_time else
            "newer" if timestamp > self.previous_time else "same"
        )
        self.previous_time = timestamp
        stamp = source_time(timestamp)
        names = [name for mask, name in FLAGS if flags & mask]
        unknown = flags & ~0x5F
        if unknown:
            names.append(f"UNKNOWN_0x{unknown:x}")
        values = " ".join(f"{key}={fields.get(key)!r}" for key in
                          ("open", "high", "low", "close", "volume"))
        print(
            f"event={self.count} received_utc={observation.received_at.isoformat()} "
            f"symbol={observation.symbol} phase={phase} time_ms={timestamp} "
            f"time_utc={stamp.isoformat() if stamp else 'unavailable'} "
            f"index={fields.get('index')!r} sequence={fields.get('sequence')!r} "
            f"flags=0x{flags:x} flags_decoded={','.join(names) or 'none'} "
            f"arrival_vs_previous={direction} from_time_delta_ms={timestamp - self.from_ms} "
            f"{values}", flush=True,
        )
        if self.count == self.event_limit:
            self.done.set()


async def run_diagnostic() -> int:
    config = load_runtime_config()
    symbol = (os.environ.get("TASTYTRADE_SYMBOL", "SPY").strip() or "SPY").upper()
    if not re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,19}", symbol):
        raise DemoConfigurationError("TASTYTRADE_SYMBOL must be an equity/ETF symbol.")
    interval = os.environ.get("TASTYTRADE_CANDLE_INTERVAL", "1m").strip()
    if interval not in ("1m", "5m"):
        raise DemoConfigurationError("TASTYTRADE_CANDLE_INTERVAL must be 1m or 5m.")
    days = parse_positive_int(os.environ.get("TASTYTRADE_CANDLE_LOOKBACK_DAYS"),
                              name="TASTYTRADE_CANDLE_LOOKBACK_DAYS", default=7)
    limit = parse_positive_int(os.environ.get("TASTYTRADE_CANDLE_EVENT_LIMIT"),
                               name="TASTYTRADE_CANDLE_EVENT_LIMIT", default=10000)
    timeout = parse_timeout_seconds(os.environ.get("TASTYTRADE_STREAM_TIMEOUT_SECONDS"), default=30)
    if days > 30 or limit > 50000 or not math.isfinite(timeout):
        raise DemoConfigurationError("Lookback must be 1-30 days, limit 1-50000, and timeout finite.")
    extended = parse_bool(os.environ.get("TASTYTRADE_CANDLE_EXTENDED_HOURS"), default=False)
    if not math.isfinite(config.timeout_seconds):
        raise DemoConfigurationError("TASTYTRADE_TIMEOUT_SECONDS must be finite.")

    async with asyncio.timeout(config.timeout_seconds) as connection:
        async with managed_async_resource(Session(
            provider_secret=config.client_secret, refresh_token=config.refresh_token
        )) as session:
            from_time = datetime.now(UTC) - timedelta(days=days)
            diagnostic = CandleDiagnostic(limit, from_time)
            async with RawMarketStreamer(session, diagnostic.receive) as streamer:
                connection.reschedule(None)
                print(
                    f"subscription symbol={symbol} interval={interval} "
                    f"from_utc={from_time.isoformat()} from_ms={diagnostic.from_ms} "
                    f"extended_hours={extended} event_limit={limit} timeout_seconds={timeout:g}",
                    flush=True,
                )
                try:
                    await run_callable_with_timeout(
                        "candle subscription", streamer.subscribe_candle, config.timeout_seconds,
                        [symbol], interval, from_time, extended,
                    )
                    try:
                        await asyncio.wait_for(diagnostic.done.wait(), timeout=timeout)
                        completion = "event_limit"
                    except TimeoutError:
                        completion = "timeout"
                finally:
                    connection.reschedule(asyncio.get_running_loop().time() + config.timeout_seconds)
                    await run_callable_with_timeout(
                        "candle unsubscription", streamer.unsubscribe_candle,
                        config.timeout_seconds, symbol, interval, extended,
                    )
                    print("unsubscription=sent", flush=True)
    print(
        f"completion={completion} events_printed={diagnostic.count} "
        f"removals={diagnostic.removals} snapshot_complete={diagnostic.snapshot_complete} "
        f"suppressed_after_limit={diagnostic.suppressed}", flush=True,
    )
    return 0 if diagnostic.count else 1


async def main() -> int:
    try:
        return await run_diagnostic()
    except DemoConfigurationError as exc:
        print(f"Candle diagnostic failed: {exc}")
    except DemoHelperError as exc:
        print(f"Candle diagnostic failed: {exc}")
    except Exception as exc:
        print(f"Candle diagnostic failed: {classify_failure(exc, 'candle diagnostic')}")
    return 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
