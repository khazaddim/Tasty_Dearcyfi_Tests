import asyncio
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from .candle_stream import (
    CRYPTO_SYMBOLS, ChartConsumer, ReloadRequired, StreamController, StreamError,
    StreamRequest, TastytradeAdapter, consume, normalize, ordered_history,
)


REQUEST = StreamRequest(quiet_seconds=0.01, bootstrap_seconds=0.05)


def event(offset=0, **kwargs):
    values = dict(event_symbol=REQUEST.event_symbol, event_flags=0,
                  time=1800000000000 + offset * 60000,
                  index=1800000000000 + offset * 60000,
                  open=100, high=102, low=99, close=101, volume=50)
    values.update(kwargs)
    return SimpleNamespace(**values)


def row(offset=0):
    return normalize(event(offset), REQUEST)


class CandleTests(unittest.TestCase):
    def test_live_one_minute_symbol_normalization(self):
        request = replace(REQUEST, symbol="BTC/USD", streamer_symbol="BTC/USD:CXTALP")
        observed = event(event_symbol="BTC/USD:CXTALP{=m}", time=1796690460000,
                         event_flags=4)
        self.assertEqual(normalize(observed, request).timestamp, 1796690460)
        self.assertEqual(normalize(event(event_symbol=request.event_symbol), request), row())
        self.assertEqual(normalize(event(event_symbol="SPY{=m,tho=true}"), REQUEST), row())
        for symbol in ("BTC/USD:CXTALP{=5m}", "ETH/USD:CXTALP{=m}",
                       "BTC/USD:CXTALP{=m,tho=true}", "BTC/USD:CXTALP{=mm}"):
            with self.subTest(symbol=symbol), self.assertRaises(StreamError):
                normalize(event(event_symbol=symbol), request)
        with self.assertRaises(StreamError):
            normalize(observed, replace(request, interval="5m"))
        with self.assertRaises(StreamError):
            normalize(event(event_symbol="SPY{=m}"), REQUEST)

    def test_live_sdk_crypto_candle_missing_volume_is_rejected(self):
        from tastytrade.dxfeed import Candle as SDKCandle

        observed = SDKCandle(
            event_symbol="BTC/USD:CXTALP{=m}", event_time=0, event_flags=4,
            index=0, time=1796690460000, sequence=0, count=1,
            open="100", high="102", low="99", close="101", volume=None,
        )
        request = replace(REQUEST, symbol="BTC/USD", streamer_symbol="BTC/USD:CXTALP")
        with self.assertRaisesRegex(StreamError, "missing or nonnumeric"):
            normalize(observed, request)

    def test_normalization_and_validation(self):
        self.assertEqual(row().timestamp, 1800000000)
        for fields in ({"event_symbol": "QQQ{=1m,tho=true}"},
                       {"time": float("nan")}, {"time": 1800000000001},
                       {"open": 0}, {"high": 98}, {"volume": None},
                       {"volume": -1}, {"close": float("inf")}):
            with self.subTest(fields=fields), self.assertRaises(StreamError):
                normalize(event(**fields), REQUEST)

    def test_order_duplicates_and_sparse_cadence(self):
        revised = replace(row(), close=100)
        self.assertEqual(ordered_history([row(1), row(), revised], REQUEST), [revised, row(1)])
        for rows in ([row()], [row(), row(3)]):
            with self.assertRaises(StreamError):
                ordered_history(rows, REQUEST)

    def test_chart_mutations_and_older_warning(self):
        chart = MagicMock()
        chart.check_last_candle.return_value = (True, row(1).timestamp)
        consumer = ChartConsumer(chart, REQUEST)
        consumer.load([row(), row(1)])
        self.assertEqual(consumer.apply(row(1)), "duplicate")
        self.assertEqual(consumer.apply(replace(row(1), volume=70)), "revision")
        chart.update_last_candle.assert_called_once()
        self.assertEqual(consumer.apply(row(4)), "append")
        chart.append_candle.assert_called_once_with(timestamp=row(4).timestamp, **row(4).values())
        with self.assertRaisesRegex(ReloadRequired, "Older candle received"):
            consumer.apply(row(2))
        self.assertEqual(consumer.latest, row(4))


class AsyncStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_snapshot_boundary_loads_immediately_and_keeps_same_stream(self):
        from tastytrade.dxfeed import Candle as SDKCandle

        history, live, status = [], [], []
        boundary = SDKCandle.model_validate({
            "eventSymbol": "SPY{=m,tho=true}", "eventTime": 0, "eventFlags": 0xA,
            "index": 7714151610502348800, "time": 1796090884734, "sequence": 0,
            "count": 0, "open": "NaN", "high": "NaN", "low": "NaN",
            "close": "NaN", "volume": "NaN",
        })
        async def events():
            yield event(1, event_flags=4)
            yield event(0)
            yield boundary
            self.assertEqual(history, [[row(), row(1)]])
            yield event(2)
        with self.assertRaisesRegex(StreamError, "channel closed"):
            await consume(events(), replace(REQUEST, bootstrap_seconds=5, quiet_seconds=4, event_limit=3),
                          history.append, live.append, status.append)
        self.assertEqual(live, [row(2)])
        self.assertIn("PARTIAL (SNAPSHOT_END", status[0])

    async def test_snapshot_removes_matching_index_without_removing_same_time_other_index(self):
        history = []
        async def events():
            yield event(1, event_flags=4)
            yield event(0, index=10, volume=60)
            yield event(0, index=11, volume=70)
            yield event(0, index=11, event_flags=2, volume=None)
            yield event(index=12, time=1796090884734, event_flags=0xA, volume=None)
            await asyncio.Event().wait()
        with self.assertRaisesRegex(StreamError, "idle timeout"):
            await consume(events(), replace(REQUEST, bootstrap_seconds=1, idle_seconds=0.03),
                          history.append, lambda _: None, lambda _: None)
        self.assertEqual(history, [[replace(row(), volume=60), row(1)]])

    async def test_snapshot_end_waits_for_pending_transaction_and_snip_is_partial(self):
        history, status = [], []
        async def events():
            yield event(1, event_flags=4)
            yield event(0, event_flags=0x11)
            self.assertEqual(history, [])
            yield event(0, volume=90)
            self.assertEqual(history, [[replace(row(), volume=90), row(1)]])
            await asyncio.Event().wait()
        with self.assertRaisesRegex(StreamError, "idle timeout"):
            await consume(events(), replace(REQUEST, bootstrap_seconds=1, idle_seconds=0.03),
                          history.append, lambda _: None, status.append)
        self.assertIn("PARTIAL", status[0])
        self.assertIn("SNIP", status[0])

    async def test_snapshot_end_with_unfinished_transaction_times_out_without_loading(self):
        history = []
        async def events():
            yield event(1, event_flags=4)
            yield event(0, event_flags=0x9)
            await asyncio.Event().wait()
        with self.assertRaisesRegex(StreamError, "Incomplete snapshot/transaction"):
            await consume(events(), REQUEST, history.append, lambda _: None, lambda _: None)
        self.assertEqual(history, [])

    async def test_snapshot_marker_identity_empty_snapshot_and_live_removal(self):
        async def wrong_symbol():
            yield event(1, event_flags=4)
            yield event(0)
            yield event(event_symbol="QQQ{=m,tho=true}", event_flags=0xA, volume=None)
        with self.assertRaisesRegex(StreamError, "identity"):
            await consume(wrong_symbol(), REQUEST, lambda _: None, lambda _: None, lambda _: None)

        async def empty_snapshot():
            yield event(event_flags=0xE, volume=None)
        with self.assertRaisesRegex(StreamError, "Insufficient history"):
            await consume(empty_snapshot(), REQUEST, lambda _: None, lambda _: None, lambda _: None)

        applied = []
        async def live_removal():
            yield event(1, event_flags=4)
            yield event(0, event_flags=8)
            yield event(0, event_flags=2, volume=None)
        with self.assertRaises(ReloadRequired):
            await consume(live_removal(), REQUEST, lambda _: None, applied.append, lambda _: None)
        self.assertEqual(applied, [])

    async def test_canonical_crypto_symbols_through_bootstrap(self):
        request = replace(REQUEST, symbol="BTC/USD", streamer_symbol="BTC/USD:CXTALP")
        history = []
        async def events():
            yield event(1, event_symbol="BTC/USD:CXTALP{=m}", event_flags=4)
            yield event(0, event_symbol="BTC/USD:CXTALP{=m}", event_flags=8)
            await asyncio.Event().wait()
        with self.assertRaisesRegex(StreamError, "idle timeout"):
            await consume(events(), replace(request, bootstrap_seconds=1, idle_seconds=0.03),
                          history.append, lambda _: None, lambda _: None)
        self.assertEqual(history, [[row(), row(1)]])

    async def test_bootstrap_preserves_pending_read_and_live_transition(self):
        closed = asyncio.Event()
        loaded = asyncio.Event()
        history, live, status = [], [], []
        def on_history(rows):
            history.append(rows)
            loaded.set()

        async def events():
            try:
                yield event(1)
                yield event(0)
                yield event(0, volume=90)
                await loaded.wait()
                yield event(2)
            finally:
                closed.set()

        with self.assertRaisesRegex(StreamError, "channel closed"):
            await consume(events(), replace(REQUEST, bootstrap_seconds=2, quiet_seconds=0.05),
                          on_history, live.append, status.append)
        self.assertTrue(closed.is_set())
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0][0].volume, 90)
        self.assertEqual(live, [row(2)])
        self.assertIn("PARTIAL", status[0])

    async def test_event_limit_transition_and_cleanup(self):
        history, live = [], []
        async def events():
            yield event()
            yield event(1)
            yield event(2)
        with self.assertRaises(StreamError):
            await consume(events(), replace(REQUEST, event_limit=2),
                          history.append, live.append, lambda _: None)
        self.assertEqual(len(history[0]), 2)
        self.assertEqual(live, [row(2)])

    async def test_insufficient_and_incomplete_snapshot(self):
        for flags in (0, 4, 1):
            async def events():
                yield event(event_flags=flags)
                await asyncio.sleep(1)
            with self.subTest(flags=flags), self.assertRaises(StreamError):
                await consume(events(), REQUEST, lambda _: None, lambda _: None, lambda _: None)

    async def test_insufficient_history_diagnostics_report_counts_and_flags(self):
        for event_count in (0, 1):
            async def events():
                if event_count:
                    yield event(event_flags=0)
                await asyncio.sleep(1)

            with self.subTest(event_count=event_count), patch(
                "Tastyware_Demo_GUIs.candle_stream.trace"
            ) as trace:
                with self.assertRaisesRegex(StreamError, "Insufficient history"):
                    await consume(events(), REQUEST, lambda _: None, lambda _: None, lambda _: None)
                messages = "\n".join(call.args[0] for call in trace.call_args_list)
                self.assertIn(f"received_events={event_count}", messages)
                self.assertIn(f"unique_candles={event_count}", messages)
                self.assertIn("snapshot_open=False transaction_pending=False", messages)
                if event_count:
                    self.assertIn("time_ms=1800000000000 flags=0x0", messages)

    async def test_transaction_flags_cannot_mutate_live_chart(self):
        applied = []
        async def events():
            yield event()
            yield event(1)
            yield event(2, event_flags=1)
        with self.assertRaises(ReloadRequired):
            await consume(events(), replace(REQUEST, event_limit=2),
                          lambda _: None, applied.append, lambda _: None)
        self.assertEqual(applied, [])

    async def test_snapshot_waits_for_completion_before_loading(self):
        history = []
        async def events():
            yield event(1, event_flags=4 | 1)
            await asyncio.sleep(0.02)
            self.assertEqual(history, [])
            yield event(0, event_flags=8)
            await asyncio.Event().wait()
        with self.assertRaisesRegex(StreamError, "idle timeout"):
            await consume(events(), replace(REQUEST, bootstrap_seconds=1, idle_seconds=0.03),
                          history.append, lambda _: None, lambda _: None)
        self.assertEqual(history, [[row(), row(1)]])

    async def test_single_flight_stop_and_replacement(self):
        started, released = asyncio.Event(), asyncio.Event()
        class Adapter:
            async def run(self, request, history, candle, status):
                try:
                    started.set()
                    history([row(), row(1)])
                    await asyncio.Event().wait()
                finally:
                    released.set()
        chart, messages, warnings = MagicMock(), [], []
        controller = StreamController(chart, Adapter(), messages.append, warnings.append)
        await controller.start(REQUEST)
        await started.wait()
        old = controller.task
        await controller.start(REQUEST)
        self.assertIs(controller.task, old)
        await controller.stop()
        self.assertTrue(released.is_set())
        self.assertTrue(old.done())
        self.assertEqual(warnings, [])
        await controller.start(REQUEST)
        self.assertIsNot(controller.task, old)
        await controller.stop()

    async def test_older_event_shows_warning_and_disconnect_is_sanitized(self):
        for failure in (ReloadRequired("Older candle received; reload required."),
                        RuntimeError("secret-token")):
            class Adapter:
                async def run(self, *args):
                    raise failure
            messages, warnings = [], []
            controller = StreamController(MagicMock(), Adapter(), messages.append, warnings.append)
            with patch("Tastyware_Demo_GUIs.candle_stream.trace") as trace:
                await controller.start(REQUEST)
                await controller.task
            self.assertNotIn("secret-token", str(trace.call_args_list))
            self.assertEqual(len(warnings), 1)
            self.assertNotIn("secret-token", warnings[0])

    async def test_adapter_missing_credentials_never_constructs_session(self):
        with patch("Tastyware_Demo_GUIs.candle_stream.load_runtime_config",
                   side_effect=StreamError("Missing credentials")), \
             patch("tastytrade.session.Session") as session:
            with self.assertRaises(StreamError):
                await TastytradeAdapter().run(REQUEST, lambda _: None, lambda _: None, lambda _: None)
            session.assert_not_called()

    async def test_crypto_resolution_subscription_identity_and_cleanup(self):
        config = SimpleNamespace(client_secret="test", refresh_token="test", timeout_seconds=1)
        for symbol in CRYPTO_SYMBOLS:
            with self.subTest(symbol=symbol):
                request = replace(REQUEST, symbol=symbol)
                feed_symbol = symbol + ":TEST"
                session = MagicMock()
                session.__aenter__ = AsyncMock(return_value=session)
                session.__aexit__ = AsyncMock(return_value=False)
                streamer = MagicMock()
                streamer.__aenter__ = AsyncMock(return_value=streamer)
                streamer.__aexit__ = AsyncMock(return_value=False)
                streamer.subscribe_candle = AsyncMock()
                streamer.unsubscribe_candle = AsyncMock()

                async def check_feed(events, resolved, on_history, on_candle, on_status):
                    self.assertEqual(resolved.event_symbol, f"{feed_symbol}{{=1m}}")
                    self.assertEqual(normalize(event(event_symbol=resolved.event_symbol), resolved), row())
                    with self.assertRaises(StreamError):
                        normalize(event(event_symbol=request.event_symbol), resolved)
                    raise StreamError("Test stream ended")

                instrument = SimpleNamespace(symbol=symbol, active=True, streamer_symbol=feed_symbol)
                with patch("Tastyware_Demo_GUIs.candle_stream.load_runtime_config", return_value=config), \
                     patch("tastytrade.session.Session", return_value=session), \
                     patch("tastytrade.instruments.Cryptocurrency.get",
                           new=AsyncMock(return_value=[instrument])) as lookup, \
                     patch("tastytrade.streamer.DXLinkStreamer", return_value=streamer), \
                     patch("Tastyware_Demo_GUIs.candle_stream.consume", side_effect=check_feed):
                    with self.assertRaisesRegex(StreamError, "Test stream ended"):
                        await TastytradeAdapter().run(request, lambda _: None,
                                                      lambda _: None, lambda _: None)
                    lookup.assert_awaited_once_with(session, [symbol])
                    args, kwargs = streamer.subscribe_candle.call_args
                    self.assertEqual(args[:2], ([feed_symbol], "1m"))
                    self.assertTrue(kwargs["extended_trading_hours"])
                    streamer.unsubscribe_candle.assert_awaited_once_with(feed_symbol, "1m", True)
                    session.__aexit__.assert_awaited_once()

    async def test_unavailable_crypto_fails_before_subscription(self):
        config = SimpleNamespace(client_secret="test", refresh_token="test", timeout_seconds=1)
        session = MagicMock()
        session.__aenter__ = AsyncMock(return_value=session)
        session.__aexit__ = AsyncMock(return_value=False)
        request = replace(REQUEST, symbol="SOL/USD")
        for instruments in ([], [SimpleNamespace(symbol="SOL/USD", active=False, streamer_symbol="SOL")],
                            [SimpleNamespace(symbol="SOL/USD", active=True, streamer_symbol="")]):
            with patch("Tastyware_Demo_GUIs.candle_stream.load_runtime_config", return_value=config), \
                 patch("tastytrade.session.Session", return_value=session), \
                 patch("tastytrade.instruments.Cryptocurrency.get",
                       new=AsyncMock(return_value=instruments)), \
                 patch("tastytrade.streamer.DXLinkStreamer") as streamer:
                with self.assertRaisesRegex(StreamError, "No active streaming instrument"):
                    await TastytradeAdapter().run(request, lambda _: None,
                                                  lambda _: None, lambda _: None)
                streamer.assert_not_called()

    async def test_adapter_closes_resources_on_subscribe_failure_and_cancel(self):
        config = SimpleNamespace(client_secret="test", refresh_token="test", timeout_seconds=1)
        for fail in (True, False):
            session = MagicMock()
            session.__aenter__ = AsyncMock(return_value=session)
            session.__aexit__ = AsyncMock(return_value=False)
            streamer = MagicMock()
            streamer.__aenter__ = AsyncMock(return_value=streamer)
            streamer.__aexit__ = AsyncMock(return_value=False)
            streamer.subscribe_candle = AsyncMock(side_effect=RuntimeError("failed") if fail else None)
            streamer.unsubscribe_candle = AsyncMock()
            entered = asyncio.Event()
            async def read():
                entered.set()
                await asyncio.Event().wait()
                yield event()
            streamer.listen.return_value = read()
            with patch("Tastyware_Demo_GUIs.candle_stream.load_runtime_config", return_value=config), \
                 patch("tastytrade.session.Session", return_value=session), \
                 patch("tastytrade.streamer.DXLinkStreamer", return_value=streamer):
                task = asyncio.create_task(TastytradeAdapter().run(
                    REQUEST, lambda _: None, lambda _: None, lambda _: None))
                if fail:
                    with self.assertRaises(RuntimeError):
                        await task
                else:
                    await entered.wait()
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                streamer.unsubscribe_candle.assert_awaited_once()
                streamer.__aexit__.assert_awaited_once()
                session.__aexit__.assert_awaited_once()
            await streamer.listen.return_value.aclose()


class RealChartTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_chart_streaming_and_warning_popup(self):
        import dearcygui as dcg
        from .tastytrade_demo import TastytradeDemo
        app = TastytradeDemo()
        consumer = ChartConsumer(app.chart, REQUEST)
        try:
            consumer.load([row(), row(1)])
            consumer.apply(replace(row(1), volume=80))
            app.chart.collapse_time_chart_vec()
            consumer.apply(row(3))
            self.assertEqual(list(app.chart.candlestick_plot.source_dates),
                             [row().timestamp, row(1).timestamp, row(3).timestamp])
            self.assertEqual(app.chart.candlestick_plot.volumes[-2], 80)
            with self.assertRaises(ReloadRequired) as caught:
                consumer.apply(row())
            app.show_warning(str(caught.exception))
            self.assertTrue(app.warning.show)
            self.assertIn("Older candle", app.warning_text.value)
            app.dismiss()
            self.assertFalse(app.warning.show)
            for symbol in CRYPTO_SYMBOLS:
                button = dcg.Button(app.C, label=symbol, user_data=symbol, parent=app.warning)
                await dcg.Callback(app.select_crypto)(button, button, False)
                self.assertEqual(app.request().symbol, symbol)
                self.assertTrue(app.request().is_crypto)
                self.assertIsNone(app.controller.task)
        finally:
            await app.controller.stop()
            app.C.queue.shutdown()


if __name__ == "__main__":
    unittest.main()
