"""Launch with: python -m Tastyware_Demo_GUIs.tastytrade_demo."""

import argparse
import asyncio
from datetime import UTC, datetime, timedelta

import dearcygui as dcg
from dearcyfi import DearCyFi
from dearcygui.utils.asyncio_helpers import AsyncPoolExecutor, run_viewport_loop

from .candle_stream import StreamController, StreamError, StreamRequest, TastytradeAdapter


class TastytradeDemo:
    def __init__(self):
        self.C = dcg.Context()
        self.C.queue = AsyncPoolExecutor(asyncio.get_running_loop())
        self.C.viewport.initialize(width=1400, height=900)
        self.C.viewport.wait_for_input = True
        with dcg.Window(self.C, label="Tastytrade DXFeed streaming test", primary=True):
            with dcg.HorizontalLayout(self.C):
                with dcg.ChildWindow(self.C, width=310, height="filly"):
                    dcg.Text(self.C, value="Read-only equity/ETF candle test", wrap=290)
                    self.symbol = dcg.InputText(self.C, label="Symbol", value="SPY",
                                                callback=self.selection_changed)
                    self.interval = dcg.RadioButton(self.C, label="Interval",
                                                    items=["1m", "5m"], value="1m",
                                                    callback=self.selection_changed)
                    self.extended_hours = dcg.Checkbox(self.C, label="Include extended hours",
                                                       value=False, callback=self.selection_changed)
                    self.lookback = dcg.Slider(self.C, label="Lookback days", value=7,
                                               min_value=1, max_value=30, print_format="%.0f",
                                               callback=self.selection_changed)
                    dcg.Button(self.C, label="Start", callback=self.start)
                    dcg.Button(self.C, label="Stop", callback=self.stop)
                    dcg.Button(self.C, label="Reload / restart", callback=self.reload)
                    self.status = dcg.Text(self.C, value="Stopped. Start explicitly to connect.", wrap=290)
                    dcg.Text(self.C, value="History is PARTIAL. No automatic reconnect. "
                             "Older candles stop the stream and require reload.", wrap=290)
                self.chart = DearCyFi(self.C, label="Candles", width="fillx", height="filly",
                                       has_box_select=True)
        now = datetime.now(UTC)
        self.chart.X1.no_initial_fit = True
        self.chart.X1.min = (now - timedelta(days=5)).timestamp()
        self.chart.X1.max = now.timestamp()
        with dcg.Window(self.C, label="Stream stopped - chart may be stale",
                        modal=True, show=False, width=620, height=280) as self.warning:
            self.warning_text = dcg.Text(self.C, value="", wrap=590)
            dcg.Button(self.C, label="Reload sorted history / restart", callback=self.reload)
            dcg.Button(self.C, label="Dismiss (remain stopped)", callback=self.dismiss)
        self.controller = StreamController(self.chart, TastytradeAdapter(), self.set_status, self.show_warning)

    def set_status(self, text):
        self.status.value = text
        self.C.viewport.wake()

    def show_warning(self, text):
        self.warning_text.value = text
        self.warning.show = True
        self.C.viewport.wake()

    def dismiss(self, *args):
        self.warning.show = False

    def request(self):
        return StreamRequest(symbol=self.symbol.value.strip().upper(),
                             interval=self.interval.value, lookback_days=int(self.lookback.value),
                             extended_trading_hours=self.extended_hours.value)

    async def start(self, *args):
        try:
            request = self.request()
        except StreamError as exc:
            self.set_status(str(exc))
            self.show_warning(str(exc))
            return
        await self.controller.start(request)

    async def stop(self, *args):
        await self.controller.stop()

    async def selection_changed(self, *args):
        await self.stop()
        self.set_status("Selection changed. Chart is not live; reload to apply new selection.")

    async def reload(self, *args):
        await self.stop()
        self.dismiss()
        await self.start()


async def main(smoke: bool = False):
    app = TastytradeDemo()
    try:
        if smoke:
            app.C.viewport.wait_for_input = False
            app.C.viewport.render_frame()
            print("GUI initialized without authentication; no subscription started.")
        else:
            await run_viewport_loop(app.C.viewport)
    finally:
        await app.controller.stop()
        app.C.queue.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--smoke", action="store_true", help="Initialize then exit without connecting.")
    asyncio.run(main(parser.parse_args().smoke))
