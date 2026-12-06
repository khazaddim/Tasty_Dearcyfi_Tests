# Tasks

## 1. Verify integration contracts

- [ ] 1.1 Inspect the installed Tastytrade SDK's candle subscription, event identity, timestamp, teardown, and snapshot behavior and the installed DearCyFi candle APIs; record verified constraints and the exact dependency versions, wheel hash, and source revision in the GUI guide.
- [ ] 1.2 Define the supported initial symbol/interval inputs, lookback, bootstrap timeout/quiet period, and event limit; document their defaults, bounds, and the partial-history limitation in the GUI guide.

## 2. Source adapter and bootstrap

- [ ] 2.1 Implement an independently testable Tastytrade candle adapter using existing production configuration and resource helpers; test missing credentials, subscription failure, cancellation, and cleanup with fakes.
- [ ] 2.2 Normalize and validate symbol, interval, UTC timestamps, and OHLCV; test invalid values/identity, duplicates, sorting, gaps, and cadence rejection with representative fake events.
- [ ] 2.3 Implement bounded history bootstrap followed by continuous consumption of the same subscription; test timeout, event limit, insufficient data, repeated historical candles, and events arriving across the transition.
- [ ] 2.4 Document the adapter's history boundaries, duplicate policy, timezone, credentials, and sanitized failures; check examples against the adapter tests.

## 3. GUI and streaming integration

- [ ] 3.1 Build the standalone read-only GUI and data-source controls under `Tastyware_Demo_GUIs`; verify startup without credentials, one-symbol/interval selection, and visible status using focused tests and a local smoke check.
- [ ] 3.2 Connect validated bootstrap candles and serialized live events to DearCyFi; test latest-candle revisions, duplicate events, aligned appends, gaps, and rejected older or malformed events against a fake chart, and exercise the real chart API without credentials.
- [ ] 3.3 Implement single-flight start, stop, reload, symbol changes, shutdown, stale status, and resource cleanup; test disconnects and delayed callbacks so an old stream cannot mutate a replacement chart.
- [ ] 3.4 Document exact launch/setup commands and the visible start, stop, reload, partial-history, and error behavior; verify the commands and setup/error paths locally without credentials.

## 4. End-to-end verification

- [ ] 4.1 Run focused adapter, GUI lifecycle, and existing Tastytrade compatibility tests; record the exact commands and results.
- [ ] 4.2 With explicit user authorization and available credentials, entitlements, and active data, run the documented live walkthrough for history, current-candle revision, new candle, status, and cleanup; record observed outcomes without secrets. If access or market conditions prevent it, record the live check as blocked rather than claiming success.
