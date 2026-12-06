# Design

## Context

The standalone GUI will live in this repository, not in the demo submodule or DearCyFi. `07_historical_candles.py` demonstrates bounded `DXLinkStreamer.subscribe_candle` collection, UTC conversion, and explicit partial-history reporting. The submodule demonstrates DearCyFi's candle append/update operations, but its stream producer is synthetic. The installed DearCyFi infers cadence from loaded timestamps and supports updating the last candle, not arbitrary historical revisions.

The copied data-source-widgets skill is useful for separating widgets, adapters, and plotting. Its statements that econometric support does not exist are outdated for the installed DearCyFi; check actual APIs and versions rather than relying on that section. Its demo-submodule ownership rule is intentionally adapted here for the Tastytrade-specific host.

## Goals / Non-Goals

**Goals:**
- Exercise real candle history, current-candle revisions, and new candles through DearCyFi, with observable state and credential-free testability.
- Keep provider data retrieval and normalization independent of DearCyGui; keep widget callbacks and chart mutation in the host's UI/async ownership boundary.

**Non-Goals:**
- A general plugin framework, arbitrary provider abstraction, order entry, multiple simultaneous instruments, or a duplicate of the general demo.
- Claiming complete history, exact market coverage, or provider finality without a verified signal.
- Automatic reconnection or arbitrary historical-candle correction in the first iteration.

## Decisions

### Single subscription and bounded bootstrap

Use the existing Tastytrade SDK and a single DXLink candle subscription with a bounded historical lookback. Collect an initial snapshot for a documented finite timeout/quiet period and maximum event count, then continue consuming the same subscription as live data. The timeout/quiet period is an implementation boundary, not evidence that backfill is complete; label the snapshot partial. Avoid separate history and live subscriptions, which could create a handoff gap or duplicate updates. Bound bootstrap memory and report timeout, limit, or insufficient history explicitly.

During bootstrap, validate and normalize candles, sort by interval-start timestamp, and explicitly coalesce duplicate keys by latest accepted arrival; preserve symbol, interval, and UTC timestamp semantics. Require at least two strictly increasing candles and a cadence compatible with the selected interval and DearCyFi's inferred cadence before enabling mutations. Do not silently fill missing bars. Reject invalid OHLCV or conflicting identity rather than plotting it. Confirm the SDK's exact event/time and subscription behavior against the installed version and documentation during implementation.

### Candle updates and corrections

Serialize processing of bootstrap and live events on one ordered consumer. An event for the current candle replaces its provided OHLCV values using `update_last_candle`; a strictly newer, interval-aligned candle uses `append_candle`, including gaps supported by the chart API. Identical repeated events are harmless. Older events cannot be applied through the latest-candle API: leave the chart unchanged, report that it may be stale and stop the subscription so the user can reload. Likewise surface invalid identity, invalid data, or timestamps/cadences the chart cannot accept; never treat an old correction as a current update. The bootstrap cutoff may classify late backfill as an older event, so report this limitation rather than claiming that it is always a historical correction.

### Small, read-only host and adapter

The host owns the DearCyGui context, widget controls, chart, stream task, and status; a Tastytrade adapter owns session, subscription, decoding, and teardown. Keep adapter and normalization logic independently testable with fake events and a fake stream. Reuse this repo's shared configuration and resource helpers where appropriate rather than importing another repository or duplicating the full demo. Use the GUI's established async queue/event-loop boundary and wake the viewport after updates; no network work in render callbacks.

Start with one symbol (default SPY), one documented supported interval (default 1m), explicit start/stop/reload, and a visible status. Include BTC/USD, ETH/USD, and SOL/USD selectors for weekend testing: resolve each active cryptocurrency's streaming symbol through the existing SDK lookup pattern, then use that identity consistently with all-hours candle subscription/unsubscription. Keep equity regular-hours behavior unchanged. Reject unavailable instruments and report missing candle data rather than synthesizing it from quotes. Run in the documented free-threaded `.venv` only after verifying the compatible SDK, DearCyFi commit, custom wheel hash, and dependencies together. Do not install the general demo's stale requirements as-is. The source adapter is specific to Tastytrade; a reusable general feed interface can be extracted later if warranted.

### Failure and lifecycle

Use existing production-only configuration and environment-sourced credentials; never expose tokens or account identifiers. The app remains usable for setup/error inspection without credentials. Bound connection, bootstrap, and teardown operations; disclose no-data and disconnects without implying live updates continue. Start is single-flight. Stop, reload, symbol change, window close, and errors cancel and await the active consumer and close the subscription/session; invalidate old callbacks before allowing replacement. On disconnect or unsupported older data, retain the last chart as stale and require an explicit reload rather than guessing how to resume.

Older-candle stops show a modal warning with incoming/latest UTC timestamps and
explicit reload/dismiss actions. Dismissal keeps the feed stopped. The first
adapter also refuses removals and live snapshot/transaction flags rather than
claiming to implement a full indexed-event model. SDK inspection shows flags
are exposed, but decoded malformed events may already have been skipped.

## Risks / Trade-offs

- [DXFeed can deliver historical data late, out of order, or without a reliable end-of-snapshot marker] -> Label history partial, bound bootstrap, and surface/stop on older live arrivals.
- [Sparse sessions distort inferred cadence] -> Validate the selected interval against the loaded history and chart API; do not begin incremental streaming when cadence cannot be established reliably.
- [Live access, permissions, and market hours vary] -> Provide deterministic fake-feed tests and a separate opt-in live walkthrough; record blocked verification honestly.
- [Async teardown and GUI lifecycle race] -> Serialize chart mutations and await cancellation before replacement; test delayed events and cleanup.
- [Branch and custom-wheel drift] -> Document exact tested versions/commit/hash and verify imports and GUI startup; retain the current submodule unchanged.
