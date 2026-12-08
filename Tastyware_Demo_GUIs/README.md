# Tastytrade DXFeed candle GUI

A read-only equity/ETF and spot-crypto test app. It exercises the installed DearCyFi streaming
API without changing the general demo submodule. There are no account queries,
orders, automatic connections at startup, or automatic reconnects.

## Run from repository root (PowerShell)

```powershell
.\.venv\Scripts\python.exe -m Tastyware_Demo_GUIs.tastytrade_demo
```

Use `.venv`, not `.venv-1` or `.venv-collector`. See the root
[setup guide](../README.md#dearcyfi-demo-setup) for the custom wheel and DearCyFi
branch. The SDK dependencies are in
[requirements-3.14t.lock](../Tastyware_Demo_Scripts/requirements-3.14t.lock).
Do not install the general demo's requirements as-is.

The PowerShell console prints UTC-stamped DXFeed diagnostics by default:
connection and symbol resolution, subscription parameters, bootstrap wait
counts, snapshot/transaction flags, and the first five and every hundredth
event's symbol, timestamp, and flags. A sent subscription is not proof of data
receipt, and the counts reflect SDK-decoded events, not raw network messages.
Zero events and repeated revisions of one candle are distinguishable from an
incomplete snapshot. SDK exception details and credentials are not printed.
Review market symbols and timestamps before sharing console output.

Offline initialization and tests:

```powershell
.\.venv\Scripts\python.exe -m Tastyware_Demo_GUIs.tastytrade_demo --smoke
.\.venv\Scripts\python.exe -m unittest -v Tastyware_Demo_GUIs.test_candle_stream Tastyware_Demo_Scripts.test_compatibility_imports
```

## Controls and safety

- Symbol: one uppercase equity/ETF symbol, default `SPY`; supported intervals
  are `1m` and `5m`. The BTC, ETH, and SOL buttons select `BTC/USD`, `ETH/USD`,
  and `SOL/USD` respectively; click Start or Reload after selecting.
- Lookback: 1-30 calendar days, default 7. Equities use regular trading hours;
  crypto uses all-hours subscriptions for weekend experiments.
- Start: connect and collect bounded history, then consume the same subscription.
- Stop: cancel/await the consumer and release resources; retained data is not live.
- Selection changes stop the old subscription; choose Reload to load new data.
- Reload / restart: stop first, then rebuild sorted history and start again.
- Failures show status plus a modal warning. In particular, an older candle is
  **not** passed into gap collapsing: the stream stops and the chart remains
  unchanged for that event. The warning includes incoming/latest UTC times and
  an explicit reload button. Dismissing it does not restart streaming.

The chart uses DearCyFi's native context menu for collapse/restore controls.
Streaming does not automatically fit or scroll the chart.

## Adapter boundaries

The GUI host owns controls, chart mutation, and lifecycle on its asyncio loop.
The adapter owns Tastytrade configuration, session, and subscription; validated
records cross into the chart consumer. No cross-repository imports or `sys.path`
patches are used.

Defaults: 15-second bootstrap deadline, 2-second quiet period, 10,000 received
bootstrap events (configurable in `StreamRequest`, maximum 50,000), and a
120-second live no-data timeout. Connection and teardown use the existing
`TASTYTRADE_TIMEOUT_SECONDS` (default 30 seconds).
Timeouts must be finite and positive and quiet period cannot exceed bootstrap.

History is always **PARTIAL**, even when DXFeed reports snapshot completion:
completion is not proof of complete market coverage. The adapter loads
immediately on `SNAPSHOT_END` or `SNAPSHOT_SNIP` after any pending transaction
completes, then continues listening on the same subscription. If no snapshot
begins, a quiet period or event limit can still end bootstrap; neither proves
provider completion. Initial history is sorted; duplicate timestamp keys use
the latest accepted arrival. At least two candles and an inferred median
cadence equal to the requested interval are required. Sparse history can be
rejected rather than corrupting the chart cadence.

For crypto, the adapter looks up the active `Cryptocurrency` instrument and uses
its returned streaming symbol for subscription, validation, and unsubscription.
It does not assume the display symbol is the feed symbol. Missing/inactive
instruments or missing streaming symbols produce an explicit error. All-hours
subscription removes the equity regular-hours restriction; it is not proof
that Tastytrade provides continuous candle history for every crypto asset.

Source `time` is Unix milliseconds; plotting uses UTC Unix seconds.
The adapter validates requested symbol/interval/session identity, aligned timestamps,
finite positive OHLC prices with consistent bounds, and finite,
nonnegative volume. Missing volume is rejected, not fabricated.
DXFeed's canonical one-minute period `=m` is accepted alongside `=1m`; the
instrument, interval, and session must otherwise match exactly.
No missing bars are filled. Current candles replace values (volume is not added);
newer candles append, including whole-interval gaps.

Bootstrap tracks snapshot begin/end and pending transaction flags. Snapshot
removals remove the matching indexed bootstrap event; an unknown index is a
no-op, including the observed start-boundary marker. Marker OHLCV is not
plotted. If a snapshot or transaction is incomplete at a limit, loading stops.
Live removals and nonzero live snapshot/transaction flags stop with reload
guidance; this is intentionally not a complete DXFeed indexed-event model.
Unexpected older live events can be late backfill or corrections; this app
does not claim which.

SDK `Candle` validates decoded data, converts some invalid OHLC to zero, and
`Event.from_stream` can skip validation failures. This adapter rejects zero
equity prices, but cannot recover raw events skipped by the SDK. The test app
does not claim every exchange event was observed. SDK receive queues are
unbounded; use this for controlled experiments, not unattended capture.

## Authentication

Set `TASTYTRADE_ENV=production` and the existing `Tasty_SECRET` and
`Tasty_Refresh` environment variables (uppercase variants are accepted).
Use the [SDK guide](../Tastyware_Demo_Scripts/README.md#required-safety-setup).
Never paste credentials into the GUI, logs, or version-controlled files.
Provider failures display only safe classifications, not raw SDK exception text.
Missing credentials leave the GUI available for inspection.

## Verified dependency combination

Offline validation on December 6, 2026:

- The documented combined test command passed all 16 tests; `--smoke` initialized
  and rendered the GUI, then exited without authenticating.
- CPython 3.14 free-threaded in `.venv`.
- `dearcygui==0.1.8+multicontroller.1`, Windows `cp314t` wheel SHA-256
  `C682F83FC2012394BC27DD18D053FCFDCB0297ADDC31254C8B80965A6D032FBF`.
- DearCyFi `DCG-Mod` revision `64be7ae6b6ec05d11f2d615935ce4b975fdb2815`
  (package version `0.1.0`).
- `tastytrade==13.2.3`, `numpy==2.5.3`.

Installed SDK inspection confirms async candle subscribe/unsubscribe,
regular-hours symbol `SPY{=1m,tho=true}`, millisecond candle time, indexed flags,
and a listener that waits until error/closure. It does not promise ordered
delivery or a history-completion callback. DearCyFi exposes last-candle update
and newer append, not arbitrary historical insertion/correction.

## Opt-in live walkthrough

Live verification is **INCOMPLETE**. On December 8, 2026, a bounded SPY
adapter-to-DearCyFi test loaded 1,950 historical candles immediately after
`SNAPSHOT_END` and unsubscribed cleanly. No live revisions or appends arrived
during the 25-second check, so they remain unverified.

An earlier authorized BTC/USD test resolved `BTC/USD:CXTALP` and received candles with
the canonical `=m` period, but history could not load because the SDK returned
`volume=None`. Subsequent bounded wire-level checks confirmed that the
requested and acknowledged field order included volume. The received raw
volume field was `"NaN"` in 600 candle records each for BTC/USD, ETH/USD, and
SOL/USD; in a comparison SPY subscription, 390 records had finite volume and
one had `"NaN"`. These counts include whole received frames, not necessarily
unique candles. The SDK maps `"NaN"` to `None`. The subscriptions were
unsubscribed. The reason for the missing volume is not established. Offline
tests are not evidence of live delivery order, entitlements, snapshot
completeness, or candle finality.

With explicit authorization and access, during an active market:

1. Start SPY / 1m during equity market hours, or BTC/USD, ETH/USD, or SOL/USD
   on weekends; confirm bounded, partial history and UTC timestamps.
2. Observe current-candle OHLCV changes without duplicate candles.
3. Wait for a new minute; verify append and original timestamps while collapsed.
4. Stop/restart and change selection; confirm old events do not change new data.
5. If an older event appears, record the warning timestamps and status (no secrets),
   confirm streaming stops, and use the popup's explicit reload action.
6. Test disconnection and window close; confirm stale/error state and cleanup.

Record versions, market conditions, bootstrap boundary and observed results.
Record unavailable access/data as blocked, never as a successful live test.
ETH/SOL candles were received in the bounded check, but full history loading,
live chart updates, and weekend behavior remain unverified.
