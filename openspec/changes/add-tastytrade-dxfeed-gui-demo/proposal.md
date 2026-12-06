# Proposal

## Why

The existing DearCyFi demo exercises streaming with synthetic candles, while this repository already explores Tastytrade's DXLink feed. A focused GUI is needed to test real DXFeed candle history and updates against DearCyFi's streaming interface without coupling the general demo to a broker.

## What Changes

- Add a read-only Tastytrade-focused DearCyFi GUI under `Tastyware_Demo_GUIs`, independent of the existing demo submodule.
- Provide one-symbol candle history and live updates through a Tastytrade source adapter, with explicit controls, connection status, and safe cleanup.
- Support BTC/USD, ETH/USD, and SOL/USD spot-crypto selections with resolved streaming symbols and all-hours subscriptions for weekend testing.
- Normalize and validate DXFeed events before using DearCyFi's existing candle mutation API; surface incomplete history, unsupported revisions, and feed failures rather than silently misrepresenting the chart.
- Add credential-free automated tests, a documented opt-in live validation procedure, and setup instructions for the tested dependency combination.
- Keep synthetic demo behavior, trading operations, multi-symbol/option-chain tools, and changes to DearCyFi or the demo submodule outside this change.

## Capabilities

### New Capabilities

- `tastytrade-candle-streaming-gui`: Load and display Tastytrade DXFeed candles and safely exercise DearCyFi's live candle interface.

### Modified Capabilities

None.

## Impact

- New GUI, adapter, tests, and documentation in `Tastyware_Demo_GUIs`; reuse appropriate Tastytrade shared helpers and existing SDK examples.
- Requires a compatible DearCyGui custom wheel, DearCyFi streaming API, Tastytrade SDK, and authorized market-data access for live testing.
- No modification to the general demo submodule, DearCyFi core, or account and order workflows.
