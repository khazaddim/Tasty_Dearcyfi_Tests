# Spec Delta

## Purpose

Provide a read-only Tastytrade candle GUI for evaluating DXFeed history and live updates through DearCyFi's streaming chart interface.

## ADDED Requirements

### Requirement: Read-only single-symbol GUI
The system SHALL provide a standalone GUI that allows the user to select one symbol and supported candle interval, start or stop streaming, reload data, and see connection and chart status without placing orders or accessing account data.

#### Scenario: Start a stream
- **WHEN** the user starts a supported symbol and interval with valid configuration
- **THEN** the GUI starts one subscription and visibly reports its progress

#### Scenario: Repeated start
- **WHEN** the user requests start while a stream is active or stopping
- **THEN** the GUI prevents a second concurrent subscription and reports the state

#### Scenario: Weekend crypto selection
- **WHEN** the user selects BTC/USD, ETH/USD, or SOL/USD and starts or reloads
- **THEN** the app resolves the active instrument's streaming symbol and requests all-hours candles for that one instrument without changing equity regular-hours behavior

#### Scenario: Crypto instrument unavailable
- **WHEN** the requested crypto instrument is missing, inactive, or lacks a streaming symbol
- **THEN** the app reports the unavailable instrument and does not subscribe using a guessed symbol

### Requirement: Safe credential and configuration handling
The GUI SHALL obtain Tastytrade credentials from the environment, honor the repository's production-only configuration, and avoid exposing secrets or account identifiers in UI, logs, or committed files.

#### Scenario: Missing credentials
- **WHEN** the user requests a stream without the required credentials
- **THEN** the GUI reports actionable configuration guidance without initiating an authenticated subscription

#### Scenario: Provider failure
- **WHEN** authentication or subscription fails
- **THEN** the GUI reports a sanitized failure and does not report the feed as live

### Requirement: Bounded initial candle history
The GUI SHALL collect a bounded initial candle history from the requested DXFeed subscription, label the history partial, and require valid increasing candles with a cadence compatible with the requested interval before live chart mutation.

#### Scenario: Bootstrap succeeds
- **WHEN** bounded history collection yields sufficient valid data
- **THEN** the GUI displays candles in timestamp order and continues consuming the same subscription while showing that history may be incomplete

#### Scenario: Insufficient history
- **WHEN** the bootstrap boundary is reached without enough compatible candles
- **THEN** the GUI reports the cause and does not start incremental mutations

#### Scenario: Duplicate historical candle
- **WHEN** bootstrap receives multiple valid observations for the same symbol and interval-start timestamp
- **THEN** the latest accepted observation is displayed once

### Requirement: Validate source events
The system SHALL validate event identity, timestamp, interval, and finite OHLCV data before applying it to the chart, converting provider timestamps to UTC Unix seconds without fabricating candles.

#### Scenario: Invalid candle or wrong identity
- **WHEN** an event is malformed, conflicts with the selected instrument or interval, or cannot be applied safely
- **THEN** the GUI reports an error, stops the stream, and does not apply the event

### Requirement: Apply live candle revisions and appends
The system SHALL update the latest candle for a valid revision of that candle and append a valid newer interval-aligned candle using the existing DearCyFi streaming interface.

#### Scenario: Latest candle revision
- **WHEN** a valid event revises the currently displayed latest candle
- **THEN** the chart reflects the event's OHLCV values without adding a candle

#### Scenario: New candle with a gap
- **WHEN** a valid newer candle begins after one or more missing intervals
- **THEN** the chart appends the provided candle without inventing missing observations

#### Scenario: Repeated event
- **WHEN** a valid event repeats the latest candle's existing values
- **THEN** the chart remains consistent and no duplicate candle is appended

### Requirement: Surface older and unsupported updates
The GUI SHALL not apply an event for an older candle as if it were the latest candle and SHALL indicate when the retained chart may be stale.

#### Scenario: Older event after bootstrap
- **WHEN** an event arrives for a candle older than the displayed latest candle
- **THEN** the chart remains unchanged, the stream stops, and the GUI explains that late history or a correction requires a reload

#### Scenario: Visible reload warning
- **WHEN** an older event forces the stream to stop
- **THEN** a warning popup shows the incoming and latest candle timestamps, explains the stale chart risk, and offers explicit reload or dismissal while remaining stopped

### Requirement: Explicit stream lifecycle
The GUI SHALL maintain a single active stream and release its subscription and resources when stopped, replaced, closed, or failed, preventing old events from modifying a replacement chart.

#### Scenario: Stop or replace
- **WHEN** the user stops, reloads, or changes the selection
- **THEN** the previous stream is cancelled and cleaned up before a replacement applies data

#### Scenario: Disconnect
- **WHEN** the provider disconnects or a streaming operation fails
- **THEN** the GUI reports the failure and retained chart as stale and requires an explicit reload to resume

### Requirement: Reproducible verification
The system SHALL provide credential-free tests and documented setup and opt-in live verification instructions for the tested dependency combination.

#### Scenario: Offline verification
- **WHEN** automated tests use fake candle events and subscriptions
- **THEN** they exercise bootstrap, revisions, appends, failure handling, and cleanup without connecting to Tastytrade

#### Scenario: Live feed unavailable
- **WHEN** credentials, entitlements, or live market data are unavailable
- **THEN** the walkthrough records live verification as blocked rather than treating offline tests as proof of live behavior
