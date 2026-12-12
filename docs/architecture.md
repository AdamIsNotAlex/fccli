# Architecture

Start at [`run_with_dependencies`](../src/app.rs) for either mode. The executable
handles early CLI exits, constructs the production registry and samples terminal
capabilities. The library accepts injected providers, a clock, input and writers.
The existing public modules re-export their types so internal file layout can
change without moving call sites.

## Data flow

```mermaid
flowchart LR
    Provider[MarketDataProvider] -->|Latest page| Snapshot[Snapshot]
    Provider -->|Latest page| Market[Active market]
    Provider -->|Older pages| History[History coordinator]
    Provider -->|Live events| Epoch[Epoch reducer]
    History -->|Completed page| Epoch
    Input[Terminal input] --> Epoch
    Epoch -->|Accepted changes| Market
    Market -->|Watermark and replay acknowledgement| Provider
    Market -->|RendererSnapshot| Chart[ChartWidget]
    Snapshot -->|RendererSnapshot| Chart
    Chart --> Buffer[Ratatui buffer]
    Buffer --> Writer[Frame writer]
```

- [CLI parsing](../src/cli.rs) and interactive command entry share the same target
  grammar. [Instrument metadata](../src/model/instrument.rs) supplies omitted
  quotes. Each exchange translates the resulting identity to its wire symbol.
- [Snapshot](../src/snapshot.rs) checks layout before fetching data. TTY output
  reserves a row for the shell. Piped output uses a fixed, style-free frame.
- [CandleSeries](../src/model/series.rs) owns ordering, duplicate resolution,
  finality and [index mapping](../src/model/series/mutation.rs). A REST candle
  can close when its exact successor appears. A closed WebSocket candle cannot
  be reopened by a less authoritative observation.
- [Chart state](../src/chart/state.rs) stores the viewport. The
  [widget](../src/chart/widget.rs) and [input mapper](../src/chart/interaction.rs)
  use the same [slot geometry](../src/chart/slot_geometry.rs). Both modes send
  their buffer to the same [frame writer](../src/chart/frame.rs).

## Interactive ownership

The [session](../src/app/session.rs) owns the terminal and input reader for its
whole lifetime. A [market plan](../src/app/market.rs) validates capabilities,
loads the initial series and opens the live feed. The [switch manager](../src/app/switch.rs)
prepares a replacement while the current market stays active. Only the current
preparation can commit. Activation uses the latest layout and replaces the
identity, data, view, tasks, status and reconciliation state together. Retired
tasks stay owned through cleanup.

An epoch is one bounded round of ready events. [Collection](../src/app/epoch/collect.rs)
limits each source independently. [Live event selection](../src/app/epoch/live.rs)
filters invalid generations before [reduction](../src/app/epoch/reduce.rs).
Cancellation and fatal errors take precedence. History and replay batches apply
before ordinary candles, then input uses the updated view. The final admitted
connection status determines whether a previous error can be cleared.

[History](../src/history.rs) starts a request when the visible left edge enters
the oldest tenth of the series. A [page](../src/history/request.rs) is idle,
deferred by the rate gate, loading, or ready to apply. A ready page can wait
through a resize. It still blocks another request, and only a loading page owns
a task to join. On shutdown the input reader exits before terminal restoration.
[Cleanup](../src/app/cleanup.rs) keeps the primary error and joins background
work with separate deadlines on the injected clock.

## Live protocol

1. The [supervisor](../src/provider/runtime/live.rs) starts a generation.
   Binance subscribes through the stream URL. The other four exchanges share
   the [subscription adapter](../src/provider/runtime/subscription/adapter.rs).
   Their acknowledgement timeout starts after flushing the subscription.
   Application heartbeats start after a matching acknowledgement.
2. The [generation](../src/provider/runtime/live/generation.rs) obtains the first
   live candle. [Reconciliation](../src/provider/runtime/live/reconciliation.rs)
   loads the gap from the accepted watermark and buffers concurrent observations.
   A changed target or candle can require a new replay revision.
3. The app merges the batch and acknowledges its generation, revision and target
   only after proving continuity. Ordinary streaming follows that acknowledgement.
4. On failure the [emitter](../src/provider/runtime/emitter.rs) suppresses invalid
   queued data. [Retry](../src/provider/runtime/live/retry.rs) observes both the
   rate gate and the backoff deadline. A saturation error and its status occupy
   two reserved slots that must drain before reconnecting.

## Where to make changes

| Change | Start here | Check |
| --- | --- | --- |
| Alias or default quote | `cli.rs`, `model/instrument.rs` | `cli`, `app_live_contract` |
| Calendar or candle precedence | `model/timeframe.rs`, `model/series.rs` | `candle_series`, `model_contract`, library tests |
| Layout, labels or pointer behaviour | `chart/layout.rs`, `chart/widget/`, `chart/interaction.rs` | `chart_render`, `candle_slot_geometry`, `chart_interaction`, `snapshot_runner` |
| Switching, shutdown or backfill | `app/`, `history/`, `terminal.rs` | `app_live_contract`, `history_coordinator`, `terminal_lifecycle` |
| Exchange-specific behaviour | `provider/<exchange>.rs` and its `rest.rs`, `websocket.rs`, `live.rs` | Corresponding `*_rest`, `*_ws_codec`, `*_live` tests |
| Shared networking or delivery | `provider/runtime/` | `provider_runtime_*`, `live_gap_pagination`, `api_boundaries` |

When adding an exchange, implement [`MarketDataProvider`](../src/provider/mod.rs)
and register it in [`main.rs`](../src/main.rs). Keep native URLs, request fields,
row parsing and finality rules in the exchange module. Use
[`Intervals` and `GridHistory`](../src/provider/runtime/candles.rs) where the
protocol fits. Select a gap cursor explicitly. OKX, Bybit and Bitget require
the next aligned open, while Binance and Hyperliquid accept the preceding
open plus one millisecond. Exercise a full page followed by another page.

## Local checks

The test transport accepts injected loopback endpoints. The production feature
is the default. Enabling both is an error. After `cargo fetch --locked` the
following checks run with Cargo offline. The integration suites need loopback
networking. Live mainnet probes are opt-in.

```sh
cargo fmt --check
export CARGO_NET_OFFLINE=true
for feature in test-transport production-transport
do
  cargo clippy --locked --all-targets --no-default-features --features "$feature" -- -D warnings
  cargo test --locked --all-targets --no-default-features --features "$feature"
done
```
