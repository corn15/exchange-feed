# exchange-feed

L2 order book + feature engine (multi-symbol) with:

- Binance Spot adapter (`depth@100ms` + `aggTrade`)
- Strategy-facing aggregated `FeatureSnapshot` stream (local + cross-region via gRPC streaming)
- Local TUI visualization (top-N book + features)
- Append-only JSONL storage for deterministic replay/rebuild (MarketEvent-driven)

Project status: v0 skeleton (Polymarket + replay CLI still pending).

## Quickstart

Build:

```bash
cargo build --release
```

Mock source + TUI:

```bash
./target/release/exchange-feed \
  --source mock \
  --symbols BTCUSDT,ETHUSDT \
  --enable-tui
```

Binance Spot + gRPC streaming + storage:

```bash
./target/release/exchange-feed \
  --source binance-spot \
  --symbols BTCUSDT \
  --enable-remote \
  --grpc-bind 0.0.0.0:50051 \
  --store-path /tmp/exchange-feed.jsonl
```

Feature aggregator:

```bash
cargo run --bin feature-aggregator -- --config examples/feature-aggregator.toml
```

TUI controls:

- `q`: quit (triggers shutdown)
- `Tab` / `j` / `k` / arrow keys: switch symbols

## Design Summary

- One process, one actor per symbol (`single writer`): L2 book + features are updated by one task per symbol.
- No locks on hot path: ingestion -> router -> per-symbol channel -> per-symbol actor.
- Heavy features are timer-driven (`--heavy-feature-hz`) to avoid coupling compute cost to feed burstiness.

See also: `docs/ARCHITECTURE.md`.

## Data Model

### Prices (Ticks)

Canonical price key is `price_ticks: i64` (tick index).

- Convert ticks -> price: `price = price_ticks as f64 * tick_size`
- `tick_size` is resolved per instrument during `source.init()`:
  - `mock`: fixed `tick_size = 0.01`
  - `binance-spot`: from `exchangeInfo` `PRICE_FILTER.tickSize`

### MarketEvent

`MarketEvent` is the normalized event stream used by the engine:

- `Snapshot { bids, asks }`
- `Delta { bids, asks }`
- `Trade { price_ticks, size, side }`

Each event includes:

- `ts_recv_ms`: local receive timestamp
- `ts_exch_ms`: exchange timestamp when available
- `seq`: optional exchange sequence/id

### FeatureSnapshot

`FeatureSnapshot` is the strategy-facing payload:

- `mid_price`
- `micro_price`
- `tick_intensity` (from trades)
- `sample_entropy`
- `permutation_entropy`
- `contract_price_entropy`
- `hurst_exponent`
- `microprice_divergence` (`micro - mid`)
- `ts_recv_ms`, `ts_exch_ms`, `seq`

## Feature Definitions (High Level)

- `mid_price`: `(best_bid + best_ask) / 2`
- `micro_price`:
  - Let `(bid_vwap_price, bid_size) = VWAP(top L levels on bid)`
  - Let `(ask_vwap_price, ask_size) = VWAP(top L levels on ask)`
  - `micro = (bid_vwap_price * ask_size + ask_vwap_price * bid_size) / (ask_size + bid_size)`
  - `L = --micro-vwap-levels` (default `10`)
- `tick_intensity`:
  - Uses the latest `K = --tick-trade-k` trades (default `500`)
  - `intensity = K / (t_last - t_first)` in trades-per-second
  - Trade timestamps prefer `ts_exch_ms`, fallback to `ts_recv_ms`
- Heavy features are recomputed at `--heavy-feature-hz` (default `10 Hz`).

## Remote Streaming (gRPC)

Enable server:

```bash
./target/release/exchange-feed --enable-remote --grpc-bind 0.0.0.0:50051
```

Proto:

- `proto/feature.proto` (`exchangefeed.v1.FeatureStreamService/SubscribeFeatures`)
- `proto/source_feature.proto` (`exchangefeed.internal.v1.SourceFeatureStreamService/SubscribeSourceFeatures`)

Semantics:

- The stream is **lossy/latest-only** for slow clients.
  - Intermediate updates may be dropped when the receiver lags.
  - No per-client queue buildup (server won't accumulate latency/memory).
  - Server logs warnings when a subscriber lags (dropped count grows).
- Feed servers expose both the public feature stream and an internal source stream on the same gRPC port.
- The internal stream adds ordering metadata for book/trade/heavy feature groups so the aggregator can merge sources without recomputing features.

## Aggregator

`feature-aggregator` connects to multiple feed servers over the internal gRPC stream, selects one healthy channel per upstream target, merges the latest book/trade/heavy groups by watermark, and republishes the public `FeatureUpdate` stream.

Notes:

- Initial client subscription is bootstrapped from the current in-memory cache before live updates begin.
- Upstream channel selection is per source target and uses the first-arrival winner over a short selection window.
- If the active upstream channel disconnects or goes idle, the source is reselected.
- Aggregator config is TOML; see `examples/feature-aggregator.toml`.

## Storage (JSONL)

Enable storage:

```bash
./target/release/exchange-feed --store-path /tmp/exchange-feed.jsonl
```

Records are appended as JSON lines (`PersistedRecord`):

- `instrument_spec`: `{ exchange, instrument, tick_size }`
- `market_event`: normalized events (Snapshot/Delta/Trade)

Notes:

- `FeatureSnapshot` is not persisted by default in v0.
- Full L2 reconstruction is possible from `Snapshot + Delta` (and tick size from instrument specs).

## CLI Notes

Key flags:

- `--source [mock|binance-spot]`
- `--symbols BTCUSDT,ETHUSDT,...` (up to ~20 symbols is the intended scale for v0)
- `--publish-hz` (feature publish rate; default `10 Hz`)
- `--heavy-feature-hz` (heavy recompute rate; default `10 Hz`)
- `--binance-snapshot-limit` (REST depth snapshot size; default `1000`)
- `--enable-remote` / `--grpc-bind`
- `--enable-tui` / `--tui-depth-levels` (default `20`)
- `--store-path`

## Roadmap

- Polymarket adapter (normalized `MarketEvent`)
- Replay command (read JSONL, rebuild book, recompute features)
- Optional NATS publisher (keeping core engine unchanged)
