# exchange-feed

L2 order book + feature engine (multi-symbol) with:

- Binance Spot adapter (`depth@100ms` + `aggTrade`)
- Coinbase Spot adapter (`level2` + `market_trades`)
- Polymarket adapter (binary complementary, canonical `yes/up` book only)
- Strategy-facing aggregated `FeatureSnapshot` stream (local + cross-region via gRPC streaming)
- Local TUI visualization (top-N book + features)
- Append-only JSONL storage for deterministic replay/rebuild (MarketEvent-driven)

Project status: Phase 5 remote metadata support is in place; replay CLI is still pending.

## Quickstart

Build:

```bash
cargo build --release
```

Mock source + TUI:

```bash
./target/release/exchange-feed \
  --config config/examples/mock.toml
```

Binance Spot + gRPC streaming + storage:

```bash
./target/release/exchange-feed \
  --config config/examples/binance.toml
```

Coinbase Spot + gRPC streaming + storage:

```bash
./target/release/exchange-feed \
  --config config/examples/coinbase.toml
```

Polymarket source:

```bash
./target/release/exchange-feed \
  --config config/examples/polymarket.toml
```

CLI overrides (`toml < cli`):

```bash
./target/release/exchange-feed \
  --config config/examples/binance.toml \
  --remote=false \
  --tui=true \
  --store-path /tmp/exchange-feed-override.jsonl
```

TUI controls:

- `q`: quit (triggers shutdown)
- `Tab` / `j` / `k` / arrow keys: switch symbols

## Design Summary

- One process, one actor per symbol (`single writer`): L2 book + features are updated by one task per symbol.
- No locks on hot path: ingestion -> router -> per-symbol channel -> per-symbol actor.
- Heavy features are timer-driven (`feature.heavy_feature_hz`) to avoid coupling compute cost to feed burstiness.

See also: `docs/ARCHITECTURE.md`.

## Data Model

### Prices (Ticks)

Canonical price key is `price_ticks: i64` (tick index).

- Convert ticks -> price: `price = price_ticks as f64 * tick_size`
- `tick_size` is resolved per instrument during `source.init()`:
  - `mock`: fixed `tick_size = 0.01`
  - `binance-spot`: from `exchangeInfo` `PRICE_FILTER.tickSize`
  - `coinbase-spot`: from public product metadata `price_increment`
  - `polymarket`: fixed feed-side `tick_size = 0.0001`

### MarketEvent

`MarketEvent` is the normalized event stream used by the engine:

- `Snapshot { bids, asks }`
- `Delta { bids, asks }`
- `Trade { price_ticks, size, side }`

Each event includes:

- `ts_recv_ms`: local receive timestamp
- `ts_exch_ms`: exchange timestamp when available
- `seq`: optional exchange sequence/id

### SourceEvent

The engine consumes a unified source event stream:

- `metadata_upsert`
- `market`

For Polymarket rollover and runtime market rebinding, a new `metadata_upsert` implicitly triggers actor-side reset/rebootstrap.

### FeatureSnapshot

`FeatureSnapshot` is the strategy-facing payload:

- `metadata_version`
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
  - `L = feature.micro_vwap_levels` (default `10`)
- `tick_intensity`:
  - Uses the latest `K = feature.tick_trade_k` trades (default `500`)
  - `intensity = K / (t_last - t_first)` in trades-per-second
  - Trade timestamps prefer `ts_exch_ms`, fallback to `ts_recv_ms`
- Heavy features are recomputed at `feature.heavy_feature_hz` (default `10 Hz`).

## Remote Streaming (gRPC)

Enable server:

```bash
./target/release/exchange-feed \
  --config config/examples/binance.toml \
  --remote=true \
  --grpc-bind 0.0.0.0:50051
```

Proto:

- `proto/feed.proto`
- `exchangefeed.v1.FeedService/SubscribeFeatures`
- `exchangefeed.v1.FeedService/SubscribeMetadata`

Semantics:

- Feature stream is hot (`on_update`) only.
  - Subscription does not replay current feature snapshot.
  - Subscriber receives future live market-driven feature updates only.
- Feature stream is **lossy/latest-only** for slow clients.
  - Intermediate updates may be dropped when the receiver lags.
  - No per-client queue buildup (server won't accumulate latency/memory).
- Metadata stream replays the current metadata snapshot on subscribe, then pushes live upserts.
- `FeatureUpdate.metadata_version` lets downstream consumers correlate feature updates with the latest metadata binding.

## Storage (JSONL)

Enable storage:

```bash
./target/release/exchange-feed \
  --config config/examples/binance.toml \
  --store-path /tmp/exchange-feed.jsonl
```

Records are appended as JSON lines (`PersistedRecord`):

- `metadata_upsert`
- `market_event`
- `feature_snapshot` (available for later phases)

Notes:

- `FeatureSnapshot` is not persisted by default in the current runtime path.
- Full L2 reconstruction is possible from `MetadataUpsert + Snapshot + Delta`.
- For Polymarket, only the canonical `yes/up` book is stored. The complementary `no/down` book is derived by downstream consumers.

## CLI Notes

Key flags:

- `--config <path>` (required)
- `--remote[=true|false]` (alias: `--enable-remote`)
- `--tui[=true|false]` (alias: `--enable-tui`)
- `--grpc-bind <addr>`
- `--store-path`

Configuration examples:

- `config/examples/mock.toml`
- `config/examples/binance.toml`
- `config/examples/coinbase.toml`
- `config/examples/polymarket.toml`

## Roadmap

- Replay command (read JSONL, rebuild book, recompute features)
- Optional NATS publisher (keeping core engine unchanged)
