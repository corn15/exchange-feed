use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::config::RuntimeConfig;
use crate::feature_calc::{FeatureComputer, FeatureConfig};
use crate::model::{
    FeatureSnapshot, InstrumentMetadata, MarketEvent, MarketEventKind, PersistedRecord,
    SourceEvent, TuiBookSnapshot,
};
use crate::order_book::L2OrderBook;
use crate::publish::MetadataHub;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum SymbolLifecycle {
    AwaitingMetadata,
    AwaitingSnapshot,
    Live,
}

#[derive(Debug, Clone, Copy)]
struct FeatureRuntimeTuning {
    micro_vwap_levels: usize,
    tick_trade_k: usize,
    contract_entropy_depth: usize,
    mid_buffer_len: usize,
    heavy_max_samples: usize,
}

pub fn spawn_symbol_engines(
    config: &RuntimeConfig,
    feature_tx: broadcast::Sender<FeatureSnapshot>,
    remote_feature_tx: Option<broadcast::Sender<FeatureSnapshot>>,
    tui_tx: Option<broadcast::Sender<TuiBookSnapshot>>,
    tui_depth_levels: usize,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(
    HashMap<String, mpsc::Sender<SourceEvent>>,
    Vec<JoinHandle<()>>,
)> {
    let mut symbol_txs = HashMap::new();
    let mut handles = Vec::new();
    let feature_tuning = FeatureRuntimeTuning {
        micro_vwap_levels: config.feature.micro_vwap_levels,
        tick_trade_k: config.feature.tick_trade_k,
        contract_entropy_depth: config.feature.contract_entropy_depth,
        mid_buffer_len: config.feature.mid_buffer_len,
        heavy_max_samples: config.feature.heavy_max_samples,
    };

    for symbol in config.symbols() {
        let (tx, mut rx) = mpsc::channel::<SourceEvent>(config.runtime.per_symbol_channel_capacity);
        symbol_txs.insert(symbol.clone(), tx);

        let mut shutdown_rx = shutdown_rx.clone();
        let mut heavy_tick = tokio::time::interval(Duration::from_secs_f64(
            1.0 / config.feature.heavy_feature_hz.max(0.1),
        ));
        let mut publish_tick = tokio::time::interval(Duration::from_secs_f64(
            1.0 / config.feature.publish_hz.max(0.1),
        ));
        let feature_tx = feature_tx.clone();
        let remote_feature_tx = remote_feature_tx.clone();
        let tui_tx = tui_tx.clone();
        let exchange = config.exchange().to_string();
        let feature_tuning = feature_tuning;

        let handle = tokio::spawn(async move {
            let mut book = L2OrderBook::default();
            let mut metadata: Option<InstrumentMetadata> = None;
            let mut features: Option<FeatureComputer> = None;
            let mut seq: u64 = 0;
            let mut last_published_seq: Option<u64> = None;
            let mut lifecycle = SymbolLifecycle::AwaitingMetadata;

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = heavy_tick.tick() => {
                        if lifecycle == SymbolLifecycle::Live {
                            if let Some(features) = &mut features {
                                features.recompute_heavy_features(&book);
                            }
                        }
                    }
                    _ = publish_tick.tick() => {
                        if lifecycle != SymbolLifecycle::Live {
                            continue;
                        }
                        if last_published_seq == Some(seq) {
                            continue;
                        }
                        let Some(features) = &features else {
                            continue;
                        };
                        let metadata_version = metadata.as_ref().map_or(0, |value| value.version);
                        let feature_snapshot = features.snapshot(seq, metadata_version);
                        let ts_recv_ms = feature_snapshot.ts_recv_ms;
                        let _ = feature_tx.send(feature_snapshot);
                        last_published_seq = Some(seq);
                        if let Some(tui_tx) = &tui_tx {
                            let (bids, asks) = book.top_levels(tui_depth_levels);
                            let tick_size = metadata.as_ref().map_or(1.0, |value| value.kind.tick_size());
                            let _ = tui_tx.send(TuiBookSnapshot {
                                exchange: exchange.clone(),
                                instrument: symbol.clone(),
                                seq,
                                ts_recv_ms,
                                tick_size,
                                bids,
                                asks,
                            });
                        }
                    }
                    maybe_event = rx.recv() => {
                        let Some(event) = maybe_event else {
                            break;
                        };
                        match event {
                            SourceEvent::MetadataUpsert(value) => {
                                if let Some(current_metadata) = &metadata {
                                    if value.version < current_metadata.version {
                                        warn!(
                                            symbol = %symbol,
                                            previous = current_metadata.version,
                                            received = value.version,
                                            "metadata version moved backwards"
                                        );
                                    }
                                }

                                let is_initial_metadata = metadata.is_none();
                                let tick_size = value.kind.tick_size();
                                let metadata_ts_recv_ms = value.ts_recv_ms;
                                metadata = Some(value);
                                book = L2OrderBook::default();
                                features = Some(new_feature_computer(
                                    feature_tuning,
                                    tick_size,
                                    &exchange,
                                    &symbol,
                                ));
                                lifecycle = SymbolLifecycle::AwaitingSnapshot;

                                if !is_initial_metadata {
                                    if let Some(tui_tx) = &tui_tx {
                                        let _ = tui_tx.send(TuiBookSnapshot {
                                            exchange: exchange.clone(),
                                            instrument: symbol.clone(),
                                            seq,
                                            ts_recv_ms: metadata_ts_recv_ms,
                                            tick_size,
                                            bids: Vec::new(),
                                            asks: Vec::new(),
                                        });
                                    }
                                }
                            }
                            SourceEvent::Market(value) => {
                                let Some(current_metadata) = &metadata else {
                                    warn!(symbol = %symbol, "dropping market event before metadata upsert");
                                    continue;
                                };
                                let tick_size = current_metadata.kind.tick_size();
                                if features.is_none() {
                                    features = Some(new_feature_computer(
                                        feature_tuning,
                                        tick_size,
                                        &exchange,
                                        &symbol,
                                    ));
                                }
                                if lifecycle == SymbolLifecycle::AwaitingMetadata {
                                    lifecycle = SymbolLifecycle::AwaitingSnapshot;
                                }

                                let is_snapshot = value.kind.is_snapshot();
                                if lifecycle == SymbolLifecycle::AwaitingSnapshot && !is_snapshot {
                                    warn!(
                                        symbol = %symbol,
                                        "dropping non-snapshot market event while awaiting bootstrap snapshot"
                                    );
                                    continue;
                                }

                                seq = seq.saturating_add(1);
                                if let Some(features) = &mut features {
                                    process_market_event(&mut book, features, value);
                                }
                                if lifecycle == SymbolLifecycle::AwaitingSnapshot && is_snapshot {
                                    lifecycle = SymbolLifecycle::Live;
                                }
                                if lifecycle == SymbolLifecycle::Live {
                                    if let (Some(remote_feature_tx), Some(features)) =
                                        (&remote_feature_tx, &features)
                                    {
                                        let metadata_version =
                                            metadata.as_ref().map_or(0, |value| value.version);
                                        let _ = remote_feature_tx
                                            .send(features.snapshot(seq, metadata_version));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            debug!(symbol = %symbol, "symbol engine stopped");
        });
        handles.push(handle);
    }

    Ok((symbol_txs, handles))
}

pub fn spawn_router(
    mut input_rx: mpsc::Receiver<SourceEvent>,
    symbol_txs: HashMap<String, mpsc::Sender<SourceEvent>>,
    storage_tx: Option<mpsc::Sender<PersistedRecord>>,
    metadata_hub: Option<Arc<MetadataHub>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                maybe_event = input_rx.recv() => {
                    let Some(event) = maybe_event else {
                        break;
                    };
                    if let Some(storage) = &storage_tx {
                        let record = persisted_record_for_source_event(&event);
                        if storage.send(record).await.is_err() {
                            warn!("storage channel closed");
                        }
                    }
                    if let (Some(metadata_hub), SourceEvent::MetadataUpsert(value)) =
                        (&metadata_hub, &event)
                    {
                        metadata_hub.publish(value.clone());
                    }
                    let instrument = event.instrument().to_string();
                    if let Some(tx) = symbol_txs.get(&instrument) {
                        if tx.send(event).await.is_err() {
                            warn!(instrument = %instrument, "symbol channel closed");
                        }
                    } else {
                        warn!(instrument = %instrument, "dropping event for unknown symbol");
                    }
                }
            }
        }
        debug!("router stopped");
    })
}

fn process_market_event(
    book: &mut L2OrderBook,
    features: &mut FeatureComputer,
    event: MarketEvent,
) {
    match event.kind {
        MarketEventKind::Snapshot { bids, asks } => {
            book.apply_snapshot(&bids, &asks);
            features.on_book_update(book, event.ts_recv_ms, event.ts_exch_ms);
        }
        MarketEventKind::Delta { bids, asks } => {
            book.apply_delta(&bids, &asks);
            features.on_book_update(book, event.ts_recv_ms, event.ts_exch_ms);
        }
        MarketEventKind::Trade { .. } => {
            features.on_trade(event.ts_recv_ms, event.ts_exch_ms);
        }
    }
}

fn persisted_record_for_source_event(event: &SourceEvent) -> PersistedRecord {
    match event {
        SourceEvent::MetadataUpsert(value) => PersistedRecord::MetadataUpsert(value.clone()),
        SourceEvent::Market(value) => PersistedRecord::MarketEvent(value.clone()),
    }
}

fn new_feature_computer(
    tuning: FeatureRuntimeTuning,
    tick_size: f64,
    exchange: &str,
    symbol: &str,
) -> FeatureComputer {
    FeatureComputer::new(
        build_feature_config(tuning, tick_size),
        exchange.to_string(),
        symbol.to_string(),
    )
}

fn build_feature_config(tuning: FeatureRuntimeTuning, tick_size: f64) -> FeatureConfig {
    FeatureConfig {
        micro_vwap_levels: tuning.micro_vwap_levels,
        tick_trade_k: tuning.tick_trade_k,
        contract_entropy_depth: tuning.contract_entropy_depth,
        mid_buffer_len: tuning.mid_buffer_len,
        heavy_max_samples: tuning.heavy_max_samples,
        tick_size,
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::sync::{broadcast, mpsc, watch};
    use tokio::task::JoinHandle;
    use tokio::time::{Duration, timeout};

    use crate::config::{
        ActiveSourceConfig, FeatureRuntimeConfig, RemoteRuntimeConfig, RuntimeBuffersConfig,
        RuntimeConfig, StorageRuntimeConfig, TuiRuntimeConfig,
    };
    use crate::model::{
        FeatureSnapshot, InstrumentMetadata, InstrumentMetadataKind, MarketEvent, MarketEventKind,
        PriceLevel, SourceEvent, SpotMetadata, TradeSide, TuiBookSnapshot,
    };

    use super::spawn_symbol_engines;

    #[tokio::test]
    async fn waits_for_snapshot_before_first_publish() {
        let (tx, mut feature_rx, _tui_rx, shutdown_tx, handles) =
            setup_single_symbol_engine("BTCUSDT").await;

        tx.send(SourceEvent::MetadataUpsert(spot_metadata(
            "BTCUSDT", 1, 0.01, 1_000,
        )))
        .await
        .expect("send metadata");

        tx.send(delta_event("BTCUSDT", 1_010))
            .await
            .expect("send delta before bootstrap");

        assert!(
            timeout(Duration::from_millis(250), feature_rx.recv())
                .await
                .is_err(),
            "feature stream should stay idle until a snapshot arrives"
        );

        tx.send(snapshot_event("BTCUSDT", 1_020, 100, 101))
            .await
            .expect("send bootstrap snapshot");

        let snapshot = wait_for_feature_seq(&mut feature_rx, 1).await;
        assert_eq!(snapshot.seq, 1);

        shutdown_engine(shutdown_tx, handles).await;
    }

    #[tokio::test]
    async fn metadata_upsert_after_live_clears_book_and_requires_fresh_snapshot() {
        let (tx, mut feature_rx, mut tui_rx, shutdown_tx, handles) =
            setup_single_symbol_engine("BTCUSDT").await;

        tx.send(SourceEvent::MetadataUpsert(spot_metadata(
            "BTCUSDT", 1, 0.01, 2_000,
        )))
        .await
        .expect("send metadata");
        tx.send(snapshot_event("BTCUSDT", 2_010, 100, 101))
            .await
            .expect("send initial snapshot");

        let first = wait_for_feature_seq(&mut feature_rx, 1).await;
        assert_eq!(first.seq, 1);
        assert_eq!(first.metadata_version, 1);
        drain_feature_rx(&mut feature_rx);
        drain_tui_rx(&mut tui_rx);

        tx.send(SourceEvent::MetadataUpsert(spot_metadata(
            "BTCUSDT", 2, 0.1, 2_020,
        )))
        .await
        .expect("send rebinding metadata");

        let reset_snapshot = wait_for_tui_reset_snapshot(&mut tui_rx, 2_020).await;
        assert!(reset_snapshot.bids.is_empty());
        assert!(reset_snapshot.asks.is_empty());
        assert!((reset_snapshot.tick_size - 0.1).abs() < 1e-12);

        tx.send(delta_event("BTCUSDT", 2_030))
            .await
            .expect("send delta while awaiting snapshot");
        tx.send(trade_event("BTCUSDT", 2_031))
            .await
            .expect("send trade while awaiting snapshot");

        assert!(
            timeout(Duration::from_millis(250), feature_rx.recv())
                .await
                .is_err(),
            "feature stream should stay idle after metadata reset until snapshot bootstrap"
        );

        tx.send(snapshot_event("BTCUSDT", 2_040, 99, 102))
            .await
            .expect("send fresh bootstrap snapshot");

        let second = wait_for_feature_seq(&mut feature_rx, 2).await;
        assert_eq!(second.seq, 2);
        assert_eq!(second.metadata_version, 2);
        let second_tui = wait_for_tui_tick_size(&mut tui_rx, 0.1).await;
        assert!((second_tui.tick_size - 0.1).abs() < 1e-12);

        shutdown_engine(shutdown_tx, handles).await;
    }

    #[tokio::test]
    async fn does_not_republish_same_feature_seq_without_new_market_event() {
        let (tx, mut feature_rx, _tui_rx, shutdown_tx, handles) =
            setup_single_symbol_engine("BTCUSDT").await;

        tx.send(SourceEvent::MetadataUpsert(spot_metadata(
            "BTCUSDT", 1, 0.01, 3_000,
        )))
        .await
        .expect("send metadata");
        tx.send(snapshot_event("BTCUSDT", 3_010, 100, 101))
            .await
            .expect("send bootstrap snapshot");

        let first = wait_for_feature_seq(&mut feature_rx, 1).await;
        assert_eq!(first.seq, 1);
        drain_feature_rx(&mut feature_rx);

        assert!(
            timeout(Duration::from_millis(125), feature_rx.recv())
                .await
                .is_err(),
            "feature stream should stay idle without a new market event"
        );

        tx.send(delta_event("BTCUSDT", 3_020))
            .await
            .expect("send delta");

        let second = wait_for_feature_seq(&mut feature_rx, 2).await;
        assert_eq!(second.seq, 2);

        shutdown_engine(shutdown_tx, handles).await;
    }

    async fn setup_single_symbol_engine(
        symbol: &str,
    ) -> (
        mpsc::Sender<SourceEvent>,
        broadcast::Receiver<FeatureSnapshot>,
        broadcast::Receiver<TuiBookSnapshot>,
        watch::Sender<bool>,
        Vec<JoinHandle<()>>,
    ) {
        let config = test_runtime_config(symbol);
        let (feature_tx, feature_rx) = broadcast::channel(128);
        let (tui_tx, tui_rx) = broadcast::channel(128);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (symbol_txs, handles) = spawn_symbol_engines(
            &config,
            feature_tx,
            None,
            Some(tui_tx),
            config.tui.depth_levels,
            shutdown_rx,
        )
        .expect("spawn symbol engines");
        let tx = symbol_txs
            .get(symbol)
            .expect("missing symbol sender")
            .clone();
        (tx, feature_rx, tui_rx, shutdown_tx, handles)
    }

    fn test_runtime_config(symbol: &str) -> RuntimeConfig {
        RuntimeConfig {
            source: ActiveSourceConfig::Mock {
                symbols: vec![symbol.to_string()],
            },
            feature: FeatureRuntimeConfig {
                micro_vwap_levels: 3,
                tick_trade_k: 8,
                contract_entropy_depth: 3,
                heavy_feature_hz: 20.0,
                publish_hz: 40.0,
                mid_buffer_len: 128,
                heavy_max_samples: 256,
            },
            runtime: RuntimeBuffersConfig {
                event_channel_capacity: 64,
                per_symbol_channel_capacity: 64,
                feature_broadcast_capacity: 64,
            },
            remote: RemoteRuntimeConfig {
                enabled: false,
                grpc_bind: "127.0.0.1:50051"
                    .parse::<SocketAddr>()
                    .expect("grpc socket"),
            },
            tui: TuiRuntimeConfig {
                enabled: true,
                depth_levels: 5,
                broadcast_capacity: 64,
            },
            storage: StorageRuntimeConfig {
                path: None,
                channel_capacity: 64,
            },
        }
    }

    fn spot_metadata(
        symbol: &str,
        version: u64,
        tick_size: f64,
        ts_recv_ms: i64,
    ) -> InstrumentMetadata {
        InstrumentMetadata {
            source: "mock".to_string(),
            instrument: symbol.to_string(),
            version,
            ts_recv_ms,
            kind: InstrumentMetadataKind::Spot(SpotMetadata {
                venue_symbol: symbol.to_string(),
                base_asset: "BTC".to_string(),
                quote_asset: "USDT".to_string(),
                tick_size,
                size_step: Some(0.001),
                min_size: Some(0.001),
                min_notional: Some(5.0),
            }),
        }
    }

    fn snapshot_event(
        symbol: &str,
        ts_recv_ms: i64,
        bid_ticks: i64,
        ask_ticks: i64,
    ) -> SourceEvent {
        SourceEvent::Market(MarketEvent {
            exchange: "mock".to_string(),
            instrument: symbol.to_string(),
            seq: None,
            ts_recv_ms,
            ts_exch_ms: None,
            kind: MarketEventKind::Snapshot {
                bids: vec![PriceLevel {
                    price_ticks: bid_ticks,
                    size: 1.0,
                }],
                asks: vec![PriceLevel {
                    price_ticks: ask_ticks,
                    size: 1.2,
                }],
            },
        })
    }

    fn delta_event(symbol: &str, ts_recv_ms: i64) -> SourceEvent {
        SourceEvent::Market(MarketEvent {
            exchange: "mock".to_string(),
            instrument: symbol.to_string(),
            seq: None,
            ts_recv_ms,
            ts_exch_ms: None,
            kind: MarketEventKind::Delta {
                bids: vec![PriceLevel {
                    price_ticks: 99,
                    size: 0.7,
                }],
                asks: Vec::new(),
            },
        })
    }

    fn trade_event(symbol: &str, ts_recv_ms: i64) -> SourceEvent {
        SourceEvent::Market(MarketEvent {
            exchange: "mock".to_string(),
            instrument: symbol.to_string(),
            seq: None,
            ts_recv_ms,
            ts_exch_ms: None,
            kind: MarketEventKind::Trade {
                price_ticks: 100,
                size: 0.1,
                side: TradeSide::Buy,
            },
        })
    }

    async fn wait_for_feature_seq(
        feature_rx: &mut broadcast::Receiver<FeatureSnapshot>,
        min_seq: u64,
    ) -> FeatureSnapshot {
        loop {
            let snapshot = timeout(Duration::from_secs(2), feature_rx.recv())
                .await
                .expect("feature receive timeout")
                .expect("feature channel closed");
            if snapshot.seq >= min_seq {
                return snapshot;
            }
        }
    }

    async fn wait_for_tui_reset_snapshot(
        tui_rx: &mut broadcast::Receiver<TuiBookSnapshot>,
        ts_recv_ms: i64,
    ) -> TuiBookSnapshot {
        loop {
            let snapshot = timeout(Duration::from_secs(2), tui_rx.recv())
                .await
                .expect("tui receive timeout")
                .expect("tui channel closed");
            if snapshot.ts_recv_ms == ts_recv_ms
                && snapshot.bids.is_empty()
                && snapshot.asks.is_empty()
            {
                return snapshot;
            }
        }
    }

    async fn wait_for_tui_tick_size(
        tui_rx: &mut broadcast::Receiver<TuiBookSnapshot>,
        expected_tick_size: f64,
    ) -> TuiBookSnapshot {
        loop {
            let snapshot = timeout(Duration::from_secs(2), tui_rx.recv())
                .await
                .expect("tui receive timeout")
                .expect("tui channel closed");
            if (snapshot.tick_size - expected_tick_size).abs() < 1e-12 {
                return snapshot;
            }
        }
    }

    fn drain_feature_rx(feature_rx: &mut broadcast::Receiver<FeatureSnapshot>) {
        loop {
            match feature_rx.try_recv() {
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => break,
            }
        }
    }

    fn drain_tui_rx(tui_rx: &mut broadcast::Receiver<TuiBookSnapshot>) {
        loop {
            match tui_rx.try_recv() {
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                Err(broadcast::error::TryRecvError::Empty) => break,
                Err(broadcast::error::TryRecvError::Closed) => break,
            }
        }
    }

    async fn shutdown_engine(shutdown_tx: watch::Sender<bool>, mut handles: Vec<JoinHandle<()>>) {
        let _ = shutdown_tx.send(true);
        while let Some(handle) = handles.pop() {
            handle.await.expect("join symbol engine");
        }
    }
}
