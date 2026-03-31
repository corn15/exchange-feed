use std::collections::HashMap;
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

pub fn spawn_symbol_engines(
    config: &RuntimeConfig,
    feature_tx: broadcast::Sender<FeatureSnapshot>,
    tui_tx: Option<broadcast::Sender<TuiBookSnapshot>>,
    tui_depth_levels: usize,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(
    HashMap<String, mpsc::Sender<SourceEvent>>,
    Vec<JoinHandle<()>>,
)> {
    let mut symbol_txs = HashMap::new();
    let mut handles = Vec::new();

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
        let tui_tx = tui_tx.clone();
        let exchange = config.exchange().to_string();
        let symbol = symbol.clone();
        let micro_vwap_levels = config.feature.micro_vwap_levels;
        let tick_trade_k = config.feature.tick_trade_k;
        let contract_entropy_depth = config.feature.contract_entropy_depth;
        let mid_buffer_len = config.feature.mid_buffer_len;
        let heavy_max_samples = config.feature.heavy_max_samples;

        let handle = tokio::spawn(async move {
            let mut book = L2OrderBook::default();
            let mut metadata: Option<InstrumentMetadata> = None;
            let mut features: Option<FeatureComputer> = None;
            let mut seq: u64 = 0;

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = heavy_tick.tick() => {
                        if let Some(features) = &mut features {
                            features.recompute_heavy_features(&book);
                        }
                    }
                    _ = publish_tick.tick() => {
                        let Some(features) = &features else {
                            continue;
                        };
                        let feature_snapshot = features.snapshot(seq);
                        let ts_recv_ms = feature_snapshot.ts_recv_ms;
                        let _ = feature_tx.send(feature_snapshot);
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
                                let tick_size = value.kind.tick_size();
                                metadata = Some(value);
                                if features.is_none() {
                                    features = Some(FeatureComputer::new(
                                        build_feature_config(
                                            micro_vwap_levels,
                                            tick_trade_k,
                                            contract_entropy_depth,
                                            mid_buffer_len,
                                            heavy_max_samples,
                                            tick_size,
                                        ),
                                        exchange.clone(),
                                        symbol.clone(),
                                    ));
                                }
                            }
                            SourceEvent::InstrumentReset(value) => {
                                if let Some(current_metadata) = &metadata {
                                    if current_metadata.version != value.metadata_version {
                                        warn!(
                                            symbol = %symbol,
                                            expected = current_metadata.version,
                                            got = value.metadata_version,
                                            "reset metadata version mismatch"
                                        );
                                    }
                                    let tick_size = current_metadata.kind.tick_size();
                                    book = L2OrderBook::default();
                                    features = Some(FeatureComputer::new(
                                        build_feature_config(
                                            micro_vwap_levels,
                                            tick_trade_k,
                                            contract_entropy_depth,
                                            mid_buffer_len,
                                            heavy_max_samples,
                                            tick_size,
                                        ),
                                        exchange.clone(),
                                        symbol.clone(),
                                    ));
                                } else {
                                    warn!(symbol = %symbol, "dropping reset because metadata is not initialized");
                                }
                            }
                            SourceEvent::Market(value) => {
                                let Some(current_metadata) = &metadata else {
                                    warn!(symbol = %symbol, "dropping market event before metadata upsert");
                                    continue;
                                };
                                let tick_size = current_metadata.kind.tick_size();
                                if features.is_none() {
                                    features = Some(FeatureComputer::new(
                                        build_feature_config(
                                            micro_vwap_levels,
                                            tick_trade_k,
                                            contract_entropy_depth,
                                            mid_buffer_len,
                                            heavy_max_samples,
                                            tick_size,
                                        ),
                                        exchange.clone(),
                                        symbol.clone(),
                                    ));
                                }
                                seq = seq.saturating_add(1);
                                if let Some(features) = &mut features {
                                    process_market_event(&mut book, features, value);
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
        SourceEvent::InstrumentReset(value) => PersistedRecord::InstrumentReset(value.clone()),
    }
}

fn build_feature_config(
    micro_vwap_levels: usize,
    tick_trade_k: usize,
    contract_entropy_depth: usize,
    mid_buffer_len: usize,
    heavy_max_samples: usize,
    tick_size: f64,
) -> FeatureConfig {
    FeatureConfig {
        micro_vwap_levels,
        tick_trade_k,
        contract_entropy_depth,
        mid_buffer_len,
        heavy_max_samples,
        tick_size,
    }
}
