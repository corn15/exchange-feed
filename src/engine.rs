use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::cli::RuntimeConfig;
use crate::feature_calc::{FeatureComputer, FeatureConfig};
use crate::instrument::InstrumentSpec;
use crate::model::{
    BookFreshness, FeatureOrdering, MarketEvent, MarketEventKind, PersistedRecord,
    PublishedFeature, TradeFreshness, TuiBookSnapshot,
};
use crate::order_book::L2OrderBook;

pub fn spawn_symbol_engines(
    config: &RuntimeConfig,
    instrument_specs: HashMap<String, InstrumentSpec>,
    feature_tx: broadcast::Sender<PublishedFeature>,
    storage_tx: Option<mpsc::Sender<PersistedRecord>>,
    tui_tx: Option<broadcast::Sender<TuiBookSnapshot>>,
    tui_depth_levels: usize,
    shutdown_rx: watch::Receiver<bool>,
) -> Result<(
    HashMap<String, mpsc::Sender<MarketEvent>>,
    Vec<JoinHandle<()>>,
)> {
    let mut symbol_txs = HashMap::new();
    let mut handles = Vec::new();

    for symbol in &config.symbols {
        let (tx, mut rx) = mpsc::channel::<MarketEvent>(config.per_symbol_channel_capacity);
        symbol_txs.insert(symbol.clone(), tx);

        let spec = instrument_specs
            .get(symbol)
            .with_context(|| format!("missing InstrumentSpec for symbol: {symbol}"))?
            .clone();

        let mut shutdown_rx = shutdown_rx.clone();
        let mut heavy_tick = tokio::time::interval(Duration::from_secs_f64(
            1.0 / config.heavy_feature_hz.max(0.1),
        ));
        let mut publish_tick =
            tokio::time::interval(Duration::from_secs_f64(1.0 / config.publish_hz.max(0.1)));
        let feature_tx = feature_tx.clone();
        let storage_tx = storage_tx.clone();
        let tui_tx = tui_tx.clone();
        let exchange = config.exchange.clone();
        let symbol = symbol.clone();
        let feature_cfg = FeatureConfig {
            micro_vwap_levels: config.micro_vwap_levels,
            tick_trade_k: config.tick_trade_k,
            contract_entropy_depth: config.contract_entropy_depth,
            mid_buffer_len: config.mid_buffer_len,
            heavy_max_samples: config.heavy_max_samples,
            tick_size: spec.tick_size,
        };

        let handle = tokio::spawn(async move {
            let mut book = L2OrderBook::default();
            let mut features = FeatureComputer::new(feature_cfg, exchange.clone(), symbol.clone());
            let mut seq: u64 = 0;
            let mut book_freshness: Option<BookFreshness> = None;
            let mut trade_freshness: Option<TradeFreshness> = None;
            let mut heavy_freshness = None;

            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = heavy_tick.tick() => {
                        features.recompute_heavy_features(&book);
                        heavy_freshness = book_freshness.as_ref().map(|freshness| {
                            crate::model::HeavyFreshness {
                                base_book_update_id: freshness.update_id,
                                base_ts_exch_ms: freshness.ts_exch_ms,
                            }
                        });
                    }
                    _ = publish_tick.tick() => {
                        let feature_snapshot = features.snapshot(seq);
                        let ts_recv_ms = feature_snapshot.ts_recv_ms;
                        let _ = feature_tx.send(PublishedFeature {
                            feature: feature_snapshot,
                            ordering: FeatureOrdering {
                                book: book_freshness.clone(),
                                trade: trade_freshness.clone(),
                                heavy: heavy_freshness.clone(),
                            },
                        });
                        if let Some(tui_tx) = &tui_tx {
                            let (bids, asks) = book.top_levels(tui_depth_levels);
                            let _ = tui_tx.send(TuiBookSnapshot {
                                exchange: exchange.clone(),
                                instrument: symbol.clone(),
                                seq,
                                ts_recv_ms,
                                bids,
                                asks,
                            });
                        }
                    }
                    maybe_event = rx.recv() => {
                        let event = match maybe_event {
                            Some(event) => event,
                            None => break,
                        };
                        seq = seq.saturating_add(1);
                        if let Some(storage) = &storage_tx {
                            if storage.send(PersistedRecord::MarketEvent(event.clone())).await.is_err() {
                                warn!(symbol = %symbol, "storage channel closed");
                            }
                        }
                        match &event.kind {
                            MarketEventKind::Snapshot { .. } | MarketEventKind::Delta { .. } => {
                                if let Some(update_id) = event.seq {
                                    book_freshness = Some(BookFreshness {
                                        update_id,
                                        ts_exch_ms: event.ts_exch_ms,
                                    });
                                }
                            }
                            MarketEventKind::Trade { .. } => {
                                if let Some(agg_id) = event.seq {
                                    trade_freshness = Some(TradeFreshness {
                                        agg_id,
                                        ts_exch_ms: event.ts_exch_ms,
                                    });
                                }
                            }
                        }
                        process_event(&mut book, &mut features, event);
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
    mut input_rx: mpsc::Receiver<MarketEvent>,
    symbol_txs: HashMap<String, mpsc::Sender<MarketEvent>>,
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
                    if let Some(tx) = symbol_txs.get(&event.instrument) {
                        if tx.send(event).await.is_err() {
                            warn!("symbol channel closed");
                        }
                    } else {
                        warn!(instrument = %event.instrument, "dropping event for unknown symbol");
                    }
                }
            }
        }
        debug!("router stopped");
    })
}

fn process_event(book: &mut L2OrderBook, features: &mut FeatureComputer, event: MarketEvent) {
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
