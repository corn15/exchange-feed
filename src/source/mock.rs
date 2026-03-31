use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{mpsc, watch};

use crate::model::{
    InstrumentMetadata, InstrumentMetadataKind, MarketEvent, MarketEventKind, PriceLevel,
    SourceEvent, SpotMetadata, TradeSide,
};
use crate::source::MarketDataSource;

pub struct MockSource {
    exchange: String,
    symbols: Vec<String>,
    tick_size: f64,
}

impl MockSource {
    pub fn new(exchange: String, symbols: Vec<String>) -> Self {
        Self {
            exchange,
            symbols,
            tick_size: 0.01,
        }
    }
}

#[async_trait]
impl MarketDataSource for MockSource {
    async fn init(&mut self) -> Result<()> {
        Ok(())
    }

    async fn run(
        self: Box<Self>,
        tx: mpsc::Sender<SourceEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut states = HashMap::new();
        for (idx, symbol) in self.symbols.iter().enumerate() {
            states.insert(
                symbol.clone(),
                SymbolState {
                    mid_ticks: 1_000_000 + (idx as i64 * 10_000),
                    seq: 0,
                    phase: 0,
                },
            );
        }

        for symbol in &self.symbols {
            tx.send(SourceEvent::MetadataUpsert(InstrumentMetadata {
                source: self.exchange.clone(),
                instrument: symbol.clone(),
                version: 1,
                ts_recv_ms: now_ms(),
                kind: InstrumentMetadataKind::Spot(SpotMetadata {
                    venue_symbol: symbol.clone(),
                    base_asset: symbol.clone(),
                    quote_asset: "QUOTE".to_string(),
                    tick_size: self.tick_size,
                    size_step: None,
                    min_size: None,
                    min_notional: None,
                }),
            }))
            .await?;
        }

        for symbol in &self.symbols {
            let state = states
                .get(symbol)
                .expect("symbol state must exist for initial snapshot");
            let (bids, asks) = build_snapshot_levels(state.mid_ticks);
            let ts = now_ms();
            tx.send(SourceEvent::Market(MarketEvent {
                exchange: self.exchange.clone(),
                instrument: symbol.clone(),
                seq: Some(state.seq),
                ts_recv_ms: ts,
                ts_exch_ms: Some(ts),
                kind: MarketEventKind::Snapshot { bids, asks },
            }))
            .await?;
        }

        let mut interval = tokio::time::interval(Duration::from_millis(50));
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = interval.tick() => {
                    for symbol in &self.symbols {
                        let state = states
                            .get_mut(symbol)
                            .expect("symbol state must exist during updates");
                        state.phase = state.phase.saturating_add(1);
                        state.seq = state.seq.saturating_add(1);

                        let drift = ((state.phase % 7) as i64) - 3;
                        state.mid_ticks += drift;
                        if state.mid_ticks < 100 {
                            state.mid_ticks = 100;
                        }

                        let ts = now_ms();
                        let (bids, asks) = build_delta_levels(state.mid_ticks, state.phase);
                        tx.send(SourceEvent::Market(MarketEvent {
                            exchange: self.exchange.clone(),
                            instrument: symbol.clone(),
                            seq: Some(state.seq),
                            ts_recv_ms: ts,
                            ts_exch_ms: Some(ts),
                            kind: MarketEventKind::Delta { bids, asks },
                        }))
                        .await?;

                        let side = if state.phase % 2 == 0 {
                            TradeSide::Buy
                        } else {
                            TradeSide::Sell
                        };
                        let trade_price = if matches!(side, TradeSide::Buy) {
                            state.mid_ticks + 1
                        } else {
                            state.mid_ticks - 1
                        };
                        tx.send(SourceEvent::Market(MarketEvent {
                            exchange: self.exchange.clone(),
                            instrument: symbol.clone(),
                            seq: Some(state.seq),
                            ts_recv_ms: ts,
                            ts_exch_ms: Some(ts),
                            kind: MarketEventKind::Trade {
                                price_ticks: trade_price,
                                size: 0.5 + (state.phase % 5) as f64 * 0.1,
                                side,
                            },
                        }))
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct SymbolState {
    mid_ticks: i64,
    seq: u64,
    phase: u64,
}

fn build_snapshot_levels(mid_ticks: i64) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
    let mut bids = Vec::with_capacity(30);
    let mut asks = Vec::with_capacity(30);
    for i in 0..30_i64 {
        bids.push(PriceLevel {
            price_ticks: mid_ticks - i - 1,
            size: 2.0 + (i as f64 * 0.1),
        });
        asks.push(PriceLevel {
            price_ticks: mid_ticks + i + 1,
            size: 2.0 + (i as f64 * 0.1),
        });
    }
    (bids, asks)
}

fn build_delta_levels(mid_ticks: i64, phase: u64) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
    let mut bids = Vec::with_capacity(5);
    let mut asks = Vec::with_capacity(5);
    for i in 0..5_i64 {
        let remove_level = (phase + i as u64).is_multiple_of(29);
        bids.push(PriceLevel {
            price_ticks: mid_ticks - i - 1,
            size: if remove_level {
                0.0
            } else {
                1.0 + ((phase + i as u64) % 11) as f64 * 0.2
            },
        });
        asks.push(PriceLevel {
            price_ticks: mid_ticks + i + 1,
            size: if remove_level {
                0.0
            } else {
                1.0 + ((phase + i as u64 + 3) % 11) as f64 * 0.2
            },
        });
    }
    (bids, asks)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as i64
}
