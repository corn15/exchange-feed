pub mod binance_spot;
pub mod coinbase_spot;
pub mod mock;
pub mod polymarket;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{mpsc, watch};

use crate::config::{ActiveSourceConfig, RuntimeConfig};
use crate::model::SourceEvent;

#[async_trait]
pub trait MarketDataSource: Send {
    async fn init(&mut self) -> Result<()>;
    async fn run(
        self: Box<Self>,
        tx: mpsc::Sender<SourceEvent>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<()>;
}

pub fn build_source(config: &RuntimeConfig) -> Result<Box<dyn MarketDataSource>> {
    let source: Box<dyn MarketDataSource> = match &config.source {
        ActiveSourceConfig::Mock { symbols } => Box::new(mock::MockSource::new(
            config.exchange().to_string(),
            symbols.clone(),
        )),
        ActiveSourceConfig::BinanceSpot {
            symbols,
            rest_base_url,
            ws_base_url,
            snapshot_limit,
        } => Box::new(binance_spot::BinanceSpotSource::new(
            config.exchange().to_string(),
            symbols.clone(),
            rest_base_url.clone(),
            ws_base_url.clone(),
            *snapshot_limit,
        )),
        ActiveSourceConfig::CoinbaseSpot {
            symbols,
            rest_base_url,
            ws_base_url,
        } => Box::new(coinbase_spot::CoinbaseSpotSource::new(
            config.exchange().to_string(),
            symbols.clone(),
            rest_base_url.clone(),
            ws_base_url.clone(),
        )),
        ActiveSourceConfig::Polymarket {
            config: poly_config,
            ..
        } => Box::new(polymarket::PolymarketSource::new(
            config.exchange().to_string(),
            poly_config.clone(),
        )),
    };
    Ok(source)
}
