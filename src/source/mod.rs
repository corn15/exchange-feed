pub mod mock;

use std::collections::HashMap;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{mpsc, watch};

use crate::cli::{RuntimeConfig, SourceKind};
use crate::instrument::InstrumentSpec;
use crate::model::MarketEvent;

#[derive(Debug, Clone)]
pub struct SourceInit {
    pub instrument_specs: HashMap<String, InstrumentSpec>,
}

#[async_trait]
pub trait MarketDataSource: Send {
    async fn init(&mut self) -> Result<SourceInit>;
    async fn run(
        self: Box<Self>,
        tx: mpsc::Sender<MarketEvent>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<()>;
}

pub fn build_source(config: &RuntimeConfig) -> Box<dyn MarketDataSource> {
    match config.source {
        SourceKind::Mock => Box::new(mock::MockSource::new(
            config.exchange.clone(),
            config.symbols.clone(),
        )),
    }
}
