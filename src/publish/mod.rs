pub mod grpc;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::{broadcast, watch};

use crate::model::InstrumentMetadata;

#[derive(Debug)]
pub struct MetadataHub {
    latest_by_instrument: RwLock<HashMap<String, InstrumentMetadata>>,
    tx: broadcast::Sender<InstrumentMetadata>,
}

impl MetadataHub {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self {
            latest_by_instrument: RwLock::new(HashMap::new()),
            tx,
        }
    }

    pub fn publish(&self, metadata: InstrumentMetadata) {
        self.latest_by_instrument
            .write()
            .expect("metadata hub write lock poisoned")
            .insert(metadata.instrument.clone(), metadata.clone());
        let _ = self.tx.send(metadata);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<InstrumentMetadata> {
        self.tx.subscribe()
    }

    pub fn snapshot_filtered(&self, filter: &HashSet<String>) -> Vec<InstrumentMetadata> {
        let mut metadata = self
            .latest_by_instrument
            .read()
            .expect("metadata hub read lock poisoned")
            .values()
            .filter(|value| {
                filter.is_empty() || filter.contains(&value.instrument.to_ascii_uppercase())
            })
            .cloned()
            .collect::<Vec<_>>();
        metadata.sort_by(|left, right| left.instrument.cmp(&right.instrument));
        metadata
    }
}

#[async_trait]
pub trait RemotePublisher: Send + Sync {
    async fn run(self: Arc<Self>, shutdown_rx: watch::Receiver<bool>) -> Result<()>;
}
