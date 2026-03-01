pub mod grpc;

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::watch;

#[async_trait]
pub trait RemoteFeaturePublisher: Send + Sync {
    async fn run(self: Arc<Self>, shutdown_rx: watch::Receiver<bool>) -> Result<()>;
}
