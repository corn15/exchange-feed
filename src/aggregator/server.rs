use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use futures_util::{Stream, StreamExt};
use tokio::sync::{RwLock, broadcast, watch};
use tokio_stream::wrappers::BroadcastStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::pb::public as public_pb;

type FeatureResultStream =
    Pin<Box<dyn Stream<Item = std::result::Result<public_pb::FeatureUpdate, Status>> + Send>>;

static NEXT_SUBSCRIBE_ID: AtomicU64 = AtomicU64::new(1);

pub struct AggregatorGrpcServer {
    bind_addr: std::net::SocketAddr,
    live_tx: broadcast::Sender<public_pb::FeatureUpdate>,
    cache: Arc<RwLock<std::collections::HashMap<String, public_pb::FeatureUpdate>>>,
}

impl AggregatorGrpcServer {
    pub fn new(
        bind_addr: std::net::SocketAddr,
        live_tx: broadcast::Sender<public_pb::FeatureUpdate>,
        cache: Arc<RwLock<std::collections::HashMap<String, public_pb::FeatureUpdate>>>,
    ) -> Self {
        Self {
            bind_addr,
            live_tx,
            cache,
        }
    }

    pub async fn run(self, mut shutdown_rx: watch::Receiver<bool>) -> Result<()> {
        let service = AggregatedFeatureStreamService {
            live_tx: self.live_tx,
            cache: self.cache,
        };
        info!(bind_addr = %self.bind_addr, "aggregator grpc server started");

        Server::builder()
            .add_service(
                public_pb::feature_stream_service_server::FeatureStreamServiceServer::new(service),
            )
            .serve_with_shutdown(self.bind_addr, async move {
                let _ = shutdown_rx.changed().await;
            })
            .await?;

        Ok(())
    }
}

#[derive(Clone)]
struct AggregatedFeatureStreamService {
    live_tx: broadcast::Sender<public_pb::FeatureUpdate>,
    cache: Arc<RwLock<std::collections::HashMap<String, public_pb::FeatureUpdate>>>,
}

#[tonic::async_trait]
impl public_pb::feature_stream_service_server::FeatureStreamService
    for AggregatedFeatureStreamService
{
    type SubscribeFeaturesStream = FeatureResultStream;

    async fn subscribe_features(
        &self,
        request: Request<public_pb::SubscribeFeaturesRequest>,
    ) -> Result<Response<Self::SubscribeFeaturesStream>, Status> {
        let subscribe_id = NEXT_SUBSCRIBE_ID.fetch_add(1, Ordering::Relaxed);
        let filter = build_filter(request.into_inner().instruments);
        let mut initial = {
            let guard = self.cache.read().await;
            guard
                .values()
                .filter(|snapshot| {
                    filter.is_empty() || filter.contains(&snapshot.instrument.to_ascii_uppercase())
                })
                .cloned()
                .collect::<Vec<_>>()
        };
        initial.sort_by(|left, right| left.instrument.cmp(&right.instrument));
        info!(
            subscribe_id,
            filter_size = filter.len(),
            bootstrap_count = initial.len(),
            "aggregator grpc subscribe started"
        );

        let initial_stream = tokio_stream::iter(initial.into_iter().map(Ok));
        let mut lagged_total = 0_u64;
        let mut next_lag_log = 1_u64;
        let live_stream = BroadcastStream::new(self.live_tx.subscribe()).filter_map(move |value| {
            let result = match value {
                Ok(snapshot) => {
                    if !filter.is_empty()
                        && !filter.contains(&snapshot.instrument.to_ascii_uppercase())
                    {
                        return std::future::ready(None);
                    }
                    Some(Ok(snapshot))
                }
                Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(count)) => {
                    lagged_total = lagged_total.saturating_add(count);
                    if lagged_total >= next_lag_log {
                        warn!(
                            subscribe_id,
                            lagged_total,
                            "aggregator subscriber is slow; dropped intermediate updates"
                        );
                        next_lag_log = next_lag_log.saturating_mul(2).max(1);
                    }
                    None
                }
            };
            std::future::ready(result)
        });

        Ok(Response::new(Box::pin(initial_stream.chain(live_stream))))
    }
}

fn build_filter(values: Vec<String>) -> HashSet<String> {
    values
        .into_iter()
        .map(|value| value.to_ascii_uppercase())
        .collect()
}
