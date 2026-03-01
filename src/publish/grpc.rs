use std::collections::HashSet;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use futures_util::Stream;
use tokio::sync::{broadcast, mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use tracing::info;

use crate::model::FeatureSnapshot;
use crate::publish::RemoteFeaturePublisher;

pub mod pb {
    tonic::include_proto!("exchangefeed.v1");
}

type FeatureResultStream =
    Pin<Box<dyn Stream<Item = std::result::Result<pb::FeatureUpdate, Status>> + Send>>;

pub struct GrpcFeaturePublisher {
    bind_addr: SocketAddr,
    feature_tx: broadcast::Sender<FeatureSnapshot>,
}

impl GrpcFeaturePublisher {
    pub fn new(
        bind_addr: SocketAddr,
        feature_tx: broadcast::Sender<FeatureSnapshot>,
    ) -> Result<Self> {
        Ok(Self {
            bind_addr,
            feature_tx,
        })
    }
}

#[async_trait]
impl RemoteFeaturePublisher for GrpcFeaturePublisher {
    async fn run(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) -> Result<()> {
        let service = FeatureStreamServiceImpl {
            feature_tx: self.feature_tx.clone(),
        };
        info!(bind_addr = %self.bind_addr, "grpc feature publisher started");

        Server::builder()
            .add_service(
                pb::feature_stream_service_server::FeatureStreamServiceServer::new(service),
            )
            .serve_with_shutdown(self.bind_addr, async move {
                let _ = shutdown_rx.changed().await;
            })
            .await?;
        Ok(())
    }
}

#[derive(Clone)]
struct FeatureStreamServiceImpl {
    feature_tx: broadcast::Sender<FeatureSnapshot>,
}

#[tonic::async_trait]
impl pb::feature_stream_service_server::FeatureStreamService for FeatureStreamServiceImpl {
    type SubscribeFeaturesStream = FeatureResultStream;

    async fn subscribe_features(
        &self,
        request: Request<pb::SubscribeFeaturesRequest>,
    ) -> Result<Response<Self::SubscribeFeaturesStream>, Status> {
        let filter: HashSet<String> = request
            .into_inner()
            .instruments
            .into_iter()
            .map(|s| s.to_ascii_uppercase())
            .collect();
        let mut feature_rx = self.feature_tx.subscribe();
        let (tx, rx) = mpsc::channel(1024);

        tokio::spawn(async move {
            loop {
                match feature_rx.recv().await {
                    Ok(snapshot) => {
                        if !filter.is_empty()
                            && !filter.contains(&snapshot.instrument.to_ascii_uppercase())
                        {
                            continue;
                        }
                        if tx.send(Ok(map_feature(snapshot))).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

fn map_feature(value: FeatureSnapshot) -> pb::FeatureUpdate {
    pb::FeatureUpdate {
        exchange: value.exchange,
        instrument: value.instrument,
        seq: value.seq,
        ts_recv_ms: value.ts_recv_ms,
        ts_exch_ms: value.ts_exch_ms.unwrap_or_default(),
        has_ts_exch_ms: value.ts_exch_ms.is_some(),
        mid_price: value.mid_price.unwrap_or_default(),
        has_mid_price: value.mid_price.is_some(),
        micro_price: value.micro_price.unwrap_or_default(),
        has_micro_price: value.micro_price.is_some(),
        tick_intensity: value.tick_intensity.unwrap_or_default(),
        has_tick_intensity: value.tick_intensity.is_some(),
        sample_entropy: value.sample_entropy.unwrap_or_default(),
        has_sample_entropy: value.sample_entropy.is_some(),
        permutation_entropy: value.permutation_entropy.unwrap_or_default(),
        has_permutation_entropy: value.permutation_entropy.is_some(),
        contract_price_entropy: value.contract_price_entropy.unwrap_or_default(),
        has_contract_price_entropy: value.contract_price_entropy.is_some(),
        hurst_exponent: value.hurst_exponent.unwrap_or_default(),
        has_hurst_exponent: value.hurst_exponent.is_some(),
        microprice_divergence: value.microprice_divergence.unwrap_or_default(),
        has_microprice_divergence: value.microprice_divergence.is_some(),
    }
}
