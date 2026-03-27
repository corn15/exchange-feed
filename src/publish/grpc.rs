use std::collections::HashSet;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use tokio::sync::{broadcast, watch};
use tokio_stream::wrappers::BroadcastStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::model::{FeatureOrdering, FeatureSnapshot, PublishedFeature};
use crate::pb::{internal as internal_pb, public as public_pb};
use crate::publish::RemoteFeaturePublisher;

type PublicFeatureResultStream =
    Pin<Box<dyn Stream<Item = std::result::Result<public_pb::FeatureUpdate, Status>> + Send>>;
type InternalFeatureResultStream = Pin<
    Box<dyn Stream<Item = std::result::Result<internal_pb::SourceFeatureUpdate, Status>> + Send>,
>;

static NEXT_SUBSCRIBE_ID: AtomicU64 = AtomicU64::new(1);

pub struct GrpcFeaturePublisher {
    bind_addr: SocketAddr,
    feature_tx: broadcast::Sender<PublishedFeature>,
}

impl GrpcFeaturePublisher {
    pub fn new(
        bind_addr: SocketAddr,
        feature_tx: broadcast::Sender<PublishedFeature>,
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
        let public_service = FeatureStreamServiceImpl {
            feature_tx: self.feature_tx.clone(),
        };
        let internal_service = SourceFeatureStreamServiceImpl {
            feature_tx: self.feature_tx.clone(),
        };
        info!(bind_addr = %self.bind_addr, "grpc feature publisher started");

        Server::builder()
            .add_service(
                public_pb::feature_stream_service_server::FeatureStreamServiceServer::new(
                    public_service,
                ),
            )
            .add_service(
                internal_pb::source_feature_stream_service_server::SourceFeatureStreamServiceServer::new(
                    internal_service,
                ),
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
    feature_tx: broadcast::Sender<PublishedFeature>,
}

#[tonic::async_trait]
impl public_pb::feature_stream_service_server::FeatureStreamService for FeatureStreamServiceImpl {
    type SubscribeFeaturesStream = PublicFeatureResultStream;

    async fn subscribe_features(
        &self,
        request: Request<public_pb::SubscribeFeaturesRequest>,
    ) -> Result<Response<Self::SubscribeFeaturesStream>, Status> {
        let subscribe_id = NEXT_SUBSCRIBE_ID.fetch_add(1, Ordering::Relaxed);
        let filter = build_filter(request.into_inner().instruments);
        info!(
            subscribe_id,
            filter_size = filter.len(),
            "grpc feature subscribe started"
        );
        let stream = filtered_broadcast_stream(
            self.feature_tx.clone(),
            subscribe_id,
            filter,
            map_public_feature,
        );
        Ok(Response::new(Box::pin(stream)))
    }
}

#[derive(Clone)]
struct SourceFeatureStreamServiceImpl {
    feature_tx: broadcast::Sender<PublishedFeature>,
}

#[tonic::async_trait]
impl internal_pb::source_feature_stream_service_server::SourceFeatureStreamService
    for SourceFeatureStreamServiceImpl
{
    type SubscribeSourceFeaturesStream = InternalFeatureResultStream;

    async fn subscribe_source_features(
        &self,
        request: Request<public_pb::SubscribeFeaturesRequest>,
    ) -> Result<Response<Self::SubscribeSourceFeaturesStream>, Status> {
        let subscribe_id = NEXT_SUBSCRIBE_ID.fetch_add(1, Ordering::Relaxed);
        let filter = build_filter(request.into_inner().instruments);
        info!(
            subscribe_id,
            filter_size = filter.len(),
            "grpc internal feature subscribe started"
        );
        let stream = filtered_broadcast_stream(
            self.feature_tx.clone(),
            subscribe_id,
            filter,
            map_internal_feature,
        );
        Ok(Response::new(Box::pin(stream)))
    }
}

fn build_filter(values: Vec<String>) -> HashSet<String> {
    values
        .into_iter()
        .map(|value| value.to_ascii_uppercase())
        .collect()
}

fn filtered_broadcast_stream<T, F>(
    feature_tx: broadcast::Sender<PublishedFeature>,
    subscribe_id: u64,
    filter: HashSet<String>,
    mapper: F,
) -> impl Stream<Item = std::result::Result<T, Status>> + Send
where
    T: Send + 'static,
    F: Fn(PublishedFeature) -> T + Copy + Send + 'static,
{
    let mut lagged_total = 0_u64;
    let mut next_lag_log = 1_u64;
    BroadcastStream::new(feature_tx.subscribe()).filter_map(move |value| {
        let result = match value {
            Ok(snapshot) => {
                if !filter.is_empty()
                    && !filter.contains(&snapshot.feature.instrument.to_ascii_uppercase())
                {
                    return std::future::ready(None);
                }
                Some(Ok(mapper(snapshot)))
            }
            Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(count)) => {
                lagged_total = lagged_total.saturating_add(count);
                if lagged_total >= next_lag_log {
                    warn!(
                        subscribe_id,
                        lagged_total, "grpc subscriber is slow; dropped intermediate updates"
                    );
                    next_lag_log = next_lag_log.saturating_mul(2).max(1);
                }
                None
            }
        };
        std::future::ready(result)
    })
}

pub fn map_public_feature(value: PublishedFeature) -> public_pb::FeatureUpdate {
    map_public_snapshot(value.feature)
}

pub fn map_public_snapshot(value: FeatureSnapshot) -> public_pb::FeatureUpdate {
    public_pb::FeatureUpdate {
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
        best_bid_price: value.best_bid_price.unwrap_or_default(),
        has_best_bid_price: value.best_bid_price.is_some(),
        best_ask_price: value.best_ask_price.unwrap_or_default(),
        has_best_ask_price: value.best_ask_price.is_some(),
        bid_vwap_price: value.bid_vwap_price.unwrap_or_default(),
        has_bid_vwap_price: value.bid_vwap_price.is_some(),
        ask_vwap_price: value.ask_vwap_price.unwrap_or_default(),
        has_ask_vwap_price: value.ask_vwap_price.is_some(),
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

pub fn map_internal_feature(value: PublishedFeature) -> internal_pb::SourceFeatureUpdate {
    internal_pb::SourceFeatureUpdate {
        feature: Some(map_public_snapshot(value.feature)),
        ordering: Some(map_ordering(value.ordering)),
    }
}

pub fn map_ordering(value: FeatureOrdering) -> internal_pb::SourceOrdering {
    internal_pb::SourceOrdering {
        book_update_id: value
            .book
            .as_ref()
            .map(|freshness| freshness.update_id)
            .unwrap_or_default(),
        has_book_update_id: value.book.is_some(),
        book_ts_exch_ms: value
            .book
            .as_ref()
            .and_then(|freshness| freshness.ts_exch_ms)
            .unwrap_or_default(),
        has_book_ts_exch_ms: value
            .book
            .as_ref()
            .and_then(|freshness| freshness.ts_exch_ms)
            .is_some(),
        trade_agg_id: value
            .trade
            .as_ref()
            .map(|freshness| freshness.agg_id)
            .unwrap_or_default(),
        has_trade_agg_id: value.trade.is_some(),
        trade_ts_exch_ms: value
            .trade
            .as_ref()
            .and_then(|freshness| freshness.ts_exch_ms)
            .unwrap_or_default(),
        has_trade_ts_exch_ms: value
            .trade
            .as_ref()
            .and_then(|freshness| freshness.ts_exch_ms)
            .is_some(),
        heavy_base_book_update_id: value
            .heavy
            .as_ref()
            .map(|freshness| freshness.base_book_update_id)
            .unwrap_or_default(),
        has_heavy_base_book_update_id: value.heavy.is_some(),
        heavy_base_ts_exch_ms: value
            .heavy
            .as_ref()
            .and_then(|freshness| freshness.base_ts_exch_ms)
            .unwrap_or_default(),
        has_heavy_base_ts_exch_ms: value
            .heavy
            .as_ref()
            .and_then(|freshness| freshness.base_ts_exch_ms)
            .is_some(),
    }
}
