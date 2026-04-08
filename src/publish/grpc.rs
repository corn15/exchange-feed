use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_stream::wrappers::{BroadcastStream, ReceiverStream};
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use crate::model::{FeatureSnapshot, InstrumentMetadata, InstrumentMetadataKind};
use crate::publish::{MetadataHub, RemotePublisher};

pub mod pb {
    tonic::include_proto!("exchangefeed.v1");
}

type FeatureResultStream =
    Pin<Box<dyn Stream<Item = std::result::Result<pb::FeatureUpdate, Status>> + Send>>;
type MetadataResultStream =
    Pin<Box<dyn Stream<Item = std::result::Result<pb::MetadataUpdate, Status>> + Send>>;

static NEXT_FEATURE_SUBSCRIBE_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_METADATA_SUBSCRIBE_ID: AtomicU64 = AtomicU64::new(1);

pub struct GrpcRemotePublisher {
    bind_addr: SocketAddr,
    feature_tx: broadcast::Sender<FeatureSnapshot>,
    metadata_hub: Arc<MetadataHub>,
}

impl GrpcRemotePublisher {
    pub fn new(
        bind_addr: SocketAddr,
        feature_tx: broadcast::Sender<FeatureSnapshot>,
        metadata_hub: Arc<MetadataHub>,
    ) -> Result<Self> {
        Ok(Self {
            bind_addr,
            feature_tx,
            metadata_hub,
        })
    }
}

#[async_trait]
impl RemotePublisher for GrpcRemotePublisher {
    async fn run(self: Arc<Self>, mut shutdown_rx: watch::Receiver<bool>) -> Result<()> {
        let service = GrpcStreamServiceImpl {
            feature_tx: self.feature_tx.clone(),
            metadata_hub: self.metadata_hub.clone(),
        };
        info!(bind_addr = %self.bind_addr, "grpc remote publisher started");

        Server::builder()
            .add_service(pb::feed_service_server::FeedServiceServer::new(service))
            .serve_with_shutdown(self.bind_addr, async move {
                let _ = shutdown_rx.changed().await;
            })
            .await?;
        Ok(())
    }
}

#[derive(Clone)]
struct GrpcStreamServiceImpl {
    feature_tx: broadcast::Sender<FeatureSnapshot>,
    metadata_hub: Arc<MetadataHub>,
}

#[tonic::async_trait]
impl pb::feed_service_server::FeedService for GrpcStreamServiceImpl {
    type SubscribeFeaturesStream = FeatureResultStream;
    type SubscribeMetadataStream = MetadataResultStream;

    async fn subscribe_features(
        &self,
        request: Request<pb::SubscribeFeaturesRequest>,
    ) -> Result<Response<Self::SubscribeFeaturesStream>, Status> {
        let feature_subscribe_id = NEXT_FEATURE_SUBSCRIBE_ID.fetch_add(1, Ordering::Relaxed);
        let filter = normalize_filter(request.into_inner().instruments);
        info!(
            feature_subscribe_id,
            filter_size = filter.len(),
            "grpc feature subscribe started"
        );
        let mut lagged_total = 0_u64;
        let mut next_lag_log = 1_u64;
        let stream = BroadcastStream::new(self.feature_tx.subscribe()).filter_map(move |value| {
            let result = match value {
                Ok(snapshot) => {
                    if !instrument_in_filter(&filter, &snapshot.instrument) {
                        return std::future::ready(None);
                    }
                    Some(Ok(map_feature(snapshot)))
                }
                Err(tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(count)) => {
                    lagged_total = lagged_total.saturating_add(count);
                    if lagged_total >= next_lag_log {
                        warn!(
                            feature_subscribe_id,
                            lagged_total,
                            "grpc feature subscriber is slow; dropped intermediate updates"
                        );
                        next_lag_log = next_lag_log.saturating_mul(2).max(1);
                    }
                    None
                }
            };
            std::future::ready(result)
        });
        Ok(Response::new(Box::pin(stream)))
    }

    async fn subscribe_metadata(
        &self,
        request: Request<pb::SubscribeMetadataRequest>,
    ) -> Result<Response<Self::SubscribeMetadataStream>, Status> {
        let metadata_subscribe_id = NEXT_METADATA_SUBSCRIBE_ID.fetch_add(1, Ordering::Relaxed);
        let filter = normalize_filter(request.into_inner().instruments);
        info!(
            metadata_subscribe_id,
            filter_size = filter.len(),
            "grpc metadata subscribe started"
        );

        let (tx, rx) = mpsc::channel::<std::result::Result<pb::MetadataUpdate, Status>>(128);
        let metadata_hub = self.metadata_hub.clone();
        tokio::spawn(async move {
            let mut latest_versions = HashMap::new();
            let mut metadata_rx = metadata_hub.subscribe();

            let initial_snapshot = metadata_hub.snapshot_filtered(&filter);
            if !send_metadata_batch(&tx, &filter, &mut latest_versions, initial_snapshot).await {
                return;
            }

            let mut lagged_total = 0_u64;
            let mut next_lag_log = 1_u64;

            loop {
                match metadata_rx.recv().await {
                    Ok(metadata) => {
                        if !send_metadata_update(&tx, &filter, &mut latest_versions, metadata).await
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(count)) => {
                        lagged_total = lagged_total.saturating_add(count);
                        if lagged_total >= next_lag_log {
                            warn!(
                                metadata_subscribe_id,
                                lagged_total,
                                "grpc metadata subscriber lagged; resending current metadata snapshot"
                            );
                            next_lag_log = next_lag_log.saturating_mul(2).max(1);
                        }
                        let snapshot = metadata_hub.snapshot_filtered(&filter);
                        if !send_metadata_batch(&tx, &filter, &mut latest_versions, snapshot).await
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

async fn send_metadata_batch(
    tx: &mpsc::Sender<std::result::Result<pb::MetadataUpdate, Status>>,
    filter: &HashSet<String>,
    latest_versions: &mut HashMap<String, u64>,
    metadata_batch: Vec<InstrumentMetadata>,
) -> bool {
    for metadata in metadata_batch {
        if !send_metadata_update(tx, filter, latest_versions, metadata).await {
            return false;
        }
    }
    true
}

async fn send_metadata_update(
    tx: &mpsc::Sender<std::result::Result<pb::MetadataUpdate, Status>>,
    filter: &HashSet<String>,
    latest_versions: &mut HashMap<String, u64>,
    metadata: InstrumentMetadata,
) -> bool {
    if !instrument_in_filter(filter, &metadata.instrument) {
        return true;
    }

    if let Some(previous_version) = latest_versions.get(&metadata.instrument).copied() {
        if metadata.version <= previous_version {
            return true;
        }
    }

    latest_versions.insert(metadata.instrument.clone(), metadata.version);
    tx.send(Ok(map_metadata(metadata))).await.is_ok()
}

fn normalize_filter(instruments: Vec<String>) -> HashSet<String> {
    instruments
        .into_iter()
        .map(|value| value.to_ascii_uppercase())
        .collect()
}

fn instrument_in_filter(filter: &HashSet<String>, instrument: &str) -> bool {
    filter.is_empty() || filter.contains(&instrument.to_ascii_uppercase())
}

fn map_feature(value: FeatureSnapshot) -> pb::FeatureUpdate {
    pb::FeatureUpdate {
        exchange: value.exchange,
        instrument: value.instrument,
        metadata_version: value.metadata_version,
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

fn map_metadata(value: InstrumentMetadata) -> pb::MetadataUpdate {
    let metadata_kind = match value.kind {
        InstrumentMetadataKind::Spot(metadata) => {
            pb::metadata_update::MetadataKind::Spot(pb::SpotMetadata {
                venue_symbol: metadata.venue_symbol,
                base_asset: metadata.base_asset,
                quote_asset: metadata.quote_asset,
                tick_size: metadata.tick_size,
                size_step: metadata.size_step.unwrap_or_default(),
                has_size_step: metadata.size_step.is_some(),
                min_size: metadata.min_size.unwrap_or_default(),
                has_min_size: metadata.min_size.is_some(),
                min_notional: metadata.min_notional.unwrap_or_default(),
                has_min_notional: metadata.min_notional.is_some(),
            })
        }
        InstrumentMetadataKind::BinaryComplementary(metadata) => {
            pb::metadata_update::MetadataKind::BinaryComplementary(
                pb::BinaryComplementaryMetadata {
                    slug: metadata.slug,
                    condition_id: metadata.condition_id,
                    canonical_outcome: metadata.canonical_outcome,
                    canonical_token_id: metadata.canonical_token_id,
                    complement_token_id: metadata.complement_token_id,
                    tick_size: metadata.tick_size,
                    min_order_size: metadata.min_order_size,
                    end_ts_ms: metadata.end_ts_ms,
                },
            )
        }
    };

    pb::MetadataUpdate {
        source: value.source,
        instrument: value.instrument,
        version: value.version,
        ts_recv_ms: value.ts_recv_ms,
        metadata_kind: Some(metadata_kind),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures_util::StreamExt;
    use tokio::sync::broadcast;
    use tokio::time::{Duration, timeout};
    use tonic::Request;

    use crate::model::{
        BinaryComplementaryMetadata, FeatureSnapshot, InstrumentMetadata, InstrumentMetadataKind,
        SpotMetadata,
    };
    use crate::publish::MetadataHub;

    use super::{GrpcStreamServiceImpl, map_feature, pb};

    #[test]
    fn feature_mapping_includes_metadata_version() {
        let update = map_feature(FeatureSnapshot {
            exchange: "polymarket".to_string(),
            instrument: "poly_btc_15m".to_string(),
            metadata_version: 7,
            seq: 42,
            ts_recv_ms: 1_700_000_000_000,
            ts_exch_ms: Some(1_700_000_000_100),
            mid_price: Some(0.51),
            micro_price: Some(0.52),
            best_bid_price: Some(0.50),
            best_ask_price: Some(0.53),
            bid_vwap_price: Some(0.49),
            ask_vwap_price: Some(0.54),
            tick_intensity: Some(4.0),
            sample_entropy: Some(0.1),
            permutation_entropy: Some(0.2),
            contract_price_entropy: Some(0.3),
            hurst_exponent: Some(0.4),
            microprice_divergence: Some(0.01),
        });

        assert_eq!(update.metadata_version, 7);
    }

    #[tokio::test]
    async fn feature_subscription_is_hot_stream_without_initial_replay() {
        let metadata_hub = Arc::new(MetadataHub::new(16));
        let (service, _feature_tx) = test_service(metadata_hub);

        let response = pb::feed_service_server::FeedService::subscribe_features(
            &service,
            Request::new(pb::SubscribeFeaturesRequest {
                instruments: vec!["BTCUSDT".to_string()],
            }),
        )
        .await
        .expect("subscribe features");
        let mut stream = response.into_inner();

        assert!(
            timeout(Duration::from_millis(150), stream.next())
                .await
                .is_err(),
            "hot feature stream should not replay initial snapshot"
        );
    }

    #[tokio::test]
    async fn feature_subscription_pushes_live_updates_and_filters_instruments() {
        let metadata_hub = Arc::new(MetadataHub::new(16));
        let (service, feature_tx) = test_service(metadata_hub);

        let response = pb::feed_service_server::FeedService::subscribe_features(
            &service,
            Request::new(pb::SubscribeFeaturesRequest {
                instruments: vec!["btcusdt".to_string()],
            }),
        )
        .await
        .expect("subscribe features");
        let mut stream = response.into_inner();

        let _ = feature_tx.send(feature_snapshot("ETHUSDT", 1, 1_700_000_000_000));
        let _ = feature_tx.send(feature_snapshot("BTCUSDT", 2, 1_700_000_000_100));

        let only = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("feature timeout")
            .expect("feature event")
            .expect("feature result");
        assert_eq!(only.instrument, "BTCUSDT");
        assert_eq!(only.seq, 2);

        assert!(
            timeout(Duration::from_millis(150), stream.next())
                .await
                .is_err(),
            "filtered feature subscriber should not receive unrelated feature"
        );
    }

    #[tokio::test]
    async fn metadata_subscription_replays_current_snapshot_and_live_updates() {
        let metadata_hub = Arc::new(MetadataHub::new(16));
        metadata_hub.publish(polymarket_metadata("poly_btc_15m", 1, "btc-updown-1"));
        let (service, _feature_tx) = test_service(metadata_hub.clone());

        let response = pb::feed_service_server::FeedService::subscribe_metadata(
            &service,
            Request::new(pb::SubscribeMetadataRequest {
                instruments: vec!["poly_btc_15m".to_string()],
            }),
        )
        .await
        .expect("subscribe metadata");
        let mut stream = response.into_inner();

        let first = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("first metadata timeout")
            .expect("first metadata event")
            .expect("first metadata result");
        assert_eq!(first.instrument, "poly_btc_15m");
        assert_eq!(first.version, 1);
        match first.metadata_kind {
            Some(pb::metadata_update::MetadataKind::BinaryComplementary(value)) => {
                assert_eq!(value.slug, "btc-updown-1");
            }
            other => panic!("unexpected metadata kind: {other:?}"),
        }

        metadata_hub.publish(polymarket_metadata("poly_btc_15m", 2, "btc-updown-2"));

        let second = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("second metadata timeout")
            .expect("second metadata event")
            .expect("second metadata result");
        assert_eq!(second.version, 2);
        match second.metadata_kind {
            Some(pb::metadata_update::MetadataKind::BinaryComplementary(value)) => {
                assert_eq!(value.slug, "btc-updown-2");
            }
            other => panic!("unexpected metadata kind: {other:?}"),
        }
    }

    #[tokio::test]
    async fn metadata_subscription_filters_to_requested_instruments() {
        let metadata_hub = Arc::new(MetadataHub::new(16));
        metadata_hub.publish(spot_metadata("BTCUSDT", 1));
        metadata_hub.publish(spot_metadata("ETHUSDT", 1));
        let (service, _feature_tx) = test_service(metadata_hub);

        let response = pb::feed_service_server::FeedService::subscribe_metadata(
            &service,
            Request::new(pb::SubscribeMetadataRequest {
                instruments: vec!["ethusdt".to_string()],
            }),
        )
        .await
        .expect("subscribe metadata");
        let mut stream = response.into_inner();

        let only = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("filtered metadata timeout")
            .expect("filtered metadata event")
            .expect("filtered metadata result");
        assert_eq!(only.instrument, "ETHUSDT");

        assert!(
            timeout(Duration::from_millis(150), stream.next())
                .await
                .is_err(),
            "filtered subscriber should not receive unrelated metadata"
        );
    }

    #[tokio::test]
    async fn metadata_subscription_allows_initial_version_zero() {
        let metadata_hub = Arc::new(MetadataHub::new(16));
        metadata_hub.publish(spot_metadata("BTCUSDT", 0));
        let (service, _feature_tx) = test_service(metadata_hub);

        let response = pb::feed_service_server::FeedService::subscribe_metadata(
            &service,
            Request::new(pb::SubscribeMetadataRequest {
                instruments: vec!["btcusdt".to_string()],
            }),
        )
        .await
        .expect("subscribe metadata");
        let mut stream = response.into_inner();

        let first = timeout(Duration::from_secs(1), stream.next())
            .await
            .expect("metadata timeout")
            .expect("metadata event")
            .expect("metadata result");
        assert_eq!(first.instrument, "BTCUSDT");
        assert_eq!(first.version, 0);
    }

    fn test_service(
        metadata_hub: Arc<MetadataHub>,
    ) -> (GrpcStreamServiceImpl, broadcast::Sender<FeatureSnapshot>) {
        let (feature_tx, _) = broadcast::channel(16);
        (
            GrpcStreamServiceImpl {
                feature_tx: feature_tx.clone(),
                metadata_hub,
            },
            feature_tx,
        )
    }

    fn feature_snapshot(instrument: &str, seq: u64, ts_recv_ms: i64) -> FeatureSnapshot {
        FeatureSnapshot {
            exchange: "mock".to_string(),
            instrument: instrument.to_string(),
            metadata_version: 1,
            seq,
            ts_recv_ms,
            ts_exch_ms: None,
            mid_price: Some(100.0),
            micro_price: Some(100.1),
            best_bid_price: Some(99.9),
            best_ask_price: Some(100.2),
            bid_vwap_price: Some(99.8),
            ask_vwap_price: Some(100.3),
            tick_intensity: Some(3.0),
            sample_entropy: Some(0.1),
            permutation_entropy: Some(0.2),
            contract_price_entropy: Some(0.3),
            hurst_exponent: Some(0.4),
            microprice_divergence: Some(0.1),
        }
    }

    fn spot_metadata(instrument: &str, version: u64) -> InstrumentMetadata {
        InstrumentMetadata {
            source: "binance".to_string(),
            instrument: instrument.to_string(),
            version,
            ts_recv_ms: 1_700_000_000_000,
            kind: InstrumentMetadataKind::Spot(SpotMetadata {
                venue_symbol: instrument.to_string(),
                base_asset: "BTC".to_string(),
                quote_asset: "USDT".to_string(),
                tick_size: 0.01,
                size_step: Some(0.001),
                min_size: Some(0.001),
                min_notional: Some(5.0),
            }),
        }
    }

    fn polymarket_metadata(instrument: &str, version: u64, slug: &str) -> InstrumentMetadata {
        InstrumentMetadata {
            source: "polymarket".to_string(),
            instrument: instrument.to_string(),
            version,
            ts_recv_ms: 1_700_000_000_000 + version as i64,
            kind: InstrumentMetadataKind::BinaryComplementary(BinaryComplementaryMetadata {
                slug: slug.to_string(),
                condition_id: format!("condition-{version}"),
                canonical_outcome: "yes".to_string(),
                canonical_token_id: format!("yes-{version}"),
                complement_token_id: format!("no-{version}"),
                tick_size: 0.0001,
                min_order_size: 5.0,
                end_ts_ms: 1_700_000_100_000,
            }),
        }
    }
}
