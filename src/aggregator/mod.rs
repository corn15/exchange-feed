mod server;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use tokio::sync::{RwLock, broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tonic::Request;
use tonic::transport::Endpoint;
use tracing::{error, info, warn};

use crate::logging::init_tracing;
use crate::model::{
    BookFreshness, FeatureOrdering, FeatureSnapshot, HeavyFreshness, PublishedFeature,
    TradeFreshness,
};
use crate::pb::{internal as internal_pb, public as public_pb};
use crate::publish::grpc::map_public_snapshot;

use self::server::AggregatorGrpcServer;

const DEFAULT_FEATURE_BROADCAST_CAPACITY: usize = 4096;
const DEFAULT_CHANNEL_COUNT: usize = 3;
const DEFAULT_SELECTION_SECONDS: f64 = 10.0;
const DEFAULT_READY_TIMEOUT_SECONDS: f64 = 5.0;
const DEFAULT_IDLE_TIMEOUT_SECONDS: f64 = 5.0;
const DEFAULT_RECONNECT_DELAY_SECONDS: f64 = 1.0;

#[derive(Debug, Clone, Deserialize)]
struct AggregatorFileConfig {
    bind: std::net::SocketAddr,
    #[serde(default = "default_feature_broadcast_capacity")]
    feature_broadcast_capacity: usize,
    sources: Vec<SourceFileConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct SourceFileConfig {
    id: String,
    target: String,
    #[serde(default)]
    instruments: Vec<String>,
    #[serde(default = "default_channel_count")]
    channel_count: usize,
    #[serde(default = "default_selection_seconds")]
    selection_seconds: f64,
    #[serde(default = "default_ready_timeout_seconds")]
    ready_timeout_seconds: f64,
    #[serde(default = "default_idle_timeout_seconds")]
    idle_timeout_seconds: f64,
}

#[derive(Debug, Clone)]
struct AggregatorRuntimeConfig {
    bind: std::net::SocketAddr,
    feature_broadcast_capacity: usize,
    sources: Vec<SourceRuntimeConfig>,
}

#[derive(Debug, Clone)]
struct SourceRuntimeConfig {
    id: String,
    target_uri: String,
    instruments: Vec<String>,
    channel_count: usize,
    selection_duration: Duration,
    ready_timeout: Duration,
    idle_timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SelectionDomain {
    Book,
    Trade,
    Heavy,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SelectionKey {
    instrument: String,
    domain: SelectionDomain,
    id: u64,
}

#[derive(Debug, Default, Clone)]
struct RelaySelectionStats {
    first_arrival_wins: u64,
    samples: u64,
    lag_sum_ns: u128,
}

#[derive(Debug)]
enum CandidateEvent {
    Ready {
        channel_id: usize,
    },
    Message {
        channel_id: usize,
        received_at: Instant,
        update: PublishedFeature,
        observations: Vec<SelectionKey>,
    },
    Ended {
        channel_id: usize,
        error: String,
    },
}

#[derive(Debug)]
struct SourceMergeUpdate {
    source_id: String,
    update: PublishedFeature,
}

#[derive(Debug, Clone)]
struct ComponentState<F> {
    source_id: String,
    freshness: F,
    snapshot: FeatureSnapshot,
}

#[derive(Debug, Default)]
struct InstrumentAggregate {
    next_seq: u64,
    book: Option<ComponentState<BookFreshness>>,
    trade: Option<ComponentState<TradeFreshness>>,
    heavy: Option<ComponentState<HeavyFreshness>>,
}

pub async fn run_from_path(config_path: &Path) -> Result<()> {
    let config = load_config(config_path)?;
    init_tracing(false);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (merge_tx, merge_rx) =
        mpsc::channel::<SourceMergeUpdate>(config.feature_broadcast_capacity);
    let (live_tx, _) = broadcast::channel(config.feature_broadcast_capacity);
    let cache = Arc::new(RwLock::new(
        HashMap::<String, public_pb::FeatureUpdate>::new(),
    ));

    let grpc_server = AggregatorGrpcServer::new(config.bind, live_tx.clone(), cache.clone());
    let grpc_handle = tokio::spawn(grpc_server.run(shutdown_rx.clone()));

    let mut source_handles = Vec::new();
    for source in config.sources {
        let merge_tx = merge_tx.clone();
        source_handles.push(tokio::spawn(run_source_supervisor(
            source,
            merge_tx,
            shutdown_rx.clone(),
        )));
    }
    drop(merge_tx);

    let merge_handle = tokio::spawn(run_merge_loop(
        merge_rx,
        live_tx,
        cache,
        shutdown_rx.clone(),
    ));

    let mut shutdown_wait_rx = shutdown_rx.clone();
    tokio::select! {
        value = tokio::signal::ctrl_c() => {
            value.context("failed waiting for ctrl-c")?;
            info!("aggregator shutdown signal received");
        }
        value = shutdown_wait_rx.changed() => {
            if value.is_ok() && *shutdown_wait_rx.borrow() {
                info!("aggregator shutdown requested by task");
            }
        }
    }
    let _ = shutdown_tx.send(true);

    if let Err(err) = merge_handle.await {
        error!(error = %err, "aggregator merge task join failed");
    }
    for handle in source_handles {
        if let Err(err) = handle.await {
            error!(error = %err, "aggregator source task join failed");
        }
    }
    if let Err(err) = grpc_handle.await {
        error!(error = %err, "aggregator grpc task join failed");
    }

    Ok(())
}

fn load_config(path: &Path) -> Result<AggregatorRuntimeConfig> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("read aggregator config failed: {}", path.display()))?;
    let file: AggregatorFileConfig =
        toml::from_str(&raw).with_context(|| format!("parse config failed: {}", path.display()))?;

    if file.sources.is_empty() {
        bail!("aggregator config must contain at least one source");
    }

    let mut seen_ids = HashSet::new();
    let mut sources = Vec::with_capacity(file.sources.len());
    for source in file.sources {
        if source.id.trim().is_empty() {
            bail!("source id must not be empty");
        }
        if !seen_ids.insert(source.id.clone()) {
            bail!("duplicate source id: {}", source.id);
        }
        if source.channel_count == 0 {
            bail!("source {} channel_count must be > 0", source.id);
        }
        if source.selection_seconds < 0.0 {
            bail!("source {} selection_seconds must be >= 0", source.id);
        }
        if source.ready_timeout_seconds < 0.0 {
            bail!("source {} ready_timeout_seconds must be >= 0", source.id);
        }
        if source.idle_timeout_seconds <= 0.0 {
            bail!("source {} idle_timeout_seconds must be > 0", source.id);
        }
        sources.push(SourceRuntimeConfig {
            id: source.id,
            target_uri: normalize_target_uri(&source.target),
            instruments: source
                .instruments
                .into_iter()
                .map(|value| value.trim().to_ascii_uppercase())
                .filter(|value| !value.is_empty())
                .collect(),
            channel_count: source.channel_count,
            selection_duration: Duration::from_secs_f64(source.selection_seconds),
            ready_timeout: Duration::from_secs_f64(source.ready_timeout_seconds),
            idle_timeout: Duration::from_secs_f64(source.idle_timeout_seconds),
        });
    }

    Ok(AggregatorRuntimeConfig {
        bind: file.bind,
        feature_broadcast_capacity: file.feature_broadcast_capacity.max(128),
        sources,
    })
}

async fn run_merge_loop(
    mut merge_rx: mpsc::Receiver<SourceMergeUpdate>,
    live_tx: broadcast::Sender<public_pb::FeatureUpdate>,
    cache: Arc<RwLock<HashMap<String, public_pb::FeatureUpdate>>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut by_instrument: HashMap<String, InstrumentAggregate> = HashMap::new();

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            maybe_update = merge_rx.recv() => {
                let Some(update) = maybe_update else {
                    break;
                };
                let instrument = update.update.feature.instrument.clone();
                let aggregate = by_instrument.entry(instrument.clone()).or_default();
                if let Some(snapshot) = aggregate.apply(&update.source_id, &update.update) {
                    let public = map_public_snapshot(snapshot);
                    {
                        let mut guard = cache.write().await;
                        guard.insert(instrument, public.clone());
                    }
                    let _ = live_tx.send(public);
                }
            }
        }
    }
}

async fn run_source_supervisor(
    source: SourceRuntimeConfig,
    merge_tx: mpsc::Sender<SourceMergeUpdate>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        let cycle_shutdown_rx = shutdown_rx.clone();
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            result = run_source_cycle(&source, merge_tx.clone(), cycle_shutdown_rx) => {
                match result {
                    Ok(()) => {}
                    Err(err) => {
                        warn!(source = %source.id, error = %err, "source cycle ended; reconnecting");
                    }
                }
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs_f64(DEFAULT_RECONNECT_DELAY_SECONDS)) => {}
                }
            }
        }
    }
}

async fn run_source_cycle(
    source: &SourceRuntimeConfig,
    merge_tx: mpsc::Sender<SourceMergeUpdate>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let (event_tx, mut event_rx) = mpsc::channel::<CandidateEvent>(1024);
    let (start_tx, start_rx) = watch::channel(false);
    let mut handles = Vec::<JoinHandle<()>>::new();

    for channel_id in 0..source.channel_count {
        handles.push(tokio::spawn(run_candidate_channel(
            source.clone(),
            channel_id,
            event_tx.clone(),
            start_rx.clone(),
            shutdown_rx.clone(),
        )));
    }
    drop(event_tx);

    let ready_deadline = tokio::time::Instant::now() + source.ready_timeout;
    let mut ready_ids = HashSet::<usize>::new();
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                abort_all(&handles);
                return Ok(());
            }
            _ = tokio::time::sleep_until(ready_deadline) => {
                break;
            }
            maybe_event = event_rx.recv() => {
                let Some(event) = maybe_event else {
                    abort_all(&handles);
                    bail!("all candidate channels ended before selection");
                };
                match event {
                    CandidateEvent::Ready { channel_id } => {
                        ready_ids.insert(channel_id);
                        if ready_ids.len() == source.channel_count {
                            break;
                        }
                    }
                    CandidateEvent::Ended { channel_id, error } => {
                        warn!(source = %source.id, channel_id, error = %error, "candidate channel ended before selection start");
                    }
                    CandidateEvent::Message { .. } => {}
                }
            }
        }
    }

    if ready_ids.is_empty() {
        abort_all(&handles);
        bail!("source {} has no ready channels", source.id);
    }

    let _ = start_tx.send(true);
    info!(
        source = %source.id,
        ready_channels = ready_ids.len(),
        total_channels = source.channel_count,
        selection_seconds = source.selection_duration.as_secs_f64(),
        "source selection started"
    );

    let mut stats = vec![RelaySelectionStats::default(); source.channel_count];
    let mut first_arrivals = HashMap::<SelectionKey, (usize, Instant)>::new();
    let selection_deadline = tokio::time::Instant::now() + source.selection_duration;
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                abort_all(&handles);
                return Ok(());
            }
            _ = tokio::time::sleep_until(selection_deadline) => {
                break;
            }
            maybe_event = event_rx.recv() => {
                let Some(event) = maybe_event else {
                    break;
                };
                match event {
                    CandidateEvent::Ready { channel_id } => {
                        ready_ids.insert(channel_id);
                    }
                    CandidateEvent::Ended { channel_id, error } => {
                        warn!(source = %source.id, channel_id, error = %error, "candidate channel ended during selection");
                        ready_ids.remove(&channel_id);
                    }
                    CandidateEvent::Message {
                        channel_id,
                        received_at,
                        observations,
                        ..
                    } => {
                        if !ready_ids.contains(&channel_id) {
                            continue;
                        }
                        for observation in observations {
                            let stat = &mut stats[channel_id];
                            stat.samples = stat.samples.saturating_add(1);
                            if let Some((_, first_at)) = first_arrivals.get(&observation) {
                                stat.lag_sum_ns = stat
                                    .lag_sum_ns
                                    .saturating_add(received_at.duration_since(*first_at).as_nanos());
                            } else {
                                first_arrivals.insert(observation, (channel_id, received_at));
                                stat.first_arrival_wins = stat.first_arrival_wins.saturating_add(1);
                            }
                        }
                    }
                }
            }
        }
    }

    let active_channel_id = choose_best_channel(&ready_ids, &stats)
        .ok_or_else(|| anyhow!("source {} has no selectable channels", source.id))?;
    info!(
        source = %source.id,
        active_channel_id,
        wins = stats[active_channel_id].first_arrival_wins,
        samples = stats[active_channel_id].samples,
        avg_lag_ns = average_lag_ns(&stats[active_channel_id]),
        "source selection completed"
    );

    for (channel_id, handle) in handles.iter().enumerate() {
        if channel_id != active_channel_id {
            handle.abort();
        }
    }

    let idle_sleep = tokio::time::sleep(source.idle_timeout);
    tokio::pin!(idle_sleep);

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                abort_all(&handles);
                return Ok(());
            }
            _ = &mut idle_sleep => {
                abort_all(&handles);
                bail!("source {} active channel idle timeout", source.id);
            }
            maybe_event = event_rx.recv() => {
                let Some(event) = maybe_event else {
                    abort_all(&handles);
                    bail!("source {} active channel receiver closed", source.id);
                };
                match event {
                    CandidateEvent::Ready { .. } => {}
                    CandidateEvent::Ended { channel_id, error } => {
                        if channel_id == active_channel_id {
                            abort_all(&handles);
                            bail!("source {} active channel ended: {}", source.id, error);
                        }
                    }
                    CandidateEvent::Message {
                        channel_id,
                        update,
                        ..
                    } => {
                        if channel_id != active_channel_id {
                            continue;
                        }
                        idle_sleep.as_mut().reset(tokio::time::Instant::now() + source.idle_timeout);
                        if merge_tx.send(SourceMergeUpdate {
                            source_id: source.id.clone(),
                            update,
                        }).await.is_err() {
                            abort_all(&handles);
                            return Ok(());
                        }
                    }
                }
            }
        }
    }
}

async fn run_candidate_channel(
    source: SourceRuntimeConfig,
    channel_id: usize,
    event_tx: mpsc::Sender<CandidateEvent>,
    mut start_rx: watch::Receiver<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let result = async {
        let endpoint = Endpoint::from_shared(source.target_uri.clone())
            .with_context(|| format!("invalid source target URI: {}", source.target_uri))?
            .tcp_nodelay(true);
        let channel = endpoint
            .connect()
            .await
            .with_context(|| format!("connect failed: {}", source.target_uri))?;
        let mut client =
            internal_pb::source_feature_stream_service_client::SourceFeatureStreamServiceClient::new(
                channel,
            );
        let request = Request::new(public_pb::SubscribeFeaturesRequest {
            instruments: source.instruments.clone(),
        });
        let mut stream = client
            .subscribe_source_features(request)
            .await
            .context("subscribe_source_features failed")?
            .into_inner();

        event_tx
            .send(CandidateEvent::Ready { channel_id })
            .await
            .context("send ready event failed")?;

        while !*start_rx.borrow() {
            start_rx.changed().await.context("selection start closed")?;
        }

        let mut last_keys = HashMap::<(String, SelectionDomain), u64>::new();
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok::<(), anyhow::Error>(());
                    }
                }
                message = stream.message() => {
                    let message = message.context("read source stream message failed")?;
                    let Some(message) = message else {
                        bail!("source stream closed");
                    };
                    let received_at = Instant::now();
                    let update = internal_update_to_published(message)?;
                    let observations = collect_selection_keys(&update, &mut last_keys);
                    event_tx.send(CandidateEvent::Message {
                        channel_id,
                        received_at,
                        update,
                        observations,
                    }).await.context("send message event failed")?;
                }
            }
        }
    }
    .await;

    match result {
        Ok(()) => {
            let _ = event_tx
                .send(CandidateEvent::Ended {
                    channel_id,
                    error: "channel stopped".to_string(),
                })
                .await;
        }
        Err(err) => {
            let _ = event_tx
                .send(CandidateEvent::Ended {
                    channel_id,
                    error: err.to_string(),
                })
                .await;
        }
    }
}

fn internal_update_to_published(
    message: internal_pb::SourceFeatureUpdate,
) -> Result<PublishedFeature> {
    let feature = message
        .feature
        .ok_or_else(|| anyhow!("source update missing feature payload"))?;
    let ordering = message
        .ordering
        .ok_or_else(|| anyhow!("source update missing ordering payload"))?;

    Ok(PublishedFeature {
        feature: FeatureSnapshot {
            exchange: feature.exchange,
            instrument: feature.instrument,
            seq: feature.seq,
            ts_recv_ms: feature.ts_recv_ms,
            ts_exch_ms: feature.has_ts_exch_ms.then_some(feature.ts_exch_ms),
            mid_price: feature.has_mid_price.then_some(feature.mid_price),
            micro_price: feature.has_micro_price.then_some(feature.micro_price),
            best_bid_price: feature.has_best_bid_price.then_some(feature.best_bid_price),
            best_ask_price: feature.has_best_ask_price.then_some(feature.best_ask_price),
            bid_vwap_price: feature.has_bid_vwap_price.then_some(feature.bid_vwap_price),
            ask_vwap_price: feature.has_ask_vwap_price.then_some(feature.ask_vwap_price),
            tick_intensity: feature.has_tick_intensity.then_some(feature.tick_intensity),
            sample_entropy: feature.has_sample_entropy.then_some(feature.sample_entropy),
            permutation_entropy: feature
                .has_permutation_entropy
                .then_some(feature.permutation_entropy),
            contract_price_entropy: feature
                .has_contract_price_entropy
                .then_some(feature.contract_price_entropy),
            hurst_exponent: feature.has_hurst_exponent.then_some(feature.hurst_exponent),
            microprice_divergence: feature
                .has_microprice_divergence
                .then_some(feature.microprice_divergence),
        },
        ordering: FeatureOrdering {
            book: ordering.has_book_update_id.then_some(BookFreshness {
                update_id: ordering.book_update_id,
                ts_exch_ms: ordering
                    .has_book_ts_exch_ms
                    .then_some(ordering.book_ts_exch_ms),
            }),
            trade: ordering.has_trade_agg_id.then_some(TradeFreshness {
                agg_id: ordering.trade_agg_id,
                ts_exch_ms: ordering
                    .has_trade_ts_exch_ms
                    .then_some(ordering.trade_ts_exch_ms),
            }),
            heavy: ordering
                .has_heavy_base_book_update_id
                .then_some(HeavyFreshness {
                    base_book_update_id: ordering.heavy_base_book_update_id,
                    base_ts_exch_ms: ordering
                        .has_heavy_base_ts_exch_ms
                        .then_some(ordering.heavy_base_ts_exch_ms),
                }),
        },
    })
}

fn collect_selection_keys(
    update: &PublishedFeature,
    last_keys: &mut HashMap<(String, SelectionDomain), u64>,
) -> Vec<SelectionKey> {
    let mut keys = Vec::with_capacity(3);
    let instrument = update.feature.instrument.clone();

    if let Some(book) = &update.ordering.book {
        maybe_push_selection_key(
            last_keys,
            &mut keys,
            instrument.clone(),
            SelectionDomain::Book,
            book.update_id,
        );
    }
    if let Some(trade) = &update.ordering.trade {
        maybe_push_selection_key(
            last_keys,
            &mut keys,
            instrument.clone(),
            SelectionDomain::Trade,
            trade.agg_id,
        );
    }
    if let Some(heavy) = &update.ordering.heavy {
        maybe_push_selection_key(
            last_keys,
            &mut keys,
            instrument,
            SelectionDomain::Heavy,
            heavy.base_book_update_id,
        );
    }

    keys
}

fn maybe_push_selection_key(
    last_keys: &mut HashMap<(String, SelectionDomain), u64>,
    keys: &mut Vec<SelectionKey>,
    instrument: String,
    domain: SelectionDomain,
    id: u64,
) {
    let entry_key = (instrument.clone(), domain);
    if last_keys.get(&entry_key).copied() == Some(id) {
        return;
    }
    last_keys.insert(entry_key, id);
    keys.push(SelectionKey {
        instrument,
        domain,
        id,
    });
}

fn choose_best_channel(ready_ids: &HashSet<usize>, stats: &[RelaySelectionStats]) -> Option<usize> {
    ready_ids.iter().copied().min_by(|left, right| {
        let left_stats = &stats[*left];
        let right_stats = &stats[*right];
        (
            std::cmp::Reverse(left_stats.first_arrival_wins),
            average_lag_ns(left_stats),
            left,
        )
            .cmp(&(
                std::cmp::Reverse(right_stats.first_arrival_wins),
                average_lag_ns(right_stats),
                right,
            ))
    })
}

fn average_lag_ns(stats: &RelaySelectionStats) -> u128 {
    if stats.samples == 0 {
        return u128::MAX;
    }
    stats.lag_sum_ns / u128::from(stats.samples)
}

fn abort_all(handles: &[JoinHandle<()>]) {
    for handle in handles {
        handle.abort();
    }
}

fn normalize_target_uri(value: &str) -> String {
    if value.starts_with("http://") || value.starts_with("https://") {
        value.to_string()
    } else {
        format!("http://{value}")
    }
}

fn default_feature_broadcast_capacity() -> usize {
    DEFAULT_FEATURE_BROADCAST_CAPACITY
}

fn default_channel_count() -> usize {
    DEFAULT_CHANNEL_COUNT
}

fn default_selection_seconds() -> f64 {
    DEFAULT_SELECTION_SECONDS
}

fn default_ready_timeout_seconds() -> f64 {
    DEFAULT_READY_TIMEOUT_SECONDS
}

fn default_idle_timeout_seconds() -> f64 {
    DEFAULT_IDLE_TIMEOUT_SECONDS
}

impl InstrumentAggregate {
    fn apply(&mut self, source_id: &str, update: &PublishedFeature) -> Option<FeatureSnapshot> {
        let mut changed = false;

        if let Some(book) = update.ordering.book.clone() {
            changed |= apply_book_component(&mut self.book, source_id, &update.feature, book);
        }
        if let Some(trade) = update.ordering.trade.clone() {
            changed |= apply_trade_component(&mut self.trade, source_id, &update.feature, trade);
        }
        if let Some(heavy) = update.ordering.heavy.clone() {
            changed |= apply_heavy_component(&mut self.heavy, source_id, &update.feature, heavy);
        }

        if !changed {
            return None;
        }

        self.next_seq = self.next_seq.saturating_add(1);
        Some(self.build_snapshot())
    }

    fn build_snapshot(&self) -> FeatureSnapshot {
        let seed = self
            .book
            .as_ref()
            .map(|component| &component.snapshot)
            .or_else(|| self.trade.as_ref().map(|component| &component.snapshot))
            .or_else(|| self.heavy.as_ref().map(|component| &component.snapshot))
            .expect("at least one component must exist");

        FeatureSnapshot {
            exchange: seed.exchange.clone(),
            instrument: seed.instrument.clone(),
            seq: self.next_seq,
            ts_recv_ms: now_ms(),
            ts_exch_ms: conservative_ts_exch_ms(
                self.book
                    .as_ref()
                    .and_then(|component| component.freshness.ts_exch_ms),
                self.trade
                    .as_ref()
                    .and_then(|component| component.freshness.ts_exch_ms),
                self.heavy
                    .as_ref()
                    .and_then(|component| component.freshness.base_ts_exch_ms),
                self.book.is_some(),
                self.trade.is_some(),
                self.heavy.is_some(),
            ),
            mid_price: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.mid_price),
            micro_price: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.micro_price),
            best_bid_price: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.best_bid_price),
            best_ask_price: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.best_ask_price),
            bid_vwap_price: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.bid_vwap_price),
            ask_vwap_price: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.ask_vwap_price),
            tick_intensity: self
                .trade
                .as_ref()
                .and_then(|component| component.snapshot.tick_intensity),
            sample_entropy: self
                .heavy
                .as_ref()
                .and_then(|component| component.snapshot.sample_entropy),
            permutation_entropy: self
                .heavy
                .as_ref()
                .and_then(|component| component.snapshot.permutation_entropy),
            contract_price_entropy: self
                .heavy
                .as_ref()
                .and_then(|component| component.snapshot.contract_price_entropy),
            hurst_exponent: self
                .heavy
                .as_ref()
                .and_then(|component| component.snapshot.hurst_exponent),
            microprice_divergence: self
                .book
                .as_ref()
                .and_then(|component| component.snapshot.microprice_divergence),
        }
    }
}

fn apply_book_component(
    slot: &mut Option<ComponentState<BookFreshness>>,
    source_id: &str,
    snapshot: &FeatureSnapshot,
    freshness: BookFreshness,
) -> bool {
    match slot {
        Some(current) if freshness.update_id < current.freshness.update_id => false,
        Some(current) if freshness.update_id == current.freshness.update_id => {
            if !same_book_group(&current.snapshot, snapshot) {
                warn!(
                    instrument = %snapshot.instrument,
                    source_id = %source_id,
                    current_source_id = %current.source_id,
                    update_id = freshness.update_id,
                    "book component divergence for identical watermark"
                );
            }
            false
        }
        slot => {
            *slot = Some(ComponentState {
                source_id: source_id.to_string(),
                freshness,
                snapshot: snapshot.clone(),
            });
            true
        }
    }
}

fn apply_trade_component(
    slot: &mut Option<ComponentState<TradeFreshness>>,
    source_id: &str,
    snapshot: &FeatureSnapshot,
    freshness: TradeFreshness,
) -> bool {
    match slot {
        Some(current) if freshness.agg_id < current.freshness.agg_id => false,
        Some(current) if freshness.agg_id == current.freshness.agg_id => {
            if current.snapshot.tick_intensity != snapshot.tick_intensity {
                warn!(
                    instrument = %snapshot.instrument,
                    source_id = %source_id,
                    current_source_id = %current.source_id,
                    agg_id = freshness.agg_id,
                    "trade component divergence for identical watermark"
                );
            }
            false
        }
        slot => {
            *slot = Some(ComponentState {
                source_id: source_id.to_string(),
                freshness,
                snapshot: snapshot.clone(),
            });
            true
        }
    }
}

fn apply_heavy_component(
    slot: &mut Option<ComponentState<HeavyFreshness>>,
    source_id: &str,
    snapshot: &FeatureSnapshot,
    freshness: HeavyFreshness,
) -> bool {
    match slot {
        Some(current) if freshness.base_book_update_id < current.freshness.base_book_update_id => {
            false
        }
        Some(current) if freshness.base_book_update_id == current.freshness.base_book_update_id => {
            if !same_heavy_group(&current.snapshot, snapshot) {
                warn!(
                    instrument = %snapshot.instrument,
                    source_id = %source_id,
                    current_source_id = %current.source_id,
                    base_book_update_id = freshness.base_book_update_id,
                    "heavy component divergence for identical watermark"
                );
            }
            false
        }
        slot => {
            *slot = Some(ComponentState {
                source_id: source_id.to_string(),
                freshness,
                snapshot: snapshot.clone(),
            });
            true
        }
    }
}

fn same_book_group(left: &FeatureSnapshot, right: &FeatureSnapshot) -> bool {
    left.mid_price == right.mid_price
        && left.micro_price == right.micro_price
        && left.best_bid_price == right.best_bid_price
        && left.best_ask_price == right.best_ask_price
        && left.bid_vwap_price == right.bid_vwap_price
        && left.ask_vwap_price == right.ask_vwap_price
        && left.microprice_divergence == right.microprice_divergence
}

fn same_heavy_group(left: &FeatureSnapshot, right: &FeatureSnapshot) -> bool {
    left.sample_entropy == right.sample_entropy
        && left.permutation_entropy == right.permutation_entropy
        && left.contract_price_entropy == right.contract_price_entropy
        && left.hurst_exponent == right.hurst_exponent
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as i64
}

fn conservative_ts_exch_ms(
    book_ts: Option<i64>,
    trade_ts: Option<i64>,
    heavy_ts: Option<i64>,
    has_book: bool,
    has_trade: bool,
    has_heavy: bool,
) -> Option<i64> {
    let mut values = Vec::with_capacity(3);
    if has_book {
        values.push(book_ts?);
    }
    if has_trade {
        values.push(trade_ts?);
    }
    if has_heavy {
        values.push(heavy_ts?);
    }
    values.into_iter().min()
}
