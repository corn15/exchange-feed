use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use reqwest::Client;
use tokio::sync::{mpsc, watch};
use tracing::{debug, info, warn};

use crate::config::{PolymarketSourceConfig, PolymarketStreamConfig};
use crate::model::{
    InstrumentMetadata, MarketEvent, MarketEventKind, PriceLevel, SourceEvent, TradeSide,
};
use crate::source::MarketDataSource;

use super::metadata::{MetadataTransition, classify_transition, resolve_market};
use super::rest::PolymarketRestClient;
use super::selector;
use super::types::{BookSide, POLYMARKET_TICK_SIZE_RAW, ResolvedMarket, TickConverter};
use super::ws::{self, MarketChannelMessage};

const ROLLOVER_GRACE_SEC: i64 = 1;
const IDLE_SELECTOR_SLEEP_SECS: u64 = 24 * 60 * 60;

pub struct PolymarketSource {
    exchange: String,
    rest: PolymarketRestClient,
    ws_url: String,
    selector_poll_sec: u64,
    tick_converter: TickConverter,
    streams: Vec<StreamRuntime>,
}

#[derive(Debug, Clone)]
struct StreamRuntime {
    config: PolymarketStreamConfig,
    current_metadata: Option<InstrumentMetadata>,
    last_sent_metadata_version: u64,
    next_metadata_version: u64,
    next_selector_check_ts_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum SessionOutcome {
    Shutdown,
    Reconnect,
}

impl PolymarketSource {
    pub fn new(exchange: String, config: PolymarketSourceConfig) -> Self {
        let client = Client::new();
        let rest = PolymarketRestClient::new(
            client,
            config.gamma_base_url.clone(),
            config.clob_base_url.clone(),
        );
        let streams = config
            .streams
            .into_iter()
            .map(|config| StreamRuntime {
                config,
                current_metadata: None,
                last_sent_metadata_version: 0,
                next_metadata_version: 1,
                next_selector_check_ts_ms: None,
            })
            .collect();

        Self {
            exchange,
            rest,
            ws_url: config.ws_url,
            selector_poll_sec: config.selector_poll_sec,
            tick_converter: TickConverter::polymarket().expect("valid fixed polymarket tick size"),
            streams,
        }
    }

    async fn refresh_all_bindings(&mut self) -> Result<()> {
        let now = time::OffsetDateTime::now_utc();
        for index in 0..self.streams.len() {
            let slug = selector::resolve_slug(&self.streams[index].config, now)?;
            let market = self
                .rest
                .fetch_market_by_slug(&slug)
                .await
                .with_context(|| {
                    format!(
                        "resolve polymarket stream instrument={} slug={slug}",
                        self.streams[index].config.instrument
                    )
                })?;
            let resolved = resolve_market(market)?;
            self.install_binding(index, resolved, now_ms())?;
            self.schedule_next_rollover_check(index, now)?;
        }

        info!(
            stream_count = self.streams.len(),
            "polymarket source initialized"
        );
        Ok(())
    }

    fn install_binding(
        &mut self,
        index: usize,
        market: ResolvedMarket,
        ts_recv_ms: i64,
    ) -> Result<()> {
        let instrument = self.streams[index].config.instrument.clone();
        let version = self.streams[index].next_metadata_version;
        let transition = classify_transition(
            self.streams[index].current_metadata.as_ref(),
            &self.exchange,
            &instrument,
            version,
            ts_recv_ms,
            &market,
        )?;
        match transition {
            MetadataTransition::Unchanged => {}
            MetadataTransition::Rebind(metadata) => {
                self.streams[index].current_metadata = Some(metadata);
                self.streams[index].next_metadata_version =
                    self.streams[index].next_metadata_version.saturating_add(1);
            }
        }
        Ok(())
    }

    fn schedule_next_rollover_check(
        &mut self,
        index: usize,
        now: time::OffsetDateTime,
    ) -> Result<()> {
        let next =
            selector::next_rollover_at(&self.streams[index].config, now, ROLLOVER_GRACE_SEC)?;
        self.streams[index].next_selector_check_ts_ms =
            next.map(|value| value.unix_timestamp().saturating_mul(1_000));
        Ok(())
    }

    fn schedule_retry_check(&mut self, index: usize, now_ts_ms: i64) {
        let retry_ms = i64::try_from(self.selector_poll_sec)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000);
        self.streams[index].next_selector_check_ts_ms = Some(now_ts_ms.saturating_add(retry_ms));
    }

    fn next_selector_sleep_deadline(&self) -> tokio::time::Instant {
        let Some(next_ts_ms) = self
            .streams
            .iter()
            .filter_map(|stream| stream.next_selector_check_ts_ms)
            .min()
        else {
            return tokio::time::Instant::now() + Duration::from_secs(IDLE_SELECTOR_SLEEP_SECS);
        };
        let now_ts_ms = now_ms();
        let wait_ms = if next_ts_ms <= now_ts_ms {
            0
        } else {
            u64::try_from(next_ts_ms - now_ts_ms).unwrap_or(u64::MAX)
        };
        tokio::time::Instant::now() + Duration::from_millis(wait_ms)
    }

    async fn emit_pending_metadata(&mut self, tx: &mpsc::Sender<SourceEvent>) -> Result<()> {
        for stream in &mut self.streams {
            let Some(metadata) = &stream.current_metadata else {
                continue;
            };
            if metadata.version <= stream.last_sent_metadata_version {
                continue;
            }
            tx.send(SourceEvent::MetadataUpsert(metadata.clone()))
                .await
                .with_context(|| {
                    format!(
                        "send polymarket metadata failed for instrument={}",
                        stream.config.instrument
                    )
                })?;
            stream.last_sent_metadata_version = metadata.version;
        }
        Ok(())
    }

    async fn emit_bootstrap_snapshots(&self, tx: &mpsc::Sender<SourceEvent>) -> Result<()> {
        let bindings = self.asset_bindings()?;
        if bindings.is_empty() {
            return Ok(());
        }
        let books = self
            .rest
            .fetch_books(&bindings.keys().cloned().collect::<Vec<_>>())
            .await?;
        let ts_recv_ms = now_ms();
        let books_by_asset = books
            .into_iter()
            .map(|book| (book.asset_id.clone(), book))
            .collect::<HashMap<_, _>>();

        for (asset_id, instruments) in bindings {
            let book = books_by_asset
                .get(&asset_id)
                .ok_or_else(|| anyhow!("missing polymarket book for asset_id={asset_id}"))?;
            debug!(
                asset_id = %asset_id,
                venue_tick_size = %book.tick_size,
                venue_min_order_size = book.min_order_size,
                fixed_tick_size = POLYMARKET_TICK_SIZE_RAW,
                "polymarket bootstrap book received"
            );
            let bids = self.tick_converter.parse_levels(
                book.bids
                    .iter()
                    .map(|level| (level.price.as_str(), level.size.as_str())),
            )?;
            let asks = self.tick_converter.parse_levels(
                book.asks
                    .iter()
                    .map(|level| (level.price.as_str(), level.size.as_str())),
            )?;

            for instrument in instruments {
                tx.send(SourceEvent::Market(MarketEvent {
                    exchange: self.exchange.clone(),
                    instrument,
                    seq: None,
                    ts_recv_ms,
                    ts_exch_ms: Some(book.timestamp),
                    kind: MarketEventKind::Snapshot {
                        bids: bids.clone(),
                        asks: asks.clone(),
                    },
                }))
                .await
                .context("send polymarket bootstrap snapshot failed")?;
            }
        }
        Ok(())
    }

    fn asset_bindings(&self) -> Result<HashMap<String, Vec<String>>> {
        let mut bindings = HashMap::<String, Vec<String>>::new();
        for stream in &self.streams {
            let metadata = stream.current_metadata.as_ref().ok_or_else(|| {
                anyhow!(
                    "missing polymarket metadata for {}",
                    stream.config.instrument
                )
            })?;
            let asset_id = canonical_token_id(metadata)?;
            bindings
                .entry(asset_id.to_string())
                .or_default()
                .push(stream.config.instrument.clone());
        }
        Ok(bindings)
    }

    async fn run_single_session(
        &mut self,
        tx: mpsc::Sender<SourceEvent>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> Result<SessionOutcome> {
        let asset_bindings = self.asset_bindings()?;
        let mut asset_ids = asset_bindings.keys().cloned().collect::<Vec<_>>();
        asset_ids.sort();
        asset_ids.dedup();

        let (mut raw_rx, reader_handle) =
            ws::connect_market_channel(&self.ws_url, &asset_ids).await?;
        info!(
            asset_count = asset_ids.len(),
            "polymarket websocket connected"
        );
        let selector_sleep = tokio::time::sleep_until(self.next_selector_sleep_deadline());
        tokio::pin!(selector_sleep);

        let outcome = loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break Ok(SessionOutcome::Shutdown);
                    }
                }
                _ = &mut selector_sleep => {
                    if self.poll_due_selectors(&tx).await? {
                        break Ok(SessionOutcome::Reconnect);
                    }
                    selector_sleep
                        .as_mut()
                        .reset(self.next_selector_sleep_deadline());
                }
                maybe_raw = raw_rx.recv() => {
                    let Some(raw) = maybe_raw else {
                        break Err(anyhow!("polymarket websocket channel closed"));
                    };
                    self.process_ws_message(&raw, &asset_bindings, &tx).await?;
                }
            }
        };

        reader_handle.abort();
        let _ = reader_handle.await;
        outcome
    }

    async fn process_ws_message(
        &self,
        raw: &str,
        asset_bindings: &HashMap<String, Vec<String>>,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<()> {
        let Some(message) = ws::decode_market_message(raw)? else {
            return Ok(());
        };

        match message {
            MarketChannelMessage::Book(event) => {
                let Some(instruments) = asset_bindings.get(&event.asset_id) else {
                    return Ok(());
                };
                let bids = self.tick_converter.parse_levels(
                    event
                        .bids
                        .iter()
                        .map(|level| (level.price.as_str(), level.size.as_str())),
                )?;
                let asks = self.tick_converter.parse_levels(
                    event
                        .asks
                        .iter()
                        .map(|level| (level.price.as_str(), level.size.as_str())),
                )?;
                let ts_recv_ms = now_ms();
                for instrument in instruments {
                    tx.send(SourceEvent::Market(MarketEvent {
                        exchange: self.exchange.clone(),
                        instrument: instrument.clone(),
                        seq: None,
                        ts_recv_ms,
                        ts_exch_ms: Some(event.timestamp),
                        kind: MarketEventKind::Snapshot {
                            bids: bids.clone(),
                            asks: asks.clone(),
                        },
                    }))
                    .await
                    .context("send polymarket websocket snapshot failed")?;
                }
            }
            MarketChannelMessage::PriceChange(event) => {
                let ts_exch_ms = event.timestamp;
                let deltas = self.collect_price_changes(event.price_changes)?;
                let ts_recv_ms = now_ms();
                for (asset_id, (bids, asks)) in deltas {
                    let Some(instruments) = asset_bindings.get(&asset_id) else {
                        continue;
                    };
                    for instrument in instruments {
                        tx.send(SourceEvent::Market(MarketEvent {
                            exchange: self.exchange.clone(),
                            instrument: instrument.clone(),
                            seq: None,
                            ts_recv_ms,
                            ts_exch_ms: Some(ts_exch_ms),
                            kind: MarketEventKind::Delta {
                                bids: bids.clone(),
                                asks: asks.clone(),
                            },
                        }))
                        .await
                        .context("send polymarket price_change delta failed")?;
                    }
                }
            }
            MarketChannelMessage::LastTradePrice(event) => {
                let Some(instruments) = asset_bindings.get(&event.asset_id) else {
                    return Ok(());
                };
                let side = match event.side.trim().to_ascii_uppercase().as_str() {
                    "BUY" => TradeSide::Buy,
                    "SELL" => TradeSide::Sell,
                    other => {
                        warn!(side = %other, "ignoring polymarket trade with unsupported side");
                        return Ok(());
                    }
                };
                let price_ticks = self.tick_converter.price_to_ticks(&event.price)?;
                let size = event
                    .size
                    .parse::<f64>()
                    .with_context(|| format!("invalid polymarket trade size: {}", event.size))?;
                let ts_recv_ms = now_ms();
                for instrument in instruments {
                    tx.send(SourceEvent::Market(MarketEvent {
                        exchange: self.exchange.clone(),
                        instrument: instrument.clone(),
                        seq: None,
                        ts_recv_ms,
                        ts_exch_ms: Some(event.timestamp),
                        kind: MarketEventKind::Trade {
                            price_ticks,
                            size,
                            side,
                        },
                    }))
                    .await
                    .context("send polymarket last_trade_price failed")?;
                }
            }
            MarketChannelMessage::TickSizeChange(event) => {
                debug!(
                    asset_id = %event.asset_id,
                    old_tick_size = %event.old_tick_size,
                    new_tick_size = %event.new_tick_size,
                    ts_ms = event.timestamp,
                    "ignoring venue-side polymarket tick size change"
                );
            }
            MarketChannelMessage::Other { event_type } => {
                debug!(event_type = %event_type, "ignoring polymarket websocket event");
            }
        }
        Ok(())
    }

    fn collect_price_changes(
        &self,
        price_changes: Vec<super::types::WsPriceChange>,
    ) -> Result<HashMap<String, (Vec<PriceLevel>, Vec<PriceLevel>)>> {
        let mut grouped = HashMap::<String, (Vec<PriceLevel>, Vec<PriceLevel>)>::new();
        for change in price_changes {
            let side = BookSide::from_ws_side(&change.side)?;
            let level = self
                .tick_converter
                .parse_level(&change.price, &change.size)?;
            let entry = grouped
                .entry(change.asset_id)
                .or_insert_with(|| (Vec::new(), Vec::new()));
            match side {
                BookSide::Bid => entry.0.push(level),
                BookSide::Ask => entry.1.push(level),
            }
        }
        Ok(grouped)
    }

    async fn poll_due_selectors(&mut self, tx: &mpsc::Sender<SourceEvent>) -> Result<bool> {
        let now = time::OffsetDateTime::now_utc();
        let now_ts_ms = now.unix_timestamp().saturating_mul(1_000);
        let due_indices = self
            .streams
            .iter()
            .enumerate()
            .filter_map(|(index, stream)| match stream.next_selector_check_ts_ms {
                Some(ts) if ts <= now_ts_ms => Some(index),
                _ => None,
            })
            .collect::<Vec<_>>();

        if due_indices.is_empty() {
            return Ok(false);
        }

        let mut reconnect_required = false;
        let mut seen_rebind_instruments = HashSet::new();

        for index in due_indices {
            match self.poll_selector_for_stream(index, now, tx).await {
                Ok(Some(instrument)) => {
                    reconnect_required = true;
                    seen_rebind_instruments.insert(instrument);
                }
                Ok(None) => {}
                Err(error) => {
                    let instrument = self.streams[index].config.instrument.clone();
                    warn!(
                        instrument = %instrument,
                        retry_sec = self.selector_poll_sec,
                        error = %error,
                        "selector check failed; scheduling retry"
                    );
                    self.schedule_retry_check(index, now_ts_ms);
                }
            }
        }

        if reconnect_required {
            info!(
                instrument_count = seen_rebind_instruments.len(),
                "polymarket selector detected market rebinding"
            );
        }
        Ok(reconnect_required)
    }

    async fn poll_selector_for_stream(
        &mut self,
        index: usize,
        now: time::OffsetDateTime,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<Option<String>> {
        let slug = selector::resolve_slug(&self.streams[index].config, now)?;
        let market = self
            .rest
            .fetch_market_by_slug(&slug)
            .await
            .with_context(|| {
                format!(
                    "poll polymarket selector failed for instrument={} slug={slug}",
                    self.streams[index].config.instrument
                )
            })?;
        let resolved = resolve_market(market)?;
        let version = self.streams[index].next_metadata_version;

        let rebind_instrument = match classify_transition(
            self.streams[index].current_metadata.as_ref(),
            &self.exchange,
            &self.streams[index].config.instrument,
            version,
            now.unix_timestamp().saturating_mul(1_000),
            &resolved,
        )? {
            MetadataTransition::Unchanged => None,
            MetadataTransition::Rebind(metadata) => {
                let instrument = metadata.instrument.clone();
                self.streams[index].current_metadata = Some(metadata.clone());
                self.streams[index].next_metadata_version =
                    self.streams[index].next_metadata_version.saturating_add(1);
                tx.send(SourceEvent::MetadataUpsert(metadata))
                    .await
                    .context("send polymarket rebind metadata failed")?;
                self.streams[index].last_sent_metadata_version =
                    self.streams[index].next_metadata_version.saturating_sub(1);
                Some(instrument)
            }
        };

        self.schedule_next_rollover_check(index, now)?;
        Ok(rebind_instrument)
    }
}

#[async_trait]
impl MarketDataSource for PolymarketSource {
    async fn init(&mut self) -> Result<()> {
        self.refresh_all_bindings().await
    }

    async fn run(
        mut self: Box<Self>,
        tx: mpsc::Sender<SourceEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut reconnect_backoff = Duration::from_secs(1);
        loop {
            if *shutdown_rx.borrow() {
                return Ok(());
            }

            let session_result = async {
                self.emit_pending_metadata(&tx).await?;
                self.emit_bootstrap_snapshots(&tx).await?;
                self.run_single_session(tx.clone(), &mut shutdown_rx).await
            }
            .await;

            match session_result {
                Ok(SessionOutcome::Shutdown) => return Ok(()),
                Ok(SessionOutcome::Reconnect) => {
                    reconnect_backoff = Duration::from_secs(1);
                    continue;
                }
                Err(err) => {
                    warn!(
                        error = %err,
                        backoff_ms = reconnect_backoff.as_millis(),
                        "polymarket session stopped, reconnecting"
                    );
                }
            }

            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok(());
                    }
                }
                _ = tokio::time::sleep(reconnect_backoff) => {}
            }
            reconnect_backoff = (reconnect_backoff * 2).min(Duration::from_secs(30));
        }
    }
}

fn canonical_token_id(metadata: &InstrumentMetadata) -> Result<&str> {
    match &metadata.kind {
        crate::model::InstrumentMetadataKind::BinaryComplementary(value) => {
            Ok(value.canonical_token_id.as_str())
        }
        crate::model::InstrumentMetadataKind::Spot(_) => {
            Err(anyhow!("unexpected spot metadata for polymarket stream"))
        }
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::{mpsc, watch};
    use tokio::time::{Duration, timeout};
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    use crate::model::{InstrumentMetadataKind, SourceEvent};
    use crate::source::MarketDataSource;
    use crate::source::polymarket::types::WsPriceChange;

    #[test]
    fn price_changes_group_into_bid_and_ask_deltas() {
        let source = PolymarketSource::new(
            "polymarket".to_string(),
            PolymarketSourceConfig {
                selector_poll_sec: 2,
                bootstrap_via: crate::config::PolymarketBootstrapVia::Books,
                gamma_base_url: "http://localhost".to_string(),
                clob_base_url: "http://localhost".to_string(),
                ws_url: "ws://localhost".to_string(),
                streams: vec![],
            },
        );
        let grouped = source
            .collect_price_changes(vec![
                WsPriceChange {
                    asset_id: "1".to_string(),
                    price: "0.5".to_string(),
                    size: "10".to_string(),
                    side: "BUY".to_string(),
                },
                WsPriceChange {
                    asset_id: "1".to_string(),
                    price: "0.6".to_string(),
                    size: "8".to_string(),
                    side: "SELL".to_string(),
                },
            ])
            .expect("group deltas");
        let (bids, asks) = grouped.get("1").expect("asset deltas");
        assert_eq!(bids.len(), 1);
        assert_eq!(asks.len(), 1);
        assert_eq!(bids[0].price_ticks, 5000);
        assert_eq!(asks[0].price_ticks, 6000);
    }

    #[tokio::test]
    async fn static_slug_source_emits_metadata_snapshot_and_trade() {
        let (http_base_url, http_handle) = spawn_polymarket_http_server().await;
        let (ws_url, ws_handle) = spawn_polymarket_ws_server().await;

        let mut source = PolymarketSource::new(
            "polymarket".to_string(),
            PolymarketSourceConfig {
                selector_poll_sec: 60,
                bootstrap_via: crate::config::PolymarketBootstrapVia::Books,
                gamma_base_url: http_base_url.clone(),
                clob_base_url: http_base_url,
                ws_url,
                streams: vec![PolymarketStreamConfig {
                    instrument: "poly_manual".to_string(),
                    mode: crate::config::PolymarketSelectorMode::StaticSlug,
                    base: None,
                    timeframe: None,
                    slug_template: None,
                    slug: Some("bitboy-convicted".to_string()),
                }],
            },
        );
        source.init().await.expect("init polymarket source");

        let (event_tx, mut event_rx) = mpsc::channel(32);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let handle = tokio::spawn(Box::new(source).run(event_tx, shutdown_rx));

        let metadata = timeout(Duration::from_secs(2), event_rx.recv())
            .await
            .expect("metadata timeout")
            .expect("metadata event");
        match metadata {
            SourceEvent::MetadataUpsert(value) => {
                assert_eq!(value.instrument, "poly_manual");
                assert_eq!(value.version, 1);
                match value.kind {
                    InstrumentMetadataKind::BinaryComplementary(kind) => {
                        assert_eq!(kind.slug, "bitboy-convicted");
                        assert_eq!(kind.canonical_token_id, "1");
                        assert_eq!(kind.complement_token_id, "2");
                        assert!((kind.tick_size - 0.0001).abs() < 1e-12);
                    }
                    other => panic!("unexpected metadata kind: {other:?}"),
                }
            }
            other => panic!("unexpected first event: {other:?}"),
        }

        let snapshot = timeout(Duration::from_secs(2), event_rx.recv())
            .await
            .expect("snapshot timeout")
            .expect("snapshot event");
        match snapshot {
            SourceEvent::Market(value) => match value.kind {
                MarketEventKind::Snapshot { bids, asks } => {
                    assert_eq!(bids[0].price_ticks, 5000);
                    assert_eq!(asks[0].price_ticks, 6000);
                }
                other => panic!("unexpected market event kind: {other:?}"),
            },
            other => panic!("unexpected second event: {other:?}"),
        }

        let trade = timeout(Duration::from_secs(2), event_rx.recv())
            .await
            .expect("trade timeout")
            .expect("trade event");
        match trade {
            SourceEvent::Market(value) => match value.kind {
                MarketEventKind::Trade {
                    price_ticks,
                    size,
                    side,
                } => {
                    assert_eq!(price_ticks, 4567);
                    assert!((size - 2.5).abs() < 1e-12);
                    assert!(matches!(side, TradeSide::Buy));
                }
                other => panic!("unexpected third event kind: {other:?}"),
            },
            other => panic!("unexpected third event: {other:?}"),
        }

        let _ = shutdown_tx.send(true);
        handle.await.expect("join source task").expect("source run");
        http_handle.abort();
        ws_handle.abort();
    }

    async fn spawn_polymarket_http_server() -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind http listener");
        let addr = listener.local_addr().expect("http listener addr");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buffer = vec![0_u8; 8192];
                    let bytes_read = stream.read(&mut buffer).await.expect("read request");
                    let request = String::from_utf8_lossy(&buffer[..bytes_read]);
                    let first_line = request.lines().next().unwrap_or_default();

                    let body = if first_line.starts_with("GET /markets/slug/bitboy-convicted ") {
                        r#"{
                            "slug": "bitboy-convicted",
                            "conditionId": "0xabc",
                            "outcomes": "[\"Yes\", \"No\"]",
                            "clobTokenIds": "[\"1\", \"2\"]",
                            "orderMinSize": 5,
                            "endDateIso": "2026-03-31"
                        }"#
                    } else if first_line.starts_with("POST /books ") {
                        r#"[
                            {
                                "asset_id": "1",
                                "timestamp": "1000",
                                "bids": [{"price": "0.5", "size": "10"}],
                                "asks": [{"price": "0.6", "size": "12"}],
                                "min_order_size": "5",
                                "tick_size": "0.001"
                            }
                        ]"#
                    } else {
                        "{}"
                    };

                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    stream
                        .write_all(response.as_bytes())
                        .await
                        .expect("write response");
                });
            }
        });
        (format!("http://{}", addr), handle)
    }

    async fn spawn_polymarket_ws_server() -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind websocket listener");
        let addr = listener.local_addr().expect("websocket listener addr");
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept websocket");
            let mut ws_stream = accept_async(stream).await.expect("upgrade websocket");
            let subscribe = ws_stream
                .next()
                .await
                .expect("subscription message")
                .expect("websocket payload");
            let subscribe_text = subscribe.into_text().expect("subscription text");
            assert!(subscribe_text.contains("\"type\":\"market\""));
            assert!(subscribe_text.contains("\"assets_ids\":[\"1\"]"));

            ws_stream
                .send(Message::Text(
                    r#"{
                        "event_type": "last_trade_price",
                        "asset_id": "1",
                        "market": "0xabc",
                        "price": "0.4567",
                        "size": "2.5",
                        "side": "BUY",
                        "timestamp": "2000",
                        "transaction_hash": "0xtrade"
                    }"#
                    .into(),
                ))
                .await
                .expect("send trade event");
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        (format!("ws://{}", addr), handle)
    }
}
