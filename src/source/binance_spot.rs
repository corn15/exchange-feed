use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::Client;
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

use crate::model::{
    InstrumentMetadata, InstrumentMetadataKind, MarketEvent, MarketEventKind, PriceLevel,
    SourceEvent, SpotMetadata, TradeSide,
};
use crate::source::MarketDataSource;

const WS_BUFFER_CAPACITY: usize = 4_096;

pub struct BinanceSpotSource {
    exchange: String,
    symbols: Vec<String>,
    rest_base_url: String,
    ws_base_url: String,
    snapshot_limit: u16,
    client: Client,
    tick_converters: HashMap<String, TickConverter>,
    depth_states: HashMap<String, DepthSyncState>,
    metadata_by_symbol: HashMap<String, InstrumentMetadata>,
    metadata_emitted: bool,
}

impl BinanceSpotSource {
    pub fn new(
        exchange: String,
        symbols: Vec<String>,
        rest_base_url: String,
        ws_base_url: String,
        snapshot_limit: u16,
    ) -> Self {
        Self {
            exchange,
            symbols,
            rest_base_url,
            ws_base_url,
            snapshot_limit,
            client: Client::new(),
            tick_converters: HashMap::new(),
            depth_states: HashMap::new(),
            metadata_by_symbol: HashMap::new(),
            metadata_emitted: false,
        }
    }

    async fn emit_initial_metadata(&mut self, tx: &mpsc::Sender<SourceEvent>) -> Result<()> {
        if self.metadata_emitted {
            return Ok(());
        }
        for metadata in self.metadata_by_symbol.values() {
            tx.send(SourceEvent::MetadataUpsert(metadata.clone()))
                .await
                .context("send binance metadata upsert failed")?;
        }
        self.metadata_emitted = true;
        Ok(())
    }

    async fn fetch_exchange_info(&self) -> Result<ExchangeInfoResponse> {
        let url = format!(
            "{}/api/v3/exchangeInfo",
            self.rest_base_url.trim_end_matches('/')
        );
        let symbols_json = serde_json::to_string(&self.symbols)?;
        let response = self
            .client
            .get(url)
            .query(&[("symbols", symbols_json)])
            .send()
            .await
            .context("request binance exchangeInfo failed")?;
        let response = response
            .error_for_status()
            .context("binance exchangeInfo returned error status")?;
        response
            .json::<ExchangeInfoResponse>()
            .await
            .context("parse binance exchangeInfo response failed")
    }

    async fn fetch_depth_snapshot(&self, symbol: &str) -> Result<DepthSnapshotResponse> {
        let url = format!("{}/api/v3/depth", self.rest_base_url.trim_end_matches('/'));
        let response = self
            .client
            .get(url)
            .query(&[
                ("symbol", symbol.to_string()),
                ("limit", self.snapshot_limit.to_string()),
            ])
            .send()
            .await
            .with_context(|| format!("request depth snapshot failed for symbol={symbol}"))?;
        let response = response
            .error_for_status()
            .with_context(|| format!("depth snapshot returned error for symbol={symbol}"))?;
        response
            .json::<DepthSnapshotResponse>()
            .await
            .with_context(|| format!("parse depth snapshot response failed for symbol={symbol}"))
    }

    fn build_ws_url(&self) -> Result<String> {
        if self.symbols.is_empty() {
            bail!("symbol list is empty");
        }
        let streams = self
            .symbols
            .iter()
            .flat_map(|symbol| {
                let symbol_lc = symbol.to_ascii_lowercase();
                [
                    format!("{symbol_lc}@depth@100ms"),
                    format!("{symbol_lc}@aggTrade"),
                ]
            })
            .collect::<Vec<_>>()
            .join("/");
        Ok(format!(
            "{}/stream?streams={streams}",
            self.ws_base_url.trim_end_matches('/')
        ))
    }

    async fn run_single_session(
        &mut self,
        tx: mpsc::Sender<SourceEvent>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let ws_url = self.build_ws_url()?;
        let (stream, _) = connect_async(&ws_url)
            .await
            .with_context(|| format!("connect websocket failed: {ws_url}"))?;
        info!(
            stream_count = self.symbols.len() * 2,
            "binance websocket connected"
        );

        let (_, mut reader) = stream.split();
        let (raw_tx, mut raw_rx) = mpsc::channel::<String>(WS_BUFFER_CAPACITY);
        tokio::spawn(async move {
            while let Some(message) = reader.next().await {
                match message {
                    Ok(Message::Text(text)) => match raw_tx.try_send(text.to_string()) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            warn!(
                                capacity = WS_BUFFER_CAPACITY,
                                "websocket raw channel full, forcing reconnect"
                            );
                            break;
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    },
                    Ok(Message::Binary(bytes)) => match String::from_utf8(bytes.to_vec()) {
                        Ok(text) => match raw_tx.try_send(text) {
                            Ok(()) => {}
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                warn!(
                                    capacity = WS_BUFFER_CAPACITY,
                                    "websocket raw channel full, forcing reconnect"
                                );
                                break;
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                        },
                        Err(err) => {
                            warn!(error = %err, "failed to decode binary websocket frame");
                        }
                    },
                    Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                    Ok(Message::Close(frame)) => {
                        debug!(?frame, "websocket close frame received");
                        break;
                    }
                    Ok(Message::Frame(_)) => {}
                    Err(err) => {
                        warn!(error = %err, "websocket read error");
                        break;
                    }
                }
            }
        });

        for symbol in self.symbols.clone() {
            self.resync_symbol(&symbol, &tx).await?;
        }

        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        return Ok(());
                    }
                }
                maybe_raw = raw_rx.recv() => {
                    let Some(raw) = maybe_raw else {
                        return Err(anyhow!("websocket channel closed"));
                    };
                    self.process_ws_message(raw, &tx).await?;
                }
            }
        }
    }

    async fn process_ws_message(
        &mut self,
        raw: String,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<()> {
        let combined: CombinedStreamMessage = match serde_json::from_str(&raw) {
            Ok(value) => value,
            Err(err) => {
                warn!(error = %err, payload = %raw, "failed to parse combined stream message");
                return Ok(());
            }
        };

        let event_name = combined
            .data
            .get("e")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        match event_name {
            "depthUpdate" => {
                let event: DepthStreamEvent = serde_json::from_value(combined.data)
                    .context("decode depthUpdate event failed")?;
                self.handle_depth_event(event, tx).await?;
            }
            "aggTrade" => {
                let event: AggTradeEvent = serde_json::from_value(combined.data)
                    .context("decode aggTrade event failed")?;
                self.handle_agg_trade_event(event, tx).await?;
            }
            _ => {
                debug!(
                    stream = %combined.stream,
                    event = %event_name,
                    "ignoring unknown combined stream payload"
                );
            }
        }
        Ok(())
    }

    async fn handle_depth_event(
        &mut self,
        event: DepthStreamEvent,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<()> {
        let symbol = event.symbol.to_ascii_uppercase();
        let current_last = self
            .depth_states
            .get(&symbol)
            .with_context(|| format!("missing depth state for symbol={symbol}"))?
            .last_update_id;

        if event.final_update_id <= current_last {
            return Ok(());
        }
        let expected = current_last.saturating_add(1);
        if event.first_update_id > expected || event.final_update_id < expected {
            warn!(
                symbol = %symbol,
                expected,
                first = event.first_update_id,
                final_id = event.final_update_id,
                "depth sequence gap detected, resyncing snapshot"
            );
            self.resync_symbol(&symbol, tx).await?;
            return Ok(());
        }

        let converter = self
            .tick_converters
            .get(&symbol)
            .with_context(|| format!("missing tick converter for symbol={symbol}"))?;
        let bids = converter
            .parse_levels(
                event
                    .bids
                    .iter()
                    .map(|raw| (raw[0].as_str(), raw[1].as_str())),
            )
            .with_context(|| format!("parse bid levels failed for symbol={symbol}"))?;
        let asks = converter
            .parse_levels(
                event
                    .asks
                    .iter()
                    .map(|raw| (raw[0].as_str(), raw[1].as_str())),
            )
            .with_context(|| format!("parse ask levels failed for symbol={symbol}"))?;

        tx.send(SourceEvent::Market(MarketEvent {
            exchange: self.exchange.clone(),
            instrument: symbol.clone(),
            seq: Some(event.final_update_id),
            ts_recv_ms: now_ms(),
            ts_exch_ms: Some(event.event_time_ms),
            kind: MarketEventKind::Delta { bids, asks },
        }))
        .await
        .context("send depth delta event failed")?;

        if let Some(state) = self.depth_states.get_mut(&symbol) {
            state.last_update_id = event.final_update_id;
        }
        Ok(())
    }

    async fn handle_agg_trade_event(
        &mut self,
        event: AggTradeEvent,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<()> {
        let symbol = event.symbol.to_ascii_uppercase();
        let converter = self
            .tick_converters
            .get(&symbol)
            .with_context(|| format!("missing tick converter for symbol={symbol}"))?;

        let price_ticks = converter
            .price_to_ticks(&event.price)
            .with_context(|| format!("price not aligned with tick size for symbol={symbol}"))?;
        let size = event
            .quantity
            .parse::<f64>()
            .with_context(|| format!("invalid trade quantity for symbol={symbol}"))?;
        let side = if event.buyer_is_market_maker {
            TradeSide::Sell
        } else {
            TradeSide::Buy
        };

        tx.send(SourceEvent::Market(MarketEvent {
            exchange: self.exchange.clone(),
            instrument: symbol,
            seq: Some(event.aggregate_trade_id),
            ts_recv_ms: now_ms(),
            ts_exch_ms: Some(event.trade_time_ms),
            kind: MarketEventKind::Trade {
                price_ticks,
                size,
                side,
            },
        }))
        .await
        .context("send aggTrade event failed")?;
        Ok(())
    }

    async fn resync_symbol(&mut self, symbol: &str, tx: &mpsc::Sender<SourceEvent>) -> Result<()> {
        let snapshot = self.fetch_depth_snapshot(symbol).await?;
        let converter = self
            .tick_converters
            .get(symbol)
            .with_context(|| format!("missing tick converter for symbol={symbol}"))?;
        let bids = converter
            .parse_levels(
                snapshot
                    .bids
                    .iter()
                    .map(|raw| (raw[0].as_str(), raw[1].as_str())),
            )
            .with_context(|| format!("parse snapshot bids failed for symbol={symbol}"))?;
        let asks = converter
            .parse_levels(
                snapshot
                    .asks
                    .iter()
                    .map(|raw| (raw[0].as_str(), raw[1].as_str())),
            )
            .with_context(|| format!("parse snapshot asks failed for symbol={symbol}"))?;

        tx.send(SourceEvent::Market(MarketEvent {
            exchange: self.exchange.clone(),
            instrument: symbol.to_string(),
            seq: Some(snapshot.last_update_id),
            ts_recv_ms: now_ms(),
            ts_exch_ms: None,
            kind: MarketEventKind::Snapshot { bids, asks },
        }))
        .await
        .with_context(|| format!("send snapshot event failed for symbol={symbol}"))?;

        self.depth_states.insert(
            symbol.to_string(),
            DepthSyncState {
                last_update_id: snapshot.last_update_id,
            },
        );
        info!(
            symbol = %symbol,
            last_update_id = snapshot.last_update_id,
            snapshot_limit = self.snapshot_limit,
            "depth snapshot synced"
        );
        Ok(())
    }
}

#[async_trait]
impl MarketDataSource for BinanceSpotSource {
    async fn init(&mut self) -> Result<()> {
        let exchange_info = self.fetch_exchange_info().await?;
        let mut converters = HashMap::new();
        let mut metadata_by_symbol = HashMap::new();

        for requested in &self.symbols {
            let symbol_info = exchange_info
                .symbols
                .iter()
                .find(|value| value.symbol == *requested)
                .with_context(|| format!("symbol not found in exchangeInfo: {requested}"))?;
            let tick_size_raw = symbol_info
                .filters
                .iter()
                .find_map(|filter| match filter {
                    ExchangeFilter::PriceFilter { tick_size } => Some(tick_size.as_str()),
                    _ => None,
                })
                .with_context(|| format!("missing PRICE_FILTER for symbol={requested}"))?;
            let converter = TickConverter::from_tick_size_str(tick_size_raw)
                .with_context(|| format!("invalid tick size for symbol={requested}"))?;

            let (size_step, min_size) = symbol_info
                .filters
                .iter()
                .find_map(|filter| match filter {
                    ExchangeFilter::LotSize { step_size, min_qty } => {
                        Some((parse_optional_f64(step_size), parse_optional_f64(min_qty)))
                    }
                    _ => None,
                })
                .unwrap_or((None, None));
            let min_notional = symbol_info.filters.iter().find_map(|filter| match filter {
                ExchangeFilter::MinNotional { min_notional } => parse_optional_f64(min_notional),
                ExchangeFilter::Notional { min_notional } => parse_optional_f64(min_notional),
                _ => None,
            });

            metadata_by_symbol.insert(
                requested.clone(),
                InstrumentMetadata {
                    source: self.exchange.clone(),
                    instrument: requested.clone(),
                    version: 1,
                    ts_recv_ms: now_ms(),
                    kind: InstrumentMetadataKind::Spot(SpotMetadata {
                        venue_symbol: symbol_info.symbol.clone(),
                        base_asset: symbol_info.base_asset.clone(),
                        quote_asset: symbol_info.quote_asset.clone(),
                        tick_size: converter.tick_size,
                        size_step,
                        min_size,
                        min_notional,
                    }),
                },
            );
            converters.insert(requested.clone(), converter);
        }

        self.tick_converters = converters;
        self.metadata_by_symbol = metadata_by_symbol;
        self.metadata_emitted = false;
        self.depth_states = self
            .symbols
            .iter()
            .map(|symbol| (symbol.clone(), DepthSyncState { last_update_id: 0 }))
            .collect();

        info!(
            symbol_count = self.symbols.len(),
            snapshot_limit = self.snapshot_limit,
            "binance source initialized"
        );
        Ok(())
    }

    async fn run(
        mut self: Box<Self>,
        tx: mpsc::Sender<SourceEvent>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        self.emit_initial_metadata(&tx).await?;
        let mut reconnect_backoff = Duration::from_secs(1);
        loop {
            if *shutdown_rx.borrow() {
                return Ok(());
            }
            match self.run_single_session(tx.clone(), &mut shutdown_rx).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    warn!(
                        error = %err,
                        backoff_ms = reconnect_backoff.as_millis(),
                        "binance session stopped, reconnecting"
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

#[derive(Debug, Clone, Copy)]
struct DepthSyncState {
    last_update_id: u64,
}

#[derive(Debug, Clone)]
struct TickConverter {
    tick_size: f64,
    tick_fraction: Fraction,
}

impl TickConverter {
    fn from_tick_size_str(raw: &str) -> Result<Self> {
        let tick_size = raw
            .parse::<f64>()
            .with_context(|| format!("invalid tick size f64: {raw}"))?;
        if tick_size <= 0.0 {
            bail!("tick size must be positive: {raw}");
        }
        let tick_fraction = Fraction::parse_decimal(raw)?;
        if tick_fraction.numerator <= 0 {
            bail!("tick fraction must be positive: {raw}");
        }
        Ok(Self {
            tick_size,
            tick_fraction,
        })
    }

    fn price_to_ticks(&self, price: &str) -> Result<i64> {
        let price_fraction = Fraction::parse_decimal(price)?;
        let numerator = price_fraction
            .numerator
            .checked_mul(self.tick_fraction.denominator)
            .ok_or_else(|| anyhow!("price numerator overflow"))?;
        let denominator = price_fraction
            .denominator
            .checked_mul(self.tick_fraction.numerator)
            .ok_or_else(|| anyhow!("price denominator overflow"))?;
        if denominator == 0 {
            bail!("tick denominator is zero");
        }
        if numerator % denominator != 0 {
            bail!(
                "price {price} is not aligned with tick size {}",
                self.tick_size
            );
        }
        let ticks = numerator / denominator;
        i64::try_from(ticks).context("price tick index out of i64 range")
    }

    fn parse_level(&self, price: &str, size: &str) -> Result<PriceLevel> {
        let price_ticks = self.price_to_ticks(price)?;
        let size = size
            .parse::<f64>()
            .with_context(|| format!("invalid level size: {size}"))?;
        Ok(PriceLevel { price_ticks, size })
    }

    fn parse_levels<'a, I>(&self, raw_levels: I) -> Result<Vec<PriceLevel>>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        let mut iter = raw_levels.into_iter();
        let (lower_bound, _) = iter.size_hint();
        let mut levels = Vec::with_capacity(lower_bound);
        for (price, size) in iter.by_ref() {
            levels.push(self.parse_level(price, size)?);
        }
        Ok(levels)
    }
}

#[derive(Debug, Clone, Copy)]
struct Fraction {
    numerator: i128,
    denominator: i128,
}

impl Fraction {
    fn parse_decimal(input: &str) -> Result<Self> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            bail!("empty decimal string");
        }
        let (negative, unsigned) = if let Some(rest) = trimmed.strip_prefix('-') {
            (true, rest)
        } else if let Some(rest) = trimmed.strip_prefix('+') {
            (false, rest)
        } else {
            (false, trimmed)
        };
        if unsigned.is_empty() {
            bail!("invalid decimal: {input}");
        }
        let (whole_part, frac_part) = match unsigned.split_once('.') {
            Some((whole, frac)) => (whole, frac),
            None => (unsigned, ""),
        };
        if !whole_part.chars().all(|ch| ch.is_ascii_digit())
            || !frac_part.chars().all(|ch| ch.is_ascii_digit())
        {
            bail!("invalid decimal digits: {input}");
        }
        let whole = if whole_part.is_empty() {
            0_i128
        } else {
            whole_part
                .parse::<i128>()
                .with_context(|| format!("invalid whole part: {input}"))?
        };
        let mut denominator = 1_i128;
        for _ in 0..frac_part.len() {
            denominator = denominator
                .checked_mul(10)
                .ok_or_else(|| anyhow!("decimal denominator overflow"))?;
        }
        let frac = if frac_part.is_empty() {
            0_i128
        } else {
            frac_part
                .parse::<i128>()
                .with_context(|| format!("invalid fraction part: {input}"))?
        };

        let mut numerator = whole
            .checked_mul(denominator)
            .ok_or_else(|| anyhow!("decimal numerator overflow"))?
            .checked_add(frac)
            .ok_or_else(|| anyhow!("decimal numerator overflow"))?;
        if negative {
            numerator = -numerator;
        }
        if denominator <= 0 {
            bail!("invalid denominator for decimal: {input}");
        }
        let gcd = gcd_i128(numerator.abs(), denominator);
        Ok(Self {
            numerator: numerator / gcd,
            denominator: denominator / gcd,
        })
    }
}

fn gcd_i128(mut left: i128, mut right: i128) -> i128 {
    if left == 0 {
        return right.max(1);
    }
    if right == 0 {
        return left.max(1);
    }
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left.abs().max(1)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as i64
}

#[derive(Debug, Deserialize)]
struct ExchangeInfoResponse {
    symbols: Vec<ExchangeInfoSymbol>,
}

#[derive(Debug, Deserialize)]
struct ExchangeInfoSymbol {
    symbol: String,
    #[serde(rename = "baseAsset")]
    base_asset: String,
    #[serde(rename = "quoteAsset")]
    quote_asset: String,
    filters: Vec<ExchangeFilter>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "filterType")]
enum ExchangeFilter {
    #[serde(rename = "PRICE_FILTER")]
    PriceFilter {
        #[serde(rename = "tickSize")]
        tick_size: String,
    },
    #[serde(rename = "LOT_SIZE")]
    LotSize {
        #[serde(rename = "stepSize")]
        step_size: String,
        #[serde(rename = "minQty")]
        min_qty: String,
    },
    #[serde(rename = "MIN_NOTIONAL")]
    MinNotional {
        #[serde(rename = "minNotional")]
        min_notional: String,
    },
    #[serde(rename = "NOTIONAL")]
    Notional {
        #[serde(rename = "minNotional")]
        min_notional: String,
    },
    #[serde(other)]
    Other,
}

fn parse_optional_f64(raw: &str) -> Option<f64> {
    raw.parse::<f64>().ok().filter(|value| value.is_finite())
}

#[derive(Debug, Deserialize)]
struct DepthSnapshotResponse {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
struct CombinedStreamMessage {
    stream: String,
    data: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct DepthStreamEvent {
    #[serde(rename = "E")]
    event_time_ms: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "U")]
    first_update_id: u64,
    #[serde(rename = "u")]
    final_update_id: u64,
    #[serde(rename = "b")]
    bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
struct AggTradeEvent {
    #[serde(rename = "a")]
    aggregate_trade_id: u64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "p")]
    price: String,
    #[serde(rename = "q")]
    quantity: String,
    #[serde(rename = "T")]
    trade_time_ms: i64,
    #[serde(rename = "m")]
    buyer_is_market_maker: bool,
}
