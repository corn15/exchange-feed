use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use futures_util::{Sink, SinkExt, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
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
const COINBASE_QUOTE_CURRENCIES: [&str; 8] =
    ["USDC", "USDT", "USD", "EUR", "GBP", "JPY", "BTC", "ETH"];

pub struct CoinbaseSpotSource {
    exchange: String,
    symbols: Vec<String>,
    rest_base_url: String,
    ws_base_url: String,
    client: Client,
    symbol_mappings: Vec<SymbolMapping>,
    product_to_symbol: HashMap<String, String>,
    tick_converters: HashMap<String, TickConverter>,
    snapshot_ready: HashMap<String, bool>,
    metadata_by_symbol: HashMap<String, InstrumentMetadata>,
    metadata_emitted: bool,
}

impl CoinbaseSpotSource {
    pub fn new(
        exchange: String,
        symbols: Vec<String>,
        rest_base_url: String,
        ws_base_url: String,
    ) -> Self {
        Self {
            exchange,
            symbols,
            rest_base_url,
            ws_base_url,
            client: Client::new(),
            symbol_mappings: Vec::new(),
            product_to_symbol: HashMap::new(),
            tick_converters: HashMap::new(),
            snapshot_ready: HashMap::new(),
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
                .context("send coinbase metadata upsert failed")?;
        }
        self.metadata_emitted = true;
        Ok(())
    }

    async fn fetch_public_product(&self, product_id: &str) -> Result<PublicProductResponse> {
        let url = format!(
            "{}/api/v3/brokerage/market/products/{product_id}",
            self.rest_base_url.trim_end_matches('/')
        );
        let response = self
            .client
            .get(url)
            .header(reqwest::header::CACHE_CONTROL, "no-cache")
            .send()
            .await
            .with_context(|| {
                format!("request coinbase product failed for product_id={product_id}")
            })?;
        let response = response.error_for_status().with_context(|| {
            format!("coinbase product returned error for product_id={product_id}")
        })?;
        response
            .json::<PublicProductResponse>()
            .await
            .with_context(|| {
                format!("parse coinbase product response failed for product_id={product_id}")
            })
    }

    fn build_ws_url(&self) -> Result<String> {
        let ws_url = self.ws_base_url.trim_end_matches('/').to_string();
        if ws_url.is_empty() {
            bail!("coinbase websocket base url is empty");
        }
        Ok(ws_url)
    }

    fn subscribed_product_ids(&self) -> Vec<String> {
        self.symbol_mappings
            .iter()
            .map(|mapping| mapping.product_id.clone())
            .collect()
    }

    async fn subscribe_channel(
        writer: &mut (impl Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin),
        product_ids: &[String],
        channel: &str,
    ) -> Result<()> {
        let payload = serde_json::to_string(&CoinbaseSubscribeRequest {
            message_type: "subscribe",
            channel,
            product_ids,
        })
        .context("serialize coinbase subscribe request failed")?;
        writer
            .send(Message::Text(payload.into()))
            .await
            .with_context(|| format!("send subscribe request failed for channel={channel}"))?;
        Ok(())
    }

    async fn run_single_session(
        &mut self,
        tx: mpsc::Sender<SourceEvent>,
        shutdown_rx: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        for ready in self.snapshot_ready.values_mut() {
            *ready = false;
        }

        let product_ids = self.subscribed_product_ids();
        if product_ids.is_empty() {
            bail!("symbol list is empty");
        }

        let ws_url = self.build_ws_url()?;
        let (stream, _) = connect_async(&ws_url)
            .await
            .with_context(|| format!("connect websocket failed: {ws_url}"))?;
        let (mut writer, mut reader) = stream.split();

        Self::subscribe_channel(&mut writer, &product_ids, "level2").await?;
        Self::subscribe_channel(&mut writer, &product_ids, "market_trades").await?;
        Self::subscribe_channel(&mut writer, &product_ids, "heartbeats").await?;

        info!(
            product_count = product_ids.len(),
            "coinbase websocket connected"
        );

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
        let payload: serde_json::Value = match serde_json::from_str(&raw) {
            Ok(value) => value,
            Err(err) => {
                warn!(error = %err, payload = %raw, "failed to parse coinbase websocket message");
                return Ok(());
            }
        };

        if payload
            .get("type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| value == "subscriptions")
        {
            debug!("coinbase subscriptions ack received");
            return Ok(());
        }
        if payload
            .get("type")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|value| value == "error")
        {
            return Err(anyhow!("coinbase websocket returned error: {raw}"));
        }

        let channel = payload
            .get("channel")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("");
        match channel {
            "l2_data" | "level2" => {
                let message: Level2ChannelMessage = serde_json::from_value(payload)
                    .context("decode coinbase level2 message failed")?;
                self.handle_level2_message(message, tx).await?;
            }
            "market_trades" => {
                let message: MarketTradesChannelMessage = serde_json::from_value(payload)
                    .context("decode coinbase market_trades message failed")?;
                self.handle_market_trades_message(message, tx).await?;
            }
            "heartbeats" => {}
            "subscriptions" => {}
            _ => {
                debug!(channel = %channel, "ignoring unknown coinbase websocket channel");
            }
        }
        Ok(())
    }

    async fn handle_level2_message(
        &mut self,
        message: Level2ChannelMessage,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<()> {
        let msg_ts_exch_ms = message.timestamp.as_deref().and_then(parse_rfc3339_ms);

        for event in message.events {
            let Some(internal_symbol) = self.product_to_symbol.get(&event.product_id).cloned()
            else {
                debug!(
                    product_id = %event.product_id,
                    "dropping level2 event for unsubscribed product"
                );
                continue;
            };
            let converter = self
                .tick_converters
                .get(&internal_symbol)
                .cloned()
                .with_context(|| format!("missing tick converter for symbol={internal_symbol}"))?;

            let mut bids = Vec::new();
            let mut asks = Vec::new();
            let mut ts_exch_ms = msg_ts_exch_ms;

            for update in event.updates {
                let level = converter
                    .parse_level(&update.price_level, &update.new_quantity)
                    .with_context(|| {
                        format!(
                            "parse level2 update failed for symbol={}, price={}, quantity={}",
                            internal_symbol, update.price_level, update.new_quantity
                        )
                    })?;
                match parse_book_side(&update.side) {
                    Ok(BookSide::Bid) => bids.push(level),
                    Ok(BookSide::Ask) => asks.push(level),
                    Err(err) => {
                        warn!(
                            error = %err,
                            symbol = %internal_symbol,
                            side = %update.side,
                            "unknown level2 side, dropping update"
                        );
                        continue;
                    }
                }
                if let Some(event_ts_ms) = parse_rfc3339_ms(&update.event_time) {
                    ts_exch_ms =
                        Some(ts_exch_ms.map_or(event_ts_ms, |value| value.max(event_ts_ms)));
                }
            }

            if bids.is_empty() && asks.is_empty() {
                continue;
            }

            let kind = match event.event_type.as_str() {
                "snapshot" => {
                    if let Some(ready) = self.snapshot_ready.get_mut(&internal_symbol) {
                        *ready = true;
                    }
                    MarketEventKind::Snapshot { bids, asks }
                }
                "update" => {
                    if !self
                        .snapshot_ready
                        .get(&internal_symbol)
                        .copied()
                        .unwrap_or(false)
                    {
                        warn!(
                            symbol = %internal_symbol,
                            "dropping level2 update before first snapshot"
                        );
                        continue;
                    }
                    MarketEventKind::Delta { bids, asks }
                }
                other => {
                    debug!(
                        symbol = %internal_symbol,
                        event_type = %other,
                        "ignoring unknown level2 event type"
                    );
                    continue;
                }
            };

            tx.send(SourceEvent::Market(MarketEvent {
                exchange: self.exchange.clone(),
                instrument: internal_symbol,
                seq: message.sequence_num,
                ts_recv_ms: now_ms(),
                ts_exch_ms,
                kind,
            }))
            .await
            .context("send coinbase level2 market event failed")?;
        }
        Ok(())
    }

    async fn handle_market_trades_message(
        &self,
        message: MarketTradesChannelMessage,
        tx: &mpsc::Sender<SourceEvent>,
    ) -> Result<()> {
        let msg_ts_exch_ms = message.timestamp.as_deref().and_then(parse_rfc3339_ms);

        for event in message.events {
            match event.event_type.as_str() {
                "snapshot" | "update" => {}
                other => {
                    debug!(event_type = %other, "ignoring unknown market_trades event type");
                    continue;
                }
            }

            for trade in event.trades {
                let Some(internal_symbol) = self.product_to_symbol.get(&trade.product_id).cloned()
                else {
                    debug!(
                        product_id = %trade.product_id,
                        "dropping trade for unsubscribed product"
                    );
                    continue;
                };
                let converter = self
                    .tick_converters
                    .get(&internal_symbol)
                    .with_context(|| {
                        format!("missing tick converter for symbol={internal_symbol}")
                    })?;

                let Some(side) = maker_side_to_aggressor(&trade.side) else {
                    warn!(
                        symbol = %internal_symbol,
                        side = %trade.side,
                        "unknown market trade side, dropping trade"
                    );
                    continue;
                };
                let price_ticks = converter.price_to_ticks(&trade.price).with_context(|| {
                    format!("price not aligned with tick size for symbol={internal_symbol}")
                })?;
                let size = trade
                    .size
                    .parse::<f64>()
                    .with_context(|| format!("invalid trade size for symbol={internal_symbol}"))?;
                let ts_exch_ms = parse_rfc3339_ms(&trade.time).or(msg_ts_exch_ms);
                let seq = trade.trade_id.parse::<u64>().ok().or(message.sequence_num);

                tx.send(SourceEvent::Market(MarketEvent {
                    exchange: self.exchange.clone(),
                    instrument: internal_symbol,
                    seq,
                    ts_recv_ms: now_ms(),
                    ts_exch_ms,
                    kind: MarketEventKind::Trade {
                        price_ticks,
                        size,
                        side,
                    },
                }))
                .await
                .context("send coinbase trade market event failed")?;
            }
        }

        Ok(())
    }
}

#[async_trait]
impl MarketDataSource for CoinbaseSpotSource {
    async fn init(&mut self) -> Result<()> {
        let mut mappings = Vec::new();
        let mut product_to_symbol = HashMap::new();
        let mut converters = HashMap::new();
        let mut metadata_by_symbol = HashMap::new();

        for internal_symbol in &self.symbols {
            let product_id = internal_symbol_to_product_id(internal_symbol)?;
            let product = self.fetch_public_product(&product_id).await?;
            if !product.product_id.eq_ignore_ascii_case(&product_id) {
                warn!(
                    expected = %product_id,
                    returned = %product.product_id,
                    "coinbase product id mismatch from metadata endpoint"
                );
            }
            let tick_size_raw = product
                .price_increment
                .as_deref()
                .or(product.quote_increment.as_deref())
                .with_context(|| {
                    format!("missing price_increment/quote_increment for product={product_id}")
                })?;
            let converter = TickConverter::from_tick_size_str(tick_size_raw)
                .with_context(|| format!("invalid tick size for product={product_id}"))?;

            let (base_asset, quote_asset) = product
                .base_currency_id
                .as_deref()
                .zip(product.quote_currency_id.as_deref())
                .map(|(base, quote)| (base.to_string(), quote.to_string()))
                .unwrap_or_else(|| parse_assets_from_product_id(&product_id));

            metadata_by_symbol.insert(
                internal_symbol.clone(),
                InstrumentMetadata {
                    source: self.exchange.clone(),
                    instrument: internal_symbol.clone(),
                    version: 1,
                    ts_recv_ms: now_ms(),
                    kind: InstrumentMetadataKind::Spot(SpotMetadata {
                        venue_symbol: product_id.clone(),
                        base_asset,
                        quote_asset,
                        tick_size: converter.tick_size,
                        size_step: product
                            .base_increment
                            .as_deref()
                            .and_then(parse_optional_f64),
                        min_size: product
                            .base_min_size
                            .as_deref()
                            .and_then(parse_optional_f64),
                        min_notional: product
                            .min_market_funds
                            .as_deref()
                            .and_then(parse_optional_f64),
                    }),
                },
            );
            mappings.push(SymbolMapping {
                product_id: product_id.clone(),
            });
            product_to_symbol.insert(product_id, internal_symbol.clone());
            converters.insert(internal_symbol.clone(), converter);
        }

        self.symbol_mappings = mappings;
        self.product_to_symbol = product_to_symbol;
        self.tick_converters = converters;
        self.metadata_by_symbol = metadata_by_symbol;
        self.metadata_emitted = false;
        self.snapshot_ready = self
            .symbols
            .iter()
            .map(|symbol| (symbol.clone(), false))
            .collect();

        info!(
            symbol_count = self.symbols.len(),
            "coinbase source initialized"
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
                        "coinbase session stopped, reconnecting"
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

#[derive(Debug, Clone)]
struct SymbolMapping {
    product_id: String,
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

#[derive(Debug, Clone, Copy)]
enum BookSide {
    Bid,
    Ask,
}

fn parse_book_side(raw: &str) -> Result<BookSide> {
    let normalized = raw.trim().to_ascii_uppercase();
    match normalized.as_str() {
        "BID" | "BUY" => Ok(BookSide::Bid),
        "ASK" | "OFFER" | "SELL" => Ok(BookSide::Ask),
        _ => bail!("unknown level2 side: {raw}"),
    }
}

fn maker_side_to_aggressor(raw: &str) -> Option<TradeSide> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "BUY" => Some(TradeSide::Sell),
        "SELL" => Some(TradeSide::Buy),
        _ => None,
    }
}

fn parse_rfc3339_ms(raw: &str) -> Option<i64> {
    let parsed = OffsetDateTime::parse(raw, &Rfc3339).ok()?;
    let millis = parsed.unix_timestamp_nanos() / 1_000_000;
    i64::try_from(millis).ok()
}

fn internal_symbol_to_product_id(raw_symbol: &str) -> Result<String> {
    let symbol = raw_symbol.trim().to_ascii_uppercase();
    if symbol.is_empty() {
        bail!("symbol is empty");
    }
    if let Some((base, quote)) = symbol.split_once('-') {
        if base.is_empty() || quote.is_empty() {
            bail!("invalid hyphenated symbol: {raw_symbol}");
        }
        return Ok(format!("{base}-{quote}"));
    }
    for quote in COINBASE_QUOTE_CURRENCIES {
        if let Some(base) = symbol.strip_suffix(quote)
            && !base.is_empty()
        {
            return Ok(format!("{base}-{quote}"));
        }
    }
    bail!("unsupported coinbase symbol format: {raw_symbol}; expected e.g. BTCUSD")
}

fn parse_assets_from_product_id(product_id: &str) -> (String, String) {
    match product_id.split_once('-') {
        Some((base, quote)) if !base.is_empty() && !quote.is_empty() => {
            (base.to_string(), quote.to_string())
        }
        _ => (product_id.to_string(), "QUOTE".to_string()),
    }
}

fn parse_optional_f64(raw: &str) -> Option<f64> {
    raw.parse::<f64>().ok().filter(|value| value.is_finite())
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

#[derive(Debug, Serialize)]
struct CoinbaseSubscribeRequest<'a> {
    #[serde(rename = "type")]
    message_type: &'a str,
    channel: &'a str,
    product_ids: &'a [String],
}

#[derive(Debug, Deserialize)]
struct PublicProductResponse {
    product_id: String,
    #[serde(default)]
    price_increment: Option<String>,
    #[serde(default)]
    quote_increment: Option<String>,
    #[serde(default)]
    base_increment: Option<String>,
    #[serde(default)]
    base_min_size: Option<String>,
    #[serde(default)]
    min_market_funds: Option<String>,
    #[serde(default)]
    base_currency_id: Option<String>,
    #[serde(default)]
    quote_currency_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct Level2ChannelMessage {
    #[serde(default)]
    sequence_num: Option<u64>,
    #[serde(default)]
    timestamp: Option<String>,
    events: Vec<Level2Event>,
}

#[derive(Debug, Deserialize)]
struct Level2Event {
    #[serde(rename = "type")]
    event_type: String,
    product_id: String,
    updates: Vec<Level2Update>,
}

#[derive(Debug, Deserialize)]
struct Level2Update {
    side: String,
    event_time: String,
    price_level: String,
    new_quantity: String,
}

#[derive(Debug, Deserialize)]
struct MarketTradesChannelMessage {
    #[serde(default)]
    sequence_num: Option<u64>,
    #[serde(default)]
    timestamp: Option<String>,
    events: Vec<MarketTradesEvent>,
}

#[derive(Debug, Deserialize)]
struct MarketTradesEvent {
    #[serde(rename = "type")]
    event_type: String,
    trades: Vec<MarketTrade>,
}

#[derive(Debug, Deserialize)]
struct MarketTrade {
    trade_id: String,
    product_id: String,
    price: String,
    size: String,
    side: String,
    time: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_symbol_is_mapped_to_coinbase_product_id() {
        assert_eq!(
            internal_symbol_to_product_id("BTCUSD").expect("BTCUSD should convert"),
            "BTC-USD"
        );
        assert_eq!(
            internal_symbol_to_product_id("ETHUSDC").expect("ETHUSDC should convert"),
            "ETH-USDC"
        );
    }

    #[test]
    fn hyphenated_symbol_is_accepted() {
        assert_eq!(
            internal_symbol_to_product_id("SOL-USD").expect("SOL-USD should convert"),
            "SOL-USD"
        );
    }

    #[test]
    fn maker_side_is_mapped_to_aggressor_side() {
        assert!(matches!(
            maker_side_to_aggressor("BUY"),
            Some(TradeSide::Sell)
        ));
        assert!(matches!(
            maker_side_to_aggressor("SELL"),
            Some(TradeSide::Buy)
        ));
    }
}
