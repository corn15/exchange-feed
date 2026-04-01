use anyhow::{Context, Result, anyhow, bail};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, warn};

use super::types::{WsBookEvent, WsLastTradePriceEvent, WsPriceChangeEvent, WsTickSizeChangeEvent};

const WS_BUFFER_CAPACITY: usize = 4_096;

#[derive(Debug)]
pub enum MarketChannelMessage {
    Book(WsBookEvent),
    PriceChange(WsPriceChangeEvent),
    LastTradePrice(WsLastTradePriceEvent),
    TickSizeChange(WsTickSizeChangeEvent),
    Other { event_type: String },
}

pub async fn connect_market_channel(
    ws_url: &str,
    asset_ids: &[String],
) -> Result<(mpsc::Receiver<String>, JoinHandle<()>)> {
    if asset_ids.is_empty() {
        bail!("polymarket asset subscription list is empty");
    }

    let (mut stream, _) = connect_async(ws_url)
        .await
        .with_context(|| format!("connect polymarket websocket failed: {ws_url}"))?;
    let payload = serde_json::to_string(&MarketSubscriptionRequest {
        asset_ids,
        request_type: "market",
    })
    .context("serialize polymarket subscription request failed")?;
    stream
        .send(Message::Text(payload.into()))
        .await
        .context("send polymarket subscription request failed")?;

    let (raw_tx, raw_rx) = mpsc::channel::<String>(WS_BUFFER_CAPACITY);
    let handle = tokio::spawn(async move {
        while let Some(message) = stream.next().await {
            match message {
                Ok(Message::Text(text)) => match raw_tx.try_send(text.to_string()) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        warn!(
                            capacity = WS_BUFFER_CAPACITY,
                            "polymarket websocket raw channel full, forcing reconnect"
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
                                "polymarket websocket raw channel full, forcing reconnect"
                            );
                            break;
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    },
                    Err(err) => {
                        warn!(error = %err, "failed to decode polymarket binary websocket frame")
                    }
                },
                Ok(Message::Ping(_)) | Ok(Message::Pong(_)) => {}
                Ok(Message::Close(frame)) => {
                    debug!(?frame, "polymarket websocket close frame received");
                    break;
                }
                Ok(Message::Frame(_)) => {}
                Err(err) => {
                    warn!(error = %err, "polymarket websocket read error");
                    break;
                }
            }
        }
    });

    Ok((raw_rx, handle))
}

pub fn decode_market_message(raw: &str) -> Result<Option<MarketChannelMessage>> {
    let value: serde_json::Value = serde_json::from_str(raw)
        .with_context(|| format!("failed to parse polymarket websocket payload: {raw}"))?;
    if value.as_object().is_some_and(|object| object.is_empty()) {
        return Ok(None);
    }
    let event_type = value
        .get("event_type")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if event_type.is_empty() {
        return Ok(None);
    }

    let message = match event_type {
        "book" => MarketChannelMessage::Book(
            serde_json::from_value(value).context("decode polymarket book event failed")?,
        ),
        "price_change" => MarketChannelMessage::PriceChange(
            serde_json::from_value(value).context("decode polymarket price_change failed")?,
        ),
        "last_trade_price" => MarketChannelMessage::LastTradePrice(
            serde_json::from_value(value).context("decode polymarket last_trade_price failed")?,
        ),
        "tick_size_change" => MarketChannelMessage::TickSizeChange(
            serde_json::from_value(value).context("decode polymarket tick_size_change failed")?,
        ),
        other => MarketChannelMessage::Other {
            event_type: other.to_string(),
        },
    };
    Ok(Some(message))
}

#[derive(Debug, Serialize)]
struct MarketSubscriptionRequest<'a> {
    #[serde(rename = "assets_ids")]
    asset_ids: &'a [String],
    #[serde(rename = "type")]
    request_type: &'a str,
}

#[allow(dead_code)]
fn websocket_closed() -> anyhow::Error {
    anyhow!("polymarket websocket channel closed")
}
