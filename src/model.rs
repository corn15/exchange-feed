use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price_ticks: i64,
    pub size: f64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
// Normalized trade side uses aggressor/taker semantics.
pub enum TradeSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_kind", rename_all = "snake_case")]
pub enum MarketEventKind {
    Snapshot {
        bids: Vec<PriceLevel>,
        asks: Vec<PriceLevel>,
    },
    Delta {
        bids: Vec<PriceLevel>,
        asks: Vec<PriceLevel>,
    },
    Trade {
        price_ticks: i64,
        size: f64,
        side: TradeSide,
    },
}

impl MarketEventKind {
    pub fn is_snapshot(&self) -> bool {
        matches!(self, Self::Snapshot { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketEvent {
    pub exchange: String,
    pub instrument: String,
    pub seq: Option<u64>,
    pub ts_recv_ms: i64,
    pub ts_exch_ms: Option<i64>,
    pub kind: MarketEventKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentMetadata {
    pub source: String,
    pub instrument: String,
    pub version: u64,
    pub ts_recv_ms: i64,
    pub kind: InstrumentMetadataKind,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstrumentMetadataKind {
    Spot(SpotMetadata),
    BinaryComplementary(BinaryComplementaryMetadata),
}

impl InstrumentMetadataKind {
    pub fn tick_size(&self) -> f64 {
        match self {
            Self::Spot(value) => value.tick_size,
            Self::BinaryComplementary(value) => value.tick_size,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpotMetadata {
    pub venue_symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub tick_size: f64,
    pub size_step: Option<f64>,
    pub min_size: Option<f64>,
    pub min_notional: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BinaryComplementaryMetadata {
    pub slug: String,
    pub condition_id: String,
    pub canonical_outcome: String,
    pub canonical_token_id: String,
    pub complement_token_id: String,
    pub tick_size: f64,
    pub min_order_size: f64,
    pub end_ts_ms: i64,
    pub market_model: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentReset {
    pub source: String,
    pub instrument: String,
    pub metadata_version: u64,
    pub reason: String,
    pub ts_recv_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum SourceEvent {
    MetadataUpsert(InstrumentMetadata),
    Market(MarketEvent),
    InstrumentReset(InstrumentReset),
}

impl SourceEvent {
    pub fn instrument(&self) -> &str {
        match self {
            Self::MetadataUpsert(value) => &value.instrument,
            Self::Market(value) => &value.instrument,
            Self::InstrumentReset(value) => &value.instrument,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeatureSnapshot {
    pub exchange: String,
    pub instrument: String,
    pub seq: u64,
    pub ts_recv_ms: i64,
    pub ts_exch_ms: Option<i64>,
    pub mid_price: Option<f64>,
    pub micro_price: Option<f64>,
    pub best_bid_price: Option<f64>,
    pub best_ask_price: Option<f64>,
    pub bid_vwap_price: Option<f64>,
    pub ask_vwap_price: Option<f64>,
    pub tick_intensity: Option<f64>,
    pub sample_entropy: Option<f64>,
    pub permutation_entropy: Option<f64>,
    pub contract_price_entropy: Option<f64>,
    pub hurst_exponent: Option<f64>,
    pub microprice_divergence: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TuiBookSnapshot {
    pub exchange: String,
    pub instrument: String,
    pub seq: u64,
    pub ts_recv_ms: i64,
    pub tick_size: f64,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
pub enum PersistedRecord {
    MetadataUpsert(InstrumentMetadata),
    InstrumentReset(InstrumentReset),
    MarketEvent(MarketEvent),
    FeatureSnapshot(FeatureSnapshot),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persisted_record_metadata_round_trip() {
        let original = PersistedRecord::MetadataUpsert(InstrumentMetadata {
            source: "binance".to_string(),
            instrument: "BTCUSDT".to_string(),
            version: 1,
            ts_recv_ms: 1_700_000_000_000,
            kind: InstrumentMetadataKind::Spot(SpotMetadata {
                venue_symbol: "BTCUSDT".to_string(),
                base_asset: "BTC".to_string(),
                quote_asset: "USDT".to_string(),
                tick_size: 0.01,
                size_step: Some(0.00001),
                min_size: Some(0.0001),
                min_notional: Some(5.0),
            }),
        });
        let line = serde_json::to_string(&original).expect("serialize metadata record");
        let decoded: PersistedRecord =
            serde_json::from_str(&line).expect("deserialize metadata record");

        match decoded {
            PersistedRecord::MetadataUpsert(value) => {
                assert_eq!(value.instrument, "BTCUSDT");
                assert_eq!(value.version, 1);
                assert_eq!(value.kind.tick_size(), 0.01);
            }
            _ => panic!("unexpected persisted record variant"),
        }
    }

    #[test]
    fn persisted_record_reset_round_trip() {
        let original = PersistedRecord::InstrumentReset(InstrumentReset {
            source: "polymarket".to_string(),
            instrument: "poly_btc_15m".to_string(),
            metadata_version: 9,
            reason: "rollover".to_string(),
            ts_recv_ms: 1_700_000_000_001,
        });
        let line = serde_json::to_string(&original).expect("serialize reset record");
        let decoded: PersistedRecord = serde_json::from_str(&line).expect("deserialize reset");

        match decoded {
            PersistedRecord::InstrumentReset(value) => {
                assert_eq!(value.instrument, "poly_btc_15m");
                assert_eq!(value.metadata_version, 9);
            }
            _ => panic!("unexpected persisted record variant"),
        }
    }
}
