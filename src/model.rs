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
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstrumentSpecRecord {
    pub exchange: String,
    pub instrument: String,
    pub tick_size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "record_type", rename_all = "snake_case")]
pub enum PersistedRecord {
    InstrumentSpec(InstrumentSpecRecord),
    MarketEvent(MarketEvent),
    FeatureSnapshot(FeatureSnapshot),
}
