use std::fmt;

use anyhow::{Context, Result, anyhow, bail};
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize};

use crate::model::PriceLevel;

pub const POLYMARKET_TICK_SIZE: f64 = 0.0001;
pub const POLYMARKET_TICK_SIZE_RAW: &str = "0.0001";
pub const POLYMARKET_MARKET_MODEL: &str = "binary_complementary";

#[derive(Debug, Clone)]
pub struct ResolvedMarket {
    pub slug: String,
    pub condition_id: String,
    pub canonical_outcome: String,
    pub canonical_token_id: String,
    pub complement_token_id: String,
    pub min_order_size: f64,
    pub end_ts_ms: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GammaMarketResponse {
    pub slug: String,
    pub condition_id: String,
    #[serde(deserialize_with = "deserialize_vec_string_from_string_or_seq")]
    pub outcomes: Vec<String>,
    #[serde(deserialize_with = "deserialize_vec_string_from_string_or_seq")]
    pub clob_token_ids: Vec<String>,
    #[serde(deserialize_with = "deserialize_f64_from_any")]
    pub order_min_size: f64,
    #[serde(default)]
    pub end_date_iso: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RawBookLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BookSummary {
    pub asset_id: String,
    #[serde(deserialize_with = "deserialize_i64_from_any")]
    pub timestamp: i64,
    pub bids: Vec<RawBookLevel>,
    pub asks: Vec<RawBookLevel>,
    #[serde(deserialize_with = "deserialize_f64_from_any")]
    pub min_order_size: f64,
    pub tick_size: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WsBookEvent {
    pub asset_id: String,
    #[serde(deserialize_with = "deserialize_i64_from_any")]
    pub timestamp: i64,
    pub bids: Vec<RawBookLevel>,
    pub asks: Vec<RawBookLevel>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WsPriceChangeEvent {
    #[serde(deserialize_with = "deserialize_i64_from_any")]
    pub timestamp: i64,
    pub price_changes: Vec<WsPriceChange>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WsPriceChange {
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub side: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WsLastTradePriceEvent {
    pub asset_id: String,
    pub price: String,
    pub size: String,
    pub side: String,
    #[serde(deserialize_with = "deserialize_i64_from_any")]
    pub timestamp: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WsTickSizeChangeEvent {
    pub asset_id: String,
    pub old_tick_size: String,
    pub new_tick_size: String,
    #[serde(deserialize_with = "deserialize_i64_from_any")]
    pub timestamp: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BookSide {
    Bid,
    Ask,
}

impl BookSide {
    pub fn from_ws_side(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "BUY" => Ok(Self::Bid),
            "SELL" => Ok(Self::Ask),
            other => bail!("unsupported polymarket side: {other}"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TickConverter {
    tick_size: f64,
    tick_fraction: Fraction,
}

impl TickConverter {
    pub fn polymarket() -> Result<Self> {
        Self::from_tick_size_str(POLYMARKET_TICK_SIZE_RAW)
    }

    pub fn from_tick_size_str(raw: &str) -> Result<Self> {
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

    pub fn price_to_ticks(&self, price: &str) -> Result<i64> {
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

    pub fn parse_level(&self, price: &str, size: &str) -> Result<PriceLevel> {
        let price_ticks = self.price_to_ticks(price)?;
        let size = size
            .parse::<f64>()
            .with_context(|| format!("invalid level size: {size}"))?;
        Ok(PriceLevel { price_ticks, size })
    }

    pub fn parse_levels<'a, I>(&self, raw_levels: I) -> Result<Vec<PriceLevel>>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        let mut levels = Vec::new();
        for (price, size) in raw_levels {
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
        let mut parts = unsigned.split('.');
        let whole = parts.next().unwrap_or_default();
        let frac = parts.next();
        if parts.next().is_some() {
            bail!("invalid decimal with multiple dots: {input}");
        }
        if whole.is_empty() && frac.is_none() {
            bail!("invalid decimal: {input}");
        }

        let mut digits = String::new();
        if !whole.is_empty() {
            digits.push_str(whole);
        }
        let fractional_digits = frac.unwrap_or_default();
        if !fractional_digits.is_empty() {
            digits.push_str(fractional_digits);
        }
        if digits.is_empty() {
            bail!("invalid decimal digits: {input}");
        }
        if !digits.chars().all(|value| value.is_ascii_digit()) {
            bail!("invalid decimal digits: {input}");
        }
        let mut numerator = digits
            .parse::<i128>()
            .with_context(|| format!("decimal numerator out of range: {input}"))?;
        if negative {
            numerator = -numerator;
        }
        let denominator = 10_i128
            .checked_pow(u32::try_from(fractional_digits.len()).unwrap_or(u32::MAX))
            .ok_or_else(|| anyhow!("decimal denominator overflow: {input}"))?;
        let gcd = gcd_i128(numerator.abs(), denominator);
        Ok(Self {
            numerator: numerator / gcd,
            denominator: denominator / gcd,
        })
    }
}

fn gcd_i128(mut a: i128, mut b: i128) -> i128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a.max(1)
}

fn deserialize_vec_string_from_string_or_seq<'de, D>(
    deserializer: D,
) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::String(raw) => serde_json::from_str::<Vec<String>>(&raw)
            .map_err(|err| de::Error::custom(format!("invalid JSON array string: {err}"))),
        serde_json::Value::Array(values) => values
            .into_iter()
            .map(|value| match value {
                serde_json::Value::String(inner) => Ok(inner),
                other => Err(de::Error::custom(format!(
                    "expected string array element, got {other}"
                ))),
            })
            .collect(),
        other => Err(de::Error::custom(format!(
            "expected stringified JSON array or array, got {other}"
        ))),
    }
}

fn deserialize_f64_from_any<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::String(raw) => raw
            .parse::<f64>()
            .map_err(|err| de::Error::custom(format!("invalid f64 string {raw}: {err}"))),
        serde_json::Value::Number(number) => number
            .as_f64()
            .ok_or_else(|| de::Error::custom(format!("invalid f64 number {number}"))),
        other => Err(de::Error::custom(format!(
            "expected number or string, got {other}"
        ))),
    }
}

fn deserialize_i64_from_any<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    match value {
        serde_json::Value::String(raw) => raw
            .parse::<i64>()
            .map_err(|err| de::Error::custom(format!("invalid i64 string {raw}: {err}"))),
        serde_json::Value::Number(number) => number
            .as_i64()
            .ok_or_else(|| de::Error::custom(format!("invalid i64 number {number}"))),
        other => Err(de::Error::custom(format!(
            "expected integer or string, got {other}"
        ))),
    }
}

impl fmt::Display for BookSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bid => f.write_str("bid"),
            Self::Ask => f.write_str("ask"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn polymarket_tick_converter_uses_fixed_tick_size() {
        let converter = TickConverter::polymarket().expect("build converter");
        assert_eq!(converter.price_to_ticks("0.4567").expect("ticks"), 4567);
        assert_eq!(converter.price_to_ticks("1").expect("ticks"), 10000);
    }

    #[test]
    fn gamma_market_arrays_decode_from_json_string() {
        let raw = r#"{
            "slug": "bitboy-convicted",
            "conditionId": "0xabc",
            "outcomes": "[\"Yes\", \"No\"]",
            "clobTokenIds": "[\"1\", \"2\"]",
            "orderMinSize": 5,
            "endDateIso": "2026-03-31"
        }"#;
        let market: GammaMarketResponse =
            serde_json::from_str(raw).expect("decode gamma market response");
        assert_eq!(market.outcomes, ["Yes", "No"]);
        assert_eq!(market.clob_token_ids, ["1", "2"]);
        assert_eq!(market.order_min_size, 5.0);
    }
}
