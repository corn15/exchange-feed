use std::collections::{HashMap, VecDeque};

use crate::model::FeatureSnapshot;
use crate::order_book::L2OrderBook;

#[derive(Debug, Clone)]
pub struct FeatureConfig {
    pub micro_vwap_levels: usize,
    pub tick_trade_k: usize,
    pub contract_entropy_depth: usize,
    pub mid_buffer_len: usize,
    pub heavy_max_samples: usize,
    pub tick_size: f64,
}

#[derive(Debug, Clone, Default)]
struct HeavyFeatures {
    sample_entropy: Option<f64>,
    permutation_entropy: Option<f64>,
    contract_price_entropy: Option<f64>,
    hurst_exponent: Option<f64>,
}

#[derive(Debug)]
pub struct FeatureComputer {
    cfg: FeatureConfig,
    exchange: String,
    instrument: String,
    mid_prices: VecDeque<f64>,
    trade_timestamps_ms: VecDeque<i64>,
    latest_ts_recv_ms: i64,
    latest_ts_exch_ms: Option<i64>,
    mid_price: Option<f64>,
    micro_price: Option<f64>,
    best_bid_price: Option<f64>,
    best_ask_price: Option<f64>,
    bid_vwap_price: Option<f64>,
    ask_vwap_price: Option<f64>,
    microprice_divergence: Option<f64>,
    heavy: HeavyFeatures,
}

impl FeatureComputer {
    pub fn new(cfg: FeatureConfig, exchange: String, instrument: String) -> Self {
        Self {
            cfg,
            exchange,
            instrument,
            mid_prices: VecDeque::new(),
            trade_timestamps_ms: VecDeque::new(),
            latest_ts_recv_ms: 0,
            latest_ts_exch_ms: None,
            mid_price: None,
            micro_price: None,
            best_bid_price: None,
            best_ask_price: None,
            bid_vwap_price: None,
            ask_vwap_price: None,
            microprice_divergence: None,
            heavy: HeavyFeatures::default(),
        }
    }

    pub fn on_book_update(&mut self, book: &L2OrderBook, ts_recv_ms: i64, ts_exch_ms: Option<i64>) {
        self.latest_ts_recv_ms = ts_recv_ms;
        self.latest_ts_exch_ms = merge_latest_ts(self.latest_ts_exch_ms, ts_exch_ms);

        let (best_bid, best_ask) = book.best_bid_ask();
        let mid_ticks = match (best_bid.as_ref(), best_ask.as_ref()) {
            (Some(bid), Some(ask)) => {
                Some(((bid.price_ticks as f64) + (ask.price_ticks as f64)) / 2.0)
            }
            _ => None,
        };
        self.mid_price = mid_ticks.map(|ticks| ticks * self.cfg.tick_size);
        self.best_bid_price = best_bid.map(|level| (level.price_ticks as f64) * self.cfg.tick_size);
        self.best_ask_price = best_ask.map(|level| (level.price_ticks as f64) * self.cfg.tick_size);

        let bid = book.bid_vwap_ticks_and_size(self.cfg.micro_vwap_levels);
        let ask = book.ask_vwap_ticks_and_size(self.cfg.micro_vwap_levels);
        self.bid_vwap_price = bid.map(|(ticks, _size)| ticks * self.cfg.tick_size);
        self.ask_vwap_price = ask.map(|(ticks, _size)| ticks * self.cfg.tick_size);
        let micro_ticks = match (bid, ask) {
            (Some((bid_vwap_ticks, bid_size)), Some((ask_vwap_ticks, ask_size)))
                if (ask_size + bid_size) > 0.0 =>
            {
                Some(
                    (bid_vwap_ticks * ask_size + ask_vwap_ticks * bid_size) / (ask_size + bid_size),
                )
            }
            _ => None,
        };
        self.micro_price = micro_ticks.map(|ticks| ticks * self.cfg.tick_size);

        self.microprice_divergence = match (self.micro_price, self.mid_price) {
            (Some(micro), Some(mid)) => Some(micro - mid),
            _ => None,
        };

        if let Some(mid) = self.mid_price {
            self.push_mid(mid);
        }
    }

    pub fn on_trade(&mut self, ts_recv_ms: i64, ts_exch_ms: Option<i64>) {
        self.latest_ts_recv_ms = ts_recv_ms;
        self.latest_ts_exch_ms = merge_latest_ts(self.latest_ts_exch_ms, ts_exch_ms);
        let ts = ts_exch_ms.unwrap_or(ts_recv_ms);
        self.trade_timestamps_ms.push_back(ts);
        while self.trade_timestamps_ms.len() > self.cfg.tick_trade_k {
            let _ = self.trade_timestamps_ms.pop_front();
        }
    }

    pub fn recompute_heavy_features(&mut self, book: &L2OrderBook) {
        let series = self.mid_series();
        self.heavy.sample_entropy = sample_entropy(&series, 2, 0.2, self.cfg.heavy_max_samples);
        self.heavy.permutation_entropy = permutation_entropy(&series, 3, 5);
        self.heavy.hurst_exponent = hurst_exponent(&series, self.cfg.heavy_max_samples);
        self.heavy.contract_price_entropy =
            contract_price_entropy(book, self.cfg.contract_entropy_depth);
    }

    pub fn snapshot(&self, seq: u64) -> FeatureSnapshot {
        FeatureSnapshot {
            exchange: self.exchange.clone(),
            instrument: self.instrument.clone(),
            seq,
            ts_recv_ms: self.latest_ts_recv_ms,
            ts_exch_ms: self.latest_ts_exch_ms,
            mid_price: self.mid_price,
            micro_price: self.micro_price,
            best_bid_price: self.best_bid_price,
            best_ask_price: self.best_ask_price,
            bid_vwap_price: self.bid_vwap_price,
            ask_vwap_price: self.ask_vwap_price,
            tick_intensity: self.tick_intensity(),
            sample_entropy: self.heavy.sample_entropy,
            permutation_entropy: self.heavy.permutation_entropy,
            contract_price_entropy: self.heavy.contract_price_entropy,
            hurst_exponent: self.heavy.hurst_exponent,
            microprice_divergence: self.microprice_divergence,
        }
    }

    fn push_mid(&mut self, mid: f64) {
        self.mid_prices.push_back(mid);
        while self.mid_prices.len() > self.cfg.mid_buffer_len {
            let _ = self.mid_prices.pop_front();
        }
    }

    fn mid_series(&self) -> Vec<f64> {
        self.mid_prices.iter().copied().collect()
    }

    fn tick_intensity(&self) -> Option<f64> {
        if self.trade_timestamps_ms.len() < 2 {
            return None;
        }
        let start = *self.trade_timestamps_ms.front()?;
        let end = *self.trade_timestamps_ms.back()?;
        let duration_ms = end - start;
        if duration_ms <= 0 {
            return None;
        }
        Some(self.trade_timestamps_ms.len() as f64 / (duration_ms as f64 / 1_000.0))
    }
}

fn merge_latest_ts(current: Option<i64>, incoming: Option<i64>) -> Option<i64> {
    match (current, incoming) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (None, Some(value)) | (Some(value), None) => Some(value),
        (None, None) => None,
    }
}

fn contract_price_entropy(book: &L2OrderBook, depth_per_side: usize) -> Option<f64> {
    let volumes = book.contract_volume_distribution(depth_per_side);
    if volumes.is_empty() {
        return None;
    }
    let total: f64 = volumes.iter().sum();
    if total <= 0.0 {
        return None;
    }
    let mut entropy = 0.0_f64;
    for volume in volumes {
        let p = volume / total;
        if p > 0.0 {
            entropy -= p * p.ln();
        }
    }
    Some(entropy)
}

fn sample_entropy(series: &[f64], m: usize, r_factor: f64, max_samples: usize) -> Option<f64> {
    if series.len() <= m + 1 {
        return None;
    }
    let sample = tail_subsample(series, max_samples);
    if sample.len() <= m + 1 {
        return None;
    }
    let stdev = std_dev(sample)?;
    if stdev == 0.0 {
        return Some(0.0);
    }
    let r = r_factor * stdev;

    let mut count_m = 0_usize;
    let mut count_m1 = 0_usize;
    let upper = sample.len().saturating_sub(m);
    for i in 0..upper {
        for j in (i + 1)..upper {
            if max_abs_diff(sample, i, j, m) <= r {
                count_m += 1;
                if max_abs_diff(sample, i, j, m + 1) <= r {
                    count_m1 += 1;
                }
            }
        }
    }
    if count_m == 0 || count_m1 == 0 {
        return None;
    }
    Some(-((count_m1 as f64) / (count_m as f64)).ln())
}

fn permutation_entropy(series: &[f64], order: usize, delay: usize) -> Option<f64> {
    if order < 2 || delay == 0 {
        return None;
    }
    let needed = (order - 1).saturating_mul(delay) + 1;
    if series.len() < needed {
        return None;
    }

    let mut counts: HashMap<Vec<usize>, usize> = HashMap::new();
    let mut total = 0_usize;
    for start in 0..=(series.len() - needed) {
        let mut window: Vec<(usize, f64)> = (0..order)
            .map(|offset| (offset, series[start + offset * delay]))
            .collect();
        window.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        let pattern: Vec<usize> = window.into_iter().map(|(idx, _)| idx).collect();
        *counts.entry(pattern).or_insert(0) += 1;
        total += 1;
    }
    if total == 0 {
        return None;
    }

    let mut entropy = 0.0_f64;
    for count in counts.values() {
        let p = *count as f64 / total as f64;
        if p > 0.0 {
            entropy -= p * p.ln();
        }
    }
    let max_entropy = (factorial(order) as f64).ln();
    if max_entropy > 0.0 {
        Some(entropy / max_entropy)
    } else {
        Some(0.0)
    }
}

fn hurst_exponent(series: &[f64], max_samples: usize) -> Option<f64> {
    if series.len() < 64 {
        return None;
    }
    let sample = tail_subsample(series, max_samples.saturating_mul(2));
    if sample.len() < 64 {
        return None;
    }

    let mut points: Vec<(f64, f64)> = Vec::new();
    for chunk_size in [8_usize, 16, 32, 64] {
        if chunk_size >= sample.len() {
            continue;
        }
        let mut rs_values = Vec::new();
        for chunk in sample.chunks(chunk_size) {
            if chunk.len() < chunk_size {
                continue;
            }
            let mu = mean(chunk)?;
            let sigma = std_dev(chunk)?;
            if sigma == 0.0 {
                continue;
            }
            let mut cumulative = 0.0_f64;
            let mut min_c = 0.0_f64;
            let mut max_c = 0.0_f64;
            for value in chunk {
                cumulative += *value - mu;
                min_c = min_c.min(cumulative);
                max_c = max_c.max(cumulative);
            }
            let r = max_c - min_c;
            if r > 0.0 {
                rs_values.push(r / sigma);
            }
        }
        if rs_values.is_empty() {
            continue;
        }
        let rs_avg = rs_values.iter().sum::<f64>() / rs_values.len() as f64;
        if rs_avg > 0.0 {
            points.push(((chunk_size as f64).ln(), rs_avg.ln()));
        }
    }
    linear_regression_slope(&points)
}

fn mean(data: &[f64]) -> Option<f64> {
    if data.is_empty() {
        return None;
    }
    Some(data.iter().sum::<f64>() / data.len() as f64)
}

fn std_dev(data: &[f64]) -> Option<f64> {
    let mu = mean(data)?;
    let variance = data.iter().map(|v| (v - mu) * (v - mu)).sum::<f64>() / data.len() as f64;
    Some(variance.sqrt())
}

fn max_abs_diff(data: &[f64], i: usize, j: usize, length: usize) -> f64 {
    let mut max_d = 0.0_f64;
    for k in 0..length {
        let d = (data[i + k] - data[j + k]).abs();
        if d > max_d {
            max_d = d;
        }
    }
    max_d
}

fn factorial(n: usize) -> usize {
    (1..=n).product::<usize>().max(1)
}

fn tail_subsample(series: &[f64], max_samples: usize) -> &[f64] {
    if series.len() <= max_samples {
        return series;
    }
    &series[series.len() - max_samples..]
}

fn linear_regression_slope(points: &[(f64, f64)]) -> Option<f64> {
    if points.len() < 2 {
        return None;
    }
    let n = points.len() as f64;
    let sum_x: f64 = points.iter().map(|(x, _)| *x).sum();
    let sum_y: f64 = points.iter().map(|(_, y)| *y).sum();
    let sum_xy: f64 = points.iter().map(|(x, y)| *x * *y).sum();
    let sum_x2: f64 = points.iter().map(|(x, _)| *x * *x).sum();
    let denom = n * sum_x2 - sum_x * sum_x;
    if denom == 0.0 {
        return None;
    }
    Some((n * sum_xy - sum_x * sum_y) / denom)
}
