use std::collections::BTreeMap;

use crate::model::PriceLevel;

#[derive(Debug, Default)]
pub struct L2OrderBook {
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
}

impl L2OrderBook {
    pub fn apply_snapshot(&mut self, bids: &[PriceLevel], asks: &[PriceLevel]) {
        self.bids.clear();
        self.asks.clear();
        Self::apply_updates(&mut self.bids, bids);
        Self::apply_updates(&mut self.asks, asks);
    }

    pub fn apply_delta(&mut self, bids: &[PriceLevel], asks: &[PriceLevel]) {
        Self::apply_updates(&mut self.bids, bids);
        Self::apply_updates(&mut self.asks, asks);
    }

    pub fn best_bid_ask(&self) -> (Option<PriceLevel>, Option<PriceLevel>) {
        let bid = self
            .bids
            .iter()
            .next_back()
            .map(|(price, size)| PriceLevel {
                price_ticks: *price,
                size: *size,
            });
        let ask = self.asks.iter().next().map(|(price, size)| PriceLevel {
            price_ticks: *price,
            size: *size,
        });
        (bid, ask)
    }

    pub fn bid_vwap_ticks_and_size(&self, levels: usize) -> Option<(f64, f64)> {
        self.side_vwap_ticks_and_size(levels, Side::Bid)
    }

    pub fn ask_vwap_ticks_and_size(&self, levels: usize) -> Option<(f64, f64)> {
        self.side_vwap_ticks_and_size(levels, Side::Ask)
    }

    pub fn contract_volume_distribution(&self, depth_per_side: usize) -> Vec<f64> {
        let mut volumes = Vec::with_capacity(depth_per_side.saturating_mul(2));
        volumes.extend(
            self.bids
                .iter()
                .rev()
                .take(depth_per_side)
                .map(|(_, size)| *size),
        );
        volumes.extend(self.asks.iter().take(depth_per_side).map(|(_, size)| *size));
        volumes
    }

    pub fn top_levels(&self, depth_per_side: usize) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(depth_per_side)
            .map(|(price_ticks, size)| PriceLevel {
                price_ticks: *price_ticks,
                size: *size,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(depth_per_side)
            .map(|(price_ticks, size)| PriceLevel {
                price_ticks: *price_ticks,
                size: *size,
            })
            .collect();
        (bids, asks)
    }

    fn apply_updates(side: &mut BTreeMap<i64, f64>, levels: &[PriceLevel]) {
        for level in levels {
            if level.size <= 0.0 {
                side.remove(&level.price_ticks);
            } else {
                side.insert(level.price_ticks, level.size);
            }
        }
    }

    fn side_vwap_ticks_and_size(&self, levels: usize, side: Side) -> Option<(f64, f64)> {
        if levels == 0 {
            return None;
        }
        let iter: Box<dyn Iterator<Item = (&i64, &f64)> + '_> = match side {
            Side::Bid => Box::new(self.bids.iter().rev()),
            Side::Ask => Box::new(self.asks.iter()),
        };

        let mut weighted_sum = 0.0_f64;
        let mut size_sum = 0.0_f64;
        for (price_ticks, size) in iter.take(levels) {
            if *size <= 0.0 {
                continue;
            }
            size_sum += *size;
            weighted_sum += *price_ticks as f64 * *size;
        }
        if size_sum <= 0.0 {
            return None;
        }
        Some((weighted_sum / size_sum, size_sum))
    }
}

#[derive(Debug, Clone, Copy)]
enum Side {
    Bid,
    Ask,
}
