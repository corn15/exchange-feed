use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Result, bail};
use clap::{Parser, ValueEnum};

#[derive(Debug, Clone, Parser)]
#[command(
    name = "exchange-feed",
    version,
    about = "L2 order book and feature engine"
)]
pub struct Cli {
    #[arg(long, default_value = "binance")]
    pub exchange: String,
    #[arg(long, value_delimiter = ',', default_value = "BTCUSDT")]
    pub symbols: Vec<String>,
    #[arg(long, value_enum, default_value_t = SourceKind::Mock)]
    pub source: SourceKind,
    #[arg(long, default_value = "https://api.binance.com")]
    pub binance_rest_base_url: String,
    #[arg(long, default_value = "wss://stream.binance.com:9443")]
    pub binance_ws_base_url: String,
    #[arg(long, default_value_t = 1000)]
    pub binance_snapshot_limit: u16,
    #[arg(long, default_value = "https://api.coinbase.com")]
    pub coinbase_rest_base_url: String,
    #[arg(long, default_value = "wss://advanced-trade-ws.coinbase.com")]
    pub coinbase_ws_base_url: String,
    #[arg(long, default_value_t = 10)]
    pub micro_vwap_levels: usize,
    #[arg(long, default_value_t = 500)]
    pub tick_trade_k: usize,
    #[arg(long, default_value_t = 200)]
    pub contract_entropy_depth: usize,
    #[arg(long, default_value_t = 10.0)]
    pub heavy_feature_hz: f64,
    #[arg(long, default_value_t = 10.0)]
    pub publish_hz: f64,
    #[arg(long, default_value_t = 2048)]
    pub mid_buffer_len: usize,
    #[arg(long, default_value_t = 150)]
    pub heavy_max_samples: usize,
    #[arg(long, default_value_t = 16384)]
    pub event_channel_capacity: usize,
    #[arg(long, default_value_t = 4096)]
    pub per_symbol_channel_capacity: usize,
    #[arg(long, default_value_t = 4096)]
    pub feature_broadcast_capacity: usize,
    #[arg(long, default_value_t = 2048)]
    pub tui_broadcast_capacity: usize,
    #[arg(long, default_value_t = 32768)]
    pub storage_channel_capacity: usize,
    #[arg(long)]
    pub enable_remote: bool,
    #[arg(long, default_value = "0.0.0.0:50051")]
    pub grpc_bind: SocketAddr,
    #[arg(long)]
    pub enable_tui: bool,
    #[arg(long, default_value_t = 20)]
    pub tui_depth_levels: usize,
    #[arg(long)]
    pub store_path: Option<PathBuf>,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, ValueEnum)]
pub enum SourceKind {
    Mock,
    BinanceSpot,
    CoinbaseSpot,
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub exchange: String,
    pub symbols: Vec<String>,
    pub source: SourceKind,
    pub binance_rest_base_url: String,
    pub binance_ws_base_url: String,
    pub binance_snapshot_limit: u16,
    pub coinbase_rest_base_url: String,
    pub coinbase_ws_base_url: String,
    pub micro_vwap_levels: usize,
    pub tick_trade_k: usize,
    pub contract_entropy_depth: usize,
    pub heavy_feature_hz: f64,
    pub publish_hz: f64,
    pub mid_buffer_len: usize,
    pub heavy_max_samples: usize,
    pub event_channel_capacity: usize,
    pub per_symbol_channel_capacity: usize,
    pub feature_broadcast_capacity: usize,
    pub tui_broadcast_capacity: usize,
    pub storage_channel_capacity: usize,
    pub enable_remote: bool,
    pub grpc_bind: SocketAddr,
    pub enable_tui: bool,
    pub tui_depth_levels: usize,
    pub store_path: Option<PathBuf>,
}

impl TryFrom<Cli> for RuntimeConfig {
    type Error = anyhow::Error;

    fn try_from(value: Cli) -> Result<Self> {
        if value.symbols.is_empty() {
            bail!("--symbols must not be empty");
        }
        if value.micro_vwap_levels == 0 {
            bail!("--micro-vwap-levels must be > 0");
        }
        if value.tick_trade_k < 2 {
            bail!("--tick-trade-k must be >= 2");
        }
        if value.contract_entropy_depth == 0 {
            bail!("--contract-entropy-depth must be > 0");
        }
        if value.heavy_feature_hz <= 0.0 {
            bail!("--heavy-feature-hz must be > 0");
        }
        if value.publish_hz <= 0.0 {
            bail!("--publish-hz must be > 0");
        }
        if value.mid_buffer_len < 32 {
            bail!("--mid-buffer-len must be >= 32");
        }
        if value.binance_snapshot_limit == 0 || value.binance_snapshot_limit > 5000 {
            bail!("--binance-snapshot-limit must be in [1, 5000]");
        }
        if value.tui_depth_levels == 0 {
            bail!("--tui-depth-levels must be > 0");
        }

        Ok(Self {
            exchange: value.exchange,
            symbols: value
                .symbols
                .into_iter()
                .map(|s| s.trim().to_ascii_uppercase())
                .collect(),
            source: value.source,
            binance_rest_base_url: value.binance_rest_base_url,
            binance_ws_base_url: value.binance_ws_base_url,
            binance_snapshot_limit: value.binance_snapshot_limit,
            coinbase_rest_base_url: value.coinbase_rest_base_url,
            coinbase_ws_base_url: value.coinbase_ws_base_url,
            micro_vwap_levels: value.micro_vwap_levels,
            tick_trade_k: value.tick_trade_k,
            contract_entropy_depth: value.contract_entropy_depth,
            heavy_feature_hz: value.heavy_feature_hz,
            publish_hz: value.publish_hz,
            mid_buffer_len: value.mid_buffer_len,
            heavy_max_samples: value.heavy_max_samples,
            event_channel_capacity: value.event_channel_capacity,
            per_symbol_channel_capacity: value.per_symbol_channel_capacity,
            feature_broadcast_capacity: value.feature_broadcast_capacity,
            tui_broadcast_capacity: value.tui_broadcast_capacity,
            storage_channel_capacity: value.storage_channel_capacity,
            enable_remote: value.enable_remote,
            grpc_bind: value.grpc_bind,
            enable_tui: value.enable_tui,
            tui_depth_levels: value.tui_depth_levels,
            store_path: value.store_path,
        })
    }
}
