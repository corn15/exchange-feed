use std::collections::HashSet;
use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::cli::Cli;

const DEFAULT_BINANCE_REST_BASE_URL: &str = "https://api.binance.com";
const DEFAULT_BINANCE_WS_BASE_URL: &str = "wss://stream.binance.com:9443";
const DEFAULT_COINBASE_REST_BASE_URL: &str = "https://api.coinbase.com";
const DEFAULT_COINBASE_WS_BASE_URL: &str = "wss://advanced-trade-ws.coinbase.com";
const DEFAULT_GRPC_BIND: &str = "0.0.0.0:50051";
const DEFAULT_POLY_GAMMA_BASE_URL: &str = "https://gamma-api.polymarket.com";
const DEFAULT_POLY_CLOB_BASE_URL: &str = "https://clob.polymarket.com";
const DEFAULT_POLY_WS_URL: &str = "wss://clob.polymarket.com/ws/market";

#[derive(Debug, Copy, Clone, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    Mock,
    #[serde(alias = "binance-spot")]
    BinanceSpot,
    #[serde(alias = "coinbase-spot")]
    CoinbaseSpot,
    Polymarket,
}

impl SourceKind {
    pub fn exchange_name(&self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::BinanceSpot => "binance",
            Self::CoinbaseSpot => "coinbase",
            Self::Polymarket => "polymarket",
        }
    }
}

impl fmt::Display for SourceKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::Mock => "mock",
            Self::BinanceSpot => "binance_spot",
            Self::CoinbaseSpot => "coinbase_spot",
            Self::Polymarket => "polymarket",
        };
        f.write_str(value)
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub source: ActiveSourceConfig,
    pub feature: FeatureRuntimeConfig,
    pub runtime: RuntimeBuffersConfig,
    pub remote: RemoteRuntimeConfig,
    pub tui: TuiRuntimeConfig,
    pub storage: StorageRuntimeConfig,
}

#[derive(Debug, Clone)]
pub enum ActiveSourceConfig {
    Mock {
        symbols: Vec<String>,
    },
    BinanceSpot {
        symbols: Vec<String>,
        rest_base_url: String,
        ws_base_url: String,
        snapshot_limit: u16,
    },
    CoinbaseSpot {
        symbols: Vec<String>,
        rest_base_url: String,
        ws_base_url: String,
    },
    Polymarket {
        symbols: Vec<String>,
        config: PolymarketSourceConfig,
    },
}

impl ActiveSourceConfig {
    pub fn kind(&self) -> SourceKind {
        match self {
            Self::Mock { .. } => SourceKind::Mock,
            Self::BinanceSpot { .. } => SourceKind::BinanceSpot,
            Self::CoinbaseSpot { .. } => SourceKind::CoinbaseSpot,
            Self::Polymarket { .. } => SourceKind::Polymarket,
        }
    }

    pub fn exchange_name(&self) -> &'static str {
        self.kind().exchange_name()
    }

    pub fn symbols(&self) -> &[String] {
        match self {
            Self::Mock { symbols }
            | Self::BinanceSpot { symbols, .. }
            | Self::CoinbaseSpot { symbols, .. }
            | Self::Polymarket { symbols, .. } => symbols,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FeatureRuntimeConfig {
    pub micro_vwap_levels: usize,
    pub tick_trade_k: usize,
    pub contract_entropy_depth: usize,
    pub heavy_feature_hz: f64,
    pub publish_hz: f64,
    pub mid_buffer_len: usize,
    pub heavy_max_samples: usize,
}

#[derive(Debug, Clone)]
pub struct RuntimeBuffersConfig {
    pub event_channel_capacity: usize,
    pub per_symbol_channel_capacity: usize,
    pub feature_broadcast_capacity: usize,
}

#[derive(Debug, Clone)]
pub struct RemoteRuntimeConfig {
    pub enabled: bool,
    pub grpc_bind: SocketAddr,
}

#[derive(Debug, Clone)]
pub struct TuiRuntimeConfig {
    pub enabled: bool,
    pub depth_levels: usize,
    pub broadcast_capacity: usize,
}

#[derive(Debug, Clone)]
pub struct StorageRuntimeConfig {
    pub path: Option<PathBuf>,
    pub channel_capacity: usize,
}

impl RuntimeConfig {
    pub fn from_cli(cli: &Cli) -> Result<Self> {
        let file = load_file_config(&cli.config)?;
        let mut runtime = Self::try_from(file)?;
        runtime.apply_cli_overrides(cli);
        runtime.validate()?;
        Ok(runtime)
    }

    pub fn exchange(&self) -> &'static str {
        self.source.exchange_name()
    }

    pub fn symbols(&self) -> &[String] {
        self.source.symbols()
    }

    fn apply_cli_overrides(&mut self, cli: &Cli) {
        if let Some(value) = cli.remote {
            self.remote.enabled = value;
        }
        if let Some(value) = cli.grpc_bind {
            self.remote.grpc_bind = value;
        }
        if let Some(value) = cli.tui {
            self.tui.enabled = value;
        }
        if let Some(value) = &cli.store_path {
            self.storage.path = Some(value.clone());
        }
    }

    fn validate(&self) -> Result<()> {
        if self.symbols().is_empty() {
            bail!("source symbols must not be empty");
        }
        ensure_unique_non_empty_symbols(self.symbols())?;

        if self.feature.micro_vwap_levels == 0 {
            bail!("feature.micro_vwap_levels must be > 0");
        }
        if self.feature.tick_trade_k < 2 {
            bail!("feature.tick_trade_k must be >= 2");
        }
        if self.feature.contract_entropy_depth == 0 {
            bail!("feature.contract_entropy_depth must be > 0");
        }
        if self.feature.heavy_feature_hz <= 0.0 {
            bail!("feature.heavy_feature_hz must be > 0");
        }
        if self.feature.publish_hz <= 0.0 {
            bail!("feature.publish_hz must be > 0");
        }
        if self.feature.mid_buffer_len < 32 {
            bail!("feature.mid_buffer_len must be >= 32");
        }
        if self.tui.enabled {
            if self.tui.depth_levels == 0 {
                bail!("tui.depth_levels must be > 0 when tui.enabled=true");
            }
            if self.tui.broadcast_capacity == 0 {
                bail!("tui.broadcast_capacity must be > 0 when tui.enabled=true");
            }
        }

        match &self.source {
            ActiveSourceConfig::BinanceSpot { snapshot_limit, .. } => {
                if *snapshot_limit == 0 || *snapshot_limit > 5000 {
                    bail!("source.binance_spot.snapshot_limit must be in [1, 5000]");
                }
            }
            ActiveSourceConfig::Polymarket { config, .. } => {
                validate_polymarket_config(config)?;
            }
            ActiveSourceConfig::Mock { .. } | ActiveSourceConfig::CoinbaseSpot { .. } => {}
        }

        Ok(())
    }
}

impl TryFrom<FileConfig> for RuntimeConfig {
    type Error = anyhow::Error;

    fn try_from(value: FileConfig) -> Result<Self> {
        let source = build_active_source_config(&value.source)?;

        let grpc_bind = value
            .remote
            .grpc_bind
            .unwrap_or_else(default_grpc_bind_address);

        let config = Self {
            source,
            feature: FeatureRuntimeConfig {
                micro_vwap_levels: value.feature.micro_vwap_levels,
                tick_trade_k: value.feature.tick_trade_k,
                contract_entropy_depth: value.feature.contract_entropy_depth,
                heavy_feature_hz: value.feature.heavy_feature_hz,
                publish_hz: value.feature.publish_hz,
                mid_buffer_len: value.feature.mid_buffer_len,
                heavy_max_samples: value.feature.heavy_max_samples,
            },
            runtime: RuntimeBuffersConfig {
                event_channel_capacity: value.runtime.event_channel_capacity,
                per_symbol_channel_capacity: value.runtime.per_symbol_channel_capacity,
                feature_broadcast_capacity: value.runtime.feature_broadcast_capacity,
            },
            remote: RemoteRuntimeConfig {
                enabled: value.remote.enabled,
                grpc_bind,
            },
            tui: TuiRuntimeConfig {
                enabled: value.tui.enabled,
                depth_levels: value.tui.depth_levels,
                broadcast_capacity: value.tui.broadcast_capacity,
            },
            storage: StorageRuntimeConfig {
                path: value.storage.path,
                channel_capacity: value.runtime.storage_channel_capacity,
            },
        };
        config.validate()?;
        Ok(config)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    source: SourceFileConfig,
    #[serde(default)]
    feature: FeatureFileConfig,
    #[serde(default)]
    runtime: RuntimeFileConfig,
    #[serde(default)]
    remote: RemoteFileConfig,
    #[serde(default)]
    tui: TuiFileConfig,
    #[serde(default)]
    storage: StorageFileConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceFileConfig {
    kind: SourceKind,
    #[serde(default)]
    mock: Option<MockSourceConfig>,
    #[serde(default, alias = "binance-spot")]
    binance_spot: Option<BinanceSpotSourceConfig>,
    #[serde(default, alias = "coinbase-spot")]
    coinbase_spot: Option<CoinbaseSpotSourceConfig>,
    #[serde(default)]
    polymarket: Option<PolymarketSourceConfig>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct MockSourceConfig {
    #[serde(default)]
    symbols: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BinanceSpotSourceConfig {
    #[serde(default)]
    symbols: Vec<String>,
    #[serde(default = "default_binance_rest_base_url")]
    rest_base_url: String,
    #[serde(default = "default_binance_ws_base_url")]
    ws_base_url: String,
    #[serde(default = "default_binance_snapshot_limit")]
    snapshot_limit: u16,
}

impl Default for BinanceSpotSourceConfig {
    fn default() -> Self {
        Self {
            symbols: Vec::new(),
            rest_base_url: default_binance_rest_base_url(),
            ws_base_url: default_binance_ws_base_url(),
            snapshot_limit: default_binance_snapshot_limit(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoinbaseSpotSourceConfig {
    #[serde(default)]
    symbols: Vec<String>,
    #[serde(default = "default_coinbase_rest_base_url")]
    rest_base_url: String,
    #[serde(default = "default_coinbase_ws_base_url")]
    ws_base_url: String,
}

impl Default for CoinbaseSpotSourceConfig {
    fn default() -> Self {
        Self {
            symbols: Vec::new(),
            rest_base_url: default_coinbase_rest_base_url(),
            ws_base_url: default_coinbase_ws_base_url(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolymarketSourceConfig {
    #[serde(default = "default_polymarket_selector_poll_sec")]
    pub selector_poll_sec: u64,
    #[serde(default)]
    pub bootstrap_via: PolymarketBootstrapVia,
    #[serde(default = "default_polymarket_gamma_base_url")]
    pub gamma_base_url: String,
    #[serde(default = "default_polymarket_clob_base_url")]
    pub clob_base_url: String,
    #[serde(default = "default_polymarket_ws_url")]
    pub ws_url: String,
    #[serde(default)]
    pub streams: Vec<PolymarketStreamConfig>,
}

impl Default for PolymarketSourceConfig {
    fn default() -> Self {
        Self {
            selector_poll_sec: default_polymarket_selector_poll_sec(),
            bootstrap_via: PolymarketBootstrapVia::default(),
            gamma_base_url: default_polymarket_gamma_base_url(),
            clob_base_url: default_polymarket_clob_base_url(),
            ws_url: default_polymarket_ws_url(),
            streams: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PolymarketBootstrapVia {
    #[default]
    Books,
}

#[derive(Debug, Clone, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolymarketSelectorMode {
    CryptoTimeBucket,
    StaticSlug,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolymarketStreamConfig {
    pub instrument: String,
    pub mode: PolymarketSelectorMode,
    #[serde(default)]
    pub base: Option<String>,
    #[serde(default)]
    pub timeframe: Option<String>,
    #[serde(default)]
    pub slug_template: Option<String>,
    #[serde(default)]
    pub slug: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct FeatureFileConfig {
    micro_vwap_levels: usize,
    tick_trade_k: usize,
    contract_entropy_depth: usize,
    heavy_feature_hz: f64,
    publish_hz: f64,
    mid_buffer_len: usize,
    heavy_max_samples: usize,
}

impl Default for FeatureFileConfig {
    fn default() -> Self {
        Self {
            micro_vwap_levels: 10,
            tick_trade_k: 500,
            contract_entropy_depth: 200,
            heavy_feature_hz: 10.0,
            publish_hz: 10.0,
            mid_buffer_len: 2048,
            heavy_max_samples: 150,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RuntimeFileConfig {
    event_channel_capacity: usize,
    per_symbol_channel_capacity: usize,
    feature_broadcast_capacity: usize,
    storage_channel_capacity: usize,
}

impl Default for RuntimeFileConfig {
    fn default() -> Self {
        Self {
            event_channel_capacity: 16384,
            per_symbol_channel_capacity: 4096,
            feature_broadcast_capacity: 4096,
            storage_channel_capacity: 32768,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RemoteFileConfig {
    enabled: bool,
    grpc_bind: Option<SocketAddr>,
}

impl Default for RemoteFileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            grpc_bind: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct TuiFileConfig {
    enabled: bool,
    depth_levels: usize,
    broadcast_capacity: usize,
}

impl Default for TuiFileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            depth_levels: 20,
            broadcast_capacity: 2048,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct StorageFileConfig {
    path: Option<PathBuf>,
}

fn load_file_config(path: &Path) -> Result<FileConfig> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed reading config file: {}", path.display()))?;
    toml::from_str::<FileConfig>(&raw)
        .with_context(|| format!("failed parsing TOML config: {}", path.display()))
}

fn build_active_source_config(source: &SourceFileConfig) -> Result<ActiveSourceConfig> {
    match source.kind {
        SourceKind::Mock => {
            ensure_no_unselected_source_tables(source, &SourceKind::Mock)?;
            let config = source
                .mock
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("source.mock table is required"))?;
            Ok(ActiveSourceConfig::Mock {
                symbols: normalize_symbols(&config.symbols, true),
            })
        }
        SourceKind::BinanceSpot => {
            ensure_no_unselected_source_tables(source, &SourceKind::BinanceSpot)?;
            let config = source
                .binance_spot
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("source.binance_spot table is required"))?;
            Ok(ActiveSourceConfig::BinanceSpot {
                symbols: normalize_symbols(&config.symbols, true),
                rest_base_url: config.rest_base_url.clone(),
                ws_base_url: config.ws_base_url.clone(),
                snapshot_limit: config.snapshot_limit,
            })
        }
        SourceKind::CoinbaseSpot => {
            ensure_no_unselected_source_tables(source, &SourceKind::CoinbaseSpot)?;
            let config = source
                .coinbase_spot
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("source.coinbase_spot table is required"))?;
            Ok(ActiveSourceConfig::CoinbaseSpot {
                symbols: normalize_symbols(&config.symbols, true),
                rest_base_url: config.rest_base_url.clone(),
                ws_base_url: config.ws_base_url.clone(),
            })
        }
        SourceKind::Polymarket => {
            ensure_no_unselected_source_tables(source, &SourceKind::Polymarket)?;
            let config = source
                .polymarket
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("source.polymarket table is required"))?
                .clone();
            Ok(ActiveSourceConfig::Polymarket {
                symbols: normalize_polymarket_instruments(&config.streams),
                config,
            })
        }
    }
}

fn validate_polymarket_config(config: &PolymarketSourceConfig) -> Result<()> {
    match config.bootstrap_via {
        PolymarketBootstrapVia::Books => {}
    }
    if config.selector_poll_sec == 0 {
        bail!("source.polymarket.selector_poll_sec must be > 0");
    }
    if config.streams.is_empty() {
        bail!("source.polymarket.streams must not be empty");
    }
    if config.gamma_base_url.trim().is_empty() {
        bail!("source.polymarket.gamma_base_url must not be empty");
    }
    if config.clob_base_url.trim().is_empty() {
        bail!("source.polymarket.clob_base_url must not be empty");
    }
    if config.ws_url.trim().is_empty() {
        bail!("source.polymarket.ws_url must not be empty");
    }

    let mut seen = HashSet::new();
    for (index, stream) in config.streams.iter().enumerate() {
        let instrument = stream.instrument.trim();
        if instrument.is_empty() {
            bail!("source.polymarket.streams[{index}].instrument must not be empty");
        }
        if !seen.insert(instrument.to_string()) {
            bail!("duplicate polymarket instrument: {instrument}");
        }

        match stream.mode {
            PolymarketSelectorMode::CryptoTimeBucket => {
                require_non_empty_option(
                    stream.base.as_ref(),
                    &format!("source.polymarket.streams[{index}].base"),
                )?;
                require_non_empty_option(
                    stream.timeframe.as_ref(),
                    &format!("source.polymarket.streams[{index}].timeframe"),
                )?;
                require_non_empty_option(
                    stream.slug_template.as_ref(),
                    &format!("source.polymarket.streams[{index}].slug_template"),
                )?;
            }
            PolymarketSelectorMode::StaticSlug => {
                require_non_empty_option(
                    stream.slug.as_ref(),
                    &format!("source.polymarket.streams[{index}].slug"),
                )?;
            }
        }
    }

    Ok(())
}

fn require_non_empty_option(value: Option<&String>, key: &str) -> Result<()> {
    let value = value.ok_or_else(|| anyhow::anyhow!("{key} is required"))?;
    if value.trim().is_empty() {
        bail!("{key} must not be empty");
    }
    Ok(())
}

fn normalize_symbols(input: &[String], uppercase: bool) -> Vec<String> {
    input
        .iter()
        .map(|value| {
            let trimmed = value.trim();
            if uppercase {
                trimmed.to_ascii_uppercase()
            } else {
                trimmed.to_string()
            }
        })
        .filter(|value| !value.is_empty())
        .collect()
}

fn normalize_polymarket_instruments(streams: &[PolymarketStreamConfig]) -> Vec<String> {
    streams
        .iter()
        .map(|value| value.instrument.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect()
}

fn ensure_unique_non_empty_symbols(symbols: &[String]) -> Result<()> {
    let mut seen = HashSet::new();
    for symbol in symbols {
        let symbol = symbol.trim();
        if symbol.is_empty() {
            bail!("source symbols must not contain empty values");
        }
        if !seen.insert(symbol.to_string()) {
            bail!("duplicate symbol in source config: {symbol}");
        }
    }
    Ok(())
}

fn ensure_no_unselected_source_tables(
    source: &SourceFileConfig,
    selected: &SourceKind,
) -> Result<()> {
    let mut extras = Vec::new();
    if !matches!(selected, SourceKind::Mock) && source.mock.is_some() {
        extras.push("source.mock");
    }
    if !matches!(selected, SourceKind::BinanceSpot) && source.binance_spot.is_some() {
        extras.push("source.binance_spot");
    }
    if !matches!(selected, SourceKind::CoinbaseSpot) && source.coinbase_spot.is_some() {
        extras.push("source.coinbase_spot");
    }
    if !matches!(selected, SourceKind::Polymarket) && source.polymarket.is_some() {
        extras.push("source.polymarket");
    }
    if !extras.is_empty() {
        bail!(
            "unused source table(s) for kind={selected}: {}",
            extras.join(", ")
        );
    }
    Ok(())
}

fn default_binance_rest_base_url() -> String {
    DEFAULT_BINANCE_REST_BASE_URL.to_string()
}

fn default_binance_ws_base_url() -> String {
    DEFAULT_BINANCE_WS_BASE_URL.to_string()
}

fn default_binance_snapshot_limit() -> u16 {
    1000
}

fn default_coinbase_rest_base_url() -> String {
    DEFAULT_COINBASE_REST_BASE_URL.to_string()
}

fn default_coinbase_ws_base_url() -> String {
    DEFAULT_COINBASE_WS_BASE_URL.to_string()
}

fn default_grpc_bind_address() -> SocketAddr {
    DEFAULT_GRPC_BIND
        .parse()
        .expect("invalid default grpc bind")
}

fn default_polymarket_selector_poll_sec() -> u64 {
    2
}

fn default_polymarket_gamma_base_url() -> String {
    DEFAULT_POLY_GAMMA_BASE_URL.to_string()
}

fn default_polymarket_clob_base_url() -> String {
    DEFAULT_POLY_CLOB_BASE_URL.to_string()
}

fn default_polymarket_ws_url() -> String {
    DEFAULT_POLY_WS_URL.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_temp_config(contents: &str, name: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!("exchange-feed-{name}-{}.toml", std::process::id()));
        std::fs::write(&path, contents).expect("write temp config");
        path
    }

    #[test]
    fn loads_binance_config() {
        let config = r#"
[source]
kind = "binance_spot"

[source.binance_spot]
symbols = ["btcusdt"]
rest_base_url = "https://api.binance.com"
ws_base_url = "wss://stream.binance.com:9443"
snapshot_limit = 1200
"#;
        let path = write_temp_config(config, "binance");
        let cli = Cli {
            config: path.clone(),
            remote: None,
            grpc_bind: None,
            tui: None,
            store_path: None,
        };

        let runtime = RuntimeConfig::from_cli(&cli).expect("load runtime config");
        assert_eq!(runtime.exchange(), "binance");
        assert_eq!(runtime.symbols(), ["BTCUSDT"]);
        match &runtime.source {
            ActiveSourceConfig::BinanceSpot { snapshot_limit, .. } => {
                assert_eq!(*snapshot_limit, 1200);
            }
            _ => panic!("unexpected source variant"),
        }
        std::fs::remove_file(path).expect("remove temp config");
    }

    #[test]
    fn cli_overrides_take_precedence() {
        let config = r#"
[source]
kind = "mock"

[source.mock]
symbols = ["BTCUSDT"]

[remote]
enabled = false

[tui]
enabled = false
"#;
        let path = write_temp_config(config, "override");
        let cli = Cli {
            config: path.clone(),
            remote: Some(true),
            grpc_bind: Some("127.0.0.1:60000".parse().expect("parse addr")),
            tui: Some(true),
            store_path: Some(PathBuf::from("/tmp/override.jsonl")),
        };

        let runtime = RuntimeConfig::from_cli(&cli).expect("load runtime config");
        assert!(runtime.remote.enabled);
        assert!(runtime.tui.enabled);
        assert_eq!(runtime.remote.grpc_bind.to_string(), "127.0.0.1:60000");
        assert_eq!(
            runtime.storage.path,
            Some(PathBuf::from("/tmp/override.jsonl"))
        );
        std::fs::remove_file(path).expect("remove temp config");
    }

    #[test]
    fn disabled_tui_allows_zero_tui_settings() {
        let config = r#"
[source]
kind = "mock"

[source.mock]
symbols = ["BTCUSDT"]

[tui]
enabled = false
depth_levels = 0
broadcast_capacity = 0
"#;
        let path = write_temp_config(config, "tui-disabled");
        let cli = Cli {
            config: path.clone(),
            remote: None,
            grpc_bind: None,
            tui: None,
            store_path: None,
        };

        let runtime = RuntimeConfig::from_cli(&cli).expect("load runtime config");
        assert!(!runtime.tui.enabled);
        assert_eq!(runtime.tui.depth_levels, 0);
        assert_eq!(runtime.tui.broadcast_capacity, 0);
        std::fs::remove_file(path).expect("remove temp config");
    }

    #[test]
    fn rejects_unknown_field() {
        let config = r#"
[source]
kind = "mock"

[source.mock]
symbols = ["BTCUSDT"]
bogus = true
"#;
        let path = write_temp_config(config, "unknown");
        let cli = Cli {
            config: path.clone(),
            remote: None,
            grpc_bind: None,
            tui: None,
            store_path: None,
        };

        let error = RuntimeConfig::from_cli(&cli).expect_err("config should fail");
        let details = format!("{error:#}");
        assert!(
            details.contains("unknown field") || details.contains("bogus"),
            "unexpected error details: {details}"
        );
        std::fs::remove_file(path).expect("remove temp config");
    }

    #[test]
    fn polymarket_schema_parses() {
        let config = r#"
[source]
kind = "polymarket"

[source.polymarket]
selector_poll_sec = 2
bootstrap_via = "books"
gamma_base_url = "https://gamma-api.polymarket.com"
clob_base_url = "https://clob.polymarket.com"
ws_url = "wss://clob.polymarket.com/ws/market"

[[source.polymarket.streams]]
instrument = "poly_btc_15m"
mode = "crypto_time_bucket"
base = "BTC"
timeframe = "15m"
slug_template = "btc-updown-15m-{end_epoch}"
"#;
        let path = write_temp_config(config, "polymarket");
        let cli = Cli {
            config: path.clone(),
            remote: None,
            grpc_bind: None,
            tui: None,
            store_path: None,
        };

        let runtime = RuntimeConfig::from_cli(&cli).expect("load runtime config");
        assert_eq!(runtime.source.kind(), SourceKind::Polymarket);
        assert_eq!(runtime.symbols(), ["poly_btc_15m"]);
        match &runtime.source {
            ActiveSourceConfig::Polymarket { config, .. } => {
                assert_eq!(config.streams.len(), 1);
            }
            _ => panic!("unexpected source variant"),
        }
        std::fs::remove_file(path).expect("remove temp config");
    }
}
