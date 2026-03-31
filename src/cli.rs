use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "exchange-feed",
    version,
    about = "L2 order book and feature engine"
)]
pub struct Cli {
    #[arg(long, value_name = "PATH")]
    pub config: PathBuf,
    #[arg(
        long,
        alias = "enable-remote",
        value_name = "BOOL",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub remote: Option<bool>,
    #[arg(long, value_name = "ADDR")]
    pub grpc_bind: Option<SocketAddr>,
    #[arg(
        long,
        alias = "enable-tui",
        value_name = "BOOL",
        num_args = 0..=1,
        default_missing_value = "true"
    )]
    pub tui: Option<bool>,
    #[arg(long, value_name = "PATH")]
    pub store_path: Option<PathBuf>,
}
