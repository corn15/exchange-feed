use std::path::PathBuf;

use anyhow::Result;
use clap::Parser;

#[derive(Debug, Parser)]
#[command(
    name = "feature-aggregator",
    version,
    about = "Aggregates multiple feature gRPC sources and republishes the latest merged view"
)]
struct Cli {
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    exchange_feed::aggregator::run_from_path(&cli.config).await
}
