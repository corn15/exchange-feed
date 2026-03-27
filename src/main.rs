use anyhow::Result;

#[tokio::main]
async fn main() -> Result<()> {
    exchange_feed::feed_app::run().await
}
