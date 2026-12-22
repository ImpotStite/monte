#[tokio::main]
async fn main() -> anyhow::Result<()> {
    monte_market_data::funding::run().await
}
