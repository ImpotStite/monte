#[tokio::main]
async fn main() -> anyhow::Result<()> {
    monte_core::logging::init();
    monte_market_data::funding::run().await
}
