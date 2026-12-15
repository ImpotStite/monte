#[tokio::main]
async fn main() -> anyhow::Result<()> {
    monte_market_data::pendle::run_from_env().await
}
