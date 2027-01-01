fn main() -> anyhow::Result<()> {
    monte_core::logging::init();
    tracing::info!("{}", monte_core::startup_line!());
    monte_market_data::live_waker::run_from_env()
}
