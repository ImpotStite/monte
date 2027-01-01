fn main() -> anyhow::Result<()> {
    monte_core::logging::init();
    tracing::info!("{}", monte_core::startup_line!());
    monte_market_data::segment_compaction::run_from_env()
}
