fn main() -> anyhow::Result<()> {
    eprintln!("{}", monte_core::startup_line!());
    monte_market_data::live_waker::run_from_env()
}
