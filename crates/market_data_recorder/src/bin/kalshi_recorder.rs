fn main() -> anyhow::Result<()> {
    eprintln!("{}", monte_core::startup_line!());
    monte_market_data::feed_thread::run(monte_market_data::kalshi::run_from_env())
}
