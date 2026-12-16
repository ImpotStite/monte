// One thread, which polls epoll itself, so a message wakes it directly; on
// the multi-thread runtime a worker polled epoll and then woke it. The
// thread busy polls with MARKET_DATA_BUSY_POLL and pins with
// MARKET_DATA_PIN_CPU: see `monte_market_data::feed_thread`.
fn main() -> anyhow::Result<()> {
    eprintln!("{}", monte_core::startup_line!());
    monte_market_data::feed_thread::run(monte_market_data::pendle_lob::run_from_env())
}
