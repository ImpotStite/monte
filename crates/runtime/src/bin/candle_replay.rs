use anyhow::Result;
use monte_signals::SignalRegistry;
use std::env;

// Keep the replay allocator local to this binary, as in strategy_simulation.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> Result<()> {
    monte_runtime::candle_replay::run_cli(env::args_os().skip(1), &SignalRegistry::with_builtins())
}
