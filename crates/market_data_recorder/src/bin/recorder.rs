//! Records one venue's market data: `recorder <venue>`, such as `recorder okx`.
//!
//! Every venue is one program so that they share one copy of the common code.
//! Each still runs as its own process.

use anyhow::{Result, bail};
use monte_market_data as md;
use std::future::Future;
use std::process::ExitCode;

/// Defines `VENUES` and `record` from one list of venues.
macro_rules! venues {
    (
        feed_thread { $($feed:literal => $feed_run:path,)* }
        multi_thread { $($multi:literal => $multi_run:path,)* }
    ) => {
        const VENUES: &[&str] = &[$($feed,)* $($multi,)*];

        fn record(venue: &str) -> Result<()> {
            match venue {
                $($feed => md::feed_thread::run($feed_run()),)*
                $($multi => multi_thread($multi_run()),)*
                _ => bail!("unknown venue {venue:?}\n{}", usage()),
            }
        }
    };
}

venues! {
    // One thread, which polls epoll itself, so a message wakes it directly; on
    // the multi-thread runtime a worker polled epoll and then woke it. The
    // thread busy polls with MARKET_DATA_BUSY_POLL and pins with
    // MARKET_DATA_PIN_CPU: see `monte_market_data::feed_thread`. Keep
    // BUSY_POLL_RECORDERS in src/monte/deployment/cpu_isolation.py in step.
    feed_thread {
        "arcus" => md::arcus::run_from_env,
        "aster" => md::aster::run_from_env,
        "atlas" => md::atlas::run_from_env,
        "based" => md::based::run_from_env,
        "binance" => md::binance::run_from_env,
        "bitget" => md::bitget::run_from_env,
        "bulk" => md::bulk::run_from_env,
        "bullet" => md::bullet::run_from_env,
        "bybit" => md::bybit::run_from_env,
        "cdc" => md::cdc::run_from_env,
        "coinbase" => md::coinbase::run_from_env,
        "edgex" => md::edgex::run_from_env,
        "extended" => md::extended::run_from_env,
        "gate" => md::gate::run_from_env,
        "gum" => md::gum::run_from_env,
        "hellotrade" => md::hellotrade::run_from_env,
        "hyperliquid" => md::hyperliquid::run_from_env,
        "kalshi" => md::kalshi::run_from_env,
        "kraken" => md::kraken::run_from_env,
        "kraken_futures" => md::kraken::run_futures_from_env,
        "kucoin" => md::kucoin::run_from_env,
        "lighter" => md::lighter::run_from_env,
        "okx" => md::okx::run_from_env,
        "ondo" => md::ondo::run_from_env,
        "pendle_lob" => md::pendle_lob::run_from_env,
        "phoenix" => md::phoenix::run_from_env,
        "polymarket" => md::polymarket::run_from_env,
        "qfex" => md::qfex::run_from_env,
        "travix" => md::travix::run_from_env,
        "upbit" => md::upbit::run_from_env,
    }
    multi_thread {
        "aftermath_perps" => md::aftermath_perps::run_from_env,
        "crystal" => md::crystal::run_from_env,
        "databento" => md::databento::run_from_env,
        "kuru" => md::kuru::run_from_env,
        "kuru2" => md::kuru2::run_from_env,
        "pendle" => md::pendle::run_from_env,
        "pyth" => md::pyth::run_from_env,
        "slipstream" => md::slipstream::run_from_env,
        "univ3" => md::univ3::run_from_env,
        "univ4" => md::univ4::run_from_env,
    }
}

fn multi_thread(recorder: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(recorder)
}

fn usage() -> String {
    format!("usage: recorder <venue>\nvenues: {}", VENUES.join(" "))
}

fn main() -> Result<ExitCode> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [venue] = args.as_slice() else {
        bail!("{}", usage());
    };
    if matches!(venue.as_str(), "--help" | "-h") {
        println!("{}", usage());
        return Ok(ExitCode::SUCCESS);
    }
    let log_flush = monte_core::logging::init_for_venue(venue);
    tracing::info!(
        "{}",
        monte_core::build_info::startup_line(
            &format!("recorder {venue}"),
            env!("MONTE_GIT_COMMIT")
        )
    );
    Ok(match record(venue) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // What returning it would print, but as a log line, so that a JSON
            // log shows why the recorder stopped. A full queue would drop it,
            // so make room first.
            log_flush.flush();
            tracing::error!("Error: {error:?}");
            ExitCode::FAILURE
        }
    })
}
