//! Replay coverage check for monte.market_data.fallback. One request per
//! instrument so all windows see the same market directory after downloads.
use anyhow::Result;
use monte_core::InstrumentId;
use monte_market_data::replay::tardis_prefetch_coverage;
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Deserialize)]
struct Request {
    root: PathBuf,
    instrument: String,
    windows: Vec<(i64, i64)>,
}

fn main() -> Result<()> {
    monte_core::logging::init();
    let request: Request = serde_json::from_reader(std::io::stdin().lock())?;
    let coverage = tardis_prefetch_coverage(
        &request.root,
        &InstrumentId::from(request.instrument.as_str()),
        &request.windows,
    )?;
    serde_json::to_writer(std::io::stdout().lock(), &coverage)?;
    Ok(())
}
