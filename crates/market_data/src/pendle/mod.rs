//! Pendle V2 AMM markets (`PT` and `YT`) as an on-chain level venue.
//!
//! Each Pendle market pairs `PT` and `SY` on chain and projects into two
//! coupled order books (`PT` and `YT`) quoted in the SY's `accountingAsset`
//! (e.g. `USDe`) so `P_PT, P_YT ∈ (0, 1)` and `P_PT + P_YT = 1` for matching router fees. Recording
//! deduplicates RPC calls per market and router across paired `PT`/`YT`
//! instruments, correlates `UpdateImpliedRate` + `YT.Mint`/`YT.Burn` logs in
//! each transaction for exact trade attribution, and refreshes `pyIndex` and
//! router-overridden `lnFeeRateRoot` via minute snapshots and window-boundary
//! verification.
pub(crate) mod book;
pub(crate) mod chain;
pub(crate) mod events;
pub(crate) mod math;
pub(crate) mod replay;
pub mod rates;
pub(crate) mod run;
pub(crate) mod store;
pub(crate) mod venue;
pub mod yields;

#[cfg(test)]
mod venue_tests;

use anyhow::{Result, ensure};
use book::PendleBookMarket;
use monte_venues::pendle::definition::{MarketDefinition, PendleTokenKind};

/// Record the Pendle AMM markets listed in `MARKET_DATA_RECORDED_INSTRUMENTS`.
pub async fn run_from_env() -> Result<()> {
    run::run_from_env().await
}

/// One Pendle PT or YT market instrument, as recording and replay read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendleMarket {
    pub chain_id: u64,
    pub instrument: String,
    pub symbol: String,
    pub dir: String,
    pub token_kind: PendleTokenKind,
    pub market_address: String,
    pub router_address: String,
    pub yt_address: String,
    pub pt_decimals: u8,
    pub sy_decimals: u8,
    pub expiry: u64,
}

impl PendleMarket {
    pub(crate) fn from_definition(definition: &MarketDefinition) -> Result<Self> {
        ensure!(
            definition.pt_decimals <= 38,
            "PENDLE {} has pt_decimals beyond 38: {}",
            definition.instrument,
            definition.pt_decimals
        );
        ensure!(
            definition.expiry > 0,
            "PENDLE {} has zero expiry",
            definition.instrument
        );
        Ok(Self {
            chain_id: definition.chain_id,
            instrument: definition.instrument.clone(),
            symbol: definition.symbol().to_owned(),
            dir: definition.archive_dir(),
            token_kind: definition.token_kind,
            market_address: definition.market_address.to_ascii_lowercase(),
            router_address: definition.router_address.to_ascii_lowercase(),
            yt_address: definition.yt_address.to_ascii_lowercase(),
            pt_decimals: definition.pt_decimals,
            sy_decimals: definition.sy_decimals,
            expiry: definition.expiry,
        })
    }

    pub(crate) fn book_market(&self) -> PendleBookMarket {
        PendleBookMarket {
            instrument: self.instrument.clone(),
            token_kind: self.token_kind,
            pt_decimals: self.pt_decimals,
            sy_decimals: self.sy_decimals,
        }
    }
}
