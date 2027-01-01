//! Recording Pendle V2 AMM pools: a bounded backfill with `END_BLOCK`, or
//! finalized-block follow mode with `FOLLOW=true`.

use super::PendleMarket;
use super::venue::{PendleVenue, ROOT_DIR};
use crate::clmm::venue::{check_expected_instrument, deserialize_non_null_string};
use crate::evm_rpc::EvmRpcClient;
use crate::onchain::resolve::{ResolveAt, chain_rpc, ensure_rpc_chain, listed_chain, listed_once};
use crate::onchain::run::{RunConfig, run};
use crate::recorded_instruments::load_recorded;
use anyhow::{Context, Result, anyhow, ensure};
use monte_venues::evm::hex::{address_hex, parse_contract_address};
use monte_venues::evm::market_definition::ensure_distinct_names;
use monte_venues::pendle::definition::{self, MarketDefinition, PendleTokenKind, VENUE};
use serde::Deserialize;

const RPC_TIMEOUT_SECS: u64 = 30;

/// Which sides of a Pendle pool to record (`pt`, `yt`, or `both`, defaulting to `both`).
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RecordedKind {
    Pt,
    Yt,
    #[default]
    Both,
}

impl RecordedKind {
    pub(crate) fn kinds(self) -> &'static [PendleTokenKind] {
        match self {
            Self::Pt => &[PendleTokenKind::Pt],
            Self::Yt => &[PendleTokenKind::Yt],
            Self::Both => &[PendleTokenKind::Pt, PendleTokenKind::Yt],
        }
    }
}

/// Validate mutual-exclusion rules for `expected_instrument`,
/// `expected_pt_instrument`, and `expected_yt_instrument` against `kind`.
pub(crate) fn validate_expected_fields(
    venue: &str,
    market_address: &str,
    kind: RecordedKind,
    expected_instrument: Option<&str>,
    expected_pt_instrument: Option<&str>,
    expected_yt_instrument: Option<&str>,
) -> Result<()> {
    match kind {
        RecordedKind::Both => {
            ensure!(
                expected_instrument.is_none(),
                "{venue} market {market_address} uses kind=\"both\": use expected_pt_instrument / \
                 expected_yt_instrument instead of expected_instrument"
            );
        }
        RecordedKind::Pt => {
            ensure!(
                expected_yt_instrument.is_none(),
                "{venue} market {market_address} uses kind=\"pt\": expected_yt_instrument is only \
                 valid with kind=\"yt\" or kind=\"both\""
            );
            ensure!(
                !(expected_instrument.is_some() && expected_pt_instrument.is_some()),
                "{venue} market {market_address} sets both expected_instrument and \
                 expected_pt_instrument; set only one"
            );
        }
        RecordedKind::Yt => {
            ensure!(
                expected_pt_instrument.is_none(),
                "{venue} market {market_address} uses kind=\"yt\": expected_pt_instrument is only \
                 valid with kind=\"pt\" or kind=\"both\""
            );
            ensure!(
                !(expected_instrument.is_some() && expected_yt_instrument.is_some()),
                "{venue} market {market_address} sets both expected_instrument and \
                 expected_yt_instrument; set only one"
            );
        }
    }
    Ok(())
}

/// Select the expected instrument string applicable to `token_kind`.
pub(crate) fn expected_for_kind<'a>(
    token_kind: PendleTokenKind,
    expected_instrument: Option<&'a str>,
    expected_pt_instrument: Option<&'a str>,
    expected_yt_instrument: Option<&'a str>,
) -> Option<&'a str> {
    match token_kind {
        PendleTokenKind::Pt => expected_pt_instrument.or(expected_instrument),
        PendleTokenKind::Yt => expected_yt_instrument.or(expected_instrument),
    }
}

/// One entry in `MARKET_DATA_RECORDED_INSTRUMENTS` for `pendle_recorder`.
#[derive(Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordedMarket {
    pub chain_id: u64,
    pub market_address: String,
    #[serde(default)]
    pub kind: RecordedKind,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub factory_address: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub router_address: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub expected_instrument: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub expected_pt_instrument: Option<String>,
    #[serde(default, deserialize_with = "deserialize_non_null_string")]
    pub expected_yt_instrument: Option<String>,
}

pub(crate) async fn resolve_entries(
    rpc: &EvmRpcClient,
    at: ResolveAt,
    chain_id: u64,
    entries: Vec<RecordedMarket>,
) -> Result<Vec<MarketDefinition>> {
    let default_factories = monte_venues::pendle::factories(chain_id).ok();
    let default_router = monte_venues::pendle::router(chain_id).ok();

    // Refuse duplicate `(market_address, token_kind)` pairs across entries.
    let mut keys = Vec::new();
    for entry in &entries {
        validate_expected_fields(
            VENUE,
            &entry.market_address,
            entry.kind,
            entry.expected_instrument.as_deref(),
            entry.expected_pt_instrument.as_deref(),
            entry.expected_yt_instrument.as_deref(),
        )?;
        let addr = entry.market_address.to_ascii_lowercase();
        for &kind in entry.kind.kinds() {
            keys.push((addr.clone(), kind));
        }
    }
    listed_once("PENDLE (market_address, kind)", keys)?;

    let mut definitions = Vec::with_capacity(entries.len() * 2);
    for entry in &entries {
        let market_hex = address_hex(
            &parse_contract_address(&entry.market_address).map_err(|err| {
                anyhow!("{VENUE} market_address {:?}: {err}", entry.market_address)
            })?,
        );
        let override_factory = entry
            .factory_address
            .as_deref()
            .map(|override_addr| {
                parse_contract_address(override_addr)
                    .map(|addr| address_hex(&addr))
                    .map_err(|err| anyhow!("{VENUE} market {market_hex} factory_address: {err}"))
            })
            .transpose()?;
        let allowed_factories: Vec<&str> = match override_factory.as_deref() {
            Some(factory_hex) => vec![factory_hex],
            None => default_factories
                .ok_or_else(|| anyhow!(monte_venues::pendle::factories(chain_id).unwrap_err()))?
                .to_vec(),
        };
        let router_hex = match entry.router_address.as_deref() {
            Some(override_addr) => address_hex(
                &parse_contract_address(override_addr)
                    .map_err(|err| anyhow!("{VENUE} market {market_hex} router_address: {err}"))?,
            ),
            None => default_router
                .ok_or_else(|| anyhow!(monte_venues::pendle::router(chain_id).unwrap_err()))?
                .to_owned(),
        };

        // Fetch on-chain views once per market even when `kind == Both`.
        let what = format!("{VENUE} market {market_hex}");
        let f_refs = allowed_factories.as_slice();
        let r_ref = router_hex.as_str();
        let m_ref = market_hex.as_str();
        let chain_market = at
            .resolve(rpc, &what, move |views| async move {
                definition::fetch_chain_market_with_factories(&views, f_refs, r_ref, m_ref).await
            })
            .await?;

        for &token_kind in entry.kind.kinds() {
            let def = definition::resolve(
                chain_id,
                &chain_market.factory_address,
                &router_hex,
                &market_hex,
                token_kind,
                &chain_market,
            )
            .map_err(|err| anyhow!(err))?;

            let expected = match token_kind {
                PendleTokenKind::Pt => entry
                    .expected_pt_instrument
                    .as_deref()
                    .or(entry.expected_instrument.as_deref()),
                PendleTokenKind::Yt => entry
                    .expected_yt_instrument
                    .as_deref()
                    .or(entry.expected_instrument.as_deref()),
            };
            check_expected_instrument(VENUE, &market_hex, &def.instrument, expected)?;
            definitions.push(def);
        }
    }
    Ok(definitions)
}

/// Record the Pendle AMM markets listed in `MARKET_DATA_RECORDED_INSTRUMENTS`.
pub(crate) async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenvy::dotenv().ok();
    let entries = load_recorded::<RecordedMarket>()?;
    let chain_id = listed_chain(
        VENUE,
        &entries
            .iter()
            .map(|entry| entry.chain_id)
            .collect::<Vec<_>>(),
    )?;
    let rpc = chain_rpc(chain_id, RPC_TIMEOUT_SECS)?;
    ensure_rpc_chain(&rpc, chain_id).await?;
    let run_config = RunConfig::from_env()?;
    let definitions = resolve_entries(&rpc, ResolveAt::from_env()?, chain_id, entries).await?;
    ensure_distinct_names(
        VENUE,
        definitions
            .iter()
            .map(|def| (def.instrument.as_str(), def.archive_dir())),
    )
    .map_err(|err| anyhow!(err))?;
    let pools = definitions
        .iter()
        .map(PendleMarket::from_definition)
        .collect::<Result<Vec<_>>>()?;
    let json = definitions
        .iter()
        .map(|def| {
            serde_json::to_string(def)
                .with_context(|| format!("failed to encode a {VENUE} definition"))
        })
        .collect::<Result<Vec<_>>>()?;
    for def in &definitions {
        eprintln!(
            "{VENUE}: recording {} (market {}, kind={:?})",
            def.instrument, def.market_address, def.token_kind
        );
    }
    let venue = PendleVenue::new(chain_id, pools, json, rpc.clone(), run_config.end.is_none());
    let publisher = format!("{ROOT_DIR}-market-data-writer");
    run(venue, rpc, &run_config, &publisher).await
}
