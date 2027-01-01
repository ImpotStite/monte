use crate::config_refresh::spawn_config_watcher;
use crate::evm_abi::{
    abi_words, address_hex, decimal_value_from_biguint, ensure_words, hash_hex, parse_address,
    parse_hash32, pow10_biguint, round_to_scale_6, scaled_biguint_to_f64, should_write_timestamp,
    word_to_biguint,
};
use crate::evm_rpc::{EvmRpcClient, RpcLog, hex_seconds_to_ns, parse_hex_u64};
use crate::recorder_common::env_var_any;
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Schema, types::Value};
use dotenvy::dotenv;
use num_bigint::BigUint;
use num_traits::{ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::HashMap, env};

mod avro;
mod checkpoint;
mod config;
mod decode;
mod market;
pub(crate) mod normalize;
mod recover;
mod rpc;
mod types;
mod venue;

use self::{
    avro::*, checkpoint::*, config::*, decode::*, market::*, normalize::*, recover::*, rpc::*,
    types::*, venue::*,
};
use crate::onchain::resolve::ResolveAt;
use crate::onchain::run::{RunConfig, run};
use crate::recorded_instruments::RECORDED_INSTRUMENTS_ENV;

const KURU_DATA_DIR_NAME: &str = "kuru";
const TRADE_TOPIC0: &str = "0xf16924fba1c18c108912fcacaac7450c98eb3f2d8c0a3cdf3df7066c08f21581";
const ORDER_CREATED_TOPIC0: &str =
    "0xb81bbaf150467ef3096ed6220cb963abc169bffd2eb88f26c47359ef344cf94c";
const ORDER_CANCELED_TOPIC0: &str =
    "0xd9c089818ef223629c2af53488dc47cf2867f157caca778ce77aaa742b8c1079";
const FLIP_ORDER_CREATED_TOPIC0: &str =
    "0xf81d3fdea8a7ee9c5c09179882e1bce1c513a741146e453167d9e8912c8eb3aa";
const FLIPPED_ORDER_CREATED_TOPIC0: &str =
    "0x49496a41b922bdba3ff7f57bb0992ab1a1a3ee95b5ae5bd7271c67861f018352";
const KURU_MARKET_EVENT_TOPIC0S: &[&str] = &[
    TRADE_TOPIC0,
    ORDER_CREATED_TOPIC0,
    ORDER_CANCELED_TOPIC0,
    FLIP_ORDER_CREATED_TOPIC0,
    FLIPPED_ORDER_CREATED_TOPIC0,
];

type Address20 = [u8; 20];
type Hash32 = [u8; 32];

/// Record Kuru through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode when it is omitted.
///
/// The recorded instruments file lists OrderBook addresses; each market is
/// resolved on chain and named by the rule in
/// `monte_venues::kuru::definition`, and every segment carries its
/// definition.
pub async fn run_from_env() -> Result<()> {
    monte_core::logging::warn_if_discarded();
    dotenv().ok();

    let config = Config::from_env()?;
    let rpc = RpcClient::new(
        config.http_rpc_url.clone(),
        config.ws_rpc_url.clone(),
        config.rpc_timeout_secs,
    )?;
    let markets = resolve_markets(rpc.evm(), ResolveAt::from_env()?).await?;

    // Re-resolve when the recorded instruments file changes, so markets can
    // be added or removed without restarting the recorder.
    let watcher_rpc = rpc.clone();
    let refresh = spawn_config_watcher(&[RECORDED_INSTRUMENTS_ENV], move || {
        let rpc = watcher_rpc.clone();
        async move {
            let markets = resolve_markets(rpc.evm(), ResolveAt::from_env()?).await?;
            Ok(KuruConfigRefresh { markets })
        }
    })?;

    let venue = KuruVenue::new(markets, config.write_start_ns, config.write_end_ns, refresh);
    let run_config = RunConfig::from_env()?;
    run(
        venue,
        rpc.evm().clone(),
        &run_config,
        "kuru-market-data-writer",
    )
    .await
}

fn price_raw_to_f64(raw: u64, scale: u64) -> Result<f64> {
    if scale == 0 {
        bail!("price scale must be positive");
    }
    Ok(raw as f64 / scale as f64)
}

fn word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_biguint(word)?
        .to_u64()
        .ok_or_else(|| anyhow!("value does not fit in u64"))
}

fn uint_word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_u64(word)
}

fn word_to_address(word: &[u8]) -> Result<Address20> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&word[12..32]);
    Ok(out)
}

fn bool_word_to_side(word: &[u8]) -> Result<Side> {
    match word.last().copied().unwrap_or(0) {
        0 => Ok(Side::Sell),
        1 => Ok(Side::Buy),
        value => bail!("invalid bool word last byte {value}"),
    }
}

#[cfg(test)]
mod tests;
