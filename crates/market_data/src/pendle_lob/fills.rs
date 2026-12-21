//! Live on-chain `PendleLimitRouter.OrderFilledV2` fill ingestion for `PENDLELOB`.
//!
//! Pendle's Socket.IO order-book stream publishes full resting limit-order
//! snapshots without trade prints, while fills settle on chain through the
//! deterministic `PendleLimitRouter` contract
//! (`0x000000000000c9b3e2c3ec88b1b4c0cd853f4321`).
//!
//! In `LimitMathCore.sol`:
//! - `OrderType::SY_FOR_PT` (0) and `OrderType::YT_FOR_SY` (3) consume makers
//!   resting in `shortYieldEntries` (PT Bids / YT Asks), so the taker sells PT
//!   and buys YT.
//! - `OrderType::PT_FOR_SY` (1) and `OrderType::SY_FOR_YT` (2) consume makers
//!   resting in `longYieldEntries` (PT Asks / YT Bids), so the taker buys PT
//!   and sells YT.
//! - Across all four order types, `notionalVolume` is in SY (PT-equivalent) and
//!   `py_raw` is `netOutputToMaker` for `SY_FOR_PT`/`SY_FOR_YT` or
//!   `netInputFromMaker` for `PT_FOR_SY`/`YT_FOR_SY`, so:
//!   `pt_price = (notionalVolume * pyIndex / 1e18) / py_raw` and
//!   `yt_price = 1.0 - pt_price`.
//! - `PendleYieldToken._pyIndexCurrent()` emits `NewInterestIndex` on the first
//!   fill of each block, so watching `NewInterestIndex` on fill blocks keeps
//!   `pyIndex` exact with zero per-fill `eth_call`s.

use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, parse_new_head_message};
use crate::onchain::resolve::RpcViews;
use crate::pendle::events::yt_new_interest_index_topic;
use crate::recorder_common::now_timestamp_ns;
use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::StreamExt;
use monte_core::Side;
use monte_venues::evm::abi::{abi_words, address_word, event_topic_hex};
use monte_venues::evm::hex::{address_hex, decode_hex_data, parse_contract_address};
use monte_venues::evm::market_definition::view;
use monte_venues::pendle::definition::PendleTokenKind;
use monte_venues::pendle_lob::VENUE;
use num_bigint::BigUint;
use num_rational::Ratio;
use num_traits::{ToPrimitive, Zero};
use serde_json::{Value as JsonValue, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::LazyLock;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, interval};

static ORDER_FILLED_V2_TOPIC: LazyLock<String> = LazyLock::new(|| {
    event_topic_hex(
        "OrderFilledV2(bytes32,uint8,address,address,uint256,uint256,uint256,uint256,address,address)",
    )
});

static SCALE_1E18: LazyLock<BigUint> =
    LazyLock::new(|| BigUint::from(1_000_000_000_000_000_000u128));

/// Bounded `(tx_hash, log_index)` deduplication ring against shallow reorgs.
const DEDUP_CAPACITY: usize = 4_096;
/// RPC request timeout for `PendleLimitRouter` fill polling.
const RPC_TIMEOUT_SECS: u64 = 15;

pub(crate) fn order_filled_v2_topic() -> &'static str {
    &ORDER_FILLED_V2_TOPIC
}

/// Pendle V2 `IPLimitOrderType.OrderType` enum.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LimitOrderType {
    SyForPt = 0,
    PtForSy = 1,
    SyForYt = 2,
    YtForSy = 3,
}

impl LimitOrderType {
    fn from_u8(raw: u8) -> Result<Self> {
        match raw {
            0 => Ok(Self::SyForPt),
            1 => Ok(Self::PtForSy),
            2 => Ok(Self::SyForYt),
            3 => Ok(Self::YtForSy),
            other => bail!("unknown {VENUE} PendleLimitRouter OrderType {other}"),
        }
    }

    /// Aggressor (taker) side for `token_kind`.
    pub(crate) fn aggressor_side(self, token_kind: PendleTokenKind) -> Side {
        let consumes_short_yield = matches!(self, Self::SyForPt | Self::YtForSy);
        match (token_kind, consumes_short_yield) {
            (PendleTokenKind::Pt, true) => Side::Sell,
            (PendleTokenKind::Pt, false) => Side::Buy,
            (PendleTokenKind::Yt, true) => Side::Buy,
            (PendleTokenKind::Yt, false) => Side::Sell,
        }
    }

    /// Whether the maker receives PT/YT (`netOutputToMaker`) rather than
    /// providing PT/YT (`netInputFromMaker`).
    const fn maker_receives_py(self) -> bool {
        matches!(self, Self::SyForPt | Self::SyForYt)
    }
}

/// Decoded `PendleLimitRouter.OrderFilledV2` log before `pyIndex` normalization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawOrderFilledV2 {
    pub(crate) block_number: u64,
    pub(crate) transaction_index: u64,
    pub(crate) log_index: u64,
    pub(crate) tx_hash: String,
    pub(crate) order_type: LimitOrderType,
    pub(crate) yt_address: String,
    pub(crate) net_input_from_maker: BigUint,
    pub(crate) net_output_to_maker: BigUint,
    pub(crate) notional_volume: BigUint,
}

/// Normalized trade print ready for live publication and Avro archiving.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NormalizedFill {
    pub(crate) side: Side,
    pub(crate) price: f64,
    pub(crate) size: f64,
    pub(crate) trade_id: String,
}

/// Fill routed from a per-chain watcher into `App::run_loop`.
#[derive(Clone, Debug)]
pub(super) struct DispatchedFill {
    pub(super) target_index: usize,
    pub(super) received_ns: i64,
    pub(super) fill: NormalizedFill,
}

/// Per-instrument target metadata watched on one chain.
#[derive(Clone, Debug)]
pub(super) struct WatchedTarget {
    pub(super) target_index: usize,
    pub(super) yt_address: String,
    pub(super) pt_decimals: u8,
    pub(super) token_kind: PendleTokenKind,
}

/// Per-chain RPC settings for watching `PendleLimitRouter.OrderFilledV2`.
#[derive(Clone, Debug)]
pub(super) struct ChainFillConfig {
    pub(super) chain_id: u64,
    pub(super) limit_router: String,
    pub(super) http_url: String,
    pub(super) ws_url: Option<String>,
    pub(super) poll_interval: Duration,
    pub(super) max_block_range: u64,
    pub(super) silence_limit: Duration,
    pub(super) targets: Vec<WatchedTarget>,
}

/// Decode one `PendleLimitRouter.OrderFilledV2` RPC log.
pub(crate) fn decode_order_filled_v2(log: &RpcLog) -> Result<RawOrderFilledV2> {
    ensure!(
        log.topics.len() == 4,
        "{VENUE} OrderFilledV2 expected 4 topics, got {}",
        log.topics.len()
    );
    ensure!(
        log.topics[0].eq_ignore_ascii_case(order_filled_v2_topic()),
        "{VENUE} unexpected OrderFilledV2 topic0 {}",
        log.topics[0]
    );
    let type_bytes = decode_hex_data(&log.topics[2])
        .with_context(|| format!("{VENUE} invalid OrderFilledV2 orderType topic"))?;
    ensure!(
        type_bytes.len() == 32 && type_bytes[..31].iter().all(|&b| b == 0),
        "{VENUE} OrderFilledV2 orderType topic out of range: {}",
        log.topics[2]
    );
    let order_type = LimitOrderType::from_u8(type_bytes[31])?;

    let yt_bytes = decode_hex_data(&log.topics[3])
        .with_context(|| format!("{VENUE} invalid OrderFilledV2 YT topic"))?;
    ensure!(
        yt_bytes.len() == 32 && yt_bytes[..12].iter().all(|&b| b == 0),
        "{VENUE} OrderFilledV2 YT topic invalid: {}",
        log.topics[3]
    );
    let mut yt_addr = [0u8; 20];
    yt_addr.copy_from_slice(&yt_bytes[12..32]);
    let yt_address = address_hex(&yt_addr);

    let words =
        abi_words(&log.data).map_err(|err| anyhow!("{VENUE} OrderFilledV2 data: {err}"))?;
    ensure!(
        words.len() >= 7,
        "{VENUE} OrderFilledV2 data expected at least 7 words, got {}",
        words.len()
    );
    let net_input_from_maker = BigUint::from_bytes_be(&words[1]);
    let net_output_to_maker = BigUint::from_bytes_be(&words[2]);
    let notional_volume = BigUint::from_bytes_be(&words[4]);

    let block_number = parse_hex_u64(&log.block_number)?;
    let transaction_index = parse_hex_u64(&log.transaction_index)?;
    let log_index = parse_hex_u64(&log.log_index)?;

    Ok(RawOrderFilledV2 {
        block_number,
        transaction_index,
        log_index,
        tx_hash: log.transaction_hash.to_ascii_lowercase(),
        order_type,
        yt_address,
        net_input_from_maker,
        net_output_to_maker,
        notional_volume,
    })
}

/// Decode one `YT.NewInterestIndex(uint256 indexed newIndex)` log.
pub(crate) fn decode_new_interest_index(log: &RpcLog) -> Result<(String, BigUint)> {
    ensure!(
        log.topics.len() == 2,
        "{VENUE} NewInterestIndex expected 2 topics, got {}",
        log.topics.len()
    );
    ensure!(
        log.topics[0].eq_ignore_ascii_case(yt_new_interest_index_topic()),
        "{VENUE} unexpected NewInterestIndex topic0 {}",
        log.topics[0]
    );
    let raw_addr = log
        .address
        .as_deref()
        .context("NewInterestIndex log missing address")?;
    let yt_address = address_hex(
        &parse_contract_address(raw_addr)
            .map_err(|err| anyhow!("{VENUE} NewInterestIndex address {raw_addr:?}: {err}"))?,
    );
    let idx_bytes = decode_hex_data(&log.topics[1])
        .with_context(|| format!("{VENUE} invalid NewInterestIndex topic1"))?;
    ensure!(
        idx_bytes.len() == 32,
        "{VENUE} NewInterestIndex topic1 expected 32 bytes, got {}",
        idx_bytes.len()
    );
    let py_index = BigUint::from_bytes_be(&idx_bytes);
    ensure!(
        !py_index.is_zero(),
        "{VENUE} NewInterestIndex emitted zero pyIndex for {yt_address}"
    );
    Ok((yt_address, py_index))
}

/// Convert a decoded `OrderFilledV2` log into a canonical `PT` or `YT` trade
/// print quoted in `accountingAsset` using single-rounding rational division
/// matching [`super::parse::normalize_book`].
pub(crate) fn normalize_fill(
    raw: &RawOrderFilledV2,
    py_index: &BigUint,
    pt_decimals: u8,
    token_kind: PendleTokenKind,
) -> Result<Option<NormalizedFill>> {
    let py_raw = if raw.order_type.maker_receives_py() {
        &raw.net_output_to_maker
    } else {
        &raw.net_input_from_maker
    };
    if py_raw.is_zero() || raw.notional_volume.is_zero() || py_index.is_zero() {
        return Ok(None);
    }

    let numerator = &raw.notional_volume * py_index;
    let denominator = py_raw * &*SCALE_1E18;
    if numerator >= denominator {
        return Ok(None);
    }

    // Round the exact rational ratio once, keeping near-par prices strictly
    // below 1 and dropping ultra-tiny PT prices whose YT complement rounds to 1.
    let pt_price = Ratio::new(numerator, denominator)
        .to_f64()
        .context("invalid Pendle LOB fill price")?
        .min(1.0_f64.next_down());
    if !(pt_price > 0.0 && pt_price < 1.0) || 1.0 - pt_price == 1.0 {
        return Ok(None);
    }

    let scale = 10_f64.powi(i32::from(pt_decimals));
    let size = py_raw
        .to_f64()
        .context("invalid Pendle LOB fill size")?
        / scale;
    if !size.is_finite() || size <= 0.0 {
        return Ok(None);
    }

    let price = match token_kind {
        PendleTokenKind::Pt => pt_price,
        PendleTokenKind::Yt => 1.0 - pt_price,
    };
    Ok(Some(NormalizedFill {
        side: raw.order_type.aggressor_side(token_kind),
        price,
        size,
        trade_id: format!("{}:{}", raw.tx_hash, raw.log_index),
    }))
}

struct Deduplicator {
    order: VecDeque<(String, u64)>,
    seen: HashSet<(String, u64)>,
}

impl Deduplicator {
    fn new() -> Self {
        Self {
            order: VecDeque::with_capacity(DEDUP_CAPACITY),
            seen: HashSet::with_capacity(DEDUP_CAPACITY),
        }
    }

    fn insert(&mut self, tx_hash: String, log_index: u64) -> bool {
        let key = (tx_hash, log_index);
        if !self.seen.insert(key.clone()) {
            return false;
        }
        if self.order.len() == DEDUP_CAPACITY
            && let Some(oldest) = self.order.pop_front()
        {
            self.seen.remove(&oldest);
        }
        self.order.push_back(key);
        true
    }
}

enum BlockLog {
    NewIndex { yt: String, py_index: BigUint },
    Fill(RawOrderFilledV2),
}

enum FillPollError {
    Transient(anyhow::Error),
    Fatal(anyhow::Error),
}

impl From<anyhow::Error> for FillPollError {
    fn from(err: anyhow::Error) -> Self {
        Self::Fatal(err)
    }
}

impl From<monte_venues::evm::EvmError> for FillPollError {
    fn from(err: monte_venues::evm::EvmError) -> Self {
        Self::Fatal(anyhow!(err))
    }
}

/// Spawn one background fill watcher per configured chain. Any fatal error is
/// delivered on the returned channel so the recorder exits fail-closed.
pub(super) fn spawn_fill_watchers(
    chains: Vec<ChainFillConfig>,
) -> Option<mpsc::Receiver<Result<Vec<DispatchedFill>>>> {
    if chains.is_empty() {
        return None;
    }
    let (tx, rx) = mpsc::channel(256);
    for chain in chains {
        let tx = tx.clone();
        tokio::spawn(async move {
            if let Err(err) = watch_chain_fills(chain, &tx).await {
                let _ = tx.send(Err(err)).await;
            }
        });
    }
    Some(rx)
}

async fn watch_chain_fills(
    cfg: ChainFillConfig,
    tx: &mpsc::Sender<Result<Vec<DispatchedFill>>>,
) -> Result<()> {
    let rpc = EvmRpcClient::new(cfg.http_url.clone(), cfg.ws_url.clone(), RPC_TIMEOUT_SECS)?;
    let chain_hex: String = rpc
        .rpc("eth_chainId", json!([]))
        .await
        .with_context(|| format!("{VENUE} chain {} eth_chainId failed", cfg.chain_id))?;
    let rpc_chain_id = parse_hex_u64(&chain_hex)?;
    ensure!(
        rpc_chain_id == cfg.chain_id,
        "{VENUE} fill RPC returned chainId {rpc_chain_id}, expected {}",
        cfg.chain_id
    );

    let code: String = rpc
        .rpc("eth_getCode", json!([&cfg.limit_router, "latest"]))
        .await
        .with_context(|| {
            format!(
                "{VENUE} chain {} eth_getCode({}) failed",
                cfg.chain_id, cfg.limit_router
            )
        })?;
    let trimmed_code = code.trim();
    ensure!(
        trimmed_code.len() > 2 && trimmed_code != "0x0",
        "{VENUE} chain {} PendleLimitRouter {} has no deployed code",
        cfg.chain_id,
        cfg.limit_router
    );

    let mut targets_by_yt: HashMap<String, Vec<WatchedTarget>> = HashMap::new();
    for target in &cfg.targets {
        targets_by_yt
            .entry(target.yt_address.clone())
            .or_default()
            .push(target.clone());
    }
    let mut yt_addresses: Vec<String> = targets_by_yt.keys().cloned().collect();
    yt_addresses.sort();
    let yt_topic_words: Vec<String> = yt_addresses
        .iter()
        .map(|addr| {
            let parsed = parse_contract_address(addr)
                .map_err(|err| anyhow!("{VENUE} YT address {addr:?}: {err}"))?;
            Ok(format!("0x{}", hex::encode(address_word(&parsed))))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut last_block = rpc
        .block_number()
        .await
        .with_context(|| format!("{VENUE} chain {} initial eth_blockNumber failed", cfg.chain_id))?;
    let mut py_indices = seed_py_indices(&rpc, cfg.chain_id, &yt_addresses).await?;
    let mut dedup = Deduplicator::new();
    let mut last_rpc_ok = Instant::now();

    let mut ws_sub = if rpc.has_websocket() {
        Some(
            rpc.subscribe(json!(["newHeads"]))
                .await
                .with_context(|| {
                    format!("{VENUE} chain {} eth_subscribe(newHeads) failed", cfg.chain_id)
                })?,
        )
    } else {
        None
    };

    let mut poll = interval(cfg.poll_interval);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        let maybe_head = if let Some((ws, sub_id)) = ws_sub.as_mut() {
            tokio::select! {
                _ = poll.tick() => {
                    if last_rpc_ok.elapsed() > cfg.silence_limit {
                        bail!(
                            "{VENUE} chain {} fill RPC silent for {:?}",
                            cfg.chain_id,
                            last_rpc_ok.elapsed()
                        );
                    }
                    match rpc.block_number().await {
                        Ok(n) => Some(n),
                        Err(err) => {
                            let err = err.context(format!(
                                "{VENUE} chain {} eth_blockNumber failed",
                                cfg.chain_id
                            ));
                            if last_rpc_ok.elapsed() > cfg.silence_limit {
                                return Err(err);
                            }
                            eprintln!("{err:#}; retrying on next poll tick");
                            None
                        }
                    }
                }
                frame = ws.next() => {
                    let msg = frame
                        .ok_or_else(|| anyhow!("{VENUE} chain {} newHeads websocket closed", cfg.chain_id))?
                        .with_context(|| format!("{VENUE} chain {} newHeads websocket read failed", cfg.chain_id))?;
                    parse_new_head_message(msg, sub_id)?
                }
            }
        } else {
            poll.tick().await;
            match rpc.block_number().await {
                Ok(n) => Some(n),
                Err(err) => {
                    let err = err.context(format!(
                        "{VENUE} chain {} eth_blockNumber failed",
                        cfg.chain_id
                    ));
                    if last_rpc_ok.elapsed() > cfg.silence_limit {
                        return Err(err);
                    }
                    eprintln!("{err:#}; retrying on next poll tick");
                    None
                }
            }
        };

        let Some(head) = maybe_head else {
            continue;
        };
        if head <= last_block {
            last_rpc_ok = Instant::now();
            continue;
        }

        let mut from = last_block + 1;
        while from <= head {
            let to = (from + cfg.max_block_range - 1).min(head);
            match fetch_range_fills(
                &rpc,
                cfg.chain_id,
                &cfg.limit_router,
                &yt_topic_words,
                &targets_by_yt,
                &mut py_indices,
                &mut dedup,
                from,
                to,
            )
            .await
            {
                Ok(fills) => {
                    last_rpc_ok = Instant::now();
                    last_block = to;
                    if !fills.is_empty() && tx.send(Ok(fills)).await.is_err() {
                        return Ok(());
                    }
                    from = to + 1;
                }
                Err(FillPollError::Fatal(err)) => return Err(err),
                Err(FillPollError::Transient(err)) => {
                    if last_rpc_ok.elapsed() > cfg.silence_limit {
                        return Err(err);
                    }
                    eprintln!("{err:#}; retrying on next poll tick");
                    break;
                }
            }
        }
    }
}

async fn fetch_py_index(
    rpc: &EvmRpcClient,
    chain_id: u64,
    yt: &str,
    block_tag: &str,
) -> Result<BigUint> {
    let views = RpcViews::new(rpc.clone(), JsonValue::String(block_tag.to_owned()));
    let raw = view(&views, yt, "pyIndexCurrent()", &[])
        .await
        .map_err(|err| anyhow!("{VENUE} chain {chain_id} YT {yt} pyIndexCurrent({block_tag}): {err}"))?;
    ensure!(
        raw.len() >= 32,
        "{VENUE} chain {chain_id} YT {yt} pyIndexCurrent({block_tag}) returned {} bytes",
        raw.len()
    );
    let py_index = BigUint::from_bytes_be(&raw[..32]);
    ensure!(
        !py_index.is_zero(),
        "{VENUE} chain {chain_id} YT {yt} pyIndexCurrent({block_tag}) returned 0"
    );
    Ok(py_index)
}

async fn seed_py_indices(
    rpc: &EvmRpcClient,
    chain_id: u64,
    yt_addresses: &[String],
) -> Result<HashMap<String, BigUint>> {
    let mut out = HashMap::with_capacity(yt_addresses.len());
    for yt in yt_addresses {
        out.insert(yt.clone(), fetch_py_index(rpc, chain_id, yt, "latest").await?);
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
async fn fetch_range_fills(
    rpc: &EvmRpcClient,
    chain_id: u64,
    limit_router: &str,
    yt_topic_words: &[String],
    targets_by_yt: &HashMap<String, Vec<WatchedTarget>>,
    py_indices: &mut HashMap<String, BigUint>,
    dedup: &mut Deduplicator,
    from_block: u64,
    to_block: u64,
) -> std::result::Result<Vec<DispatchedFill>, FillPollError> {
    let fill_logs: Vec<RpcLog> = rpc
        .rpc(
            "eth_getLogs",
            json!([{
                "address": limit_router,
                "fromBlock": format!("0x{from_block:x}"),
                "toBlock": format!("0x{to_block:x}"),
                "topics": [order_filled_v2_topic(), JsonValue::Null, JsonValue::Null, yt_topic_words],
            }]),
        )
        .await
        .with_context(|| {
            format!(
                "{VENUE} chain {chain_id} eth_getLogs(OrderFilledV2) {from_block}..={to_block} failed"
            )
        })
        .map_err(FillPollError::Transient)?;
    let received_ns = now_timestamp_ns()?;

    let mut raw_fills = Vec::new();
    let mut min_block = u64::MAX;
    let mut max_block = 0u64;
    let mut fill_yts = HashSet::new();
    for log in &fill_logs {
        if log.removed == Some(true) {
            continue;
        }
        let raw = decode_order_filled_v2(log)?;
        if !targets_by_yt.contains_key(&raw.yt_address) {
            continue;
        }
        min_block = min_block.min(raw.block_number);
        max_block = max_block.max(raw.block_number);
        fill_yts.insert(raw.yt_address.clone());
        raw_fills.push(raw);
    }
    if raw_fills.is_empty() {
        return Ok(Vec::new());
    }

    // Fetch YT.NewInterestIndex logs only on blocks that actually had fills,
    // keeping pyIndex exact with zero per-fill eth_call overhead.
    let mut yt_list: Vec<String> = fill_yts.into_iter().collect();
    yt_list.sort();
    let index_logs: Vec<RpcLog> = rpc
        .rpc(
            "eth_getLogs",
            json!([{
                "address": yt_list,
                "fromBlock": format!("0x{min_block:x}"),
                "toBlock": format!("0x{max_block:x}"),
                "topics": [yt_new_interest_index_topic()],
            }]),
        )
        .await
        .with_context(|| {
            format!(
                "{VENUE} chain {chain_id} eth_getLogs(NewInterestIndex) {min_block}..={max_block} failed"
            )
        })
        .map_err(FillPollError::Transient)?;

    let mut merged: Vec<((u64, u64, u64), BlockLog)> =
        Vec::with_capacity(raw_fills.len() + index_logs.len());
    for log in &index_logs {
        if log.removed == Some(true) {
            continue;
        }
        let block_number = parse_hex_u64(&log.block_number)?;
        let tx_index = parse_hex_u64(&log.transaction_index)?;
        let log_index = parse_hex_u64(&log.log_index)?;
        let (yt, py_index) = decode_new_interest_index(log)?;
        merged.push((
            (block_number, tx_index, log_index),
            BlockLog::NewIndex { yt, py_index },
        ));
    }
    for raw in raw_fills {
        let key = (raw.block_number, raw.transaction_index, raw.log_index);
        merged.push((key, BlockLog::Fill(raw)));
    }
    merged.sort_by_key(|(pos, _)| *pos);

    // If a YT's first fill in this block range was not preceded by a
    // NewInterestIndex event inside the range (for example, an AMM swap on an
    // earlier block already advanced _pyIndexStored), refresh pyIndexCurrent()
    // before normalizing so we never reuse a stale startup index.
    let mut first_fill_pos: HashMap<&str, (u64, u64, u64)> = HashMap::new();
    let mut first_index_pos: HashMap<&str, (u64, u64, u64)> = HashMap::new();
    for (pos, event) in &merged {
        match event {
            BlockLog::Fill(raw) => {
                first_fill_pos.entry(raw.yt_address.as_str()).or_insert(*pos);
            }
            BlockLog::NewIndex { yt, .. } => {
                first_index_pos.entry(yt.as_str()).or_insert(*pos);
            }
        }
    }
    for yt in &yt_list {
        let Some(&fill_pos) = first_fill_pos.get(yt.as_str()) else {
            continue;
        };
        let index_pos = first_index_pos.get(yt.as_str()).copied();
        let needs_refresh = index_pos.is_none_or(|idx_pos| fill_pos < idx_pos);
        if needs_refresh {
            let refreshed = if index_pos.is_some() && min_block > 0 {
                let prev_tag = format!("0x{:x}", min_block - 1);
                match fetch_py_index(rpc, chain_id, yt, &prev_tag).await {
                    Ok(idx) => idx,
                    Err(_) => fetch_py_index(rpc, chain_id, yt, "latest")
                        .await
                        .map_err(FillPollError::Transient)?,
                }
            } else {
                fetch_py_index(rpc, chain_id, yt, "latest")
                    .await
                    .map_err(FillPollError::Transient)?
            };
            py_indices.insert(yt.clone(), refreshed);
        }
    }

    let mut dispatched = Vec::new();
    for (_, event) in merged {
        match event {
            BlockLog::NewIndex { yt, py_index } => {
                py_indices.insert(yt, py_index);
            }
            BlockLog::Fill(raw) => {
                if !dedup.insert(raw.tx_hash.clone(), raw.log_index) {
                    continue;
                }
                let py_index = py_indices.get(&raw.yt_address).ok_or_else(|| {
                    anyhow!(
                        "{VENUE} chain {chain_id} missing pyIndex for YT {}",
                        raw.yt_address
                    )
                })?;
                let Some(targets) = targets_by_yt.get(&raw.yt_address) else {
                    continue;
                };
                for target in targets {
                    if let Some(fill) =
                        normalize_fill(&raw, py_index, target.pt_decimals, target.token_kind)?
                    {
                        dispatched.push(DispatchedFill {
                            target_index: target.target_index,
                            received_ns,
                            fill,
                        });
                    }
                }
            }
        }
    }
    Ok(dispatched)
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    fn word_u128_hex(v: u128) -> String {
        format!("{v:064x}")
    }

    fn word_addr_hex(addr: &str) -> String {
        let stripped = addr.strip_prefix("0x").unwrap_or(addr);
        format!("{:0>64}", stripped.to_ascii_lowercase())
    }

    fn make_fill_log(
        order_type: u8,
        yt: &str,
        token: &str,
        net_in: u128,
        net_out: u128,
        fee: u128,
        notional_vol: u128,
    ) -> RpcLog {
        let data = format!(
            "0x{}{}{}{}{}{}{}",
            word_addr_hex(token),
            word_u128_hex(net_in),
            word_u128_hex(net_out),
            word_u128_hex(fee),
            word_u128_hex(notional_vol),
            word_addr_hex("0x1111111111111111111111111111111111111111"),
            word_addr_hex("0x888888888889758f76e7103c6cbf23abbf58f946"),
        );
        RpcLog {
            address: Some(monte_venues::pendle_lob::LIMIT_ROUTER.to_owned()),
            topics: vec![
                order_filled_v2_topic().to_owned(),
                format!("0x{:064x}", 0xabcdu64),
                format!("0x{order_type:064x}"),
                format!("0x{}", word_addr_hex(yt)),
            ],
            data,
            block_number: "0x1971d2a".to_owned(),
            transaction_index: "0x1".to_owned(),
            log_index: "0x5".to_owned(),
            transaction_hash: "0x11e3d555061b4f7f9fd9b15079151d731253ed0c7042604a632165b2b515ebe2"
                .to_owned(),
            block_hash: None,
            block_timestamp: None,
            removed: Some(false),
            received_timestamp_ns: None,
        }
    }

    #[test]
    fn topic_matches_live_ethereum_order_filled_v2_signature() {
        assert_eq!(
            order_filled_v2_topic(),
            "0x338aa396bce529256f46f1d51f463cc5be80195004e47cf0a1527507d3840447"
        );
        assert_eq!(
            yt_new_interest_index_topic(),
            "0x71475f2f645813fdbebf53a58968008bff11ee21a58f01c5a9cc263d0bc4703d"
        );
    }

    #[test]
    fn decodes_live_ethereum_fills_across_all_order_types_including_6dec_usdc_zap() {
        // Real Ethereum tx 0x11e3d555.. (SY_FOR_YT, reUSD, pyIndex = 1.12140555e18)
        let log_sy_for_yt = make_fill_log(
            2,
            "0x953ef92d2fbfdb204f3004ed6e45a7a45e63b58d",
            "0x5086bf358635b81d8c47c66d1c8b9e567db70c72",
            45_106_703_764_823_732_833,
            1_539_356_106_768_126_166_989,
            1_408_086_326_041_086_120,
            1_327_595_712_244_199_306_073,
        );
        let raw = decode_order_filled_v2(&log_sy_for_yt).unwrap();
        let py_idx = BigUint::from(1_121_405_550_000_000_000u128);
        let pt = normalize_fill(&raw, &py_idx, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt = normalize_fill(&raw, &py_idx, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert_eq!(pt.side, Side::Buy);
        assert_eq!(yt.side, Side::Sell);
        assert!((pt.price - 0.967140).abs() < 1e-5, "pt={}", pt.price);
        assert!((yt.price - 0.032860).abs() < 1e-5, "yt={}", yt.price);
        assert!((pt.price + yt.price - 1.0).abs() < 1e-15);
        assert!((pt.size - 1539.356106768126).abs() < 1e-6);
        assert_eq!(pt.size, yt.size);
        assert_eq!(
            pt.trade_id,
            "0x11e3d555061b4f7f9fd9b15079151d731253ed0c7042604a632165b2b515ebe2:5"
        );

        // Real Ethereum tx 0x04485a2f.. (SY_FOR_YT with 6-dec USDC maker token zapped into 18-dec SY)
        let log_usdc_zap = make_fill_log(
            2,
            "0x1114c3a315c7c3fd183c4e7a11e4e46b53f32c8d",
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            19_917_901,
            724_080_377_626_580_422_122,
            544_244_897_162_915_065,
            642_327_605_516_935_621_358,
        );
        let raw_zap = decode_order_filled_v2(&log_usdc_zap).unwrap();
        let py_idx_zap = BigUint::from(1_096_266_720_000_000_000u128);
        let pt_zap = normalize_fill(&raw_zap, &py_idx_zap, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_zap = normalize_fill(&raw_zap, &py_idx_zap, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert!((pt_zap.price - 0.972492).abs() < 1e-5, "pt={}", pt_zap.price);
        assert!((yt_zap.price - 0.027508).abs() < 1e-5, "yt={}", yt_zap.price);

        // Real Ethereum tx 0x4122138e.. (SY_FOR_PT) -> PT Sell / YT Buy
        let log_sy_for_pt = make_fill_log(
            0,
            "0xe9f0c5c8d66652c5e83f395d09cd5187d9a82f86",
            "0x1aad217b8f78dba5e6693460e8470f8b1a3977f3",
            20_136_763_057_583_894_974,
            20_790_299_440_830_755_383,
            18_232_924_461_619_790,
            20_136_763_057_583_894_974,
        );
        let raw_s2p = decode_order_filled_v2(&log_sy_for_pt).unwrap();
        let one = BigUint::from(1_000_000_000_000_000_000u128);
        let pt_s2p = normalize_fill(&raw_s2p, &one, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_s2p = normalize_fill(&raw_s2p, &one, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert_eq!(pt_s2p.side, Side::Sell);
        assert_eq!(yt_s2p.side, Side::Buy);
        assert!((pt_s2p.price - 0.968565).abs() < 1e-5);

        // Real Ethereum tx 0x24e9d589.. (YT_FOR_SY) -> PT Sell / YT Buy
        let log_yt_for_sy = make_fill_log(
            3,
            "0xe9f0c5c8d66652c5e83f395d09cd5187d9a82f86",
            "0x1aad217b8f78dba5e6693460e8470f8b1a3977f3",
            30_453_175_541_243_978_731,
            974_398_427_334_634_572,
            26_676_292_061_894_862,
            29_478_777_113_909_344_129,
        );
        let raw_y2s = decode_order_filled_v2(&log_yt_for_sy).unwrap();
        let pt_y2s = normalize_fill(&raw_y2s, &one, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_y2s = normalize_fill(&raw_y2s, &one, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert_eq!(pt_y2s.side, Side::Sell);
        assert_eq!(yt_y2s.side, Side::Buy);
        assert!((pt_y2s.price - 0.968003).abs() < 1e-5);
        assert!((yt_y2s.price - 0.031997).abs() < 1e-5);

        // PT_FOR_SY (1) -> PT Buy / YT Sell
        let log_pt_for_sy = make_fill_log(
            1,
            "0xe9f0c5c8d66652c5e83f395d09cd5187d9a82f86",
            "0x1aad217b8f78dba5e6693460e8470f8b1a3977f3",
            100_000_000_000_000_000_000,
            98_500_000_000_000_000_000,
            50_000_000_000_000_000,
            98_500_000_000_000_000_000,
        );
        let raw_p2s = decode_order_filled_v2(&log_pt_for_sy).unwrap();
        let pt_p2s = normalize_fill(&raw_p2s, &one, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_p2s = normalize_fill(&raw_p2s, &one, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert_eq!(pt_p2s.side, Side::Buy);
        assert_eq!(yt_p2s.side, Side::Sell);
        assert!((pt_p2s.price - 0.985).abs() < 1e-12);
        assert!((yt_p2s.price - 0.015).abs() < 1e-12);
    }

    #[test]
    fn handles_large_256bit_fills_without_u128_overflow_and_skips_invalid_prices() {
        // 50,000,000 PT at 18 decimals (5e25): notional * pyIndex = 5e43 > u128::MAX (~3.4e38)
        let log_whale = make_fill_log(
            0,
            "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd",
            "0xd1279361528c3c4588506e1746f81175dfa5f64e",
            49_500_000_000_000_000_000_000_000,
            50_000_000_000_000_000_000_000_000,
            0,
            49_500_000_000_000_000_000_000_000,
        );
        let raw = decode_order_filled_v2(&log_whale).unwrap();
        let py_idx = BigUint::from(1_000_000_000_000_000_000u128);
        let pt = normalize_fill(&raw, &py_idx, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        assert!((pt.price - 0.99).abs() < 1e-12);
        assert!((pt.size - 50_000_000.0).abs() < 1e-6);

        // Unknown order type must error rather than mis-attributing side.
        let bad_type = make_fill_log(
            4,
            "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd",
            "0xd1279361528c3c4588506e1746f81175dfa5f64e",
            100,
            100,
            0,
            99,
        );
        assert!(decode_order_filled_v2(&bad_type).is_err());

        // Notional >= py_raw (price >= 1.0) is skipped cleanly.
        let bad_px = make_fill_log(
            0,
            "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd",
            "0xd1279361528c3c4588506e1746f81175dfa5f64e",
            100,
            100,
            0,
            100,
        );
        let raw_bad = decode_order_filled_v2(&bad_px).unwrap();
        assert!(
            normalize_fill(&raw_bad, &py_idx, 18, PendleTokenKind::Pt)
                .unwrap()
                .is_none()
        );
    }
}
