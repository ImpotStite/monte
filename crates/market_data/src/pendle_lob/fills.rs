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
//! - For direct SY settlements (`order.token == SY`) on `YT_FOR_SY` and
//!   `SY_FOR_YT`, `netOutputToMaker` / `netInputFromMaker` carry exact SY
//!   proceeds, so `yt_price = (sy_raw * pyIndex / 1e18) / py_raw` avoids the
//!   `(r - 1)` division rounding amplification in `notionalVolume`.
//! - For `SY_FOR_PT`, `PT_FOR_SY`, and routed non-SY settlements
//!   (`order.token != SY`), `notionalVolume` is denominated in SY, so
//!   `pt_price = (notionalVolume * pyIndex / 1e18) / py_raw` and
//!   `yt_price = 1 - pt_price`.
//! - `PendleYieldToken._pyIndexCurrent()` emits `NewInterestIndex` on the first
//!   fill of each block, so watching `NewInterestIndex` on fill blocks keeps
//!   `pyIndex` exact with zero per-fill `eth_call`s.

mod blocks;
mod catch_up;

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
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant, interval};

pub(super) use catch_up::CatchUp;

static ORDER_FILLED_V2_TOPIC: LazyLock<String> = LazyLock::new(|| {
    event_topic_hex(
        "OrderFilledV2(bytes32,uint8,address,address,uint256,uint256,uint256,uint256,address,address)",
    )
});

static SCALE_1E18: LazyLock<BigUint> =
    LazyLock::new(|| BigUint::from(1_000_000_000_000_000_000u128));

/// Number of recently published fill identities retained across shallow reorgs.
const DEDUP_CAPACITY: usize = 4_096;
/// Maximum canonical block history retained for shallow reorg detection.
const REORG_LOOKBACK: usize = 16;
/// RPC request timeout for `PendleLimitRouter` fill polling.
const RPC_TIMEOUT_SECS: u64 = 15;
/// Wait between attempts once a chain's RPC has failed at startup or for
/// longer than the silence limit.
const STALLED_RETRY: Duration = Duration::from_millis(if cfg!(test) { 100 } else { 10_000 });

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
    pub(crate) token: String,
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
    pub(super) block_ns: i64,
    pub(super) fill: NormalizedFill,
}

/// Per-instrument target metadata watched on one chain.
#[derive(Clone, Debug)]
pub(super) struct WatchedTarget {
    pub(super) target_index: usize,
    pub(super) sy_address: String,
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
    pub(super) ws_subscribe_timeout: Duration,
    pub(super) targets: Vec<WatchedTarget>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcBlockHeader {
    timestamp: String,
    number: String,
    hash: String,
    parent_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BlockHeader {
    timestamp_ns: i64,
    number: u64,
    hash: String,
    parent_hash: String,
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

    let words = abi_words(&log.data).map_err(|err| anyhow!("{VENUE} OrderFilledV2 data: {err}"))?;
    ensure!(
        words.len() >= 7,
        "{VENUE} OrderFilledV2 data expected at least 7 words, got {}",
        words.len()
    );
    ensure!(
        words[0][..12].iter().all(|&b| b == 0),
        "{VENUE} OrderFilledV2 token address word invalid"
    );
    let mut token_addr = [0u8; 20];
    token_addr.copy_from_slice(&words[0][12..32]);
    let token = address_hex(&token_addr);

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
        token,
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
///
/// For direct SY settlements (`raw.token == sy_address`) on `YT_FOR_SY` and
/// `SY_FOR_YT`, the YT price is computed directly from SY proceeds (`takeSy` /
/// `makeSy`) rather than `1 - notionalVolume / py_raw`, avoiding the `1 / (r - 1)`
/// truncation amplification in `LimitMathCore.calcYtForSy`. Routed settlements
/// (`raw.token != sy_address`) have non-SY token amounts on the maker leg and
/// therefore use SY-denominated `notionalVolume`.
pub(crate) fn normalize_fill(
    raw: &RawOrderFilledV2,
    py_index: &BigUint,
    sy_address: &str,
    pt_decimals: u8,
    token_kind: PendleTokenKind,
) -> Result<Option<NormalizedFill>> {
    let py_raw = if raw.order_type.maker_receives_py() {
        &raw.net_output_to_maker
    } else {
        &raw.net_input_from_maker
    };
    if py_raw.is_zero() || py_index.is_zero() {
        return Ok(None);
    }

    let denominator = py_raw * &*SCALE_1E18;
    let direct_sy_yt = matches!(
        raw.order_type,
        LimitOrderType::YtForSy | LimitOrderType::SyForYt
    ) && raw.token.eq_ignore_ascii_case(sy_address);

    let (pt_price, yt_price) = if direct_sy_yt {
        let sy_raw = match raw.order_type {
            LimitOrderType::YtForSy => &raw.net_output_to_maker,
            LimitOrderType::SyForYt => &raw.net_input_from_maker,
            _ => unreachable!(),
        };
        if sy_raw.is_zero() {
            return Ok(None);
        }
        let yt_num = sy_raw * py_index;
        if yt_num >= denominator {
            return Ok(None);
        }
        let yt_px = Ratio::new(yt_num.clone(), denominator.clone())
            .to_f64()
            .context("invalid Pendle LOB YT fill price")?
            .min(1.0_f64.next_down());
        let pt_px = Ratio::new(&denominator - &yt_num, denominator)
            .to_f64()
            .context("invalid Pendle LOB PT fill price")?
            .min(1.0_f64.next_down());
        (pt_px, yt_px)
    } else {
        if raw.notional_volume.is_zero() {
            return Ok(None);
        }
        let pt_num = &raw.notional_volume * py_index;
        if pt_num >= denominator {
            return Ok(None);
        }
        let pt_px = Ratio::new(pt_num.clone(), denominator.clone())
            .to_f64()
            .context("invalid Pendle LOB PT fill price")?
            .min(1.0_f64.next_down());
        let yt_px = Ratio::new(&denominator - &pt_num, denominator)
            .to_f64()
            .context("invalid Pendle LOB YT fill price")?
            .min(1.0_f64.next_down());
        (pt_px, yt_px)
    };

    if !(pt_price > 0.0 && pt_price < 1.0 && yt_price > 0.0 && yt_price < 1.0) {
        return Ok(None);
    }

    let scale = 10_f64.powi(i32::from(pt_decimals));
    let size = py_raw.to_f64().context("invalid Pendle LOB fill size")? / scale;
    if !size.is_finite() || size <= 0.0 {
        return Ok(None);
    }

    let price = match token_kind {
        PendleTokenKind::Pt => pt_price,
        PendleTokenKind::Yt => yt_price,
    };
    Ok(Some(NormalizedFill {
        side: raw.order_type.aggressor_side(token_kind),
        price,
        size,
        trade_id: format!("{}:{}", raw.tx_hash, raw.log_index),
    }))
}

// A reorg can move a transaction behind unrelated logs. Match the event
// content within the transaction, including its occurrence number when a
// transaction emits identical fills. Keep the block log index for tradeId.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct FillEvent {
    tx_hash: String,
    topics: Vec<String>,
    data: String,
}

type FillIdentity = (Arc<FillEvent>, usize);

struct Deduplicator {
    order: VecDeque<FillIdentity>,
    seen: HashSet<FillIdentity>,
}

impl Deduplicator {
    fn new() -> Self {
        Self {
            order: VecDeque::with_capacity(DEDUP_CAPACITY),
            seen: HashSet::with_capacity(DEDUP_CAPACITY),
        }
    }

    fn insert(&mut self, key: FillIdentity) -> bool {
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
    Fill(RawOrderFilledV2, FillIdentity),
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

/// Whether a chain's fill cursor is advancing.
///
/// Fills stay on chain, so a watcher waits out an RPC outage and resumes from
/// its cursor. Exiting would also stop the books of every chain, and Pendle
/// never sends a missed book again.
struct Progress {
    chain_id: u64,
    silence_limit: Duration,
    last: Instant,
    stalled: bool,
}

impl Progress {
    fn new(cfg: &ChainFillConfig) -> Self {
        Self {
            chain_id: cfg.chain_id,
            silence_limit: cfg.silence_limit,
            last: Instant::now(),
            stalled: false,
        }
    }

    fn advanced(&mut self, block: u64) {
        if self.stalled {
            eprintln!(
                "{VENUE} chain {} fills resumed at block {block} after {:?}",
                self.chain_id,
                self.last.elapsed()
            );
        }
        self.last = Instant::now();
        self.stalled = false;
    }

    /// Report a failed poll, and slow down once the cursor has stalled.
    async fn failed(&mut self, err: &anyhow::Error) {
        if self.last.elapsed() <= self.silence_limit {
            eprintln!("{err:#}; retrying on next poll tick");
            return;
        }
        self.stalled = true;
        eprintln!(
            "{err:#}; {VENUE} chain {} fills stalled for {:?}, books keep recording; \
             retrying in {STALLED_RETRY:?}",
            self.chain_id,
            self.last.elapsed()
        );
        tokio::time::sleep(STALLED_RETRY).await;
    }
}

/// Repeat a startup call until the chain's RPC answers.
async fn until_ok<T, F: Future<Output = Result<T>>>(call: impl Fn() -> F) -> T {
    loop {
        match call().await {
            Ok(value) => return value,
            Err(err) => {
                eprintln!(
                    "{err:#}; fills not started, books keep recording; retrying in {STALLED_RETRY:?}"
                );
                tokio::time::sleep(STALLED_RETRY).await;
            }
        }
    }
}

/// Spawn one background fill watcher per configured chain. Any fatal error,
/// such as an RPC for the wrong chain, is delivered on the returned channel so
/// the recorder exits fail-closed. An RPC that is down is not fatal. With
/// `catch_up`, each also recovers the fills that earlier runs missed.
pub(super) fn spawn_fill_watchers(
    chains: Vec<ChainFillConfig>,
    catch_up: Option<CatchUp>,
) -> Option<mpsc::Receiver<Result<Vec<DispatchedFill>>>> {
    if chains.is_empty() {
        return None;
    }
    let (tx, rx) = mpsc::channel(256);
    for chain in chains {
        let tx = tx.clone();
        let catch_up = catch_up.clone();
        tokio::spawn(async move {
            if let Err(err) = watch_chain_fills(chain, catch_up, &tx).await {
                let _ = tx.send(Err(err)).await;
            }
        });
    }
    Some(rx)
}

async fn fetch_block_header(
    rpc: &EvmRpcClient,
    chain_id: u64,
    tag: &str,
) -> Result<Option<BlockHeader>> {
    let raw: Option<RpcBlockHeader> = rpc
        .rpc("eth_getBlockByNumber", json!([tag, false]))
        .await
        .with_context(|| format!("{VENUE} chain {chain_id} eth_getBlockByNumber({tag}) failed"))?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    Ok(Some(BlockHeader {
        timestamp_ns: parse_hex_u64(&raw.timestamp)?
            .checked_mul(1_000_000_000)
            .and_then(|ns| i64::try_from(ns).ok())
            .context("invalid block timestamp")?,
        number: parse_hex_u64(&raw.number)?,
        hash: raw.hash.to_ascii_lowercase(),
        parent_hash: raw.parent_hash.to_ascii_lowercase(),
    }))
}

fn record_canonical_block(
    canonical_blocks: &mut VecDeque<(u64, String)>,
    number: u64,
    hash: String,
) {
    while canonical_blocks.back().is_some_and(|(n, _)| *n >= number) {
        canonical_blocks.pop_back();
    }
    canonical_blocks.push_back((number, hash));
    while canonical_blocks.len() > REORG_LOOKBACK {
        canonical_blocks.pop_front();
    }
}

fn truncate_canonical_blocks(
    canonical_blocks: &mut VecDeque<(u64, String)>,
    ancestor: Option<u64>,
) {
    match ancestor {
        Some(anc) => {
            while canonical_blocks.back().is_some_and(|(n, _)| *n > anc) {
                canonical_blocks.pop_back();
            }
        }
        None => canonical_blocks.clear(),
    }
}

/// Compare the HTTP endpoint's latest block against our tracked canonical block
/// history to detect normal progression, same-height replacement blocks, and
/// shallow reorgs.
///
/// Returns `Ok(None)` when `http_head` is already committed with the same hash,
/// or `Ok(Some((scan_from, keep_ancestor)))` with the inclusive block height to
/// start scanning from and the highest verified ancestor to retain.
async fn resolve_scan_start(
    rpc: &EvmRpcClient,
    chain_id: u64,
    canonical_blocks: &VecDeque<(u64, String)>,
    http_head: &BlockHeader,
) -> std::result::Result<Option<(u64, Option<u64>)>, FillPollError> {
    let Some((last_block, last_hash)) = canonical_blocks.back() else {
        return Ok(Some((http_head.number, None)));
    };
    if http_head.number == *last_block && http_head.hash == *last_hash {
        return Ok(None);
    }
    if http_head.number == *last_block + 1 && http_head.parent_hash == *last_hash {
        return Ok(Some((*last_block + 1, Some(*last_block))));
    }

    for &(num, ref hash) in canonical_blocks.iter().rev() {
        if num > http_head.number {
            continue;
        }
        let matches = if num == http_head.number {
            hash == &http_head.hash
        } else if num + 1 == http_head.number {
            hash == &http_head.parent_hash
        } else {
            let tag = format!("0x{num:x}");
            let Some(hdr) = fetch_block_header(rpc, chain_id, &tag)
                .await
                .map_err(FillPollError::Transient)?
            else {
                return Err(FillPollError::Transient(anyhow!(
                    "{VENUE} chain {chain_id} eth_getBlockByNumber({tag}) returned null during reorg check"
                )));
            };
            hdr.hash == *hash
        };
        if matches {
            if num == http_head.number {
                return Ok(None);
            }
            return Ok(Some((num + 1, Some(num))));
        }
    }

    let floor = canonical_blocks
        .front()
        .map(|(n, _)| *n)
        .unwrap_or(http_head.number)
        .min(http_head.number);
    Ok(Some((floor, None)))
}

async fn watch_chain_fills(
    cfg: ChainFillConfig,
    catch_up: Option<CatchUp>,
    tx: &mpsc::Sender<Result<Vec<DispatchedFill>>>,
) -> Result<()> {
    let rpc = EvmRpcClient::new(cfg.http_url.clone(), cfg.ws_url.clone(), RPC_TIMEOUT_SECS)?;
    let chain_hex: String = until_ok(|| async {
        rpc.rpc("eth_chainId", json!([]))
            .await
            .with_context(|| format!("{VENUE} chain {} eth_chainId failed", cfg.chain_id))
    })
    .await;
    let rpc_chain_id = parse_hex_u64(&chain_hex)?;
    ensure!(
        rpc_chain_id == cfg.chain_id,
        "{VENUE} fill RPC returned chainId {rpc_chain_id}, expected {}",
        cfg.chain_id
    );

    let code: String = until_ok(|| async {
        rpc.rpc("eth_getCode", json!([&cfg.limit_router, "latest"]))
            .await
            .with_context(|| {
                format!(
                    "{VENUE} chain {} eth_getCode({}) failed",
                    cfg.chain_id, cfg.limit_router
                )
            })
    })
    .await;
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

    let start_header = until_ok(|| async {
        fetch_block_header(&rpc, cfg.chain_id, "latest")
            .await?
            .ok_or_else(|| {
                anyhow!(
                    "{VENUE} chain {} initial eth_getBlockByNumber(latest) returned null",
                    cfg.chain_id
                )
            })
    })
    .await;
    let mut catch_up = catch_up.map(|catch_up| catch_up::ChainCatchUp {
        catch_up,
        cfg: cfg.clone(),
        rpc: rpc.clone(),
        yt_topic_words: yt_topic_words.clone(),
        targets_by_yt: targets_by_yt.clone(),
        start_block: start_header.number,
        start_hash: start_header.hash.clone(),
    });
    let settled = start_header.number + REORG_LOOKBACK as u64;
    let mut canonical_blocks = VecDeque::with_capacity(REORG_LOOKBACK);
    canonical_blocks.push_back((start_header.number, start_header.hash));

    let mut py_indices = until_ok(|| seed_py_indices(&rpc, cfg.chain_id, &yt_addresses)).await;
    let mut dedup = Deduplicator::new();
    let mut progress = Progress::new(&cfg);
    let mut pending_head: Option<u64> = None;

    let mut ws_sub = if rpc.has_websocket() {
        match tokio::time::timeout(cfg.ws_subscribe_timeout, rpc.subscribe(json!(["newHeads"])))
            .await
        {
            Ok(Ok(sub)) => Some(sub),
            Ok(Err(err)) => {
                eprintln!(
                    "{VENUE} chain {} eth_subscribe(newHeads) failed ({err:#}); continuing with HTTP polling",
                    cfg.chain_id
                );
                None
            }
            Err(_) => {
                eprintln!(
                    "{VENUE} chain {} eth_subscribe(newHeads) timed out after {:?}; continuing with HTTP polling",
                    cfg.chain_id, cfg.ws_subscribe_timeout
                );
                None
            }
        }
    } else {
        None
    };

    let mut poll = interval(cfg.poll_interval);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        let should_poll = if let Some((ws, sub_id)) = ws_sub.as_mut() {
            tokio::select! {
                // A quiet socket is normal. Give HTTP a chance to report
                // progress before deciding whether outstanding work stalled.
                _ = poll.tick() => true,
                frame = ws.next() => {
                    let parsed = match frame {
                        Some(Ok(msg)) => parse_new_head_message(msg, sub_id),
                        Some(Err(err)) => Err(err).context(format!(
                            "{VENUE} chain {} newHeads websocket read failed",
                            cfg.chain_id
                        )),
                        None => Err(anyhow!(
                            "{VENUE} chain {} newHeads websocket closed",
                            cfg.chain_id
                        )),
                    };
                    match parsed {
                        Ok(Some(ws_head)) => {
                            pending_head = Some(pending_head.map_or(ws_head, |cur| cur.max(ws_head)));
                            true
                        }
                        Ok(None) => false,
                        Err(err) => {
                            eprintln!(
                                "{err:#}; dropping newHeads websocket and continuing with HTTP polling"
                            );
                            ws_sub = None;
                            true
                        }
                    }
                }
            }
        } else {
            poll.tick().await;
            true
        };

        if !should_poll {
            continue;
        }

        let http_head = match fetch_block_header(&rpc, cfg.chain_id, "latest").await {
            Ok(Some(hdr)) => hdr,
            Ok(None) => {
                let err = anyhow!(
                    "{VENUE} chain {} eth_getBlockByNumber(latest) returned null",
                    cfg.chain_id
                );
                progress.failed(&err).await;
                continue;
            }
            Err(err) => {
                progress.failed(&err).await;
                continue;
            }
        };

        if http_head.number >= settled
            && let Some(catch_up) = catch_up.take()
        {
            tokio::spawn(catch_up.run(tx.clone()));
        }

        // Remember work announced by either transport. A stale HTTP
        // replica returning the committed height cannot erase a failed scan.
        pending_head = Some(pending_head.map_or(http_head.number, |n| n.max(http_head.number)));

        let scan_plan =
            match resolve_scan_start(&rpc, cfg.chain_id, &canonical_blocks, &http_head).await {
                Ok(plan) => plan,
                Err(FillPollError::Fatal(err)) => return Err(err),
                Err(FillPollError::Transient(err)) => {
                    progress.failed(&err).await;
                    continue;
                }
            };

        let Some((scan_from, mut rewind_ancestor)) = scan_plan else {
            if pending_head.is_some_and(|w| w > http_head.number) {
                if progress.last.elapsed() > cfg.silence_limit {
                    let err = anyhow!(
                        "{VENUE} chain {} HTTP head {} lagged observed head {:?} past silence limit {:?}",
                        cfg.chain_id,
                        http_head.number,
                        pending_head,
                        cfg.silence_limit
                    );
                    progress.failed(&err).await;
                }
            } else {
                pending_head = None;
                progress.advanced(http_head.number);
            }
            continue;
        };

        let mut from = scan_from;
        let mut applied_rewind = false;
        while from <= http_head.number {
            let to = (from + cfg.max_block_range - 1).min(http_head.number);
            let expected_parent = canonical_blocks
                .iter()
                .rev()
                .find(|(height, _)| height.checked_add(1) == Some(from))
                .map(|(_, hash)| hash.as_str());
            let expected_to_hash = (to == http_head.number).then_some(http_head.hash.as_str());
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
                expected_parent,
                expected_to_hash,
            )
            .await
            {
                Ok((fills, to_header)) => {
                    if !applied_rewind {
                        truncate_canonical_blocks(&mut canonical_blocks, rewind_ancestor.take());
                        applied_rewind = true;
                    }
                    record_canonical_block(&mut canonical_blocks, to_header.number, to_header.hash);
                    // A moving WS head can stay ahead even as every scan
                    // succeeds. Only a lack of cursor progress is silence.
                    progress.advanced(to_header.number);
                    if pending_head.is_some_and(|w| to_header.number >= w) {
                        pending_head = None;
                    }
                    if !fills.is_empty() && tx.send(Ok(fills)).await.is_err() {
                        return Ok(());
                    }
                    from = to + 1;
                }
                Err(FillPollError::Fatal(err)) => return Err(err),
                Err(FillPollError::Transient(err)) => {
                    progress.failed(&err).await;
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
    block_tag: JsonValue,
) -> Result<BigUint> {
    let views = RpcViews::new(rpc.clone(), block_tag.clone());
    let raw = view(&views, yt, "pyIndexCurrent()", &[])
        .await
        .map_err(|err| {
            anyhow!("{VENUE} chain {chain_id} YT {yt} pyIndexCurrent({block_tag}): {err}")
        })?;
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
        out.insert(
            yt.clone(),
            fetch_py_index(rpc, chain_id, yt, json!("latest")).await?,
        );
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
    expected_parent: Option<&str>,
    expected_to_hash: Option<&str>,
) -> std::result::Result<(Vec<DispatchedFill>, BlockHeader), FillPollError> {
    let headers = blocks::headers(
        rpc,
        chain_id,
        from_block,
        to_block,
        expected_parent,
        expected_to_hash,
    )
    .await
    .map_err(FillPollError::Transient)?;
    let to_header = headers[&to_block].clone();
    let fill_logs = blocks::logs(
        rpc,
        chain_id,
        &headers,
        from_block..=to_block,
        json!({
            "address": limit_router,
            "topics": [order_filled_v2_topic(), JsonValue::Null, JsonValue::Null, yt_topic_words],
        }),
    )
    .await
    .map_err(FillPollError::Transient)?;

    let mut occurrences = HashMap::new();
    let mut positions = HashSet::new();
    let mut raw_fills = Vec::new();
    let mut min_block = u64::MAX;
    let mut max_block = 0u64;
    let mut fill_yts = HashSet::new();
    for log in fill_logs {
        let raw = decode_order_filled_v2(&log)?;
        if !targets_by_yt.contains_key(&raw.yt_address)
            || !positions.insert((raw.block_number, raw.log_index))
        {
            continue;
        }
        let event = Arc::new(FillEvent {
            tx_hash: raw.tx_hash.clone(),
            topics: log.topics.iter().map(|s| s.to_ascii_lowercase()).collect(),
            data: log.data.to_ascii_lowercase(),
        });
        let count = occurrences.entry(event.clone()).or_insert(0);
        *count += 1;
        min_block = min_block.min(raw.block_number);
        max_block = max_block.max(raw.block_number);
        fill_yts.insert(raw.yt_address.clone());
        raw_fills.push((raw, (event, *count)));
    }
    if raw_fills.is_empty() {
        return Ok((Vec::new(), to_header));
    }

    // Include intervening blocks: the index can change between fills.
    let mut yt_list: Vec<String> = fill_yts.into_iter().collect();
    yt_list.sort();
    let index_logs = blocks::logs(
        rpc,
        chain_id,
        &headers,
        min_block..=max_block,
        json!({"address": yt_list, "topics": [yt_new_interest_index_topic()]}),
    )
    .await
    .map_err(FillPollError::Transient)?;

    let mut merged: Vec<((u64, u64, u64), BlockLog)> =
        Vec::with_capacity(raw_fills.len() + index_logs.len());
    for log in &index_logs {
        let block_number = parse_hex_u64(&log.block_number)?;
        let tx_index = parse_hex_u64(&log.transaction_index)?;
        let log_index = parse_hex_u64(&log.log_index)?;
        let (yt, py_index) = decode_new_interest_index(log)?;
        merged.push((
            (block_number, tx_index, log_index),
            BlockLog::NewIndex { yt, py_index },
        ));
    }
    for (raw, identity) in raw_fills {
        let key = (raw.block_number, raw.transaction_index, raw.log_index);
        merged.push((key, BlockLog::Fill(raw, identity)));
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
            BlockLog::Fill(raw, _) => {
                first_fill_pos
                    .entry(raw.yt_address.as_str())
                    .or_insert(*pos);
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
            // Use the same fork as the logs. If an index update follows
            // this fill, read state before the first block in the range.
            let first = &headers[&min_block];
            let hash = if index_pos.is_some() && min_block > 0 {
                &first.parent_hash
            } else {
                &first.hash
            };
            let tag = json!({"blockHash": hash, "requireCanonical": true});
            let refreshed = fetch_py_index(rpc, chain_id, yt, tag)
                .await
                .map_err(FillPollError::Transient)?;
            py_indices.insert(yt.clone(), refreshed);
        }
    }

    // Timestamp after all fill and index RPCs finish; App::run_loop also
    // enforces a lower bound at the last rotation cutoff before archiving.
    let received_ns = now_timestamp_ns()?;
    let mut dispatched = Vec::new();
    for (_, event) in merged {
        match event {
            BlockLog::NewIndex { yt, py_index } => {
                py_indices.insert(yt, py_index);
            }
            BlockLog::Fill(raw, identity) => {
                if !dedup.insert(identity) {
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
                    if let Some(fill) = normalize_fill(
                        &raw,
                        py_index,
                        &target.sy_address,
                        target.pt_decimals,
                        target.token_kind,
                    )? {
                        dispatched.push(DispatchedFill {
                            target_index: target.target_index,
                            received_ns,
                            block_ns: headers[&raw.block_number].timestamp_ns,
                            fill,
                        });
                    }
                }
            }
        }
    }
    Ok((dispatched, to_header))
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
        // Real Ethereum tx 0x11e3d555.. (SY_FOR_YT, direct SY settlement, reUSD, pyIndex = 1.12140555e18)
        let reusd_sy = "0x5086bf358635b81d8c47c66d1c8b9e567db70c72";
        let log_sy_for_yt = make_fill_log(
            2,
            "0x953ef92d2fbfdb204f3004ed6e45a7a45e63b58d",
            reusd_sy,
            45_106_703_764_823_732_833,
            1_539_356_106_768_126_166_989,
            1_408_086_326_041_086_120,
            1_327_595_712_244_199_306_073,
        );
        let raw = decode_order_filled_v2(&log_sy_for_yt).unwrap();
        let py_idx = BigUint::from(1_121_405_550_000_000_000u128);
        let pt = normalize_fill(&raw, &py_idx, reusd_sy, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt = normalize_fill(&raw, &py_idx, reusd_sy, 18, PendleTokenKind::Yt)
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
        let other_sy = "0x2222222222222222222222222222222222222222";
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
        let pt_zap = normalize_fill(&raw_zap, &py_idx_zap, other_sy, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_zap = normalize_fill(&raw_zap, &py_idx_zap, other_sy, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert!(
            (pt_zap.price - 0.972492).abs() < 1e-5,
            "pt={}",
            pt_zap.price
        );
        assert!(
            (yt_zap.price - 0.027508).abs() < 1e-5,
            "yt={}",
            yt_zap.price
        );

        // Real Ethereum tx 0x4122138e.. (SY_FOR_PT) -> PT Sell / YT Buy
        let sy3 = "0x1aad217b8f78dba5e6693460e8470f8b1a3977f3";
        let log_sy_for_pt = make_fill_log(
            0,
            "0xe9f0c5c8d66652c5e83f395d09cd5187d9a82f86",
            sy3,
            20_136_763_057_583_894_974,
            20_790_299_440_830_755_383,
            18_232_924_461_619_790,
            20_136_763_057_583_894_974,
        );
        let raw_s2p = decode_order_filled_v2(&log_sy_for_pt).unwrap();
        let one = BigUint::from(1_000_000_000_000_000_000u128);
        let pt_s2p = normalize_fill(&raw_s2p, &one, sy3, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_s2p = normalize_fill(&raw_s2p, &one, sy3, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert_eq!(pt_s2p.side, Side::Sell);
        assert_eq!(yt_s2p.side, Side::Buy);
        assert!((pt_s2p.price - 0.968565).abs() < 1e-5);

        // Real Ethereum tx 0x24e9d589.. (YT_FOR_SY, direct SY settlement) -> PT Sell / YT Buy
        let log_yt_for_sy = make_fill_log(
            3,
            "0xe9f0c5c8d66652c5e83f395d09cd5187d9a82f86",
            sy3,
            30_453_175_541_243_978_731,
            974_398_427_334_634_572,
            26_676_292_061_894_862,
            29_478_777_113_909_344_129,
        );
        let raw_y2s = decode_order_filled_v2(&log_yt_for_sy).unwrap();
        let pt_y2s = normalize_fill(&raw_y2s, &one, sy3, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_y2s = normalize_fill(&raw_y2s, &one, sy3, 18, PendleTokenKind::Yt)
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
            sy3,
            100_000_000_000_000_000_000,
            98_500_000_000_000_000_000,
            50_000_000_000_000_000,
            98_500_000_000_000_000_000,
        );
        let raw_p2s = decode_order_filled_v2(&log_pt_for_sy).unwrap();
        let pt_p2s = normalize_fill(&raw_p2s, &one, sy3, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        let yt_p2s = normalize_fill(&raw_p2s, &one, sy3, 18, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        assert_eq!(pt_p2s.side, Side::Buy);
        assert_eq!(yt_p2s.side, Side::Sell);
        assert!((pt_p2s.price - 0.985).abs() < 1e-12);
        assert!((yt_p2s.price - 0.015).abs() < 1e-12);
    }

    #[test]
    fn small_direct_sy_yt_for_sy_avoids_notional_volume_rounding_amplification() {
        // 6-decimal market: 1,000,000 raw YT, pyIndex = 1e18, r = 1.0001e18.
        // LimitMathCore.calcYtForSy floors takeSy to 99 and computes
        // notionalVolume = 99 / 0.0001 = 990,000 (which would imply YT = 0.01
        // via 1 - notional/yt, a 101x error vs direct SY proceeds 99/1,000,000).
        let sy_addr = "0x3333333333333333333333333333333333333333";
        let yt_addr = "0x4444444444444444444444444444444444444444";
        let one = BigUint::from(1_000_000_000_000_000_000u128);

        let direct_log = make_fill_log(3, yt_addr, sy_addr, 1_000_000, 99, 0, 990_000);
        let raw_direct = decode_order_filled_v2(&direct_log).unwrap();
        let yt_direct = normalize_fill(&raw_direct, &one, sy_addr, 6, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        let pt_direct = normalize_fill(&raw_direct, &one, sy_addr, 6, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        assert!(
            (yt_direct.price - 0.000099).abs() < 1e-12,
            "yt={}",
            yt_direct.price
        );
        assert!(
            (pt_direct.price - 0.999901).abs() < 1e-12,
            "pt={}",
            pt_direct.price
        );
        assert!((yt_direct.size - 1.0).abs() < 1e-12);

        // Routed non-SY YT_FOR_SY settlement: netOutputToMaker is in an arbitrary
        // output token (e.g. 18-dec token != SY) and must NOT be treated as SY.
        let routed_token = "0x5555555555555555555555555555555555555555";
        let routed_log = make_fill_log(
            3,
            yt_addr,
            routed_token,
            100_000_000,                   // 100 YT (6 dec)
            5_000_000_000_000_000_000u128, // 5e18 routed 18-dec output token
            0,
            95_000_000, // 95 SY notional (6 dec) -> PT 0.95 / YT 0.05
        );
        let raw_routed = decode_order_filled_v2(&routed_log).unwrap();
        let yt_routed = normalize_fill(&raw_routed, &one, sy_addr, 6, PendleTokenKind::Yt)
            .unwrap()
            .unwrap();
        let pt_routed = normalize_fill(&raw_routed, &one, sy_addr, 6, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        assert!(
            (pt_routed.price - 0.95).abs() < 1e-12,
            "pt={}",
            pt_routed.price
        );
        assert!(
            (yt_routed.price - 0.05).abs() < 1e-12,
            "yt={}",
            yt_routed.price
        );
    }

    #[test]
    fn handles_large_256bit_fills_without_u128_overflow_and_skips_invalid_prices() {
        // 50,000,000 PT at 18 decimals (5e25): notional * pyIndex = 5e43 > u128::MAX (~3.4e38)
        let sy = "0xd1279361528c3c4588506e1746f81175dfa5f64e";
        let log_whale = make_fill_log(
            0,
            "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd",
            sy,
            49_500_000_000_000_000_000_000_000,
            50_000_000_000_000_000_000_000_000,
            0,
            49_500_000_000_000_000_000_000_000,
        );
        let raw = decode_order_filled_v2(&log_whale).unwrap();
        let py_idx = BigUint::from(1_000_000_000_000_000_000u128);
        let pt = normalize_fill(&raw, &py_idx, sy, 18, PendleTokenKind::Pt)
            .unwrap()
            .unwrap();
        assert!((pt.price - 0.99).abs() < 1e-12);
        assert!((pt.size - 50_000_000.0).abs() < 1e-6);

        // Unknown order type must error rather than mis-attributing side.
        let bad_type = make_fill_log(
            4,
            "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd",
            sy,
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
            sy,
            100,
            100,
            0,
            100,
        );
        let raw_bad = decode_order_filled_v2(&bad_px).unwrap();
        assert!(
            normalize_fill(&raw_bad, &py_idx, sy, 18, PendleTokenKind::Pt)
                .unwrap()
                .is_none()
        );
    }
}
