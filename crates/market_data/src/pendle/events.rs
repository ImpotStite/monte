//! Decoding and intra-transaction correlation of Pendle V2 `PendleMarket` and
//! `PendleYieldToken` logs.
//!
//! In `PendleMarketV7.sol`:
//! 1. `_writeState` emits `UpdateImpliedRate` **before** `Swap`, `Mint`, or
//!    `Burn` within the same call.
//! 2. During a YT flash-swap (`swapSyForExactYt` / `swapExactYtForSy`), the
//!    router executes `YT.mintPY` (`YT.Mint`) or `YT.redeemPY` (`YT.Burn`)
//!    inside `swapCallback`, strictly between `UpdateImpliedRate` and `Swap`.
//! 3. `YT.pyIndexCurrent()` emits `NewInterestIndex(uint256 indexed newIndex)`
//!    whenever `pyIndex` advances.
//!
//! Correlating logs per `(market, tx_hash)` in ascending `log_index` order
//! attaches the preceding `UpdateImpliedRate` to its `Swap`/`Mint`/`Burn` (so
//! reserves and implied rate update atomically) and distinguishes YT
//! flash-swaps from pure PT swaps even inside multi-step zap transactions.

use crate::clmm::EventContext;
use crate::evm_rpc::{RpcLog, parse_hex_u64};
use anyhow::{Context, Result, anyhow, ensure};
use monte_venues::evm::abi::{abi_words, event_topic_hex};
use monte_venues::evm::hex::{address_hex, decode_hex_data};
use monte_venues::evm::market_definition::word_u128;
use monte_venues::pendle::definition::word_i128;
use std::collections::BTreeMap;
use std::sync::LazyLock;

static MARKET_SWAP_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Swap(address,address,int256,int256,uint256,uint256)"));
static MARKET_MINT_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Mint(address,uint256,uint256,uint256)"));
static MARKET_BURN_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Burn(address,address,uint256,uint256,uint256)"));
static MARKET_UPDATE_IMPLIED_RATE_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("UpdateImpliedRate(uint256,uint256)"));

static YT_MINT_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Mint(address,address,address,uint256,uint256)"));
static YT_BURN_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Burn(address,address,uint256,uint256)"));
static YT_NEW_INTEREST_INDEX_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("NewInterestIndex(uint256)"));

pub(crate) fn market_swap_topic() -> &'static str {
    &MARKET_SWAP_TOPIC
}

pub(crate) fn market_mint_topic() -> &'static str {
    &MARKET_MINT_TOPIC
}

pub(crate) fn market_burn_topic() -> &'static str {
    &MARKET_BURN_TOPIC
}

pub(crate) fn market_update_implied_rate_topic() -> &'static str {
    &MARKET_UPDATE_IMPLIED_RATE_TOPIC
}

pub(crate) fn yt_mint_topic() -> &'static str {
    &YT_MINT_TOPIC
}

pub(crate) fn yt_burn_topic() -> &'static str {
    &YT_BURN_TOPIC
}

pub(crate) fn yt_new_interest_index_topic() -> &'static str {
    &YT_NEW_INTEREST_INDEX_TOPIC
}

/// One decoded, correlated Pendle pool event ready to archive and apply to a book.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PendleEvent {
    Swap {
        caller: String,
        receiver: String,
        net_pt_out: i128,
        net_sy_out: i128,
        net_sy_fee: u128,
        net_sy_to_reserve: u128,
        last_ln_implied_rate: Option<u128>,
        is_yt_trade: bool,
        /// YT traded when it is less than the pool's PT: a direct swap
        /// between PT and YT, whose rest is a PT trade.
        yt_amount: Option<u128>,
    },
    Mint {
        receiver: String,
        net_lp_minted: u128,
        net_sy_used: u128,
        net_pt_used: u128,
        last_ln_implied_rate: Option<u128>,
    },
    Burn {
        receiver_sy: String,
        receiver_pt: String,
        net_lp_burned: u128,
        net_sy_out: u128,
        net_pt_out: u128,
        last_ln_implied_rate: Option<u128>,
    },
    UpdateImpliedRate {
        ln_implied_rate: u128,
    },
    NewInterestIndex {
        py_index: u128,
    },
}

/// One raw log from either `PendleMarket` or `PendleYT`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum RawPoolLog {
    MarketSwap {
        caller: String,
        receiver: String,
        net_pt_out: i128,
        net_sy_out: i128,
        net_sy_fee: u128,
        net_sy_to_reserve: u128,
    },
    MarketMint {
        receiver: String,
        net_lp_minted: u128,
        net_sy_used: u128,
        net_pt_used: u128,
    },
    MarketBurn {
        receiver_sy: String,
        receiver_pt: String,
        net_lp_burned: u128,
        net_sy_out: u128,
        net_pt_out: u128,
    },
    MarketUpdateImpliedRate {
        ln_implied_rate: u128,
    },
    YtMint {
        amount_py_out: u128,
    },
    YtBurn {
        amount_py_to_redeem: u128,
    },
    YtNewInterestIndex {
        new_index: u128,
    },
}

fn topic_address(topic: &str, field: &str) -> Result<String> {
    let bytes = decode_hex_data(topic).map_err(|err| anyhow!("invalid {field} topic: {err}"))?;
    ensure!(bytes.len() == 32, "{field} topic must be 32 bytes");
    ensure!(
        bytes[..12].iter().all(|b| *b == 0),
        "{field} topic is not an address"
    );
    let addr: [u8; 20] = bytes[12..32].try_into().expect("20 bytes");
    Ok(address_hex(&addr))
}

fn topic_u128(topic: &str, field: &str) -> Result<u128> {
    let bytes = decode_hex_data(topic).map_err(|err| anyhow!("invalid {field} topic: {err}"))?;
    word_u128(&bytes, 0, field).map_err(|err| anyhow!(err))
}

fn decode_market_log(topics: &[String], data: &str) -> Result<Option<RawPoolLog>> {
    let Some(topic0) = topics.first() else {
        return Ok(None);
    };
    if topic0.eq_ignore_ascii_case(market_swap_topic()) {
        ensure!(
            topics.len() >= 3,
            "PendleMarket.Swap missing indexed topics"
        );
        let words = abi_words(data).map_err(|err| anyhow!("PendleMarket.Swap data: {err}"))?;
        ensure!(words.len() >= 4, "PendleMarket.Swap needs 4 data words");
        Ok(Some(RawPoolLog::MarketSwap {
            caller: topic_address(&topics[1], "Swap.caller")?,
            receiver: topic_address(&topics[2], "Swap.receiver")?,
            net_pt_out: word_i128(&words[0], 0, "Swap.netPtOut").map_err(|e| anyhow!(e))?,
            net_sy_out: word_i128(&words[1], 0, "Swap.netSyOut").map_err(|e| anyhow!(e))?,
            net_sy_fee: word_u128(&words[2], 0, "Swap.netSyFee").map_err(|e| anyhow!(e))?,
            net_sy_to_reserve: word_u128(&words[3], 0, "Swap.netSyToReserve")
                .map_err(|e| anyhow!(e))?,
        }))
    } else if topic0.eq_ignore_ascii_case(market_mint_topic()) {
        ensure!(
            topics.len() >= 2,
            "PendleMarket.Mint missing receiver topic"
        );
        let words = abi_words(data).map_err(|err| anyhow!("PendleMarket.Mint data: {err}"))?;
        ensure!(words.len() >= 3, "PendleMarket.Mint needs 3 data words");
        Ok(Some(RawPoolLog::MarketMint {
            receiver: topic_address(&topics[1], "Mint.receiver")?,
            net_lp_minted: word_u128(&words[0], 0, "Mint.netLpMinted").map_err(|e| anyhow!(e))?,
            net_sy_used: word_u128(&words[1], 0, "Mint.netSyUsed").map_err(|e| anyhow!(e))?,
            net_pt_used: word_u128(&words[2], 0, "Mint.netPtUsed").map_err(|e| anyhow!(e))?,
        }))
    } else if topic0.eq_ignore_ascii_case(market_burn_topic()) {
        ensure!(
            topics.len() >= 3,
            "PendleMarket.Burn missing receiver topics"
        );
        let words = abi_words(data).map_err(|err| anyhow!("PendleMarket.Burn data: {err}"))?;
        ensure!(words.len() >= 3, "PendleMarket.Burn needs 3 data words");
        Ok(Some(RawPoolLog::MarketBurn {
            receiver_sy: topic_address(&topics[1], "Burn.receiverSy")?,
            receiver_pt: topic_address(&topics[2], "Burn.receiverPt")?,
            net_lp_burned: word_u128(&words[0], 0, "Burn.netLpBurned").map_err(|e| anyhow!(e))?,
            net_sy_out: word_u128(&words[1], 0, "Burn.netSyOut").map_err(|e| anyhow!(e))?,
            net_pt_out: word_u128(&words[2], 0, "Burn.netPtOut").map_err(|e| anyhow!(e))?,
        }))
    } else if topic0.eq_ignore_ascii_case(market_update_implied_rate_topic()) {
        let words =
            abi_words(data).map_err(|err| anyhow!("PendleMarket.UpdateImpliedRate data: {err}"))?;
        ensure!(
            !words.is_empty(),
            "PendleMarket.UpdateImpliedRate needs 1 data word"
        );
        Ok(Some(RawPoolLog::MarketUpdateImpliedRate {
            ln_implied_rate: word_u128(&words[0], 0, "UpdateImpliedRate.lnLastImpliedRate")
                .map_err(|e| anyhow!(e))?,
        }))
    } else {
        Ok(None)
    }
}

fn decode_yt_log(topics: &[String], data: &str) -> Result<Option<RawPoolLog>> {
    let Some(topic0) = topics.first() else {
        return Ok(None);
    };
    if topic0.eq_ignore_ascii_case(yt_mint_topic()) {
        let words = abi_words(data).map_err(|err| anyhow!("YT.Mint data: {err}"))?;
        ensure!(words.len() >= 2, "YT.Mint needs 2 data words");
        Ok(Some(RawPoolLog::YtMint {
            amount_py_out: word_u128(&words[1], 0, "YT.Mint.amountPYOut")
                .map_err(|e| anyhow!(e))?,
        }))
    } else if topic0.eq_ignore_ascii_case(yt_burn_topic()) {
        let words = abi_words(data).map_err(|err| anyhow!("YT.Burn data: {err}"))?;
        ensure!(words.len() >= 2, "YT.Burn needs 2 data words");
        Ok(Some(RawPoolLog::YtBurn {
            amount_py_to_redeem: word_u128(&words[0], 0, "YT.Burn.amountPYToRedeem")
                .map_err(|e| anyhow!(e))?,
        }))
    } else if topic0.eq_ignore_ascii_case(yt_new_interest_index_topic()) {
        ensure!(
            topics.len() >= 2,
            "YT.NewInterestIndex missing indexed newIndex"
        );
        Ok(Some(RawPoolLog::YtNewInterestIndex {
            new_index: topic_u128(&topics[1], "YT.NewInterestIndex.newIndex")?,
        }))
    } else {
        Ok(None)
    }
}

/// Correlate all raw logs for one Pendle pool within a single block into
/// ordered `(PendleEvent, EventContext)` pairs.
///
/// `current_py_index` drops the `NewInterestIndex` logs that repeat it. At 0,
/// the block's first one is always kept.
pub(crate) fn correlate_pool_block_logs(
    market_address: &str,
    yt_address: &str,
    block_number: u64,
    timestamp_ns: u64,
    logs: &[RpcLog],
    current_py_index: u128,
) -> Result<Vec<(PendleEvent, EventContext)>> {
    // Group decoded raw logs by transaction_index (preserving chain order).
    let mut by_tx: BTreeMap<u64, Vec<(EventContext, RawPoolLog)>> = BTreeMap::new();
    for log in logs {
        let Some(addr) = log.address.as_deref() else {
            continue;
        };
        let raw = if addr.eq_ignore_ascii_case(market_address) {
            decode_market_log(&log.topics, &log.data)?
        } else if addr.eq_ignore_ascii_case(yt_address) {
            decode_yt_log(&log.topics, &log.data)?
        } else {
            continue;
        };
        let Some(raw) = raw else {
            continue;
        };
        let transaction_index = parse_hex_u64(&log.transaction_index)
            .with_context(|| format!("invalid transactionIndex {:?}", log.transaction_index))?;
        let log_index = parse_hex_u64(&log.log_index)
            .with_context(|| format!("invalid logIndex {:?}", log.log_index))?;
        let ctx = EventContext {
            timestamp_ns,
            block_number,
            transaction_index,
            log_index,
            transaction_hash: log.transaction_hash.to_ascii_lowercase(),
        };
        by_tx.entry(transaction_index).or_default().push((ctx, raw));
    }

    let mut events = Vec::new();
    let mut seen_py_index = current_py_index;

    for (_, mut tx_logs) in by_tx {
        tx_logs.sort_by_key(|(ctx, _)| ctx.log_index);
        let mut pending_rate: Option<(EventContext, u128)> = None;
        let mut callback_yt_mint_py: u128 = 0;
        let mut callback_yt_burn_py: u128 = 0;

        for (ctx, raw) in tx_logs {
            match raw {
                RawPoolLog::MarketUpdateImpliedRate { ln_implied_rate } => {
                    if let Some((orphan_ctx, orphan_rate)) = pending_rate.take() {
                        events.push((
                            PendleEvent::UpdateImpliedRate {
                                ln_implied_rate: orphan_rate,
                            },
                            orphan_ctx,
                        ));
                    }
                    pending_rate = Some((ctx, ln_implied_rate));
                    callback_yt_mint_py = 0;
                    callback_yt_burn_py = 0;
                }
                RawPoolLog::YtMint { amount_py_out } => {
                    // Only YT.Mint inside the flash-swap callback (after UpdateImpliedRate) counts.
                    if pending_rate.is_some() {
                        callback_yt_mint_py = callback_yt_mint_py.saturating_add(amount_py_out);
                    }
                }
                RawPoolLog::YtBurn {
                    amount_py_to_redeem,
                } => {
                    if pending_rate.is_some() {
                        callback_yt_burn_py =
                            callback_yt_burn_py.saturating_add(amount_py_to_redeem);
                    }
                }
                RawPoolLog::YtNewInterestIndex { new_index } => {
                    if new_index != 0 && new_index != seen_py_index {
                        seen_py_index = new_index;
                        events.push((
                            PendleEvent::NewInterestIndex {
                                py_index: new_index,
                            },
                            ctx,
                        ));
                    }
                }
                RawPoolLog::MarketSwap {
                    caller,
                    receiver,
                    net_pt_out,
                    net_sy_out,
                    net_sy_fee,
                    net_sy_to_reserve,
                } => {
                    let rate = pending_rate.take().map(|(_, r)| r);
                    // Flash-swap YT Buy: `net_pt_out < 0` with `YT.Mint` inside callback.
                    // Flash-swap YT Sell: `net_pt_out > 0` with `YT.Burn` inside callback.
                    let yt_amount = if net_pt_out < 0 {
                        callback_yt_mint_py
                    } else {
                        callback_yt_burn_py
                    };
                    let is_yt_trade = net_pt_out != 0 && yt_amount > 0;
                    // A direct swap from PT to YT sells the trader's PT with
                    // the minted PT, so the pool takes more PT than was minted.
                    let yt_amount =
                        (is_yt_trade && yt_amount < net_pt_out.unsigned_abs()).then_some(yt_amount);
                    callback_yt_mint_py = 0;
                    callback_yt_burn_py = 0;
                    events.push((
                        PendleEvent::Swap {
                            caller,
                            receiver,
                            net_pt_out,
                            net_sy_out,
                            net_sy_fee,
                            net_sy_to_reserve,
                            last_ln_implied_rate: rate,
                            is_yt_trade,
                            yt_amount,
                        },
                        ctx,
                    ));
                }
                RawPoolLog::MarketMint {
                    receiver,
                    net_lp_minted,
                    net_sy_used,
                    net_pt_used,
                } => {
                    let rate = pending_rate.take().map(|(_, r)| r);
                    callback_yt_mint_py = 0;
                    callback_yt_burn_py = 0;
                    events.push((
                        PendleEvent::Mint {
                            receiver,
                            net_lp_minted,
                            net_sy_used,
                            net_pt_used,
                            last_ln_implied_rate: rate,
                        },
                        ctx,
                    ));
                }
                RawPoolLog::MarketBurn {
                    receiver_sy,
                    receiver_pt,
                    net_lp_burned,
                    net_sy_out,
                    net_pt_out,
                } => {
                    let rate = pending_rate.take().map(|(_, r)| r);
                    callback_yt_mint_py = 0;
                    callback_yt_burn_py = 0;
                    events.push((
                        PendleEvent::Burn {
                            receiver_sy,
                            receiver_pt,
                            net_lp_burned,
                            net_sy_out,
                            net_pt_out,
                            last_ln_implied_rate: rate,
                        },
                        ctx,
                    ));
                }
            }
        }
        if let Some((orphan_ctx, orphan_rate)) = pending_rate {
            events.push((
                PendleEvent::UpdateImpliedRate {
                    ln_implied_rate: orphan_rate,
                },
                orphan_ctx,
            ));
        }
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_venues::evm::abi::{int_word, uint_word};

    const MKT: &str = "0x9bf15c1824a4158d6f9c4ba8a19819e700f5e88b";
    const YT: &str = "0xd0d72f0a23031dd3c7994fe340aa8551736c4efd";
    const ROUTER_TOPIC: &str = "0x000000000000000000000000888888888889758f76e7103c6cbf23abbf58f946";

    fn hex_words(words: &[[u8; 32]]) -> String {
        let mut out = String::from("0x");
        for w in words {
            out.push_str(&hex::encode(w));
        }
        out
    }

    fn mk_log(addr: &str, topics: Vec<String>, data: String, tx_idx: u64, log_idx: u64) -> RpcLog {
        RpcLog {
            address: Some(addr.to_owned()),
            topics,
            data,
            block_number: "0x7a72232".to_owned(),
            transaction_index: format!("0x{tx_idx:x}"),
            log_index: format!("0x{log_idx:x}"),
            transaction_hash: format!("0x{tx_idx:064x}"),
            block_hash: None,
            block_timestamp: None,
            removed: None,
            received_timestamp_ns: None,
        }
    }

    #[test]
    fn pins_verified_keccak256_topic0_hashes() {
        assert_eq!(
            market_swap_topic(),
            "0x829000a5bc6a12d46e30cdcecd7c56b1efd88f6d7d059da6734a04f3764557c4"
        );
        assert_eq!(
            market_mint_topic(),
            "0xb4c03061fb5b7fed76389d5af8f2e0ddb09f8c70d1333abbb62582835e10accb"
        );
        assert_eq!(
            market_burn_topic(),
            "0x4cf25bc1d991c17529c25213d3cc0cda295eeaad5f13f361969b12ea48015f90"
        );
        assert_eq!(
            market_update_implied_rate_topic(),
            "0x5c0e21d57bb4cf91d8fe238d6f92e2685a695371b19209afcce6217b478f83e1"
        );
        assert_eq!(
            yt_mint_topic(),
            "0xc0025304673122449dd60b9b0093874b0e2fd6fe57af1c7c2fbfee0ccf5ead58"
        );
        assert_eq!(
            yt_burn_topic(),
            "0x5d624aa9c148153ab3446c1b154f660ee7701e549fe9b62dab7171b1c80e6fa2"
        );
        assert_eq!(
            yt_new_interest_index_topic(),
            "0x71475f2f645813fdbebf53a58968008bff11ee21a58f01c5a9cc263d0bc4703d"
        );
    }

    #[test]
    fn correlates_yt_flash_swap_and_ignores_earlier_zap_yt_burn() {
        // Mirrors real Monad tx `0xe1d97c6d4c70`: Burn -> YT.Burn -> UpdateImpliedRate -> PT Swap.
        let pt_zap_logs = vec![
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_489)]),
                1,
                110,
            ),
            mk_log(
                MKT,
                vec![
                    market_burn_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[uint_word(100), uint_word(50), uint_word(60)]),
                1,
                111,
            ),
            mk_log(
                YT,
                vec![
                    yt_burn_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[uint_word(4075), uint_word(3230)]),
                1,
                121,
            ),
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_498)]),
                1,
                126,
            ),
            mk_log(
                MKT,
                vec![
                    market_swap_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[int_word(-2130), int_word(1675), uint_word(3), uint_word(2)]),
                1,
                127,
            ),
        ];
        let events =
            correlate_pool_block_logs(MKT, YT, 128_103_266, 1_000, &pt_zap_logs, 1_000).unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0].0,
            PendleEvent::Burn {
                last_ln_implied_rate: Some(48_489),
                ..
            }
        ));
        assert!(matches!(
            events[1].0,
            PendleEvent::Swap {
                is_yt_trade: false,
                last_ln_implied_rate: Some(48_498),
                ..
            }
        ));

        // Mirrors real Monad tx `0x3a7bd0f34b0a`: UpdateImpliedRate -> YT.Burn x2 -> Swap => YT trade!
        let yt_sell_logs = vec![
            mk_log(
                YT,
                vec![
                    yt_new_interest_index_topic().to_owned(),
                    format!("0x{}", hex::encode(uint_word(1_263_322))),
                ],
                "0x".to_owned(),
                2,
                73,
            ),
            // Duplicate NewInterestIndex in same tx must be deduplicated.
            mk_log(
                YT,
                vec![
                    yt_new_interest_index_topic().to_owned(),
                    format!("0x{}", hex::encode(uint_word(1_263_322))),
                ],
                "0x".to_owned(),
                2,
                76,
            ),
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_163)]),
                2,
                87,
            ),
            mk_log(
                YT,
                vec![
                    yt_burn_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[uint_word(88_519), uint_word(70_149)]),
                2,
                94,
            ),
            mk_log(
                MKT,
                vec![
                    market_swap_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[
                    int_word(89_117),
                    int_word(-70_149),
                    uint_word(14),
                    uint_word(11),
                ]),
                2,
                97,
            ),
        ];
        let events2 =
            correlate_pool_block_logs(MKT, YT, 128_393_778, 2_000, &yt_sell_logs, 1_263_000)
                .unwrap();
        assert_eq!(events2.len(), 2);
        assert_eq!(
            events2[0].0,
            PendleEvent::NewInterestIndex {
                py_index: 1_263_322
            }
        );
        assert!(matches!(
            events2[1].0,
            PendleEvent::Swap {
                is_yt_trade: true,
                last_ln_implied_rate: Some(48_163),
                ..
            }
        ));
    }

    #[test]
    fn correlates_multiple_swaps_in_one_tx_without_leaking_callback_state() {
        // Single tx containing:
        // 1. YT flash-swap Buy (`net_pt_out < 0` + `YT.Mint` inside callback)
        // 2. Pure PT Sell (`net_pt_out < 0`, NO `YT.Mint` inside callback -> must NOT inherit #1)
        // 3. PT Buy (`net_pt_out > 0`) with a mismatched `YT.Mint` (wrong direction -> pure PT)
        // 4. Orphan `UpdateImpliedRate` at end of tx -> standalone event
        let logs = vec![
            // Swap #1: YT Buy
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_100)]),
                3,
                10,
            ),
            mk_log(
                YT,
                vec![
                    yt_mint_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[uint_word(8_000), uint_word(10_000)]),
                3,
                11,
            ),
            mk_log(
                MKT,
                vec![
                    market_swap_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[
                    int_word(-10_000),
                    int_word(7_900),
                    uint_word(5),
                    uint_word(4),
                ]),
                3,
                12,
            ),
            // Swap #2: Pure PT Sell right after Swap #1 in the same tx
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_200)]),
                3,
                20,
            ),
            mk_log(
                MKT,
                vec![
                    market_swap_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[
                    int_word(-5_000),
                    int_word(3_950),
                    uint_word(2),
                    uint_word(1),
                ]),
                3,
                21,
            ),
            // Swap #3: PT Buy (`net_pt_out > 0`) with YT.Mint (wrong direction -> not YT trade)
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_150)]),
                3,
                30,
            ),
            mk_log(
                YT,
                vec![
                    yt_mint_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[uint_word(1_000), uint_word(1_200)]),
                3,
                31,
            ),
            mk_log(
                MKT,
                vec![
                    market_swap_topic().to_owned(),
                    ROUTER_TOPIC.to_owned(),
                    ROUTER_TOPIC.to_owned(),
                ],
                hex_words(&[
                    int_word(5_000),
                    int_word(-3_960),
                    uint_word(2),
                    uint_word(1),
                ]),
                3,
                32,
            ),
            // Orphan UpdateImpliedRate at tail of tx
            mk_log(
                MKT,
                vec![market_update_implied_rate_topic().to_owned()],
                hex_words(&[uint_word(48_175)]),
                3,
                40,
            ),
        ];

        let events =
            correlate_pool_block_logs(MKT, YT, 128_393_800, 3_000, &logs, 1_263_000).unwrap();
        assert_eq!(events.len(), 4);
        assert!(matches!(
            events[0].0,
            PendleEvent::Swap {
                is_yt_trade: true,
                last_ln_implied_rate: Some(48_100),
                ..
            }
        ));
        assert!(matches!(
            events[1].0,
            PendleEvent::Swap {
                is_yt_trade: false,
                last_ln_implied_rate: Some(48_200),
                ..
            }
        ));
        assert!(matches!(
            events[2].0,
            PendleEvent::Swap {
                is_yt_trade: false,
                last_ln_implied_rate: Some(48_150),
                ..
            }
        ));
        assert_eq!(
            events[3].0,
            PendleEvent::UpdateImpliedRate {
                ln_implied_rate: 48_175
            }
        );
    }

    #[test]
    fn a_direct_swap_between_pt_and_yt_keeps_the_yt_amount() {
        let topics = |topic: &str, n| {
            let mut topics = vec![topic.to_owned()];
            topics.resize(n, ROUTER_TOPIC.to_owned());
            topics
        };
        let yt_amount = |callback: &str, py: i128, net_pt_out: i128| {
            let is_mint = callback == yt_mint_topic();
            let words = if is_mint { [1, py] } else { [py, 1] };
            let logs = vec![
                mk_log(
                    MKT,
                    vec![market_update_implied_rate_topic().to_owned()],
                    hex_words(&[uint_word(48_100)]),
                    3,
                    10,
                ),
                mk_log(
                    YT,
                    topics(callback, if is_mint { 4 } else { 3 }),
                    hex_words(&words.map(int_word)),
                    3,
                    11,
                ),
                mk_log(
                    MKT,
                    topics(market_swap_topic(), 3),
                    hex_words(&[
                        int_word(net_pt_out),
                        int_word(-net_pt_out),
                        uint_word(2),
                        uint_word(1),
                    ]),
                    3,
                    12,
                ),
            ];
            let events = correlate_pool_block_logs(MKT, YT, 1, 3_000, &logs, 1).unwrap();
            let [
                (
                    PendleEvent::Swap {
                        is_yt_trade: true,
                        yt_amount,
                        ..
                    },
                    _,
                ),
            ] = events.as_slice()
            else {
                panic!("{events:?}")
            };
            *yt_amount
        };
        for (topic, sign) in [(yt_mint_topic(), -1), (yt_burn_topic(), 1)] {
            assert_eq!(yt_amount(topic, 4_000, sign * 5_000), Some(4_000));
            // A YT trade mints or burns at least what the pool trades.
            assert_eq!(yt_amount(topic, 5_000, sign * 5_000), None);
            assert_eq!(yt_amount(topic, 5_001, sign * 5_000), None);
        }
    }
}
