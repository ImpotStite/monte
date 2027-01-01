//! ABI encoding/decoding for `MonteClmmExecutor` (Uniswap v3 and v4) and
//! pool `Swap` logs used for auto-burn detection.

use crate::evm::abi::{
    Word, abi_words, address_word, encode_call, event_topic_hex, int_word, uint_word, word_to_u64,
    word_to_u128,
};
use crate::evm::hex::{decode_hex_data, parse_address};
use crate::evm::transport::ChainLog;
use crate::univ4::PoolKey;

// -----------------------------------------------------------------------------
// Executor Function Signatures
// -----------------------------------------------------------------------------

pub const V3_SWAP_SIG: &str = "v3Swap(address,bool,int256,uint160,uint64)";
pub const V3_PLACE_LIMIT_SIG: &str = "v3PlaceLimit(address,int24,int24,uint128,bool,uint64)";
pub const V3_CANCEL_LIMIT_SIG: &str = "v3CancelLimit(address,uint64)";
pub const V3_REPLACE_LIMIT_SIG: &str =
    "v3ReplaceLimit(address,uint64,uint64,int24,int24,uint128,bool)";
pub const V3_CANCEL_ALL_SIG: &str = "v3CancelAll(address)";

pub const V4_SWAP_SIG: &str =
    "v4Swap((address,address,uint24,int24,address),bool,int256,uint160,uint64)";
pub const V4_PLACE_LIMIT_SIG: &str =
    "v4PlaceLimit((address,address,uint24,int24,address),int24,int24,uint128,bool,uint64)";
pub const V4_CANCEL_LIMIT_SIG: &str =
    "v4CancelLimit((address,address,uint24,int24,address),uint64)";
pub const V4_REPLACE_LIMIT_SIG: &str =
    "v4ReplaceLimit((address,address,uint24,int24,address),uint64,uint64,int24,int24,uint128,bool)";
pub const V4_CANCEL_ALL_SIG: &str = "v4CancelAll((address,address,uint24,int24,address))";

pub const ACTIVE_ORDER_IDS_SIG: &str = "activeOrderIds(bytes32)";

// -----------------------------------------------------------------------------
// Executor Event Signatures
// -----------------------------------------------------------------------------

pub const SWAP_EXECUTED_SIG: &str = "SwapExecuted(bytes32,uint64,int256,int256,uint160,int24)";
pub const LIMIT_PLACED_SIG: &str =
    "LimitPlaced(bytes32,uint64,int24,int24,uint128,uint256,uint256)";
pub const LIMIT_CANCELED_SIG: &str =
    "LimitCanceled(bytes32,uint64,uint256,uint256,uint256,uint256)";
pub const LIMIT_REPLACED_SIG: &str = "LimitReplaced(bytes32,uint64,uint64,int24,int24,uint128,uint256,uint256,uint256,uint256,uint256,uint256)";
pub const LIMIT_REJECTED_SIG: &str = "LimitRejected(bytes32,uint64,uint8)";

pub const REJECT_POST_ONLY_WOULD_CROSS: u8 = 1;
pub const REJECT_ORDER_NOT_LIVE: u8 = 2;

// Pool Swap event signatures (for auto-burn on crossing by other swappers)
pub const V3_POOL_SWAP_SIG: &str = "Swap(address,address,int256,int256,uint160,uint128,int24)";
pub const V4_POOL_SWAP_SIG: &str =
    "Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)";

/// Which protocol a `ClmmExecutionVenue` targets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClmmTarget {
    V3 {
        pool: [u8; 20],
    },
    V4 {
        pool_manager: [u8; 20],
        key: PoolKey,
    },
}

impl ClmmTarget {
    /// `poolKeyHash` as `MonteClmmExecutor` computes it.
    pub fn pool_key_hash(&self) -> Word {
        match self {
            Self::V3 { pool } => address_word(pool),
            Self::V4 { key, .. } => key.id(),
        }
    }

    pub fn pool_key_hash_hex(&self) -> String {
        crate::evm::hex::hex_data(self.pool_key_hash())
    }

    /// The pool contract address whose `Swap` logs track price moves.
    pub fn pool_log_address(&self) -> [u8; 20] {
        match self {
            Self::V3 { pool } => *pool,
            Self::V4 { pool_manager, .. } => *pool_manager,
        }
    }

    /// `eth_getLogs` topic for pool `Swap` events.
    pub fn pool_swap_topic(&self) -> String {
        match self {
            Self::V3 { .. } => event_topic_hex(V3_POOL_SWAP_SIG),
            Self::V4 { .. } => event_topic_hex(V4_POOL_SWAP_SIG),
        }
    }
}

fn pool_key_words(key: &PoolKey) -> [Word; 5] {
    [
        address_word(&key.currency0),
        address_word(&key.currency1),
        uint_word(u128::from(key.fee)),
        int_word(i128::from(key.tick_spacing)),
        address_word(&key.hooks),
    ]
}

// -----------------------------------------------------------------------------
// Call Encoders
// -----------------------------------------------------------------------------

pub fn encode_swap(
    target: &ClmmTarget,
    zero_for_one: bool,
    amount_specified: i128,
    sqrt_price_limit_x96: Word,
    cloid: u64,
) -> Vec<u8> {
    match target {
        ClmmTarget::V3 { pool } => encode_call(
            V3_SWAP_SIG,
            &[
                address_word(pool),
                uint_word(u128::from(zero_for_one)),
                int_word(amount_specified),
                sqrt_price_limit_x96,
                uint_word(u128::from(cloid)),
            ],
        ),
        ClmmTarget::V4 { key, .. } => {
            let mut words = Vec::with_capacity(9);
            words.extend_from_slice(&pool_key_words(key));
            words.push(uint_word(u128::from(zero_for_one)));
            words.push(int_word(amount_specified));
            words.push(sqrt_price_limit_x96);
            words.push(uint_word(u128::from(cloid)));
            encode_call(V4_SWAP_SIG, &words)
        }
    }
}

pub fn encode_place_limit(
    target: &ClmmTarget,
    tick_lower: i32,
    tick_upper: i32,
    liquidity: u128,
    is_buy: bool,
    cloid: u64,
) -> Vec<u8> {
    match target {
        ClmmTarget::V3 { pool } => encode_call(
            V3_PLACE_LIMIT_SIG,
            &[
                address_word(pool),
                int_word(i128::from(tick_lower)),
                int_word(i128::from(tick_upper)),
                uint_word(liquidity),
                uint_word(u128::from(is_buy)),
                uint_word(u128::from(cloid)),
            ],
        ),
        ClmmTarget::V4 { key, .. } => {
            let mut words = Vec::with_capacity(10);
            words.extend_from_slice(&pool_key_words(key));
            words.push(int_word(i128::from(tick_lower)));
            words.push(int_word(i128::from(tick_upper)));
            words.push(uint_word(liquidity));
            words.push(uint_word(u128::from(is_buy)));
            words.push(uint_word(u128::from(cloid)));
            encode_call(V4_PLACE_LIMIT_SIG, &words)
        }
    }
}

pub fn encode_cancel_limit(target: &ClmmTarget, cloid: u64) -> Vec<u8> {
    match target {
        ClmmTarget::V3 { pool } => encode_call(
            V3_CANCEL_LIMIT_SIG,
            &[address_word(pool), uint_word(u128::from(cloid))],
        ),
        ClmmTarget::V4 { key, .. } => {
            let mut words = Vec::with_capacity(6);
            words.extend_from_slice(&pool_key_words(key));
            words.push(uint_word(u128::from(cloid)));
            encode_call(V4_CANCEL_LIMIT_SIG, &words)
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn encode_replace_limit(
    target: &ClmmTarget,
    old_cloid: u64,
    new_cloid: u64,
    new_tick_lower: i32,
    new_tick_upper: i32,
    new_liquidity: u128,
    is_buy: bool,
) -> Vec<u8> {
    match target {
        ClmmTarget::V3 { pool } => encode_call(
            V3_REPLACE_LIMIT_SIG,
            &[
                address_word(pool),
                uint_word(u128::from(old_cloid)),
                uint_word(u128::from(new_cloid)),
                int_word(i128::from(new_tick_lower)),
                int_word(i128::from(new_tick_upper)),
                uint_word(new_liquidity),
                uint_word(u128::from(is_buy)),
            ],
        ),
        ClmmTarget::V4 { key, .. } => {
            let mut words = Vec::with_capacity(11);
            words.extend_from_slice(&pool_key_words(key));
            words.push(uint_word(u128::from(old_cloid)));
            words.push(uint_word(u128::from(new_cloid)));
            words.push(int_word(i128::from(new_tick_lower)));
            words.push(int_word(i128::from(new_tick_upper)));
            words.push(uint_word(new_liquidity));
            words.push(uint_word(u128::from(is_buy)));
            encode_call(V4_REPLACE_LIMIT_SIG, &words)
        }
    }
}

pub fn encode_cancel_all(target: &ClmmTarget) -> Vec<u8> {
    match target {
        ClmmTarget::V3 { pool } => encode_call(V3_CANCEL_ALL_SIG, &[address_word(pool)]),
        ClmmTarget::V4 { key, .. } => encode_call(V4_CANCEL_ALL_SIG, &pool_key_words(key)),
    }
}

pub fn encode_active_order_ids(pool_key_hash: Word) -> Vec<u8> {
    encode_call(ACTIVE_ORDER_IDS_SIG, &[pool_key_hash])
}

/// Decode `uint64[]` returned by `activeOrderIds(bytes32)`.
pub fn decode_active_order_ids(data: &[u8]) -> Result<Vec<u64>, String> {
    if data.len() < 64 || !data.len().is_multiple_of(32) {
        return Err(format!(
            "invalid activeOrderIds return length {}",
            data.len()
        ));
    }
    let offset = word_to_u64(&data[0..32]).ok_or("activeOrderIds offset overflow")? as usize;
    if offset < 32
        || !offset.is_multiple_of(32)
        || offset.checked_add(32).is_none_or(|e| e > data.len())
    {
        return Err(format!("invalid activeOrderIds ABI offset {offset}"));
    }
    let len =
        word_to_u64(&data[offset..offset + 32]).ok_or("activeOrderIds length overflow")? as usize;
    let elems_start = offset + 32;
    let expected = len
        .checked_mul(32)
        .and_then(|n| elems_start.checked_add(n))
        .ok_or("activeOrderIds length overflow")?;
    if data.len() < expected {
        return Err(format!(
            "activeOrderIds truncated: expected {expected} bytes, got {}",
            data.len()
        ));
    }
    let mut ids = Vec::with_capacity(len);
    for i in 0..len {
        let start = elems_start + i * 32;
        let id = word_to_u64(&data[start..start + 32]).ok_or("invalid cloid word")?;
        ids.push(id);
    }
    Ok(ids)
}

// -----------------------------------------------------------------------------
// Event Decoding
// -----------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutorEvent {
    SwapExecuted {
        cloid: u64,
        amount0: i128,
        amount1: i128,
        tick: i32,
    },
    LimitPlaced {
        cloid: u64,
        tick_lower: i32,
        tick_upper: i32,
        liquidity: u128,
        amount0: u128,
        amount1: u128,
    },
    LimitCanceled {
        cloid: u64,
        amount0: u128,
        amount1: u128,
        fee0: u128,
        fee1: u128,
    },
    LimitReplaced {
        old_cloid: u64,
        new_cloid: u64,
        new_tick_lower: i32,
        new_tick_upper: i32,
        new_liquidity: u128,
        old_amount0: u128,
        old_amount1: u128,
        old_fee0: u128,
        old_fee1: u128,
        new_amount0: u128,
        new_amount1: u128,
    },
    LimitRejected {
        cloid: u64,
        reason: u8,
    },
    /// A pool `Swap` event (from any trader) reporting the pool's new tick.
    PoolSwapTick {
        tick: i32,
        fee_pips: Option<u32>,
    },
}

pub fn decode_log(
    log: &ChainLog,
    executor_address: &[u8; 20],
    target: &ClmmTarget,
) -> Option<ExecutorEvent> {
    if log.removed {
        return None;
    }
    let log_addr = parse_address(&log.address).ok()?;
    let topic0 = log.topics.first()?.as_str();

    if &log_addr == executor_address {
        let expected_pool_topic = target.pool_key_hash_hex();
        if log.topics.get(1)?.to_ascii_lowercase() != expected_pool_topic {
            return None;
        }
        let words = abi_words(&log.data).ok()?;
        if topic0.eq_ignore_ascii_case(&event_topic_hex(SWAP_EXECUTED_SIG)) {
            let cloid = topic_u64(log.topics.get(2)?)?;
            if words.len() < 4 {
                return None;
            }
            return Some(ExecutorEvent::SwapExecuted {
                cloid,
                amount0: word_to_i128(&words[0])?,
                amount1: word_to_i128(&words[1])?,
                tick: word_to_i32(&words[3])?,
            });
        }
        if topic0.eq_ignore_ascii_case(&event_topic_hex(LIMIT_PLACED_SIG)) {
            let cloid = topic_u64(log.topics.get(2)?)?;
            if words.len() < 5 {
                return None;
            }
            return Some(ExecutorEvent::LimitPlaced {
                cloid,
                tick_lower: word_to_i32(&words[0])?,
                tick_upper: word_to_i32(&words[1])?,
                liquidity: word_to_u128(&words[2])?,
                amount0: word_to_u128(&words[3])?,
                amount1: word_to_u128(&words[4])?,
            });
        }
        if topic0.eq_ignore_ascii_case(&event_topic_hex(LIMIT_CANCELED_SIG)) {
            let cloid = topic_u64(log.topics.get(2)?)?;
            if words.len() < 4 {
                return None;
            }
            return Some(ExecutorEvent::LimitCanceled {
                cloid,
                amount0: word_to_u128(&words[0])?,
                amount1: word_to_u128(&words[1])?,
                fee0: word_to_u128(&words[2])?,
                fee1: word_to_u128(&words[3])?,
            });
        }
        if topic0.eq_ignore_ascii_case(&event_topic_hex(LIMIT_REPLACED_SIG)) {
            let old_cloid = topic_u64(log.topics.get(2)?)?;
            let new_cloid = topic_u64(log.topics.get(3)?)?;
            if words.len() < 9 {
                return None;
            }
            return Some(ExecutorEvent::LimitReplaced {
                old_cloid,
                new_cloid,
                new_tick_lower: word_to_i32(&words[0])?,
                new_tick_upper: word_to_i32(&words[1])?,
                new_liquidity: word_to_u128(&words[2])?,
                old_amount0: word_to_u128(&words[3])?,
                old_amount1: word_to_u128(&words[4])?,
                old_fee0: word_to_u128(&words[5])?,
                old_fee1: word_to_u128(&words[6])?,
                new_amount0: word_to_u128(&words[7])?,
                new_amount1: word_to_u128(&words[8])?,
            });
        }
        if topic0.eq_ignore_ascii_case(&event_topic_hex(LIMIT_REJECTED_SIG)) {
            let cloid = topic_u64(log.topics.get(2)?)?;
            let reason = word_to_u64(words.first()?)?;
            let reason = u8::try_from(reason).ok()?;
            return Some(ExecutorEvent::LimitRejected { cloid, reason });
        }
    }

    // Pool Swap log (from any user) for auto-burn detection.
    if log_addr == target.pool_log_address()
        && topic0.eq_ignore_ascii_case(&target.pool_swap_topic())
    {
        if let ClmmTarget::V4 { .. } = target {
            if log.topics.get(1)?.to_ascii_lowercase() != target.pool_key_hash_hex() {
                return None;
            }
        }
        let words = abi_words(&log.data).ok()?;
        // Both v3 and v4 Swap data layout: [amount0, amount1, sqrtPriceX96, liquidity, tick, ...]
        let tick = word_to_i32(words.get(4)?)?;
        // PoolManager reports the combined directional fee actually used.
        let fee_pips = match target {
            ClmmTarget::V4 { .. } => words
                .get(5)
                .and_then(|word| word_to_u64(word))
                .filter(|fee| *fee < u64::from(crate::univ4::PIPS_DENOMINATOR))
                .map(|fee| fee as u32),
            ClmmTarget::V3 { .. } => None,
        };
        return Some(ExecutorEvent::PoolSwapTick { tick, fee_pips });
    }

    None
}

fn topic_u64(topic: &str) -> Option<u64> {
    let bytes = decode_hex_data(topic).ok()?;
    word_to_u64(&bytes)
}

fn word_to_i128(word: &[u8]) -> Option<i128> {
    if word.len() != 32 {
        return None;
    }
    let negative = (word[0] & 0x80) != 0;
    let sign_byte = if negative { 0xff } else { 0x00 };
    if word[..16].iter().any(|b| *b != sign_byte) {
        return None;
    }
    Some(i128::from_be_bytes(word[16..].try_into().unwrap()))
}

fn word_to_i32(word: &[u8]) -> Option<i32> {
    let val = word_to_i128(word)?;
    i32::try_from(val).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evm::abi::function_selector;

    #[test]
    fn encode_v3_and_v4_selectors_match_signatures() {
        let pool = [0x11; 20];
        let v3 = ClmmTarget::V3 { pool };
        let call = encode_cancel_limit(&v3, 42);
        assert_eq!(&call[..4], &function_selector(V3_CANCEL_LIMIT_SIG));
        assert_eq!(call.len(), 4 + 64);

        let key = PoolKey {
            currency0: [0; 20],
            currency1: [0x22; 20],
            fee: 500,
            tick_spacing: 10,
            hooks: [0; 20],
        };
        let v4 = ClmmTarget::V4 {
            pool_manager: [0x33; 20],
            key,
        };
        let call = encode_cancel_all(&v4);
        assert_eq!(&call[..4], &function_selector(V4_CANCEL_ALL_SIG));
        assert_eq!(call.len(), 4 + 5 * 32);
    }
}
