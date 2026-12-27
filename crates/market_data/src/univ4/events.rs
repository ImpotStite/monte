//! The pool manager's events that change a pool's book.
//!
//! - `Swap(id, sender, amount0, amount1, sqrtPriceX96, liquidity, tick, fee)`:
//!   the pool's state after the swap, and what the swapper got (positive) and
//!   paid (negative) of each currency. v3 pools sign the other way round.
//! - `ModifyLiquidity(id, sender, tickLower, tickUpper, liquidityDelta,
//!   salt)`: liquidity added (positive) or removed over a range. It carries
//!   no amounts and no state after it.
//! - `ProtocolFeeUpdated(id, protocolFee)`: the protocol's cut changed, and
//!   with it what a swap pays.
//!
//! A `Donate` changes no price and no liquidity, so it is not recorded.
use crate::clmm::PoolChange;
use crate::clmm::abi::{signed, unsigned};
use monte_venues::evm::abi::event_topic_hex;
use monte_venues::evm::hex::decode_hex_data;
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::sync::LazyLock;

static SWAP_TOPIC: LazyLock<String> = LazyLock::new(|| {
    event_topic_hex("Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)")
});
static MODIFY_LIQUIDITY_TOPIC: LazyLock<String> = LazyLock::new(|| {
    event_topic_hex("ModifyLiquidity(bytes32,address,int24,int24,int256,bytes32)")
});
static PROTOCOL_FEE_UPDATED_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("ProtocolFeeUpdated(bytes32,uint24)"));
pub(crate) fn swap_topic() -> &'static str {
    &SWAP_TOPIC
}

pub(crate) fn modify_liquidity_topic() -> &'static str {
    &MODIFY_LIQUIDITY_TOPIC
}

pub(crate) fn protocol_fee_updated_topic() -> &'static str {
    &PROTOCOL_FEE_UPDATED_TOPIC
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PoolEvent {
    Swap {
        sender: String,
        /// Raw `currency0` the swapper got (positive) or paid (negative).
        amount0: i128,
        amount1: i128,
        sqrt_price_x96: BigUint,
        liquidity: u128,
        tick: i32,
        /// The fee this swap paid, in pips.
        fee: u32,
    },
    ModifyLiquidity {
        sender: String,
        tick_lower: i32,
        tick_upper: i32,
        liquidity_delta: i128,
        salt: String,
    },
    ProtocolFeeUpdated {
        protocol_fee: u32,
    },
}

impl PoolEvent {
    /// What the event does to the pool. v4 already signs a swap from the
    /// swapper's side.
    pub(crate) fn change(&self) -> PoolChange {
        match self {
            Self::Swap {
                amount0,
                amount1,
                sqrt_price_x96,
                liquidity,
                tick,
                fee,
                ..
            } => PoolChange::Swap {
                fee_pips: Some(*fee),
                amount0: *amount0,
                amount1: *amount1,
                sqrt_price_x96: sqrt_price_x96.clone(),
                liquidity: *liquidity,
                tick: *tick,
            },
            Self::ModifyLiquidity {
                tick_lower,
                tick_upper,
                liquidity_delta,
                ..
            } => PoolChange::Liquidity {
                lower: *tick_lower,
                upper: *tick_upper,
                delta: *liquidity_delta,
            },
            Self::ProtocolFeeUpdated { protocol_fee } => PoolChange::ProtocolFee(*protocol_fee),
        }
    }
}

/// The event `topics` and `data` carry, or `None` for an event this venue
/// does not record.
pub(crate) fn decode(topics: &[String], data: &str) -> Result<Option<PoolEvent>> {
    let Some(topic0) = topics.first() else {
        return Ok(None);
    };
    let topic0 = topic0.to_ascii_lowercase();
    let data = decode_hex_data(data).context("invalid pool event data")?;
    let word = |index: usize| -> Result<&[u8]> {
        data.get(index * 32..index * 32 + 32)
            .with_context(|| format!("pool event data has no word {index}"))
    };
    let sender = || -> Result<String> {
        let topic = topics.get(2).context("pool event has no sender topic")?;
        let body = topic.trim_start_matches("0x");
        ensure!(body.len() == 64, "invalid sender topic {topic}");
        Ok(format!("0x{}", body[24..].to_ascii_lowercase()))
    };
    let event = if topic0 == swap_topic() {
        PoolEvent::Swap {
            sender: sender()?,
            amount0: signed(word(0)?, 128)?,
            amount1: signed(word(1)?, 128)?,
            sqrt_price_x96: unsigned(word(2)?, 160)?,
            liquidity: u128::try_from(unsigned(word(3)?, 128)?).expect("128 bits"),
            tick: i32::try_from(signed(word(4)?, 24)?).expect("24 bits"),
            fee: u32::try_from(unsigned(word(5)?, 24)?).expect("24 bits"),
        }
    } else if topic0 == modify_liquidity_topic() {
        PoolEvent::ModifyLiquidity {
            sender: sender()?,
            tick_lower: i32::try_from(signed(word(0)?, 24)?).expect("24 bits"),
            tick_upper: i32::try_from(signed(word(1)?, 24)?).expect("24 bits"),
            // An `int256`, but liquidity is a `uint128`, so any real delta
            // fits.
            liquidity_delta: signed(word(2)?, 128)?,
            salt: format!("0x{}", hex::encode(word(3)?)),
        }
    } else if topic0 == protocol_fee_updated_topic() {
        PoolEvent::ProtocolFeeUpdated {
            protocol_fee: u32::try_from(unsigned(word(0)?, 24)?).expect("24 bits"),
        }
    } else {
        return Ok(None);
    };
    Ok(Some(event))
}

#[cfg(test)]
mod tests {
    use super::*;

    const POOL: &str = "0x18a9fc874581f3ba12b7898f80a683c66fd5877fd74b26a85ba9a3a79c549954";
    const SENDER: &str = "0x00000000000000000000000099d7ac6a6250ebd314ec1900e7fa497c4f2d6558";
    const LP: &str = "0x0000000000000000000000005b7ec4a94ff9bedb700fb82ab09d5846972f4016";

    fn words(words: &[&str]) -> String {
        format!("0x{}", words.concat())
    }

    #[test]
    fn topics_are_the_pool_managers() {
        assert_eq!(
            swap_topic(),
            "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
        );
        assert_eq!(
            modify_liquidity_topic(),
            "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
        );
    }

    /// A buy of 3.278 MON for 0.030817 USDC: block 126,321,690, log 0x57.
    #[test]
    fn a_swap_decodes_its_amounts_and_the_pools_new_state() {
        let topics = [swap_topic(), POOL, SENDER].map(str::to_owned);
        let data = words(&[
            "0000000000000000000000000000000000000000000000002d7e96bb2808fc84",
            "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff879f",
            "0000000000000000000000000000000000000000000001a050dfc8fbf7e1719a",
            "0000000000000000000000000000000000000000000000005af5f7335a6d2a17",
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb1246",
            "00000000000000000000000000000000000000000000000000000000000001f4",
        ]);
        let event = decode(&topics, &data).unwrap().unwrap();
        let PoolEvent::Swap {
            sender,
            amount0,
            amount1,
            sqrt_price_x96,
            liquidity,
            tick,
            fee,
        } = event
        else {
            panic!("not a swap: {event:?}");
        };
        assert_eq!(sender, "0x99d7ac6a6250ebd314ec1900e7fa497c4f2d6558");
        assert_eq!(amount0, 3_278_223_309_347_028_100);
        assert_eq!(amount1, -30_817);
        assert_eq!(sqrt_price_x96.to_string(), "7679673132090535276954");
        assert_eq!(liquidity, 6_554_416_632_640_121_367);
        assert_eq!(tick, -323_002);
        assert_eq!(fee, 500);
    }

    /// Block 126,324,612, log 0x65.
    #[test]
    fn a_liquidity_change_decodes_its_range_and_delta() {
        let topics = [modify_liquidity_topic(), POOL, LP].map(str::to_owned);
        let data = words(&[
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb1248",
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb1270",
            "0000000000000000000000000000000000000000000000004c4d0889b1f4b096",
            "000000000000000000000000000000000000000000000000000000000009f935",
        ]);
        let event = decode(&topics, &data).unwrap().unwrap();
        assert_eq!(
            event,
            PoolEvent::ModifyLiquidity {
                sender: "0x5b7ec4a94ff9bedb700fb82ab09d5846972f4016".to_owned(),
                tick_lower: -323_000,
                tick_upper: -322_960,
                liquidity_delta: 5_498_060_107_578_388_630,
                salt: format!("0x{}9f935", "0".repeat(59)),
            }
        );
    }

    /// Block 126,324,604, log 0x77.
    #[test]
    fn a_negative_delta_removes_liquidity() {
        let topics = [modify_liquidity_topic(), POOL, LP].map(str::to_owned);
        let data = words(&[
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb1234",
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb1298",
            "ffffffffffffffffffffffffffffffffffffffffffffffffe17494ce38f23de3",
            "000000000000000000000000000000000000000000000000000000000009f930",
        ]);
        let Some(PoolEvent::ModifyLiquidity {
            tick_lower,
            tick_upper,
            liquidity_delta,
            ..
        }) = decode(&topics, &data).unwrap()
        else {
            panic!("not a liquidity change");
        };
        assert_eq!((tick_lower, tick_upper), (-323_020, -322_920));
        assert_eq!(liquidity_delta, -2_200_970_704_437_756_445);
    }

    #[test]
    fn an_unrecorded_event_is_skipped() {
        // `Initialize`, which changes no book.
        let initialize = "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438";
        let topics = [initialize, POOL].map(str::to_owned);
        assert_eq!(decode(&topics, "0x").unwrap(), None);
    }

    #[test]
    fn a_word_out_of_range_is_refused() {
        let topics = [swap_topic(), POOL, SENDER].map(str::to_owned);
        let mut data = words(&["0".repeat(64).as_str(); 6]);
        // A tick beyond 24 bits.
        data.replace_range(2 + 4 * 64..2 + 5 * 64, &format!("{:064x}", 1u64 << 30));
        assert!(decode(&topics, &data).is_err());
    }
}
