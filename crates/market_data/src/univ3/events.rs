//! A Uniswap v3 pool's events that change its book.
//!
//! - `Swap(sender, recipient, amount0, amount1, sqrtPriceX96, liquidity,
//!   tick)`: what the pool received (positive) and paid (negative) of each
//!   token, the opposite of v4's sign, and the pool's state after the swap.
//! - `Mint(sender, owner, tickLower, tickUpper, amount, amount0, amount1)`
//!   and `Burn(owner, tickLower, tickUpper, amount, amount0, amount1)`:
//!   liquidity added or removed over a range.
//!
//! `Collect`, `Flash`, and the oracle and protocol-fee events change no price
//! and no liquidity, so they are not recorded. The protocol's cut comes out
//! of the pool's fee, so a change to it leaves what a swapper pays alone.
use crate::clmm::PoolChange;
use crate::clmm::abi::{signed, unsigned};
use monte_venues::evm::abi::event_topic_hex;
use monte_venues::evm::hex::decode_hex_data;
use anyhow::{Context, Result, ensure};
use num_bigint::BigUint;
use std::sync::LazyLock;

static SWAP_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Swap(address,address,int256,int256,uint160,uint128,int24)"));
static MINT_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Mint(address,address,int24,int24,uint128,uint256,uint256)"));
static BURN_TOPIC: LazyLock<String> =
    LazyLock::new(|| event_topic_hex("Burn(address,int24,int24,uint128,uint256,uint256)"));

pub(crate) fn swap_topic() -> &'static str {
    &SWAP_TOPIC
}

pub(crate) fn mint_topic() -> &'static str {
    &MINT_TOPIC
}

pub(crate) fn burn_topic() -> &'static str {
    &BURN_TOPIC
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PoolEvent {
    Swap {
        sender: String,
        recipient: String,
        /// Raw token0 the pool received (positive) or paid (negative).
        amount0: i128,
        amount1: i128,
        sqrt_price_x96: BigUint,
        liquidity: u128,
        tick: i32,
    },
    Mint {
        sender: String,
        owner: String,
        tick_lower: i32,
        tick_upper: i32,
        amount: u128,
        amount0: BigUint,
        amount1: BigUint,
    },
    Burn {
        owner: String,
        tick_lower: i32,
        tick_upper: i32,
        amount: u128,
        amount0: BigUint,
        amount1: BigUint,
    },
}

impl PoolEvent {
    /// What the event does to the pool, with a swap signed from the
    /// swapper's side as every pool change is.
    pub(crate) fn change(&self) -> Result<PoolChange> {
        Ok(match self {
            Self::Swap {
                amount0,
                amount1,
                sqrt_price_x96,
                liquidity,
                tick,
                ..
            } => PoolChange::Swap {
                fee_pips: None,
                amount0: amount0.checked_neg().context("swap amount0 out of range")?,
                amount1: amount1.checked_neg().context("swap amount1 out of range")?,
                sqrt_price_x96: sqrt_price_x96.clone(),
                liquidity: *liquidity,
                tick: *tick,
            },
            Self::Mint {
                tick_lower,
                tick_upper,
                amount,
                ..
            } => PoolChange::Liquidity {
                lower: *tick_lower,
                upper: *tick_upper,
                delta: i128::try_from(*amount).context("minted liquidity out of range")?,
            },
            Self::Burn {
                tick_lower,
                tick_upper,
                amount,
                ..
            } => PoolChange::Liquidity {
                lower: *tick_lower,
                upper: *tick_upper,
                delta: -i128::try_from(*amount).context("burned liquidity out of range")?,
            },
        })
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
    let topic = |index: usize| -> Result<Vec<u8>> {
        let topic = topics
            .get(index)
            .with_context(|| format!("pool event has no topic {index}"))?;
        let bytes = decode_hex_data(topic).context("invalid topic")?;
        ensure!(bytes.len() == 32, "topic {topic} is not a word");
        Ok(bytes)
    };
    let address = |word: &[u8]| format!("0x{}", hex::encode(&word[12..]));
    let tick =
        |word: &[u8]| -> Result<i32> { Ok(i32::try_from(signed(word, 24)?).expect("24 bits")) };
    let liquidity = |word: &[u8]| -> Result<u128> {
        Ok(u128::try_from(unsigned(word, 128)?).expect("128 bits"))
    };
    let event = if topic0 == swap_topic() {
        PoolEvent::Swap {
            sender: address(&topic(1)?),
            recipient: address(&topic(2)?),
            // `int256`, but a pool's balances are far inside `int128`.
            amount0: signed(word(0)?, 128)?,
            amount1: signed(word(1)?, 128)?,
            sqrt_price_x96: unsigned(word(2)?, 160)?,
            liquidity: liquidity(word(3)?)?,
            tick: tick(word(4)?)?,
        }
    } else if topic0 == mint_topic() {
        PoolEvent::Mint {
            sender: address(word(0)?),
            owner: address(&topic(1)?),
            tick_lower: tick(&topic(2)?)?,
            tick_upper: tick(&topic(3)?)?,
            amount: liquidity(word(1)?)?,
            amount0: unsigned(word(2)?, 256)?,
            amount1: unsigned(word(3)?, 256)?,
        }
    } else if topic0 == burn_topic() {
        PoolEvent::Burn {
            owner: address(&topic(1)?),
            tick_lower: tick(&topic(2)?)?,
            tick_upper: tick(&topic(3)?)?,
            amount: liquidity(word(0)?)?,
            amount0: unsigned(word(1)?, 256)?,
            amount1: unsigned(word(2)?, 256)?,
        }
    } else {
        return Ok(None);
    };
    Ok(Some(event))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUTER: &str = "0x000000000000000000000000fe31f71c1b106eac32f1a19239c9a9a72ddfb900";
    const SWAPPER: &str = "0x000000000000000000000000bfcd5a5e7757a0c09b2521533946fe50bcfd5182";
    const POSITIONS: &str = "0x0000000000000000000000007197e214c0b767cfb76fb734ab638e2c192f4e53";

    fn words(words: &[&str]) -> String {
        format!("0x{}", words.concat())
    }

    #[test]
    fn topics_are_uniswap_v3s() {
        assert_eq!(
            swap_topic(),
            "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
        );
        assert_eq!(
            mint_topic(),
            "0x7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde"
        );
        assert_eq!(
            burn_topic(),
            "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c"
        );
    }

    /// A buy of 99.15 MON for 0.874856 USDC on the MON/USDC 0.3% pool: block
    /// 126,600,884, log 0x7e. The pool paid MON, so the swapper bought it.
    #[test]
    fn a_swap_is_signed_from_the_pools_side_and_changes_from_the_swappers() {
        let topics = [swap_topic(), ROUTER, SWAPPER].map(str::to_owned);
        let data = words(&[
            "fffffffffffffffffffffffffffffffffffffffffffffffa9ffdb3733142c2c8",
            "00000000000000000000000000000000000000000000000000000000000d5968",
            "000000000000000000000000000000000000000000000192d56448cf099328f9",
            "00000000000000000000000000000000000000000000000034099f731a299464",
            "fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb0fb4",
        ]);
        let event = decode(&topics, &data).unwrap().unwrap();
        let PoolEvent::Swap {
            sender,
            recipient,
            amount0,
            amount1,
            sqrt_price_x96,
            liquidity,
            tick,
        } = &event
        else {
            panic!("not a swap: {event:?}");
        };
        assert_eq!(sender, "0xfe31f71c1b106eac32f1a19239c9a9a72ddfb900");
        assert_eq!(recipient, "0xbfcd5a5e7757a0c09b2521533946fe50bcfd5182");
        assert_eq!((*amount0, *amount1), (-99_151_896_513_789_902_136, 874_856));
        assert_eq!(sqrt_price_x96.to_string(), "7430967612713045534969");
        assert_eq!((*liquidity, *tick), (3_749_703_481_471_636_580, -323_660));
        let PoolChange::Swap {
            amount0, amount1, ..
        } = event.change().unwrap()
        else {
            panic!("not a swap");
        };
        assert_eq!((amount0, amount1), (99_151_896_513_789_902_136, -874_856));
    }

    /// Block 126,600,889, log 0xd9.
    #[test]
    fn a_mint_adds_its_liquidity_over_its_range() {
        let topics = [
            mint_topic(),
            POSITIONS,
            "0xfffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb0c44",
            "0xfffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb0fc8",
        ]
        .map(str::to_owned);
        let data = words(&[
            "0000000000000000000000007197e214c0b767cfb76fb734ab638e2c192f4e53",
            "0000000000000000000000000000000000000000000000000415010620731975",
            "0000000000000000000000000000000000000000000000a9223d4dc8b748bce2",
            "0000000000000000000000000000000000000000000000000000000046c9bef8",
        ]);
        let event = decode(&topics, &data).unwrap().unwrap();
        let PoolEvent::Mint {
            amount0, amount1, ..
        } = &event
        else {
            panic!("not a mint: {event:?}");
        };
        assert_eq!(amount0.to_string(), "3119966962152246918370");
        assert_eq!(amount1.to_string(), "1187626744");
        assert_eq!(
            event.change().unwrap(),
            PoolChange::Liquidity {
                lower: -324_540,
                upper: -323_640,
                delta: 294_142_476_488_481_141,
            }
        );
    }

    /// Block 126,600,889, log 0xa8.
    #[test]
    fn a_burn_removes_its_liquidity() {
        let topics = [
            burn_topic(),
            POSITIONS,
            "0xfffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb0ed8",
            "0xfffffffffffffffffffffffffffffffffffffffffffffffffffffffffffb125c",
        ]
        .map(str::to_owned);
        let data = words(&[
            "0000000000000000000000000000000000000000000000000411cf5f177eb551",
            "000000000000000000000000000000000000000000001620bf21e1160d7c602f",
            "0000000000000000000000000000000000000000000000000000000011f0d25a",
        ]);
        let event = decode(&topics, &data).unwrap().unwrap();
        assert_eq!(
            event.change().unwrap(),
            PoolChange::Liquidity {
                lower: -323_880,
                upper: -322_980,
                delta: -293_243_458_078_815_569,
            }
        );
    }

    #[test]
    fn an_unrecorded_event_is_skipped() {
        let collect = "0x70935338e69775456a85ddef226c395fb668b63fa0115f5f20610b388e6ca9c0";
        let topics = [collect.to_owned()];
        assert_eq!(decode(&topics, "0x").unwrap(), None);
    }
}
