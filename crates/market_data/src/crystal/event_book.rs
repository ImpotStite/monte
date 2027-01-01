//! Exact resting-liquidity deltas from OrdersUpdated and Fill events.
//! See CrystalMarket.sol at 0c0ecd74f87e479a6b9087e5a434aa59092c38b4.
use super::CrystalMarket;
use super::decode::{bytes as abi_bytes, topic};
use anyhow::{Context, Result, ensure};
use monte_venues::evm::hex::hex_data;
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) fn orders_topic() -> String {
    topic("OrdersUpdated(address,address,bytes)")
}
pub(super) fn fill_topic() -> String {
    topic("Fill(address,address,uint256,uint256)")
}

pub(super) fn integer(bytes: &[u8]) -> Result<u128> {
    ensure!(bytes.len() <= 32, "oversized integer");
    let split = bytes.len().saturating_sub(16);
    ensure!(
        bytes[..split].iter().all(|b| *b == 0),
        "integer exceeds u128"
    );
    Ok(bytes[split..]
        .iter()
        .fold(0, |a, b| (a << 8) | u128::from(*b)))
}

#[derive(Clone, Debug)]
pub(super) struct Rules {
    pub market_type: u128,
    pub tick_size: u128,
    pub max_price: u128,
}

impl Rules {
    pub fn tick(&self, price: u128) -> Result<u128> {
        ensure!(
            self.tick_size > 0 && price.is_multiple_of(self.tick_size),
            "invalid Crystal tick size or price"
        );
        let p = price / self.tick_size;
        if self.market_type == 0 || p <= 100_000 {
            return Ok(p);
        }
        ensure!(
            self.market_type == 1 && p <= 1_000_000_000_000_000,
            "unsupported Crystal tick grid"
        );
        let mut step = 10;
        let mut offset = 90_000;
        while p >= step * 100_000 && step < 10_000_000_000 {
            step *= 10;
            offset += 90_000;
        }
        ensure!(p.is_multiple_of(step), "invalid Crystal price tick");
        Ok(offset + p / step)
    }
}

/// Price-level book reconstruction, retained as the oracle the per-order decode
/// is validated against (see `order_events` / `event_book` tests).
#[allow(dead_code)]
#[derive(Clone, Debug)]
pub(super) struct EventBook {
    pub rules: Rules,
    pub bids: BTreeMap<u128, u128>,
    pub asks: BTreeMap<u128, u128>,
}

#[allow(dead_code)]
impl EventBook {
    /// OrdersUpdated is buffered and may follow fills of newly placed orders.
    /// Sum deltas first; intermediate log-order balances need not be positive.
    pub fn apply_block(&mut self, logs: &[Value]) -> Result<()> {
        let (orders, fill) = (orders_topic(), fill_topic());
        let mut changes = BTreeMap::<(bool, u128), i128>::new();
        for log in logs {
            let kind = log["topics"][0].as_str().context("event topic missing")?;
            if kind != orders && kind != fill {
                continue;
            }
            let data = abi_bytes(log["data"].as_str().context("event data missing")?)?;
            if kind == orders {
                ensure!(
                    data.len() >= 64 && integer(&data[..32])? == 32,
                    "invalid OrdersUpdated offset"
                );
                let len = usize::try_from(integer(&data[32..64])?)?;
                ensure!(
                    len % 32 == 0 && len == data.len() - 64,
                    "invalid OrdersUpdated length"
                );
                for w in data[64..].chunks_exact(32) {
                    let flag = w[0] >> 4;
                    ensure!(w[0] & 15 == 0 && flag <= 5, "invalid OrdersUpdated flag");
                    let price = integer(&w[1..11])?;
                    let size = i128::try_from(integer(&w[18..32])?)?;
                    let delta = if flag == 2 || flag == 3 { size } else { -size };
                    add_delta(&mut changes, flag % 2 == 0, price, delta)?;
                }
            } else {
                ensure!(
                    data.len() == 64 && data[0] & 15 == 0 && data[0] >> 4 <= 1,
                    "invalid Fill ABI"
                );
                // Fill side is the resting maker order: flag 1 (buy) consumes bids.
                // Low 128 bits of fillAmount are the maker's outgoing tokens:
                // quote for a resting bid, base for a resting ask.
                let price = integer(&data[1..11])?;
                let size = i128::try_from(integer(&data[48..64])?)?;
                add_delta(&mut changes, data[0] >> 4 == 1, price, -size)?;
            }
        }
        let mut updates = Vec::new();
        for ((bid, price), delta) in changes {
            ensure!(
                price > 0 && price < self.rules.max_price,
                "invalid Crystal event price"
            );
            self.rules.tick(price)?;
            let levels = if bid { &self.bids } else { &self.asks };
            let old = i128::try_from(levels.get(&price).copied().unwrap_or(0))?;
            let size = old
                .checked_add(delta)
                .context("Crystal liquidity overflow")?;
            ensure!(
                (0..(1_i128 << 112)).contains(&size),
                "Crystal liquidity underflow/overflow at price {price}; missing events or incomplete seed"
            );
            updates.push((bid, price, size as u128));
        }
        for (bid, price, size) in updates {
            let levels = if bid { &mut self.bids } else { &mut self.asks };
            if size == 0 {
                levels.remove(&price);
            } else {
                levels.insert(price, size);
            }
        }
        if let (Some((bid, _)), Some((ask, _))) =
            (self.bids.last_key_value(), self.asks.first_key_value())
        {
            ensure!(bid < ask, "crossed reconstructed Crystal book");
        }
        Ok(())
    }

    /// Preserve the existing block-end archive ABI and its depth/distance limits.
    pub fn snapshot(&self, market: &CrystalMarket) -> Result<String> {
        let bid = self.bids.last_key_value().map_or(0, |(p, _)| *p);
        let ask = self
            .asks
            .first_key_value()
            .map_or(self.rules.max_price, |(p, _)| *p);
        let bid_tick = self.rules.tick(bid)?;
        let ask_tick = self.rules.tick(ask)?;
        let mut bids = Vec::new();
        for (&price, &size) in self.bids.iter().rev() {
            if bids.len() / 32 >= market.max_levels as usize
                || bid_tick - self.rules.tick(price)? >= market.distance as u128
            {
                break;
            }
            bids.extend_from_slice(&price.to_be_bytes());
            bids.extend_from_slice(&size.to_be_bytes());
        }
        let mut asks = Vec::new();
        for (&price, &size) in &self.asks {
            if asks.len() / 32 >= market.max_levels as usize
                || self.rules.tick(price)? - ask_tick >= market.distance as u128
            {
                break;
            }
            asks.extend_from_slice(&price.to_be_bytes());
            asks.extend_from_slice(&size.to_be_bytes());
        }
        let mut raw = Vec::new();
        for x in [bid, ask, 128, 160 + bids.len() as u128, bids.len() as u128] {
            put_word(&mut raw, x);
        }
        raw.extend(bids);
        put_word(&mut raw, asks.len() as u128);
        raw.extend(asks);
        Ok(hex_data(raw))
    }
}

#[allow(dead_code)]
fn add_delta(
    changes: &mut BTreeMap<(bool, u128), i128>,
    bid: bool,
    price: u128,
    delta: i128,
) -> Result<()> {
    let value = changes.entry((bid, price)).or_default();
    *value = value
        .checked_add(delta)
        .context("Crystal event delta overflow")?;
    Ok(())
}

#[allow(dead_code)]
fn put_word(out: &mut Vec<u8>, value: u128) {
    out.extend([0; 16]);
    out.extend(value.to_be_bytes());
}

#[cfg(test)]
#[path = "event_book_tests.rs"]
mod tests;
