//! Per-order decoding of Crystal `OrdersUpdated` and `Fill` chain logs.
//!
//! Crystal emits order-granular data on chain: every `OrdersUpdated` entry and
//! every `Fill` carries the affected maker order id (see CrystalMarket.sol at
//! 0c0ecd74f87e479a6b9087e5a434aa59092c38b4). The legacy [`super::event_book`]
//! path discards those ids and collapses everything to price-level deltas. This
//! module keeps the ids so the feed can be normalized order-by-order.
//!
//! Encodings (big-endian 32-byte words):
//! - `OrdersUpdated` `bytes` payload is a length-prefixed array of order words:
//!   `flag(top byte) | price<<168 (80b) | orderId<<112 (56b) | size (112b)`.
//!   flag high nibble: 2/3 = place, 0/1 = cancel, 4/5 = decrease; even = bid,
//!   odd = ask. Place `size` is the order size, cancel `size` is the removed
//!   size, decrease `size` is the amount removed.
//! - `Fill(market, owner, fillInfo, fillAmount)`: `fillInfo =
//!   flag | price<<168 | makerOrderId<<112 | remainingSize (112b)`; flag encodes
//!   the taker side (0 buy / 1 sell), so the maker side is the opposite.
//!   `fillAmount` packs two uint128s: the low 128 bits are the fill quantity in
//!   the maker's outgoing units (quote for a resting bid, base for a resting
//!   ask), matching the `remainingSize` units, and the high 128 bits are what
//!   the maker received, in the opposite denomination. The gap between the two,
//!   valued at the fill price, is the maker fee, which is negative when the
//!   venue pays a rebate.
use super::decode::bytes as abi_bytes;
use super::event_book::{fill_topic, integer, orders_topic};
use anyhow::{Context, Result, ensure};
use monte_core::Side;
use serde_json::Value;

/// A decoded per-order lifecycle event from a single Crystal chain log entry.
///
/// Sizes stay in raw venue units (quote-denominated for bids, base-denominated
/// for asks); unit conversion happens in the normalizer, which knows the price.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CrystalOrderEvent {
    /// A resting limit order was placed.
    Place {
        side: Side,
        price_raw: u128,
        order_id: u128,
        size_raw: u128,
    },
    /// A resting order was fully removed (cancel or self-trade-prevention).
    Cancel {
        side: Side,
        price_raw: u128,
        order_id: u128,
        size_raw: u128,
    },
    /// A resting order's size was reduced without removing it.
    Decrease {
        side: Side,
        price_raw: u128,
        order_id: u128,
        removed_raw: u128,
    },
    /// A resting maker order was consumed by a taker.
    Fill {
        maker_side: Side,
        price_raw: u128,
        order_id: u128,
        fill_raw: u128,
        remaining_raw: u128,
        /// What the maker received, in the opposite denomination to
        /// `fill_raw`. `None` for rows recorded before the field existed, so a
        /// consumer can tell "no fee charged" from "fee not recorded".
        received_raw: Option<u128>,
    },
}

#[allow(dead_code)] // accessors consumed by the forthcoming order-by-order normalizer
impl CrystalOrderEvent {
    pub(crate) fn side(&self) -> Side {
        match *self {
            CrystalOrderEvent::Place { side, .. }
            | CrystalOrderEvent::Cancel { side, .. }
            | CrystalOrderEvent::Decrease { side, .. } => side,
            CrystalOrderEvent::Fill { maker_side, .. } => maker_side,
        }
    }

    pub(crate) fn price_raw(&self) -> u128 {
        match *self {
            CrystalOrderEvent::Place { price_raw, .. }
            | CrystalOrderEvent::Cancel { price_raw, .. }
            | CrystalOrderEvent::Decrease { price_raw, .. }
            | CrystalOrderEvent::Fill { price_raw, .. } => price_raw,
        }
    }

    pub(crate) fn order_id(&self) -> u128 {
        match *self {
            CrystalOrderEvent::Place { order_id, .. }
            | CrystalOrderEvent::Cancel { order_id, .. }
            | CrystalOrderEvent::Decrease { order_id, .. }
            | CrystalOrderEvent::Fill { order_id, .. } => order_id,
        }
    }
}

/// Decode the per-order events carried by one chain log, in log order.
///
/// Returns an empty vec for logs that are neither `OrdersUpdated` nor `Fill`
/// (for example aggregate `Trade` logs), so callers can pass every log for a
/// market without pre-filtering.
pub(crate) fn decode_log(log: &Value) -> Result<Vec<CrystalOrderEvent>> {
    let (orders, fill) = (orders_topic(), fill_topic());
    let kind = log["topics"][0].as_str().context("event topic missing")?;
    let data = abi_bytes(log["data"].as_str().context("event data missing")?)?;
    if kind == orders {
        decode_orders_updated(&data)
    } else if kind == fill {
        Ok(vec![decode_fill(&data)?])
    } else {
        Ok(Vec::new())
    }
}

fn decode_orders_updated(data: &[u8]) -> Result<Vec<CrystalOrderEvent>> {
    ensure!(
        data.len() >= 64 && integer(&data[..32])? == 32,
        "invalid OrdersUpdated offset"
    );
    let len = usize::try_from(integer(&data[32..64])?)?;
    ensure!(
        len % 32 == 0 && len == data.len() - 64,
        "invalid OrdersUpdated length"
    );
    let mut events = Vec::with_capacity(len / 32);
    for word in data[64..].chunks_exact(32) {
        let flag = word[0] >> 4;
        ensure!(word[0] & 15 == 0 && flag <= 5, "invalid OrdersUpdated flag");
        let side = if flag % 2 == 0 { Side::Buy } else { Side::Sell };
        let price_raw = integer(&word[1..11])?;
        let order_id = integer(&word[11..18])?;
        let size_raw = integer(&word[18..32])?;
        events.push(match flag {
            2 | 3 => CrystalOrderEvent::Place {
                side,
                price_raw,
                order_id,
                size_raw,
            },
            0 | 1 => CrystalOrderEvent::Cancel {
                side,
                price_raw,
                order_id,
                size_raw,
            },
            _ => CrystalOrderEvent::Decrease {
                side,
                price_raw,
                order_id,
                removed_raw: size_raw,
            },
        });
    }
    Ok(events)
}

fn decode_fill(data: &[u8]) -> Result<CrystalOrderEvent> {
    ensure!(
        data.len() == 64 && data[0] & 15 == 0 && data[0] >> 4 <= 1,
        "invalid Fill ABI"
    );
    // flag encodes the taker side; the resting maker order sits on the opposite
    // side. flag 1 (taker sell) consumes bids, so the maker order is a bid.
    let maker_side = if data[0] >> 4 == 1 {
        Side::Buy
    } else {
        Side::Sell
    };
    let price_raw = integer(&data[1..11])?;
    let order_id = integer(&data[11..18])?;
    let remaining_raw = integer(&data[18..32])?;
    let received_raw = integer(&data[32..48])?;
    let fill_raw = integer(&data[48..64])?;
    Ok(CrystalOrderEvent::Fill {
        maker_side,
        price_raw,
        order_id,
        fill_raw,
        remaining_raw,
        received_raw: Some(received_raw),
    })
}

#[cfg(test)]
#[path = "order_events_tests.rs"]
mod tests;
