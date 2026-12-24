//! `PlaceMultiLimitOrder` and `PlaceMultiLimitOrderV2`: post-only orders on
//! both sides in one instruction, with the same accounts as `PlaceLimitOrder`.
//!
//! Order entry sends `PlaceMultiLimitOrder` whenever 2 or more post-only
//! orders are queued in the same round, carrying a packet-level
//! `client_order_id`. Because `PlaceMultiLimitOrder` silently skips crossing
//! or cap-exceeding orders without failing the transaction, any order in the
//! packet that does not appear on `traderState` once its landed slot flushes
//! is settled as rejected (`PostOnlyWouldCross`).
//!
//! Layouts follow `rise/rust/ix/src/multi_limit_order.rs` and
//! `order_packet.rs`.

use super::instructions::{MarketAccounts, push_option_u64};
use crate::solana::Instruction;

pub(crate) const PLACE_MULTI_LIMIT_ORDER: [u8; 8] = [236, 208, 221, 172, 141, 226, 129, 84];
pub(crate) const PLACE_MULTI_LIMIT_ORDER_V2: [u8; 8] = [64, 111, 40, 210, 2, 177, 38, 178];

/// The largest scale-order set id a `PlaceMultiLimitOrderV2` packet may name.
pub const MAX_SCALE_SET_ID: u8 = 127;
/// Bit 7 of the wire `scale_set_id`: the packet continues a ladder an
/// earlier packet started, so the program skips its duplicate-id check.
const SCALE_SET_CONTINUATION_BIT: u8 = 0x80;
/// `CondensedOrderV2` flag bits.
const CONDENSED_SLIDE: u8 = 1 << 0;
const CONDENSED_REDUCE_ONLY: u8 = 1 << 1;

/// A packet the program would refuse to decode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PacketError {
    /// A scale-order set id above [`MAX_SCALE_SET_ID`].
    ScaleSetIdTooLarge(u8),
    /// A continuation packet with no scale-order set id.
    ContinuationWithoutScaleSetId,
}

impl std::fmt::Display for PacketError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ScaleSetIdTooLarge(id) => {
                write!(f, "scale_set_id {id} is above {MAX_SCALE_SET_ID}")
            }
            Self::ContinuationWithoutScaleSetId => {
                write!(f, "a continuation packet needs a nonzero scale_set_id")
            }
        }
    }
}

impl std::error::Error for PacketError {}

impl MarketAccounts {
    /// `PlaceMultiLimitOrder`: post-only orders on both sides in one
    /// instruction.
    pub fn place_multi_limit_order(&self, packet: &MultipleOrderPacket) -> Instruction {
        let orders = packet.bids.len() + packet.asks.len();
        let mut data = Vec::with_capacity(8 + 8 + orders * 25 + 18);
        data.extend_from_slice(&PLACE_MULTI_LIMIT_ORDER);
        for side in [&packet.bids, &packet.asks] {
            data.extend_from_slice(&(side.len() as u32).to_le_bytes());
            for order in side {
                data.extend_from_slice(&order.price_in_ticks.to_le_bytes());
                data.extend_from_slice(&order.size_in_base_lots.to_le_bytes());
                push_option_u64(&mut data, order.last_valid_slot);
            }
        }
        push_option_u128(&mut data, packet.client_order_id);
        data.push(u8::from(packet.slide));
        self.instruction(data)
    }

    /// `PlaceMultiLimitOrderV2`: [`Self::place_multi_limit_order`] with
    /// per-order slide and reduce-only flags and a scale-order set id. The
    /// account list is the same.
    pub fn place_multi_limit_order_v2(
        &self,
        packet: &MultipleOrderPacketV2,
    ) -> Result<Instruction, PacketError> {
        let scale_set_id = packet.scale_set_tag()?;
        let orders = packet.bids.len() + packet.asks.len();
        let mut data = Vec::with_capacity(8 + 8 + orders * 25 + 18);
        data.extend_from_slice(&PLACE_MULTI_LIMIT_ORDER_V2);
        for side in [&packet.bids, &packet.asks] {
            data.extend_from_slice(&(side.len() as u32).to_le_bytes());
            for order in side {
                data.extend_from_slice(&order.price_in_ticks.to_le_bytes());
                data.extend_from_slice(&order.size_in_base_lots.to_le_bytes());
                // A fixed-width slot: 0 is no expiry.
                data.extend_from_slice(&order.last_valid_slot.unwrap_or(0).to_le_bytes());
                let mut flags = 0;
                if order.slide {
                    flags |= CONDENSED_SLIDE;
                }
                if order.reduce_only {
                    flags |= CONDENSED_REDUCE_ONLY;
                }
                data.push(flags);
            }
        }
        push_option_u128(&mut data, packet.client_order_id);
        data.push(scale_set_id);
        Ok(self.instruction(data))
    }
}

/// Borsh `Option<[u8; 16]>` of a little-endian client order id.
fn push_option_u128(data: &mut Vec<u8>, value: Option<u128>) {
    match value {
        Some(value) => {
            data.push(1);
            data.extend_from_slice(&value.to_le_bytes());
        }
        None => data.push(0),
    }
}

/// One post-only order of a `PlaceMultiLimitOrder` packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CondensedOrder {
    pub price_in_ticks: u64,
    pub size_in_base_lots: u64,
    /// The last slot the order may rest in; `None` for no expiry.
    pub last_valid_slot: Option<u64>,
}

/// `PlaceMultiLimitOrder`'s packet: post-only bids and asks. The program
/// places bids first, then asks, each in the order given.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultipleOrderPacket {
    pub bids: Vec<CondensedOrder>,
    pub asks: Vec<CondensedOrder>,
    /// The client order id every order in the packet carries.
    pub client_order_id: Option<u128>,
    /// Reprice an order that would cross to the top of the book instead of
    /// skipping it.
    pub slide: bool,
}

/// One post-only order of a `PlaceMultiLimitOrderV2` packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CondensedOrderV2 {
    pub price_in_ticks: u64,
    pub size_in_base_lots: u64,
    /// The last slot the order may rest in; `None` (or `Some(0)`, which the
    /// wire cannot tell apart) for no expiry.
    pub last_valid_slot: Option<u64>,
    /// Reprice the order to the top of the book instead of skipping it if it
    /// would cross.
    pub slide: bool,
    pub reduce_only: bool,
}

/// `PlaceMultiLimitOrderV2`'s packet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultipleOrderPacketV2 {
    pub bids: Vec<CondensedOrderV2>,
    pub asks: Vec<CondensedOrderV2>,
    /// The client order id every order in the packet carries.
    pub client_order_id: Option<u128>,
    /// 0: no scale-order set; 1 to [`MAX_SCALE_SET_ID`]: the ladder's id,
    /// which must not already tag one of the trader's resting orders unless
    /// `scale_set_continuation` is set.
    pub scale_set_id: u8,
    /// The packet continues a ladder split across transactions.
    pub scale_set_continuation: bool,
}

impl MultipleOrderPacketV2 {
    /// The wire `scale_set_id` byte: the id, with bit 7 set for a
    /// continuation.
    fn scale_set_tag(&self) -> Result<u8, PacketError> {
        if self.scale_set_id > MAX_SCALE_SET_ID {
            return Err(PacketError::ScaleSetIdTooLarge(self.scale_set_id));
        }
        match (self.scale_set_id, self.scale_set_continuation) {
            (0, true) => Err(PacketError::ContinuationWithoutScaleSetId),
            (id, true) => Ok(id | SCALE_SET_CONTINUATION_BIT),
            (id, false) => Ok(id),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::phoenix::order_entry::instructions::tests::{
        accounts, discriminant, key, market_metas,
    };

    #[test]
    fn discriminants_match_the_sdk_catalog() {
        assert_eq!(
            discriminant("place_multi_limit_order"),
            PLACE_MULTI_LIMIT_ORDER
        );
        assert_eq!(
            discriminant("place_multi_limit_order_v2"),
            PLACE_MULTI_LIMIT_ORDER_V2
        );
    }

    #[test]
    fn both_versions_name_the_market_action_accounts() {
        let accounts = accounts();
        let expected = market_metas(&accounts.cancel_all());
        let v1 = accounts.place_multi_limit_order(&MultipleOrderPacket::default());
        let v2 = accounts
            .place_multi_limit_order_v2(&MultipleOrderPacketV2::default())
            .unwrap();
        for ix in [v1, v2] {
            assert_eq!(market_metas(&ix), expected);
            assert_eq!(ix.program_id, key(1));
        }
    }

    #[test]
    fn multi_limit_order_bytes() {
        let packet = MultipleOrderPacket {
            bids: vec![CondensedOrder {
                price_in_ticks: 50_000,
                size_in_base_lots: 1_000,
                last_valid_slot: None,
            }],
            asks: vec![
                CondensedOrder {
                    price_in_ticks: 51_000,
                    size_in_base_lots: 500,
                    last_valid_slot: Some(999),
                },
                CondensedOrder {
                    price_in_ticks: 52_000,
                    size_in_base_lots: 7,
                    last_valid_slot: None,
                },
            ],
            client_order_id: Some(0x0102030405060708090a0b0c0d0e0f10),
            slide: true,
        };
        let data = accounts().place_multi_limit_order(&packet).data;
        let mut expected = PLACE_MULTI_LIMIT_ORDER.to_vec();
        expected.extend(1_u32.to_le_bytes());
        expected.extend(50_000_u64.to_le_bytes());
        expected.extend(1_000_u64.to_le_bytes());
        expected.push(0);
        expected.extend(2_u32.to_le_bytes());
        expected.extend(51_000_u64.to_le_bytes());
        expected.extend(500_u64.to_le_bytes());
        expected.push(1);
        expected.extend(999_u64.to_le_bytes());
        expected.extend(52_000_u64.to_le_bytes());
        expected.extend(7_u64.to_le_bytes());
        expected.push(0);
        expected.push(1);
        expected.extend([16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1]);
        expected.push(1);
        assert_eq!(data, expected);

        let empty = accounts()
            .place_multi_limit_order(&MultipleOrderPacket::default())
            .data;
        let mut expected = PLACE_MULTI_LIMIT_ORDER.to_vec();
        expected.extend([0; 8]);
        expected.extend([0, 0]);
        assert_eq!(empty, expected);
    }

    /// `rise/rust/ix/src/order_packet.rs`'s `V2_PARITY_PACKET_BYTES`, shared
    /// with the SDK's TypeScript parity test.
    const V2_PARITY_PACKET_BYTES: &[u8] = &[
        1, 0, 0, 0, 80, 195, 0, 0, 0, 0, 0, 0, 232, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        1, 0, 0, 0, 56, 199, 0, 0, 0, 0, 0, 0, 244, 1, 0, 0, 0, 0, 0, 0, 231, 3, 0, 0, 0, 0, 0, 0,
        2, 1, 16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 7,
    ];

    fn v2_parity_packet(continuation: bool) -> MultipleOrderPacketV2 {
        MultipleOrderPacketV2 {
            bids: vec![CondensedOrderV2 {
                price_in_ticks: 50_000,
                size_in_base_lots: 1_000,
                last_valid_slot: None,
                slide: false,
                reduce_only: false,
            }],
            asks: vec![CondensedOrderV2 {
                price_in_ticks: 51_000,
                size_in_base_lots: 500,
                last_valid_slot: Some(999),
                slide: false,
                reduce_only: true,
            }],
            client_order_id: Some(0x0102030405060708090a0b0c0d0e0f10),
            scale_set_id: 7,
            scale_set_continuation: continuation,
        }
    }

    #[test]
    fn multi_limit_order_v2_bytes_match_the_sdk_parity_vector() {
        let data = accounts()
            .place_multi_limit_order_v2(&v2_parity_packet(false))
            .unwrap()
            .data;
        let mut expected = PLACE_MULTI_LIMIT_ORDER_V2.to_vec();
        expected.extend(V2_PARITY_PACKET_BYTES);
        assert_eq!(data, expected);

        // A continuation sets bit 7 of the trailing scale-set byte: 7 | 0x80.
        let data = accounts()
            .place_multi_limit_order_v2(&v2_parity_packet(true))
            .unwrap()
            .data;
        *expected.last_mut().unwrap() = 135;
        assert_eq!(data, expected);
    }

    #[test]
    fn multi_limit_order_v2_flags_pack_slide_and_reduce_only() {
        let packet = MultipleOrderPacketV2 {
            bids: vec![CondensedOrderV2 {
                price_in_ticks: 1,
                size_in_base_lots: 2,
                last_valid_slot: Some(3),
                slide: true,
                reduce_only: true,
            }],
            ..MultipleOrderPacketV2::default()
        };
        let data = accounts().place_multi_limit_order_v2(&packet).unwrap().data;
        let mut expected = PLACE_MULTI_LIMIT_ORDER_V2.to_vec();
        expected.extend(1_u32.to_le_bytes());
        expected.extend(1_u64.to_le_bytes());
        expected.extend(2_u64.to_le_bytes());
        expected.extend(3_u64.to_le_bytes());
        expected.push(0b11);
        expected.extend(0_u32.to_le_bytes());
        expected.extend([0, 0]);
        assert_eq!(data, expected);
    }

    /// The program refuses either packet; building one would only fail on chain.
    #[test]
    fn multi_limit_order_v2_refuses_scale_set_ids_the_program_refuses() {
        let accounts = accounts();
        let too_large = MultipleOrderPacketV2 {
            scale_set_id: 128,
            ..MultipleOrderPacketV2::default()
        };
        assert_eq!(
            accounts.place_multi_limit_order_v2(&too_large),
            Err(PacketError::ScaleSetIdTooLarge(128))
        );
        let orphan = MultipleOrderPacketV2 {
            scale_set_continuation: true,
            ..MultipleOrderPacketV2::default()
        };
        assert_eq!(
            accounts.place_multi_limit_order_v2(&orphan),
            Err(PacketError::ContinuationWithoutScaleSetId)
        );
    }
}
