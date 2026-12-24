//! Phoenix Eternal order instructions, encoded by hand on the repo's own
//! Solana stack, plus the PDAs they name. The adapter sends
//! `PlaceLimitOrder`, `PlaceMultiLimitOrder`, `PlaceMarketOrder` (for IOC),
//! `CancelOrdersById`, and `CancelAll`. `CancelUpTo` and
//! `PlaceMultiLimitOrderV2` are public builders the adapter does not send.
//!
//! The layouts follow the Phoenix SDK (`rise/rust/ix`): an 8-byte discriminant,
//! `sha256("global:<snake_name>")[..8]`, then the Borsh-encoded arguments. The
//! byte tests below pin the discriminants against the SDK's diagnostics
//! catalog and the PDAs against the SDK's published addresses.

use crate::solana::{AccountMeta, Instruction, Pubkey, SolanaError};
use monte_core::Side;

/// The mainnet Phoenix Eternal program.
pub const PROD_PROGRAM_ID: &str = "EtrnLzgbS7nMMy5fbD42kXiUzGg8XQzJ972Xtk1cjWih";

pub(crate) const PLACE_LIMIT_ORDER: [u8; 8] = [108, 176, 33, 186, 146, 229, 1, 197];
pub(crate) const PLACE_MARKET_ORDER: [u8; 8] = [90, 118, 192, 252, 192, 99, 39, 145];
pub(crate) const CANCEL_ORDERS_BY_ID: [u8; 8] = [234, 204, 126, 94, 222, 22, 141, 24];
pub(crate) const CANCEL_ALL: [u8; 8] = [98, 191, 75, 220, 115, 40, 71, 237];
pub(crate) const CANCEL_UP_TO: [u8; 8] = [26, 209, 244, 253, 59, 175, 227, 54];

/// The program refuses a `CancelOrdersById` naming more orders.
pub const MAX_CANCEL_IDS: usize = 100;

/// `OrderPacketKind` Borsh tags.
const POST_ONLY: u8 = 0;
const LIMIT: u8 = 1;
const IMMEDIATE_OR_CANCEL: u8 = 2;
/// `SelfTradeBehavior::Abort`: an order that would trade with the account's
/// own resting order fails its transaction, so nothing is cancelled behind
/// the strategy's back.
const SELF_TRADE_ABORT: u8 = 0;
/// `OrderFlags::None`.
const NO_FLAGS: u8 = 0;

/// The program's fixed accounts: the program itself, its event-log PDA, and
/// its global configuration PDA.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProgramAccounts {
    pub program_id: Pubkey,
    pub log_authority: Pubkey,
    pub global_config: Pubkey,
}

impl ProgramAccounts {
    /// The PDAs `program_id` derives: `["log"]` and `["global"]`.
    pub fn derive(program_id: Pubkey) -> Result<Self, SolanaError> {
        let (log_authority, _) = Pubkey::find_program_address(&[b"log"], &program_id)?;
        let (global_config, _) = Pubkey::find_program_address(&[b"global"], &program_id)?;
        Ok(Self {
            program_id,
            log_authority,
            global_config,
        })
    }
}

/// The trader account PDA: `["trader", authority, [pda_index, subaccount_index]]`.
/// Subaccount 0 is the cross-margin account; others are isolated.
pub fn trader_account(
    program_id: &Pubkey,
    authority: &Pubkey,
    pda_index: u8,
    subaccount_index: u8,
) -> Result<Pubkey, SolanaError> {
    Pubkey::find_program_address(
        &[
            b"trader",
            authority.as_ref(),
            &[pda_index, subaccount_index],
        ],
        program_id,
    )
    .map(|(pda, _)| pda)
}

/// A market's spline collection PDA: `["spline", market]`.
pub fn spline_collection(program_id: &Pubkey, market: &Pubkey) -> Result<Pubkey, SolanaError> {
    Pubkey::find_program_address(&[b"spline", market.as_ref()], program_id).map(|(pda, _)| pda)
}

/// Every account a place or cancel names, in the program's order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarketAccounts {
    pub program: ProgramAccounts,
    pub authority: Pubkey,
    pub trader_account: Pubkey,
    pub perp_asset_map: Pubkey,
    pub global_trader_index: Vec<Pubkey>,
    pub active_trader_buffer: Vec<Pubkey>,
    pub orderbook: Pubkey,
    pub spline_collection: Pubkey,
}

impl MarketAccounts {
    fn metas(&self) -> Vec<AccountMeta> {
        let mut metas = Vec::with_capacity(
            8 + self.global_trader_index.len() + self.active_trader_buffer.len(),
        );
        metas.push(AccountMeta::new_readonly(self.program.program_id, false));
        metas.push(AccountMeta::new_readonly(self.program.log_authority, false));
        metas.push(AccountMeta::new(self.program.global_config, false));
        metas.push(AccountMeta::new_readonly(self.authority, true));
        metas.push(AccountMeta::new(self.trader_account, false));
        metas.push(AccountMeta::new(self.perp_asset_map, false));
        metas.extend(
            self.global_trader_index
                .iter()
                .map(|key| AccountMeta::new(*key, false)),
        );
        metas.extend(
            self.active_trader_buffer
                .iter()
                .map(|key| AccountMeta::new(*key, false)),
        );
        metas.push(AccountMeta::new(self.orderbook, false));
        metas.push(AccountMeta::new(self.spline_collection, false));
        metas
    }

    pub(super) fn instruction(&self, data: Vec<u8>) -> Instruction {
        Instruction {
            program_id: self.program.program_id,
            accounts: self.metas(),
            data,
        }
    }

    /// `PlaceLimitOrder` for a post-only or limit packet.
    pub(crate) fn place_limit_order(&self, order: &OrderPacket) -> Instruction {
        debug_assert!(!matches!(order.kind, PacketKind::ImmediateOrCancel));
        self.instruction(order.data(PLACE_LIMIT_ORDER))
    }

    /// `PlaceMarketOrder` for an immediate-or-cancel packet.
    pub(crate) fn place_market_order(&self, order: &OrderPacket) -> Instruction {
        debug_assert!(matches!(order.kind, PacketKind::ImmediateOrCancel));
        self.instruction(order.data(PLACE_MARKET_ORDER))
    }

    /// The instruction that places `order`.
    pub(crate) fn place(&self, order: &OrderPacket) -> Instruction {
        match order.kind {
            PacketKind::ImmediateOrCancel => self.place_market_order(order),
            PacketKind::PostOnly | PacketKind::Limit => self.place_limit_order(order),
        }
    }

    /// `CancelOrdersById`: a `u32` count, then each `CancelId { node_pointer:
    /// u32 (0: let the program search), price_in_ticks, order_sequence_number }`.
    /// An order no longer on the book is skipped, not an error.
    pub fn cancel_orders_by_id(&self, orders: &[FifoOrderId]) -> Instruction {
        debug_assert!(!orders.is_empty() && orders.len() <= MAX_CANCEL_IDS);
        let mut data = Vec::with_capacity(12 + orders.len() * 20);
        data.extend_from_slice(&CANCEL_ORDERS_BY_ID);
        data.extend_from_slice(&(orders.len() as u32).to_le_bytes());
        for order in orders {
            data.extend_from_slice(&0_u32.to_le_bytes());
            data.extend_from_slice(&order.price_in_ticks.to_le_bytes());
            data.extend_from_slice(&order.order_sequence_number.to_le_bytes());
        }
        self.instruction(data)
    }

    /// `CancelAll`: every order the trader account rests on this orderbook.
    pub fn cancel_all(&self) -> Instruction {
        self.instruction(CANCEL_ALL.to_vec())
    }

    /// `CancelUpTo`: the trader's orders on one side, best price first, up to
    /// `num_orders_to_cancel` of them and only those at or better than
    /// `tick_limit` (bids `>= tick_limit`, asks `<= tick_limit`).
    pub fn cancel_up_to(&self, cancel: &CancelUpTo) -> Instruction {
        let mut data = Vec::with_capacity(8 + 1 + 9 + 9);
        data.extend_from_slice(&CANCEL_UP_TO);
        data.push(side_byte(cancel.side));
        push_option_u64(&mut data, cancel.num_orders_to_cancel);
        push_option_u64(&mut data, cancel.tick_limit);
        self.instruction(data)
    }
}

fn side_byte(side: Side) -> u8 {
    match side {
        Side::Buy => 0,
        Side::Sell => 1,
    }
}

/// Borsh `Option<u64>`: a 0/1 tag, then the value if present.
pub(super) fn push_option_u64(data: &mut Vec<u8>, value: Option<u64>) {
    match value {
        Some(value) => {
            data.push(1);
            data.extend_from_slice(&value.to_le_bytes());
        }
        None => data.push(0),
    }
}

/// `CancelUpTo`'s arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CancelUpTo {
    /// `Buy` cancels bids, `Sell` asks.
    pub side: Side,
    /// At most this many orders; `None` for all. `Some(0)` cancels none.
    pub num_orders_to_cancel: Option<u64>,
    /// Inclusive price boundary in ticks (bids `>= tick_limit`, asks
    /// `<= tick_limit`); `None` for every price.
    pub tick_limit: Option<u64>,
}

/// An order on the book, as cancels name it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct FifoOrderId {
    pub price_in_ticks: u64,
    pub order_sequence_number: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PacketKind {
    /// Rests or fails the transaction; never slides.
    PostOnly,
    /// Takes what crosses and rests the rest.
    Limit,
    /// Takes what crosses at or better than its price; the rest expires.
    ImmediateOrCancel,
}

/// One order to place, in ticks and base lots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OrderPacket {
    pub kind: PacketKind,
    pub side: Side,
    pub price_in_ticks: u64,
    pub num_base_lots: u64,
    pub client_order_id: u128,
}

impl OrderPacket {
    /// `discriminant ++ borsh(OrderPacketKind)`.
    fn data(&self, discriminant: [u8; 8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(96);
        out.extend_from_slice(&discriminant);
        let side = side_byte(self.side);
        let client_order_id = self.client_order_id.to_le_bytes();
        match self.kind {
            PacketKind::PostOnly => {
                out.push(POST_ONLY);
                out.push(side);
                out.extend_from_slice(&self.price_in_ticks.to_le_bytes());
                out.extend_from_slice(&self.num_base_lots.to_le_bytes());
                out.extend_from_slice(&client_order_id);
                out.push(0); // slide: false, so a crossing order fails
                out.push(0); // last_valid_slot: None
                out.push(NO_FLAGS);
                out.push(0); // cancel_existing: false
            }
            PacketKind::Limit => {
                out.push(LIMIT);
                out.push(side);
                out.extend_from_slice(&self.price_in_ticks.to_le_bytes());
                out.extend_from_slice(&self.num_base_lots.to_le_bytes());
                out.push(SELF_TRADE_ABORT);
                out.push(0); // match_limit: None
                out.extend_from_slice(&client_order_id);
                out.push(0); // last_valid_slot: None
                out.push(NO_FLAGS);
                out.push(0); // cancel_existing: false
            }
            PacketKind::ImmediateOrCancel => {
                out.push(IMMEDIATE_OR_CANCEL);
                out.push(side);
                out.push(1); // price_in_ticks: Some(limit)
                out.extend_from_slice(&self.price_in_ticks.to_le_bytes());
                out.extend_from_slice(&self.num_base_lots.to_le_bytes());
                out.push(0); // num_quote_lots: None
                out.extend_from_slice(&0_u64.to_le_bytes()); // min_base_lots_to_fill
                out.extend_from_slice(&0_u64.to_le_bytes()); // min_quote_lots_to_fill
                out.push(SELF_TRADE_ABORT);
                out.push(0); // match_limit: None
                out.extend_from_slice(&client_order_id);
                out.push(0); // last_valid_slot: None
                out.push(NO_FLAGS);
                out.push(0); // cancel_existing: false
            }
        }
        out
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::str::FromStr;

    pub(crate) fn key(byte: u8) -> Pubkey {
        Pubkey::from_bytes([byte; 32])
    }

    pub(crate) fn accounts() -> MarketAccounts {
        MarketAccounts {
            program: ProgramAccounts {
                program_id: key(1),
                log_authority: key(2),
                global_config: key(3),
            },
            authority: key(4),
            trader_account: key(5),
            perp_asset_map: key(6),
            global_trader_index: vec![key(7), key(8)],
            active_trader_buffer: vec![key(9)],
            orderbook: key(10),
            spline_collection: key(11),
        }
    }

    pub(crate) fn discriminant(name: &str) -> [u8; 8] {
        let hash = Sha256::digest(format!("global:{name}").as_bytes());
        hash[..8].try_into().unwrap()
    }

    #[test]
    fn discriminants_match_the_sdk_catalog() {
        assert_eq!(discriminant("place_limit_order"), PLACE_LIMIT_ORDER);
        assert_eq!(discriminant("place_market_order"), PLACE_MARKET_ORDER);
        assert_eq!(discriminant("cancel_orders_by_id"), CANCEL_ORDERS_BY_ID);
        assert_eq!(discriminant("cancel_all"), CANCEL_ALL);
        assert_eq!(discriminant("cancel_up_to"), CANCEL_UP_TO);
    }

    /// The market-action account list every order instruction names.
    pub(crate) fn market_metas(ix: &Instruction) -> Vec<(u8, bool, bool)> {
        ix.accounts
            .iter()
            .map(|meta| (meta.pubkey.0[0], meta.is_signer, meta.is_writable))
            .collect()
    }

    #[test]
    fn cancel_up_to_names_the_market_action_accounts() {
        let accounts = accounts();
        let expected = market_metas(&accounts.cancel_all());
        let up_to = accounts.cancel_up_to(&CancelUpTo {
            side: Side::Buy,
            num_orders_to_cancel: None,
            tick_limit: None,
        });
        assert_eq!(market_metas(&up_to), expected);
        assert_eq!(up_to.program_id, key(1));
    }

    #[test]
    fn cancel_up_to_bytes() {
        let data = accounts()
            .cancel_up_to(&CancelUpTo {
                side: Side::Sell,
                num_orders_to_cancel: Some(2),
                tick_limit: Some(1_000),
            })
            .data;
        let mut expected = CANCEL_UP_TO.to_vec();
        expected.extend([1, 1]);
        expected.extend(2_u64.to_le_bytes());
        expected.push(1);
        expected.extend(1_000_u64.to_le_bytes());
        assert_eq!(data, expected);

        // Open-ended bids: the side, then two `None` tags.
        let data = accounts()
            .cancel_up_to(&CancelUpTo {
                side: Side::Buy,
                num_orders_to_cancel: None,
                tick_limit: None,
            })
            .data;
        let mut expected = CANCEL_UP_TO.to_vec();
        expected.extend([0, 0, 0]);
        assert_eq!(data, expected);
    }

    /// A wrong seed sends every instruction to accounts the program refuses.
    #[test]
    fn program_pdas_match_the_published_addresses() {
        for (program, log, global) in [
            (
                PROD_PROGRAM_ID,
                "GdxfTLSsdSY37G6fZoYtdGDSfgFnbT2EmRpuePZxWShS",
                "2zskx2iyCvb6Stg7RBZkt1f6MrF4dpYtMG3yMvKwqtUZ",
            ),
            (
                "phDEVv4w6BcfkLrLNeXr8HhhgQxnxziVGXpGPcaadMf",
                "8Q1zeC7qAPUhJ2ncHAW8N1TGcpMVDsSxdSBPLaE8G2ab",
                "3CkM38UaZW6nyTJku4ABE5jjS5AComQErrkd55LGTfxa",
            ),
        ] {
            let derived = ProgramAccounts::derive(Pubkey::from_str(program).unwrap()).unwrap();
            assert_eq!(derived.log_authority.to_string(), log);
            assert_eq!(derived.global_config.to_string(), global);
        }
    }

    /// The seed is two `u8`s, not a little-endian `u16`: the two differ for
    /// any subaccount but 0.
    #[test]
    fn trader_pda_seeds_pda_index_then_subaccount_index() {
        let program = Pubkey::from_str(PROD_PROGRAM_ID).unwrap();
        let authority = key(42);
        let derived = trader_account(&program, &authority, 1, 2).unwrap();
        let (expected, _) =
            Pubkey::find_program_address(&[b"trader", authority.as_ref(), &[1, 2]], &program)
                .unwrap();
        assert_eq!(derived, expected);
        assert_ne!(derived, trader_account(&program, &authority, 2, 1).unwrap());
    }

    #[test]
    fn account_order_and_flags_follow_the_program() {
        let ix = accounts().cancel_all();
        let order: Vec<(u8, bool, bool)> = ix
            .accounts
            .iter()
            .map(|meta| (meta.pubkey.0[0], meta.is_signer, meta.is_writable))
            .collect();
        assert_eq!(
            order,
            vec![
                (1, false, false),
                (2, false, false),
                (3, false, true),
                (4, true, false),
                (5, false, true),
                (6, false, true),
                (7, false, true),
                (8, false, true),
                (9, false, true),
                (10, false, true),
                (11, false, true),
            ]
        );
        assert_eq!(ix.program_id, key(1));
        assert_eq!(ix.data, CANCEL_ALL);
    }

    #[test]
    fn post_only_packet_bytes() {
        let packet = OrderPacket {
            kind: PacketKind::PostOnly,
            side: Side::Sell,
            price_in_ticks: 0x0102,
            num_base_lots: 7,
            client_order_id: 0xAB,
        };
        let data = accounts().place_limit_order(&packet).data;
        let mut expected = PLACE_LIMIT_ORDER.to_vec();
        expected.extend([0, 1]);
        expected.extend(0x0102_u64.to_le_bytes());
        expected.extend(7_u64.to_le_bytes());
        expected.extend(0xAB_u128.to_le_bytes());
        expected.extend([0, 0, 0, 0]);
        assert_eq!(data, expected);
        assert_eq!(data.len(), 8 + 1 + 1 + 8 + 8 + 16 + 4);
    }

    #[test]
    fn limit_packet_bytes() {
        let packet = OrderPacket {
            kind: PacketKind::Limit,
            side: Side::Buy,
            price_in_ticks: 5,
            num_base_lots: 9,
            client_order_id: 1,
        };
        let data = accounts().place(&packet).data;
        let mut expected = PLACE_LIMIT_ORDER.to_vec();
        expected.extend([1, 0]);
        expected.extend(5_u64.to_le_bytes());
        expected.extend(9_u64.to_le_bytes());
        expected.extend([0, 0]);
        expected.extend(1_u128.to_le_bytes());
        expected.extend([0, 0, 0]);
        assert_eq!(data, expected);
    }

    #[test]
    fn ioc_packet_goes_through_place_market_order() {
        let packet = OrderPacket {
            kind: PacketKind::ImmediateOrCancel,
            side: Side::Buy,
            price_in_ticks: 5,
            num_base_lots: 9,
            client_order_id: 2,
        };
        let data = accounts().place(&packet).data;
        let mut expected = PLACE_MARKET_ORDER.to_vec();
        expected.extend([2, 0, 1]);
        expected.extend(5_u64.to_le_bytes());
        expected.extend(9_u64.to_le_bytes());
        expected.push(0);
        expected.extend([0; 16]);
        expected.extend([0, 0]);
        expected.extend(2_u128.to_le_bytes());
        expected.extend([0, 0, 0]);
        assert_eq!(data, expected);
    }

    #[test]
    fn cancel_by_id_bytes() {
        let ids = [
            FifoOrderId {
                price_in_ticks: 3,
                order_sequence_number: 1 << 63 | 4,
            },
            FifoOrderId {
                price_in_ticks: 5,
                order_sequence_number: 6,
            },
        ];
        let data = accounts().cancel_orders_by_id(&ids).data;
        let mut expected = CANCEL_ORDERS_BY_ID.to_vec();
        expected.extend(2_u32.to_le_bytes());
        for id in ids {
            expected.extend(0_u32.to_le_bytes());
            expected.extend(id.price_in_ticks.to_le_bytes());
            expected.extend(id.order_sequence_number.to_le_bytes());
        }
        assert_eq!(data, expected);
    }
}
