//! Phoenix Eternal: Solana on-chain perpetual futures. Market definitions for
//! market data (`definition`) and live order entry (`order_entry`).

mod definition;
pub mod order_entry;

pub use definition::*;
pub use order_entry::{
    ASSOCIATED_TOKEN_PROGRAM_ID, CancelUpTo, CollateralAccounts, CondensedOrder, CondensedOrderV2,
    EMBER_PROGRAM_ID, FifoOrderId, MAINNET_USDC_MINT, MAX_CANCEL_IDS, MAX_SCALE_SET_ID,
    MAX_SUBACCOUNT_INDEX, MAX_TRADER_POSITIONS, MarketAccounts, MultipleOrderPacket,
    MultipleOrderPacketV2, PREFERENCE_DISABLE_COLLATERAL_SWEEP, PROD_PROGRAM_ID, PacketError,
    ProgramAccounts, RegisterTrader, RegisterTraderError, SPL_TOKEN_PROGRAM_ID,
    associated_token_account, ember_state, ember_vault, global_vault, register_trader,
    spline_collection, trader_account,
};
