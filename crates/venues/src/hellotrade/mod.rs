//! HelloTrade order entry: a perpetuals venue on Monad whose orders are
//! signed with the strategy's wallet key (EIP-712) and sent over a websocket,
//! with no gas. See `live.rs` for the session and `orders.rs` for how
//! requests and execution reports map to order events.
//!
//! Orders are cross margin, at the leverage startup sets for the instrument.

mod instrument;
mod live;
pub mod market;
mod orders;
mod signing;
#[cfg(test)]
mod tests;

pub use instrument::Instrument;
pub use live::{HelloTradeLiveConfig, connect_hellotrade_live_venue};

use crate::evm::eip712::Eip712Domain;
use crate::evm::hex::parse_address;

/// The least an order may be worth, in USDC (error `4101`): the same for every
/// market, and not in its instrument data.
pub const MIN_ORDER_NOTIONAL: f64 = 5.0;

/// A HelloTrade deployment: mainnet is production, testnet is staging.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HelloTradeNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl HelloTradeNetwork {
    pub fn trading_url(self) -> &'static str {
        match self {
            Self::Mainnet => "wss://api.app.hello.trade/ws",
            Self::Testnet => "wss://api.staging.hello.trade/ws",
        }
    }

    pub fn market_data_url(self) -> &'static str {
        match self {
            Self::Mainnet => "wss://marketdata.app.hello.trade/ws",
            Self::Testnet => "wss://marketdata.staging.hello.trade/ws",
        }
    }

    pub fn api_url(self) -> &'static str {
        match self {
            Self::Mainnet => "https://api.app.hello.trade/api",
            Self::Testnet => "https://api.staging.hello.trade/api",
        }
    }

    /// The vault's EIP-712 domain, which orders and cancels sign over.
    pub fn vault_domain(self) -> Eip712Domain {
        let (chain_id, vault) = match self {
            Self::Mainnet => (143, "0xe52B14240514E7A05DddA336cFF0D99ce8bB7230"),
            Self::Testnet => (10_143, "0xfA6fcb77ACA7F941861F8Ee0Fb40662A5B28B77b"),
        };
        Eip712Domain {
            name: "HelloVault".to_owned(),
            version: "1".to_owned(),
            chain_id,
            verifying_contract: parse_address(vault).expect("vault addresses are valid"),
        }
    }
}
