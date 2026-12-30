pub(crate) mod arcus;
pub(crate) mod binance;
pub(crate) mod bitget;
pub(crate) mod bybit;
pub(crate) mod clmm;
pub(crate) mod coinbase;
pub(crate) mod crystal;
pub(crate) mod edgex;
pub use edgex::EdgeXVenueConfig;
pub(crate) mod extended;
pub(crate) mod hellotrade;
pub(crate) mod hyperliquid;
pub(crate) mod kalshi;
pub(crate) mod kraken;
pub(crate) mod kuru;
pub(crate) mod lighter;
pub(crate) mod okx;
pub(crate) mod polymarket;
mod ondo;
pub(crate) mod qfex;
pub(crate) mod travix;

use serde::Deserialize;

/// Which exchange deployment a venue connects to: production (`mainnet`, the
/// default) or its public test/demo environment (`testnet`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NetworkConfig {
    #[default]
    Mainnet,
    Testnet,
}

pub use arcus::ArcusVenueConfig;
pub use binance::{
    BinanceCategoryConfig, BinanceNetworkConfig, BinanceVenueConfig, DEFAULT_BINANCE_API_KEY_ENV,
    DEFAULT_BINANCE_API_SECRET_ENV,
};
pub use bitget::{BitgetDeadManSwitchConfig, BitgetVenueConfig};
pub use bybit::{
    BybitCategoryConfig, BybitNetworkConfig, BybitVenueConfig, DEFAULT_BYBIT_API_KEY_ENV,
    DEFAULT_BYBIT_API_SECRET_ENV,
};
pub use clmm::{ClmmGasConfig, Univ3VenueConfig, Univ4VenueConfig};
pub use coinbase::{CoinbaseVenueConfig, DEFAULT_COINBASE_API_KEY_NAME_ENV};
pub use crystal::{CrystalGasConfig, CrystalNetworkConfig, CrystalVenueConfig};
pub use extended::{DEFAULT_EXTENDED_API_KEY_ENV, ExtendedNetworkConfig, ExtendedVenueConfig};
pub use hellotrade::{HelloTradeNetworkConfig, HelloTradeVenueConfig};
pub use hyperliquid::{HyperliquidNetworkConfig, HyperliquidVenueConfig};
pub use kalshi::{
    DEFAULT_KALSHI_API_KEY_ENV, DEFAULT_KALSHI_PRIVATE_KEY_ENV, KalshiVenueConfig,
};
pub use kraken::{DEFAULT_KRAKEN_API_KEY_ENV, KrakenVenueConfig};
pub use kuru::KuruVenueConfig;
pub use lighter::{LighterApiKey, LighterKeyRole, LighterNetworkConfig, LighterVenueConfig};
pub use okx::{
    DEFAULT_OKX_API_KEY_ENV, DEFAULT_OKX_API_PASSPHRASE_ENV, DEFAULT_OKX_API_SECRET_ENV,
    OkxNetworkConfig, OkxVenueConfig,
};
pub use polymarket::{
    DEFAULT_POLYMARKET_API_KEY_ENV, DEFAULT_POLYMARKET_API_PASSPHRASE_ENV,
    DEFAULT_POLYMARKET_API_SECRET_ENV, PolymarketNetworkConfig, PolymarketSignatureTypeConfig,
    PolymarketVenueConfig,
};
pub use ondo::OndoVenueConfig;
pub use qfex::{DEFAULT_QFEX_API_KEY_ENV, DEFAULT_QFEX_API_SECRET_ENV, QfexVenueConfig};
pub use travix::{TravixNetworkConfig, TravixVenueConfig};
