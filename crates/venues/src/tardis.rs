//! Tardis.dev exchange mapping, market definitions, and symbol resolution.
//!
//! Tardis archives historical data for multiple crypto venues under its own
//! exchange IDs. Each Tardis `(exchange, symbol)` maps onto `monte`'s canonical
//! `InstrumentId`, stored under colo `trds` so strategies and signals use the
//! exact same symbols as live recordings.

use crate::market_rest::validate_symbol;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;

pub const DEFAULT_API_URL: &str = "https://api.tardis.dev/v1";
pub const DEFAULT_DATASETS_URL: &str = "https://datasets.tardis.dev/v1";
pub const DEFAULT_POLYMARKET_GAMMA_URL: &str = "https://gamma-api.polymarket.com";
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

/// Supported Tardis.dev exchange IDs covering all crypto venues `monte` supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum TardisExchange {
    #[serde(rename = "binance")]
    Binance,
    #[serde(rename = "binance-futures")]
    BinanceFutures,
    #[serde(rename = "bitget")]
    Bitget,
    #[serde(rename = "bitget-futures")]
    BitgetFutures,
    #[serde(rename = "bybit-spot")]
    BybitSpot,
    #[serde(rename = "bybit")]
    Bybit,
    #[serde(rename = "coinbase")]
    Coinbase,
    #[serde(rename = "crypto-com")]
    CryptoCom,
    #[serde(rename = "gate-io")]
    GateIo,
    #[serde(rename = "gate-io-futures")]
    GateIoFutures,
    #[serde(rename = "hyperliquid")]
    Hyperliquid,
    #[serde(rename = "kraken")]
    Kraken,
    #[serde(rename = "kucoin")]
    Kucoin,
    #[serde(rename = "kucoin-futures")]
    KucoinFutures,
    #[serde(rename = "lighter")]
    Lighter,
    #[serde(rename = "okex")]
    Okex,
    #[serde(rename = "okex-swap")]
    OkexSwap,
    #[serde(rename = "polymarket")]
    Polymarket,
    #[serde(rename = "upbit")]
    Upbit,
}

impl TardisExchange {
    pub const ALL: &'static [Self] = &[
        Self::Binance,
        Self::BinanceFutures,
        Self::Bitget,
        Self::BitgetFutures,
        Self::BybitSpot,
        Self::Bybit,
        Self::Coinbase,
        Self::CryptoCom,
        Self::GateIo,
        Self::GateIoFutures,
        Self::Hyperliquid,
        Self::Kraken,
        Self::Kucoin,
        Self::KucoinFutures,
        Self::Lighter,
        Self::Okex,
        Self::OkexSwap,
        Self::Polymarket,
        Self::Upbit,
    ];

    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "binance" => Ok(Self::Binance),
            "binance-futures" => Ok(Self::BinanceFutures),
            "bitget" => Ok(Self::Bitget),
            "bitget-futures" => Ok(Self::BitgetFutures),
            "bybit-spot" => Ok(Self::BybitSpot),
            "bybit" => Ok(Self::Bybit),
            "coinbase" => Ok(Self::Coinbase),
            "crypto-com" => Ok(Self::CryptoCom),
            "gate-io" => Ok(Self::GateIo),
            "gate-io-futures" => Ok(Self::GateIoFutures),
            "hyperliquid" => Ok(Self::Hyperliquid),
            "kraken" => Ok(Self::Kraken),
            "kucoin" => Ok(Self::Kucoin),
            "kucoin-futures" => Ok(Self::KucoinFutures),
            "lighter" => Ok(Self::Lighter),
            "okex" => Ok(Self::Okex),
            "okex-swap" => Ok(Self::OkexSwap),
            "polymarket" => Ok(Self::Polymarket),
            "upbit" => Ok(Self::Upbit),
            other => Err(format!("unsupported Tardis exchange {other:?}")),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::BinanceFutures => "binance-futures",
            Self::Bitget => "bitget",
            Self::BitgetFutures => "bitget-futures",
            Self::BybitSpot => "bybit-spot",
            Self::Bybit => "bybit",
            Self::Coinbase => "coinbase",
            Self::CryptoCom => "crypto-com",
            Self::GateIo => "gate-io",
            Self::GateIoFutures => "gate-io-futures",
            Self::Hyperliquid => "hyperliquid",
            Self::Kraken => "kraken",
            Self::Kucoin => "kucoin",
            Self::KucoinFutures => "kucoin-futures",
            Self::Lighter => "lighter",
            Self::Okex => "okex",
            Self::OkexSwap => "okex-swap",
            Self::Polymarket => "polymarket",
            Self::Upbit => "upbit",
        }
    }

    /// The canonical `monte` venue prefix (`BINANCE`, `BITGET`, `BYBIT`, `CDC`,
    /// `COINBASE`, `GATE`, `HYPERLIQUID`, `KRAKEN`, `KUCOIN`, `LIGHTER`, `OKX`,
    /// `POLYMARKET`, `UPBIT`).
    pub const fn monte_venue(self) -> &'static str {
        match self {
            Self::Binance | Self::BinanceFutures => crate::binance::VENUE,
            Self::Bitget | Self::BitgetFutures => crate::bitget::VENUE,
            Self::BybitSpot | Self::Bybit => crate::bybit::VENUE,
            Self::Coinbase => crate::coinbase::VENUE,
            Self::CryptoCom => crate::cdc::VENUE,
            Self::GateIo | Self::GateIoFutures => crate::gate::VENUE,
            Self::Hyperliquid => crate::hyperliquid::VENUE,
            Self::Kraken => crate::kraken::VENUE,
            Self::Kucoin | Self::KucoinFutures => crate::kucoin::VENUE,
            Self::Lighter => crate::lighter::VENUE,
            Self::Okex | Self::OkexSwap => crate::okx::VENUE,
            Self::Polymarket => crate::polymarket::VENUE,
            Self::Upbit => crate::upbit::VENUE,
        }
    }

    /// Tardis exchange directories that can hold segments for a given `monte` venue.
    pub fn for_monte_venue(venue: &str) -> &'static [Self] {
        match venue {
            crate::binance::VENUE => &[Self::Binance, Self::BinanceFutures],
            crate::bitget::VENUE => &[Self::Bitget, Self::BitgetFutures],
            crate::bybit::VENUE => &[Self::BybitSpot, Self::Bybit],
            crate::coinbase::VENUE => &[Self::Coinbase],
            crate::cdc::VENUE => &[Self::CryptoCom],
            crate::gate::VENUE => &[Self::GateIo, Self::GateIoFutures],
            crate::hyperliquid::VENUE => &[Self::Hyperliquid],
            crate::kraken::VENUE => &[Self::Kraken],
            crate::kucoin::VENUE => &[Self::Kucoin, Self::KucoinFutures],
            crate::lighter::VENUE => &[Self::Lighter],
            crate::okx::VENUE => &[Self::Okex, Self::OkexSwap],
            crate::polymarket::VENUE => &[Self::Polymarket],
            crate::upbit::VENUE => &[Self::Upbit],
            _ => &[],
        }
    }
}

impl fmt::Display for TardisExchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Spot,
    Perp,
    Prediction,
}

/// One entry in `MARKET_DATA_RECORDED_INSTRUMENTS` for `tardis_backfill`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordedInstrument {
    pub exchange: TardisExchange,
    pub symbol: String,
}

/// Market definition embedded under `market_definition` in every Tardis Avro
/// segment header so replay and the catalog can identify the instrument
/// without any external config.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// Canonical `monte` instrument ID, e.g. `BINANCE.BTCUSDTP`, `OKX.BTCUSDTP`.
    pub instrument: String,
    /// Tardis exchange ID, e.g. `binance-futures`, `okex-swap`, `hyperliquid`.
    pub tardis_exchange: TardisExchange,
    /// Tardis CSV dataset symbol, e.g. `BTCUSDT`, `BTC-USDT-SWAP`, `BTC`, `@107`.
    pub tardis_symbol: String,
    pub kind: MarketKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<String>,
}

/// Subset of `GET /v1/exchanges/{exchange}` used to validate dataset symbols
/// and available data types (including historically delisted symbols).
#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeMetadata {
    pub id: String,
    pub datasets: ExchangeDatasets,
}

#[derive(Clone, Debug, Deserialize)]
pub struct ExchangeDatasets {
    pub symbols: Vec<DatasetSymbol>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetSymbol {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub data_types: Vec<String>,
    #[serde(default)]
    pub available_since: Option<String>,
    #[serde(default)]
    pub available_to: Option<String>,
}

impl DatasetSymbol {
    pub fn has_data_type(&self, data_type: &str) -> bool {
        self.data_types.iter().any(|dt| dt == data_type)
    }
}

/// External venue resolution override used for venues whose Tardis dataset
/// symbols are opaque IDs (Hyperliquid `@index`/builder-dex, Lighter numeric
/// `market_id`, Polymarket `token_id`).
pub type ExternalOverride<'a> = (&'a str, MarketKind, Option<&'a str>, Option<&'a str>);

/// Resolve a Tardis `(exchange, symbol)` into a [`MarketDefinition`] using
/// Tardis's exchange metadata (and optional external venue metadata when
/// resolving opaque-ID symbols).
pub fn resolve_market(
    exchange: TardisExchange,
    raw_symbol: &str,
    exchange_meta: &ExchangeMetadata,
    external_override: Option<ExternalOverride<'_>>,
) -> Result<MarketDefinition, String> {
    let symbol = raw_symbol.trim();
    if symbol.is_empty() {
        return Err(format!("empty Tardis symbol for {exchange}"));
    }

    // Tardis does not mirror Polymarket's outcome asset IDs in `/v1/exchanges/polymarket`.
    if exchange == TardisExchange::Polymarket {
        let Some((instrument, kind, base, quote)) = external_override else {
            return Err(format!(
                "Tardis polymarket/{symbol} requires Polymarket Gamma metadata to resolve \
                 its canonical instrument ID"
            ));
        };
        return Ok(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: instrument.to_owned(),
            tardis_exchange: exchange,
            tardis_symbol: symbol.to_owned(),
            kind,
            base: base.map(str::to_owned),
            quote: quote.map(str::to_owned),
        });
    }

    let ds = exchange_meta
        .datasets
        .symbols
        .iter()
        .find(|entry| entry.id.eq_ignore_ascii_case(symbol))
        .ok_or_else(|| {
            format!("Tardis exchange {exchange} lists no CSV dataset symbol {symbol:?}")
        })?;
    let tardis_symbol = ds.id.clone();

    if !ds.has_data_type("incremental_book_L2") {
        return Err(format!(
            "Tardis {exchange}/{tardis_symbol} has no incremental_book_L2 CSV dataset"
        ));
    }

    match exchange {
        TardisExchange::Binance => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let id = crate::binance::instrument_id(&crate::binance::MarketId {
                category: crate::binance::Category::Spot,
                symbol: tardis_symbol.clone(),
            })?;
            Ok(simple_def(exchange, tardis_symbol, id, MarketKind::Spot))
        }
        TardisExchange::BinanceFutures => {
            if ds.kind != "perpetual" || tardis_symbol.contains('_') {
                return Err(format!(
                    "Tardis binance-futures/{tardis_symbol} (type {:?}) is not a linear perpetual; \
                     dated delivery futures are not supported",
                    ds.kind
                ));
            }
            let id = crate::binance::instrument_id(&crate::binance::MarketId {
                category: crate::binance::Category::Perp,
                symbol: tardis_symbol.clone(),
            })?;
            Ok(simple_def(exchange, tardis_symbol, id, MarketKind::Perp))
        }
        TardisExchange::Bitget => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let id = crate::bitget::instrument_id(crate::bitget::Category::Spot, &tardis_symbol)?;
            Ok(simple_def(exchange, tardis_symbol, id, MarketKind::Spot))
        }
        TardisExchange::BitgetFutures => {
            if ds.kind != "perpetual" || tardis_symbol.contains('_') {
                return Err(format!(
                    "Tardis bitget-futures/{tardis_symbol} (type {:?}) is not a linear perpetual; \
                     coin-margined and dated contracts are not supported",
                    ds.kind
                ));
            }
            if !(tardis_symbol.ends_with("USDT") || tardis_symbol.ends_with("USDC")) {
                return Err(format!(
                    "Tardis bitget-futures/{tardis_symbol} is not USDT/USDC linear; \
                     only linear perpetuals are supported"
                ));
            }
            let id = crate::bitget::instrument_id(crate::bitget::Category::Perp, &tardis_symbol)?;
            Ok(simple_def(exchange, tardis_symbol, id, MarketKind::Perp))
        }
        TardisExchange::BybitSpot => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let id = crate::bybit::instrument_id(&crate::bybit::MarketId {
                category: crate::bybit::Category::Spot,
                symbol: tardis_symbol.clone(),
            })?;
            Ok(simple_def(exchange, tardis_symbol, id, MarketKind::Spot))
        }
        TardisExchange::Bybit => {
            if ds.kind != "perpetual" || tardis_symbol.contains('-') {
                return Err(format!(
                    "Tardis bybit/{tardis_symbol} (type {:?}) is not a perpetual; \
                     dated futures are not supported",
                    ds.kind
                ));
            }
            if !(tardis_symbol.ends_with("USDT")
                || tardis_symbol.ends_with("USDC")
                || tardis_symbol.ends_with("PERP"))
            {
                return Err(format!(
                    "Tardis bybit/{tardis_symbol} looks like an inverse perpetual; \
                     only linear perpetuals (base-unit sized) are supported"
                ));
            }
            let id = crate::bybit::instrument_id(&crate::bybit::MarketId {
                category: crate::bybit::Category::Linear,
                symbol: tardis_symbol.clone(),
            })?;
            Ok(simple_def(exchange, tardis_symbol, id, MarketKind::Perp))
        }
        TardisExchange::Coinbase => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let (base, quote) = split_pair(&tardis_symbol, '-')?;
            let (base, quote) = (base.to_owned(), quote.to_owned());
            validate_symbol("Tardis Coinbase base", &base)?;
            validate_symbol("Tardis Coinbase quote", &quote)?;
            let symbol_part = format!("{base}{quote}");
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: format!("{}.{symbol_part}", crate::coinbase::VENUE),
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Spot,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::CryptoCom => {
            if ds.kind == "spot" {
                let (base, quote) = split_pair(&tardis_symbol, '_')?;
                let (base, quote) = (base.to_owned(), quote.to_owned());
                let id = crate::cdc::instrument_id(crate::cdc::MarketKind::Spot, &base, &quote)?;
                Ok(MarketDefinition {
                    schema_version: DEFINITION_SCHEMA_VERSION,
                    instrument: id,
                    tardis_exchange: exchange,
                    tardis_symbol,
                    kind: MarketKind::Spot,
                    base: Some(base),
                    quote: Some(quote),
                })
            } else if ds.kind == "perpetual" {
                let core = tardis_symbol.strip_suffix("-PERP").ok_or_else(|| {
                    format!("Tardis crypto-com perp {tardis_symbol:?} does not end with -PERP")
                })?;
                let (base, quote) =
                    split_known_quote(core, &["USDT", "USDC", "USD"]).ok_or_else(|| {
                        format!(
                            "Tardis crypto-com perp {tardis_symbol:?} does not end with \
                             USD/USDT/USDC-PERP"
                        )
                    })?;
                let (base, quote) = (base.to_owned(), quote.to_owned());
                let id = crate::cdc::instrument_id(crate::cdc::MarketKind::Perp, &base, &quote)?;
                Ok(MarketDefinition {
                    schema_version: DEFINITION_SCHEMA_VERSION,
                    instrument: id,
                    tardis_exchange: exchange,
                    tardis_symbol,
                    kind: MarketKind::Perp,
                    base: Some(base),
                    quote: Some(quote),
                })
            } else {
                Err(format!(
                    "Tardis crypto-com/{tardis_symbol} has unsupported type {:?}",
                    ds.kind
                ))
            }
        }
        TardisExchange::GateIo => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let (base, quote) = split_pair(&tardis_symbol, '_')?;
            let (base, quote) = (base.to_owned(), quote.to_owned());
            let id = crate::gate::instrument_id(crate::gate::Category::Spot, &base, &quote)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: id,
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Spot,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::GateIoFutures => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "perpetual")?;
            let (base, quote) = split_pair(&tardis_symbol, '_')?;
            if quote != "USDT" {
                return Err(format!(
                    "Tardis gate-io-futures/{tardis_symbol} settles in {quote}, not USDT; \
                     only USDT-settled linear perpetuals are supported"
                ));
            }
            let (base, quote) = (base.to_owned(), quote.to_owned());
            let id = crate::gate::instrument_id(crate::gate::Category::Perp, &base, &quote)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: id,
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Perp,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::Hyperliquid => {
            if let Some((instrument, kind, base, quote)) = external_override {
                return Ok(MarketDefinition {
                    schema_version: DEFINITION_SCHEMA_VERSION,
                    instrument: instrument.to_owned(),
                    tardis_exchange: exchange,
                    tardis_symbol,
                    kind,
                    base: base.map(str::to_owned),
                    quote: quote.map(str::to_owned),
                });
            }
            resolve_hyperliquid_fallback(&tardis_symbol, &ds.kind)
        }
        TardisExchange::Kraken => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let (raw_base, raw_quote) = split_pair(&tardis_symbol, '-')?;
            let norm = |s: &str| match s.to_ascii_uppercase().as_str() {
                "XBT" => "BTC".to_owned(),
                "XDG" => "DOGE".to_owned(),
                other => other.to_owned(),
            };
            let (base, quote) = (norm(raw_base), norm(raw_quote));
            validate_symbol("Tardis Kraken base", &base)?;
            validate_symbol("Tardis Kraken quote", &quote)?;
            let symbol_part = format!("{base}{quote}");
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: format!("{}.{symbol_part}", crate::kraken::VENUE),
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Spot,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::Kucoin => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let (base, quote) = split_pair(&tardis_symbol, '-')?;
            let (base, quote) = (base.to_owned(), quote.to_owned());
            let id = crate::kucoin::instrument_id(crate::kucoin::Category::Spot, &base, &quote)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: id,
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Spot,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::KucoinFutures => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "perpetual")?;
            let core = tardis_symbol.strip_suffix('M').ok_or_else(|| {
                format!(
                    "Tardis kucoin-futures/{tardis_symbol} does not end with M; \
                     only linear perpetuals (*USDTM / *USDCM) are supported"
                )
            })?;
            let (base, quote) = split_known_quote(core, &["USDT", "USDC"]).ok_or_else(|| {
                format!(
                    "Tardis kucoin-futures/{tardis_symbol} is not a USDT/USDC linear perpetual; \
                     inverse perpetuals (*USDM) are not supported"
                )
            })?;
            let (base, quote) = (
                crate::kucoin::canonical_base(base).to_owned(),
                quote.to_owned(),
            );
            let id = crate::kucoin::instrument_id(crate::kucoin::Category::Perp, &base, &quote)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: id,
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Perp,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::Lighter => {
            let Some((instrument, kind, base, quote)) = external_override else {
                return Err(format!(
                    "Tardis lighter/{tardis_symbol} requires Lighter orderBooks metadata \
                     to map numeric market_id to a canonical instrument ID"
                ));
            };
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: instrument.to_owned(),
                tardis_exchange: exchange,
                tardis_symbol,
                kind,
                base: base.map(str::to_owned),
                quote: quote.map(str::to_owned),
            })
        }
        TardisExchange::Okex => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            let (base, quote) = split_pair(&tardis_symbol, '-')?;
            let (base, quote) = (base.to_owned(), quote.to_owned());
            let symbol_part = format!("{base}{quote}");
            validate_symbol("Tardis OKX symbol", &symbol_part)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: format!("{}.{symbol_part}", crate::okx::VENUE),
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Spot,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::OkexSwap => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "perpetual")?;
            let pair = tardis_symbol.strip_suffix("-SWAP").ok_or_else(|| {
                format!("Tardis okex-swap symbol {tardis_symbol:?} does not end with -SWAP")
            })?;
            let (base, quote) = split_pair(pair, '-')?;
            if quote != "USDT" && quote != "USDC" {
                return Err(format!(
                    "Tardis okex-swap/{tardis_symbol} settles in {quote}, not USDT/USDC; \
                     inverse swaps are not supported"
                ));
            }
            let (base, quote) = (base.to_owned(), quote.to_owned());
            let symbol_part = format!("{base}{quote}P");
            validate_symbol("Tardis OKX symbol", &symbol_part)?;
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: format!("{}.{symbol_part}", crate::okx::VENUE),
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Perp,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::Upbit => {
            expect_kind(exchange, &tardis_symbol, &ds.kind, "spot")?;
            // Upbit names pairs as `QUOTE-BASE` (e.g. `KRW-BTC` -> `UPBIT.BTCKRW`).
            let (quote, base) = split_pair(&tardis_symbol, '-')?;
            let (base, quote) = (base.to_owned(), quote.to_owned());
            validate_symbol("Tardis Upbit base", &base)?;
            validate_symbol("Tardis Upbit quote", &quote)?;
            let symbol_part = format!("{base}{quote}");
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument: format!("{}.{symbol_part}", crate::upbit::VENUE),
                tardis_exchange: exchange,
                tardis_symbol,
                kind: MarketKind::Spot,
                base: Some(base),
                quote: Some(quote),
            })
        }
        TardisExchange::Polymarket => unreachable!("handled above"),
    }
}

fn simple_def(
    exchange: TardisExchange,
    tardis_symbol: String,
    instrument: String,
    kind: MarketKind,
) -> MarketDefinition {
    MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument,
        tardis_exchange: exchange,
        tardis_symbol,
        kind,
        base: None,
        quote: None,
    }
}

fn expect_kind(
    exchange: TardisExchange,
    symbol: &str,
    actual: &str,
    expected: &str,
) -> Result<(), String> {
    if actual != expected {
        return Err(format!(
            "Tardis {exchange}/{symbol} has type {actual:?}, expected {expected}"
        ));
    }
    Ok(())
}

/// Fallback Hyperliquid naming when the Hyperliquid info API is not consulted
/// (or a main-dex perp has been delisted):
/// - Main-dex perp (`BTC`, `ETH`, `KPEPE`) -> `HYPERLIQUID.<COIN>USDCP`
/// - Named spot pair (`PURR-USDC`) -> `HYPERLIQUID.PURRUSDC`
/// - Indexed spot (`@107`) or builder-dex perp (`XYZ-TSLA`) require Hyperliquid
///   info API resolution (via `fetch_definitions`).
fn resolve_hyperliquid_fallback(
    tardis_symbol: &str,
    ds_kind: &str,
) -> Result<MarketDefinition, String> {
    if ds_kind == "spot" {
        if tardis_symbol.starts_with('@') {
            return Err(format!(
                "Hyperliquid spot symbol {tardis_symbol:?} requires Hyperliquid spotMeta \
                 to map its token index to a canonical instrument ID"
            ));
        }
        let (base, quote) = tardis_symbol.split_once('-').ok_or_else(|| {
            format!("Hyperliquid spot symbol {tardis_symbol:?} is not in BASE-QUOTE form")
        })?;
        let upper_base = base.to_ascii_uppercase();
        let upper_quote = quote.to_ascii_uppercase();
        validate_symbol("Tardis Hyperliquid base", &upper_base)?;
        validate_symbol("Tardis Hyperliquid quote", &upper_quote)?;
        return Ok(MarketDefinition {
            schema_version: DEFINITION_SCHEMA_VERSION,
            instrument: format!("{}.{upper_base}{upper_quote}", crate::hyperliquid::VENUE),
            tardis_exchange: TardisExchange::Hyperliquid,
            tardis_symbol: tardis_symbol.to_owned(),
            kind: MarketKind::Spot,
            base: Some(base.to_owned()),
            quote: Some(quote.to_owned()),
        });
    }

    expect_kind(
        TardisExchange::Hyperliquid,
        tardis_symbol,
        ds_kind,
        "perpetual",
    )?;
    if tardis_symbol.contains('-') || tardis_symbol.contains(':') {
        return Err(format!(
            "Hyperliquid builder-dex perp {tardis_symbol:?} requires Hyperliquid meta \
             to determine its collateral token"
        ));
    }
    let base = tardis_symbol.to_ascii_uppercase();
    validate_symbol("Tardis Hyperliquid base", &base)?;
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{}.{base}USDCP", crate::hyperliquid::VENUE),
        tardis_exchange: TardisExchange::Hyperliquid,
        tardis_symbol: tardis_symbol.to_owned(),
        kind: MarketKind::Perp,
        base: Some(base),
        quote: Some("USDC".to_owned()),
    })
}

/// Convert a Tardis Hyperliquid dataset symbol to the Hyperliquid native `coin`
/// name used by `api.hyperliquid.xyz/info`.
pub fn hyperliquid_coin_from_tardis_symbol(tardis_symbol: &str, is_spot: bool) -> String {
    if is_spot {
        if tardis_symbol.starts_with('@') {
            tardis_symbol.to_owned()
        } else {
            tardis_symbol.replace('-', "/")
        }
    } else if let Some((dex, coin)) = tardis_symbol
        .split_once('-')
        .or_else(|| tardis_symbol.split_once(':'))
    {
        format!("{}:{}", dex.to_ascii_lowercase(), coin)
    } else {
        tardis_symbol.to_owned()
    }
}

fn split_pair(pair: &str, sep: char) -> Result<(&str, &str), String> {
    let mut parts = pair.split(sep);
    let Some(first) = parts.next() else {
        return Err(format!("invalid symbol {pair:?}"));
    };
    let Some(second) = parts.next() else {
        return Err(format!("invalid symbol {pair:?}: missing {sep:?}"));
    };
    if parts.next().is_some() || first.is_empty() || second.is_empty() {
        return Err(format!("invalid symbol {pair:?}"));
    }
    Ok((first, second))
}

fn split_known_quote<'a>(
    core: &'a str,
    quotes: &[&'static str],
) -> Option<(&'a str, &'static str)> {
    for &quote in quotes {
        if let Some(base) = core.strip_suffix(quote)
            && !base.is_empty()
        {
            return Some((base, quote));
        }
    }
    None
}

/// External metadata API URLs used when resolving opaque-ID venues.
#[derive(Clone, Debug)]
pub struct ResolverUrls {
    pub tardis_api_url: String,
    pub hyperliquid_info_url: String,
    pub lighter_rest_url: String,
    pub polymarket_gamma_url: String,
}

impl Default for ResolverUrls {
    fn default() -> Self {
        Self {
            tardis_api_url: DEFAULT_API_URL.to_owned(),
            hyperliquid_info_url: crate::hyperliquid::DEFAULT_INFO_URL.to_owned(),
            lighter_rest_url: crate::lighter::DEFAULT_REST_URL.to_owned(),
            polymarket_gamma_url: DEFAULT_POLYMARKET_GAMMA_URL.to_owned(),
        }
    }
}

#[derive(Deserialize)]
struct GammaMarket {
    slug: String,
    outcomes: String,
    #[serde(rename = "clobTokenIds")]
    clob_token_ids: String,
}

async fn resolve_polymarket_token(
    http: &reqwest::Client,
    gamma_url: &str,
    token_id: &str,
) -> Result<String, String> {
    if !crate::polymarket::is_valid_token_id(token_id) {
        return Err(format!("invalid Polymarket token_id {token_id:?}"));
    }
    let url = format!(
        "{}/markets?clob_token_ids={}",
        gamma_url.trim_end_matches('/'),
        token_id
    );
    let markets: Vec<GammaMarket> = crate::market_rest::get_json(http, "Polymarket Gamma", &url)
        .await
        .map_err(|err| format!("failed to resolve Polymarket token {token_id}: {err}"))?;
    for market in markets {
        let token_ids: Vec<String> = serde_json::from_str(&market.clob_token_ids)
            .map_err(|err| format!("invalid Polymarket Gamma clobTokenIds JSON: {err}"))?;
        let outcomes: Vec<String> = serde_json::from_str(&market.outcomes)
            .map_err(|err| format!("invalid Polymarket Gamma outcomes JSON: {err}"))?;
        if let Some(pos) = token_ids.iter().position(|id| id == token_id)
            && let Some(outcome) = outcomes.get(pos)
        {
            return crate::polymarket::instrument_id(&market.slug, outcome, token_id);
        }
    }
    Err(format!(
        "Polymarket Gamma API lists no market for token_id {token_id:?}"
    ))
}

/// Fetch `GET {api_url}/exchanges/{exchange}` metadata for each exchange referenced
/// by `instruments` and resolve every instrument into a [`MarketDefinition`].
pub async fn fetch_definitions(
    http: &reqwest::Client,
    urls: &ResolverUrls,
    instruments: &[RecordedInstrument],
) -> Result<Vec<(MarketDefinition, DatasetSymbol)>, String> {
    let base_url = urls.tardis_api_url.trim_end_matches('/');
    let mut metas: BTreeMap<TardisExchange, ExchangeMetadata> = BTreeMap::new();
    for entry in instruments {
        if entry.exchange == TardisExchange::Polymarket || metas.contains_key(&entry.exchange) {
            continue;
        }
        let url = format!("{base_url}/exchanges/{}", entry.exchange.as_str());
        let resp = http
            .get(&url)
            .send()
            .await
            .map_err(|err| format!("failed to fetch Tardis metadata from {url}: {err}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "Tardis metadata request {url} returned HTTP {}",
                resp.status()
            ));
        }
        let meta: ExchangeMetadata = resp
            .json()
            .await
            .map_err(|err| format!("failed to decode Tardis metadata from {url}: {err}"))?;
        metas.insert(entry.exchange, meta);
    }

    // Hyperliquid opaque symbols (`@index` spot or builder-dex perps).
    let mut hl_coins = Vec::new();
    let mut hl_coin_by_symbol: BTreeMap<String, String> = BTreeMap::new();
    if let Some(hl_meta) = metas.get(&TardisExchange::Hyperliquid) {
        for entry in instruments
            .iter()
            .filter(|e| e.exchange == TardisExchange::Hyperliquid)
        {
            let sym = entry.symbol.trim();
            if let Some(ds) = hl_meta
                .datasets
                .symbols
                .iter()
                .find(|s| s.id.eq_ignore_ascii_case(sym))
            {
                let is_spot = ds.kind == "spot";
                if is_spot || ds.id.contains('-') || ds.id.contains(':') {
                    let coin = hyperliquid_coin_from_tardis_symbol(&ds.id, is_spot);
                    hl_coin_by_symbol.insert(ds.id.clone(), coin.clone());
                    if !hl_coins.contains(&coin) {
                        hl_coins.push(coin);
                    }
                }
            }
        }
    }
    let hl_resolved: BTreeMap<String, crate::hyperliquid::MarketDefinition> = if hl_coins.is_empty()
    {
        BTreeMap::new()
    } else {
        let defs =
            crate::hyperliquid::fetch_definitions(http, &urls.hyperliquid_info_url, &hl_coins)
                .await?;
        defs.into_iter().map(|d| (d.coin.clone(), d)).collect()
    };

    // Lighter numeric market_id resolution.
    let mut lighter_ids = Vec::new();
    for entry in instruments
        .iter()
        .filter(|e| e.exchange == TardisExchange::Lighter)
    {
        let id: i64 = entry.symbol.trim().parse().map_err(|_| {
            format!(
                "Tardis lighter symbol {:?} is not a numeric market_id",
                entry.symbol
            )
        })?;
        if !lighter_ids.contains(&id) {
            lighter_ids.push(id);
        }
    }
    let lighter_resolved: BTreeMap<i64, crate::lighter::MarketDefinition> = if lighter_ids
        .is_empty()
    {
        BTreeMap::new()
    } else {
        let defs =
            crate::lighter::fetch_definitions(http, &urls.lighter_rest_url, &lighter_ids).await?;
        defs.into_iter().map(|d| (d.market_index, d)).collect()
    };

    let empty_pm_meta = ExchangeMetadata {
        id: "polymarket".to_owned(),
        datasets: ExchangeDatasets { symbols: vec![] },
    };

    let mut resolved = Vec::with_capacity(instruments.len());
    let mut seen_instruments = BTreeMap::new();
    for entry in instruments {
        if entry.exchange == TardisExchange::Polymarket {
            let token_id = entry.symbol.trim();
            let instrument =
                resolve_polymarket_token(http, &urls.polymarket_gamma_url, token_id).await?;
            let def = resolve_market(
                TardisExchange::Polymarket,
                token_id,
                &empty_pm_meta,
                Some((
                    instrument.as_str(),
                    MarketKind::Prediction,
                    None,
                    Some("USDC"),
                )),
            )?;
            let ds = DatasetSymbol {
                id: token_id.to_owned(),
                kind: "prediction".to_owned(),
                data_types: vec![
                    "incremental_book_L2".to_owned(),
                    "trades".to_owned(),
                    "book_ticker".to_owned(),
                ],
                available_since: None,
                available_to: None,
            };
            if let Some(prev) = seen_instruments.insert(def.instrument.clone(), ds.id.clone()) {
                return Err(format!(
                    "duplicate canonical instrument {} from Tardis symbols {prev:?} and {:?}",
                    def.instrument, ds.id
                ));
            }
            resolved.push((def, ds));
            continue;
        }

        let meta = metas
            .get(&entry.exchange)
            .ok_or_else(|| format!("missing Tardis metadata for {}", entry.exchange))?;
        let sym = entry.symbol.trim();
        let ds = meta
            .datasets
            .symbols
            .iter()
            .find(|s| s.id.eq_ignore_ascii_case(sym))
            .ok_or_else(|| {
                format!(
                    "Tardis exchange {} lists no CSV dataset symbol {:?}",
                    entry.exchange, entry.symbol
                )
            })?
            .clone();

        let def = match entry.exchange {
            TardisExchange::Hyperliquid => {
                let hl_override = hl_coin_by_symbol
                    .get(&ds.id)
                    .and_then(|coin| hl_resolved.get(coin));
                resolve_market(
                    entry.exchange,
                    &entry.symbol,
                    meta,
                    hl_override.map(|d| {
                        let kind = match d.kind {
                            crate::hyperliquid::MarketKind::Spot => MarketKind::Spot,
                            crate::hyperliquid::MarketKind::Perp => MarketKind::Perp,
                            crate::hyperliquid::MarketKind::Outcome => MarketKind::Prediction,
                        };
                        (
                            d.instrument.as_str(),
                            kind,
                            Some(d.base.as_str()),
                            Some(d.quote.as_str()),
                        )
                    }),
                )?
            }
            TardisExchange::Lighter => {
                let id: i64 = ds
                    .id
                    .parse()
                    .map_err(|_| format!("Tardis lighter symbol {:?} is not numeric", ds.id))?;
                let lighter_def = lighter_resolved
                    .get(&id)
                    .ok_or_else(|| format!("Lighter orderBooks lists no market_id {id}"))?;
                let kind = match lighter_def.kind {
                    crate::lighter::MarketKind::Spot => MarketKind::Spot,
                    crate::lighter::MarketKind::Perp => MarketKind::Perp,
                };
                resolve_market(
                    entry.exchange,
                    &entry.symbol,
                    meta,
                    Some((
                        lighter_def.instrument.as_str(),
                        kind,
                        Some(lighter_def.base.as_str()),
                        Some(lighter_def.quote.as_str()),
                    )),
                )?
            }
            _ => resolve_market(entry.exchange, &entry.symbol, meta, None)?,
        };

        if let Some(prev) = seen_instruments.insert(def.instrument.clone(), ds.id.clone()) {
            return Err(format!(
                "duplicate canonical instrument {} from Tardis symbols {prev:?} and {:?}",
                def.instrument, ds.id
            ));
        }
        resolved.push((def, ds));
    }

    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(exchange: &str, symbols: &[(&str, &str)]) -> ExchangeMetadata {
        ExchangeMetadata {
            id: exchange.to_owned(),
            datasets: ExchangeDatasets {
                symbols: symbols
                    .iter()
                    .map(|(id, kind)| DatasetSymbol {
                        id: (*id).to_owned(),
                        kind: (*kind).to_owned(),
                        data_types: vec![
                            "trades".to_owned(),
                            "incremental_book_L2".to_owned(),
                            "book_ticker".to_owned(),
                        ],
                        available_since: None,
                        available_to: None,
                    })
                    .collect(),
            },
        }
    }

    #[test]
    fn symbol_limits_match_the_live_venue() {
        use TardisExchange::{Coinbase, Hyperliquid, Kraken, Okex, OkexSwap, Upbit};

        let accepts = |exchange: TardisExchange, id: String, kind| {
            let metadata = meta(exchange.as_str(), &[(&id, kind)]);
            resolve_market(exchange, &id, &metadata, None).is_ok()
        };
        // OKX limits the entire symbol, including the perpetual suffix.
        for (len, valid) in [(60, true), (61, false)] {
            assert_eq!(
                accepts(Okex, format!("{}-USDT", "A".repeat(len)), "spot"),
                valid
            );
            assert_eq!(
                accepts(
                    OkexSwap,
                    format!("{}-USDT-SWAP", "A".repeat(len - 1)),
                    "perpetual"
                ),
                valid
            );
        }
        // Each asset has its own limit on these venues.
        for (len, valid) in [(64, true), (65, false)] {
            let asset = "A".repeat(len);
            for exchange in [Coinbase, Kraken, Hyperliquid, Upbit] {
                assert_eq!(accepts(exchange, format!("{asset}-USD"), "spot"), valid);
                assert_eq!(accepts(exchange, format!("USD-{asset}"), "spot"), valid);
            }
            assert_eq!(accepts(Hyperliquid, asset, "perpetual"), valid);
        }
    }

    #[test]
    fn resolves_canonical_names_across_all_supported_venues() {
        // Binance
        let binance = meta("binance", &[("BTCUSDT", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::Binance, "BTCUSDT", &binance, None)
                .unwrap()
                .instrument,
            "BINANCE.BTCUSDT"
        );
        let binance_f = meta(
            "binance-futures",
            &[("BTCUSDT", "perpetual"), ("BTCUSDT_260626", "future")],
        );
        assert_eq!(
            resolve_market(TardisExchange::BinanceFutures, "BTCUSDT", &binance_f, None)
                .unwrap()
                .instrument,
            "BINANCE.BTCUSDTP"
        );
        assert!(
            resolve_market(
                TardisExchange::BinanceFutures,
                "BTCUSDT_260626",
                &binance_f,
                None
            )
            .is_err()
        );

        // Bitget
        let bitget = meta("bitget", &[("BTCUSDT", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::Bitget, "BTCUSDT", &bitget, None)
                .unwrap()
                .instrument,
            "BITGET.BTCUSDT"
        );
        let bitget_f = meta(
            "bitget-futures",
            &[("BTCUSDT", "perpetual"), ("BTCUSD_CM", "perpetual")],
        );
        assert_eq!(
            resolve_market(TardisExchange::BitgetFutures, "BTCUSDT", &bitget_f, None)
                .unwrap()
                .instrument,
            "BITGET.BTCUSDTP"
        );
        assert!(
            resolve_market(TardisExchange::BitgetFutures, "BTCUSD_CM", &bitget_f, None).is_err()
        );

        // Bybit
        let bybit_s = meta("bybit-spot", &[("BTCUSDT", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::BybitSpot, "BTCUSDT", &bybit_s, None)
                .unwrap()
                .instrument,
            "BYBIT.BTCUSDT"
        );
        let bybit_p = meta(
            "bybit",
            &[("BTCUSDT", "perpetual"), ("BTCUSD", "perpetual")],
        );
        assert_eq!(
            resolve_market(TardisExchange::Bybit, "BTCUSDT", &bybit_p, None)
                .unwrap()
                .instrument,
            "BYBIT.BTCUSDTP"
        );
        assert!(resolve_market(TardisExchange::Bybit, "BTCUSD", &bybit_p, None).is_err());

        // Coinbase
        let coinbase = meta("coinbase", &[("BTC-USD", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::Coinbase, "BTC-USD", &coinbase, None)
                .unwrap()
                .instrument,
            "COINBASE.BTCUSD"
        );

        // Crypto.com (CDC)
        let cdc = meta(
            "crypto-com",
            &[("BTC_USDT", "spot"), ("BTCUSD-PERP", "perpetual")],
        );
        assert_eq!(
            resolve_market(TardisExchange::CryptoCom, "BTC_USDT", &cdc, None)
                .unwrap()
                .instrument,
            "CDC.BTCUSDT"
        );
        assert_eq!(
            resolve_market(TardisExchange::CryptoCom, "BTCUSD-PERP", &cdc, None)
                .unwrap()
                .instrument,
            "CDC.BTCUSDP"
        );

        // Gate.io
        let gate_s = meta("gate-io", &[("BTC_USDT", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::GateIo, "BTC_USDT", &gate_s, None)
                .unwrap()
                .instrument,
            "GATE.BTCUSDT"
        );
        let gate_f = meta(
            "gate-io-futures",
            &[("BTC_USDT", "perpetual"), ("BTC_USD", "perpetual")],
        );
        assert_eq!(
            resolve_market(TardisExchange::GateIoFutures, "BTC_USDT", &gate_f, None)
                .unwrap()
                .instrument,
            "GATE.BTCUSDTP"
        );
        assert!(resolve_market(TardisExchange::GateIoFutures, "BTC_USD", &gate_f, None).is_err());

        // Hyperliquid
        let hl = meta(
            "hyperliquid",
            &[
                ("BTC", "perpetual"),
                ("PURR-USDC", "spot"),
                ("@107", "spot"),
            ],
        );
        assert_eq!(
            resolve_market(TardisExchange::Hyperliquid, "BTC", &hl, None)
                .unwrap()
                .instrument,
            "HYPERLIQUID.BTCUSDCP"
        );
        assert_eq!(
            resolve_market(TardisExchange::Hyperliquid, "PURR-USDC", &hl, None)
                .unwrap()
                .instrument,
            "HYPERLIQUID.PURRUSDC"
        );
        assert_eq!(
            resolve_market(
                TardisExchange::Hyperliquid,
                "@107",
                &hl,
                Some((
                    "HYPERLIQUID.HYPEUSDC",
                    MarketKind::Spot,
                    Some("HYPE"),
                    Some("USDC")
                ))
            )
            .unwrap()
            .instrument,
            "HYPERLIQUID.HYPEUSDC"
        );

        assert_eq!(
            hyperliquid_coin_from_tardis_symbol("XYZ:TSLA", false),
            "xyz:TSLA"
        );
        assert_eq!(
            hyperliquid_coin_from_tardis_symbol("XYZ-TSLA", false),
            "xyz:TSLA"
        );

        // Kraken
        let kraken = meta(
            "kraken",
            &[
                ("BTC-USD", "spot"),
                ("XBT-USD", "spot"),
                ("XDG-USD", "spot"),
                ("ETH-XBT", "spot"),
            ],
        );
        assert_eq!(
            resolve_market(TardisExchange::Kraken, "BTC-USD", &kraken, None)
                .unwrap()
                .instrument,
            "KRAKEN.BTCUSD"
        );
        assert_eq!(
            resolve_market(TardisExchange::Kraken, "XBT-USD", &kraken, None)
                .unwrap()
                .instrument,
            "KRAKEN.BTCUSD"
        );
        assert_eq!(
            resolve_market(TardisExchange::Kraken, "XDG-USD", &kraken, None)
                .unwrap()
                .instrument,
            "KRAKEN.DOGEUSD"
        );
        assert_eq!(
            resolve_market(TardisExchange::Kraken, "ETH-XBT", &kraken, None)
                .unwrap()
                .instrument,
            "KRAKEN.ETHBTC"
        );

        // KuCoin
        let kucoin_s = meta("kucoin", &[("BTC-USDT", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::Kucoin, "BTC-USDT", &kucoin_s, None)
                .unwrap()
                .instrument,
            "KUCOIN.BTCUSDT"
        );
        let kucoin_f = meta(
            "kucoin-futures",
            &[
                ("XBTUSDTM", "perpetual"),
                ("ETHUSDCM", "perpetual"),
                ("ETHUSDM", "perpetual"),
            ],
        );
        assert_eq!(
            resolve_market(TardisExchange::KucoinFutures, "XBTUSDTM", &kucoin_f, None)
                .unwrap()
                .instrument,
            "KUCOIN.BTCUSDTP"
        );
        assert_eq!(
            resolve_market(TardisExchange::KucoinFutures, "ETHUSDCM", &kucoin_f, None)
                .unwrap()
                .instrument,
            "KUCOIN.ETHUSDCP"
        );
        assert!(resolve_market(TardisExchange::KucoinFutures, "ETHUSDM", &kucoin_f, None).is_err());

        // Lighter
        let lighter = meta("lighter", &[("0", "perpetual")]);
        assert_eq!(
            resolve_market(
                TardisExchange::Lighter,
                "0",
                &lighter,
                Some((
                    "LIGHTER.ETHUSDCP",
                    MarketKind::Perp,
                    Some("ETH"),
                    Some("USDC")
                ))
            )
            .unwrap()
            .instrument,
            "LIGHTER.ETHUSDCP"
        );

        // OKX
        let okx_s = meta("okex", &[("BTC-USDT", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::Okex, "BTC-USDT", &okx_s, None)
                .unwrap()
                .instrument,
            "OKX.BTCUSDT"
        );
        let okx_p = meta(
            "okex-swap",
            &[
                ("BTC-USDT-SWAP", "perpetual"),
                ("BTC-USD-SWAP", "perpetual"),
            ],
        );
        assert_eq!(
            resolve_market(TardisExchange::OkexSwap, "BTC-USDT-SWAP", &okx_p, None)
                .unwrap()
                .instrument,
            "OKX.BTCUSDTP"
        );
        assert!(resolve_market(TardisExchange::OkexSwap, "BTC-USD-SWAP", &okx_p, None).is_err());

        // Polymarket
        let pm = meta("polymarket", &[]);
        assert_eq!(
            resolve_market(
                TardisExchange::Polymarket,
                "123456",
                &pm,
                Some((
                    "POLYMARKET.FOO_YES_12345678",
                    MarketKind::Prediction,
                    None,
                    Some("USDC")
                ))
            )
            .unwrap()
            .instrument,
            "POLYMARKET.FOO_YES_12345678"
        );

        // Upbit (wire QUOTE-BASE -> canonical BASEQUOTE)
        let upbit = meta("upbit", &[("KRW-BTC", "spot")]);
        assert_eq!(
            resolve_market(TardisExchange::Upbit, "KRW-BTC", &upbit, None)
                .unwrap()
                .instrument,
            "UPBIT.BTCKRW"
        );
    }

    #[test]
    fn every_tardis_exchange_round_trips_str_and_monte_venue() {
        for &ex in TardisExchange::ALL {
            assert_eq!(TardisExchange::parse(ex.as_str()).unwrap(), ex);
            assert!(
                TardisExchange::for_monte_venue(ex.monte_venue()).contains(&ex),
                "{ex} missing from for_monte_venue({})",
                ex.monte_venue()
            );
        }
    }
}
