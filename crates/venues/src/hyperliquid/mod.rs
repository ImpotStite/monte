//! Hyperliquid market definitions: what a coin is, looked up from the venue's
//! info API, and the instrument ID every installation gives it.
//!
//! A host names the markets it wants by Hyperliquid coin: `MON` and `BTC` for
//! perps on the main dex, `xyz:ANT` for a perp on a builder-deployed dex,
//! `@107` or `PURR/USDC` for a spot pair, and `#<encoding>` (`10 * outcome + side`)
//! for a HIP-4 outcome side. Everything else, including the instrument ID, is
//! derived here, so a host never configures a name and two installations
//! sharing a bucket always agree on one.
//!
//! The naming rule:
//!
//! - a main-dex perp is base, collateral token, `P`: `MON` is `MONUSDCP`;
//! - a builder-dex perp is the same under its dex as a namespace: `flx:TSLA`
//!   is `FLX.TSLAUSDCP`, so the same ticker listed on several dexes never
//!   shares a name. The instrument ID is then `HYPERLIQUID.FLX.TSLAUSDCP`:
//!   its symbol is everything after the first dot;
//! - a spot pair is base token, quote token: `@107` (HYPE/USDC) is `HYPEUSDC`;
//! - a HIP-4 outcome side is `OUTCOME.<OUTCOME_ID>_<SIDE>`: `#713380` is
//!   `OUTCOME.71338_YES`, `#675620` is `OUTCOME.67562_LONG`, `#703730` is
//!   `OUTCOME.70373_NOP`.
//!
//! Every part is uppercased and keeps only ASCII letters and digits; the dot
//! after a namespace (dex or `OUTCOME`) and the `_` before an outcome side are
//! the only other characters a symbol holds. The rule has no exceptions: every
//! market already recorded, including the builder-dex ones, is named by it,
//! which a test pins.
//!
//! Order entry lives in the submodules: `live` runs the session, `orders`
//! holds the order state, `units` writes prices and sizes, and `signing` and
//! `wire` sign actions as the exchange verifies them.

mod live;
#[cfg(test)]
mod order_entry_tests;
mod orders;
mod signing;
mod units;
mod wire;

pub use live::{DmsRefusalPolicy, HyperliquidLiveConfig, connect_hyperliquid_live_venue};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// The instrument ID prefix.
pub const VENUE: &str = "HYPERLIQUID";
/// The production info API.
pub const DEFAULT_INFO_URL: &str = "https://api.hyperliquid.xyz/info";

/// The least an order on a main-dex perp may be worth, in USDC: the same for
/// every such perp, and refused before it reaches the book.
pub const MIN_ORDER_NOTIONAL: f64 = 10.0;

/// The least an order on a HIP-4 outcome may be worth, in USDC (`Order must
/// have minimum value of 1 USDC`, confirmed on live mainnet).
pub const OUTCOME_MIN_ORDER_NOTIONAL: f64 = 1.0;

/// The least an order on `instrument` may be worth, in quote:
/// [`MIN_ORDER_NOTIONAL`] (10 USDC) for main-dex perps and
/// [`OUTCOME_MIN_ORDER_NOTIONAL`] (1 USDC) for HIP-4 outcomes. `None` for any
/// other instrument, including Hyperliquid spot pairs and builder-dex perps,
/// whose minimums order entry has not confirmed.
pub fn min_order_notional(instrument: &str) -> Option<f64> {
    let instrument = monte_core::canonical_id(instrument);
    let symbol = instrument.strip_prefix(VENUE)?.strip_prefix('.')?;
    if symbol.starts_with("OUTCOME.") {
        return Some(OUTCOME_MIN_ORDER_NOTIONAL);
    }
    (!symbol.contains('.') && monte_core::is_perp_symbol(symbol)).then_some(MIN_ORDER_NOTIONAL)
}

/// A Hyperliquid deployment: mainnet is production.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HyperliquidNetwork {
    #[default]
    Mainnet,
    Testnet,
}

impl HyperliquidNetwork {
    /// The API root, serving `/info` and `/exchange`.
    pub fn api_url(self) -> &'static str {
        match self {
            Self::Mainnet => "https://api.hyperliquid.xyz",
            Self::Testnet => "https://api.hyperliquid-testnet.xyz",
        }
    }

    pub fn info_url(self) -> String {
        format!("{}/info", self.api_url())
    }

    pub fn websocket_url(self) -> &'static str {
        match self {
            Self::Mainnet => "wss://api.hyperliquid.xyz/ws",
            Self::Testnet => "wss://api.hyperliquid-testnet.xyz/ws",
        }
    }
}
/// Asset ID offset for HIP-4 outcome contracts (`100_000_000 + 10 * outcome + side`).
pub const OUTCOME_ASSET_ID_OFFSET: u32 = 100_000_000;

/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketKind {
    Perp,
    Spot,
    Outcome,
}

impl MarketKind {
    /// Product tag carried on live market-data envelopes.
    pub fn live_product_kind(self) -> &'static str {
        match self {
            Self::Perp => "perp",
            Self::Spot => "spot",
            Self::Outcome => "outcome",
        }
    }
}

/// Everything needed to read one Hyperliquid market's recording, as the info
/// API described it when the market was resolved. Recorders write it into
/// each segment's header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `HYPERLIQUID.<symbol>`.
    pub instrument: String,
    /// The coin as the websocket and info API name it.
    pub coin: String,
    pub kind: MarketKind,
    /// The builder dex a perp lists on, or the HIP-4 deployer venue (`"out"`,
    /// `"skew"`, ...); `None` for the main dex, spot, and protocol recurring
    /// outcomes.
    pub dex: Option<String>,
    /// The base token, perp asset name, or resolved HIP-4 side label (`YES`,
    /// `NO`, `LONG`, `SHORT`, `NOP`, ...).
    pub base: String,
    /// The spot/outcome quote token, or the perp dex's collateral token.
    pub quote: String,
    /// Decimals a size may have (`0` for HIP-4 whole-share outcomes).
    pub sz_decimals: u32,
    /// Decimals a price may have: 6 less `sz_decimals` for perps, 8 less for
    /// spot, 5 for HIP-4 outcomes. Prices are also limited to five significant
    /// figures.
    pub max_price_decimals: u32,
    /// HIP-4 outcome ID, present when `kind == MarketKind::Outcome`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_id: Option<u32>,
    /// HIP-4 binary side (`0` or `1`), present when `kind == MarketKind::Outcome`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_side: Option<u8>,
    /// HIP-4 outcome name from `outcomeMeta` (e.g. `Recurring`, `template:binaryPrice`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_name: Option<String>,
    /// HIP-4 pipe-delimited outcome description from `outcomeMeta`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome_description: Option<String>,
    /// The deployer's fee scale (e.g. `"1.0"`), when `outcomeMeta` reports it
    /// for a HIP-4 outcome or `meta` for a builder-dex perp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deployer_fee_scale: Option<String>,
    /// Whether a builder-dex perp was in growth mode, which cuts its fees to a
    /// tenth. `None` for every other market, and in recordings made before
    /// this was written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub growth_mode: Option<bool>,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot, dex included:
    /// `XYZ.TSLAUSDCP` or `OUTCOME.53892_YES`.
    pub fn symbol(&self) -> &str {
        crate::market_rest::instrument_symbol(&self.instrument)
    }

    /// Human-readable label for dashboards, logs, and notebooks. For perps and
    /// spot returns `self.instrument`; for HIP-4 outcomes formats the
    /// structured `outcomeMeta` description with deployer and side.
    pub fn display_label(&self) -> String {
        if self.kind != MarketKind::Outcome {
            return self.instrument.clone();
        }
        let side = &self.base;
        let prefix = self
            .dex
            .as_deref()
            .filter(|venue| !venue.is_empty())
            .map(|venue| format!("[{venue}] "))
            .unwrap_or_default();
        let desc = self.outcome_description.as_deref().unwrap_or("");
        let fields = parse_outcome_description(desc);
        let name = self.outcome_name.as_deref().unwrap_or("");

        let formatted = match name {
            "Recurring" if fields.get("class").copied() == Some("priceBinary") => {
                match (
                    fields.get("underlying"),
                    fields.get("targetPrice"),
                    fields.get("expiry"),
                ) {
                    (Some(u), Some(target), Some(expiry)) => {
                        Some(format!("{u} >= {target} @ {expiry}"))
                    }
                    _ => None,
                }
            }
            "template:binaryPrice" | "template:binaryPriceExternal" => {
                match (
                    fields.get("perp").or_else(|| fields.get("underlying")),
                    fields.get("threshold"),
                    fields.get("time"),
                ) {
                    (Some(asset), Some(threshold), Some(time)) => {
                        Some(format!("{asset} >= {threshold} @ {time}"))
                    }
                    _ => None,
                }
            }
            "template:priceTouch" => match (
                fields.get("perp").or_else(|| fields.get("underlying")),
                fields.get("target"),
                fields.get("time"),
            ) {
                (Some(asset), Some(target), Some(time)) => {
                    Some(format!("{asset} touch {target} by {time}"))
                }
                _ => None,
            },
            "template:scalarPrice" => match (
                fields.get("perp"),
                fields.get("low"),
                fields.get("high"),
                fields.get("time"),
            ) {
                (Some(asset), Some(low), Some(high), Some(time)) => {
                    Some(format!("{asset} [{low}, {high}] @ {time}"))
                }
                _ => None,
            },
            "template:sportsContestWinner" => match (
                fields.get("competition"),
                fields.get("participantA"),
                fields.get("participantB"),
            ) {
                (Some(comp), Some(a), Some(b)) => Some(format!("{comp}: {a} vs {b}")),
                (_, Some(a), Some(b)) => Some(format!("{a} vs {b}")),
                _ => None,
            },
            "template:sportsTournamentParticipant" => {
                fields.get("participant").map(|p| (*p).to_owned())
            }
            _ => None,
        };

        let body = formatted.unwrap_or_else(|| {
            if !desc.is_empty() {
                desc.to_owned()
            } else {
                self.instrument.clone()
            }
        });

        format!("{prefix}{body} ({side})")
    }
}

/// The builder dex a coin names, if any: `xyz` for `xyz:ANT`.
pub fn coin_dex(coin: &str) -> Option<&str> {
    coin.split_once(':').map(|(dex, _)| dex)
}

/// Whether a coin names a spot pair: `@107`, or `PURR/USDC`.
pub fn is_spot_coin(coin: &str) -> bool {
    coin.starts_with('@') || coin.contains('/')
}

/// Whether a coin names a HIP-4 outcome side: `#<encoding>` where
/// `encoding = 10 * outcome + side` (`side` is `0` or `1`).
pub fn is_outcome_coin(coin: &str) -> bool {
    coin.starts_with('#')
}

/// Compute the HIP-4 encoding `10 * outcome + side`.
pub fn outcome_encoding(outcome: u32, side: u8) -> Result<u32, String> {
    if side > 1 {
        return Err(format!("Hyperliquid HIP-4 side must be 0 or 1, got {side}"));
    }
    outcome
        .checked_mul(10)
        .and_then(|base| base.checked_add(u32::from(side)))
        .ok_or_else(|| format!("Hyperliquid HIP-4 outcome {outcome} overflows encoding"))
}

/// Parse a `#<encoding>` coin into `(outcome_id, side)`.
pub fn parse_outcome_coin(coin: &str) -> Result<(u32, u8), String> {
    let digits = coin
        .strip_prefix('#')
        .ok_or_else(|| format!("Hyperliquid outcome coin {coin:?} must start with '#'"))?;
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return Err(format!(
            "Hyperliquid outcome coin {coin:?} must be canonical '#<digits>'"
        ));
    }
    let encoding: u32 = digits
        .parse()
        .map_err(|_| format!("Hyperliquid outcome coin {coin:?} overflows u32"))?;
    let side = (encoding % 10) as u8;
    if side > 1 {
        return Err(format!(
            "Hyperliquid outcome coin {coin:?} has invalid side {side} (must be 0 or 1)"
        ));
    }
    Ok((encoding / 10, side))
}

/// HIP-4 market/WS/order coin string: `#<encoding>`.
pub fn outcome_coin(outcome: u32, side: u8) -> Result<String, String> {
    Ok(format!("#{}", outcome_encoding(outcome, side)?))
}

/// HIP-4 `spotClearinghouseState` balance token name: `+<encoding>`.
pub fn outcome_balance_coin(outcome: u32, side: u8) -> Result<String, String> {
    Ok(format!("+{}", outcome_encoding(outcome, side)?))
}

/// HIP-4 order-entry L1 asset ID: `100_000_000 + 10 * outcome + side`.
pub fn outcome_asset_id(outcome: u32, side: u8) -> Result<u32, String> {
    let encoding = outcome_encoding(outcome, side)?;
    OUTCOME_ASSET_ID_OFFSET
        .checked_add(encoding)
        .ok_or_else(|| format!("Hyperliquid HIP-4 asset ID overflow for outcome {outcome}"))
}

/// A perp dex's `meta` response: its assets and its collateral token.
#[derive(Clone, Debug, Deserialize)]
pub struct PerpMeta {
    pub universe: Vec<PerpAsset>,
    #[serde(rename = "collateralToken", default)]
    pub collateral_token: u32,
}

#[derive(Clone, Debug, Deserialize)]
pub struct PerpAsset {
    pub name: String,
    #[serde(rename = "szDecimals")]
    pub sz_decimals: u32,
    /// The most leverage the venue allows on it. Order entry reads it; it is
    /// not part of the market's definition.
    #[serde(rename = "maxLeverage", default)]
    pub max_leverage: Option<u32>,
    #[serde(rename = "isDelisted", default)]
    pub is_delisted: bool,
    /// `"enabled"` for a builder-dex perp in growth mode, absent otherwise.
    #[serde(rename = "growthMode", default)]
    pub growth_mode: Option<String>,
    #[serde(rename = "deployerFeeScale", default)]
    pub deployer_fee_scale: Option<String>,
}

/// The `spotMeta` response.
#[derive(Clone, Debug, Deserialize)]
pub struct SpotMeta {
    pub universe: Vec<SpotPair>,
    pub tokens: Vec<SpotToken>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct SpotPair {
    pub name: String,
    pub tokens: [u32; 2],
}

#[derive(Clone, Debug, Deserialize)]
pub struct SpotToken {
    pub name: String,
    pub index: u32,
    #[serde(rename = "szDecimals")]
    pub sz_decimals: u32,
}

/// The `outcomeMeta` response for HIP-4 outcome markets.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct OutcomeMeta {
    #[serde(default)]
    pub outcomes: Vec<OutcomeSpec>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OutcomeSpec {
    pub outcome: u32,
    pub name: String,
    pub description: String,
    #[serde(rename = "sideSpecs")]
    pub side_specs: Vec<OutcomeSideSpec>,
    #[serde(rename = "quoteToken", default)]
    pub quote_token: Option<String>,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(rename = "deployerFeeScale", default)]
    pub deployer_fee_scale: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct OutcomeSideSpec {
    pub name: String,
}

impl SpotMeta {
    fn token(&self, index: u32) -> Result<&SpotToken, String> {
        self.tokens
            .iter()
            .find(|token| token.index == index)
            .ok_or_else(|| format!("Hyperliquid spotMeta has no token {index}"))
    }
}

/// The definitions of `coins`, in order, from the info API responses: the
/// `spotMeta`, the `meta` of every dex the coins name (`""` for the main
/// dex), and `outcomeMeta` when any coin names a HIP-4 outcome (`#<encoding>`).
/// Refuses a coin the venue does not list and two coins given one name.
pub fn resolve(
    coins: &[String],
    spot: &SpotMeta,
    perps: &BTreeMap<String, PerpMeta>,
    outcomes: Option<&OutcomeMeta>,
) -> Result<Vec<MarketDefinition>, String> {
    let mut names = crate::market_rest::DistinctNames::new("Hyperliquid coins");
    coins
        .iter()
        .map(|coin| {
            let definition = if is_outcome_coin(coin) {
                let meta =
                    outcomes.ok_or_else(|| format!("no Hyperliquid outcomeMeta for {coin}"))?;
                resolve_outcome(coin, meta)?
            } else if is_spot_coin(coin) {
                resolve_spot(coin, spot)?
            } else {
                resolve_perp(coin, spot, perps)?
            };
            names.insert(&definition.instrument, coin)?;
            Ok(definition)
        })
        .collect()
}

fn resolve_perp(
    coin: &str,
    spot: &SpotMeta,
    perps: &BTreeMap<String, PerpMeta>,
) -> Result<MarketDefinition, String> {
    let dex = coin_dex(coin);
    let meta = perps
        .get(dex.unwrap_or(""))
        .ok_or_else(|| format!("no Hyperliquid meta for the dex of {coin}"))?;
    let asset = meta
        .universe
        .iter()
        .find(|asset| asset.name == coin)
        .ok_or_else(|| format!("Hyperliquid lists no perp {coin}"))?;
    let base = coin.split_once(':').map_or(coin, |(_, base)| base);
    let quote = spot.token(meta.collateral_token)?.name.clone();
    let mut symbol = format!("{}{}P", symbol_part(base)?, symbol_part(&quote)?);
    if let Some(dex) = dex {
        let dex_part = symbol_part(dex)?;
        if dex_part == "OUTCOME" {
            return Err(format!(
                "Hyperliquid builder dex {dex:?} collides with the reserved OUTCOME namespace"
            ));
        }
        symbol = format!("{dex_part}.{symbol}");
    }
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        coin: coin.to_owned(),
        kind: MarketKind::Perp,
        dex: dex.map(str::to_owned),
        base: base.to_owned(),
        quote,
        sz_decimals: asset.sz_decimals,
        max_price_decimals: 6u32.saturating_sub(asset.sz_decimals),
        outcome_id: None,
        outcome_side: None,
        outcome_name: None,
        outcome_description: None,
        deployer_fee_scale: dex.and(asset.deployer_fee_scale.clone()),
        growth_mode: dex.map(|_| asset.growth_mode.as_deref() == Some("enabled")),
    })
}

fn resolve_spot(coin: &str, spot: &SpotMeta) -> Result<MarketDefinition, String> {
    let pair = spot
        .universe
        .iter()
        .find(|pair| pair.name == coin)
        .ok_or_else(|| format!("Hyperliquid lists no spot pair {coin}"))?;
    let base = spot.token(pair.tokens[0])?;
    let quote = spot.token(pair.tokens[1])?;
    let symbol = format!("{}{}", symbol_part(&base.name)?, symbol_part(&quote.name)?);
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        coin: coin.to_owned(),
        kind: MarketKind::Spot,
        dex: None,
        base: base.name.clone(),
        quote: quote.name.clone(),
        sz_decimals: base.sz_decimals,
        max_price_decimals: 8u32.saturating_sub(base.sz_decimals),
        outcome_id: None,
        outcome_side: None,
        outcome_name: None,
        outcome_description: None,
        deployer_fee_scale: None,
        growth_mode: None,
    })
}

fn resolve_outcome(coin: &str, outcomes: &OutcomeMeta) -> Result<MarketDefinition, String> {
    let (outcome_id, side) = parse_outcome_coin(coin)?;
    let spec = outcomes
        .outcomes
        .iter()
        .find(|o| o.outcome == outcome_id)
        .ok_or_else(|| format!("Hyperliquid lists no HIP-4 outcome {outcome_id} ({coin})"))?;
    let side_spec = spec.side_specs.get(usize::from(side)).ok_or_else(|| {
        format!("Hyperliquid outcome {outcome_id} has no sideSpec at index {side}")
    })?;
    let side_label = resolve_outcome_side_label(&side_spec.name, &spec.description)?;
    let quote = spec
        .quote_token
        .clone()
        .unwrap_or_else(|| "USDC".to_owned());
    crate::asset_symbol::validate(VENUE, &quote)?;
    let symbol = format!("OUTCOME.{outcome_id}_{side_label}");
    Ok(MarketDefinition {
        schema_version: DEFINITION_SCHEMA_VERSION,
        instrument: format!("{VENUE}.{symbol}"),
        coin: coin.to_owned(),
        kind: MarketKind::Outcome,
        dex: spec.venue.clone(),
        base: side_label,
        quote,
        sz_decimals: 0,
        max_price_decimals: 5,
        outcome_id: Some(outcome_id),
        outcome_side: Some(side),
        outcome_name: Some(spec.name.clone()),
        outcome_description: Some(spec.description.clone()),
        deployer_fee_scale: spec.deployer_fee_scale.clone(),
        growth_mode: None,
    })
}

/// Parse a pipe-delimited `outcomeMeta` description (`k1:v1|k2:v2`) into pairs.
fn parse_outcome_description(description: &str) -> BTreeMap<&str, &str> {
    description
        .split('|')
        .filter_map(|part| part.split_once(':'))
        .map(|(k, v)| (k.trim(), v.trim()))
        .collect()
}

/// Resolve an `outcomeMeta` `sideSpecs[side].name` (e.g. `"Yes"`,
/// `"template:Long"`, `"template:{shortNameA}"`, or `"template:{shortNameA} Win"`)
/// into an uppercase ASCII alphanumeric symbol suffix (`"YES"`, `"LONG"`,
/// `"NOP"`, `"NOPWIN"`).
fn resolve_outcome_side_label(raw_name: &str, description: &str) -> Result<String, String> {
    let stripped = raw_name
        .strip_prefix("template:")
        .unwrap_or(raw_name)
        .trim();
    if !stripped.contains('{') && !stripped.contains('}') {
        return symbol_part(stripped);
    }
    let fields = parse_outcome_description(description);
    let mut expanded = String::with_capacity(stripped.len());
    let mut rest = stripped;
    while let Some(open) = rest.find('{') {
        let prefix = &rest[..open];
        if prefix.contains('}') {
            return Err(format!(
                "Hyperliquid outcome side {raw_name:?} has unmatched '}}'"
            ));
        }
        expanded.push_str(prefix);
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find('}') else {
            return Err(format!(
                "Hyperliquid outcome side {raw_name:?} has unclosed '{{'"
            ));
        };
        let key = &after_open[..close];
        if key.is_empty() || key.contains('{') {
            return Err(format!(
                "Hyperliquid outcome side {raw_name:?} has invalid placeholder '{{{key}}}'"
            ));
        }
        let value = fields.get(key).copied().ok_or_else(|| {
            format!(
                "Hyperliquid outcome side placeholder '{{{key}}}' in {raw_name:?} not found in description {description:?}"
            )
        })?;
        expanded.push_str(value);
        rest = &after_open[close + 1..];
    }
    if rest.contains('}') {
        return Err(format!(
            "Hyperliquid outcome side {raw_name:?} has unmatched '}}'"
        ));
    }
    expanded.push_str(rest);
    symbol_part(&expanded)
}

fn symbol_part(value: &str) -> Result<String, String> {
    crate::market_rest::symbol_part("Hyperliquid", value)
}

/// Look `coins` up on the info API at `info_url` and resolve them.
pub async fn fetch_definitions(
    http: &reqwest::Client,
    info_url: &str,
    coins: &[String],
) -> Result<Vec<MarketDefinition>, String> {
    let (spot, perps, outcomes) = fetch_metas(http, info_url, coins).await?;
    resolve(coins, &spot, &perps, outcomes.as_ref())
}

/// The info API responses [`resolve`] reads for `coins`: the `spotMeta`, the
/// `meta` of every dex they name (`""` for the main dex), and `outcomeMeta`
/// when any coin is a HIP-4 outcome (`#<encoding>`).
pub async fn fetch_metas(
    http: &reqwest::Client,
    info_url: &str,
    coins: &[String],
) -> Result<(SpotMeta, BTreeMap<String, PerpMeta>, Option<OutcomeMeta>), String> {
    let need_spot = coins.iter().any(|coin| !is_outcome_coin(coin));
    let spot: SpotMeta = if need_spot {
        post_info(http, info_url, json!({ "type": "spotMeta" })).await?
    } else {
        SpotMeta {
            universe: Vec::new(),
            tokens: Vec::new(),
        }
    };
    let dexes: BTreeSet<&str> = coins
        .iter()
        .filter(|coin| !is_spot_coin(coin) && !is_outcome_coin(coin))
        .map(|coin| coin_dex(coin).unwrap_or(""))
        .collect();
    let mut perps = BTreeMap::new();
    for dex in dexes {
        let request = if dex.is_empty() {
            json!({ "type": "meta" })
        } else {
            json!({ "type": "meta", "dex": dex })
        };
        perps.insert(dex.to_owned(), post_info(http, info_url, request).await?);
    }
    let outcomes = if coins.iter().any(|coin| is_outcome_coin(coin)) {
        Some(post_info(http, info_url, json!({ "type": "outcomeMeta" })).await?)
    } else {
        None
    };
    Ok((spot, perps, outcomes))
}

async fn post_info<T: serde::de::DeserializeOwned>(
    http: &reqwest::Client,
    info_url: &str,
    request: Value,
) -> Result<T, String> {
    let response = http
        .post(info_url)
        .json(&request)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|error| format!("Hyperliquid info request {request} failed: {error}"))?;
    response
        .json()
        .await
        .map_err(|error| format!("bad Hyperliquid info response to {request}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn main_dex_perps_and_hip4_outcomes_have_order_minimums() {
        for (instrument, minimum) in [
            ("HYPERLIQUID.BTCUSDCP", Some(10.0)),
            ("HYPERLIQUID.MONUSDCP", Some(10.0)),
            ("HYPERLIQUID.OUTCOME.71338_YES", Some(1.0)),
            ("HYPERLIQUID.XYZ.TSLAUSDCP", None),
            ("HYPERLIQUID.HYPEUSDC", None),
            ("BINANCE.BTCUSDTP", None),
            ("HYPERLIQUIDX.BTCUSDCP", None),
        ] {
            assert_eq!(min_order_notional(instrument), minimum, "{instrument}");
        }
    }

    /// Each market recorded before definitions were resolved, with the name
    /// (symbol) its segments carry: test data, from the retired
    /// checked-in config, which this pins every name to.
    fn recorded_config() -> Value {
        json!({
            "markets": [
                {"coin": "MON", "symbol": "MONUSDCP"},
                {"coin": "BTC", "symbol": "BTCUSDCP"},
                {"coin": "ETH", "symbol": "ETHUSDCP"},
                {"coin": "@107", "symbol": "HYPEUSDC"},
                {"coin": "HYPE", "symbol": "HYPEUSDCP"},
                {"coin": "SOL", "symbol": "SOLUSDCP"},
                {"coin": "xyz:GOLD", "symbol": "XYZ.GOLDUSDCP"},
                {"coin": "xyz:ANT", "symbol": "XYZ.ANTUSDCP"}
            ]
        })
    }

    /// Trimmed from the live `spotMeta`, `meta`, and `meta` for `xyz`.
    fn spot() -> SpotMeta {
        serde_json::from_value(json!({
            "universe": [
                {"name": "PURR/USDC", "tokens": [1, 0], "index": 0, "isCanonical": true},
                {"name": "@107", "tokens": [150, 0], "index": 107, "isCanonical": false}
            ],
            "tokens": [
                {"name": "USDC", "szDecimals": 8, "weiDecimals": 8, "index": 0},
                {"name": "PURR", "szDecimals": 0, "weiDecimals": 5, "index": 1},
                {"name": "HYPE", "szDecimals": 2, "weiDecimals": 8, "index": 150}
            ]
        }))
        .unwrap()
    }

    fn perps() -> BTreeMap<String, PerpMeta> {
        let main = json!({
            "universe": [
                {"szDecimals": 5, "name": "BTC", "maxLeverage": 40},
                {"szDecimals": 4, "name": "ETH", "maxLeverage": 25},
                {"szDecimals": 2, "name": "SOL", "maxLeverage": 20},
                {"szDecimals": 2, "name": "HYPE", "maxLeverage": 10},
                {"szDecimals": 0, "name": "MON", "maxLeverage": 5},
                {"szDecimals": 0, "name": "kPEPE", "maxLeverage": 10}
            ],
            "collateralToken": 0
        });
        let xyz = json!({
            "universe": [
                {"szDecimals": 3, "name": "xyz:TSLA", "maxLeverage": 20,
                 "growthMode": "enabled", "deployerFeeScale": "1.0"},
                {"szDecimals": 4, "name": "xyz:GOLD", "maxLeverage": 25, "deployerFeeScale": "1.0"},
                {"szDecimals": 2, "name": "xyz:ANT", "maxLeverage": 10}
            ],
            "collateralToken": 0
        });
        BTreeMap::from([
            (String::new(), serde_json::from_value(main).unwrap()),
            ("xyz".to_owned(), serde_json::from_value(xyz).unwrap()),
        ])
    }

    fn outcomes() -> OutcomeMeta {
        serde_json::from_value(json!({
            "outcomes": [
                {
                    "outcome": 71346,
                    "name": "Recurring",
                    "description": "class:priceBinary|underlying:HYPE|expiry:20261215-0600|targetPrice:61.001|period:1d",
                    "sideSpecs": [{"name": "Yes"}, {"name": "No"}],
                    "quoteToken": "USDC"
                },
                {
                    "outcome": 53892,
                    "name": "template:priceTouch",
                    "description": "perp:HYPE|priceDescription:HYPE-USDC perp mark|seconds:3|target:80|time:20270101-0000",
                    "sideSpecs": [{"name": "template:Yes"}, {"name": "template:No"}],
                    "quoteToken": "USDC",
                    "venue": "out",
                    "deployerFeeScale": "1.0"
                },
                {
                    "outcome": 67562,
                    "name": "template:scalarPrice",
                    "description": "high:54000|low:52000|perp:BTC|priceDescription:the Hyperliquid BTC perp trade (weekly)|seconds:90|time:20261218-0800",
                    "sideSpecs": [{"name": "template:Long"}, {"name": "template:Short"}],
                    "quoteToken": "USDC",
                    "venue": "skew",
                    "deployerFeeScale": "1.0"
                },
                {
                    "outcome": 70373,
                    "name": "template:sportsContestWinner",
                    "description": "competition:NBA|participantA:New Orleans Pelicans|participantB:New York Knicks|shortNameA:NOP|shortNameB:NYK",
                    "sideSpecs": [{"name": "template:{shortNameA}"}, {"name": "template:{shortNameB}"}],
                    "quoteToken": "USDC",
                    "venue": "out",
                    "deployerFeeScale": "1.0"
                }
            ]
        }))
        .unwrap()
    }

    fn instruments(coins: &[&str]) -> Result<Vec<String>, String> {
        let coins: Vec<String> = coins.iter().map(|coin| (*coin).to_owned()).collect();
        Ok(resolve(&coins, &spot(), &perps(), Some(&outcomes()))?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions were resolved keeps its name.
    /// These are the entries of the retired Hyperliquid config.
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        let config: Value = recorded_config();
        for market in config["markets"].as_array().unwrap() {
            let coin = market["coin"].as_str().unwrap();
            let symbol = market["symbol"].as_str().unwrap();
            assert_eq!(
                instruments(&[coin]).unwrap(),
                vec![format!("HYPERLIQUID.{symbol}")],
                "{coin}"
            );
        }
    }

    #[test]
    fn builder_dex_perps_carry_their_dex() {
        assert_eq!(
            instruments(&["xyz:TSLA", "kPEPE"]).unwrap(),
            vec!["HYPERLIQUID.XYZ.TSLAUSDCP", "HYPERLIQUID.KPEPEUSDCP"]
        );
    }

    #[test]
    fn only_builder_dex_perps_record_growth_mode() {
        let coins = ["xyz:TSLA", "xyz:GOLD", "BTC"].map(str::to_owned);
        let definitions = resolve(&coins, &spot(), &perps(), None).unwrap();
        let recorded: Vec<_> = (definitions.iter())
            .map(|definition| {
                (
                    definition.growth_mode,
                    definition.deployer_fee_scale.as_deref(),
                )
            })
            .collect();
        assert_eq!(
            recorded,
            [
                (Some(true), Some("1.0")),
                (Some(false), Some("1.0")),
                (None, None)
            ]
        );
    }

    #[test]
    fn spot_pairs_are_named_for_their_tokens() {
        assert_eq!(
            instruments(&["PURR/USDC"]).unwrap(),
            vec!["HYPERLIQUID.PURRUSDC"]
        );
    }

    #[test]
    fn a_definition_records_what_reading_the_market_needs() {
        let coins = vec!["xyz:ANT".to_owned(), "@107".to_owned()];
        let definitions = resolve(&coins, &spot(), &perps(), None).unwrap();
        assert_eq!(
            definitions[0],
            MarketDefinition {
                schema_version: 1,
                instrument: "HYPERLIQUID.XYZ.ANTUSDCP".to_owned(),
                coin: "xyz:ANT".to_owned(),
                kind: MarketKind::Perp,
                dex: Some("xyz".to_owned()),
                base: "ANT".to_owned(),
                quote: "USDC".to_owned(),
                sz_decimals: 2,
                max_price_decimals: 4,
                outcome_id: None,
                outcome_side: None,
                outcome_name: None,
                outcome_description: None,
                deployer_fee_scale: None,
                growth_mode: Some(false),
            }
        );
        // Optional outcome fields must be omitted when serializing perp/spot definitions.
        let serialized: Value = serde_json::to_value(&definitions[0]).unwrap();
        for key in [
            "outcome_id",
            "outcome_side",
            "outcome_name",
            "outcome_description",
            "deployer_fee_scale",
        ] {
            assert!(serialized.get(key).is_none(), "unexpected {key}");
        }
        assert_eq!(definitions[0].display_label(), "HYPERLIQUID.XYZ.ANTUSDCP");
        assert_eq!(definitions[1].kind, MarketKind::Spot);
        assert_eq!(definitions[1].kind.live_product_kind(), "spot");
        assert_eq!(definitions[0].kind.live_product_kind(), "perp");
        assert_eq!(definitions[1].sz_decimals, 2);
        assert_eq!(definitions[1].max_price_decimals, 6);
        assert_eq!(definitions[1].symbol(), "HYPEUSDC");
    }

    #[test]
    fn hip4_outcome_encoding_and_resolution() {
        assert_eq!(outcome_encoding(1, 0).unwrap(), 10);
        assert_eq!(outcome_encoding(1, 1).unwrap(), 11);
        assert!(outcome_encoding(1, 2).is_err());
        assert!(outcome_encoding(u32::MAX, 0).is_err());
        assert_eq!(outcome_coin(0, 0).unwrap(), "#0");
        assert_eq!(outcome_coin(0, 1).unwrap(), "#1");
        assert_eq!(outcome_coin(53892, 0).unwrap(), "#538920");
        assert_eq!(outcome_balance_coin(53892, 0).unwrap(), "+538920");
        assert_eq!(outcome_asset_id(53892, 0).unwrap(), 100_538_920);
        assert!(outcome_asset_id(u32::MAX / 10, 0).is_err());
        assert_eq!(parse_outcome_coin("#0").unwrap(), (0, 0));
        assert_eq!(parse_outcome_coin("#1").unwrap(), (0, 1));
        assert_eq!(parse_outcome_coin("#538920").unwrap(), (53892, 0));
        assert_eq!(parse_outcome_coin("#538921").unwrap(), (53892, 1));
        for bad in [
            "#538922",
            "#",
            "538920",
            "#0538920",
            "#00",
            "#01",
            "#abc",
            "#99999999999",
        ] {
            assert!(parse_outcome_coin(bad).is_err(), "{bad}");
        }

        let coins = vec![
            "#713460".to_owned(),
            "#538921".to_owned(),
            "#675620".to_owned(),
            "#703730".to_owned(),
            "#703731".to_owned(),
        ];
        let defs = resolve(&coins, &spot(), &perps(), Some(&outcomes())).unwrap();
        let names: Vec<&str> = defs.iter().map(|d| d.instrument.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "HYPERLIQUID.OUTCOME.71346_YES",
                "HYPERLIQUID.OUTCOME.53892_NO",
                "HYPERLIQUID.OUTCOME.67562_LONG",
                "HYPERLIQUID.OUTCOME.70373_NOP",
                "HYPERLIQUID.OUTCOME.70373_NYK",
            ]
        );
        assert_eq!(defs[0].kind, MarketKind::Outcome);
        assert_eq!(defs[0].kind.live_product_kind(), "outcome");
        assert_eq!(defs[0].dex, None);
        assert_eq!(defs[0].sz_decimals, 0);
        assert_eq!(defs[0].max_price_decimals, 5);
        assert_eq!(defs[0].outcome_id, Some(71346));
        assert_eq!(defs[0].outcome_side, Some(0));
        assert_eq!(
            defs[0].display_label(),
            "HYPE >= 61.001 @ 20261215-0600 (YES)"
        );
        assert_eq!(
            defs[1].display_label(),
            "[out] HYPE touch 80 by 20270101-0000 (NO)"
        );
        assert_eq!(
            defs[2].display_label(),
            "[skew] BTC [52000, 54000] @ 20261218-0800 (LONG)"
        );
        assert_eq!(
            defs[3].display_label(),
            "[out] NBA: New Orleans Pelicans vs New York Knicks (NOP)"
        );
        // Outcome MarketDefinition round-trips through JSON with deny_unknown_fields.
        for def in &defs {
            let encoded = serde_json::to_string(def).unwrap();
            let decoded: MarketDefinition = serde_json::from_str(&encoded).unwrap();
            assert_eq!(&decoded, def);
            // Outcome instruments are never perps, even when the side ends in 'P'.
            assert!(!monte_core::is_perp_instrument(&def.instrument));
            assert!(!monte_core::is_perp_symbol(def.symbol()));
            assert_eq!(min_order_notional(&def.instrument), Some(1.0));
        }
        // Embedded placeholders and malformed brace syntax.
        assert_eq!(
            resolve_outcome_side_label("template:{shortNameA} Win", "shortNameA:NOP").unwrap(),
            "NOPWIN"
        );
        assert!(resolve_outcome_side_label("template:{missing}", "shortNameA:NOP").is_err());
        assert!(resolve_outcome_side_label("template:{shortNameA", "shortNameA:NOP").is_err());
        assert!(resolve_outcome_side_label("template:shortNameA}", "shortNameA:NOP").is_err());
        assert!(resolve_outcome_side_label("template:{}", "shortNameA:NOP").is_err());
        // Missing outcomeMeta or empty description/dex fallbacks.
        assert!(resolve(&["#713460".to_owned()], &spot(), &perps(), None).is_err());
        let mut empty_desc = defs[1].clone();
        empty_desc.dex = Some(String::new());
        empty_desc.outcome_description = Some(String::new());
        assert_eq!(
            empty_desc.display_label(),
            "HYPERLIQUID.OUTCOME.53892_NO (NO)"
        );
        let mut binary_def = defs[1].clone();
        binary_def.outcome_name = Some("template:binaryPrice".to_owned());
        binary_def.outcome_description =
            Some("perp:ZEC|threshold:850|time:20261218-0800".to_owned());
        assert_eq!(
            binary_def.display_label(),
            "[out] ZEC >= 850 @ 20261218-0800 (NO)"
        );
        let mut tourney_def = defs[1].clone();
        tourney_def.outcome_name = Some("template:sportsTournamentParticipant".to_owned());
        tourney_def.outcome_description = Some("participant:Buffalo Bills".to_owned());
        assert_eq!(tourney_def.display_label(), "[out] Buffalo Bills (NO)");
    }

    #[test]
    fn builder_dex_named_outcome_is_refused() {
        let mut perps = perps();
        perps.insert(
            "outcome".to_owned(),
            serde_json::from_value(json!({
                "universe": [{"szDecimals": 2, "name": "outcome:BTC", "maxLeverage": 10}],
                "collateralToken": 0
            }))
            .unwrap(),
        );
        let err = resolve(&["outcome:BTC".to_owned()], &spot(), &perps, None).unwrap_err();
        assert!(err.contains("reserved OUTCOME namespace"), "{err}");
    }

    #[test]
    fn an_unlisted_coin_is_refused() {
        for coin in [
            "NOPE", "xyz:NOPE", "@9999", "abc:TSLA", "#999990", "#538922", "#0538920",
        ] {
            assert!(instruments(&[coin]).is_err(), "{coin}");
        }
    }

    /// The live info API still names every recorded market as before. Run
    /// with `cargo test -p monte-venues -- --ignored live_api`.
    #[tokio::test]
    #[ignore = "calls the live Hyperliquid API"]
    async fn live_api_names_recorded_markets_as_before() {
        let config: Value = recorded_config();
        let markets = config["markets"].as_array().unwrap();
        let coins: Vec<String> = markets
            .iter()
            .map(|market| market["coin"].as_str().unwrap().to_owned())
            .collect();
        let definitions = fetch_definitions(&reqwest::Client::new(), DEFAULT_INFO_URL, &coins)
            .await
            .unwrap();
        for (market, definition) in markets.iter().zip(&definitions) {
            assert_eq!(definition.symbol(), market["symbol"].as_str().unwrap());
        }
    }
}
