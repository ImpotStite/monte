//! An instrument's order size rules, as its recording describes its market:
//! what a simulation sizes orders by, as live trading reads them from the
//! venue at startup.
//!
//! The rules come from the market's definition in its newest segment's
//! header, or its `legacy-market.json` sidecar for a market recorded before
//! its venue wrote definitions (see [`super::recorded_markets`]). They are
//! read as raw JSON fields rather than through the venue's definition type,
//! so a definition that has gained a field still reads.

use super::recorded_markets::{RecordedMarket, recorded_market};
use anyhow::{Context, Result};
use serde_json::Value;
use std::path::Path;

/// What a recording says about an instrument's order sizes.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RecordedSizeRules {
    /// Size units per unit of the instrument: every size is a whole number
    /// of `1 / size_units`.
    pub size_units: Option<f64>,
    /// The least an order may be worth, in quote.
    pub min_notional: Option<f64>,
    /// The least quantity an order may be.
    pub min_quantity: Option<f64>,
}

/// The size rules `instrument`'s recording under `market_data_root` gives,
/// or `None` for a venue whose recordings carry none or an instrument with
/// no recording:
///
/// - KURU2: its size grid, and its minimum order value;
/// - Kuru: its size grid, and its minimum order size;
/// - Crystal: its minimum order value;
/// - HelloTrade: its quantity step (else `10^-quantity_precision`) and
///   minimum quantity;
/// - Hyperliquid: its size decimals;
/// - ATLAS: its lot size, minimum order size, and minimum order notional;
/// - Lighter: its size decimals, and, from definition schema 2, its minimum
///   quantity and minimum order value;
/// - QFEX: its `quantity_step` and `min_quantity`.
///
/// A limit a venue's older segments were recorded without is absent.
pub fn recorded_size_rules(
    market_data_root: &Path,
    instrument: &str,
) -> Result<Option<RecordedSizeRules>> {
    let Some((stream, dir, found, read)) = recorded(market_data_root, instrument)? else {
        return Ok(None);
    };
    let market = match &found {
        RecordedMarket::Definition(definition) => definition,
        RecordedMarket::Legacy(legacy) => &legacy.market,
    };
    read(market)
        .with_context(|| format!("{instrument}'s market in {stream}/{dir}"))
        .map(Some)
}

/// Phoenix symbols may be relisted with a different lot grid. A simulation
/// uses one set of rules and must stay within one listing.
pub fn recorded_phoenix_size_rules(
    market_data_root: &Path,
    instrument: &str,
    start: u64,
    end: u64,
) -> Result<Option<RecordedSizeRules>> {
    use super::recorded_markets::market_dir_name;
    use crate::avro_files::{discover_avro_files, parse_avro_file_name};
    let root = market_data_root.join("phoenix/events");
    let Some(dir) = market_dir_name(&root, instrument)? else {
        return Ok(None);
    };
    let (start, end) = (i64::try_from(start)?, i64::try_from(end)?);
    let mut selected = None;
    for path in discover_avro_files(&root.join(dir), start, end)? {
        let window = parse_avro_file_name(&path).context("invalid Phoenix segment name")?;
        if window.start_ns >= end || window.stop_ns.is_some_and(|stop| stop <= start) {
            continue;
        }
        let definition = super::phoenix::definition(&path)?;
        anyhow::ensure!(
            definition.instrument == instrument,
            "wrong instrument in {}",
            path.display()
        );
        anyhow::ensure!(
            selected.as_ref().is_none_or(|prior| prior == &definition),
            "{instrument} market definition changed during replay at {}",
            path.display()
        );
        selected = Some(definition);
    }
    selected
        .map(|definition| phoenix_rules(&serde_json::to_value(definition)?))
        .transpose()
}

/// Native trading rules carried in a Kraken Futures segment header.
/// Older recordings predate Maker Protection metadata.
pub fn recorded_kraken_futures_definition(
    market_data_root: &Path,
    instrument: &str,
    start: u64,
    end: u64,
) -> Result<Option<(monte_venues::kraken::MarketDefinition, RecordedSizeRules)>> {
    use super::recorded_markets::{MARKET_DEFINITION_KEY, market_dir_name};
    let root = market_data_root.join("kraken/events");
    let Some(dir) = market_dir_name(&root, instrument)? else {
        return Ok(None);
    };
    let mut selected = None;
    for path in overlapping_segments(&root.join(dir), start, end)? {
        let raw = crate::avro_decode::read_header_metadata(&path, MARKET_DEFINITION_KEY)?
            .context("missing Kraken Futures market definition")?;
        let value: Value = serde_json::from_slice(&raw)?;
        let sizes = kraken_rules(&value)?;
        let definition: monte_venues::kraken::MarketDefinition = serde_json::from_value(value)?;
        anyhow::ensure!(
            definition.instrument == instrument,
            "wrong instrument in {}",
            path.display()
        );
        let rules = (definition, sizes);
        anyhow::ensure!(
            selected.as_ref().is_none_or(|prior| prior == &rules),
            "{instrument} market definition changed during replay at {}",
            path.display()
        );
        selected = Some(rules);
    }
    Ok(selected)
}

/// `pt_decimals` from a recorded `PENDLELOB` market's `market_definition`
/// segment header (or legacy sidecar), or `None` when no `PENDLELOB` archive
/// or `pt_decimals` field is present.
pub fn recorded_pendle_lob_pt_decimals(
    market_data_root: &Path,
    instrument: &str,
) -> Result<Option<u8>> {
    let root = market_data_root.join("pendlelob/events");
    let Some((dir, found)) = recorded_market::<Value, Value>(&root, instrument)? else {
        return Ok(None);
    };
    let market = match &found {
        RecordedMarket::Definition(definition) => definition,
        RecordedMarket::Legacy(legacy) => &legacy.market,
    };
    u8_field(market, "pt_decimals")
        .with_context(|| format!("{instrument}'s market in pendlelob/events/{dir}"))
}

/// `precision_decimal` of the `PENDLELOB` segments that replay over
/// `[start, end)`, or `None` when none says. Unlike `pt_decimals`, it is a
/// setting of the recorder, so it can change from one segment to the next. A
/// simulation uses one value, so a window that holds two is an error.
pub fn recorded_pendle_lob_precision_decimal(
    market_data_root: &Path,
    instrument: &str,
    start: u64,
    end: u64,
) -> Result<Option<u8>> {
    use super::recorded_markets::{MARKET_DEFINITION_KEY, market_dir_name};
    let root = market_data_root.join("pendlelob/events");
    let Some(dir) = market_dir_name(&root, instrument)? else {
        return Ok(None);
    };
    let mut selected = None;
    for path in overlapping_segments(&root.join(dir), start, end)? {
        let Some(raw) = crate::avro_decode::read_header_metadata(&path, MARKET_DEFINITION_KEY)?
        else {
            continue;
        };
        let definition: Value = serde_json::from_slice(&raw)
            .with_context(|| format!("invalid market_definition in {}", path.display()))?;
        let Some(precision) = u8_field(&definition, "precision_decimal")
            .with_context(|| format!("{instrument}'s market in {}", path.display()))?
        else {
            continue;
        };
        anyhow::ensure!(
            selected.is_none_or(|prior| prior == precision),
            "{instrument} changed precision_decimal during replay at {}; replay each part alone",
            path.display()
        );
        selected = Some(precision);
    }
    Ok(selected)
}

fn u8_field(market: &Value, field: &str) -> Result<Option<u8>> {
    let Some(value) = market.get(field) else {
        return Ok(None);
    };
    value
        .as_u64()
        .and_then(|d| u8::try_from(d).ok())
        .map(Some)
        .with_context(|| format!("{field} is not a u8"))
}

/// The tick sizes recorded over a replay window.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordedTicks {
    /// Distinct positive tick sizes, in segment order. Empty if none is recorded.
    pub sizes: Vec<f64>,
    /// Whether part of the window replays from data that records no tick, so
    /// `sizes` may not hold there.
    pub partial: bool,
}

/// Distinct positive tick sizes recorded for `instrument` across the native
/// segments overlapping `[start, end)`, in segment order.
///
/// Reads each overlapping segment's `market_definition` header, falling back to
/// `legacy-market.json` for a segment without a definition header. Returns an
/// empty `sizes` for venues without a single fixed tick here (Hyperliquid,
/// Polymarket, Kalshi, AMMs, Crystal, Kuru v1, and venues outside the recorded
/// rules table), for an instrument with no overlapping segments, or when no
/// tick is recorded.
pub(super) fn recorded_tick_sizes(
    market_data_root: &Path,
    instrument: &str,
    start: u64,
    end: u64,
) -> Result<RecordedTicks> {
    use super::recorded_markets::{LEGACY_MARKET_FILE, MARKET_DEFINITION_KEY, market_dir_name};
    let Some((stream, recorded_name, read_tick)) = tick_stream_and_reader(instrument) else {
        return Ok(RecordedTicks::default());
    };
    let stream_root = market_data_root.join(stream);
    let Some(dir) = market_dir_name(&stream_root, &recorded_name)? else {
        return Ok(RecordedTicks::default());
    };
    let market_dir = stream_root.join(&dir);
    let segments = overlapping_segments(&market_dir, start, end)?;
    if segments.is_empty() {
        return Ok(RecordedTicks::default());
    }

    let mut legacy_tick: Option<Option<f64>> = None;
    let mut ticks = RecordedTicks::default();
    for path in segments {
        let tick = match crate::avro_decode::read_header_metadata(&path, MARKET_DEFINITION_KEY)? {
            Some(raw) => {
                let value: Value = serde_json::from_slice(&raw)
                    .with_context(|| format!("invalid market_definition in {}", path.display()))?;
                read_tick(&value)
                    .with_context(|| format!("{instrument}'s tick size in {}", path.display()))?
            }
            None => match legacy_tick {
                Some(cached) => cached,
                None => {
                    let sidecar_path = market_dir.join(LEGACY_MARKET_FILE);
                    let parsed = match std::fs::read(&sidecar_path) {
                        Ok(raw) => {
                            let sidecar: Value = serde_json::from_slice(&raw)
                                .with_context(|| format!("invalid {}", sidecar_path.display()))?;
                            read_tick(&sidecar["market"]).with_context(|| {
                                format!("{instrument}'s tick size in {}", sidecar_path.display())
                            })?
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
                        Err(err) => {
                            return Err(err).with_context(|| {
                                format!("failed to read {}", sidecar_path.display())
                            });
                        }
                    };
                    legacy_tick = Some(parsed);
                    parsed
                }
            },
        };
        let Some(tick) = tick else {
            ticks.partial = true;
            continue;
        };
        if !ticks
            .sizes
            .iter()
            .any(|&existing| (tick - existing).abs() <= existing.max(tick) * 1e-12)
        {
            ticks.sizes.push(tick);
        }
    }
    Ok(ticks)
}

/// What sets the fees of a Hyperliquid builder dex's perp.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RecordedBuilderFees {
    pub deployer_fee_scale: f64,
    pub growth_mode: bool,
}

/// What `instrument`'s recording says sets its fees over `[start, end)`.
/// `None` if a segment does not say, as older ones don't, or if it changed.
pub(super) fn recorded_hyperliquid_builder_fees(
    market_data_root: &Path,
    instrument: &str,
    start: u64,
    end: u64,
) -> Result<Option<RecordedBuilderFees>> {
    use super::recorded_markets::{MARKET_DEFINITION_KEY, market_dir_name};
    let root = market_data_root.join("hyperliquid/events");
    let Some(dir) = market_dir_name(&root, instrument)? else {
        return Ok(None);
    };
    let mut recorded = None;
    for path in overlapping_segments(&root.join(dir), start, end)? {
        let Some(raw) = crate::avro_decode::read_header_metadata(&path, MARKET_DEFINITION_KEY)?
        else {
            return Ok(None);
        };
        let definition: Value = serde_json::from_slice(&raw)
            .with_context(|| format!("invalid market_definition in {}", path.display()))?;
        let (Some(growth_mode), Some(scale)) = (
            definition["growth_mode"].as_bool(),
            definition["deployer_fee_scale"].as_str(),
        ) else {
            return Ok(None);
        };
        let fees = RecordedBuilderFees {
            deployer_fee_scale: scale.parse().with_context(|| {
                format!("invalid deployer_fee_scale {scale:?} in {}", path.display())
            })?,
            growth_mode,
        };
        if recorded.is_some_and(|recorded| recorded != fees) {
            return Ok(None);
        }
        recorded = Some(fees);
    }
    Ok(recorded)
}

fn overlapping_segments(
    market_dir: &Path,
    start: u64,
    end: u64,
) -> Result<Vec<std::path::PathBuf>> {
    use crate::avro_files::{discover_avro_files, parse_avro_file_name};
    let (start, end) = (i64::try_from(start)?, i64::try_from(end)?);
    let mut paths = Vec::new();
    for path in discover_avro_files(market_dir, start, end)? {
        let window = parse_avro_file_name(&path)
            .with_context(|| format!("invalid segment name {}", path.display()))?;
        if window.start_ns >= end || window.stop_ns.is_some_and(|stop| stop <= start) {
            continue;
        }
        paths.push(path);
    }
    Ok(paths)
}

type ReadTick = fn(&Value) -> Result<Option<f64>>;

fn tick_stream_and_reader(instrument: &str) -> Option<(&'static str, String, ReadTick)> {
    let (venue, symbol) = instrument.split_once('.')?;
    let (stream, read): (&str, ReadTick) = match venue {
        "ASTER" => ("aster/events", tick_size_field),
        "ATLAS" if monte_core::is_perp_symbol(symbol) => ("atlas/perp/events", tick_size_field),
        "ATLAS" => ("atlas/spot/events", tick_size_field),
        "BASED" if monte_core::is_perp_symbol(symbol) => ("based/perp/events", tick_size_field),
        "BASED" => ("based/spot/events", tick_size_field),
        "BINANCE" if monte_core::is_perp_symbol(symbol) => ("binance/usdm/events", tick_size_field),
        "BINANCE" => ("binance/spot/events", tick_size_field),
        "BITGET" if monte_core::is_perp_symbol(symbol) => ("bitget/perp/events", tick_size_field),
        "BITGET" => ("bitget/spot/events", tick_size_field),
        "ARCUS" => ("arcus/perp/events", tick_size_field),
        "BULLET" => ("bullet/perp/events", tick_size_field),
        "BYBIT" if monte_core::is_perp_symbol(symbol) => ("bybit/linear/events", tick_size_field),
        "BYBIT" => ("bybit/spot/events", tick_size_field),
        "CDC" => ("cdc/events", tick_size_field),
        "EDGEX" => ("edgex/perp/events", tick_size_field),
        "GATE" if monte_core::is_perp_symbol(symbol) => ("gate/perp/events", tick_size_field),
        "GATE" => ("gate/spot/events", tick_size_field),
        "KUCOIN" if monte_core::is_perp_symbol(symbol) => ("kucoin/perp/events", tick_size_field),
        "KUCOIN" => ("kucoin/spot/events", tick_size_field),
        "OKX" if monte_core::is_perp_symbol(symbol) => ("okx/swap/events", tick_size_field),
        "OKX" => ("okx/spot/events", tick_size_field),
        "ONDO" => ("ondo/perp/events", tick_size_field),
        "EXTENDED" if monte_core::is_perp_symbol(symbol) => {
            ("extended/perp/events", price_tick_field)
        }
        "EXTENDED" => ("extended/spot/events", price_tick_field),
        "PHOENIX" => ("phoenix/events", price_tick_field),
        "QFEX" => ("qfex/events", price_tick_field),
        "TRAVIX" => ("travix/events", price_tick_field),
        "COINBASE" => ("coinbase/events", quote_increment_field),
        "KRAKEN" => ("kraken/events", tick_size_field),
        "LIGHTER" if monte_core::is_perp_symbol(symbol) => {
            ("lighter/perp/events", price_decimals_tick)
        }
        "LIGHTER" => ("lighter/spot/events", price_decimals_tick),
        "HELLOTRADE" => ("hellotrade/events", price_precision_tick),
        "KURU2" => ("kuru2/incremental", kuru2_tick),
        "AFPERPS" => ("afperps/order_events", afperps_tick),
        _ => return None,
    };
    let recorded_name = format!("{}.{symbol}", monte_core::persisted_venue(venue));
    Some((stream, recorded_name, read))
}

fn positive_tick(field: &str, value: Option<f64>) -> Result<Option<f64>> {
    match value {
        None => Ok(None),
        Some(tick) if tick.is_finite() && tick > 0.0 => Ok(Some(tick)),
        Some(tick) => anyhow::bail!("{field} {tick} is not a positive finite number"),
    }
}

fn tick_size_field(definition: &Value) -> Result<Option<f64>> {
    positive_tick("tick_size", decimal_field(definition, "tick_size")?)
}

fn price_tick_field(definition: &Value) -> Result<Option<f64>> {
    positive_tick("price_tick", decimal_field(definition, "price_tick")?)
}

fn quote_increment_field(definition: &Value) -> Result<Option<f64>> {
    positive_tick(
        "quote_increment",
        decimal_field(definition, "quote_increment")?,
    )
}

fn price_decimals_tick(definition: &Value) -> Result<Option<f64>> {
    match definition["price_decimals"].as_u64() {
        Some(decimals) => positive_tick(
            "price_decimals",
            Some(10f64.powi(-i32::try_from(decimals)?)),
        ),
        None => Ok(None),
    }
}

fn price_precision_tick(definition: &Value) -> Result<Option<f64>> {
    match definition["price_precision"].as_i64() {
        Some(precision) if precision >= 0 => positive_tick(
            "price_precision",
            Some(10f64.powi(-i32::try_from(precision)?)),
        ),
        _ => Ok(None),
    }
}

fn kuru2_tick(definition: &Value) -> Result<Option<f64>> {
    match (
        definition["tick_size"].as_u64(),
        definition["price_precision"].as_u64(),
    ) {
        (Some(tick), Some(precision)) if precision > 0 => {
            positive_tick("tick_size", Some(tick as f64 / precision as f64))
        }
        _ => Ok(None),
    }
}

fn afperps_tick(definition: &Value) -> Result<Option<f64>> {
    match (
        definition["tick_size"].as_u64(),
        definition["price_decimals"].as_u64(),
    ) {
        (Some(tick), Some(decimals)) => positive_tick(
            "tick_size",
            Some(tick as f64 / 10f64.powi(i32::try_from(decimals)?)),
        ),
        _ => Ok(None),
    }
}

/// The base asset `instrument`'s recorded definition names, such as `MON`.
/// `None` for a market with no recording, or recorded before its venue wrote
/// definitions: a `legacy-market.json` sidecar does not name it.
pub fn recorded_base_asset(market_data_root: &Path, instrument: &str) -> Result<Option<String>> {
    Ok(recorded(market_data_root, instrument)?.and_then(|(_, _, found, _)| base_asset(&found)))
}

fn base_asset(found: &RecordedMarket<Value, Value>) -> Option<String> {
    match found {
        RecordedMarket::Definition(definition) => definition["base"].as_str().map(str::to_owned),
        RecordedMarket::Legacy(_) => None,
    }
}

type ReadRules = fn(&Value) -> Result<RecordedSizeRules>;

/// A recorded market: its stream, its market directory, what it says, and how
/// its size rules are read.
type Recorded = (
    &'static str,
    String,
    RecordedMarket<Value, Value>,
    ReadRules,
);

/// `instrument`'s recorded market, with its stream, market directory, and how
/// its size rules are read; `None` for a venue without one here, or an
/// instrument with no recording.
fn recorded(market_data_root: &Path, instrument: &str) -> Result<Option<Recorded>> {
    let Some((venue, symbol)) = instrument.split_once('.') else {
        return Ok(None);
    };
    let (stream, read): (&str, ReadRules) = match venue {
        "ARCUS" => ("arcus/perp/events", quantity_step_rules),
        "ASTER" => ("aster/events", aster_rules),
        "AFPERPS" => ("afperps/order_events", afperps_rules),
        "KURU2" => ("kuru2/incremental", kuru2_rules),
        "KURU1" | "KURU" => ("kuru/incremental", kuru_rules),
        "CRYSTAL" => ("crystal/incremental", crystal_rules),
        "HELLOTRADE" => ("hellotrade/events", hellotrade_rules),
        "HYPERLIQUID" => ("hyperliquid/events", hyperliquid_rules),
        "ATLAS" if monte_core::is_perp_symbol(symbol) => ("atlas/perp/events", atlas_rules),
        "ATLAS" => ("atlas/spot/events", atlas_rules),
        "LIGHTER" if monte_core::is_perp_symbol(symbol) => ("lighter/perp/events", lighter_rules),
        "LIGHTER" => ("lighter/spot/events", lighter_rules),
        "KRAKEN" => ("kraken/events", kraken_rules),
        "OKX" if monte_core::is_perp_symbol(symbol) => ("okx/swap/events", okx_rules),
        "OKX" => ("okx/spot/events", okx_rules),
        "BASED" if monte_core::is_perp_symbol(symbol) => ("based/perp/events", based_rules),
        "BASED" => ("based/spot/events", based_rules),
        "BINANCE" if monte_core::is_perp_symbol(symbol) => ("binance/usdm/events", binance_rules),
        "BINANCE" => ("binance/spot/events", binance_rules),
        "BITGET" if monte_core::is_perp_symbol(symbol) => ("bitget/perp/events", bitget_rules),
        "BITGET" => ("bitget/spot/events", bitget_rules),
        "BYBIT" if monte_core::is_perp_symbol(symbol) => ("bybit/linear/events", bybit_rules),
        "BYBIT" => ("bybit/spot/events", bybit_rules),
        "COINBASE" => ("coinbase/events", coinbase_rules),
        "BULK" => ("bulk/perp/events", quantity_step_rules),
        "ONDO" => ("ondo/perp/events", quantity_step_rules),
        "BULLET" => ("bullet/perp/events", quantity_step_rules),
        "GUM" => ("gum/perp/events", quantity_step_rules),
        "PHOENIX" => ("phoenix/events", phoenix_rules),
        "QFEX" => ("qfex/events", quantity_step_rules),
        "TRAVIX" => ("travix/events", quantity_step_rules),
        "EDGEX" => ("edgex/perp/events", step_and_minimum_rules),
        "EXTENDED" if monte_core::is_perp_symbol(symbol) => {
            ("extended/perp/events", step_and_minimum_rules)
        }
        "EXTENDED" => ("extended/spot/events", step_and_minimum_rules),
        "POLYMARKET" => ("polymarket/events", polymarket_rules),
        "KALSHI" if symbol.starts_with("PERP.") => ("kalshi/perp/events", kalshi_rules),
        "KALSHI" => ("kalshi/event/events", kalshi_rules),
        _ => return Ok(None),
    };
    // Recordings name a market as its venue's archive does: `KURU1` is `KURU`.
    let recorded_name = format!("{}.{symbol}", monte_core::persisted_venue(venue));
    Ok(
        recorded_market::<Value, Value>(&market_data_root.join(stream), &recorded_name)?
            .map(|(dir, found)| (stream, dir, found, read)),
    )
}

/// `size_precision` raw units per base unit, and `min_quote_notional` quote
/// atoms at `quote_decimals`.
fn kuru2_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_precision = decimal(definition, "size_precision")?.context("has no size_precision")?;
    let min_notional = match decimal(definition, "min_quote_notional")? {
        Some(atoms) => {
            let decimals = definition["quote_decimals"]
                .as_u64()
                .context("has no quote_decimals")?;
            Some(atoms / 10f64.powi(i32::try_from(decimals)?))
        }
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units: Some(size_precision),
        min_notional,
        min_quantity: None,
    })
}

/// Whole lots of `lot_size * 10^-size_decimals`.
fn afperps_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let decimals = definition["size_decimals"]
        .as_u64()
        .context("has no size_decimals")?;
    let lot_size = definition["lot_size"]
        .as_u64()
        .filter(|&n| n > 0)
        .context("has no positive lot_size")?;
    let step = lot_size as f64 / 10f64.powi(i32::try_from(decimals)?);
    Ok(RecordedSizeRules {
        size_units: units_per_step(step),
        min_notional: None,
        min_quantity: Some(step),
    })
}

/// `size_precision` raw units per base unit, and `min_size` raw units.
fn kuru_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_precision = decimal(definition, "size_precision")?;
    let min_quantity = match (decimal(definition, "min_size")?, size_precision) {
        (Some(min_size), Some(precision)) => Some(min_size / precision),
        _ => None,
    };
    Ok(RecordedSizeRules {
        size_units: size_precision,
        min_notional: None,
        min_quantity,
    })
}

/// `min_size` quote atoms at `quote_decimals`: the quote an order must lock.
fn crystal_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let min_notional = match decimal(definition, "min_size")? {
        Some(atoms) => {
            let decimals = definition["quote_decimals"]
                .as_u64()
                .context("has no quote_decimals")?;
            Some(atoms / 10f64.powi(i32::try_from(decimals)?))
        }
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units: None,
        min_notional,
        min_quantity: None,
    })
}

/// Whole steps of `quantity_increment` (or `10^-quantity_precision` when no
/// increment is recorded), and `min_quantity`, both decimal text.
fn hellotrade_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_units = match decimal_field(definition, "quantity_increment")? {
        Some(step) => Some(units_per_step(step).with_context(|| {
            format!("quantity_increment {step} is not one over a whole number")
        })?),
        None => match definition["quantity_precision"].as_i64() {
            Some(precision) if precision >= 0 => Some(10f64.powi(i32::try_from(precision)?)),
            _ => None,
        },
    };
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity: decimal_field(definition, "min_quantity")?,
    })
}

/// Whole steps of `quantity_step` from Phoenix Eternal's `MarketDefinition`.
/// Supports both fractional steps (e.g. `"0.001"`) and multi-unit lots (e.g. `"10"`).
fn phoenix_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_units = decimal_field(definition, "quantity_step")?
        .map(|step| {
            (step.is_finite() && step > 0.0)
                .then(|| units_per_step(step).unwrap_or(1.0 / step))
                .with_context(|| format!("quantity_step {step} is not a positive number"))
        })
        .transpose()?;
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity: None,
    })
}
/// Whole steps of `quantity_step`, `min_notional`, and `min_quantity`, all
/// decimal text in Arcus, Gum, Ondo, QFEX and Travix's `MarketDefinition`.
fn quantity_step_rules(definition: &Value) -> Result<RecordedSizeRules> {
    step_and_min_rules(definition, "quantity_step", "min_quantity", "min_notional")
}

/// Whole lots of `10^-sz_decimals`. A sidecar written before Hyperliquid
/// definitions carries none.
fn hyperliquid_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_units = match definition["sz_decimals"].as_u64() {
        Some(decimals) => Some(10f64.powi(i32::try_from(decimals)?)),
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity: None,
    })
}

/// The quantity step and minimum recorded by EdgeX and Extended.
fn step_and_minimum_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_units = decimal_field(definition, "size_step")?
        .map(|step| {
            (step.is_finite() && step > 0.0)
                .then(|| units_per_step(step).unwrap_or(1.0 / step))
                .with_context(|| format!("size_step {step} is not a positive number"))
        })
        .transpose()?;
    let min_quantity = decimal_field(definition, "min_order_size")?
        .map(|min| {
            (min.is_finite() && min > 0.0)
                .then_some(min)
                .with_context(|| format!("min_order_size {min} is not a positive number"))
        })
        .transpose()?;
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity,
    })
}

/// Whole lots of `lot_size`, `min_order_size`, and `min_order_notional`,
/// each decimal text. A lot larger than one unit (e.g. PUMP's 100) uses
/// fractional `size_units = 1.0 / lot`.
fn atlas_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let lot = decimal_field(definition, "lot_size")?.context("has no lot_size")?;
    anyhow::ensure!(
        lot.is_finite() && lot > 0.0,
        "lot_size {lot} is not a positive finite number"
    );
    let min_notional = decimal_field(definition, "min_order_notional")?
        .map(|min| {
            (min.is_finite() && min >= 0.0)
                .then_some(min)
                .with_context(|| format!("min_order_notional {min} is invalid"))
        })
        .transpose()?;
    let min_quantity = decimal_field(definition, "min_order_size")?
        .map(|min| {
            (min.is_finite() && min >= 0.0)
                .then_some(min)
                .with_context(|| format!("min_order_size {min} is invalid"))
        })
        .transpose()?;
    Ok(RecordedSizeRules {
        size_units: Some(units_per_step(lot).unwrap_or(1.0 / lot)),
        min_notional,
        min_quantity,
    })
}

/// Aster USD-M perpetuals: whole steps of `qty_step`. Supports markets with
/// `qty_step > 1` (e.g. `10` or `100`) via fractional `size_units = 1.0 / step`.
fn aster_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let step = decimal_field(definition, "qty_step")?.context("has no qty_step")?;
    anyhow::ensure!(
        step.is_finite() && step > 0.0,
        "qty_step {step} is not a positive finite number"
    );
    Ok(RecordedSizeRules {
        size_units: Some(units_per_step(step).unwrap_or(1.0 / step)),
        min_notional: None,
        min_quantity: None,
    })
}

/// Based (Atlas): whole steps of `step_size`, `min_qty`, and `min_notional`.
/// Supports Atlas markets whose `step_size > 1` (e.g. `100`) via fractional
/// `size_units = 1.0 / step`.
fn based_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let step = decimal_field(definition, "step_size")?.context("has no step_size")?;
    anyhow::ensure!(
        step.is_finite() && step > 0.0,
        "step_size {step} is not a positive finite number"
    );
    let min_notional = decimal_field(definition, "min_notional")?
        .map(|min| {
            (min.is_finite() && min >= 0.0)
                .then_some(min)
                .with_context(|| format!("min_notional {min} is invalid"))
        })
        .transpose()?;
    let min_quantity = decimal_field(definition, "min_qty")?
        .map(|min| {
            (min.is_finite() && min >= 0.0)
                .then_some(min)
                .with_context(|| format!("min_qty {min} is invalid"))
        })
        .transpose()?;
    Ok(RecordedSizeRules {
        size_units: Some(units_per_step(step).unwrap_or(1.0 / step)),
        min_notional,
        min_quantity,
    })
}

/// Polymarket outcome shares size in 0.01-share lots (2 decimal places across
/// every tick size in `ROUNDING_CONFIG`) and enforce `min_order_size` from the
/// recorded market definition.
fn polymarket_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let min_quantity = decimal_field(definition, "min_order_size")?
        .map(|min| {
            (min.is_finite() && min > 0.0)
                .then_some(min)
                .with_context(|| format!("min_order_size {min} is not a positive number"))
        })
        .transpose()?;
    Ok(RecordedSizeRules {
        size_units: Some(100.0),
        min_notional: None,
        min_quantity,
    })
}

/// Kalshi event and perp contracts size in `(0.01 or 1.0) * contract_size`
/// base units, with `min_order_size * contract_size` from the recorded market
/// definition.
fn kalshi_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let contract_size = decimal_field(definition, "contract_size")?.unwrap_or(1.0);
    anyhow::ensure!(
        contract_size.is_finite() && contract_size > 0.0,
        "Kalshi contract_size {contract_size} is not positive"
    );
    let fractional = definition["fractional_trading_enabled"]
        .as_bool()
        .unwrap_or(false);
    let wire_step = if fractional { 0.01 } else { 1.0 };
    let step = wire_step * contract_size;
    let size_units =
        (step.is_finite() && step > 0.0).then(|| units_per_step(step).unwrap_or(1.0 / step));
    let min_quantity = decimal_field(definition, "min_order_size")?
        .map(|min| {
            let scaled = min * contract_size;
            (scaled.is_finite() && scaled > 0.0)
                .then_some(scaled)
                .with_context(|| format!("min_order_size {min} is not a positive number"))
        })
        .transpose()?;
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity,
    })
}

/// Whole steps of `10^-size_decimals`, `min_base_amount`, and
/// `min_quote_amount`, the last two decimal text. A sidecar, written before
/// Lighter definitions, carries none of them.
fn lighter_rules(definition: &Value) -> Result<RecordedSizeRules> {
    decimal_and_min_rules(definition, "size_decimals")
}

/// Whole steps of `10^-qty_precision`, `min_base_amount` (`ordermin`), and
/// `min_quote_amount` (`costmin`), the last two decimal text. Segments
/// recorded before schema 2 carry only `qty_precision`.
fn kraken_rules(definition: &Value) -> Result<RecordedSizeRules> {
    decimal_and_min_rules(definition, "qty_precision")
}

fn decimal_and_min_rules(definition: &Value, decimals_field: &str) -> Result<RecordedSizeRules> {
    let size_units = match definition[decimals_field].as_u64() {
        Some(decimals) => Some(10f64.powi(i32::try_from(decimals)?)),
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units,
        min_notional: decimal_field(definition, "min_quote_amount")?,
        min_quantity: decimal_field(definition, "min_base_amount")?,
    })
}

/// Whole steps of `lot_size * contract_value` (where `contract_value` is 1 on
/// spot), and `min_size * contract_value` from schema 2 definitions. A sidecar
/// written before OKX definitions carries none.
fn okx_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let positive = |field: &str| -> Result<Option<f64>> {
        decimal_field(definition, field)?
            .map(|v| {
                (v.is_finite() && v > 0.0)
                    .then_some(v)
                    .with_context(|| format!("{field} {v} is not a positive number"))
            })
            .transpose()
    };
    let multiplier = positive("contract_value")?.unwrap_or(1.0);
    let size_units = positive("lot_size")?.map(|lot| 1.0 / (lot * multiplier));
    let min_quantity = positive("min_size")?.map(|min| min * multiplier);
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity,
    })
}

/// Whole steps of `step_size`, `min_qty`, and `min_notional`, all decimal
/// text. A sidecar written before Binance definitions carries none of them.
fn binance_rules(definition: &Value) -> Result<RecordedSizeRules> {
    step_and_min_rules(definition, "step_size", "min_qty", "min_notional")
}

/// Whole steps of `qty_step`, `min_size`, and `min_notional`, all decimal text.
fn bitget_rules(definition: &Value) -> Result<RecordedSizeRules> {
    step_and_min_rules(definition, "qty_step", "min_size", "min_notional")
}

/// Whole steps of `qty_step`, `min_order_qty`, and `min_notional` (schema v2).
/// A schema v1 definition carries `qty_step` only; a legacy sidecar carries none.
fn bybit_rules(definition: &Value) -> Result<RecordedSizeRules> {
    step_and_min_rules(definition, "qty_step", "min_order_qty", "min_notional")
}

/// Whole steps of `base_increment`, `base_min_size`, and `quote_min_size`
/// (all decimal text). A sidecar written before Coinbase definitions carries
/// none of them.
fn coinbase_rules(definition: &Value) -> Result<RecordedSizeRules> {
    step_and_min_rules(
        definition,
        "base_increment",
        "base_min_size",
        "quote_min_size",
    )
}

fn step_and_min_rules(
    definition: &Value,
    step_field: &str,
    min_qty_field: &str,
    min_notional_field: &str,
) -> Result<RecordedSizeRules> {
    let size_units =
        match decimal_field(definition, step_field)? {
            Some(step) => Some(size_units_for_step(step).with_context(|| {
                format!("{step_field} {step} is neither 1/N nor a whole number")
            })?),
            None => None,
        };
    Ok(RecordedSizeRules {
        size_units,
        min_notional: decimal_field(definition, min_notional_field)?,
        min_quantity: decimal_field(definition, min_qty_field)?,
    })
}

/// The decimal text `field` of a market definition, or `None` when absent or
/// blank.
fn decimal_field(definition: &Value, field: &str) -> Result<Option<f64>> {
    definition[field]
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .map(|text| {
            text.parse::<f64>()
                .with_context(|| format!("{field} {text:?} is not a number"))
        })
        .transpose()
}
/// `1 / step` when it is a whole number, as `100_000_000` for 0.00000001:
/// the `size_units` of a size grid of `step`. `None` for any other step, such
/// as 0.3 or 10. Live trading reads a venue's step through this too, so the
/// two size by the same grid.
pub fn units_per_step(step: f64) -> Option<f64> {
    let units = 1.0 / step;
    let whole = units.round();
    (step > 0.0 && whole >= 1.0 && (units - whole).abs() <= whole * 1e-9).then_some(whole)
}

/// [`units_per_step`], or `1 / step` for a whole step above one, as 0.01 for
/// Bybit's `1000PEPEUSDT`, sized in steps of 100. `None` for any other step,
/// such as 0.3.
pub fn size_units_for_step(step: f64) -> Option<f64> {
    units_per_step(step).or_else(|| (step > 1.0 && step.fract() == 0.0).then(|| 1.0 / step))
}

/// A field written as a decimal string, as a chain integer too wide for a
/// JSON number is; `None` when absent.
fn decimal(definition: &Value, field: &str) -> Result<Option<f64>> {
    match &definition[field] {
        Value::Null => Ok(None),
        Value::String(text) => text
            .parse::<u128>()
            .map(|value| Some(value as f64))
            .with_context(|| format!("{field} {text:?} is not a whole number")),
        other => anyhow::bail!("{field} {other} is not a decimal string"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::recorded_markets::{write_legacy_market, write_segment};
    use serde_json::json;
    use std::fs;
    use std::path::PathBuf;

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn kraken_futures_rules_follow_the_replay_interval() {
        let root = scratch("kraken_futures_intervals");
        let dir = root.join("kraken/events/PF_XBTUSD/1970/01/01");
        let name = "KRAKEN.BTCUSDP";
        let mut definition = json!({
            "schema_version":1, "instrument":name, "pair":"PF_XBTUSD", "kind":"perp",
            "base":"BTC", "quote":"USD", "price_precision":1, "qty_precision":4,
            "tick_size":"0.1"
        });
        write_segment(&dir.join("1_100.avro"), &definition);
        definition["maker_protection_millis"] = json!(20);
        write_segment(&dir.join("100_200.avro"), &definition);
        let lookup = |start, end| recorded_kraken_futures_definition(&root, name, start, end);
        assert_eq!(
            lookup(2, 99).unwrap().unwrap().0.maker_protection_millis,
            None
        );
        assert_eq!(
            lookup(2, 100).unwrap().unwrap().0.maker_protection_millis,
            None
        );
        assert!(lookup(2, 101).is_err());
        assert_eq!(
            lookup(100, 180).unwrap().unwrap().0.maker_protection_millis,
            Some(20)
        );
        assert!(lookup(2, 180).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_kuru2_definition_gives_its_size_grid_and_minimum() {
        let definition = json!({
            "size_precision": "100000000",
            "quote_decimals": 6,
            "min_quote_notional": "10000000",
        });
        assert_eq!(
            kuru2_rules(&definition).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e8),
                min_notional: Some(10.0),
                min_quantity: None,
            }
        );
        // Recorded before the definition carried the minimum.
        let older = json!({"size_precision": "10000000000", "quote_decimals": 6});
        assert_eq!(
            kuru2_rules(&older).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e10),
                min_notional: None,
                min_quantity: None,
            }
        );
        assert!(kuru2_rules(&json!({"size_precision": 1})).is_err());
    }

    /// The checked-in recordings: a KURU2 segment's header with its minimum
    /// notional.
    #[test]
    fn checked_in_recordings_give_their_markets_rules() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        assert_eq!(
            recorded_size_rules(&root, "KURU2.MONUSDC").unwrap(),
            Some(RecordedSizeRules {
                size_units: Some(1e10),
                min_notional: Some(10.0),
                min_quantity: None,
            })
        );
        assert_eq!(
            recorded_size_rules(&root, "QFEX.AAPLUSDP").unwrap(),
            Some(RecordedSizeRules {
                size_units: Some(1_000.0),
                min_notional: None,
                min_quantity: Some(0.01),
            })
        );
    }

    #[test]
    fn a_definition_names_its_base_asset_and_a_sidecar_none() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        let definition = json!({"instrument": "KURU2.MONUSDC", "base": "MON"});
        assert_eq!(
            base_asset(&RecordedMarket::Definition(definition)).as_deref(),
            Some("MON")
        );
        // The checked-in KURU2 and QFEX.AAPLUSDP headers name their base asset.
        assert_eq!(
            recorded_base_asset(&root, "KURU2.MONUSDC")
                .unwrap()
                .as_deref(),
            Some("MON")
        );
        assert_eq!(
            recorded_base_asset(&root, "QFEX.AAPLUSDP")
                .unwrap()
                .as_deref(),
            Some("AAPL")
        );
        assert_eq!(recorded_base_asset(&root, "KURU2.NONEUSDC").unwrap(), None);
    }

    #[test]
    fn kuru_crystal_and_hellotrade_definitions_give_their_limits() {
        // Kuru: 1e10 raw units per MON, and a minimum of 12,500 raw units.
        assert_eq!(
            kuru_rules(&json!({"size_precision": "10000000000", "min_size": "12500"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e10),
                min_notional: None,
                min_quantity: Some(0.00000125),
            }
        );
        // Crystal: 5,000,000 quote atoms at six decimals is 5 USDC.
        assert_eq!(
            crystal_rules(&json!({"quote_decimals": 6, "min_size": "5000000"})).unwrap(),
            RecordedSizeRules {
                size_units: None,
                min_notional: Some(5.0),
                min_quantity: None,
            }
        );
        // HelloTrade: steps and minimum of 0.00000001.
        assert_eq!(
            hellotrade_rules(&json!({
                "quantity_increment": "0.00000001",
                "min_quantity": "0.00000001",
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(1e8),
                min_notional: None,
                min_quantity: Some(0.00000001),
            }
        );
        // Recorded before the limits were written.
        for rules in [
            kuru_rules(&json!({"size_precision": "10000000000"})).unwrap(),
            crystal_rules(&json!({"quote_decimals": 6})).unwrap(),
            hellotrade_rules(&json!({})).unwrap(),
        ] {
            assert_eq!(rules.min_notional.or(rules.min_quantity), None);
        }
        assert!(hellotrade_rules(&json!({"quantity_increment": "0.3"})).is_err());
        // When quantity_increment is absent, falls back to 10^quantity_precision.
        assert_eq!(
            hellotrade_rules(&json!({"quantity_precision": 8, "min_quantity": "0.001"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e8),
                min_notional: None,
                min_quantity: Some(0.001),
            }
        );
    }

    #[test]
    fn a_hyperliquid_definition_gives_its_size_grid() {
        assert_eq!(
            hyperliquid_rules(&json!({"sz_decimals": 5})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e5),
                min_notional: None,
                min_quantity: None,
            }
        );
        assert_eq!(
            hyperliquid_rules(&json!({"coin": "BTC"})).unwrap(),
            RecordedSizeRules::default()
        );
        // Recorders write `sz_decimals` into each segment's header.
        let root = scratch("hyperliquid_size_rules");
        write_segment(
            &root.join("hyperliquid/events/BTC/2026/10/26/1_2.avro"),
            &json!({
                "schema_version": 1,
                "instrument": "HYPERLIQUID.BTCUSDCP",
                "coin": "BTC",
                "kind": "perp",
                "dex": null,
                "base": "BTC",
                "quote": "USDC",
                "sz_decimals": 5,
                "max_price_decimals": 1,
            }),
        );
        assert_eq!(
            recorded_size_rules(&root, "HYPERLIQUID.BTCUSDCP").unwrap(),
            Some(RecordedSizeRules {
                size_units: Some(1e5),
                min_notional: None,
                min_quantity: None,
            })
        );
        let _ = fs::remove_dir_all(&root);
        // A sidecar, from before Hyperliquid definitions, names only the coin.
        let root = scratch("hyperliquid_legacy_size_rules");
        write_legacy_market(
            &root.join("hyperliquid/events/BTC"),
            "hyperliquid",
            "HYPERLIQUID.BTCUSDCP",
            json!({"coin": "BTC", "symbol": "BTCUSDCP"}),
            json!({}),
        );
        assert_eq!(
            recorded_size_rules(&root, "HYPERLIQUID.BTCUSDCP").unwrap(),
            Some(RecordedSizeRules::default())
        );
        let _ = fs::remove_dir_all(&root);
        // A HIP-4 outcome definition sizes in whole shares (`sz_decimals: 0`).
        let root = scratch("hyperliquid_outcome_size_rules");
        write_segment(
            &root.join("hyperliquid/events/#713380/2026/12/14/1_2.avro"),
            &json!({
                "schema_version": 1,
                "instrument": "HYPERLIQUID.OUTCOME.71338_YES",
                "coin": "#713380",
                "kind": "outcome",
                "dex": null,
                "base": "YES",
                "quote": "USDC",
                "sz_decimals": 0,
                "max_price_decimals": 5,
                "outcome_id": 71338,
                "outcome_side": 0,
            }),
        );
        assert_eq!(
            recorded_size_rules(&root, "HYPERLIQUID.OUTCOME.71338_YES").unwrap(),
            Some(RecordedSizeRules {
                size_units: Some(1.0),
                min_notional: None,
                min_quantity: None,
            })
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn an_atlas_definition_gives_its_lot_and_minimums() {
        assert_eq!(
            atlas_rules(&json!({"lot_size": "0.00001", "min_order_size": "0.00001",
                                "min_order_notional": "10"}))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(100_000.0),
                min_notional: Some(10.0),
                min_quantity: Some(0.00001),
            }
        );
        assert!(atlas_rules(&json!({})).is_err());
    }

    #[test]
    fn a_lighter_definition_gives_its_size_grid_and_minimums() {
        // MON: tenths of a MON, at least 250 MON and 10 USDC.
        assert_eq!(
            lighter_rules(&json!({
                "size_decimals": 1,
                "min_base_amount": "250.0",
                "min_quote_amount": "10.000000",
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(10.0),
                min_notional: Some(10.0),
                min_quantity: Some(250.0),
            }
        );
        // Schema 1 carried no minimums; a sidecar carries nothing.
        assert_eq!(
            lighter_rules(&json!({"size_decimals": 5})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e5),
                min_notional: None,
                min_quantity: None,
            }
        );
        assert_eq!(
            lighter_rules(&json!({"market_index": 91})).unwrap(),
            RecordedSizeRules::default()
        );
        assert!(lighter_rules(&json!({"min_base_amount": "x"})).is_err());
    }

    /// Every checked-in recording of these venues reads, though it predates
    /// their limits.
    #[test]
    fn checked_in_kuru_crystal_and_hellotrade_recordings_read() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        for instrument in [
            "KURU1.MONUSDC",
            "CRYSTAL.MONUSDC",
            "HELLOTRADE.BTCUSDCP",
            "LIGHTER.MONUSDCP",
        ] {
            let rules = recorded_size_rules(&root, instrument).unwrap();
            eprintln!("{instrument}: {rules:?}");
            assert!(rules.is_some(), "{instrument} has no recording");
        }
    }

    #[test]
    fn a_coinbase_definition_gives_its_size_grid_and_minimums() {
        assert_eq!(
            coinbase_rules(&json!({
                "base_increment": "0.00000001",
                "base_min_size": "0.00000001",
                "quote_min_size": "1",
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(1e8),
                min_notional: Some(1.0),
                min_quantity: Some(1e-8),
            }
        );
        assert_eq!(
            coinbase_rules(&json!({"product_id": "BTC-USD"})).unwrap(),
            RecordedSizeRules::default()
        );
    }

    #[test]
    fn an_okx_definition_gives_its_size_grid_and_minimum() {
        // BTC-USDT-SWAP: ctVal=0.01, lotSz=0.01, minSz=0.01 => step=0.0001, size_units=10000
        let btc_swap = okx_rules(&json!({
            "lot_size": "0.01",
            "min_size": "0.01",
            "contract_value": "0.01",
        }))
        .unwrap();
        assert!((btc_swap.size_units.unwrap() - 10_000.0).abs() < 1e-6);
        assert!((btc_swap.min_quantity.unwrap() - 0.0001).abs() < 1e-12);

        // MON-USDT-SWAP: ctVal=10, lotSz=1, minSz=1 => step=10, size_units=0.1, min_quantity=10
        let mon_swap = okx_rules(&json!({
            "lot_size": "1",
            "min_size": "1",
            "contract_value": "10",
        }))
        .unwrap();
        assert!((mon_swap.size_units.unwrap() - 0.1).abs() < 1e-12);
        assert_eq!(mon_swap.min_quantity, Some(10.0));

        // BTC-USDT spot: no contract_value, lotSz=0.00000001, minSz=0.00001
        let btc_spot = okx_rules(&json!({
            "lot_size": "0.00000001",
            "min_size": "0.00001",
        }))
        .unwrap();
        assert!((btc_spot.size_units.unwrap() - 1e8).abs() < 1e-3);
        assert_eq!(btc_spot.min_quantity, Some(0.00001));
    }

    #[test]
    fn bybit_rules_read_qty_step_and_minimums() {
        assert_eq!(
            bybit_rules(&json!({
                "qty_step": "0.001",
                "min_order_qty": "0.001",
                "min_notional": "5"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(1000.0),
                min_notional: Some(5.0),
                min_quantity: Some(0.001),
            }
        );
        // 1000PEPEUSDT trades in steps of 100.
        assert_eq!(
            bybit_rules(&json!({
                "qty_step": "100",
                "min_order_qty": "100",
                "min_notional": "5"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(0.01),
                min_notional: Some(5.0),
                min_quantity: Some(100.0),
            }
        );
        assert!(bybit_rules(&json!({"qty_step": "0.3"})).is_err());
        // Schema v1 definition without min_order_qty / min_notional still reads qty_step.
        assert_eq!(
            bybit_rules(&json!({"qty_step": "0.1"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(10.0),
                min_notional: None,
                min_quantity: None,
            }
        );
    }

    #[test]
    fn bitget_rules_read_qty_step_and_minimums() {
        assert_eq!(
            bitget_rules(&json!({
                "qty_step": "0.0001",
                "min_size": "0.0001",
                "min_notional": "5"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(10_000.0),
                min_notional: Some(5.0),
                min_quantity: Some(0.0001),
            }
        );
        // Spot definition without min_size still reads qty_step and min_notional.
        assert_eq!(
            bitget_rules(&json!({"qty_step": "0.000001", "min_notional": "1"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1_000_000.0),
                min_notional: Some(1.0),
                min_quantity: None,
            }
        );
    }

    #[test]
    fn afperps_rules_read_lot_size_and_decimals() {
        assert_eq!(
            afperps_rules(&json!({
                "size_decimals": 9,
                "lot_size": 100_000
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(10_000.0),
                min_notional: None,
                min_quantity: Some(0.0001),
            }
        );
        // A lot step >= 1 (not 1/N for integer N) yields size_units: None.
        assert_eq!(
            afperps_rules(&json!({
                "size_decimals": 9,
                "lot_size": 10_000_000_000u64
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: None,
                min_notional: None,
                min_quantity: Some(10.0),
            }
        );
    }

    #[test]
    fn step_and_minimum_rules_read_size_step_and_min_order_size() {
        assert_eq!(
            step_and_minimum_rules(&json!({
                "size_step": "0.00001",
                "min_order_size": "0.0001"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(100_000.0),
                min_notional: None,
                min_quantity: Some(0.0001),
            }
        );
        assert_eq!(
            step_and_minimum_rules(&json!({
                "size_step": "10",
                "min_order_size": "10"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(0.1),
                min_notional: None,
                min_quantity: Some(10.0),
            }
        );
    }

    #[test]
    fn polymarket_rules_read_fixed_size_step_and_min_order_size() {
        assert_eq!(
            polymarket_rules(&json!({ "min_order_size": "5" })).unwrap(),
            RecordedSizeRules {
                size_units: Some(100.0),
                min_notional: None,
                min_quantity: Some(5.0),
            }
        );
        assert_eq!(
            polymarket_rules(&json!({})).unwrap(),
            RecordedSizeRules {
                size_units: Some(100.0),
                min_notional: None,
                min_quantity: None,
            }
        );
        assert!(polymarket_rules(&json!({ "min_order_size": "0" })).is_err());
        assert!(polymarket_rules(&json!({ "min_order_size": "-1" })).is_err());
    }

    #[test]
    fn based_rules_handle_fractional_and_large_lot_steps() {
        assert_eq!(
            based_rules(&json!({
                "step_size": "0.00001",
                "min_qty": "0.00001",
                "min_notional": "10"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(100_000.0),
                min_notional: Some(10.0),
                min_quantity: Some(0.00001),
            }
        );
        assert_eq!(
            based_rules(&json!({
                "step_size": "100",
                "min_qty": "100",
                "min_notional": "10"
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(0.01),
                min_notional: Some(10.0),
                min_quantity: Some(100.0),
            }
        );
    }

    #[test]
    fn aster_rules_support_fractional_and_integer_qty_steps() {
        assert_eq!(
            aster_rules(&json!({"qty_step": "0.001"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1_000.0),
                min_notional: None,
                min_quantity: None,
            }
        );
        assert_eq!(
            aster_rules(&json!({"qty_step": "10"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(0.1),
                min_notional: None,
                min_quantity: None,
            }
        );
    }

    fn tick_sizes(root: &Path, instrument: &str, start: u64, end: u64) -> Result<Vec<f64>> {
        Ok(recorded_tick_sizes(root, instrument, start, end)?.sizes)
    }

    #[test]
    fn recorded_tick_sizes_follows_replay_interval_and_handles_all_kinds() {
        let root = scratch("recorded_tick_sizes_intervals");

        // Decimal text (BYBIT) across two segments with different ticks.
        let bybit_dir = root.join("bybit/linear/events/BTCUSDT/1970/01/01");
        write_segment(
            &bybit_dir.join("1_100.avro"),
            &json!({
                "instrument": "BYBIT.BTCUSDTP",
                "tick_size": "0.1",
                "qty_step": "0.001",
            }),
        );
        // Same tick, different qty_step -> still one tick.
        write_segment(
            &bybit_dir.join("100_200.avro"),
            &json!({
                "instrument": "BYBIT.BTCUSDTP",
                "tick_size": "0.1",
                "qty_step": "0.01",
            }),
        );
        // New tick in later segment.
        write_segment(
            &bybit_dir.join("200_300.avro"),
            &json!({
                "instrument": "BYBIT.BTCUSDTP",
                "tick_size": "0.5",
                "qty_step": "0.01",
            }),
        );
        assert_eq!(
            tick_sizes(&root, "BYBIT.BTCUSDTP", 10, 190).unwrap(),
            vec![0.1]
        );
        assert_eq!(
            tick_sizes(&root, "BYBIT.BTCUSDTP", 10, 250).unwrap(),
            vec![0.1, 0.5]
        );

        // Exclusive end boundary: segment starting at end_ns is excluded.
        let binance_dir = root.join("binance/usdm/events/BTCUSDT/1970/01/01");
        write_segment(
            &binance_dir.join("1_100.avro"),
            &json!({"instrument": "BINANCE.BTCUSDTP", "tick_size": "0.1"}),
        );
        write_segment(
            &binance_dir.join("100_200.avro"),
            &json!({"instrument": "BINANCE.BTCUSDTP", "tick_size": "0.5"}),
        );
        assert_eq!(
            tick_sizes(&root, "BINANCE.BTCUSDTP", 2, 100).unwrap(),
            vec![0.1]
        );
        assert_eq!(
            tick_sizes(&root, "BINANCE.BTCUSDTP", 2, 101).unwrap(),
            vec![0.1, 0.5]
        );

        // Decimals count (LIGHTER).
        let lighter_dir = root.join("lighter/perp/events/BTC/1970/01/01");
        write_segment(
            &lighter_dir.join("1_100.avro"),
            &json!({"instrument": "LIGHTER.BTCUSDCP", "price_decimals": 1}),
        );
        assert_eq!(
            tick_sizes(&root, "LIGHTER.BTCUSDCP", 10, 90).unwrap(),
            vec![0.1]
        );

        // Raw integers via KURU2 legacy sidecar when segment has no definition header.
        let kuru2_market = root.join("kuru2/incremental/0xabc");
        let kuru2_seg_dir = kuru2_market.join("1970/01/01");
        fs::create_dir_all(&kuru2_seg_dir).unwrap();
        // Minimal Avro OCF file with no market_definition metadata.
        let schema =
            apache_avro::Schema::parse_str(r#"{"type":"record","name":"R","fields":[]}"#).unwrap();
        let writer = apache_avro::Writer::new(&schema, Vec::new());
        fs::write(
            kuru2_seg_dir.join("1_100.avro"),
            writer.into_inner().unwrap(),
        )
        .unwrap();
        write_legacy_market(
            &kuru2_market,
            "kuru2",
            "KURU2.MONUSDC",
            json!({"tick_size": 100, "price_precision": 100_000_000}),
            json!({}),
        );
        assert_eq!(
            tick_sizes(&root, "KURU2.MONUSDC", 10, 90).unwrap(),
            vec![1e-6]
        );

        // Raw integers (AFPERPS).
        let af_dir = root.join("afperps/order_events/MON/1970/01/01");
        write_segment(
            &af_dir.join("1_100.avro"),
            &json!({"instrument": "AFPERPS.MONUSD", "tick_size": 5, "price_decimals": 4}),
        );
        assert_eq!(
            tick_sizes(&root, "AFPERPS.MONUSD", 10, 90).unwrap(),
            vec![0.0005]
        );

        // A segment without a tick leaves the window only partly known.
        fs::remove_file(kuru2_market.join("legacy-market.json")).unwrap();
        write_segment(
            &kuru2_seg_dir.join("100_200.avro"),
            &json!({
                "instrument": "KURU2.MONUSDC",
                "tick_size": 100,
                "price_precision": 100_000_000,
            }),
        );
        for (start, partial) in [(10, true), (110, false)] {
            assert_eq!(
                recorded_tick_sizes(&root, "KURU2.MONUSDC", start, 190).unwrap(),
                RecordedTicks {
                    sizes: vec![1e-6],
                    partial,
                }
            );
        }

        // Kraken spot with optional tick_size absent -> empty (not recorded).
        let kraken_dir = root.join("kraken/events/XBTUSD/1970/01/01");
        write_segment(
            &kraken_dir.join("1_100.avro"),
            &json!({"instrument": "KRAKEN.BTCUSD", "price_precision": 1, "qty_precision": 4}),
        );
        assert!(
            tick_sizes(&root, "KRAKEN.BTCUSD", 10, 90)
                .unwrap()
                .is_empty()
        );

        // Bullet perp (invented data).
        let bullet_dir = root.join("bullet/perp/events/BTC-USD/1970/01/01");
        write_segment(
            &bullet_dir.join("1_100.avro"),
            &json!({"instrument": "BULLET.BTCUSDCP", "tick_size": "0.5"}),
        );
        assert_eq!(
            tick_sizes(&root, "BULLET.BTCUSDCP", 10, 90).unwrap(),
            vec![0.5]
        );

        // Hyperliquid is excluded -> empty.
        let hl_dir = root.join("hyperliquid/events/BTC/1970/01/01");
        write_segment(
            &hl_dir.join("1_100.avro"),
            &json!({"instrument": "HYPERLIQUID.BTCUSDCP", "max_price_decimals": 5}),
        );
        assert!(
            tick_sizes(&root, "HYPERLIQUID.BTCUSDCP", 10, 90)
                .unwrap()
                .is_empty()
        );

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn recorded_ticks_come_from_the_archives_replay_reads() {
        use super::super::HistoricalMarketDataReader;
        const S: u64 = 1_000_000_000;
        let root = scratch("recorded_ticks_archives");
        let id = monte_core::InstrumentId::from("BYBIT.BTCUSDTP");
        write_segment(
            &root.join(format!(
                "bybit/linear/events/BTCUSDT/1970/01/01/{}_{}.avro",
                100 * S,
                200 * S
            )),
            &json!({"instrument": "BYBIT.BTCUSDTP", "tick_size": "0.5"}),
        );
        let reader = HistoricalMarketDataReader::new(Some(root.clone()))
            .unwrap()
            .with_fallback_market_data_root(None);
        let with_fallback = reader
            .clone()
            .with_target_colo(Some("tok".to_owned()))
            .with_fallback_market_data_root(Some(root.join("trds")));
        let ticks = |reader: &HistoricalMarketDataReader, start, end| {
            let found = reader.recorded_ticks(&id, start * S, end * S).unwrap();
            (found.sizes, found.partial)
        };

        // Only a gap the fallback archive fills has an unknown tick.
        assert_eq!(ticks(&reader, 50, 190), (vec![0.5], false));
        assert_eq!(ticks(&with_fallback, 110, 190), (vec![0.5], false));
        assert_eq!(ticks(&with_fallback, 50, 190), (vec![0.5], true));
        assert_eq!(ticks(&with_fallback, 110, 250), (vec![0.5], true));
        assert_eq!(ticks(&with_fallback, 10, 50), (vec![], false));

        // Replay prefers a Tardis archive under the root, so native ticks,
        // even malformed ones, are not read.
        write_segment(
            &root.join("tardis/bybit/events/BTCUSDT/1970/01/01/1_100.avro"),
            &json!({"instrument": "BYBIT.BTCUSDTP"}),
        );
        write_segment(
            &root.join(format!(
                "bybit/linear/events/BTCUSDT/1970/01/01/{}_{}.avro",
                200 * S,
                300 * S
            )),
            &json!({"instrument": "BYBIT.BTCUSDTP", "tick_size": "-1"}),
        );
        assert_eq!(ticks(&reader, 110, 290), (vec![], false));

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn recorded_pendle_lob_decimals_read_market_definition_header() {
        let root = scratch("recorded_pendle_lob_pt_decimals");
        let inst_6 = "PENDLELOB.1.PT_USD3_28JAN2027_111111";
        let inst_18 = "PENDLELOB.1.PT_STRCX_28JAN2027_222222";
        write_segment(
            &root.join("pendlelob/events/1_0x111111_pt/1970/01/01/1_100.avro"),
            &json!({"instrument": inst_6, "pt_decimals": 6, "precision_decimal": 2}),
        );
        write_segment(
            &root.join("pendlelob/events/1_0x222222_pt/1970/01/01/1_100.avro"),
            &json!({"instrument": inst_18, "pt_decimals": 18}),
        );

        assert_eq!(
            recorded_pendle_lob_pt_decimals(&root, inst_6).unwrap(),
            Some(6)
        );
        assert_eq!(
            recorded_pendle_lob_pt_decimals(&root, inst_18).unwrap(),
            Some(18)
        );

        // The recorder restarts at a finer precision, in the same directory.
        write_segment(
            &root.join("pendlelob/events/1_0x111111_pt/1970/01/01/100_200.avro"),
            &json!({"instrument": inst_6, "pt_decimals": 6, "precision_decimal": 3}),
        );
        let precision =
            |inst, start, end| recorded_pendle_lob_precision_decimal(&root, inst, start, end);
        assert_eq!(precision(inst_6, 10, 90).unwrap(), Some(2));
        assert_eq!(precision(inst_6, 110, 190).unwrap(), Some(3));
        let error = precision(inst_6, 10, 190).unwrap_err().to_string();
        assert!(error.contains("changed precision_decimal"), "{error}");
        assert_eq!(precision(inst_18, 10, 90).unwrap(), None);
        assert_eq!(
            recorded_pendle_lob_pt_decimals(&root, "PENDLELOB.1.PT_MISSING_28JAN2027_333333")
                .unwrap(),
            None
        );

        fs::remove_dir_all(root).unwrap();
    }
}
